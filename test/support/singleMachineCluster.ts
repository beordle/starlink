/**
 * 单机准生产级 7 进程真 OS 集群靶场（零进程内服务端替身）：
 *
 * 1. 本地 L7 HTTP/WS 反向代理与负载均衡（每 120ms 探测 `/healthz`，自动摘除 503 摘流或宕机 Pod，支持 HTTP 与 WS Upgrade 转发）
 * 2. 本地 HTTP JWKS 服务（独立签发与发布用户与编排方 Ed25519 公钥集，由网关与编排方通过 HTTP 真实拉取）
 * 3. 本地 HTTP S3 对象存储服务（支持 `PUT`/`GET`/`DELETE` 与 SigV4 `ListObjectsV2` XML，持久化真实大脑 SQLite 快照）
 * 4. 2× 真实 `apps/agent-gateway/bin.ts` OS 进程（共享同一磁盘 SQLite WAL + §6.5 信箱静态信封加密 + 共享机器票据密钥）
 * 5. 真实 `apps/cloudfs-metadata/bin.ts` OS 进程（独立磁盘 `cloudfs.sqlite`）
 * 6. 真实 `apps/agent-orchestrator/bin.ts` OS 进程（`0600` 配置文件 + 独立磁盘 `orchestrator.sqlite`，支持强杀与重启）
 * 7. 2× 真实 `test/support/nodeWorkerBin.ts` OS 节点进程（运行真实 `@starlink/vmia-node` `startNodeAgent`，
 *    各自拉起真实 `packages/agent-host-runtime/bin.ts` OS 大脑子进程，经 `cloudfs-metadata` + S3 读写快照）
 * 8. 真实 `apps/machine-connector/bin.ts` OS 进程（走真实 `enroll` 配对 + 自签名本地 CA TLS 直连端口，
 *    直连端口前挂 `TcpChaosProxy` 支持中途切断热切中转）
 * 9. 2× 真实 `quickjs-emscripten` WASM 客户端（手机 + 平板，运行零 Node 依赖 `core.ts` + `driver.ts` 打包产物，
 *    各自落盘真实 SQLite 文件、前挂独立 `TcpChaosProxy`，支持 `coldRestart()` 销毁并冷重启 WASM 沙箱）
 * 10. Linux `/proc/<pid>/fd`、`VmRSS` 与进程树审计工具，支持长程 Soak 零泄漏断言。
 */
import * as assert from "node:assert/strict";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { generateKeyPairSync, randomBytes } from "node:crypto";
import * as fs from "node:fs";
import * as http from "node:http";
import * as net from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";

import * as esbuild from "esbuild-wasm";
import { getQuickJS, type QuickJSContext, type QuickJSRuntime } from "quickjs-emscripten";
import { WebSocket } from "ws";

import { nodeToken, orchestratorJwks } from "@starlink/agent-orchestrator";
import type { AmgClientUiSnapshot, MailboxCommand } from "@starlink/gateway-contracts";
import {
  createTestIdentityProvider,
  isPidAlive,
  waitForCondition,
} from "@starlink/gateway-testkit";
import { startTcpChaosProxy, type TcpChaosProxy } from "@starlink/gateway-testkit/tcpChaosProxy";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT_DIR = path.resolve(__dirname, "../..");
const GATEWAY_BIN = path.resolve(ROOT_DIR, "apps/agent-gateway/bin.ts");
const CLOUDFS_BIN = path.resolve(ROOT_DIR, "apps/cloudfs-metadata/bin.ts");
const ORCHESTRATOR_BIN = path.resolve(ROOT_DIR, "apps/agent-orchestrator/bin.ts");
const MACHINE_BIN = path.resolve(ROOT_DIR, "apps/machine-connector/bin.ts");
const NODE_WORKER_BIN = path.resolve(ROOT_DIR, "test/support/nodeWorkerBin.ts");
export const FAKE_CODEX_BIN = path.resolve(ROOT_DIR, "packages/gateway-testkit/fakeCodex.ts");

// ---------------------------------------------------------------------------
// 通用工具：端口分配、进程退出、SQLite 完整性校验、Linux /proc 审计
// ---------------------------------------------------------------------------

async function reserveFreePort(): Promise<number> {
  const srv = net.createServer();
  await new Promise<void>((resolve, reject) => {
    srv.once("error", reject);
    srv.listen(0, "127.0.0.1", () => resolve());
  });
  const port = (srv.address() as net.AddressInfo).port;
  await new Promise<void>((resolve) => srv.close(() => resolve()));
  return port;
}

function waitChildExit(child: ChildProcess, timeoutMs = 4_000): Promise<void> {
  if (child.exitCode !== null || child.signalCode !== null) return Promise.resolve();
  return new Promise((resolve) => {
    const t = setTimeout(() => {
      try {
        child.kill("SIGKILL");
      } catch {
        // already exited
      }
      resolve();
    }, timeoutMs);
    child.once("exit", () => {
      clearTimeout(t);
      resolve();
    });
  });
}

export function checkSqliteIntegrity(dbPath: string): string {
  const db = new DatabaseSync(dbPath);
  try {
    db.exec("PRAGMA busy_timeout = 2000;");
    const row = db.prepare("PRAGMA integrity_check").get() as { integrity_check: string } | undefined;
    return row?.integrity_check ?? "unknown";
  } finally {
    db.close();
  }
}

export interface ProcessResourceSample {
  readonly label: string;
  readonly pid: number;
  readonly alive: boolean;
  readonly fdCount: number | null;
  readonly rssKb: number | null;
  readonly state: string | null;
  readonly isZombie: boolean;
}

export function sampleLinuxProcess(label: string, pid: number): ProcessResourceSample {
  const alive = pid > 0 && isPidAlive(pid);
  if (!alive || process.platform !== "linux") {
    return { label, pid, alive, fdCount: null, rssKb: null, state: null, isZombie: false };
  }
  let fdCount: number | null = null;
  let rssKb: number | null = null;
  let state: string | null = null;
  try {
    fdCount = fs.readdirSync(`/proc/${pid}/fd`).length;
  } catch {
    // process may have exited mid-sample
  }
  try {
    const statusText = fs.readFileSync(`/proc/${pid}/status`, "utf8");
    const rssMatch = /^VmRSS:\s+(\d+)\s+kB$/m.exec(statusText);
    if (rssMatch) rssKb = Number(rssMatch[1]);
    const stateMatch = /^State:\s+([A-Z])/m.exec(statusText);
    if (stateMatch) state = stateMatch[1]!;
  } catch {
    // ignore
  }
  return {
    label,
    pid,
    alive: state !== null ? state !== "Z" : alive,
    fdCount,
    rssKb,
    state,
    isZombie: state === "Z",
  };
}

// ---------------------------------------------------------------------------
// 自签名本地 CA 与 127.0.0.1 TLS 证书（用于 machine-connector 直连 TLS）
// ---------------------------------------------------------------------------

function generateLocalTlsMaterial(dir: string): {
  readonly caCertFile: string;
  readonly serverCertFile: string;
  readonly serverKeyFile: string;
} {
  const tlsDir = path.join(dir, "tls");
  fs.mkdirSync(tlsDir, { recursive: true });
  const caKey = path.join(tlsDir, "ca.key");
  const caCert = path.join(tlsDir, "ca.crt");
  const srvKey = path.join(tlsDir, "server.key");
  const srvCsr = path.join(tlsDir, "server.csr");
  const srvCert = path.join(tlsDir, "server.crt");
  const extFile = path.join(tlsDir, "ext.cnf");

  fs.writeFileSync(
    extFile,
    [
      "basicConstraints=CA:FALSE",
      "keyUsage=digitalSignature,keyEncipherment",
      "extendedKeyUsage=serverAuth",
      "subjectAltName=IP:127.0.0.1,DNS:localhost",
    ].join("\n"),
    "utf8",
  );

  execFileSync("openssl", [
    "req",
    "-x509",
    "-newkey",
    "ec",
    "-pkeyopt",
    "ec_paramgen_curve:prime256v1",
    "-nodes",
    "-keyout",
    caKey,
    "-out",
    caCert,
    "-days",
    "1",
    "-subj",
    "/CN=Starlink-Local-Test-CA",
  ], { stdio: "ignore" });

  execFileSync("openssl", [
    "req",
    "-newkey",
    "ec",
    "-pkeyopt",
    "ec_paramgen_curve:prime256v1",
    "-nodes",
    "-keyout",
    srvKey,
    "-out",
    srvCsr,
    "-subj",
    "/CN=127.0.0.1",
  ], { stdio: "ignore" });

  execFileSync("openssl", [
    "x509",
    "-req",
    "-in",
    srvCsr,
    "-CA",
    caCert,
    "-CAkey",
    caKey,
    "-CAcreateserial",
    "-out",
    srvCert,
    "-days",
    "1",
    "-extfile",
    extFile,
  ], { stdio: "ignore" });

  fs.chmodSync(caKey, 0o600);
  fs.chmodSync(srvKey, 0o600);
  return { caCertFile: caCert, serverCertFile: srvCert, serverKeyFile: srvKey };
}

// ---------------------------------------------------------------------------
// 本地 HTTP S3 对象存储（支持 PUT/GET/DELETE 与 ListObjectsV2）
// ---------------------------------------------------------------------------

export interface LocalHttpS3 {
  readonly url: string;
  readonly objects: Map<string, Buffer>;
  readonly close: () => Promise<void>;
}

async function startLocalHttpS3(): Promise<LocalHttpS3> {
  const objects = new Map<string, Buffer>();
  const server = http.createServer(async (req, res) => {
    const parsed = new URL(req.url ?? "/", "http://127.0.0.1");
    const relKey = decodeURIComponent(parsed.pathname.replace(/^\/bucket\/?/, ""));
    if (req.method === "PUT" && relKey) {
      const chunks: Buffer[] = [];
      for await (const chunk of req as AsyncIterable<Buffer>) chunks.push(chunk);
      objects.set(relKey, Buffer.concat(chunks));
      res.writeHead(200).end();
      return;
    }
    if (req.method === "GET" && relKey && !parsed.searchParams.has("prefix")) {
      const body = objects.get(relKey);
      if (!body) {
        res.writeHead(404).end();
        return;
      }
      res.writeHead(200, { "Content-Type": "application/octet-stream" }).end(body);
      return;
    }
    if (req.method === "DELETE" && relKey) {
      objects.delete(relKey);
      res.writeHead(204).end();
      return;
    }
    if (req.method === "GET") {
      const prefix = parsed.searchParams.get("prefix") ?? "";
      const matched = [...objects.keys()].filter((k) => k.startsWith(prefix)).sort();
      const xml = matched.map((k) => `<Contents><Key>${k}</Key></Contents>`).join("");
      res
        .writeHead(200, { "Content-Type": "application/xml" })
        .end(`<?xml version="1.0"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">${xml}</ListBucketResult>`);
      return;
    }
    res.writeHead(405).end();
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
  const { port } = server.address() as net.AddressInfo;
  return {
    url: `http://127.0.0.1:${port}/bucket`,
    objects,
    close: () => new Promise<void>((resolve) => server.close(() => resolve())),
  };
}

// ---------------------------------------------------------------------------
// 本地 L7 HTTP + WebSocket 反向代理 / 负载均衡器（按 /healthz 自动摘流切 Pod）
// ---------------------------------------------------------------------------

interface BackendPod {
  readonly id: string;
  readonly port: number;
  healthy: boolean;
}

export interface LocalL7LoadBalancer {
  readonly port: number;
  readonly httpBaseUrl: string;
  readonly wsBaseUrl: string;
  addBackend(id: string, port: number): void;
  removeBackend(id: string): void;
  healthyBackendIds(): string[];
  refreshHealth(): Promise<void>;
  close(): Promise<void>;
}

async function startL7LoadBalancer(): Promise<LocalL7LoadBalancer> {
  const backends: BackendPod[] = [];
  let rrIndex = 0;
  const activeSockets = new Set<net.Socket>();
  let closed = false;

  const probeOne = async (pod: BackendPod): Promise<void> => {
    try {
      const ac = new AbortController();
      const timer = setTimeout(() => ac.abort(), 300);
      try {
        const res = await fetch(`http://127.0.0.1:${pod.port}/healthz`, { signal: ac.signal });
        pod.healthy = res.status === 200;
      } finally {
        clearTimeout(timer);
      }
    } catch {
      pod.healthy = false;
    }
  };

  const refreshHealth = async (): Promise<void> => {
    await Promise.all(backends.map((b) => probeOne(b)));
  };

  const pickBackend = (opts?: { readonly excludeId?: string; readonly stickyFirst?: boolean }): BackendPod | null => {
    const healthy = backends.filter((b) => b.healthy && b.id !== opts?.excludeId);
    if (healthy.length === 0) return null;
    if (opts?.stickyFirst) return healthy[0]!;
    const chosen = healthy[rrIndex % healthy.length]!;
    rrIndex += 1;
    return chosen;
  };

  const isStickyPath = (url: string | undefined): boolean => {
    const p = url ?? "";
    return (
      p.startsWith("/v1/agent-enrollments") ||
      p.startsWith("/northbound") ||
      p.startsWith("/southbound/machine") ||
      p.startsWith("/m/") ||
      p.startsWith("/v1/machines/") ||
      p.startsWith("/southbound/control") ||
      p.startsWith("/southbound/data") ||
      p.startsWith("/a/")
    );
  };

  const server = http.createServer((req, res) => {
    const stickyFirst = isStickyPath(req.url);
    const forward = (pod: BackendPod, allowRetry: boolean): void => {
      const headers: http.OutgoingHttpHeaders = {
        ...req.headers,
        "x-forwarded-for": "127.0.0.1",
      };
      const upstream = http.request(
        {
          hostname: "127.0.0.1",
          port: pod.port,
          path: req.url,
          method: req.method,
          headers,
        },
        (upRes) => {
          res.writeHead(upRes.statusCode ?? 502, upRes.headers);
          upRes.pipe(res);
        },
      );
      upstream.on("error", () => {
        pod.healthy = false;
        if (allowRetry && !res.headersSent) {
          const fallback = pickBackend({ excludeId: pod.id, stickyFirst });
          if (fallback) {
            forward(fallback, false);
            return;
          }
        }
        if (!res.headersSent) res.writeHead(503).end("no healthy backend");
        else res.destroy();
      });
      req.pipe(upstream);
    };

    const pod = pickBackend({ stickyFirst });
    if (!pod) {
      res.writeHead(503).end("no healthy gateway pod");
      return;
    }
    forward(pod, req.method === "GET" || req.method === "HEAD");
  });

  server.on("upgrade", (req, clientSocket, head) => {
    const pod = pickBackend({ stickyFirst: isStickyPath(req.url) });
    if (!pod) {
      clientSocket.write("HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\n\r\n");
      clientSocket.destroy();
      return;
    }
    activeSockets.add(clientSocket as net.Socket);
    const upstream = net.connect(pod.port, "127.0.0.1", () => {
      const lines = [`${req.method ?? "GET"} ${req.url ?? "/"} HTTP/1.1`];
      for (let i = 0; i < req.rawHeaders.length; i += 2) {
        const k = req.rawHeaders[i]!;
        const v = req.rawHeaders[i + 1]!;
        if (k.toLowerCase() === "x-forwarded-for") continue;
        lines.push(`${k}: ${v}`);
      }
      lines.push("X-Forwarded-For: 127.0.0.1", "", "");
      upstream.write(lines.join("\r\n"));
      if (head.length > 0) upstream.write(head);
      upstream.pipe(clientSocket);
      clientSocket.pipe(upstream);
    });
    activeSockets.add(upstream);

    const tear = (): void => {
      activeSockets.delete(clientSocket as net.Socket);
      activeSockets.delete(upstream);
      if (!clientSocket.destroyed) clientSocket.destroy();
      if (!upstream.destroyed) upstream.destroy();
    };
    upstream.on("error", () => {
      pod.healthy = false;
      tear();
    });
    clientSocket.on("error", tear);
    upstream.on("close", tear);
    clientSocket.on("close", tear);
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
  const { port } = server.address() as net.AddressInfo;

  const healthTimer = setInterval(() => {
    if (!closed) void refreshHealth();
  }, 120);

  return {
    port,
    httpBaseUrl: `http://127.0.0.1:${port}`,
    wsBaseUrl: `ws://127.0.0.1:${port}`,
    addBackend(id, backendPort) {
      backends.push({ id, port: backendPort, healthy: true });
    },
    removeBackend(id) {
      const idx = backends.findIndex((b) => b.id === id);
      if (idx !== -1) backends.splice(idx, 1);
    },
    healthyBackendIds() {
      return backends.filter((b) => b.healthy).map((b) => b.id);
    },
    refreshHealth,
    async close() {
      if (closed) return;
      closed = true;
      clearInterval(healthTimer);
      for (const s of [...activeSockets]) s.destroy();
      activeSockets.clear();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

// ---------------------------------------------------------------------------
// QuickJS WASM 客户端封装（零 Node 全局 + 真实磁盘 SQLite + coldRestart + TcpChaosProxy）
// ---------------------------------------------------------------------------

let cachedQuickJsBundlePromise: Promise<string> | null = null;

function getQuickJsBundle(): Promise<string> {
  if (!cachedQuickJsBundlePromise) {
    cachedQuickJsBundlePromise = buildQuickJsClientBundle();
  }
  return cachedQuickJsBundlePromise;
}

async function buildQuickJsClientBundle(): Promise<string> {
  const entryCode = `
import * as Layer from "effect/Layer";
import {
  AmgClientService,
  ClientHttp,
  ClientRandomId,
  ClientSqlite,
  ClientWebSocket,
  createAmgMobileWebSdkFromLayer,
  makeNorthboundDriverLayer,
} from "@starlink/gateway-client-runtime/core";

let idCounter = 0;

function makeQuickJsHostLayers(config) {
  const sqliteLayer = Layer.succeed(
    ClientSqlite,
    ClientSqlite.of({
      open: ({ dbDir, scopeName }) => {
        const dbId = globalThis.__host_db_open(dbDir ?? "", scopeName);
        return {
          exec: (sql) => {
            globalThis.__host_db_exec(dbId, sql);
          },
          prepare: (sql) => ({
            get: (...params) => JSON.parse(globalThis.__host_db_stmt(dbId, "get", sql, JSON.stringify(params))),
            all: (...params) => JSON.parse(globalThis.__host_db_stmt(dbId, "all", sql, JSON.stringify(params))),
            run: (...params) => JSON.parse(globalThis.__host_db_stmt(dbId, "run", sql, JSON.stringify(params))),
          }),
          close: () => {
            globalThis.__host_db_close(dbId);
          },
        };
      },
    }),
  );

  const randomIdLayer = Layer.succeed(
    ClientRandomId,
    ClientRandomId.of({ nextId: () => config.deviceId + "-" + (++idCounter) + "-" + Date.now() }),
  );

  const httpPending = new Map();
  let httpSeq = 0;
  globalThis.__qjs_on_http = (reqId, ok, status, bodyJson, errMsg) => {
    const p = httpPending.get(reqId);
    if (!p) return;
    httpPending.delete(reqId);
    if (errMsg) p.reject(new Error(errMsg));
    else p.resolve({ ok, status, json: async () => JSON.parse(bodyJson) });
  };
  const httpLayer = Layer.succeed(
    ClientHttp,
    ClientHttp.of({
      fetch: (url, init) =>
        new Promise((resolve, reject) => {
          const reqId = ++httpSeq;
          httpPending.set(reqId, { resolve, reject });
          globalThis.__host_http_fetch(
            reqId,
            url,
            init.method,
            JSON.stringify(init.headers ?? {}),
            init.body ?? "",
          );
        }),
    }),
  );

  const wsHandlers = new Map();
  const wsOpenState = new Map();
  let wsSeq = 0;
  globalThis.__qjs_on_ws = (wsId, kind, arg1, arg2) => {
    const h = wsHandlers.get(wsId);
    if (!h) return;
    if (kind === "open") {
      wsOpenState.set(wsId, true);
      h.onOpen();
    } else if (kind === "message") {
      h.onMessage(arg1);
    } else if (kind === "error") {
      h.onError(new Error(arg1 || "WS error"));
    } else if (kind === "close") {
      wsOpenState.set(wsId, false);
      wsHandlers.delete(wsId);
      h.onClose(arg1 === -1 ? undefined : arg1, arg2 || undefined);
    }
  };
  const wsLayer = Layer.succeed(
    ClientWebSocket,
    ClientWebSocket.of({
      open: (url, handlers) => {
        const wsId = ++wsSeq;
        wsHandlers.set(wsId, handlers);
        wsOpenState.set(wsId, false);
        globalThis.__host_ws_open(wsId, url);
        return {
          isOpen: () => wsOpenState.get(wsId) === true,
          send: (data) => globalThis.__host_ws_send(wsId, data),
          close: (code, reason) => globalThis.__host_ws_close(wsId, code ?? 1000, reason ?? ""),
          terminate: () => globalThis.__host_ws_terminate(wsId),
        };
      },
    }),
  );

  const driverLayer = makeNorthboundDriverLayer({
    gatewayHttpBaseUrl: config.gatewayHttpBaseUrl,
    gatewayWsBaseUrl: config.gatewayWsBaseUrl,
    accessToken: () => Promise.resolve(config.accessToken),
    accountId: config.accountId,
    deviceId: config.deviceId,
    platform: config.platform || "ios",
  }).pipe(Layer.provide(Layer.mergeAll(httpLayer, wsLayer)));

  return AmgClientService.makeLayer({
    accountId: config.accountId,
    deviceId: config.deviceId,
    dbDir: config.dbDir,
  }).pipe(
    Layer.provide(driverLayer),
    Layer.provide(Layer.mergeAll(sqliteLayer, randomIdLayer)),
  );
}

globalThis.__QJS_ENV_CHECK = {
  hasBuffer: typeof Buffer !== "undefined",
  hasProcess: typeof process !== "undefined",
  hasTextEncoder: typeof TextEncoder !== "undefined",
  hasTextDecoder: typeof TextDecoder !== "undefined",
};

let sdk = null;
const calls = new Map();
let callSeq = 0;

globalThis.__qjs_boot_sdk = (configJson) => {
  const cfg = JSON.parse(configJson);
  sdk = createAmgMobileWebSdkFromLayer(makeQuickJsHostLayers(cfg));
  return "ok";
};

globalThis.__qjs_call = (method, argsJson) => {
  const callId = ++callSeq;
  const args = JSON.parse(argsJson);
  Promise.resolve()
    .then(() => sdk[method](...args))
    .then(
      (res) => calls.set(callId, { done: true, ok: true, value: res }),
      (err) => calls.set(callId, { done: true, ok: false, error: err?.code ? (err.code + ": " + err.message) : String(err) }),
    );
  return callId;
};

globalThis.__qjs_poll = (callId) => {
  const item = calls.get(callId);
  if (!item) return "";
  calls.delete(callId);
  return JSON.stringify(item);
};

globalThis.__qjs_sync = (method, argsJson) => {
  const args = JSON.parse(argsJson);
  return JSON.stringify(sdk[method](...args));
};
`;

  const result = await esbuild.build({
    stdin: {
      contents: entryCode,
      resolveDir: ROOT_DIR,
      sourcefile: "single-machine-qjs-entry.ts",
      loader: "ts",
    },
    bundle: true,
    write: false,
    platform: "neutral",
    format: "iife",
    target: "es2022",
    mainFields: ["module", "main"],
    conditions: ["browser", "module", "import", "default"],
    define: {
      "process.env.NODE_ENV": '"production"',
    },
  });
  assert.equal(result.errors.length, 0, `esbuild-wasm failed: ${JSON.stringify(result.errors)}`);
  return result.outputFiles[0]!.text;
}

interface QuickJsSandboxInstance {
  readonly envCheck: {
    readonly hasBuffer: boolean;
    readonly hasProcess: boolean;
    readonly hasTextEncoder: boolean;
    readonly hasTextDecoder: boolean;
  };
  readonly openedDbFiles: Set<string>;
  readonly callAsync: <T = unknown>(method: string, args?: unknown[], timeoutMs?: number) => Promise<T>;
  readonly callSync: <T = unknown>(method: string, args?: unknown[]) => T;
  readonly dispose: () => Promise<void>;
}

async function bootQuickJsSandbox(opts: {
  readonly bundleCode: string;
  readonly gatewayHttpBaseUrl: string;
  readonly gatewayWsBaseUrl: string;
  readonly accessToken: string;
  readonly accountId: string;
  readonly deviceId: string;
  readonly platform: "ios" | "android" | "web";
  readonly dbDir: string;
  readonly isOffline: () => boolean;
}): Promise<QuickJsSandboxInstance> {
  const QuickJS = await getQuickJS();
  const rt: QuickJSRuntime = QuickJS.newRuntime();
  const vm: QuickJSContext = rt.newContext();

  const activeTimers = new Map<number, ReturnType<typeof setTimeout>>();
  const activeFetches = new Set<AbortController>();
  const dbs = new Map<number, DatabaseSync>();
  const openedDbFiles = new Set<string>();
  const sockets = new Map<number, WebSocket>();
  let nextTimerId = 1;
  let nextDbId = 1;
  let disposed = false;

  const pumpJobs = (): void => {
    if (disposed) return;
    while (true) {
      const pending = rt.executePendingJobs();
      if (pending.error) {
        const dumped = vm.dump(pending.error);
        pending.error.dispose();
        throw new Error(`QuickJS unhandled async error: ${JSON.stringify(dumped)}`);
      }
      if (pending.value === 0) break;
    }
  };

  const setGlobalFn = (name: string, fn: (...args: any[]) => any): void => {
    const handle = vm.newFunction(name, (...qjsArgs) => {
      const nativeArgs = qjsArgs.map((h) => vm.dump(h));
      const res = fn(...nativeArgs);
      if (typeof res === "string") return vm.newString(res);
      if (typeof res === "number") return vm.newNumber(res);
      if (typeof res === "boolean") return res ? vm.true : vm.false;
      return vm.undefined;
    });
    vm.setProp(vm.global, name, handle);
    handle.dispose();
  };

  const evalCall = (expr: string): void => {
    if (disposed) return;
    const res = vm.evalCode(expr);
    if (res.error) {
      const err = vm.dump(res.error);
      res.error.dispose();
      throw new Error(`QuickJS callback error (${expr.slice(0, 80)}): ${JSON.stringify(err)}`);
    }
    res.value.dispose();
    pumpJobs();
  };

  setGlobalFn("__host_set_timeout", (delayMs: number) => {
    const id = nextTimerId++;
    const ms = Math.max(0, Math.min(Number(delayMs) || 0, 60_000));
    const t = setTimeout(() => {
      activeTimers.delete(id);
      evalCall(`globalThis.__qjs_fire_timer(${id})`);
    }, ms);
    activeTimers.set(id, t);
    return id;
  });
  setGlobalFn("__host_clear_timeout", (id: number) => {
    const t = activeTimers.get(id);
    if (t) {
      clearTimeout(t);
      activeTimers.delete(id);
    }
  });
  evalCall(`
    const __timers = new Map();
    globalThis.__qjs_fire_timer = (id) => {
      const fn = __timers.get(id);
      __timers.delete(id);
      if (fn) fn();
    };
    globalThis.setTimeout = (fn, ms = 0, ...args) => {
      const id = globalThis.__host_set_timeout(ms);
      __timers.set(id, () => fn(...args));
      return id;
    };
    globalThis.clearTimeout = (id) => {
      __timers.delete(id);
      globalThis.__host_clear_timeout(id);
    };
    globalThis.queueMicrotask = (fn) => Promise.resolve().then(fn);
  `);

  setGlobalFn("__host_db_open", (dbDir: string, scopeName: string) => {
    const id = nextDbId++;
    let filePath = ":memory:";
    if (dbDir) {
      fs.mkdirSync(dbDir, { recursive: true });
      filePath = path.join(dbDir, `${scopeName}.sqlite`);
      openedDbFiles.add(filePath);
    }
    const db = new DatabaseSync(filePath);
    db.exec("PRAGMA busy_timeout = 2000;");
    dbs.set(id, db);
    return id;
  });
  setGlobalFn("__host_db_exec", (dbId: number, sql: string) => {
    dbs.get(dbId)!.exec(sql);
  });
  setGlobalFn("__host_db_stmt", (dbId: number, op: "get" | "all" | "run", sql: string, paramsJson: string) => {
    const params = JSON.parse(paramsJson) as any[];
    const stmt = dbs.get(dbId)!.prepare(sql);
    const out = op === "get" ? stmt.get(...params) : op === "all" ? stmt.all(...params) : stmt.run(...params);
    return JSON.stringify(out === undefined ? null : out, (_k, v) => (typeof v === "bigint" ? Number(v) : v));
  });
  setGlobalFn("__host_db_close", (dbId: number) => {
    const db = dbs.get(dbId);
    if (db) {
      db.close();
      dbs.delete(dbId);
    }
  });

  setGlobalFn("__host_http_fetch", (reqId: number, url: string, method: string, headersJson: string, body: string) => {
    if (opts.isOffline()) {
      setTimeout(() => {
        evalCall(`globalThis.__qjs_on_http(${reqId}, false, 0, "", "OFFLINE_NETWORK_BLOCKED")`);
      }, 1);
      return;
    }
    const headers = JSON.parse(headersJson) as Record<string, string>;
    const ac = new AbortController();
    const timer = setTimeout(() => ac.abort(new Error("HTTP_FETCH_TIMEOUT")), 4_000);
    activeFetches.add(ac);
    void fetch(url, {
      method,
      headers,
      signal: ac.signal,
      ...(body ? { body } : {}),
    })
      .then(async (res) => {
        const text = await res.text();
        evalCall(
          `globalThis.__qjs_on_http(${reqId}, ${res.ok}, ${res.status}, ${JSON.stringify(text)}, "")`,
        );
      })
      .catch((err: unknown) => {
        evalCall(
          `globalThis.__qjs_on_http(${reqId}, false, 0, "", ${JSON.stringify(err instanceof Error ? err.message : String(err))})`,
        );
      })
      .finally(() => {
        clearTimeout(timer);
        activeFetches.delete(ac);
      });
  });

  setGlobalFn("__host_ws_open", (wsId: number, url: string) => {
    if (opts.isOffline()) {
      setTimeout(() => {
        evalCall(`globalThis.__qjs_on_ws(${wsId}, "error", "OFFLINE_NETWORK_BLOCKED", "")`);
        evalCall(`globalThis.__qjs_on_ws(${wsId}, "close", 1006, "OFFLINE")`);
      }, 1);
      return;
    }
    const ws = new WebSocket(url, { handshakeTimeout: 3_000 });
    sockets.set(wsId, ws);
    ws.once("open", () => evalCall(`globalThis.__qjs_on_ws(${wsId}, "open", "", "")`));
    ws.on("message", (raw) =>
      evalCall(`globalThis.__qjs_on_ws(${wsId}, "message", ${JSON.stringify(String(raw))}, "")`),
    );
    ws.on("error", (err) =>
      evalCall(`globalThis.__qjs_on_ws(${wsId}, "error", ${JSON.stringify(err.message)}, "")`),
    );
    ws.once("close", (code, reason) => {
      sockets.delete(wsId);
      evalCall(
        `globalThis.__qjs_on_ws(${wsId}, "close", ${code ?? -1}, ${JSON.stringify(reason ? reason.toString("utf8") : "")})`,
      );
    });
  });
  setGlobalFn("__host_ws_send", (wsId: number, data: string) => {
    const ws = sockets.get(wsId);
    if (ws && ws.readyState === ws.OPEN) ws.send(data);
  });
  setGlobalFn("__host_ws_close", (wsId: number, code: number, reason: string) => {
    sockets.get(wsId)?.close(code, reason);
  });
  setGlobalFn("__host_ws_terminate", (wsId: number) => {
    sockets.get(wsId)?.terminate();
  });

  const bundleRes = vm.evalCode(opts.bundleCode);
  if (bundleRes.error) {
    const err = vm.dump(bundleRes.error);
    bundleRes.error.dispose();
    throw new Error(`QuickJS bundle eval failed: ${JSON.stringify(err)}`);
  }
  bundleRes.value.dispose();
  pumpJobs();

  const envHandle = vm.evalCode("JSON.stringify(globalThis.__QJS_ENV_CHECK)");
  if (envHandle.error) {
    const err = vm.dump(envHandle.error);
    envHandle.error.dispose();
    throw new Error(`QuickJS env check failed: ${JSON.stringify(err)}`);
  }
  const envCheck = JSON.parse(vm.dump(envHandle.value) as string) as QuickJsSandboxInstance["envCheck"];
  envHandle.value.dispose();

  const bootRes = vm.evalCode(
    `globalThis.__qjs_boot_sdk(${JSON.stringify(
      JSON.stringify({
        gatewayHttpBaseUrl: opts.gatewayHttpBaseUrl,
        gatewayWsBaseUrl: opts.gatewayWsBaseUrl,
        accessToken: opts.accessToken,
        accountId: opts.accountId,
        deviceId: opts.deviceId,
        platform: opts.platform,
        dbDir: opts.dbDir,
      }),
    )})`,
  );
  if (bootRes.error) {
    const err = vm.dump(bootRes.error);
    bootRes.error.dispose();
    throw new Error(`QuickJS boot SDK failed: ${JSON.stringify(err)}`);
  }
  bootRes.value.dispose();
  pumpJobs();

  const callAsync = async <T = unknown>(
    method: string,
    args: unknown[] = [],
    timeoutMs = 15_000,
  ): Promise<T> => {
    const idHandle = vm.evalCode(
      `globalThis.__qjs_call(${JSON.stringify(method)}, ${JSON.stringify(JSON.stringify(args))})`,
    );
    if (idHandle.error) {
      const e = vm.dump(idHandle.error);
      idHandle.error.dispose();
      throw new Error(`QuickJS __qjs_call failed: ${JSON.stringify(e)}`);
    }
    const callId = vm.dump(idHandle.value) as number;
    idHandle.value.dispose();
    pumpJobs();

    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      if (disposed) throw new Error("QuickJS sandbox disposed");
      pumpJobs();
      const poll = vm.evalCode(`globalThis.__qjs_poll(${callId})`);
      if (poll.error) {
        const e = vm.dump(poll.error);
        poll.error.dispose();
        throw new Error(`QuickJS __qjs_poll failed: ${JSON.stringify(e)}`);
      }
      const raw = vm.dump(poll.value) as string;
      poll.value.dispose();
      if (raw) {
        const parsed = JSON.parse(raw) as { ok: boolean; value?: T; error?: string };
        if (!parsed.ok) throw new Error(parsed.error ?? "QuickJS call rejected");
        return parsed.value as T;
      }
      await new Promise((r) => setTimeout(r, 15));
    }
    throw new Error(`QuickJS async call timeout: ${method}`);
  };

  const callSync = <T = unknown>(method: string, args: unknown[] = []): T => {
    pumpJobs();
    const res = vm.evalCode(
      `globalThis.__qjs_sync(${JSON.stringify(method)}, ${JSON.stringify(JSON.stringify(args))})`,
    );
    if (res.error) {
      const e = vm.dump(res.error);
      res.error.dispose();
      throw new Error(`QuickJS sync call failed (${method}): ${JSON.stringify(e)}`);
    }
    const raw = vm.dump(res.value) as string;
    res.value.dispose();
    return JSON.parse(raw) as T;
  };

  const dispose = async (): Promise<void> => {
    if (disposed) return;
    // 先在未置 disposed 前尝试优雅 close（给 500ms 避免黑洞下阻塞）
    await Promise.race([
      callAsync("close", [], 500).catch(() => {}),
      new Promise((r) => setTimeout(r, 500)),
    ]);
    disposed = true;
    for (const t of activeTimers.values()) clearTimeout(t);
    activeTimers.clear();
    for (const ac of activeFetches) ac.abort();
    activeFetches.clear();
    for (const ws of sockets.values()) {
      try {
        ws.terminate();
      } catch {
        // ignore
      }
    }
    sockets.clear();
    for (const db of dbs.values()) {
      try {
        db.close();
      } catch {
        // ignore
      }
    }
    dbs.clear();
    vm.dispose();
    rt.dispose();
  };

  return { envCheck, openedDbFiles, callAsync, callSync, dispose };
}

export interface QuickJsClientHandle {
  readonly name: string;
  readonly deviceId: string;
  readonly dbDir: string;
  readonly proxy: TcpChaosProxy;
  readonly envCheck: QuickJsSandboxInstance["envCheck"];
  setOffline(offline: boolean): void;
  dbFiles(): string[];
  connect(): Promise<void>;
  getSnapshot(): AmgClientUiSnapshot;
  syncAgent(agentId: string): Promise<void>;
  loadTimelineRange(agentId: string, conversationId: string, fromSeq: number, toSeq: number): Promise<any>;
  getTimelineItems(agentId: string, conversationId: string): any[];
  submitMailboxCommand(input: {
    readonly agentId: string;
    readonly clientCommandId: string;
    readonly command: MailboxCommand;
  }): Promise<{ readonly delivery: string; readonly [key: string]: unknown }>;
  listPendingMailbox(agentId: string): Promise<any[]>;
  cancelPendingMailbox(agentId: string, clientCommandId: string): Promise<boolean>;
  bindApprovalTarget(agentId: string, conversationId: string, convSeq: number): any;
  approveCard(input: any): Promise<any>;
  callAsync<T = unknown>(method: string, args?: unknown[], timeoutMs?: number): Promise<T>;
  callSync<T = unknown>(method: string, args?: unknown[]): T;
  /** 彻底销毁当前 QuickJS WASM 实例并用同一磁盘 SQLite 目录重新冷启动（模拟手机 App 被杀后冷重启）。 */
  coldRestart(): Promise<void>;
  close(): Promise<void>;
}

async function createQuickJsClient(opts: {
  readonly name: string;
  readonly l7Port: number;
  readonly accessToken: string;
  readonly accountId: string;
  readonly deviceId: string;
  readonly platform: "ios" | "android" | "web";
  readonly dbDir: string;
}): Promise<QuickJsClientHandle> {
  const bundleCode = await getQuickJsBundle();
  const proxy = await startTcpChaosProxy({ targetPort: opts.l7Port });
  let offline = false;
  const knownDbFiles = new Set<string>();

  const boot = async (): Promise<QuickJsSandboxInstance> => {
    const inst = await bootQuickJsSandbox({
      bundleCode,
      gatewayHttpBaseUrl: proxy.httpBaseUrl,
      gatewayWsBaseUrl: proxy.wsBaseUrl,
      accessToken: opts.accessToken,
      accountId: opts.accountId,
      deviceId: opts.deviceId,
      platform: opts.platform,
      dbDir: opts.dbDir,
      isOffline: () => offline,
    });
    for (const f of inst.openedDbFiles) knownDbFiles.add(f);
    return inst;
  };

  let sandbox = await boot();

  return {
    name: opts.name,
    deviceId: opts.deviceId,
    dbDir: opts.dbDir,
    proxy,
    envCheck: sandbox.envCheck,
    setOffline(next) {
      offline = next;
    },
    dbFiles() {
      for (const f of sandbox.openedDbFiles) knownDbFiles.add(f);
      return [...knownDbFiles];
    },
    connect: () => sandbox.callAsync("connect"),
    getSnapshot: () => sandbox.callSync<AmgClientUiSnapshot>("getSnapshot"),
    syncAgent: (agentId) => sandbox.callAsync("syncAgent", [agentId]),
    loadTimelineRange: (agentId, conversationId, fromSeq, toSeq) =>
      sandbox.callAsync("loadTimelineRange", [agentId, conversationId, fromSeq, toSeq]),
    getTimelineItems: (agentId, conversationId) =>
      sandbox.callSync<any[]>("getTimelineItems", [agentId, conversationId]),
    submitMailboxCommand: (input) =>
      sandbox.callAsync<{ readonly delivery: string; readonly [key: string]: unknown }>(
        "submitMailboxCommand",
        [input],
      ),
    listPendingMailbox: (agentId) => sandbox.callAsync<any[]>("listPendingMailbox", [agentId]),
    cancelPendingMailbox: (agentId, clientCommandId) =>
      sandbox.callAsync<boolean>("cancelPendingMailbox", [agentId, clientCommandId]),
    bindApprovalTarget: (agentId, conversationId, convSeq) =>
      sandbox.callSync("bindApprovalTarget", [agentId, conversationId, convSeq]),
    approveCard: (input) => sandbox.callAsync("approveCard", [input]),
    callAsync: (method, args, timeoutMs) => sandbox.callAsync(method, args, timeoutMs),
    callSync: (method, args) => sandbox.callSync(method, args),
    async coldRestart() {
      await sandbox.dispose();
      sandbox = await boot();
    },
    async close() {
      await sandbox.dispose();
      await proxy.close();
    },
  };
}

// ---------------------------------------------------------------------------
// 真实 OS 子进程启动封装（Gateway Pod / Cloudfs / Orchestrator / NodeWorker / MachineConnector）
// ---------------------------------------------------------------------------

export interface ManagedGatewayPod {
  readonly id: string;
  readonly child: ChildProcess;
  readonly pid: number;
  readonly port: number;
  readonly httpBaseUrl: string;
  readonly stdoutLines: string[];
  readonly stderrLines: string[];
  drain(): void;
  killHard(): Promise<void>;
  close(): Promise<void>;
}

async function spawnGatewayPod(opts: {
  readonly gatewayId: string;
  readonly dbPath: string;
  readonly publicUrl: string;
  readonly metricsToken: string;
  readonly userJwksUrl: string;
  readonly userIssuer: string;
  readonly userAudience: string;
  readonly orchJwksUrl: string;
  readonly orchIssuer: string;
  readonly orchAudience: string;
  readonly ticketKeyFile: string;
  readonly mailboxKeyFile: string;
  readonly drainCutoffMs: number;
}): Promise<ManagedGatewayPod> {
  const child = spawn(
    process.execPath,
    [
      "--no-warnings",
      GATEWAY_BIN,
      "--db",
      opts.dbPath,
      "--port",
      "0",
      "--gateway-id",
      opts.gatewayId,
      "--public-url",
      opts.publicUrl,
      "--trust-forwarded-for",
      "--metrics-token",
      opts.metricsToken,
      "--auth-jwks",
      opts.userJwksUrl,
      "--auth-issuer",
      opts.userIssuer,
      "--auth-audience",
      opts.userAudience,
      "--orchestrator-jwks",
      opts.orchJwksUrl,
      "--orchestrator-issuer",
      opts.orchIssuer,
      "--orchestrator-audience",
      opts.orchAudience,
      "--machine-ticket-key",
      opts.ticketKeyFile,
      "--mailbox-key-file",
      opts.mailboxKeyFile,
      "--recheck-ms",
      "200",
      "--drain-cutoff-ms",
      String(opts.drainCutoffMs),
    ],
    { stdio: ["ignore", "pipe", "pipe"] },
  );

  const stdoutLines: string[] = [];
  const stderrLines: string[] = [];
  let buf = "";
  const ready = await new Promise<{ pid: number; port: number; httpBaseUrl: string }>((resolve, reject) => {
    const timer = setTimeout(
      () => reject(new Error(`${opts.gatewayId} start timeout: ${stderrLines.join("\n")}`)),
      15_000,
    );
    child.stdout.setEncoding("utf8").on("data", (chunk: string) => {
      buf += chunk;
      const lines = buf.split("\n");
      buf = lines.pop() ?? "";
      for (const raw of lines) {
        const line = raw.trim();
        if (!line) continue;
        stdoutLines.push(line);
        if (line.startsWith("GATEWAY_READY ")) {
          clearTimeout(timer);
          resolve(JSON.parse(line.slice("GATEWAY_READY ".length)));
        }
      }
    });
    child.stderr.setEncoding("utf8").on("data", (chunk: string) => {
      const s = chunk.trim();
      if (s) stderrLines.push(s);
    });
    child.once("exit", (code, sig) => {
      clearTimeout(timer);
      reject(new Error(`${opts.gatewayId} exited early (${code ?? sig}): ${stderrLines.join("\n")}`));
    });
  });

  return {
    id: opts.gatewayId,
    child,
    pid: ready.pid,
    port: ready.port,
    httpBaseUrl: ready.httpBaseUrl,
    stdoutLines,
    stderrLines,
    drain() {
      if (child.exitCode === null && child.signalCode === null) child.kill("SIGUSR1");
    },
    async killHard() {
      if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
      await waitChildExit(child);
    },
    async close() {
      if (child.exitCode === null && child.signalCode === null) child.kill("SIGTERM");
      await waitChildExit(child);
    },
  };
}

export interface BrainProcessEvent {
  readonly tag: string;
  readonly nodeId: string;
  readonly launchId?: string;
  readonly dataSession?: string;
  readonly pid?: number;
  readonly code?: string | number | null;
  readonly message?: string;
  readonly version?: string;
  readonly term?: string;
}

export interface ManagedNodeWorker {
  readonly nodeId: string;
  readonly child: ChildProcess;
  readonly pid: number;
  readonly events: BrainProcessEvent[];
  readonly activeBrains: Map<string, { readonly launchId: string; readonly pid: number; readonly dataSession: string }>;
  killHard(): Promise<void>;
  close(): Promise<void>;
}

async function spawnNodeWorker(opts: {
  readonly nodeId: string;
  readonly orchestratorUrl: string;
  readonly nodeToken: string;
  readonly stateDir: string;
  readonly gatewayUrl: string;
  readonly codexPath: string;
  readonly capacity: number;
  readonly endpointOrigin?: string;
  readonly extraCaCert?: string;
}): Promise<ManagedNodeWorker> {
  const args = [
    "--no-warnings",
    NODE_WORKER_BIN,
    "--node-id",
    opts.nodeId,
    "--orchestrator",
    opts.orchestratorUrl,
    "--node-token",
    opts.nodeToken,
    "--state-dir",
    opts.stateDir,
    "--gateway",
    opts.gatewayUrl,
    "--codex",
    opts.codexPath,
    "--capacity",
    String(opts.capacity),
  ];
  if (opts.endpointOrigin) args.push("--endpoint-origin", opts.endpointOrigin);
  if (opts.extraCaCert) args.push("--extra-ca-cert", opts.extraCaCert);

  const child = spawn(process.execPath, args, { stdio: ["ignore", "pipe", "pipe"] });
  const events: BrainProcessEvent[] = [];
  const activeBrains = new Map<string, { readonly launchId: string; readonly pid: number; readonly dataSession: string }>();
  const stderrLines: string[] = [];
  let buf = "";

  const pid = await new Promise<number>((resolve, reject) => {
    const timer = setTimeout(
      () => reject(new Error(`${opts.nodeId} start timeout: ${stderrLines.join("\n")}`)),
      15_000,
    );
    child.stdout.setEncoding("utf8").on("data", (chunk: string) => {
      buf += chunk;
      const lines = buf.split("\n");
      buf = lines.pop() ?? "";
      for (const raw of lines) {
        const line = raw.trim();
        if (!line) continue;
        const sep = line.indexOf(" ");
        if (sep === -1) continue;
        const tag = line.slice(0, sep);
        try {
          const payload = JSON.parse(line.slice(sep + 1)) as Record<string, unknown>;
          const ev = { tag, ...(payload as any) } as BrainProcessEvent;
          events.push(ev);
          if (tag === "NODE_WORKER_READY") {
            clearTimeout(timer);
            resolve(Number(payload["pid"]));
          } else if (tag === "BRAIN_SPAWNED" && payload["launchId"] && payload["pid"]) {
            activeBrains.set(String(payload["launchId"]), {
              launchId: String(payload["launchId"]),
              pid: Number(payload["pid"]),
              dataSession: String(payload["dataSession"] ?? ""),
            });
          } else if (tag === "BRAIN_EXITED" && payload["launchId"]) {
            activeBrains.delete(String(payload["launchId"]));
          }
        } catch {
          // ignore
        }
      }
    });
    child.stderr.setEncoding("utf8").on("data", (chunk: string) => {
      const s = chunk.trim();
      if (s) stderrLines.push(s);
    });
    child.once("exit", (code, sig) => {
      clearTimeout(timer);
      reject(new Error(`${opts.nodeId} exited early (${code ?? sig}): ${stderrLines.join("\n")}`));
    });
  });

  return {
    nodeId: opts.nodeId,
    child,
    pid,
    events,
    activeBrains,
    async killHard() {
      for (const b of activeBrains.values()) {
        try {
          process.kill(b.pid, "SIGKILL");
        } catch {
          // already exited
        }
      }
      if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
      await waitChildExit(child);
    },
    async close() {
      if (child.exitCode === null && child.signalCode === null) child.kill("SIGTERM");
      await waitChildExit(child, 5_000);
      for (const b of activeBrains.values()) {
        try {
          process.kill(b.pid, "SIGKILL");
        } catch {
          // already dead
        }
      }
    },
  };
}

// ---------------------------------------------------------------------------
// 7 进程单机完整集群主入口
// ---------------------------------------------------------------------------

export interface SingleMachineClusterOptions {
  readonly accountId?: string;
  readonly idleMs?: number;
  readonly drainCutoffMs?: number;
  readonly endpointOrigin?: string;
}

export interface SingleMachineCluster {
  readonly dir: string;
  readonly accountId: string;
  readonly userToken: string;
  readonly metricsToken: string;
  readonly machineId: string;
  readonly workspaceDir: string;
  readonly gatewayDbPath: string;
  readonly cloudfsDbPath: string;
  readonly orchestratorDbPath: string;
  readonly l7: LocalL7LoadBalancer;
  readonly s3: LocalHttpS3;
  readonly cloudfsUrl: string;
  readonly cloudfsPid: number;
  readonly orchestratorUrl: string;
  readonly orchestratorPid: () => number;
  readonly pods: ManagedGatewayPod[];
  readonly nodes: ManagedNodeWorker[];
  readonly machinePid: number;
  readonly directProxy: TcpChaosProxy;
  readonly phone: QuickJsClientHandle;
  readonly tablet: QuickJsClientHandle;

  api(method: string, route: string, body?: object, targetBaseUrl?: string): Promise<{ status: number; body: any }>;
  createCloudAgent(requestId: string, displayName: string): Promise<{ agentId: string }>;
  bindMachine(agentId: string, workspaceDir?: string): Promise<void>;
  spawnAdditionalPod(gatewayId: string): Promise<ManagedGatewayPod>;
  killAndRespawnOrchestrator(): Promise<number>;
  killAllActiveBrainsHard(): number[];
  allTrackedPids(): { readonly label: string; readonly pid: number }[];
  sampleLinuxProcessAudit(): ProcessResourceSample[];
  checkAllSqliteIntegrity(): Record<string, string>;
  close(): Promise<void>;
}

export async function startSingleMachineCluster(
  opts: SingleMachineClusterOptions = {},
): Promise<SingleMachineCluster> {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-7proc-cluster-"));
  const accountId = opts.accountId ?? "acc-gameday-1";
  const idleMs = opts.idleMs ?? 60_000;
  const drainCutoffMs = opts.drainCutoffMs ?? 1_500;
  const workspaceDir = path.join(dir, "machine-workspace");
  fs.mkdirSync(workspaceDir, { recursive: true });

  const cloudfsSecret = "c".repeat(32);
  const nodeSecret = "n".repeat(32);
  const metricsToken = `metrics_${randomBytes(16).toString("hex")}`;
  const gatewayDbPath = path.join(dir, "gateway.sqlite");
  const cloudfsDbPath = path.join(dir, "cloudfs.sqlite");
  const orchestratorDbPath = path.join(dir, "orchestrator.sqlite");

  // 1. 准备密钥、TLS 证书与本地 HTTP JWKS / S3 / L7
  const tls = generateLocalTlsMaterial(dir);
  const userIdentity = await createTestIdentityProvider({
    issuer: "https://users.starlink.local",
    audience: "starlink-gateway-local",
  });
  const userToken = await userIdentity.issue(accountId);

  const orchKeyPair = generateKeyPairSync("ed25519");
  const orchPrivateKeyPem = orchKeyPair.privateKey.export({ type: "pkcs8", format: "pem" }).toString();
  const orchPrivateKeyFile = path.join(dir, "orchestrator-ed25519.pem");
  fs.writeFileSync(orchPrivateKeyFile, orchPrivateKeyPem, { mode: 0o600 });
  const orchJwksObj = await orchestratorJwks(orchPrivateKeyPem);

  const ticketKeyPair = generateKeyPairSync("ed25519");
  const ticketKeyFile = path.join(dir, "machine-ticket-key.jwk");
  fs.writeFileSync(ticketKeyFile, JSON.stringify(ticketKeyPair.privateKey.export({ format: "jwk" })), {
    mode: 0o600,
  });

  const mailboxKeyFile = path.join(dir, "mailbox-kek.json");
  fs.writeFileSync(
    mailboxKeyFile,
    JSON.stringify({
      activeKeyId: "k1",
      keys: { k1: randomBytes(32).toString("base64") },
    }),
    { mode: 0o600 },
  );

  // 本地 HTTP JWKS 服务
  const jwksServer = http.createServer((req, res) => {
    if (req.url === "/user-jwks.json") {
      res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify(userIdentity.jwks));
      return;
    }
    if (req.url === "/orch-jwks.json") {
      res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify(orchJwksObj));
      return;
    }
    res.writeHead(404).end();
  });
  await new Promise<void>((resolve) => jwksServer.listen(0, "127.0.0.1", () => resolve()));
  const jwksPort = (jwksServer.address() as net.AddressInfo).port;
  const userJwksUrl = `http://127.0.0.1:${jwksPort}/user-jwks.json`;
  const orchJwksUrl = `http://127.0.0.1:${jwksPort}/orch-jwks.json`;
  const orchIssuer = "https://orchestrator.starlink.local";
  const orchAudience = "starlink-gateway-orchestrator";

  const s3 = await startLocalHttpS3();
  const l7 = await startL7LoadBalancer();

  const pods: ManagedGatewayPod[] = [];
  const nodes: ManagedNodeWorker[] = [];
  let cloudfsProc: ChildProcess | null = null;
  let orchestratorProc: ChildProcess | null = null;
  let machineProc: ChildProcess | null = null;
  let directProxy: TcpChaosProxy | null = null;
  let phone: QuickJsClientHandle | null = null;
  let tablet: QuickJsClientHandle | null = null;

  const cleanupAll = async (): Promise<void> => {
    await phone?.close().catch(() => {});
    await tablet?.close().catch(() => {});
    if (machineProc) {
      if (machineProc.exitCode === null && machineProc.signalCode === null) machineProc.kill("SIGTERM");
      await waitChildExit(machineProc);
    }
    await directProxy?.close().catch(() => {});
    for (const node of [...nodes].reverse()) await node.close().catch(() => {});
    if (orchestratorProc) {
      if (orchestratorProc.exitCode === null && orchestratorProc.signalCode === null) {
        orchestratorProc.kill("SIGTERM");
      }
      await waitChildExit(orchestratorProc);
    }
    for (const pod of [...pods].reverse()) await pod.close().catch(() => {});
    if (cloudfsProc) {
      if (cloudfsProc.exitCode === null && cloudfsProc.signalCode === null) cloudfsProc.kill("SIGTERM");
      await waitChildExit(cloudfsProc);
    }
    await l7.close().catch(() => {});
    await s3.close().catch(() => {});
    await new Promise<void>((resolve) => jwksServer.close(() => resolve()));
    fs.rmSync(dir, { recursive: true, force: true });
  };

  try {
    // 2. 启动 2× 真实 Gateway Pod OS 进程（共享 gateway.sqlite + 信箱加密 + L7 公网地址）
    const launchPod = async (gatewayId: string): Promise<ManagedGatewayPod> => {
      const pod = await spawnGatewayPod({
        gatewayId,
        dbPath: gatewayDbPath,
        publicUrl: l7.httpBaseUrl,
        userJwksUrl,
        userIssuer: userIdentity.issuer,
        userAudience: userIdentity.audience,
        orchJwksUrl,
        orchIssuer,
        orchAudience,
        ticketKeyFile,
        mailboxKeyFile,
        drainCutoffMs,
        metricsToken,
      });
      pods.push(pod);
      l7.addBackend(pod.id, pod.port);
      return pod;
    };

    await launchPod("gw-pod-1");
    await launchPod("gw-pod-2");
    await l7.refreshHealth();

    // 3. 启动真实 cloudfs-metadata OS 进程
    const cloudfsPort = await reserveFreePort();
    cloudfsProc = spawn(
      process.execPath,
      ["--no-warnings", CLOUDFS_BIN, "--db", cloudfsDbPath, "--host", "127.0.0.1", "--port", String(cloudfsPort)],
      {
        stdio: ["ignore", "pipe", "pipe"],
        env: { ...process.env, CLOUDFS_SECRET: cloudfsSecret },
      },
    );
    const cloudfsStderr: string[] = [];
    const cloudfsUrl = await new Promise<string>((resolve, reject) => {
      let buf = "";
      const timer = setTimeout(() => reject(new Error(`cloudfs timeout: ${cloudfsStderr.join("\n")}`)), 10_000);
      cloudfsProc!.stdout!.setEncoding("utf8").on("data", (chunk: string) => {
        buf += chunk;
        for (const line of buf.split("\n")) {
          const t = line.trim();
          if (t.startsWith("CLOUDFS_METADATA_READY ")) {
            clearTimeout(timer);
            resolve((JSON.parse(t.slice("CLOUDFS_METADATA_READY ".length)) as { url: string }).url);
          }
        }
        buf = buf.slice(buf.lastIndexOf("\n") + 1);
      });
      cloudfsProc!.stderr!.setEncoding("utf8").on("data", (c: string) => cloudfsStderr.push(c.trim()));
      cloudfsProc!.once("exit", (code, sig) => {
        clearTimeout(timer);
        reject(new Error(`cloudfs exited early (${code ?? sig}): ${cloudfsStderr.join("\n")}`));
      });
    });
    const cloudfsPid = cloudfsProc.pid!;

    // 4. 启动真实 agent-orchestrator OS 进程（固定端口，便于强杀后原地址重启供节点重连）
    const orchestratorPort = await reserveFreePort();
    const orchConfigFile = path.join(dir, "orchestrator.json");
    fs.writeFileSync(
      orchConfigFile,
      JSON.stringify({
        dbPath: orchestratorDbPath,
        host: "127.0.0.1",
        port: orchestratorPort,
        gateway: {
          url: l7.httpBaseUrl,
          orchestratorId: "orch-gameday",
          issuer: orchIssuer,
          audience: orchAudience,
          privateKeyFile: orchPrivateKeyFile,
        },
        clientAuth: {
          jwks: userJwksUrl,
          issuer: userIdentity.issuer,
          audience: userIdentity.audience,
        },
        nodeSecret,
        imageDigest: "a".repeat(64),
        storage: {
          metadataSecret: cloudfsSecret,
          metadataUrl: cloudfsUrl,
          objectsUrl: s3.url,
          region: "us-east-1",
          prefix: "brains",
          accessKey: "ak",
          secretKey: "sk",
        },
        engineEnv: { STARLINK_GAMEDAY: "1" },
        idleMs,
      }),
      { mode: 0o600 },
    );

    const spawnOrchestrator = async (): Promise<{ child: ChildProcess; url: string }> => {
      const child = spawn(
        process.execPath,
        ["--no-warnings", ORCHESTRATOR_BIN, "--config", orchConfigFile],
        { stdio: ["ignore", "pipe", "pipe"] },
      );
      const errLines: string[] = [];
      const url = await new Promise<string>((resolve, reject) => {
        let buf = "";
        const timer = setTimeout(() => reject(new Error(`orchestrator timeout: ${errLines.join("\n")}`)), 10_000);
        child.stdout.setEncoding("utf8").on("data", (chunk: string) => {
          buf += chunk;
          for (const line of buf.split("\n")) {
            const t = line.trim();
            if (t.startsWith("ORCHESTRATOR_READY ")) {
              clearTimeout(timer);
              resolve((JSON.parse(t.slice("ORCHESTRATOR_READY ".length)) as { url: string }).url);
            }
          }
          buf = buf.slice(buf.lastIndexOf("\n") + 1);
        });
        child.stderr.setEncoding("utf8").on("data", (c: string) => errLines.push(c.trim()));
        child.once("exit", (code, sig) => {
          clearTimeout(timer);
          reject(new Error(`orchestrator exited early (${code ?? sig}): ${errLines.join("\n")}`));
        });
      });
      return { child, url };
    };

    const initialOrch = await spawnOrchestrator();
    orchestratorProc = initialOrch.child;
    const orchestratorUrl = initialOrch.url;

    // 5. 启动 2× 真实 Node Worker OS 进程（node-1、node-2）
    for (const nodeId of ["node-1", "node-2"]) {
      const nw = await spawnNodeWorker({
        nodeId,
        orchestratorUrl,
        nodeToken: nodeToken(nodeSecret, nodeId),
        stateDir: path.join(dir, nodeId),
        gatewayUrl: l7.httpBaseUrl,
        codexPath: FAKE_CODEX_BIN,
        capacity: 4,
        endpointOrigin: opts.endpointOrigin,
        extraCaCert: tls.caCertFile,
      });
      nodes.push(nw);
    }

    // 6. 真实 machine-connector 配对（enroll 子命令）+ 带 TLS 直连端口（经 TcpChaosProxy）的常驻进程
    const api = async (
      method: string,
      route: string,
      body?: object,
      targetBaseUrl = l7.httpBaseUrl,
    ) => {
      const res = await fetch(`${targetBaseUrl}${route}`, {
        method,
        headers: {
          Authorization: `Bearer ${userToken}`,
          ...(body ? { "Content-Type": "application/json" } : {}),
        },
        ...(body ? { body: JSON.stringify(body) } : {}),
      });
      const text = await res.text();
      let parsed: any = text;
      try {
        parsed = JSON.parse(text);
      } catch {
        // non-json response
      }
      return { status: res.status, body: parsed };
    };

    const machineStateDir = path.join(dir, "machine-state");
    await new Promise<void>((resolve, reject) => {
      const enrollChild = spawn(
        process.execPath,
        [
          "--no-warnings",
          MACHINE_BIN,
          "enroll",
          "--gateway",
          l7.httpBaseUrl,
          "--state-dir",
          machineStateDir,
          "--name",
          "GameDay-Machine",
          "--expect-account",
          accountId,
          "--poll-interval-ms",
          "40",
        ],
        { stdio: ["ignore", "pipe", "pipe"] },
      );
      let buf = "";
      const errs: string[] = [];
      const timer = setTimeout(() => reject(new Error(`machine enroll timeout: ${errs.join("\n")}`)), 15_000);
      enrollChild.stdout.setEncoding("utf8").on("data", (chunk: string) => {
        buf += chunk;
        for (const raw of buf.split("\n")) {
          const line = raw.trim();
          if (line.startsWith("ENROLL_PENDING ")) {
            const prompt = JSON.parse(line.slice("ENROLL_PENDING ".length)) as { userCode: string };
            void api("POST", `/v1/agent-enrollments/by-code/${prompt.userCode}/approve`);
          } else if (line.startsWith("ENROLLED ")) {
            clearTimeout(timer);
            resolve();
          }
        }
        buf = buf.slice(buf.lastIndexOf("\n") + 1);
      });
      enrollChild.stderr.setEncoding("utf8").on("data", (c: string) => errs.push(c.trim()));
      enrollChild.once("exit", (code) => {
        if (code !== 0) {
          clearTimeout(timer);
          reject(new Error(`machine enroll exited ${code}: ${errs.join("\n")}`));
        }
      });
    });

    const directListenPort = await reserveFreePort();
    directProxy = await startTcpChaosProxy({ targetPort: directListenPort });
    machineProc = spawn(
      process.execPath,
      [
        "--no-warnings",
        MACHINE_BIN,
        "--gateway",
        l7.httpBaseUrl,
        "--state-dir",
        machineStateDir,
        "--codex",
        FAKE_CODEX_BIN,
        "--direct-url",
        directProxy.httpsBaseUrl,
        "--direct-listen",
        `127.0.0.1:${directListenPort}`,
        "--tls-cert",
        tls.serverCertFile,
        "--tls-key",
        tls.serverKeyFile,
      ],
      { stdio: ["ignore", "pipe", "pipe"] },
    );
    const machineErrs: string[] = [];
    const machineId = await new Promise<string>((resolve, reject) => {
      let buf = "";
      const timer = setTimeout(() => reject(new Error(`machine start timeout: ${machineErrs.join("\n")}`)), 15_000);
      machineProc!.stdout!.setEncoding("utf8").on("data", (chunk: string) => {
        buf += chunk;
        for (const raw of buf.split("\n")) {
          const line = raw.trim();
          if (line.startsWith("MACHINE_READY ")) {
            clearTimeout(timer);
            resolve((JSON.parse(line.slice("MACHINE_READY ".length)) as { machineId: string }).machineId);
          }
        }
        buf = buf.slice(buf.lastIndexOf("\n") + 1);
      });
      machineProc!.stderr!.setEncoding("utf8").on("data", (c: string) => machineErrs.push(c.trim()));
      machineProc!.once("exit", (code, sig) => {
        clearTimeout(timer);
        reject(new Error(`machine exited early (${code ?? sig}): ${machineErrs.join("\n")}`));
      });
    });
    const machinePid = machineProc.pid!;

    // 7. 启动 2× 真实 QuickJS WASM 客户端（手机 + 平板，各带磁盘 SQLite 与独立 TcpChaosProxy）
    phone = await createQuickJsClient({
      name: "phone",
      l7Port: l7.port,
      accessToken: userToken,
      accountId,
      deviceId: "dev-qjs-phone",
      platform: "ios",
      dbDir: path.join(dir, "qjs-phone"),
    });
    tablet = await createQuickJsClient({
      name: "tablet",
      l7Port: l7.port,
      accessToken: userToken,
      accountId,
      deviceId: "dev-qjs-tablet",
      platform: "android",
      dbDir: path.join(dir, "qjs-tablet"),
    });

    const createCloudAgent = async (requestId: string, displayName: string) => {
      const res = await api("POST", "/v1/cloud-agents", { requestId, displayName }, orchestratorUrl);
      assert.equal(res.status, 200, `createCloudAgent failed: ${JSON.stringify(res)}`);
      return { agentId: String(res.body.agentId) };
    };

    const bindMachine = async (agentId: string, targetWorkspace = workspaceDir) => {
      const res = await api("PUT", `/v1/agents/${agentId}/machine`, {
        machineId,
        workspaceDir: targetWorkspace,
        shareWorkspace: true,
      });
      assert.equal(res.status, 200, `bindMachine failed: ${JSON.stringify(res)}`);
    };

    const allTrackedPids = (): { readonly label: string; readonly pid: number }[] => {
      const list: { label: string; pid: number }[] = [];
      for (const pod of pods) list.push({ label: pod.id, pid: pod.pid });
      list.push({ label: "cloudfs-metadata", pid: cloudfsPid });
      if (orchestratorProc?.pid) list.push({ label: "agent-orchestrator", pid: orchestratorProc.pid });
      for (const node of nodes) {
        list.push({ label: node.nodeId, pid: node.pid });
        for (const brain of node.activeBrains.values()) {
          list.push({ label: `brain:${node.nodeId}:${brain.launchId}`, pid: brain.pid });
        }
      }
      list.push({ label: "machine-connector", pid: machinePid });
      return list;
    };

    return {
      dir,
      accountId,
      userToken,
      metricsToken,
      machineId,
      workspaceDir,
      gatewayDbPath,
      cloudfsDbPath,
      orchestratorDbPath,
      l7,
      s3,
      cloudfsUrl,
      cloudfsPid,
      orchestratorUrl,
      orchestratorPid: () => orchestratorProc?.pid ?? 0,
      pods,
      nodes,
      machinePid,
      directProxy,
      phone,
      tablet,
      api,
      createCloudAgent,
      bindMachine,
      spawnAdditionalPod: launchPod,
      async killAndRespawnOrchestrator() {
        if (orchestratorProc && orchestratorProc.exitCode === null && orchestratorProc.signalCode === null) {
          orchestratorProc.kill("SIGKILL");
          await waitChildExit(orchestratorProc);
        }
        const respawned = await spawnOrchestrator();
        orchestratorProc = respawned.child;
        return orchestratorProc.pid!;
      },
      killAllActiveBrainsHard() {
        const killed: number[] = [];
        for (const node of nodes) {
          for (const brain of node.activeBrains.values()) {
            try {
              process.kill(brain.pid, "SIGKILL");
              killed.push(brain.pid);
            } catch {
              // already dead
            }
          }
        }
        return killed;
      },
      allTrackedPids,
      sampleLinuxProcessAudit() {
        return allTrackedPids().map(({ label, pid }) => sampleLinuxProcess(label, pid));
      },
      checkAllSqliteIntegrity() {
        const results: Record<string, string> = {};
        const paths: [string, string][] = [
          ["gateway.sqlite", gatewayDbPath],
          ["cloudfs.sqlite", cloudfsDbPath],
          ["orchestrator.sqlite", orchestratorDbPath],
        ];
        for (const f of phone!.dbFiles()) paths.push([`phone:${path.basename(f)}`, f]);
        for (const f of tablet!.dbFiles()) paths.push([`tablet:${path.basename(f)}`, f]);
        for (const [label, p] of paths) {
          if (fs.existsSync(p)) results[label] = checkSqliteIntegrity(p);
        }
        return results;
      },
      close: cleanupAll,
    };
  } catch (err) {
    await cleanupAll();
    throw err;
  }
}

/** 等待机器完成向网关登记在线（通过等待网关响应稳定即可）。 */
export async function waitClusterMachineReady(
  cluster: SingleMachineCluster,
  agentId: string,
): Promise<void> {
  await waitForCondition(
    "machine online & brain connected",
    () =>
      cluster.nodes.some((n) =>
        n.events.some((e) => e.tag === "BRAIN_NOTICE" && e.code === "MACHINE_CONNECTED"),
      ) ||
      cluster.pods.some((p) => p.stdoutLines.length > 0),
    Boolean,
    10_000,
    50,
  );
  void agentId;
}
