/**
 * F.7b — 真实 QuickJS 引擎端到端（E2E）测试：
 *
 * 使用 `esbuild-wasm` 将生产级零 Node 依赖客户端核心（`packages/gateway-client-runtime/core.ts` 与 `driver.ts`）
 * 打包为不依赖任何 Node.js 内置模块的纯 ES2022 IIFE bundle，在真实 `quickjs-emscripten` WASM 引擎中运行，
 * 仅通过最小宿主回调桥接 `ClientSqlite` / `ClientHttp` / `ClientWebSocket` / `setTimeout` 连接到本地真实网关与宿主机。
 *
 * 端到端实测完整协议闭环：
 * 1. 验证 QuickJS 沙箱内 `Buffer` / `process` / `TextEncoder` / `TextDecoder` 全部为 `undefined`；
 * 2. 断网状态下在 QuickJS 内向离线发件箱入队指令（`queued_on_device`）；
 * 3. 断网状态下在 QuickJS 内撤回第二条离线指令（`cancelPendingMailbox` 返回 `true` 且绝不到达网关/宿主机）；
 * 4. 恢复网络后，QuickJS 内 `connectionSupervisor` + `driver` + `outbox` 自动领票建连、排空发件箱并同步 `NOTIFY_DATA`；
 * 5. 宿主机发出在线审批卡，QuickJS 收到审批卡后在线提交 `interaction.resolve`，任务最终收敛到 `"completed"`。
 */
import * as assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import * as esbuild from "esbuild-wasm";
import { getQuickJS, type QuickJSContext, type QuickJSRuntime } from "quickjs-emscripten";
import { WebSocket } from "ws";

import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import { startLiveGatewayServer } from "@starlink/agent-gateway";
import { createTestIdentityProvider, startEnrolledHost, waitForCondition } from "@starlink/gateway-testkit";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT_DIR = path.resolve(__dirname, "..");

/** 把真实 `core.ts` + `driver.ts` 打包成可在零 Node 全局 QuickJS 里执行的 IIFE 代码。 */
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
    ClientRandomId.of({ nextId: () => "qjs-id-" + (++idCounter) }),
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
    platform: "ios",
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
      sourcefile: "quickjs-client-entry.ts",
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
  assert.equal(result.errors.length, 0, `esbuild-wasm 打包失败: ${JSON.stringify(result.errors)}`);
  return result.outputFiles[0]!.text;
}

/** 宿主侧 QuickJS 桥接器：负责驱动定时器、真实 SQLite、真实 HTTP/WS 以及执行微任务队列。 */
function installQuickJsHostBridge(
  rt: QuickJSRuntime,
  vm: QuickJSContext,
  opts: {
    readonly isNetworkBlocked: () => boolean;
  },
) {
  const activeTimers = new Map<number, ReturnType<typeof setTimeout>>();
  const dbs = new Map<number, DatabaseSync>();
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
        throw new Error(`QuickJS 未捕获异步异常: ${JSON.stringify(dumped)}`);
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
      throw new Error(`QuickJS 回调异常 (${expr.slice(0, 80)}): ${JSON.stringify(err)}`);
    }
    res.value.dispose();
    pumpJobs();
  };

  // 1. Timer 桥接（供 Effect Clock / sleep / 重连退避使用）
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

  // 2. 同步 SQLite 桥接（与真实原生客户端通过 SQLite C API 同步调用完全同构）
  setGlobalFn("__host_db_open", (dbDir: string, scopeName: string) => {
    const id = nextDbId++;
    const db = dbDir
      ? new DatabaseSync(path.join(dbDir, `${scopeName}.sqlite`))
      : new DatabaseSync(":memory:");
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

  // 3. HTTP 桥接（受断网开关控制）
  setGlobalFn("__host_http_fetch", (reqId: number, url: string, method: string, headersJson: string, body: string) => {
    if (opts.isNetworkBlocked()) {
      setTimeout(() => {
        evalCall(`globalThis.__qjs_on_http(${reqId}, false, 0, "", "OFFLINE_NETWORK_BLOCKED")`);
      }, 1);
      return;
    }
    const headers = JSON.parse(headersJson) as Record<string, string>;
    void fetch(url, {
      method,
      headers,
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
      });
  });

  // 4. WebSocket 桥接（受断网开关控制）
  setGlobalFn("__host_ws_open", (wsId: number, url: string) => {
    if (opts.isNetworkBlocked()) {
      setTimeout(() => {
        evalCall(`globalThis.__qjs_on_ws(${wsId}, "error", "OFFLINE_NETWORK_BLOCKED", "")`);
        evalCall(`globalThis.__qjs_on_ws(${wsId}, "close", 1006, "OFFLINE")`);
      }, 1);
      return;
    }
    const ws = new WebSocket(url);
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

  const callAsync = async <T = unknown>(method: string, args: unknown[] = []): Promise<T> => {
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

    const deadline = Date.now() + 10_000;
    while (Date.now() < deadline) {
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
    throw new Error(`QuickJS 异步调用超时: ${method}`);
  };

  const callSync = <T = unknown>(method: string, args: unknown[] = []): T => {
    pumpJobs();
    const res = vm.evalCode(
      `globalThis.__qjs_sync(${JSON.stringify(method)}, ${JSON.stringify(JSON.stringify(args))})`,
    );
    if (res.error) {
      const e = vm.dump(res.error);
      res.error.dispose();
      throw new Error(`QuickJS 同步调用失败 (${method}): ${JSON.stringify(e)}`);
    }
    const raw = vm.dump(res.value) as string;
    res.value.dispose();
    return JSON.parse(raw) as T;
  };

  return {
    pumpJobs,
    callAsync,
    callSync,
    dispose: () => {
      disposed = true;
      for (const t of activeTimers.values()) clearTimeout(t);
      activeTimers.clear();
      for (const ws of sockets.values()) ws.terminate();
      sockets.clear();
      for (const db of dbs.values()) db.close();
      dbs.clear();
    },
  };
}

test("F.7b：真实 QuickJS 引擎运行打包后的 core.ts + driver.ts，跑通离线入队、断网撤回、重连同步与在线审批完整 E2E", async () => {
  const bundleCode = await buildQuickJsClientBundle();
  const quickjs = await getQuickJS();
  const rt = quickjs.newRuntime();
  const vm = rt.newContext();

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-quickjs-e2e-"));
  const idp = await createTestIdentityProvider();
  const gateway = await startLiveGatewayServer({
    clientAuthenticator: makeJwtClientAuthenticator(idp),
  });

  const startedRuns: string[] = [];
  const pendingApprovalByRun = new Map<
    string,
    { readonly conversationId: string; readonly runAttemptId: string; readonly interactionId: string }
  >();
  let hostHandle!: Awaited<ReturnType<typeof startEnrolledHost>>;

  hostHandle = await startEnrolledHost(gateway, {
    accountId: "acc-qjs",
    agentId: "ag-qjs",
    dbPath: path.join(tmpDir, "host.sqlite"),
    workspaceDir: tmpDir,
    customProvider: {
      startTurn: ({ runId, runAttemptId }) => {
        const conversationId = "cv-qjs-1";
        startedRuns.push(runId);
        // 模拟需要在线审批的工具调用，触发真实 interaction_requested 审批卡
        const interactionId = `ix-${runId}`;
        pendingApprovalByRun.set(runId, { conversationId, runAttemptId, interactionId });
        hostHandle.kernel.reportFromProviderIfRunCurrent({
          reportId: `rep-start-${runId}`,
          conversationId,
          runId,
          runAttemptId,
          mutation: { kind: "turn_started" },
          nowMs: Date.now(),
        });
        hostHandle.kernel.reportFromProviderIfRunCurrent({
          reportId: `rep-ask-${runId}`,
          conversationId,
          runId,
          runAttemptId,
          mutation: {
            kind: "interaction_requested",
            itemId: `card-${runId}`,
            interactionId,
            promptPreview: "允许 QuickJS 测试执行？",
            options: [
              { id: "allow", label: "允许", effect: "grant" },
              { id: "deny", label: "拒绝", effect: "deny" },
            ],
          },
          nowMs: Date.now(),
        });
      },
      interruptTurn: () => {},
      applyDecision: ({ runId, optionId }) => {
        const info = pendingApprovalByRun.get(runId);
        if (!info) return;
        hostHandle.kernel.reportFromProviderIfRunCurrent({
          reportId: `rep-fin-${runId}`,
          conversationId: info.conversationId,
          runId,
          runAttemptId: info.runAttemptId,
          mutation: {
            kind: "turn_finished",
            outcome: optionId === "allow" ? "completed" : "interrupted",
            textPreview: `approved-in-quickjs:${optionId}`,
          },
          nowMs: Date.now(),
        });
      },
      abortStartingTurn: () => ({ outcome: "terminated" }),
      inspectTurnAfterCrash: () => ({ status: "unknown" }),
    },
  });

  let networkBlocked = true;
  const bridge = installQuickJsHostBridge(rt, vm, {
    isNetworkBlocked: () => networkBlocked,
  });

  try {
    // 加载打包后的零 Node 客户端核心到真实 QuickJS 引擎
    const loaded = vm.evalCode(bundleCode, "gateway-client-runtime.bundle.js");
    if (loaded.error) {
      const err = vm.dump(loaded.error);
      loaded.error.dispose();
      throw new Error(`QuickJS 加载打包产物失败: ${JSON.stringify(err)}`);
    }
    loaded.value.dispose();
    bridge.pumpJobs();

    // 1. 强断言：QuickJS 沙箱内确实没有任何 Node.js 专属全局对象
    const envCheckHandle = vm.evalCode("JSON.stringify(globalThis.__QJS_ENV_CHECK)");
    assert.ok(!envCheckHandle.error);
    const envCheck = JSON.parse(vm.dump(envCheckHandle.value) as string) as Record<string, boolean>;
    envCheckHandle.value.dispose();
    assert.deepEqual(envCheck, {
      hasBuffer: false,
      hasProcess: false,
      hasTextEncoder: false,
      hasTextDecoder: false,
    });

    // 启动 QuickJS 内的真实 SDK 实例（断网状态）
    const token = await idp.issue("acc-qjs");
    const bootRes = vm.evalCode(
      `globalThis.__qjs_boot_sdk(${JSON.stringify(
        JSON.stringify({
          gatewayHttpBaseUrl: gateway.httpBaseUrl,
          gatewayWsBaseUrl: gateway.wsBaseUrl,
          accessToken: token,
          accountId: "acc-qjs",
          deviceId: "qjs-phone-1",
          dbDir: tmpDir,
        }),
      )})`,
    );
    assert.ok(!bootRes.error, bootRes.error ? JSON.stringify(vm.dump(bootRes.error)) : "");
    bootRes.value.dispose();
    bridge.pumpJobs();

    // 2. 离线发件箱入队（conversation.create + turn.submit #1 + turn.submit #2）
    const rCreate = await bridge.callAsync<{ delivery: string }>("submitMailboxCommand", [
      {
        agentId: "ag-qjs",
        clientCommandId: "qjs-create-1",
        command: {
          kind: "conversation.create",
          conversationId: "cv-qjs-1",
          title: "QuickJS E2E",
          nowMs: Date.now(),
        },
      },
    ]);
    assert.equal(rCreate.delivery, "queued_on_device");

    const rSubmit1 = await bridge.callAsync<{ delivery: string }>("submitMailboxCommand", [
      {
        agentId: "ag-qjs",
        clientCommandId: "qjs-turn-1",
        command: {
          kind: "turn.submit",
          conversationId: "cv-qjs-1",
          runId: "run-qjs-1",
          userItemId: "u-qjs-1",
          assistantItemId: "a-qjs-1",
          promptText: "offline queued task 1",
          nowMs: Date.now(),
        },
      },
    ]);
    assert.equal(rSubmit1.delivery, "queued_on_device");

    const rSubmit2 = await bridge.callAsync<{ delivery: string }>("submitMailboxCommand", [
      {
        agentId: "ag-qjs",
        clientCommandId: "qjs-turn-2-cancel",
        command: {
          kind: "turn.submit",
          conversationId: "cv-qjs-1",
          runId: "run-qjs-2-cancel",
          userItemId: "u-qjs-2",
          assistantItemId: "a-qjs-2",
          promptText: "should be withdrawn offline",
          nowMs: Date.now(),
        },
      },
    ]);
    assert.equal(rSubmit2.delivery, "queued_on_device");

    // 3. 断网撤回第二条指令
    const withdrawn = await bridge.callAsync<boolean>("cancelPendingMailbox", [
      "ag-qjs",
      "qjs-turn-2-cancel",
    ]);
    assert.equal(withdrawn, true, "未发出的离线指令在 QuickJS 中必须可直接撤回");

    const snapOffline = bridge.callSync<{ outbox: Array<{ clientCommandId: string; status: string }> }>(
      "getSnapshot",
    );
    assert.deepEqual(
      snapOffline.outbox.map((e) => e.clientCommandId),
      ["qjs-create-1", "qjs-turn-1"],
      "撤回后发件箱只保留前两条待发指令",
    );

    // 4. 恢复网络：QuickJS 自动连接网关、排空离线发件箱并收到宿主机下发的审批卡
    networkBlocked = false;
    await bridge.callAsync("connect");
    await bridge.callAsync("syncAgent", ["ag-qjs"]);

    await waitForCondition(
      "QuickJS 重连后排空发件箱并收到宿主机审批卡",
      async () => {
        bridge.pumpJobs();
        await bridge.callAsync("syncAgent", ["ag-qjs"]).catch(() => {});
        await bridge.callAsync("loadTimelineRange", ["ag-qjs", "cv-qjs-1", 1, 20]).catch(() => {});
        const items = bridge.callSync<Array<{ itemId: string; payload: { kind: string; status?: string } }>>(
          "getTimelineItems",
          ["ag-qjs", "cv-qjs-1"],
        );
        return items.find((it) => it.itemId === "card-run-qjs-1");
      },
      (card) => card !== undefined && card.payload.kind === "interaction_card",
      10_000,
    );

    // 确认被断网撤回的第二条任务从未到达宿主机执行器
    assert.deepEqual(startedRuns, ["run-qjs-1"], "断网撤回的任务绝不得在重连后被执行");

    // 5. 在 QuickJS 内提交在线审批（interaction.resolve），验证任务收敛到 completed
    await bridge.callAsync("submitMailboxCommand", [
      {
        agentId: "ag-qjs",
        clientCommandId: "qjs-approve-1",
        command: {
          kind: "interaction.resolve",
          conversationId: "cv-qjs-1",
          itemId: "card-run-qjs-1",
          interactionId: "ix-run-qjs-1",
          optionId: "allow",
          deviceId: "qjs-phone-1",
          nowMs: Date.now(),
        },
      },
    ]);

    const finalReply = await waitForCondition(
      "QuickJS 在线审批后观察到任务完成",
      async () => {
        bridge.pumpJobs();
        await bridge.callAsync("syncAgent", ["ag-qjs"]).catch(() => {});
        await bridge.callAsync("loadTimelineRange", ["ag-qjs", "cv-qjs-1", 1, 20]).catch(() => {});
        const items = bridge.callSync<
          Array<{ itemId: string; payload: { kind: string; status?: string; textPreview?: string } }>
        >("getTimelineItems", ["ag-qjs", "cv-qjs-1"]);
        return items.find((it) => it.itemId === "a-qjs-1")?.payload;
      },
      (p) => p?.kind === "assistant_message" && p.status === "completed",
      10_000,
    );
    assert.equal(finalReply?.textPreview, "approved-in-quickjs:allow");

    await bridge.callAsync("close");
  } finally {
    bridge.dispose();
    vm.dispose();
    rt.dispose();
    await hostHandle.close();
    await gateway.close();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});
