/**
 * 直连入口（规范 §6.7 第 3 点）：大脑不经网关，直接连到这台机器。
 *
 * 每条连接包装成与中转相同的流，交给同一段准入代码，因此两条路径的票据、围栏与执行进程完全一致。
 * 证书轮换定时器与每条连接的超时截止线均由 `Effect` `Scope` + `FiberHandle` 托管，
 * 关闭服务或连接断开时自动中断，无手工 `cancelDeadline` 与孤儿定时器。
 */
import * as fs from "node:fs";
import * as http from "node:http";
import * as https from "node:https";
import type { Socket } from "node:net";

import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FiberHandle from "effect/FiberHandle";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Scope from "effect/Scope";

import {
  CODEX_VERSION_HEADER,
  ENDPOINT_STREAM_LIMITS,
  forwardableHeaders,
  machineConnectPath,
  type EndpointResponseHead,
} from "@starlink/gateway-contracts";
import type { Platform } from "@starlink/platform";
import { formatRawHttpResponseHead } from "@starlink/platform/httpSecurity";
import type { LocalRequestHead } from "@starlink/tunnel-forward/localEndpoint";
import type { InboundTunnelStream } from "@starlink/tunnel-forward/transport";

export interface DirectListenOptions {
  /** 大脑使用的地址，由机器报告给网关。 */
  readonly publicUrl: string;
  readonly host: string;
  readonly port: number;
  /** 不提供时只能监听回环地址，由本机的反向代理负责 TLS。 */
  readonly tls?: { readonly certFile: string; readonly keyFile: string };
}

const MAX_CONNECTIONS = 256;
const HEADERS_TIMEOUT_MS = 10_000;
/** 升级未通过验票前的短截止线，防未认证连接长期占满 256 个连接槽位。 */
const ADMISSION_TIMEOUT_MS = 10_000;
const KEEP_ALIVE_MS = 30_000;
/** 拒绝之后等对端读完原因的短暂宽限。 */
const REFUSAL_LINGER_MS = 1_000;
const CERT_RELOAD_MS = 60 * 60_000;

const isLoopback = (host: string): boolean => ["127.0.0.1", "::1", "localhost"].includes(host);

export async function startDirectServer(opts: Pick<Platform, "timers" | "network"> & {
  readonly listen: DirectListenOptions;
  readonly machineId: string;
  readonly onStream: (stream: InboundTunnelStream, head: LocalRequestHead) => void;
  readonly onNotice?: (notice: { readonly code: string; readonly message: string }) => void;
}): Promise<{ readonly port: number; readonly close: () => Promise<void> }> {
  const { timers, network } = opts;
  const { host, port, tls } = opts.listen;
  if (!tls && !isLoopback(host)) {
    throw new Error("Direct connections need --tls-cert and --tls-key unless listening on loopback");
  }
  const notFound: http.RequestListener = (_req, res) => void res.writeHead(404).end();
  const loadCertificate = (files: NonNullable<typeof tls>) => {
    if (process.platform !== "win32" && (fs.statSync(files.keyFile).mode & 0o077) !== 0) {
      throw new Error(`${files.keyFile} holds TLS private key and must not be accessible to other users (chmod 600)`);
    }
    return {
      cert: fs.readFileSync(files.certFile),
      key: fs.readFileSync(files.keyFile),
    };
  };
  const secure = tls && https.createServer(loadCertificate(tls), notFound);
  const server: http.Server | https.Server = secure ?? http.createServer(notFound);
  server.maxConnections = MAX_CONNECTIONS;
  server.headersTimeout = HEADERS_TIMEOUT_MS;

  const runtime = ManagedRuntime.make(Layer.succeed(Clock.Clock, timers.clock));
  const serverScope = Scope.makeUnsafe();
  let closingServer = false;

  // 证书会定期更换；为此重启会结束正在执行的命令，所以原地重新读取。
  if (tls && secure) {
    const reloadLoop = Effect.forever(
      Effect.andThen(
        Effect.sleep(`${CERT_RELOAD_MS} millis`),
        Effect.sync(() => {
          try {
            secure.setSecureContext(loadCertificate(tls));
          } catch (err) {
            opts.onNotice?.({ code: "TLS_CERTIFICATE_RELOAD_FAILED", message: String(err) });
          }
        }),
      ),
    );
    runtime.runSync(Effect.forkIn(reloadLoop, serverScope));
  }

  const sockets = new Set<Socket>();
  const onUpgrade = (req: http.IncomingMessage, raw: unknown, first: Buffer): void => {
    const socket = raw as Socket;
    if (closingServer) {
      socket.destroy();
      return;
    }
    const connScope = Scope.forkUnsafe(serverScope);
    const deadlineHandle = runtime.runSync(Scope.provide(connScope)(FiberHandle.make<void, never>()));

    const armDeadline = (ms: number): void => {
      if (closingServer) return;
      runtime.runFork(
        FiberHandle.run(
          deadlineHandle,
          Effect.andThen(
            Effect.sleep(`${ms} millis`),
            Effect.sync(() => {
              if (!socket.destroyed) socket.destroy();
            }),
          ),
        ),
      );
    };

    const closeConnScope = (): void => {
      if (closingServer) return;
      void runtime.runPromise(Scope.close(connScope, Exit.void)).catch(() => {});
    };

    runtime.runSync(
      Scope.provide(connScope)(
        Effect.acquireRelease(
          Effect.sync(() => {
            sockets.add(socket);
            socket.on("error", () => {});
            socket.setKeepAlive(true, KEEP_ALIVE_MS);
            socket.once("close", closeConnScope);
          }),
          () =>
            Effect.sync(() => {
              sockets.delete(socket);
              socket.off("close", closeConnScope);
              if (!socket.destroyed) socket.destroy();
            }),
        ),
      ),
    );

    // 验票通过前仅给予短截止线，通过 101 后才升级为流最大生命周期。
    armDeadline(ADMISSION_TIMEOUT_MS);

    if (req.method !== "GET") {
      socket.end(
        formatRawHttpResponseHead(405, "Method Not Allowed", { Connection: "close" }),
        () => socket.destroy(),
      );
      return;
    }
    if (typeof req.headers.upgrade !== "string" || req.headers.upgrade.toLowerCase() !== "websocket") {
      socket.end(
        formatRawHttpResponseHead(400, "Bad Request", { Connection: "close" }),
        () => socket.destroy(),
      );
      return;
    }
    if (req.url !== machineConnectPath(opts.machineId)) {
      socket.end(
        formatRawHttpResponseHead(404, "Not Found", { Connection: "close" }),
        () => socket.destroy(),
      );
      return;
    }
    if (first.byteLength > 0) socket.unshift(first);
    const head: LocalRequestHead = {
      method: "GET",
      path: "/",
      headers: forwardableHeaders(
        req.headers,
        (name) =>
          name === "authorization" ||
          name === CODEX_VERSION_HEADER ||
          name.startsWith("sec-websocket-"),
      ),
      upgrade: true,
    };
    const respond = (answer: object): void => {
      const { status, headers } = answer as EndpointResponseHead;
      const accepted = status === 101;
      if (accepted) {
        armDeadline(ENDPOINT_STREAM_LIMITS.MAX_LIFETIME_MS);
      } else {
        armDeadline(REFUSAL_LINGER_MS);
      }
      try {
        const rawHead = formatRawHttpResponseHead(
          status,
          http.STATUS_CODES[status] ?? "",
          accepted
            ? { Connection: "Upgrade", Upgrade: "websocket", ...headers }
            : { Connection: "close", ...headers },
        );
        socket.write(rawHead);
      } catch {
        socket.destroy();
      }
    };
    opts.onStream(Object.assign(socket, { head, respond }), head);
  };

  runtime.runSync(
    Scope.provide(serverScope)(
      Effect.acquireRelease(
        Effect.sync(() => {
          server.on("upgrade", onUpgrade);
        }),
        () =>
          Effect.sync(() => {
            server.off("upgrade", onUpgrade);
          }),
      ),
    ),
  );

  try {
    const boundPort = await network.listen(server, { host, port });
    return {
      port: boundPort,
      close: async () => {
        closingServer = true;
        await runtime.runPromise(
          Effect.gen(function* () {
            yield* Scope.close(serverScope, Exit.void);
            yield* Effect.callback<void>((resume) => {
              server.close(() => resume(Effect.void));
              server.closeAllConnections();
              for (const socket of sockets) socket.destroy();
            });
          }),
        );
        await runtime.dispose();
      },
    };
  } catch (err) {
    closingServer = true;
    await runtime.runPromise(Scope.close(serverScope, Exit.void));
    await runtime.dispose();
    throw err;
  }
}
