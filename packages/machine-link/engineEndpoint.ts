/**
 * 大脑一侧：在本机回环上给引擎提供一个 `exec-server` 地址（规范 §6.7 第 3 点）。
 *
 * 引擎每建立一条连接，这里就领一张新票据、选一条路（直连优先，其次经网关中转）连到机器，然后原样转发字节。断线后由引擎自己重连并接续会话。
 * 机器连不上时明确失败，绝不在大脑里代为执行；引擎始终接触不到票据。
 *
 * 每条入站升级、重试退避、直连→中转回退与底层 HTTP 拨号超时全部由 `Effect.scoped` + `Effect.acquireRelease` +
 * `FiberSet` + `FiberHandle` 托管，对端断连或端点关闭时零残留 socket 与定时器。
 */
import { randomBytes } from "node:crypto";
import * as dns from "node:dns";
import * as http from "node:http";
import * as https from "node:https";
import type { LookupFunction, Socket } from "node:net";

import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FiberSet from "effect/FiberSet";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Option from "effect/Option";
import * as Scope from "effect/Scope";

import {
  CODEX_VERSION_HEADER,
  ProtocolInvariantError,
  forwardableHeaders,
  gatewayAudience,
  isBlockedDirectIp,
  isLoopbackOrigin,
  machineConnectPath,
  machineDirectOrigin,
  type EndpointHeaders,
  type MachineTicketGrant,
} from "@starlink/gateway-contracts";
import type { Platform } from "@starlink/platform";
import { formatRawHttpResponseHead } from "@starlink/platform/httpSecurity";
import { exponentialBackoffSchedule, makeBackoffStepper } from "@starlink/platform/schedules";
import { safeParseJsonText } from "@starlink/platform/wireSchemas";

/** 直连多久没有建立就改走中转；建立之后，等答复的时间与中转相同。 */
const DIRECT_CONNECT_TIMEOUT_MS = 1_000;
const RESPONSE_TIMEOUT_MS = 20_000;
const MAX_ERROR_BYTES = 4 * 1024;
/** 引擎断线后约每 100ms 重试一次；机器迟迟不在线时替它放慢，免得反复领票。 */
const RETRY_BASE_MS = 100;
const RETRY_MAX_MS = 2_000;
const SAFE_REASON_CODE = /^[A-Z0-9_]{1,64}$/;

/** 为直连拨号构造防 DNS 重绑定的 lookup：每次建连前对所有解析出的落地 IP 执行最严封禁校验。 */
export function makeSafeDirectLookup(opts: {
  readonly allowLoopback: boolean;
  readonly allowPrivate?: boolean;
  readonly resolver?: typeof dns.lookup;
}): LookupFunction {
  const resolver = opts.resolver ?? dns.lookup;
  return (hostname, options, callback) => {
    const cb = typeof options === "function" ? options : callback;
    const lookupOpts =
      typeof options === "function" ? { all: true as const } : { ...options, all: true as const };
    resolver(hostname, lookupOpts, (err, addresses) => {
      if (err) {
        (cb as (e: NodeJS.ErrnoException | null) => void)(err);
        return;
      }
      const list = Array.isArray(addresses) ? addresses : [];
      if (list.length === 0) {
        (cb as (e: NodeJS.ErrnoException | null) => void)(
          new Error(`DNS returned no addresses for ${hostname}`) as NodeJS.ErrnoException,
        );
        return;
      }
      for (const entry of list) {
        if (
          isBlockedDirectIp(entry.address, {
            allowLoopback: opts.allowLoopback,
            allowPrivate: opts.allowPrivate ?? false,
          })
        ) {
          (cb as (e: NodeJS.ErrnoException | null) => void)(
            new ProtocolInvariantError(
              "MACHINE_DIRECT_URL_INVALID",
              `Direct host resolved to blocked address ${entry.address}`,
              false,
            ) as unknown as NodeJS.ErrnoException,
          );
          return;
        }
      }
      if (typeof options === "object" && options !== null && options.all) {
        (cb as (e: null, addrs: dns.LookupAddress[]) => void)(null, list);
      } else {
        const first = list[0]!;
        (cb as (e: null, address: string, family: number) => void)(null, first.address, first.family);
      }
    });
  };
}

export type MachineRoute = "direct" | "relay";

export interface EngineEndpoint {
  /** 交给引擎的 `ws://127.0.0.1:…` 地址；路径含随机数，本机其他用户猜不到。 */
  readonly url: string;
  readonly close: () => Promise<void>;
}

const waitSocketClosed = (socket: Socket): Effect.Effect<void> =>
  Effect.callback((resume) => {
    if (socket.destroyed || socket.closed) {
      resume(Effect.void);
      return;
    }
    const onClose = (): void => resume(Effect.void);
    socket.once("close", onClose);
    return Effect.sync(() => {
      socket.off("close", onClose);
    });
  });

export async function startEngineEndpoint(opts: {
  readonly platform: Platform;
  readonly gatewayUrl: string;
  readonly codexVersion: string;
  readonly requestTicket: () => Promise<MachineTicketGrant>;
  /** 引擎只会看到“连不上”，原因从这里报告。 */
  readonly onRefused?: (reason: { readonly code: string; readonly message: string }) => void;
  /** 首次连上，或路径与上次不同。`directFailure`：试过直连但没成的原因。 */
  readonly onConnected?: (via: {
    readonly route: MachineRoute;
    readonly directFailure?: string;
  }) => void;
}): Promise<EngineEndpoint> {
  const { timers, network } = opts.platform;
  const relay = gatewayAudience(opts.gatewayUrl);
  const path = `/${randomBytes(24).toString("base64url")}`;
  const runtime = ManagedRuntime.make(Layer.succeed(Clock.Clock, timers.clock));
  const serverScope = Scope.makeUnsafe();
  const activeConnections = runtime.runSync(
    Scope.provide(serverScope)(FiberSet.make<void, never>()),
  );
  const retryBackoff = runtime.runSync(
    makeBackoffStepper(exponentialBackoffSchedule({ baseMs: RETRY_BASE_MS, maxMs: RETRY_MAX_MS })),
  );

  let failures = 0;
  let lastRefusal = "";
  let lastRoute: MachineRoute | null = null;

  const refuse = (engine: Socket, { status, code, message }: Unreachable): void => {
    if (engine.destroyed) return;
    failures += 1;
    // 同一原因只报告一次，直到连上为止。
    if (code !== lastRefusal) opts.onRefused?.({ code, message });
    lastRefusal = code;
    lastRoute = null;
    const safeCode = SAFE_REASON_CODE.test(code) ? code : "MACHINE_UNREACHABLE";
    engine.end(
      formatRawHttpResponseHead(status, safeCode, { Connection: "close", "Content-Length": "0" }),
    );
  };

  const allowLoopbackDirect = isLoopbackOrigin(relay);
  const directLookup = makeSafeDirectLookup({
    allowLoopback: allowLoopbackDirect,
    allowPrivate: false,
  });

  /** 先直连，不成再走中转。两处验的是同一张票据，所以直连失败的原因不必区分：中转会给出准确的答复。 */
  const reachMachine = (
    { ticket, machineId, directUrl }: MachineTicketGrant,
    headers: http.OutgoingHttpHeaders,
  ): Effect.Effect<Upgraded, Unreachable> =>
    Effect.gen(function* () {
      const dialAt = (origin: string, connectTimeoutMs: number, lookup?: LookupFunction) =>
        dialEffect(opts.platform, new URL(machineConnectPath(machineId), origin), {
          headers: { ...headers, authorization: `Bearer ${ticket}` },
          connectTimeoutMs,
          lookup,
        });
      let directFailure: string | undefined;
      const connected = (route: MachineRoute): Effect.Effect<void> =>
        Effect.gen(function* () {
          failures = 0;
          yield* retryBackoff.reset;
          lastRefusal = "";
          if (route !== lastRoute) opts.onConnected?.({ route, directFailure });
          lastRoute = route;
        });
      if (directUrl) {
        let safeDirectOrigin: string | null = null;
        try {
          safeDirectOrigin = machineDirectOrigin(directUrl, {
            allowLoopback: allowLoopbackDirect,
            allowPrivate: false,
          });
        } catch (err) {
          directFailure = err instanceof Error ? err.message : String(err);
        }
        if (safeDirectOrigin !== null) {
          const directExit = yield* Effect.exit(
            dialAt(safeDirectOrigin, DIRECT_CONNECT_TIMEOUT_MS, directLookup),
          );
          if (directExit._tag === "Success") {
            yield* connected("direct");
            return directExit.value;
          }
          if (Cause.hasInterruptsOnly(directExit.cause)) {
            return yield* Effect.failCause(directExit.cause);
          }
          const err = Cause.squash(directExit.cause);
          directFailure = err instanceof Error ? err.message : String(err);
        }
      }
      const upgraded = yield* dialAt(relay, RESPONSE_TIMEOUT_MS);
      yield* connected("relay");
      return upgraded;
    });

  const handleEngineUpgrade = (
    req: http.IncomingMessage,
    engine: Socket,
    first: Buffer,
  ): Effect.Effect<void> =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* Effect.acquireRelease(
          Effect.sync(() => {
            engine.on("error", () => {});
          }),
          () =>
            Effect.sync(() => {
              if (!engine.destroyed) engine.destroy();
            }),
        );

        if (req.url !== path) {
          engine.end(formatRawHttpResponseHead(404, "Not Found", { Connection: "close" }));
          yield* waitSocketClosed(engine);
          return;
        }

        const connectAndBridge = Effect.gen(function* () {
          if (failures > 1) {
            const delayMs = yield* retryBackoff.nextDelayMs;
            yield* Effect.sleep(`${delayMs} millis`);
          }
          const grant = yield* Effect.tryPromise({
            try: () => opts.requestTicket(),
            catch: (err) => {
              const code =
                err instanceof ProtocolInvariantError ? err.code : "MACHINE_TICKET_UNAVAILABLE";
              return new Unreachable(503, code, err instanceof Error ? err.message : String(err));
            },
          });
          const upgraded = yield* reachMachine(grant, {
            ...(forwardableHeaders(
              req.headers,
              (name) => name !== "host" && name !== "authorization",
            ) as http.OutgoingHttpHeaders),
            [CODEX_VERSION_HEADER]: opts.codexVersion,
          });
          const { machine } = upgraded;
          yield* Effect.acquireRelease(
            Effect.sync(() => {
              engine.write(
                formatRawHttpResponseHead(101, "Switching Protocols", {
                  Connection: "Upgrade",
                  Upgrade: "websocket",
                  ...upgraded.headers,
                }),
              );
              if (upgraded.first.byteLength > 0) engine.write(upgraded.first);
              if (first.byteLength > 0) machine.write(first);
              machine.pipe(engine);
              engine.pipe(machine);
            }),
            () =>
              Effect.sync(() => {
                machine.unpipe(engine);
                engine.unpipe(machine);
                if (!machine.destroyed) machine.destroy();
              }),
          );
          yield* waitSocketClosed(machine);
        }).pipe(
          Effect.catch((err: Unreachable) => Effect.sync(() => refuse(engine, err))),
        );

        yield* Effect.raceFirst(connectAndBridge, waitSocketClosed(engine));
      }),
    );

  const server = http.createServer((_req, res) => {
    res.writeHead(404);
    res.end();
  });
  let closingServer = false;
  const onUpgrade = (req: http.IncomingMessage, socket: unknown, first: Buffer): void => {
    const engine = socket as Socket;
    if (closingServer) {
      engine.destroy();
      return;
    }
    runtime.runFork(FiberSet.run(activeConnections, handleEngineUpgrade(req, engine, first)));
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
    const port = await network.listen(server, { host: "127.0.0.1", port: 0 });
    return {
      url: `ws://127.0.0.1:${port}${path}`,
      close: async () => {
        closingServer = true;
        await runtime.runPromise(
          Effect.gen(function* () {
            yield* Scope.close(serverScope, Exit.void);
            yield* Effect.callback<void>((resume) => {
              server.close(() => resume(Effect.void));
              server.closeAllConnections();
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

/** 连不上机器，以及要告诉引擎的状态码。 */
class Unreachable extends Error {
  readonly status: number;
  readonly code: string;
  constructor(status: number, code: string, message: string) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

interface Upgraded {
  readonly machine: Socket;
  readonly headers: EndpointHeaders;
  /** 随答复一起到达的首批字节。 */
  readonly first: Buffer;
}

/** 请求升级为 WebSocket；没有升级成功时以 `Unreachable` 拒绝，被中断时自动销毁在途拨号与超时纤程。 */
const dialEffect = (
  { network }: Platform,
  url: URL,
  opts: {
    readonly headers: http.OutgoingHttpHeaders;
    readonly connectTimeoutMs: number;
    readonly lookup?: LookupFunction;
  },
): Effect.Effect<Upgraded, Unreachable> =>
  Effect.scoped(
    Effect.gen(function* () {
      const secure = url.protocol === "https:";
      let handedOff = false;

      const upstream = yield* Effect.acquireRelease(
        Effect.sync(() =>
          (secure ? https : http).request(url, {
            agent: network.agent ?? false,
            lookup: opts.lookup,
            headers: { ...opts.headers, connection: "Upgrade", upgrade: "websocket" },
          }),
        ),
        (req) =>
          Effect.sync(() => {
            if (!handedOff) req.destroy();
          }),
      );

      // 以两阶段结构化超时纤程替代手工 FiberHandle + Effect.runFork：
      // 建连前使用 connectTimeoutMs，TCP/TLS 建连后自动切至 RESPONSE_TIMEOUT_MS；Scope 结束即中断。
      const connectedDeferred = yield* Deferred.make<void>();
      yield* Effect.forkScoped(
        Effect.gen(function* () {
          const connected = yield* Deferred.await(connectedDeferred).pipe(
            Effect.timeoutOption(`${opts.connectTimeoutMs} millis`),
          );
          if (Option.isNone(connected)) {
            upstream.destroy(new Error("Timed out connecting to the machine"));
            return;
          }
          yield* Effect.sleep(`${RESPONSE_TIMEOUT_MS} millis`);
          upstream.destroy(new Error("Timed out connecting to the machine"));
        }),
      );

      const result = yield* Deferred.make<Upgraded, Unreachable>();
      const connectEvent = secure ? "secureConnect" : "connect";
      let attachedSocket: Socket | null = null;
      const onConnect = (): void => {
        Deferred.doneUnsafe(connectedDeferred, Exit.void);
      };
      const onSocket = (socket: Socket): void => {
        attachedSocket = socket;
        socket.once(connectEvent, onConnect);
      };
      const onError = (err: Error): void => {
        Deferred.doneUnsafe(
          result,
          Exit.fail(new Unreachable(502, "MACHINE_UNREACHABLE", err.message)),
        );
      };
      const onResponse = (res: http.IncomingMessage): void => {
        let body = "";
        res.setEncoding("utf8");
        res.on("error", () => {});
        res.on("data", (chunk: string) => {
          if (body.length < MAX_ERROR_BYTES) body += chunk;
        });
        res.once("close", () => {
          const { code = "MACHINE_REFUSED", message = `Answered ${res.statusCode}` } = parseReason(body);
          Deferred.doneUnsafe(
            result,
            Exit.fail(new Unreachable(res.statusCode ?? 502, code, message)),
          );
        });
      };
      const onUpgrade = (res: http.IncomingMessage, socket: Socket, first: Buffer): void => {
        handedOff = true;
        const machine = socket;
        machine.on("error", () => {});
        Deferred.doneUnsafe(
          result,
          Exit.succeed({
            machine,
            headers: forwardableHeaders(res.headers, () => true),
            first,
          }),
        );
      };

      yield* Effect.acquireRelease(
        Effect.sync(() => {
          upstream.once("socket", onSocket);
          upstream.on("error", onError);
          upstream.once("response", onResponse);
          upstream.once("upgrade", onUpgrade);
          upstream.end();
        }),
        () =>
          Effect.sync(() => {
            upstream.off("socket", onSocket);
            upstream.off("error", onError);
            upstream.off("response", onResponse);
            upstream.off("upgrade", onUpgrade);
            attachedSocket?.off(connectEvent, onConnect);
            upstream.on("error", () => {});
          }),
      );

      return yield* Deferred.await(result);
    }),
  );

function parseReason(body: string): { readonly code?: string; readonly message?: string } {
  const parsed = safeParseJsonText(body, MAX_ERROR_BYTES);
  if (!parsed.ok || typeof parsed.value !== "object" || parsed.value === null) return {};
  const { code, message } = parsed.value as { code?: unknown; message?: unknown };
  // 写进状态行，只接受错误代码应有的字符。
  if (typeof code === "string" && /^[A-Z0-9_]{1,64}$/.test(code)) {
    return { code, message: typeof message === "string" ? message : undefined };
  }
  return {};
}
