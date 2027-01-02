/**
 * 平台无关的北向连接驱动：换取一次性 `wsTicket`、WebSocket 握手、RPC 匹配、静默看门狗与连接内 `auth.refresh` 续期。
 *
 * 只依赖 `ClientHttp` 与 `ClientWebSocket` 两个极薄宿主 Service，不依赖 `ws` 或 `node:*`。
 */
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import type * as Scope from "effect/Scope";

import {
  CONTROL_PROTOCOL_VERSION,
  PROTOCOL_LIMITS,
  ProtocolInvariantError,
  type AuthRefreshResult,
  type IssueWsTicketRequest,
  type IssueWsTicketResponse,
  type NorthboundDownlinkFrame,
  type NorthboundRpcRequest,
  type WireErrorPayload,
} from "@starlink/gateway-contracts";
import { decodeIssueWsTicketResponse, decodeNorthboundDownlinkFrame } from "./wireSchemas.ts";

import type { ReportTransport } from "./connectionSupervisor.ts";
import { ClientHttp, ClientWebSocket, type ClientWebSocketHandle } from "./host.ts";

export type NorthboundRpcCallPayload = NorthboundRpcRequest extends infer R
  ? R extends { readonly type: "RPC_REQ"; readonly rpcId: string }
    ? Omit<R, "type" | "rpcId">
    : never
  : never;

export interface ScopedNorthboundTransport {
  readonly socketId: string;
  readonly isAlive: () => boolean;
  readonly lastFrameAtMs: Ref.Ref<number>;
  readonly ping: Effect.Effect<void, ProtocolInvariantError>;
  readonly rpc: <T>(
    req: NorthboundRpcCallPayload,
  ) => Effect.Effect<{ readonly result: T; readonly serverNowMs: number }, ProtocolInvariantError>;
}

export class NorthboundTransportDriver extends Context.Service<
  NorthboundTransportDriver,
  {
    readonly connect: (
      onPushFrame: (frame: Exclude<NorthboundDownlinkFrame, { type: "RPC_RES" }>) => void,
      report: ReportTransport,
    ) => Effect.Effect<ScopedNorthboundTransport, ProtocolInvariantError, Scope.Scope>;
  }
>()("@starlink/gateway-client-runtime/NorthboundTransportDriver") {}

/**
 * 取得当前有效的访问令牌。每次拨号和续期时调用，由应用负责登录、缓存和换新，SDK 不保存令牌。
 */
export type AccessTokenProvider = () => Promise<string>;

/** 续期失败后剩余时长低于此值就不再尝试，等网关断开后重新拨号。 */
const MIN_REFRESH_WINDOW_MS = 1_000;

const requestWsTicket = async (
  opts: {
    readonly gatewayHttpBaseUrl: string;
    readonly accessToken: AccessTokenProvider;
    readonly accountId: string;
    readonly deviceId: string;
    readonly platform: IssueWsTicketRequest["platform"];
  },
  http: ClientHttp["Service"],
  signal?: AbortSignal,
): Promise<IssueWsTicketResponse> => {
  const res = await http.fetch(`${opts.gatewayHttpBaseUrl}/v1/ws-tickets`, {
    method: "POST",
    ...(signal ? { signal } : {}),
    headers: {
      "Content-Type": "application/json",
      Authorization: `Bearer ${await opts.accessToken()}`,
    },
    body: JSON.stringify({
      deviceId: opts.deviceId,
      platform: opts.platform,
      protocolVersion: CONTROL_PROTOCOL_VERSION,
    } satisfies IssueWsTicketRequest),
  });
  if (!res.ok) {
    // 保留网关给出的错误码：凭证无效需要重新登录，与网络故障不是一回事。
    const err = (await res.json().catch(() => null)) as WireErrorPayload | null;
    throw new ProtocolInvariantError(
      err?.code ?? "WS_TICKET_ISSUE_FAILED",
      err?.message ?? `wsTicket HTTP ${res.status}`,
      err?.retryable ?? true,
    );
  }
  const rawBody: unknown = await res.json().catch(() => null);
  const decodedTicket = decodeIssueWsTicketResponse(rawBody);
  if (!decodedTicket.ok) {
    throw new ProtocolInvariantError(
      "WS_TICKET_INVALID_RESPONSE",
      "Gateway returned malformed wsTicket response",
      true,
    );
  }
  const ticket = decodedTicket.value;
  if (ticket.accountId !== opts.accountId) {
    throw new ProtocolInvariantError(
      "AUTH_ACCOUNT_MISMATCH",
      "Access token belongs to a different account than this local store",
      false,
    );
  }
  return ticket;
};

const toUpgradeError = (err: unknown): ProtocolInvariantError =>
  err instanceof ProtocolInvariantError
    ? err
    : new ProtocolInvariantError("WS_UPGRADE_FAILED", String(err), true);

export function makeNorthboundDriverLayer(opts: {
  readonly gatewayHttpBaseUrl: string;
  readonly gatewayWsBaseUrl: string;
  readonly accessToken: AccessTokenProvider;
  readonly accountId: string;
  readonly deviceId: string;
  readonly platform: "ios" | "android" | "web" | "desktop";
  /** 有请求在等待而整条连接持续无下行帧，达到此时长即判定连接已死。此前会先报告 `unanswered`。 */
  readonly silentRpcTimeoutMs?: number;
}): Layer.Layer<NorthboundTransportDriver, never, ClientHttp | ClientWebSocket> {
  const silentRpcTimeoutMs = opts.silentRpcTimeoutMs ?? 5_000;
  const silenceCheckMs = Math.min(PROTOCOL_LIMITS.UNANSWERED_REQUEST_PROBE_MS, silentRpcTimeoutMs);
  let socketSeq = 1;
  let rpcSeq = 1;

  return Layer.effect(
    NorthboundTransportDriver,
    Effect.gen(function* () {
      const http = yield* ClientHttp;
      const webSocket = yield* ClientWebSocket;

      return NorthboundTransportDriver.of({
        connect: (onPushFrame, report) =>
          Effect.gen(function* () {
            // 1. Issue short-lived one-time `wsTicket` over HTTP POST:
            // QuickJS 等精简引擎默认没有全局 `AbortController`；Effect 只在 `try.length >= 1` 时创建它。
            const tryRequestTicket =
              typeof AbortController === "function"
                ? (signal: AbortSignal) => requestWsTicket(opts, http, signal)
                : () => requestWsTicket(opts, http);
            const ticketResp = yield* Effect.tryPromise({
              try: tryRequestTicket,
              catch: (err) =>
                err instanceof ProtocolInvariantError
                  ? err
                  : new ProtocolInvariantError("WS_TICKET_ISSUE_FAILED", String(err), true),
            });

            const socketId = `nbws_${opts.deviceId}_${socketSeq++}`;
            const clock = yield* Clock.Clock;
            const monotonicNow = (): number => Number(clock.monotonicTimeNanosUnsafe()) / 1e6;
            const lastFrameAtMs = yield* Ref.make(monotonicNow());
            const frameAtQueue = yield* Queue.sliding<number>(1);
            yield* Effect.forkScoped(
              Effect.forever(
                Queue.take(frameAtQueue).pipe(Effect.flatMap((ts) => Ref.set(lastFrameAtMs, ts))),
              ),
            );
            /** 单调递增的下行帧计数：看门狗只看它有没有增加，不受墙钟回拨或同毫秒收发影响。 */
            let frameSeq = 0;
            const pendingRpcs = new Map<
              string,
              Deferred.Deferred<
                { readonly result: unknown; readonly serverNowMs: number },
                ProtocolInvariantError
              >
            >();

            const failPendingRpcs = (err: ProtocolInvariantError): void => {
              for (const waiter of pendingRpcs.values()) {
                Deferred.doneUnsafe(waiter, Effect.fail(err));
              }
              pendingRpcs.clear();
            };

            const handshake = yield* Deferred.make<void, ProtocolInvariantError>();
            let closedReported = false;
            let handleRef: ClientWebSocketHandle | null = null;

            // 2. 套接字从创建那一刻起就归调用方的 `Scope` 所有；等待握手在此之外进行，因此可以被超时或关闭打断。
            const ws = yield* Effect.acquireRelease(
              Effect.try({
                try: () => {
                  const url = `${opts.gatewayWsBaseUrl}/northbound?ticket=${encodeURIComponent(ticketResp.ticket)}&platform=${opts.platform}`;
                  const client = webSocket.open(url, {
                    onOpen: () => {
                      Deferred.doneUnsafe(handshake, Effect.void);
                    },
                    onMessage: (raw) => {
                      Queue.offerUnsafe(frameAtQueue, monotonicNow());
                      frameSeq += 1;
                      const decoded = decodeNorthboundDownlinkFrame(raw);
                      if (!decoded.ok) {
                        if (decoded.code === "MALFORMED_JSON" || decoded.code === "FRAME_TOO_LARGE") {
                          // B24b Fix: Corrupt downlink JSON MUST NEVER throw uncaught out of socket handler;
                          // close socket cleanly so `pendingRpcs` fail with retryable `NORTHBOUND_WS_CLOSED`!
                          handleRef?.close(
                            decoded.code === "FRAME_TOO_LARGE" ? 1009 : 1007,
                            decoded.code === "FRAME_TOO_LARGE"
                              ? "DOWNLINK_FRAME_TOO_LARGE"
                              : "MALFORMED_DOWNLINK_JSON",
                          );
                        } else {
                          handleRef?.close(1007, "INVALID_DOWNLINK_FRAME");
                        }
                        return;
                      }
                      const frame = decoded.value;
                      if (frame.type === "RPC_RES") {
                        const waiter = pendingRpcs.get(frame.rpcId);
                        if (!waiter) return;
                        pendingRpcs.delete(frame.rpcId);
                        if (frame.ok) {
                          Deferred.doneUnsafe(
                            waiter,
                            Effect.succeed({
                              result: frame.result,
                              serverNowMs: frame.serverNowMs,
                            }),
                          );
                        } else {
                          Deferred.doneUnsafe(
                            waiter,
                            Effect.fail(
                              new ProtocolInvariantError(
                                frame.error.code,
                                frame.error.message,
                                frame.error.retryable,
                              ),
                            ),
                          );
                        }
                        return;
                      }
                      onPushFrame(frame);
                    },
                    onError: (err) => {
                      // 握手尚未完成时立即以升级失败结束；握手完成后由 `onClose` 统一收尾。
                      Deferred.doneUnsafe(handshake, Effect.fail(toUpgradeError(err)));
                    },
                    onClose: (code, reason) => {
                      // 握手期若对端静默关闭（未触发 error），立即失败，不干等到拨号超时。
                      Deferred.doneUnsafe(
                        handshake,
                        Effect.fail(
                          toUpgradeError(
                            new Error(
                              `Socket closed during handshake (${String(code ?? "unknown")}${reason ? `: ${reason}` : ""})`,
                            ),
                          ),
                        ),
                      );
                      failPendingRpcs(
                        new ProtocolInvariantError(
                          "NORTHBOUND_WS_CLOSED",
                          "Northbound WebSocket closed mid-RPC",
                          true,
                        ),
                      );
                      if (!closedReported) {
                        closedReported = true;
                        report("closed");
                      }
                    },
                  });
                  handleRef = client;
                  if (client.isOpen()) {
                    Deferred.doneUnsafe(handshake, Effect.void);
                  }
                  return client;
                },
                catch: toUpgradeError,
              }),
              (sock) =>
                Effect.sync(() => {
                  failPendingRpcs(
                    new ProtocolInvariantError("SOCKET_SCOPE_CLOSED", "Closed", true),
                  );
                  if (sock.isOpen()) {
                    sock.close();
                  } else {
                    sock.terminate();
                  }
                }),
            );

            yield* Deferred.await(handshake);

            const callRpc = <T>(
              req: NorthboundRpcCallPayload,
            ): Effect.Effect<
              { readonly result: T; readonly serverNowMs: number },
              ProtocolInvariantError
            > =>
              Effect.gen(function* () {
                if (!ws.isOpen()) {
                  return yield* Effect.fail(
                    new ProtocolInvariantError("NORTHBOUND_WS_CLOSED", "Socket not open", true),
                  );
                }
                const rpcId = `nrpc_${opts.deviceId}_${rpcSeq++}`;
                const d = yield* Deferred.make<
                  { readonly result: unknown; readonly serverNowMs: number },
                  ProtocolInvariantError
                >();
                pendingRpcs.set(rpcId, d);

                // 发送与等待统归同一个 ensuring 清理：ws.send 同步抛错时既不泄漏 pendingRpcs，也不抛未捕获 defect。
                const out = yield* Effect.gen(function* () {
                  let baselineFrameSeq = frameSeq;
                  yield* Effect.try({
                    try: () => {
                      ws.send(JSON.stringify({ type: "RPC_REQ", rpcId, ...req }));
                    },
                    catch: (err) =>
                      new ProtocolInvariantError(
                        "NORTHBOUND_WS_CLOSED",
                        `Failed to send RPC frame: ${String(err)}`,
                        true,
                      ),
                  });

                  // 静默看门狗（B15b）：每满 `silenceCheckMs` 无下行帧就报告一次，由 supervisor 探活并准备替换。
                  // 探活的 PONG 也是下行帧，所以只是处理得慢的请求不会累计到 `silentRpcTimeoutMs` 而误杀连接。
                  const watchdogEffect = Effect.gen(function* () {
                    let silentMs = 0;
                    while (true) {
                      yield* Effect.sleep(`${silenceCheckMs} millis`);
                      const latestFrameSeq = frameSeq;
                      if (latestFrameSeq > baselineFrameSeq) {
                        baselineFrameSeq = latestFrameSeq;
                        silentMs = 0;
                        continue;
                      }
                      silentMs += silenceCheckMs;
                      if (silentMs >= silentRpcTimeoutMs) {
                        ws.terminate();
                        return yield* Effect.fail(
                          new ProtocolInvariantError(
                            "NORTHBOUND_SILENT_SOCKET_TIMEOUT",
                            `Zero downlink frames received within ${silentRpcTimeoutMs}ms`,
                            true,
                          ),
                        );
                      }
                      report("unanswered");
                    }
                  });

                  return yield* Effect.raceFirst(Deferred.await(d), watchdogEffect);
                }).pipe(
                  Effect.ensuring(
                    Effect.sync(() => {
                      pendingRpcs.delete(rpcId);
                    }),
                  ),
                );
                return { result: out.result as T, serverNowMs: out.serverNowMs };
              });

            // 3. 到期前在连接内续期（`auth.refresh`）；随连接的 Scope 一起结束。
            yield* Effect.gen(function* () {
              let leftMs = ticketResp.authorizationTtlMs;
              while (leftMs >= MIN_REFRESH_WINDOW_MS) {
                const waitMs = Math.floor(leftMs * 0.8);
                yield* Effect.sleep(`${waitMs} millis`);
                const refreshed = yield* Effect.exit(
                  Effect.tryPromise({
                    try: () => opts.accessToken(),
                    catch: (err) =>
                      new ProtocolInvariantError("ACCESS_TOKEN_UNAVAILABLE", String(err), true),
                  }).pipe(
                    Effect.flatMap((accessToken) =>
                      callRpc<AuthRefreshResult>({
                        method: "auth.refresh",
                        params: { accessToken },
                      }),
                    ),
                  ),
                );
                leftMs =
                  refreshed._tag === "Success"
                    ? refreshed.value.result.authorizationTtlMs
                    : leftMs - waitMs;
              }
            }).pipe(Effect.forkScoped);

            return {
              socketId,
              isAlive: () => ws.isOpen(),
              lastFrameAtMs,
              ping: callRpc({ method: "ping" }).pipe(Effect.asVoid),
              rpc: callRpc,
            };
          }),
      });
    }),
  );
}
