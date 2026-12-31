/**
 * `packages/gateway-client-runtime` — Effect v4 Client Connection Supervisor (150ms Foreground Race
 * Replacement + 1s Silent-Frame Watchdog + 10s One-Time `wsTicket` Upgrade) wrapping the full `v5.3`
 * `GatewayClientRuntime` (`RowStore` SQLite Schema `410`), exposed behind a zero-Effect `ManagedRuntime`
 * UI SDK (`AmgMobileWebSdk`: pure `Promise` + sync `getSnapshot()` for React / React Native).
 */
import { performance } from "node:perf_hooks";
import { WebSocket } from "ws";

import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FiberSet from "effect/FiberSet";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Ref from "effect/Ref";
import type * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";

import {
  ProtocolInvariantError,
  computeCommandPayloadSha256,
  validateCompleteExpectedRecoveryScope,
  type AmgClientUiSnapshot,
  type AmgMobileWebSdk,
  type ChatListSortTuple,
  type ConversationFolder,
  type ConversationSummaryView,
  type ExpectedRecoveryScope,
  type GetDifferenceResponse,
  type IssueWsTicketResponse,
  type MailboxCommand,
  type MailboxLedgerStatus,
  type NorthboundDownlinkFrame,
  type NorthboundRpcRequest,
  type RenderedApprovalTarget,
  type RunPromptDetailView,
  type TimelineItemView,
} from "../gateway-contracts/index.ts";
import type { StatelessAgentGateway } from "../../apps/agent-gateway/kernel.ts";
import { makeConnectionSupervisor, type ConnectionState } from "./connectionSupervisor.ts";
import { ClientDatabaseRegistry, GatewayClientRuntime } from "./kernel.ts";

export { ClientDatabaseRegistry, GatewayClientRuntime } from "./kernel.ts";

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
    ) => Effect.Effect<ScopedNorthboundTransport, ProtocolInvariantError, Scope.Scope>;
  }
>()("@starlink/gateway-client-runtime/NorthboundTransportDriver") {}

export function makeLiveWebSocketDriverLayer(opts: {
  readonly gatewayHttpBaseUrl: string;
  readonly gatewayWsBaseUrl: string;
  readonly accountId: string;
  readonly deviceId: string;
  readonly platform: "ios" | "android" | "web" | "desktop";
  readonly silentRpcTimeoutMs?: number;
}): Layer.Layer<NorthboundTransportDriver> {
  const silentRpcTimeoutMs = opts.silentRpcTimeoutMs ?? 5_000;
  let socketSeq = 1;
  let rpcSeq = 1;

  return Layer.succeed(
    NorthboundTransportDriver,
    NorthboundTransportDriver.of({
      connect: (onPushFrame) =>
        Effect.gen(function* () {
          // 1. Issue short-lived one-time `wsTicket` over HTTP POST:
          const ticketResp = yield* Effect.tryPromise({
            try: async () => {
              const res = await fetch(`${opts.gatewayHttpBaseUrl}/auth/ws-ticket`, {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({
                  accountId: opts.accountId,
                  deviceId: opts.deviceId,
                  platform: opts.platform,
                }),
              });
              if (!res.ok) {
                throw new Error(`wsTicket HTTP ${res.status}`);
              }
              return (await res.json()) as IssueWsTicketResponse;
            },
            catch: (err) =>
              new ProtocolInvariantError("WS_TICKET_ISSUE_FAILED", String(err), true),
          });

          const socketId = `nbws_${opts.deviceId}_${socketSeq++}`;
          const nowMs = yield* Clock.currentTimeMillis;
          const lastFrameAtMs = yield* Ref.make(nowMs);
          const pendingRpcs = new Map<
            string,
            Deferred.Deferred<
              { readonly result: unknown; readonly serverNowMs: number },
              ProtocolInvariantError
            >
          >();

          // 2. Acquire real WebSocket inside caller's `Scope` (`Effect.acquireRelease` guarantees deterministic close!):
          const ws = yield* Effect.acquireRelease(
            Effect.tryPromise({
              try: () =>
                new Promise<WebSocket>((resolve, reject) => {
                  const url = `${opts.gatewayWsBaseUrl}/northbound?ticket=${encodeURIComponent(ticketResp.ticket)}&platform=${opts.platform}`;
                  const client = new WebSocket(url);

                  client.on("message", (raw) => {
                    Effect.runSync(Ref.set(lastFrameAtMs, Date.now()));
                    let frame: NorthboundDownlinkFrame;
                    try {
                      frame = JSON.parse(String(raw)) as NorthboundDownlinkFrame;
                    } catch {
                      // B24b Fix: Corrupt downlink JSON MUST NEVER throw uncaught out of `ws` EventEmitter;
                      // close socket cleanly so `pendingRpcs` fail with retryable `NORTHBOUND_WS_CLOSED`!
                      client.on("error", () => {});
                      client.close(1007, "MALFORMED_DOWNLINK_JSON");
                      return;
                    }
                    if (!frame || typeof frame !== "object" || !("type" in frame)) {
                      return;
                    }
                    if (frame.type === "RPC_RES") {
                      const waiter = pendingRpcs.get(frame.rpcId);
                      if (!waiter) return;
                      pendingRpcs.delete(frame.rpcId);
                      if (frame.ok) {
                        Effect.runSync(
                          Deferred.succeed(waiter, {
                            result: frame.result,
                            serverNowMs: frame.serverNowMs,
                          }),
                        );
                      } else {
                        Effect.runSync(
                          Deferred.fail(
                            waiter,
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
                  });

                  client.once("open", () => resolve(client));
                  client.once("error", (err) => reject(err));
                  client.once("unexpected-response", (_req, resp) => {
                    reject(new Error(`HTTP Upgrade rejected with status ${resp.statusCode}`));
                  });
                  client.once("close", () => {
                    for (const waiter of pendingRpcs.values()) {
                      Effect.runSync(
                        Deferred.fail(
                          waiter,
                          new ProtocolInvariantError(
                            "NORTHBOUND_WS_CLOSED",
                            "Northbound WebSocket closed mid-RPC",
                            true,
                          ),
                        ),
                      );
                    }
                    pendingRpcs.clear();
                  });
                }),
              catch: (err) =>
                new ProtocolInvariantError("WS_UPGRADE_FAILED", String(err), true),
            }),
            (sock) =>
              Effect.sync(() => {
                for (const waiter of pendingRpcs.values()) {
                  Effect.runSync(
                    Deferred.fail(
                      waiter,
                      new ProtocolInvariantError("SOCKET_SCOPE_CLOSED", "Closed", true),
                    ),
                  );
                }
                pendingRpcs.clear();
                sock.on("error", () => {});
                if (sock.readyState === sock.OPEN) {
                  sock.close();
                } else {
                  sock.terminate();
                }
              }),
          );

          const callRpc = <T>(
            req: NorthboundRpcCallPayload,
          ): Effect.Effect<
            { readonly result: T; readonly serverNowMs: number },
            ProtocolInvariantError
          > =>
            Effect.gen(function* () {
              if (ws.readyState !== ws.OPEN) {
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
              let baselineFrameAtMs = yield* Ref.get(lastFrameAtMs);
              ws.send(JSON.stringify({ type: "RPC_REQ", rpcId, ...req }));

              // B15b Fix: Silent-Socket Watchdog! If ZERO downlink frames of any kind arrive on `ws`
              // within `silentRpcTimeoutMs`, treat `ws` as a half-open TCP blackhole, terminate it,
              // and fail with retryable `NORTHBOUND_SILENT_SOCKET_TIMEOUT` so caller can auto-replace!
              const watchdogEffect = Effect.gen(function* () {
                while (true) {
                  yield* Effect.sleep(`${silentRpcTimeoutMs} millis`);
                  const latestFrameAtMs = yield* Ref.get(lastFrameAtMs);
                  if (latestFrameAtMs <= baselineFrameAtMs) {
                    ws.on("error", () => {});
                    ws.terminate();
                    return yield* Effect.fail(
                      new ProtocolInvariantError(
                        "NORTHBOUND_SILENT_SOCKET_TIMEOUT",
                        `Zero downlink frames received within ${silentRpcTimeoutMs}ms`,
                        true,
                      ),
                    );
                  }
                  baselineFrameAtMs = latestFrameAtMs;
                }
              });

              const out = yield* Effect.raceFirst(Deferred.await(d), watchdogEffect).pipe(
                Effect.ensuring(
                  Effect.sync(() => {
                    pendingRpcs.delete(rpcId);
                  }),
                ),
              );
              return { result: out.result as T, serverNowMs: out.serverNowMs };
            });

          return {
            socketId,
            isAlive: () => ws.readyState === ws.OPEN,
            lastFrameAtMs,
            ping: callRpc({ method: "ping" }).pipe(Effect.asVoid),
            rpc: callRpc,
          };
        }),
    }),
  );
}

const DEFAULT_MAX_LIVE_STREAM_PREVIEW_BYTES = 512 * 1024;
const DEFAULT_MAX_RETAINED_SETTLED_STREAM_RUNS = 16;

function capUtf8Tail(text: string, maxBytes: number): string {
  const buf = Buffer.from(text, "utf8");
  if (buf.byteLength <= maxBytes) {
    return text;
  }
  let start = buf.byteLength - maxBytes;
  while (start < buf.byteLength && (buf[start]! & 0xc0) === 0x80) {
    start += 1;
  }
  return buf.subarray(start).toString("utf8");
}

export class AmgClientService extends Context.Service<
  AmgClientService,
  {
    readonly kernel: GatewayClientRuntime;
    readonly connect: Effect.Effect<void, ProtocolInvariantError>;
    readonly resumeForeground: Effect.Effect<
      {
        readonly winner: "existing_socket" | "replacement_socket";
        readonly socketGeneration: number;
        readonly replacementDialed: boolean;
      },
      ProtocolInvariantError
    >;
    readonly syncAgent: (agentId: string) => Effect.Effect<void, ProtocolInvariantError>;
    readonly paginateOlderChatList: (
      folder?: ConversationFolder,
      limitPerAgent?: number,
    ) => Effect.Effect<
      {
        readonly loadedNewConversations: number;
        readonly skippedOfflineAgentHoles: readonly string[];
      },
      ProtocolInvariantError
    >;
    readonly loadTimelineRange: (
      agentId: string,
      conversationId: string,
      fromSeq: number,
      toSeq: number,
    ) => Effect.Effect<readonly TimelineItemView[], ProtocolInvariantError>;
    readonly submitMailboxCommand: (input: {
      readonly agentId: string;
      readonly clientCommandId: string;
      readonly command: MailboxCommand;
    }) => Effect.Effect<
      { readonly delivery: string; readonly ledgerStatus?: MailboxLedgerStatus },
      ProtocolInvariantError
    >;
    readonly listPendingMailbox: (
      agentId: string,
    ) => Effect.Effect<
      ReadonlyArray<{ readonly clientCommandId: string; readonly status: string }>,
      ProtocolInvariantError
    >;
    readonly cancelPendingMailbox: (
      agentId: string,
      clientCommandId: string,
    ) => Effect.Effect<boolean, ProtocolInvariantError>;
    readonly approveCard: (input: {
      readonly agentId: string;
      readonly conversationId: string;
      readonly convSeq: number;
      readonly optionId: string;
      readonly commandId: string;
      readonly renderedTarget: RenderedApprovalTarget;
    }) => Effect.Effect<TimelineItemView, ProtocolInvariantError>;
    readonly fetchRecoveryScope: (
      agentId: string,
      conversationId: string,
    ) => Effect.Effect<ExpectedRecoveryScope, ProtocolInvariantError>;
    readonly resumeHeldQueue: (input: {
      readonly agentId: string;
      readonly conversationId: string;
      readonly commandId: string;
      readonly expectedRecovery: ExpectedRecoveryScope;
    }) => Effect.Effect<ConversationSummaryView, ProtocolInvariantError>;
    readonly inspectFullPrompt: (
      agentId: string,
      conversationId: string,
      runId: string,
    ) => Effect.Effect<RunPromptDetailView, ProtocolInvariantError>;
    readonly getSnapshotSync: () => AmgClientUiSnapshot;
    readonly subscribeSnapshot: (listener: () => void) => () => void;
  }
>()("@starlink/gateway-client-runtime/AmgClientService") {
  static makeLayer(opts: {
    readonly env?: string;
    readonly accountId: string;
    readonly deviceId: string;
    readonly bootId?: string;
    readonly dbDir?: string;
    readonly maxLiveStreamBytesPerRun?: number;
    readonly maxRetainedSettledStreamRuns?: number;
  }): Layer.Layer<AmgClientService, never, NorthboundTransportDriver> {
    const maxLiveStreamBytesPerRun =
      opts.maxLiveStreamBytesPerRun ?? DEFAULT_MAX_LIVE_STREAM_PREVIEW_BYTES;
    const maxRetainedSettledStreamRuns =
      opts.maxRetainedSettledStreamRuns ?? DEFAULT_MAX_RETAINED_SETTLED_STREAM_RUNS;
    return Layer.effect(
      AmgClientService,
      Effect.gen(function* () {
        const driver = yield* NorthboundTransportDriver;
        const registry = new ClientDatabaseRegistry(opts.dbDir);
        const kernel = new GatewayClientRuntime({
          env: opts.env ?? "stage0",
          accountId: opts.accountId,
          deviceId: opts.deviceId,
          bootId: opts.bootId,
          registry,
          monotonicClock: () => Math.round(performance.now()),
          wallClock: () => Date.now(),
        });

        yield* Effect.addFinalizer(() => Effect.sync(() => registry.closeAll()));

        const syncLocksByAgent = new Map<string, Semaphore.Semaphore>();
        const getAgentSyncLock = (agentId: string): Semaphore.Semaphore => {
          let lock = syncLocksByAgent.get(agentId);
          if (!lock) {
            lock = Semaphore.makeUnsafe(1);
            syncLocksByAgent.set(agentId, lock);
          }
          return lock;
        };

        const pendingMailboxCountByAgent: Record<string, number> = {};
        const liveOutputByRunId: Record<string, string> = {};
        const liveOutputOrder: string[] = [];
        const touchLiveOutputOrder = (runId: string): void => {
          const idx = liveOutputOrder.indexOf(runId);
          if (idx !== -1) {
            liveOutputOrder.splice(idx, 1);
          }
          liveOutputOrder.push(runId);
        };
        const listeners = new Set<() => void>();

        const buildSnapshot = (
          connection: Pick<ConnectionState<unknown>, "phase" | "generation">,
        ): AmgClientUiSnapshot => ({
          connected: connection.generation > 0,
          connectionPhase: connection.phase,
          socketGeneration: connection.generation,
          conversations: kernel.listUnifiedConversations("primary"),
          pendingMailboxCountByAgent: { ...pendingMailboxCountByAgent },
          liveOutputByRunId: { ...liveOutputByRunId },
        });

        let cachedSnapshot = buildSnapshot({ phase: "disconnected", generation: 0 });
        let disposed = false;
        const emitSnapshot = () => {
          if (disposed) return;
          cachedSnapshot = buildSnapshot(connection.state());
          for (const fn of listeners) fn();
        };

        const connection = yield* makeConnectionSupervisor<ScopedNorthboundTransport>({
          dial: Effect.suspend(() => driver.connect(handlePushFrame)),
          onStateChange: () => emitSnapshot(),
          onReplaced: () => resyncLiveAgents(),
        });

        // 推送触发的同步由本服务持有：服务关闭时先中断它们，再关连接，最后关数据库。
        const runBackground = yield* FiberSet.makeRuntime<never, void, never>();
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => {
            disposed = true;
          }),
        );
        const syncInBackground = (agentId: string): void => {
          if (disposed) return;
          runBackground(Effect.ignore(syncAgent(agentId)));
        };

        // B7：换到新连接后重新同步在线 Agent，使网关重新登记 `syncWait` 并补齐断线期间的增量。
        const resyncLiveAgents = (): void => {
          if (disposed) return;
          const liveAgents = kernel.db
            .prepare("SELECT agent_id FROM local_agent_cursors WHERE agent_online = 1")
            .all() as Array<{ agent_id: string }>;
          for (const row of liveAgents) syncInBackground(row.agent_id);
        };

        // B30 Fix: Bounded LRU pruning of settled runs (`maxRetainedSettledStreamRuns`), keeping
        // the most recently settled run(s) flicker-free across dual-WSS delivery while evicting
        // older settled runs so RAM never grows unbounded across long sessions!
        const pruneSettledLiveOutputs = (): void => {
          if (liveOutputOrder.length <= maxRetainedSettledStreamRuns) return;
          const activeRows = kernel.db
            .prepare(
              "SELECT json_extract(row_json, '$.activeRunId') AS active_run_id FROM local_conversations",
            )
            .all() as Array<{ active_run_id: string | null }>;
          const activeSet = new Set(
            activeRows
              .map((r) => r.active_run_id)
              .filter((id): id is string => typeof id === "string" && id.length > 0),
          );
          const settledInOrder = liveOutputOrder.filter((rid) => !activeSet.has(rid));
          const excess = settledInOrder.length - maxRetainedSettledStreamRuns;
          for (let i = 0; i < excess; i++) {
            const victim = settledInOrder[i]!;
            delete liveOutputByRunId[victim];
            const idx = liveOutputOrder.indexOf(victim);
            if (idx !== -1) liveOutputOrder.splice(idx, 1);
          }
        };

        const assertNotUpgradeLockedEffect = (
          agentId: string,
        ): Effect.Effect<void, ProtocolInvariantError> =>
          Effect.try({
            try: () => {
              kernel.assertAgentNotUpgradeLockedForEpoch(agentId);
            },
            catch: (err) =>
              err instanceof ProtocolInvariantError
                ? err
                : new ProtocolInvariantError("UPGRADE_LOCK_CHECK_FAILED", String(err), false),
          });

        const handlePushFrame = (
          frame: Exclude<NorthboundDownlinkFrame, { type: "RPC_RES" }>,
        ): void => {
          if (disposed) return;
          if (frame.type === "OUTPUT_STREAM_FRAME") {
            // B30 Fix: Cap active per-run stream buffer to `maxLiveStreamBytesPerRun` UTF-8 sliding tail!
            if (frame.mode === "reset") {
              delete liveOutputByRunId[frame.runId];
              const idx = liveOutputOrder.indexOf(frame.runId);
              if (idx !== -1) liveOutputOrder.splice(idx, 1);
            } else if (frame.mode === "replace") {
              touchLiveOutputOrder(frame.runId);
              liveOutputByRunId[frame.runId] = capUtf8Tail(
                frame.chunk,
                maxLiveStreamBytesPerRun,
              );
              pruneSettledLiveOutputs();
            } else {
              touchLiveOutputOrder(frame.runId);
              liveOutputByRunId[frame.runId] = capUtf8Tail(
                (liveOutputByRunId[frame.runId] ?? "") + frame.chunk,
                maxLiveStreamBytesPerRun,
              );
              pruneSettledLiveOutputs();
            }
            emitSnapshot();
            return;
          }

          if (frame.type === "NOTIFY_DATA") {
            // B20 Fix: Serialize `NOTIFY_DATA` cursor application under `getAgentSyncLock(frame.agentId)`
            // so a push arriving mid-`sync.getDifference` never mutates SQLite concurrently!
            runBackground(
              getAgentSyncLock(frame.agentId)
                .withPermits(1)(
                  Effect.gen(function* () {
                    const verdict = kernel.applyRemoteNotifyBatch(frame);
                    if (verdict !== "applied") return false;
                    const transport = connection.state().transport;
                    if (transport) {
                      yield* Effect.ignore(
                        transport.rpc({
                          method: "sync.ack",
                          params: {
                            agentId: frame.agentId,
                            eventLogId: frame.eventLogId,
                            toPts: frame.toPts,
                          },
                        }),
                      );
                    }
                    pruneSettledLiveOutputs();
                    emitSnapshot();
                    return true;
                  }),
                )
                .pipe(
                  Effect.flatMap((applied) =>
                    applied ? Effect.void : Effect.ignore(syncAgent(frame.agentId)),
                  ),
                  // 单个坏帧不得影响后续推送；缺口由下一次同步补齐。
                  Effect.catchCause(() => Effect.void),
                ),
            );
            return;
          }

          if (frame.type === "NOTIFY_HINT") {
            syncInBackground(frame.agentId);
            return;
          }

          if (frame.type === "MAILBOX_UPDATED") {
            if (connection.state().transport) {
              runBackground(Effect.ignore(listPendingMailbox(frame.agentId)));
            }
          }
        };

        // Auto-recovering read/idempotent RPC helper for silent half-open socket drops (`B15b`):
        const callReadRpc = <T>(
          req: NorthboundRpcCallPayload,
        ): Effect.Effect<{ readonly result: T; readonly serverNowMs: number }, ProtocolInvariantError> =>
          Effect.gen(function* () {
            const transport = yield* connection.acquire;
            const firstExit = yield* Effect.exit(transport.rpc<T>(req));
            if (firstExit._tag === "Success") {
              return firstExit.value;
            }
            const err = Cause.squash(firstExit.cause);
            if (
              err instanceof ProtocolInvariantError &&
              (err.code === "NORTHBOUND_SILENT_SOCKET_TIMEOUT" ||
                err.code === "NORTHBOUND_WS_CLOSED" ||
                err.code === "SOCKET_SCOPE_CLOSED")
            ) {
              // 这些错误都意味着原连接已死，重新获取即会换到新连接。
              const nextTransport = yield* connection.acquire;
              return yield* nextTransport.rpc<T>(req);
            }
            return yield* Effect.fail(
              err instanceof ProtocolInvariantError
                ? err
                : new ProtocolInvariantError("RPC_FAILED", String(err), true),
            );
          });

        // B12 & B20 Fix: Serialize `syncAgent` per `agentId` via `Semaphore(1)` AND retry cleanly
        // if a live `NOTIFY_DATA` frame advanced the local cursor while `sync.getDifference` was in flight!
        const syncAgent = (agentId: string): Effect.Effect<void, ProtocolInvariantError> =>
          getAgentSyncLock(agentId).withPermits(1)(
            Effect.gen(function* () {
              while (true) {
                const cur = kernel.getCursor(agentId);
                const { result: diff, serverNowMs } = yield* callReadRpc<GetDifferenceResponse>({
                  method: "sync.getDifference",
                  params: {
                    agentId,
                    eventLogId: cur.eventLogId,
                    afterPts: cur.afterPts,
                  },
                });
                let cursorMovedMidFlight = false;
                yield* Effect.try({
                  try: () => {
                    kernel.applyDifference(diff, cur);
                  },
                  catch: (err) => {
                    if (
                      err instanceof ProtocolInvariantError &&
                      err.code === "STALE_EVENT_LOG_RELOAD_REQUIRED" &&
                      err.retryable
                    ) {
                      cursorMovedMidFlight = true;
                      return null;
                    }
                    return err instanceof ProtocolInvariantError
                      ? err
                      : new ProtocolInvariantError("SYNC_APPLY_ERROR", String(err), false);
                  },
                }).pipe(
                  Effect.catchIf(
                    (e): e is null => e === null,
                    () => Effect.void,
                  ),
                );
                if (cursorMovedMidFlight) {
                  continue;
                }
                if (diff.kind === "too_long" || !diff.hasMore) {
                  kernel.markAgentSyncedFromRemote(agentId, serverNowMs);
                  pruneSettledLiveOutputs();
                  emitSnapshot();
                  break;
                }
              }
            }),
          );

        const paginateOlderChatList = (
          folder: ConversationFolder = "primary",
          limitPerAgent = 50,
        ) =>
          Effect.gen(function* () {
            const holes = kernel.db
              .prepare(
                `SELECT h.agent_id, h.upper_pin_order, h.upper_activity_at_ms, h.upper_conversation_id,
                        COALESCE(c.agent_online, 0) AS agent_online
                 FROM local_chat_list_holes h
                 LEFT JOIN local_agent_cursors c ON c.agent_id = h.agent_id
                 WHERE h.folder = ?`,
              )
              .all(folder) as Array<{
              agent_id: string;
              upper_pin_order: number;
              upper_activity_at_ms: number;
              upper_conversation_id: string;
              agent_online: number;
            }>;

            const preFetchedPages = new Map<
              string,
              {
                readonly hostEventLogId: string;
                readonly page: {
                  readonly conversations: readonly ConversationSummaryView[];
                  readonly nextHole: ChatListSortTuple | null;
                };
              }
            >();
            let maxServerNowMs = Date.now();

            for (const h of holes) {
              if (Number(h.agent_online) === 0) {
                continue;
              }
              yield* assertNotUpgradeLockedEffect(h.agent_id);
              const logBefore = kernel.getCursor(h.agent_id).eventLogId;
              if (logBefore === null) {
                return yield* Effect.fail(
                  new ProtocolInvariantError(
                    "STALE_EVENT_LOG_RELOAD_REQUIRED",
                    `Cannot page older conversations for '${h.agent_id}' without an initialized local cursor`,
                    false,
                  ),
                );
              }

              const pageExit = yield* Effect.exit(
                callReadRpc<{
                  readonly hostEventLogId: string;
                  readonly page: {
                    readonly conversations: readonly ConversationSummaryView[];
                    readonly nextHole: ChatListSortTuple | null;
                  };
                }>({
                  method: "chatList.loadOlder",
                  params: {
                    agentId: h.agent_id,
                    folder,
                    cursor: {
                      pinOrder: Number(h.upper_pin_order),
                      lastActivityAtMs: Number(h.upper_activity_at_ms),
                      agentId: h.agent_id,
                      conversationId: h.upper_conversation_id,
                    },
                    limit: limitPerAgent,
                  },
                }),
              );

              if (pageExit._tag === "Failure") {
                const err = Cause.squash(pageExit.cause);
                if (err instanceof ProtocolInvariantError && err.code === "AGENT_OFFLINE") {
                  kernel.setAgentOnlineState(h.agent_id, false);
                  continue;
                }
                return yield* Effect.fail(
                  err instanceof ProtocolInvariantError
                    ? err
                    : new ProtocolInvariantError("CHAT_LIST_PAGINATION_FAILED", String(err), true),
                );
              }

              const logAfter = kernel.getCursor(h.agent_id).eventLogId;
              if (logAfter !== logBefore) {
                return yield* Effect.fail(
                  new ProtocolInvariantError(
                    "STALE_EVENT_LOG_RELOAD_REQUIRED",
                    `Local sync cursor rotated for '${h.agent_id}' while paging chat list`,
                    false,
                  ),
                );
              }
              if (pageExit.value.serverNowMs > maxServerNowMs) {
                maxServerNowMs = pageExit.value.serverNowMs;
              }
              preFetchedPages.set(h.agent_id, pageExit.value.result);
            }

            const oneShotGw = {
              routeToActiveAgent: (_acc: string, agId: string) => {
                const found = preFetchedPages.get(agId);
                if (!found) {
                  throw new ProtocolInvariantError("AGENT_OFFLINE", `Agent ${agId} is offline`, true);
                }
                return found;
              },
              peekAuthoritativeNowMs: () => maxServerNowMs,
            } as unknown as StatelessAgentGateway;

            const out = yield* Effect.try({
              try: () => kernel.paginateOlderUnifiedChatList(oneShotGw, folder, limitPerAgent),
              catch: (err) =>
                err instanceof ProtocolInvariantError
                  ? err
                  : new ProtocolInvariantError("CHAT_LIST_PAGINATION_FAILED", String(err), false),
            });
            emitSnapshot();
            return out;
          });

        const loadTimelineRange = (
          agentId: string,
          conversationId: string,
          fromSeq: number,
          toSeq: number,
        ) =>
          Effect.gen(function* () {
            yield* assertNotUpgradeLockedEffect(agentId);
            const logBefore = kernel.getCursor(agentId).eventLogId;
            if (logBefore === null) {
              return yield* Effect.fail(
                new ProtocolInvariantError(
                  "STALE_EVENT_LOG_RELOAD_REQUIRED",
                  `Cannot load timeline range for '${agentId}' before establishing an authoritative cursor`,
                  false,
                ),
              );
            }
            const { result, serverNowMs } = yield* callReadRpc<{
              readonly hostEventLogId: string;
              readonly res: {
                readonly timelineRevision: number;
                readonly items: readonly TimelineItemView[];
              };
            }>({
              method: "timeline.getRange",
              params: { agentId, conversationId, fromSeq, toSeq },
            });
            const logAfter = kernel.getCursor(agentId).eventLogId;
            if (logAfter !== logBefore || result.hostEventLogId !== logBefore) {
              return yield* Effect.fail(
                new ProtocolInvariantError(
                  "STALE_EVENT_LOG_RELOAD_REQUIRED",
                  `Read epoch rotated between request ('${logBefore}'), current cursor ('${String(logAfter)}'), and reply ('${result.hostEventLogId}')`,
                  false,
                ),
              );
            }
            const oneShotGw = {
              routeToActiveAgent: () => result,
              peekAuthoritativeNowMs: () => serverNowMs,
            } as unknown as StatelessAgentGateway;
            yield* Effect.try({
              try: () =>
                kernel.revalidateTimelineRange(oneShotGw, agentId, conversationId, fromSeq, toSeq),
              catch: (err) =>
                err instanceof ProtocolInvariantError
                  ? err
                  : new ProtocolInvariantError("TIMELINE_RANGE_ERROR", String(err), false),
            });
            emitSnapshot();
            return kernel.getCachedItems(agentId, conversationId).map((x) => x.item);
          });

        const submitMailboxCommand = (input: {
          readonly agentId: string;
          readonly clientCommandId: string;
          readonly command: MailboxCommand;
        }) =>
          Effect.gen(function* () {
            // B27 Fix: Check critical upgrade-lock fence locally BEFORE dispatching any network RPC!
            yield* assertNotUpgradeLockedEffect(input.agentId);
            const transport = yield* connection.acquire;
            const submittedEventLogId = kernel.getCursor(input.agentId).eventLogId;
            const { result } = yield* transport.rpc<{
              readonly delivery: string;
              readonly ledgerStatus?: MailboxLedgerStatus;
            }>({
              method: "command.submit",
              params: {
                agentId: input.agentId,
                clientCommandId: input.clientCommandId,
                submittedEventLogId,
                command: input.command,
              },
            });
            return result;
          });

        const listPendingMailbox = (agentId: string) =>
          Effect.gen(function* () {
            const transport = yield* connection.acquire;
            const { result } = yield* transport.rpc<
              ReadonlyArray<{ readonly clientCommandId: string; readonly status: string }>
            >({
              method: "mailbox.listPending",
              params: { agentId },
            });
            pendingMailboxCountByAgent[agentId] = result.filter((r) =>
              ["pending", "claimed", "dispatched_unconfirmed"].includes(r.status),
            ).length;
            emitSnapshot();
            return result;
          });

        const cancelPendingMailbox = (agentId: string, clientCommandId: string) =>
          Effect.gen(function* () {
            const transport = yield* connection.acquire;
            const { result } = yield* transport.rpc<{ readonly cancelled: boolean }>({
              method: "mailbox.cancel",
              params: { agentId, clientCommandId },
            });
            return result.cancelled;
          });

        const approveCard = (input: {
          readonly agentId: string;
          readonly conversationId: string;
          readonly convSeq: number;
          readonly optionId: string;
          readonly commandId: string;
          readonly renderedTarget: RenderedApprovalTarget;
        }) =>
          Effect.gen(function* () {
            yield* assertNotUpgradeLockedEffect(input.agentId);
            const transport = yield* connection.acquire;

            // B4 Fix: Check existing frozen intent in `local_approval_commands` FIRST so retrying the
            // same `commandId` after a lost ACK / socket drop NEVER crashes with SQLITE_CONSTRAINT_PRIMARYKEY
            // and never fails with `INTERACTION_NOT_PENDING` when Gateway already committed it!
            const priorIntent = kernel.db
              .prepare(
                `SELECT conversation_id, conv_seq, item_id, interaction_id, expected_revision, option_id, origin_device_id, origin_event_log_id, payload_sha256, local_status, reject_code
                 FROM local_approval_commands
                 WHERE account_id = ? AND agent_id = ? AND client_command_id = ?`,
              )
              .get(kernel.accountId, input.agentId, input.commandId) as
              | {
                  conversation_id: string;
                  conv_seq: number;
                  item_id: string;
                  interaction_id: string;
                  expected_revision: number;
                  option_id: string;
                  origin_device_id: string;
                  origin_event_log_id: string;
                  payload_sha256: string;
                  local_status: "submitting" | "committed" | "rejected_pre_commit";
                  reject_code: string | null;
                }
              | undefined;

            const nowMs = Date.now();
            let approvalCmd: MailboxCommand;
            let submittedEventLogId: string;
            let frozenPayloadSha256: string;

            if (priorIntent) {
              if (priorIntent.origin_device_id !== kernel.deviceId) {
                return yield* Effect.fail(
                  new ProtocolInvariantError(
                    "APPROVAL_DEVICE_IDENTITY_CHANGED",
                    `Approval command '${input.commandId}' was frozen on device '${priorIntent.origin_device_id}'`,
                    false,
                  ),
                );
              }
              if (
                priorIntent.conversation_id !== input.conversationId ||
                Number(priorIntent.conv_seq) !== input.convSeq ||
                priorIntent.option_id !== input.optionId ||
                priorIntent.item_id !== input.renderedTarget.itemId ||
                priorIntent.interaction_id !== input.renderedTarget.interactionId ||
                Number(priorIntent.expected_revision) !==
                  input.renderedTarget.expectedItemRevision ||
                priorIntent.origin_event_log_id !== input.renderedTarget.eventLogId
              ) {
                return yield* Effect.fail(
                  new ProtocolInvariantError(
                    "COMMAND_ID_PAYLOAD_MISMATCH",
                    `Approval command '${input.commandId}' retried with mutated target or option`,
                    false,
                  ),
                );
              }
              if (priorIntent.local_status === "rejected_pre_commit") {
                return yield* Effect.fail(
                  new ProtocolInvariantError(
                    priorIntent.reject_code ?? "APPROVAL_REJECTED",
                    `Approval command '${input.commandId}' was rejected pre-commit`,
                    false,
                  ),
                );
              }

              // B11 Fix: Query Gateway's authoritative `mailbox.getOutcome` BEFORE ever re-sending a frozen `priorIntent`!
              const { result: ledger } = yield* callReadRpc<
                ReturnType<StatelessAgentGateway["getMailboxCommandOutcome"]>
              >({
                method: "mailbox.getOutcome",
                params: {
                  agentId: input.agentId,
                  clientCommandId: input.commandId,
                  expectedPayloadSha256: priorIntent.payload_sha256,
                },
              });

              if (ledger.found) {
                if (ledger.status === "committed") {
                  kernel.db
                    .prepare(
                      `UPDATE local_approval_commands
                       SET local_status = 'committed'
                       WHERE account_id = ? AND agent_id = ? AND client_command_id = ?`,
                    )
                    .run(kernel.accountId, input.agentId, input.commandId);
                  const refreshedExit = yield* Effect.exit(
                    loadTimelineRange(
                      input.agentId,
                      input.conversationId,
                      input.convSeq,
                      input.convSeq,
                    ),
                  );
                  if (refreshedExit._tag === "Failure") {
                    return yield* Effect.fail(
                      new ProtocolInvariantError(
                        "APPROVAL_COMMITTED_TARGET_UNAVAILABLE",
                        `Approval command '${input.commandId}' committed; live card detail temporarily unavailable`,
                        true,
                      ),
                    );
                  }
                  const card = refreshedExit.value.find((x) => x.convSeq === input.convSeq);
                  if (
                    card &&
                    card.itemId === priorIntent.item_id &&
                    card.payload.kind === "interaction_card" &&
                    card.payload.interactionId === priorIntent.interaction_id
                  ) {
                    emitSnapshot();
                    return card;
                  }
                  return yield* Effect.fail(
                    new ProtocolInvariantError(
                      "APPROVAL_COMMITTED_TARGET_ROTATED",
                      "Approval committed on prior timeline generation",
                      false,
                    ),
                  );
                }
                if (
                  ledger.status === "pending" ||
                  ledger.status === "claimed" ||
                  ledger.status === "dispatched_unconfirmed"
                ) {
                  return yield* Effect.fail(
                    new ProtocolInvariantError(
                      "APPROVAL_RECONCILIATION_PENDING",
                      `Approval command '${input.commandId}' (${ledger.status}) is awaiting reconciliation`,
                      true,
                    ),
                  );
                }
                if (ledger.status === "indeterminate") {
                  return yield* Effect.fail(
                    new ProtocolInvariantError(
                      "APPROVAL_OUTCOME_INDETERMINATE",
                      `Approval command '${input.commandId}' outcome is indeterminate`,
                      false,
                    ),
                  );
                }
                if (ledger.status === "expired") {
                  return yield* Effect.fail(
                    new ProtocolInvariantError(
                      "APPROVAL_EXPIRED_UNEXECUTED",
                      `Approval command '${input.commandId}' expired unexecuted`,
                      false,
                    ),
                  );
                }
                return yield* Effect.fail(
                  new ProtocolInvariantError(
                    "APPROVAL_SETTLED_REJECTED",
                    `Approval command '${input.commandId}' settled as ${ledger.status}`,
                    false,
                  ),
                );
              }

              // `!ledger.found`: NEVER assume fresh if retention expired or locally committed!
              if (ledger.reason === "retention_expired" || priorIntent.local_status === "committed") {
                return yield* Effect.fail(
                  new ProtocolInvariantError(
                    "APPROVAL_EVIDENCE_RETENTION_EXPIRED",
                    `Approval command '${input.commandId}' retention expired`,
                    false,
                  ),
                );
              }

              // Genuine pre-Gateway drop (`local_status === 'submitting'`, `found === false`):
              // Re-verify that the local synced card STILL matches `priorIntent`'s exact `(origin_event_log_id, item_id, interaction_id, expected_revision)`!
              const stillMatchesFrozenTarget = yield* Effect.try({
                try: () => {
                  const recheck = kernel.bindRenderedApprovalTarget(
                    input.agentId,
                    input.conversationId,
                    input.convSeq,
                  );
                  return (
                    recheck.eventLogId === priorIntent.origin_event_log_id &&
                    recheck.itemId === priorIntent.item_id &&
                    recheck.interactionId === priorIntent.interaction_id &&
                    recheck.expectedItemRevision === Number(priorIntent.expected_revision)
                  );
                },
                catch: () => false,
              }).pipe(Effect.orElseSucceed(() => false));

              if (!stillMatchesFrozenTarget) {
                return yield* Effect.fail(
                  new ProtocolInvariantError(
                    "APPROVAL_ORIGINAL_TARGET_SUPERSEDED",
                    `Approval command '${input.commandId}' target was superseded before reaching Gateway`,
                    false,
                  ),
                );
              }

              approvalCmd = {
                kind: "interaction.resolve",
                conversationId: priorIntent.conversation_id,
                itemId: priorIntent.item_id,
                interactionId: priorIntent.interaction_id,
                optionId: priorIntent.option_id,
                deviceId: priorIntent.origin_device_id,
                expectedItemRevision: Number(priorIntent.expected_revision),
                nowMs,
              };
              submittedEventLogId = priorIntent.origin_event_log_id;
              frozenPayloadSha256 = priorIntent.payload_sha256;
            } else {
              approvalCmd = {
                kind: "interaction.resolve",
                conversationId: input.conversationId,
                itemId: input.renderedTarget.itemId,
                interactionId: input.renderedTarget.interactionId,
                optionId: input.optionId,
                deviceId: kernel.deviceId,
                expectedItemRevision: input.renderedTarget.expectedItemRevision,
                nowMs,
              };
              frozenPayloadSha256 = computeCommandPayloadSha256(approvalCmd);
              submittedEventLogId = input.renderedTarget.eventLogId;

              yield* Effect.try({
                try: () => {
                  const currentVerification = kernel.bindRenderedApprovalTarget(
                    input.agentId,
                    input.conversationId,
                    input.convSeq,
                  );
                  if (
                    currentVerification.eventLogId !== input.renderedTarget.eventLogId ||
                    currentVerification.itemId !== input.renderedTarget.itemId ||
                    currentVerification.interactionId !== input.renderedTarget.interactionId ||
                    currentVerification.expectedItemRevision !==
                      input.renderedTarget.expectedItemRevision
                  ) {
                    throw new ProtocolInvariantError(
                      "APPROVAL_RENDERED_TARGET_MISMATCH",
                      "Rendered approval card changed before click",
                      false,
                    );
                  }
                  kernel.db
                    .prepare(
                      `INSERT INTO local_approval_commands
                       (account_id, agent_id, client_command_id, conversation_id, conv_seq, item_id, interaction_id, expected_revision, option_id, origin_device_id, origin_event_log_id, payload_sha256, local_status)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'submitting')`,
                    )
                    .run(
                      kernel.accountId,
                      input.agentId,
                      input.commandId,
                      input.conversationId,
                      input.convSeq,
                      input.renderedTarget.itemId,
                      input.renderedTarget.interactionId,
                      input.renderedTarget.expectedItemRevision,
                      input.optionId,
                      kernel.deviceId,
                      input.renderedTarget.eventLogId,
                      frozenPayloadSha256,
                    );
                },
                catch: (err) =>
                  err instanceof ProtocolInvariantError
                    ? err
                    : new ProtocolInvariantError("CLIENT_APPROVAL_PRECHECK_ERROR", String(err), false),
              });
            }

            const submitExit = yield* Effect.exit(
              transport.rpc<{
                readonly delivery: "committed" | "accepted_by_mailbox" | "already_settled_tombstone";
                readonly resolvedItem?: TimelineItemView;
                readonly outcome?: MailboxLedgerStatus;
              }>({
                method: "command.submit",
                params: {
                  agentId: input.agentId,
                  clientCommandId: input.commandId,
                  submittedEventLogId,
                  command: approvalCmd,
                },
              }),
            );

            if (submitExit._tag === "Failure") {
              const rawErr = Cause.squash(submitExit.cause);
              const protoErr =
                rawErr instanceof ProtocolInvariantError
                  ? rawErr
                  : new ProtocolInvariantError("APPROVAL_SUBMIT_FAILED", String(rawErr), true);

              // B11 Fix: If `command.submit` failed and Gateway confirms `found === false` (proven pre-commit
              // rejection, e.g. `OFFLINE_COMMAND_KIND_FORBIDDEN` or `INTERACTION_NOT_PENDING`), permanently
              // tombstone `local_approval_commands` as `'rejected_pre_commit'` so it can NEVER execute later!
              const isLocalSocketDrop =
                protoErr.code === "NORTHBOUND_WS_CLOSED" ||
                protoErr.code === "NORTHBOUND_SILENT_SOCKET_TIMEOUT" ||
                protoErr.code === "SOCKET_SCOPE_CLOSED";
              if (!isLocalSocketDrop) {
                const outcomeCheck = yield* Effect.exit(
                  callReadRpc<ReturnType<StatelessAgentGateway["getMailboxCommandOutcome"]>>({
                    method: "mailbox.getOutcome",
                    params: {
                      agentId: input.agentId,
                      clientCommandId: input.commandId,
                      expectedPayloadSha256: frozenPayloadSha256,
                    },
                  }),
                );
                if (outcomeCheck._tag === "Success" && !outcomeCheck.value.result.found) {
                  kernel.db
                    .prepare(
                      `UPDATE local_approval_commands
                       SET local_status = 'rejected_pre_commit', reject_code = ?
                       WHERE account_id = ? AND agent_id = ? AND client_command_id = ?`,
                    )
                    .run(protoErr.code, kernel.accountId, input.agentId, input.commandId);
                }
              }
              return yield* Effect.fail(protoErr);
            }

            const { result: submitRes, serverNowMs } = submitExit.value;

            kernel.markAgentSyncedFromRemote(input.agentId, serverNowMs);
            if (submitRes.delivery === "committed" && submitRes.resolvedItem) {
              kernel.db
                .prepare(
                  `UPDATE local_approval_commands
                   SET local_status = 'committed'
                   WHERE account_id = ? AND agent_id = ? AND client_command_id = ?`,
                )
                .run(kernel.accountId, input.agentId, input.commandId);
              emitSnapshot();
              return submitRes.resolvedItem;
            }

            if (
              submitRes.delivery === "already_settled_tombstone" &&
              submitRes.outcome === "committed"
            ) {
              kernel.db
                .prepare(
                  `UPDATE local_approval_commands
                   SET local_status = 'committed'
                   WHERE account_id = ? AND agent_id = ? AND client_command_id = ?`,
                )
                .run(kernel.accountId, input.agentId, input.commandId);
              const refreshed = yield* loadTimelineRange(
                input.agentId,
                input.conversationId,
                input.convSeq,
                input.convSeq,
              );
              const card = refreshed.find((x) => x.convSeq === input.convSeq);
              if (
                card &&
                card.itemId === input.renderedTarget.itemId &&
                card.payload.kind === "interaction_card" &&
                card.payload.interactionId === input.renderedTarget.interactionId
              ) {
                emitSnapshot();
                return card;
              }
              return yield* Effect.fail(
                new ProtocolInvariantError(
                  "APPROVAL_COMMITTED_TARGET_ROTATED",
                  "Approval committed on prior timeline generation",
                  false,
                ),
              );
            }

            return yield* Effect.fail(
              new ProtocolInvariantError(
                "APPROVAL_NOT_COMMITTED",
                `Unexpected approval delivery: ${JSON.stringify(submitRes)}`,
                true,
              ),
            );
          });

        const fetchRecoveryScope = (agentId: string, conversationId: string) =>
          Effect.gen(function* () {
            yield* assertNotUpgradeLockedEffect(agentId);
            const logBefore = kernel.getCursor(agentId).eventLogId;
            const { result, serverNowMs } = yield* callReadRpc<ExpectedRecoveryScope>({
              method: "recovery.getScope",
              params: { agentId, conversationId },
            });
            const logAfter = kernel.getCursor(agentId).eventLogId;
            if (
              logBefore !== logAfter ||
              (logAfter !== null && result.log !== logAfter)
            ) {
              return yield* Effect.fail(
                new ProtocolInvariantError(
                  "STALE_EVENT_LOG_RELOAD_REQUIRED",
                  `Local cursor rotated ('${String(logBefore)}' -> '${String(logAfter)}') while fetching recovery scope '${result.log}'`,
                  false,
                ),
              );
            }
            const oneShotGw = {
              peekAuthoritativeNowMs: () => serverNowMs,
              getConversationRecoveryScopeViaGateway: () => result,
            } as unknown as StatelessAgentGateway;
            return yield* Effect.try({
              try: () =>
                kernel.bindRenderedRecoveryScope(oneShotGw, {
                  agentId,
                  conversationId,
                }),
              catch: (err) =>
                err instanceof ProtocolInvariantError
                  ? err
                  : new ProtocolInvariantError("RECOVERY_SCOPE_ERROR", String(err), false),
            });
          });

        const resumeHeldQueue = (input: {
          readonly agentId: string;
          readonly conversationId: string;
          readonly commandId: string;
          readonly expectedRecovery: ExpectedRecoveryScope;
        }) =>
          Effect.gen(function* () {
            // B27 Fix: Validate critical upgrade-lock AND complete `expectedRecovery` scope BEFORE calling network RPC!
            yield* assertNotUpgradeLockedEffect(input.agentId);
            const validatedScope = yield* Effect.try({
              try: () => validateCompleteExpectedRecoveryScope(input.expectedRecovery),
              catch: (err) =>
                err instanceof ProtocolInvariantError
                  ? err
                  : new ProtocolInvariantError("INVALID_RECOVERY_SCOPE", String(err), false),
            });
            const transport = yield* connection.acquire;
            const nowMs = Date.now();
            const { result } = yield* transport.rpc<ConversationSummaryView>({
              method: "recovery.resumeQueue",
              params: {
                agentId: input.agentId,
                conversationId: input.conversationId,
                commandId: input.commandId,
                expectedRecovery: validatedScope,
                nowMs,
              },
            });
            const oneShotGw = {
              resumeConversationQueueViaGateway: () => result,
            } as unknown as StatelessAgentGateway;
            const summary = kernel.resumeConversationQueueOnClient(oneShotGw, {
              agentId: input.agentId,
              conversationId: input.conversationId,
              commandId: input.commandId,
              expectedRecovery: validatedScope,
              nowMs,
            });
            emitSnapshot();
            return summary;
          });

        const inspectFullPrompt = (agentId: string, conversationId: string, runId: string) =>
          Effect.gen(function* () {
            yield* assertNotUpgradeLockedEffect(agentId);
            // B28 Fix: Sample `logBefore` BEFORE issuing the async network RPC so an in-flight epoch
            // rotation (`L1 -> L2`) NEVER accepts `L2`'s prompt for an `L1` inspection request!
            const logBefore = kernel.getCursor(agentId).eventLogId;
            const { result } = yield* callReadRpc<RunPromptDetailView>({
              method: "run.getPromptDetail",
              params: { agentId, conversationId, runId },
            });
            const logAfter = kernel.getCursor(agentId).eventLogId;
            if (
              logBefore !== logAfter ||
              (logBefore !== null && result.eventLogId !== logBefore)
            ) {
              return yield* Effect.fail(
                new ProtocolInvariantError(
                  "STALE_EVENT_LOG_RELOAD_REQUIRED",
                  `Local cursor eventLogId changed ('${String(logBefore)}' -> '${String(logAfter)}', reply '${result.eventLogId}') while reading full prompt`,
                  false,
                ),
              );
            }
            const oneShotGw = {
              getRunPromptDetailViaGateway: () => result,
            } as unknown as StatelessAgentGateway;
            return yield* Effect.try({
              try: () =>
                kernel.inspectRunFullPrompt(oneShotGw, {
                  agentId,
                  conversationId,
                  runId,
                }),
              catch: (err) =>
                err instanceof ProtocolInvariantError
                  ? err
                  : new ProtocolInvariantError("PROMPT_DETAIL_ERROR", String(err), false),
            });
          });

        return AmgClientService.of({
          kernel,
          connect: Effect.asVoid(connection.acquire),
          resumeForeground: connection.resumeForeground,
          syncAgent,
          paginateOlderChatList,
          loadTimelineRange,
          submitMailboxCommand,
          listPendingMailbox,
          cancelPendingMailbox,
          approveCard,
          fetchRecoveryScope,
          resumeHeldQueue,
          inspectFullPrompt,
          getSnapshotSync: () => cachedSnapshot,
          subscribeSnapshot: (listener) => {
            listeners.add(listener);
            return () => {
              listeners.delete(listener);
            };
          },
        });
      }),
    );
  }
}

/**
 * Pure React / Expo React Native UI SDK Factory (`ManagedRuntime` bridge).
 * Exposes `AmgMobileWebSdk` from `@starlink/gateway-contracts` — ZERO `Effect` types leak to UI code!
 */
export function createAmgMobileWebSdk(opts: {
  readonly gatewayHttpBaseUrl: string;
  readonly gatewayWsBaseUrl: string;
  readonly accountId: string;
  readonly deviceId: string;
  readonly platform?: "ios" | "android" | "web" | "desktop";
  readonly dbDir?: string;
  readonly silentRpcTimeoutMs?: number;
  readonly maxLiveStreamBytesPerRun?: number;
  readonly maxRetainedSettledStreamRuns?: number;
}): AmgMobileWebSdk {
  const driverLayer = makeLiveWebSocketDriverLayer({
    gatewayHttpBaseUrl: opts.gatewayHttpBaseUrl,
    gatewayWsBaseUrl: opts.gatewayWsBaseUrl,
    accountId: opts.accountId,
    deviceId: opts.deviceId,
    platform: opts.platform ?? "ios",
    silentRpcTimeoutMs: opts.silentRpcTimeoutMs,
  });
  const fullLayer = AmgClientService.makeLayer({
    accountId: opts.accountId,
    deviceId: opts.deviceId,
    dbDir: opts.dbDir,
    maxLiveStreamBytesPerRun: opts.maxLiveStreamBytesPerRun,
    maxRetainedSettledStreamRuns: opts.maxRetainedSettledStreamRuns,
  }).pipe(Layer.provide(driverLayer));

  return createAmgMobileWebSdkFromLayer(fullLayer);
}

export function createAmgMobileWebSdkFromLayer(
  layer: Layer.Layer<AmgClientService>,
): AmgMobileWebSdk {
  const runtime = ManagedRuntime.make(layer);
  return {
    getSnapshot: () =>
      runtime.runSync(AmgClientService.use((svc) => Effect.sync(() => svc.getSnapshotSync()))),
    subscribe: (listener) =>
      runtime.runSync(
        AmgClientService.use((svc) => Effect.sync(() => svc.subscribeSnapshot(listener))),
      ),
    connect: () => runtime.runPromise(AmgClientService.use((svc) => svc.connect)),
    resumeForeground: () =>
      runtime.runPromise(AmgClientService.use((svc) => svc.resumeForeground)),
    syncAgent: (agentId) =>
      runtime.runPromise(AmgClientService.use((svc) => svc.syncAgent(agentId))),
    paginateOlderChatList: (folder, limitPerAgent) =>
      runtime.runPromise(
        AmgClientService.use((svc) => svc.paginateOlderChatList(folder, limitPerAgent)),
      ),
    loadTimelineRange: (agentId, conversationId, fromSeq, toSeq) =>
      runtime.runPromise(
        AmgClientService.use((svc) =>
          svc.loadTimelineRange(agentId, conversationId, fromSeq, toSeq),
        ),
      ),
    getTimelineItems: (agentId, conversationId) =>
      runtime.runSync(
        AmgClientService.use((svc) =>
          Effect.sync(() =>
            svc.kernel.getCachedItems(agentId, conversationId).map((r) => r.item),
          ),
        ),
      ),
    submitMailboxCommand: (input) =>
      runtime.runPromise(AmgClientService.use((svc) => svc.submitMailboxCommand(input))),
    listPendingMailbox: (agentId) =>
      runtime.runPromise(AmgClientService.use((svc) => svc.listPendingMailbox(agentId))),
    cancelPendingMailbox: (agentId, clientCommandId) =>
      runtime.runPromise(
        AmgClientService.use((svc) => svc.cancelPendingMailbox(agentId, clientCommandId)),
      ),
    bindApprovalTarget: (agentId, conversationId, convSeq) =>
      runtime.runSync(
        AmgClientService.use((svc) =>
          Effect.sync(() =>
            svc.kernel.bindRenderedApprovalTarget(agentId, conversationId, convSeq),
          ),
        ),
      ),
    approveCard: (input) =>
      runtime.runPromise(AmgClientService.use((svc) => svc.approveCard(input))),
    fetchRecoveryScope: (agentId, conversationId) =>
      runtime.runPromise(
        AmgClientService.use((svc) => svc.fetchRecoveryScope(agentId, conversationId)),
      ),
    resumeHeldQueue: (input) =>
      runtime.runPromise(AmgClientService.use((svc) => svc.resumeHeldQueue(input))),
    inspectFullPrompt: (agentId, conversationId, runId) =>
      runtime.runPromise(
        AmgClientService.use((svc) => svc.inspectFullPrompt(agentId, conversationId, runId)),
      ),
    close: () => runtime.dispose(),
  };
}
