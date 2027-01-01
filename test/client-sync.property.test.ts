/**
 * 客户端同步的交错测试：真实的 `AmgClientService` 与本地 SQLite，加上一个按网关规则推送的内存服务端。
 * 无论推送、同步、断线、换代与日志轮换以何种先后发生，只要连接还在，本地游标最终必须与服务端一致。
 */
import assert from "node:assert/strict";
import { test } from "node:test";

import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Random from "effect/Random";
import * as Ref from "effect/Ref";
import * as Scope from "effect/Scope";
import * as fc from "fast-check";

import {
  AmgClientService,
  NorthboundTransportDriver,
  nodeClientLocalLayer,
  type NorthboundRpcCallPayload,
  type ScopedNorthboundTransport,
} from "@starlink/gateway-client-runtime";
import type { ReportTransport } from "@starlink/gateway-client-runtime/connectionSupervisor";
import {
  DEFAULT_PROVIDER_CAPABILITIES,
  ProtocolInvariantError,
  type ConversationSummaryView,
  type GetDifferenceResponse,
  type NorthboundDownlinkFrame,
  type PtsCommitBatch,
} from "@starlink/gateway-contracts";

import { pacingArbitrary, runInterleaved, type Interleaving } from "./support/interleaving.ts";
import { checkProperty } from "./support/propertyCheck.ts";

const AGENT = "ag-1";
const PAGE_BATCHES = 2;

type PushFrame = Exclude<NorthboundDownlinkFrame, { type: "RPC_RES" }>;
type Reply = { readonly result: unknown; readonly serverNowMs: number };

const summaryAt = (pts: number): ConversationSummaryView => ({
  agentId: AGENT,
  conversationId: "cv-1",
  accountId: "acc-1",
  providerInstanceId: "p-1",
  providerKind: "test",
  nativeThreadRef: "n-1",
  capabilities: DEFAULT_PROVIDER_CAPABILITIES,
  folder: "primary",
  title: `title@${pts}`,
  pinOrder: 0,
  muted: false,
  syncMode: "normal",
  deleted: false,
  maxConvSeq: 0,
  maxVisibleSeq: 0,
  readVisibleSeq: 0,
  timelineRevision: 0,
  activeRunId: null,
  activeRunState: "idle",
  queuedRunCount: 0,
  queueHeld: false,
  lastActivityAtMs: pts,
  lastPreviewText: "",
  updatedPts: pts,
});

const batchAt = (pts: number): PtsCommitBatch => ({
  pts,
  events: [{ eventKind: "conv_upsert", conversationId: "cv-1", targetId: "cv-1", summary: summaryAt(pts) }],
  byteSize: 1,
});

interface ServerSocket {
  readonly id: number;
  alive: boolean;
  /** 与网关 `syncWaitByAgent` 相同：已同步到哪里，下一批能否直接推送。 */
  synced: { waiting: boolean; eventLogId: string; ackedPts: number } | null;
  readonly downlink: (label: string, deliver: () => void) => void;
  readonly push: (frame: PushFrame) => void;
  readonly died: Deferred.Deferred<void>;
  readonly report: ReportTransport;
}

/** 按网关 `markSynced` 与 `fanoutBatchToNorthbound` 的规则推送；每条连接的上行与下行各自保序。 */
const makeServer = (interleaving: Interleaving) => {
  let epoch = 1;
  let headPts = 0;
  let dials = 0;
  const sockets: ServerSocket[] = [];
  const eventLogId = () => `log-${epoch}`;

  const fifo = (id: number, direction: string) => {
    const queue: (() => void)[] = [];
    return (label: string, run: () => void): void => {
      queue.push(run);
      interleaving.event(`${direction} ${id} ${label}`, () => queue.shift()!());
    };
  };

  const markSynced = (socket: ServerSocket, logId: string, ackedPts: number): void => {
    socket.synced = { waiting: true, eventLogId: logId, ackedPts };
  };

  const difference = (params: {
    readonly eventLogId: string | null;
    readonly afterPts: number | null;
  }): GetDifferenceResponse => {
    if (params.eventLogId !== eventLogId() || params.afterPts === null) {
      return {
        kind: "too_long",
        agentId: AGENT,
        eventLogId: eventLogId(),
        snapshotPts: headPts,
        conversations: [summaryAt(headPts)],
        chatListHole: null,
      };
    }
    const toPts = Math.min(headPts, params.afterPts + PAGE_BATCHES);
    return {
      kind: "delta",
      agentId: AGENT,
      eventLogId: eventLogId(),
      fromPts: params.afterPts,
      toPts,
      hasMore: toPts < headPts,
      batches: Array.from({ length: toPts - params.afterPts }, (_, i) =>
        batchAt(params.afterPts! + i + 1),
      ),
    };
  };

  const answer = (socket: ServerSocket, req: NorthboundRpcCallPayload): unknown => {
    switch (req.method) {
      case "sync.getDifference": {
        const diff = difference(req.params);
        if (diff.kind === "too_long") markSynced(socket, diff.eventLogId, diff.snapshotPts);
        else if (!diff.hasMore) markSynced(socket, diff.eventLogId, diff.toPts);
        return diff;
      }
      case "sync.ack":
        markSynced(socket, req.params.eventLogId, req.params.toPts);
        return { acked: true };
      case "ping":
        return {};
      default:
        throw new Error(`未预期的 RPC ${req.method}`);
    }
  };

  const connect = (
    onPushFrame: (frame: PushFrame) => void,
    report: ReportTransport,
  ): Effect.Effect<ScopedNorthboundTransport, ProtocolInvariantError, Scope.Scope> =>
    Effect.gen(function* () {
      const id = ++dials;
      yield* interleaving.arrival(`拨号 ${id}`);
      const downlink = fifo(id, "下行");
      const uplink = fifo(id, "上行");
      const socket: ServerSocket = {
        id,
        alive: true,
        synced: null,
        died: Deferred.makeUnsafe<void>(),
        report,
        downlink,
        push: (frame) =>
          downlink(frame.type, () => {
            if (socket.alive) onPushFrame(frame);
          }),
      };
      yield* Effect.acquireRelease(
        Effect.sync(() => sockets.push(socket)),
        () => Effect.sync(() => kill(socket)),
      );
      const closed = new ProtocolInvariantError("NORTHBOUND_WS_CLOSED", "dropped", true);
      const rpc = (req: NorthboundRpcCallPayload): Effect.Effect<Reply, ProtocolInvariantError> =>
        Effect.suspend(() => {
          if (!socket.alive) return Effect.fail(closed);
          const reply = Deferred.makeUnsafe<Reply>();
          uplink(req.method, () => {
            if (!socket.alive) return;
            const result = answer(socket, req);
            socket.downlink(`${req.method} 应答`, () => {
              if (socket.alive) Deferred.doneUnsafe(reply, Effect.succeed({ result, serverNowMs: 1 }));
            });
          });
          return Effect.raceFirst(
            Deferred.await(reply),
            Effect.andThen(Deferred.await(socket.died), Effect.fail(closed)),
          );
        });
      return {
        socketId: `s${id}`,
        isAlive: () => socket.alive,
        lastFrameAtMs: yield* Ref.make(0),
        ping: Effect.asVoid(rpc({ method: "ping" })),
        rpc: rpc as ScopedNorthboundTransport["rpc"],
      };
    });

  const kill = (socket: ServerSocket): void => {
    if (!socket.alive) return;
    socket.alive = false;
    Deferred.doneUnsafe(socket.died, Effect.void);
    socket.report("closed");
  };

  const hint = (socket: ServerSocket): void =>
    socket.push({
      type: "NOTIFY_HINT",
      agentId: AGENT,
      eventLogId: eventLogId(),
      latestPts: headPts,
      serverNowMs: 1,
    });

  return {
    connect,
    head: () => ({ eventLogId: eventLogId(), afterPts: headPts }),
    dropAll: () => sockets.forEach(kill),
    commit: () => {
      const prevPts = headPts++;
      for (const socket of sockets.filter((s) => s.alive)) {
        const { synced } = socket;
        if (synced?.waiting && synced.eventLogId === eventLogId() && synced.ackedPts === prevPts) {
          synced.waiting = false;
          socket.push({
            type: "NOTIFY_DATA",
            agentId: AGENT,
            eventLogId: eventLogId(),
            prevPts,
            toPts: headPts,
            batch: batchAt(headPts),
            serverNowMs: 1,
          });
        } else {
          hint(socket);
        }
      }
    },
    /** 宿主机换了事件日志后重新上线，网关通知尚未追平的连接。 */
    rotate: () => {
      epoch += 1;
      headPts = 1;
      sockets.filter((s) => s.alive).forEach(hint);
    },
  };
};

type UserStep = { readonly kind: "sync" | "resume" | "commit" | "drop" | "rotate" | "advance" };

const userStep: fc.Arbitrary<UserStep> = fc.oneof(
  { weight: 3, arbitrary: fc.constant({ kind: "sync" as const }) },
  { weight: 2, arbitrary: fc.constant({ kind: "resume" as const }) },
  { weight: 6, arbitrary: fc.constant({ kind: "commit" as const }) },
  { weight: 2, arbitrary: fc.constant({ kind: "drop" as const }) },
  { weight: 1, arbitrary: fc.constant({ kind: "rotate" as const }) },
  { weight: 2, arbitrary: fc.constant({ kind: "advance" as const }) },
);

const withClient = (
  server: ReturnType<typeof makeServer>,
  scope: Scope.Scope,
): Effect.Effect<AmgClientService["Service"]> =>
  Layer.build(
    AmgClientService.makeLayer({ accountId: "acc-1", deviceId: "dev-1" }).pipe(
      Layer.provide(
        Layer.succeed(
          NorthboundTransportDriver,
          NorthboundTransportDriver.of({ connect: server.connect }),
        ),
      ),
      Layer.provide(nodeClientLocalLayer),
    ),
  ).pipe(
    Scope.provide(scope),
    Random.withSeed(0),
    Effect.flatMap((context) => Effect.provide(AmgClientService, context)),
  );

test("客户端属性：任意交错之后，断线后自动重连并追平服务端，不需要任何新请求", () =>
  checkProperty(
    fc.asyncProperty(
      fc.scheduler(),
      pacingArbitrary,
      fc.array(userStep, { minLength: 1, maxLength: 14, size: "max" }),
      (events, pacing, steps) =>
        runInterleaved(events, pacing, (interleaving) =>
          Effect.gen(function* () {
            const server = makeServer(interleaving);
            const scope = yield* Scope.make();
            const client = yield* withClient(server, scope);
            const { check } = interleaving;
            const pending = new Set<string>();
            const request = (name: string, effect: Effect.Effect<unknown, ProtocolInvariantError>) => {
              pending.add(name);
              interleaving.fork(
                Effect.exit(effect).pipe(
                  Effect.map((exit) => {
                    pending.delete(name);
                    if (Exit.isFailure(exit)) {
                      check(!Exit.hasDies(exit), `${name} 出现未预期的缺陷：${String(exit.cause)}`);
                    }
                  }),
                ),
              );
            };

            let last = client.kernel.getCursor(AGENT);
            client.subscribeSnapshot(() => {
              const cur = client.kernel.getCursor(AGENT);
              if (cur.eventLogId === last.eventLogId && last.afterPts !== null) {
                check(cur.afterPts! >= last.afterPts, "同一份日志内游标不得倒退");
              }
              last = cur;
              const [conversation] = client.kernel.listUnifiedConversations("primary");
              if (conversation) {
                check(conversation.updatedPts === cur.afterPts, "会话内容必须与游标出自同一批提交");
              }
            });

            interleaving.sequence(
              steps.map(({ kind }, i) => ({
                label: kind,
                run: () => {
                  switch (kind) {
                    case "sync":
                      return request(`sync#${i}`, client.syncAgent(AGENT));
                    case "resume":
                      return request(`resume#${i}`, client.resumeForeground);
                    case "commit":
                      return server.commit();
                    case "drop":
                      return server.dropAll();
                    case "rotate":
                      return server.rotate();
                    case "advance":
                      return interleaving.advanceClock(150);
                  }
                },
              })),
            );
            const everSynced = yield* Effect.promise(async () => {
              await interleaving.drain();
              await interleaving.advanceClock(10_000);
              await interleaving.drain();
              const { eventLogId } = client.kernel.getCursor(AGENT);
              // 从未发出过请求的客户端不会自己连接。
              if (!steps.some(({ kind }) => kind === "sync" || kind === "resume")) {
                request("首次连接", client.connect);
                await interleaving.drain();
              }
              return eventLogId !== null;
            });

            assert.deepEqual([...pending], [], "所有请求都必须得到结果");
            assert.equal(client.getSnapshotSync().connectionPhase, "connected");
            if (everSynced) {
              assert.deepEqual(client.kernel.getCursor(AGENT), server.head(), "游标没有追平服务端");
            }
            yield* Scope.close(scope, Exit.void);
          }),
        ),
    ),
    200,
  ));
