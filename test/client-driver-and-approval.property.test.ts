/**
 * 真实北向驱动层与审批流程的 Effect 交错属性测试：
 * 1. 驱动层属性：通过最薄的 `ClientHttp` + `ClientWebSocket` Service 注入，直接测试 `makeNorthboundDriverLayer`
 *    的 RPC 匹配、基于单调帧序号的静默看门狗（免疫墙钟回拨与同毫秒收帧）、`send` 同步抛错清理与断线收尾；
 * 2. 审批交错属性：真实 `AmgClientService.approveCard` + 磁盘 SQLite + 发件箱前序 + 半开断线/丢 ACK/换代/重启。
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { test } from "node:test";

import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Random from "effect/Random";
import * as Ref from "effect/Ref";
import * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";
import * as fc from "fast-check";

import {
  AmgClientService,
  ClientHttp,
  ClientWebSocket,
  NorthboundTransportDriver,
  makeNorthboundDriverLayer,
  nodeClientLocalLayer,
  type ClientWebSocketHandlers,
  type NorthboundRpcCallPayload,
  type ScopedNorthboundTransport,
} from "@starlink/gateway-client-runtime";
import type { ReportTransport } from "@starlink/gateway-client-runtime/connectionSupervisor";
import {
  DEFAULT_PROVIDER_CAPABILITIES,
  ProtocolInvariantError,
  type NorthboundDownlinkFrame,
  type TimelineItemView,
} from "@starlink/gateway-contracts";

import { pacingArbitrary, runInterleaved, type Interleaving } from "./support/interleaving.ts";
import { checkProperty } from "./support/propertyCheck.ts";

// ---------------- 1. 真实北向驱动层属性测试 ----------------

type DriverStep =
  | { readonly kind: "rpc"; readonly tag: number }
  | { readonly kind: "push" }
  | { readonly kind: "replyNext" }
  | { readonly kind: "wallJump"; readonly deltaMs: number }
  | { readonly kind: "advance"; readonly ms: number }
  | { readonly kind: "toggleSendError" }
  | { readonly kind: "dropSocket" };

const driverStepArb: fc.Arbitrary<DriverStep> = fc.oneof(
  { weight: 4, arbitrary: fc.nat(10).map((tag) => ({ kind: "rpc" as const, tag })) },
  { weight: 2, arbitrary: fc.constant({ kind: "push" as const }) },
  { weight: 4, arbitrary: fc.constant({ kind: "replyNext" as const }) },
  {
    weight: 3,
    // 包含大跨度回拨、小回拨与零跳变（同毫秒），专门检验墙钟不前进或倒退时看门狗不误杀。
    arbitrary: fc.constantFrom(-60_000, -5_000, -1, 0).map((deltaMs) => ({
      kind: "wallJump" as const,
      deltaMs,
    })),
  },
  {
    weight: 3,
    arbitrary: fc.constantFrom(200, 500, 1_000, 1_500).map((ms) => ({
      kind: "advance" as const,
      ms,
    })),
  },
  { weight: 1, arbitrary: fc.constant({ kind: "toggleSendError" as const }) },
  { weight: 1, arbitrary: fc.constant({ kind: "dropSocket" as const }) },
);

test("真实驱动属性：并发 RPC、墙钟任意回拨、send 同步抛错与断线交错下不串台、不误杀且无泄漏", () =>
  checkProperty(
    fc.asyncProperty(
      fc.scheduler(),
      pacingArbitrary,
      fc.array(driverStepArb, { minLength: 2, maxLength: 18, size: "max" }),
      async (events, pacing, steps) => {
        await runInterleaved(events, pacing, (interleaving) =>
          Effect.gen(function* () {
            const { check } = interleaving;
            yield* TestClock.setTime(100_000);
            let wallNow = 100_000;

            let socketOpen = false;
            let terminated = false;
            let sendThrows = false;
            const socketBox: { handlers: ClientWebSocketHandlers | null } = { handlers: null };
            const sentQueue: Array<{ readonly rpcId: string; readonly method: string }> = [];
            const receivedPushes: string[] = [];
            const reports: string[] = [];

            const httpLayer = Layer.succeed(
              ClientHttp,
              ClientHttp.of({
                fetch: async () => ({
                  ok: true,
                  status: 200,
                  json: async () => ({
                    ticket: "t-prop",
                    expiresAtMs: 999_999,
                    accountId: "acc-1",
                    authorizationTtlMs: 600_000,
                  }),
                }),
              }),
            );

            const wsLayer = Layer.succeed(
              ClientWebSocket,
              ClientWebSocket.of({
                open: (_url, handlers) => {
                  socketBox.handlers = handlers;
                  socketOpen = true;
                  terminated = false;
                  handlers.onOpen();
                  return {
                    isOpen: () => socketOpen,
                    send: (raw) => {
                      if (!socketOpen) throw new Error("socket closed");
                      if (sendThrows) throw new Error("injected sync send error");
                      const req = JSON.parse(raw) as { rpcId: string; method: string };
                      sentQueue.push({ rpcId: req.rpcId, method: req.method });
                    },
                    close: () => {
                      if (!socketOpen) return;
                      socketOpen = false;
                      handlers.onClose(1000, "closed");
                    },
                    terminate: () => {
                      terminated = true;
                      if (!socketOpen) return;
                      socketOpen = false;
                      handlers.onClose(1006, "terminated");
                    },
                  };
                },
              }),
            );

            const driverLayer = makeNorthboundDriverLayer({
              gatewayHttpBaseUrl: "https://gw.example",
              gatewayWsBaseUrl: "wss://gw.example",
              accessToken: async () => "token",
              accountId: "acc-1",
              deviceId: "dev-1",
              platform: "ios",
              silentRpcTimeoutMs: 2_000,
            }).pipe(Layer.provide(Layer.mergeAll(httpLayer, wsLayer)));

            const scope = yield* Scope.make();
            const ctx = yield* Layer.build(driverLayer).pipe(Scope.provide(scope));
            const driver = yield* Effect.provide(NorthboundTransportDriver, ctx);
            const transport = yield* driver
              .connect(
                (frame: Exclude<NorthboundDownlinkFrame, { type: "RPC_RES" }>) => {
                  receivedPushes.push(frame.type);
                },
                (r) => {
                  reports.push(r);
                },
              )
              .pipe(Scope.provide(scope));

            const services = yield* Effect.context<never>();
            const run = Effect.runPromiseWith(services);
            const pendingPromises: Promise<void>[] = [];
            let activeRpcCount = 0;
            let silentElapsedSinceLastDownlinkMs = 0;

            const deliverPush = (): void => {
              if (!socketOpen || !socketBox.handlers) return;
              silentElapsedSinceLastDownlinkMs = 0;
              socketBox.handlers.onMessage(
                JSON.stringify({
                  type: "NOTIFY_HINT",
                  agentId: "ag-1",
                  eventLogId: "log-1",
                  latestPts: 1,
                  serverNowMs: wallNow,
                }),
              );
            };

            const replyOne = (): void => {
              if (!socketOpen || !socketBox.handlers || sentQueue.length === 0) return;
              const next = sentQueue.shift()!;
              silentElapsedSinceLastDownlinkMs = 0;
              socketBox.handlers.onMessage(
                JSON.stringify({
                  type: "RPC_RES",
                  rpcId: next.rpcId,
                  ok: true,
                  result: { echoed: next.rpcId },
                  serverNowMs: wallNow,
                }),
              );
            };

            for (const step of steps) {
              switch (step.kind) {
                case "rpc": {
                  activeRpcCount += 1;
                  const p = run(
                    Effect.exit(
                      transport.rpc<{ readonly echoed: string }>({
                        method: "mailbox.listPending",
                        params: { agentId: `ag-${step.tag}` },
                      }),
                    ),
                  ).then((exit) => {
                    activeRpcCount -= 1;
                    if (exit._tag === "Success") {
                      check(
                        typeof exit.value.result.echoed === "string" &&
                          exit.value.result.echoed.startsWith("nrpc_dev-1_"),
                        "RPC 应答必须严格对应自身的 rpcId",
                      );
                    } else {
                      const squashed = Cause.squash(exit.cause);
                      check(
                        !Cause.hasDies(exit.cause) &&
                          (Cause.hasInterrupts(exit.cause) ||
                            squashed instanceof ProtocolInvariantError),
                        "驱动层失败必须归口为 ProtocolInvariantError 或中断，不得出现未捕获 defect",
                      );
                    }
                  });
                  pendingPromises.push(p);
                  yield* Effect.yieldNow;
                  break;
                }
                case "push":
                  deliverPush();
                  break;
                case "replyNext":
                  replyOne();
                  break;
                case "wallJump":
                  wallNow = Math.max(1_000, wallNow + step.deltaMs);
                  yield* TestClock.setTime(wallNow);
                  break;
                case "advance": {
                  const hadWaiting = activeRpcCount > 0 || sentQueue.length > 0;
                  wallNow += step.ms;
                  yield* Effect.promise(() => interleaving.advanceClock(step.ms));
                  if (hadWaiting) {
                    silentElapsedSinceLastDownlinkMs += step.ms;
                  }
                  if (terminated) {
                    check(
                      silentElapsedSinceLastDownlinkMs >= 2_000,
                      "下行持续有帧到达时，看门狗绝不能因墙钟回拨误杀连接",
                    );
                  }
                  break;
                }
                case "toggleSendError":
                  sendThrows = !sendThrows;
                  break;
                case "dropSocket":
                  if (socketOpen && socketBox.handlers) {
                    socketOpen = false;
                    socketBox.handlers.onClose(1006, "injected_drop");
                  }
                  break;
              }
            }

            // 收尾：把所有仍在队列里的请求答复掉，再关闭 scope，确认没有任何悬挂的 RPC。
            while (socketOpen && sentQueue.length > 0) replyOne();
            yield* Scope.close(scope, Exit.void);
            yield* Effect.promise(() => Promise.all(pendingPromises));
            check(!transport.isAlive(), "关闭 scope 后底层 socket 必须关闭");
          }),
        );
      },
    ),
    80,
  ));

// ---------------- 2. 客户端审批交错属性测试 ----------------

const AGENT = "ag-1";
const CONV = "cv-1";

const makeCard = (
  eventLogId: string,
  itemId: string,
  interactionId: string,
  state: "pending" | "decision_applied",
  rev: number,
): TimelineItemView => ({
  agentId: AGENT,
  conversationId: CONV,
  convSeq: 1,
  itemId,
  runId: "run-1",
  countsAsUnread: false,
  visibleSeq: 1,
  itemRevision: rev,
  createdAtMs: 1_000,
  updatedAtMs: 1_000,
  payload: {
    kind: "interaction_card",
    runId: "run-1",
    interactionId,
    interactionKind: "approval",
    state,
    promptPreview: `approval-${eventLogId}`,
    options: [{ id: "allow", label: "允许", effect: "grant" }],
    ...(state === "decision_applied"
      ? { resolution: { optionId: "allow", decidedByDeviceId: "dev-1", decidedAtMs: 2_000 } }
      : {}),
  },
});

type ApproveStep =
  | { readonly kind: "approve"; readonly cmdIdx: number }
  | { readonly kind: "queueStop" }
  | { readonly kind: "drop" }
  | { readonly kind: "rotateCard" }
  | { readonly kind: "restart" };

const approveStepArb: fc.Arbitrary<ApproveStep> = fc.oneof(
  { weight: 5, arbitrary: fc.constantFrom(0, 1).map((cmdIdx) => ({ kind: "approve" as const, cmdIdx })) },
  { weight: 2, arbitrary: fc.constant({ kind: "queueStop" as const }) },
  { weight: 3, arbitrary: fc.constant({ kind: "drop" as const }) },
  { weight: 1, arbitrary: fc.constant({ kind: "rotateCard" as const }) },
  { weight: 1, arbitrary: fc.constant({ kind: "restart" as const }) },
);

test("审批交错属性：半开断线、丢 ACK、本地停止前序、卡片换代与重启任意交错，不重复审批、不批错卡、不留脏行", () =>
  checkProperty(
    fc.asyncProperty(
      fc.scheduler(),
      pacingArbitrary,
      fc.array(approveStepArb, { minLength: 2, maxLength: 14, size: "max" }),
      fc.array(fc.boolean(), { maxLength: 12 }),
      async (events, pacing, steps, dropFlags) => {
        const dbDir = fs.mkdtempSync(path.join(os.tmpdir(), "approve-prop-"));
        try {
          await runInterleaved(events, pacing, (interleaving) =>
            Effect.gen(function* () {
              const { check } = interleaving;
              yield* Effect.promise(() => interleaving.advanceClock(10_000));

              let epoch = 1;
              let cardState: "pending" | "decision_applied" = "pending";
              let cardRev = 1;
              let stopCountOnGateway = 0;
              let approvalAppliedCount = 0;
              let appliedOnEpoch: number | null = null;
              let flagIdx = 0;
              const nextDrop = () => Boolean(dropFlags[flagIdx++ % Math.max(1, dropFlags.length)]);

              const ledger = new Map<
                string,
                { readonly status: "committed"; readonly eventLogId: string; readonly itemId: string }
              >();
              const sockets: Array<{ alive: boolean; readonly report: ReportTransport }> = [];

              const driverLayer = Layer.succeed(
                NorthboundTransportDriver,
                NorthboundTransportDriver.of({
                  connect: (_onPush, report) =>
                    Effect.gen(function* () {
                      const sock = { alive: true, report };
                      sockets.push(sock);
                      const lastFrameAtMs = yield* Ref.make(0);
                      const killSock = () => {
                        if (!sock.alive) return;
                        sock.alive = false;
                        sock.report("closed");
                      };

                      const rpc = (req: NorthboundRpcCallPayload) =>
                        Effect.gen(function* () {
                          if (!sock.alive) {
                            return yield* Effect.fail(
                              new ProtocolInvariantError("NORTHBOUND_WS_CLOSED", "dead", true),
                            );
                          }
                          yield* interleaving.arrival(`rpc ${req.method}`);
                          if (!sock.alive) {
                            return yield* Effect.fail(
                              new ProtocolInvariantError("NORTHBOUND_WS_CLOSED", "dead", true),
                            );
                          }

                          if (req.method === "mailbox.getOutcome") {
                            if (nextDrop()) {
                              killSock();
                              return yield* Effect.fail(
                                new ProtocolInvariantError("NORTHBOUND_WS_CLOSED", "drop getOutcome", true),
                              );
                            }
                            const rec = ledger.get(req.params.clientCommandId);
                            if (rec) {
                              return {
                                serverNowMs: 10_000,
                                result: {
                                  found: true,
                                  mailboxSeq: 1,
                                  status: rec.status,
                                  submittedEventLogId: rec.eventLogId,
                                  dispatchedEventLogId: rec.eventLogId,
                                },
                              };
                            }
                            return {
                              serverNowMs: 10_000,
                              result: { found: false, reason: "absent" },
                            };
                          }

                          if (req.method === "command.submit") {
                            const { clientCommandId, command, submittedEventLogId } = req.params;
                            if (command.kind === "turn.interrupt") {
                              if (nextDrop()) {
                                return yield* Effect.fail(
                                  new ProtocolInvariantError("BUSY", "stop busy", true),
                                );
                              }
                              stopCountOnGateway += 1;
                              return { serverNowMs: 10_000, result: { delivery: "committed" } };
                            }
                            if (command.kind === "interaction.resolve") {
                              const existing = ledger.get(clientCommandId);
                              if (existing) {
                                return {
                                  serverNowMs: 10_000,
                                  result: { delivery: "already_settled_tombstone", outcome: "committed" },
                                };
                              }
                              // 模拟送达前断线（网关没收到）
                              if (nextDrop()) {
                                killSock();
                                return yield* Effect.fail(
                                  new ProtocolInvariantError("NORTHBOUND_WS_CLOSED", "lost before gw", true),
                                );
                              }
                              if (submittedEventLogId !== `log-${epoch}` || cardState !== "pending") {
                                return yield* Effect.fail(
                                  new ProtocolInvariantError("INTERACTION_NOT_PENDING", "stale", false),
                                );
                              }
                              // 网关与宿主机提交审批！
                              approvalAppliedCount += 1;
                              appliedOnEpoch = epoch;
                              cardState = "decision_applied";
                              cardRev = 2;
                              ledger.set(clientCommandId, {
                                status: "committed",
                                eventLogId: `log-${epoch}`,
                                itemId: `item-${epoch}`,
                              });
                              // 模拟已提交但回执丢失
                              if (nextDrop()) {
                                killSock();
                                return yield* Effect.fail(
                                  new ProtocolInvariantError("NORTHBOUND_WS_CLOSED", "ack lost", true),
                                );
                              }
                              return {
                                serverNowMs: 10_000,
                                result: {
                                  delivery: "committed",
                                  resolvedItem: makeCard(
                                    `log-${epoch}`,
                                    `item-${epoch}`,
                                    `int-${epoch}`,
                                    "decision_applied",
                                    2,
                                  ),
                                },
                              };
                            }
                            return { serverNowMs: 10_000, result: { delivery: "committed" } };
                          }

                          if (req.method === "sync.getDifference") {
                            return {
                              serverNowMs: 10_000,
                              result: {
                                kind: "too_long",
                                agentId: AGENT,
                                eventLogId: `log-${epoch}`,
                                snapshotPts: cardRev,
                                conversations: [
                                  {
                                    agentId: AGENT,
                                    conversationId: CONV,
                                    accountId: "acc-1",
                                    providerInstanceId: "prov-1",
                                    providerKind: "codex",
                                    nativeThreadRef: "t-1",
                                    capabilities: DEFAULT_PROVIDER_CAPABILITIES,
                                    folder: "primary",
                                    title: "审批",
                                    pinOrder: 0,
                                    muted: false,
                                    syncMode: "normal",
                                    deleted: false,
                                    maxConvSeq: 1,
                                    maxVisibleSeq: 1,
                                    readVisibleSeq: 1,
                                    timelineRevision: cardRev,
                                    activeRunId: "run-1",
                                    activeRunState: "running",
                                    queuedRunCount: 0,
                                    queueHeld: false,
                                    lastActivityAtMs: 1_000,
                                    lastPreviewText: "",
                                    updatedPts: cardRev,
                                  },
                                ],
                                chatListHole: null,
                              },
                            };
                          }

                          if (req.method === "timeline.getRange") {
                            return {
                              serverNowMs: 10_000,
                              result: {
                                hostEventLogId: `log-${epoch}`,
                                res: {
                                  timelineRevision: cardRev,
                                  items: [
                                    makeCard(
                                      `log-${epoch}`,
                                      `item-${epoch}`,
                                      `int-${epoch}`,
                                      cardState,
                                      cardRev,
                                    ),
                                  ],
                                },
                              },
                            };
                          }
                          return { serverNowMs: 10_000, result: {} };
                        });

                      return {
                        socketId: `s-${sockets.length}`,
                        isAlive: () => sock.alive,
                        lastFrameAtMs,
                        ping: Effect.void,
                        rpc: rpc as ScopedNorthboundTransport["rpc"],
                      };
                    }),
                }),
              );

              const services = yield* Effect.context<never>();
              const run = Effect.runPromiseWith(services);

              const bootApp = () =>
                Effect.gen(function* () {
                  const scope = yield* Scope.make();
                  const ctx = yield* Layer.build(
                    AmgClientService.makeLayer({
                      accountId: "acc-1",
                      deviceId: "dev-1",
                      dbDir,
                    }).pipe(Layer.provide(driverLayer), Layer.provide(nodeClientLocalLayer)),
                  ).pipe(Scope.provide(scope), Random.withSeed(0));
                  const client = yield* Effect.provide(AmgClientService, ctx);
                  return { scope, client };
                });

              const seedLocal = (client: AmgClientService["Service"]): void => {
                client.kernel.applyDifference(
                  {
                    kind: "too_long",
                    agentId: AGENT,
                    eventLogId: `log-${epoch}`,
                    snapshotPts: cardRev,
                    conversations: [
                      {
                        agentId: AGENT,
                        conversationId: CONV,
                        accountId: "acc-1",
                        providerInstanceId: "prov-1",
                        providerKind: "codex",
                        nativeThreadRef: "t-1",
                        capabilities: DEFAULT_PROVIDER_CAPABILITIES,
                        folder: "primary",
                        title: "审批",
                        pinOrder: 0,
                        muted: false,
                        syncMode: "normal",
                        deleted: false,
                        maxConvSeq: 1,
                        maxVisibleSeq: 1,
                        readVisibleSeq: 1,
                        timelineRevision: cardRev,
                        activeRunId: "run-1",
                        activeRunState: "running",
                        queuedRunCount: 0,
                        queueHeld: false,
                        lastActivityAtMs: 1_000,
                        lastPreviewText: "",
                        updatedPts: cardRev,
                      },
                    ],
                    chatListHole: null,
                  },
                  client.kernel.getCursor(AGENT),
                );
                client.kernel.markAgentSyncedFromRemote(AGENT, 10_000);
                client.kernel.applyTimelineRange({
                  agentId: AGENT,
                  conversationId: CONV,
                  fromSeq: 1,
                  toSeq: 1,
                  requestedEventLogId: `log-${epoch}`,
                  hostEventLogId: `log-${epoch}`,
                  res: {
                    timelineRevision: cardRev,
                    items: [makeCard(`log-${epoch}`, `item-${epoch}`, `int-${epoch}`, cardState, cardRev)],
                  },
                });
              };

              let app = yield* bootApp();
              seedLocal(app.client);
              const initialTarget = app.client.kernel.bindRenderedApprovalTarget(AGENT, CONV, 1);
              let stopSeq = 0;

              interleaving.sequence(
                steps.map((step, i) => ({
                  label: `${i}:${step.kind}`,
                  run: () => {
                    switch (step.kind) {
                      case "approve": {
                        const cmdId = `approve-cmd-${step.cmdIdx}`;
                        const currentClient = app.client;
                        const hadRowBefore = Boolean(
                          currentClient.kernel.db
                            .prepare(
                              "SELECT 1 FROM local_approval_commands WHERE client_command_id = ?",
                            )
                            .get(cmdId),
                        );
                        interleaving.fork(
                          Effect.exit(
                            currentClient.approveCard({
                              agentId: AGENT,
                              conversationId: CONV,
                              convSeq: 1,
                              optionId: "allow",
                              commandId: cmdId,
                              renderedTarget: initialTarget,
                            }),
                          ).pipe(
                            Effect.map((exit) => {
                              const squashed =
                                exit._tag === "Failure" ? Cause.squash(exit.cause) : null;
                              if (
                                squashed instanceof ProtocolInvariantError &&
                                squashed.code === "MAILBOX_PREDECESSOR_PENDING" &&
                                !hadRowBefore &&
                                currentClient === app.client
                              ) {
                                const rowAfter = currentClient.kernel.db
                                  .prepare(
                                    "SELECT 1 FROM local_approval_commands WHERE client_command_id = ?",
                                  )
                                  .get(cmdId);
                                check(
                                  !rowAfter,
                                  "被本地前序拦截的首次审批绝不能留下 submitting 脏记录",
                                );
                              }
                              check(approvalAppliedCount <= 1, "同一张审批卡绝不能被提交两次");
                              if (appliedOnEpoch !== null) {
                                check(
                                  appliedOnEpoch === 1,
                                  "绑在 log-1 的审批目标绝不能被提交到换代后的新卡",
                                );
                              }
                            }),
                          ),
                        );
                        break;
                      }
                      case "queueStop": {
                        stopSeq += 1;
                        interleaving.fork(
                          app.client.submitMailboxCommand({
                            agentId: AGENT,
                            clientCommandId: `stop-${stopSeq}`,
                            command: {
                              kind: "turn.interrupt",
                              conversationId: CONV,
                              runId: "run-1",
                              expectedRunAttemptId: null,
                              nowMs: 10_000,
                            },
                          }),
                        );
                        break;
                      }
                      case "drop":
                        for (const s of sockets) {
                          if (s.alive) {
                            s.alive = false;
                            s.report("closed");
                          }
                        }
                        break;
                      case "rotateCard":
                        if (epoch === 1 && cardState === "pending") {
                          epoch = 2;
                          cardRev = 1;
                          interleaving.fork(app.client.syncAgent(AGENT));
                        }
                        break;
                      case "restart":
                        return run(
                          Effect.gen(function* () {
                            yield* Scope.close(app.scope, Exit.void);
                            app = yield* bootApp();
                            seedLocal(app.client);
                          }),
                        );
                    }
                  },
                })),
              );

              yield* Effect.promise(interleaving.drain);

              // 收尾核对：审批至多生效一次，且绝不会错批换代后的新卡。
              check(approvalAppliedCount <= 1, "审批全程至多生效一次");
              check(stopCountOnGateway >= 0, "停止计数非负");
              yield* Scope.close(app.scope, Exit.void);
            }),
          );
        } finally {
          fs.rmSync(dbDir, { recursive: true, force: true });
        }
      },
    ),
    60,
  ));
