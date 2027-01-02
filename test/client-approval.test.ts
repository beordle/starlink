/**
 * 客户端审批与驱动层固定回归测试：
 * - 审批重试时若 `mailbox.getOutcome` 途中发生半开重连，随后的 `command.submit` 须使用新连接；
 * - 审批被本地发件箱前序阻塞时，不得在 `local_approval_commands` 留下脏的 `submitting` 记录；
 * - 静默看门狗在墙钟回拨或同毫秒收帧时，不得误杀健康连接；
 * - 驱动层 `ws.send` 同步抛错时须以可重试 `ProtocolInvariantError` 失败且清理 `pendingRpcs`，握手期静默 `close` 立即失败；
 * - `AmgClientService.makeLayer` 跨重启无服务端锚点且耗时加默认时钟误差跨越 TTL 时，须暂停发送而非放行。
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as http from "node:http";
import type { AddressInfo } from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { test } from "node:test";
import { WebSocketServer } from "ws";

import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as TestClock from "effect/testing/TestClock";

import {
  AmgClientService,
  ClientHttp,
  ClientWebSocket,
  NorthboundTransportDriver,
  makeLiveWebSocketDriverLayer,
  makeNorthboundDriverLayer,
  nodeClientLocalLayer,
  type NorthboundRpcCallPayload,
  type ScopedNorthboundTransport,
} from "@starlink/gateway-client-runtime";
import {
  DEFAULT_PROVIDER_CAPABILITIES,
  ProtocolInvariantError,
  type TimelineItemView,
} from "@starlink/gateway-contracts";
import { platformLive } from "@starlink/platform";

const AGENT = "ag-1";
const CONV = "cv-1";
const DAY = 24 * 60 * 60 * 1_000;
const MINUTE = 60 * 1_000;

const pendingCard = (): TimelineItemView => ({
  agentId: AGENT,
  conversationId: CONV,
  convSeq: 1,
  itemId: "item-1",
  runId: "run-1",
  countsAsUnread: false,
  visibleSeq: 1,
  itemRevision: 1,
  createdAtMs: 1_000,
  updatedAtMs: 1_000,
  payload: {
    kind: "interaction_card",
    runId: "run-1",
    interactionId: "int-1",
    interactionKind: "approval",
    state: "pending",
    promptPreview: "允许执行命令吗？",
    options: [{ id: "allow", label: "允许", effect: "grant" }],
  },
});

const resolvedCard = (): TimelineItemView => ({
  ...pendingCard(),
  itemRevision: 2,
  payload: {
    kind: "interaction_card",
    runId: "run-1",
    interactionId: "int-1",
    interactionKind: "approval",
    state: "decision_applied",
    promptPreview: "允许执行命令吗？",
    options: [{ id: "allow", label: "允许", effect: "grant" }],
    resolution: {
      optionId: "allow",
      decidedByDeviceId: "dev-1",
      decidedAtMs: 2_000,
    },
  },
});

const seedCardInKernel = (client: AmgClientService["Service"]): void => {
  client.kernel.applyDifference(
    {
      kind: "too_long",
      agentId: AGENT,
      eventLogId: "log-1",
      snapshotPts: 1,
      conversations: [
        {
          agentId: AGENT,
          conversationId: CONV,
          accountId: "acc-1",
          providerInstanceId: "prov-1",
          providerKind: "codex",
          nativeThreadRef: "thread-1",
          capabilities: DEFAULT_PROVIDER_CAPABILITIES,
          folder: "primary",
          title: "审批回归",
          pinOrder: 0,
          muted: false,
          syncMode: "normal",
          deleted: false,
          maxConvSeq: 1,
          maxVisibleSeq: 1,
          readVisibleSeq: 1,
          timelineRevision: 1,
          activeRunId: "run-1",
          activeRunState: "running",
          queuedRunCount: 0,
          queueHeld: false,
          lastActivityAtMs: 1_000,
          lastPreviewText: "允许执行命令吗？",
          updatedPts: 1,
        },
      ],
      chatListHole: null,
    },
    client.kernel.getCursor(AGENT),
  );
  client.kernel.markAgentSyncedFromRemote(AGENT, 1_000);
  client.kernel.applyTimelineRange({
    agentId: AGENT,
    conversationId: CONV,
    fromSeq: 1,
    toSeq: 1,
    requestedEventLogId: "log-1",
    hostEventLogId: "log-1",
    res: {
      timelineRevision: 1,
      items: [pendingCard()],
    },
  });
};

test("回归：approveCard 重试在 mailbox.getOutcome 途中切到新连接后，command.submit 应使用新连接成功提交", async () => {
  let dials = 0;
  let outcomeCalls = 0;
  const submitOnSocket: number[] = [];

  const driver = Layer.succeed(
    NorthboundTransportDriver,
    NorthboundTransportDriver.of({
      connect: (_onPush, report) =>
        Effect.gen(function* () {
          const id = ++dials;
          let alive = true;
          const lastFrameAtMs = yield* Ref.make(0);
          const rpc = (req: NorthboundRpcCallPayload) =>
            Effect.gen(function* () {
              if (!alive) {
                return yield* Effect.fail(
                  new ProtocolInvariantError("NORTHBOUND_WS_CLOSED", `socket ${id} already dead`, true),
                );
              }
              if (req.method === "command.submit") {
                submitOnSocket.push(id);
                if (id === 1) {
                  alive = false;
                  report("closed");
                  return yield* Effect.fail(
                    new ProtocolInvariantError("NORTHBOUND_WS_CLOSED", "dropped before gateway", true),
                  );
                }
                return {
                  serverNowMs: 2_000,
                  result: { delivery: "committed", resolvedItem: resolvedCard() },
                };
              }
              if (req.method === "mailbox.getOutcome") {
                outcomeCalls += 1;
                if (id === 2) {
                  alive = false;
                  report("closed");
                  return yield* Effect.fail(
                    new ProtocolInvariantError("NORTHBOUND_WS_CLOSED", "half-open during getOutcome", true),
                  );
                }
                return {
                  serverNowMs: 2_000,
                  result: { found: false, reason: "absent" },
                };
              }
              if (req.method === "sync.getDifference") {
                return {
                  serverNowMs: 2_000,
                  result: {
                    kind: "delta",
                    agentId: AGENT,
                    eventLogId: "log-1",
                    fromPts: 1,
                    toPts: 1,
                    hasMore: false,
                    batches: [],
                  },
                };
              }
              return { serverNowMs: 2_000, result: {} };
            });

          const transport: ScopedNorthboundTransport = {
            socketId: `s${id}`,
            isAlive: () => alive,
            lastFrameAtMs,
            ping: Effect.void,
            rpc: rpc as ScopedNorthboundTransport["rpc"],
          };
          return transport;
        }),
    }),
  );

  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const client = yield* AmgClientService;
        seedCardInKernel(client);
        const target = client.kernel.bindRenderedApprovalTarget(AGENT, CONV, 1);

        const firstErr = yield* Effect.flip(
          client.approveCard({
            agentId: AGENT,
            conversationId: CONV,
            convSeq: 1,
            optionId: "allow",
            commandId: "cmd-approve-1",
            renderedTarget: target,
          }),
        );
        assert.equal(firstErr.code, "NORTHBOUND_WS_CLOSED");

        yield* client.connect;
        const resolved = yield* client.approveCard({
          agentId: AGENT,
          conversationId: CONV,
          convSeq: 1,
          optionId: "allow",
          commandId: "cmd-approve-1",
          renderedTarget: target,
        });
        assert.equal(resolved.payload.kind, "interaction_card");
        assert.equal(resolved.payload.state, "decision_applied");
        assert.equal(outcomeCalls, 2);
        assert.deepEqual(submitOnSocket, [1, 3]);
      }).pipe(
        Effect.provide(
          AmgClientService.makeLayer({ accountId: "acc-1", deviceId: "dev-1" }).pipe(
            Layer.provide(driver),
            Layer.provide(nodeClientLocalLayer),
          ),
        ),
      ),
    ),
  );
});

test("回归：approveCard 被本地发件箱前序阻塞时，不得在 local_approval_commands 留下脏记录", async () => {
  let rejectSubmits = true;
  const driver = Layer.succeed(
    NorthboundTransportDriver,
    NorthboundTransportDriver.of({
      connect: () =>
        Effect.gen(function* () {
          const lastFrameAtMs = yield* Ref.make(0);
          const rpc = (req: NorthboundRpcCallPayload) => {
            if (req.method === "command.submit" && rejectSubmits) {
              return Effect.fail(new ProtocolInvariantError("BUSY", "retry later", true));
            }
            if (req.method === "sync.getDifference") {
              return Effect.succeed({
                serverNowMs: 2_000,
                result: {
                  kind: "delta",
                  agentId: AGENT,
                  eventLogId: "log-1",
                  fromPts: 1,
                  toPts: 1,
                  hasMore: false,
                  batches: [],
                },
              });
            }
            return Effect.succeed({ serverNowMs: 2_000, result: {} });
          };
          return {
            socketId: "s1",
            isAlive: () => true,
            lastFrameAtMs,
            ping: Effect.void,
            rpc: rpc as ScopedNorthboundTransport["rpc"],
          };
        }),
    }),
  );

  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const client = yield* AmgClientService;
        seedCardInKernel(client);
        yield* client.connect;

        const receipt = yield* client.submitMailboxCommand({
          agentId: AGENT,
          clientCommandId: "cmd-stop-1",
          command: {
            kind: "turn.interrupt",
            conversationId: CONV,
            runId: "run-1",
            expectedRunAttemptId: null,
            nowMs: 1_000,
          },
        });
        assert.equal(receipt.delivery, "queued_on_device");

        const target = client.kernel.bindRenderedApprovalTarget(AGENT, CONV, 1);
        const err = yield* Effect.flip(
          client.approveCard({
            agentId: AGENT,
            conversationId: CONV,
            convSeq: 1,
            optionId: "allow",
            commandId: "cmd-approve-blocked",
            renderedTarget: target,
          }),
        );
        assert.equal(err.code, "MAILBOX_PREDECESSOR_PENDING");

        const row = client.kernel.db
          .prepare("SELECT COUNT(*) AS cnt FROM local_approval_commands WHERE client_command_id = ?")
          .get("cmd-approve-blocked") as { cnt: number };
        assert.equal(row.cnt, 0, "前序校验失败时不应预先写入 local_approval_commands");
        rejectSubmits = false;
      }).pipe(
        Effect.provide(
          AmgClientService.makeLayer({ accountId: "acc-1", deviceId: "dev-1" }).pipe(
            Layer.provide(driver),
            Layer.provide(nodeClientLocalLayer),
          ),
        ),
      ),
    ),
  );
});

test("回归：真实驱动静默看门狗在墙钟回拨时收到下行帧，不应误杀健康连接", async () => {
  let slowReply: (() => void) | null = null;
  const pingReceived = Deferred.makeUnsafe<void>();
  const sendPong = Deferred.makeUnsafe<void>();

  const server = http.createServer((_req, res) => {
    res.end(JSON.stringify({ ticket: "t", expiresAtMs: 60_000, accountId: "acc-1", authorizationTtlMs: 600_000 }));
  });
  const wss = new WebSocketServer({ server });
  wss.on("connection", (ws) => {
    ws.on("message", (raw) => {
      const req = JSON.parse(String(raw)) as { rpcId: string; method: string };
      if (req.method === "ping") {
        Deferred.doneUnsafe(pingReceived, Effect.void);
        Effect.runPromise(Deferred.await(sendPong)).then(() => {
          ws.send(JSON.stringify({ type: "RPC_RES", rpcId: req.rpcId, ok: true, result: {}, serverNowMs: 1 }));
        });
        return;
      }
      if (req.method === "mailbox.listPending") {
        slowReply = () =>
          ws.send(JSON.stringify({ type: "RPC_RES", rpcId: req.rpcId, ok: true, result: [], serverNowMs: 1 }));
        return;
      }
      ws.send(JSON.stringify({ type: "RPC_RES", rpcId: req.rpcId, ok: true, result: {}, serverNowMs: 1 }));
    });
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;

  try {
    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          yield* TestClock.setTime(10_000);
          const client = yield* AmgClientService;
          yield* client.connect;

          const pendingRpc = yield* Effect.forkChild(client.listPendingMailbox(AGENT));
          yield* Effect.yieldNow;
          yield* TestClock.adjust("1000 millis");
          yield* Deferred.await(pingReceived);

          // 墙钟倒退到 baseline (10_000) 之前，然后 PONG 下行帧到达。
          yield* TestClock.setTime(9_000);
          yield* Deferred.succeed(sendPong, undefined);
          yield* Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 40)));

          // 推进到第 2 轮看门狗唤醒点（12_000）：看门狗用单调帧序号，不应误杀健康连接。
          yield* TestClock.setTime(12_000);
          yield* Effect.yieldNow;
          yield* Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 40)));

          assert.equal(client.getSnapshotSync().socketGeneration, 1, "收到 PONG 后健康连接不应被误杀");
          slowReply?.();
          const list = yield* Fiber.join(pendingRpc);
          assert.deepEqual(list, []);
        }).pipe(
          Effect.provide(
            AmgClientService.makeLayer({ accountId: "acc-1", deviceId: "dev-1" }).pipe(
              Layer.provide(
                makeLiveWebSocketDriverLayer({
                  gatewayHttpBaseUrl: `http://127.0.0.1:${port}`,
                  gatewayWsBaseUrl: `ws://127.0.0.1:${port}`,
                  accessToken: async () => "token",
                  accountId: "acc-1",
                  deviceId: "dev-1",
                  platform: "ios",
                  silentRpcTimeoutMs: 1_500,
                }).pipe(Layer.provide(platformLive)),
              ),
              Layer.provide(nodeClientLocalLayer),
            ),
          ),
        ),
      ).pipe(Effect.provide(TestClock.layer())),
    );
  } finally {
    wss.close();
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
});

test("回归：驱动层握手静默关闭应立即失败，ws.send 同步抛错应转为可重试 ProtocolInvariantError 且不泄漏", async () => {
  const httpLayer = Layer.succeed(
    ClientHttp,
    ClientHttp.of({
      fetch: async () => ({
        ok: true,
        status: 200,
        json: async () => ({
          ticket: "t1",
          expiresAtMs: 60_000,
          accountId: "acc-1",
          authorizationTtlMs: 600_000,
        }),
      }),
    }),
  );

  // 1) 握手期间对端静默关闭（未触发 onError）：须立即以 WS_UPGRADE_FAILED 失败，不能卡死。
  const closeOnHandshakeWs = Layer.succeed(
    ClientWebSocket,
    ClientWebSocket.of({
      open: (_url, handlers) => {
        queueMicrotask(() => handlers.onClose(1006, "silent_drop"));
        return {
          isOpen: () => false,
          send: () => {},
          close: () => {},
          terminate: () => {},
        };
      },
    }),
  );

  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const driver = yield* NorthboundTransportDriver;
        const err = yield* Effect.flip(driver.connect(() => {}, () => {}));
        assert.equal(err.code, "WS_UPGRADE_FAILED");
        assert.equal(err.retryable, true);
      }).pipe(
        Effect.provide(
          makeNorthboundDriverLayer({
            gatewayHttpBaseUrl: "https://gw.example",
            gatewayWsBaseUrl: "wss://gw.example",
            accessToken: async () => "token",
            accountId: "acc-1",
            deviceId: "dev-1",
            platform: "ios",
          }).pipe(Layer.provide(Layer.mergeAll(httpLayer, closeOnHandshakeWs))),
        ),
      ),
    ),
  );

  // 2) ws.send 同步抛错：应转为可重试 NORTHBOUND_WS_CLOSED，而不是未捕获 defect。
  let failSend = true;
  const flakySendWs = Layer.succeed(
    ClientWebSocket,
    ClientWebSocket.of({
      open: (_url, handlers) => {
        queueMicrotask(() => handlers.onOpen());
        return {
          isOpen: () => true,
          send: (raw) => {
            if (failSend) {
              throw new Error("socket write EPIPE");
            }
            const req = JSON.parse(raw) as { rpcId: string };
            queueMicrotask(() =>
              handlers.onMessage(
                JSON.stringify({ type: "RPC_RES", rpcId: req.rpcId, ok: true, result: { ok: 1 }, serverNowMs: 5 }),
              ),
            );
          },
          close: () => {},
          terminate: () => {},
        };
      },
    }),
  );

  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const driver = yield* NorthboundTransportDriver;
        const transport = yield* driver.connect(() => {}, () => {});
        const err = yield* Effect.flip(transport.rpc({ method: "ping" }));
        assert.equal(err.code, "NORTHBOUND_WS_CLOSED");
        assert.equal(err.retryable, true);

        failSend = false;
        const ok = yield* transport.rpc<{ readonly ok: number }>({ method: "ping" });
        assert.deepEqual(ok.result, { ok: 1 });
      }).pipe(
        Effect.provide(
          makeNorthboundDriverLayer({
            gatewayHttpBaseUrl: "https://gw.example",
            gatewayWsBaseUrl: "wss://gw.example",
            accessToken: async () => "token",
            accountId: "acc-1",
            deviceId: "dev-1",
            platform: "ios",
          }).pipe(Layer.provide(Layer.mergeAll(httpLayer, flakySendWs))),
        ),
      ),
    ),
  );
});

test("回归：AmgClientService 跨重启无服务端锚点且耗时加默认时钟误差跨越 TTL 时，应暂停发送而非放行", async () => {
  const dbDir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-outbox-uncertainty-"));
  const submitted: string[] = [];

  const offlineDriver = Layer.succeed(
    NorthboundTransportDriver,
    NorthboundTransportDriver.of({
      connect: () =>
        Effect.fail(new ProtocolInvariantError("WS_UPGRADE_FAILED", "offline", true)),
    }),
  );

  const onlineDriver = Layer.succeed(
    NorthboundTransportDriver,
    NorthboundTransportDriver.of({
      connect: () =>
        Effect.gen(function* () {
          const lastFrameAtMs = yield* Ref.make(0);
          return {
            socketId: "s-online",
            isAlive: () => true,
            lastFrameAtMs,
            ping: Effect.void,
            rpc: ((req: NorthboundRpcCallPayload) => {
              if (req.method === "command.submit") {
                submitted.push(req.params.clientCommandId);
                return Effect.succeed({
                  serverNowMs: 100 * DAY,
                  result: { delivery: "accepted_by_mailbox" },
                });
              }
              return Effect.succeed({ serverNowMs: 100 * DAY, result: {} });
            }) as ScopedNorthboundTransport["rpc"],
          };
        }),
    }),
  );

  try {
    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          yield* TestClock.setTime(100 * DAY);
          const client = yield* AmgClientService;
          const res = yield* client.submitMailboxCommand({
            agentId: AGENT,
            clientCommandId: "cmd-near-ttl",
            command: {
              kind: "turn.submit",
              conversationId: CONV,
              runId: "run-ttl",
              userItemId: "u-ttl",
              assistantItemId: "a-ttl",
              promptText: "hello",
              nowMs: 100 * DAY,
            },
          });
          assert.equal(res.delivery, "queued_on_device");
        }).pipe(
          Effect.provide(
            AmgClientService.makeLayer({
              accountId: "acc-1",
              deviceId: "dev-1",
              dbDir,
            }).pipe(Layer.provide(offlineDriver), Layer.provide(nodeClientLocalLayer)),
          ),
        ),
      ).pipe(Effect.provide(TestClock.layer())),
    );

    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          yield* TestClock.setTime(100 * DAY + 7 * DAY - MINUTE);
          const client = yield* AmgClientService;
          yield* client.connect;
          yield* Effect.yieldNow;
          assert.deepEqual(
            submitted,
            [],
            "无服务端锚点且耗时加时钟误差跨越 7 天 TTL 时，不得直接放行发送",
          );
          assert.equal(client.getSnapshotSync().outbox.length, 1);
        }).pipe(
          Effect.provide(
            AmgClientService.makeLayer({
              accountId: "acc-1",
              deviceId: "dev-1",
              dbDir,
            }).pipe(Layer.provide(onlineDriver), Layer.provide(nodeClientLocalLayer)),
          ),
        ),
      ).pipe(Effect.provide(TestClock.layer())),
    );
  } finally {
    fs.rmSync(dbDir, { recursive: true, force: true });
  }
});
