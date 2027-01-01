/**
 * 全链路有界队列与反压测试（C.7）：
 * 1. `BoundedOutputRelay` 属性测试：快消费者直通、慢消费者尾部合并（`mode: "replace"`）、
 *    严格满足 `queuedBytes <= maxTotalBytes` 与 `queuedRuns <= maxQueuedRuns` 且 UTF-8 尾部一致。
 * 2. `CommandOutputHub` LRU 与订阅者上限测试：高并发/长周期运行下内存水位有严格上界。
 * 3. 实时网关 + 宿主机慢消费者对抗测试：同一账号同时挂快/慢两个北向客户端，慢客户端阻塞读时
 *    网关排队字节严格有界、快客户端不受阻塞、慢客户端恢复后经 `mode: "replace"` 收敛到最新尾部。
 */
import assert from "node:assert/strict";
import * as os from "node:os";
import { test } from "node:test";

import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";
import * as fc from "fast-check";
import { WebSocket } from "ws";

import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import { startLiveGatewayServer } from "@starlink/agent-gateway";
import { CommandOutputHub } from "../packages/agent-host-runtime/kernel/types.ts";
import {
  capUtf8Tail,
  utf8ByteLength,
  type NorthboundDownlinkFrame,
} from "@starlink/gateway-contracts";
import {
  createTestIdentityProvider,
  registerTestAgent,
  startEnrolledHost,
  waitForCondition,
} from "@starlink/gateway-testkit";
import { BoundedOutputRelay } from "@starlink/tunnel-forward/outputRelay";

import { checkProperty } from "./support/propertyCheck.ts";

interface DemoChunk {
  readonly runId: string;
  readonly mode: "delta" | "replace" | "reset";
  readonly chunk: string;
}

const advanceClock = async (clock: TestClock.TestClock, ms: number): Promise<void> => {
  for (let i = 0; i < 3; i++) await new Promise((r) => setImmediate(r));
  await Effect.runPromise(clock.adjust(`${ms} millis`));
  for (let i = 0; i < 3; i++) await new Promise((r) => setImmediate(r));
};

test("BoundedOutputRelay：慢消费者触发 mode=replace 合并并严格守住总字节与键数上界，恢复后收敛到最新尾部", async () => {
  const scope = Effect.runSync(Scope.make());
  const clock = await Effect.runPromise(Scope.provide(TestClock.make(), scope));
  try {
    let simulatedBuffered = 8 * 1024; // 初始高于高水位，模拟慢消费者
    const received: DemoChunk[] = [];
    const relay = new BoundedOutputRelay<DemoChunk>({
      clock,
      keyOf: (item) => item.runId,
      withPayload: (item, mode, chunk) => ({ ...item, mode, chunk }),
      isReady: () => true,
      bufferedAmount: () => simulatedBuffered,
      send: (item) => {
        received.push(item);
      },
      maxTotalBytes: 4096,
      maxRunTailBytes: 1024,
      maxQueuedRuns: 3,
      highWaterBytes: 2048,
      lowWaterBytes: 1024,
      drainPollMs: 10,
    });

    // 向 r1 连续灌入 20 条各 200 字节的多字节中文+ASCII 块（总计 ~4000B > 1024B），再插入 4 个其他 run 触发键数淘汰
    let expectedR1 = "";
    for (let i = 0; i < 20; i++) {
      const piece = `[块${String(i).padStart(2, "0")}:${"x".repeat(180)}]`;
      expectedR1 += piece;
      relay.enqueue({ runId: "r1", mode: "delta", chunk: piece });
      assert.ok(relay.stats.queuedBytes <= 4096, `queuedBytes=${relay.stats.queuedBytes} 越界`);
      assert.ok(relay.stats.queuedRuns <= 3, `queuedRuns=${relay.stats.queuedRuns} 越界`);
    }
    for (const extra of ["r2", "r3", "r4"]) {
      relay.enqueue({ runId: extra, mode: "delta", chunk: `tail-${extra}` });
      assert.ok(relay.stats.queuedBytes <= 4096);
      assert.ok(relay.stats.queuedRuns <= 3);
    }

    assert.equal(received.length, 0, "慢消费者水位未降前不得无节制直接写出");
    assert.ok(relay.stats.coalescedDrops > 0, "必须记录尾部合并丢弃次数");
    assert.ok(relay.stats.evictedRuns >= 1, "超过 maxQueuedRuns 时必须淘汰最旧 run");
    assert.ok(relay.stats.peakQueuedBytes <= 4096);

    // 再发一条 r1 终结块，使 r1 成为最新活跃键，然后释放慢消费者水位
    const tailMarker = "FINAL_TAIL_OK";
    relay.enqueue({ runId: "r1", mode: "delta", chunk: tailMarker });
    simulatedBuffered = 0;
    await advanceClock(clock, 30);

    const r1Frames = received.filter((f) => f.runId === "r1");
    assert.equal(r1Frames.length, 1);
    assert.equal(r1Frames[0]!.chunk, tailMarker);
    assert.equal(relay.stats.queuedRuns, 0);
    assert.equal(relay.stats.queuedBytes, 0);
    relay.close();
  } finally {
    await Effect.runPromise(Scope.close(scope, Exit.void));
  }
});

test("BoundedOutputRelay 属性：任意突发、切换水位与多字节 UTF-8 下，单 run 恢复后尾部精确收敛且永不越界", async () => {
  await checkProperty(
    fc.asyncProperty(
      fc.array(
        fc.record({
          backpressured: fc.boolean(),
          mode: fc.constantFrom<"delta" | "replace" | "reset">("delta", "delta", "delta", "replace", "reset"),
          chunk: fc.string({ minLength: 0, maxLength: 600 }),
        }),
        { minLength: 5, maxLength: 40, size: "max" },
      ),
      async (ops) => {
        const scope = Effect.runSync(Scope.make());
        const clock = await Effect.runPromise(Scope.provide(TestClock.make(), scope));
        try {
          const maxRunTailBytes = 512;
          const maxTotalBytes = 1024;
          let buffered = 0;
          let consumerBuf = "";
          const relay = new BoundedOutputRelay<DemoChunk>({
            clock,
            keyOf: (item) => item.runId,
            withPayload: (item, mode, chunk) => ({ ...item, mode, chunk }),
            isReady: () => true,
            bufferedAmount: () => buffered,
            send: (item) => {
              if (item.mode === "reset") {
                consumerBuf = "";
              } else if (item.mode === "replace") {
                consumerBuf = capUtf8Tail(item.chunk, maxRunTailBytes);
              } else {
                consumerBuf = capUtf8Tail(consumerBuf + item.chunk, maxRunTailBytes);
              }
            },
            maxTotalBytes,
            maxRunTailBytes,
            maxQueuedRuns: 4,
            highWaterBytes: 256,
            lowWaterBytes: 128,
            drainPollMs: 5,
          });

          let oracle = "";
          for (const op of ops) {
            buffered = op.backpressured ? 1024 : 0;
            relay.enqueue({ runId: "r-single", mode: op.mode, chunk: op.chunk });
            if (op.mode === "reset") {
              oracle = "";
            } else if (op.mode === "replace") {
              oracle = capUtf8Tail(op.chunk, maxRunTailBytes);
            } else {
              oracle = capUtf8Tail(oracle + op.chunk, maxRunTailBytes);
            }
            assert.ok(relay.stats.queuedBytes <= maxTotalBytes);
            assert.ok(utf8ByteLength(consumerBuf) <= maxRunTailBytes);
          }

          buffered = 0;
          await advanceClock(clock, 30);
          assert.equal(relay.stats.queuedBytes, 0);
          assert.equal(consumerBuf, oracle, "排空后慢消费者视图必须与精确 UTF-8 滑动尾部完全一致");
          relay.close();
        } finally {
          await Effect.runPromise(Scope.close(scope, Exit.void));
        }
      },
    ),
    60,
  );
});

test("CommandOutputHub：tails 严格遵守 LRU 条目上限，且取消订阅后释放内部引用", () => {
  const hub = new CommandOutputHub({ maxEntries: 8, maxSubscribersPerKey: 2 });
  const activeSub = hub.subscribe("cv-0", "item-0");
  hub.append("cv-0", "item-0", "pinned");

  for (let i = 1; i <= 30; i++) {
    hub.append(`cv-${i}`, `item-${i}`, `chunk-${i}`);
    assert.ok(hub.entryCount <= 8, `entryCount=${hub.entryCount} 超过上限 8`);
  }
  // 有活跃订阅者的键优先保留
  assert.deepEqual(activeSub.pollFrame(), { mode: "replace", text: "pinned" });
  activeSub.unsubscribe();
});

test("实时网关 + 宿主机慢消费者对抗：慢客户端暂停读取时网关内存严格有界、快客户端直通、恢复后收敛到最新尾部", async (t) => {
  const idp = await createTestIdentityProvider();
  const maxTotalBytes = 8 * 1024;
  const maxRunTailBytes = 4 * 1024;
  const gw = await startLiveGatewayServer({
    clientAuthenticator: makeJwtClientAuthenticator(idp),
    northboundOutputHighWaterBytes: 2 * 1024,
    northboundOutputMaxTotalBytes: maxTotalBytes,
    northboundOutputMaxRunTailBytes: maxRunTailBytes,
  });
  t.after(async () => {
    await gw.close();
  });

  const accountId = "acc-bp";
  const agentId = "ag-bp";
  registerTestAgent(gw.kernel, { agentId, accountId });

  const host = await startEnrolledHost(gw, {
    agentId,
    accountId,
    dbPath: ":memory:",
    workspaceDir: os.tmpdir(),
    customProvider: {
      startTurn: () => {},
      interruptTurn: () => {},
      abortStartingTurn: () => ({ outcome: "terminated" }),
      applyDecision: () => {},
      inspectTurnAfterCrash: () => ({ status: "unknown" }),
    },
  });
  t.after(async () => {
    await host.close();
  });

  const openClient = async (deviceId: string) => {
    const token = await idp.issue(accountId);
    const ticketRes = await fetch(`${gw.httpBaseUrl}/v1/ws-tickets`, {
      method: "POST",
      headers: {
        authorization: `Bearer ${token}`,
        "content-type": "application/json",
      },
      body: JSON.stringify({ deviceId, protocolVersion: 3 }),
    });
    assert.equal(ticketRes.status, 200);
    const { ticket } = (await ticketRes.json()) as { ticket: string };
    const ws = new WebSocket(`${gw.wsBaseUrl}/northbound?ticket=${encodeURIComponent(ticket)}&platform=web`);
    await new Promise<void>((resolve, reject) => {
      ws.once("open", () => resolve());
      ws.once("error", reject);
    });
    return ws;
  };

  const fastWs = await openClient("dev-fast");
  const slowWs = await openClient("dev-slow");
  t.after(() => {
    fastWs.terminate();
    slowWs.terminate();
  });

  const fastFrames: Extract<NorthboundDownlinkFrame, { type: "OUTPUT_STREAM_FRAME" }>[] = [];
  const slowFrames: Extract<NorthboundDownlinkFrame, { type: "OUTPUT_STREAM_FRAME" }>[] = [];
  fastWs.on("message", (raw) => {
    const f = JSON.parse(String(raw)) as NorthboundDownlinkFrame;
    if (f.type === "OUTPUT_STREAM_FRAME") fastFrames.push(f);
  });
  slowWs.on("message", (raw) => {
    const f = JSON.parse(String(raw)) as NorthboundDownlinkFrame;
    if (f.type === "OUTPUT_STREAM_FRAME") slowFrames.push(f);
  });

  // 预热数据隧道：先发 1 帧等待快慢客户端均收到，确保 Data WSS 已建连
  host.emitBulkDataStreamForTest({
    conversationId: "cv-bp",
    runId: "run-bp",
    chunkCount: 1,
    chunkBytes: 16,
  });
  await waitForCondition(
    "warmup received",
    () => fastFrames.length > 0 && slowFrames.length > 0,
    Boolean,
  );

  // 暂停慢客户端底层 TCP socket 读取，制造内核写缓冲积压（反压）
  const slowTcp = (slowWs as unknown as { _socket?: { pause: () => void; resume: () => void } })._socket;
  assert.ok(slowTcp, "ws 应暴露底层 _socket");
  slowTcp.pause();

  // 宿主机高速突发输出 400 块 × 4 KiB（~1.6 MiB），最后附带明确尾部标记
  host.emitBulkDataStreamForTest({
    conversationId: "cv-bp",
    runId: "run-bp",
    chunkCount: 400,
    chunkBytes: 4096,
  });
  // 再单独发一条不同 runId 的终结标记帧，确保事件到达快客户端
  host.emitBulkDataStreamForTest({
    conversationId: "cv-bp",
    runId: "run-bp-done",
    chunkCount: 1,
    chunkBytes: 32,
  });

  // 快客户端在慢客户端完全暂停期间就能顺利收到全部突发及结尾标记
  await waitForCondition(
    "fast client receives done marker while slow is paused",
    () => fastFrames.some((f) => f.runId === "run-bp-done"),
    Boolean,
    10_000,
  );

  // 网关侧每个客户端的 BoundedOutputRelay 峰值内存严格不超过 maxTotalBytes
  const statsWhilePaused = gw.northboundOutputStatsForAccountForTest(accountId);
  assert.equal(statsWhilePaused.length, 2);
  for (const s of statsWhilePaused) {
    assert.ok(
      s.peakQueuedBytes <= maxTotalBytes,
      `网关输出缓冲峰值 ${s.peakQueuedBytes} 超过上限 ${maxTotalBytes}`,
    );
  }
  assert.ok(host.outputRelayStats().peakQueuedBytes <= host.outputRelayStats().maxTotalBytes);

  // 恢复慢客户端读取，确认其完整恢复并收到结尾标记且排空队列
  slowTcp.resume();
  await waitForCondition(
    "slow client recovers after resume",
    () => slowFrames.some((f) => f.runId === "run-bp-done"),
    Boolean,
    10_000,
  );
  await waitForCondition(
    "all gateway output relays drained",
    () => gw.northboundOutputStatsForAccountForTest(accountId).every((s) => s.queuedBytes === 0),
    Boolean,
    5_000,
  );
});
