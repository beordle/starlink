/**
 * `Starlink-Forward` Pre-Launch Fault-Injection & Live Multi-Cluster Reverse-Tunnel E2E Suite (`VF1–VF10`).
 *
 * Implements 100% of the 9 pre-launch fault-injection requirements in `Starlink-Forward` §7 (`VF1–VF9`)
 * using `Effect v4` (`TestClock` deterministic time travel + zero-Fiber-allocation `FourTierStreamMux`),
 * plus `VF10` real live HTTP + WebSocket on-demand tunnel coalescing & half-open `SOUTH_PUB_ACK` survival!
 */
import * as assert from "node:assert/strict";
import * as http from "node:http";
import type { AddressInfo } from "node:net";
import * as os from "node:os";
import { describe, it } from "node:test";

import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";

import { startLiveGatewayServer } from "@starlink/agent-gateway";
import { asMonotonicMs } from "@starlink/gateway-contracts";
import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import { createTestIdentityProvider, registerTestAgent, startEnrolledHost } from "@starlink/gateway-testkit";
import { ProtocolInvariantError } from "@starlink/gateway-contracts";
import {
  BidirectionalHeartbeatMonitor,
  ByomSecurityGate,
  FourTierStreamMux,
  LayeredGatewayAdmissionGate,
  MultiClusterDirectory,
  OnDemandForwardPool,
  PodDrainStateMachine,
  PodMemoryBudget,
  TunnelBackoffController,
  WorkerActiveConnectionFence,
  computeFleetFirstWaveWindowMs,
  makeSeededUniformRng,
} from "@starlink/tunnel-forward";

async function waitForCondition<T>(
  label: string,
  probe: () => Promise<T> | T,
  predicate: (val: T) => boolean,
  timeoutMs = 5_000,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let lastVal!: T;
  while (Date.now() < deadline) {
    lastVal = await probe();
    if (predicate(lastVal)) return lastVal;
    await new Promise((r) => setTimeout(r, 20));
  }
  throw new Error(`Timed out waiting for ${label}; lastVal=${JSON.stringify(lastVal)}`);
}

describe("Starlink-Forward Fault-Injection & Live Reverse-Tunnel Verification (VF1..VF10)", () => {
  it("VF1: 100 concurrent cold Attach requests -> 1 single-flight Forward dial, partial/full cancel safety, and 60s±20% idle close", async () => {
    const program = Effect.gen(function* () {
      let dialCalls = 0;
      let closedHandles = 0;
      const dialGate = yield* Deferred.make<void>();

      const backoff = new TunnelBackoffController({
        baseMs: 500,
        capMs: 15_000,
        rng: makeSeededUniformRng(101),
      });
      const pool = new OnDemandForwardPool<{ readonly id: string }>({
        backoff,
        idleBaseMs: 60_000,
        rng: makeSeededUniformRng(202),
        dial: (epoch) =>
          Effect.acquireRelease(
            Effect.gen(function* () {
              dialCalls += 1;
              yield* Deferred.await(dialGate);
              return { id: `fwd_conn_${epoch}` };
            }),
            () => Effect.sync(() => (closedHandles += 1)),
            { interruptible: true },
          ),
      });

      // 1. Launch 100 concurrent cold `acquireStream` fibers:
      // 40 have a short 200ms budget (will time out while dial takes 500ms); 60 have a 5_000ms budget!
      const callers = yield* Scope.make();
      const fibers = [];
      for (let i = 0; i < 100; i++) {
        const budgetMs = i < 40 ? 200 : 5_000;
        const f = yield* pool
          .acquireStream({ budgetMs })
          .pipe(Scope.provide(callers), Effect.exit, Effect.forkChild);
        fibers.push(f);
      }

      yield* TestClock.adjust("1 millis");
      assert.equal(dialCalls, 1, "100 concurrent cold requests MUST coalesce into 1 dial");

      // Advance 250ms: the 40 short-budget callers time out, but 60 callers are still waiting, so the single-flight dial MUST continue!
      yield* TestClock.adjust("250 millis");
      yield* Effect.yieldNow;
      assert.equal(pool.snapshot.dialInFlight, true);
      assert.equal(pool.snapshot.pendingWaiters, 60);

      // Complete the dial at t=250ms -> all 60 remaining waiters receive their stream lease from the single connection!
      yield* Deferred.succeed(dialGate, undefined);
      yield* Effect.yieldNow;

      const results = [];
      for (const f of fibers) {
        results.push(yield* Fiber.join(f));
      }
      const timedOutCount = results.filter((r) => Exit.isFailure(r)).length;
      assert.equal(timedOutCount, 40);
      assert.equal(results.filter(Exit.isSuccess).length, 60);
      assert.equal(dialCalls, 1);
      assert.equal(pool.snapshot.activeStreams, 60);

      // Release all 60 stream leases -> idle timer (`60s ± 20%`, max 72s) starts!
      yield* Scope.close(callers, Exit.void);
      assert.equal(pool.snapshot.activeStreams, 0);
      assert.equal(pool.snapshot.hasReadyHandle, true);

      // Advance 30s (< 48s min jitter) -> tunnel is STILL warm for reuse!
      yield* TestClock.adjust("30 seconds");
      assert.equal(pool.snapshot.hasReadyHandle, true);

      // Advance another 45s (total 75s > 72s max jitter) -> tunnel auto-closes cleanly with 0 backoff penalty!
      yield* TestClock.adjust("45 seconds");
      yield* Effect.yieldNow;
      assert.equal(pool.snapshot.hasReadyHandle, false);
      assert.equal(pool.totalIdleCloses, 1);
      assert.equal(closedHandles, 1);
      assert.equal(backoff.state.failures, 0);

      // 2. Full cancellation test: all 10 callers time out before dial finishes -> 0 retained idle handle!
      const slowGate = yield* Deferred.make<void>();
      const pool2 = new OnDemandForwardPool<{ readonly id: string }>({
        rng: () => 0.5,
        backoff,
        dial: (ep) =>
          Effect.gen(function* () {
            yield* Deferred.await(slowGate);
            return { id: `late_${ep}` };
          }),
      });
      const cancelledFibers = [];
      for (let i = 0; i < 10; i++) {
        cancelledFibers.push(
          yield* pool2.acquireStream({ budgetMs: 100 }).pipe(Effect.scoped, Effect.exit, Effect.forkChild),
        );
      }
      yield* Effect.yieldNow;
      yield* TestClock.adjust("150 millis");
      for (const f of cancelledFibers) {
        const ex = yield* Fiber.join(f);
        assert.equal(Exit.isFailure(ex), true);
      }
      yield* Deferred.succeed(slowGate, undefined);
      yield* Effect.yieldNow;
      assert.equal(pool2.snapshot.hasReadyHandle, false);
    }).pipe(Effect.provide(TestClock.layer()));

    await Effect.runPromise(program);
  });

  it("隧道池：发起拨号的请求离开后，拨号继续为其他请求服务，隧道闲置后照常关闭", async () => {
    let closed = 0;
    await Effect.runPromise(
      Effect.gen(function* () {
        const pool = new OnDemandForwardPool<{ readonly id: number }>({
          backoff: new TunnelBackoffController({ rng: () => 0.5 }),
          idleBaseMs: 60_000,
          rng: () => 0.5,
          dial: (id) =>
            Effect.acquireRelease(
              Effect.as(Effect.sleep("500 millis"), { id }),
              () => Effect.sync(() => (closed += 1)),
              { interruptible: true },
            ),
        });
        const request = Effect.scoped(pool.acquireStream({ budgetMs: 5_000 }));
        const first = yield* Effect.forkDetach(request);
        const second = yield* Effect.forkDetach(request);
        yield* TestClock.adjust("100 millis");
        yield* Fiber.interrupt(first);
        yield* TestClock.adjust("400 millis");
        assert.deepEqual(yield* Fiber.join(second), { id: 1 });
        assert.equal(closed, 0);
        yield* TestClock.adjust("60 seconds");
        assert.equal(closed, 1);
      }).pipe(Effect.provide(TestClock.layer())),
    );
  });

  it("隧道池：宿主机仍在上行输出时不算闲置，输出停止后才开始计时", async () => {
    let closed = 0;
    await Effect.runPromise(
      Effect.gen(function* () {
        const pool = new OnDemandForwardPool<{ readonly id: number }>({
          backoff: new TunnelBackoffController({ rng: () => 0.5 }),
          idleBaseMs: 60_000,
          rng: () => 0.5,
          dial: (id) => Effect.acquireRelease(Effect.succeed({ id }), () => Effect.sync(() => (closed += 1))),
        });
        const tunnel = yield* Effect.scoped(pool.acquireStream({ budgetMs: 1_000 }));
        for (let i = 1; i <= 4; i++) {
          yield* TestClock.adjust("30 seconds");
          pool.noteTraffic(tunnel, asMonotonicMs(i * 30_000));
        }
        yield* TestClock.adjust("59 seconds");
        assert.equal(closed, 0);
        yield* TestClock.adjust("1 seconds");
        assert.equal(closed, 1);
      }).pipe(Effect.provide(TestClock.layer())),
    );
  });

  it("隧道池：闲置计时期间若有新流复用，到原定闲置点绝不误关活跃隧道", async () => {
    let closed = 0;
    await Effect.runPromise(
      Effect.gen(function* () {
        const pool = new OnDemandForwardPool<{ readonly id: number }>({
          backoff: new TunnelBackoffController({ rng: () => 0.5 }),
          idleBaseMs: 60_000,
          rng: () => 0.5,
          dial: (id) => Effect.acquireRelease(Effect.succeed({ id }), () => Effect.sync(() => (closed += 1))),
        });
        // 第一条流结束，武装 60s 闲置回收纤程。
        yield* Effect.scoped(pool.acquireStream({ budgetMs: 1_000 }));
        yield* TestClock.adjust("10 seconds");
        assert.equal(closed, 0);
        // 第 10s 新流复用同一条隧道并持续 70s（跨过原定第 60s 闲置点）。
        const secondScope = yield* Scope.make();
        yield* pool.acquireStream({ budgetMs: 1_000 }).pipe(Scope.provide(secondScope));
        yield* TestClock.adjust("70 seconds");
        assert.equal(closed, 0, "新流活跃期间原定闲置回收纤程不得误关隧道");
        assert.equal(pool.snapshot.activeStreams, 1);
        // 关闭第二条流后重新计时 60s，到期才应关闭。
        yield* Scope.close(secondScope, Exit.void);
        yield* TestClock.adjust("59 seconds");
        assert.equal(closed, 0);
        yield* TestClock.adjust("1 seconds");
        assert.equal(closed, 1);
      }).pipe(Effect.provide(TestClock.layer())),
    );
  });

  it("VF2: 50,000-worker fleet reconnect storm N/R smoothing, 60s+2-Pong backoff reset rule, and 429/503 admission buckets", () => {
    // 1. 50,000 disconnected workers vs sustainable 1,000/s -> first-wave window = 50,000ms:
    const disconnected = 50_000;
    const sustainablePerSec = 1_000;
    const windowMs = computeFleetFirstWaveWindowMs({
      disconnectedWorkers: disconnected,
      sustainableReconnectPerSec: sustainablePerSec,
    });
    assert.equal(windowMs, 50_000);

    const perSecBuckets = new Array<number>(50).fill(0);
    for (let i = 0; i < disconnected; i++) {
      const ctrl = new TunnelBackoffController({
        baseMs: 1_000,
        capMs: 60_000,
        fleetWindowMs: windowMs,
        rng: makeSeededUniformRng(0x10000 + i * 7919),
      });
      const res = ctrl.onRetryableFailure(asMonotonicMs(0));
      const sec = Math.min(49, Math.floor((res.delayMs - res.floorMs) / 1000));
      perSecBuckets[sec]! += 1;
    }
    const peakPerSec = Math.max(...perSecBuckets);
    const minPerSec = Math.min(...perSecBuckets);
    // Uniform across 50s -> mean 1,000/s, binomial 4-sigma < 1,150/s (NO 50,000 spike at t=0!):
    assert.ok(peakPerSec <= 1_150, `Expected peak <= 1150/s, got ${peakPerSec}`);
    assert.ok(minPerSec >= 850, `Expected min >= 850/s, got ${minPerSec}`);

    // 2. Stability reset rule: `READY < 60s` or `< 2 Pongs` MUST NOT reset failure counter!
    const flapping = new TunnelBackoffController({
      baseMs: 1_000,
      capMs: 60_000,
      rng: () => 0.99,
    });
    flapping.onRetryableFailure(asMonotonicMs(1_000));
    assert.equal(flapping.state.failures, 1);

    // Connects at t=2_000, receives 2 Pongs, but drops after 59s (< 60s!) -> failures MUST advance to 2!
    flapping.markReady(asMonotonicMs(2_000));
    assert.equal(flapping.recordValidPong(asMonotonicMs(22_000)), false);
    assert.equal(flapping.recordValidPong(asMonotonicMs(42_000)), false);
    assert.equal(flapping.state.failures, 1);
    flapping.onRetryableFailure(asMonotonicMs(61_000));
    assert.equal(flapping.state.failures, 2);

    // Connects at t=100_000, stays up 65s, but only receives 1 Pong -> STILL MUST NOT reset!
    flapping.markReady(asMonotonicMs(100_000));
    assert.equal(flapping.recordValidPong(asMonotonicMs(165_000)), false);
    assert.equal(flapping.state.failures, 2);

    // Receives 2nd Pong at t=166_000 (>= 60s continuous READY AND >= 2 valid Pongs) -> RESETS to 0!
    assert.equal(flapping.recordValidPong(asMonotonicMs(166_000)), true);
    assert.equal(flapping.state.failures, 0);

    // 3. `Retry-After` HTTP-date floor & Layered Admission Gate (`429` tenant vs `503` pool):
    const waitWithHeader = flapping.onRetryableFailure(asMonotonicMs(200_000), {
      retryAfterHeader: "Wed, 21 Oct 2026 07:28:15 GMT",
      responseDateHeaderMs: Date.parse("Wed, 21 Oct 2026 07:28:00 GMT"),
    });
    assert.ok(
      waitWithHeader.delayMs >= 15_000,
      `Expected >= 15000ms floor, got ${waitWithHeader.delayMs}`,
    );

    const gate = new LayeredGatewayAdmissionGate({
      poolHandshakeRatePerSec: 10,
      poolHandshakeBurst: 10,
      poolRegisterRatePerSec: 10,
      poolRegisterBurst: 10,
      tenantRatePerSec: 1,
      tenantBurst: 2,
    });
    assert.equal(gate.admitPreHandshake(1_000, "acc-noisy").ok, true);
    assert.equal(gate.admitPreHandshake(1_000, "acc-noisy").ok, true);
    const tenantDenied = gate.admitPreHandshake(1_000, "acc-noisy");
    assert.equal(tenantDenied.ok, false);
    if (!tenantDenied.ok) {
      assert.equal(tenantDenied.httpStatus, 429);
    }
    // Other tenant is unaffected by noisy tenant's 429!
    assert.equal(gate.admitPreHandshake(1_000, "acc-quiet").ok, true);
  });

  it("VF3: Slow terminal consumer (64KiB / 5s) -> resets ONLY slow stream with SLOW_CONSUMER, healthy stream & Pod memory unaffected", () => {
    const podBudget = new PodMemoryBudget(512 * 1024 * 1024);
    const mux = new FourTierStreamMux({
      podBudget,
      maxFrameSliceBytes: 16 * 1024,
      maxStreamQueuedBytes: 64 * 1024,
      slowConsumerTimeoutMs: 5_000,
    });

    // Stream 1 (`slow`): 0 downstream credit -> blocks immediately at 64KiB!
    assert.equal(
      mux.openStreamSync({
        streamId: 1,
        requestId: "req-slow",
        mode: "interactive",
        nowMs: 1_000,
        initialCreditBytes: 0,
      }).ok,
      true,
    );
    // Stream 2 (`healthy`): normal credit -> must keep flowing with 0 head-of-line blocking!
    assert.equal(
      mux.openStreamSync({
        streamId: 2,
        requestId: "req-fast",
        mode: "interactive",
        nowMs: 1_000,
        initialCreditBytes: 128 * 1024,
      }).ok,
      true,
    );

    // Fill Stream 1 up to its 64KiB ceiling; 5th chunk triggers `STREAM_BACKPRESSURE`:
    const chunk16k = new Uint8Array(16 * 1024).fill(0x41);
    for (let i = 0; i < 4; i++) {
      assert.equal(mux.pushChunkSync(1, chunk16k, 1_000).ok, true);
    }
    const overPush = mux.pushChunkSync(1, new Uint8Array(1), 1_000);
    assert.equal(overPush.ok, false);
    if (!overPush.ok) {
      assert.equal(overPush.code, "STREAM_BACKPRESSURE");
    }

    // Push 32KiB on Stream 2 and drain -> Stream 2 drains cleanly in two 16KiB slices while Stream 1 is stuck!
    assert.equal(mux.pushChunkSync(2, new Uint8Array(32 * 1024).fill(0x42), 2_000).ok, true);
    const slices = mux.drainScheduledSlicesSync(2_000, 8);
    assert.equal(slices.length, 2);
    assert.equal(slices[0]?.streamId, 2);
    assert.equal(slices[0]?.payload.byteLength, 16 * 1024);
    assert.equal(slices[1]?.streamId, 2);
    assert.equal(slices[1]?.payload.byteLength, 16 * 1024);

    // At t=5_999ms (< 5s blocked), Stream 1 is not yet reaped:
    assert.equal(mux.sweepSlowConsumersSync(5_999).length, 0);

    // At t=6_001ms (> 5s blocked at 64KiB), ONLY Stream 1 is reset with `SLOW_CONSUMER` and its 64KiB is freed!
    const reaped = mux.sweepSlowConsumersSync(6_001);
    assert.deepEqual(reaped, [{ streamId: 1, requestId: "req-slow", code: "SLOW_CONSUMER" }]);
    assert.equal(mux.stats.activeStreamCount, 1);
    assert.equal(mux.stats.tunnelQueuedBytes, 0);
    assert.equal(mux.stats.podUsedBytes, 64 * 1024, "只剩健康流的预留");

    // Stream 2 continues working normally after Stream 1 was reset:
    assert.equal(mux.pushChunkSync(2, chunk16k, 6_010).ok, true);
    assert.equal(mux.drainScheduledSlicesSync(6_010, 2).length, 1);
  });

  it("VF4: Forward tunnel breaks mid-task -> ZERO auto-replay, explicit OUTCOME_UNKNOWN / STREAM_INTERRUPTED", () => {
    const mux = new FourTierStreamMux();
    // Stream 10: `OPEN` sent on wire, no `OPEN_OK` yet -> `OUTCOME_UNKNOWN` (`autoReplayed: false`)
    mux.openStreamSync({ streamId: 10, requestId: "req-unack", mode: "endpoint_http", nowMs: 100 });
    // Stream 11: `OPEN_OK` received + 16KiB already streamed -> `STREAM_INTERRUPTED` (`autoReplayed: false`)
    mux.openStreamSync({ streamId: 11, requestId: "req-mid", mode: "interactive", nowMs: 100 });
    mux.confirmOpenOkSync(11, 110);
    mux.pushChunkSync(11, new Uint8Array(16 * 1024), 120);
    mux.drainScheduledSlicesSync(120, 2);

    const outcomes = mux.abortEntireTunnelOnTransportBreakSync();
    assert.deepEqual(outcomes, [
      {
        streamId: 10,
        requestId: "req-unack",
        status: "OUTCOME_UNKNOWN",
        autoReplayed: false,
      },
      {
        streamId: 11,
        requestId: "req-mid",
        status: "STREAM_INTERRUPTED",
        autoReplayed: false,
      },
    ]);
    assert.equal(mux.stats.activeStreamCount, 0);
    assert.equal(mux.stats.podUsedBytes, 0);
  });

  it("VF5: Gateway crashes without unregistering route -> rebooted bootId mismatch & expired old bootId lease immediately reject stale 4-tuple route", () => {
    const dir = new MultiClusterDirectory();
    dir.renewGatewayProcessLease({
      clusterId: "cell-ap-1",
      gatewayId: "gw-pod-7",
      bootId: "boot_old_1",
      internalEndpoint: "10.0.1.7:9443",
      draining: false,
      nowMs: 1_000,
      ttlMs: 30_000,
    });
    dir.registerWorkerRoute({
      clusterId: "cell-ap-1",
      pool: "forward",
      accountId: "acc-1",
      agentId: "ag-1",
      gatewayId: "gw-pod-7",
      bootId: "boot_old_1",
      connId: "conn_99",
      workerBootId: "wboot_1",
      workerConnSeq: 1,
      registeredAtMs: 1_000,
    });

    assert.equal(dir.resolveRoute("forward", "ag-1", 2_000).found, true);

    // `gw-pod-7` suffers `SIGKILL` (no CAS unregister!) and restarts with same `gatewayId` & IP, but NEW `bootId = boot_new_2`:
    // Old `(gw-pod-7, boot_old_1)` process lease is never renewed and expires at t=31_000ms while `boot_new_2` is healthy!
    dir.renewGatewayProcessLease({
      clusterId: "cell-ap-1",
      gatewayId: "gw-pod-7",
      bootId: "boot_new_2",
      internalEndpoint: "10.0.1.7:9443",
      draining: false,
      nowMs: 32_000,
      ttlMs: 30_000,
    });

    const lookupAfterCrash = dir.resolveRoute("forward", "ag-1", 32_000);
    assert.deepEqual(lookupAfterCrash, {
      found: false,
      reason: "GATEWAY_LEASE_EXPIRED",
    });
  });

  it("VF6: Redis failover rollback (A -> B -> A) while A & B both live -> 0 new streams accepted on A, route auto-repaired to B, 0 Redis writes on Ping", () => {
    const dir = new MultiClusterDirectory();
    dir.renewGatewayProcessLease({
      clusterId: "cell-1",
      gatewayId: "gw-1",
      bootId: "gboot-1",
      internalEndpoint: "10.0.0.1:9443",
      draining: false,
      nowMs: 1_000,
      ttlMs: 100_000,
    });
    dir.renewGatewayProcessLease({
      clusterId: "cell-1",
      gatewayId: "gw-2",
      bootId: "gboot-2",
      internalEndpoint: "10.0.0.2:9443",
      draining: false,
      nowMs: 1_000,
      ttlMs: 100_000,
    });

    let repairedToConn: { connId: string; seq: number } | null = null;
    const workerFence = new WorkerActiveConnectionFence({
      workerBootId: "wboot_ag1",
      initialAuthorityEpoch: 5,
      onRepairActiveRoute: (activeConnId, activeConnSeq) => {
        repairedToConn = { connId: activeConnId, seq: activeConnSeq };
        dir.registerWorkerRoute({
          clusterId: "cell-1",
          pool: "forward",
          accountId: "acc-1",
          agentId: "ag-1",
          gatewayId: "gw-2",
          bootId: "gboot-2",
          connId: activeConnId,
          workerBootId: "wboot_ag1",
          workerConnSeq: activeConnSeq,
          registeredAtMs: 5_000,
        });
      },
    });

    // t0: Connection A (`conn-A`, seq=1) registers on `gw-1`:
    const aAct = workerFence.activateNewConnectionSync("conn-A");
    assert.equal(aAct.workerConnSeq, 1);
    dir.registerWorkerRoute({
      clusterId: "cell-1",
      pool: "forward",
      accountId: "acc-1",
      agentId: "ag-1",
      gatewayId: "gw-1",
      bootId: "gboot-1",
      connId: "conn-A",
      workerBootId: "wboot_ag1",
      workerConnSeq: 1,
      registeredAtMs: 1_500,
    });
    const snapshotA = dir.snapshotRouteForRollbackTest("forward", "ag-1")!;

    // Verify 1,000 Ping/Pong heartbeats cause ZERO Redis writes:
    const writesBeforePings = dir.redisWriteCount;
    const hb = new BidirectionalHeartbeatMonitor({ rng: () => 0.5 });
    for (let i = 0; i < 1_000; i++) {
      const p = hb.stepProbeTick();
      assert.equal(p.status, "send_ping");
      if (p.status === "send_ping") {
        dir.handleWorkerPingInMemoryOnly();
        assert.equal(hb.receivePong(p.nonce), true);
      }
    }
    assert.equal(dir.redisWriteCount, writesBeforePings, "Heartbeats MUST perform 0 Redis writes");
    assert.equal(dir.pingCount, 1_000);

    // t1..t2: Worker switches active to Connection B (`conn-B`, seq=2) on `gw-2` BEFORE publishing B:
    const bAct = workerFence.activateNewConnectionSync("conn-B");
    assert.equal(bAct.workerConnSeq, 2);
    dir.registerWorkerRoute({
      clusterId: "cell-1",
      pool: "forward",
      accountId: "acc-1",
      agentId: "ag-1",
      gatewayId: "gw-2",
      bootId: "gboot-2",
      connId: "conn-B",
      workerBootId: "wboot_ag1",
      workerConnSeq: 2,
      registeredAtMs: 3_000,
    });

    // t3: Redis failover rolls directory route BACK to `A` while BOTH `A` and `B` are still open!
    dir.forceRedisRollbackForTest("forward", "ag-1", snapshotA);
    const rolledLookup = dir.resolveRoute("forward", "ag-1", 4_000);
    assert.equal(rolledLookup.found && rolledLookup.route.connId, "conn-A");

    // Gateway follows rolled-back route to `A` and attempts to `OPEN` a new stream on `A`:
    // Worker fence MUST reject 100% of new `OPEN`s on `A` with `STALE_ROUTE` AND auto-repair Redis back to `B`!
    const openOnA = workerFence.evaluateIncomingOpenSync({
      incomingConnId: "conn-A",
      incomingConnSeq: 1,
      requestAuthorityEpoch: 5,
    });
    assert.deepEqual(openOnA, {
      ok: false,
      code: "STALE_ROUTE",
      activeWorkerConnSeq: 2,
    });
    assert.deepEqual(repairedToConn, { connId: "conn-B", seq: 2 });

    // Directory now points to `B` again, and `OPEN` on `B` succeeds (while stale authorityEpoch=4 is fenced!):
    const repairedLookup = dir.resolveRoute("forward", "ag-1", 5_100);
    assert.equal(repairedLookup.found && repairedLookup.route.connId, "conn-B");
    assert.equal(
      workerFence.evaluateIncomingOpenSync({
        incomingConnId: "conn-B",
        incomingConnSeq: 2,
        requestAuthorityEpoch: 5,
      }).ok,
      true,
    );
    assert.deepEqual(
      workerFence.evaluateIncomingOpenSync({
        incomingConnId: "conn-B",
        incomingConnSeq: 2,
        requestAuthorityEpoch: 4,
      }),
      { ok: false, code: "EPOCH_FENCED", activeWorkerConnSeq: 2 },
    );
  });

  it("VF7: NAT silently drops idle connection -> bidirectional 20s±10% Ping detects 2 missed Pongs (~40s) and rejects forged nonces", () => {
    const hb = new BidirectionalHeartbeatMonitor({
      periodBaseMs: 20_000,
      maxMissedPongs: 2,
      rng: makeSeededUniformRng(777),
    });
    const stagger = hb.nextInitialStaggerMs();
    const interval = hb.nextIntervalMs();
    assert.ok(stagger >= 10 && stagger < 20_000);
    assert.ok(interval >= 18_000 && interval <= 22_000);

    // Tick 1 (t=20s): sends `hb_1`; NAT silently drops packets (and a late/forged Pong nonce arrives):
    const tick1 = hb.stepProbeTick();
    assert.deepEqual(tick1, { status: "send_ping", nonce: "hb_1" });
    assert.equal(hb.receivePong("hb_wrong_nonce"), false);

    // Tick 2 (t=40s): 1st missed Pong recorded, sends `hb_2`:
    const tick2 = hb.stepProbeTick();
    assert.deepEqual(tick2, { status: "send_ping", nonce: "hb_2" });

    // Tick 3 (t=60s -> 2 consecutive unanswered Pings = 40s half-open window): marks `dead_half_open`!
    const tick3 = hb.stepProbeTick();
    assert.deepEqual(tick3, { status: "dead_half_open", missedPongs: 2 });
  });

  it("VF8: Gateway rolling upgrade (105s PodDrainStateMachine) -> idempotent preStop+SIGTERM, 0 new upgrades/OPENs, 45s normal finish, 75s DRAIN_DEADLINE cutoff", () => {
    const drain = new PodDrainStateMachine({
      batchSignalWindowMs: 30_000,
      hardStreamCutoffOffsetMs: 75_000,
      totalGraceBudgetMs: 105_000,
    });

    assert.equal(drain.registerConnection("conn-active-1", "ag-1"), true);
    assert.equal(drain.registerConnection("conn-active-2", "ag-2"), true);
    assert.equal(drain.registerConnection("conn-idle-3", "ag-3"), true);

    assert.equal(drain.tryOpenStream(101, "conn-active-1", "req-short-45s"), true);
    assert.equal(drain.tryOpenStream(102, "conn-active-2", "req-long-hang"), true);

    // 0s: `preStop` initiates DRAINING at t=10_000ms:
    const first = drain.initiateDrain(10_000);
    assert.equal(first.newlyEntered, true);
    assert.equal(first.startedAtMs, 10_000);
    assert.equal(first.drainFrames.length, 3);
    assert.equal(drain.isReadyForLoadBalancer, false);
    assert.equal(drain.deadlines.hardStreamCutoffAtMs, 85_000);
    assert.equal(drain.deadlines.podExitDeadlineAtMs, 115_000);

    for (const df of first.drainFrames) {
      assert.ok(df.earliestRedialAtMs >= 10_000 && df.earliestRedialAtMs < 40_000);
      assert.equal(df.hardCloseAtMs, 85_000);
    }

    // 2s: `SIGTERM` arrives -> MUST be strictly idempotent and NEVER reset the 105s deadline!
    const second = drain.initiateDrain(12_000);
    assert.equal(second.newlyEntered, false);
    assert.equal(second.startedAtMs, 10_000);
    assert.equal(drain.deadlines.hardStreamCutoffAtMs, 85_000);

    // New upgrades and new `OPEN`s during DRAINING are 100% rejected:
    assert.equal(drain.registerConnection("conn-late", "ag-4"), false);
    assert.equal(drain.tryOpenStream(103, "conn-active-1", "req-late"), false);
    assert.equal(drain.rejectedNewUpgrades, 1);
    assert.equal(drain.rejectedNewOpens, 1);

    // Idle connection `conn-idle-3` closes immediately while active streams keep draining:
    const p1 = drain.advanceDrainClock(25_000);
    assert.equal(p1.phase, "signaling_0_30s");
    assert.deepEqual(p1.closedConnIds, ["conn-idle-3"]);

    // 45s (`t=55_000`): Stream 101 finishes normally!
    const p2 = drain.advanceDrainClock(55_000);
    assert.equal(p2.phase, "draining_30_75s");
    assert.equal(drain.completeStreamNormally(101), true);
    assert.equal(drain.completedNormallyDuringDrain, 1);

    // 75s (`t=85_000`, 30s before 105s SIGKILL): residual Stream 102 is interrupted with explicit `DRAIN_DEADLINE`!
    const p3 = drain.advanceDrainClock(85_000);
    assert.equal(p3.phase, "cutoff_75_90s");
    assert.deepEqual(p3.newlyInterrupted, [{ streamId: 102, requestId: "req-long-hang" }]);
  });

  it("VF9: Cross-tenant OPEN and arbitrary Pod IP blocked, with ZERO secrets/payloads in audit logs", () => {
    const gate = new ByomSecurityGate();

    // 1. Cross-tenant `OPEN` & client-specified internal Pod IP -> blocked immediately:
    const sensitivePayload = {
      commandBody: "SECRET_COMMAND_RM_RF",
      terminalInput: "export AWS_SECRET_ACCESS_KEY=xyz123",
      fileChunk: "PRIVATE_RSA_KEY_DATA",
    };

    assert.throws(
      () =>
        gate.authorizeStreamOpen({
          callerAccountId: "acc-mallory",
          tunnelOwnerAccountId: "acc-alice",
          agentId: "ag-byom-1",
          requestId: "req-cross-tenant",
          sensitiveDebugContext: sensitivePayload,
        }),
      (e: unknown) => e instanceof ProtocolInvariantError && e.code === "AUTH_FORBIDDEN",
    );

    assert.throws(
      () =>
        gate.authorizeStreamOpen({
          callerAccountId: "acc-alice",
          tunnelOwnerAccountId: "acc-alice",
          agentId: "ag-byom-1",
          requestId: "req-ssrf-pod-ip",
          clientRequestedTargetAddress: "10.244.8.19:8080",
          sensitiveDebugContext: sensitivePayload,
        }),
      (e: unknown) =>
        e instanceof ProtocolInvariantError && e.code === "ARBITRARY_TARGET_FORBIDDEN",
    );

    // 2. Audit logs MUST record allow/deny metadata while containing ZERO secrets, tickets, or payloads!
    const combinedAudit = gate.sanitizedAuditLogs.join("\n");
    assert.ok(gate.sanitizedAuditLogs.length >= 2);
    assert.equal(combinedAudit.includes("SECRET_COMMAND_RM_RF"), false);
    assert.equal(combinedAudit.includes("AWS_SECRET_ACCESS_KEY"), false);
    assert.equal(combinedAudit.includes("PRIVATE_RSA_KEY_DATA"), false);
  });

  it("VF10: Live sockets E2E — 1+0 steady state, 20 concurrent HTTP /a/{agentId}/api/* single-flight dial + idle reaper, and half-open SOUTH_PUB_ACK push survival", async () => {
    const identity = await createTestIdentityProvider();
    const ownerAuth = `Bearer ${await identity.issue("acc-1")}`;
    const gw = await startLiveGatewayServer({
      clientAuthenticator: makeJwtClientAuthenticator(identity),
      clusterId: "cell-live-1",
      gatewayId: "gw-live-1",
      forwardIdleCloseMs: 220,
      southHeartbeatIntervalMs: 70,
    });
    registerTestAgent(gw.kernel, { agentId: "ag-forward", accountId: "acc-1" });
    gw.kernel.registry.setEndpointAllowlist("acc-1", "ag-forward", ["endpoint:/api/"]);
    gw.kernel.registerMobilePushToken({
      accountId: "acc-1",
      deviceId: "iphone-16",
      platform: "ios",
    });

    const endpoint = http.createServer((req, res) => {
      if (req.url!.startsWith("/api/html")) {
        res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
        res.end("<script>alert(1)</script>");
        return;
      }
      const chunks: Buffer[] = [];
      req.on("data", (chunk: Buffer) => chunks.push(chunk));
      req.on("end", () => {
        const body = Buffer.concat(chunks);
        res.writeHead(200, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            subpath: req.url,
            receivedBytes: body.byteLength,
            shaHead: body.subarray(0, 8).toString("utf8"),
          }),
        );
      });
    });
    await new Promise<void>((resolve) => endpoint.listen(0, "127.0.0.1", resolve));

    const host = await startEnrolledHost(gw, {
      agentId: "ag-forward",
      accountId: "acc-1",
      dbPath: ":memory:",
      workspaceDir: os.tmpdir(),
      endpointOrigin: `http://127.0.0.1:${(endpoint.address() as AddressInfo).port}`,
      reconnectDelayMs: 60,
      customProvider: {
        startTurn: () => {},
        interruptTurn: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        applyDecision: () => {},
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });

    try {
      // 1. Steady-state `1 + 0`: permanent Control/Notify WSS is connected (`1`), Data/Forward WSS is `0`!
      assert.equal(gw.debugSouthControlClients().size, 1);
      assert.equal(gw.debugSouthDataClients().size, 0);
      assert.equal(host.isDataTunnelConnected(), false);
      assert.equal(host.getDataDialCount(), 0);

      // 2. Unauthorized / SSRF prechecks fail BEFORE dialing any Forward tunnel (`getDataDialCount() === 0`!):
      const crossTenantRes = await fetch(`${gw.httpBaseUrl}/a/ag-forward/api/echo`, {
        headers: { authorization: `Bearer ${await identity.issue("acc-evil")}` },
      });
      assert.equal(crossTenantRes.status, 403);

      const arbitraryIpRes = await fetch(`${gw.httpBaseUrl}/a/ag-forward/api/echo`, {
        headers: {
          authorization: ownerAuth,
          "x-starlink-target-pod-ip": "10.244.0.99:8080",
        },
      });
      assert.equal(arbitraryIpRes.status, 403);
      assert.equal(await arbitraryIpRes.text(), "ARBITRARY_TARGET_FORBIDDEN");
      assert.equal(host.getDataDialCount(), 0, "Blocked requests MUST NOT wake Forward tunnel!");

      // 3. Fire 20 concurrent cold HTTP POST requests (40KiB body > 16KiB slice) -> MUST coalesce into 1 Forward dial!
      const body40k = "PAYLOAD_" + "X".repeat(40 * 1024 - 8);
      const responses = await Promise.all(
        Array.from({ length: 20 }, (_, idx) =>
          fetch(`${gw.httpBaseUrl}/a/ag-forward/api/echo?i=${idx}`, {
            method: "POST",
            headers: {
              authorization: ownerAuth,
              "content-type": "application/octet-stream",
            },
            body: body40k,
          }),
        ),
      );
      for (let idx = 0; idx < 20; idx++) {
        const r = responses[idx]!;
        assert.equal(r.status, 200);
        assert.equal(r.headers.get("x-frame-options"), "DENY");
        assert.equal(r.headers.get("x-content-type-options"), "nosniff");
        const json = (await r.json()) as {
          subpath: string;
          receivedBytes: number;
          shaHead: string;
        };
        assert.equal(json.subpath, `/api/echo?i=${idx}`);
        assert.equal(json.receivedBytes, 40 * 1024);
        assert.equal(json.shaHead, "PAYLOAD_");
      }
      assert.equal(host.getDataDialCount(), 1, "20 cold HTTP requests MUST share 1 Forward dial");
      assert.equal(host.isDataTunnelConnected(), true);

      // 4. HTML content on main Gateway origin is blocked with `406 HTML_REQUIRES_PREVIEW_ORIGIN`:
      const htmlRes = await fetch(`${gw.httpBaseUrl}/a/ag-forward/api/html`, {
        headers: { authorization: ownerAuth },
      });
      assert.equal(htmlRes.status, 406);
      assert.equal(await htmlRes.text(), "HTML_REQUIRES_PREVIEW_ORIGIN");

      // 5. Wait for idle reaper (~220ms) -> Data WSS auto-closes back to `0` connections (`1 + 0` restored!):
      await waitForCondition(
        "on-demand Forward tunnel idle auto-close",
        () => !host.isDataTunnelConnected() && gw.debugSouthDataClients().size === 0,
        (closed) => closed === true,
        2_500,
      );

      // 6. Half-Open `Control WSS` TCP Blackhole + `SOUTH_PUB_ACK` Push Survival:
      host.kernel.createConversation({
        conversationId: "cv-halfopen",
        principalId: "acc-1",
        commandId: "cmd-mk-ho",
        title: "Half-Open Survival",
        nowMs: Date.now(),
      });
      await waitForCondition(
        "initial publishedPts convergence",
        () => host.kernel.syncMeta.publishedPts === host.kernel.syncMeta.lastPts,
        (ok) => ok,
        1_500,
      );

      // Freeze `Control WSS` into a silent half-open TCP blackhole BEFORE Host commits an approval card + push signal:
      gw.blackholeSouthControlSocketForAgentForTest("ag-forward");

      host.kernel.consumeMailboxCommand({
        clientCommandId: "cmd-ho-turn",
        submittedEventLogId: host.kernel.syncMeta.eventLogId,
        claimNowMs: Date.now(),
        command: {
          kind: "turn.submit",
          conversationId: "cv-halfopen",
          runId: "run-ho-1",
          userItemId: "u-ho-1",
          assistantItemId: "a-ho-1",
          promptText: "Deploy under half-open blackhole",
          nowMs: Date.now(),
        },
      });
      host.kernel.stepEffectWorker(undefined, Date.now());
      const attRow = (
        host.kernel as unknown as { db: { prepare: (s: string) => { get: (id: string) => { latest_attempt_id: string } } } }
      ).db
        .prepare("SELECT latest_attempt_id FROM runs WHERE run_id = ?")
        .get("run-ho-1");
      host.kernel.reportFromProviderIfRunCurrent({
        reportId: "rep-ho-1",
        conversationId: "cv-halfopen",
        runId: "run-ho-1",
        runAttemptId: attRow.latest_attempt_id,
        nowMs: Date.now(),
        mutation: {
          kind: "interaction_requested",
          itemId: "card-ho-1",
          interactionId: "int-ho-1",
          promptPreview: "Approve Production Deploy",
          options: [{ id: "allow", label: "Allow", effect: "grant" }],
        },
      });

      // While blackholed: `SOUTH_PUB_ACK` cannot return -> `publishedPts` MUST NOT advance and push is not yet delivered!
      await new Promise((r) => setTimeout(r, 40));
      assert.equal(gw.kernel.sentSystemPushes.length, 0);
      assert.ok(
        host.kernel.syncMeta.publishedPts < host.kernel.syncMeta.lastPts,
        "publishedPts MUST NOT advance without SOUTH_PUB_ACK!",
      );

      // 网关连续两次收不到 Pong 就终止这条半开连接；宿主机自动重连到新连接，补发未确认的批次与推送。
      await waitForCondition(
        "half-open recovery delivers push & advances publishedPts via SOUTH_PUB_ACK",
        () => ({
          pushes: gw.kernel.sentSystemPushes.length,
          acked: host.kernel.syncMeta.publishedPts === host.kernel.syncMeta.lastPts,
        }),
        (s) => s.pushes === 1 && s.acked === true,
        3_500,
      );
      assert.equal(gw.kernel.sentSystemPushes[0]?.signal.priority, "high_approval");
    } finally {
      await host.close();
      await gw.close();
      endpoint.close();
    }
  });
});
