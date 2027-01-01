/**
 * 编译期与运行期验证：`WallClockMs` 与 `MonotonicMs` 不可互换，且超时/闲置/限流/退避免疫 NTP 墙钟跳变。
 */
import assert from "node:assert/strict";
import { test } from "node:test";

import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as TestClock from "effect/testing/TestClock";

import { SourceRateLimiter } from "@starlink/agent-gateway/sourceRateLimiter";
import { AuthorityLease } from "@starlink/agent-host-runtime";
import {
  addMonotonicMs,
  asMonotonicMs,
  asWallClockMs,
  elapsedMonotonicMs,
  type MonotonicMs,
  type WallClockMs,
} from "@starlink/gateway-contracts";
import { OnDemandForwardPool, TunnelBackoffController } from "@starlink/tunnel-forward";

test("编译期类型隔离：WallClockMs、MonotonicMs 与裸 number 互不兼容", () => {
  const wall: WallClockMs = asWallClockMs(1_700_000_000_000);
  const mono: MonotonicMs = asMonotonicMs(5_000);
  const raw: number = 1234;

  const backoff = new TunnelBackoffController({ rng: () => 0.5 });
  const limiter = new SourceRateLimiter({ limit: 2, windowMs: 1_000 });

  // 合法调用：
  backoff.markReady(mono);
  assert.equal(limiter.tryAcquire("127.0.0.1", mono), true);
  assert.equal(elapsedMonotonicMs(addMonotonicMs(mono, 250), mono), 250);

  // 非法调用必须在编译期由 TypeScript 拦截（以下 @ts-expect-error 若不再报错，typecheck 必失败）：
  const _checkCompileErrors = () => {
    // @ts-expect-error WallClockMs 不能传给要求 MonotonicMs 的退避控制器
    backoff.markReady(wall);
    // @ts-expect-error 裸 number 不能传给要求 MonotonicMs 的退避控制器
    backoff.onRetryableFailure(raw);
    // @ts-expect-error WallClockMs 不能传给要求 MonotonicMs 的限流器
    limiter.tryAcquire("127.0.0.1", wall);
    // @ts-expect-error 裸 number 不能传给要求 MonotonicMs 的限流器
    limiter.allows("127.0.0.1", raw);
    // @ts-expect-error MonotonicMs 不能赋给 WallClockMs
    const _badWall: WallClockMs = mono;
    // @ts-expect-error WallClockMs 不能赋给 MonotonicMs
    const _badMono: MonotonicMs = wall;
    new AuthorityLease({
      // @ts-expect-error 租约时钟的 monotonicMs 与 wallMs 不可互换
      clock: () => ({ monotonicMs: wall, wallMs: mono }),
    });
    void _badWall;
    void _badMono;
  };
  assert.equal(typeof _checkCompileErrors, "function");
});

test("运行期抗 NTP 跳变：墙钟向前跳 1 小时或倒退 1 小时，OnDemandForwardPool 闲置回收只认单调时钟", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const baseClock = yield* Clock.Clock;
      let wallOffsetMs = 0;
      const skewedClock: Clock.Clock = {
        ...baseClock,
        currentTimeMillisUnsafe: () => baseClock.currentTimeMillisUnsafe() + wallOffsetMs,
        currentTimeMillis: Effect.sync(() => baseClock.currentTimeMillisUnsafe() + wallOffsetMs),
        currentTimeNanosUnsafe: () =>
          baseClock.currentTimeNanosUnsafe() + BigInt(wallOffsetMs) * 1_000_000n,
        currentTimeNanos: Effect.sync(
          () => baseClock.currentTimeNanosUnsafe() + BigInt(wallOffsetMs) * 1_000_000n,
        ),
      };

      let closed = 0;
      const pool = new OnDemandForwardPool<{ readonly id: number }>({
        backoff: new TunnelBackoffController({ rng: () => 0.5 }),
        idleBaseMs: 60_000,
        rng: () => 0.5,
        dial: (id) =>
          Effect.acquireRelease(Effect.succeed({ id }), () => Effect.sync(() => (closed += 1))),
      });

      yield* Effect.provideService(
        Effect.gen(function* () {
          yield* Effect.scoped(pool.acquireStream({ budgetMs: 1_000 }));
          // 隧道空闲 10s 后，模拟 NTP 把系统墙钟瞬间向后拨快 2 小时：单调时钟只过了 10s，绝不能提前关闭隧道！
          yield* TestClock.adjust("10 seconds");
          wallOffsetMs = 2 * 60 * 60_000;
          yield* TestClock.adjust("10 seconds");
          assert.equal(closed, 0, "NTP 墙钟前进 2 小时不得误触发隧道闲置关闭");

          // 再模拟 NTP 把墙钟瞬间回拨 3 小时：单调时钟再走 40s 满 60s 时，隧道必须准时关闭，不能永久泄漏！
          wallOffsetMs = -3 * 60 * 60_000;
          yield* TestClock.adjust("39 seconds");
          assert.equal(closed, 0);
          yield* TestClock.adjust("1 seconds");
          assert.equal(closed, 1, "NTP 墙钟回拨 3 小时不得拖延隧道闲置回收");
        }),
        Clock.Clock,
        skewedClock,
      );
      yield* pool.shutdown();
    }).pipe(Effect.provide(TestClock.layer())),
  );
});
