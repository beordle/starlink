/**
 * 声明式 `effect/Schedule` 退避、抖动重连与轮询策略。
 *
 * 统一替代各模块里手写的 `2 ** failures` + `Effect.sleep` 循环，
 * 在 `TestClock` 下完全确定性可测，在真实运行期遵循单调时钟与抖动约束。
 */
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";

export interface ExponentialBackoffOptions {
  readonly baseMs: number;
  readonly maxMs: number;
  readonly factor?: number;
  readonly jitter?: boolean;
}

/** 构造带上限（及可选随机抖动）的指数退避 `Schedule`。 */
export function exponentialBackoffSchedule(opts: ExponentialBackoffOptions) {
  const base = Duration.millis(Math.max(1, opts.baseMs));
  const cap = Duration.millis(Math.max(1, opts.maxMs));
  const capped = Schedule.exponential(base, opts.factor ?? 2).pipe(
    Schedule.modifyDelay(({ duration }) => Effect.succeed(Duration.min(duration, cap))),
  );
  return opts.jitter ? Schedule.jittered(capped) : capped;
}

/** 构造带下界抖动的重连策略（等价于带封顶指数退避 + 抖动）。 */
export function jitteredReconnectSchedule(opts: Omit<ExponentialBackoffOptions, "jitter">) {
  return exponentialBackoffSchedule({ ...opts, jitter: true });
}

/** 构造固定间隔轮询策略。 */
export function pollSchedule(intervalMs: number) {
  return Schedule.spaced(Duration.millis(Math.max(1, intervalMs)));
}

/** 构造租约续期间隔策略。 */
export function leaseRenewSchedule(intervalMs: number) {
  return Schedule.fixed(Duration.millis(Math.max(1, intervalMs)));
}

export interface BackoffStepper {
  /** 计算并推进到下一次退避延迟（毫秒）。 */
  readonly nextDelayMs: Effect.Effect<number>;
  /** 成功后重置步进器到初始状态。 */
  readonly reset: Effect.Effect<void>;
}

/**
 * 把任意 `Schedule` 包装成可重置的步进器，便于单写者 Actor 或长生命周期重连循环
 * 按需获取下一次延迟并在连接稳定后一键重置。
 */
export function makeBackoffStepper<Output, E, R>(
  schedule: Schedule.Schedule<Output, undefined, E, R>,
): Effect.Effect<BackoffStepper, never, R> {
  return Effect.gen(function* () {
    const makeStep = Schedule.toStep(schedule);
    let step = yield* makeStep;
    const nextDelayMs: Effect.Effect<number> = Effect.gen(function* () {
      const now = yield* Clock.currentTimeMillis;
      const result = yield* Effect.exit(step(now, undefined));
      if (result._tag === "Success") {
        const [, delay] = result.value;
        return Math.max(0, Math.round(Duration.toMillis(delay)));
      }
      // Schedule 耗尽时自动重建并重新开始（对于无限退避不会走到这里）。
      step = yield* makeStep;
      const retry = yield* Effect.exit(step(now, undefined));
      if (retry._tag === "Success") {
        return Math.max(0, Math.round(Duration.toMillis(retry.value[1])));
      }
      return 0;
    }) as Effect.Effect<number>;
    const reset: Effect.Effect<void> = Effect.gen(function* () {
      step = yield* makeStep;
    }) as Effect.Effect<void>;
    return { nextDelayMs, reset };
  });
}

/** 声明式重试组合子：直接使用 `Effect.retry`，彻底替代手写 `while` + `Effect.sleep` 循环。 */
export function retryWithSchedule<A, E, R, Output, SE, SR>(
  effect: Effect.Effect<A, E, R>,
  schedule: Schedule.Schedule<Output, E, SE, SR>,
): Effect.Effect<A, E | SE, R | SR> {
  return Effect.retry(effect, schedule);
}

/** 条件声明式重试：仅当 `while` 谓词返回 `true` 时按 `Schedule` 重试，遇不可重试错误立刻终止。 */
export function retryWhileWithSchedule<A, E, R, Output, SE, SR>(
  effect: Effect.Effect<A, E, R>,
  opts: {
    readonly schedule: Schedule.Schedule<Output, E, SE, SR>;
    readonly while: (error: E) => boolean;
  },
): Effect.Effect<A, E | SE, R | SR> {
  return Effect.retry(effect, {
    schedule: opts.schedule,
    while: opts.while,
  });
}

/** 声明式周期重复执行组合子：直接使用 `Effect.repeat` 驱动轮询与租约续期。 */
export function repeatWithSchedule<A, E, R, Output, SE, SR>(
  effect: Effect.Effect<A, E, R>,
  schedule: Schedule.Schedule<Output, A, SE, SR>,
): Effect.Effect<Output, E | SE, R | SR> {
  return Effect.repeat(effect, schedule);
}

