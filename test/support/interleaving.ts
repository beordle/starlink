/**
 * 让 fast-check 决定 Effect 程序里异步事件的先后。
 *
 * 不确定性只有三个来源，全部由 fast-check 生成，因此同一个种子必然重放出同一次执行：
 * - 外部事件（拨号完成、帧到达、用户操作、时间前进）的先后：fast-check 的调度器；
 * - 两个事件之间 fiber 推进了多远：`turnsAfterEvent`，可以在上一个事件尚未处理完时就发生下一个；
 * - fiber 在哪一步让出执行权：`maxOpsBeforeYield`，取小值时中断可能落在任意两步之间。
 *
 * 时间由 `TestClock` 提供，不等待真实时间。
 */
import assert from "node:assert/strict";

import * as Effect from "effect/Effect";
import * as Scheduler from "effect/Scheduler";
import type * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";
import * as fc from "fast-check";

/**
 * 与 `fc.scheduler()` 并列作为属性的参数，不能把两者包进同一个 record 或 tuple：
 * 调度器是可克隆值，fast-check 收缩包含它的组合时会丢掉同组的其他字段。
 */
export interface Pacing {
  /** 每个事件之后推进多少轮；"idle" 表示直到无事可做。循环使用。 */
  readonly turnsAfterEvent: readonly ("idle" | number)[];
  readonly maxOpsBeforeYield: number;
}

export const pacingArbitrary: fc.Arbitrary<Pacing> = fc.record({
  turnsAfterEvent: fc.array(fc.constantFrom<"idle" | number>("idle", 0, 1, 2, 3), {
    minLength: 1,
    maxLength: 8,
  }),
  maxOpsBeforeYield: fc.constantFrom(2048, 1, 2, 3, 5, 8),
});

export interface Interleaving {
  /**
   * 随时可用的断言。被测代码的 fiber 会吞掉回调里抛出的异常，所以违规先记下，
   * 由 `runInterleaved` 在结束时统一报告；第一条就是根因。
   */
  readonly check: (holds: boolean, message: string) => void;
  /** 一次外部异步完成：何时发生由 fast-check 决定。 */
  readonly arrival: (label: string) => Effect.Effect<void>;
  /** 登记一个外部事件；`run` 只能触发事情，不能等待它们完成。 */
  readonly event: (label: string, run: () => void) => void;
  /** 登记一串先后固定的外部事件，它们可以与其他事件任意穿插。 */
  readonly sequence: (
    steps: readonly { readonly label: string; readonly run: () => void | Promise<void> }[],
  ) => void;
  readonly fork: (effect: Effect.Effect<unknown, unknown>) => void;
  readonly advanceClock: (ms: number) => Promise<void>;
  /** 执行完所有已登记以及由它们引出的事件。 */
  readonly drain: () => Promise<void>;
}

/** 统计 Effect 尚未执行的调度轮次，据此判断所有 fiber 是否都已停下。 */
class TurnTracker {
  private pending = 0;

  readonly setImmediate = (run: () => void): (() => void) => {
    this.pending += 1;
    let open = true;
    const finish = () => {
      if (open) this.pending -= 1;
      open = false;
    };
    const handle = setImmediate(() => {
      finish();
      run();
    });
    return () => {
      finish();
      clearImmediate(handle);
    };
  };

  async turn(): Promise<void> {
    await new Promise<void>((resolve) => setImmediate(resolve));
  }

  async idle(): Promise<void> {
    // 一轮里的 Promise 回调可能又唤醒 fiber，所以要连续两轮无事才算停下。
    for (let quiet = 0; quiet < 2; ) {
      await this.turn();
      quiet = this.pending === 0 ? quiet + 1 : 0;
    }
  }
}

export const runInterleaved = <A>(
  events: fc.Scheduler,
  pacing: Pacing,
  body: (interleaving: Interleaving) => Effect.Effect<A, unknown, Scope.Scope>,
): Promise<A> => {
  const { turnsAfterEvent, maxOpsBeforeYield } = pacing;
  const turns = new TurnTracker();
  const violations: string[] = [];
  let eventsRun = 0;

  const act = async (run: () => Promise<void>): Promise<void> => {
    await run();
    const step = turnsAfterEvent[eventsRun++ % turnsAfterEvent.length]!;
    if (step === "idle") return turns.idle();
    for (let i = 0; i < step; i++) await turns.turn();
  };

  const program = Effect.gen(function* () {
    const context = yield* Effect.context<never>();
    const result = yield* body({
      check: (holds, message) => {
        if (!holds) violations.push(message);
      },
      arrival: (label) => Effect.promise(() => events.schedule(Promise.resolve(), label)),
      event: (label, run) => {
        void events.schedule(Promise.resolve(), label).then(run);
      },
      sequence: (steps) => {
        events.scheduleSequence(
          steps.map(({ label, run }) => ({ label, builder: async () => run() })),
        );
      },
      fork: (effect) => {
        Effect.runForkWith(context)(Effect.exit(effect));
      },
      advanceClock: (ms) => Effect.runPromiseWith(context)(TestClock.adjust(`${ms} millis`)),
      drain: async () => {
        await turns.idle();
        while (events.count() > 0) {
          await events.waitNext(1, act);
          if (events.count() === 0) await turns.idle();
        }
      },
    });
    assert.deepEqual(violations, []);
    return result;
  });

  return Effect.runPromise(
    Effect.scoped(program).pipe(
      Effect.provide(TestClock.layer()),
      Effect.provideService(Scheduler.MaxOpsBeforeYield, maxOpsBeforeYield),
    ),
    { scheduler: new Scheduler.MixedScheduler("async", turns.setImmediate) },
  );
};
