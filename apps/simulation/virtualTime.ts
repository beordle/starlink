/**
 * 虚拟时间：只有整个进程都无事可做时，时钟才跳到下一个定时器。
 *
 * “无事可做”指没有排队的 `setImmediate`，也没有在线程池里运行的签名运算；两者之外的异步都由
 * 内存网络和这个时钟产生。因此几分钟的重连、租约到期在几毫秒里跑完，而先后顺序与真实运行一致。
 */
import { createHook } from "node:async_hooks";

import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";

/** 连续这么多轮没有新的工作才算安静：一轮结束时，流与 `process.nextTick` 可能又安排了下一轮。 */
const QUIET_ROUNDS = 3;

export class SimulationStuck extends Error {}

export class VirtualTime {
  readonly clock: TestClock.TestClock;
  private readonly scope: Scope.Closeable;
  /** 每个进程独立的 NTP 墙钟偏移（毫秒）；不影响单调时钟与定时器触发时刻。 */
  private readonly wallOffsets = new Map<string, number>();
  /** 每个时刻的事都做完之后调用；用来检查任何时刻都须成立的性质，抛出即终止。 */
  onQuiet: () => void = () => {};
  private readonly outstanding = new Set<number>();
  private readonly hook = createHook({
    trackPromises: false,
    init: (id, type) => {
      // 线程池任务的类型名形如 `SIGNREQUEST`；`HTTPCLIENTREQUEST` 只是一个对象。
      if (type === "Immediate" || (type.endsWith("REQUEST") && !type.startsWith("HTTP"))) {
        this.outstanding.add(id);
      }
    },
    before: (id) => void this.outstanding.delete(id),
    destroy: (id) => void this.outstanding.delete(id),
  }).enable();

  private constructor(clock: TestClock.TestClock, scope: Scope.Closeable) {
    this.clock = clock;
    this.scope = scope;
  }

  static async start(startMs: number): Promise<VirtualTime> {
    const scope = Effect.runSync(Scope.make());
    const clock = await Effect.runPromise(
      Scope.provide(TestClock.make({ warningDelay: "1 hour" }), scope),
    );
    await Effect.runPromise(clock.setTime(startMs));
    return new VirtualTime(clock, scope);
  }

  get nowMs(): number {
    return this.clock.currentTimeMillisUnsafe();
  }

  /** 为单个进程叠加 NTP 墙钟跳变偏移，返回恢复函数。 */
  shiftWallClock(processName: string, deltaMs: number): () => void {
    const prev = this.wallOffsets.get(processName) ?? 0;
    this.wallOffsets.set(processName, prev + deltaMs);
    return () => {
      const cur = (this.wallOffsets.get(processName) ?? 0) - deltaMs;
      if (cur === 0) this.wallOffsets.delete(processName);
      else this.wallOffsets.set(processName, cur);
    };
  }

  /** 构造指定进程所见的时钟：墙钟含该进程的 NTP 偏移，单调时钟与 sleep 保持全局确定性。 */
  clockFor(processName: string): Clock.Clock {
    const base = this.clock;
    const offset = (): number => this.wallOffsets.get(processName) ?? 0;
    const proxy = Object.create(Object.getPrototypeOf(base)) as Clock.Clock;
    Object.assign(proxy, base, {
      currentTimeMillis: Effect.sync(() => base.currentTimeMillisUnsafe() + offset()),
      currentTimeMillisUnsafe: () => base.currentTimeMillisUnsafe() + offset(),
      currentTimeNanos: Effect.sync(
        () => base.currentTimeNanosUnsafe() + BigInt(offset()) * 1_000_000n,
      ),
      currentTimeNanosUnsafe: () =>
        base.currentTimeNanosUnsafe() + BigInt(offset()) * 1_000_000n,
      monotonicTimeNanos: base.monotonicTimeNanos,
      monotonicTimeNanosUnsafe: () => base.monotonicTimeNanosUnsafe(),
      sleep: base.sleep.bind(base),
    });
    return proxy;
  }

  /** 让此刻能做的事都做完，时间不动。 */
  async settle(): Promise<void> {
    for (let quiet = 0; quiet < QUIET_ROUNDS; ) {
      await new Promise<void>((resolve) => setImmediate(resolve));
      quiet = this.outstanding.size === 0 ? quiet + 1 : 0;
    }
    this.onQuiet();
  }

  /** 时间一步步前进，直到 `read` 给出非空的结果；虚拟时间过了 `withinMs` 还没有就报错。 */
  async until<T>(what: string, read: () => T | null | undefined | false, withinMs = 10 * 60_000): Promise<T> {
    const deadline = this.nowMs + withinMs;
    for (;;) {
      await this.settle();
      const value = read();
      if (value !== null && value !== undefined && value !== false) return value;
      const next = this.nextTimer();
      if (next === null || next > deadline) {
        throw new SimulationStuck(`“${what}”在 ${withinMs / 1_000} 秒（虚拟时间）内没有发生`);
      }
      await this.jump(next);
    }
  }

  async advance(ms: number): Promise<void> {
    const end = this.nowMs + ms;
    await this.settle();
    for (let next = this.nextTimer(); next !== null && next <= end; next = this.nextTimer()) {
      await this.jump(next);
      await this.settle();
    }
    await this.jump(end);
    await this.settle();
  }

  /** 推进时间直到 `work` 结束，用于等一个要经过网络才有结果的调用。 */
  async finish<T>(what: string, work: Promise<T>, withinMs?: number): Promise<T> {
    let exit: Exit.Exit<T, unknown> | null = null;
    work.then(
      (value) => (exit = Exit.succeed(value)),
      (err: unknown) => (exit = Exit.fail(err)),
    );
    await this.until(what, () => exit, withinMs);
    return work;
  }

  async stop(): Promise<void> {
    this.hook.disable();
    await Effect.runPromise(Scope.close(this.scope, Exit.void));
  }

  private nextTimer(): number | null {
    return this.clock.stateUnsafe().sleeps[0]?.[0] ?? null;
  }

  private jump(toMs: number): Promise<void> {
    return Effect.runPromise(this.clock.setTime(Math.max(toMs, this.nowMs)));
  }
}
