/**
 * 程序与外界的全部接触点（规范 §11.6）：时间、随机数、网络、子进程。
 *
 * 业务代码只从这里取得它们，因此整套系统可以原样放进全 mock 的世界里运行（`@starlink/simulation`）。
 * 由最外层的启动函数接收一个 `PlatformLayer`；缺省是真实系统。`test/architecture.test.ts` 禁止其他地方直接使用它们。
 */
import * as http from "node:http";
import type { AddressInfo } from "node:net";

import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Duration from "effect/Duration";
import * as Layer from "effect/Layer";
import * as Random from "effect/Random";

import {
  addMonotonicMs,
  asMonotonicMs,
  asWallClockMs,
  elapsedMonotonicMs,
  type MonotonicMs,
  type WallClockMs,
} from "@starlink/gateway-contracts";

export {
  addMonotonicMs,
  asMonotonicMs,
  asWallClockMs,
  elapsedMonotonicMs,
  type MonotonicMs,
  type WallClockMs,
};

/** 从 Effect `Clock` 取得受品牌约束的系统墙钟。 */
export const clockWallMs = (clock: Clock.Clock): WallClockMs =>
  asWallClockMs(clock.currentTimeMillisUnsafe());

/** 从 Effect `Clock` 取得受品牌约束的单调时钟（毫秒）。 */
export const clockMonotonicMs = (clock: Clock.Clock): MonotonicMs =>
  asMonotonicMs(Number(clock.monotonicTimeNanosUnsafe()) / 1e6);

/** 只决定字节怎样到达对方；HTTP 与 WebSocket 的实现不在替换之列。 */
export class Network extends Context.Service<
  Network,
  {
    /** 开始监听，返回实际端口。 */
    readonly listen: (
      server: http.Server,
      at: { readonly host: string; readonly port: number },
    ) => Promise<number>;
    /** 拨号所用的 `http.Agent`，`ws` 与 `http.request` 都接受；`undefined` 表示不特别指定。 */
    readonly agent: http.Agent | undefined;
    readonly fetch: typeof fetch;
  }
>()("@starlink/platform/Network") {}

export type PlatformServices = Network | NodeServices.NodeServices;
export type PlatformLayer = Layer.Layer<PlatformServices>;

const liveNetwork: Network["Service"] = {
  listen: (server, { host, port }) =>
    new Promise((resolve, reject) => {
      server.once("error", reject);
      server.listen(port, host, () => {
        server.off("error", reject);
        resolve((server.address() as AddressInfo).port);
      });
    }),
  agent: undefined,
  // 每次调用时才取，不固定在模块载入的时刻。
  fetch: (...args) => fetch(...args),
};

export const platformLive: PlatformLayer = Layer.mergeAll(
  Layer.succeed(Network, liveNetwork),
  NodeServices.layer,
);

type Cancel = () => void;

/** 与 `setTimeout` 一样：回调抛出的异常是程序错误，不能悄悄吞掉。 */
const runOrCrash = (run: () => void): Effect.Effect<void> =>
  Effect.sync(() => {
    try {
      run();
    } catch (err) {
      queueMicrotask(() => {
        throw err;
      });
    }
  });

/** Effect 时钟的回调形式，供事件监听器一类不在 fiber 里运行的代码使用。 */
export class Timers {
  private readonly clock: Clock.Clock;

  constructor(clock: Clock.Clock) {
    this.clock = clock;
  }

  /** 系统时间，可能被校正。 */
  readonly now = (): WallClockMs => clockWallMs(this.clock);

  /** 只用来计算经过的时间。 */
  readonly monotonic = (): MonotonicMs => clockMonotonicMs(this.clock);

  /** 到时执行一次；返回取消函数。 */
  readonly after = (ms: number, run: () => void): Cancel =>
    this.fork(Effect.andThen(this.pause(ms), runOrCrash(run)));

  readonly every = (ms: number, run: () => void): Cancel =>
    this.fork(Effect.forever(Effect.andThen(this.pause(ms), runOrCrash(run))));

  /** `signal` 中止时以其原因拒绝。 */
  readonly sleep = (ms: number, signal?: AbortSignal): Promise<void> =>
    new Promise((resolve, reject) => {
      if (signal?.aborted) return reject(signal.reason);
      const abort = (): void => {
        cancel();
        reject(signal!.reason);
      };
      const cancel = this.after(ms, () => {
        signal?.removeEventListener("abort", abort);
        resolve();
      });
      signal?.addEventListener("abort", abort, { once: true });
    });

  /** 在限期内完成 `work`；到期或 `parent` 中止时，交给它的信号随之中止。 */
  readonly within = async <A>(
    ms: number,
    work: (signal: AbortSignal) => Promise<A>,
    parent?: AbortSignal,
  ): Promise<A> => {
    const expired = new AbortController();
    const cancel = this.after(ms, () =>
      expired.abort(new DOMException("The operation timed out", "TimeoutError")),
    );
    try {
      return await work(parent ? AbortSignal.any([parent, expired.signal]) : expired.signal);
    } finally {
      cancel();
    }
  };

  private pause(ms: number): Effect.Effect<void> {
    return this.clock.sleep(Duration.millis(ms));
  }

  private fork(effect: Effect.Effect<unknown>): Cancel {
    const fiber = Effect.runFork(effect);
    return () => fiber.interruptUnsafe();
  }
}

export interface Platform {
  readonly timers: Timers;
  readonly network: Network["Service"];
  /** `[0, 1)` 内均匀分布，只用于错开重试；密钥与编号用 `node:crypto`。 */
  readonly random: () => number;
}

/** 取出当前 `Layer` 提供的各项，交给回调形式的代码。 */
export const openPlatform: Effect.Effect<Platform, never, Network> = Effect.gen(function* () {
  const clock = yield* Clock.Clock;
  const random = yield* Random.Random;
  return {
    timers: new Timers(clock),
    network: yield* Network,
    random: () => random.nextDoubleUnsafe(),
  };
});

/** 真实系统。供命令行程序与配对这类一次性操作使用。 */
export const livePlatform: Platform = Effect.runSync(
  openPlatform.pipe(Effect.provideService(Network, liveNetwork)),
);
