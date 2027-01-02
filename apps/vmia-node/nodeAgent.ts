/**
 * 节点与编排方同步（规范 §6.7 第 6 点，模型 `specs/orchestrator.qnt`）：
 * 上报本机全部大脑，取回全部应有，然后照办。只主动向外连接。
 *
 * 编排方连不上时，运行中的大脑不受影响；节点程序重启后从 cgroup 认出它们。
 * 节点认证令牌由 `effect/Redacted` 保护，`term` 经 `effect/TxRef` 维护，
 * 同步重试采用 `Effect.retry` + `Schedule`，单大脑启停动作受 `Scope` 与 `FiberMap` 托管。
 */
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FiberMap from "effect/FiberMap";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Scope from "effect/Scope";
import * as TxRef from "effect/TxRef";

import {
  NODE_SYNC_WAIT_MS,
  ProtocolInvariantError,
  type BrainReport,
  type BrainSecrets,
  type DesiredBrain,
  type NodeOpened,
  type NodeSyncRequest,
  type NodeSyncResponse,
} from "@starlink/gateway-contracts";

import { platformLive, type PlatformLayer } from "@starlink/platform";
import { makeStarlinkLoggerLayer } from "@starlink/platform/config";
import { requestJson } from "@starlink/platform/requestJson";
import { exponentialBackoffSchedule, retryWithSchedule } from "@starlink/platform/schedules";
import {
  makeSecret,
  unwrapSecret,
  wipeSecret,
  type SecretString,
} from "@starlink/platform/secrets";

import type { BrainHost } from "./brainHost.ts";

const WATCH_MS = 250;
const RETRY_MS = 2_000;
const REQUEST_TIMEOUT_MS = 30_000;

/** `BrainHost` 中同步用到的部分。 */
export type BrainRunner = Pick<BrainHost, "list" | "start" | "stop" | "forget">;

type NoticeError = (code: string, err: unknown) => void;

/** 让本机的大脑与应有列表一致。除了正在停止的，不另存状态。 */
export class BrainReconciler {
  private readonly runner: BrainRunner;
  private readonly fetchSecrets: (launchId: string, signal?: AbortSignal) => Promise<BrainSecrets>;
  private readonly notice: NoticeError;
  /** 节点程序重启后会丢失；应有列表会再次要求停止。 */
  private readonly stopping = new Set<string>();
  /** 正在拉取密钥或启动中的 launchId，供 stop/移除时精确中断。 */
  private readonly starting = new Set<string>();
  /** 应当在运行、本机却没有的启动：整台机器重启过。 */
  private gone: readonly string[] = [];
  private readonly runAction:
    | ((key: string, eff: Effect.Effect<void>, opts?: { readonly onlyIfMissing?: boolean }) => void)
    | undefined;

  constructor(
    runner: BrainRunner,
    fetchSecrets: (launchId: string, signal?: AbortSignal) => Promise<BrainSecrets>,
    notice: NoticeError,
    runAction?: (
      key: string,
      eff: Effect.Effect<void>,
      opts?: { readonly onlyIfMissing?: boolean },
    ) => void,
  ) {
    this.runner = runner;
    this.fetchSecrets = fetchSecrets;
    this.notice = notice;
    this.runAction = runAction;
  }

  observe(): BrainReport[] {
    return [
      ...this.runner.list().map(({ launchId, state }) => ({
        launchId,
        state: state === "running" && this.stopping.has(launchId) ? ("stopping" as const) : state,
      })),
      ...this.gone.map((launchId) => ({ launchId, state: "exited" as const })),
    ];
  }

  /** 启动与停止只是开始，结果由之后的 `observe` 反映。 */
  apply(desired: readonly DesiredBrain[]): void {
    const actual = new Map(this.runner.list().map((brain) => [brain.launchId, brain.state]));
    this.gone = desired
      .filter(({ launchId, action }) => action !== "start" && !actual.has(launchId))
      .map(({ launchId }) => launchId);
    const desiredStart = new Set<string>();
    for (const brain of desired) {
      const state = actual.get(brain.launchId);
      if (brain.action === "start") {
        desiredStart.add(brain.launchId);
        if (state === undefined) this.start(brain);
      }
      if (brain.action === "stop") {
        if (state === "running") this.stop(brain.launchId);
        else if (this.starting.has(brain.launchId)) this.cancelInFlightStart(brain.launchId);
      }
    }
    // 不在列表里的已经与编排方无关：先停下，没有进程了再删除。
    const listed = new Set(desired.map(({ launchId }) => launchId));
    for (const launchId of this.starting) {
      if (!desiredStart.has(launchId)) this.cancelInFlightStart(launchId);
    }
    for (const [launchId, state] of actual) {
      if (listed.has(launchId)) continue;
      if (state === "running") this.stop(launchId);
      else this.runner.forget(launchId);
    }
  }

  private cancelInFlightStart(launchId: string): void {
    this.starting.delete(launchId);
    if (this.runAction) {
      // 覆盖同一 launchId 键以立即中断仍在拉取密钥/启动中的纤程，并触发 AbortSignal。
      this.runAction(launchId, Effect.void);
    }
  }

  private start({ launchId, dataSession, imageDigest }: DesiredBrain): void {
    if (this.starting.has(launchId)) return;
    this.starting.add(launchId);
    if (this.runAction) {
      const task = Effect.tryPromise({
        try: (signal) =>
          this.runner.start(
            { launchId, dataSession, imageDigest },
            () => this.fetchSecrets(launchId, signal),
            signal,
          ),
        catch: (err) => err,
      }).pipe(
        Effect.catch((err) => Effect.sync(() => this.notice("BRAIN_START_FAILED", err))),
        Effect.ensuring(Effect.sync(() => this.starting.delete(launchId))),
      );
      // 同 launchId 已在启动或停止时跳过重复启动。
      this.runAction(launchId, task, { onlyIfMissing: true });
    } else {
      void this.runner
        .start({ launchId, dataSession, imageDigest }, () => this.fetchSecrets(launchId))
        .catch((err) => this.notice("BRAIN_START_FAILED", err))
        .finally(() => this.starting.delete(launchId));
    }
  }

  private stop(launchId: string): void {
    if (this.stopping.has(launchId)) return;
    this.stopping.add(launchId);
    this.starting.delete(launchId);
    if (this.runAction) {
      const task = Effect.tryPromise({
        try: () => this.runner.stop(launchId),
        catch: (err) => err,
      }).pipe(
        Effect.catch((err) => Effect.sync(() => this.notice("BRAIN_STOP_FAILED", err))),
        Effect.ensuring(Effect.sync(() => this.stopping.delete(launchId))),
      );
      // 使用同一 launchId 键且不传 onlyIfMissing：立即中断同 launchId 仍在拉取 secrets 的 start 纤程。
      this.runAction(launchId, task);
    } else {
      void this.runner
        .stop(launchId)
        .catch((err) => this.notice("BRAIN_STOP_FAILED", err))
        .finally(() => this.stopping.delete(launchId));
    }
  }
}

export interface NodeAgentHandle {
  /** 停止同步；大脑继续运行。 */
  readonly close: () => Promise<void>;
}

export function startNodeAgent(opts: {
  readonly runner: BrainRunner;
  readonly orchestratorUrl: string;
  readonly nodeId: string;
  readonly nodeToken: string | SecretString;
  /** 最多同时运行多少个大脑。 */
  readonly capacity: number;
  readonly onNotice?: (notice: { readonly code: string; readonly message: string }) => void;
  readonly platform?: PlatformLayer;
}): NodeAgentHandle {
  const redactedToken = makeSecret(unwrapSecret(opts.nodeToken), "nodeToken");
  const runtime = ManagedRuntime.make(
    Layer.mergeAll(opts.platform ?? platformLive, makeStarlinkLoggerLayer({ mode: "silent" })),
  );
  const scope = runtime.runSync(Scope.make());
  let closing = false;
  const notice: NoticeError = (code, err) =>
    opts.onNotice?.({ code, message: err instanceof Error ? err.message : String(err) });

  const call = <T>(route: string, body: object, timeoutMs = REQUEST_TIMEOUT_MS) =>
    requestJson<T>(
      `${opts.orchestratorUrl.replace(/\/$/, "")}/v1/nodes/${encodeURIComponent(opts.nodeId)}/${route}`,
      {
        method: "POST",
        token: unwrapSecret(redactedToken),
        body,
        timeoutMs,
      },
    );

  const actionFibers = runtime.runSync(FiberMap.make<string, void, never>().pipe(Scope.provide(scope)));
  const runAction = (
    key: string,
    eff: Effect.Effect<void>,
    runOpts?: { readonly onlyIfMissing?: boolean },
  ): void => {
    if (closing) return;
    runtime.runFork(FiberMap.run(actionFibers, key, eff, runOpts));
  };

  const brains = new BrainReconciler(
    opts.runner,
    (launchId, signal) => {
      if (closing || signal?.aborted) {
        return Promise.reject(new ProtocolInvariantError("NODE_CLOSING", "Node agent is closing", true));
      }
      return runtime.runPromise(
        call<BrainSecrets>(`launches/${encodeURIComponent(launchId)}/secrets`, {}),
        signal ? { signal } : undefined,
      );
    },
    notice,
    runAction,
  );

  /** 同步一次；等待期间本机情况有变化，就放弃这次等待，立即重新上报。 */
  const syncOnce = (term: number) =>
    Effect.gen(function* () {
      const report = brains.observe();
      const reported = JSON.stringify(report);
      const hasChanged = (): boolean => JSON.stringify(brains.observe()) !== reported;
      const untilChanged = Effect.repeat(Effect.as(Effect.sleep(WATCH_MS), null), { until: hasChanged });
      const answered = yield* Effect.raceFirst(
        call<NodeSyncResponse>(
          "sync",
          { term, capacity: opts.capacity, brains: report } satisfies NodeSyncRequest,
          NODE_SYNC_WAIT_MS + REQUEST_TIMEOUT_MS,
        ),
        untilChanged,
      );
      if (!answered) return;
      brains.apply(answered.brains);
      // 照办之后仍是老样子，可能是启动不了或停不下来；稍等再试，不空转。
      if (!hasChanged()) yield* Effect.sleep(WATCH_MS);
    });

  const termRef = runtime.runSync(TxRef.make<number | null>(null));
  const syncStep = Effect.gen(function* () {
    let term = yield* TxRef.get(termRef);
    if (term === null) {
      term = (yield* call<NodeOpened>("open", {})).term;
      yield* TxRef.set(termRef, term);
    }
    yield* syncOnce(term);
  }).pipe(
    Effect.tapCause((cause) =>
      Effect.gen(function* () {
        if (Cause.hasInterruptsOnly(cause)) return;
        const err = Cause.squash(cause);
        if (err instanceof ProtocolInvariantError && err.code === "NODE_TERM_STALE") {
          yield* TxRef.set(termRef, null);
        }
        notice("ORCHESTRATOR_SYNC_FAILED", err);
      }),
    ),
  );

  const loop = Effect.forever(
    retryWithSchedule(syncStep, exponentialBackoffSchedule({ baseMs: RETRY_MS, maxMs: RETRY_MS })),
  );
  runtime.runSync(Effect.forkIn(loop, scope));

  return {
    close: async () => {
      closing = true;
      await runtime.runPromise(Scope.close(scope, Exit.void));
      wipeSecret(redactedToken);
      await runtime.dispose();
    },
  };
}
