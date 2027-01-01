/**
 * 节点与编排方同步（规范 §6.7 第 6 点，模型 `specs/orchestrator.qnt`）：
 * 上报本机全部大脑，取回全部应有，然后照办。只主动向外连接。
 *
 * 编排方连不上时，运行中的大脑不受影响；节点程序重启后从 cgroup 认出它们。
 */
import { setTimeout as sleep } from "node:timers/promises";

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
  private readonly fetchSecrets: (launchId: string) => Promise<BrainSecrets>;
  private readonly notice: NoticeError;
  /** 节点程序重启后会丢失；应有列表会再次要求停止。 */
  private readonly stopping = new Set<string>();
  /** 应当在运行、本机却没有的启动：整台机器重启过。 */
  private gone: readonly string[] = [];

  constructor(
    runner: BrainRunner,
    fetchSecrets: (launchId: string) => Promise<BrainSecrets>,
    notice: NoticeError,
  ) {
    this.runner = runner;
    this.fetchSecrets = fetchSecrets;
    this.notice = notice;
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
    for (const brain of desired) {
      const state = actual.get(brain.launchId);
      if (brain.action === "start" && state === undefined) this.start(brain);
      if (brain.action === "stop" && state === "running") this.stop(brain.launchId);
    }
    // 不在列表里的已经与编排方无关：先停下，没有进程了再删除。
    const listed = new Set(desired.map(({ launchId }) => launchId));
    for (const [launchId, state] of actual) {
      if (listed.has(launchId)) continue;
      if (state === "running") this.stop(launchId);
      else this.runner.forget(launchId);
    }
  }

  private start({ launchId, dataSession, imageDigest }: DesiredBrain): void {
    this.runner
      .start({ launchId, dataSession, imageDigest }, () => this.fetchSecrets(launchId))
      .catch((err) => this.notice("BRAIN_START_FAILED", err));
  }

  private stop(launchId: string): void {
    if (this.stopping.has(launchId)) return;
    this.stopping.add(launchId);
    this.runner
      .stop(launchId)
      .catch((err) => this.notice("BRAIN_STOP_FAILED", err)) // 仍在运行，下次同步再停。
      .finally(() => this.stopping.delete(launchId));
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
  readonly nodeToken: string;
  /** 最多同时运行多少个大脑。 */
  readonly capacity: number;
  readonly onNotice?: (notice: { readonly code: string; readonly message: string }) => void;
}): NodeAgentHandle {
  const closing = new AbortController();
  const notice: NoticeError = (code, err) =>
    opts.onNotice?.({ code, message: err instanceof Error ? err.message : String(err) });

  const call = async <T>(route: string, body: object, signal: AbortSignal): Promise<T> => {
    const url = `${opts.orchestratorUrl.replace(/\/$/, "")}/v1/nodes/${opts.nodeId}/${route}`;
    const res = await fetch(url, {
      method: "POST",
      headers: { Authorization: `Bearer ${opts.nodeToken}`, "Content-Type": "application/json" },
      redirect: "error",
      signal,
      body: JSON.stringify(body),
    });
    const json = (await res.json()) as T & Partial<ProtocolInvariantError>;
    if (res.ok) return json;
    const { code, message, retryable } = json;
    throw new ProtocolInvariantError(code ?? `HTTP_${res.status}`, message ?? "Refused", retryable ?? true);
  };

  const brains = new BrainReconciler(
    opts.runner,
    (launchId) =>
      call<BrainSecrets>(`launches/${launchId}/secrets`, {}, AbortSignal.timeout(REQUEST_TIMEOUT_MS)),
    notice,
  );

  /** 同步一次；等待期间本机情况有变化，就放弃这次等待，立即重新上报。 */
  const syncOnce = async (term: number): Promise<void> => {
    const report = brains.observe();
    const reported = JSON.stringify(report);
    const hasChanged = (): boolean => JSON.stringify(brains.observe()) !== reported;
    const changed = new AbortController();
    const watch = setInterval(() => {
      if (hasChanged()) changed.abort();
    }, WATCH_MS);
    try {
      const desired = await call<NodeSyncResponse>(
        "sync",
        { term, capacity: opts.capacity, brains: report } satisfies NodeSyncRequest,
        AbortSignal.any([closing.signal, changed.signal, AbortSignal.timeout(NODE_SYNC_WAIT_MS + REQUEST_TIMEOUT_MS)]),
      );
      brains.apply(desired.brains);
      // 照办之后仍是老样子，可能是启动不了或停不下来；稍等再试，不空转。
      if (!hasChanged()) await sleep(WATCH_MS);
    } catch (err) {
      if (!changed.signal.aborted) throw err;
    } finally {
      clearInterval(watch);
    }
  };

  const loop = (async () => {
    let term: number | null = null;
    while (!closing.signal.aborted) {
      try {
        term ??= (
          await call<NodeOpened>("open", {}, AbortSignal.any([closing.signal, AbortSignal.timeout(REQUEST_TIMEOUT_MS)]))
        ).term;
        await syncOnce(term);
      } catch (err) {
        if (closing.signal.aborted) return;
        if (err instanceof ProtocolInvariantError && err.code === "NODE_TERM_STALE") term = null;
        notice("ORCHESTRATOR_SYNC_FAILED", err);
        await sleep(RETRY_MS, undefined, { signal: closing.signal }).catch(() => {});
      }
    }
  })();

  return {
    close: async () => {
      closing.abort();
      await loop;
    },
  };
}
