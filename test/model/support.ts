/**
 * 模型重放的公共部分：驱动 quint-connect，以及一个可以由模型逐步操纵的网关副本。
 *
 * 失败时按输出的 seed 重跑：QUINT_SEED=0x… npm run test:model
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as path from "node:path";
import type { DatabaseSync } from "node:sqlite";
import type { TestContext } from "node:test";
import { fileURLToPath } from "node:url";
import { isDeepStrictEqual } from "node:util";

import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";

import { run as replay, stateCheck, type SimpleDriver } from "@firfi/quint-connect";
import { StatelessAgentGateway, type AgentConnectionHandle } from "@starlink/agent-gateway/kernel";
import { makeMailboxDispatcher, type MailboxDispatcher } from "@starlink/agent-gateway/mailboxDispatcher";
import type { AgentHostRuntime } from "@starlink/agent-host-runtime";
import {
  ProtocolInvariantError,
  type CommandReceiptStatus,
  type MailboxCommand,
  type MailboxConsumeOutcome,
} from "@starlink/gateway-contracts";

const SPECS = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../../specs");
const TRACES = Number(process.env.QUINT_TRACES ?? 400);

/**
 * 从 `.qnt` 源码提取 `action step = any { ... }` 递归展开后的全部原子动作名，
 * 用于断言模型重放驱动没有漏掉规格动作，也没有永远走不到的死分支。
 */
export function extractSpecStepActions(specPath: string): readonly string[] {
  const source = fs.readFileSync(specPath, "utf8");
  const defs = new Map<string, readonly string[]>();
  for (const match of source.matchAll(/action\s+([A-Za-z0-9_]+)\s*=\s*any\s*\{([\s\S]*?)\}/g)) {
    const body = match[2]!
      .replace(/\/\/[^\n]*/g, "")
      .split(",")
      .map((item) => item.trim())
      .filter(Boolean);
    defs.set(match[1]!, body);
  }
  const expand = (name: string, seen = new Set<string>()): string[] => {
    if (seen.has(name)) return [];
    seen.add(name);
    const children = defs.get(name);
    return children ? children.flatMap((child) => expand(child, seen)) : [name];
  };
  assert.ok(defs.has("step"), `${path.basename(specPath)} 缺少 action step = any { ... }`);
  return [...new Set(expand("step"))];
}

/** 校验重放驱动覆盖了规格 `step` 的每一个核心动作，且每条动作在重放轨迹里都真实执行过。 */
export function assertSpecStepCoverage(
  t: TestContext,
  specPath: string,
  registeredActions: readonly string[],
  performedCounts: ReadonlyMap<string, number>,
  unmodeledActions: readonly string[] = [],
): void {
  const specActions = extractSpecStepActions(specPath);
  const registered = new Set(registeredActions);
  const unmodeled = new Set(unmodeledActions);
  const missingInDriver = specActions.filter((name) => !registered.has(name) && !unmodeled.has(name));
  assert.deepEqual(
    missingInDriver,
    [],
    `${path.basename(specPath)} 的 step 动作未在重放驱动中注册`,
  );
  const neverHit = registeredActions.filter((name) => (performedCounts.get(name) ?? 0) === 0);
  t.diagnostic(
    `[${path.basename(specPath)}] 动作覆盖 (${registeredActions.length - neverHit.length}/${registeredActions.length})：${JSON.stringify(
      Object.fromEntries([...performedCounts.entries()].sort(([a], [b]) => (a < b ? -1 : 1))),
    )}`,
  );
  assert.deepEqual(neverHit, [], `${path.basename(specPath)} 有动作从未被重放到（可能存在死分支）`);
}

export const mapValues = <A, B>(
  entries: Iterable<readonly [string, A]>,
  f: (value: A, key: string) => B,
): Record<string, B> =>
  Object.fromEntries([...entries].sort(([a], [b]) => (a < b ? -1 : 1)).map(([k, v]) => [k, f(v, k)]));

/** 动作的参数，与模型里 `nondet` 的变量同名。quint-connect 已转成原生值，形状由 `quint typecheck` 保证。 */
const anyPick = Schema.toStandardSchemaV1(Schema.Any);

interface World {
  readonly view: () => unknown;
  readonly close: () => void | Promise<void>;
  /** 每个动作之后、比对状态之前调用。 */
  readonly settle?: () => void | Promise<void>;
}

/** 每个模型只有一个状态变量 `s`；带参数的模型由末尾的模块导入，变量名前会多出模块名。 */
export const stateOf = <Spec>(raw: unknown): Spec => {
  const found = Object.entries(raw as Record<string, Spec>).find(([name]) => /(^|::)s$/.test(name));
  assert.ok(found, "模型没有状态变量 s");
  return found[1];
};

/** 一个动作：参数名，以及它在真实实现上对应的操作。 */
export interface ModelAction<W> {
  readonly picks: readonly string[];
  readonly run: (world: W, picks: any) => void | Promise<void>;
}

export async function replayModel<W extends World, Spec>(
  t: TestContext,
  opts: {
    /** specs/ 下的文件名。 */
    readonly spec: string;
    /** `init` 里 `nondet` 的变量名，它的值交给 `boot`。 */
    readonly initPick?: string;
    readonly boot: (scenario: any) => W | Promise<W>;
    readonly actions: Record<string, ModelAction<W>>;
    /** 明确声明不参与此驱动重放的规格 step 动作（默认空，即必须全覆盖）。 */
    readonly unmodeledActions?: readonly string[];
    /** 与 `World.view` 投影成同一形状再比较。 */
    readonly viewOfSpec: (state: Spec) => unknown;
    readonly maxSteps?: number;
    readonly nTraces?: number;
  },
): Promise<void> {
  const { initPick = "scenario" } = opts;
  const targetTraces = opts.nTraces ?? TRACES;
  const specPath = path.join(SPECS, opts.spec);
  let history: string[] = [];
  const performed = new Map<string, number>();
  let world: W | null = null;
  const define = (
    picks: readonly string[],
    handler: (picks: Record<string, unknown>) => Promise<void>,
  ) => ({ picks: Object.fromEntries(picks.map((pick) => [pick, anyPick])), handler });
  const driver = (): SimpleDriver<unknown> => ({
    actions: {
      init: define([initPick], async ({ [initPick]: scenario }) => {
        history = [];
        await world?.close();
        world = await opts.boot(scenario);
      }),
      ...mapValues(Object.entries(opts.actions), (action, name) =>
        define(action.picks, async (picks) => {
          history.push(`${name} ${JSON.stringify(picks, (_, v) => (typeof v === "bigint" ? Number(v) : v))}`);
          performed.set(name, (performed.get(name) ?? 0) + 1);
          await action.run(world!, picks);
          await world!.settle?.();
        }),
      ),
    },
    getState: () => world!.view(),
  });
  try {
    const { tracesReplayed } = await replay({
      spec: specPath,
      backend: "rust",
      seed: process.env.QUINT_SEED ?? "0x5eed",
      nTraces: targetTraces,
      maxSamples: targetTraces,
      maxSteps: opts.maxSteps ?? 50,
      step: "walk",
      driver,
      stateCheck: stateCheck(
        (raw) => opts.viewOfSpec(stateOf<Spec>(raw)),
        isDeepStrictEqual,
      ),
    });
    assert.equal(tracesReplayed, targetTraces);
  } catch (err) {
    t.diagnostic(`动作序列：\n${history.join("\n")}`);
    throw err;
  } finally {
    await (world as W | null)?.close();
  }
  assertSpecStepCoverage(
    t,
    specPath,
    Object.keys(opts.actions),
    performed,
    opts.unmodeledActions ?? [],
  );
}

// ------------------------------------------------------------------ 网关副本

type Reply = Exit.Exit<unknown, ProtocolInvariantError>;

/** 网关发往宿主机的一次请求；何时送达、应答是否回得来由模型决定。 */
export interface HostRequest {
  readonly agentId: string;
  readonly commandId: string;
  readonly op: "consume" | "reconcile";
  /** 交给真实的宿主机内核处理。 */
  readonly handle: (host: AgentHostRuntime) => Reply;
  readonly answer: Deferred.Deferred<unknown, ProtocolInvariantError>;
  /** `lost`：宿主机不会再应答，网关要等连接关闭才知道。 */
  reply: Reply | "lost" | null;
}

export interface PodSession {
  readonly handle: AgentConnectionHandle;
  readonly credentialId: string;
}

/**
 * 一个网关副本：真实的账本与派发器，加上它对“哪条连接归我”的记忆。
 * 这份记忆与断线时的善后对应 `apps/agent-gateway/index.ts` 里的 Control 会话。
 */
export class GatewayPod {
  readonly sessions = new Map<string, PodSession>();
  readonly inFlight = new Map<string, HostRequest>();
  readonly ledger: StatelessAgentGateway;
  private readonly runtime: ManagedRuntime.ManagedRuntime<TestClock.TestClock, never>;
  private readonly scope: Scope.Closeable;
  private readonly onAbandoned: (request: HostRequest) => void;
  private dispatcher!: MailboxDispatcher;

  private constructor(
    db: DatabaseSync,
    runtime: ManagedRuntime.ManagedRuntime<TestClock.TestClock, never>,
    onAbandoned: (request: HostRequest) => void,
  ) {
    this.ledger = new StatelessAgentGateway(db, { now: () => 1_000 });
    this.runtime = runtime;
    this.scope = Effect.runSync(Scope.make());
    this.onAbandoned = onAbandoned;
    this.ledger.registry.setOnCredentialEnded(({ agentId, credentialId }) => {
      if (this.sessions.get(agentId)?.credentialId === credentialId) this.closeSession(agentId);
    });
  }

  static async boot(
    db: DatabaseSync,
    runtime: ManagedRuntime.ManagedRuntime<TestClock.TestClock, never>,
    /** 网关不再等待、而宿主机还没处理的请求，仍可能送达。 */
    onAbandoned: (request: HostRequest) => void,
  ): Promise<GatewayPod> {
    const pod = new GatewayPod(db, runtime, onAbandoned);
    pod.dispatcher = await runtime.runPromise(
      makeMailboxDispatcher({
        ledger: pod.ledger,
        leaseMs: 2_000,
        now: () => 1_000,
        hosts: {
          activeConnection: (agentId) => {
            const handle = pod.sessions.get(agentId)?.handle;
            return handle?.active ? handle : null;
          },
          consume: ({ agentId }, request) =>
            pod.send<MailboxConsumeOutcome>("consume", agentId, request.clientCommandId, (host) =>
              host.consumeMailboxCommand(request),
            ),
          reconcile: ({ agentId }, request) =>
            pod.send<CommandReceiptStatus>(
              "reconcile",
              agentId,
              request.commandId,
              (host) => host.reconcileOrCloseCommandEligibility(request).status,
            ),
        },
      }).pipe(Scope.provide(pod.scope)),
    );
    return pod;
  }

  private send<A>(
    op: HostRequest["op"],
    agentId: string,
    commandId: string,
    handle: (host: AgentHostRuntime) => A,
  ): Effect.Effect<A, ProtocolInvariantError> {
    return Effect.suspend(() => {
      const request: HostRequest = {
        agentId,
        commandId,
        op,
        handle: (host) =>
          Effect.runSyncExit(
            Effect.try({ try: () => handle(host), catch: (err) => err as ProtocolInvariantError }),
          ),
        answer: Deferred.makeUnsafe<unknown, ProtocolInvariantError>(),
        reply: null,
      };
      this.inFlight.set(commandId, request);
      return (Deferred.await(request.answer) as Effect.Effect<A, ProtocolInvariantError>).pipe(
        Effect.ensuring(
          Effect.sync(() => {
            if (this.inFlight.get(commandId) === request) this.inFlight.delete(commandId);
            if (request.reply === null) this.onAbandoned(request);
          }),
        ),
      );
    });
  }

  /** 提交并返回当场得到的结果；仍在等宿主机应答时返回 `null`。 */
  async submit(input: {
    readonly accountId: string;
    readonly agentId: string;
    readonly clientCommandId: string;
    readonly submittedEventLogId: string | null;
    readonly command: MailboxCommand;
  }): Promise<Exit.Exit<unknown, ProtocolInvariantError> | null> {
    let result: Exit.Exit<unknown, ProtocolInvariantError> | null = null;
    await this.runtime.runPromise(
      Effect.exit(this.dispatcher.submit(input)).pipe(
        Effect.tap((exit) => Effect.sync(() => void (result = exit))),
        Effect.forkIn(this.scope),
        Effect.andThen(TestClock.adjust(0)),
      ),
    );
    return result;
  }

  dispatchReady(agentId: string): Promise<void> {
    return this.runtime.runPromise(this.dispatcher.dispatchReady(agentId));
  }

  openSession(agentId: string, session: PodSession): Promise<void> {
    this.closeSession(agentId);
    this.sessions.set(agentId, session);
    return this.dispatchReady(agentId);
  }

  /** 连接关闭：在途请求全部按传输中断处理。 */
  closeSession(agentId: string): void {
    const session = this.sessions.get(agentId);
    if (!session) return;
    this.sessions.delete(agentId);
    session.handle.active = false;
    for (const { agentId: target, answer } of this.inFlight.values()) {
      if (target !== agentId) continue;
      Effect.runSync(
        Deferred.fail(answer, new ProtocolInvariantError("AGENT_TRANSPORT_INTERRUPTED", "lost", true)),
      );
    }
  }

  receiveReply(commandId: string): void {
    const { answer, reply } = this.inFlight.get(commandId)!;
    assert.ok(reply !== null && reply !== "lost", `${commandId} 还没有应答`);
    Effect.runSync(Deferred.done(answer, reply));
  }

  /** 进程结束：等待中的提交者与后台派发全部中断，账本原样留下。 */
  async crash(): Promise<void> {
    // 先忘掉连接：崩溃的进程不会再派发。
    this.sessions.clear();
    await this.runtime.runPromise(Scope.close(this.scope, Exit.void));
  }
}

export const describeCalls = (requests: ReadonlyMap<string, HostRequest>): Record<string, string> =>
  mapValues(requests, ({ op, reply }) =>
    `${op}:${reply === null ? "sent" : reply === "lost" ? "lost" : "handled"}`,
  );

export const submitTurn = (conversationId: string, runId: string): MailboxCommand => ({
  kind: "turn.submit",
  conversationId,
  runId,
  userItemId: `u-${runId}`,
  assistantItemId: `a-${runId}`,
  promptText: runId,
  nowMs: 0,
});

export const stopTurn = (conversationId: string, runId: string): MailboxCommand => ({
  kind: "turn.interrupt",
  conversationId,
  runId,
  expectedRunAttemptId: null,
  nowMs: 0,
});

/** 宿主机上每条指令的回执；`expired_closed` 与 `indeterminate_closed` 都是封口。 */
export function receiptsOf(
  hostDb: DatabaseSync,
  principalId: string,
  commandIds: Iterable<string>,
): Record<string, string> {
  const rows = hostDb
    .prepare("SELECT command_id, receipt_status FROM command_receipts WHERE principal_id = ?")
    .all(principalId) as { command_id: string; receipt_status: string }[];
  const byId = new Map(rows.map((r) => [r.command_id, r.receipt_status]));
  return mapValues(
    [...commandIds].map((id) => [id, byId.get(id)] as const),
    (status) => (status === undefined ? "none" : status === "committed" ? "committed" : "closed"),
  );
}
