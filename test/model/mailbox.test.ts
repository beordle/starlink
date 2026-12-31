/**
 * 用 `specs/mailbox.qnt` 生成操作序列，在真实的网关账本、派发器与宿主机内核上重放，逐步比对状态。
 *
 * 只有网络和引擎是替身：网络由模型决定何时送达、丢失或迟到，引擎只记录自己被启动过几次。
 * 失败时按输出的 seed 重跑：QUINT_SEED=0x… npm run test:model
 */
import assert from "node:assert/strict";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { isDeepStrictEqual } from "node:util";

import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";

import {
  defineDriver,
  run as replay,
  stateCheck,
} from "@firfi/quint-connect";
import {
  StatelessAgentGateway,
  type AgentConnectionHandle,
  type MailboxLaneSlots,
} from "@starlink/agent-gateway/kernel";
import { makeMailboxDispatcher, type MailboxDispatcher } from "@starlink/agent-gateway/mailboxDispatcher";
import { AgentHostRuntime } from "@starlink/agent-host-runtime";
import {
  ProtocolInvariantError,
  type CommandReceiptStatus,
  type MailboxCommand,
  type MailboxConsumeOutcome,
} from "@starlink/gateway-contracts";
import { registerTestAgent } from "@starlink/gateway-testkit";

const SPEC = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../../specs/mailbox.qnt");
const TRACES = Number(process.env.QUINT_TRACES ?? 400);
const ACCOUNT = "acc-1";
const AGENT = "ag-1";

/** 一次调用等 2 秒，租约 3 秒，对账同样等 2 秒，正好对应模型里租约的 3 拍与调用的 2 拍。 */
const LEASE_MS = 2_000;
const TICK_MS = 1_001;
const PAST_STOP_TTL_MS = 16 * 60_000;
const PAST_EVERY_TTL_MS = 8 * 24 * 3600_000;

// ------------------------------------------------------------------ 规格一侧

interface SpecState {
  readonly scenario: SpecScenario;
  readonly online: boolean;
  readonly rows: ReadonlyMap<string, { readonly status: string }>;
  readonly calls: ReadonlyMap<string, { readonly op: string; readonly reply: string }>;
  readonly convs: ReadonlySet<string>;
  readonly receipts: ReadonlyMap<string, string>;
  readonly runs: ReadonlyMap<
    string,
    { readonly status: string; readonly attempt: bigint; readonly starts: bigint; readonly card: string }
  >;
  readonly effects: readonly { readonly kind: string; readonly task: string }[];
}

interface SpecScenario {
  readonly commands: ReadonlyMap<
    string,
    { readonly kind: string; readonly conv: string; readonly task: string }
  >;
  readonly convs: ReadonlySet<string>;
  readonly orderedSlots: bigint;
  readonly controlSlots: bigint;
}

/** 两侧都投影成这个形状再比较。 */
interface View {
  readonly online: boolean;
  readonly rows: Record<string, string>;
  /** 网关正在等待的调用，以及宿主机是否已处理。 */
  readonly calls: Record<string, string>;
  readonly conversations: readonly string[];
  readonly receipts: Record<string, string>;
  readonly runs: Record<string, { status: string; attempt: number; starts: number; card: string }>;
  readonly effects: readonly string[];
}

const mapValues = <A, B>(entries: Iterable<readonly [string, A]>, f: (value: A) => B) =>
  Object.fromEntries([...entries].sort(([a], [b]) => (a < b ? -1 : 1)).map(([k, v]) => [k, f(v)]));

function viewOfSpec({ s }: { readonly s: SpecState }): View {
  return {
    online: s.online,
    rows: mapValues(s.rows, (row) => row.status),
    calls: mapValues(
      [...s.calls].filter(([, call]) => call.op !== "none"),
      (call) => `${call.op}:${call.reply === "" ? "sent" : "handled"}`,
    ),
    conversations: [...s.convs].sort(),
    receipts: mapValues(s.receipts, (receipt) => receipt),
    runs: mapValues(s.runs, (run) => ({
      status: run.status,
      attempt: Number(run.attempt),
      starts: Number(run.starts),
      card: run.card,
    })),
    effects: s.effects.map((e) => `${e.kind}:${e.task}`),
  };
}

// ------------------------------------------------------------------ 实现一侧

type Reply = Exit.Exit<unknown, ProtocolInvariantError>;

interface Request {
  readonly commandId: string;
  readonly op: "consume" | "reconcile";
  readonly overdue: boolean;
  /** 交给真实的宿主机内核处理。 */
  readonly handle: () => Reply;
  readonly answer: Deferred.Deferred<unknown, ProtocolInvariantError>;
  reply: Reply | null;
}

class World {
  private readonly gatewayDb = new DatabaseSync(":memory:");
  private readonly hostDb = new DatabaseSync(":memory:");
  private readonly commands: ReadonlyMap<string, MailboxCommand>;
  private readonly runIds: readonly string[];
  private readonly laneSlots: MailboxLaneSlots;

  private runtime!: ManagedRuntime.ManagedRuntime<TestClock.TestClock, never>;
  /** 网关进程的寿命：派发器的后台工作与等待应答的提交者都随它结束。 */
  private gatewayScope!: Scope.Closeable;
  private clock!: TestClock.TestClock;
  private elapsedBeforeRestartMs = 1_000;
  private ledger!: StatelessAgentGateway;
  private dispatcher!: MailboxDispatcher;
  private connection: AgentConnectionHandle | null = null;
  private host!: AgentHostRuntime;

  private readonly inFlight = new Map<string, Request>();
  private late: Request[] = [];

  private readonly starts = new Map<string, number>();
  private crashOnStart: "before" | "after" | null = null;
  private abortOutcome: "terminated" | "unknown" = "terminated";
  private nextId = 0;

  constructor(scenario: SpecScenario) {
    this.laneSlots = {
      ordered: Number(scenario.orderedSlots),
      control: Number(scenario.controlSlots),
    };
    this.commands = new Map(
      [...scenario.commands].map(([id, { kind, conv, task }]) => [id, toCommand(kind, conv, task)]),
    );
    this.runIds = [...new Set([...scenario.commands.values()].map((c) => c.task))].filter(Boolean);
    this.bootHost();
    for (const conversationId of scenario.convs) {
      this.host.createConversation({
        principalId: ACCOUNT,
        commandId: `setup-${conversationId}`,
        conversationId,
        title: conversationId,
        nowMs: 0,
      });
    }
  }

  private readonly now = (): number =>
    this.elapsedBeforeRestartMs + this.clock.currentTimeMillisUnsafe();

  private bootHost(): void {
    this.host = new AgentHostRuntime({
      agentId: AGENT,
      accountId: ACCOUNT,
      db: this.hostDb,
      eventLogId: "log-1",
      provider: {
        startTurn: ({ runId }) => {
          const crash = this.crashOnStart;
          this.crashOnStart = null;
          if (crash === "before") throw new Error("crash before the engine was reached");
          this.starts.set(runId, (this.starts.get(runId) ?? 0) + 1);
          if (crash === "after") throw new Error("crash after the engine was reached");
        },
        interruptTurn: () => {},
        applyDecision: () => {},
        abortStartingTurn: () => ({ outcome: this.abortOutcome }),
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
  }

  async bootGateway(): Promise<void> {
    this.runtime = ManagedRuntime.make(TestClock.layer());
    this.clock = await this.runtime.runPromise(TestClock.testClockWith(Effect.succeed));
    this.ledger = new StatelessAgentGateway(this.gatewayDb, {
      now: this.now,
      laneSlots: this.laneSlots,
    });
    registerTestAgent(this.ledger, { agentId: AGENT, accountId: ACCOUNT });
    this.gatewayScope = await this.runtime.runPromise(Scope.make());
    this.dispatcher = await this.runtime.runPromise(
      makeMailboxDispatcher({
        ledger: this.ledger,
        leaseMs: LEASE_MS,
        now: this.now,
        hosts: {
          activeConnection: () => this.connection,
          consume: (_connection, request) =>
            this.send<MailboxConsumeOutcome>(
              "consume",
              request.clientCommandId,
              request.ttlExpiredAtGateway,
              () => this.host.consumeMailboxCommand(request),
            ),
          reconcile: (_connection, request) =>
            this.send<CommandReceiptStatus>("reconcile", request.commandId, false, () =>
              this.host.reconcileOrCloseCommandEligibility(request).status,
            ),
        },
      }).pipe(Scope.provide(this.gatewayScope)),
    );
  }

  private send<A>(
    op: Request["op"],
    commandId: string,
    overdue: boolean,
    handle: () => A,
  ): Effect.Effect<A, ProtocolInvariantError> {
    return Effect.suspend(() => {
      const request: Request = {
        commandId,
        op,
        overdue,
        handle: () =>
          Effect.runSyncExit(
            Effect.try({ try: handle, catch: (err) => err as ProtocolInvariantError }),
          ),
        answer: Deferred.makeUnsafe<unknown, ProtocolInvariantError>(),
        reply: null,
      };
      this.inFlight.set(commandId, request);
      return (Deferred.await(request.answer) as Effect.Effect<A, ProtocolInvariantError>).pipe(
        Effect.ensuring(
          Effect.sync(() => {
            if (this.inFlight.get(commandId) === request) this.inFlight.delete(commandId);
            // 网关不再等待，但请求可能仍在路上。
            if (request.reply === null) this.late.push(request);
          }),
        ),
      );
    });
  }

  /** 让所有已就绪的后台工作跑完。 */
  private settle(): Promise<void> {
    return this.advance(0);
  }

  private advance(ms: number): Promise<void> {
    return this.runtime.runPromise(TestClock.adjust(`${ms} millis`));
  }

  /**
   * 模型不再跟踪已有回执的迟到请求，理由是它们不改变任何状态。这里真的送达一次，由随后的状态比对来证明。
   */
  async afterStep(): Promise<void> {
    await this.settle();
    const receipts = this.receipts();
    const settled = this.late.filter((r) => receipts[r.commandId] !== "none");
    this.late = this.late.filter((r) => receipts[r.commandId] === "none");
    for (const request of settled) request.handle();
  }

  // -------------------------------------------------------------- 动作

  async submit(clientCommandId: string): Promise<void> {
    // 应答与拒绝都体现在账本里；提交者自己拿到什么由派发器的单元测试覆盖。
    await this.runtime.runPromise(
      Effect.exit(
        this.dispatcher.submit({
          accountId: ACCOUNT,
          agentId: AGENT,
          clientCommandId,
          submittedEventLogId: "log-1",
          command: this.commands.get(clientCommandId)!,
        }),
      ).pipe(Effect.forkIn(this.gatewayScope)),
    );
  }

  cancel(clientCommandId: string): Promise<void> {
    assert.ok(this.ledger.cancelMailboxCommand(ACCOUNT, AGENT, clientCommandId));
    return this.runtime.runPromise(this.dispatcher.dispatchReady(AGENT));
  }

  async connect(): Promise<void> {
    const next = this.ledger.connectAgent({
      agentId: AGENT,
      accountId: ACCOUNT,
      eventLogId: "log-1",
      headPts: 0,
      hasPendingApprovals: false,
    });
    this.failInFlight();
    this.connection = next;
    await this.runtime.runPromise(this.dispatcher.dispatchReady(AGENT));
  }

  disconnect(): void {
    if (this.connection === null) return;
    this.ledger.disconnectAgent(AGENT, this.connection.connectionGeneration);
    this.connection = null;
    this.failInFlight();
  }

  private failInFlight(): void {
    for (const { answer } of this.inFlight.values()) {
      Effect.runSync(
        Deferred.fail(answer, new ProtocolInvariantError("AGENT_TRANSPORT_INTERRUPTED", "lost", true)),
      );
    }
  }

  async crashGateway(): Promise<void> {
    this.connection = null;
    this.elapsedBeforeRestartMs = this.now();
    await this.stopGateway();
    await this.bootGateway();
  }

  private async stopGateway(): Promise<void> {
    await this.runtime.runPromise(Scope.close(this.gatewayScope, Exit.void));
    await this.runtime.dispose();
  }

  stayOffline(everything: boolean): Promise<void> {
    return this.advance(everything ? PAST_EVERY_TTL_MS : PAST_STOP_TTL_MS);
  }

  tick(): Promise<void> {
    return this.advance(TICK_MS);
  }

  hostHandles(commandId: string): void {
    const request = this.inFlight.get(commandId)!;
    request.reply = request.handle();
  }

  hostHandlesLate(m: { readonly cmd: string; readonly op: string; readonly overdue: boolean }): void {
    const matches = (r: Request) =>
      r.commandId === m.cmd && r.op === m.op && r.overdue === m.overdue;
    const arrived = this.late.filter(matches);
    assert.ok(arrived.length > 0, `没有迟到的请求 ${JSON.stringify(m)}`);
    this.late = this.late.filter((r) => !matches(r));
    for (const request of arrived) request.handle();
  }

  gatewayReceives(commandId: string): void {
    const { answer, reply } = this.inFlight.get(commandId)!;
    Effect.runSync(Deferred.done(answer, reply!));
  }

  work(): void {
    assert.ok(this.host.stepEffectWorker(undefined, this.now()));
  }

  crashWhileWorking(reached: boolean): Promise<void> {
    this.crashOnStart = reached ? "after" : "before";
    assert.throws(() => this.host.stepEffectWorker(undefined, this.now()), /crash/);
    return this.crashHost();
  }

  async crashHost(): Promise<void> {
    this.disconnect();
    await this.settle();
    // 进程已死，发给它的请求不会再到达。
    this.late = [];
    this.bootHost();
    this.host.recoverAfterProcessLoss(this.now());
  }

  private report(
    runId: string,
    mutation: Parameters<AgentHostRuntime["reportFromProviderIfRunCurrent"]>[0]["mutation"],
  ): void {
    const row = this.hostDb
      .prepare("SELECT conversation_id, latest_attempt_id FROM runs WHERE run_id = ?")
      .get(runId) as { conversation_id: string; latest_attempt_id: string };
    const { applied } = this.host.reportFromProviderIfRunCurrent({
      reportId: `report-${this.nextId++}`,
      conversationId: row.conversation_id,
      runId,
      runAttemptId: row.latest_attempt_id,
      mutation,
      nowMs: this.now(),
    });
    assert.ok(applied, `${mutation.kind} 没有生效`);
  }

  turnStarted(runId: string): void {
    this.report(runId, { kind: "turn_started" });
  }

  askApproval(runId: string): void {
    this.report(runId, {
      kind: "interaction_requested",
      itemId: `card-${runId}`,
      interactionId: `ix-${runId}`,
      promptPreview: "ok?",
      options: [{ id: "yes", label: "yes", effect: "grant" }],
    });
  }

  turnFinished(runId: string, outcome: "completed" | "interrupted"): void {
    this.report(runId, { kind: "turn_finished", outcome, textPreview: "" });
  }

  earlyStopTimeout(outcome: "interrupted" | "unknown"): void {
    this.abortOutcome = outcome === "interrupted" ? "terminated" : "unknown";
    assert.ok(this.host.enforceEarlyStopGraceTimeout(this.now(), 0) > 0);
  }

  retry(runId: string): void {
    const row = this.hostDb
      .prepare("SELECT conversation_id, latest_attempt_id FROM runs WHERE run_id = ?")
      .get(runId) as { conversation_id: string; latest_attempt_id: string };
    this.host.retryUnknownRun({
      principalId: ACCOUNT,
      commandId: `retry-${this.nextId++}`,
      conversationId: row.conversation_id,
      runId,
      expectedAttemptId: row.latest_attempt_id,
      nowMs: this.now(),
    });
  }

  // -------------------------------------------------------------- 观察

  private receipts(): Record<string, string> {
    const rows = this.hostDb
      .prepare("SELECT command_id, receipt_status FROM command_receipts WHERE principal_id = ?")
      .all(ACCOUNT) as { command_id: string; receipt_status: string }[];
    const byId = new Map(rows.map((r) => [r.command_id, r.receipt_status]));
    return mapValues(
      [...this.commands.keys()].map((id) => [id, byId.get(id)] as const),
      (status) => (status === undefined ? "none" : status === "committed" ? "committed" : "closed"),
    );
  }

  view(): View {
    const rows = this.gatewayDb
      .prepare("SELECT client_command_id, status FROM mailbox_commands WHERE agent_id = ?")
      .all(AGENT) as { client_command_id: string; status: string }[];
    const statusById = new Map(rows.map((r) => [r.client_command_id, r.status]));
    const conversations = this.hostDb
      .prepare("SELECT conversation_id FROM conversations ORDER BY conversation_id")
      .all() as { conversation_id: string }[];
    const effects = this.hostDb
      .prepare(
        `SELECT e.effect_type, a.run_id FROM effect_outbox e
         JOIN run_attempts a ON a.attempt_id = e.run_attempt_id
         WHERE e.status = 'queued' ORDER BY e.effect_id`,
      )
      .all() as { effect_type: string; run_id: string }[];
    return {
      online: this.connection !== null,
      rows: mapValues(
        [...this.commands.keys()].map((id) => [id, statusById.get(id) ?? "absent"] as const),
        (status) => (status === "dispatched_unconfirmed" ? "unconfirmed" : status),
      ),
      calls: mapValues(
        this.inFlight,
        (request) => `${request.op}:${request.reply === null ? "sent" : "handled"}`,
      ),
      conversations: conversations.map((c) => c.conversation_id),
      receipts: this.receipts(),
      runs: mapValues(
        this.runIds.map((id) => [id, id] as const),
        (id) => this.runView(id),
      ),
      effects: effects.map((e) => `${e.effect_type.split(".").at(-1)}:${e.run_id}`),
    };
  }

  private runView(runId: string): View["runs"][string] {
    const starts = this.starts.get(runId) ?? 0;
    const row = this.hostDb
      .prepare(
        `SELECT r.queue_state, a.attempt_no, a.status, i.interaction_id, i.selected_option_id, e.status AS respond
         FROM runs r
         LEFT JOIN run_attempts a ON a.attempt_id = r.latest_attempt_id
         LEFT JOIN interactions i ON i.attempt_id = a.attempt_id
         LEFT JOIN effect_outbox e ON e.effect_id = i.respond_effect_id
         WHERE r.run_id = ?`,
      )
      .get(runId) as Record<string, string | number | null> | undefined;
    if (!row) return { status: "none", attempt: 0, starts, card: "none" };
    const status =
      row.queue_state === "delegated"
        ? (ATTEMPT_STATUS[String(row.status)] ?? String(row.status))
        : row.queue_state === "cancelled_in_queue"
          ? "interrupted"
          : String(row.queue_state);
    const card =
      row.interaction_id === null
        ? "none"
        : row.respond === "queued"
          ? "accepted"
          : row.respond !== null && row.respond !== "cancelled_before_dispatch"
            ? "sent"
            : row.selected_option_id === null && status === "waiting"
              ? "open"
              : "void";
    return { status, attempt: Number(row.attempt_no ?? 0), starts, card };
  }

  async close(): Promise<void> {
    await this.stopGateway();
    this.gatewayDb.close();
    this.hostDb.close();
  }
}

const ATTEMPT_STATUS: Record<string, string> = {
  pending_dispatch: "pending",
  waiting_interaction: "waiting",
};

function toCommand(kind: string, conversationId: string, runId: string): MailboxCommand {
  const nowMs = 0;
  switch (kind) {
    case "create":
      return { kind: "conversation.create", conversationId, title: conversationId, nowMs };
    case "submit":
      return {
        kind: "turn.submit",
        conversationId,
        runId,
        userItemId: `u-${runId}`,
        assistantItemId: `a-${runId}`,
        promptText: runId,
        nowMs,
      };
    case "stop":
      return { kind: "turn.interrupt", conversationId, runId, expectedRunAttemptId: null, nowMs };
    case "approve":
      return {
        kind: "interaction.resolve",
        conversationId,
        itemId: `card-${runId}`,
        interactionId: `ix-${runId}`,
        optionId: "yes",
        deviceId: "dev-1",
        nowMs,
      };
    default:
      throw new Error(`未知的指令种类 ${kind}`);
  }
}

// ------------------------------------------------------------------ 重放

const str = Schema.toStandardSchemaV1(Schema.String);
const bool = Schema.toStandardSchemaV1(Schema.Boolean);
/** quint-connect 已把 ITF 转成原生的 Map / Set / bigint，形状由 `quint typecheck` 保证。 */
const scenarioPick = Schema.toStandardSchemaV1(
  Schema.declare((value): value is SpecScenario => typeof value === "object" && value !== null),
);

/** 当前这条序列已执行的动作，失败时输出。 */
let history: string[] = [];
const performed = new Map<string, number>();
let openWorld: World | null = null;

/** 键与模型的动作同名，参数与动作里 `nondet` 的变量同名。 */
const ACTIONS = {
  init: { scenario: scenarioPick },
  Submit: { c: str },
  Resend: { c: str },
  Cancel: { c: str },
  Connect: {},
  Disconnect: {},
  GatewayCrash: {},
  StayOffline: { everything: bool },
  HostHandles: { c: str },
  HostHandlesLate: {
    m: Schema.toStandardSchemaV1(
      Schema.Struct({ cmd: Schema.String, op: Schema.String, overdue: Schema.Boolean }),
    ),
  },
  GatewayReceives: { c: str },
  Tick: {},
  Work: {},
  CrashWhileWorking: { reached: bool },
  HostCrash: {},
  TurnStarted: { r: str },
  AskApproval: { r: str },
  TurnFinished: {
    r: str,
    outcome: Schema.toStandardSchemaV1(Schema.Literals(["completed", "interrupted"])),
  },
  EarlyStopTimeout: {
    outcome: Schema.toStandardSchemaV1(Schema.Literals(["interrupted", "unknown"])),
  },
  Retry: { r: str },
};

const driver = defineDriver(
  ACTIONS,
  () => {
    let world!: World;
    const step =
      <P extends object>(name: string, run: (picks: P) => void | Promise<void>) =>
      async (picks: P): Promise<void> => {
        history.push(`${name} ${JSON.stringify(picks)}`);
        performed.set(name, (performed.get(name) ?? 0) + 1);
        await run(picks);
        await world.afterStep();
      };
    return {
      init: async ({ scenario }) => {
        history = [];
        await openWorld?.close();
        openWorld = world = new World(scenario);
        await world.bootGateway();
      },
      Submit: step("Submit", ({ c }) => world.submit(c)),
      Resend: step("Resend", ({ c }) => world.submit(c)),
      Cancel: step("Cancel", ({ c }) => world.cancel(c)),
      Connect: step("Connect", () => world.connect()),
      Disconnect: step("Disconnect", () => world.disconnect()),
      GatewayCrash: step("GatewayCrash", () => world.crashGateway()),
      StayOffline: step("StayOffline", ({ everything }) => world.stayOffline(everything)),
      HostHandles: step("HostHandles", ({ c }) => world.hostHandles(c)),
      HostHandlesLate: step("HostHandlesLate", ({ m }) => world.hostHandlesLate(m)),
      GatewayReceives: step("GatewayReceives", ({ c }) => world.gatewayReceives(c)),
      Tick: step("Tick", () => world.tick()),
      Work: step("Work", () => world.work()),
      CrashWhileWorking: step("CrashWhileWorking", ({ reached }) => world.crashWhileWorking(reached)),
      HostCrash: step("HostCrash", () => world.crashHost()),
      TurnStarted: step("TurnStarted", ({ r }) => world.turnStarted(r)),
      AskApproval: step("AskApproval", ({ r }) => world.askApproval(r)),
      TurnFinished: step("TurnFinished", ({ r, outcome }) => world.turnFinished(r, outcome)),
      EarlyStopTimeout: step("EarlyStopTimeout", ({ outcome }) => world.earlyStopTimeout(outcome)),
      Retry: step("Retry", ({ r }) => world.retry(r)),
      getState: () => world.view(),
    };
  },
);

test("模型生成的操作序列在真实实现上逐步得到相同的状态", async (t) => {
  const { tracesReplayed } = await replay({
    spec: SPEC,
    backend: "rust",
    seed: process.env.QUINT_SEED ?? "0x5eed",
    nTraces: TRACES,
    maxSamples: TRACES,
    maxSteps: 50,
    step: "walk",
    driver,
    stateCheck: stateCheck((raw) => viewOfSpec(raw as { readonly s: SpecState }), isDeepStrictEqual),
  }).catch((err: unknown) => {
    t.diagnostic(`动作序列：\n${history.join("\n")}`);
    throw err;
  });
  assert.equal(tracesReplayed, TRACES);
  t.diagnostic(`各动作的重放次数：${JSON.stringify(Object.fromEntries(performed))}`);
  assert.deepEqual(
    Object.keys(ACTIONS).filter((name) => name !== "init" && !performed.has(name)),
    [],
    "有动作从未被重放到",
  );
  await openWorld?.close();
});
