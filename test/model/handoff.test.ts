/**
 * 用 `specs/handoff.qnt` 生成操作序列，重放到真实的宿主机内核上：两个引擎实例，两个客户端各持一份旧画面。
 *
 * 换引擎目前只有内核接口，还没有客户端入口，因此这里直接调用内核。
 */
import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";

import { AgentHostRuntime } from "@starlink/agent-host-runtime";
import {
  PROTOCOL_LIMITS,
  ProtocolInvariantError,
  type ExpectedRecoveryScope,
} from "@starlink/gateway-contracts";

import { mapValues, replayModel, submitTurn } from "./support.ts";

const ACCOUNT = "acc-1";
const CONVERSATION = "cv";
/** 模型里的引擎名与实例编号；e1 是内核的默认实例。 */
const ENGINES: Record<string, string> = { e1: "", e2: "engine-2" };

interface SpecRun {
  readonly status: string;
  readonly attempt: bigint;
  readonly engine: string;
  readonly generation: bigint;
  readonly sideEffect: boolean;
  readonly resolved: boolean;
}

interface SpecState {
  readonly runs: ReadonlyMap<string, SpecRun>;
  readonly engine: string;
  readonly starts: ReadonlySet<readonly [string, bigint, string]>;
}

const STATUS: Record<string, string> = {
  pending_dispatch: "pending",
  cancelling: "stopping",
};

interface RunRow {
  readonly queue_state: string;
  readonly generation: number;
  readonly attempt_id: string | null;
  readonly attempt_no: number | null;
  readonly status: string | null;
  readonly provider: string | null;
  readonly side_effect: number | null;
  readonly resolved: number | null;
}

interface Screen {
  readonly attempts: ReadonlyMap<string, RunRow | null>;
  readonly scope: ExpectedRecoveryScope;
}

const viewOfSpec = ({ runs, engine, starts }: SpecState) => ({
  runs: mapValues(runs, (r) => ({
    status: r.status,
    attempt: Number(r.attempt),
    engine: r.engine,
    generation: Number(r.generation),
    sideEffect: r.sideEffect,
    isResolved: r.resolved,
  })),
  engine,
  starts: [...starts].map(([r, attempt, e]) => `${r}#${attempt}@${e}`).sort(),
});

class World {
  private readonly db = new DatabaseSync(":memory:");
  private kernel!: AgentHostRuntime;
  private readonly runIds = ["r1", "r2", "r3"];
  private readonly screens = new Map<string, Screen>();
  private readonly starts: string[] = [];
  private nowMs = 1_000;
  private nextId = 0;

  constructor() {
    this.boot();
    this.kernel.createConversation({ ...this.command(), conversationId: CONVERSATION, title: "cv" });
  }

  private command() {
    return { principalId: ACCOUNT, commandId: `c-${this.nextId++}`, nowMs: this.nowMs };
  }

  private boot(): void {
    const engine = (name: string) => ({
      startTurn: ({ runId, runAttemptId }: { runId: string; runAttemptId: string }) => {
        const row = this.db
          .prepare("SELECT attempt_no FROM run_attempts WHERE attempt_id = ?")
          .get(runAttemptId) as { attempt_no: number };
        this.starts.push(`${runId}#${row.attempt_no}@${name}`);
      },
      interruptTurn: () => {},
      applyDecision: () => {},
      abortStartingTurn: () => ({ outcome: "terminated" as const }),
      inspectTurnAfterCrash: () => ({ status: "unknown" as const }),
    });
    this.kernel = new AgentHostRuntime({
      agentId: "agent-1",
      accountId: ACCOUNT,
      db: this.db,
      eventLogId: "log-1",
      provider: engine("e1"),
    });
    this.kernel.registerProviderInstance({
      providerInstanceId: ENGINES["e2"]!,
      providerKind: "acp_native",
      adapter: engine("e2"),
    });
  }

  private engineName(providerInstanceId: string): string {
    return providerInstanceId === ENGINES["e2"] ? "e2" : "e1";
  }

  private row(runId: string): RunRow | null {
    return (
      (this.db
        .prepare(
          `SELECT r.queue_state, r.handoff_generation AS generation, a.attempt_id, a.attempt_no, a.status,
                  a.provider_instance_id AS provider, a.side_effect_may_have_started AS side_effect,
                  a.incident_resolved_at_ms AS resolved
           FROM runs r LEFT JOIN run_attempts a ON a.attempt_id = r.latest_attempt_id
           WHERE r.run_id = ?`,
        )
        .get(runId) as RunRow | undefined) ?? null
    );
  }

  /** 画面过期的操作会被拒绝；模型里它们不改变任何状态。 */
  private ignoringStale(operate: () => unknown): void {
    try {
      operate();
    } catch (err) {
      if (!(err instanceof ProtocolInvariantError)) throw err;
    }
  }

  submit(runId: string): void {
    this.kernel.submitTurn({ ...submitTurn(CONVERSATION, runId), ...this.command() } as Parameters<
      AgentHostRuntime["submitTurn"]
    >[0]);
  }

  work(runId: string): void {
    assert.ok(this.kernel.stepEffectWorker(undefined, this.nowMs));
    this.report(runId, { kind: "turn_started" });
  }

  report(
    runId: string,
    mutation: Parameters<AgentHostRuntime["reportFromProviderIfRunCurrent"]>[0]["mutation"],
    attemptId = this.row(runId)!.attempt_id!,
  ): void {
    const isCurrent = attemptId === this.row(runId)!.attempt_id;
    const { applied } = this.kernel.reportFromProviderIfRunCurrent({
      reportId: `report-${this.nextId++}`,
      conversationId: CONVERSATION,
      runId,
      runAttemptId: attemptId,
      mutation,
      nowMs: this.nowMs,
    });
    assert.equal(applied, isCurrent, `${mutation.kind}`);
  }

  turnFinished(
    runId: string,
    outcome: "completed" | "interrupted" | "failed",
    failureReason?: string,
  ): void {
    this.report(runId, { kind: "turn_finished", outcome, failureReason, textPreview: "" });
  }

  oldAttemptReports(runId: string): void {
    const { attempt_id } = this.db
      .prepare("SELECT attempt_id FROM run_attempts WHERE run_id = ? AND attempt_no = 1")
      .get(runId) as { attempt_id: string };
    this.report(runId, { kind: "tool_side_effect_started" }, attempt_id);
    this.report(
      runId,
      { kind: "turn_finished", outcome: "completed", textPreview: "late" },
      attempt_id,
    );
  }

  crash(): void {
    this.boot();
    this.kernel.recoverAfterProcessLoss(this.nowMs);
  }

  look(client: string): void {
    this.screens.set(client, {
      attempts: new Map(this.runIds.map((id) => [id, this.row(id)])),
      scope: this.kernel.getConversationRecoveryScope(CONVERSATION),
    });
  }

  handoff(client: string, runId: string, engine: string): void {
    const seen = this.screens.get(client)!.attempts.get(runId)!;
    this.ignoringStale(() =>
      this.kernel.handoffRunToProvider({
        ...this.command(),
        conversationId: CONVERSATION,
        runId,
        newProviderInstanceId: ENGINES[engine] || this.defaultInstanceId,
        newNativeThreadRef: `thread-${engine}`,
        expectedAttemptId: seen.attempt_id!,
        expectedHandoffGeneration: seen.generation,
      }),
    );
  }

  private get defaultInstanceId(): string {
    const { id } = this.db
      .prepare("SELECT provider_instance_id AS id FROM provider_instances WHERE provider_instance_id != ?")
      .get(ENGINES["e2"]!) as { id: string };
    return id;
  }

  stop(client: string, runId: string): void {
    this.ignoringStale(() =>
      this.kernel.interruptTurn({
        ...this.command(),
        conversationId: CONVERSATION,
        runId,
        expectedRunAttemptId: this.screens.get(client)?.attempts.get(runId)?.attempt_id ?? null,
      }),
    );
  }

  resume(client: string): void {
    this.ignoringStale(() =>
      this.kernel.resumeConversationQueue({
        ...this.command(),
        conversationId: CONVERSATION,
        expectedRecovery: this.screens.get(client)!.scope,
        requireExpectedRecovery: true,
      }),
    );
  }

  retry(client: string, runId: string): void {
    this.ignoringStale(() =>
      this.kernel.retryUnknownRun({
        ...this.command(),
        conversationId: CONVERSATION,
        runId,
        expectedAttemptId: this.screens.get(client)!.attempts.get(runId)!.attempt_id!,
      }),
    );
  }

  reservationExpires(): void {
    const deadlineMs = this.kernel.nextDeadlineMs();
    assert.equal(deadlineMs, this.nowMs + PROTOCOL_LIMITS.HANDOFF_RESERVATION_TTL_MS);
    this.nowMs = deadlineMs;
  }

  releaseExpired(): void {
    assert.ok(this.kernel.settleDeadlines(this.nowMs) > 0);
  }

  view() {
    const { id: engine } = this.db
      .prepare("SELECT default_provider_instance_id AS id FROM conversations")
      .get() as { id: string };
    return {
      runs: mapValues(this.runIds.map((id) => [id, this.row(id)] as const), (r) => {
        const attempt = Number(r?.attempt_no ?? 0);
        return {
          status:
            r === null
              ? "none"
              : r.queue_state === "awaiting_handoff"
                ? "awaiting"
                : r.queue_state === "cancelled_in_queue"
                  ? "interrupted"
                  : r.queue_state === "delegated"
                    ? (STATUS[r.status!] ?? r.status!)
                    : r.queue_state,
          attempt,
          engine: attempt === 0 ? "" : this.engineName(r!.provider!),
          generation: Number(r?.generation ?? 0),
          sideEffect: Number(r?.side_effect ?? 0) === 1,
          isResolved: (r?.resolved ?? null) !== null,
        };
      }),
      engine: this.engineName(engine),
      starts: [...this.starts].sort(),
    };
  }

  close(): void {
    this.db.close();
  }
}

test("引擎切换：模型的操作序列在真实宿主机内核上逐步得到相同的状态", (t) =>
  replayModel<World, SpecState>(t, {
    spec: "handoff.qnt",
    boot: () => new World(),
    viewOfSpec,
    actions: {
      Submit: { picks: ["r"], run: (w, { r }) => w.submit(r) },
      Work: { picks: ["r"], run: (w, { r }) => w.work(r) },
      UseTool: { picks: ["r"], run: (w, { r }) => w.report(r, { kind: "tool_side_effect_started" }) },
      TurnFinished: { picks: ["r", "outcome"], run: (w, { r, outcome }) => w.turnFinished(r, outcome) },
      QuotaExhausted: { picks: ["r"], run: (w, { r }) => w.turnFinished(r, "failed", "usage_limit") },
      OldAttemptReports: { picks: ["r"], run: (w, { r }) => w.oldAttemptReports(r) },
      HostCrash: { picks: [], run: (w) => w.crash() },
      Look: { picks: ["client"], run: (w, { client }) => w.look(client) },
      Handoff: {
        picks: ["client", "r", "engine"],
        run: (w, { client, r, engine }) => w.handoff(client, r, engine),
      },
      Stop: { picks: ["client", "r"], run: (w, { client, r }) => w.stop(client, r) },
      Resume: { picks: ["client"], run: (w, { client }) => w.resume(client) },
      Retry: { picks: ["client", "r"], run: (w, { client, r }) => w.retry(client, r) },
      ReservationExpires: { picks: ["r"], run: (w) => w.reservationExpires() },
      ReleaseExpired: { picks: [], run: (w) => w.releaseExpired() },
    },
  }));
