/**
 * 用 `specs/recovery.qnt` 生成操作序列，重放到真实的网关账本、派发器与宿主机内核上。
 *
 * 备份与恢复走真实的 `exportSnapshotDb` 与 `bootstrapFromAsyncDisasterBackup`；WebSocket 会话由
 * `GatewayPod` 代替，引擎是只计数的替身。
 */
import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";

import * as ManagedRuntime from "effect/ManagedRuntime";
import * as TestClock from "effect/testing/TestClock";

import { AgentHostRuntime } from "@starlink/agent-host-runtime";
import {
  ProtocolInvariantError,
  type ExpectedRecoveryScope,
  type MailboxCommand,
} from "@starlink/gateway-contracts";
import { connectTestAgent, registerTestAgent } from "@starlink/gateway-testkit";

import {
  GatewayPod,
  describeCalls,
  mapValues,
  replayModel,
  stopTurn,
  submitTurn,
  type HostRequest,
} from "./support.ts";

const ACCOUNT = "acc-1";
const AGENT = "agent-1";
const CONVERSATION = "cv";

interface SpecHost {
  readonly log: bigint;
  readonly hasConversation: boolean;
  readonly receipts: ReadonlyMap<string, string>;
  readonly runs: ReadonlyMap<string, string>;
}

interface SpecState {
  readonly online: boolean;
  readonly rows: ReadonlyMap<string, { readonly status: string; readonly dispatched: bigint }>;
  readonly calls: ReadonlyMap<string, { readonly op: string; readonly reply: string }>;
  readonly host: SpecHost;
  readonly starts: ReadonlyMap<string, bigint>;
}

interface SpecScenario {
  readonly commands: ReadonlyMap<
    string,
    { readonly kind: string; readonly task: string; readonly client: string }
  >;
  readonly hasConversation: boolean;
}

const viewOfSpec = ({ online, rows, calls, host, starts }: SpecState) => ({
  online,
  rows: mapValues(rows, ({ status, dispatched }) => `${status}@${dispatched}`),
  calls: mapValues(
    [...calls].filter(([, { op }]) => op !== "none"),
    ({ op, reply }) => `${op}:${reply === "" ? "sent" : "handled"}`,
  ),
  log: Number(host.log),
  hasConversation: host.hasConversation,
  receipts: mapValues(host.receipts, (receipt) => receipt),
  runs: mapValues(host.runs, (status) => status),
  starts: mapValues(starts, Number),
});

const RECEIPTS: Record<string, string> = {
  committed: "committed",
  expired_closed: "closed",
  indeterminate_closed: "indeterminate",
};

const ATTEMPTS: Record<string, string> = {
  pending_dispatch: "pending",
  running: "running",
  cancelling: "stopping",
  completed: "completed",
  interrupted: "interrupted",
};

const logId = (log: number): string => `log-${log}`;

class World {
  private readonly gatewayDb = new DatabaseSync(":memory:");
  private readonly runtime = ManagedRuntime.make(TestClock.layer());
  private readonly commands: ReadonlyMap<string, MailboxCommand>;
  private readonly clientOf: ReadonlyMap<string, string>;
  private readonly runIds: readonly string[];
  private pod!: GatewayPod;
  private hostDb: DatabaseSync;
  private host: AgentHostRuntime;
  private readonly backups: DatabaseSync[] = [];
  private log = 1;
  private logs = 1;
  private late: HostRequest[] = [];
  private readonly views = new Map<string, number>();
  private readonly scopes = new Map<string, ExpectedRecoveryScope>();
  private readonly starts = new Map<string, number>();
  private nextId = 0;

  private constructor(scenario: SpecScenario) {
    this.commands = new Map(
      [...scenario.commands].map(([id, { kind, task }]) => [
        id,
        kind === "create"
          ? { kind: "conversation.create", conversationId: CONVERSATION, title: CONVERSATION, nowMs: 0 }
          : kind === "submit"
            ? submitTurn(CONVERSATION, task)
            : stopTurn(CONVERSATION, task),
      ]),
    );
    this.clientOf = new Map([...scenario.commands].map(([id, { client }]) => [id, client]));
    this.runIds = [...new Set([...scenario.commands.values()].map(({ task }) => task))].filter(Boolean);
    this.hostDb = new DatabaseSync(":memory:");
    this.host = this.openHost(this.hostDb);
    if (scenario.hasConversation) {
      this.host.createConversation({
        principalId: ACCOUNT,
        commandId: "setup",
        conversationId: CONVERSATION,
        title: CONVERSATION,
        nowMs: 0,
      });
    }
  }

  static async boot(scenario: SpecScenario): Promise<World> {
    const world = new World(scenario);
    world.pod = await GatewayPod.boot(world.gatewayDb, world.runtime, (request) =>
      world.late.push(request),
    );
    registerTestAgent(world.pod.ledger, { agentId: AGENT, accountId: ACCOUNT });
    return world;
  }

  private openHost(db: DatabaseSync): AgentHostRuntime {
    return new AgentHostRuntime({
      agentId: AGENT,
      accountId: ACCOUNT,
      db,
      eventLogId: logId(1),
      provider: {
        startTurn: ({ runId }) => void this.starts.set(runId, (this.starts.get(runId) ?? 0) + 1),
        interruptTurn: () => {},
        applyDecision: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
  }

  async submit(clientCommandId: string): Promise<void> {
    const view = this.views.get(this.clientOf.get(clientCommandId)!);
    await this.pod.submit({
      accountId: ACCOUNT,
      agentId: AGENT,
      clientCommandId,
      submittedEventLogId: view === undefined ? null : logId(view),
      command: this.commands.get(clientCommandId)!,
    });
  }

  cancel(clientCommandId: string): Promise<void> {
    assert.ok(this.pod.ledger.cancelMailboxCommand(ACCOUNT, AGENT, clientCommandId));
    return this.pod.dispatchReady(AGENT);
  }

  connect(): Promise<void> {
    const handle = connectTestAgent(this.pod.ledger, { agentId: AGENT, eventLogId: logId(this.log) });
    return this.pod.openSession(AGENT, { handle, credentialId: "" });
  }

  disconnect(): void {
    this.pod.closeSession(AGENT);
  }

  sync(client: string): void {
    this.views.set(client, this.log);
  }

  hostHandles(commandId: string): void {
    const request = this.pod.inFlight.get(commandId)!;
    request.reply = request.handle(this.host);
  }

  hostHandlesLate(m: { readonly cmd: string; readonly op: string }): void {
    const matches = (r: HostRequest) => r.commandId === m.cmd && r.op === m.op;
    const arrived = this.late.filter(matches);
    assert.ok(arrived.length > 0, `没有迟到的请求 ${JSON.stringify(m)}`);
    this.late = this.late.filter((r) => !matches(r));
    for (const request of arrived) request.handle(this.host);
  }

  gatewayReceives(commandId: string): void {
    this.pod.receiveReply(commandId);
  }

  backup(): void {
    this.backups.push(this.host.exportSnapshotDb());
  }

  async restore(index: number): Promise<void> {
    this.disconnect();
    await this.settle();
    this.late = [];
    this.hostDb.close();
    // 再导出一次，使同一份备份可以恢复多次。
    this.hostDb = this.openHost(this.backups[index]!).exportSnapshotDb();
    this.host = this.openHost(this.hostDb);
    this.log = this.logs += 1;
    this.host.bootstrapFromAsyncDisasterBackup(logId(this.log), 1_000);
    this.host.recoverAfterProcessLoss(1_000);
  }

  work(runId: string): void {
    assert.ok(this.host.stepEffectWorker(undefined, 1_000));
    this.report(runId, { kind: "turn_started" });
  }

  turnFinished(runId: string, outcome: "completed" | "interrupted"): void {
    // 停止已发给引擎，引擎才会报告“已中断”；它也可能恰好先完成。
    while (this.runStatus(runId) === "stopping" && this.host.stepEffectWorker(undefined, 1_000));
    this.report(runId, { kind: "turn_finished", outcome, textPreview: "" });
  }

  private report(
    runId: string,
    mutation: Parameters<AgentHostRuntime["reportFromProviderIfRunCurrent"]>[0]["mutation"],
  ): void {
    const { latest_attempt_id } = this.hostDb
      .prepare("SELECT latest_attempt_id FROM runs WHERE run_id = ?")
      .get(runId) as { latest_attempt_id: string };
    const { applied } = this.host.reportFromProviderIfRunCurrent({
      reportId: `report-${this.nextId++}`,
      conversationId: CONVERSATION,
      runId,
      runAttemptId: latest_attempt_id,
      mutation,
      nowMs: 1_000,
    });
    assert.ok(applied, `${mutation.kind} 没有生效`);
  }

  look(client: string): void {
    this.scopes.set(client, this.host.getConversationRecoveryScope(CONVERSATION));
  }

  confirm(client: string): void {
    const scope = this.scopes.get(client)!;
    this.scopes.delete(client);
    try {
      this.host.resumeConversationQueue({
        principalId: ACCOUNT,
        commandId: `confirm-${this.nextId++}`,
        conversationId: CONVERSATION,
        expectedRecovery: scope,
        requireExpectedRecovery: true,
        nowMs: 1_000,
      });
    } catch (err) {
      const isStale = err instanceof ProtocolInvariantError && err.code === "RESUME_SCOPE_CHANGED";
      // 换到不含这个会话的备份之后，确认的对象已不存在。
      if (!isStale && this.hasConversation()) throw err;
    }
  }

  /** 模型不再跟踪已有回执的迟到请求，理由是它们不改变任何状态；这里真的送达一次来证明。 */
  async settle(): Promise<void> {
    await this.runtime.runPromise(TestClock.adjust(0));
    const receipts = this.receipts();
    const settled = this.late.filter((r) => receipts[r.commandId] !== "none");
    this.late = this.late.filter((r) => receipts[r.commandId] === "none");
    for (const request of settled) request.handle(this.host);
  }

  private hasConversation(): boolean {
    return this.hostDb.prepare("SELECT 1 FROM conversations").get() !== undefined;
  }

  private receipts(): Record<string, string> {
    const rows = this.hostDb
      .prepare("SELECT command_id, receipt_status FROM command_receipts WHERE principal_id = ?")
      .all(ACCOUNT) as { command_id: string; receipt_status: string }[];
    const byId = new Map(rows.map((r) => [r.command_id, RECEIPTS[r.receipt_status]!]));
    return mapValues(this.commands, (_, id) => byId.get(id) ?? "none");
  }

  private runStatus(runId: string): string {
    const row = this.hostDb
      .prepare(
        `SELECT r.queue_state, a.status, a.incident_resolved_at_ms AS resolved
         FROM runs r LEFT JOIN run_attempts a ON a.attempt_id = r.latest_attempt_id
         WHERE r.run_id = ?`,
      )
      .get(runId) as { queue_state: string; status: string; resolved: number | null } | undefined;
    if (!row) return "none";
    if (row.queue_state === "queued") return "queued";
    if (row.queue_state === "needs_user_confirmation_in_queue") return "heldQueued";
    if (row.queue_state === "cancelled_in_queue") return "interrupted";
    if (row.status === "needs_user_confirmation") {
      return row.resolved === null ? "heldAttempt" : "dropped";
    }
    return ATTEMPTS[row.status] ?? row.status;
  }

  view() {
    const rows = this.gatewayDb.prepare("SELECT * FROM mailbox_commands").all() as Record<
      string,
      unknown
    >[];
    const byId = new Map(rows.map((r) => [String(r["client_command_id"]), r]));
    return {
      online: this.pod.sessions.size > 0,
      rows: mapValues(this.commands, (_, id) => {
        const row = byId.get(id);
        const status = String(row?.["status"] ?? "absent");
        const dispatched = String(row?.["dispatched_event_log_id"] ?? logId(0)).replace("log-", "");
        return `${status === "dispatched_unconfirmed" ? "unconfirmed" : status}@${dispatched}`;
      }),
      calls: describeCalls(this.pod.inFlight),
      log: Number(this.host.syncMeta.eventLogId.replace("log-", "")),
      hasConversation: this.hasConversation(),
      receipts: this.receipts(),
      runs: mapValues(this.runIds.map((id) => [id, id] as const), (id) => this.runStatus(id)),
      starts: mapValues(this.runIds.map((id) => [id, id] as const), (id) => this.starts.get(id) ?? 0),
    };
  }

  async close(): Promise<void> {
    await this.pod.crash();
    await this.runtime.dispose();
    for (const db of [this.gatewayDb, this.hostDb, ...this.backups]) db.close();
  }
}

test("灾备恢复：模型的操作序列在真实实现上逐步得到相同的状态", (t) =>
  replayModel<World, SpecState>(t, {
    spec: "recovery.qnt",
    boot: World.boot,
    viewOfSpec,
    actions: {
      Submit: { picks: ["c"], run: (w, { c }) => w.submit(c) },
      Cancel: { picks: ["c"], run: (w, { c }) => w.cancel(c) },
      Connect: { picks: [], run: (w) => w.connect() },
      Disconnect: { picks: [], run: (w) => w.disconnect() },
      Sync: { picks: ["client"], run: (w, { client }) => w.sync(client) },
      HostHandles: { picks: ["c"], run: (w, { c }) => w.hostHandles(c) },
      HostHandlesLate: { picks: ["m"], run: (w, { m }) => w.hostHandlesLate(m) },
      GatewayReceives: { picks: ["c"], run: (w, { c }) => w.gatewayReceives(c) },
      Backup: { picks: [], run: (w) => w.backup() },
      Restore: { picks: ["i"], run: (w, { i }) => w.restore(Number(i)) },
      Work: { picks: ["r"], run: (w, { r }) => w.work(r) },
      TurnFinished: { picks: ["r", "outcome"], run: (w, { r, outcome }) => w.turnFinished(r, outcome) },
      Look: { picks: ["client"], run: (w, { client }) => w.look(client) },
      Confirm: { picks: ["client"], run: (w, { client }) => w.confirm(client) },
    },
  }));
