/**
 * 宿主机对信箱指令的处理：拒绝必须是终局，停止要认准时间线，配额失败不阻塞队列，以及 411→412 迁移。
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";

import { AgentHostRuntime } from "@starlink/agent-host-runtime";
import { type MailboxCommand } from "@starlink/gateway-contracts";

const ACCOUNT = "acc-1";

const makeHost = () => {
  const started: string[] = [];
  const host = new AgentHostRuntime({
    agentId: "ag-1",
    accountId: ACCOUNT,
    eventLogId: "log-1",
    provider: {
      startTurn: ({ runId }) => void started.push(runId),
      interruptTurn: () => {},
      applyDecision: () => {},
      abortStartingTurn: () => ({ outcome: "terminated" }),
      inspectTurnAfterCrash: () => ({ status: "unknown" }),
    },
  });
  const consume = (clientCommandId: string, command: MailboxCommand) =>
    host.consumeMailboxCommand({
      clientCommandId,
      submittedEventLogId: "log-1",
      dispatchedEventLogId: "log-1",
      expectedHostEventLogId: "log-1",
      commandCreatedAtMs: 1_000,
      claimNowMs: 1_000,
      command,
    });
  return { host, started, consume };
};

const create: MailboxCommand = {
  kind: "conversation.create",
  conversationId: "cv",
  title: "cv",
  nowMs: 1_000,
};
const submit: MailboxCommand = {
  kind: "turn.submit",
  conversationId: "cv",
  runId: "r",
  userItemId: "u",
  assistantItemId: "a",
  promptText: "hi",
  nowMs: 1_000,
};
const stop: MailboxCommand = {
  kind: "turn.interrupt",
  conversationId: "cv",
  runId: "r",
  expectedRunAttemptId: null,
  nowMs: 1_000,
};

test("因会话不存在而拒绝的任务，会话随后建立后，迟到的同一请求也不会执行", () => {
  const { host, started, consume } = makeHost();
  assert.equal(consume("submit", submit).outcome, "rejected_orphan");
  // 应答丢失后重发，得到同样的答复。
  assert.equal(consume("submit", submit).outcome, "rejected_orphan");
  assert.equal(consume("create", create).outcome, "committed");
  assert.throws(() => consume("submit", submit), { code: "COMMAND_COMMIT_ELIGIBILITY_CLOSED" });
  assert.equal(host.stepEffectWorker(undefined, 1_000), null);
  assert.deepEqual(started, []);
});

test("停止一个从未到达的任务：留下提示和回执，不会反复重发", () => {
  const { host, consume } = makeHost();
  consume("create", create);
  assert.deepEqual(consume("stop", stop), {
    outcome: "recorded_in_timeline",
    rejectCode: "RUN_NOT_FOUND",
  });
  assert.ok(host.hasCommandReceipt(ACCOUNT, "stop"));
  assert.equal(consume("stop", stop).outcome, "committed");
  const [item] = host.getTimelineRange({ conversationId: "cv", fromSeq: 1, toSeq: 10 }).items;
  assert.equal(item?.payload.kind, "command_rejected_notice");
});

test("T169：灾备恢复后，从未同步过的客户端也能停掉自己刚提交的任务；没有依据的停止照旧拒绝", () => {
  const { host } = makeHost();
  host.createConversation({ principalId: ACCOUNT, commandId: "c", conversationId: "cv", title: "cv", nowMs: 0 });
  host.bootstrapFromAsyncDisasterBackup("log-2", 0);
  const consume = (clientCommandId: string, command: MailboxCommand, targetEventLogId: string | null) =>
    host.consumeMailboxCommand({
      clientCommandId,
      submittedEventLogId: null,
      dispatchedEventLogId: "log-2",
      targetEventLogId,
      claimNowMs: 1_000,
      command,
    });
  assert.deepEqual(consume("submit", submit, null), { outcome: "committed", status: "queued" });
  assert.deepEqual(consume("blind", stop, null), {
    outcome: "recorded_in_timeline",
    rejectCode: "INTERRUPT_VIEW_EPOCH_REQUIRED",
  });
  assert.deepEqual(consume("stop", stop, "log-2"), { outcome: "committed" });
  assert.equal(host.stepEffectWorker(undefined, 1_000), null);
});

test("T175：配额耗尽（usage_limit）直接失败并立即启动后面排队的任务", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-usage-limit-"));
  const dbPath = path.join(dir, "host.sqlite");
  const started: string[] = [];
  const provider = {
    startTurn: ({ runId }: { runId: string }) => void started.push(runId),
    interruptTurn: () => {},
    applyDecision: () => {},
    abortStartingTurn: () => ({ outcome: "terminated" as const }),
    inspectTurnAfterCrash: () => ({ status: "unknown" as const }),
  };
  const db = new DatabaseSync(dbPath);
  const host = new AgentHostRuntime({
    agentId: "ag-1",
    accountId: ACCOUNT,
    db,
    provider,
    defaultProviderInstanceId: "inst_acp_local",
  });
  const nowMs = Date.now();
  const by = (commandId: string) => ({ principalId: ACCOUNT, commandId, conversationId: "cv", nowMs });
  try {
    host.createConversation({ ...by("create"), title: "cv" });
    for (const runId of ["r1", "r2"]) {
      host.submitTurn({ ...by(runId), runId, userItemId: `u-${runId}`, assistantItemId: `a-${runId}`, promptText: "hi" });
    }
    const first = host.stepEffectWorker(undefined, nowMs)!;
    assert.deepEqual(started, ["r1"]);
    host.reportFromProviderIfRunCurrent({
      reportId: "quota",
      conversationId: "cv",
      runId: "r1",
      runAttemptId: first.runAttemptId,
      mutation: { kind: "turn_finished", outcome: "failed", failureReason: "usage_limit", textPreview: "" },
      nowMs: nowMs + 10,
    });
    assert.equal(host.getRunStatus("r1"), "failed");
    assert.equal(host.isConversationQueueHeld("cv"), false);
    const second = host.stepEffectWorker(undefined, nowMs + 20);
    assert.ok(second, "r1 失败后应立即提升并派发 r2");
    assert.deepEqual(started, ["r1", "r2"]);
  } finally {
    db.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("Host SQLite 411 -> 412 迁移：移除 handoff 列并将遗留 awaiting_handoff 落回 delegated/failed", () => {
  const db = new DatabaseSync(":memory:");
  try {
    // 构造旧版 411 表结构与一条 awaiting_handoff 记录
    db.exec(`
      CREATE TABLE sync_state (
        singleton_id               INTEGER PRIMARY KEY CHECK (singleton_id = 1),
        event_log_id               TEXT NOT NULL,
        log_rotation_count         INTEGER NOT NULL DEFAULT 0,
        min_fenced_authority_epoch INTEGER NOT NULL DEFAULT 0,
        disaster_recovery_hold     INTEGER NOT NULL DEFAULT 0,
        receipt_history_floor_ms   INTEGER NOT NULL DEFAULT 0,
        last_pts                   INTEGER NOT NULL,
        min_retained_pts           INTEGER NOT NULL,
        published_pts              INTEGER NOT NULL
      );
      CREATE TABLE host_identity (
        singleton_id           INTEGER PRIMARY KEY CHECK (singleton_id = 1),
        agent_id               TEXT NOT NULL,
        account_id             TEXT NOT NULL,
        needs_disaster_recovery INTEGER NOT NULL DEFAULT 0,
        host_mode              TEXT NOT NULL DEFAULT 'local_hosted'
      );
      CREATE TABLE provider_instances (
        provider_instance_id TEXT PRIMARY KEY,
        provider_kind        TEXT NOT NULL,
        capabilities_json    TEXT NOT NULL
      );
      CREATE TABLE runs (
        run_id                       TEXT PRIMARY KEY,
        conversation_id              TEXT NOT NULL,
        ordinal                      INTEGER NOT NULL,
        queue_state                  TEXT NOT NULL,
        latest_attempt_id            TEXT,
        handoff_generation           INTEGER NOT NULL DEFAULT 0,
        handoff_reserved_attempt_id  TEXT,
        handoff_expires_at_ms        INTEGER,
        crash_recovery_count         INTEGER NOT NULL DEFAULT 0,
        held_incident_resolved_at_ms INTEGER,
        prompt_text                  TEXT NOT NULL,
        assistant_item_id            TEXT NOT NULL,
        created_at_ms                INTEGER NOT NULL,
        UNIQUE (conversation_id, ordinal)
      );
      CREATE TABLE run_attempts (
        attempt_id                   TEXT PRIMARY KEY,
        run_id                       TEXT NOT NULL,
        attempt_no                   INTEGER NOT NULL,
        provider_instance_id         TEXT NOT NULL,
        provider_kind                TEXT NOT NULL,
        native_thread_ref            TEXT NOT NULL,
        execution_key                TEXT NOT NULL UNIQUE,
        status                       TEXT NOT NULL,
        failure_reason               TEXT,
        side_effect_may_have_started INTEGER NOT NULL DEFAULT 0,
        provider_turn_started        INTEGER NOT NULL DEFAULT 0,
        stop_requested_at_ms         INTEGER,
        pending_interrupt            INTEGER NOT NULL DEFAULT 0,
        pending_interrupt_at_ms      INTEGER,
        reconciling_marked           INTEGER NOT NULL DEFAULT 0,
        reconciliation_attempt_count INTEGER NOT NULL DEFAULT 0,
        incident_resolved_at_ms      INTEGER,
        created_at_ms                INTEGER NOT NULL,
        settled_at_ms                INTEGER
      );
      INSERT INTO sync_state (singleton_id, event_log_id, last_pts, min_retained_pts, published_pts)
      VALUES (1, 'elog-old', 1, 1, 1);
      INSERT INTO runs (
        run_id, conversation_id, ordinal, queue_state, latest_attempt_id,
        handoff_generation, handoff_reserved_attempt_id, handoff_expires_at_ms,
        prompt_text, assistant_item_id, created_at_ms
      ) VALUES (
        'r-legacy', 'cv-1', 1, 'awaiting_handoff', 'r-legacy:att1',
        2, 'r-legacy:att1', 999999,
        'hello', 'a-legacy', 1000
      );
      INSERT INTO run_attempts (
        attempt_id, run_id, attempt_no, provider_instance_id, provider_kind,
        native_thread_ref, execution_key, status, failure_reason, created_at_ms, settled_at_ms
      ) VALUES (
        'r-legacy:att1', 'r-legacy', 1, 'inst_acp_default', 'acp_native',
        'ref-1', 'exec-1', 'failed', 'usage_limit', 1000, 1001
      );
      PRAGMA user_version = 411;
    `);
    const host = new AgentHostRuntime({
      agentId: "ag-1",
      accountId: ACCOUNT,
      db,
      provider: {
        startTurn: () => {},
        interruptTurn: () => {},
        applyDecision: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    const ver = (db.prepare("PRAGMA user_version").get() as { user_version: number }).user_version;
    assert.equal(Number(ver), 412);
    const cols = (
      db.prepare("SELECT name FROM pragma_table_info('runs')").all() as { name: string }[]
    ).map((c) => c.name);
    assert.equal(cols.includes("handoff_generation"), false);
    assert.equal(cols.includes("handoff_reserved_attempt_id"), false);
    assert.equal(cols.includes("handoff_expires_at_ms"), false);
    assert.equal(host.getRunStatus("r-legacy"), "failed");
  } finally {
    db.close();
  }
});
