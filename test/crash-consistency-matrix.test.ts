/**
 * SQLite 崩溃一致性矩阵测试（C.8）：
 * 在每个关键写事务点系统化注入崩溃并重新打开真实磁盘 WAL SQLite 数据库，校验：
 * - `PRAGMA integrity_check === "ok"` 与 `PRAGMA foreign_key_check` 为空；
 * - `min_fenced_authority_epoch` 跨重启严格单调不回退；
 * - 幂等回执（`command_receipts`）与信箱对账确保零丢单、零重复执行。
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";

import { StatelessAgentGateway } from "@starlink/agent-gateway/kernel";
import { ControlStore } from "../apps/agent-gateway/controlStore.ts";
import { AgentHostRuntime } from "@starlink/agent-host-runtime";
import { registerTestAgent } from "@starlink/gateway-testkit";

const ACCOUNT = "acc-crash";
const AGENT = "ag-crash";

function assertSqliteHealthy(db: DatabaseSync, label: string): void {
  const integrity = db.prepare("PRAGMA integrity_check").all() as { integrity_check: string }[];
  assert.deepEqual(
    integrity.map((r) => r.integrity_check),
    ["ok"],
    `${label}: SQLite integrity_check 必须为 ok`,
  );
  const fk = db.prepare("PRAGMA foreign_key_check").all();
  assert.equal(fk.length, 0, `${label}: SQLite foreign_key_check 发现外键破损: ${JSON.stringify(fk)}`);
}

const makeRecordingProvider = (started: string[]) => ({
  startTurn: ({ runId }: { runId: string }) => void started.push(runId),
  interruptTurn: () => {},
  abortStartingTurn: () => ({ outcome: "terminated" as const }),
  applyDecision: () => {},
  inspectTurnAfterCrash: () => ({ status: "unknown" as const }),
});

const readMinFencedEpoch = (db: DatabaseSync): number =>
  Number(
    (
      db.prepare("SELECT min_fenced_authority_epoch FROM sync_state WHERE singleton_id = 1").get() as {
        min_fenced_authority_epoch: number;
      }
    ).min_fenced_authority_epoch,
  );

test("崩溃点 1（提交前回滚）：ControlStore.writeTx 事务内异常自动回滚，零半成品写入且库完整", () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-crash-m1-"));
  const dbPath = path.join(dir, "gw.sqlite");
  try {
    const db1 = new DatabaseSync(dbPath);
    db1.exec("PRAGMA journal_mode = WAL;");
    const gw1 = new StatelessAgentGateway(db1, { now: () => 1_000 });
    registerTestAgent(gw1, { agentId: AGENT, accountId: ACCOUNT });
    const store = new ControlStore(db1);

    assert.throws(() => {
      store.writeTx(() => {
        db1
          .prepare(
            `INSERT INTO mailbox_commands
             (agent_id, mailbox_seq, account_id, conversation_id, client_command_id, command_kind, target_run_id, payload_sha256, command_json, status, created_at_ms, command_expires_at_ms, tombstone_expires_at_ms)
             VALUES (?, 1, ?, 'cv-1', 'cmd-aborted', 'turn.submit', 'r-1', 'sha', '{}', 'pending', 1000, 999999, 999999)`,
          )
          .run(AGENT, ACCOUNT);
        throw new Error("SIMULATED_PRE_COMMIT_CRASH");
      });
    }, /SIMULATED_PRE_COMMIT_CRASH/);
    db1.close();

    // 重启重新打开磁盘 WAL 库
    const db2 = new DatabaseSync(dbPath);
    assertSqliteHealthy(db2, "pre-commit rollback");
    const count = (
      db2.prepare("SELECT COUNT(*) AS n FROM mailbox_commands").get() as { n: number }
    ).n;
    assert.equal(Number(count), 0, "提交前崩溃不得残留任何半成品行");
    db2.close();
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("崩溃点 2（提交后发布前）：crashAfterCommitBeforePublish 重启后补发完整批次且幂等回执防重复执行", () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-crash-m2-"));
  const dbPath = path.join(dir, "host.sqlite");
  const started: string[] = [];
  try {
    // 第一次运行：在提交本地 SQLite 后、发出 SOUTH_COMMITTED_BATCH 前注入崩溃
    const db1 = new DatabaseSync(dbPath);
    db1.exec("PRAGMA journal_mode = WAL;");
    const host1 = new AgentHostRuntime({
      agentId: AGENT,
      accountId: ACCOUNT,
      db: db1,
      provider: makeRecordingProvider(started),
    });
    host1.createConversation({
      principalId: ACCOUNT,
      commandId: "c-create",
      conversationId: "cv-1",
      title: "t",
      nowMs: 1_000,
    });
    host1.crashAfterCommitBeforePublish = true;
    assert.throws(() => {
      host1.submitTurn({
        principalId: ACCOUNT,
        commandId: "c-turn-1",
        conversationId: "cv-1",
        runId: "r-1",
        userItemId: "u-1",
        assistantItemId: "a-1",
        promptText: "hello",
        nowMs: 1_000,
      });
    }, /CRASH_AFTER_COMMIT_BEFORE_PUBLISH|Simulated crash/i);
    db1.close();

    // 重启打开同一磁盘库：校验完整性、未发布水位与幂等回执
    const db2 = new DatabaseSync(dbPath);
    assertSqliteHealthy(db2, "crashAfterCommitBeforePublish");
    const host2 = new AgentHostRuntime({
      agentId: AGENT,
      accountId: ACCOUNT,
      db: db2,
      provider: makeRecordingProvider(started),
    });
    assert.equal(host2.hasCommandReceipt(ACCOUNT, "c-turn-1"), true);
    assert.ok(host2.syncMeta.lastPts > host2.syncMeta.publishedPts, "应保留未发布批次待补发");

    // 网关重投同一 clientCommandId 时幂等命中回执，不创建第二条 run
    const replay = host2.submitTurn({
      principalId: ACCOUNT,
      commandId: "c-turn-1",
      conversationId: "cv-1",
      runId: "r-1",
      userItemId: "u-1",
      assistantItemId: "a-1",
      promptText: "hello",
      nowMs: 2_000,
    });
    assert.equal(replay.runId, "r-1");
    const runCount = Number(
      (db2.prepare("SELECT COUNT(*) AS n FROM runs").get() as { n: number }).n,
    );
    assert.equal(runCount, 1, "幂等重投不得创建第二条 run");

    let publishedBatches = 0;
    host2.setListeners({
      onCommittedBatch: () => {
        publishedBatches += 1;
      },
    });
    host2.flushPendingPublications(2_000);
    assert.ok(publishedBatches >= 1, "重启后应补发未发布批次");

    // 推进 Effect worker：只启动一次 r-1
    host2.stepEffectWorker(undefined, 2_000);
    host2.stepEffectWorker(undefined, 2_001);
    assert.deepEqual(started, ["r-1"]);
    assertSqliteHealthy(db2, "after post-crash flush");
    db2.close();
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("崩溃点 3 & 4（恢复标记后崩溃 + 分块恢复中段崩溃）：连续重启后收敛到 unknown 且绝不重复执行", () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-crash-m34-"));
  const dbPath = path.join(dir, "host.sqlite");
  const started: string[] = [];
  try {
    // 启动 3 个跨会话正在执行的任务，然后突然崩溃
    const db1 = new DatabaseSync(dbPath);
    db1.exec("PRAGMA journal_mode = WAL;");
    const host1 = new AgentHostRuntime({
      agentId: AGENT,
      accountId: ACCOUNT,
      db: db1,
      provider: makeRecordingProvider(started),
    });
    for (const i of [1, 2, 3]) {
      host1.createConversation({
        principalId: ACCOUNT,
        commandId: `c-cv-${i}`,
        conversationId: `cv-${i}`,
        title: `t-${i}`,
        nowMs: 1_000,
      });
      host1.submitTurn({
        principalId: ACCOUNT,
        commandId: `c-run-${i}`,
        conversationId: `cv-${i}`,
        runId: `r-${i}`,
        userItemId: `u-${i}`,
        assistantItemId: `a-${i}`,
        promptText: `job-${i}`,
        nowMs: 1_000,
      });
      host1.stepEffectWorker(undefined, 1_000 + i);
    }
    assert.deepEqual(started, ["r-1", "r-2", "r-3"]);
    db1.close();

    // 第二次启动：在恢复标记 reconciling_marked 后注入崩溃
    const db2 = new DatabaseSync(dbPath);
    const host2 = new AgentHostRuntime({
      agentId: AGENT,
      accountId: ACCOUNT,
      db: db2,
      provider: makeRecordingProvider(started),
    });
    host2.crashDuringRecoveryAfterReconcilingMark = true;
    assert.throws(() => host2.recoverAfterProcessLoss(2_000));
    assertSqliteHealthy(db2, "crashDuringRecoveryAfterReconcilingMark");
    db2.close();

    // 第三次启动：在分块恢复第 1 块后暂停并模拟再次崩溃
    const db3 = new DatabaseSync(dbPath);
    const host3 = new AgentHostRuntime({
      agentId: AGENT,
      accountId: ACCOUNT,
      db: db3,
      provider: makeRecordingProvider(started),
    });
    host3.pauseAfterRecoveryChunkCountForTest = 1;
    host3.recoverAfterProcessLoss(3_000);
    assertSqliteHealthy(db3, "mid-chunk recovery crash");
    db3.close();

    // 第四次启动：完整跑完剩余恢复，所有 3 个任务收敛到 unknown 且绝无任何重跑
    const db4 = new DatabaseSync(dbPath);
    const host4 = new AgentHostRuntime({
      agentId: AGENT,
      accountId: ACCOUNT,
      db: db4,
      provider: makeRecordingProvider(started),
    });
    host4.recoverAfterProcessLoss(4_000);
    for (const i of [1, 2, 3]) {
      assert.equal(host4.getRunStatus(`r-${i}`), "unknown", `r-${i} 崩溃后结果不明必须落为 unknown`);
    }
    assert.deepEqual(started, ["r-1", "r-2", "r-3"], "崩溃恢复绝不得自动重跑任务");
    assertSqliteHealthy(db4, "final recovery converged");
    db4.close();
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("崩溃点 5（跨重启权威代次栅栏）：min_fenced_authority_epoch 持久化单调递增，旧代次重启后仍被拒绝", () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-crash-m5-"));
  const dbPath = path.join(dir, "host.sqlite");
  try {
    const db1 = new DatabaseSync(dbPath);
    db1.exec("PRAGMA journal_mode = WAL;");
    const host1 = new AgentHostRuntime({
      agentId: AGENT,
      accountId: ACCOUNT,
      db: db1,
      provider: makeRecordingProvider([]),
    });
    host1.adoptAuthorityEpoch(5);
    assert.equal(readMinFencedEpoch(db1), 5);
    db1.close();

    // 重启后，代次 4 仍被严格拦截，代次 5/6 正常通过
    const db2 = new DatabaseSync(dbPath);
    assertSqliteHealthy(db2, "authority epoch restart");
    const host2 = new AgentHostRuntime({
      agentId: AGENT,
      accountId: ACCOUNT,
      db: db2,
      provider: makeRecordingProvider([]),
    });
    assert.equal(readMinFencedEpoch(db2), 5);
    assert.throws(() => host2.adoptAuthorityEpoch(4), { code: "AUTHORITY_LEASE_FENCED" });
    host2.adoptAuthorityEpoch(6);
    assert.equal(readMinFencedEpoch(db2), 6);
    db2.close();
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("崩溃点 6（网关在 claimed 状态下重启）：租约到期后自动转入对账与幂等结单，绝不重复派发", () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-crash-m6-"));
  const gwDbPath = path.join(dir, "gw.sqlite");
  try {
    let nowMs = 10_000;
    const db1 = new DatabaseSync(gwDbPath);
    db1.exec("PRAGMA journal_mode = WAL;");
    const gw1 = new StatelessAgentGateway(db1, { now: () => nowMs });
    registerTestAgent(gw1, { agentId: AGENT, accountId: ACCOUNT });
    const h1 = gw1.connectAgent({
      accountId: ACCOUNT,
      agentId: AGENT,
      connectionGeneration: 1,
      eventLogId: "elog-1",
      headPts: 0,
      hasPendingApprovals: false,
    });
    gw1.enqueueMailboxCommand({
      accountId: ACCOUNT,
      agentId: AGENT,
      clientCommandId: "cmd-claim-crash",
      submittedEventLogId: "elog-1",
      command: { kind: "conversation.create", conversationId: "cv-1", title: "t", nowMs },
    });
    const batch1 = gw1.claimMailboxBatch(h1, 5_000);
    assert.equal(batch1.entries.length, 1);
    // 网关在 claimed 尚未收到宿主机应答前突然崩溃
    db1.close();

    // 网关重启且租约已过期（nowMs = 20_000）
    nowMs = 20_000;
    const db2 = new DatabaseSync(gwDbPath);
    assertSqliteHealthy(db2, "gateway restart during claimed");
    const gw2 = new StatelessAgentGateway(db2, { now: () => nowMs });
    const genRow = db2
      .prepare("SELECT connection_generation FROM agent_registry WHERE agent_id = ?")
      .get(AGENT) as { connection_generation: number };
    const nextGen = Number(genRow.connection_generation) + 1;
    db2
      .prepare("UPDATE agent_registry SET connection_generation = ? WHERE agent_id = ?")
      .run(nextGen, AGENT);
    const h2 = gw2.connectAgent({
      accountId: ACCOUNT,
      agentId: AGENT,
      connectionGeneration: nextGen,
      eventLogId: "elog-1",
      headPts: 0,
      hasPendingApprovals: false,
    });
    // 租约过期后的行重新被新连接接管对账，并且旧 claim 无法再结算它
    const batch2 = gw2.claimMailboxBatch(h2, 5_000);
    assert.equal(batch2.entries.length, 1);
    assert.equal(batch2.entries[0]!.clientCommandId, "cmd-claim-crash");

    // 旧代次迟到结算被严格拒绝（防双写）
    assert.throws(
      () =>
        gw2.settleMailboxByClaim({
          agentId: AGENT,
          mailboxSeq: batch1.entries[0]!.mailboxSeq,
          expectedClaim: {
            claimId: batch1.claim.claimId,
            connectionGeneration: batch1.claim.connectionGeneration,
            authorityEpoch: batch1.claim.authorityEpoch,
          },
          transition: { kind: "outcome", outcome: { outcome: "committed" } },
          nowMs,
          strictClaimMatch: true,
        }),
      { code: "STALE_MAILBOX_CLAIM" },
    );

    // 新连接正常结单，正文清除
    const freshSettle = gw2.settleMailboxByClaim({
      agentId: AGENT,
      mailboxSeq: batch2.entries[0]!.mailboxSeq,
      expectedClaim: {
        claimId: batch2.claim.claimId,
        connectionGeneration: batch2.claim.connectionGeneration,
        authorityEpoch: batch2.claim.authorityEpoch,
      },
      transition: { kind: "outcome", outcome: { outcome: "committed" } },
      nowMs,
      strictClaimMatch: true,
    });
    assert.equal(freshSettle.applied, true);
    assertSqliteHealthy(db2, "gateway settled after restart");
    db2.close();
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
