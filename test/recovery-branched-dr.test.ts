/**
 * 分支双灾备（Branched Multi-DR）回归测试：
 *
 * 在 `specs/recovery.qnt` 的任意规模 Lean 证明过程中发现的真实协议边界缺陷：
 * 1. 时间线 log-1（无会话）上备份 b0；随后派发 stop1 被宿主机封口为 `expired_closed`（网关未收到应答即断线），备份 b1。
 * 2. 从更早的 b0 恢复到 log-2，先创建会话，再重派 stop1 —— stop1 在时间线 log-2 上**真实提交执行**（网关断线未结算）。
 * 3. 从 b1 恢复到 log-3（含 log-1 留下的 `expired_closed` 回执），创建会话后再次重派 stop1，网关随后发起对账（reconcile）。
 *
 * 只有 `committed` 回执在跨灾备时间线上单调有效；旧时间线留下的 `expired_closed` 无法证明该指令在兄弟时间线上没有执行过。
 * 因此当 `dispatchedEventLogId !== currentLogId` 时，`reconcileOrCloseCommandEligibility` 必须将旧的 `expired_closed` 降级为
 * `indeterminate_closed`，绝不能向网关谎报 `expired_closed`（否则违反 `settledOutcomeIsTrue`）。
 */
import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";

import { AgentHostRuntime } from "@starlink/agent-host-runtime";

const ACCOUNT = "acc-branched-dr";
const AGENT = "agent-branched-dr";
const CONVERSATION = "conv-1";

function openHost(db: DatabaseSync): AgentHostRuntime {
  return new AgentHostRuntime({
    agentId: AGENT,
    accountId: ACCOUNT,
    db,
    eventLogId: "log-1",
    provider: {
      startTurn: () => {},
      interruptTurn: () => {},
      applyDecision: () => {},
      abortStartingTurn: () => ({ outcome: "terminated" }),
      inspectTurnAfterCrash: () => ({ status: "unknown" }),
    },
  });
}

test("分支双灾备：旧时间线的 expired_closed 回执在跨时间线对账时必须降级为 indeterminate_closed", () => {
  const db1 = new DatabaseSync(":memory:");
  let db2: DatabaseSync | null = null;
  let db3: DatabaseSync | null = null;
  let backup0: DatabaseSync | null = null;
  let backup1: DatabaseSync | null = null;

  try {
    // 1. 时间线 log-1：无会话，先取备份 b0
    const host1 = openHost(db1);
    backup0 = host1.exportSnapshotDb();

    // 在 log-1 上首次派发 stop1；因为会话不存在且 dispatchedEventLogId === log-1，宿主机记下 expired_closed
    const stopCommand = {
      kind: "turn.interrupt" as const,
      conversationId: CONVERSATION,
      runId: "run-1",
      expectedRunAttemptId: null,
      nowMs: 1_000,
    };
    const r1 = host1.consumeMailboxCommand({
      clientCommandId: "stop-1",
      submittedEventLogId: null,
      dispatchedEventLogId: "log-1",
      expectedHostEventLogId: "log-1",
      command: stopCommand,
    });
    assert.equal(r1.outcome, "rejected_orphan");

    // 取备份 b1：此时 b1 携带了 log-1 上留下的 expired_closed 回执
    backup1 = host1.exportSnapshotDb();

    // 2. 兄弟时间线 log-2：从更早的 b0 恢复，创建会话，再投递 stop-1 -> stop-1 真实提交执行！
    db2 = openHost(backup0).exportSnapshotDb();
    const host2 = openHost(db2);
    host2.bootstrapFromAsyncDisasterBackup("log-2", 2_000);
    host2.recoverAfterProcessLoss(2_000);
    host2.createConversation({
      principalId: ACCOUNT,
      commandId: "create-1",
      conversationId: CONVERSATION,
      title: "t1",
      nowMs: 2_100,
    });
    const r2 = host2.consumeMailboxCommand({
      clientCommandId: "stop-1",
      submittedEventLogId: null,
      dispatchedEventLogId: "log-1",
      expectedHostEventLogId: "log-2",
      command: stopCommand,
    });
    assert.equal(r2.outcome, "recorded_in_timeline", "stop-1 在兄弟时间线 log-2 上已经真实提交执行");
    const log2Receipt = db2
      .prepare("SELECT receipt_status FROM command_receipts WHERE principal_id = ? AND command_id = ?")
      .get(ACCOUNT, "stop-1") as { receipt_status: string } | undefined;
    assert.equal(log2Receipt?.receipt_status, "committed");

    // 3. 第三条时间线 log-3：从携带旧 expired_closed 回执的 b1 恢复并创建会话
    db3 = openHost(backup1).exportSnapshotDb();
    const host3 = openHost(db3);
    host3.bootstrapFromAsyncDisasterBackup("log-3", 3_000);
    host3.recoverAfterProcessLoss(3_000);
    host3.createConversation({
      principalId: ACCOUNT,
      commandId: "create-2",
      conversationId: CONVERSATION,
      title: "t2",
      nowMs: 3_100,
    });

    // 网关针对 stop-1 发起对账（dispatchedEventLogId 仍是 log-1，与当前 log-3 不同）
    const reconciled = host3.reconcileOrCloseCommandEligibility({
      principalId: ACCOUNT,
      commandId: "stop-1",
      submittedEventLogId: null,
      dispatchedEventLogId: "log-1",
      payloadSha256: "",
      nowMs: 3_200,
    });
    assert.equal(
      reconciled.status,
      "indeterminate_closed",
      "跨时间线对账不得沿用旧时间线的 expired_closed，必须降级为 indeterminate_closed",
    );

    // 同一时间线内的 expired_closed 对账仍应保留 expired_closed（不误降级）
    const sameTimelineReconcile = host1.reconcileOrCloseCommandEligibility({
      principalId: ACCOUNT,
      commandId: "stop-1",
      submittedEventLogId: null,
      dispatchedEventLogId: "log-1",
      payloadSha256: "",
      nowMs: 1_500,
    });
    assert.equal(sameTimelineReconcile.status, "expired_closed");
  } finally {
    db1.close();
    db2?.close();
    db3?.close();
    backup0?.close();
    backup1?.close();
  }
});
