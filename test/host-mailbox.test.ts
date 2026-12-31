/**
 * 宿主机对信箱指令的处理：拒绝必须是终局，停止要认准时间线，无人接力的预约到期自行放弃。
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";

import { startLiveGatewayServer } from "@starlink/agent-gateway";
import { makeJwtClientAuthenticator } from "@starlink/agent-gateway/clientAuth";
import { AgentHostRuntime } from "@starlink/agent-host-runtime";
import { PROTOCOL_LIMITS, type MailboxCommand } from "@starlink/gateway-contracts";
import { createTestIdentityProvider, startEnrolledHost } from "@starlink/gateway-testkit";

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

test("T175：无人接力的预约到期后，运行中的宿主机自行放弃，并启动后面排队的任务", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-handoff-"));
  const dbPath = path.join(dir, "host.sqlite");
  const started: { readonly runId: string; readonly atMs: number }[] = [];
  const provider = {
    startTurn: ({ runId }: { runId: string }) => void started.push({ runId, atMs: Date.now() }),
    interruptTurn: () => {},
    applyDecision: () => {},
    abortStartingTurn: () => ({ outcome: "terminated" as const }),
    inspectTurnAfterCrash: () => ({ status: "unknown" as const }),
  };
  const db = new DatabaseSync(dbPath);
  const before = new AgentHostRuntime({
    agentId: "ag-1",
    accountId: ACCOUNT,
    db,
    provider,
    defaultProviderInstanceId: "inst_acp_local",
  });
  // 再过 1 秒就满 30 分钟，留给宿主机启动。启动更慢时下面的断言仍然成立。
  const expiresAtMs = Date.now() + 1_000;
  const nowMs = expiresAtMs - PROTOCOL_LIMITS.HANDOFF_RESERVATION_TTL_MS;
  const by = (commandId: string) => ({ principalId: ACCOUNT, commandId, conversationId: "cv", nowMs });
  before.createConversation({ ...by("create"), title: "cv" });
  for (const runId of ["r1", "r2"]) {
    before.submitTurn({ ...by(runId), runId, userItemId: `u-${runId}`, assistantItemId: `a-${runId}`, promptText: "hi" });
  }
  const { runAttemptId } = before.stepEffectWorker(undefined, nowMs)!;
  before.reportFromProviderIfRunCurrent({
    reportId: "quota",
    conversationId: "cv",
    runId: "r1",
    runAttemptId,
    mutation: { kind: "turn_finished", outcome: "failed", failureReason: "usage_limit", textPreview: "" },
    nowMs,
  });
  db.close();

  const gateway = await startLiveGatewayServer({
    clientAuthenticator: makeJwtClientAuthenticator(await createTestIdentityProvider()),
  });
  const host = await startEnrolledHost(gateway, {
    agentId: "ag-1",
    accountId: ACCOUNT,
    dbPath,
    workspaceDir: dir,
    customProvider: provider,
  });
  try {
    const deadline = Date.now() + 5_000;
    while (started.length < 2 && Date.now() < deadline) await sleep(20);
    assert.deepEqual(started.map(({ runId }) => runId), ["r1", "r2"]);
    assert.ok(started[1]!.atMs >= expiresAtMs, "预约到期之前不得启动后面的任务");
  } finally {
    await host.close();
    await gateway.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
