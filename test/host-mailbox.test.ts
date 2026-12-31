/**
 * 宿主机对信箱指令的拒绝必须是终局：有回执、不重发，迟到的同一请求也不能再执行。
 */
import assert from "node:assert/strict";
import { test } from "node:test";

import { AgentHostRuntime } from "@starlink/agent-host-runtime";
import type { MailboxCommand } from "@starlink/gateway-contracts";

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
