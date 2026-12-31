/** 客户端发件箱与网关使用同一套定序规则（规范 §7.4）。 */
import assert from "node:assert/strict";
import { test } from "node:test";

import { ClientDatabaseRegistry, GatewayClientRuntime } from "@starlink/gateway-client-runtime";
import { ProtocolInvariantError, type MailboxCommand } from "@starlink/gateway-contracts";

const submitTurn = (conversationId: string, runId: string): MailboxCommand => ({
  kind: "turn.submit",
  conversationId,
  runId,
  userItemId: `u-${runId}`,
  assistantItemId: `a-${runId}`,
  promptText: runId,
  nowMs: 1,
});
const stop = (conversationId: string, runId: string): MailboxCommand => ({
  kind: "turn.interrupt",
  conversationId,
  runId,
  expectedRunAttemptId: null,
  nowMs: 1,
});

function setup() {
  const kernel = new GatewayClientRuntime({
    env: "test",
    accountId: "acc-1",
    deviceId: "dev-1",
    registry: new ClientDatabaseRegistry(),
    monotonicClock: () => 1_000,
  });
  const sent: string[] = [];
  const failing = new Set<string>();
  return {
    failing,
    sent,
    enqueue: (clientCommandId: string, command: MailboxCommand, enqueuedMonotonicMs = 500) =>
      kernel.enqueueOfflineCommand({ agentId: "ag-1", clientCommandId, command, enqueuedMonotonicMs }),
    flush: () =>
      kernel.flushPendingCommands({
        authoritativeNowMs: () => undefined,
        submit: async ({ clientCommandId }) => {
          if (failing.has(clientCommandId)) {
            throw new ProtocolInvariantError("TEMPORARY", "try later", true);
          }
          sent.push(clientCommandId);
        },
      }),
  };
}

test("提交未送达时，只有它的停止和同会话后续任务留下，其他指令照常发送", async () => {
  const s = setup();
  s.enqueue("a1", submitTurn("cv-a", "r1"));
  s.enqueue("a1-stop", stop("cv-a", "r1"));
  s.enqueue("a2", submitTurn("cv-a", "r2"));
  s.enqueue("a2-stop", stop("cv-a", "r2"));
  s.enqueue("a-old-stop", stop("cv-a", "r0"));
  s.enqueue("b1", submitTurn("cv-b", "r3"));
  s.failing.add("a1");
  await s.flush();
  assert.deepEqual(s.sent, ["a-old-stop", "b1"]);

  s.failing.clear();
  await s.flush();
  assert.deepEqual(s.sent, ["a-old-stop", "b1", "a1", "a1-stop", "a2", "a2-stop"]);
});

test("年龄无法判断的指令只暂停自己的会话", async () => {
  const s = setup();
  // 入队时刻晚于当前单调时钟，无法证明等待了多久。
  s.enqueue("a1", submitTurn("cv-a", "r1"), 5_000);
  s.enqueue("a2", submitTurn("cv-a", "r2"));
  s.enqueue("b1", submitTurn("cv-b", "r3"));
  await s.flush();
  assert.deepEqual(s.sent, ["b1"]);
});
