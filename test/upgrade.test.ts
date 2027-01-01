/**
 * 升级（规范 §5.5）：旧网关让位，协议版本检查，宿主机排空与数据独占，App 升级后解锁。
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";

import { startLiveGatewayServer } from "@starlink/agent-gateway";
import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import { createAmgMobileWebSdk } from "@starlink/gateway-client-runtime";
import { assertSupportedProtocol } from "@starlink/gateway-contracts";
import {
  createTestIdentityProvider,
  openSouthConnection,
  registerTestAgent,
  startEnrolledHost,
  waitForCondition,
} from "@starlink/gateway-testkit";

const ACCOUNT = "acc-1";
const AGENT = "ag-1";

const setUp = async (t: TestContext) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-upgrade-"));
  const users = await createTestIdentityProvider();
  const gateway = await startLiveGatewayServer({
    clientAuthenticator: makeJwtClientAuthenticator(users),
    credentialRecheckMs: 20,
  });
  const running = new Set<{ readonly close: () => Promise<void> }>();
  const close = async (it: { readonly close: () => Promise<void> }) => {
    if (running.delete(it)) await it.close();
  };
  t.after(async () => {
    for (const it of [...running].reverse()) await close(it);
    await gateway.close();
    fs.rmSync(dir, { recursive: true, force: true });
  });
  const started: { runId: string; runAttemptId: string }[] = [];
  const startHost = async () => {
    const host = await startEnrolledHost(gateway, {
      agentId: AGENT,
      accountId: ACCOUNT,
      dbPath: path.join(dir, "host.sqlite"),
      workspaceDir: dir,
      reconnectDelayMs: 20,
      customProvider: {
        startTurn: ({ runId, runAttemptId }) => void started.push({ runId, runAttemptId }),
        interruptTurn: () => {},
        applyDecision: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    running.add(host);
    return host;
  };
  const openPhone = () => {
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gateway.httpBaseUrl,
      gatewayWsBaseUrl: gateway.wsBaseUrl,
      accessToken: () => users.issue(ACCOUNT),
      accountId: ACCOUNT,
      deviceId: "phone",
      dbDir: dir,
    });
    running.add(phone);
    return phone;
  };
  return { dir, users, gateway, started, startHost, openPhone, close };
};

test("T171：更新的网关迁移控制库后，旧副本拒绝写入、摘除就绪并断开全部连接", async (t) => {
  const { gateway, startHost, openPhone } = await setUp(t);
  await startHost();
  const phone = openPhone();
  await phone.connect();
  gateway.kernel.controlDb.exec("PRAGMA user_version = 99999");
  assert.throws(() => gateway.revokeAgent(ACCOUNT, AGENT), { code: "GATEWAY_SUPERSEDED", retryable: true });
  assert.notEqual(gateway.kernel.registry.find(AGENT)?.activeCredentialId, null);
  await waitForCondition("connections", () => gateway.debugSouthControlClients().size, (n) => n === 0);
  assert.equal((await fetch(`${gateway.httpBaseUrl}/healthz`)).status, 503);
});

test("T173：协议版本：支持当前与上一个版本；太旧的要求升级，太新的稍后重试", async (t) => {
  const supported = { min: 2, max: 3 };
  for (const version of [2, 3]) assertSupportedProtocol(version, supported);
  const refusals = [
    [undefined, { code: "PROTOCOL_VERSION_TOO_OLD", retryable: false }],
    [1, { code: "PROTOCOL_VERSION_TOO_OLD", retryable: false }],
    [4, { code: "PROTOCOL_VERSION_TOO_NEW", retryable: true }],
    ["2", { code: "PROTOCOL_VERSION_INVALID", retryable: false }],
  ] as const;
  for (const [version, refusal] of refusals) {
    assert.throws(() => assertSupportedProtocol(version, supported), refusal);
  }

  const { gateway, users } = await setUp(t);
  const ticket = await fetch(`${gateway.httpBaseUrl}/v1/ws-tickets`, {
    method: "POST",
    headers: { Authorization: `Bearer ${await users.issue(ACCOUNT)}` },
    body: JSON.stringify({ deviceId: "d", platform: "ios", protocolVersion: 99 }),
  });
  assert.equal(((await ticket.json()) as { code: string }).code, "PROTOCOL_VERSION_TOO_NEW");

  const key = registerTestAgent(gateway.kernel, { agentId: AGENT, accountId: ACCOUNT });
  const south = await openSouthConnection(gateway, "control");
  south.send({
    type: "SOUTH_HELLO",
    protocolVersion: 99,
    proof: await south.sign(key, { agentId: AGENT }),
    eventLogId: "log",
    headPts: 0,
    hasPendingApprovals: false,
  });
  assert.deepEqual(await south.closed, { code: 1013, reason: "PROTOCOL_VERSION_TOO_NEW" });

  // 控制协议 v3 移除了 ExpectedRecoveryScope.handoffReservations，但兼容 v2 客户端传入空数组与五字段摘要。
  const { computeCommandPayloadSha256, computeRecoveryScopeDigest, validateCompleteExpectedRecoveryScope } =
    await import("@starlink/gateway-contracts");
  const base = { log: "log-1", ids: ["r1"], blockingAttemptIds: ["a1"] };
  const v2Digest = computeCommandPayloadSha256({
    kind: "conversation.recoveryScope",
    ...base,
    handoffReservations: [],
  });
  const normalized = validateCompleteExpectedRecoveryScope({
    ...base,
    handoffReservations: [],
    scopeDigest: v2Digest,
  });
  assert.deepEqual(normalized, { ...base, scopeDigest: computeRecoveryScopeDigest(base) });
  assert.throws(
    () =>
      validateCompleteExpectedRecoveryScope({
        ...base,
        handoffReservations: [{ runId: "r1", attemptId: "a1", handoffGeneration: 1 }],
        scopeDigest: v2Digest,
      }),
    { code: "RESUME_SCOPE_CHANGED" },
  );
});

test("T172：排空：不启动新任务，等正在执行的结束；期间照常收指令，留给接替的进程", async (t) => {
  const { started, startHost, openPhone, close } = await setUp(t);
  const old = await startHost();
  await assert.rejects(startHost(), { code: "HOST_DATA_IN_USE" });
  const phone = openPhone();
  await phone.connect();
  const nowMs = Date.now();
  const submit = (conversationId: string, runId: string) =>
    phone.submitMailboxCommand({
      agentId: AGENT,
      clientCommandId: `submit-${runId}`,
      command: {
        kind: "turn.submit",
        conversationId,
        runId,
        userItemId: `u-${runId}`,
        assistantItemId: `a-${runId}`,
        promptText: "go",
        nowMs,
      },
    });
  for (const conversationId of ["cv1", "cv2"]) {
    await phone.submitMailboxCommand({
      agentId: AGENT,
      clientCommandId: `create-${conversationId}`,
      command: { kind: "conversation.create", conversationId, title: "t", nowMs },
    });
  }
  await submit("cv1", "r1");
  await waitForCondition("r1", () => started.length, (n) => n === 1);

  let isDrained = false;
  const drained = old.drain().then(() => (isDrained = true));
  await submit("cv2", "r2");
  assert.equal(old.kernel.getRunStatus("r2"), "queued");
  await new Promise((r) => setTimeout(r, 100));
  assert.equal(isDrained, false);
  assert.deepEqual(started.map((s) => s.runId), ["r1"]);

  old.kernel.reportFromProviderIfRunCurrent({
    reportId: "done",
    conversationId: "cv1",
    runId: "r1",
    runAttemptId: started[0]!.runAttemptId,
    mutation: { kind: "turn_finished", outcome: "completed", textPreview: "ok" },
    nowMs: Date.now(),
  });
  // 引擎的回报会唤醒工作循环；这里直接写内核，由下一条指令唤醒。
  await submit("cv2", "r3");
  await drained;
  await close(old);

  const next = await startHost();
  await waitForCondition("r2", () => started.length, (n) => n === 2);
  assert.equal(started[1]!.runId, "r2");
  assert.equal(next.kernel.getRunStatus("r1"), "completed");
});

test("T174：App 升级后认识了当初拦下它的事件，自动解锁；仍不认识则保持锁定", async (t) => {
  const { dir, startHost, openPhone, close } = await setUp(t);
  const host = await startHost();
  host.kernel.createConversation({
    principalId: ACCOUNT,
    commandId: "create",
    conversationId: "cv",
    title: "t",
    nowMs: Date.now(),
  });
  const phone = openPhone();
  await phone.connect();
  await phone.syncAgent(AGENT);
  host.kernel.emitFutureUnknownEventForTest({
    conversationId: "cv",
    itemId: "item-1",
    futureItemKind: "future_card",
    includeUnknownTopLevelEvent: true,
    unknownTopLevelCritical: true,
    nowMs: Date.now(),
  });
  const locked = { code: "CLIENT_UPGRADE_REQUIRED_CRITICAL_EVENT" };
  await assert.rejects(phone.syncAgent(AGENT), locked);
  await close(phone);

  const file = fs.readdirSync(dir).find((f) => f.endsWith(`__${ACCOUNT}.sqlite`))!;
  const reopen = async () => {
    const reopened = openPhone();
    await reopened.connect();
    await close(reopened);
  };
  const readLock = () => {
    const db = new DatabaseSync(path.join(dir, file));
    const row = db.prepare("SELECT upgrade_required, upgrade_blocked_by FROM local_agent_cursors").get();
    db.close();
    return row as { upgrade_required: number; upgrade_blocked_by: string | null };
  };
  await reopen();
  const before = readLock();
  assert.equal(before.upgrade_required, 1);
  assert.ok(before.upgrade_blocked_by);

  // 相当于新版本认识这个事件。
  const db = new DatabaseSync(path.join(dir, file));
  db.exec("UPDATE local_agent_cursors SET upgrade_blocked_by = 'item_upsert'");
  db.close();
  await reopen();
  assert.deepEqual({ ...readLock() }, { upgrade_required: 0, upgrade_blocked_by: null });
});
