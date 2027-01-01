/**
 * 规范 §6.7 第 5 点的边界情形：排在等机器的任务后面的指令、机器在线记录过期、跨副本，以及旧库升级。
 * 任意交错由 `test/model/wake.test.ts` 覆盖，完整链路见 `test/machines.test.ts`。
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";

import { startLiveGatewayServer } from "@starlink/agent-gateway";
import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import { StatelessAgentGateway } from "@starlink/agent-gateway/kernel";
import { generateHostKey } from "@starlink/agent-host-runtime";
import { WAKE_REQUEST_MS, type MailboxCommand } from "@starlink/gateway-contracts";
import {
  connectTestAgent,
  createTestIdentityProvider,
  registerTestAgent,
  startEnrolledHost,
  waitForCondition,
} from "@starlink/gateway-testkit";

const ACCOUNT = "acc-1";
const MACHINE = { machineId: "mc", connectionGeneration: 1 };
const DAY_MS = 24 * 3600_000;

const task = (runId: string, extra: object = {}): MailboxCommand => ({
  kind: "turn.submit",
  conversationId: "cv",
  runId,
  userItemId: `u-${runId}`,
  assistantItemId: `a-${runId}`,
  promptText: runId,
  nowMs: 0,
  ...extra,
});
const markRead: MailboxCommand = {
  kind: "conversation.markRead",
  conversationId: "cv",
  readVisibleSeq: 1,
  nowMs: 0,
};
const stop: MailboxCommand = {
  kind: "turn.interrupt",
  conversationId: "cv",
  runId: "r1",
  expectedRunAttemptId: null,
  nowMs: 0,
};

const setUp = async () => {
  const clock = { nowMs: 1_000 };
  const ledger = new StatelessAgentGateway(new DatabaseSync(":memory:"), { now: () => clock.nowMs });
  const { cloudAgents, registry, machineBindings, machinePresence } = ledger;
  cloudAgents.create(
    { agentId: "cloud", accountId: ACCOUNT, displayName: "x", orchestratorId: "o" },
    clock.nowMs,
  );
  const key = await generateHostKey(0);
  registry.activateCredential({
    target: { kind: "new", agentId: "mc", hostMode: "machine" },
    accountId: ACCOUNT,
    credentialId: key.credentialId,
    publicKeyJwk: key.publicJwk,
    displayName: "box",
    nowMs: 0,
  });
  machineBindings.bind(ACCOUNT, "cloud", { machineId: "mc", workspaceDir: "/w" }, 0);
  return {
    clock,
    ledger,
    enqueue: (id: string, command: MailboxCommand) =>
      ledger.enqueueMailboxCommand({
        accountId: ACCOUNT,
        agentId: "cloud",
        clientCommandId: id,
        submittedEventLogId: null,
        command,
      }),
    state: () => cloudAgents.list("o", clock.nowMs).agents[0]!,
    machineOnline: () => machinePresence.keepOnline([MACHINE], clock.nowMs),
  };
};

test("排在等机器的任务后面的指令不唤醒大脑；未读标记不唤醒，但也不挡住后面的任务", async () => {
  const { enqueue, state, machineOnline } = await setUp();
  enqueue("read", markRead);
  assert.equal(state().needed, false);
  enqueue("submit", task("r1"));
  enqueue("stop", stop);
  enqueue("read-again", markRead);
  assert.equal(state().needed, false);
  machineOnline();
  assert.equal(state().needed, true);
});

test("机器在线记录无人续期就过期；旧连接断开不影响新连接；任务过期后交给大脑收尾", async () => {
  const { clock, ledger, enqueue, state, machineOnline } = await setUp();
  enqueue("submit", task("r1"));
  machineOnline();
  assert.equal(state().needed, true);
  clock.nowMs += 61_000;
  assert.equal(state().needed, false);

  ledger.machinePresence.keepOnline([{ ...MACHINE, connectionGeneration: 2 }], clock.nowMs);
  ledger.machinePresence.markOffline(MACHINE);
  ledger.machinePresence.keepOnline([MACHINE], clock.nowMs + DAY_MS);
  assert.equal(state().needed, true);
  clock.nowMs += 61_000;
  assert.equal(state().needed, false);

  clock.nowMs += 8 * DAY_MS;
  assert.equal(state().needed, true);
});

test("机器离线时，带本地附件的任务当场拒绝，可稍后重试", async () => {
  const { ledger } = await setUp();
  registerTestAgent(ledger, { agentId: "local", accountId: ACCOUNT });
  ledger.machineBindings.bind(ACCOUNT, "local", { machineId: "mc", workspaceDir: "/w2" }, 0);
  const handle = connectTestAgent(ledger, { agentId: "local", eventLogId: "log-1" });
  const submit = (id: string, extra: object) =>
    ledger.registerOnlineCommand(
      handle,
      {
        accountId: ACCOUNT,
        agentId: "local",
        clientCommandId: id,
        submittedEventLogId: null,
        command: task(id, extra),
      },
      1_000,
    );
  assert.throws(() => submit("r1", { hasPendingLocalAttachment: true }), {
    code: "MACHINE_OFFLINE",
    retryable: true,
  });
  assert.ok("accepted" in submit("r2", {}));
});

test("临时唤醒到期即失效，短时间内重复请求不重复写库，且不能唤醒别人的 Agent", async () => {
  const { clock, ledger, state } = await setUp();
  assert.throws(() => ledger.cloudAgents.requestWake("acc-2", "cloud", clock.nowMs), {
    code: "AUTH_FORBIDDEN",
  });
  ledger.cloudAgents.requestWake(ACCOUNT, "cloud", clock.nowMs);
  const until = clock.nowMs + WAKE_REQUEST_MS;
  assert.deepEqual([state().needed, state().idleSinceMs], [true, until]);
  ledger.cloudAgents.requestWake(ACCOUNT, "cloud", clock.nowMs + 1_000);
  assert.equal(state().idleSinceMs, until);
  clock.nowMs = until;
  assert.equal(state().needed, false);
});

test("只采信当前连接报告的忙闲；内容没变的重复报告不重置空闲时间", async () => {
  const { ledger, state } = await setUp();
  const { connection_generation: generation } = ledger.controlDb
    .prepare("SELECT connection_generation FROM agent_registry WHERE agent_id = 'cloud'")
    .get() as { connection_generation: number };
  const report = (busy: boolean, nowMs: number, connectionGeneration = generation) =>
    ledger.cloudAgents.recordHostState(
      { agentId: "cloud", connectionGeneration },
      { busy, eventLogId: "log-1", headPts: 1 },
      nowMs,
    );
  report(true, 2_000, generation + 1);
  assert.equal(state().needed, false);
  report(true, 2_000);
  assert.equal(state().needed, true);
  report(false, 3_000);
  report(false, 4_000);
  assert.deepEqual([state().needed, state().idleSinceMs], [false, 3_000]);
});

test("控制库从 414 升级后可以使用；重复创建会补上编排方", () => {
  const db = new DatabaseSync(":memory:");
  const input = { agentId: "cloud", accountId: ACCOUNT, displayName: "x", orchestratorId: "o" };
  new StatelessAgentGateway(db, { now: Date.now }).cloudAgents.create(input, 0);
  db.exec("DROP TABLE cloud_agents; DROP TABLE machine_presence; PRAGMA user_version = 414;");
  const { cloudAgents } = new StatelessAgentGateway(db, { now: Date.now });
  assert.deepEqual(cloudAgents.list("o", 0).agents, []);
  cloudAgents.create(input, 0);
  assert.equal(cloudAgents.list("o", 0).agents.length, 1);
});

test("别的副本收下的指令，由持有连接的副本在复核时派发", async (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-wake-"));
  const users = await createTestIdentityProvider();
  const start = () =>
    startLiveGatewayServer({
      clientAuthenticator: makeJwtClientAuthenticator(users),
      dbPath: path.join(dir, "gateway.sqlite"),
      credentialRecheckMs: 50,
    });
  const [near, far] = [await start(), await start()];
  const host = await startEnrolledHost(near, {
    agentId: "ag",
    accountId: ACCOUNT,
    dbPath: path.join(dir, "host.sqlite"),
    workspaceDir: dir,
    customProvider: {
      startTurn: () => {},
      interruptTurn: () => {},
      abortStartingTurn: () => ({ outcome: "terminated" }),
      applyDecision: () => {},
      inspectTurnAfterCrash: () => ({ status: "unknown" }),
    },
  });
  t.after(async () => {
    await host.close();
    await near.close();
    await far.close();
    fs.rmSync(dir, { recursive: true, force: true });
  });
  far.kernel.enqueueMailboxCommand({
    accountId: ACCOUNT,
    agentId: "ag",
    clientCommandId: "c1",
    submittedEventLogId: null,
    command: { kind: "conversation.create", conversationId: "cv", title: "t", nowMs: 0 },
  });
  await waitForCondition(
    "delivered",
    () => far.kernel.getPendingMailboxCount("ag"),
    (n) => n === 0,
  );
});
