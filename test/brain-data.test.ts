/**
 * 规范 §6.7 第 7 点：解绑满期限后删除大脑的数据（T194、T195）。删除不可恢复，所以这里主要检查什么时候不删。
 * 各步与大脑的任意交错由 `specs/deletion.qnt` 检查；从用户解绑到删除的完整链路见 `test/orchestrator.test.ts`。
 */
import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";

import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import { StatelessAgentGateway } from "@starlink/agent-gateway/kernel";
import { GatewayClient, startOrchestrator } from "@starlink/agent-orchestrator";
import { BrainData, brainDataLayer } from "@starlink/agent-orchestrator/brainData";
import { ProtocolInvariantError, type CloudAgentState, type CloudAgentStates } from "@starlink/gateway-contracts";
import { platformLive } from "@starlink/platform";
import { createTestIdentityProvider, waitForCondition } from "@starlink/gateway-testkit";

import { openBrainStorage } from "./support/brainStorage.ts";

const DAY_MS = 24 * 60 * 60_000;

const eraseBrainData = (storage: Parameters<typeof brainDataLayer>[0], session: string): Promise<void> =>
  BrainData.use((it) => it.erase(session)).pipe(
    Effect.provide(brainDataLayer(storage).pipe(Layer.provide(platformLive))),
    Effect.runPromise,
  );

test("只删这一台的对象；此后旧大脑不能提交，会话不能再打开；大脑自己的令牌删不了", async (t) => {
  const s = await openBrainStorage(t);
  const term = await s.write("ag-1", 5);
  for (const other of ["ag-10", "ag-2"]) await s.write(other, 1);
  s.objects.add("brains/ag-1");
  s.objects.add("other/ag-1/0000000000000001");

  assert.equal((await s.call("ag-1", "DELETE", "")).status, 401);
  await eraseBrainData(s.options, "ag-1");
  assert.deepEqual(
    [...s.objects].sort(),
    ["brains/ag-1", "brains/ag-10/0000000000000001", "brains/ag-2/0000000000000001", "other/ag-1/0000000000000001"],
  );
  assert.deepEqual((await s.commit("ag-1", term, 5, 6)).body, { error: "stale_term" });
  assert.equal(await s.open("ag-1"), 409);
  assert.equal(await s.open("ag-10"), 200);
  await eraseBrainData(s.options, "ag-1");
});

test("会话没有结束就不碰对象；中途失败、列举异常或列出别处的对象时报错，重做后删完", async (t) => {
  const s = await openBrainStorage(t);
  await s.write("ag", 5);
  const remove = (options = s.options) => eraseBrainData(options, "ag");

  await assert.rejects(remove({ ...s.options, metadataSecret: "x".repeat(32) }), /answered 401/);
  assert.deepEqual(s.requests, []);

  const answers: [RegExp, (request: string) => { status: number; body: string } | null][] = [
    [/answered 503/, (request) => (request.endsWith("3") ? { status: 503, body: "" } : null)],
    [/did not return a listing/, () => ({ status: 200, body: "<html>login</html>" })],
    [/unexpected object/, (request) =>
      request === "GET "
        ? { status: 200, body: "<ListBucketResult><Key>brains/ag/0000000000000004</Key><Key>brains/b/1</Key></ListBucketResult>" }
        : null],
  ];
  for (const [error, answer] of answers) {
    s.faults.answer = answer;
    await assert.rejects(remove(), error);
    assert.equal(s.objectsOf("ag").length, 3);
  }
  s.faults.answer = null;
  await remove();
  assert.equal(s.objects.size, 0);

  s.objects.add("brains/x/1");
  for (const session of ["", ".", "..", "x/", "a b"]) {
    await assert.rejects(eraseBrainData(s.options, session), /Refusing/);
  }
  for (const prefix of ["", "/", "brains/"]) {
    await assert.rejects(eraseBrainData({ ...s.options, prefix }, "x"), /Refusing/);
  }
  assert.equal(s.objects.size, 1);
});

/** 网关由测试直接给出状态；每次 `show` 之后等编排方处理完这一份。 */
const openOrchestrator = async (t: TestContext) => {
  const storage = await openBrainStorage(t);
  const users = await createTestIdentityProvider();
  let current: CloudAgentStates = { version: "0", serverNowMs: 0, agents: [] };
  let asked: string | null = null;
  const gateway = Layer.succeed(GatewayClient, {
    states: (since) =>
      Effect.gen(function* () {
        asked = since;
        while (current.version === since) yield* Effect.sleep(5);
        return current;
      }),
    createAgent: () => Effect.succeed({ agentId: "mine" }),
    createLaunch: () => assert.fail("不应启动"),
  });
  const notices: string[] = [];
  const orchestrator = await startOrchestrator({
    dbPath: ":memory:",
    gateway,
    clientAuthenticator: makeJwtClientAuthenticator(users),
    nodeSecret: "n".repeat(32),
    imageDigest: "a".repeat(64),
    storage: storage.options,
    engineEnv: {},
    onNotice: ({ code }) => void notices.push(code),
  });
  t.after(() => orchestrator.close());
  const created = await fetch(`${orchestrator.url}/v1/cloud-agents`, {
    method: "POST",
    headers: { Authorization: `Bearer ${await users.issue("acc")}` },
    body: JSON.stringify({ requestId: "r" }),
  });
  assert.equal(created.status, 200);
  await storage.write("mine", 1);
  let version = 0;
  return {
    storage,
    notices,
    show: async (agent: Partial<CloudAgentState>, serverNowMs: number) => {
      const agents = [
        { agentId: "mine", revoked: true, unboundAtMs: null, needed: false, idleSinceMs: 0, ...agent },
      ];
      current = { version: String(++version), serverNowMs, agents };
      await waitForCondition("handled", () => asked, (since) => since === current.version);
      await new Promise((resolve) => setTimeout(resolve, 100));
    },
  };
};

test("T195：凭证作废但用户没有解绑、没满 7 天、不是这里创建的，都不删；到期后存储出错则下次再试", async (t) => {
  const s = await openOrchestrator(t);
  await s.storage.write("other", 1);
  await s.show({ unboundAtMs: null }, 100 * DAY_MS);
  await s.show({ unboundAtMs: DAY_MS, revoked: false }, 100 * DAY_MS);
  await s.show({ unboundAtMs: DAY_MS }, 8 * DAY_MS - 1);
  await s.show({ agentId: "other", unboundAtMs: 0 }, 100 * DAY_MS);
  assert.deepEqual([s.storage.objects.size, s.storage.requests, s.notices], [2, [], []]);

  s.storage.faults.answer = () => ({ status: 503, body: "" });
  await s.show({ unboundAtMs: DAY_MS }, 8 * DAY_MS);
  assert.deepEqual([s.storage.objects.size, s.notices], [2, ["BRAIN_DATA_DELETE_FAILED"]]);
  s.storage.faults.answer = null;
  await s.show({ unboundAtMs: DAY_MS }, 8 * DAY_MS + 1);
  assert.deepEqual([...s.storage.objects], ["brains/other/0000000000000001"]);

  const done = s.storage.requests.length;
  await s.show({ unboundAtMs: DAY_MS }, 9 * DAY_MS);
  assert.equal(s.storage.requests.length, done);
  assert.deepEqual(s.notices, ["BRAIN_DATA_DELETE_FAILED", "BRAIN_DATA_DELETED"]);
});

test("网关只在用户亲自解绑时记下时间，重复解绑不重新计时；从 415 升级后此前解绑的没有时间", () => {
  const db = new DatabaseSync(":memory:");
  const clock = { nowMs: 1_000 };
  const open = () => new StatelessAgentGateway(db, { now: () => clock.nowMs });
  let gateway = open();
  for (const agentId of ["a", "b"]) {
    gateway.cloudAgents.create({ agentId, accountId: "acc", displayName: "x", orchestratorId: "o" }, 0);
  }
  const states = () =>
    gateway.cloudAgents.list("o", clock.nowMs).agents.map((it) => [it.agentId, it.revoked, it.unboundAtMs]);
  db.exec("UPDATE agent_registry SET revoked = 1 WHERE agent_id = 'b'");
  assert.throws(() => gateway.revokeAgentCredential("someone-else", "a"), ProtocolInvariantError);
  assert.deepEqual(states(), [["a", false, null], ["b", true, null]]);
  gateway.revokeAgentCredential("acc", "a");
  clock.nowMs = 2_000;
  gateway.revokeAgentCredential("acc", "a");
  assert.deepEqual(states(), [["a", true, 1_000], ["b", true, null]]);

  db.exec("ALTER TABLE cloud_agents DROP COLUMN unbound_at_ms; PRAGMA user_version = 415;");
  gateway = open();
  assert.deepEqual(states(), [["a", true, null], ["b", true, null]]);
});
