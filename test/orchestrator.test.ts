/**
 * 规范 §6.7 第 5–7 点：编排方按需启停大脑（T183、T193 与“消息 → 唤醒 → 执行 → 休眠”）。
 *
 * 网关、编排方、节点同步、机器都走真实的 HTTP / WebSocket 与签名；节点上的 vmia 由进程内的宿主机代替，
 * 真实的 cgroup 见 `test/linux`。消息乱序与各方重启由 `test/model/orchestrator.test.ts` 检查。
 */
import assert from "node:assert/strict";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";

import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import { makeGatewayClient, nodeToken, startOrchestrator } from "@starlink/agent-orchestrator";
import { LaunchStore, type BrainDemand } from "@starlink/agent-orchestrator/launchStore";
import { runCloudHost, type CloudHostHandle } from "@starlink/agent-host-runtime";
import { NODE_LOST_AFTER_MS, type BrainSecrets } from "@starlink/gateway-contracts";
import { makeMemoryHostKeyStore, waitForCondition } from "@starlink/gateway-testkit";
import { startNodeAgent, type BrainRunner } from "@starlink/vmia-node";

import { openBrainStorage } from "./support/brainStorage.ts";
import { ACCOUNT, CODEX, setUp } from "./support/machineWorld.ts";

const NODE_SECRET = "n".repeat(32);

const setUpCloud = async (t: TestContext, dataRetentionMs?: number) => {
  const world = await setUp(t);
  const { dir, gateway, users, orchestrators, track } = world;
  const storage = await openBrainStorage(t);
  const notices: string[] = [];
  const onNotice = ({ code }: { readonly code: string }): void => void notices.push(code);

  const openOrchestrator = async () =>
    track(
      await startOrchestrator({
        dbPath: path.join(dir, "orchestrator.sqlite"),
        gateway: await makeGatewayClient({
          gatewayUrl: gateway.httpBaseUrl,
          orchestratorId: "cloud",
          ...orchestrators,
        }),
        clientAuthenticator: makeJwtClientAuthenticator(users),
        nodeSecret: NODE_SECRET,
        imageDigest: "a".repeat(64),
        storage: storage.options,
        engineEnv: { ENGINE_KEY: "k" },
        idleMs: 300,
        dataRetentionMs,
        onNotice,
      }),
    );

  /** 代替 vmia：大脑在本进程里运行，数据按会话保存。 */
  const brains = new Map<string, { host: CloudHostHandle | null; exited: boolean }>();
  const history: { readonly launchId: string; readonly secrets: BrainSecrets }[] = [];
  const runner: BrainRunner = {
    list: () =>
      [...brains].map(([launchId, { exited }]) => ({ launchId, state: exited ? "exited" : "running" })),
    start: async ({ launchId, dataSession }, fetchSecrets) => {
      const brain = { host: null as CloudHostHandle | null, exited: false };
      brains.set(launchId, brain);
      try {
        const secrets = await fetchSecrets();
        history.push({ launchId, secrets });
        brain.host = track(
          runCloudHost({
            gatewayUrl: gateway.httpBaseUrl,
            dbPath: path.join(dir, `${dataSession}.sqlite`),
            workspaceDir: path.join(dir, `${dataSession}-state`),
            keyStore: makeMemoryHostKeyStore(),
            readLaunchGrant: async () => secrets.launchGrant,
            reconnectDelayMs: 20,
            retryIntervalMs: 20,
            executeOnMachine: { codexPath: CODEX },
            acpCommand: CODEX,
            acpArgs: ["acp"],
          }),
        );
      } catch (err) {
        brain.exited = true;
        throw err;
      }
    },
    stop: async (launchId) => {
      const brain = brains.get(launchId)!;
      if (brain.host) await world.close(brain.host);
      brain.exited = true;
    },
    forget: (launchId) => void brains.delete(launchId),
  };
  const openNode = (orchestratorUrl: string) =>
    track(
      startNodeAgent({
        runner,
        orchestratorUrl,
        nodeId: "n1",
        nodeToken: nodeToken(NODE_SECRET, "n1"),
        capacity: 2,
        onNotice,
      }),
    );
  const runningBrain = () =>
    waitForCondition(
      "brain running",
      () => [...brains.values()].find((brain) => !brain.exited)?.host?.current() ?? null,
      (daemon) => daemon !== null,
    ).then((daemon) => daemon!);
  const asleep = () => waitForCondition("no brains", () => brains.size, (size) => size === 0);
  const createAgent = async (url: string, requestId: string, scope?: string) => {
    const res = await fetch(`${url}/v1/cloud-agents`, {
      method: "POST",
      headers: { Authorization: `Bearer ${await users.issue(ACCOUNT, { scope })}` },
      body: JSON.stringify({ requestId, displayName: "云端" }),
    });
    return { status: res.status, ...((await res.json()) as { agentId: string; code?: string }) };
  };
  return { ...world, openOrchestrator, openNode, runningBrain, asleep, createAgent, brains, history, notices, storage };
};

test("发消息唤醒休眠的大脑，命令在机器上执行，做完再休眠；下次唤醒接着原来的会话", async (t) => {
  const s = await setUpCloud(t);
  const orchestrator = await s.openOrchestrator();
  s.openNode(orchestrator.url);
  const { machineId } = await s.enroll("box");
  await s.startMachine("box");

  const { agentId } = await s.createAgent(orchestrator.url, "r1");
  assert.equal((await s.createAgent(orchestrator.url, "r1")).agentId, agentId);
  assert.equal((await s.createAgent(orchestrator.url, "r2", "agent.write")).status, 403);
  await s.bind(agentId, machineId, "work");
  assert.equal(s.brains.size, 0);

  const first = await s.submit(agentId, "echo one; pwd");
  assert.match(await s.replyOf(await s.runningBrain(), first), /one.*work/s);
  await s.asleep();

  const second = await s.submit(agentId, "echo two", first.conversationId);
  assert.match(await s.replyOf(await s.runningBrain(), second), /two/);
  await s.asleep();
  assert.equal(s.history.length, 2);
  assert.deepEqual(s.history[1]!.secrets.engineEnv, { ENGINE_KEY: "k" });

  // 别的节点的令牌不能代表这个节点。
  const res = await fetch(`${orchestrator.url}/v1/nodes/n1/open`, {
    method: "POST",
    headers: { Authorization: `Bearer ${nodeToken(NODE_SECRET, "n2")}` },
  });
  assert.equal(res.status, 401);
});

test("T183/T193：编排方与节点程序重启都不影响运行中的大脑；解绑后大脑结束，不再启动", async (t) => {
  const s = await setUpCloud(t);
  const orchestrator = await s.openOrchestrator();
  const node = s.openNode(orchestrator.url);
  const { machineId } = await s.enroll("box");
  await s.startMachine("box");
  const { agentId } = await s.createAgent(orchestrator.url, "r1");
  await s.bind(agentId, machineId, "work");

  const task = await s.submit(agentId, "sleep 3; echo survived");
  const brain = await s.runningBrain();
  await s.close(node);
  await s.close(orchestrator);
  const reopened = await s.openOrchestrator();
  s.openNode(reopened.url);
  assert.match(await s.replyOf(brain, task), /survived/);
  assert.equal(s.history.length, 1);

  await s.submit(agentId, "sleep 60");
  await s.runningBrain();
  assert.equal((await s.api("DELETE", `/v1/agents/${agentId}`)).status, 200);
  await s.asleep();
  const launched = s.history.length;
  await new Promise((resolve) => setTimeout(resolve, 1_500));
  assert.deepEqual([s.brains.size, s.history.length], [0, launched]);
});

test("T194：解绑满期限后大脑的数据被删除，别的 Agent 的数据不动", async (t) => {
  const s = await setUpCloud(t, 2_000);
  const orchestrator = await s.openOrchestrator();
  s.openNode(orchestrator.url);
  const { machineId } = await s.enroll("box");
  await s.startMachine("box");
  const [gone, kept] = [
    await s.createAgent(orchestrator.url, "r1"),
    await s.createAgent(orchestrator.url, "r2"),
  ];
  for (const { agentId } of [gone, kept]) await s.storage.write(agentId, 2);
  await s.bind(gone.agentId, machineId, "work");
  await s.submit(gone.agentId, "sleep 60");
  await s.runningBrain();

  const unboundAt = Date.now();
  assert.equal((await s.api("DELETE", `/v1/agents/${gone.agentId}`)).status, 200);
  await s.asleep();
  assert.equal(s.storage.objectsOf(gone.agentId).length, 2);
  // 没有别的变化时，编排方最迟等网关的一次长轮询结束才发现到期；这里用一次创建让它提前返回。
  await new Promise((resolve) => setTimeout(resolve, unboundAt + 2_100 - Date.now()));
  await s.createAgent(orchestrator.url, "r3");
  await waitForCondition("data deleted", () => s.storage.objectsOf(gone.agentId).length, (n) => n === 0);
  assert.equal(s.storage.objectsOf(kept.agentId).length, 2);
  assert.equal(await s.storage.open(kept.agentId), 200);
  assert.equal(await s.storage.open(gone.agentId), 409);
});

test("启动表：失联之后须声明“可能仍在运行”，直到有一次启动真正拿到授权；反复启动失败时逐次延后", () => {
  const db = new DatabaseSync(":memory:");
  let launches = 0;
  const store = new LaunchStore(db, 0, () => `l${++launches}`);
  const term = store.openNode("n1", 0);
  let nowMs = 0;
  const report = (launchId?: string) =>
    store.accept(
      "n1",
      { term, capacity: 1, brains: launchId ? [{ launchId, state: "exited" }] : [] },
      nowMs,
    );
  const plan = (demand: BrainDemand = "must_run") =>
    store.plan({ demands: new Map([["ag", demand]]), imageDigest: "i", nowMs });
  const declared = (launchId: string) => store.launchRequest("n1", launchId).request.previousInstance;

  report();
  assert.equal(plan(), true);
  assert.equal(plan(), false);
  assert.equal(declared("l1"), "terminated");
  store.markGranted("n1", "l1");

  nowMs += NODE_LOST_AFTER_MS;
  assert.equal(plan(), true);
  assert.throws(() => store.markGranted("n1", "l1"), { code: "LAUNCH_NOT_WANTED" });
  report();
  plan();
  assert.equal(declared("l2"), "unknown");
  report("l2"); // 没有拿到授权就失败了，网关没有等过 l1。
  nowMs += 2_000;
  plan();
  assert.equal(declared("l3"), "unknown");
  store.markGranted("n1", "l3");
  report("l3");

  nowMs += 3_999;
  assert.equal(plan(), false);
  nowMs += 1;
  assert.equal(plan(), true);
  assert.equal(declared("l4"), "terminated");
  db.close();
});
