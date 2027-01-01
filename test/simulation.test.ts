/** 全 mock 整链路的固定场景；随时检查的性质见 `support/simulationScenario.ts`，随机故障见 `simulation.property.test.ts`。 */
import assert from "node:assert/strict";
import { test } from "node:test";

import { MINUTE, RETENTION_MS, outcomeOf, setUp } from "./support/simulationScenario.ts";

test("发消息唤醒大脑，命令在机器上执行，做完休眠；解绑满期限才删除数据", async () => {
  const { world, addAgent, markUnbound, dataOf } = await setUp();
  const [agent, other] = [await addAgent(), await addAgent()];
  const first = world.submit(agent, "500 one");
  const elsewhere = world.submit(other, "500 two");
  for (const task of [first, elsewhere]) {
    assert.equal(await world.time.until("任务完成", () => outcomeOf(world, task)), "completed");
  }
  await world.time.until("大脑休眠", () => world.vmia.running().length === 0);

  const second = world.submit(agent, "500 three", first.conversationId);
  assert.equal(await world.time.until("休眠后再次完成", () => outcomeOf(world, second)), "completed");
  assert.deepEqual(world.replyOnPhone(second), { ...world.replyOnPhone(second), textPreview: "three" });

  await world.removeAgent(agent);
  markUnbound(agent);
  await world.time.until("数据删除", () => dataOf(agent) === 0, RETENTION_MS + 5 * MINUTE);
  assert.ok(dataOf(other) > 0);
  await world.close();
});

test("手机断线期间，第一次使用的 Agent 做完事又休眠了：重连后手机仍能看到结果", async () => {
  const { world, addAgent } = await setUp();
  const task = world.submit(await addAgent(), "2000 done");
  await world.time.advance(1_000);
  await world.inject({ kind: "cut", between: ["phone", "gateway"], forMs: 0 });
  void world.inject({ kind: "partition", between: ["phone", "gateway"], forMs: 6 * MINUTE });
  await world.time.until("任务执行", () => world.executions[0]?.completedAtMs);
  await world.time.until("大脑休眠", () => world.vmia.running().length === 0);
  assert.equal(outcomeOf(world, task), null);
  assert.equal(await world.time.until("手机看到结果", () => outcomeOf(world, task)), "completed");
  await world.close();
});

test("节点断网时正在发往大脑的消息，由别的节点上的新大脑接着执行，不丢也不重复", async () => {
  const { world, addAgent } = await setUp({ nodes: ["node-1", "node-2"] });
  const agent = await addAgent();
  const warmUp = world.submit(agent, "0 first");
  await world.time.until("大脑在运行", () => outcomeOf(world, warmUp));
  const { node, launchId } = world.vmia.running()[0]!;
  void world.inject({ kind: "isolate", node, forMs: 4 * MINUTE });
  // 约一分钟后节点被认定失联；消息此时正等着旧大脑应答。
  await world.time.advance(50_000);
  const task = world.submit(agent, "2000 second");
  assert.equal(await world.time.until("任务完成", () => outcomeOf(world, task)), "completed");
  assert.ok(world.vmia.running().some((brain) => brain.launchId !== launchId && brain.host?.current()));
  assert.equal(world.executions.length, 2);
  await world.close();
});

test("节点与编排方失联，旧大脑随后也断网：新大脑等旧租约到期才接手", async () => {
  const { world, addAgent } = await setUp({ nodes: ["node-1", "node-2"] });
  const agent = await addAgent();
  const first = world.submit(agent, "0 first");
  await world.time.until("大脑在运行", () => outcomeOf(world, first));
  const old = world.vmia.running()[0]!;
  void world.inject({ kind: "partition", between: [old.node, "orchestrator"], forMs: 4 * MINUTE });
  // 一直有事做，所以编排方发现节点失联后会在别处启动；此前旧大脑一直在续租。
  const second = world.submit(agent, `${4 * MINUTE} second`);
  await world.time.until("第二个任务在执行", () => world.executions.length === 2);
  // 编排方即将认定节点失联（最后一次同步结束后 60 秒）。
  await world.time.advance(70_000);
  void world.inject({ kind: "partition", between: ["brain", "gateway"], forMs: 4 * MINUTE });
  // 两个大脑不得同时能产生副作用，由 `setUp` 在每个时刻检查。
  await world.time.until("新大脑接手", () =>
    world.vmia.running().some(({ launchId, host }) => launchId !== old.launchId && host?.current()?.canClaimEffects()),
  );
  assert.ok(await world.time.until("第二个任务有结局", () => outcomeOf(world, second)));
  assert.equal(world.executions.length, 2);
  await world.close();
});
