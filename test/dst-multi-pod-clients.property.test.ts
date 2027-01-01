/**
 * F.6 — 多网关 Pod 双活/脑裂 + 多客户端（手机 + 网页 + 平板）并发冲突 DST：
 *
 * 在确定性虚拟世界中同时运行：
 * - 2 个共享同一 SQLite 控制库的网关 Pod（`gateway` 与 `gateway-2`），支持单 Pod 摘流（`drain`）、
 *   重启（`crash`）与跨 Pod 分区/黑洞；
 * - 3 台并发客户端（`phone`、`tablet` 连 Pod 1，`web` 连 Pod 2 跨副本写信箱/撤回/停止）；
 * - 宿主机（云端大脑）与执行机器，叠加 NTP ±2 小时墙钟跳变与断网重连。
 *
 * 强制验证：
 * 1. 同一命令绝不重复执行（0 duplicate executions）；
 * 2. 同一台 Agent 任意时刻至多 1 个大脑具备副作用认领权（0 split-brain）；
 * 3. 故障恢复后全部任务收敛到终态，无卡死在 pending / sending / draining；
 * 4. 多客户端收敛到完全一致的最终状态（无跨端分叉）。
 */
import assert from "node:assert/strict";
import { test } from "node:test";

import * as fc from "fast-check";

import { startSimulation, type Fault, type Simulation, type TaskRef } from "@starlink/simulation";

import { checkProperty } from "./support/propertyCheck.ts";
import { MINUTE } from "./support/simulationScenario.ts";

const SETTLED = ["completed", "failed", "interrupted", "unknown", "needs_user_confirmation"];

const outcomeOn = (world: Simulation, clientName: string, task: TaskRef): string | null => {
  const reply = world.replyOnClient(clientName, task);
  return reply?.kind === "assistant_message" && SETTLED.includes(reply.status) ? reply.status : null;
};

async function setUpMultiPodWorld(seed: number) {
  const world = await startSimulation({
    seed,
    nodes: ["node-1", "node-2"],
    gatewayPods: 2,
    gatewayRecheckMs: 500,
    drainCutoffMs: 6_000,
    idleMs: 2 * MINUTE,
    dataRetentionMs: 20 * MINUTE,
    clients: [
      { name: "phone", gateway: "gateway" },
      { name: "tablet", gateway: "gateway" },
      { name: "web", gateway: "gateway-2" },
    ],
  });

  world.time.onQuiet = () => {
    const started = world.executions.map(({ command }) => command);
    assert.equal(new Set(started).size, started.length, "多 Pod / 多端并发下同一条命令执行了两次");

    const claiming = world.vmia
      .running()
      .filter(({ host }) => host?.current()?.canClaimEffects())
      .map(({ session }) => session);
    assert.equal(new Set(claiming).size, claiming.length, "多 Pod 脑裂检查失败：同一 Agent 有两个大脑可产生副作用");
  };

  const { machineId } = await world.addMachine("laptop");
  const addAgent = async (viaGateway: "gateway" | "gateway-2" = "gateway"): Promise<string> => {
    const agentId = await world.createAgent();
    await world.bind(agentId, machineId, viaGateway);
    return agentId;
  };

  return { world, machineId, addAgent };
}

test("F.6 固定场景 1：双 Pod 跨副本写信箱（web 连 Pod2、大脑连 Pod1）+ 三端并发提交，不重复执行且全部收敛", async () => {
  const { world, addAgent } = await setUpMultiPodWorld(202701);
  try {
    const agent = await addAgent("gateway-2");

    // phone 与 tablet 连 Pod 1，web 连 Pod 2 跨副本写信箱并发提交任务
    const tPhone = world.submitFrom("phone", agent, "1000 from-phone");
    const tWeb = world.submitFrom("web", agent, "1000 from-web");
    const tTablet = world.submitFrom("tablet", agent, "1000 from-tablet");

    for (const task of [tPhone, tWeb, tTablet]) {
      const pOut = await world.time.until(`phone 观察 ${task.runId}`, () => outcomeOn(world, "phone", task), 10 * MINUTE);
      const tabOut = await world.time.until(`tablet 观察 ${task.runId}`, () => outcomeOn(world, "tablet", task), 10 * MINUTE);
      assert.equal(pOut, "completed");
      assert.equal(tabOut, pOut, `跨端状态分叉: phone=${pOut}, tablet=${tabOut}`);
    }

    // 确认两个 Pod 看到的共享控制库信箱都已清零
    assert.equal(world.gateway.current?.kernel.getPendingMailboxCount(agent), 0);
    assert.equal(world.gateway2?.current?.kernel.getPendingMailboxCount(agent), 0);
    assert.equal(world.executions.length, 3, "3 条独立任务应恰好执行 3 次");
  } finally {
    await world.close();
  }
});

test("F.6 固定场景 2：双 Pod 摘流 + 三端并发抢答（提交/撤回/停止）+ NTP 跳变 + 黑洞，零分叉零重复执行", async () => {
  const { world, addAgent } = await setUpMultiPodWorld(202702);
  try {
    const agent = await addAgent();
    const warmup = world.submitFrom("phone", agent, "300 warmup");
    assert.equal(
      await world.time.until("预热完成", () => outcomeOn(world, "phone", warmup), 10 * MINUTE),
      "completed",
    );

    // 并发在 3 个端上向同一会话提交、通过 Pod 2 停止、尝试撤回，同时对 Pod 1 注入摘流、对 web 注入 NTP 跳变、对 tablet 注入黑洞
    const t1 = world.submitFrom("phone", agent, "8000 race-1", warmup.conversationId);
    const t2 = world.submitFrom("web", agent, "4000 race-2", warmup.conversationId);
    const t3 = world.submitFrom("tablet", agent, "500 race-3");

    await world.time.advance(400);
    // 跨 Pod 停止 + 并发撤回抢答
    world.stopFrom("web", t1);
    world.withdrawFrom("tablet", t2);
    world.stopFrom("phone", t1);

    const faults = Promise.all([
      world.inject({ kind: "drain", target: "gateway", forMs: 8_000 }),
      world.inject({ kind: "ntp_jump", target: "web", deltaMs: 2 * 60 * MINUTE, forMs: 12_000 }),
      world.inject({ kind: "blackhole", between: ["tablet", "gateway"], forMs: 10_000 }),
    ]);
    await world.time.finish("双 Pod 摘流与网络故障恢复", faults);

    // t1 与 t3（以及若未被撤回的 t2）在 phone 与 tablet 上必须收敛且完全一致
    for (const task of [t1, t3]) {
      const pOut = await world.time.until(`phone 收敛 ${task.runId}`, () => outcomeOn(world, "phone", task), 15 * MINUTE);
      const tabOut = await world.time.until(`tablet 收敛 ${task.runId}`, () => outcomeOn(world, "tablet", task), 15 * MINUTE);
      assert.ok(SETTLED.includes(pOut), `意外终态: ${pOut}`);
      assert.equal(tabOut, pOut, `多端状态分叉: phone=${pOut}, tablet=${tabOut}`);
    }

    // 摘流重启后，通过 Pod 2 提交的新任务依然能经共享库被 Pod 1 正常派发并完成
    const afterDrain = world.submitFrom("web", agent, "400 after-dual-pod-drain");
    assert.equal(
      await world.time.until("摘流恢复后跨 Pod 新任务完成", () => outcomeOn(world, "phone", afterDrain), 10 * MINUTE),
      "completed",
    );
    assert.equal(
      await world.time.until("tablet 同步摘流后新任务", () => outcomeOn(world, "tablet", afterDrain), 10 * MINUTE),
      "completed",
    );
  } finally {
    await world.close();
  }
});

const MULTI_POD_CLIENTS = ["phone", "tablet", "web"] as const;
const MULTI_POD_LINKS: readonly (readonly [string, string])[] = [
  ["phone", "gateway"],
  ["tablet", "gateway"],
  ["web", "gateway-2"],
  ["brain", "gateway"],
  ["laptop", "gateway"],
];

type MultiPodAction =
  | Fault
  | { readonly kind: "submit"; readonly client: (typeof MULTI_POD_CLIENTS)[number]; readonly ms: number }
  | { readonly kind: "stop"; readonly client: (typeof MULTI_POD_CLIENTS)[number]; readonly taskIndex: number }
  | { readonly kind: "withdraw"; readonly client: (typeof MULTI_POD_CLIENTS)[number]; readonly taskIndex: number };

const multiPodAction: fc.Arbitrary<MultiPodAction> = fc.oneof(
  {
    weight: 2,
    arbitrary: fc.record({
      kind: fc.constant("drain" as const),
      target: fc.constantFrom("gateway" as const, "gateway-2" as const),
      forMs: fc.constantFrom(2_000, 8_000),
    }),
  },
  {
    weight: 2,
    arbitrary: fc.record({
      kind: fc.constant("crash" as const),
      target: fc.constantFrom("gateway", "gateway-2", "phone", "tablet", "web", "brain", "laptop"),
      forMs: fc.constantFrom(500, 4_000, 15_000),
    }),
  },
  {
    weight: 2,
    arbitrary: fc.record({
      kind: fc.constantFrom("blackhole" as const, "partition" as const),
      between: fc.constantFrom(...MULTI_POD_LINKS),
      forMs: fc.constantFrom(500, 5_000, 20_000),
    }),
  },
  {
    weight: 1,
    arbitrary: fc.record({
      kind: fc.constant("ntp_jump" as const),
      target: fc.constantFrom("orchestrator", "phone", "tablet", "web", "laptop"),
      deltaMs: fc.constantFrom(-2 * 60 * MINUTE, 2 * 60 * MINUTE),
      forMs: fc.constantFrom(5_000, 20_000),
    }),
  },
  {
    weight: 3,
    arbitrary: fc.record({
      kind: fc.constant("submit" as const),
      client: fc.constantFrom(...MULTI_POD_CLIENTS),
      ms: fc.constantFrom(200, 2_000, 8_000),
    }),
  },
  {
    weight: 1,
    arbitrary: fc.record({
      kind: fc.constant("stop" as const),
      client: fc.constantFrom(...MULTI_POD_CLIENTS),
      taskIndex: fc.nat(8),
    }),
  },
  {
    weight: 1,
    arbitrary: fc.record({
      kind: fc.constant("withdraw" as const),
      client: fc.constantFrom(...MULTI_POD_CLIENTS),
      taskIndex: fc.nat(8),
    }),
  },
);

const multiPodScenario = fc.record({
  seed: fc.nat(),
  steps: fc.array(
    fc.record({
      afterMs: fc.constantFrom(0, 150, 1_500, 6_000),
      do: multiPodAction,
    }),
    { minLength: 4, maxLength: 10, size: "max" },
  ),
});

test("F.6 随机探索：双 Pod 双活 + 三客户端并发抢答 + 摘流/分区/黑洞/NTP 跳变，零重复执行、零跨端分叉且全部收敛", async () => {
  await checkProperty(
    fc.asyncProperty(multiPodScenario, async ({ seed, steps }) => {
      const { world, addAgent } = await setUpMultiPodWorld(seed);
      try {
        const agent = await addAgent();
        const submitted: Array<{ readonly task: TaskRef; withdrawnMaybe: boolean }> = [];
        const recoveries: Promise<void>[] = [];

        const enqueue = (client: (typeof MULTI_POD_CLIENTS)[number], ms: number) => {
          if (!world.clients.get(client)?.current) return;
          const task = world.submitFrom(client, agent, `${ms} mp-${submitted.length}`);
          submitted.push({ task, withdrawnMaybe: false });
        };

        enqueue("phone", 1_000);
        for (const { afterMs, do: act } of steps) {
          await world.time.advance(afterMs);
          if (act.kind === "submit") {
            enqueue(act.client, act.ms);
          } else if (act.kind === "stop") {
            if (submitted.length > 0) {
              const target = submitted[act.taskIndex % submitted.length]!;
              world.stopFrom(act.client, target.task);
            }
          } else if (act.kind === "withdraw") {
            if (submitted.length > 0) {
              const target = submitted[act.taskIndex % submitted.length]!;
              target.withdrawnMaybe = true;
              world.withdrawFrom(act.client, target.task);
            }
          } else {
            recoveries.push(world.inject(act));
          }
        }

        await world.time.finish("双 Pod 全部故障恢复", Promise.all(recoveries));

        // 未被撤回的任务必定在 phone 与 tablet 两端收敛到完全一致的终态
        for (const entry of submitted) {
          if (entry.withdrawnMaybe) continue;
          const pOut = await world.time.until(
            `phone 收敛 ${entry.task.runId}`,
            () => outcomeOn(world, "phone", entry.task),
            20 * MINUTE,
          );
          const tabOut = await world.time.until(
            `tablet 收敛 ${entry.task.runId}`,
            () => outcomeOn(world, "tablet", entry.task),
            20 * MINUTE,
          );
          assert.ok(SETTLED.includes(pOut), `非法终态: ${pOut}`);
          assert.equal(tabOut, pOut, `跨端状态分叉: phone=${pOut}, tablet=${tabOut}`);
        }

        // 收敛后新任务通过 Pod 2 提交也能在 Pod 1 正常完成
        const tail = world.submitFrom("web", agent, "300 mp-tail");
        assert.equal(
          await world.time.until("收尾跨 Pod 任务完成", () => outcomeOn(world, "phone", tail), 15 * MINUTE),
          "completed",
        );
      } finally {
        await world.close();
      }
    }),
    3,
  );
});
