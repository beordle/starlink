/**
 * 全链路确定性仿真测试（DST，B.4）：
 * 在同一个确定性虚拟世界（`VirtualTime` + `SimulatedNetwork` + `fast-check`）里同时运行
 * 网关、编排方、元数据服务、节点程序、宿主机、机器端与客户端 SDK 真实生产代码，系统化注入：
 * - 单进程 NTP ±2 小时墙钟跳变（`ntp_jump`，检验单调时钟与墙钟隔离）
 * - 静默半开 TCP 黑洞（`blackhole`，无 RST/FIN 迫使心跳/看门狗/租约恢复）
 * - 分区、断线、进程强杀、整机断电、并发提交与中途停止（`stop`）
 *
 * 任意失败只需记录 `FC_SEED` / `PROPERTY_SEED` 即可 100% 稳定复现；夜间探索自动放大 50 倍运行。
 */
import assert from "node:assert/strict";
import { test } from "node:test";

import * as fc from "fast-check";

import type { Fault, TaskRef } from "@starlink/simulation";

import { checkProperty } from "./support/propertyCheck.ts";
import { MINUTE, outcomeOf, setUp } from "./support/simulationScenario.ts";

const SETTLED = ["completed", "failed", "interrupted", "unknown", "needs_user_confirmation"];

test("DST 固定场景：编排方/手机/机器/大脑同时发生 ±2 小时 NTP 墙钟跳变，健康任务照常完成且不被误杀休眠", async () => {
  const { world, addAgent } = await setUp({ seed: 4242, nodes: ["node-1", "node-2"] });
  try {
    const agent = await addAgent();
    const warm = world.submit(agent, "1000 warmup");
    assert.equal(await world.time.until("预热完成", () => outcomeOf(world, warm)), "completed");

    const runningBefore = world.vmia.running()[0]!;
    // 编排方墙钟向前猛跳 2 小时，手机回拨 2 小时，机器向前跳 1 小时——单调时钟严格不变。
    const restores = [
      world.time.shiftWallClock("orchestrator", 2 * 60 * MINUTE),
      world.time.shiftWallClock("phone", -2 * 60 * MINUTE),
      world.time.shiftWallClock("laptop", 60 * MINUTE),
    ];

    const task = world.submit(agent, "15000 after-ntp-jump", warm.conversationId);
    await world.time.advance(5_000);
    // 编排方绝不得因墙钟前跳 2 小时把未满空闲时限的健康大脑误判停机。
    assert.ok(
      world.vmia.running().some((b) => b.launchId === runningBefore.launchId),
      "NTP 墙钟前跳 2 小时不得误杀正在工作的健康大脑",
    );
    assert.equal(await world.time.until("NTP 跳变下任务完成", () => outcomeOf(world, task)), "completed");
    for (const restore of restores) restore();
    assert.equal(world.executions.length, 2);
  } finally {
    await world.close();
  }
});

test("DST 固定场景：手机与大脑遭遇静默半开 TCP 黑洞后，经看门狗/心跳/租约自动恢复且命令不重复执行", async () => {
  const { world, addAgent } = await setUp({ seed: 7777, nodes: ["node-1", "node-2"] });
  try {
    const agent = await addAgent();
    const first = world.submit(agent, "500 first");
    assert.equal(await world.time.until("首个任务完成", () => outcomeOf(world, first)), "completed");

    // 同时对 phone↔gateway 和 brain↔gateway 注入静默半开黑洞（无 RST/FIN）
    const task = world.submit(agent, "3000 through-blackhole", first.conversationId);
    await world.time.advance(500);
    const bhPhone = world.inject({ kind: "blackhole", between: ["phone", "gateway"], forMs: 25_000 });
    const bhBrain = world.inject({ kind: "blackhole", between: ["brain", "gateway"], forMs: 90_000 });
    await world.time.finish("黑洞恢复", Promise.all([bhPhone, bhBrain]));

    const outcome = await world.time.until("黑洞恢复后任务有结局", () => outcomeOf(world, task), 20 * MINUTE);
    assert.ok(SETTLED.includes(outcome), `意外结局: ${outcome}`);

    // 恢复后新任务正常完成
    const tail = world.submit(agent, "500 post-blackhole", first.conversationId);
    assert.equal(await world.time.until("恢复后新任务完成", () => outcomeOf(world, tail)), "completed");
  } finally {
    await world.close();
  }
});

const DST_NTP_TARGETS = ["orchestrator", "phone", "laptop", "node-1", "node-2"] as const;
const DST_CRASH_TARGETS = ["gateway", "orchestrator", "metadata", "node-1", "node-2", "phone", "laptop", "brain"] as const;
const DST_LINKS: readonly (readonly [string, string])[] = [
  ["phone", "gateway"],
  ["laptop", "gateway"],
  ["brain", "gateway"],
  ["orchestrator", "gateway"],
  ["node-1", "orchestrator"],
  ["node-2", "orchestrator"],
];

const dstDuration = fc.constantFrom(500, 5_000, 25_000, 95_000);
const dstFault: fc.Arbitrary<Fault> = fc.oneof(
  {
    weight: 2,
    arbitrary: fc.record({
      kind: fc.constant("ntp_jump" as const),
      target: fc.constantFrom(...DST_NTP_TARGETS),
      deltaMs: fc.constantFrom(-2 * 60 * MINUTE, -30 * MINUTE, 30 * MINUTE, 2 * 60 * MINUTE),
      forMs: dstDuration,
    }),
  },
  {
    weight: 2,
    arbitrary: fc.record({
      kind: fc.constant("blackhole" as const),
      between: fc.constantFrom(...DST_LINKS),
      forMs: dstDuration,
    }),
  },
  {
    weight: 2,
    arbitrary: fc.record({
      kind: fc.constantFrom("partition" as const, "cut" as const),
      between: fc.constantFrom(...DST_LINKS),
      forMs: dstDuration,
    }),
  },
  {
    weight: 2,
    arbitrary: fc.record({
      kind: fc.constant("crash" as const),
      target: fc.constantFrom(...DST_CRASH_TARGETS),
      forMs: dstDuration,
    }),
  },
  {
    weight: 1,
    arbitrary: fc.record({
      kind: fc.constantFrom("power_off" as const, "isolate" as const),
      node: fc.constantFrom("node-1", "node-2"),
      forMs: dstDuration,
    }),
  },
);

type DstAction =
  | Fault
  | { readonly kind: "task"; readonly agent: number; readonly ms: number }
  | { readonly kind: "stop"; readonly taskIndex: number };

const dstAction: fc.Arbitrary<DstAction> = fc.oneof(
  { weight: 4, arbitrary: dstFault },
  {
    weight: 2,
    arbitrary: fc.record({
      kind: fc.constant("task" as const),
      agent: fc.nat(1),
      ms: fc.constantFrom(200, 3_000, 25_000),
    }),
  },
  {
    weight: 1,
    arbitrary: fc.record({
      kind: fc.constant("stop" as const),
      taskIndex: fc.nat(16),
    }),
  },
);

const dstScenario = fc.record({
  seed: fc.nat(),
  steps: fc.array(
    fc.record({
      afterMs: fc.constantFrom(0, 100, 1_500, 8_000, 30_000),
      do: dstAction,
    }),
    { minLength: 4, maxLength: 14, size: "max" },
  ),
});

test("DST 全链路长程随机探索：NTP 跳变、半开黑洞、分区、崩溃、断电与中途停止交错下满足全部安全与收敛不变量", async () => {
  await checkProperty(
    fc.asyncProperty(dstScenario, async ({ seed, steps }) => {
      const { world, addAgent } = await setUp({ seed, nodes: ["node-1", "node-2"] });
      try {
        const agents = [await addAgent(), await addAgent()];
        const tasks: TaskRef[] = [];
        const recoveries: Promise<void>[] = [];
        const submit = (agentIdx: number, ms: number): TaskRef => {
          const task = world.submit(agents[agentIdx]!, `${ms} dst-${tasks.length}`);
          tasks.push(task);
          return task;
        };

        submit(0, 2_000);
        for (const { afterMs, do: action } of steps) {
          await world.time.advance(afterMs);
          if (action.kind === "task") {
            if (world.phone.current) submit(action.agent, action.ms);
          } else if (action.kind === "stop") {
            if (tasks.length > 0 && world.phone.current) {
              world.stop(tasks[action.taskIndex % tasks.length]!);
            }
          } else {
            recoveries.push(world.inject(action));
          }
        }

        await world.time.finish("全部故障恢复", Promise.all(recoveries));
        for (const task of tasks) {
          const outcome = await world.time.until(
            `DST ${task.runId} 收敛到终局`,
            () => outcomeOf(world, task),
            30 * MINUTE,
          );
          assert.ok(SETTLED.includes(outcome), outcome);
        }

        // 故障全部恢复后，两个 Agent 均可正常接收并完成新任务
        await world.time.advance(2 * MINUTE);
        const post = [submit(0, 400), submit(1, 400)];
        for (const task of post) {
          assert.equal(
            await world.time.until(`恢复后 ${task.runId} 完成`, () => outcomeOf(world, task)),
            "completed",
          );
        }
      } finally {
        await world.close();
      }
    }),
    6,
  );
});
