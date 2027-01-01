/** 全 mock 世界里的一次运行：任何时刻都须成立的性质，以及随机的任务与故障。 */
import assert from "node:assert/strict";

import * as fc from "fast-check";

import { startSimulation, type Fault, type Simulation, type SimulationOptions, type TaskRef } from "@starlink/simulation";

export const MINUTE = 60_000;
const IDLE_MS = 2 * MINUTE;
export const RETENTION_MS = 20 * MINUTE;

const SETTLED = ["completed", "failed", "interrupted", "unknown", "needs_user_confirmation"];
export const outcomeOf = (world: Simulation, task: TaskRef): string | null => {
  const reply = world.replyOnPhone(task);
  return reply?.kind === "assistant_message" && SETTLED.includes(reply.status) ? reply.status : null;
};

/** 每个时刻都检查；返回值给出至今看到的情况。 */
const watchInvariants = (world: Simulation) => {
  const unboundAt = new Map<string, number>();
  const dataOf = (agentId: string): number =>
    [...world.objects].filter((key) => key.startsWith(`brains/${agentId}/`)).length;
  const hadData = new Map<string, number>();
  world.time.onQuiet = () => {
    const started = world.executions.map(({ command }) => command);
    assert.equal(new Set(started).size, started.length, "同一条命令执行了两次");

    const claiming = world.vmia
      .running()
      .filter(({ host }) => host?.current()?.canClaimEffects())
      .map(({ session }) => session);
    assert.equal(new Set(claiming).size, claiming.length, "同一台 Agent 有两个大脑能产生副作用");

    for (const [agentId, before] of hadData) {
      const unbound = unboundAt.get(agentId);
      if (unbound === undefined || world.time.nowMs < unbound + RETENTION_MS) {
        assert.ok(dataOf(agentId) >= before, `${agentId} 的数据被提前删除`);
      }
    }
    for (const { session } of world.vmia.running()) hadData.set(session, dataOf(session));
  };
  return { markUnbound: (agentId: string) => void unboundAt.set(agentId, world.time.nowMs), dataOf };
};

export const setUp = async (opts: Parameters<typeof startSimulation>[0] = {}) => {
  const world = await startSimulation({ idleMs: IDLE_MS, dataRetentionMs: RETENTION_MS, ...opts });
  const watched = watchInvariants(world);
  const { machineId } = await world.addMachine("laptop");
  const addAgent = async (): Promise<string> => {
    const agentId = await world.createAgent();
    await world.bind(agentId, machineId);
    return agentId;
  };
  return { world, addAgent, ...watched };
};

const PROCESSES = ["gateway", "orchestrator", "metadata", "node-1", "node-2", "phone", "laptop", "brain"];
const LINKS: readonly (readonly [string, string])[] = [
  ["phone", "gateway"],
  ["laptop", "gateway"],
  ["brain", "gateway"],
  ["orchestrator", "gateway"],
  ["node-1", "orchestrator"],
  ["node-2", "orchestrator"],
  ["orchestrator", "metadata"],
];
/** 覆盖短暂抖动，也覆盖各处的超时与租约。 */
const duration = fc.constantFrom(200, 3_000, 20_000, 100_000, 300_000);
const fault: fc.Arbitrary<Fault> = fc.oneof(
  fc.record({ kind: fc.constant("crash" as const), target: fc.constantFrom(...PROCESSES), forMs: duration }),
  fc.record({ kind: fc.constantFrom("power_off" as const, "isolate" as const), node: fc.constantFrom("node-1", "node-2"), forMs: duration }),
  fc.record({ kind: fc.constantFrom("partition" as const, "cut" as const), between: fc.constantFrom(...LINKS), forMs: duration }),
);
const step = fc.record({
  /** 距上一步多久。 */
  afterMs: fc.constantFrom(0, 50, 1_000, 5_000, 30_000),
  do: fc.oneof(
    { weight: 3, arbitrary: fault },
    { weight: 2, arbitrary: fc.record({ kind: fc.constant("task" as const), agent: fc.nat(1), ms: fc.constantFrom(0, 2_000, 30_000) }) },
  ),
});

export interface Scenario {
  /** 决定网络延迟与重试的错开。 */
  readonly seed: number;
  readonly steps: readonly {
    readonly afterMs: number;
    readonly do: Fault | { readonly kind: "task"; readonly agent: number; readonly ms: number };
  }[];
}

export const scenario: fc.Arbitrary<Scenario> = fc.record({
  seed: fc.nat(),
  steps: fc.array(step, { minLength: 3, maxLength: 12, size: "max" }),
});

export const runScenario = async (
  { seed, steps }: Scenario,
  opts: Pick<SimulationOptions, "onNotice"> = {},
): Promise<void> => {
  const { world, addAgent } = await setUp({ ...opts, seed, nodes: ["node-1", "node-2"] });
  const agents = [await addAgent(), await addAgent()];
  const tasks: TaskRef[] = [];
  const recoveries: Promise<void>[] = [];
  const submit = (agent: number, ms: number): TaskRef => {
    const task = world.submit(agents[agent]!, `${ms} task-${tasks.length}`);
    tasks.push(task);
    return task;
  };
  submit(0, 2_000);
  for (const { afterMs, do: action } of steps) {
    await world.time.advance(afterMs);
    if (action.kind !== "task") recoveries.push(world.inject(action));
    else if (world.phone.current) submit(action.agent, action.ms);
  }
  await world.time.finish("故障恢复", Promise.all(recoveries));
  for (const task of tasks) {
    const outcome = await world.time.until(`${task.runId} 有结局`, () => outcomeOf(world, task), 30 * MINUTE);
    assert.ok(SETTLED.includes(outcome), outcome);
  }
  // 全部恢复之后，新任务照常完成。
  await world.time.advance(2 * MINUTE);
  const last = [submit(0, 500), submit(1, 500)];
  for (const task of last) {
    assert.equal(await world.time.until("恢复后的任务", () => outcomeOf(world, task)), "completed");
  }
  await world.close();
};
