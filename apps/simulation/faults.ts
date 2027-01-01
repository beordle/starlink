/** 故障注入：每种故障都会自行恢复，恢复之后系统应当自己接着做完所有的事。 */
import type { Timers } from "@starlink/platform";

import type { SimulatedNetwork } from "./network.ts";
import type { SimulatedProcess } from "./process.ts";
import type { SimulatedVmia } from "./vmia.ts";

type AnyProcess = SimulatedProcess<{ readonly close: () => Promise<void> }>;

/** `brain` 指当时正在运行的某个大脑；没有就什么也不发生。 */
export type Fault =
  | { readonly kind: "crash"; readonly target: string; readonly forMs: number }
  /** `isolate`：整台节点断网，上面的大脑也一样，但都还活着。 */
  | { readonly kind: "power_off" | "isolate"; readonly node: string; readonly forMs: number }
  | { readonly kind: "partition" | "cut"; readonly between: readonly [string, string]; readonly forMs: number };

export const makeFaultInjector = ({
  timers,
  network,
  processes,
  nodes,
  vmia,
}: {
  readonly timers: Timers;
  readonly network: SimulatedNetwork;
  readonly processes: ReadonlyMap<string, AnyProcess>;
  readonly nodes: readonly AnyProcess[];
  readonly vmia: SimulatedVmia;
}) => {
  const resolve = (name: string): string | null => {
    if (name !== "brain") return name;
    const launchId = vmia.running()[0]?.launchId;
    return launchId === undefined ? null : `brain-${launchId}`;
  };
  const restartLater = async (process: AnyProcess, ms: number): Promise<void> => {
    if (!process.current) return; // 还没从上一次崩溃中恢复。
    process.crash();
    await timers.sleep(ms);
    await process.start();
  };

  /** 恢复之后兑现。 */
  return async (fault: Fault): Promise<void> => {
    switch (fault.kind) {
      case "crash": {
        if (fault.target === "brain") {
          const brain = vmia.running()[0];
          if (brain) vmia.crash(brain.launchId); // 编排方会重新启动它。
          return;
        }
        return restartLater(processes.get(fault.target)!, fault.forMs);
      }
      case "power_off": {
        vmia.powerOff(fault.node);
        return restartLater(nodes.find(({ name }) => name === fault.node)!, fault.forMs);
      }
      case "isolate": {
        const inside = [
          fault.node,
          ...vmia.running().filter(({ node }) => node === fault.node).map(({ launchId }) => `brain-${launchId}`),
        ];
        const heals = inside.flatMap((a) =>
          ["orchestrator", "gateway", "metadata"].map((b) => network.partition(a, b)),
        );
        await timers.sleep(fault.forMs);
        for (const heal of heals) heal();
        return;
      }
      case "cut":
      case "partition": {
        const [a, b] = fault.between.map(resolve);
        if (!a || !b) return;
        if (fault.kind === "cut") return network.cut(a, b);
        const heal = network.partition(a, b);
        await timers.sleep(fault.forMs);
        heal();
      }
    }
  };
};
