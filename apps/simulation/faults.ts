/** 故障注入：每种故障都会自行恢复，恢复之后系统应当自己接着做完所有的事。 */
import type { Timers } from "@starlink/platform";

import type { SimulatedNetwork } from "./network.ts";
import type { SimulatedProcess } from "./process.ts";
import type { VirtualTime } from "./virtualTime.ts";
import type { SimulatedVmia } from "./vmia.ts";

type AnyProcess = SimulatedProcess<{ readonly close: () => Promise<void> }>;

/** `brain` 指当时正在运行的某个大脑；没有就什么也不发生。 */
export type Fault =
  | { readonly kind: "crash"; readonly target: string; readonly forMs: number }
  /** `drain`：触发指定网关副本优雅摘流（发送 SOUTH_DRAIN 并进入截止线），随后重启恢复。 */
  | { readonly kind: "drain"; readonly target: "gateway" | "gateway-2"; readonly forMs: number }
  /** `isolate`：整台节点断网，上面的大脑也一样，但都还活着。 */
  | { readonly kind: "power_off" | "isolate"; readonly node: string; readonly forMs: number }
  | {
      readonly kind: "partition" | "cut" | "blackhole";
      readonly between: readonly [string, string];
      readonly forMs: number;
    }
  /** `ntp_jump`：单进程墙钟突然前跳或回拨 `deltaMs`，单调时钟不受影响。 */
  | {
      readonly kind: "ntp_jump";
      readonly target: string;
      readonly deltaMs: number;
      readonly forMs: number;
    };

export const makeFaultInjector = ({
  time,
  timers,
  network,
  processes,
  nodes,
  vmia,
  drainGateway,
}: {
  readonly time: VirtualTime;
  readonly timers: Timers;
  readonly network: SimulatedNetwork;
  readonly processes: ReadonlyMap<string, AnyProcess>;
  readonly nodes: readonly AnyProcess[];
  readonly vmia: SimulatedVmia;
  readonly drainGateway?: (target: "gateway" | "gateway-2") => void;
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
        const proc = processes.get(fault.target);
        if (!proc) return;
        return restartLater(proc, fault.forMs);
      }
      case "drain": {
        const proc = processes.get(fault.target);
        if (!proc?.current) return;
        drainGateway?.(fault.target);
        await timers.sleep(fault.forMs);
        // 摘流结束后滚动重启该副本，恢复为全新健康 Pod。
        await proc.stop();
        await proc.start();
        return;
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
        const controlPeers = ["orchestrator", "gateway", "metadata"];
        if (processes.has("gateway-2")) controlPeers.push("gateway-2");
        const heals = inside.flatMap((a) => controlPeers.map((b) => network.partition(a, b)));
        await timers.sleep(fault.forMs);
        for (const heal of heals) heal();
        return;
      }
      case "cut":
      case "partition":
      case "blackhole": {
        const [a, b] = fault.between.map(resolve);
        if (!a || !b) return;
        if (fault.kind === "cut") return network.cut(a, b);
        const heal = fault.kind === "blackhole" ? network.blackhole(a, b) : network.partition(a, b);
        await timers.sleep(fault.forMs);
        heal();
        return;
      }
      case "ntp_jump": {
        const target = resolve(fault.target);
        if (!target) return;
        const restore = time.shiftWallClock(target, fault.deltaMs);
        await timers.sleep(fault.forMs);
        restore();
      }
    }
  };
};
