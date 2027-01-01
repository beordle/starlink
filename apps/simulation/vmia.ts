/**
 * vmia 的替身：大脑（生产的宿主机代码）在本进程里运行，数据按会话保存。
 *
 * 与真实的 cloudfs 一样，打开会话要经过元数据服务：新的一次打开会让先前的任期失效。旧大脑若还活着
 * （节点失联），可以继续运行，但它此后写的都不算数，而且一写盘就会停下。
 */
import * as fs from "node:fs";
import * as path from "node:path";

import { runCloudHost, type CloudHostHandle } from "@starlink/agent-host-runtime";
import type { BrainSecrets } from "@starlink/gateway-contracts";
import { makeMemoryHostKeyStore } from "@starlink/gateway-testkit/enrolledHost";
import type { PlatformLayer, Timers } from "@starlink/platform";
import type { BrainRunner } from "@starlink/vmia-node";

import { ENGINE } from "./engine.ts";
import type { SimulatedNetwork } from "./network.ts";
import { Disk } from "./process.ts";

/** 真实启动约 4 秒。 */
const BOOT_MS = 4_000;
const STOP_GRACE_MS = 60_000;
/** 多久查看一次旧大脑写过盘没有。 */
const FENCE_CHECK_MS = 50;

export interface SimulatedBrain {
  readonly launchId: string;
  readonly node: string;
  readonly session: string;
  host: CloudHostHandle | null;
  /** 数据所在的目录；打开会话之前为 `null`。 */
  dataDir: string | null;
  state: "running" | "exited";
}

export class SimulatedVmia {
  private readonly opts: {
    readonly dir: string;
    readonly gatewayUrl: string;
    readonly network: SimulatedNetwork;
    readonly timers: Timers;
    readonly platformOf: (name: string) => PlatformLayer;
    /** 对象存储；每次打开会话写入一个对象，供检验数据何时被删除。 */
    readonly objects: Set<string>;
    readonly onNotice: (from: string, notice: { readonly code: string; readonly message: string }) => void;
  };
  private readonly brains = new Map<string, SimulatedBrain>();
  private readonly disks = new Map<string, Disk>();
  private readonly ending = new Set<Promise<void>>();

  constructor(opts: SimulatedVmia["opts"]) {
    this.opts = opts;
  }

  /** 节点上确有进程的大脑。 */
  running(): readonly SimulatedBrain[] {
    return [...this.brains.values()].filter(({ state }) => state === "running");
  }

  /** 大脑的进程突然退出，节点程序还在。 */
  crash(launchId: string): void {
    const brain = this.brains.get(launchId);
    if (brain?.state !== "running") return;
    brain.state = "exited";
    this.kill(brain);
  }

  /** 整台节点断电：上面的大脑都没有了，而且没有人记得它们。 */
  powerOff(node: string): void {
    for (const [launchId, brain] of this.brains) {
      if (brain.node !== node) continue;
      this.crash(launchId);
      this.brains.delete(launchId);
    }
  }

  /** 供 `node` 的节点程序使用；节点程序重启后仍能看到原来的大脑。 */
  node(node: string): BrainRunner {
    return {
      list: () =>
        [...this.brains.values()]
          .filter((brain) => brain.node === node)
          .map(({ launchId, state }) => ({ launchId, state })),
      start: async ({ launchId, dataSession }, fetchSecrets) => {
        const brain: SimulatedBrain = { launchId, node, session: dataSession, host: null, dataDir: null, state: "running" };
        this.brains.set(launchId, brain);
        try {
          await this.boot(brain, await fetchSecrets());
        } catch (err) {
          brain.state = "exited";
          throw err;
        }
      },
      stop: async (launchId) => {
        const brain = this.brains.get(launchId)!;
        if (!brain.host) throw new Error(`${launchId} is still starting`);
        // 与 `bin.ts` 收到 SIGTERM 时相同：先排空，限期内排不空就直接结束。
        await this.opts.timers
          .within(STOP_GRACE_MS, async (signal) => {
            const expired = new Promise<void>((resolve) => signal.addEventListener("abort", () => resolve()));
            await Promise.race([brain.host!.drain().catch(() => {}), expired]);
          })
          .catch(() => {});
        if (brain.state === "running") await brain.host.close();
        brain.state = "exited";
      },
      forget: (launchId) => {
        if (this.brains.get(launchId)?.state === "running") throw new Error(`${launchId} is still running`);
        this.brains.delete(launchId);
      },
    };
  }

  async close(): Promise<void> {
    for (const { launchId } of this.running()) this.crash(launchId);
    await Promise.all(this.ending);
  }

  private async boot(brain: SimulatedBrain, secrets: BrainSecrets): Promise<void> {
    const { opts } = this;
    const { launchId, session } = brain;
    const name = `brain-${launchId}`;
    await opts.timers.sleep(BOOT_MS);
    const { metadataUrl, metadataToken, prefix } = secrets.storage;
    const res = await opts.network.endpoint(name).fetch(`${metadataUrl}/sessions/${session}/open`, {
      method: "POST",
      headers: { Authorization: `Bearer ${metadataToken}` },
      body: "{}",
    });
    if (!res.ok) throw new Error(`Cannot open the brain's data: ${res.status} ${await res.text()}`);
    if (brain.state !== "running") return; // 等待期间节点断电了。

    let disk = this.disks.get(session);
    if (!disk) this.disks.set(session, (disk = new Disk(path.join(opts.dir, session))));
    // 旧大脑还在时，新大脑从这一刻的内容开始，两边各写各的。
    const older = this.running().find(({ dataDir }) => dataDir === disk.dir);
    if (older) {
      disk.freeze();
      this.fence(older);
    }
    brain.dataDir = disk.dir;
    opts.objects.add(`${prefix}/${session}/${launchId}`);
    brain.host = runCloudHost({
      gatewayUrl: opts.gatewayUrl,
      dbPath: path.join(brain.dataDir, "host.sqlite"),
      workspaceDir: path.join(brain.dataDir, "state"),
      keyStore: makeMemoryHostKeyStore(),
      readLaunchGrant: async () => secrets.launchGrant,
      executeOnMachine: { codexPath: ENGINE },
      acpCommand: ENGINE,
      acpArgs: ["acp"],
      platform: opts.platformOf(name),
      onNotice: (notice) => opts.onNotice(name, notice),
    });
  }

  /** 旧大脑下一次写盘会得到“任期已失效”，随即停下。 */
  private fence(brain: SimulatedBrain): void {
    const wal = path.join(brain.dataDir!, "host.sqlite-wal");
    const written = (): string => {
      const stat = fs.statSync(wal, { bigint: true, throwIfNoEntry: false });
      return `${stat?.size}/${stat?.mtimeNs}`;
    };
    const before = written();
    const cancel = this.opts.timers.every(FENCE_CHECK_MS, () => {
      if (brain.state === "running" && written() === before) return;
      cancel();
      this.crash(brain.launchId);
    });
  }

  private kill({ launchId, session, host, dataDir }: SimulatedBrain): void {
    this.opts.network.kill(`brain-${launchId}`);
    if (!host) return;
    const disk = this.disks.get(session)!;
    if (disk.dir === dataDir) disk.freeze();
    const ended = host.close().catch(() => {});
    this.ending.add(ended);
    void ended.finally(() => this.ending.delete(ended));
  }
}
