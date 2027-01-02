/**
 * 一次启动对应一个 cgroup（规范 §6.7 第 6 点）。
 *
 * “大脑是否还在运行”只看 cgroup 里有没有进程：`vmia stop` 的返回值和 `vmia ps` 都可能与实际不符，
 * 而进程无论怎样派生或换父进程，都离不开自己的 cgroup。节点程序重启后也靠它认出原来的大脑。
 */
import * as fs from "node:fs";
import * as path from "node:path";
import { setTimeout as sleep } from "node:timers/promises";

const CGROUP2_MAGIC = 0x63677270;
const POLL_MS = 50;
const CGROUP_NAME = /^[A-Za-z0-9_-]{1,64}$/;

function assertCgroupName(name: string): void {
  if (!CGROUP_NAME.test(name)) {
    throw new Error(`Invalid cgroup launch id "${name}"`);
  }
}

export class BrainCgroups {
  private readonly root: string;
  private readonly memoryMaxBytes: number | undefined;

  /** `root` 是 cgroup v2 中专供大脑使用的一层；不存在时建立。 */
  constructor(root: string, memoryMaxBytes?: number) {
    this.root = root;
    this.memoryMaxBytes = memoryMaxBytes;
    fs.mkdirSync(root, { recursive: true });
    if (fs.statfsSync(root).type !== CGROUP2_MAGIC) {
      throw new Error(`${root} is not on a cgroup v2 file system`);
    }
    if (memoryMaxBytes !== undefined) {
      fs.writeFileSync(path.join(path.dirname(root), "cgroup.subtree_control"), "+memory");
      fs.writeFileSync(path.join(root, "cgroup.subtree_control"), "+memory");
    }
  }

  list(): string[] {
    return fs
      .readdirSync(this.root, { withFileTypes: true })
      .filter((entry) => entry.isDirectory())
      .map((entry) => entry.name);
  }

  /** 已存在时报错：同一次启动不能运行两遍。 */
  create(name: string): void {
    assertCgroupName(name);
    const dir = path.join(this.root, name);
    fs.mkdirSync(dir);
    if (this.memoryMaxBytes !== undefined) {
      fs.writeFileSync(path.join(dir, "memory.max"), String(this.memoryMaxBytes));
      // 只被杀掉一部分进程的大脑既不能工作，也不会结束。
      fs.writeFileSync(path.join(dir, "memory.oom.group"), "1");
    }
  }

  remove(name: string): void {
    assertCgroupName(name);
    fs.rmdirSync(path.join(this.root, name));
  }

  /** 把自己的进程号写进这个文件，就进入了这个 cgroup。 */
  procsFile(name: string): string {
    assertCgroupName(name);
    return path.join(this.root, name, "cgroup.procs");
  }

  isPopulated(name: string): boolean {
    assertCgroupName(name);
    return /^populated 1$/m.test(fs.readFileSync(path.join(this.root, name, "cgroup.events"), "utf8"));
  }

  /** 请最上层的进程自行退出；限期内没有退完就全部强制结束。返回时确已没有进程。 */
  async stop(name: string, graceMs: number, killTimeoutMs: number): Promise<void> {
    assertCgroupName(name);
    for (const pid of this.topmostProcesses(name)) {
      try {
        process.kill(pid, "SIGTERM");
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code !== "ESRCH") throw err;
      }
    }
    if (await this.emptiedWithin(name, graceMs)) return;
    fs.writeFileSync(path.join(this.root, name, "cgroup.kill"), "1");
    if (await this.emptiedWithin(name, killTimeoutMs)) return;
    throw new Error(`Processes of ${name} are still there after cgroup.kill`);
  }

  private topmostProcesses(name: string): number[] {
    const pids = fs
      .readFileSync(this.procsFile(name), "utf8")
      .split("\n")
      .filter(Boolean)
      .map(Number);
    const members = new Set(pids);
    return pids.filter((pid) => {
      const parent = parentOf(pid);
      return parent !== null && !members.has(parent);
    });
  }

  private async emptiedWithin(name: string, ms: number): Promise<boolean> {
    const deadline = performance.now() + ms;
    while (this.isPopulated(name)) {
      if (performance.now() >= deadline) return false;
      await sleep(POLL_MS);
    }
    return true;
  }
}

function parentOf(pid: number): number | null {
  try {
    return Number(/^PPid:\s*(\d+)$/m.exec(fs.readFileSync(`/proc/${pid}/status`, "utf8"))?.[1]);
  } catch {
    return null; // 刚刚退出。
  }
}
