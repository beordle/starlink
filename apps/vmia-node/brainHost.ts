/**
 * 在这个节点上启动、认出和结束大脑（规范 §6.7 第 6 点）。唯一调用 vmia 的地方。
 *
 * 节点不另存“哪些大脑在运行”：每次启动有自己的 cgroup，运行中、已退出都从那里读出。
 * 因此节点程序可以随时重启或升级，大脑不受影响。
 */
import { spawn } from "node:child_process";
import { once } from "node:events";
import * as fs from "node:fs";
import * as path from "node:path";
import { setTimeout as sleep } from "node:timers/promises";

import { BrainCgroups } from "./cgroup.ts";
import { applyBrainFirewall } from "./firewall.ts";

const TMPFS_MAGIC = 0x01021994;
const LAUNCH_ID = /^[A-Za-z0-9_-]{1,64}$/;
const IMAGE_DIGEST = /^[0-9a-f]{64}$/;
const DEFAULT_STOP_GRACE_MS = 60_000;
const KILL_TIMEOUT_MS = 10_000;

export interface BrainHostOptions {
  readonly vmiaPath: string;
  readonly gatewayUrl: string;
  /** 每个大脑镜像是其中一个以 SHA-256 摘要命名的根文件系统，放入之后不再修改。 */
  readonly imagesDir: string;
  /** 本机磁盘：cloudfs 的工作区、vmia 的翻译缓存与日志，丢失无妨。 */
  readonly workDir: string;
  /** 必须是 tmpfs：启动授权、密钥与存储凭据只能存在于内存。 */
  readonly secretsDir: string;
  /** cgroup v2 中专供大脑使用的一层，例如 `/sys/fs/cgroup/starlink-brains`。 */
  readonly cgroupRoot: string;
  /** 每个大脑一个系统用户，从这一段里分配。 */
  readonly uidBase: number;
  readonly uidCount: number;
  /** 大脑只能访问公网；这里列出例外，形如 `10.0.0.5:443`，见 `firewall.ts`。 */
  readonly allowedInternalEndpoints: readonly string[];
  readonly storage: {
    readonly metadataUrl: string;
    readonly objectsUrl: string;
    readonly region: string;
    readonly prefix: string;
  };
  /** 大脑数据在本机最多占用的磁盘，写法同 vmia，例如 `2G`。 */
  readonly localDataLimit: string;
  readonly memoryMaxBytes?: number;
  readonly stopGraceMs?: number;
}

export interface BrainLaunch {
  readonly launchId: string;
  /** 大脑数据所在的 cloudfs 会话；同一台 Agent 始终相同。 */
  readonly dataSession: string;
  readonly imageDigest: string;
}

export interface BrainSecrets {
  /** 网关签发的一次性启动授权（§6.6 第 4 点）。 */
  readonly launchGrant: string;
  readonly storage: {
    readonly metadataToken: string;
    readonly accessKey: string;
    readonly secretKey: string;
    readonly sessionToken?: string;
  };
  /** 模型凭据，以环境变量交给引擎。 */
  readonly engineEnv: Readonly<Record<string, string>>;
}

export interface ObservedBrain {
  readonly launchId: string;
  /** `exited`：这次启动的进程确已全部退出，而且不会再有。 */
  readonly state: "running" | "exited";
}

export class BrainHost {
  private readonly opts: BrainHostOptions;
  private readonly cgroups: BrainCgroups;
  /** 正在准备的启动；它们的 cgroup 还是空的，不能当作已退出。 */
  private readonly starting = new Set<string>();

  /** 网络限制生效之后才能启动大脑。 */
  static async open(opts: BrainHostOptions): Promise<BrainHost> {
    await applyBrainFirewall({ ...opts, allow: opts.allowedInternalEndpoints });
    return new BrainHost(opts);
  }

  private constructor(opts: BrainHostOptions) {
    for (const dir of [opts.workDir, opts.secretsDir]) {
      fs.mkdirSync(dir, { recursive: true, mode: 0o711 });
    }
    if (fs.statfsSync(opts.secretsDir).type !== TMPFS_MAGIC) {
      throw new Error(`${opts.secretsDir} is not on tmpfs`);
    }
    this.opts = opts;
    this.cgroups = new BrainCgroups(opts.cgroupRoot, opts.memoryMaxBytes);
    // 整台机器重启后 cgroup 都没有了，磁盘上还留着当时的目录。
    const known = new Set(this.cgroups.list());
    for (const name of fs.readdirSync(opts.workDir)) {
      if (!known.has(name)) fs.rmSync(path.join(opts.workDir, name), { recursive: true });
    }
  }

  list(): ObservedBrain[] {
    return this.cgroups.list().map((launchId) => ({
      launchId,
      state:
        this.starting.has(launchId) || this.cgroups.isPopulated(launchId) ? "running" : "exited",
    }));
  }

  /**
   * 启动一次。`secrets` 在目录准备好之后才调用，因为启动授权很快过期。
   * 失败时抛出，这次启动随即成为 `exited`；同一 `launchId` 不能再启动。
   */
  async start(launch: BrainLaunch, secrets: () => Promise<BrainSecrets>): Promise<void> {
    const { launchId } = launch;
    if (!LAUNCH_ID.test(launchId)) throw new Error(`Invalid launch id "${launchId}"`);
    if (!IMAGE_DIGEST.test(launch.imageDigest)) throw new Error("Invalid image digest");
    const image = path.join(this.opts.imagesDir, launch.imageDigest);

    this.cgroups.create(launchId);
    this.starting.add(launchId);
    try {
      if (!fs.existsSync(image)) throw new Error(`Image ${launch.imageDigest} is not on this node`);
      const dirs = this.prepareDirectories(launch);
      await this.run(launchId, image, dirs, await secrets());
    } finally {
      this.starting.delete(launchId);
    }
  }

  /** 结束一次启动，返回时确已没有进程。宿主机收到 SIGTERM 后先排空再退出。 */
  async stop(launchId: string): Promise<void> {
    if (this.starting.has(launchId)) throw new Error(`${launchId} is still starting`);
    await this.cgroups.stop(
      launchId,
      this.opts.stopGraceMs ?? DEFAULT_STOP_GRACE_MS,
      KILL_TIMEOUT_MS,
    );
    fs.rmSync(path.join(this.opts.secretsDir, launchId), { recursive: true, force: true });
  }

  /** 编排方已经记下 `exited` 之后，删除这次启动留下的东西。cgroup 最后删，中断后可以重来。 */
  forget(launchId: string): void {
    if (this.starting.has(launchId) || this.cgroups.isPopulated(launchId)) {
      throw new Error(`${launchId} is still running`);
    }
    for (const dir of [this.opts.secretsDir, this.opts.workDir]) {
      fs.rmSync(path.join(dir, launchId), { recursive: true, force: true });
    }
    this.cgroups.remove(launchId);
  }

  logFile(launchId: string): string {
    return path.join(this.opts.workDir, launchId, "log");
  }

  private prepareDirectories(launch: BrainLaunch) {
    const secrets = path.join(this.opts.secretsDir, launch.launchId);
    const work = path.join(this.opts.workDir, launch.launchId);
    const uid = this.freeUid();
    const own = (dir: string): string => {
      fs.mkdirSync(dir, { mode: 0o700 });
      fs.chownSync(dir, uid, uid);
      return dir;
    };
    // 工作目录的属主就是用户号的分配记录；从挑选到建好没有让出过执行权。
    own(work);
    own(secrets);
    const store = own(path.join(work, "data"));
    const { metadataUrl, objectsUrl, region, prefix } = this.opts.storage;
    const storageCredentials = path.join(secrets, "storage");
    fs.writeFileSync(
      path.join(store, "remote"),
      [
        `session ${launch.dataSession}`,
        `metadata ${metadataUrl}`,
        `objects ${objectsUrl}`,
        `prefix ${prefix}`,
        `region ${region}`,
        `credentials ${storageCredentials}`,
        "",
      ].join("\n"),
    );
    return {
      uid,
      store,
      storageCredentials,
      vmiaHome: own(path.join(work, "vmia")),
      /** 客体只看得到这一个目录，看不到存储凭据。 */
      guestSecrets: own(path.join(secrets, "guest")),
    };
  }

  private freeUid(): number {
    const { workDir, uidBase, uidCount } = this.opts;
    const used = new Set(
      fs.readdirSync(workDir).map((name) => fs.statSync(path.join(workDir, name)).uid),
    );
    for (let uid = uidBase; uid < uidBase + uidCount; uid++) if (!used.has(uid)) return uid;
    throw new Error("No free uid: this node runs as many brains as it may");
  }

  private async run(
    launchId: string,
    image: string,
    dirs: ReturnType<BrainHost["prepareDirectories"]>,
    secrets: BrainSecrets,
  ): Promise<void> {
    const { uid } = dirs;
    const writeSecret = (file: string, text: string): void => {
      fs.writeFileSync(file, text, { mode: 0o400 });
      fs.chownSync(file, uid, uid);
    };
    const { accessKey, secretKey, sessionToken, metadataToken } = secrets.storage;
    writeSecret(
      dirs.storageCredentials,
      [
        `access-key ${accessKey}`,
        `secret-key ${secretKey}`,
        ...(sessionToken ? [`session-token ${sessionToken}`] : []),
        `metadata-token ${metadataToken}`,
        "",
      ].join("\n"),
    );
    writeSecret(path.join(dirs.guestSecrets, "grant"), secrets.launchGrant);

    const vmia = [
      this.opts.vmiaPath,
      "run",
      "--root",
      `${image}:ro`,
      "-v",
      `${dirs.store}:/data:cloudfs=${this.opts.localDataLimit}`,
      "-v",
      `${dirs.guestSecrets}:/run/starlink`,
      // 只写名字，值从环境取：命令行对节点上所有用户可见。
      ...Object.keys(secrets.engineEnv).flatMap((name) => ["-e", name]),
      "/brain",
      "--gateway",
      this.opts.gatewayUrl,
    ];
    const log = fs.openSync(this.logFile(launchId), "a", 0o600);
    try {
      // 先进入 cgroup 再放弃权限、运行 vmia，所以它派生的进程一个也漏不掉。
      const child = spawn(
        "/bin/sh",
        [
          "-c",
          'echo $$ >"$0" && uid=$1 && shift && exec setpriv --reuid "$uid" --regid "$uid" --clear-groups --no-new-privs "$@"',
          this.cgroups.procsFile(launchId),
          String(uid),
          ...vmia,
        ],
        {
          cwd: "/",
          detached: true,
          stdio: ["ignore", log, log],
          env: {
            ...secrets.engineEnv,
            PATH: process.env["PATH"],
            HOME: dirs.vmiaHome,
            VMIA_HOME: dirs.vmiaHome,
          },
        },
      );
      child.unref();
      await once(child, "spawn");
      while (!this.cgroups.isPopulated(launchId)) {
        if (child.exitCode !== null || child.signalCode !== null) {
          throw new Error(`${launchId} ended at once, see ${this.logFile(launchId)}`);
        }
        await sleep(10);
      }
    } finally {
      fs.closeSync(log);
    }
  }
}
