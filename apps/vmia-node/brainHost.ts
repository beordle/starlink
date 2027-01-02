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

import type { BrainSecrets } from "@starlink/gateway-contracts";

import { BrainCgroups } from "./cgroup.ts";
import { applyBrainFirewall } from "./firewall.ts";

const TMPFS_MAGIC = 0x01021994;
const LAUNCH_ID = /^[A-Za-z0-9_-]{1,64}$/;
const DATA_SESSION = /^[A-Za-z0-9._-]{1,128}$/;
const IMAGE_DIGEST = /^[0-9a-f]{64}$/;
const ENV_NAME = /^[A-Za-z_][A-Za-z0-9_]{0,127}$/;
const FORBIDDEN_ENV_NAMES = new Set([
  "PATH",
  "HOME",
  "VMIA_HOME",
  "ENV",
  "BASH_ENV",
  "IFS",
  "SHELLOPTS",
  "BASHOPTS",
  "PS4",
  "CDPATH",
  "PROMPT_COMMAND",
  "GCONV_PATH",
  "HOSTALIASES",
  "LOCALDOMAIN",
  "RES_OPTIONS",
  "TMPDIR",
  "NODE_OPTIONS",
  "NODE_EXTRA_CA_CERTS",
  "PYTHONPATH",
  "PERL5OPT",
  "RUBYOPT",
  "ZDOTDIR",
]);
const DEFAULT_STOP_GRACE_MS = 60_000;
const DEFAULT_START_TIMEOUT_MS = 30_000;
const KILL_TIMEOUT_MS = 10_000;

export function assertValidLaunchId(launchId: string): void {
  if (!LAUNCH_ID.test(launchId)) {
    throw new Error(`Invalid launch id "${launchId}"`);
  }
}

export function assertSafeConfigLineValue(field: string, value: string): void {
  if (typeof value !== "string" || value.length === 0 || /[\r\n\0]/.test(value)) {
    throw new Error(`Invalid config value for ${field}`);
  }
}

/** 严格校验并序列化 `engineEnv` 为降权后加载的 shell 环境文件，根治 root 态 LD_PRELOAD/shell 注入。 */
export function serializeSafeEngineEnv(
  engineEnv: Readonly<Record<string, string>>,
): { readonly names: readonly string[]; readonly script: string } {
  const names: string[] = [];
  const lines: string[] = [];
  for (const [name, value] of Object.entries(engineEnv)) {
    if (
      !ENV_NAME.test(name) ||
      name.startsWith("LD_") ||
      name.startsWith("DYLD_") ||
      FORBIDDEN_ENV_NAMES.has(name)
    ) {
      throw new Error(`Forbidden or invalid engineEnv variable "${name}"`);
    }
    if (typeof value !== "string" || value.includes("\0")) {
      throw new Error(`Invalid engineEnv value for "${name}"`);
    }
    const quoted = `'${value.replace(/'/g, `'\"'\"'`)}'`;
    names.push(name);
    lines.push(`export ${name}=${quoted}`);
  }
  return { names, script: `${lines.join("\n")}\n` };
}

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
  /** 大脑数据在本机最多占用的磁盘，写法同 vmia，例如 `2G`。 */
  readonly localDataLimit: string;
  readonly memoryMaxBytes?: number;
  readonly stopGraceMs?: number;
  readonly startTimeoutMs?: number;
}

export interface BrainLaunch {
  readonly launchId: string;
  /** 大脑数据所在的 cloudfs 会话；同一台 Agent 始终相同。 */
  readonly dataSession: string;
  readonly imageDigest: string;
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
    // 整机重启或节点进程异常重启后，清理没有对应 cgroup 的孤儿工作目录与 tmpfs 凭据目录。
    const known = new Set(this.cgroups.list());
    for (const rootDir of [opts.workDir, opts.secretsDir]) {
      for (const name of fs.readdirSync(rootDir)) {
        if (!known.has(name)) {
          fs.rmSync(path.join(rootDir, name), { recursive: true, force: true });
        }
      }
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
   * 失败时抛出并立即擦除 tmpfs 凭据目录，这次启动随即成为 `exited`；同一 `launchId` 不能再启动。
   */
  async start(
    launch: BrainLaunch,
    secrets: () => Promise<BrainSecrets>,
    signal?: AbortSignal,
  ): Promise<void> {
    const { launchId } = launch;
    assertValidLaunchId(launchId);
    if (!DATA_SESSION.test(launch.dataSession)) {
      throw new Error(`Invalid data session "${launch.dataSession}"`);
    }
    if (!IMAGE_DIGEST.test(launch.imageDigest)) throw new Error("Invalid image digest");
    if (signal?.aborted) {
      throw new Error(`${launchId} start aborted before launch`);
    }
    const image = path.join(this.opts.imagesDir, launch.imageDigest);

    this.cgroups.create(launchId);
    this.starting.add(launchId);
    try {
      if (!fs.existsSync(image)) throw new Error(`Image ${launch.imageDigest} is not on this node`);
      const dirs = this.prepareDirectories(launch);
      const resolvedSecrets = await secrets();
      if (signal?.aborted) {
        throw new Error(`${launchId} start aborted after fetching secrets`);
      }
      await this.run(launch, image, dirs, resolvedSecrets, signal);
    } catch (err) {
      // 启动失败或被取消时立刻清除 tmpfs 上的明文凭据（engine.env / storage / grant），不等编排方 forget。
      fs.rmSync(path.join(this.opts.secretsDir, launchId), { recursive: true, force: true });
      throw err;
    } finally {
      this.starting.delete(launchId);
    }
  }

  /** 结束一次启动，返回时确已没有进程。宿主机收到 SIGTERM 后先排空再退出。 */
  async stop(launchId: string): Promise<void> {
    assertValidLaunchId(launchId);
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
    assertValidLaunchId(launchId);
    if (this.starting.has(launchId) || this.cgroups.isPopulated(launchId)) {
      throw new Error(`${launchId} is still running`);
    }
    for (const dir of [this.opts.secretsDir, this.opts.workDir]) {
      fs.rmSync(path.join(dir, launchId), { recursive: true, force: true });
    }
    this.cgroups.remove(launchId);
  }

  logFile(launchId: string): string {
    assertValidLaunchId(launchId);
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
    return {
      uid,
      store,
      storageCredentials: path.join(secrets, "storage"),
      engineEnvFile: path.join(secrets, "engine.env"),
      vmiaHome: own(path.join(work, "vmia")),
      /** 客体只看得到这一个目录，看不到存储凭据与引擎环境文件。 */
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
    { launchId, dataSession }: BrainLaunch,
    image: string,
    dirs: ReturnType<BrainHost["prepareDirectories"]>,
    secrets: BrainSecrets,
    signal?: AbortSignal,
  ): Promise<void> {
    const { uid } = dirs;
    const writeSecret = (file: string, text: string): void => {
      fs.writeFileSync(file, text, { mode: 0o400 });
      fs.chownSync(file, uid, uid);
    };
    const { metadataUrl, objectsUrl, region, prefix, accessKey, secretKey, sessionToken, metadataToken } =
      secrets.storage;
    assertSafeConfigLineValue("dataSession", dataSession);
    assertSafeConfigLineValue("metadataUrl", metadataUrl);
    assertSafeConfigLineValue("objectsUrl", objectsUrl);
    assertSafeConfigLineValue("prefix", prefix);
    assertSafeConfigLineValue("region", region);
    assertSafeConfigLineValue("accessKey", accessKey);
    assertSafeConfigLineValue("secretKey", secretKey);
    if (sessionToken !== undefined) assertSafeConfigLineValue("sessionToken", sessionToken);
    assertSafeConfigLineValue("metadataToken", metadataToken);
    assertSafeConfigLineValue("launchGrant", secrets.launchGrant);

    const safeEnv = serializeSafeEngineEnv(secrets.engineEnv);
    writeSecret(dirs.engineEnvFile, safeEnv.script);

    const remoteFile = path.join(dirs.store, "remote");
    fs.writeFileSync(
      remoteFile,
      [
        `session ${dataSession}`,
        `metadata ${metadataUrl}`,
        `objects ${objectsUrl}`,
        `prefix ${prefix}`,
        `region ${region}`,
        `credentials ${dirs.storageCredentials}`,
        "",
      ].join("\n"),
      { mode: 0o600 },
    );
    fs.chownSync(remoteFile, uid, uid);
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
      // 只写名字，值从降权后载入的环境取：命令行对节点上所有用户可见。
      ...safeEnv.names.flatMap((name) => ["-e", name]),
      "/brain",
      "--gateway",
      this.opts.gatewayUrl,
    ];
    const log = fs.openSync(this.logFile(launchId), "a", 0o600);
    const startTimeoutMs = this.opts.startTimeoutMs ?? DEFAULT_START_TIMEOUT_MS;
    try {
      // 先进入 cgroup 并由 setpriv 彻底降权（root 进程不接触任何 engineEnv），降权后再载入并立即删除 engine.env。
      const child = spawn(
        "/bin/sh",
        [
          "-c",
          'echo $$ >"$0" && uid=$1 && envfile=$2 && shift 2 && exec setpriv --reuid "$uid" --regid "$uid" --clear-groups --no-new-privs /bin/sh -c \'envfile=$1; shift; . "$envfile"; rm -f "$envfile"; exec "$@"\' _ "$envfile" "$@"',
          this.cgroups.procsFile(launchId),
          String(uid),
          dirs.engineEnvFile,
          ...vmia,
        ],
        {
          cwd: "/",
          detached: true,
          stdio: ["ignore", log, log],
          env: {
            PATH: process.env["PATH"],
            HOME: dirs.vmiaHome,
            VMIA_HOME: dirs.vmiaHome,
          },
        },
      );
      child.unref();
      await once(child, "spawn");
      const deadline = performance.now() + startTimeoutMs;
      while (!this.cgroups.isPopulated(launchId)) {
        if (child.exitCode !== null || child.signalCode !== null) {
          throw new Error(`${launchId} ended at once, see ${this.logFile(launchId)}`);
        }
        if (signal?.aborted || performance.now() >= deadline) {
          try {
            child.kill("SIGKILL");
          } catch {
            // 进程刚好退出
          }
          await this.cgroups.stop(launchId, 0, KILL_TIMEOUT_MS).catch(() => {});
          throw new Error(
            signal?.aborted
              ? `${launchId} start aborted while entering cgroup`
              : `${launchId} did not enter cgroup within ${startTimeoutMs}ms`,
          );
        }
        await sleep(10);
      }
      if (signal?.aborted) {
        await this.cgroups.stop(launchId, 0, KILL_TIMEOUT_MS).catch(() => {});
        throw new Error(`${launchId} start aborted after entering cgroup`);
      }
    } finally {
      fs.closeSync(log);
    }
  }
}
