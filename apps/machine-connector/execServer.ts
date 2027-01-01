/**
 * 为一台 Agent 启动 Codex 的 `exec-server`，并负责把它和它启动的命令一起结束（规范 §6.7 第 4 点）。
 */
import { spawn } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import * as fs from "node:fs";
import * as os from "node:os";

import type { ExecProcess } from "./brainSessions.ts";

const START_TIMEOUT_MS = 20_000;
/** 收到 `SIGTERM` 后，`exec-server` 会自己结束它启动的命令。 */
const STOP_GRACE_MS = 3_000;
const MAX_LOG_BYTES = 4 * 1024;
/** 子进程都会继承它；脱离进程组的后台命令靠它找到。 */
const OWNER_ENV = "STARLINK_EXEC_OWNER";

export async function startExecServer(opts: {
  readonly codexPath: string;
  readonly machineId: string;
  readonly workspaceDir: string;
}): Promise<ExecProcess> {
  fs.mkdirSync(opts.workspaceDir, { recursive: true });
  // 本机其他用户也能访问回环地址，所以要带令牌；命令行会被看到，只写哈希。
  const token = randomBytes(32).toString("base64url");
  const owner = `${opts.machineId}/${randomUUID()}`;
  const child = spawn(
    opts.codexPath,
    [
      "exec-server",
      "--listen",
      "ws://127.0.0.1:0",
      "--ws-auth",
      "capability-token",
      "--ws-token-sha256",
      createHash("sha256").update(token).digest("hex"),
    ],
    {
      cwd: opts.workspaceDir,
      // 独立进程组：终端里按 Ctrl-C 时由我们决定何时、怎样结束它。
      detached: true,
      env: { ...process.env, [OWNER_ENV]: owner },
      stdio: ["ignore", "pipe", "pipe"],
    },
  );
  const exited = new Promise<void>((resolve) => {
    child.once("exit", () => resolve());
    child.once("error", () => resolve());
  });

  const stop = async (): Promise<void> => {
    if (child.pid !== undefined && child.exitCode === null && child.signalCode === null) {
      child.kill("SIGTERM");
      const timer = setTimeout(() => child.kill("SIGKILL"), STOP_GRACE_MS);
      await exited;
      clearTimeout(timer);
    }
    killOwned(owner);
  };

  let log = "";
  child.stderr.setEncoding("utf8").on("data", (chunk: string) => {
    log = (log + chunk).slice(-MAX_LOG_BYTES);
  });
  try {
    const origin = await new Promise<URL>((resolve, reject) => {
      let out = "";
      const timer = setTimeout(
        () => reject(new Error("exec-server did not start in time")),
        START_TIMEOUT_MS,
      );
      child.stdout.setEncoding("utf8").on("data", (chunk: string) => {
        out = (out + chunk).slice(-MAX_LOG_BYTES);
        const address = /ws:\/\/(127\.0\.0\.1:\d+)\s/.exec(out)?.[1];
        if (!address) return;
        clearTimeout(timer);
        resolve(new URL(`http://${address}`));
      });
      child.once("error", reject);
      child.once("exit", (code, signal) => {
        clearTimeout(timer);
        reject(new Error(`exec-server exited (${code ?? signal}): ${log.trim()}`));
      });
    });
    return { origin, authorization: `Bearer ${token}`, exited, stop };
  } catch (err) {
    await stop();
    throw err;
  }
}

/** 上一次异常退出时留下的执行进程；启动时清理，否则旧命令会与新的大脑同时操作文件。 */
export const killLeftovers = (machineId: string): void => killOwned(`${machineId}/`);

/**
 * 以环境变量识别并结束进程。只在 Linux 上可行；其他系统只能结束 `exec-server` 自己管理的命令，
 * 用 `setsid` 脱离的后台进程会留下。这用于清理，不是安全边界。
 */
function killOwned(ownerPrefix: string): void {
  if (os.platform() !== "linux") return;
  const marker = `${OWNER_ENV}=${ownerPrefix}`;
  // 遍历期间可能又有新的子进程，因此直到一个也找不到为止。
  for (let round = 0; round < 10; round++) {
    let found = false;
    for (const entry of fs.readdirSync("/proc")) {
      const pid = Number(entry);
      if (!Number.isInteger(pid) || pid === process.pid) continue;
      try {
        const environ = fs.readFileSync(`/proc/${pid}/environ`, "utf8");
        if (!environ.split("\0").some((line) => line.startsWith(marker))) continue;
        process.kill(pid, "SIGKILL");
        found = true;
      } catch {
        // 已退出，或属于其他用户。
      }
    }
    if (!found) return;
  }
}
