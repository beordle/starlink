/**
 * 为一台 Agent 启动 Codex 的 `exec-server`，并负责把它和它启动的命令一起结束（规范 §6.7 第 4 点）。
 *
 * 子进程、stdout/stderr 监听器与启动/优雅停机超时统一由 `Effect.scoped` + `Effect.acquireRelease` +
 * `Effect.timeoutOption` 管理，杜绝孤儿定时器与僵尸子进程。
 */
import { spawn, type ChildProcessByStdio } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import * as fs from "node:fs";
import * as os from "node:os";
import type { Readable } from "node:stream";

import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Option from "effect/Option";
import * as Scope from "effect/Scope";

import type { ExecProcess } from "./brainSessions.ts";

const START_TIMEOUT_MS = 20_000;
/** 收到 `SIGTERM` 后，`exec-server` 会自己结束它启动的命令。 */
const STOP_GRACE_MS = 3_000;
const MAX_LOG_BYTES = 4 * 1024;
/** 子进程都会继承它；脱离进程组的后台命令靠它找到。 */
const OWNER_ENV = "STARLINK_EXEC_OWNER";

export interface StartExecServerOptions {
  readonly codexPath: string;
  readonly machineId: string;
  readonly workspaceDir: string;
  readonly startTimeoutMs?: number;
  readonly stopGraceMs?: number;
}

const stopChildProcess = (
  child: ChildProcessByStdio<null, Readable, Readable>,
  exitedDeferred: Deferred.Deferred<void>,
  owner: string,
  stopGraceMs: number,
): Effect.Effect<void> =>
  Effect.gen(function* () {
    if (child.pid !== undefined && child.exitCode === null && child.signalCode === null) {
      child.kill("SIGTERM");
      const exitedInTime = yield* Deferred.await(exitedDeferred).pipe(
        Effect.timeoutOption(`${stopGraceMs} millis`),
      );
      if (Option.isNone(exitedInTime)) {
        try {
          child.kill("SIGKILL");
        } catch {
          // 进程刚好退出
        }
        yield* Deferred.await(exitedDeferred).pipe(Effect.timeoutOption("1000 millis"));
      }
    }
    killOwned(owner);
  });

/**
 * 在调用方 `Scope` 内启动 `exec-server`：启动失败、超时或被外部 `Fiber.interrupt` 中断时，
 * `Effect.acquireRelease` 自动发送 `SIGTERM`/`SIGKILL` 并清理全部 stdout/stderr 监听器与后代进程。
 */
export const startExecServerScoped = (
  opts: StartExecServerOptions,
): Effect.Effect<ExecProcess & { readonly stopEffect: Effect.Effect<void> }, Error, Scope.Scope> =>
  Effect.gen(function* () {
    const startTimeoutMs = opts.startTimeoutMs ?? START_TIMEOUT_MS;
    const stopGraceMs = opts.stopGraceMs ?? STOP_GRACE_MS;
    fs.mkdirSync(opts.workspaceDir, { recursive: true });
    // 本机其他用户也能访问回环地址，所以要带令牌；命令行会被看到，只写哈希。
    const token = randomBytes(32).toString("base64url");
    const owner = `${opts.machineId}/${randomUUID()}`;

    const exitedDeferred = yield* Deferred.make<void>();
    const exitedWaiter = Promise.withResolvers<void>();

    const child = yield* Effect.acquireRelease(
      Effect.sync(() => {
        const proc = spawn(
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
        const markExited = (): void => {
          Deferred.doneUnsafe(exitedDeferred, Exit.void);
          exitedWaiter.resolve();
        };
        proc.once("exit", markExited);
        proc.once("error", markExited);
        return proc;
      }),
      (proc) => stopChildProcess(proc, exitedDeferred, owner, stopGraceMs),
    );

    const originDeferred = yield* Deferred.make<URL, Error>();
    let log = "";
    let out = "";

    const origin = yield* Effect.scoped(
      Effect.gen(function* () {
        yield* Effect.acquireRelease(
          Effect.sync(() => {
            child.stderr.setEncoding("utf8");
            child.stdout.setEncoding("utf8");
            const onStderr = (chunk: string): void => {
              log = (log + chunk).slice(-MAX_LOG_BYTES);
            };
            const onStdout = (chunk: string): void => {
              out = (out + chunk).slice(-MAX_LOG_BYTES);
              const address = /ws:\/\/(127\.0\.0\.1:\d+)\s/.exec(out)?.[1];
              if (!address) return;
              Deferred.doneUnsafe(originDeferred, Exit.succeed(new URL(`http://${address}`)));
            };
            const onError = (err: Error): void => {
              Deferred.doneUnsafe(originDeferred, Exit.fail(err));
            };
            const onExit = (code: number | null, signal: NodeJS.Signals | null): void => {
              Deferred.doneUnsafe(
                originDeferred,
                Exit.fail(new Error(`exec-server exited (${code ?? signal}): ${log.trim()}`)),
              );
            };
            child.stderr.on("data", onStderr);
            child.stdout.on("data", onStdout);
            child.once("error", onError);
            child.once("exit", onExit);
            return { onStderr, onStdout, onError, onExit };
          }),
          ({ onStderr, onStdout, onError, onExit }) =>
            Effect.sync(() => {
              child.stderr.off("data", onStderr);
              child.stdout.off("data", onStdout);
              child.off("error", onError);
              child.off("exit", onExit);
            }),
        );

        const maybeOrigin = yield* Deferred.await(originDeferred).pipe(
          Effect.timeoutOption(`${startTimeoutMs} millis`),
        );
        if (Option.isNone(maybeOrigin)) {
          return yield* Effect.fail(new Error("exec-server did not start in time"));
        }
        return maybeOrigin.value;
      }),
    );

    // 启动监听地址已解析且原 data 监听器已由 Scope 摘除：必须持续排空 stdout/stderr，
    // 防止子进程后续日志写满 64 KiB OS 管道缓冲区而永久阻塞死锁。
    child.stdout.resume();
    child.stderr.resume();

    const stopEffect = stopChildProcess(child, exitedDeferred, owner, stopGraceMs);
    return {
      origin,
      authorization: `Bearer ${token}`,
      exited: exitedWaiter.promise,
      stopEffect,
      stop: () => {
        const stopRuntime = ManagedRuntime.make(Layer.empty);
        return stopRuntime.runPromise(stopEffect).finally(() => stopRuntime.dispose());
      },
    };
  });

export async function startExecServer(opts: StartExecServerOptions): Promise<ExecProcess> {
  const runtime = ManagedRuntime.make(Layer.empty);
  const scope = Scope.makeUnsafe();
  try {
    const proc = await runtime.runPromise(Scope.provide(scope)(startExecServerScoped(opts)));
    return {
      origin: proc.origin,
      authorization: proc.authorization,
      exited: proc.exited,
      stop: async () => {
        await runtime.runPromise(Scope.close(scope, Exit.void));
        await runtime.dispose();
      },
    };
  } catch (err) {
    await runtime.runPromise(Scope.close(scope, Exit.void));
    await runtime.dispose();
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
