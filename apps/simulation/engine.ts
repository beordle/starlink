/**
 * Codex 的替身，在本进程内运行：大脑里的引擎，以及机器上的执行进程。
 *
 * 分工与真实的相同：引擎只知道 `CODEX_EXEC_SERVER_URL`，命令都发往那里；断线后以同一编号接续，
 * 不重新执行。“命令”的写法是 `<耗时毫秒> <内容>`，输出就是内容。
 */
import { randomUUID } from "node:crypto";
import * as http from "node:http";
import { WebSocket, WebSocketServer } from "ws";

import type * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Scope from "effect/Scope";
import * as Sink from "effect/Sink";
import * as Stdio from "effect/Stdio";
import * as Stream from "effect/Stream";
import * as Queue from "effect/Queue";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as AcpAgent from "effect-acp/agent";

import { serveFakeEngine, type ExecRequest, type ExecResult } from "@starlink/gateway-testkit/fakeEngine";
import type { Brain, ExecProcess } from "@starlink/machine-connector/brainSessions";
import type { Network, Timers } from "@starlink/platform";

export const ENGINE = "codex-simulated";
export const ENGINE_VERSION = "codex-cli 0.0.0-simulated";
/** 引擎等机器回来的时间；真实的 Codex 在 26 到 60 秒之间。 */
const RECONNECT_FOR_MS = 30_000;
const RECONNECT_EVERY_MS = 500;

interface ResumableRequest extends ExecRequest {
  /** 以前发出过：执行端不认得这个编号时，不得当作新命令执行。 */
  readonly resume: boolean;
}

/** 大脑一侧：发出命令，等到结果。 */
const executeRemotely =
  (network: Network["Service"], timers: Timers, serverUrl: string) =>
  async (command: string, cwd: string): Promise<string> => {
    const id = randomUUID();
    let sent = false;
    const attempt = (): Promise<string | null> =>
      new Promise((resolve) => {
        const ws = new WebSocket(serverUrl, { agent: network.agent });
        ws.on("open", () => {
          ws.send(JSON.stringify({ id, command, cwd, resume: sent } satisfies ResumableRequest));
          sent = true;
        });
        ws.on("message", (raw) => {
          resolve((JSON.parse(String(raw)) as ExecResult).output);
          ws.close();
        });
        ws.on("error", () => {});
        ws.on("close", () => resolve(null));
      });
    for (let waited = 0; waited <= RECONNECT_FOR_MS; waited += RECONNECT_EVERY_MS) {
      const output = await attempt();
      if (output !== null) return output;
      await timers.sleep(RECONNECT_EVERY_MS);
    }
    return "REMOTE_UNAVAILABLE";
  };

/** 代替操作系统的进程表；只认识引擎。 */
export const engineSpawnerLayer = (network: Network["Service"], timers: Timers) => {
  let pids = 1_000;
  const text = new TextEncoder();
  const spawner = ChildProcessSpawner.make((command) =>
    Effect.gen(function* () {
      if (command._tag !== "StandardCommand" || command.command !== ENGINE) {
        return yield* Effect.die(new Error("The simulation only runs the simulated engine"));
      }
      const scope = yield* Scope.Scope;
      const exited = yield* Deferred.make<ChildProcessSpawner.ExitCode>();
      const stdin = yield* Queue.unbounded<Uint8Array>();
      const stdout = yield* Queue.unbounded<Uint8Array, Cause.Done>();
      const exit = Effect.andThen(
        Queue.end(stdout),
        Deferred.succeed(exited, ChildProcessSpawner.ExitCode(0)),
      );

      if (command.args[0] === "--version") {
        yield* Queue.offer(stdout, text.encode(`${ENGINE_VERSION}\n`));
        yield* exit;
      } else {
        const serverUrl = String(command.options.env!["CODEX_EXEC_SERVER_URL"]);
        const stdio = Stdio.layerTest({
          stdin: Stream.fromQueue(stdin),
          stdout: () =>
            Sink.forEach((chunk: string | Uint8Array) =>
              Queue.offer(stdout, typeof chunk === "string" ? text.encode(chunk) : chunk),
            ),
        });
        yield* serveFakeEngine({
          name: "codex-acp",
          execute: executeRemotely(network, timers, serverUrl),
        }).pipe(Effect.provide(Layer.provide(AcpAgent.layerStdio(), stdio)), Effect.forkIn(scope));
      }
      yield* Scope.addFinalizer(scope, exit);

      const output = Stream.fromQueue(stdout);
      return ChildProcessSpawner.makeHandle({
        pid: ChildProcessSpawner.ProcessId(pids++),
        exitCode: Deferred.await(exited),
        exitStatus: Effect.die(new Error("Not simulated")),
        isRunning: Effect.map(Deferred.isDone(exited), (done) => !done),
        kill: () => Effect.asVoid(exit),
        stdin: Sink.forEach((chunk: Uint8Array) => Queue.offer(stdin, chunk)),
        stdout: output,
        stderr: Stream.empty,
        all: output,
        getInputFd: () => Sink.drain,
        getOutputFd: () => Stream.empty,
        unref: Effect.succeed(Effect.void),
      });
    }),
  );
  return Layer.succeed(ChildProcessSpawner.ChildProcessSpawner, spawner);
};

export interface Execution {
  readonly command: string;
  readonly machine: string;
  readonly brain: Brain;
  readonly startedAtMs: number;
  /** 命令的效果在这一刻发生；还没做完就被结束的为 `null`。 */
  completedAtMs: number | null;
}

/** 机器一侧：接受命令、计时、给出输出。停止时未完成的命令一并结束，不再产生效果。 */
export const startSimulatedExecServer = async (opts: {
  readonly machine: string;
  readonly brain: Brain;
  readonly network: Network["Service"];
  readonly timers: Timers;
  readonly onExecution: (execution: Execution) => void;
}): Promise<ExecProcess> => {
  const { brain, machine, network, timers } = opts;
  const authorization = `Bearer ${randomUUID()}`;
  const server = http.createServer();
  const sockets = new WebSocketServer({
    server,
    verifyClient: ({ req }: { req: http.IncomingMessage }) => req.headers.authorization === authorization,
  });
  const running = new Map<string, () => void>();
  const results = new Map<string, Promise<string>>();

  const run = (id: string, command: string): Promise<string> => {
    const [, ms, output] = /^(\d+) (.*)$/s.exec(command) ?? [];
    if (output === undefined) return Promise.resolve("INVALID_COMMAND");
    const execution: Execution = { command, machine, brain, startedAtMs: timers.now(), completedAtMs: null };
    opts.onExecution(execution);
    return new Promise((resolve) => {
      running.set(
        id,
        timers.after(Number(ms), () => {
          running.delete(id);
          execution.completedAtMs = timers.now();
          resolve(output);
        }),
      );
    });
  };
  sockets.on("connection", (ws) => {
    ws.on("error", () => {});
    ws.on("message", async (raw) => {
      const { id, command, resume } = JSON.parse(String(raw)) as ResumableRequest;
      let result = results.get(id);
      if (!result) results.set(id, (result = resume ? Promise.resolve("EXECUTION_LOST") : run(id, command)));
      ws.send(JSON.stringify({ id, output: await result } satisfies ExecResult), () => {});
    });
  });
  const port = await network.listen(server, { host: "127.0.0.1", port: 0 });
  const { promise: exited, resolve: exit } = Promise.withResolvers<void>();
  return {
    origin: new URL(`http://127.0.0.1:${port}`),
    authorization,
    exited,
    stop: async () => {
      for (const cancel of running.values()) cancel();
      for (const ws of sockets.clients) ws.terminate();
      server.close();
      exit();
    },
  };
};
