#!/usr/bin/env -S node --no-warnings
/**
 * Codex 的替身：同样的命令行、同样的分工，协议则简化，因此测试不需要安装 Codex。
 *
 *   fakeCodex.ts --version
 *   fakeCodex.ts exec-server --listen ws://127.0.0.1:0 --ws-auth capability-token --ws-token-sha256 HEX
 *   fakeCodex.ts acp      以 ACP 应答；把提示词当作命令，发往 CODEX_EXEC_SERVER_URL 执行
 */
import { spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import type { AddressInfo } from "node:net";
import { WebSocket, WebSocketServer } from "ws";

import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as AcpAgent from "effect-acp/agent";

const flag = (name: string): string => process.argv[process.argv.indexOf(name) + 1] ?? "";

export interface ExecRequest {
  readonly id: string;
  readonly command: string;
  readonly cwd: string;
}

export interface ExecResult {
  readonly id: string;
  readonly output: string;
}

function serveExecutor(): void {
  const server = new WebSocketServer({
    host: "127.0.0.1",
    port: 0,
    verifyClient: ({ req }: { req: { headers: { authorization?: string } } }) => {
      const token = (req.headers.authorization ?? "").replace(/^Bearer /, "");
      return createHash("sha256").update(token).digest("hex") === flag("--ws-token-sha256");
    },
  });
  server.on("listening", () =>
    process.stdout.write(`ws://127.0.0.1:${(server.address() as AddressInfo).port}\n`),
  );
  const groups = new Set<number>();
  const run = ({ command, cwd }: ExecRequest): Promise<string> =>
    new Promise((resolve) => {
      const child = spawn("/bin/sh", ["-c", command], { cwd, detached: true });
      if (child.pid) groups.add(child.pid);
      let output = "";
      child.stdout.on("data", (chunk) => (output += chunk));
      child.on("error", (err) => (output += err.message));
      child.on("close", () => {
        groups.delete(child.pid ?? 0);
        resolve(output);
      });
    });
  /** 断线重连后以同一编号再次请求时，接续原来的命令，不重新执行。 */
  const results = new Map<string, Promise<string>>();
  server.on("connection", (ws) =>
    ws.on("message", async (raw) => {
      const request = JSON.parse(String(raw)) as ExecRequest;
      const { id } = request;
      const result = results.get(id) ?? run(request);
      results.set(id, result);
      ws.send(JSON.stringify({ id, output: await result } satisfies ExecResult), () => {});
    }),
  );
  process.on("SIGTERM", () => {
    for (const pid of groups) process.kill(-pid, "SIGKILL");
    process.exit(0);
  });
}

/** 与 Codex 一样：连不上执行端就报告失败，不在本机执行；执行中断线则重连接续。 */
const execute = async (command: string, cwd: string): Promise<string> => {
  const request = JSON.stringify({ id: randomUUID(), command, cwd } satisfies ExecRequest);
  const attempt = () =>
    new Promise<{ readonly output: string } | "lost">((resolve) => {
      const ws = new WebSocket(process.env["CODEX_EXEC_SERVER_URL"]!);
      ws.on("open", () => ws.send(request));
      ws.on("message", (raw) => {
        resolve(JSON.parse(String(raw)) as ExecResult);
        ws.close();
      });
      ws.on("error", (err) => resolve({ output: `REMOTE_UNAVAILABLE ${err.message}` }));
      ws.on("close", () => resolve("lost"));
    });
  for (;;) {
    const result = await attempt();
    if (result !== "lost") return result.output;
  }
};

const serveAcp = Effect.gen(function* () {
  const agent = yield* AcpAgent.AcpAgent;
  const workspaces = new Map<string, string>();
  yield* agent.handleInitialize(() =>
    Effect.succeed({
      protocolVersion: 2,
      capabilities: { session: {} },
      info: { name: process.env["FAKE_ENGINE_NAME"] ?? "codex-acp", version: "0" },
    }),
  );
  yield* agent.handleCreateSession(({ cwd }) =>
    Effect.sync(() => {
      const sessionId = `s${workspaces.size + 1}`;
      workspaces.set(sessionId, cwd);
      return { sessionId };
    }),
  );
  yield* agent.handleResumeSession(({ sessionId, cwd }) =>
    Effect.sync(() => {
      // 与 codex-acp 一样：会话仍在进程里时忽略新目录，关闭后再载入才生效。
      if (!workspaces.has(sessionId)) workspaces.set(sessionId, cwd);
      return {};
    }),
  );
  yield* agent.handleCloseSession(({ sessionId }) =>
    Effect.sync(() => {
      workspaces.delete(sessionId);
      return {};
    }),
  );
  yield* agent.handlePrompt(({ sessionId, prompt }) =>
    Effect.gen(function* () {
      const command = prompt.map((block) => (block.type === "text" ? block.text : "")).join("");
      const output = yield* Effect.promise(() => execute(command, workspaces.get(sessionId)!));
      yield* agent.client.sessionUpdate({
        sessionId,
        update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: output } },
      });
      yield* agent.client.sessionUpdate({
        sessionId,
        update: { sessionUpdate: "state_update", state: "idle", stopReason: "end_turn" },
      });
    }).pipe(Effect.forkDetach, Effect.as({})),
  );
  return yield* Effect.never;
});

switch (process.argv[2]) {
  case "--version":
    process.stdout.write(`${process.env["FAKE_CODEX_VERSION"] ?? "codex-cli 0.0.0-fake"}\n`);
    break;
  case "exec-server":
    serveExecutor();
    break;
  case "acp":
    serveAcp.pipe(
      Effect.provide(Layer.provide(AcpAgent.layerStdio(), NodeServices.layer)),
      NodeRuntime.runMain,
    );
    break;
}
