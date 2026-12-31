/**
 * `packages/gateway-testkit` — Stage-0 Multi-Process & Deterministic `Effect` Test Harness.
 *
 * Provides:
 * 1. `spawnGatewayOsProcess` / `spawnAgentHostOsProcess`: Launches real isolated Node OS processes
 *    running `apps/agent-gateway/bin.ts` and `packages/agent-host-runtime/bin.ts` over real HTTP/WSS
 *    and disk SQLite WAL, with hard `SIGKILL` (`kill -9`) process-group destruction & `ESRCH` verification!
 * 2. `startLocalOpenAiMockForRealOpenCode`: Deterministic local OpenAI-compatible SSE endpoint so the
 *    real `/opt/homebrew/bin/opencode acp` CLI executes real bash tool calls, triggers real ACP
 *    `session/request_permission` approval prompts, and performs real `session/load` recovery 100%
 *    offline with zero external API tokens or flakiness!
 * 3. `waitForCondition`: Polling helper with rich timeout diagnostics for cross-process assertions.
 */
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import * as fs from "node:fs";
import * as http from "node:http";
import * as path from "node:path";
import { createInterface } from "node:readline";

import type { TestIdentityProvider } from "./identity.ts";

export { createTestIdentityProvider, type TestIdentityProvider } from "./identity.ts";
export {
  makeMemoryHostKeyStore,
  openSouthConnection,
  connectTestAgent,
  registerTestAgent,
  startEnrolledHost,
  type SouthConnection,
} from "./enrolledHost.ts";

export function isPidAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return (err as NodeJS.ErrnoException).code !== "ESRCH";
  }
}

export async function killProcessGroupHard(
  proc: ChildProcessWithoutNullStreams,
  signal: NodeJS.Signals = "SIGKILL",
): Promise<void> {
  if (proc.pid === undefined) return;
  const pgid = proc.pid;
  try {
    process.kill(-pgid, signal);
  } catch {
    try {
      process.kill(pgid, signal);
    } catch {
      // already dead
    }
  }
  await new Promise<void>((resolve) => {
    if (proc.exitCode !== null || proc.signalCode !== null) {
      resolve();
      return;
    }
    proc.once("close", () => resolve());
  });
}

export async function waitForCondition<T>(
  label: string,
  fn: () => T | Promise<T>,
  predicate: (val: T) => boolean,
  timeoutMs = 12_000,
  intervalMs = 40,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let lastVal: T | undefined;
  let lastErr: unknown = null;
  while (Date.now() < deadline) {
    try {
      lastVal = await fn();
      if (predicate(lastVal)) {
        return lastVal;
      }
      lastErr = null;
    } catch (err) {
      lastErr = err;
    }
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error(
    `Timeout waiting for '${label}' (${timeoutMs}ms). lastVal=${JSON.stringify(lastVal)}, lastErr=${String(lastErr)}`,
  );
}

export interface SpawnedGatewayProcess {
  readonly pid: number;
  readonly port: number;
  readonly httpBaseUrl: string;
  readonly wsBaseUrl: string;
  readonly proc: ChildProcessWithoutNullStreams;
  readonly stop: () => Promise<void>;
}

export async function spawnGatewayOsProcess(opts: {
  readonly gatewayBinPath: string;
  readonly dbPath: string;
  readonly identity: Pick<TestIdentityProvider, "issuer" | "audience" | "jwks">;
  readonly port?: number;
}): Promise<SpawnedGatewayProcess> {
  const jwksPath = `${opts.dbPath}.jwks.json`;
  fs.writeFileSync(jwksPath, JSON.stringify(opts.identity.jwks));
  const proc = spawn(
    process.execPath,
    [
      "--no-warnings",
      opts.gatewayBinPath,
      "--db",
      opts.dbPath,
      "--port",
      String(opts.port ?? 0),
      "--auth-jwks",
      jwksPath,
      "--auth-issuer",
      opts.identity.issuer,
      "--auth-audience",
      opts.identity.audience,
    ],
    {
      detached: true,
      stdio: ["pipe", "pipe", "pipe"],
    },
  );

  const readyInfo = await new Promise<{
    pid: number;
    port: number;
    httpBaseUrl: string;
    wsBaseUrl: string;
  }>((resolve, reject) => {
    let buf = "";
    let stderrBuf = "";
    proc.stderr.on("data", (d) => (stderrBuf += String(d)));
    proc.stdout.on("data", (d) => {
      buf += String(d);
      for (const line of buf.split("\n")) {
        if (line.startsWith("GATEWAY_READY ")) {
          resolve(JSON.parse(line.slice("GATEWAY_READY ".length)));
        }
      }
    });
    proc.once("exit", (code, sig) => {
      reject(new Error(`Gateway process exited early (${String(code)}/${String(sig)}): ${stderrBuf}`));
    });
  });

  return {
    ...readyInfo,
    proc,
    stop: async () => {
      await killProcessGroupHard(proc, "SIGTERM");
    },
  };
}

export interface SpawnedAgentHostProcess {
  readonly pid: number;
  readonly agentId: string;
  readonly eventLogId: string;
  readonly headPts: number;
  readonly proc: ChildProcessWithoutNullStreams;
  readonly sendStdinCommand: (cmdLine: string) => void;
  readonly killHardSigkill: () => Promise<void>;
  readonly stopGracefully: () => Promise<void>;
}

/** 用真实的 `enroll` 子命令配对，并以 `accountId` 的身份在“App”一侧批准。返回 `agentId`。 */
export async function enrollAgentHostOsProcess(opts: {
  readonly hostBinPath: string;
  readonly dbPath: string;
  readonly gatewayUrl: string;
  readonly accountId: string;
  readonly identity: Pick<TestIdentityProvider, "issue">;
}): Promise<string> {
  const proc = spawn(process.execPath, [
    "--no-warnings",
    opts.hostBinPath,
    "enroll",
    "--gateway",
    opts.gatewayUrl,
    "--db",
    opts.dbPath,
    "--key-file",
    hostKeyFile(opts.dbPath),
    "--expect-account",
    opts.accountId,
    "--poll-interval-ms",
    "50",
  ]);
  let stderr = "";
  proc.stderr.on("data", (d) => (stderr += String(d)));
  for await (const line of createInterface({ input: proc.stdout })) {
    if (line.startsWith("ENROLL_PENDING ")) {
      const { userCode } = JSON.parse(line.slice("ENROLL_PENDING ".length)) as { userCode: string };
      const res = await fetch(
        `${opts.gatewayUrl}/v1/agent-enrollments/by-code/${userCode}/approve`,
        {
          method: "POST",
          headers: { Authorization: `Bearer ${await opts.identity.issue(opts.accountId)}` },
        },
      );
      if (!res.ok) throw new Error(`Approve failed: ${res.status} ${await res.text()}`);
    }
    if (line.startsWith("ENROLLED ")) {
      return (JSON.parse(line.slice("ENROLLED ".length)) as { agentId: string }).agentId;
    }
  }
  throw new Error(`Enrollment failed: ${stderr}`);
}

const hostKeyFile = (dbPath: string): string => `${dbPath}.key.json`;

/** `dbPath` 必须已由 `enrollAgentHostOsProcess` 登记。 */
export async function spawnAgentHostOsProcess(opts: {
  readonly hostBinPath: string;
  readonly dbPath: string;
  readonly gatewayUrl: string;
  readonly workspaceDir: string;
  readonly acpCommand?: string;
  readonly acpArgs?: readonly string[];
  readonly goldenTranscriptPath?: string;
}): Promise<SpawnedAgentHostProcess> {
  const args = [
    "--no-warnings",
    opts.hostBinPath,
    "--db",
    opts.dbPath,
    "--key-file",
    hostKeyFile(opts.dbPath),
    "--gateway",
    opts.gatewayUrl,
    "--workspace",
    opts.workspaceDir,
  ];
  if (opts.acpCommand) {
    args.push("--acp-cmd", opts.acpCommand);
  }
  if (opts.acpArgs) {
    args.push("--acp-args-json", JSON.stringify(opts.acpArgs));
  }
  if (opts.goldenTranscriptPath) {
    args.push("--golden", opts.goldenTranscriptPath);
  }

  const proc = spawn(process.execPath, args, {
    detached: true,
    stdio: ["pipe", "pipe", "pipe"],
  });

  const readyInfo = await new Promise<{
    pid: number;
    agentId: string;
    eventLogId: string;
    headPts: number;
  }>((resolve, reject) => {
    let buf = "";
    let stderrBuf = "";
    proc.stderr.on("data", (d) => (stderrBuf += String(d)));
    proc.stdout.on("data", (d) => {
      buf += String(d);
      for (const line of buf.split("\n")) {
        if (line.startsWith("HOST_READY ")) {
          resolve(JSON.parse(line.slice("HOST_READY ".length)));
        }
      }
    });
    proc.once("exit", (code, sig) => {
      reject(new Error(`AgentHost process exited early (${String(code)}/${String(sig)}): ${stderrBuf}`));
    });
  });

  return {
    ...readyInfo,
    proc,
    sendStdinCommand: (cmdLine) => {
      if (proc.stdin.writable) {
        proc.stdin.write(`${cmdLine}\n`);
      }
    },
    // Real hard crash (`kill -9` on `-pgid`) killing BOTH AgentHost and its `opencode acp` child immediately!
    killHardSigkill: async () => {
      await killProcessGroupHard(proc, "SIGKILL");
    },
    stopGracefully: async () => {
      await killProcessGroupHard(proc, "SIGTERM");
    },
  };
}

export interface LocalOpenAiMockHandle {
  readonly port: number;
  readonly setNextPromptBehavior: (mode: "tool_then_reply" | "hang_on_approval" | "direct_reply") => void;
  readonly writeOpenCodeWorkspaceConfig: (workspaceDir: string, markerFilePath: string) => void;
  readonly close: () => Promise<void>;
}

export async function startLocalOpenAiMockForRealOpenCode(): Promise<LocalOpenAiMockHandle> {
  let behavior: "tool_then_reply" | "hang_on_approval" | "direct_reply" = "tool_then_reply";
  let activeMarkerPath = "/tmp/amg_stage0_marker.txt";
  let toolCallSeq = 1;

  const server = http.createServer((req, res) => {
    let body = "";
    req.on("data", (c) => (body += String(c)));
    req.on("end", () => {
      let parsed: {
        tools?: unknown[];
        messages?: Array<{ role?: string; content?: unknown }>;
      } = {};
      try {
        parsed = JSON.parse(body);
      } catch {
        // ignore
      }
      const hasTools = Array.isArray(parsed.tools) && parsed.tools.length > 0;
      const lastMsg = parsed.messages?.[parsed.messages.length - 1];
      const alreadyHasToolResult = lastMsg?.role === "tool";

      res.writeHead(200, {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
      });

      const sendTextTurn = (text: string) => {
        res.write(
          `data: ${JSON.stringify({
            id: `cmpl_${Date.now()}`,
            object: "chat.completion.chunk",
            choices: [{ index: 0, delta: { role: "assistant", content: text }, finish_reason: null }],
          })}\n\n`,
        );
        res.write(
          `data: ${JSON.stringify({
            id: `cmpl_${Date.now()}`,
            object: "chat.completion.chunk",
            choices: [{ index: 0, delta: {}, finish_reason: "stop" }],
          })}\n\ndata: [DONE]\n\n`,
        );
        res.end();
      };

      if (!hasTools) {
        sendTextTurn("AMG Stage0 Session");
        return;
      }

      if (behavior === "direct_reply" || alreadyHasToolResult) {
        sendTextTurn(
          alreadyHasToolResult
            ? "Tool approved & executed via real OpenCode ACP!"
            : "Post-recovery turn completed via real OpenCode session/load!",
        );
        return;
      }

      // Emit a real bash tool call so `opencode acp` pauses and emits `session/request_permission`!
      const callId = `call_amg_${toolCallSeq++}`;
      const cmd = `printf 'VERIFIED_BY_REAL_OPENCODE' > ${JSON.stringify(activeMarkerPath)} && echo STAGE0_TOOL_OK`;
      res.write(
        `data: ${JSON.stringify({
          id: `cmpl_tc_${callId}`,
          object: "chat.completion.chunk",
          choices: [
            {
              index: 0,
              delta: {
                role: "assistant",
                tool_calls: [
                  {
                    index: 0,
                    id: callId,
                    type: "function",
                    function: { name: "bash", arguments: "" },
                  },
                ],
              },
              finish_reason: null,
            },
          ],
        })}\n\n`,
      );
      res.write(
        `data: ${JSON.stringify({
          id: `cmpl_tc_${callId}`,
          object: "chat.completion.chunk",
          choices: [
            {
              index: 0,
              delta: {
                tool_calls: [
                  {
                    index: 0,
                    function: {
                      arguments: JSON.stringify({
                        command: cmd,
                        description: "Write AMG verification marker file",
                      }),
                    },
                  },
                ],
              },
              finish_reason: null,
            },
          ],
        })}\n\n`,
      );
      res.write(
        `data: ${JSON.stringify({
          id: `cmpl_tc_${callId}`,
          object: "chat.completion.chunk",
          choices: [{ index: 0, delta: {}, finish_reason: "tool_calls" }],
        })}\n\ndata: [DONE]\n\n`,
      );
      res.end();
    });
  });

  const port = await new Promise<number>((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      resolve((server.address() as { port: number }).port);
    });
  });

  return {
    port,
    setNextPromptBehavior: (next) => {
      behavior = next;
    },
    writeOpenCodeWorkspaceConfig: (workspaceDir, markerFilePath) => {
      activeMarkerPath = markerFilePath;
      fs.mkdirSync(workspaceDir, { recursive: true });
      fs.writeFileSync(
        path.join(workspaceDir, "opencode.json"),
        JSON.stringify(
          {
            model: "localmock/stage0-model",
            small_model: "localmock/stage0-model",
            permission: {
              bash: "ask",
              edit: "ask",
              external_directory: "allow",
            },
            provider: {
              localmock: {
                npm: "@ai-sdk/openai-compatible",
                name: "LocalStage0Mock",
                options: {
                  baseURL: `http://127.0.0.1:${port}/v1`,
                  apiKey: "local-stage0-only",
                },
                models: {
                  "stage0-model": {
                    name: "Stage0 Verification Model",
                    tool_call: true,
                    limit: { context: 32000, output: 4096 },
                  },
                },
              },
            },
          },
          null,
          2,
        ),
      );
    },
    close: () =>
      new Promise<void>((resolve) => {
        server.close(() => resolve());
      }),
  };
}
