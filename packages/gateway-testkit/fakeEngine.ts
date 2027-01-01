/** ACP 引擎的替身：把提示词当作命令交给 `execute`，命令的输出就是回复。 */
import * as Effect from "effect/Effect";

import * as AcpAgent from "effect-acp/agent";

export interface ExecRequest {
  readonly id: string;
  readonly command: string;
  readonly cwd: string;
}

export interface ExecResult {
  readonly id: string;
  readonly output: string;
}

export const serveFakeEngine = (opts: {
  readonly name: string;
  readonly execute: (command: string, cwd: string) => Promise<string>;
}) =>
  Effect.gen(function* () {
    const agent = yield* AcpAgent.AcpAgent;
    const workspaces = new Map<string, string>();
    yield* agent.handleInitialize(() =>
      Effect.succeed({
        protocolVersion: 2,
        capabilities: { session: {} },
        info: { name: opts.name, version: "0" },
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
    let nextToolCall = 1;
    yield* agent.handlePrompt(({ sessionId, prompt }) =>
      Effect.gen(function* () {
        const raw = prompt.map((block) => (block.type === "text" ? block.text : "")).join("");
        let command = raw;
        if (raw.startsWith("[APPROVE] ")) {
          command = raw.slice("[APPROVE] ".length);
          const perm = yield* agent.client.requestPermission({
            sessionId,
            title: `Approve machine command: ${command.slice(0, 64)}`,
            options: [
              { optionId: "allow_once", name: "Allow once", kind: "allow_once" },
              { optionId: "reject_once", name: "Reject", kind: "reject_once" },
            ],
            subject: {
              type: "tool_call",
              toolCall: {
                toolCallId: `fake_tc_${nextToolCall++}`,
                title: command.slice(0, 64),
                kind: "execute",
              },
            },
          });
          if (
            perm.outcome.outcome === "cancelled" ||
            (perm.outcome.outcome === "selected" && perm.outcome.optionId === "reject_once")
          ) {
            yield* agent.client.sessionUpdate({
              sessionId,
              update: { sessionUpdate: "state_update", state: "idle", stopReason: "cancelled" },
            });
            return;
          }
        }
        const output = yield* Effect.promise(() => opts.execute(command, workspaces.get(sessionId)!));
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
