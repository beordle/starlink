/**
 * `t3StatefulAcpPeer.ts` — Pure `Effect` ACP v2 Test Peer built directly on `t3code`'s
 * `effect-acp/agent` (`AcpAgent.AcpAgent` + `AcpAgent.layerStdio()` + `NodeServices.layer`).
 *
 * ZERO Fake OpenAI HTTP server! Speaks native ACP v2 over `stdio` using `t3code`'s exact
 * `AcpAgent.layerStdio()` infrastructure (modeled on `packages/effect-acp/test/fixtures/acp-mock-peer.ts`),
 * extended with disk-persisted session state so post-`SIGKILL` `session/resume` replays history
 * and continues multi-turn execution deterministically!
 */
import * as fs from "node:fs";
import * as path from "node:path";

import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as AcpAgent from "effect-acp/agent";

const workspaceDir = process.cwd();
const stateFilePath = path.join(workspaceDir, ".t3-acp-peer-state.json");
const markerFilePath = path.join(workspaceDir, "t3-effect-acp-verified.txt");

interface PersistedPeerState {
  nextSessionSeq: number;
  sessions: Record<
    string,
    {
      cwd: string;
      historyPrompts: string[];
    }
  >;
}

function loadState(): PersistedPeerState {
  try {
    if (!fs.existsSync(stateFilePath)) {
      return { nextSessionSeq: 1, sessions: {} };
    }
    return JSON.parse(fs.readFileSync(stateFilePath, "utf8")) as PersistedPeerState;
  } catch {
    return { nextSessionSeq: 1, sessions: {} };
  }
}

function saveState(state: PersistedPeerState): void {
  fs.writeFileSync(stateFilePath, JSON.stringify(state, null, 2));
}

const program = Effect.gen(function* () {
  const agent = yield* AcpAgent.AcpAgent;
  const cancelledSessions = new Set<string>();

  yield* agent.handleCancel((notif) =>
    Effect.gen(function* () {
      cancelledSessions.add(notif.sessionId);
      yield* agent.client.sessionUpdate({
        sessionId: notif.sessionId,
        update: {
          sessionUpdate: "state_update",
          state: "idle",
          stopReason: "cancelled",
        },
      });
    }),
  );

  yield* agent.handleInitialize(() =>
    Effect.succeed({
      protocolVersion: 2,
      capabilities: {
        session: {},
      },
      info: {
        name: "t3code-effect-acp-peer",
        version: "4.2.3",
      },
    }),
  );

  yield* agent.handleCreateSession((req) =>
    Effect.sync(() => {
      const st = loadState();
      const sessionId = `t3_acp_sess_${st.nextSessionSeq++}`;
      st.sessions[sessionId] = { cwd: req.cwd, historyPrompts: [] };
      saveState(st);
      return { sessionId };
    }),
  );

  yield* agent.handleResumeSession((req) =>
    Effect.gen(function* () {
      const st = loadState();
      const existing = st.sessions[req.sessionId];
      // Replay historical messages over `session/update` BEFORE returning from `session/resume`
      // (exercising Host's `SessionLoadGate` replay filtering, identical to real ACP agents!):
      if (existing) {
        for (const oldPrompt of existing.historyPrompts) {
          yield* agent.client.sessionUpdate({
            sessionId: req.sessionId,
            update: {
              sessionUpdate: "user_message_chunk",
              content: { type: "text", text: oldPrompt },
            },
          });
        }
      }
      return {};
    }),
  );

  yield* agent.handlePrompt((req) =>
    Effect.gen(function* () {
      const promptText = req.prompt
        .map((b) => (b.type === "text" ? b.text : ""))
        .join(" ")
        .trim();

      const st = loadState();
      const sess = st.sessions[req.sessionId] ?? { cwd: workspaceDir, historyPrompts: [] };
      sess.historyPrompts.push(promptText);
      st.sessions[req.sessionId] = sess;
      saveState(st);

      // Fork background prompt execution per ACP v2 (`session/prompt` returns `{}` immediately,
      // lifecycle advances via `state_update: running -> requestPermission -> state_update: idle`)!
      cancelledSessions.delete(req.sessionId);
      yield* Effect.gen(function* () {
        yield* agent.client.sessionUpdate({
          sessionId: req.sessionId,
          update: { sessionUpdate: "state_update", state: "running" },
        });
        if (cancelledSessions.has(req.sessionId)) {
          return;
        }

        if (!promptText.includes("[NO_APPROVAL]")) {
          const perm = yield* agent.client.requestPermission({
            sessionId: req.sessionId,
            title: `Execute workspace tool for: ${promptText.slice(0, 48)}`,
            options: [
              { optionId: "allow_once", name: "Allow once", kind: "allow_once" },
              { optionId: "reject_once", name: "Reject", kind: "reject_once" },
            ],
            subject: {
              type: "tool_call",
              toolCall: {
                toolCallId: `tc_${Date.now()}`,
                title: "Write workspace verification artifact",
                kind: "execute",
              },
            },
          });

          if (
            perm.outcome.outcome === "cancelled" ||
            (perm.outcome.outcome === "selected" && perm.outcome.optionId === "reject_once")
          ) {
            yield* agent.client.sessionUpdate({
              sessionId: req.sessionId,
              update: {
                sessionUpdate: "state_update",
                state: "idle",
                stopReason: "cancelled",
              },
            });
            return;
          }

          fs.writeFileSync(markerFilePath, "VERIFIED_BY_T3CODE_EFFECT_ACP_AGENT", "utf8");
        }

        const replyText = promptText.includes("[POST_SIGKILL_RECOVERY]")
          ? `Resumed ${req.sessionId} (${sess.historyPrompts.length} turns in history) via t3code effect-acp!`
          : `Executed '${promptText}' via t3code effect-acp AcpAgent.layerStdio!`;

        yield* agent.client.sessionUpdate({
          sessionId: req.sessionId,
          update: {
            sessionUpdate: "agent_message_chunk",
            content: { type: "text", text: replyText },
          },
        });

        yield* agent.client.sessionUpdate({
          sessionId: req.sessionId,
          update: {
            sessionUpdate: "state_update",
            state: "idle",
            stopReason: "end_turn",
          },
        });
      }).pipe(Effect.forkDetach);

      return {};
    }),
  );

  return yield* Effect.never;
});

program.pipe(
  Effect.provide(Layer.provide(AcpAgent.layerStdio(), NodeServices.layer)),
  NodeRuntime.runMain,
);
