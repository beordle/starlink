// 对抗探针使用的 ACP 子进程：按提示词触发崩溃、挂起、越权读写等行为。
import * as fs from "node:fs";
import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as AcpAgent from "effect-acp/agent";
import { AcpRequestError } from "effect-acp/errors";

let seq = 1;
const program = Effect.gen(function* () {
  const agent = yield* AcpAgent.AcpAgent;
  yield* agent.handleInitialize(() =>
    Effect.gen(function* () {
      const hangOnceFlag = process.env.AMG_ADV_HANG_INIT_ONCE_FILE;
      if (hangOnceFlag && !fs.existsSync(hangOnceFlag)) {
        fs.writeFileSync(hangOnceFlag, "hung_once", "utf8");
        return yield* Effect.never;
      }
      return {
        protocolVersion: 2,
        capabilities: { session: {} },
        info: { name: "adv-peer", version: "1.0.0" },
      };
    }),
  );
  yield* agent.handleCreateSession(() =>
    Effect.sync(() => ({ sessionId: `sess_${seq++}` })),
  );
  yield* agent.handleResumeSession((req) =>
    Effect.gen(function* () {
      if (process.env.AMG_ADV_REJECT_STALE_SESSION_ID && req.sessionId === process.env.AMG_ADV_REJECT_STALE_SESSION_ID) {
        return yield* new AcpRequestError({
          code: -32002,
          errorMessage: `ACP session '${req.sessionId}' expired or not found`,
        });
      }
      if (req.sessionId.includes("slow_restore")) {
        yield* Effect.sleep("180 millis");
      }
      return {};
    }),
  );
  yield* agent.handlePrompt((req) =>
    Effect.gen(function* () {
      const text = req.prompt.map((b) => (b.type === "text" ? b.text : "")).join(" ");
      if (text.includes("[HANG_BEFORE_START]")) {
        // Simulates wedged ACP CLI hanging after receiving session/prompt BEFORE emitting state_update: running!
        return {};
      }
      if (text.includes("[EXIT_CRASH]")) {
        setTimeout(() => process.exit(42), 25);
        return {};
      }
      yield* Effect.gen(function* () {
        yield* agent.client.sessionUpdate({
          sessionId: req.sessionId,
          update: { sessionUpdate: "state_update", state: "running" },
        });
        if (text.includes("[DELAY_PERM_80MS]")) {
          yield* Effect.sleep("80 millis");
        }
        if (text.includes("[NEED_PERM]")) {
          const res = yield* agent.client.requestPermission({
            sessionId: req.sessionId,
            title: `PERM_FOR:${text}`,
            options: [{ optionId: "allow", name: "Allow", kind: "allow_once" }],
            subject: { type: "tool_call", toolCall: { toolCallId: "tc1", title: "tool" } },
          });
          if (res.outcome.outcome === "cancelled") {
            yield* agent.client.sessionUpdate({
              sessionId: req.sessionId,
              update: { sessionUpdate: "state_update", state: "idle", stopReason: "cancelled" },
            });
            return;
          }
        }
        if (text.includes("[TEST_ACP_FS]")) {
          yield* agent.raw.request("fs/write_text_file", {
            sessionId: req.sessionId,
            path: "sub/hello.txt",
            content: "FS_ROUNDTRIP_VERIFIED",
          });
          const readBack = (yield* agent.raw.request("fs/read_text_file", {
            sessionId: req.sessionId,
            path: "sub/hello.txt",
          })) as { content: string };
          const escapeExit = yield* Effect.exit(
            agent.raw.request("fs/read_text_file", {
              sessionId: req.sessionId,
              path: "../../etc/hosts",
            }),
          );
          const escapeBlocked = escapeExit._tag === "Failure";
          yield* agent.client.sessionUpdate({
            sessionId: req.sessionId,
            update: {
              sessionUpdate: "agent_message_chunk",
              content: {
                type: "text",
                text: `FS_RESULT:${readBack.content}:ESCAPE_BLOCKED=${String(escapeBlocked)}`,
              },
            },
          });
          yield* agent.client.sessionUpdate({
            sessionId: req.sessionId,
            update: { sessionUpdate: "state_update", state: "idle", stopReason: "end_turn" },
          });
          return;
        }
        if (text.includes("[ACP_IDLE_USAGE_LIMIT]")) {
          yield* agent.client.sessionUpdate({
            sessionId: req.sessionId,
            update: {
              sessionUpdate: "state_update",
              state: "idle",
              error: { code: -32000, message: "API quota usage_limit exceeded for model" },
            },
          });
          return;
        }
        if (text.includes("[ACP_FULL_AGENT_MESSAGE]")) {
          yield* agent.client.sessionUpdate({
            sessionId: req.sessionId,
            update: {
              sessionUpdate: "agent_message",
              messageId: "msg_full_1",
              content: [{ type: "text", text: "FULL_NON_CHUNK_REPLY_OK" }],
            },
          });
          yield* agent.client.sessionUpdate({
            sessionId: req.sessionId,
            update: { sessionUpdate: "state_update", state: "idle", stopReason: "end_turn" },
          });
          return;
        }
        if (text.includes("[STREAM_DELAY_60MS]")) {
          yield* Effect.sleep("60 millis");
        }
        yield* agent.client.sessionUpdate({
          sessionId: req.sessionId,
          update: {
            sessionUpdate: "agent_message_chunk",
            content: { type: "text", text: `OUT_FOR:${text}` },
          },
        });
        yield* agent.client.sessionUpdate({
          sessionId: req.sessionId,
          update: { sessionUpdate: "state_update", state: "idle", stopReason: "end_turn" },
        });
      }).pipe(Effect.forkDetach);
      return {};
    }),
  );
  return yield* Effect.never;
});
program.pipe(Effect.provide(Layer.provide(AcpAgent.layerStdio(), NodeServices.layer)), NodeRuntime.runMain);
