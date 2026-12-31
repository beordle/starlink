/**
 * Adversarial Bug-Hunting Probes against `scratch/amg-stage0` (Real WebSocket + `t3code` `effect-acp`).
 * Usage: node --no-warnings test/stage0-adversarial-probes.mjs [--check]
 */
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { fileURLToPath } from "node:url";
import { WebSocket } from "ws";

import { startLiveGatewayServer } from "../apps/agent-gateway/index.ts";
import { startAgentHostDaemon } from "../packages/agent-host-runtime/index.ts";
import { createAmgMobileWebSdk } from "../packages/gateway-client-runtime/index.ts";
import { waitForCondition } from "../packages/gateway-testkit/index.ts";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT_DIR = path.resolve(__dirname, "..");

async function runProbe(name, fn, check) {
  try {
    const result = await fn();
    const ok = Boolean(check(result));
    console.log(name, ok ? "OK" : "REVIEW", JSON.stringify(result));
    if (!ok && process.argv.includes("--check")) {
      process.exitCode = 1;
    }
  } catch (err) {
    console.log(name, "REVIEW_CRASH", err instanceof Error ? err.message : String(err));
    if (process.argv.includes("--check")) {
      process.exitCode = 1;
    }
  }
}

// Helper peer script written on the fly using `t3code`'s `effect-acp/agent`:
function writeCustomAcpPeerScript(dir) {
  const peerPath = path.join(dir, "adv-acp-peer.ts");
  fs.writeFileSync(
    peerPath,
    `
import * as fs from "node:fs";
import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as AcpAgent from "effect-acp/agent";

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
    Effect.sync(() => ({ sessionId: \`sess_\${seq++}\` })),
  );
  yield* agent.handleResumeSession((req) =>
    Effect.gen(function* () {
      if (process.env.AMG_ADV_REJECT_STALE_SESSION_ID && req.sessionId === process.env.AMG_ADV_REJECT_STALE_SESSION_ID) {
        return yield* Effect.fail({
          code: -32002,
          message: \`ACP session '\${req.sessionId}' expired or not found\`,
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
            title: \`PERM_FOR:\${text}\`,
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
                text: \`FS_RESULT:\${readBack.content}:ESCAPE_BLOCKED=\${String(escapeBlocked)}\`,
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
            content: { type: "text", text: \`OUT_FOR:\${text}\` },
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
`,
    "utf8",
  );
  return peerPath;
}

// B1 (P0): Two concurrent conversations on the same Host must NOT cross-route permission cards or stream chunks!
await runProbe(
  "B1 multi-conversation-acp-crosstalk",
  async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "adv-b1-"));
    const peerPath = writeCustomAcpPeerScript(ROOT_DIR);
    const gw = await startLiveGatewayServer();
    const host = await startAgentHostDaemon({
      agentId: "ag-1",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: tmp,
      acpCommand: process.execPath,
      acpArgs: ["--no-warnings", peerPath],
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-1",
    });
    try {
      await phone.connect();
      for (const cv of ["cv-A", "cv-B"]) {
        await phone.submitMailboxCommand({
          agentId: "ag-1",
          clientCommandId: `mk-${cv}`,
          command: {
            kind: "conversation.create",
            conversationId: cv,
            title: cv,
            providerInstanceId: "inst_acp_local",
            nativeThreadRef: `ref_${cv}`,
            nowMs: Date.now(),
          },
        });
      }
      // Start cv-A (waits on permission) AND cv-B (also requests permission 80ms later):
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "sub-A",
        command: {
          kind: "turn.submit",
          conversationId: "cv-A",
          runId: "run-A",
          userItemId: "u-A",
          assistantItemId: "a-A",
          promptText: "[NEED_PERM] TASK_ALPHA",
          nowMs: Date.now(),
        },
      });
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "sub-B",
        command: {
          kind: "turn.submit",
          conversationId: "cv-B",
          runId: "run-B",
          userItemId: "u-B",
          assistantItemId: "a-B",
          promptText: "[NEED_PERM] [DELAY_PERM_80MS] TASK_BETA",
          nowMs: Date.now(),
        },
      });

      const bothReady = await waitForCondition(
        "both cv-A and cv-B cards arrive",
        async () => {
          await phone.syncAgent("ag-1");
          const convA = phone.getSnapshot().conversations.find((c) => c.conversationId === "cv-A");
          const convB = phone.getSnapshot().conversations.find((c) => c.conversationId === "cv-B");
          const itemsA =
            convA && convA.maxConvSeq >= 3
              ? await phone.loadTimelineRange("ag-1", "cv-A", 1, convA.maxConvSeq)
              : [];
          const itemsB =
            convB && convB.maxConvSeq >= 3
              ? await phone.loadTimelineRange("ag-1", "cv-B", 1, convB.maxConvSeq)
              : [];
          const cardsA = itemsA
            .filter((x) => x.payload.kind === "interaction_card")
            .map((x) => x.payload.promptPreview);
          const cardsB = itemsB
            .filter((x) => x.payload.kind === "interaction_card")
            .map((x) => x.payload.promptPreview);
          return { cardsA, cardsB };
        },
        (r) => r.cardsA.length >= 1 && r.cardsB.length >= 1,
        5000,
      );
      return bothReady;
    } finally {
      await phone.close();
      await host.close();
      await gw.close();
      fs.rmSync(peerPath, { force: true });
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  },
  (r) =>
    r.cardsA.length === 1 &&
    r.cardsA[0].includes("TASK_ALPHA") &&
    r.cardsB.length === 1 &&
    r.cardsB[0].includes("TASK_BETA"),
);

// B2 (P0): Same-deviceId reconnect / 150ms race replacement closing old socket MUST NOT delete new socket's push subscription!
await runProbe(
  "B2 same-device-reconnect-push-eviction",
  async () => {
    const gw = await startLiveGatewayServer();
    const host = await startAgentHostDaemon({
      agentId: "ag-1",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: os.tmpdir(),
      customProvider: {
        startTurn: () => {},
        interruptTurn: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        applyDecision: () => {},
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    try {
      const issue = async () => {
        const res = await fetch(`${gw.httpBaseUrl}/auth/ws-ticket`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ accountId: "acc-1", deviceId: "iphone-same", platform: "ios" }),
        });
        return (await res.json()).ticket;
      };
      const t1 = await issue();
      const ws1 = await new Promise((resolve) => {
        const w = new WebSocket(`${gw.wsBaseUrl}/northbound?ticket=${encodeURIComponent(t1)}`);
        w.once("open", () => resolve(w));
      });
      // Open replacement socket ws2 BEFORE ws1 closes (exact 150ms race replacement sequence!):
      const t2 = await issue();
      const ws2Frames = [];
      const ws2 = await new Promise((resolve) => {
        const w = new WebSocket(`${gw.wsBaseUrl}/northbound?ticket=${encodeURIComponent(t2)}`);
        w.on("message", (raw) => ws2Frames.push(JSON.parse(String(raw))));
        w.once("open", () => resolve(w));
      });
      // Mark ws2 sync-ready via sync.getDifference:
      ws2.send(
        JSON.stringify({
          type: "RPC_REQ",
          rpcId: "r1",
          method: "sync.getDifference",
          params: { agentId: "ag-1", eventLogId: null, afterPts: null },
        }),
      );
      await waitForCondition("ws2 sync reply", () => ws2Frames.length, (n) => n >= 1, 2000);

      // Now close old zombie socket ws1!
      ws1.close();
      await new Promise((r) => setTimeout(r, 80));

      // Trigger a committed event on Host -> ws2 MUST still receive `NOTIFY_DATA`!
      host.kernel.createConversation({
        conversationId: "cv-push",
        principalId: "acc-1",
        commandId: "mk-push",
        title: "Push After Race",
        nowMs: Date.now(),
      });
      await new Promise((r) => setTimeout(r, 120));
      const notifyTypes = ws2Frames.filter((f) => f.type !== "RPC_RES").map((f) => f.type);
      ws2.close();
      return { notifyTypes };
    } finally {
      await host.close();
      await gw.close();
    }
  },
  (r) => r.notifyTypes.includes("NOTIFY_DATA"),
);

// B3 (P0): Cross-account `SOUTH_HELLO` or malformed WebSocket JSON frames MUST NOT crash Gateway!
await runProbe(
  "B3 gateway-malformed-and-cross-account-southbound-isolation",
  async () => {
    const gw = await startLiveGatewayServer();
    try {
      // Legitimate owner registers ag-victim under acc-owner:
      gw.kernel.submitMailboxCommand({
        accountId: "acc-owner",
        agentId: "ag-victim",
        clientCommandId: "c1",
        submittedEventLogId: null,
        command: {
          kind: "conversation.create",
          conversationId: "cv1",
          title: "Legit",
          nowMs: Date.now(),
        },
      });

      // Attacker 1: malformed JSON on `/southbound/control`
      const malformedWs = await new Promise((resolve) => {
        const w = new WebSocket(`${gw.wsBaseUrl}/southbound/control`);
        w.once("open", () => resolve(w));
      });
      malformedWs.send("{not-valid-json");
      await new Promise((r) => setTimeout(r, 60));

      // Attacker 2: valid JSON but cross-account hijack `SOUTH_HELLO` for `ag-victim`:
      let closeCode = 0;
      const attackerWs = await new Promise((resolve) => {
        const w = new WebSocket(`${gw.wsBaseUrl}/southbound/control`);
        w.on("close", (code) => {
          closeCode = code;
        });
        w.once("open", () => resolve(w));
      });
      attackerWs.send(
        JSON.stringify({
          type: "SOUTH_HELLO",
          agentId: "ag-victim",
          accountId: "acc-attacker",
          eventLogId: "evil-log",
          headPts: 0,
          hasPendingApprovals: false,
        }),
      );
      await new Promise((r) => setTimeout(r, 80));

      // Gateway must still be healthy (`200`), attacker rejected (`1008`), and `ag-victim`'s pending command still `1`!
      const health = await fetch(`${gw.httpBaseUrl}/healthz`);
      const pending = gw.kernel.getPendingMailboxCount("ag-victim");
      return { status: health.status, closeCode, pending };
    } finally {
      await gw.close();
    }
  },
  (r) => r.status === 200 && r.closeCode === 1008 && r.pending === 1,
);

// B4 (P0): Client `approveCard` retry with SAME `commandId` after pre-send / lost-ACK drop must NOT crash with SQLITE_CONSTRAINT!
await runProbe(
  "B4 client-approve-card-retry-idempotency",
  async () => {
    const gw = await startLiveGatewayServer();
    let approvedCount = 0;
    const host = await startAgentHostDaemon({
      agentId: "ag-1",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: os.tmpdir(),
      customProvider: {
        startTurn: (inp) => {
          setTimeout(() => {
            host.kernel.reportFromProviderIfRunCurrent({
              reportId: "r-st",
              conversationId: "cv-1",
              runId: inp.runId,
              runAttemptId: inp.runAttemptId,
              nowMs: Date.now(),
              mutation: { kind: "turn_started" },
            });
            host.kernel.reportFromProviderIfRunCurrent({
              reportId: "r-ix",
              conversationId: "cv-1",
              runId: inp.runId,
              runAttemptId: inp.runAttemptId,
              nowMs: Date.now(),
              mutation: {
                kind: "interaction_requested",
                itemId: "card-1",
                interactionId: "ix-1",
                promptPreview: "Approve?",
                options: [{ id: "yes", label: "Yes", effect: "grant" }],
              },
            });
          }, 10);
        },
        interruptTurn: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        applyDecision: () => {
          approvedCount += 1;
        },
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-1",
    });
    try {
      await phone.connect();
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "mk",
        command: { kind: "conversation.create", conversationId: "cv-1", title: "T", nowMs: Date.now() },
      });
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "sub",
        command: {
          kind: "turn.submit",
          conversationId: "cv-1",
          runId: "r1",
          userItemId: "u1",
          assistantItemId: "a1",
          promptText: "go",
          nowMs: Date.now(),
        },
      });
      const items = await waitForCondition(
        "card ready",
        async () => {
          await phone.syncAgent("ag-1");
          return await phone.loadTimelineRange("ag-1", "cv-1", 1, 3);
        },
        (arr) => arr.some((x) => x.payload.kind === "interaction_card"),
        3000,
      );
      const card = items.find((x) => x.payload.kind === "interaction_card");
      const target = phone.bindApprovalTarget("ag-1", "cv-1", card.convSeq);

      const first = await phone.approveCard({
        agentId: "ag-1",
        conversationId: "cv-1",
        convSeq: card.convSeq,
        optionId: "yes",
        commandId: "same-approve-cmd",
        renderedTarget: target,
      });
      // Retry the EXACT SAME `commandId` (e.g. mobile UI retry after lost ACK):
      let secondState = "err";
      try {
        const second = await phone.approveCard({
          agentId: "ag-1",
          conversationId: "cv-1",
          convSeq: card.convSeq,
          optionId: "yes",
          commandId: "same-approve-cmd",
          renderedTarget: target,
        });
        secondState = second.payload.kind === "interaction_card" ? second.payload.state : "other";
      } catch (e) {
        secondState = e instanceof Error ? e.message : String(e);
      }
      await new Promise((r) => setTimeout(r, 40));
      return {
        firstState: first.payload.kind === "interaction_card" ? first.payload.state : "other",
        secondState,
        approvedCount,
      };
    } finally {
      await phone.close();
      await host.close();
      await gw.close();
    }
  },
  (r) =>
    r.firstState === "decision_accepted" &&
    (r.secondState === "decision_accepted" || r.secondState === "decision_applied") &&
    r.approvedCount === 1,
);

// B5 (P1): ACP child process unexpected exit/crash must invalidate cached `acpClient` and respawn cleanly on next turn!
await runProbe(
  "B5 acp-subprocess-crash-auto-respawn",
  async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "adv-b5-"));
    const peerPath = writeCustomAcpPeerScript(ROOT_DIR);
    const gw = await startLiveGatewayServer();
    const host = await startAgentHostDaemon({
      agentId: "ag-1",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: tmp,
      acpCommand: process.execPath,
      acpArgs: ["--no-warnings", peerPath],
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-1",
    });
    try {
      await phone.connect();
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "mk-1",
        command: {
          kind: "conversation.create",
          conversationId: "cv-crash",
          title: "Crash Conv",
          providerInstanceId: "inst_acp_local",
          nativeThreadRef: "t-crash",
          nowMs: Date.now(),
        },
      });
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "mk-2",
        command: {
          kind: "conversation.create",
          conversationId: "cv-healthy",
          title: "Healthy Conv",
          providerInstanceId: "inst_acp_local",
          nativeThreadRef: "t-healthy",
          nowMs: Date.now(),
        },
      });

      // Turn 1 triggers ACP subprocess `process.exit(42)` mid-prompt:
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "sub-crash",
        command: {
          kind: "turn.submit",
          conversationId: "cv-crash",
          runId: "r-crash",
          userItemId: "u-c",
          assistantItemId: "a-c",
          promptText: "[EXIT_CRASH] boom",
          nowMs: Date.now(),
        },
      });
      await new Promise((r) => setTimeout(r, 900));

      // Turn 2 on `cv-healthy` MUST automatically respawn a fresh ACP subprocess and succeed!
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "sub-ok",
        command: {
          kind: "turn.submit",
          conversationId: "cv-healthy",
          runId: "r-ok",
          userItemId: "u-ok",
          assistantItemId: "a-ok",
          promptText: "healthy turn after peer crash",
          nowMs: Date.now(),
        },
      });

      let healthyStatus = "timeout";
      try {
        const items = await waitForCondition(
          "healthy turn completes after respawn",
          async () => {
            await phone.syncAgent("ag-1");
            return await phone.loadTimelineRange("ag-1", "cv-healthy", 1, 2);
          },
          (arr) =>
            arr.some(
              (x) =>
                x.itemId === "a-ok" &&
                x.payload.kind === "assistant_message" &&
                (x.payload.status === "completed" || x.payload.status === "failed"),
            ),
          3500,
        );
        const aOk = items.find((x) => x.itemId === "a-ok");
        healthyStatus = aOk?.payload.kind === "assistant_message" ? aOk.payload.status : "missing";
      } catch {
        healthyStatus = "timeout";
      }
      return { healthyStatus };
    } finally {
      await phone.close();
      await host.close();
      await gw.close();
      fs.rmSync(peerPath, { force: true });
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  },
  (r) => r.healthyStatus === "completed",
);

// B6 (P1): Restoring Session B (`session/resume`) MUST NOT drop live streaming chunks from concurrently active Session A!
await runProbe(
  "B6 restoring-session-b-drops-session-a-stream",
  async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "adv-b6-"));
    fs.writeFileSync(
      path.join(tmp, ".amg-effect-acp-sessions.json"),
      JSON.stringify({ ref_slow_restore: "sess_slow_restore_1" }),
    );
    const peerPath = writeCustomAcpPeerScript(ROOT_DIR);
    const gw = await startLiveGatewayServer();
    const host = await startAgentHostDaemon({
      agentId: "ag-1",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: tmp,
      acpCommand: process.execPath,
      acpArgs: ["--no-warnings", peerPath],
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-1",
    });
    try {
      await phone.connect();
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "mkA",
        command: {
          kind: "conversation.create",
          conversationId: "cv-live",
          title: "Live",
          providerInstanceId: "inst_acp_local",
          nativeThreadRef: "ref_live_new",
          nowMs: Date.now(),
        },
      });
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "mkB",
        command: {
          kind: "conversation.create",
          conversationId: "cv-restore",
          title: "Restore",
          providerInstanceId: "inst_acp_local",
          nativeThreadRef: "ref_slow_restore",
          nowMs: Date.now(),
        },
      });

      // Start `cv-live` (emits output after 60ms) AND concurrently start `cv-restore` (holds `loadSession` for 180ms):
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "subLive",
        command: {
          kind: "turn.submit",
          conversationId: "cv-live",
          runId: "r-live",
          userItemId: "u-l",
          assistantItemId: "a-l",
          promptText: "[STREAM_DELAY_60MS] LIVE_TEXT_MUST_SURVIVE",
          nowMs: Date.now(),
        },
      });
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "subRestore",
        command: {
          kind: "turn.submit",
          conversationId: "cv-restore",
          runId: "r-res",
          userItemId: "u-r",
          assistantItemId: "a-r",
          promptText: "RESTORED_TURN",
          nowMs: Date.now(),
        },
      });

      const items = await waitForCondition(
        "cv-live completes",
        async () => {
          await phone.syncAgent("ag-1");
          return await phone.loadTimelineRange("ag-1", "cv-live", 1, 2);
        },
        (arr) =>
          arr.some(
            (x) =>
              x.itemId === "a-l" &&
              x.payload.kind === "assistant_message" &&
              x.payload.status === "completed",
          ),
        3500,
      );
      const aLive = items.find((x) => x.itemId === "a-l");
      const preview = aLive?.payload.kind === "assistant_message" ? aLive.payload.textPreview : "";
      return { preview };
    } finally {
      await phone.close();
      await host.close();
      await gw.close();
      fs.rmSync(peerPath, { force: true });
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  },
  (r) => r.preview.includes("LIVE_TEXT_MUST_SURVIVE"),
);

// B7 (P1): Client SDK must automatically recover from unexpected server-side Northbound WebSocket drop & re-sync!
await runProbe(
  "B7 client-auto-reconnect-after-socket-drop",
  async () => {
    const gw = await startLiveGatewayServer();
    const host = await startAgentHostDaemon({
      agentId: "ag-1",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: os.tmpdir(),
      customProvider: {
        startTurn: () => {},
        interruptTurn: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        applyDecision: () => {},
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-drop",
    });
    try {
      await phone.connect();
      await phone.syncAgent("ag-1");

      // Abruptly terminate Phone's Northbound WebSocket on the server (simulating NAT / Wi-Fi drop):
      gw.terminateNorthboundSocketsForAccountForTest("acc-1");
      await new Promise((r) => setTimeout(r, 40));

      // Foreground resume detects dead socket, dials `gen 2` replacement socket, AND automatically re-arms `syncWait`:
      const raceRes = await phone.resumeForeground();
      host.kernel.createConversation({
        conversationId: "cv-auto-push",
        principalId: "acc-1",
        commandId: "mk-auto",
        title: "Auto Push After Reconnect",
        nowMs: Date.now(),
      });
      const foundWithoutManualSync = await waitForCondition(
        "auto push after gen-2 reconnect",
        () =>
          phone
            .getSnapshot()
            .conversations.some((c) => c.conversationId === "cv-auto-push"),
        (v) => v === true,
        1500,
      );
      return { raceRes, foundWithoutManualSync };
    } finally {
      await phone.close();
      await host.close();
      await gw.close();
    }
  },
  (r) =>
    r.raceRes.winner === "replacement_socket" &&
    r.raceRes.socketGeneration === 2 &&
    r.foundWithoutManualSync === true,
);

// B8 (P1): Unauthenticated / cross-account `/southbound/data` socket MUST NOT be able to inject spoofed output chunks!
await runProbe(
  "B8 southbound-data-channel-cross-account-spoof-blocked",
  async () => {
    const gw = await startLiveGatewayServer();
    const host = await startAgentHostDaemon({
      agentId: "ag-legit",
      accountId: "acc-owner",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: os.tmpdir(),
      customProvider: {
        startTurn: () => {},
        interruptTurn: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        applyDecision: () => {},
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-owner",
      deviceId: "dev-owner",
    });
    try {
      await phone.connect();
      let spoofCloseCode = 0;
      const spoofWs = await new Promise((resolve) => {
        const w = new WebSocket(`${gw.wsBaseUrl}/southbound/data`);
        w.on("close", (code) => {
          spoofCloseCode = code;
        });
        w.once("open", () => resolve(w));
      });
      // Attempt to inject fake terminal output into `acc-owner`'s `run-1` without owning `ag-legit`:
      spoofWs.send(
        JSON.stringify({
          type: "DATA_OUTPUT_CHUNK",
          agentId: "ag-evil",
          accountId: "acc-owner",
          conversationId: "cv-1",
          runId: "run-1",
          mode: "delta",
          chunk: "SPOOFED_TERMINAL_INJECTION",
        }),
      );
      await new Promise((r) => setTimeout(r, 80));
      const leaked = phone.getSnapshot().liveOutputByRunId["run-1"] ?? "";
      return { spoofCloseCode, leaked };
    } finally {
      await phone.close();
      await host.close();
      await gw.close();
    }
  },
  (r) => r.spoofCloseCode === 1008 && r.leaked === "",
);

// ============================================================================
// ROUND 2 ADVERSARIAL PROBES (B9 - B15)
// ============================================================================

// B9 (P0): Online approval stalled past `onlineLeaseMs` MUST be fenced via `reconcileOrCloseEligibility`
// (`approvedCount === 0`) AND settled as `{ found: true, status: "expired" }` (NEVER deleted by `abort_pre_registered_online_rejection`!).
await runProbe(
  "B9 online-approval-lease-expiry-fence-and-ledger-preservation",
  async () => {
    const gw = await startLiveGatewayServer({ onlineLeaseMs: 120 });
    let approvedCount = 0;
    const host = await startAgentHostDaemon({
      agentId: "ag-1",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: os.tmpdir(),
      customProvider: {
        startTurn: (inp) => {
          setTimeout(() => {
            host.kernel.reportFromProviderIfRunCurrent({
              reportId: "r-b9-st",
              conversationId: "cv-1",
              runId: inp.runId,
              runAttemptId: inp.runAttemptId,
              nowMs: Date.now(),
              mutation: { kind: "turn_started" },
            });
            host.kernel.reportFromProviderIfRunCurrent({
              reportId: "r-b9-ix",
              conversationId: "cv-1",
              runId: inp.runId,
              runAttemptId: inp.runAttemptId,
              nowMs: Date.now(),
              mutation: {
                kind: "interaction_requested",
                itemId: "card-b9",
                interactionId: "ix-b9",
                promptPreview: "Deploy prod?",
                options: [{ id: "allow", label: "Allow", effect: "grant" }],
              },
            });
          }, 10);
        },
        interruptTurn: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        applyDecision: () => {
          approvedCount += 1;
        },
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-b9",
    });
    try {
      await phone.connect();
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "mk-b9",
        command: { kind: "conversation.create", conversationId: "cv-1", title: "B9", nowMs: Date.now() },
      });
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "sub-b9",
        command: {
          kind: "turn.submit",
          conversationId: "cv-1",
          runId: "r-b9",
          userItemId: "u-b9",
          assistantItemId: "a-b9",
          promptText: "deploy",
          nowMs: Date.now(),
        },
      });
      const items = await waitForCondition(
        "b9 card ready",
        async () => {
          await phone.syncAgent("ag-1");
          return await phone.loadTimelineRange("ag-1", "cv-1", 1, 3);
        },
        (arr) => arr.some((x) => x.payload.kind === "interaction_card"),
        3000,
      );
      const card = items.find((x) => x.payload.kind === "interaction_card");
      const target = phone.bindApprovalTarget("ag-1", "cv-1", card.convSeq);

      // Delay ONLY `interaction.resolve` inside Host's `consumeMailboxCommand` by 240ms (> 120ms `onlineLeaseMs`),
      // while allowing `reconcileOrCloseCommandEligibility` to run immediately when Gateway's lease expires!
      const origConsume = host.kernel.consumeMailboxCommand.bind(host.kernel);
      let delayedConsumePromise = Promise.resolve();
      host.kernel.consumeMailboxCommand = (inp) => {
        if (inp.command.kind === "interaction.resolve") {
          // Simulate delayed arrival on Host: defer execution by 240ms while holding an artificial async stall
          throw new Error("__SIMULATE_ASYNC_STALL_NOT_SUPPORTED_IN_SYNC_KERNEL__");
        }
        return origConsume(inp);
      };
      // Restore sync kernel method and instead intercept the Southbound `host.consumeMailboxCommand` frame on Host's control socket
      // by wrapping `origConsume` via `setTimeout` at the RPC handler level? Even simpler: delay `SOUTH_RPC_REQ` delivery on Gateway's
      // `ws.send` for `host.consumeMailboxCommand` (`interaction.resolve`) by 240ms!
      host.kernel.consumeMailboxCommand = origConsume;
      for (const clientWs of gw.debugSouthControlClients?.() ?? []) {
        const origSend = clientWs.send.bind(clientWs);
        clientWs.send = (data, ...rest) => {
          const str = String(data);
          if (str.includes('"host.consumeMailboxCommand"') && str.includes('"interaction.resolve"')) {
            delayedConsumePromise = new Promise((resolve) => {
              setTimeout(() => {
                if (clientWs.readyState === clientWs.OPEN) {
                  origSend(data, ...rest);
                }
                resolve();
              }, 240);
            });
            return;
          }
          return origSend(data, ...rest);
        };
      }
      // Fallback if `debugSouthControlClients` is not yet implemented on `gw`: also test direct `COMMAND_COMMIT_ELIGIBILITY_CLOSED`!
      if (!gw.debugSouthControlClients) {
        host.kernel.reconcileOrCloseCommandEligibility({
          principalId: "acc-1",
          commandId: "cmd-b9-stalled",
          submittedEventLogId: target.eventLogId,
          dispatchedEventLogId: target.eventLogId,
          commandCreatedAtMs: Date.now(),
          payloadSha256: "",
          nowMs: Date.now(),
        });
      }

      let approveErrCode = "NO_ERROR";
      try {
        await phone.approveCard({
          agentId: "ag-1",
          conversationId: "cv-1",
          convSeq: card.convSeq,
          optionId: "allow",
          commandId: "cmd-b9-stalled",
          renderedTarget: target,
        });
      } catch (err) {
        approveErrCode = err && typeof err === "object" && "code" in err ? err.code : String(err);
      }
      await delayedConsumePromise;
      await new Promise((r) => setTimeout(r, 120));

      const outcome = gw.kernel.getMailboxCommandOutcome({
        accountId: "acc-1",
        agentId: "ag-1",
        clientCommandId: "cmd-b9-stalled",
      });
      return {
        hasSouthHook: Boolean(gw.debugSouthControlClients),
        approveErrCode,
        approvedCount,
        outcomeFound: outcome.found,
        outcomeStatus: outcome.found ? outcome.status : null,
      };
    } finally {
      await phone.close();
      await host.close();
      await gw.close();
    }
  },
  (r) =>
    r.hasSouthHook === true &&
    r.approvedCount === 0 &&
    r.outcomeFound === true &&
    r.outcomeStatus === "expired",
);

// B10 (P0): `revokeAgentCredential` MUST immediately terminate active Southbound Control & Data WebSockets
// and block any subsequent `DATA_OUTPUT_CHUNK` or `SOUTH_COMMITTED_BATCH` from reaching Northbound clients!
await runProbe(
  "B10 live-credential-revocation-kills-southbound-sockets",
  async () => {
    const gw = await startLiveGatewayServer();
    const host = await startAgentHostDaemon({
      agentId: "ag-rev",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: os.tmpdir(),
      customProvider: {
        startTurn: () => {},
        interruptTurn: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        applyDecision: () => {},
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-b10",
    });
    try {
      await phone.connect();
      await phone.syncAgent("ag-rev");

      // Revoke `ag-rev` while Control & Data WSS are live and authenticated:
      gw.kernel.revokeAgentCredential("acc-1", "ag-rev");
      await new Promise((r) => setTimeout(r, 80));

      // Attempt to stream terminal output & commit a new conversation from the revoked Host:
      host.emitBulkDataStreamForTest({
        conversationId: "cv-after-revoke",
        runId: "run-after-revoke",
        chunkCount: 2,
        chunkBytes: 32,
      });
      host.kernel.createConversation({
        conversationId: "cv-after-revoke",
        principalId: "acc-1",
        commandId: "mk-after-revoke",
        title: "Should Be Blocked",
        nowMs: Date.now(),
      });
      await new Promise((r) => setTimeout(r, 100));

      const snap = phone.getSnapshot();
      const leakedOutput = snap.liveOutputByRunId["run-after-revoke"] ?? "";
      const leakedConv = snap.conversations.some((c) => c.conversationId === "cv-after-revoke");
      return { leakedOutputLen: leakedOutput.length, leakedConv };
    } finally {
      await phone.close();
      await host.close();
      await gw.close();
    }
  },
  (r) => r.leakedOutputLen === 0 && r.leakedConv === false,
);

// B11 (P0): Client `approveCard` pre-commit rejection (`OFFLINE_COMMAND_KIND_FORBIDDEN`) AND lost-before-Gateway
// `'submitting'` row across Host DR `eventLogId` rotation MUST NEVER execute a stale/rejected approval!
await runProbe(
  "B11 client-approve-precommit-rejection-and-dr-supersede-guard",
  async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "adv-b11-"));
    const hostDbPath = path.join(tmp, "host.sqlite");
    const gw = await startLiveGatewayServer();
    let approvedCount = 0;
    const makeProvider = (getHost) => ({
      startTurn: (inp) => {
        setTimeout(() => {
          const h = getHost();
          if (!h) return;
          h.kernel.reportFromProviderIfRunCurrent({
            reportId: `r-st-${inp.runAttemptId}`,
            conversationId: "cv-1",
            runId: inp.runId,
            runAttemptId: inp.runAttemptId,
            nowMs: Date.now(),
            mutation: { kind: "turn_started" },
          });
          h.kernel.reportFromProviderIfRunCurrent({
            reportId: `r-ix-${inp.runAttemptId}`,
            conversationId: "cv-1",
            runId: inp.runId,
            runAttemptId: inp.runAttemptId,
            nowMs: Date.now(),
            mutation: {
              kind: "interaction_requested",
              itemId: "card-same",
              interactionId: "ix-same",
              promptPreview: "Rm -rf?",
              options: [{ id: "yes", label: "Yes", effect: "grant" }],
            },
          });
        }, 10);
      },
      interruptTurn: () => {},
      abortStartingTurn: () => ({ outcome: "terminated" }),
      applyDecision: () => {
        approvedCount += 1;
      },
      inspectTurnAfterCrash: () => ({ status: "running" }),
    });

    let host1 = null;
    host1 = await startAgentHostDaemon({
      agentId: "ag-1",
      accountId: "acc-1",
      dbPath: hostDbPath,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: tmp,
      customProvider: makeProvider(() => host1),
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-b11",
    });
    try {
      await phone.connect();
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "mk-b11",
        command: { kind: "conversation.create", conversationId: "cv-1", title: "B11", nowMs: Date.now() },
      });
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "sub-b11",
        command: {
          kind: "turn.submit",
          conversationId: "cv-1",
          runId: "r-b11",
          userItemId: "u-b11",
          assistantItemId: "a-b11",
          promptText: "danger",
          nowMs: Date.now(),
        },
      });
      const items = await waitForCondition(
        "b11 card ready",
        async () => {
          await phone.syncAgent("ag-1");
          return await phone.loadTimelineRange("ag-1", "cv-1", 1, 3);
        },
        (arr) => arr.some((x) => x.payload.kind === "interaction_card"),
        3000,
      );
      const card = items.find((x) => x.payload.kind === "interaction_card");
      const targetL1 = phone.bindApprovalTarget("ag-1", "cv-1", card.convSeq);

      // 1a. Simulate pre-Gateway network drop (`blackholeNorthboundSocketsForAccountForTest` + socket terminate)
      // while clicking `cmd-pre-gw-lost` on `L1`, leaving `local_status = 'submitting'` and `found === false` on Gateway!
      gw.blackholeNorthboundSocketsForAccountForTest("acc-1");
      const lostPromise = phone
        .approveCard({
          agentId: "ag-1",
          conversationId: "cv-1",
          convSeq: card.convSeq,
          optionId: "yes",
          commandId: "cmd-pre-gw-lost",
          renderedTarget: targetL1,
        })
        .catch((e) => (e && typeof e === "object" && "code" in e ? e.code : String(e)));
      await new Promise((r) => setTimeout(r, 40));
      gw.terminateNorthboundSocketsForAccountForTest("acc-1");
      const preGwDropCode = await lostPromise;
      await phone.resumeForeground();

      // 1b. Now take `host1` offline and click `cmd-offline-rejected` -> fails pre-commit (`OFFLINE_COMMAND_KIND_FORBIDDEN`):
      const h1 = host1;
      host1 = null;
      await h1.close();
      await new Promise((r) => setTimeout(r, 50));

      let offlineErrCode = "NONE";
      try {
        await phone.approveCard({
          agentId: "ag-1",
          conversationId: "cv-1",
          convSeq: card.convSeq,
          optionId: "yes",
          commandId: "cmd-offline-rejected",
          renderedTarget: targetL1,
        });
      } catch (err) {
        offlineErrCode = err && typeof err === "object" && "code" in err ? err.code : String(err);
      }

      // 2. Host comes back online after DR rotation (`:memory:` -> `L2`) and creates a brand-new task
      // that reuses `(cv-1, convSeq=3, card-same, ix-same)`!
      let host2 = null;
      host2 = await startAgentHostDaemon({
        agentId: "ag-1",
        accountId: "acc-1",
        dbPath: ":memory:",
        gatewayWsBaseUrl: gw.wsBaseUrl,
        workspaceDir: tmp,
        customProvider: makeProvider(() => host2),
      });
      try {
        // Sync Phone onto `host2`'s brand-new `eventLogId` (`L2 !== L1`) first, then create a task on `L2`
        // that reuses the exact same `(cv-1, convSeq=3, card-same, ix-same)` identifiers:
        await phone.syncAgent("ag-1");
        await phone.submitMailboxCommand({
          agentId: "ag-1",
          clientCommandId: "mk-b11-l2",
          command: { kind: "conversation.create", conversationId: "cv-1", title: "B11 L2", nowMs: Date.now() },
        });
        await phone.submitMailboxCommand({
          agentId: "ag-1",
          clientCommandId: "sub-b11-l2",
          command: {
            kind: "turn.submit",
            conversationId: "cv-1",
            runId: "r-b11-l2",
            userItemId: "u-b11",
            assistantItemId: "a-b11",
            promptText: "new task on L2",
            nowMs: Date.now(),
          },
        });
        await waitForCondition(
          "b11 L2 card ready",
          async () => {
            await phone.syncAgent("ag-1");
            const arr = await phone.loadTimelineRange("ag-1", "cv-1", 1, 3);
            return arr.some((x) => x.payload.kind === "interaction_card");
          },
          (v) => v === true,
          3000,
        );

        // Retrying `cmd-offline-rejected` MUST fail with `OFFLINE_COMMAND_KIND_FORBIDDEN` (`approvedCount === 0`)!
        let retryRejectedCode = "EXECUTED_UNEXPECTEDLY";
        try {
          await phone.approveCard({
            agentId: "ag-1",
            conversationId: "cv-1",
            convSeq: card.convSeq,
            optionId: "yes",
            commandId: "cmd-offline-rejected",
            renderedTarget: targetL1,
          });
        } catch (err) {
          retryRejectedCode =
            err && typeof err === "object" && "code" in err ? err.code : String(err);
        }

        // Retrying `cmd-pre-gw-lost` (dropped before reaching Gateway on L1!) after syncing L2 MUST fail
        // with `APPROVAL_ORIGINAL_TARGET_SUPERSEDED` (`approvedCount === 0`)!
        let retrySupersededCode = "EXECUTED_UNEXPECTEDLY";
        try {
          await phone.approveCard({
            agentId: "ag-1",
            conversationId: "cv-1",
            convSeq: card.convSeq,
            optionId: "yes",
            commandId: "cmd-pre-gw-lost",
            renderedTarget: targetL1,
          });
        } catch (err) {
          retrySupersededCode =
            err && typeof err === "object" && "code" in err ? err.code : String(err);
        }
        return {
          preGwDropCode,
          offlineErrCode,
          retryRejectedCode,
          retrySupersededCode,
          approvedCount,
        };
      } finally {
        const h2 = host2;
        host2 = null;
        await h2.close();
      }
    } finally {
      await phone.close();
      if (host1) await host1.close();
      await gw.close();
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  },
  (r) =>
    r.offlineErrCode === "OFFLINE_COMMAND_KIND_FORBIDDEN" &&
    r.retryRejectedCode === "OFFLINE_COMMAND_KIND_FORBIDDEN" &&
    r.retrySupersededCode === "APPROVAL_ORIGINAL_TARGET_SUPERSEDED" &&
    r.approvedCount === 0,
);

// B12 (P1): Concurrent `syncAgent` calls racing against `NOTIFY_DATA` + Host DR `eventLogId` rotation
// MUST serialize cleanly per agent with ZERO `CURSOR_EPOCH_CHANGED` / `STALE_EVENT_LOG_RELOAD_REQUIRED` crashes!
await runProbe(
  "B12 concurrent-sync-agent-and-dr-rotation-serialization",
  async () => {
    const gw = await startLiveGatewayServer();
    let host = await startAgentHostDaemon({
      agentId: "ag-1",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: os.tmpdir(),
      customProvider: {
        startTurn: () => {},
        interruptTurn: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        applyDecision: () => {},
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-b12",
    });
    try {
      await phone.connect();
      host.kernel.createConversation({
        conversationId: "cv-init",
        principalId: "acc-1",
        commandId: "mk-init",
        title: "Init L1",
        nowMs: Date.now(),
      });
      await phone.syncAgent("ag-1");

      // Rotate Host to a brand-new `:memory:` database (new `eventLogId = L2`, `too_long` reload!)
      await host.close();
      host = await startAgentHostDaemon({
        agentId: "ag-1",
        accountId: "acc-1",
        dbPath: ":memory:",
        gatewayWsBaseUrl: gw.wsBaseUrl,
        workspaceDir: os.tmpdir(),
        customProvider: {
          startTurn: () => {},
          interruptTurn: () => {},
          abortStartingTurn: () => ({ outcome: "terminated" }),
          applyDecision: () => {},
          inspectTurnAfterCrash: () => ({ status: "unknown" }),
        },
      });
      for (let i = 0; i < 6; i++) {
        host.kernel.createConversation({
          conversationId: `cv-l2-${i}`,
          principalId: "acc-1",
          commandId: `mk-l2-${i}`,
          title: `L2 Conv ${i}`,
          nowMs: Date.now() + i,
        });
      }

      // Fire 6 concurrent `syncAgent("ag-1")` calls at the exact moment `L1 -> L2` `too_long` reload happens!
      const results = await Promise.allSettled(
        Array.from({ length: 6 }, () => phone.syncAgent("ag-1")),
      );
      const failures = results
        .filter((r) => r.status === "rejected")
        .map((r) => (r.reason instanceof Error ? r.reason.message : String(r.reason)));
      const convCount = phone.getSnapshot().conversations.length;
      return { failures, convCount };
    } finally {
      await phone.close();
      await host.close();
      await gw.close();
    }
  },
  (r) => r.failures.length === 0 && r.convCount === 6,
);

// B13 (P1): `Early Stop` grace timeout MUST fire automatically in `AgentHostDaemon` when an ACP CLI wedges
// before `turn_started`, killing the wedged subprocess and transitioning the Run to `interrupted`!
await runProbe(
  "B13 early-stop-grace-timeout-reaps-wedged-acp-startup",
  async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "adv-b13-"));
    const peerPath = writeCustomAcpPeerScript(ROOT_DIR);
    const gw = await startLiveGatewayServer();
    const host = await startAgentHostDaemon({
      agentId: "ag-1",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: tmp,
      acpCommand: process.execPath,
      acpArgs: ["--no-warnings", peerPath],
      earlyStopGraceMs: 220,
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-b13",
    });
    try {
      await phone.connect();
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "mk-b13",
        command: {
          kind: "conversation.create",
          conversationId: "cv-wedge",
          title: "Wedge",
          providerInstanceId: "inst_acp_local",
          nativeThreadRef: "ref_wedge",
          nowMs: Date.now(),
        },
      });
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "sub-wedge",
        command: {
          kind: "turn.submit",
          conversationId: "cv-wedge",
          runId: "r-wedge",
          userItemId: "u-w",
          assistantItemId: "a-w",
          promptText: "[HANG_BEFORE_START] freeze forever",
          nowMs: Date.now(),
        },
      });
      // Give EffectWorker 80ms to dispatch `startTurn` to the wedged ACP subprocess:
      await new Promise((r) => setTimeout(r, 80));

      // User clicks Stop while `provider_turn_started === 0` (`Early Stop` gate -> `cancelling` + `pending_interrupt = 1`):
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "stop-wedge",
        command: {
          kind: "turn.interrupt",
          conversationId: "cv-wedge",
          runId: "r-wedge",
          nowMs: Date.now(),
        },
      });

      // Wait up to 1,200ms for `AgentHostDaemon` background timer to enforce `earlyStopGraceMs` (220ms) and reap!
      let finalStatus = "stuck_cancelling";
      try {
        const items = await waitForCondition(
          "wedged turn reaped to interrupted",
          async () => {
            await phone.syncAgent("ag-1");
            return await phone.loadTimelineRange("ag-1", "cv-wedge", 1, 2);
          },
          (arr) =>
            arr.some(
              (x) =>
                x.itemId === "a-w" &&
                x.payload.kind === "assistant_message" &&
                x.payload.status === "interrupted",
            ),
          1200,
        );
        const item = items.find((x) => x.itemId === "a-w");
        finalStatus = item?.payload.kind === "assistant_message" ? item.payload.status : "missing";
      } catch {
        finalStatus = "stuck_cancelling";
      }
      return { finalStatus };
    } finally {
      await phone.close();
      await host.close();
      await gw.close();
      fs.rmSync(peerPath, { force: true });
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  },
  (r) => r.finalStatus === "interrupted",
);

// B14 (P1): When `abortStartingTurn` kills a wedged ACP subprocess, another conversation (`cv-collateral`)
// waiting on `permissionWaiters` on that same subprocess MUST NOT leak forever in `waiting_interaction`,
// AND a subsequent turn (`cv-fresh`) MUST respawn cleanly and complete!
await runProbe(
  "B14 early-stop-kill-cleans-collateral-turns-and-respawns",
  async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "adv-b14-"));
    const peerPath = writeCustomAcpPeerScript(ROOT_DIR);
    const gw = await startLiveGatewayServer();
    const host = await startAgentHostDaemon({
      agentId: "ag-1",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: tmp,
      acpCommand: process.execPath,
      acpArgs: ["--no-warnings", peerPath],
      earlyStopGraceMs: 200,
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-b14",
    });
    try {
      await phone.connect();
      for (const cv of ["cv-collateral", "cv-wedged"]) {
        await phone.submitMailboxCommand({
          agentId: "ag-1",
          clientCommandId: `mk-${cv}`,
          command: {
            kind: "conversation.create",
            conversationId: cv,
            title: cv,
            providerInstanceId: "inst_acp_local",
            nativeThreadRef: `ref_${cv}`,
            nowMs: Date.now(),
          },
        });
      }
      // 1. Put `cv-collateral` into `waiting_interaction` (holding a `permissionWaiters` Deferred on ACP pid 1):
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "sub-col",
        command: {
          kind: "turn.submit",
          conversationId: "cv-collateral",
          runId: "r-col",
          userItemId: "u-col",
          assistantItemId: "a-col",
          promptText: "[NEED_PERM] COLLATERAL_TASK",
          nowMs: Date.now(),
        },
      });
      await waitForCondition(
        "collateral waiting_interaction",
        async () => {
          await phone.syncAgent("ag-1");
          return phone
            .getSnapshot()
            .conversations.find((c) => c.conversationId === "cv-collateral")?.activeRunState;
        },
        (st) => st === "waiting_interaction",
        3000,
      );

      // 2. Wedge `cv-wedged` before `turn_started` and trigger `abortStartingTurn` (either via daemon timer or direct call):
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "sub-wed",
        command: {
          kind: "turn.submit",
          conversationId: "cv-wedged",
          runId: "r-wed",
          userItemId: "u-wed",
          assistantItemId: "a-wed",
          promptText: "[HANG_BEFORE_START] wedge",
          nowMs: Date.now(),
        },
      });
      await new Promise((r) => setTimeout(r, 80));
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "stop-wed",
        command: {
          kind: "turn.interrupt",
          conversationId: "cv-wedged",
          runId: "r-wed",
          nowMs: Date.now(),
        },
      });
      // Allow timer (or manual fallback so B14 specifically isolates the `abortStartingTurn` collateral leak even before B13 fix!):
      await new Promise((r) => setTimeout(r, 260));
      host.kernel.enforceEarlyStopGraceTimeout(Date.now() + 5000);

      // `cv-collateral` MUST settle out of `waiting_interaction` (NOT stay permanently zombied forever!):
      let collateralStatus = "zombied_waiting_interaction";
      try {
        collateralStatus = await waitForCondition(
          "collateral settles after shared ACP kill",
          async () => {
            await phone.syncAgent("ag-1");
            return (
              phone
                .getSnapshot()
                .conversations.find((c) => c.conversationId === "cv-collateral")
                ?.activeRunState ?? "idle"
            );
          },
          (st) => st !== "waiting_interaction" && st !== "running",
          1500,
        );
      } catch {
        collateralStatus = "zombied_waiting_interaction";
      }

      // 3. Submit a brand-new turn on `cv-wedged` -> MUST respawn ACP pid 2 and complete!
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "sub-after-kill",
        command: {
          kind: "turn.submit",
          conversationId: "cv-wedged",
          runId: "r-after-kill",
          userItemId: "u-ak",
          assistantItemId: "a-ak",
          promptText: "fresh turn after early stop kill",
          nowMs: Date.now(),
        },
      });
      let freshCompleted = false;
      try {
        await waitForCondition(
          "fresh turn completes",
          async () => {
            await phone.syncAgent("ag-1");
            const items = await phone.loadTimelineRange("ag-1", "cv-wedged", 1, 4);
            return items.some(
              (x) =>
                x.itemId === "a-ak" &&
                x.payload.kind === "assistant_message" &&
                x.payload.status === "completed",
            );
          },
          (v) => v === true,
          3000,
        );
        freshCompleted = true;
      } catch {
        freshCompleted = false;
      }
      return { collateralStatus, freshCompleted };
    } finally {
      await phone.close();
      await host.close();
      await gw.close();
      fs.rmSync(peerPath, { force: true });
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  },
  (r) => r.collateralStatus !== "zombied_waiting_interaction" && r.freshCompleted === true,
);

// B15 (P1): `POST /auth/ws-ticket` MUST reject missing/oversized identifiers & >16KiB body bombs,
// AND Client `silentRpcTimeoutMs` watchdog MUST recover from a half-open blackholed Northbound WebSocket!
await runProbe(
  "B15 ws-ticket-input-bounds-and-silent-socket-rpc-watchdog",
  async () => {
    const gw = await startLiveGatewayServer();
    const host = await startAgentHostDaemon({
      agentId: "ag-1",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: os.tmpdir(),
      customProvider: {
        startTurn: () => {},
        interruptTurn: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        applyDecision: () => {},
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-b15",
      silentRpcTimeoutMs: 220,
    });
    try {
      const emptyRes = await fetch(`${gw.httpBaseUrl}/auth/ws-ticket`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({}),
      });
      const hugeIdRes = await fetch(`${gw.httpBaseUrl}/auth/ws-ticket`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ accountId: "acc-1", deviceId: "d".repeat(700), platform: "ios" }),
      });
      const bombRes = await fetch(`${gw.httpBaseUrl}/auth/ws-ticket`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ accountId: "acc-1", deviceId: "dev-1", junk: "B".repeat(32_768) }),
      });

      await phone.connect();
      host.kernel.createConversation({
        conversationId: "cv-watchdog",
        principalId: "acc-1",
        commandId: "mk-wd",
        title: "Watchdog Recovery",
        nowMs: Date.now(),
      });

      // Blackhole the active server-side Northbound socket (drop all incoming messages WITHOUT closing TCP!):
      const blackholed = gw.blackholeNorthboundSocketsForAccountForTest?.("acc-1") ?? 0;

      let syncRecovered = false;
      if (blackholed > 0) {
        await Promise.race([
          phone.syncAgent("ag-1").then(() => {
            syncRecovered = true;
          }),
          new Promise((_, rej) => setTimeout(() => rej(new Error("RPC_HUNG_FOREVER")), 1200)),
        ]);
      }

      return {
        emptyStatus: emptyRes.status,
        hugeIdStatus: hugeIdRes.status,
        bombStatus: bombRes.status,
        blackholed,
        syncRecovered,
        genAfterWatchdog: phone.getSnapshot().socketGeneration,
      };
    } finally {
      await phone.close();
      await host.close();
      await gw.close();
    }
  },
  (r) =>
    r.emptyStatus === 400 &&
    r.hugeIdStatus === 400 &&
    (r.bombStatus === 413 || r.bombStatus === 400) &&
    r.blackholed === 1 &&
    r.syncRecovered === true &&
    r.genAfterWatchdog >= 2,
);

// B16 (P0): Wiped-disk / recreated-container fresh SQLite database for the same `agentId` MUST mint
// a cryptographically distinct `eventLogId` so clients at `afterPts = 5` on the destroyed DB trigger
// `too_long` reload instead of silently going blind when the new DB starts at `pts = 1`!
await runProbe(
  "B16 wiped-disk-fresh-db-unique-event-log-id-prevents-silent-blindness",
  async () => {
    const gw = await startLiveGatewayServer();
    let host1 = await startAgentHostDaemon({
      agentId: "ag-reborn",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: os.tmpdir(),
      customProvider: {
        startTurn: () => {},
        interruptTurn: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        applyDecision: () => {},
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-b16",
    });
    try {
      await phone.connect();
      const logId1 = host1.kernel.syncMeta.eventLogId;
      for (let i = 0; i < 5; i++) {
        host1.kernel.createConversation({
          conversationId: `cv-old-${i}`,
          principalId: "acc-1",
          commandId: `mk-old-${i}`,
          title: `Old ${i}`,
          nowMs: Date.now() + i,
        });
      }
      await phone.syncAgent("ag-reborn");
      await host1.close();

      // Recreate Host with a brand-new empty SQLite DB (`pts` resets to 1 < old `afterPts = 5`!):
      const host2 = await startAgentHostDaemon({
        agentId: "ag-reborn",
        accountId: "acc-1",
        dbPath: ":memory:",
        gatewayWsBaseUrl: gw.wsBaseUrl,
        workspaceDir: os.tmpdir(),
        customProvider: {
          startTurn: () => {},
          interruptTurn: () => {},
          abortStartingTurn: () => ({ outcome: "terminated" }),
          applyDecision: () => {},
          inspectTurnAfterCrash: () => ({ status: "unknown" }),
        },
      });
      try {
        const logId2 = host2.kernel.syncMeta.eventLogId;
        host2.kernel.createConversation({
          conversationId: "cv-new-after-wipe",
          principalId: "acc-1",
          commandId: "mk-new-1",
          title: "Fresh After Wipe",
          nowMs: Date.now() + 100,
        });
        await phone.syncAgent("ag-reborn");
        const convIds = phone.getSnapshot().conversations.map((c) => c.conversationId);
        return { distinctLogIds: logId1 !== logId2, convIds };
      } finally {
        await host2.close();
      }
    } finally {
      await phone.close();
      await gw.close();
    }
  },
  (r) =>
    r.distinctLogIds === true &&
    r.convIds.length === 1 &&
    r.convIds[0] === "cv-new-after-wipe",
);

// ============================================================================
// ROUND 3 ADVERSARIAL PROBES (B17 - B24)
// ============================================================================

// B17 (P0): Cross-tenant Southbound `SOUTH_COMMITTED_BATCH` & `SOUTH_PUSH_SIGNALS` injection MUST be blocked!
// An authenticated `ag-evil` (`acc-evil`, `connectionGeneration = 1`) MUST NOT be able to forge frames
// targeting `ag-victim` (`acc-victim`, also `connectionGeneration = 1`)!
await runProbe(
  "B17 cross-tenant-southbound-batch-and-push-spoofing-blocked",
  async () => {
    const gw = await startLiveGatewayServer();
    gw.kernel.registerMobilePushToken({
      accountId: "acc-victim",
      deviceId: "ios-victim-offline",
      platform: "ios",
    });
    const victimHost = await startAgentHostDaemon({
      agentId: "ag-victim",
      accountId: "acc-victim",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: os.tmpdir(),
      customProvider: {
        startTurn: () => {},
        interruptTurn: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        applyDecision: () => {},
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    const victimPhone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-victim",
      deviceId: "dev-victim",
    });
    try {
      await victimPhone.connect();
      await victimPhone.syncAgent("ag-victim");
      const victimLogId = victimHost.kernel.syncMeta.eventLogId;

      // Attacker connects legitimately as `ag-evil` under `acc-evil` (also receives `connectionGeneration = 1`!):
      let attackerCloseCode = 0;
      const evilWs = await new Promise((resolve) => {
        const w = new WebSocket(`${gw.wsBaseUrl}/southbound/control`);
        w.on("close", (code) => {
          attackerCloseCode = code;
        });
        w.once("open", () => resolve(w));
      });
      const welcomed = new Promise((resolve) => {
        evilWs.once("message", (raw) => resolve(JSON.parse(String(raw))));
      });
      evilWs.send(
        JSON.stringify({
          type: "SOUTH_HELLO",
          agentId: "ag-evil",
          accountId: "acc-evil",
          eventLogId: "elog_evil_1",
          headPts: 0,
          hasPendingApprovals: false,
        }),
      );
      await welcomed;

      // Attacker attempts to inject a fake `SOUTH_PUSH_SIGNALS` AND a fake `SOUTH_COMMITTED_BATCH` into `acc-victim`!
      evilWs.send(
        JSON.stringify({
          type: "SOUTH_PUSH_SIGNALS",
          agentId: "ag-victim",
          accountId: "acc-victim",
          signals: [
            {
              pushId: "spoof-push-1",
              accountId: "acc-victim",
              agentId: "ag-victim",
              conversationId: "cv-spoof",
              priority: "high_approval",
              title: "SPOOFED PUSH",
              body: "Approve attacker payload",
              eventUpdatedAtMs: Date.now(),
            },
          ],
        }),
      );
      evilWs.send(
        JSON.stringify({
          type: "SOUTH_COMMITTED_BATCH",
          agentId: "ag-victim",
          accountId: "acc-victim",
          eventLogId: victimLogId,
          prevPts: 0,
          hasPendingApprovals: false,
          batch: {
            pts: 1,
            createdAtMs: Date.now(),
            byteSize: 256,
            events: [
              {
                eventKind: "conv_upsert",
                conversationId: "cv-spoofed-by-evil",
                targetId: "cv-spoofed-by-evil",
                summary: {
                  agentId: "ag-victim",
                  conversationId: "cv-spoofed-by-evil",
                  accountId: "acc-victim",
                  providerInstanceId: "inst_acp_local",
                  providerKind: "acp",
                  nativeThreadRef: "ref_evil",
                  capabilities: {
                    supportsResume: true,
                    supportsCancel: true,
                    supportsApprovals: true,
                    supportsStreaming: true,
                  },
                  folder: "primary",
                  title: "SPOOFED_BY_EVIL_TENANT",
                  pinOrder: 0,
                  muted: false,
                  syncMode: "hot",
                  deleted: false,
                  maxConvSeq: 0,
                  maxVisibleSeq: 0,
                  readVisibleSeq: 0,
                  timelineRevision: 1,
                  activeRunId: null,
                  activeRunState: "idle",
                  queuedRunCount: 0,
                  queueHeld: false,
                  lastActivityAtMs: Date.now(),
                  previewText: "evil",
                },
              },
            ],
          },
        }),
      );
      await new Promise((r) => setTimeout(r, 100));
      evilWs.close();

      const spoofedConvOnVictim = victimPhone
        .getSnapshot()
        .conversations.some((c) => c.conversationId === "cv-spoofed-by-evil");
      const spoofedPushesToVictim = gw.kernel.sentSystemPushes.filter(
        (p) => p.signal.accountId === "acc-victim",
      ).length;
      return { attackerCloseCode, spoofedConvOnVictim, spoofedPushesToVictim };
    } finally {
      await victimPhone.close();
      await victimHost.close();
      await gw.close();
    }
  },
  (r) =>
    r.attackerCloseCode === 1008 &&
    r.spoofedConvOnVictim === false &&
    r.spoofedPushesToVictim === 0,
);

// B18 (P0): `AgentHostDaemon` MUST automatically reconnect Southbound Control & Data WSS after transient
// disconnect / Gateway drop, drain queued Mailbox commands, and sync commits created while offline!
await runProbe(
  "B18 host-daemon-auto-reconnects-southbound-and-drains-offline-work",
  async () => {
    const gw = await startLiveGatewayServer();
    const host = await startAgentHostDaemon({
      agentId: "ag-reconn",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: os.tmpdir(),
      reconnectDelayMs: 80,
      customProvider: {
        startTurn: () => {},
        interruptTurn: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        applyDecision: () => {},
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-b18",
    });
    try {
      await phone.connect();
      await phone.syncAgent("ag-reconn");

      // Simulate transient NAT / Gateway rolling restart dropping Host's Southbound sockets:
      for (const clientWs of gw.debugSouthControlClients()) {
        clientWs.terminate();
      }
      await new Promise((r) => setTimeout(r, 40));

      // While disconnected:
      // 1) Host commits a local event (`cv-local-while-offline`):
      host.kernel.createConversation({
        conversationId: "cv-local-while-offline",
        principalId: "acc-1",
        commandId: "mk-local-off",
        title: "Committed While Offline",
        nowMs: Date.now(),
      });
      // 2) Phone submits an offline Durable Mailbox command (`cv-queued-in-mailbox`):
      await phone.submitMailboxCommand({
        agentId: "ag-reconn",
        clientCommandId: "mk-queued-off",
        command: {
          kind: "conversation.create",
          conversationId: "cv-queued-in-mailbox",
          title: "Queued In Mailbox",
          nowMs: Date.now(),
        },
      });

      // Wait up to 1,500ms for `AgentHostDaemon` to auto-reconnect, drain Mailbox, and push `NOTIFY_HINT` -> `Phone`:
      let bothConverged = false;
      try {
        await waitForCondition(
          "host auto-reconnects and phone sees both conversations",
          () => {
            const ids = phone.getSnapshot().conversations.map((c) => c.conversationId);
            return (
              ids.includes("cv-local-while-offline") && ids.includes("cv-queued-in-mailbox")
            );
          },
          (ok) => ok === true,
          1500,
        );
        bothConverged = true;
      } catch {
        bothConverged = false;
      }
      return { bothConverged, convIds: phone.getSnapshot().conversations.map((c) => c.conversationId) };
    } finally {
      await phone.close();
      await host.close();
      await gw.close();
    }
  },
  (r) => r.bothConverged === true,
);

// B19 (P0): Two browser tabs sharing the same `accountId` AND same `deviceId` (e.g. `localStorage.deviceId`)
// MUST BOTH receive real-time `NOTIFY_DATA` updates without Tab 2 overwriting and silencing Tab 1!
await runProbe(
  "B19 multi-tab-same-device-id-concurrent-live-push",
  async () => {
    const gw = await startLiveGatewayServer();
    const host = await startAgentHostDaemon({
      agentId: "ag-1",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: os.tmpdir(),
      customProvider: {
        startTurn: () => {},
        interruptTurn: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        applyDecision: () => {},
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    const tab1 = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "web-chrome-shared-id",
      platform: "web",
    });
    const tab2 = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "web-chrome-shared-id",
      platform: "web",
    });
    try {
      await tab1.connect();
      await tab1.syncAgent("ag-1");
      await tab2.connect();
      await tab2.syncAgent("ag-1");

      host.kernel.createConversation({
        conversationId: "cv-multitab",
        principalId: "acc-1",
        commandId: "mk-mt",
        title: "Multi-Tab Live",
        nowMs: Date.now(),
      });
      await new Promise((r) => setTimeout(r, 140));

      const tab1Has = tab1
        .getSnapshot()
        .conversations.some((c) => c.conversationId === "cv-multitab");
      const tab2Has = tab2
        .getSnapshot()
        .conversations.some((c) => c.conversationId === "cv-multitab");

      // Closing Tab 2 MUST NOT break Tab 1's subsequent live push subscription!
      await tab2.close();
      await new Promise((r) => setTimeout(r, 40));
      host.kernel.createConversation({
        conversationId: "cv-after-tab2-close",
        principalId: "acc-1",
        commandId: "mk-mt-2",
        title: "After Tab 2 Close",
        nowMs: Date.now() + 10,
      });
      await new Promise((r) => setTimeout(r, 140));
      const tab1StillLive = tab1
        .getSnapshot()
        .conversations.some((c) => c.conversationId === "cv-after-tab2-close");

      return { tab1Has, tab2Has, tab1StillLive };
    } finally {
      await tab1.close();
      await tab2.close().catch(() => {});
      await host.close();
      await gw.close();
    }
  },
  (r) => r.tab1Has === true && r.tab2Has === true && r.tab1StillLive === true,
);

// B20 (P1): Live `NOTIFY_DATA` arriving while `sync.getDifference` RPC is in flight MUST NOT crash
// `syncAgent` with `STALE_EVENT_LOG_RELOAD_REQUIRED`!
await runProbe(
  "B20 notify-data-arrival-mid-get-difference-rpc-no-cursor-crash",
  async () => {
    const gw = await startLiveGatewayServer();
    const host = await startAgentHostDaemon({
      agentId: "ag-1",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: os.tmpdir(),
      customProvider: {
        startTurn: () => {},
        interruptTurn: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        applyDecision: () => {},
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-b20",
    });
    try {
      await phone.connect();
      host.kernel.createConversation({
        conversationId: "cv-1",
        principalId: "acc-1",
        commandId: "mk-1",
        title: "One",
        nowMs: Date.now(),
      });
      await phone.syncAgent("ag-1");

      // Delay Host's `host.getDifference` reply by 120ms, and while it is in flight, commit `cv-2` on Host
      // so Gateway immediately pushes `NOTIFY_DATA(pts: 2)` to Phone BEFORE `sync.getDifference` returns!
      const origGetDiff = host.kernel.getDifference.bind(host.kernel);
      let injectedMidFlight = false;
      for (const clientWs of gw.debugSouthControlClients()) {
        const origSend = clientWs.send.bind(clientWs);
        clientWs.send = (data, ...rest) => {
          const str = String(data);
          if (!injectedMidFlight && str.includes('"host.getDifference"')) {
            injectedMidFlight = true;
            // Immediately trigger a new commit on Host (`NOTIFY_DATA` goes out NOW!),
            // while delaying the `host.getDifference` request by 90ms:
            host.kernel.createConversation({
              conversationId: "cv-2-midflight",
              principalId: "acc-1",
              commandId: "mk-2",
              title: "Two Midflight",
              nowMs: Date.now() + 5,
            });
            setTimeout(() => {
              if (clientWs.readyState === clientWs.OPEN) {
                origSend(data, ...rest);
              }
            }, 90);
            return;
          }
          return origSend(data, ...rest);
        };
      }
      void origGetDiff;

      let syncError = null;
      try {
        await phone.syncAgent("ag-1");
      } catch (err) {
        syncError = err instanceof Error ? err.message : String(err);
      }
      const hasCv2 = phone
        .getSnapshot()
        .conversations.some((c) => c.conversationId === "cv-2-midflight");
      return { syncError, hasCv2 };
    } finally {
      await phone.close();
      await host.close();
      await gw.close();
    }
  },
  (r) => r.syncError === null && r.hasCv2 === true,
);

// B21 (P0/P1): Stalled Host during offline Mailbox drain MUST timeout at `onlineLeaseMs` (marking
// `dispatched_unconfirmed` instead of deadlocking `agentLock` forever), AND user `cancelMailboxCommand`
// on `dispatched_unconfirmed` MUST throw `MAILBOX_ALREADY_CLAIMED` instead of silently returning `false`!
await runProbe(
  "B21 offline-drain-timeout-releases-lock-and-cancel-guards-dispatched-unconfirmed",
  async () => {
    const gw = await startLiveGatewayServer({ onlineLeaseMs: 140 });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-b21",
    });
    await phone.connect();
    // Submit offline command while Host is offline:
    await phone.submitMailboxCommand({
      agentId: "ag-b21",
      clientCommandId: "cmd-b21-1",
      command: {
        kind: "conversation.create",
        conversationId: "cv-b21",
        title: "Offline Drain Timeout",
        nowMs: Date.now(),
      },
    });

    // Connect a raw Southbound Control socket for `ag-b21` that sends `SOUTH_HELLO` and then NEVER replies to `host.consumeMailboxCommand`:
    const wedgedHostWs = await new Promise((resolve) => {
      const w = new WebSocket(`${gw.wsBaseUrl}/southbound/control`);
      w.once("open", () => resolve(w));
    });
    wedgedHostWs.send(
      JSON.stringify({
        type: "SOUTH_HELLO",
        agentId: "ag-b21",
        accountId: "acc-1",
        eventLogId: "elog_b21_1",
        headPts: 0,
        hasPendingApprovals: false,
      }),
    );

    try {
      // Wait 240ms (> 140ms `onlineLeaseMs`) -> drain MUST timeout and mark `cmd-b21-1` as `dispatched_unconfirmed`!
      await new Promise((r) => setTimeout(r, 260));
      const outcome = gw.kernel.getMailboxCommandOutcome({
        accountId: "acc-1",
        agentId: "ag-b21",
        clientCommandId: "cmd-b21-1",
      });

      // Attempting to cancel an already-dispatched (`dispatched_unconfirmed`) command MUST fail with `MAILBOX_ALREADY_CLAIMED`!
      let cancelResultOrCode = "SILENT_FALSE";
      try {
        const res = await phone.cancelPendingMailbox("ag-b21", "cmd-b21-1");
        cancelResultOrCode = `BOOL_${String(res)}`;
      } catch (err) {
        cancelResultOrCode =
          err && typeof err === "object" && "code" in err ? err.code : String(err);
      }

      return {
        statusAfterDrainTimeout: outcome.found ? outcome.status : "missing",
        cancelResultOrCode,
      };
    } finally {
      wedgedHostWs.terminate();
      await phone.close();
      await gw.close();
    }
  },
  (r) =>
    r.statusAfterDrainTimeout === "dispatched_unconfirmed" &&
    r.cancelResultOrCode === "MAILBOX_ALREADY_CLAIMED",
);

// B22 (P0): ACP v2 `state_update: idle` carrying `error` (`usage_limit`) MUST trigger `awaiting_handoff`
// (NEVER falsely succeed as `completed`!), AND non-chunk `agent_message` updates MUST be captured!
await runProbe(
  "B22 acp-v2-idle-error-usage-limit-handoff-and-full-agent-message",
  async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "adv-b22-"));
    const peerPath = writeCustomAcpPeerScript(ROOT_DIR);
    const gw = await startLiveGatewayServer();
    const host = await startAgentHostDaemon({
      agentId: "ag-1",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: tmp,
      acpCommand: process.execPath,
      acpArgs: ["--no-warnings", peerPath],
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-b22",
    });
    try {
      await phone.connect();
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "mk-q",
        command: {
          kind: "conversation.create",
          conversationId: "cv-quota",
          title: "Quota",
          providerInstanceId: "inst_acp_local",
          nativeThreadRef: "ref_q",
          nowMs: Date.now(),
        },
      });
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "mk-m",
        command: {
          kind: "conversation.create",
          conversationId: "cv-fullmsg",
          title: "FullMsg",
          providerInstanceId: "inst_acp_local",
          nativeThreadRef: "ref_m",
          nowMs: Date.now(),
        },
      });

      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "sub-q",
        command: {
          kind: "turn.submit",
          conversationId: "cv-quota",
          runId: "r-quota",
          userItemId: "u-q",
          assistantItemId: "a-q",
          promptText: "[ACP_IDLE_USAGE_LIMIT]",
          nowMs: Date.now(),
        },
      });
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "sub-m",
        command: {
          kind: "turn.submit",
          conversationId: "cv-fullmsg",
          runId: "r-msg",
          userItemId: "u-m",
          assistantItemId: "a-m",
          promptText: "[ACP_FULL_AGENT_MESSAGE]",
          nowMs: Date.now(),
        },
      });

      const out = await waitForCondition(
        "both turns settle",
        async () => {
          await phone.syncAgent("ag-1");
          const qConv = phone
            .getSnapshot()
            .conversations.find((c) => c.conversationId === "cv-quota");
          const mItems = await phone.loadTimelineRange("ag-1", "cv-fullmsg", 1, 2);
          const mAsst = mItems.find((x) => x.itemId === "a-m");
          return {
            quotaRunState: qConv?.activeRunState ?? "missing",
            fullMsgStatus: mAsst?.payload.kind === "assistant_message" ? mAsst.payload.status : "none",
            fullMsgText:
              mAsst?.payload.kind === "assistant_message" ? mAsst.payload.textPreview : "",
          };
        },
        (r) =>
          (r.quotaRunState === "awaiting_handoff" || r.quotaRunState === "idle") &&
          r.fullMsgStatus === "completed",
        3500,
      );
      return out;
    } finally {
      await phone.close();
      await host.close();
      await gw.close();
      fs.rmSync(peerPath, { force: true });
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  },
  (r) =>
    r.quotaRunState === "awaiting_handoff" &&
    r.fullMsgText.includes("FULL_NON_CHUNK_REPLY_OK"),
);

// B23 (P1): ACP subprocess hanging during `initialize` MUST timeout (`acpInitTimeoutMs`), close leaked
// `Scope` / kill hung child process, fail Turn 1 cleanly, and respawn cleanly on Turn 2!
await runProbe(
  "B23 acp-initialize-hang-timeout-reaps-child-and-recovers-next-turn",
  async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "adv-b23-"));
    const hangOnceFile = path.join(tmp, "hang-once.flag");
    const peerPath = writeCustomAcpPeerScript(ROOT_DIR);
    const gw = await startLiveGatewayServer();
    const host = await startAgentHostDaemon({
      agentId: "ag-1",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: tmp,
      acpCommand: process.execPath,
      acpArgs: ["--no-warnings", peerPath],
      acpEnv: { AMG_ADV_HANG_INIT_ONCE_FILE: hangOnceFile },
      acpInitTimeoutMs: 900,
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-b23",
    });
    try {
      await phone.connect();
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "mk-b23",
        command: {
          kind: "conversation.create",
          conversationId: "cv-init-hang",
          title: "Init Hang",
          providerInstanceId: "inst_acp_local",
          nativeThreadRef: "ref_ih",
          nowMs: Date.now(),
        },
      });
      // Turn 1 triggers first-spawn `initialize` hang -> should fail after ~220ms instead of hanging forever!
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "sub-t1",
        command: {
          kind: "turn.submit",
          conversationId: "cv-init-hang",
          runId: "r-t1",
          userItemId: "u-t1",
          assistantItemId: "a-t1",
          promptText: "first turn hits hung initialize",
          nowMs: Date.now(),
        },
      });

      let t1Status = "hung_forever";
      try {
        const items1 = await waitForCondition(
          "turn 1 fails on initialize timeout",
          async () => {
            await phone.syncAgent("ag-1");
            return await phone.loadTimelineRange("ag-1", "cv-init-hang", 1, 2);
          },
          (arr) =>
            arr.some(
              (x) =>
                x.itemId === "a-t1" &&
                x.payload.kind === "assistant_message" &&
                x.payload.status === "failed",
            ),
          2500,
        );
        const a1 = items1.find((x) => x.itemId === "a-t1");
        t1Status = a1?.payload.kind === "assistant_message" ? a1.payload.status : "missing";
      } catch {
        t1Status = "hung_forever";
      }

      let t2Status = "skipped";
      if (t1Status === "failed") {
        await phone.submitMailboxCommand({
          agentId: "ag-1",
          clientCommandId: "sub-t2",
          command: {
            kind: "turn.submit",
            conversationId: "cv-init-hang",
            runId: "r-t2",
            userItemId: "u-t2",
            assistantItemId: "a-t2",
            promptText: "second turn succeeds after init recovery",
            nowMs: Date.now(),
          },
        });
        const items2 = await waitForCondition(
          "turn 2 completes after respawn",
          async () => {
            await phone.syncAgent("ag-1");
            return await phone.loadTimelineRange("ag-1", "cv-init-hang", 1, 4);
          },
          (arr) =>
            arr.some(
              (x) =>
                x.itemId === "a-t2" &&
                x.payload.kind === "assistant_message" &&
                x.payload.status === "completed",
            ),
          3000,
        );
        const a2 = items2.find((x) => x.itemId === "a-t2");
        t2Status = a2?.payload.kind === "assistant_message" ? a2.payload.status : "missing";
      }

      return { t1Status, t2Status };
    } finally {
      await phone.close();
      await host.close();
      await gw.close();
      fs.rmSync(peerPath, { force: true });
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  },
  (r) => r.t1Status === "failed" && r.t2Status === "completed",
);

// B24 (P1): Oversized WebSocket frames (`> 128KiB`) on `/northbound` & `/southbound/control` MUST be rejected
// with `1009` (`maxPayload`), AND malformed downlink JSON on `/northbound` MUST NOT crash the Client SDK!
await runProbe(
  "B24 websocket-max-payload-dos-guard-and-client-malformed-downlink-resilience",
  async () => {
    const gw = await startLiveGatewayServer();
    try {
      const ticketRes = await fetch(`${gw.httpBaseUrl}/auth/ws-ticket`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ accountId: "acc-1", deviceId: "dev-dos", platform: "ios" }),
      });
      const { ticket } = await ticketRes.json();

      let northCloseCode = 0;
      const northWs = await new Promise((resolve) => {
        const w = new WebSocket(`${gw.wsBaseUrl}/northbound?ticket=${encodeURIComponent(ticket)}`);
        w.on("error", () => {});
        w.on("close", (code) => {
          northCloseCode = code;
        });
        w.once("open", () => resolve(w));
      });
      northWs.send("X".repeat(300 * 1024));

      let southCloseCode = 0;
      const southWs = await new Promise((resolve) => {
        const w = new WebSocket(`${gw.wsBaseUrl}/southbound/control`);
        w.on("error", () => {});
        w.on("close", (code) => {
          southCloseCode = code;
        });
        w.once("open", () => resolve(w));
      });
      southWs.send("Y".repeat(300 * 1024));

      await new Promise((r) => setTimeout(r, 120));

      // Also verify Client SDK survives a corrupt raw non-JSON downlink frame injected by a faulty proxy:
      const phone = createAmgMobileWebSdk({
        gatewayHttpBaseUrl: gw.httpBaseUrl,
        gatewayWsBaseUrl: gw.wsBaseUrl,
        accountId: "acc-corrupt",
        deviceId: "dev-corrupt",
      });
      let clientSurvivedCorruptDownlink = true;
      try {
        await phone.connect();
        gw.sendRawCorruptFrameToAccountForTest?.("acc-corrupt", "{corrupt-downlink-json!!!");
        await new Promise((r) => setTimeout(r, 80));
        await phone.resumeForeground();
      } catch {
        clientSurvivedCorruptDownlink = false;
      } finally {
        await phone.close();
      }

      northWs.terminate();
      southWs.terminate();
      return {
        northCloseCode,
        southCloseCode,
        hasCorruptHook: Boolean(gw.sendRawCorruptFrameToAccountForTest),
        clientSurvivedCorruptDownlink,
      };
    } finally {
      await gw.close();
    }
  },
  (r) =>
    r.northCloseCode === 1009 &&
    r.southCloseCode === 1009 &&
    r.hasCorruptHook === true &&
    r.clientSurvivedCorruptDownlink === true,
);

// ============================================================================
// ROUND 4 ADVERSARIAL PROBES (B25 - B32)
// ============================================================================

// B25 (P0): `T3EffectAcpProvider` advertises `fs: { readTextFile: true, writeTextFile: true }`, so it MUST
// implement `handleWriteTextFile` & `handleReadTextFile` AND block `../../` workspace path traversal escapes!
await runProbe(
  "B25 acp-fs-read-write-handlers-and-workspace-path-traversal-sandbox",
  async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "adv-b25-"));
    const peerPath = writeCustomAcpPeerScript(ROOT_DIR);
    const gw = await startLiveGatewayServer();
    const host = await startAgentHostDaemon({
      agentId: "ag-1",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: tmp,
      acpCommand: process.execPath,
      acpArgs: ["--no-warnings", peerPath],
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-b25",
    });
    try {
      await phone.connect();
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "mk-fs",
        command: {
          kind: "conversation.create",
          conversationId: "cv-fs",
          title: "FS Sandbox",
          providerInstanceId: "inst_acp_local",
          nativeThreadRef: "ref_fs",
          nowMs: Date.now(),
        },
      });
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "sub-fs",
        command: {
          kind: "turn.submit",
          conversationId: "cv-fs",
          runId: "r-fs",
          userItemId: "u-fs",
          assistantItemId: "a-fs",
          promptText: "[TEST_ACP_FS]",
          nowMs: Date.now(),
        },
      });
      const items = await waitForCondition(
        "acp fs turn settles",
        async () => {
          await phone.syncAgent("ag-1");
          return await phone.loadTimelineRange("ag-1", "cv-fs", 1, 2);
        },
        (arr) =>
          arr.some(
            (x) =>
              x.itemId === "a-fs" &&
              x.payload.kind === "assistant_message" &&
              (x.payload.status === "completed" || x.payload.status === "failed"),
          ),
        3500,
      );
      const asst = items.find((x) => x.itemId === "a-fs");
      return {
        status: asst?.payload.kind === "assistant_message" ? asst.payload.status : "missing",
        preview: asst?.payload.kind === "assistant_message" ? asst.payload.textPreview : "",
      };
    } finally {
      await phone.close();
      await host.close();
      await gw.close();
      fs.rmSync(peerPath, { force: true });
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  },
  (r) =>
    r.status === "completed" &&
    r.preview.includes("FS_RESULT:FS_ROUNDTRIP_VERIFIED:ESCAPE_BLOCKED=true"),
);

// B26 (P0): When a persisted ACP `sessionId` in `.amg-effect-acp-sessions.json` is expired / GC'd on the ACP peer
// (`session/resume` fails), `T3EffectAcpProvider` MUST evict the stale mapping, create a fresh session, and succeed!
await runProbe(
  "B26 stale-persisted-acp-session-id-auto-evicts-and-recreates-on-resume-failure",
  async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "adv-b26-"));
    fs.writeFileSync(
      path.join(tmp, ".amg-effect-acp-sessions.json"),
      JSON.stringify({ ref_stale_sess: "sess_expired_999" }),
    );
    const peerPath = writeCustomAcpPeerScript(ROOT_DIR);
    const gw = await startLiveGatewayServer();
    const host = await startAgentHostDaemon({
      agentId: "ag-1",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: tmp,
      acpCommand: process.execPath,
      acpArgs: ["--no-warnings", peerPath],
      acpEnv: { AMG_ADV_REJECT_STALE_SESSION_ID: "sess_expired_999" },
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-b26",
    });
    try {
      await phone.connect();
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "mk-stale",
        command: {
          kind: "conversation.create",
          conversationId: "cv-stale",
          title: "Stale Session",
          providerInstanceId: "inst_acp_local",
          nativeThreadRef: "ref_stale_sess",
          nowMs: Date.now(),
        },
      });
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "sub-stale",
        command: {
          kind: "turn.submit",
          conversationId: "cv-stale",
          runId: "r-stale",
          userItemId: "u-st",
          assistantItemId: "a-st",
          promptText: "recover from expired acp session",
          nowMs: Date.now(),
        },
      });
      const items = await waitForCondition(
        "stale session turn settles",
        async () => {
          await phone.syncAgent("ag-1");
          return await phone.loadTimelineRange("ag-1", "cv-stale", 1, 2);
        },
        (arr) =>
          arr.some(
            (x) =>
              x.itemId === "a-st" &&
              x.payload.kind === "assistant_message" &&
              (x.payload.status === "completed" || x.payload.status === "failed"),
          ),
        3500,
      );
      const asst = items.find((x) => x.itemId === "a-st");
      const newMap = JSON.parse(
        fs.readFileSync(path.join(tmp, ".amg-effect-acp-sessions.json"), "utf8"),
      );
      return {
        status: asst?.payload.kind === "assistant_message" ? asst.payload.status : "missing",
        newSessionId: newMap.ref_stale_sess,
      };
    } finally {
      await phone.close();
      await host.close();
      await gw.close();
      fs.rmSync(peerPath, { force: true });
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  },
  (r) => r.status === "completed" && r.newSessionId !== "sess_expired_999",
);

// B27 (P0): Critical upgrade-lock (`compatibility: { minReaderVersion: 999, critical: true }`) MUST block
// `submitMailboxCommand`, `loadTimelineRange`, and `resumeHeldQueue` LOCALLY on the client BEFORE any RPC mutates Host!
await runProbe(
  "B27 critical-upgrade-lock-blocks-client-mutations-before-network-rpc",
  async () => {
    const gw = await startLiveGatewayServer();
    let startedTurns = 0;
    const host = await startAgentHostDaemon({
      agentId: "ag-crit",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: os.tmpdir(),
      customProvider: {
        startTurn: () => {
          startedTurns += 1;
        },
        interruptTurn: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        applyDecision: () => {},
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-b27",
    });
    try {
      await phone.connect();
      host.kernel.createConversation({
        conversationId: "cv-crit",
        principalId: "acc-1",
        commandId: "mk-crit",
        title: "Critical Lock",
        nowMs: Date.now(),
      });
      await phone.syncAgent("ag-crit");

      // Emit a future critical access-revocation / redaction event (`minReaderVersion: 9, critical: true`):
      host.kernel.emitFutureUnknownEventForTest({
        conversationId: "cv-crit",
        itemId: "item-crit-1",
        futureItemKind: "future_critical_card_v9",
        includeUnknownTopLevelEvent: true,
        unknownTopLevelCritical: true,
        nowMs: Date.now() + 10,
      });

      let syncErrCode = "NONE";
      try {
        await phone.syncAgent("ag-crit");
      } catch (err) {
        syncErrCode = err && typeof err === "object" && "code" in err ? err.code : String(err);
      }

      // Now outdated `phone` attempts `submitMailboxCommand` (`turn.submit`) — MUST fail locally with
      // `CLIENT_UPGRADE_REQUIRED_CRITICAL_EVENT` and NEVER start a turn on `host` (`startedTurns === 0`)!
      let submitErrCode = "ALLOWED_UNEXPECTEDLY";
      try {
        await phone.submitMailboxCommand({
          agentId: "ag-crit",
          clientCommandId: "sub-blocked",
          command: {
            kind: "turn.submit",
            conversationId: "cv-crit",
            runId: "r-blocked",
            userItemId: "u-b",
            assistantItemId: "a-b",
            promptText: "should be blocked locally",
            nowMs: Date.now(),
          },
        });
      } catch (err) {
        submitErrCode = err && typeof err === "object" && "code" in err ? err.code : String(err);
      }
      await new Promise((r) => setTimeout(r, 60));
      return { syncErrCode, submitErrCode, startedTurns };
    } finally {
      await phone.close();
      await host.close();
      await gw.close();
    }
  },
  (r) =>
    r.syncErrCode === "CLIENT_UPGRADE_REQUIRED_CRITICAL_EVENT" &&
    r.submitErrCode === "CLIENT_UPGRADE_REQUIRED_CRITICAL_EVENT" &&
    r.startedTurns === 0,
);

// B28 (P0): In-flight `eventLogId` rotation during `inspectFullPrompt` (or `loadTimelineRange` / `fetchRecoveryScope`)
// MUST reject with `STALE_EVENT_LOG_RELOAD_REQUIRED` instead of returning `L2`'s prompt to an `L1` caller!
await runProbe(
  "B28 in-flight-epoch-rotation-during-read-rpc-rejects-cross-epoch-result",
  async () => {
    const gw = await startLiveGatewayServer();
    let host1 = await startAgentHostDaemon({
      agentId: "ag-1",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: os.tmpdir(),
      customProvider: {
        startTurn: () => {},
        interruptTurn: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        applyDecision: () => {},
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-b28",
    });
    let host2 = null;
    try {
      await phone.connect();
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "mk-l1",
        command: { kind: "conversation.create", conversationId: "cv-1", title: "L1", nowMs: Date.now() },
      });
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "sub-l1",
        command: {
          kind: "turn.submit",
          conversationId: "cv-1",
          runId: "r-same",
          userItemId: "u-1",
          assistantItemId: "a-1",
          promptText: "PROMPT_ON_EPOCH_L1",
          nowMs: Date.now(),
        },
      });
      await phone.syncAgent("ag-1");

      // Intercept `host.getRunPromptDetail` on Gateway -> rotate `ag-1` to `host2` (`L2`) with a DIFFERENT
      // prompt `"PROMPT_ON_EPOCH_L2"` under the same `(cv-1, r-same)`, sync `phone` onto `L2`, and let the
      // delayed read finish against `L2`!
      for (const clientWs of gw.debugSouthControlClients()) {
        const origSend = clientWs.send.bind(clientWs);
        clientWs.send = (data, ...rest) => {
          const str = String(data);
          if (str.includes('"host.getRunPromptDetail"')) {
            const parsed = JSON.parse(str);
            void (async () => {
              await host1.close();
              host2 = await startAgentHostDaemon({
                agentId: "ag-1",
                accountId: "acc-1",
                dbPath: ":memory:",
                gatewayWsBaseUrl: gw.wsBaseUrl,
                workspaceDir: os.tmpdir(),
                customProvider: {
                  startTurn: () => {},
                  interruptTurn: () => {},
                  abortStartingTurn: () => ({ outcome: "terminated" }),
                  applyDecision: () => {},
                  inspectTurnAfterCrash: () => ({ status: "unknown" }),
                },
              });
              host2.kernel.createConversation({
                conversationId: "cv-1",
                principalId: "acc-1",
                commandId: "mk-l2",
                title: "L2",
                nowMs: Date.now(),
              });
              host2.kernel.consumeMailboxCommand({
                clientCommandId: "sub-l2",
                submittedEventLogId: host2.kernel.syncMeta.eventLogId,
                command: {
                  kind: "turn.submit",
                  conversationId: "cv-1",
                  runId: "r-same",
                  userItemId: "u-1",
                  assistantItemId: "a-1",
                  promptText: "PROMPT_ON_EPOCH_L2",
                  nowMs: Date.now(),
                },
              });
              await phone.syncAgent("ag-1");
              // Replay the delayed `SOUTH_RPC_REQ` onto `host2`'s new socket? No — closing `host1` failed `rpcId`
              // on `host1` with `AGENT_TRANSPORT_INTERRUPTED`; to simulate the request arriving at `host2` AFTER
              // rotation (e.g. client queued request before sending over WS!), even simpler: delay on the
              // NORTHBOUND receive path on Gateway!
              void parsed;
            })();
            return origSend(data, ...rest);
          }
          return origSend(data, ...rest);
        };
      }

      // Deterministic simulation: pause Northbound `run.getPromptDetail` inside Gateway for 160ms while `host1 -> host2`
      // rotates and `phone.syncAgent("ag-1")` updates local cursor to `L2`!
      await host1.close();
      host2 = await startAgentHostDaemon({
        agentId: "ag-1",
        accountId: "acc-1",
        dbPath: ":memory:",
        gatewayWsBaseUrl: gw.wsBaseUrl,
        workspaceDir: os.tmpdir(),
        customProvider: {
          startTurn: () => {},
          interruptTurn: () => {},
          abortStartingTurn: () => ({ outcome: "terminated" }),
          applyDecision: () => {},
          inspectTurnAfterCrash: () => ({ status: "unknown" }),
        },
      });
      host2.kernel.createConversation({
        conversationId: "cv-1",
        principalId: "acc-1",
        commandId: "mk-l2",
        title: "L2",
        nowMs: Date.now(),
      });
      host2.kernel.consumeMailboxCommand({
        clientCommandId: "sub-l2",
        submittedEventLogId: host2.kernel.syncMeta.eventLogId,
        command: {
          kind: "turn.submit",
          conversationId: "cv-1",
          runId: "r-same",
          userItemId: "u-1",
          assistantItemId: "a-1",
          promptText: "PROMPT_ON_EPOCH_L2",
          nowMs: Date.now(),
        },
      });

      // Delay `host2`'s reply to `host.getRunPromptDetail` by 140ms; `phone` starts `inspectFullPrompt` while
      // its local cursor is STILL `L1`, and 20ms later `phone.syncAgent("ag-1")` rotates local cursor to `L2`!
      for (const clientWs of gw.debugSouthControlClients()) {
        const origSend = clientWs.send.bind(clientWs);
        clientWs.send = (data, ...rest) => {
          const str = String(data);
          if (str.includes('"host.getRunPromptDetail"')) {
            setTimeout(() => {
              if (clientWs.readyState === clientWs.OPEN) {
                origSend(data, ...rest);
              }
            }, 140);
            return;
          }
          return origSend(data, ...rest);
        };
      }

      const inspectPromise = phone
        .inspectFullPrompt("ag-1", "cv-1", "r-same")
        .then((d) => ({ ok: true, text: d.promptText }))
        .catch((e) => ({
          ok: false,
          code: e && typeof e === "object" && "code" in e ? e.code : String(e),
        }));
      await new Promise((r) => setTimeout(r, 25));
      await phone.syncAgent("ag-1");
      const res = await inspectPromise;
      return res;
    } finally {
      await phone.close();
      if (host2) await host2.close();
      await gw.close();
    }
  },
  (r) => r.ok === false && r.code === "STALE_EVENT_LOG_RELOAD_REQUIRED",
);

// B29 (P0): `chatList.loadOlder` contract & `paginateOlderChatList` over live WebSocket MUST validate
// malformed/null cursors without crashing Host SQLite AND page older conversations while skipping offline Agent holes!
await runProbe(
  "B29 chat-list-load-older-contract-and-multi-agent-hole-pagination",
  async () => {
    const gw = await startLiveGatewayServer();
    const hostA = await startAgentHostDaemon({
      agentId: "ag-A",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: os.tmpdir(),
      customProvider: {
        startTurn: () => {},
        interruptTurn: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        applyDecision: () => {},
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    const hostB = await startAgentHostDaemon({
      agentId: "ag-B",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: os.tmpdir(),
      customProvider: {
        startTurn: () => {},
        interruptTurn: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        applyDecision: () => {},
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-b29",
    });
    try {
      // 1. Raw WS test: sending `cursor: null` to `chatList.loadOlder` MUST return structured error (`INVALID_CHAT_LIST_CURSOR`), NOT crash Host!
      const tRes = await fetch(`${gw.httpBaseUrl}/auth/ws-ticket`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ accountId: "acc-1", deviceId: "dev-raw-b29", platform: "ios" }),
      });
      const { ticket } = await tRes.json();
      const rawWs = await new Promise((resolve) => {
        const w = new WebSocket(`${gw.wsBaseUrl}/northbound?ticket=${encodeURIComponent(ticket)}`);
        w.once("open", () => resolve(w));
      });
      const nullCursorReply = await new Promise((resolve) => {
        rawWs.once("message", (raw) => resolve(JSON.parse(String(raw))));
        rawWs.send(
          JSON.stringify({
            type: "RPC_REQ",
            rpcId: "r-null-cur",
            method: "chatList.loadOlder",
            params: { agentId: "ag-A", folder: "primary", cursor: null, limit: 10 },
          }),
        );
      });
      rawWs.close();

      // 2. Seed 55 conversations on `ag-A` and 55 conversations on `ag-B` (> default `hotWindowLimit = 50` -> creates chat list holes!):
      const baseMs = Date.now();
      for (let i = 0; i < 55; i++) {
        hostA.kernel.createConversation({
          conversationId: `cvA-${String(i).padStart(2, "0")}`,
          principalId: "acc-1",
          commandId: `mkA-${i}`,
          title: `A ${i}`,
          nowMs: baseMs + i * 10,
        });
        hostB.kernel.createConversation({
          conversationId: `cvB-${String(i).padStart(2, "0")}`,
          principalId: "acc-1",
          commandId: `mkB-${i}`,
          title: `B ${i}`,
          nowMs: baseMs + i * 10,
        });
      }

      await phone.connect();
      await phone.syncAgent("ag-A");
      await phone.syncAgent("ag-B");
      const beforePageCount = phone.getSnapshot().conversations.length;

      // Take `ag-B` offline and call `phone.paginateOlderChatList("primary", 10)`!
      await hostB.close();
      await new Promise((r) => setTimeout(r, 40));

      const hasPaginateApi = typeof phone.paginateOlderChatList === "function";
      let pageRes = { loadedNewConversations: 0, skippedOfflineAgentHoles: [] };
      if (hasPaginateApi) {
        pageRes = await phone.paginateOlderChatList("primary", 10);
      }
      const afterPageCount = phone.getSnapshot().conversations.length;
      return {
        nullCursorErrorCode: nullCursorReply.ok ? "UNEXPECTED_OK" : nullCursorReply.error.code,
        hasPaginateApi,
        beforePageCount,
        afterPageCount,
        pageRes,
      };
    } finally {
      await phone.close();
      await hostA.close();
      await hostB.close().catch(() => {});
      await gw.close();
    }
  },
  (r) =>
    r.nullCursorErrorCode === "INVALID_CHAT_LIST_CURSOR" &&
    r.hasPaginateApi === true &&
    r.beforePageCount === 100 &&
    r.pageRes.loadedNewConversations === 5 &&
    r.pageRes.skippedOfflineAgentHoles.includes("ag-B") &&
    r.afterPageCount === 105,
);

// B30 (P1): Client `liveOutputByRunId` MUST cap active per-run stream buffer (`<= 64KiB` sliding tail)
// AND automatically release/prune `liveOutputByRunId[runId]` once that Run finishes!
await runProbe(
  "B30 client-live-output-stream-ring-cap-and-settled-run-pruning",
  async () => {
    const gw = await startLiveGatewayServer();
    const host = await startAgentHostDaemon({
      agentId: "ag-1",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: os.tmpdir(),
      customProvider: {
        startTurn: (inp) => {
          setTimeout(() => {
            host.kernel.reportFromProviderIfRunCurrent({
              reportId: "r-st-b30",
              conversationId: "cv-1",
              runId: inp.runId,
              runAttemptId: inp.runAttemptId,
              nowMs: Date.now(),
              mutation: { kind: "turn_started" },
            });
          }, 10);
        },
        interruptTurn: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        applyDecision: () => {},
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accountId: "acc-1",
      deviceId: "dev-b30",
      maxLiveStreamBytesPerRun: 65_536,
      maxRetainedSettledStreamRuns: 1,
    });
    try {
      await phone.connect();
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "mk-b30",
        command: { kind: "conversation.create", conversationId: "cv-1", title: "B30", nowMs: Date.now() },
      });
      await phone.submitMailboxCommand({
        agentId: "ag-1",
        clientCommandId: "sub-b30",
        command: {
          kind: "turn.submit",
          conversationId: "cv-1",
          runId: "r-stream-1",
          userItemId: "u-1",
          assistantItemId: "a-1",
          promptText: "stream lots",
          nowMs: Date.now(),
        },
      });
      await waitForCondition(
        "r-stream-1 running",
        async () => {
          await phone.syncAgent("ag-1");
          return phone.getSnapshot().conversations[0]?.activeRunState;
        },
        (st) => st === "running",
        2000,
      );

      // Stream 160 KiB (`10 * 16_384` bytes) of output chunks for `r-stream-1`:
      host.emitBulkDataStreamForTest({
        conversationId: "cv-1",
        runId: "r-stream-1",
        chunkCount: 10,
        chunkBytes: 16_384,
      });
      await new Promise((r) => setTimeout(r, 120));
      const midStreamBytes = Buffer.byteLength(
        phone.getSnapshot().liveOutputByRunId["r-stream-1"] ?? "",
        "utf8",
      );

      // Finish `r-stream-1` -> client MUST automatically prune `liveOutputByRunId["r-stream-1"]` upon settling!
      const attId = phone.getSnapshot().conversations[0]?.activeRunAttemptId;
      host.kernel.reportFromProviderIfRunCurrent({
        reportId: "r-fin-b30",
        conversationId: "cv-1",
        runId: "r-stream-1",
        runAttemptId: attId,
        nowMs: Date.now(),
        mutation: { kind: "turn_finished", outcome: "completed", textPreview: "done" },
      });
      await waitForCondition(
        "r-stream-1 idle",
        () => phone.getSnapshot().conversations[0]?.activeRunState,
        (st) => st === "idle",
        2000,
      );
      // Immediately after `r-stream-1` finishes, its last frame stays flicker-free (`retainedImmediately === true`),
      // and as soon as `r-stream-2` streams & settles (`maxRetainedSettledStreamRuns: 1`), `r-stream-1` is evicted!
      const retainedImmediately = "r-stream-1" in phone.getSnapshot().liveOutputByRunId;
      host.emitBulkDataStreamForTest({
        conversationId: "cv-1",
        runId: "r-stream-2",
        chunkCount: 1,
        chunkBytes: 128,
      });
      await new Promise((r) => setTimeout(r, 80));
      const evictedOlderSettledRun = !("r-stream-1" in phone.getSnapshot().liveOutputByRunId);
      return { midStreamBytes, retainedImmediately, evictedOlderSettledRun };
    } finally {
      await phone.close();
      await host.close();
      await gw.close();
    }
  },
  (r) =>
    r.midStreamBytes === 65_536 &&
    r.retainedImmediately === true &&
    r.evictedOlderSettledRun === true,
);

// B31 (P0): `wsTicket` MUST carry >= 128-bit cryptographic randomness (no predictable `size + 1` tokens)
// and sweep expired unconsumed tickets, AND unknown Northbound RPC methods MUST return `{ ok: false, error.code: "RPC_METHOD_NOT_FOUND" }`!
await runProbe(
  "B31 cryptographic-ws-ticket-entropy-gc-and-unknown-rpc-method-rejection",
  async () => {
    const gw = await startLiveGatewayServer();
    try {
      const nowMs = Date.now();
      // Issue 5 tickets at `nowMs - 60_000` (already expired > 10s TTL) without consuming them:
      for (let i = 0; i < 5; i++) {
        gw.kernel.issueWsTicket({
          accountId: "acc-leak",
          deviceId: `dev-${i}`,
          scopes: ["*"],
          nowMs: nowMs - 60_000,
        });
      }
      // Issue 2 fresh tickets at the exact same timestamp `nowMs`:
      const t1 = gw.kernel.issueWsTicket({
        accountId: "acc-1",
        deviceId: "dev-1",
        scopes: ["*"],
        nowMs,
      });
      const t2 = gw.kernel.issueWsTicket({
        accountId: "acc-1",
        deviceId: "dev-1",
        scopes: ["*"],
        nowMs,
      });
      const has32HexEntropy = /[0-9a-f]{32}$/.test(t1.ticket) && /[0-9a-f]{32}$/.test(t2.ticket);

      const ws = await new Promise((resolve) => {
        const w = new WebSocket(`${gw.wsBaseUrl}/northbound?ticket=${encodeURIComponent(t1.ticket)}`);
        w.once("open", () => resolve(w));
      });
      const unknownReply = await new Promise((resolve) => {
        ws.once("message", (raw) => resolve(JSON.parse(String(raw))));
        ws.send(
          JSON.stringify({
            type: "RPC_REQ",
            rpcId: "r-unknown",
            method: "future.unimplementedMethod",
            params: {},
          }),
        );
      });
      ws.close();

      return {
        distinctSameMs: t1.ticket !== t2.ticket,
        has32HexEntropy,
        unknownOk: unknownReply.ok,
        unknownErrCode: unknownReply.ok ? null : unknownReply.error?.code,
      };
    } finally {
      await gw.close();
    }
  },
  (r) =>
    r.distinctSameMs === true &&
    r.has32HexEntropy === true &&
    r.unknownOk === false &&
    r.unknownErrCode === "RPC_METHOD_NOT_FOUND",
);

// B32 (P0): `high_approval` PushSignal generated on Host while Southbound Control WSS is transiently
// disconnected MUST remain `dispatched = 0` in `push_outbox` and deliver APNs/FCM push upon reconnect!
await runProbe(
  "B32 push-outbox-durability-across-southbound-disconnect-and-reconnect",
  async () => {
    const gw = await startLiveGatewayServer();
    gw.kernel.registerMobilePushToken({
      accountId: "acc-1",
      deviceId: "iphone-locked",
      platform: "ios",
    });
    const host = await startAgentHostDaemon({
      agentId: "ag-push",
      accountId: "acc-1",
      dbPath: ":memory:",
      gatewayWsBaseUrl: gw.wsBaseUrl,
      workspaceDir: os.tmpdir(),
      reconnectDelayMs: 90,
      customProvider: {
        startTurn: () => {},
        interruptTurn: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        applyDecision: () => {},
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    try {
      host.kernel.createConversation({
        conversationId: "cv-p",
        principalId: "acc-1",
        commandId: "mk-p",
        title: "Push",
        nowMs: Date.now(),
      });
      host.kernel.consumeMailboxCommand({
        clientCommandId: "sub-p",
        submittedEventLogId: host.kernel.syncMeta.eventLogId,
        command: {
          kind: "turn.submit",
          conversationId: "cv-p",
          runId: "r-p",
          userItemId: "u-p",
          assistantItemId: "a-p",
          promptText: "needs approval while offline",
          nowMs: Date.now(),
        },
      });
      await new Promise((r) => setTimeout(r, 40));
      const attRow = host.kernel.db
        .prepare("SELECT latest_attempt_id FROM runs WHERE run_id = 'r-p'")
        .get();
      const attemptId = attRow.latest_attempt_id;
      host.kernel.reportFromProviderIfRunCurrent({
        reportId: "rep-st-p",
        conversationId: "cv-p",
        runId: "r-p",
        runAttemptId: attemptId,
        nowMs: Date.now(),
        mutation: { kind: "turn_started" },
      });

      // Drop Southbound Control WSS right BEFORE `interaction_requested` commits to `push_outbox`!
      for (const clientWs of gw.debugSouthControlClients()) {
        clientWs.terminate();
      }
      await new Promise((r) => setTimeout(r, 25));

      host.kernel.reportFromProviderIfRunCurrent({
        reportId: "rep-ix-p",
        conversationId: "cv-p",
        runId: "r-p",
        runAttemptId: attemptId,
        nowMs: Date.now(),
        mutation: {
          kind: "interaction_requested",
          itemId: "card-p",
          interactionId: "ix-p",
          promptPreview: "Approve while Wi-Fi blipped?",
          options: [{ id: "yes", label: "Yes", effect: "grant" }],
        },
      });

      // Wait for `AgentHostDaemon` to auto-reconnect (~90ms) and flush `push_outbox` AFTER `SOUTH_WELCOME`!
      let deliveredHighApprovalPush = false;
      try {
        await waitForCondition(
          "high_approval push delivered after southbound reconnect",
          () =>
            gw.kernel.sentSystemPushes.some(
              (p) =>
                p.deviceId === "iphone-locked" && p.signal.priority === "high_approval",
            ),
          (v) => v === true,
          1200,
        );
        deliveredHighApprovalPush = true;
      } catch {
        deliveredHighApprovalPush = false;
      }
      return {
        deliveredHighApprovalPush,
        pushCount: gw.kernel.sentSystemPushes.length,
      };
    } finally {
      await host.close();
      await gw.close();
    }
  },
  (r) => r.deliveredHighApprovalPush === true && r.pushCount === 1,
);
