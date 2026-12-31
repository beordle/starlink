/**
 * Stage-0 Full End-to-End Automated Verification Suite (`S0-1` .. `S0-4`) powered directly by
 * `t3code`'s `packages/effect-acp` (`AcpClient`, `AcpAgent.layerStdio`, `acp-mock-peer.ts`, and
 * `makeInMemoryStdio` NDJSON transcript replay) — ZERO hand-rolled Fake OpenAI HTTP server!
 *
 * Covers:
 * - S0-1: `@starlink/gateway-contracts` zero-Effect / zero-WS boundary check.
 * - S0-2: 3-Process E2E against `t3code`'s VERBATIM unmodified `packages/effect-acp/test/fixtures/acp-mock-peer.ts`
 *         (`Phone SDK -> WebSocket -> Gateway -> Dual Southbound WSS -> Host (effect-acp AcpClient) -> t3code acp-mock-peer.ts`).
 * - S0-3: 3-Process Full Steel Thread + `kill -9` (`SIGKILL`) Crash Recovery & `session/resume` (`SessionLoadGate`)
 *         using `t3code`'s `effect-acp` (`AcpClient` <-> `AcpAgent.layerStdio`).
 * - S0-4: `Effect` `TestClock` 150ms foreground race replacement + `t3code`'s `acp_elicitation.ndjson`
 *         in-memory replay via `effect-acp`'s `makeInMemoryStdio()` + `AcpClient.make(stdio)`.
 */
import * as assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { performance } from "node:perf_hooks";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { WebSocket } from "ws";

import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as TestClock from "effect/testing/TestClock";

import { ProtocolInvariantError, type IssueWsTicketResponse } from "../packages/gateway-contracts/index.ts";
import {
  AmgClientService,
  NorthboundTransportDriver,
  createAmgMobileWebSdk,
} from "../packages/gateway-client-runtime/index.ts";
import {
  isPidAlive,
  spawnAgentHostOsProcess,
  spawnGatewayOsProcess,
  waitForCondition,
} from "../packages/gateway-testkit/index.ts";
import { replayT3AcpTranscriptInMemory } from "../packages/gateway-testkit/t3TranscriptReplay.ts";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT_DIR = path.resolve(__dirname, "..");
const GATEWAY_BIN = path.resolve(ROOT_DIR, "apps/agent-gateway/bin.ts");
const HOST_BIN = path.resolve(ROOT_DIR, "packages/agent-host-runtime/bin.ts");
const T3_VERBATIM_MOCK_PEER = path.resolve(
  ROOT_DIR,
  "packages/effect-acp/test/fixtures/acp-mock-peer.ts",
);
const T3_STATEFUL_ACP_PEER = path.resolve(
  ROOT_DIR,
  "packages/gateway-testkit/t3StatefulAcpPeer.ts",
);
const T3_ELICITATION_TRANSCRIPT = path.resolve(
  ROOT_DIR,
  "fixtures/t3code/acp_elicitation.ndjson",
);

test("S0-1: Architectural boundary gate — @starlink/gateway-contracts has zero Effect or WebSocket runtime imports", () => {
  const contractsDir = path.resolve(ROOT_DIR, "packages/gateway-contracts");
  for (const name of fs.readdirSync(contractsDir)) {
    if (!name.endsWith(".ts")) continue;
    const src = fs.readFileSync(path.join(contractsDir, name), "utf8");
    assert.equal(
      /from\s+["']effect/.test(src),
      false,
      `packages/gateway-contracts/${name} must not import 'effect'`,
    );
    assert.equal(
      /from\s+["']ws["']/.test(src),
      false,
      `packages/gateway-contracts/${name} must not import 'ws'`,
    );
  }
});

test("S0-2: 3-Process E2E against t3code's verbatim unmodified `acp-mock-peer.ts` (ACP v2 AcpAgent.layerStdio)", async () => {
  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), "amg-t3-mock-peer-"));
  const gwProc = await spawnGatewayOsProcess({
    gatewayBinPath: GATEWAY_BIN,
    dbPath: path.join(tmpRoot, "gateway.sqlite"),
  });
  const hostProc = await spawnAgentHostOsProcess({
    hostBinPath: HOST_BIN,
    agentId: "ag-t3-peer",
    accountId: "acc-t3",
    dbPath: path.join(tmpRoot, "host.sqlite"),
    gatewayWsBaseUrl: gwProc.wsBaseUrl,
    workspaceDir: tmpRoot,
    acpCommand: process.execPath,
    acpArgs: ["--no-warnings", T3_VERBATIM_MOCK_PEER],
  });
  const phoneSdk = createAmgMobileWebSdk({
    gatewayHttpBaseUrl: gwProc.httpBaseUrl,
    gatewayWsBaseUrl: gwProc.wsBaseUrl,
    accountId: "acc-t3",
    deviceId: "iphone-t3",
    platform: "ios",
  });

  try {
    await phoneSdk.connect();
    await phoneSdk.submitMailboxCommand({
      agentId: "ag-t3-peer",
      clientCommandId: "mk-cv-t3",
      command: {
        kind: "conversation.create",
        conversationId: "cv-t3",
        title: "t3code Verbatim acp-mock-peer",
        providerInstanceId: "inst_acp_local",
        nativeThreadRef: "t3_thread_1",
        nowMs: Date.now(),
      },
    });
    await phoneSdk.submitMailboxCommand({
      agentId: "ag-t3-peer",
      clientCommandId: "turn-t3-1",
      command: {
        kind: "turn.submit",
        conversationId: "cv-t3",
        runId: "run-t3-1",
        userItemId: "u-t3-1",
        assistantItemId: "a-t3-1",
        promptText: "Run t3code acp-mock-peer v2 workflow",
        nowMs: Date.now(),
      },
    });

    // Wait for `t3code`'s `acp-mock-peer.ts` to emit its `"Read project files"` `requestPermission` card:
    const itemsWithCard = await waitForCondition(
      "t3code acp-mock-peer 'Read project files' permission card",
      async () => {
        await phoneSdk.syncAgent("ag-t3-peer");
        const conv = phoneSdk
          .getSnapshot()
          .conversations.find((c) => c.conversationId === "cv-t3");
        if (!conv || conv.maxConvSeq < 3) return [];
        return await phoneSdk.loadTimelineRange("ag-t3-peer", "cv-t3", 1, conv.maxConvSeq);
      },
      (items) =>
        items.some(
          (it) =>
            it.payload.kind === "interaction_card" &&
            it.payload.state === "pending" &&
            it.payload.promptPreview === "Read project files",
        ),
      10_000,
    );

    const card = itemsWithCard.find(
      (it) => it.payload.kind === "interaction_card" && it.payload.state === "pending",
    )!;
    const rendered = phoneSdk.bindApprovalTarget("ag-t3-peer", "cv-t3", card.convSeq);
    await phoneSdk.approveCard({
      agentId: "ag-t3-peer",
      conversationId: "cv-t3",
      convSeq: card.convSeq,
      optionId: "allow",
      commandId: "approve-t3-mock-peer",
      renderedTarget: rendered,
    });

    // `acp-mock-peer.ts` then runs `elicit` -> `plan_update` -> `extRequest` -> `state_update: idle (end_turn)`!
    await waitForCondition(
      "t3code acp-mock-peer completes ACP v2 prompt",
      async () => {
        await phoneSdk.syncAgent("ag-t3-peer");
        const conv = phoneSdk
          .getSnapshot()
          .conversations.find((c) => c.conversationId === "cv-t3")!;
        return await phoneSdk.loadTimelineRange("ag-t3-peer", "cv-t3", 1, conv.maxConvSeq);
      },
      (items) =>
        items.some(
          (it) =>
            it.itemId === "a-t3-1" &&
            it.payload.kind === "assistant_message" &&
            it.payload.status === "completed",
        ),
      10_000,
    );
  } finally {
    await phoneSdk.close();
    await hostProc.stopGracefully();
    await gwProc.stop();
    fs.rmSync(tmpRoot, { recursive: true, force: true });
  }
});

test("S0-3: Real 3-Process Steel Thread + kill -9 SIGKILL Recovery & session/resume via t3code effect-acp (Zero Fake HTTP Server)", async () => {
  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), "amg-stage0-t3acp-"));
  const gatewayDbPath = path.join(tmpRoot, "gateway.sqlite");
  const hostDbPath = path.join(tmpRoot, "host.sqlite");
  const phoneDbDir = path.join(tmpRoot, "phone-db");
  const webDbDir = path.join(tmpRoot, "web-db");
  const agentWorkspaceDir = path.join(tmpRoot, "agent-workspace");
  const markerFilePath = path.join(agentWorkspaceDir, "t3-effect-acp-verified.txt");
  fs.mkdirSync(phoneDbDir, { recursive: true });
  fs.mkdirSync(webDbDir, { recursive: true });
  fs.mkdirSync(agentWorkspaceDir, { recursive: true });

  const gwProc = await spawnGatewayOsProcess({
    gatewayBinPath: GATEWAY_BIN,
    dbPath: gatewayDbPath,
  });

  const phoneSdk = createAmgMobileWebSdk({
    gatewayHttpBaseUrl: gwProc.httpBaseUrl,
    gatewayWsBaseUrl: gwProc.wsBaseUrl,
    accountId: "acc-starlink-1",
    deviceId: "iphone-16-pro",
    platform: "ios",
    dbDir: phoneDbDir,
  });
  const webSdk = createAmgMobileWebSdk({
    gatewayHttpBaseUrl: gwProc.httpBaseUrl,
    gatewayWsBaseUrl: gwProc.wsBaseUrl,
    accountId: "acc-starlink-1",
    deviceId: "mac-web-tab",
    platform: "web",
    dbDir: webDbDir,
  });

  let hostProc1: Awaited<ReturnType<typeof spawnAgentHostOsProcess>> | null = null;
  let hostProc2: Awaited<ReturnType<typeof spawnAgentHostOsProcess>> | null = null;

  try {
    // 1. One-time `wsTicket` `GETDEL` anti-replay over real HTTP + WebSocket Upgrade:
    const ticketRes = await fetch(`${gwProc.httpBaseUrl}/auth/ws-ticket`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        accountId: "acc-starlink-1",
        deviceId: "probe-ticket-dev",
        platform: "ios",
      }),
    });
    const { ticket } = (await ticketRes.json()) as IssueWsTicketResponse;
    const firstWs = await new Promise<WebSocket>((resolve, reject) => {
      const ws = new WebSocket(`${gwProc.wsBaseUrl}/northbound?ticket=${encodeURIComponent(ticket)}`);
      ws.once("open", () => resolve(ws));
      ws.once("error", reject);
    });
    firstWs.close();

    const replayStatus = await new Promise<number>((resolve) => {
      const ws2 = new WebSocket(`${gwProc.wsBaseUrl}/northbound?ticket=${encodeURIComponent(ticket)}`);
      ws2.on("error", () => {});
      ws2.once("unexpected-response", (_req, resp) => {
        resp.resume();
        resolve(resp.statusCode ?? 0);
      });
      ws2.once("open", () => {
        ws2.close();
        resolve(200);
      });
    });
    assert.equal(replayStatus, 401);

    // 2. Offline Durable Command Mailbox multi-device visibility & withdrawal:
    await phoneSdk.connect();
    await webSdk.connect();

    await phoneSdk.submitMailboxCommand({
      agentId: "ag-macbook",
      clientCommandId: "cmd-create-cv",
      command: {
        kind: "conversation.create",
        conversationId: "cv-steel",
        title: "Stage-0 t3code effect-acp Steel Thread",
        providerInstanceId: "inst_acp_local",
        nativeThreadRef: "thread_steel_1",
        nowMs: Date.now(),
      },
    });
    await phoneSdk.submitMailboxCommand({
      agentId: "ag-macbook",
      clientCommandId: "cmd-turn-1",
      command: {
        kind: "turn.submit",
        conversationId: "cv-steel",
        runId: "run-1",
        userItemId: "u-1",
        assistantItemId: "a-1",
        promptText: "Build & verify workspace artifact",
        nowMs: Date.now(),
      },
    });
    await phoneSdk.submitMailboxCommand({
      agentId: "ag-macbook",
      clientCommandId: "cmd-withdraw-me",
      command: {
        kind: "turn.submit",
        conversationId: "cv-steel",
        runId: "run-withdrawn",
        userItemId: "u-w",
        assistantItemId: "a-w",
        promptText: "Withdrawn task",
        nowMs: Date.now(),
      },
    });

    const pendingOnWeb = await webSdk.listPendingMailbox("ag-macbook");
    assert.equal(pendingOnWeb.filter((e) => e.status === "pending").length, 3);
    assert.equal(await webSdk.cancelPendingMailbox("ag-macbook", "cmd-withdraw-me"), true);
    const retryWithdrawn = await phoneSdk.submitMailboxCommand({
      agentId: "ag-macbook",
      clientCommandId: "cmd-withdraw-me",
      command: {
        kind: "turn.submit",
        conversationId: "cv-steel",
        runId: "run-withdrawn",
        userItemId: "u-w",
        assistantItemId: "a-w",
        promptText: "Withdrawn task",
        nowMs: Date.now(),
      },
    });
    assert.equal(retryWithdrawn.delivery, "already_settled_tombstone");

    // 3. Boot Host Process #1 spawning `t3StatefulAcpPeer.ts` (`effect-acp` `AcpAgent.layerStdio`)!
    hostProc1 = await spawnAgentHostOsProcess({
      hostBinPath: HOST_BIN,
      agentId: "ag-macbook",
      accountId: "acc-starlink-1",
      dbPath: hostDbPath,
      gatewayWsBaseUrl: gwProc.wsBaseUrl,
      workspaceDir: agentWorkspaceDir,
      acpCommand: process.execPath,
      acpArgs: ["--no-warnings", T3_STATEFUL_ACP_PEER],
    });

    const itemsWithPendingCard = await waitForCondition(
      "effect-acp pending approval card on Phone #1",
      async () => {
        await phoneSdk.syncAgent("ag-macbook");
        const conv = phoneSdk
          .getSnapshot()
          .conversations.find((c) => c.conversationId === "cv-steel");
        if (!conv || conv.maxConvSeq < 3) return [];
        return await phoneSdk.loadTimelineRange("ag-macbook", "cv-steel", 1, conv.maxConvSeq);
      },
      (items) =>
        items.some(
          (it) => it.payload.kind === "interaction_card" && it.payload.state === "pending",
        ),
      10_000,
    );

    const pendingCard = itemsWithPendingCard.find(
      (it) => it.payload.kind === "interaction_card" && it.payload.state === "pending",
    )!;
    const renderedTarget = phoneSdk.bindApprovalTarget(
      "ag-macbook",
      "cv-steel",
      pendingCard.convSeq,
    );
    await phoneSdk.approveCard({
      agentId: "ag-macbook",
      conversationId: "cv-steel",
      convSeq: pendingCard.convSeq,
      optionId: "allow_once",
      commandId: "cmd-approve-1",
      renderedTarget,
    });

    const completedTimeline = await waitForCondition(
      "run-1 completion via effect-acp",
      async () => {
        await phoneSdk.syncAgent("ag-macbook");
        const conv = phoneSdk
          .getSnapshot()
          .conversations.find((c) => c.conversationId === "cv-steel")!;
        return await phoneSdk.loadTimelineRange("ag-macbook", "cv-steel", 1, conv.maxConvSeq);
      },
      (items) =>
        items.some(
          (it) =>
            it.itemId === "a-1" &&
            it.payload.kind === "assistant_message" &&
            it.payload.status === "completed",
        ),
      10_000,
    );

    assert.equal(fs.readFileSync(markerFilePath, "utf8"), "VERIFIED_BY_T3CODE_EFFECT_ACP_AGENT");
    assert.ok(
      (phoneSdk.getSnapshot().liveOutputByRunId["run-1"] ?? "").includes(
        "t3code effect-acp AcpAgent.layerStdio!",
      ),
    );

    await webSdk.syncAgent("ag-macbook");
    const webConv = webSdk
      .getSnapshot()
      .conversations.find((c) => c.conversationId === "cv-steel")!;
    const webItems = await webSdk.loadTimelineRange(
      "ag-macbook",
      "cv-steel",
      1,
      webConv.maxConvSeq,
    );
    assert.deepEqual(webItems, completedTimeline);

    // 4. Dual-WebSocket Head-of-Line Isolation (`512KiB` Data WSS flood vs Control RPC):
    hostProc1.sendStdinCommand("FLOOD_DATA cv-steel run-flood 16 32768");
    const t0 = performance.now();
    await phoneSdk.listPendingMailbox("ag-macbook");
    assert.ok(performance.now() - t0 < 250);
    await waitForCondition(
      "512KiB Data WSS delivery",
      () => (phoneSdk.getSnapshot().liveOutputByRunId["run-flood"] ?? "").length,
      (len) => len === 16 * 32_768,
      5_000,
    );

    // 5. Hard `kill -9` (`SIGKILL`) mid-approval -> offline Turn #3 -> Restart `recoverAfterProcessLoss` -> `session/resume`:
    await phoneSdk.submitMailboxCommand({
      agentId: "ag-macbook",
      clientCommandId: "cmd-turn-2-crash",
      command: {
        kind: "turn.submit",
        conversationId: "cv-steel",
        runId: "run-2",
        userItemId: "u-2",
        assistantItemId: "a-2",
        promptText: "Task interrupted by hard SIGKILL",
        nowMs: Date.now(),
      },
    });

    await waitForCondition(
      "run-2 enters waiting_interaction before SIGKILL",
      async () => {
        await phoneSdk.syncAgent("ag-macbook");
        const conv = phoneSdk
          .getSnapshot()
          .conversations.find((c) => c.conversationId === "cv-steel")!;
        return await phoneSdk.loadTimelineRange("ag-macbook", "cv-steel", 1, conv.maxConvSeq);
      },
      (items) =>
        items.some(
          (it) =>
            it.runId === "run-2" &&
            it.payload.kind === "interaction_card" &&
            it.payload.state === "pending",
        ),
      10_000,
    );

    const oldPid = hostProc1.pid;
    await hostProc1.killHardSigkill();
    hostProc1 = null;
    assert.equal(isPidAlive(oldPid), false);

    // Offline Turn #3 queued while Host is dead:
    const offlineSub = await phoneSdk.submitMailboxCommand({
      agentId: "ag-macbook",
      clientCommandId: "cmd-turn-3-resume",
      command: {
        kind: "turn.submit",
        conversationId: "cv-steel",
        runId: "run-3",
        userItemId: "u-3",
        assistantItemId: "a-3",
        promptText: "[NO_APPROVAL] [POST_SIGKILL_RECOVERY] Resume session",
        nowMs: Date.now(),
      },
    });
    assert.equal(offlineSub.delivery, "accepted_by_mailbox");

    // Respawn Host #2B on the same `host.sqlite` WAL & `agentWorkspaceDir`:
    hostProc2 = await spawnAgentHostOsProcess({
      hostBinPath: HOST_BIN,
      agentId: "ag-macbook",
      accountId: "acc-starlink-1",
      dbPath: hostDbPath,
      gatewayWsBaseUrl: gwProc.wsBaseUrl,
      workspaceDir: agentWorkspaceDir,
      acpCommand: process.execPath,
      acpArgs: ["--no-warnings", T3_STATEFUL_ACP_PEER],
    });

    const heldConv = await waitForCondition(
      "queueHeld=true after SIGKILL recovery",
      async () => {
        await phoneSdk.syncAgent("ag-macbook");
        return phoneSdk
          .getSnapshot()
          .conversations.find((c) => c.conversationId === "cv-steel");
      },
      (c) => Boolean(c && c.queueHeld === true && c.queuedRunCount >= 1),
      10_000,
    );
    assert.equal(heldConv?.queueHeld, true);

    const scope = await phoneSdk.fetchRecoveryScope("ag-macbook", "cv-steel");
    assert.deepEqual(scope.blockingAttemptIds, ["run-2:att1"]);
    await phoneSdk.resumeHeldQueue({
      agentId: "ag-macbook",
      conversationId: "cv-steel",
      commandId: "cmd-resume-held",
      expectedRecovery: scope,
    });

    const finalItems = await waitForCondition(
      "run-3 completes via effect-acp session/resume",
      async () => {
        await phoneSdk.syncAgent("ag-macbook");
        const conv = phoneSdk
          .getSnapshot()
          .conversations.find((c) => c.conversationId === "cv-steel")!;
        return await phoneSdk.loadTimelineRange("ag-macbook", "cv-steel", 1, conv.maxConvSeq);
      },
      (items) =>
        items.some(
          (it) =>
            it.itemId === "a-3" &&
            it.payload.kind === "assistant_message" &&
            it.payload.status === "completed",
        ),
      10_000,
    );

    const a3 = finalItems.find((it) => it.itemId === "a-3")!;
    assert.ok(
      a3.payload.kind === "assistant_message" &&
        a3.payload.textPreview.includes("(3 turns in history) via t3code effect-acp!"),
    );
  } finally {
    await phoneSdk.close();
    await webSdk.close();
    if (hostProc1) await hostProc1.stopGracefully();
    if (hostProc2) await hostProc2.stopGracefully();
    await gwProc.stop();
    fs.rmSync(tmpRoot, { recursive: true, force: true });
  }
});

test("S0-4: Effect TestClock 150ms foreground race replacement + t3code `acp_elicitation.ndjson` in-memory Stdio replay", async () => {
  // Part 1: `TestClock` 150ms race replacement (0ms real sleep):
  let dialCount = 0;
  const openSockets = new Set<string>();
  const testDriverLayer = Layer.succeed(
    NorthboundTransportDriver,
    NorthboundTransportDriver.of({
      connect: () =>
        Effect.gen(function* () {
          const idx = ++dialCount;
          const id = `sim_ws_${idx}`;
          if (idx > 1) {
            yield* Effect.sleep("45 millis");
          }
          const now = yield* Clock.currentTimeMillis;
          const lastFrameAtMs = yield* Ref.make(now);
          yield* Effect.acquireRelease(
            Effect.sync(() => {
              openSockets.add(id);
              return id;
            }),
            (s) =>
              Effect.sync(() => {
                openSockets.delete(s);
              }),
          );
          return {
            socketId: id,
            isAlive: () => openSockets.has(id),
            lastFrameAtMs,
            ping: idx === 1 ? Effect.never : Effect.sleep("10 millis"),
            rpc: () =>
              Effect.fail(new ProtocolInvariantError("UNUSED_IN_RACE_TEST", "unused", false)),
          };
        }),
    }),
  );

  const clientLayer = AmgClientService.makeLayer({
    accountId: "acc-testclock",
    deviceId: "iphone-testclock",
  }).pipe(Layer.provide(testDriverLayer));

  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const svc = yield* AmgClientService;
        yield* svc.connect;
        const raceFiber = yield* Effect.forkChild(svc.resumeForeground);
        yield* TestClock.adjust("150 millis");
        yield* TestClock.adjust("45 millis");
        const verdict = yield* Fiber.join(raceFiber);
        assert.deepEqual(verdict, {
          winner: "replacement_socket",
          socketGeneration: 2,
          replacementDialed: true,
        });
        assert.deepEqual([...openSockets], ["sim_ws_2"]);
      }).pipe(Effect.provide(Layer.merge(clientLayer, TestClock.layer()))),
    ),
  );
  assert.deepEqual([...openSockets], []);

  // Part 2: Replay `t3code`'s own `fixtures/t3code/acp_elicitation.ndjson` through `effect-acp`'s `makeInMemoryStdio`!
  const replayResult = await Effect.runPromise(
    Effect.scoped(
      replayT3AcpTranscriptInMemory({
        transcriptPath: T3_ELICITATION_TRANSCRIPT,
        workspaceDir: "/tmp/t3-replay-ws",
      }),
    ),
  );
  assert.equal(replayResult.summary, "generic-acp-replay:end_turn");
  assert.deepEqual(replayResult.matchedLabels, [
    "initialize",
    "session.new",
    "session.prompt",
    "elicitation.response",
  ]);
  assert.deepEqual(replayResult.elicitationsObserved, ["Choose the fixture preference."]);
  assert.deepEqual(replayResult.chunksObserved, ["plan questions fixture complete"]);
});
