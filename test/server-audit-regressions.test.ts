/**
 * 服务端深度审计发现的 6 项缺陷回归测试（均先在旧代码上验证失败，再修复验证通过）：
 * - S1: southHandshake 在 onAccepted 异步收尾前未卸载 rejectEarlyFrame，误踢首帧合法消息
 * - S2: AgentHostDaemon 在 SOUTH_WELCOME 到达后、异步 hostLock 完成前断连，永久停止重连
 * - S3: Orchestrator 用墙钟算网关时差，NTP 墙钟前跳导致健康大脑被误判空闲超期停机
 * - S4: T3EffectAcpProvider 子进程管道 EOF 早于 exitCode（B5 偶发超时根因），Turn 2 复用死连接
 * - S5: machine-connector 收到非法 JSON 帧未捕获导致进程崩溃
 * - S6: tunnelRelay WebSocket 101 detachSocket 后超 maxLifetimeMs 误写 detached res
 */
import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import * as fs from "node:fs";
import * as http from "node:http";
import * as os from "node:os";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { Duplex, PassThrough } from "node:stream";
import { test } from "node:test";
import { WebSocket, WebSocketServer } from "ws";

import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Queue from "effect/Queue";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as Sink from "effect/Sink";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { StatelessAgentGateway } from "../apps/agent-gateway/kernel.ts";
import {
  AgentHostRuntime,
  startAgentHostDaemon,
  T3EffectAcpProvider,
  writeHostIdentity,
  prepareHostDatabase,
} from "@starlink/agent-host-runtime";
import { startOrchestrator, GatewayClient, nodeToken } from "@starlink/agent-orchestrator";
import { startMachineConnector } from "@starlink/machine-connector";
import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import {
  AGENT_JWS_TYPE,
  type CloudAgentStates,
  type GatewayToMachineFrame,
  type MachineToGatewayFrame,
  type SouthboundControlGatewayToHostFrame,
  type SouthboundControlHostToGatewayFrame,
  type SouthProofClaims,
} from "@starlink/gateway-contracts";
import { generateHostKey, signWithHostKey } from "@starlink/device-identity";
import {
  createTestIdentityProvider,
  makeMemoryHostKeyStore,
  registerTestAgent,
  waitForCondition,
} from "@starlink/gateway-testkit";
import { Timers, platformLive, type PlatformLayer } from "@starlink/platform";
import type { OutboundTunnelStream, TunnelConnection } from "@starlink/tunnel-forward/transport";

import { startSouthHandshake } from "../apps/agent-gateway/southHandshake.ts";
import { makeTunnelRelay } from "../apps/agent-gateway/tunnelRelay.ts";

const makeTimers = (): Timers => new Timers(Effect.runSync(Clock.Clock));

const listenWss = async (): Promise<{ wss: WebSocketServer; port: number }> => {
  const wss = new WebSocketServer({ host: "127.0.0.1", port: 0 });
  await new Promise<void>((resolve) => wss.once("listening", () => resolve()));
  const { port } = wss.address() as { port: number };
  return { wss, port };
};

test("S1：southHandshake 在 onAccepted 异步收尾前收到合法首帧业务消息，不得误踢 HANDSHAKE_INCOMPLETE", async (t) => {
  const gwKernel = new StatelessAgentGateway(new DatabaseSync(":memory:"), {
    now: () => Date.now(),
  });
  const key = registerTestAgent(gwKernel, { agentId: "ag-s1", accountId: "acc-1" });

  const { wss, port } = await listenWss();
  const receivedAfterWelcome: string[] = [];
  let rejectedReason: string | null = null;
  t.after(async () => {
    await new Promise<void>((r) => wss.close(() => r()));
    gwKernel.controlDb.close();
  });

  const audience = `http://127.0.0.1:${port}`;

  wss.on("connection", (ws) => {
    startSouthHandshake<{ type: "SOUTH_HELLO"; proof: string }>(ws, {
      registry: gwKernel.registry,
      pool: "control",
      helloType: "SOUTH_HELLO",
      audience,
      timers: makeTimers(),
      routedAgentId: "ag-s1",
      onAccepted: async () => {
        ws.on("message", (raw) => receivedAfterWelcome.push(String(raw)));
        ws.send(JSON.stringify({ type: "SOUTH_WELCOME" }));
        // 模拟 onAccepted 发出 WELCOME 后仍有异步收尾
        await new Promise((r) => setTimeout(r, 80));
      },
      onRejected: (reason) => {
        rejectedReason = reason;
      },
      fork: (eff) => Effect.runFork(eff),
    });
  });

  const client = new WebSocket(`ws://127.0.0.1:${port}`);
  let closeInfo: { code: number; reason: string } | null = null;
  client.on("close", (code, reason) => {
    closeInfo = { code, reason: String(reason) };
  });
  client.on("message", async (raw) => {
    const msg = JSON.parse(String(raw)) as { type: string; nonce?: string };
    if (msg.type === "SOUTH_CHALLENGE") {
      const proof = await signWithHostKey(key, AGENT_JWS_TYPE.southProof, "kid", {
        aud: audience,
        pool: "control",
        nonce: msg.nonce!,
        agentId: "ag-s1",
        workerBootId: "wb-1",
      } satisfies SouthProofClaims);
      client.send(JSON.stringify({ type: "SOUTH_HELLO", proof }));
    } else if (msg.type === "SOUTH_WELCOME") {
      client.send(JSON.stringify({ type: "SOUTH_HOST_STATE", busy: false }));
    }
  });

  await new Promise((r) => setTimeout(r, 180));
  assert.equal(closeInfo, null, `不应被误踢：${JSON.stringify(closeInfo)}`);
  assert.equal(rejectedReason, null);
  assert.equal(receivedAfterWelcome.length, 1);
  client.close();
});

test("S2：AgentHostDaemon 在 SOUTH_WELCOME 到达后、异步 hostLock 完成前断连，必须触发重连而非永久假死", async (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-s2-"));
  const dbPath = path.join(dir, "host.sqlite");
  const key = await generateHostKey(1_000);
  const keyStore = makeMemoryHostKeyStore(key);

  const initDb = new DatabaseSync(dbPath);
  prepareHostDatabase(initDb);
  writeHostIdentity(initDb, {
    agentId: "ag-s2",
    accountId: "acc-1",
    hostMode: "local_hosted",
    needsDisasterRecovery: false,
  });
  initDb.close();

  const { wss, port } = await listenWss();
  let connections = 0;

  wss.on("connection", (ws) => {
    connections += 1;
    const seq = connections;
    ws.send(JSON.stringify({ type: "SOUTH_CHALLENGE", nonce: `n-${seq}` }));
    ws.on("message", (raw) => {
      const frame = JSON.parse(String(raw)) as SouthboundControlHostToGatewayFrame;
      if (frame.type === "SOUTH_HELLO") {
        const welcome: SouthboundControlGatewayToHostFrame = {
          type: "SOUTH_WELCOME",
          connectionGeneration: seq,
          authorityEpoch: 1,
          serverNowMs: Date.now(),
          gatewayId: "gw-1",
          bootId: "b-1",
          connId: `c-${seq}`,
        };
        if (seq === 1) {
          // 将 TextFrame(SOUTH_WELCOME) 与 CloseFrame(1012) 合并成单个 Buffer 一次写入，
          // 客户端 ws 在同一同步 data 回调里先处理 SOUTH_WELCOME（设 welcomed=true 并异步等 hostLock），
          // 随后紧接处理 Close 帧并在 hostLock 尚未 resolve 前关闭连接。
          const payload = Buffer.from(JSON.stringify(welcome), "utf8");
          const header =
            payload.length < 126
              ? Buffer.from([0x81, payload.length])
              : Buffer.from([0x81, 126, (payload.length >> 8) & 0xff, payload.length & 0xff]);
          const badFrame = Buffer.from([0x83, 0x00]); // 非法保留 opcode，客户端同步中止连接
          const sock = (ws as unknown as { _socket?: { write(b: Buffer): void } })._socket;
          sock?.write(Buffer.concat([header, payload, badFrame]));
        } else {
          ws.send(JSON.stringify(welcome));
        }
      }
    });
  });

  const daemon = await startAgentHostDaemon({
    dbPath,
    gatewayUrl: `http://127.0.0.1:${port}`,
    keyStore,
    workspaceDir: dir,
    reconnectDelayMs: 30,
    customProvider: {
      startTurn: () => {},
      interruptTurn: () => {},
      applyDecision: () => {},
      abortStartingTurn: () => ({ outcome: "terminated" }),
      inspectTurnAfterCrash: () => ({ status: "unknown" }),
    },
  });

  t.after(async () => {
    await daemon.close();
    await new Promise<void>((r) => wss.close(() => r()));
    fs.rmSync(dir, { recursive: true, force: true });
  });

  await waitForCondition(
    "host reconnects after immediate drop post-welcome",
    () => connections,
    (n) => n >= 2,
    800,
  );
  assert.ok(connections >= 2);
});

test("S3：Orchestrator 发生 NTP 墙钟前跳时，不得将未满空闲时限的健康大脑误判为 must_stop", async (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-s3-"));
  let wallMs = 1_000_000;
  let monoMs = 10_000;

  const baseClock = Effect.runSync(Clock.Clock);
  const fakeClock = Object.assign(Object.create(Object.getPrototypeOf(baseClock)), baseClock, {
    currentTimeMillisUnsafe: () => wallMs,
    currentTimeMillis: Effect.sync(() => wallMs),
    currentTimeNanosUnsafe: () => BigInt(wallMs) * 1_000_000n,
    currentTimeNanos: Effect.sync(() => BigInt(wallMs) * 1_000_000n),
    monotonicTimeNanosUnsafe: () => BigInt(monoMs) * 1_000_000n,
    monotonicTimeNanos: Effect.sync(() => BigInt(monoMs) * 1_000_000n),
  }) as Clock.Clock;
  const customPlatform: PlatformLayer = Layer.merge(
    platformLive,
    Layer.succeed(Clock.Clock, fakeClock),
  );

  const statesPayload: CloudAgentStates = {
    version: "v-1",
    serverNowMs: 5_000_000,
    agents: [
      {
        agentId: "ag-s3",
        revoked: false,
        unboundAtMs: null,
        needed: false,
        // 刚刚空闲（5_000_000），idleMs = 30_000，单调时钟只过了 500ms 时绝不应被停！
        idleSinceMs: 5_000_000,
      },
    ],
  };

  let firstRead = true;
  const fakeGateway = Layer.succeed(GatewayClient, {
    createAgent: () => Effect.succeed({ agentId: "ag-s3" }),
    createLaunch: () =>
      Effect.succeed({ launchGrant: "g-1", redeemableInMs: 60_000, expiresInMs: 120_000 }),
    states: (afterVersion) =>
      Effect.callback((resume) => {
        if (firstRead && afterVersion === null) {
          firstRead = false;
          resume(Effect.succeed(statesPayload));
          return;
        }
        const id = setTimeout(() => resume(Effect.succeed(statesPayload)), 60_000);
        return Effect.sync(() => clearTimeout(id));
      }),
  });

  const nodeSecret = "s".repeat(48);
  const metadataSecret = "m".repeat(48);
  const identity = await createTestIdentityProvider();
  const notices: unknown[] = [];
  const orch = await startOrchestrator({
    dbPath: path.join(dir, "orch.sqlite"),
    gateway: fakeGateway,
    clientAuthenticator: makeJwtClientAuthenticator(identity),
    nodeSecret,
    imageDigest: "sha256:abc",
    storage: {
      metadataUrl: "http://127.0.0.1:1",
      metadataSecret,
      objectsUrl: "http://127.0.0.1:1",
      prefix: "p",
      region: "us-east-1",
      accessKey: "k",
      secretKey: "s",
    },
    engineEnv: {},
    idleMs: 30_000,
    platform: customPlatform,
    onNotice: (n) => notices.push(n),
  });

  t.after(async () => {
    await orch.close();
    fs.rmSync(dir, { recursive: true, force: true });
  });

  const token = nodeToken(nodeSecret, "node-1");
  const openRes = await fetch(`${orch.url}/v1/nodes/node-1/open`, {
    method: "POST",
    headers: { Authorization: `Bearer ${token}` },
  });
  assert.equal(openRes.status, 200);

  // 注入一条正在运行的 launch（节点处于在线状态）
  const db = new DatabaseSync(path.join(dir, "orch.sqlite"));
  db.prepare(
    `INSERT INTO launches (launch_id, agent_id, node_id, image_digest, state, granted, created_at_ms)
     VALUES ('l-1', 'ag-s3', 'node-1', 'sha256:abc', 'running', 1, ?)`,
  ).run(wallMs);
  db.close();

  // 模拟 NTP 墙钟向前跳变 45 秒（大于 idleMs=30s，小于 NODE_LOST_AFTER_MS=90s），单调时钟只前进了 500ms！
  wallMs += 45_000;
  monoMs += 500;

  // 等待 1.2s 让定时 plan 执行一轮
  await new Promise((r) => setTimeout(r, 1_200));

  const checkDb = new DatabaseSync(path.join(dir, "orch.sqlite"));
  const row = checkDb.prepare("SELECT state, end_proof FROM launches WHERE launch_id = 'l-1'").get() as {
    state: string;
    end_proof: string | null;
  };
  checkDb.close();
  assert.equal(
    row.state,
    "running",
    `墙钟前跳不应误停健康大脑，实际 state=${row.state}, end_proof=${String(row.end_proof)}, notices=${JSON.stringify(notices)}`,
  );
});

test("S4：T3EffectAcpProvider 子进程管道先于 exitCode 断开时（B5 根因），下一轮必须重建进程而非复用死连接", async (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-s4-"));
  let spawnCount = 0;

  const fakeSpawner = ChildProcessSpawner.make(() =>
    Effect.gen(function* () {
      spawnCount += 1;
      const mySpawn = spawnCount;
      const stdoutQueue = yield* Queue.unbounded<Uint8Array, Cause.Done<void>>();
      let stdoutClosed = false;
      const pushLine = (obj: unknown) => {
        if (stdoutClosed) return;
        const bytes = new TextEncoder().encode(`${JSON.stringify(obj)}\n`);
        Queue.offerUnsafe(stdoutQueue, bytes);
      };
      const closeStdout = () => {
        if (stdoutClosed) return;
        stdoutClosed = true;
        Queue.endUnsafe(stdoutQueue);
      };

      let stdinBuf = "";
      const stdin = Sink.forEach((chunk: Uint8Array) =>
        Effect.sync(() => {
          stdinBuf += new TextDecoder().decode(chunk);
          let nl = stdinBuf.indexOf("\n");
          while (nl !== -1) {
            const line = stdinBuf.slice(0, nl).trim();
            stdinBuf = stdinBuf.slice(nl + 1);
            if (line) {
              const req = JSON.parse(line) as { id?: number | string; method?: string };
              if (req.method === "initialize") {
                pushLine({
                  jsonrpc: "2.0",
                  id: req.id,
                  result: { protocolVersion: 2, agentInfo: { name: "fake", version: "1.0" } },
                });
              } else if (req.method === "session/new") {
                pushLine({ jsonrpc: "2.0", id: req.id, result: { sessionId: `sess-${mySpawn}` } });
              } else if (req.method === "session/load") {
                pushLine({ jsonrpc: "2.0", id: req.id, result: {} });
              } else if (req.method === "session/prompt") {
                if (mySpawn === 1) {
                  // 模拟子进程管道立刻 EOF（早于 SIGCHLD / exitCode 3 秒！）
                  closeStdout();
                } else {
                  pushLine({
                    jsonrpc: "2.0",
                    method: "session/update",
                    params: {
                      sessionId: `sess-${mySpawn}`,
                      update: {
                        sessionUpdate: "agent_message_chunk",
                        content: { type: "text", text: "OK_TURN_2" },
                      },
                    },
                  });
                  pushLine({ jsonrpc: "2.0", id: req.id, result: { stopReason: "end_turn" } });
                }
              }
            }
            nl = stdinBuf.indexOf("\n");
          }
        }),
      );

      const stdout = Stream.fromQueue(stdoutQueue);

      const exitCode = Effect.promise(
        () =>
          new Promise<ChildProcessSpawner.ExitCode>((resolve) =>
            setTimeout(() => resolve(ChildProcessSpawner.ExitCode(137)), 3_000),
          ),
      );

      return ChildProcessSpawner.makeHandle({
        pid: ChildProcessSpawner.ProcessId(90_000 + mySpawn),
        exitCode,
        exitStatus: Effect.map(exitCode, (code) => ({ _tag: "Exited" as const, code })),
        isRunning: Effect.succeed(!stdoutClosed),
        kill: () => Effect.sync(closeStdout),
        unref: Effect.succeed(Effect.void),
        stdin,
        stdout,
        stderr: Stream.empty,
        all: Stream.empty,
        getInputFd: () => Sink.drain,
        getOutputFd: () => Stream.empty,
      });
    }),
  );

  const customPlatform: PlatformLayer = Layer.merge(
    platformLive,
    Layer.succeed(ChildProcessSpawner.ChildProcessSpawner, fakeSpawner),
  );

  const reports: { runId: string; outcome?: string }[] = [];
  const provider = new T3EffectAcpProvider({
    platform: customPlatform,
    providerInstanceId: "inst-s4",
    workspaceDir: dir,
    command: "fake",
    args: [],
    lookupConversationId: () => "cv-s4",
    onReport: (ev) => {
      if (ev.mutation.kind === "turn_finished") {
        reports.push({ runId: ev.runId, outcome: ev.mutation.outcome });
      }
    },
    onStreamOutput: () => {},
  });

  t.after(async () => {
    await provider.shutdown();
    fs.rmSync(dir, { recursive: true, force: true });
  });

  provider.startTurn({
    executionKey: "ek-1",
    nativeThreadRef: "th-1",
    runId: "r1",
    runAttemptId: "r1:att1",
    prompt: "crash",
  });
  await waitForCondition(
    "r1 fails",
    () => reports.find((r) => r.runId === "r1"),
    (r) => r !== undefined,
    1_500,
  );
  assert.equal(reports[0]?.outcome, "failed");

  provider.startTurn({
    executionKey: "ek-2",
    nativeThreadRef: "th-2",
    runId: "r2",
    runAttemptId: "r2:att1",
    prompt: "succeed",
  });
  await waitForCondition(
    "r2 completes via respawned child",
    () => reports.find((r) => r.runId === "r2"),
    (r) => r !== undefined,
    1_500,
  );
  assert.equal(reports.find((r) => r.runId === "r2")?.outcome, "completed");
  assert.equal(spawnCount, 2, "Turn 2 必须拉起全新的子进程，而不是复用已死的 acpClient");
});

test("S5：machine-connector 收到非法 JSON 帧时不得抛出未捕获异常崩溃，应断开并自动重连", async (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-s5-"));
  fs.writeFileSync(
    path.join(dir, "identity.json"),
    JSON.stringify({ machineId: "mc_s5", accountId: "acc-1" }),
    { mode: 0o600 },
  );
  const key = await generateHostKey(1_000);
  const keyStore = makeMemoryHostKeyStore(key);

  const { wss, port } = await listenWss();
  let conns = 0;

  wss.on("connection", (ws) => {
    conns += 1;
    if (conns === 1) {
      ws.send("{not-valid-json");
      return;
    }
    ws.send(JSON.stringify({ type: "SOUTH_CHALLENGE", nonce: "n-2" }));
    ws.on("message", (raw) => {
      const frame = JSON.parse(String(raw)) as MachineToGatewayFrame;
      if (frame.type === "MACHINE_HELLO") {
        const welcome: GatewayToMachineFrame = {
          type: "MACHINE_WELCOME",
          ticketKey: key.publicJwk,
          serverNowMs: Date.now(),
          access: { bindings: [] },
        };
        ws.send(JSON.stringify(welcome));
      }
    });
  });

  const uncaught: unknown[] = [];
  const onUncaught = (err: unknown) => uncaught.push(err);
  process.on("uncaughtException", onUncaught);

  let connector: Awaited<ReturnType<typeof startMachineConnector>> | null = null;
  t.after(async () => {
    process.off("uncaughtException", onUncaught);
    await connector?.close();
    await new Promise<void>((r) => wss.close(() => r()));
    fs.rmSync(dir, { recursive: true, force: true });
  });

  connector = await startMachineConnector({
    gatewayUrl: `http://127.0.0.1:${port}`,
    stateDir: dir,
    keyStore,
    reconnectDelayMs: 30,
    executor: {
      version: "1.0.0",
      start: async () => {
        throw new Error("unused");
      },
    },
  });

  await waitForCondition(
    "machine connector reconnects cleanly",
    () => connector.isConnected(),
    (ok) => ok,
    1_500,
  );
  assert.equal(uncaught.length, 0, `不应触发 uncaughtException: ${String(uncaught[0])}`);
  assert.ok(conns >= 2);
});

test("S6：tunnelRelay WebSocket 101 detachSocket 后达到 maxLifetimeMs，应销毁 upgrade.socket 而非向 detached res 写 502", async (t) => {
  const runtime = ManagedRuntime.make(platformLive);
  const scope = Effect.runSync(Scope.make());
  t.after(async () => {
    await runtime.runPromise(Scope.close(scope, Exit.void));
    await runtime.dispose();
  });

  let writeHeadAfterDetach = false;
  const fakeSocket = new Duplex({
    read() {},
    write(_chunk, _enc, cb) {
      cb();
    },
  });
  const fakeReq = Object.assign(new PassThrough(), {
    method: "GET",
    headers: { upgrade: "websocket", connection: "Upgrade" },
  }) as unknown as http.IncomingMessage;

  let detached = false;
  const fakeRes = Object.assign(new EventEmitter(), {
    headersSent: false,
    detachSocket: () => {
      detached = true;
    },
    writeHead: () => {
      if (detached) writeHeadAfterDetach = true;
      return fakeRes;
    },
    end: () => fakeRes,
    destroy: () => fakeRes,
  }) as unknown as http.ServerResponse;

  const fakeStream = Object.assign(
    new Duplex({
      read() {},
      write(_chunk, _enc, cb) {
        cb();
      },
    }),
    {
      responseHead: Promise.resolve({ status: 101, headers: { "sec-websocket-accept": "abc" } }),
    },
  ) as unknown as OutboundTunnelStream;

  const fakeConnection: TunnelConnection = {
    isOpen: true,
    activeStreams: 0,
    openStream: () => fakeStream,
    sendMessage: () => {},
    abort: () => {},
  };

  const relay = makeTunnelRelay({
    fork: (eff) => runtime.runFork(eff),
    maxLifetimeMs: 60,
  });

  relay({
    connect: Effect.succeed({ connection: fakeConnection, workerConnSeq: 1 }),
    path: "/",
    requestId: "req-s6",
    forwardsHeader: () => true,
    req: fakeReq,
    res: fakeRes,
    upgrade: { socket: fakeSocket, first: Buffer.alloc(0) },
  });

  await waitForCondition(
    "upgrade socket destroyed on maxLifetimeMs",
    () => fakeSocket.destroyed,
    (d) => d,
    500,
  );
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(detached, true);
  assert.equal(fakeSocket.destroyed, true);
  assert.equal(writeHeadAfterDetach, false, "101 detachSocket 之后不得再对 detached res 调用 writeHead");
});
