/**
 * 跨层端到端组合协议（`specs/e2e_composition.qnt`）在**真实 HTTP/WSS + 磁盘 SQLite WAL 网络栈**上的精化重放测试。
 *
 * 与进程内内核重放不同，本测试让每一条 Quint 动作轨迹真实穿过：
 * - 两个独立 `startLiveGatewayServer` HTTP/WSS 网关副本（`clientGw` + `hostGw`）共享同一份真实磁盘 `gateway.sqlite` WAL；
 * - 真实客户端 `OutboxStore` 落盘在磁盘 `client.sqlite`；
 * - 真实 JWT Bearer 鉴权 `POST /v1/ws-tickets` + `WS /northbound?ticket=...`（`command.submit` / `mailbox.cancel` / `mailbox.getOutcome`）；
 * - 真实 HTTP `PUT/DELETE /v1/agents/{agentId}/machine` 机器绑定/解绑；
 * - 真实 `WS /southbound/control` Ed25519 挑战签名握手（`SOUTH_CHALLENGE` / `SOUTH_PROOF` / `SOUTH_HELLO` / `SOUTH_WELCOME`）与真实 TCP `SOUTH_RPC_REQ` / `SOUTH_RPC_RES`；
 * - 真实 `AgentHostRuntime` 落盘在磁盘 `host.sqlite`（含灾备 `eventLogId` 轮换、本地回执表与幂等执行）；
 * - 真实 `GatewayRestart`（完整关闭两台网关 HTTP/WSS 服务器并基于同一磁盘 SQLite WAL 重启）。
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";
import { WebSocket } from "ws";

import { makeJwtClientAuthenticator, type ClientAuthenticator } from "@starlink/access-tokens";
import { startLiveGatewayServer, type LiveGatewayServerHandle } from "@starlink/agent-gateway";
import {
  AgentHostRuntime,
  generateHostKey,
  signWithHostKey,
  type HostKey,
} from "@starlink/agent-host-runtime";
import { OutboxStore } from "@starlink/gateway-client-runtime/outboxStore";
import {
  AGENT_JWS_TYPE,
  CLIENT_REPLICA_SCHEMA_SQL,
  CONTROL_PROTOCOL_VERSION,
  ENDPOINT_STREAM_PROTOCOL,
  computeCommandPayloadSha256,
  gatewayAudience,
  type CommandReceiptStatus,
  type MailboxClaim,
  type MailboxCommand,
  type MailboxConsumeOutcome,
  type NorthboundDownlinkFrame,
  type NorthboundRpcRequest,
  type SouthboundControlGatewayToHostFrame,
  type SouthboundControlHostToGatewayFrame,
} from "@starlink/gateway-contracts";
import {
  createTestIdentityProvider,
  openSouthConnection,
  type SouthConnection,
  type TestIdentityProvider,
} from "@starlink/gateway-testkit";
import { decodeSouthboundControlGatewayToHostFrame } from "@starlink/platform/wireSchemas";

import { mapValues, replayModel } from "./support.ts";

const ACCOUNT = "acc-e2e-net";
const AGENT = "ag-e2e-net";
const MACHINE = "mc-e2e-net";
const COMMAND_IDS = ["c1", "c2"] as const;
const NOW_MS = 100_000;
const NETWORK_TRACES = Number(
  process.env.QUINT_NETWORK_TRACES ?? Math.min(Number(process.env.QUINT_TRACES ?? 32), 32),
);

const COMMANDS: Record<string, MailboxCommand> = {
  c1: {
    kind: "turn.submit",
    conversationId: "conv-c1",
    runId: "run-c1",
    userItemId: "u-c1",
    assistantItemId: "a-c1",
    promptText: "network refinement c1",
    nowMs: NOW_MS,
  },
  c2: {
    kind: "turn.submit",
    conversationId: "conv-c2",
    runId: "run-c2",
    userItemId: "u-c2",
    assistantItemId: "a-c2",
    promptText: "network refinement c2",
    nowMs: NOW_MS,
  },
};

interface SpecOutboxEntry {
  readonly status: string;
  readonly attempted: boolean;
}

interface SpecMailboxRow {
  readonly status: string;
  readonly submittedLog: bigint;
}

interface SpecInFlightReq {
  readonly cmd: string;
  readonly epoch: bigint;
  readonly logId: bigint;
}

interface SpecState {
  readonly outbox: ReadonlyMap<string, SpecOutboxEntry>;
  readonly clientKnownLog: bigint;
  readonly mailbox: ReadonlyMap<string, SpecMailboxRow>;
  readonly inFlight: ReadonlySet<SpecInFlightReq>;
  readonly restarts: bigint;
  readonly hostOnline: boolean;
  readonly brainEpoch: bigint;
  readonly hostLog: bigint;
  readonly receipts: ReadonlyMap<string, string>;
  readonly machineBound: boolean;
  readonly runs: ReadonlyMap<string, bigint>;
  readonly execBoundOk: ReadonlySet<string>;
}

const sortInFlight = (
  items: readonly { readonly cmd: string; readonly epoch: number; readonly logId: number }[],
) => [...items].sort((a, b) => (a.cmd < b.cmd ? -1 : a.cmd > b.cmd ? 1 : a.epoch - b.epoch || a.logId - b.logId));

function viewOfSpec(s: SpecState) {
  return {
    outbox: mapValues(s.outbox, (e) => ({ status: e.status, attempted: e.attempted })),
    clientKnownLog: Number(s.clientKnownLog),
    mailbox: mapValues(s.mailbox, (r) => ({ status: r.status, submittedLog: Number(r.submittedLog) })),
    inFlight: sortInFlight(
      [...s.inFlight].map((m) => ({
        cmd: m.cmd,
        epoch: Number(m.epoch),
        logId: Number(m.logId),
      })),
    ),
    restarts: Number(s.restarts),
    hostOnline: s.hostOnline,
    brainEpoch: Number(s.brainEpoch),
    hostLog: Number(s.hostLog),
    receipts: mapValues(s.receipts, (r) => r),
    machineBound: s.machineBound,
    runs: mapValues(s.runs, (n) => Number(n)),
    execBoundOk: [...s.execBoundOk].sort(),
  };
}

let sharedFixturesPromise: Promise<{
  readonly identity: TestIdentityProvider;
  readonly clientAuthenticator: ClientAuthenticator;
  readonly accessToken: string;
  readonly agentKey: HostKey;
  readonly machineKey: HostKey;
}> | null = null;

const getSharedFixtures = () => {
  sharedFixturesPromise ??= (async () => {
    const identity = await createTestIdentityProvider();
    const clientAuthenticator = makeJwtClientAuthenticator({
      issuer: identity.issuer,
      audience: identity.audience,
      jwks: identity.jwks,
    });
    const accessToken = await identity.issue(ACCOUNT);
    const agentKey = await generateHostKey(NOW_MS);
    const machineKey = await generateHostKey(NOW_MS);
    return { identity, clientAuthenticator, accessToken, agentKey, machineKey };
  })();
  return sharedFixturesPromise;
};

interface PendingSouthRpc {
  readonly cmd: string;
  readonly epoch: number;
  readonly logId: number;
  readonly claim: MailboxClaim;
  readonly mailboxSeq: number;
  readonly rpcId: string;
  readonly params: Record<string, unknown>;
  readonly settlePromise: Promise<void>;
  readonly replyOverWs: (frame: SouthboundControlHostToGatewayFrame) => void;
}

/** 真实北向 WebSocket 客户端（经真实 `POST /v1/ws-tickets` + `WS /northbound?ticket=...`）。 */
class RealNorthboundClient {
  private ws: WebSocket | null = null;
  private rpcSeq = 0;
  private readonly pending = new Map<
    string,
    { readonly resolve: (value: unknown) => void; readonly reject: (err: Error) => void }
  >();

  async connect(httpBaseUrl: string, wsBaseUrl: string, accessToken: string): Promise<void> {
    await this.close();
    const ticketRes = await fetch(`${httpBaseUrl}/v1/ws-tickets`, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${accessToken}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        deviceId: "dev-e2e-net",
        platform: "desktop",
        protocolVersion: CONTROL_PROTOCOL_VERSION,
      }),
    });
    assert.equal(ticketRes.status, 200, `POST /v1/ws-tickets failed: ${ticketRes.status}`);
    const { ticket } = (await ticketRes.json()) as { ticket: string };

    const ws = new WebSocket(`${wsBaseUrl}/northbound?ticket=${encodeURIComponent(ticket)}`);
    await new Promise<void>((resolve, reject) => {
      ws.once("open", () => resolve());
      ws.once("error", reject);
    });
    ws.on("message", (raw) => {
      const frame = JSON.parse(String(raw)) as NorthboundDownlinkFrame;
      if (frame.type !== "RPC_RES") return;
      const waiter = this.pending.get(frame.rpcId);
      if (!waiter) return;
      this.pending.delete(frame.rpcId);
      if (frame.ok) waiter.resolve(frame.result);
      else waiter.reject(new Error(`${frame.error?.code ?? "RPC_ERR"}: ${frame.error?.message ?? ""}`));
    });
    ws.on("close", () => {
      for (const [, waiter] of this.pending) waiter.reject(new Error("NORTHBOUND_CLOSED"));
      this.pending.clear();
    });
    this.ws = ws;
  }

  rpc<T>(method: NorthboundRpcRequest["method"], params: Record<string, unknown>): Promise<T> {
    const ws = this.ws;
    assert.ok(ws && ws.readyState === WebSocket.OPEN, "northbound ws not open");
    const rpcId = `nrpc_${++this.rpcSeq}`;
    return new Promise<T>((resolve, reject) => {
      this.pending.set(rpcId, {
        resolve: (v) => resolve(v as T),
        reject,
      });
      ws.send(JSON.stringify({ type: "RPC_REQ", rpcId, method, params }));
    });
  }

  async close(): Promise<void> {
    const ws = this.ws;
    this.ws = null;
    if (!ws) return;
    if (ws.readyState === WebSocket.CLOSED) return;
    await new Promise<void>((resolve) => {
      ws.once("close", () => resolve());
      ws.terminate();
    });
  }
}

class NetworkE2eWorld {
  private readonly dir: string;
  private readonly gatewayDbPath: string;
  private readonly hostDbPath: string;
  private readonly clientDbPath: string;
  private readonly identity: TestIdentityProvider;
  private readonly clientAuthenticator: ClientAuthenticator;
  private readonly accessToken: string;
  private readonly agentKey: HostKey;
  private readonly machineKey: HostKey;

  private clientGw!: LiveGatewayServerHandle;
  private hostGw!: LiveGatewayServerHandle;
  private readonly nbClient = new RealNorthboundClient();
  private southConn: SouthConnection | null = null;
  private machineWs: WebSocket | null = null;
  private readonly southRpcInbox: Extract<SouthboundControlGatewayToHostFrame, { type: "SOUTH_RPC_REQ" }>[] = [];
  private readonly southRpcWaiters: Array<
    (frame: Extract<SouthboundControlGatewayToHostFrame, { type: "SOUTH_RPC_REQ" }>) => void
  > = [];

  private readonly clientDb: DatabaseSync;
  private readonly outboxStore: OutboxStore;
  private hostDb!: DatabaseSync;
  private hostKernel!: AgentHostRuntime;
  private readonly inspectGatewayDb: DatabaseSync;

  private clientKnownLog = 1;
  private hostLog = 1;
  private hostOnline = false;
  private brainEpoch = 0;
  private restarts = 0;
  private readonly outboxPhase = new Map<string, "none" | "queued" | "sent" | "accepted" | "withdrawn" | "done">(
    COMMAND_IDS.map((c) => [c, "none"]),
  );
  private readonly outboxAttempted = new Map<string, boolean>(COMMAND_IDS.map((c) => [c, false]));
  private readonly inFlight: PendingSouthRpc[] = [];
  private readonly runsCount = new Map<string, number>(COMMAND_IDS.map((c) => [c, 0]));
  private readonly execBoundOk = new Set<string>();
  private readonly unboundClosed = new Set<string>();

  private constructor(
    dir: string,
    fixtures: Awaited<ReturnType<typeof getSharedFixtures>>,
  ) {
    this.dir = dir;
    this.gatewayDbPath = path.join(dir, "gateway.sqlite");
    this.hostDbPath = path.join(dir, "host.sqlite");
    this.clientDbPath = path.join(dir, "client.sqlite");
    this.identity = fixtures.identity;
    this.clientAuthenticator = fixtures.clientAuthenticator;
    this.accessToken = fixtures.accessToken;
    this.agentKey = fixtures.agentKey;
    this.machineKey = fixtures.machineKey;

    this.clientDb = new DatabaseSync(this.clientDbPath);
    this.clientDb.exec("PRAGMA journal_mode = WAL;");
    this.clientDb.exec(CLIENT_REPLICA_SCHEMA_SQL);
    this.outboxStore = new OutboxStore({
      db: this.clientDb,
      accountId: ACCOUNT,
      clock: {
        bootId: "boot-1",
        monotonicMs: () => NOW_MS,
        wallMs: () => NOW_MS,
        serverMs: () => NOW_MS,
        maxUncertaintyMs: 1_000,
      },
    });
    this.inspectGatewayDb = new DatabaseSync(this.gatewayDbPath);
  }

  static async boot(): Promise<NetworkE2eWorld> {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-e2e-net-"));
    const fixtures = await getSharedFixtures();
    const world = new NetworkE2eWorld(dir, fixtures);
    try {
      await world.startGateways();
      world.seedIdentitiesAndHost();
      await world.connectMachineWs();
      await world.machineBind();
      return world;
    } catch (err) {
      await world.close().catch(() => {});
      throw err;
    }
  }

  private async startGateways(): Promise<void> {
    this.clientGw = await startLiveGatewayServer({
      clientAuthenticator: this.clientAuthenticator,
      dbPath: this.gatewayDbPath,
      gatewayId: "gw-client",
      disableAutoDispatchForTest: true,
    });
    this.hostGw = await startLiveGatewayServer({
      clientAuthenticator: this.clientAuthenticator,
      dbPath: this.gatewayDbPath,
      gatewayId: "gw-host",
      disableAutoDispatchForTest: true,
    });
    await this.nbClient.connect(this.clientGw.httpBaseUrl, this.clientGw.wsBaseUrl, this.accessToken);
  }

  private async connectMachineWs(): Promise<void> {
    await this.closeMachineWs();
    const ws = new WebSocket(
      `${this.hostGw.wsBaseUrl}/southbound/machine?machineId=${encodeURIComponent(MACHINE)}`,
    );
    const challengeNonce = await new Promise<string>((resolve, reject) => {
      ws.once("error", reject);
      ws.on("message", (raw) => {
        const msg = JSON.parse(String(raw)) as { type?: string; nonce?: string };
        if (msg.type === "SOUTH_CHALLENGE" && msg.nonce) resolve(msg.nonce);
      });
    });
    ws.on("error", () => {});
    const proof = await signWithHostKey(this.machineKey, AGENT_JWS_TYPE.southProof, "kid", {
      aud: gatewayAudience(this.hostGw.httpBaseUrl),
      pool: "machine",
      nonce: challengeNonce,
      workerBootId: `mboot_${this.restarts}`,
      agentId: MACHINE,
    });
    const welcomed = new Promise<void>((resolve, reject) => {
      ws.once("close", (code, reason) => reject(new Error(`machine ws closed ${code}: ${String(reason)}`)));
      ws.on("message", (raw) => {
        const msg = JSON.parse(String(raw)) as { type?: string };
        if (msg.type === "MACHINE_WELCOME") resolve();
      });
    });
    ws.send(
      JSON.stringify({
        type: "MACHINE_HELLO",
        proof,
        protocolVersion: CONTROL_PROTOCOL_VERSION,
        streamProtocol: ENDPOINT_STREAM_PROTOCOL,
      }),
    );
    await welcomed;
    this.machineWs = ws;
  }

  private async closeMachineWs(): Promise<void> {
    const ws = this.machineWs;
    this.machineWs = null;
    if (!ws || ws.readyState === WebSocket.CLOSED) return;
    await new Promise<void>((resolve) => {
      ws.once("close", () => resolve());
      ws.terminate();
    });
  }

  private seedIdentitiesAndHost(): void {
    this.clientGw.kernel.registry.activateCredential({
      target: { kind: "new", agentId: AGENT, hostMode: "local_hosted" },
      accountId: ACCOUNT,
      credentialId: this.agentKey.credentialId,
      publicKeyJwk: this.agentKey.publicJwk,
      displayName: AGENT,
      nowMs: NOW_MS,
    });
    this.clientGw.kernel.registry.activateCredential({
      target: { kind: "new", agentId: MACHINE, hostMode: "machine" },
      accountId: ACCOUNT,
      credentialId: this.machineKey.credentialId,
      publicKeyJwk: this.machineKey.publicJwk,
      displayName: MACHINE,
      nowMs: NOW_MS,
    });
    this.openHostRuntime();
    for (const c of COMMAND_IDS) {
      this.hostKernel.createConversation({
        principalId: ACCOUNT,
        commandId: `setup-${c}`,
        conversationId: COMMANDS[c]!.conversationId,
        title: c,
        nowMs: NOW_MS,
      });
    }
  }

  private openHostRuntime(): void {
    try {
      this.hostDb?.close();
    } catch {
      // ignore
    }
    this.hostDb = new DatabaseSync(this.hostDbPath);
    this.hostDb.exec("PRAGMA journal_mode = WAL;");
    this.hostKernel = new AgentHostRuntime({
      agentId: AGENT,
      accountId: ACCOUNT,
      db: this.hostDb,
      eventLogId: `log-${this.hostLog}`,
      provider: {
        startTurn: (run) => {
          const cmd = COMMAND_IDS.find((id) => COMMANDS[id]!.kind === "turn.submit" && COMMANDS[id]!.runId === run.runId);
          assert.ok(cmd, `unexpected runId ${run.runId}`);
          assert.equal(this.readMachineBound(), true, "未绑定执行机器时绝不允许执行");
          this.runsCount.set(cmd, (this.runsCount.get(cmd) ?? 0) + 1);
          this.execBoundOk.add(cmd);
        },
        interruptTurn: () => {},
        applyDecision: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
  }

  private readMachineBound(): boolean {
    return this.clientGw.kernel.machineBindings.forAgent(AGENT) !== null;
  }

  private waitNextSouthRpcReq(): Promise<Extract<SouthboundControlGatewayToHostFrame, { type: "SOUTH_RPC_REQ" }>> {
    const queued = this.southRpcInbox.shift();
    if (queued) return Promise.resolve(queued);
    return new Promise((resolve) => this.southRpcWaiters.push(resolve));
  }

  private async connectSouthControlWs(): Promise<void> {
    await this.closeSouthControlWs();
    this.southRpcInbox.length = 0;
    this.southRpcWaiters.length = 0;
    const conn = await openSouthConnection(this.hostGw, "control", AGENT);
    const proof = await conn.sign(this.agentKey, {
      agentId: AGENT,
      workerBootId: `wboot_e${this.brainEpoch}_r${this.restarts}`,
    });
    const welcomePromise = new Promise<void>((resolve, reject) => {
      const onMsg = (raw: WebSocket.RawData) => {
        const decoded = decodeSouthboundControlGatewayToHostFrame(String(raw));
        if (!decoded.ok) return;
        const frame = decoded.value;
        if (frame.type === "SOUTH_WELCOME") {
          resolve();
        } else if (frame.type === "SOUTH_RPC_REQ") {
          const waiter = this.southRpcWaiters.shift();
          if (waiter) waiter(frame);
          else this.southRpcInbox.push(frame);
        }
      };
      conn.ws.on("message", onMsg);
      conn.ws.once("error", reject);
    });
    const hello: SouthboundControlHostToGatewayFrame = {
      type: "SOUTH_HELLO",
      protocolVersion: 3,
      proof,
      eventLogId: `log-${this.hostLog}`,
      headPts: 0,
      hasPendingApprovals: false,
      workerConnSeq: this.brainEpoch + this.restarts + 1,
    };
    conn.send(hello);
    await welcomePromise;
    this.southConn = conn;
  }

  private async closeSouthControlWs(): Promise<void> {
    const conn = this.southConn;
    this.southConn = null;
    if (!conn) return;
    if (conn.ws.readyState !== WebSocket.CLOSED) {
      conn.ws.close();
      await conn.closed;
    }
    const deadline = Date.now() + 2_000;
    while (this.hostGw.getActiveSouthControlHandleForTest(AGENT) !== null && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 5));
    }
  }

  // ------------------------------------------------------------------ 15 个模型动作

  clientQueue(c: string): void {
    this.outboxStore.enqueue({
      agentId: AGENT,
      clientCommandId: c,
      command: COMMANDS[c]!,
      originEventLogId: `log-${this.clientKnownLog}`,
    });
    this.outboxPhase.set(c, "queued");
    this.outboxAttempted.set(c, false);
  }

  clientWithdrawLocal(c: string): void {
    const entry = this.outboxStore.find(c);
    assert.ok(entry, `outbox missing ${c}`);
    assert.equal(entry.attempted, false, `attempted entry ${c} cannot be withdrawn locally`);
    this.outboxStore.remove(entry.seq);
    this.outboxPhase.set(c, "withdrawn");
  }

  async clientSendSubmit(c: string, answered: boolean): Promise<void> {
    const entry = this.outboxStore.find(c);
    assert.ok(entry, `outbox missing ${c}`);
    this.outboxStore.markAttempted(entry.seq);
    this.outboxAttempted.set(c, true);
    await this.nbClient.rpc("command.submit", {
      agentId: AGENT,
      clientCommandId: c,
      submittedEventLogId: `log-${this.clientKnownLog}`,
      clientElapsedMs: 0,
      command: COMMANDS[c]!,
    });
    this.outboxPhase.set(c, answered ? "accepted" : "sent");
  }

  clientSyncLog(): void {
    this.clientKnownLog = this.hostLog;
  }

  async clientWithdrawGateway(c: string): Promise<void> {
    const res = await this.nbClient.rpc<{ readonly cancelled: boolean }>("mailbox.cancel", {
      agentId: AGENT,
      clientCommandId: c,
    });
    assert.equal(res.cancelled, true, `expected mailbox.cancel(${c}) to succeed`);
  }

  async clientLearnDone(c: string): Promise<void> {
    const outcome = await this.nbClient.rpc<{ readonly status: string }>("mailbox.getOutcome", {
      agentId: AGENT,
      clientCommandId: c,
      expectedPayloadSha256: computeCommandPayloadSha256(COMMANDS[c]!),
    });
    assert.ok(
      ["committed", "cancelled", "expired", "expired_in_flight", "indeterminate", "rejected_in_timeline"].includes(
        outcome.status,
      ),
      `expected terminal outcome for ${c}, got ${outcome.status}`,
    );
    const entry = this.outboxStore.find(c);
    if (entry) this.outboxStore.remove(entry.seq);
    this.outboxPhase.set(c, "done");
  }

  async orchestratorWake(): Promise<void> {
    this.brainEpoch += 1;
    this.hostOnline = true;
    await this.connectSouthControlWs();
  }

  async orchestratorSleep(): Promise<void> {
    this.hostOnline = false;
    this.inFlight.length = 0;
    await this.closeSouthControlWs();
  }

  async gatewayRestart(): Promise<void> {
    this.restarts += 1;
    this.inFlight.length = 0;
    await this.closeSouthControlWs();
    await this.closeMachineWs();
    await this.nbClient.close();
    await this.hostGw.close();
    await this.clientGw.close();
    await this.startGateways();
    await this.connectMachineWs();
    if (this.hostOnline) {
      await this.connectSouthControlWs();
    }
  }

  hostDrRestore(): void {
    assert.equal(this.hostOnline, false);
    this.hostLog += 1;
    this.hostKernel.rotateEventLogId(`log-${this.hostLog}`);
    this.openHostRuntime();
  }

  async machineBind(): Promise<void> {
    const res = await fetch(`${this.clientGw.httpBaseUrl}/v1/agents/${encodeURIComponent(AGENT)}/machine`, {
      method: "PUT",
      headers: {
        Authorization: `Bearer ${this.accessToken}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        machineId: MACHINE,
        workspaceDir: "/tmp/starlink-e2e-workspace",
      }),
    });
    assert.equal(res.status, 200, `PUT machine failed: ${res.status} ${await res.text()}`);
  }

  async machineUnbind(): Promise<void> {
    const res = await fetch(`${this.clientGw.httpBaseUrl}/v1/agents/${encodeURIComponent(AGENT)}/machine`, {
      method: "DELETE",
      headers: {
        Authorization: `Bearer ${this.accessToken}`,
      },
    });
    assert.equal(res.status, 200, `DELETE machine failed: ${res.status} ${await res.text()}`);
  }

  async gatewayDispatch(c: string): Promise<void> {
    const handle = this.hostGw.getActiveSouthControlHandleForTest(AGENT);
    assert.ok(handle, "host control ws must be connected");
    const { claim, entries } = this.hostGw.kernel.claimMailboxBatch(handle, 30_000, c);
    assert.equal(entries.length, 1, `expected to claim ${c}, got ${entries.length}`);
    const entry = entries[0]!;
    const stamped = this.hostGw.kernel.beginClaimedMailboxEntryDispatch(handle, {
      claimId: claim.claimId,
      authorityEpoch: claim.authorityEpoch,
      mailboxSeq: entry.mailboxSeq,
    });
    const reqPromise = this.waitNextSouthRpcReq();
    const rpcCall = this.hostGw
      .callSouthControlRpcForTest<MailboxConsumeOutcome>(AGENT, ACCOUNT, "host.consumeMailboxCommand", {
        clientCommandId: entry.clientCommandId,
        submittedEventLogId: entry.submittedEventLogId,
        dispatchedEventLogId: stamped.dispatchedEventLogId,
        expectedHostEventLogId: stamped.liveHostEventLogId,
        targetEventLogId: stamped.targetEventLogId,
        commandCreatedAtMs: entry.createdAtMs,
        ttlExpiredAtGateway: false,
        claimNowMs: NOW_MS,
        monotonicElapsedSinceClaimMs: 0,
        command: entry.command,
      })
      .then(({ result }) => {
        // 如果因 DR 降级进入 needs_user_confirmation，则网关按 indeterminate 封口，不标 committed。
        const outcome: MailboxConsumeOutcome =
          result.outcome === "committed" && result.status === "needs_user_confirmation"
            ? { outcome: "history_indeterminate" }
            : result;
        this.hostGw.kernel.settleMailboxByClaim({
          agentId: AGENT,
          mailboxSeq: entry.mailboxSeq,
          expectedClaim: {
            claimId: claim.claimId,
            connectionGeneration: claim.connectionGeneration,
            authorityEpoch: claim.authorityEpoch,
          },
          transition: { kind: "outcome", outcome },
          strictClaimMatch: true,
          nowMs: NOW_MS,
        });
      })
      .catch(() => {
        // 网关重启或宿主机断线时在途 RPC 被中止，属预期行为。
      });

    const wireReq = await reqPromise;
    const submittedLog = Number(String(entry.submittedEventLogId ?? "log-1").replace(/^log-/, ""));
    const activeConn = this.southConn!;
    this.inFlight.push({
      cmd: c,
      epoch: this.brainEpoch,
      logId: submittedLog,
      claim,
      mailboxSeq: entry.mailboxSeq,
      rpcId: wireReq.rpcId,
      params: wireReq.params,
      settlePromise: rpcCall,
      replyOverWs: (frame) => activeConn.send(frame),
    });
  }

  async hostConsume(m: { readonly cmd: string; readonly epoch: bigint; readonly logId: bigint }): Promise<void> {
    const idx = this.inFlight.findIndex(
      (item) => item.cmd === m.cmd && item.epoch === Number(m.epoch) && item.logId === Number(m.logId),
    );
    assert.ok(idx >= 0, `inFlight missing cmd=${m.cmd} epoch=${Number(m.epoch)} logId=${Number(m.logId)}`);
    const req = this.inFlight.splice(idx, 1)[0]!;

    if (req.epoch < this.brainEpoch) {
      return;
    }

    const existingReceipt = this.readReceiptOf(req.cmd);
    let outcome: MailboxConsumeOutcome;
    if (existingReceipt !== "none") {
      outcome =
        existingReceipt === "committed" ? { outcome: "committed" } : { outcome: "history_indeterminate" };
    } else if (req.logId !== this.hostLog) {
      // 真实调用 AgentHostRuntime：submittedEventLogId != hostLog 会进入 needs_user_confirmation（零执行）
      outcome = this.hostKernel.consumeMailboxCommand({
        clientCommandId: req.cmd,
        submittedEventLogId: `log-${req.logId}`,
        dispatchedEventLogId: `log-${this.hostLog}`,
        expectedHostEventLogId: `log-${this.hostLog}`,
        commandCreatedAtMs: NOW_MS,
        ttlExpiredAtGateway: false,
        claimNowMs: NOW_MS,
        command: COMMANDS[req.cmd]!,
      });
      assert.equal(outcome.outcome, "committed");
      assert.equal(outcome.status, "needs_user_confirmation");
      // 真实推进宿主机执行 worker：验证 DR 降级挂起的任务绝不会触发 provider.startTurn
      this.hostKernel.stepEffectWorker(undefined, NOW_MS, { startTurns: true });
    } else if (!this.readMachineBound()) {
      // 真实 HTTP 核对机器绑定已解绑：宿主机经 reconcile 封口（绝不执行），记录 failed_unbound。
      const closed = this.hostKernel.reconcileOrCloseCommandEligibility({
        principalId: ACCOUNT,
        commandId: req.cmd,
        submittedEventLogId: `log-${req.logId}`,
        dispatchedEventLogId: `log-${this.hostLog}`,
        commandCreatedAtMs: NOW_MS,
        payloadSha256: computeCommandPayloadSha256(COMMANDS[req.cmd]!),
        nowMs: NOW_MS,
      });
      assert.notEqual(closed.status, "committed");
      this.unboundClosed.add(req.cmd);
      outcome = { outcome: "expired_in_flight" };
    } else {
      outcome = this.hostKernel.consumeMailboxCommand({
        clientCommandId: req.cmd,
        submittedEventLogId: `log-${req.logId}`,
        dispatchedEventLogId: `log-${this.hostLog}`,
        expectedHostEventLogId: `log-${this.hostLog}`,
        commandCreatedAtMs: NOW_MS,
        ttlExpiredAtGateway: false,
        claimNowMs: NOW_MS,
        command: COMMANDS[req.cmd]!,
      });
      assert.equal(outcome.outcome, "committed");
      // 真实推进宿主机执行 worker，触发 provider.startTurn
      this.hostKernel.stepEffectWorker(undefined, NOW_MS, { startTurns: true });
    }

    req.replyOverWs({
      type: "SOUTH_RPC_RES",
      rpcId: req.rpcId,
      ok: true,
      hostEventLogId: `log-${this.hostLog}`,
      result: outcome,
    });
    await req.settlePromise;
  }

  async hostReconcileStale(c: string): Promise<void> {
    const handle = this.hostGw.getActiveSouthControlHandleForTest(AGENT);
    assert.ok(handle, "host control ws must be connected");
    const { claim, entries } = this.hostGw.kernel.claimMailboxBatch(handle, 30_000, c);
    assert.equal(entries.length, 1, `expected to reclaim stale ${c}`);
    const entry = entries[0]!;
    const reqPromise = this.waitNextSouthRpcReq();
    const activeConn = this.southConn!;
    const rpcCall = this.hostGw.callSouthControlRpcForTest<{ readonly status: CommandReceiptStatus }>(
      AGENT,
      ACCOUNT,
      "host.reconcileOrCloseEligibility",
      {
        principalId: ACCOUNT,
        commandId: entry.clientCommandId,
        submittedEventLogId: entry.submittedEventLogId,
        dispatchedEventLogId: entry.dispatchedEventLogId,
        commandCreatedAtMs: entry.createdAtMs,
        payloadSha256: entry.payloadSha256,
        nowMs: NOW_MS,
      },
    );

    const wireReq = await reqPromise;
    const recResult = this.hostKernel.reconcileOrCloseCommandEligibility({
      principalId: ACCOUNT,
      commandId: entry.clientCommandId,
      submittedEventLogId: entry.submittedEventLogId,
      dispatchedEventLogId: entry.dispatchedEventLogId,
      commandCreatedAtMs: entry.createdAtMs,
      payloadSha256: entry.payloadSha256,
      nowMs: NOW_MS,
    });
    activeConn.send({
      type: "SOUTH_RPC_RES",
      rpcId: wireReq.rpcId,
      ok: true,
      hostEventLogId: `log-${this.hostLog}`,
      result: recResult,
    });
    const { result } = await rpcCall;
    const existing = this.readReceiptOf(c);
    const outcome: MailboxConsumeOutcome =
      existing === "committed" && result.status === "committed"
        ? { outcome: "committed" }
        : { outcome: "history_indeterminate" };
    this.hostGw.kernel.settleMailboxByClaim({
      agentId: AGENT,
      mailboxSeq: entry.mailboxSeq,
      expectedClaim: {
        claimId: claim.claimId,
        connectionGeneration: claim.connectionGeneration,
        authorityEpoch: claim.authorityEpoch,
      },
      transition: { kind: "outcome", outcome },
      strictClaimMatch: true,
      nowMs: NOW_MS,
    });
  }

  private readReceiptOf(c: string): string {
    if (this.unboundClosed.has(c)) return "failed_unbound";
    const row = this.hostDb
      .prepare("SELECT receipt_status FROM command_receipts WHERE principal_id = ? AND command_id = ?")
      .get(ACCOUNT, c) as { receipt_status: string } | undefined;
    if (!row) return "none";
    if (row.receipt_status === "committed") {
      const runRow = this.hostDb
        .prepare("SELECT queue_state FROM runs WHERE run_id = ?")
        .get(COMMANDS[c]!.kind === "turn.submit" ? COMMANDS[c]!.runId : "") as
        | { queue_state: string }
        | undefined;
      if (runRow?.queue_state === "needs_user_confirmation_in_queue") return "indeterminate";
      return "committed";
    }
    return "indeterminate";
  }

  private readMailboxRow(c: string): { readonly status: string; readonly submittedLog: number } {
    const row = this.inspectGatewayDb
      .prepare(
        "SELECT status, submitted_event_log_id FROM mailbox_commands WHERE agent_id = ? AND client_command_id = ?",
      )
      .get(AGENT, c) as { status: string; submitted_event_log_id: string | null } | undefined;
    if (!row) return { status: "absent", submittedLog: 0 };
    const submittedLog = row.submitted_event_log_id
      ? Number(row.submitted_event_log_id.replace(/^log-/, ""))
      : 0;
    const mapped =
      row.status === "claimed" || row.status === "dispatched_unconfirmed"
        ? "dispatched"
        : row.status === "indeterminate" ||
            row.status === "expired" ||
            row.status === "expired_in_flight" ||
            row.status === "rejected_in_timeline"
          ? "closed"
          : row.status;
    return { status: mapped, submittedLog };
  }

  view() {
    return {
      outbox: Object.fromEntries(
        COMMAND_IDS.map((c) => {
          const dbRow = this.outboxStore.find(c);
          const attempted = dbRow ? dbRow.attempted : this.outboxAttempted.get(c)!;
          return [c, { status: this.outboxPhase.get(c)!, attempted }];
        }),
      ),
      clientKnownLog: this.clientKnownLog,
      mailbox: Object.fromEntries(COMMAND_IDS.map((c) => [c, this.readMailboxRow(c)])),
      inFlight: sortInFlight(
        this.inFlight.map((m) => ({ cmd: m.cmd, epoch: m.epoch, logId: m.logId })),
      ),
      restarts: this.restarts,
      hostOnline: this.hostOnline,
      brainEpoch: this.brainEpoch,
      hostLog: this.hostLog,
      receipts: Object.fromEntries(COMMAND_IDS.map((c) => [c, this.readReceiptOf(c)])),
      machineBound: this.readMachineBound(),
      runs: Object.fromEntries(COMMAND_IDS.map((c) => [c, this.runsCount.get(c)!])),
      execBoundOk: [...this.execBoundOk].sort(),
    };
  }

  async close(): Promise<void> {
    await this.closeSouthControlWs().catch(() => {});
    await this.closeMachineWs().catch(() => {});
    await this.nbClient.close().catch(() => {});
    await this.hostGw?.close().catch(() => {});
    await this.clientGw?.close().catch(() => {});
    try {
      this.inspectGatewayDb.close();
    } catch {}
    try {
      this.hostDb?.close();
    } catch {}
    try {
      this.clientDb.close();
    } catch {}
    fs.rmSync(this.dir, { recursive: true, force: true });
  }
}

test("跨层端到端模型在真实 HTTP/WSS + 磁盘 SQLite WAL 网络栈上逐步精化重放", async (t) => {
  await replayModel<NetworkE2eWorld, SpecState>(t, {
    spec: "e2e_composition.qnt",
    nTraces: NETWORK_TRACES,
    maxSteps: 40,
    boot: () => NetworkE2eWorld.boot(),
    viewOfSpec,
    actions: {
      ClientQueue: { picks: ["c"], run: (w, { c }) => w.clientQueue(c) },
      ClientWithdrawLocal: { picks: ["c"], run: (w, { c }) => w.clientWithdrawLocal(c) },
      ClientSendSubmit: {
        picks: ["c", "answered"],
        run: (w, { c, answered }) => w.clientSendSubmit(c, answered),
      },
      ClientSyncLog: { picks: [], run: (w) => w.clientSyncLog() },
      ClientWithdrawGateway: { picks: ["c"], run: (w, { c }) => w.clientWithdrawGateway(c) },
      ClientLearnDone: { picks: ["c"], run: (w, { c }) => w.clientLearnDone(c) },
      OrchestratorWake: { picks: [], run: (w) => w.orchestratorWake() },
      OrchestratorSleep: { picks: [], run: (w) => w.orchestratorSleep() },
      GatewayRestart: { picks: [], run: (w) => w.gatewayRestart() },
      HostDrRestore: { picks: [], run: (w) => w.hostDrRestore() },
      MachineBind: { picks: [], run: (w) => w.machineBind() },
      MachineUnbind: { picks: [], run: (w) => w.machineUnbind() },
      GatewayDispatch: { picks: ["c"], run: (w, { c }) => w.gatewayDispatch(c) },
      HostConsume: { picks: ["m"], run: (w, { m }) => w.hostConsume(m) },
      HostReconcileStale: { picks: ["c"], run: (w, { c }) => w.hostReconcileStale(c) },
    },
  });
});
