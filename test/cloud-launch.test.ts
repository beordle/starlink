/**
 * 规范 §6.6 第 4 点：云端实例的一次性启动授权与认领租约（T150、T152–T154、T158）。
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { after, before, test } from "node:test";

import { startLiveGatewayServer, type LiveGatewayServerHandle } from "@starlink/agent-gateway";
import { asMonotonicMs, asWallClockMs, livePlatform } from "@starlink/platform";
import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import { StatelessAgentGateway } from "@starlink/agent-gateway/kernel";
import { makeJwtOrchestratorAuthenticator } from "@starlink/agent-gateway/orchestratorAuth";
import {
  AuthorityLease,
  NO_KEYS,
  generateHostKey,
  prepareHostDatabase,
  readHostIdentity,
  redeemLaunchGrant,
  runCloudHost,
  type CloudHostHandle,
  type HostKeyStore,
} from "@starlink/agent-host-runtime";
import { createAmgMobileWebSdk } from "@starlink/gateway-client-runtime";
import {
  AUTHORITY_LEASE_MS,
  CREDENTIAL_PROPAGATION_MS,
  type LaunchCreated,
  type LaunchRequest,
} from "@starlink/gateway-contracts";
import {
  createTestIdentityProvider,
  makeMemoryHostKeyStore,
  registerTestAgent,
  waitForCondition,
  type TestIdentityProvider,
} from "@starlink/gateway-testkit";

const ACCOUNT = "acc-1";
const WAIT_MS = CREDENTIAL_PROPAGATION_MS + AUTHORITY_LEASE_MS;
const tmpDir = () => fs.mkdtempSync(path.join(os.tmpdir(), "cloud-launch-"));

let users: TestIdentityProvider;
let orchestrator: TestIdentityProvider;
let gw: LiveGatewayServerHandle;

const startGateway = (opts: Partial<Parameters<typeof startLiveGatewayServer>[0]> = {}) =>
  startLiveGatewayServer({
    clientAuthenticator: makeJwtClientAuthenticator(users),
    orchestratorAuthenticator: makeJwtOrchestratorAuthenticator({
      ...orchestrator,
      clientAuth: users,
    }),
    ...opts,
  });

before(async () => {
  users = await createTestIdentityProvider();
  orchestrator = await createTestIdentityProvider({
    issuer: "https://orchestrator.test",
    audience: "agent-gateway-launch",
  });
  gw = await startGateway();
});
after(() => gw.close());

const post = async (route: string, body: object, opts: { token?: string; gateway?: LiveGatewayServerHandle } = {}) => {
  const res = await fetch(`${(opts.gateway ?? gw).httpBaseUrl}${route}`, {
    method: "POST",
    headers: { Authorization: `Bearer ${opts.token ?? (await orchestrator.issue("cloud"))}` },
    body: JSON.stringify(body),
  });
  return { status: res.status, body: (await res.json()) as Record<string, any> };
};
let seq = 0;
const createAgent = async (gateway = gw): Promise<string> => {
  const res = await post(
    "/v1/agents",
    { requestId: `req-${++seq}`, accountId: ACCOUNT, displayName: "云端" },
    { gateway },
  );
  assert.equal(res.status, 200);
  return res.body["agentId"];
};
const launch = async (
  agentId: string,
  request: Partial<LaunchRequest> = {},
  gateway = gw,
): Promise<LaunchCreated> => {
  const res = await post(
    `/v1/agents/${agentId}/launches`,
    { launchId: `l-${++seq}`, previousInstance: "terminated", dataOrigin: "same_volume", ...request },
    { gateway },
  );
  assert.equal(res.status, 200, JSON.stringify(res.body));
  return res.body as LaunchCreated;
};

/** 一台云端实例：自己的磁盘和 tmpfs，以及一个由编排方写入的授权位置。 */
const boot = (
  opts: {
    gateway?: LiveGatewayServerHandle;
    dbPath?: string;
    keyStore?: HostKeyStore;
    grant?: string;
    authorityLeaseMs?: number;
  } = {},
) => {
  const slot = { grant: opts.grant ?? null };
  const notices: string[] = [];
  const started: string[] = [];
  const dbPath = opts.dbPath ?? path.join(tmpDir(), "host.sqlite");
  const keyStore = opts.keyStore ?? makeMemoryHostKeyStore();
  const host: CloudHostHandle = runCloudHost({
    gatewayUrl: (opts.gateway ?? gw).httpBaseUrl,
    dbPath,
    keyStore,
    readLaunchGrant: async () => slot.grant,
    workspaceDir: os.tmpdir(),
    reconnectDelayMs: 20,
    retryIntervalMs: 20,
    authorityLeaseMs: opts.authorityLeaseMs,
    onNotice: ({ code }) => notices.push(code),
    customProvider: {
      startTurn: (turn) => void started.push(turn.runId),
      interruptTurn: () => {},
      abortStartingTurn: () => ({ outcome: "terminated" }),
      applyDecision: () => {},
      inspectTurnAfterCrash: () => ({ status: "unknown" }),
    },
  });
  return {
    ...host,
    slot,
    notices,
    started,
    dbPath,
    keyStore,
    online: () => waitForCondition("cloud host online", () => host.current(), Boolean),
    notified: (code: string) => waitForCondition(code, () => notices, (n) => n.includes(code)),
  };
};

test("首次启动上线；宿主机进程重启沿用密钥；身份与数据卷不符时拒绝", async () => {
  const agentId = await createAgent();
  const { launchGrant } = await launch(agentId);
  const first = boot({ grant: launchGrant });
  const daemon = await first.online();
  assert.equal(daemon!.agentId, agentId);
  assert.equal(daemon!.canClaimEffects(), true);
  await first.close();
  const credential = gw.kernel.registry.find(agentId)!.activeCredentialId;
  const again = boot({ grant: launchGrant, dbPath: first.dbPath, keyStore: first.keyStore });
  await again.online();
  assert.equal(gw.kernel.registry.find(agentId)!.activeCredentialId, credential);
  await again.close();

  const other = await launch(await createAgent());
  const mismatched = boot({ grant: other.launchGrant, dbPath: first.dbPath });
  await mismatched.notified("LAUNCH_DATA_MISMATCH");
  await mismatched.close();
});

test("T152：同一磁盘快照的两个实例，只有持最新授权且先兑换的能接入", async () => {
  const agentId = await createAgent();
  const old = boot({ grant: (await launch(agentId)).launchGrant });
  await old.online();
  await old.close();
  const clones = [0, 1, 2].map(() => {
    const dbPath = path.join(tmpDir(), "host.sqlite");
    fs.copyFileSync(old.dbPath, dbPath);
    return dbPath;
  });
  const { launchGrant } = await launch(agentId);
  const stale = boot({ dbPath: clones[0]!, grant: old.slot.grant! });
  await stale.notified("LAUNCH_GRANT_INVALID");
  const winner = boot({ dbPath: clones[1]!, grant: launchGrant });
  await winner.online();
  const loser = boot({ dbPath: clones[2]!, grant: launchGrant });
  await loser.notified("LAUNCH_GRANT_INVALID");
  for (const host of [stale, loser]) {
    assert.equal(host.current(), null);
    assert.deepEqual(host.started, []);
    assert.equal(host.keyStore.load().active, null);
  }
  assert.ok(winner.current());
  await Promise.all([stale, winner, loser].map((h) => h.close()));
});

test("新的启动授权立即让旧实例下线；旧实例拿到新授权后重新接入", async () => {
  const agentId = await createAgent();
  const host = boot({ grant: (await launch(agentId)).launchGrant });
  const before = await host.online();
  const { launchGrant } = await launch(agentId);
  await host.notified("CREDENTIAL_SUPERSEDED");
  assert.equal(before!.canClaimEffects(), false);
  host.slot.grant = launchGrant;
  const next = await waitForCondition("relaunched", () => host.current(), (d) => !!d && d !== before);
  assert.equal(next!.agentId, agentId);
  await host.close();
});

test("T153：做过快照准备的宿主机没有密钥和租约，凭新授权才能继续", async () => {
  const agentId = await createAgent();
  const host = boot({ grant: (await launch(agentId)).launchGrant });
  const before = await host.online();
  await host.prepareForSnapshot();
  assert.equal(before!.canClaimEffects(), false);
  assert.deepEqual(host.keyStore.load(), NO_KEYS);
  // 旧授权不能让它自己恢复。
  await new Promise((r) => setTimeout(r, 100));
  assert.equal(host.current(), null);
  host.slot.grant = (await launch(agentId)).launchGrant;
  assert.equal((await host.online())!.canClaimEffects(), true);
  await host.close();
});

test("T154：旧实例失联但仍在运行时，新实例等到它必然停手之后才能接入", async () => {
  const dbPath = path.join(tmpDir(), "gateway.sqlite");
  const leaseTimings = { propagationMs: 200, leaseMs: 400 };
  const opts = { dbPath, leaseTimings, southHeartbeatIntervalMs: 40, credentialRecheckMs: 50 };
  const podA = await startGateway(opts);
  const podB = await startGateway(opts);
  const agentId = await createAgent(podA);
  const grant = await launch(agentId, {}, podA);
  const old = boot({ gateway: podA, grant: grant.launchGrant, authorityLeaseMs: 400 });
  const daemon = (await old.online())!;
  // 续租有效：超过一个租约时长后仍可认领。
  await new Promise((r) => setTimeout(r, 600));
  assert.equal(daemon.canClaimEffects(), true);

  await podA.close();
  const next = await launch(agentId, { previousInstance: "unknown" }, podB);
  assert.equal(next.redeemableInMs, 600);
  assert.equal(daemon.canClaimEffects(), true, "旧实例此刻确实仍可认领");
  const fresh = boot({ gateway: podB, grant: next.launchGrant, authorityLeaseMs: 400 });
  await fresh.notified("PREVIOUS_LEASE_ACTIVE");
  while (!fresh.current()) {
    await new Promise((r) => setTimeout(r, 5));
  }
  assert.equal(daemon.canClaimEffects(), false, "新实例上线时旧实例已停手");
  await old.close();
  await fresh.close();
  await podB.close();
});

test("租约过期后不再启动任务，续上后继续", async () => {
  for (const heartbeat of [0, 30]) {
    const gateway = await startGateway({ southHeartbeatIntervalMs: heartbeat });
    const agentId = await createAgent(gateway);
    const host = boot({
      gateway,
      grant: (await launch(agentId, {}, gateway)).launchGrant,
      authorityLeaseMs: 150,
    });
    await host.online();
    await new Promise((r) => setTimeout(r, 250));
    const phone = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gateway.httpBaseUrl,
      gatewayWsBaseUrl: gateway.wsBaseUrl,
      accessToken: () => users.issue(ACCOUNT),
      accountId: ACCOUNT,
      deviceId: "phone",
      platform: "ios",
    });
    await phone.connect();
    const nowMs = Date.now();
    await phone.submitMailboxCommand({
      agentId,
      clientCommandId: "c1",
      command: { kind: "conversation.create", conversationId: "cv", title: "t", nowMs },
    });
    await phone.submitMailboxCommand({
      agentId,
      clientCommandId: "c2",
      command: {
        kind: "turn.submit",
        conversationId: "cv",
        runId: "run-1",
        userItemId: "u",
        assistantItemId: "a",
        promptText: "go",
        nowMs,
      },
    });
    await new Promise((r) => setTimeout(r, 150));
    assert.deepEqual(host.started, heartbeat === 0 ? [] : ["run-1"]);
    await phone.close();
    await host.close();
    await gateway.close();
  }
});

test("租约从发出应答时起算，时钟跳变按过期处理", () => {
  const clock = { monotonicMs: 0, wallMs: 1_000 };
  const lease = new AuthorityLease({
    clock: () => ({ monotonicMs: asMonotonicMs(clock.monotonicMs), wallMs: asWallClockMs(clock.wallMs) }),
  });
  const advance = (ms: number) => {
    clock.monotonicMs += ms;
    clock.wallMs += ms;
  };
  assert.equal(lease.isHeld(), false);
  lease.recordPong("p1");
  advance(50_000);
  lease.recordPong("p2");
  lease.renewFromPong("p1");
  assert.equal(lease.isHeld(), true);
  advance(10_000);
  assert.equal(lease.isHeld(), false, "迟到的确认不延长租约");
  lease.renewFromPong("p2");
  lease.renewFromPong("p1");
  lease.renewFromPong("never-sent");
  assert.equal(lease.isHeld(), true);
  clock.wallMs += AUTHORITY_LEASE_MS;
  assert.equal(lease.isHeld(), false, "虚拟机挂起后单调时钟可能不走");
  clock.wallMs -= AUTHORITY_LEASE_MS;
  assert.equal(lease.isHeld(), true);
  lease.abandon();
  assert.equal(lease.isHeld(), false);
});

test("授权的等待、重试与灾备标记", async () => {
  const { registry, cloudAgents } = new StatelessAgentGateway(new DatabaseSync(":memory:"), { now: Date.now });
  cloudAgents.create({ agentId: "ag", accountId: ACCOUNT, displayName: "x", orchestratorId: "o" }, 0);
  const request: LaunchRequest = {
    launchId: "l1",
    previousInstance: "unknown",
    dataOrigin: "restored_backup",
  };
  const key = await generateHostKey(0);
  const redeem = (launchGrant: string, nowMs: number, k = key) =>
    registry.redeemLaunch({
      launchGrant,
      credentialId: k.credentialId,
      publicKeyJwk: k.publicJwk,
      nowMs,
    });
  const first = registry.createLaunch("ag", request, 0);
  const epoch = registry.find("ag")!.authorityEpoch;
  assert.equal(first.redeemableInMs, WAIT_MS);
  // 重试换发授权，原授权作废，等待时间不重新计算。
  const retried = registry.createLaunch("ag", request, 1_000);
  assert.equal(retried.redeemableInMs, WAIT_MS - 1_000);
  assert.equal(registry.find("ag")!.authorityEpoch, epoch);
  assert.throws(() => redeem(first.launchGrant, WAIT_MS), { code: "LAUNCH_GRANT_INVALID" });
  // 上一次启动没有发生：即使新的请求声明 terminated，更早的实例仍可能在运行。
  const next = registry.createLaunch(
    "ag",
    { launchId: "l2", previousInstance: "terminated", dataOrigin: "same_volume" },
    2_000,
  );
  assert.throws(() => redeem(next.launchGrant, WAIT_MS - 1), { code: "PREVIOUS_LEASE_ACTIVE" });
  const redeemed = redeem(next.launchGrant, WAIT_MS);
  assert.equal(redeemed.needsDisasterRecovery, true);
  // T150：应答丢失后以同一公钥重试得到相同结果，换公钥则拒绝。
  assert.deepEqual(redeem(next.launchGrant, WAIT_MS + 3_600_000), redeemed);
  const otherKey = await generateHostKey(0);
  assert.throws(() => redeem(next.launchGrant, WAIT_MS, otherKey), { code: "LAUNCH_GRANT_INVALID" });
  assert.throws(
    () => registry.createLaunch("ag", { ...request, launchId: "l2" }, WAIT_MS),
    { code: "LAUNCH_ALREADY_REDEEMED" },
  );
  const expired = registry.createLaunch(
    "ag",
    { launchId: "l3", previousInstance: "terminated", dataOrigin: "same_volume" },
    0,
  );
  assert.throws(() => redeem(expired.launchGrant, expired.expiresInMs, otherKey), {
    code: "LAUNCH_GRANT_INVALID",
  });
});

test("从备份恢复时轮换 eventLogId，且只引导一次；兑换后崩溃可以继续", async () => {
  const agentId = await createAgent();
  const old = boot({ grant: (await launch(agentId)).launchGrant });
  const logId = (await old.online())!.kernel.syncMeta.eventLogId;
  await old.close();

  const { launchGrant } = await launch(agentId, { dataOrigin: "restored_backup" });
  const memory = makeMemoryHostKeyStore();
  const crashing: HostKeyStore = {
    load: memory.load,
    update: (patch) => {
      if (patch.active) throw new Error("simulated crash");
      memory.update(patch);
    },
  };
  await assert.rejects(
    redeemLaunchGrant({
      gatewayUrl: gw.httpBaseUrl,
      dbPath: old.dbPath,
      keyStore: crashing,
      launchGrant,
      platform: livePlatform,
    }),
    /simulated crash/,
  );
  const restored = boot({ grant: launchGrant, dbPath: old.dbPath, keyStore: memory });
  const restoredLogId = (await restored.online())!.kernel.syncMeta.eventLogId;
  assert.notEqual(restoredLogId, logId);
  await restored.close();
  const restarted = boot({ grant: launchGrant, dbPath: old.dbPath, keyStore: memory });
  assert.equal((await restarted.online())!.kernel.syncMeta.eventLogId, restoredLogId);
  await restarted.close();
});

test("T158：用户令牌不能启动；编排方不能碰本机托管的 Agent，也不能代表用户；解绑后授权作废", async () => {
  const agentId = await createAgent();
  const request = { launchId: "x", previousInstance: "terminated", dataOrigin: "same_volume" };
  const userToken = await users.issue(ACCOUNT);
  const route = `/v1/agents/${agentId}/launches`;
  const state = gw.kernel.registry.find(agentId);
  assert.equal((await post(route, request, { token: userToken })).status, 401);
  assert.equal((await post("/v1/agents", { requestId: "r", accountId: ACCOUNT }, { token: userToken })).status, 401);
  assert.equal((await post(route, { ...request, previousInstance: "maybe" })).status, 400);
  assert.deepEqual(gw.kernel.registry.find(agentId), state);

  registerTestAgent(gw.kernel, { agentId: "ag-local", accountId: ACCOUNT });
  const local = gw.kernel.registry.find("ag-local");
  const denied = await post("/v1/agents/ag-local/launches", request);
  assert.equal(denied.body["code"], "AGENT_HOST_MODE_MISMATCH");
  assert.deepEqual(gw.kernel.registry.find("ag-local"), local);
  assert.equal((await post("/v1/agents/ag-none/launches", request)).status, 404);
  const ticket = await post("/v1/ws-tickets", { deviceId: "d", platform: "ios" });
  assert.equal(ticket.status, 401);

  const { launchGrant } = await launch(agentId);
  assert.equal(gw.securityGate.sanitizedAuditLogs.join("\n").includes(launchGrant), false);
  gw.kernel.revokeAgentCredential(ACCOUNT, agentId);
  const revoked = boot({ grant: launchGrant });
  await revoked.notified("LAUNCH_GRANT_INVALID");
  await revoked.close();
  assert.equal(gw.kernel.registry.find(agentId)!.revoked, true);
  assert.equal((await post(route, request)).body["code"], "CREDENTIAL_REVOKED");

  const withoutOrchestrator = await startGateway({ orchestratorAuthenticator: undefined });
  assert.equal((await post(route, request, { gateway: withoutOrchestrator })).status, 404);
  await withoutOrchestrator.close();
  assert.throws(() => makeJwtOrchestratorAuthenticator({ ...orchestrator, clientAuth: orchestrator }));
});

test("创建云端 Agent 可以重试；同一 requestId 不能换账号", async () => {
  const body = { requestId: "same", accountId: ACCOUNT, displayName: "a" };
  const first = await post("/v1/agents", body);
  assert.deepEqual(await post("/v1/agents", body), first);
  const reused = await post("/v1/agents", { ...body, accountId: "acc-2" });
  assert.equal(reused.body["code"], "REQUEST_ID_REUSED");
});

test("旧版数据库升级后保留凭证与身份", async () => {
  const gatewayDb = new DatabaseSync(":memory:");
  const old = new StatelessAgentGateway(gatewayDb, { now: Date.now });
  const key = registerTestAgent(old, { agentId: "ag", accountId: ACCOUNT });
  const { sql } = gatewayDb
    .prepare("SELECT sql FROM sqlite_master WHERE name = 'agent_credentials'")
    .get() as { sql: string };
  gatewayDb.exec(`
    ALTER TABLE agent_registry RENAME COLUMN connection_generation TO allocated_gen_ceiling;
    ALTER TABLE agent_credentials RENAME TO tmp;
    ${sql.replace(", 'launch'", "")};
    INSERT INTO agent_credentials SELECT * FROM tmp;
    DROP TABLE tmp;
    DROP TABLE agent_launches;
    PRAGMA user_version = 411;
  `);
  const { registry, cloudAgents } = new StatelessAgentGateway(gatewayDb, { now: Date.now });
  assert.equal(registry.requireActiveCredential(key.credentialId).agent.agentId, "ag");
  cloudAgents.create({ agentId: "ag-c", accountId: ACCOUNT, displayName: "c", orchestratorId: "o" }, 0);
  const { launchGrant } = registry.createLaunch(
    "ag-c",
    { launchId: "l", previousInstance: "terminated", dataOrigin: "same_volume" },
    0,
  );
  const next = await generateHostKey(0);
  registry.redeemLaunch({
    launchGrant,
    credentialId: next.credentialId,
    publicKeyJwk: next.publicJwk,
    nowMs: 1,
  });

  const hostDb = new DatabaseSync(":memory:");
  hostDb.exec(`
    CREATE TABLE host_identity (singleton_id INTEGER PRIMARY KEY, agent_id TEXT NOT NULL,
      account_id TEXT NOT NULL, needs_disaster_recovery INTEGER NOT NULL DEFAULT 0);
    INSERT INTO host_identity VALUES (1, 'ag', '${ACCOUNT}', 0);
    PRAGMA user_version = 410;
  `);
  prepareHostDatabase(hostDb);
  assert.equal(readHostIdentity(hostDb)?.hostMode, "local_hosted");
});
