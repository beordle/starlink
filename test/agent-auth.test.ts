/**
 * 规范 §6.6：宿主机登记、南向握手、轮换与解绑（T145–T151、T155–T158）。
 * 全部经由真实 HTTP / WebSocket 与真实签名；跨 Pod 的场景用两个共享数据库的网关重演。
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as http from "node:http";
import type { AddressInfo } from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { after, before, test } from "node:test";
import { decodeJwt } from "jose";
import { WebSocket } from "ws";

import { startLiveGatewayServer, type LiveGatewayServerHandle } from "@starlink/agent-gateway";
import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import {
  AgentHostRuntime,
  enrollHost,
  generateHostKey,
  makeFileHostKeyStore,
  prepareHostDatabase,
  readHostIdentity,
  startAgentHostDaemon,
  writeHostIdentity,
  type EnrollmentPrompt,
  type HostKeyStore,
} from "@starlink/agent-host-runtime";
import { CONTROL_PROTOCOL_VERSION, type MailboxCommand } from "@starlink/gateway-contracts";
import {
  createTestIdentityProvider,
  makeMemoryHostKeyStore,
  openSouthConnection,
  registerTestAgent,
  startEnrolledHost,
  waitForCondition,
  type TestIdentityProvider,
} from "@starlink/gateway-testkit";

const ACCOUNT = "acc-1";
const HELLO = {
  type: "SOUTH_HELLO",
  protocolVersion: CONTROL_PROTOCOL_VERSION,
  eventLogId: "log",
  headPts: 0,
  hasPendingApprovals: false,
};
const provider = {
  startTurn: () => {},
  interruptTurn: () => {},
  abortStartingTurn: () => ({ outcome: "terminated" as const }),
  applyDecision: () => {},
  inspectTurnAfterCrash: () => ({ status: "unknown" as const }),
};
const hostDefaults = { workspaceDir: os.tmpdir(), customProvider: provider, reconnectDelayMs: 20 };
const tmpDir = () => fs.mkdtempSync(path.join(os.tmpdir(), "agent-auth-"));

let identity: TestIdentityProvider;
let gw: LiveGatewayServerHandle;

/** 每个网关都用磁盘数据库，测试另开一条连接查看或破坏控制面。 */
const databases = new WeakMap<LiveGatewayServerHandle, DatabaseSync>();
const startGateway = async (opts: Partial<Parameters<typeof startLiveGatewayServer>[0]> = {}) => {
  const dbPath = opts.dbPath ?? path.join(tmpDir(), "gateway.sqlite");
  const gateway = await startLiveGatewayServer({
    clientAuthenticator: makeJwtClientAuthenticator(identity),
    ...opts,
    dbPath,
  });
  databases.set(gateway, new DatabaseSync(dbPath));
  return gateway;
};
const controlDb = (gateway: LiveGatewayServerHandle) => databases.get(gateway)!;
const onlySocket = (gateway: LiveGatewayServerHandle) => {
  const sockets = [...gateway.debugSouthControlClients()].filter((ws) => ws.readyState === ws.OPEN);
  assert.equal(sockets.length, 1);
  return sockets[0]!;
};

before(async () => {
  identity = await createTestIdentityProvider();
  gw = await startGateway();
});
after(() => gw.close());

const api = async (
  accountId: string,
  method: string,
  route: string,
  opts: { scope?: string; gateway?: LiveGatewayServerHandle } = {},
) => {
  const res = await fetch(`${(opts.gateway ?? gw).httpBaseUrl}${route}`, {
    method,
    headers: { Authorization: `Bearer ${await identity.issue(accountId, opts)}` },
  });
  return { status: res.status, body: (await res.json()) as Record<string, any> };
};
const approve = (accountId: string, userCode: string, scope?: string) =>
  api(accountId, "POST", `/v1/agent-enrollments/by-code/${userCode}/approve`, { scope });

const count = (table: string, gateway = gw): number =>
  Number(
    (controlDb(gateway).prepare(`SELECT COUNT(*) AS n FROM ${table}`).get() as { n: number }).n,
  );
const activeCredential = (agentId: string, gateway = gw) =>
  gateway.kernel.registry.find(agentId)?.activeCredentialId;

/** 在“电脑”上配对；`onPrompt` 扮演拿着手机的人。 */
const enroll = (opts: {
  dbPath: string;
  keyStore: HostKeyStore;
  onPrompt: (prompt: EnrollmentPrompt) => unknown;
  expectAccountId?: string;
  confirmAccount?: (label: string) => Promise<boolean>;
  gatewayUrl?: string;
}) =>
  enrollHost({
    gatewayUrl: gw.httpBaseUrl,
    pollIntervalMs: 20,
    displayName: "Test Mac",
    confirmAccount: async () => true,
    ...opts,
  });
const newMachine = () => ({
  dbPath: path.join(tmpDir(), "host.sqlite"),
  keyStore: makeMemoryHostKeyStore(),
});
const approveAs = (accountId: string) => ({
  onPrompt: ({ userCode }: EnrollmentPrompt) => approve(accountId, userCode),
});

const createCmd = (conversationId: string): MailboxCommand => ({
  kind: "conversation.create",
  conversationId,
  title: "t",
  nowMs: 1,
});

test("T145/T146：未登记的密钥、重放和挪用的签名都进不来，且不留下任何状态", async () => {
  const key = registerTestAgent(gw.kernel, { agentId: "ag-victim", accountId: ACCOUNT });
  const other = registerTestAgent(gw.kernel, { agentId: "ag-other", accountId: "acc-evil" });
  const before = gw.kernel.registry.find("ag-victim");

  const attempt = async (
    makeProof: (c: Awaited<ReturnType<typeof openSouthConnection>>) => Promise<unknown>,
    opts: { routed?: string } = {},
  ) => {
    const c = await openSouthConnection(gw, "control", opts.routed);
    c.send({ ...HELLO, agentId: "ag-victim", accountId: ACCOUNT, proof: await makeProof(c) });
    return c.closed;
  };
  const claims = { agentId: "ag-victim" };

  const unknown = await generateHostKey(0);
  assert.deepEqual(await attempt((c) => c.sign(unknown, claims)), {
    code: 4403,
    reason: "CREDENTIAL_UNKNOWN",
  });
  assert.equal((await attempt(() => identity.issue(ACCOUNT))).code, 4403, "用户令牌不是宿主机凭证");
  const source = await openSouthConnection(gw, "control");
  const captured = await source.sign(key, claims);
  source.ws.close();
  const invalid: Record<string, Parameters<typeof attempt>> = {
    没有签名: [async () => undefined],
    别人的密钥冒充: [(c) => c.sign(other, claims)],
    冒用别人的凭证编号: [(c) => c.sign({ ...other, credentialId: key.credentialId }, claims)],
    重放: [async () => captured],
    其他连接池: [(c) => c.sign(key, { ...claims, pool: "forward" })],
    发给其他站点: [(c) => c.sign(key, { ...claims, aud: "https://evil.example" })],
    路由提示不符: [(c) => c.sign(key, claims), { routed: "ag-other" }],
  };
  for (const [name, args] of Object.entries(invalid)) {
    assert.deepEqual(await attempt(...args), { code: 1008, reason: "AGENT_PROOF_INVALID" }, name);
  }

  const big = await openSouthConnection(gw, "control");
  big.send({ ...HELLO, proof: "x".repeat(9_000) });
  assert.equal((await big.closed).code, 1009);

  assert.deepEqual(gw.kernel.registry.find("ag-victim"), before);
  assert.ok([...gw.debugSouthControlClients()].every((ws) => ws.readyState !== ws.OPEN));
  assert.equal(gw.securityGate.sanitizedAuditLogs.join("\n").includes(captured), false);
});

test("T147：签名不含时间；Data 连接落到另一个 Pod 也能独立验证，但只认当前进程", async () => {
  const dbPath = path.join(tmpDir(), "gateway.sqlite");
  const podA = await startGateway({ dbPath });
  const podB = await startGateway({ dbPath, publicUrl: podA.httpBaseUrl });
  try {
    const key = registerTestAgent(podA.kernel, { agentId: "ag-pods", accountId: ACCOUNT });
    const claims = { agentId: "ag-pods", workerBootId: "boot-1" };
    const control = await openSouthConnection(podA, "control");
    const proof = await control.sign(key, claims);
    const { iat, exp, nbf } = decodeJwt(proof);
    assert.deepEqual([iat, exp, nbf], [undefined, undefined, undefined]);
    control.send({ ...HELLO, proof });
    await waitForCondition("welcome", () => control.frames.at(-1)?.type, (t) => t === "SOUTH_WELCOME");

    const dataAs = async (workerBootId: string) => {
      const c = await openSouthConnection(podB, "data");
      const aud = podA.httpBaseUrl;
      c.send({ type: "DATA_HELLO", proof: await c.sign(key, { ...claims, workerBootId, aud }) });
      return c;
    };
    const sameProcess = await dataAs("boot-1");
    await waitForCondition("data", () => sameProcess.frames.at(-1)?.type, (t) => t === "DATA_WELCOME");
    const otherProcess = await dataAs("boot-2");
    assert.deepEqual(await otherProcess.closed, { code: 1013, reason: "AUTHORITY_LEASE_FENCED" });
  } finally {
    await podA.close();
    await podB.close();
  }
});

test("T148：向不存在的 agentId 提交指令不会占用它", async () => {
  const { ticket } = (await (
    await fetch(`${gw.httpBaseUrl}/v1/ws-tickets`, {
      method: "POST",
      headers: { Authorization: `Bearer ${await identity.issue("acc-evil")}` },
      body: JSON.stringify({ deviceId: "d", platform: "ios", protocolVersion: CONTROL_PROTOCOL_VERSION }),
    })
  ).json()) as { ticket: string };
  const ws = new WebSocket(`${gw.wsBaseUrl}/northbound?ticket=${encodeURIComponent(ticket)}`);
  await new Promise((resolve) => ws.once("open", resolve));
  const agentsBefore = count("agent_registry");
  const reply = new Promise<any>((resolve) =>
    ws.on("message", (raw) => {
      const frame = JSON.parse(String(raw));
      if (frame.type === "RPC_RES") resolve(frame);
    }),
  );
  ws.send(
    JSON.stringify({
      type: "RPC_REQ",
      rpcId: "r1",
      method: "command.submit",
      params: {
        agentId: "ag-not-yet",
        clientCommandId: "c1",
        submittedEventLogId: null,
        command: createCmd("cv"),
      },
    }),
  );
  assert.equal((await reply).error?.code, "AGENT_NOT_FOUND");
  assert.equal(count("agent_registry"), agentsBefore);
  assert.equal(
    count("mailbox_commands WHERE agent_id = 'ag-not-yet'"),
    0,
  );
  ws.close();
  // 之后真正的主人仍能登记这个编号。
  registerTestAgent(gw.kernel, { agentId: "ag-not-yet", accountId: ACCOUNT });
  assert.equal(gw.kernel.registry.find("ag-not-yet")?.accountId, ACCOUNT);
});

test("配对：App 核对指纹并批准，电脑确认账号，随后全部设备收到通知，宿主机上线", async () => {
  gw.kernel.registerMobilePushToken({ accountId: ACCOUNT, deviceId: "phone", platform: "ios" });
  const dir = tmpDir();
  const dbPath = path.join(dir, "host.sqlite");
  const keyFile = path.join(dir, "keys", "host.json");
  const keyStore = makeFileHostKeyStore(keyFile);
  let shownOnComputer = "";
  const enrolled = await enroll({
    dbPath,
    keyStore,
    onPrompt: async (prompt) => {
      const review = await api(ACCOUNT, "GET", `/v1/agent-enrollments/by-code/${prompt.userCode}`);
      assert.equal(review.body["keyFingerprint"], prompt.keyFingerprint);
      assert.equal(review.body["displayName"], "Test Mac");
      assert.equal(review.body["replaces"], null);
      assert.equal(count("agent_credentials WHERE agent_id = 'x'"), 0);
      await approve(ACCOUNT, prompt.userCode);
    },
    confirmAccount: async (label) => {
      shownOnComputer = label;
      return true;
    },
  });
  assert.equal(shownOnComputer, "ac***-1");
  assert.equal(enrolled.accountId, ACCOUNT);
  assert.match(enrolled.agentId, /^ag_[0-9a-f]{32}$/);
  const pushed = gw.kernel.sentSystemPushes.filter((p) => p.signal.agentId === enrolled.agentId);
  assert.deepEqual(pushed.map((p) => p.signal.priority), ["security_notice"]);

  const privateKey = keyStore.load().active!.privateJwk.d!;
  assert.equal(fs.statSync(keyFile).mode & 0o777, 0o600);
  for (const file of fs.readdirSync(dir).filter((f) => f.startsWith("host.sqlite"))) {
    assert.equal(fs.readFileSync(path.join(dir, file)).includes(privateKey), false, file);
  }
  fs.chmodSync(keyFile, 0o644);
  assert.throws(() => keyStore.load(), { code: "HOST_KEY_FILE_EXPOSED" });
  fs.chmodSync(keyFile, 0o600);

  const host = await startAgentHostDaemon({
    ...hostDefaults,
    dbPath,
    keyStore,
    gatewayUrl: gw.httpBaseUrl,
  });
  assert.equal(host.agentId, enrolled.agentId);
  assert.equal(gw.debugSouthControlClients().size, 1);
  await host.close();
});

test("未配对的机器不能启动", async () => {
  const { dbPath, keyStore } = newMachine();
  await assert.rejects(
    startAgentHostDaemon({ ...hostDefaults, dbPath, keyStore, gatewayUrl: gw.httpBaseUrl }),
    { code: "HOST_NOT_ENROLLED" },
  );
});

test("T149：别人抢先批准配对码，电脑端不确认就不会激活", async () => {
  const agentsBefore = count("agent_registry");
  let label = "";
  const declined = newMachine();
  await assert.rejects(
    enroll({
      ...declined,
      ...approveAs("acc-attacker"),
      confirmAccount: async (shown) => {
        label = shown;
        return false;
      },
    }),
    { code: "ENROLLMENT_DECLINED" },
  );
  assert.equal(label, "ac***er");
  const unattended = newMachine();
  await assert.rejects(
    enroll({ ...unattended, ...approveAs("acc-attacker"), expectAccountId: ACCOUNT }),
    { code: "ENROLLMENT_ACCOUNT_MISMATCH" },
  );
  assert.equal(count("agent_registry"), agentsBefore);
  for (const { keyStore } of [declined, unattended]) {
    assert.deepEqual(keyStore.load(), makeMemoryHostKeyStore().load());
  }

  // 已被别人批准的码，对真正的主人表现为不存在；乱猜配对码会被限制。
  const late = newMachine();
  await assert.rejects(
    enroll({
      ...late,
      confirmAccount: async () => false,
      onPrompt: async ({ userCode }) => {
        await approve("acc-attacker", userCode);
        assert.equal((await approve(ACCOUNT, userCode)).status, 404);
      },
    }),
  );
  const guesses = [];
  for (let i = 0; i < 6; i++) guesses.push((await approve("acc-guess", `BBBBBBBB${"BCDFGH"[i]}`)).status);
  assert.deepEqual(guesses, [404, 404, 404, 404, 404, 429]);
});

test("T150：激活后丢失应答或宿主机崩溃，重试得到同一把密钥", async () => {
  // 代理把第一次确认转发给网关，却丢掉应答。
  let dropped = 0;
  const proxy = http.createServer((req, res) => {
    const upstream = http.request(
      `${proxied.httpBaseUrl}${req.url}`,
      { method: req.method, headers: req.headers },
      (up) => {
        if (req.url!.endsWith("/confirm") && dropped++ === 0) {
          up.resume();
          req.socket.destroy();
          return;
        }
        res.writeHead(up.statusCode!, up.headers);
        up.pipe(res);
      },
    );
    req.pipe(upstream);
  });
  await new Promise<void>((resolve) => proxy.listen(0, "127.0.0.1", resolve));
  const gatewayUrl = `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`;
  const proxied = await startGateway({ publicUrl: gatewayUrl });
  try {
    const { dbPath, keyStore } = newMachine();
    let crashes = 1;
    const crashing: HostKeyStore = {
      load: keyStore.load,
      update: (patch) => {
        if (patch.active && crashes-- > 0) throw new Error("simulated crash");
        keyStore.update(patch);
      },
    };
    const codes: string[] = [];
    const run = () =>
      enroll({
        dbPath,
        keyStore: crashing,
        gatewayUrl,
        onPrompt: ({ userCode }) => {
          codes.push(userCode);
          if (codes.length === 1) {
            return api(ACCOUNT, "POST", `/v1/agent-enrollments/by-code/${userCode}/approve`, {
              gateway: proxied,
            });
          }
        },
      });
    await assert.rejects(run(), /simulated crash/);
    const enrolled = await run();
    assert.equal(dropped, 1);
    assert.equal(codes[0], codes[1]);
    assert.equal(activeCredential(enrolled.agentId, proxied), enrolled.credentialId);
    assert.equal(keyStore.load().active?.credentialId, enrolled.credentialId);
    assert.equal(count("agent_credentials", proxied), 1);
    assert.equal(count("agent_registry", proxied), 1);
  } finally {
    await proxied.close();
    proxy.close();
  }
});

test("轮换：到期自动换新密钥，连接与代次不变", async () => {
  const gateway = await startGateway({ southHeartbeatIntervalMs: 30 });
  const old = registerTestAgent(gateway.kernel, { agentId: "ag-rot", accountId: ACCOUNT });
  const keyStore = makeMemoryHostKeyStore({ ...old, createdAtMs: 0 });
  const host = await startEnrolledHost(gateway, {
    ...hostDefaults,
    agentId: "ag-rot",
    accountId: ACCOUNT,
    dbPath: ":memory:",
    keyStore,
  });
  try {
    const epoch = gateway.kernel.registry.find("ag-rot")!.authorityEpoch;
    const ws = onlySocket(gateway);
    await waitForCondition(
      "rotated",
      () => keyStore.load().active!.credentialId,
      (id) => id !== old.credentialId,
    );
    assert.equal(keyStore.load().pendingRotation, null);
    assert.equal(activeCredential("ag-rot", gateway), keyStore.load().active!.credentialId);
    assert.equal(gateway.kernel.registry.find("ag-rot")!.authorityEpoch, epoch);
    assert.ok(onlySocket(gateway) === ws);
    assert.equal(host.isCredentialRejected(), false);
    assert.throws(() => gateway.kernel.registry.requireActiveCredential(old.credentialId), {
      code: "CREDENTIAL_SUPERSEDED",
    });
  } finally {
    await host.close();
    await gateway.close();
  }
});

test("T150：轮换在提交前或提交后中断，重启都能接入", async () => {
  for (const committed of [false, true]) {
    const agentId = `ag-rot-${committed}`;
    const current = registerTestAgent(gw.kernel, { agentId, accountId: ACCOUNT });
    const next = await generateHostKey(Date.now());
    if (committed) {
      gw.kernel.registry.rotateCredential({
        agentId,
        currentCredentialId: current.credentialId,
        nextCredentialId: next.credentialId,
        nextPublicKeyJwk: next.publicJwk,
        nowMs: Date.now(),
      });
    }
    const dbPath = path.join(tmpDir(), "host.sqlite");
    const keyStore = makeMemoryHostKeyStore(current);
    keyStore.update({ pendingRotation: next });
    const db = new DatabaseSync(dbPath);
    prepareHostDatabase(db);
    writeHostIdentity(db, { agentId, accountId: ACCOUNT, hostMode: "local_hosted", needsDisasterRecovery: false });
    db.close();
    const host = await startAgentHostDaemon({
      ...hostDefaults,
      dbPath,
      keyStore,
      gatewayUrl: gw.httpBaseUrl,
    });
    assert.deepEqual(keyStore.load().active, committed ? next : current);
    assert.equal(keyStore.load().pendingRotation, null);
    await host.close();
  }
});

test("T151：有数据没有密钥时恢复原 Agent 并按灾备引导；数据属于其他账号时拒绝", async () => {
  const machine = newMachine();
  const first = await enroll({ ...machine, ...approveAs(ACCOUNT) });
  const start = (keyStore: HostKeyStore) =>
    startAgentHostDaemon({
      ...hostDefaults,
      dbPath: machine.dbPath,
      keyStore,
      gatewayUrl: gw.httpBaseUrl,
    });
  const host = await start(machine.keyStore);
  const logId = host.kernel.syncMeta.eventLogId;
  await host.close();

  const lostKey = makeMemoryHostKeyStore();
  await assert.rejects(
    enroll({
      dbPath: machine.dbPath,
      keyStore: lostKey,
      onPrompt: async ({ userCode }) => {
        const res = await approve("acc-other", userCode);
        assert.equal(res.status, 409);
        assert.equal(res.body["code"], "AGENT_OWNED_BY_OTHER_ACCOUNT");
        throw new Error("stop");
      },
      expectAccountId: "acc-other",
    }),
    { code: "AGENT_OWNED_BY_OTHER_ACCOUNT" },
  );

  const again = await enroll({
    dbPath: machine.dbPath,
    keyStore: lostKey,
    onPrompt: async ({ userCode, replacesExistingAgent }) => {
      assert.equal(replacesExistingAgent, true);
      const other = await approve("acc-other", userCode);
      assert.equal(other.body["code"], "AGENT_OWNED_BY_OTHER_ACCOUNT");
      const review = await api(ACCOUNT, "GET", `/v1/agent-enrollments/by-code/${userCode}`);
      assert.equal(review.body["replaces"].agentId, first.agentId);
      await approve(ACCOUNT, userCode);
    },
  });
  assert.equal(again.agentId, first.agentId);
  assert.notEqual(again.credentialId, first.credentialId);

  const recovered = await start(lostKey);
  const recoveredLogId = recovered.kernel.syncMeta.eventLogId;
  assert.notEqual(recoveredLogId, logId);
  await recovered.close();
  // 只引导一次；原来那把密钥已失效。
  const restarted = await start(lostKey);
  assert.equal(restarted.kernel.syncMeta.eventLogId, recoveredLogId);
  await restarted.close();
  await assert.rejects(start(machine.keyStore), /CREDENTIAL_SUPERSEDED/);
});

test("T155：同一把密钥在两处运行时保留先到的；先到的已失联则由后到的接管", async () => {
  const start = (notices: string[] = []) =>
    startEnrolledHost(gw, {
      ...hostDefaults,
      agentId: "ag-twin",
      accountId: ACCOUNT,
      dbPath: ":memory:",
      onNotice: ({ code }) => notices.push(code),
    });
  const epochOf = () => gw.kernel.registry.find("ag-twin")!.authorityEpoch;
  const firstNotices: string[] = [];
  const first = await start(firstNotices);
  const epoch = epochOf();
  const firstWs = onlySocket(gw);

  const notices: string[] = [];
  await assert.rejects(start(notices), /4409 AGENT_ALREADY_RUNNING/);
  assert.deepEqual(notices, ["AGENT_ALREADY_RUNNING"]);
  assert.equal(epochOf(), epoch);
  assert.ok(onlySocket(gw) === firstWs);

  gw.blackholeSouthControlSocketForAgentForTest("ag-twin");
  const second = await start();
  assert.equal(epochOf(), epoch + 1);
  // 旧进程若其实还活着，会得到提示而不是把新进程挤下线。
  await waitForCondition("old process told", () => firstNotices, (n) => n.includes("AGENT_ALREADY_RUNNING"));
  assert.equal(epochOf(), epoch + 1);
  assert.equal(first.isCredentialRejected(), false);
  await first.close();
  await second.close();
});

test("T156：在另一个 Pod 解绑，本 Pod 没收到事件也会在复核时断开；宿主机停下但保留数据", async () => {
  const dbPath = path.join(tmpDir(), "gateway.sqlite");
  const podA = await startGateway({ dbPath, credentialRecheckMs: 50 });
  const podB = await startGateway({ dbPath });
  const hostDb = path.join(tmpDir(), "host.sqlite");
  const notices: string[] = [];
  const host = await startEnrolledHost(podA, {
    ...hostDefaults,
    agentId: "ag-gone",
    accountId: ACCOUNT,
    dbPath: hostDb,
    onNotice: ({ code }) => notices.push(code),
  });
  try {
    host.kernel.createConversation({
      conversationId: "cv-kept",
      principalId: ACCOUNT,
      commandId: "c1",
      title: "kept",
      nowMs: Date.now(),
    });
    const res = await api(ACCOUNT, "DELETE", "/v1/agents/ag-gone", { gateway: podB });
    assert.equal(res.status, 200);
    await waitForCondition("host stopped", () => host.isCredentialRejected(), Boolean, 2_000);
    assert.deepEqual(notices, ["CREDENTIAL_REVOKED"]);
    await new Promise((r) => setTimeout(r, 100));
    assert.equal(podA.debugSouthControlClients().size, 0);
    assert.equal(host.kernel.syncMeta.lastPts > 0, true);
  } finally {
    await host.close();
    await podA.close();
    await podB.close();
  }
  const db = new DatabaseSync(hostDb);
  assert.equal(readHostIdentity(db)?.agentId, "ag-gone");
  db.close();
});

test("T157：控制面不可用时保留在线连接，新连接退避重试，恢复后自动接入", async () => {
  const dbPath = path.join(tmpDir(), "gateway.sqlite");
  const gateway = await startGateway({ dbPath, credentialRecheckMs: 20 });
  const keyStore = makeMemoryHostKeyStore(
    registerTestAgent(gateway.kernel, { agentId: "ag-cp", accountId: ACCOUNT }),
  );
  const host = await startEnrolledHost(gateway, {
    ...hostDefaults,
    agentId: "ag-cp",
    accountId: ACCOUNT,
    dbPath: ":memory:",
    keyStore,
  });
  const keys = keyStore.load();
  try {
    controlDb(gateway).exec("ALTER TABLE agent_credentials RENAME TO unavailable");
    await new Promise((r) => setTimeout(r, 80));
    assert.equal(gateway.debugSouthControlClients().size, 1);
    const probe = await openSouthConnection(gateway, "control");
    probe.send({ ...HELLO, proof: await probe.sign(keys.active!, { agentId: "ag-cp" }) });
    assert.deepEqual(await probe.closed, { code: 1013, reason: "CONTROL_PLANE_UNAVAILABLE" });

    onlySocket(gateway).terminate();
    await new Promise((r) => setTimeout(r, 150));
    assert.equal(host.isCredentialRejected(), false);
    controlDb(gateway).exec("ALTER TABLE unavailable RENAME TO agent_credentials");
    await waitForCondition("back online", () => gateway.debugSouthControlClients().size, (n) => n === 1);
    assert.deepEqual(keyStore.load(), keys);
  } finally {
    await host.close();
    await gateway.close();
  }
});

test("T158：没有 agent.manage 不能批准或解绑；不能解绑别人的 Agent；宿主机凭证换不到用户票据", async () => {
  const key = registerTestAgent(gw.kernel, { agentId: "ag-perm", accountId: ACCOUNT });
  const state = gw.kernel.registry.find("ag-perm");
  const scope = "agent.read agent.write agent.approve agent.endpoint";
  assert.equal((await api(ACCOUNT, "DELETE", "/v1/agents/ag-perm", { scope })).status, 403);
  assert.equal((await api("acc-evil", "DELETE", "/v1/agents/ag-perm")).status, 403);
  await assert.rejects(
    enroll({
      ...newMachine(),
      confirmAccount: async () => false,
      onPrompt: async ({ userCode }) => {
        assert.equal((await approve(ACCOUNT, userCode, scope)).status, 403);
        await approve(ACCOUNT, userCode);
      },
    }),
    { code: "ENROLLMENT_DECLINED" },
  );
  const south = await openSouthConnection(gw, "control");
  const res = await fetch(`${gw.httpBaseUrl}/v1/ws-tickets`, {
    method: "POST",
    headers: { Authorization: `Bearer ${await south.sign(key, { agentId: "ag-perm" })}` },
    body: JSON.stringify({ deviceId: "d", platform: "ios" }),
  });
  south.ws.close();
  assert.equal(res.status, 401);
  assert.deepEqual(gw.kernel.registry.find("ag-perm"), state);
});

test("宿主机拒绝比本地记录更小的写者代次", () => {
  const kernel = new AgentHostRuntime({ agentId: "ag", accountId: ACCOUNT, provider });
  kernel.adoptAuthorityEpoch(5);
  kernel.adoptAuthorityEpoch(5);
  assert.throws(() => kernel.adoptAuthorityEpoch(4), { code: "AUTHORITY_LEASE_FENCED" });
});

test("宿主机关闭时仍有帧到达，不会访问已关闭的数据库", async () => {
  const gateway = await startGateway({ southHeartbeatIntervalMs: 1 });
  try {
    for (let i = 0; i < 20; i++) {
      const host = await startEnrolledHost(gateway, {
        ...hostDefaults,
        agentId: "ag-closing",
        accountId: ACCOUNT,
        dbPath: ":memory:",
      });
      await new Promise((r) => setTimeout(r, 5));
      await host.close();
    }
  } finally {
    await gateway.close();
  }
});
