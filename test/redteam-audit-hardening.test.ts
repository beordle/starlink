/**
 * 深度安全审计红队回归测试：覆盖本次全栈审计确认的全部 10 类高/中/低危漏洞与最严默认策略。
 *
 * 1. 畸形 req.url（HTTP 请求与 WS Upgrade）不得触发未捕获 TypeError 崩进程，必须返回 400；
 * 2. `/metrics` 最严默认隔离（带代理头或 `trustForwardedFor` 未配 token 拒绝；配 `metricsToken` 后强校验；Span 脱敏不含 accountId/agentId）；
 * 3. `machineDirectOrigin` 最严默认封禁 RFC 1918 私网、CGNAT、IPv6 ULA/保留段，且 `makeSafeDirectLookup` 拦截 DNS 重绑定到内网/回环/元数据 IP；
 * 4. `vmia-node` 路径穿越校验（`assertValidLaunchId`）+ 配置文件换行注入（`assertSafeConfigLineValue`）+ `LD_PRELOAD` / shell 变量拒收（`serializeSafeEngineEnv`）+ `firewall.ts` 端口/UID/IPv6 校验；
 * 5. `sync.getDifference` 与 `sync.ack` 消除跨租户离线 Agent 侧信道与无界键膨胀；
 * 6. `NorthboundRpcEnvelopeSchema` 按 13 个方法强校验 `params`（消灭 `Schema.Unknown`），拒绝非法类型、超界 `limit` 与伪造 `nowMs`；
 * 7. 网关资源耗尽防御：`ws-tickets` 限流、`sentSystemPushes` 有界环形上限、单账号北向连接上限、编排方单账号云端 Agent 配额；
 * 8. `execServer` 持续输出 >2 MiB 到 stdout/stderr 不因 OS 管道满载死锁；
 * 9. `cloudfs-metadata` 重复 `pack_id` 返回 400 而非 503，且拒绝超大 `removed` 数组；
 * 10. `SOUTH_CREDENTIAL_ROTATE` 限流与 `handshakeNonce` 单次刷新防重放灌表 + `formatRawHttpResponseHead` 拦截 CRLF 注入。
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as net from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { test } from "node:test";
import { DatabaseSync } from "node:sqlite";
import { WebSocket } from "ws";

import { startLiveGatewayServer } from "@starlink/agent-gateway";
import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import { startCloudfsMetadata } from "@starlink/cloudfs-metadata";
import { sessionToken } from "@starlink/cloudfs-metadata/sessionToken";
import { startExecServer } from "@starlink/machine-connector/execServer";
import {
  AGENT_JWS_TYPE,
  CONTROL_PROTOCOL_VERSION,
  machineDirectOrigin,
} from "@starlink/gateway-contracts";
import {
  createTestIdentityProvider,
  openSouthConnection,
  registerTestAgent,
} from "@starlink/gateway-testkit";
import { generateHostKey, signWithHostKey } from "@starlink/agent-host-runtime";
import { formatRawHttpResponseHead } from "@starlink/platform/httpSecurity";
import { decodeNorthboundRpcRequest } from "@starlink/platform/wireSchemas";
import { makeSafeDirectLookup } from "../packages/machine-link/engineEndpoint.ts";
import { LaunchStore } from "../apps/agent-orchestrator/launchStore.ts";
import {
  assertSafeConfigLineValue,
  assertValidLaunchId,
  serializeSafeEngineEnv,
} from "../apps/vmia-node/brainHost.ts";
import { brainFirewallRules } from "../apps/vmia-node/firewall.ts";

async function sendRawTcpHttp(port: number, payload: string): Promise<string> {
  return await new Promise<string>((resolve, reject) => {
    const socket = net.connect(port, "127.0.0.1", () => {
      socket.write(payload);
    });
    const chunks: Buffer[] = [];
    socket.on("data", (chunk) => chunks.push(chunk));
    socket.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
    socket.on("close", () => resolve(Buffer.concat(chunks).toString("utf8")));
    socket.on("error", reject);
    socket.setTimeout(3_000, () => {
      socket.destroy(new Error("raw TCP request timed out"));
    });
  });
}

async function createClientAuth() {
  const idp = await createTestIdentityProvider();
  const authenticator = makeJwtClientAuthenticator({
    jwks: idp.jwks,
    issuer: idp.issuer,
    audience: idp.audience,
  });
  return { idp, authenticator };
}

test("Audit-1：畸形 req.url（HTTP 与 WS Upgrade）返回 400 且绝不崩进程", async (t) => {
  const { authenticator } = await createClientAuth();
  const gateway = await startLiveGatewayServer({ clientAuthenticator: authenticator });
  t.after(() => gateway.close());

  for (const target of ["http://[::1", "http://x:99999/", "//a:b"]) {
    const httpRes = await sendRawTcpHttp(
      gateway.port,
      `GET ${target} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n`,
    );
    assert.match(httpRes, /^HTTP\/1\.1 400\b/, `HTTP 畸形目标 ${target} 应返回 400`);

    const wsRes = await sendRawTcpHttp(
      gateway.port,
      `GET ${target} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n`,
    );
    assert.match(wsRes, /^HTTP\/1\.1 400\b/, `WS Upgrade 畸形目标 ${target} 应返回 400`);
  }

  const health = await fetch(`${gateway.httpBaseUrl}/healthz`);
  assert.equal(health.status, 200);
});

test("Audit-2：/metrics 最严默认隔离（拒绝代理头转发、支持 metricsToken、Span 脱敏不含 accountId/agentId）", async (t) => {
  const { idp, authenticator } = await createClientAuth();
  const gateway = await startLiveGatewayServer({ clientAuthenticator: authenticator });
  t.after(() => gateway.close());

  // 1. 带代理转发头访问 /metrics 必须被拒绝
  const forwardedRes = await fetch(`${gateway.httpBaseUrl}/metrics`, {
    headers: { "X-Forwarded-For": "203.0.113.9" },
  });
  assert.equal(forwardedRes.status, 403);

  const realIpRes = await fetch(`${gateway.httpBaseUrl}/metrics?format=json`, {
    headers: { "X-Real-IP": "198.51.100.7" },
  });
  assert.equal(realIpRes.status, 403);

  // 2. 执行真实南向握手与北向 RPC 后，本机直连 /metrics?format=json 的 Span 不得泄露 accountId / agentId
  const accountId = "acc-secret-tenant-001";
  const agentId = "ag_secret_agent_001";
  const agentKey = registerTestAgent(gateway.kernel, { agentId, accountId });
  const south = await openSouthConnection(gateway, "control", agentId);
  t.after(() => south.ws.close());
  const proof = await south.sign(agentKey, { agentId });
  south.send({
    type: "SOUTH_HELLO",
    proof,
    protocolVersion: CONTROL_PROTOCOL_VERSION,
    eventLogId: "log-1",
    headPts: 0,
    hasPendingApprovals: false,
  });
  await new Promise<void>((resolve) => {
    const check = setInterval(() => {
      if (south.frames.some((f) => f.type === "SOUTH_WELCOME")) {
        clearInterval(check);
        resolve();
      }
    }, 10);
  });

  const token = await idp.issue(accountId, { scope: "agent.read" });
  const ticketRes = await fetch(`${gateway.httpBaseUrl}/v1/ws-tickets`, {
    method: "POST",
    headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
    body: JSON.stringify({
      deviceId: "dev-metrics-1",
      platform: "web",
      protocolVersion: CONTROL_PROTOCOL_VERSION,
    }),
  });
  assert.equal(ticketRes.status, 200);
  const { ticket } = (await ticketRes.json()) as { ticket: string };
  const ws = new WebSocket(`${gateway.wsBaseUrl}/northbound?ticket=${encodeURIComponent(ticket)}`);
  await new Promise<void>((resolve, reject) => {
    ws.once("open", () => resolve());
    ws.once("error", reject);
  });
  t.after(() => ws.close());
  ws.send(JSON.stringify({ type: "RPC_REQ", rpcId: "r-ping-1", method: "ping" }));
  await new Promise<void>((resolve) => ws.once("message", () => resolve()));

  const localMetrics = await fetch(`${gateway.httpBaseUrl}/metrics?format=json`);
  assert.equal(localMetrics.status, 200);
  const text = await localMetrics.text();
  assert.ok(!text.includes(accountId), "/metrics?format=json 不得泄露 accountId");
  assert.ok(!text.includes(agentId), "/metrics?format=json 不得泄露 agentId");

  // 3. 启用 trustForwardedFor 且未配 metricsToken 时，/metrics 默认彻底关闭（403）
  const proxiedGateway = await startLiveGatewayServer({
    clientAuthenticator: authenticator,
    trustForwardedFor: true,
  });
  t.after(() => proxiedGateway.close());
  assert.equal((await fetch(`${proxiedGateway.httpBaseUrl}/metrics`)).status, 403);

  // 4. 配置 metricsToken 后，无令牌或错令牌返回 401，正确 Bearer 令牌返回 200
  const tokenizedGateway = await startLiveGatewayServer({
    clientAuthenticator: authenticator,
    trustForwardedFor: true,
    metricsToken: "metrics-super-secret-token",
  });
  t.after(() => tokenizedGateway.close());
  assert.equal((await fetch(`${tokenizedGateway.httpBaseUrl}/metrics`)).status, 401);
  assert.equal(
    (
      await fetch(`${tokenizedGateway.httpBaseUrl}/metrics`, {
        headers: { Authorization: "Bearer wrong-token" },
      })
    ).status,
    401,
  );
  assert.equal(
    (
      await fetch(`${tokenizedGateway.httpBaseUrl}/metrics`, {
        headers: { Authorization: "Bearer metrics-super-secret-token" },
      })
    ).status,
    200,
  );
});

test("Audit-3：machineDirectOrigin 最严默认封禁私网/保留段，且 makeSafeDirectLookup 拦截 DNS 重绑定", async () => {
  const blocked = [
    "https://10.0.0.1:7443",
    "https://172.16.0.1:7443",
    "https://172.31.255.254:7443",
    "https://192.168.1.10:7443",
    "https://100.64.0.1:7443",
    "https://198.18.0.1:7443",
    "https://224.0.0.1:7443",
    "https://[fc00::1]:7443",
    "https://[fd12:3456:789a::1]:7443",
    "https://[ff02::1]:7443",
    "https://[::ffff:0:127.0.0.1]:7443",
    "https://[100::1]:7443",
  ];
  for (const url of blocked) {
    assert.throws(
      () => machineDirectOrigin(url, { allowLoopback: false }),
      { code: "MACHINE_DIRECT_URL_INVALID" },
      `应封禁私网/保留直连地址 ${url}`,
    );
  }
  assert.equal(
    machineDirectOrigin("https://203.0.113.10:7443", { allowLoopback: false }),
    "https://203.0.113.10:7443",
  );

  // DNS 重绑定防护：即便域名表面合法，只要解析出私网/云元数据/回环 IP 就必须阻断
  for (const badIp of ["169.254.169.254", "10.0.0.5", "127.0.0.1", "fd00:ec2::254"]) {
    const family = badIp.includes(":") ? 6 : 4;
    const lookup = makeSafeDirectLookup({
      allowLoopback: false,
      allowPrivate: false,
      resolver: ((_host: string, _opts: unknown, cb: (e: null, addrs: { address: string; family: number }[]) => void) => {
        cb(null, [{ address: badIp, family }]);
      }) as never,
    });
    const err = await new Promise<Error | null>((resolve) => {
      lookup("evil-rebind.example", { all: true }, (e) => resolve(e));
    });
    assert.ok(err, `DNS 解析到 ${badIp} 必须被拦截`);
    assert.match(err.message, /blocked address/i);
  }
});

test("Audit-4：vmia-node 路径穿越、配置换行注入、LD_PRELOAD 环境变量与防火墙参数校验", () => {
  // 1. launchId 路径穿越拦截
  for (const bad of ["../etc", "a/b", "", "a b", "x".repeat(65)]) {
    assert.throws(() => assertValidLaunchId(bad), /Invalid launch id/);
  }
  assertValidLaunchId("launch_2027-01");

  // 2. 配置文件换行/空字节注入拦截
  for (const bad of ["ag1\nmetadata http://evil", "val\r\nfoo", "val\0bar", ""]) {
    assert.throws(() => assertSafeConfigLineValue("dataSession", bad), /Invalid config value/);
  }

  // 3. engineEnv 拒绝 LD_PRELOAD / shell 注入变量与非法变量名
  for (const forbidden of [
    { LD_PRELOAD: "/tmp/evil.so" },
    { LD_LIBRARY_PATH: "/tmp" },
    { BASH_ENV: "/tmp/pwn.sh" },
    { PATH: "/tmp" },
    { NODE_OPTIONS: "--require /tmp/pwn.js" },
    { "-e": "flag-injection" },
    { "BAD=KEY": "1" },
  ] as Record<string, string>[]) {
    assert.throws(() => serializeSafeEngineEnv(forbidden), /Forbidden or invalid engineEnv/);
  }
  const okEnv = serializeSafeEngineEnv({ OPENAI_API_KEY: "sk-test'quote$var" });
  assert.deepEqual(okEnv.names, ["OPENAI_API_KEY"]);
  assert.ok(okEnv.script.includes("export OPENAI_API_KEY='sk-test'\"'\"'quote$var'"));

  // 4. firewall.ts 端口与 UID 合法性校验
  assert.throws(
    () => brainFirewallRules({ uidBase: 10000, uidCount: 2, allow: ["10.0.0.5:0"] }),
    /port|ADDRESS:PORT/i,
  );
  assert.throws(
    () => brainFirewallRules({ uidBase: 10000, uidCount: 2, allow: ["10.0.0.5:65536"] }),
    /port|ADDRESS:PORT/i,
  );
  assert.throws(
    () => brainFirewallRules({ uidBase: 10000, uidCount: 0, allow: [] }),
    /uid/i,
  );
  assert.throws(
    () => brainFirewallRules({ uidBase: -1, uidCount: 2, allow: [] }),
    /uid/i,
  );
});

test("Audit-5：sync.getDifference 与 sync.ack 消除跨租户离线 Agent 侧信道", async (t) => {
  const { idp, authenticator } = await createClientAuth();
  const gateway = await startLiveGatewayServer({ clientAuthenticator: authenticator });
  t.after(() => gateway.close());

  const victimAccount = "acc-victim";
  const attackerAccount = "acc-attacker";
  const victimAgentId = "ag_victim_cloud_1";
  gateway.kernel.cloudAgents.create(
    {
      agentId: victimAgentId,
      accountId: victimAccount,
      displayName: "Victim Cloud",
      orchestratorId: "orch-1",
    },
    Date.now(),
  );
  const victimKey = await generateHostKey(Date.now());
  gateway.kernel.registry.activateCredential({
    target: { kind: "existing", agentId: victimAgentId, hostMode: "cloud_managed" },
    accountId: victimAccount,
    credentialId: victimKey.credentialId,
    publicKeyJwk: victimKey.publicJwk,
    displayName: "Victim Cloud",
    nowMs: Date.now(),
  });
  const grant = gateway.kernel.registry.openConnection({
    credentialId: victimKey.credentialId,
    workerBootId: "wboot-victim",
  });
  gateway.kernel.cloudAgents.recordHostState(
    { agentId: victimAgentId, connectionGeneration: grant.connectionGeneration },
    { busy: false, eventLogId: "log-victim-99", headPts: 42 },
    Date.now(),
  );

  const attackerToken = await idp.issue(attackerAccount, { scope: "agent.read" });
  const ticketRes = await fetch(`${gateway.httpBaseUrl}/v1/ws-tickets`, {
    method: "POST",
    headers: { Authorization: `Bearer ${attackerToken}`, "Content-Type": "application/json" },
    body: JSON.stringify({
      deviceId: "dev-attacker",
      platform: "web",
      protocolVersion: CONTROL_PROTOCOL_VERSION,
    }),
  });
  assert.equal(ticketRes.status, 200);
  const { ticket } = (await ticketRes.json()) as { ticket: string };
  const ws = new WebSocket(`${gateway.wsBaseUrl}/northbound?ticket=${encodeURIComponent(ticket)}`);
  await new Promise<void>((resolve, reject) => {
    ws.once("open", () => resolve());
    ws.once("error", reject);
  });
  t.after(() => ws.close());

  const rpc = (method: string, params: Record<string, unknown>) =>
    new Promise<{ ok: boolean; error?: { code: string } }>((resolve) => {
      const rpcId = `rpc_${Math.random().toString(36).slice(2)}`;
      const onMsg = (raw: Buffer) => {
        const frame = JSON.parse(String(raw)) as { rpcId?: string; ok: boolean; error?: { code: string } };
        if (frame.rpcId !== rpcId) return;
        ws.off("message", onMsg);
        resolve(frame);
      };
      ws.on("message", onMsg);
      ws.send(JSON.stringify({ type: "RPC_REQ", rpcId, method, params }));
    });

  const probeMismatch = await rpc("sync.getDifference", {
    agentId: victimAgentId,
    eventLogId: null,
    afterPts: null,
  });
  const probeMatch = await rpc("sync.getDifference", {
    agentId: victimAgentId,
    eventLogId: "log-victim-99",
    afterPts: 42,
  });
  assert.equal(probeMismatch.ok, false);
  assert.equal(probeMatch.ok, false);
  assert.equal(probeMismatch.error?.code, "AUTH_FORBIDDEN");
  assert.equal(probeMatch.error?.code, "AUTH_FORBIDDEN");

  const ackRes = await rpc("sync.ack", {
    agentId: victimAgentId,
    eventLogId: "log-fake",
    toPts: 99,
  });
  assert.equal(ackRes.ok, false);
  assert.equal(ackRes.error?.code, "AUTH_FORBIDDEN");
});

test("Audit-6：NorthboundRpcEnvelopeSchema 按方法强校验 params，拒绝非法类型与超界参数", () => {
  const badAck = decodeNorthboundRpcRequest(
    JSON.stringify({
      type: "RPC_REQ",
      rpcId: "r1",
      method: "sync.ack",
      params: { agentId: 12345, eventLogId: null, toPts: "NaN" },
    }),
  );
  assert.equal(badAck.ok, false);

  const hugeLimit = decodeNorthboundRpcRequest(
    JSON.stringify({
      type: "RPC_REQ",
      rpcId: "r2",
      method: "chatList.loadOlder",
      params: {
        agentId: "ag-1",
        folder: "primary",
        cursor: { pinOrder: 0, lastActivityAtMs: 1000, agentId: "ag-1", conversationId: "c1" },
        limit: 1_000_000_000,
      },
    }),
  );
  assert.equal(hugeLimit.ok, false);

  const validLoadOlder = decodeNorthboundRpcRequest(
    JSON.stringify({
      type: "RPC_REQ",
      rpcId: "r2-ok",
      method: "chatList.loadOlder",
      params: {
        agentId: "ag-1",
        folder: "primary",
        cursor: { pinOrder: 0, lastActivityAtMs: 1000, agentId: "ag-1", conversationId: "c1" },
        limit: 20,
      },
    }),
  );
  assert.equal(validLoadOlder.ok, true);

  const badResume = decodeNorthboundRpcRequest(
    JSON.stringify({
      type: "RPC_REQ",
      rpcId: "r3",
      method: "recovery.resumeQueue",
      params: {
        agentId: "ag-1",
        commandId: "cmd-1",
        conversationId: "c1",
        nowMs: "not-a-timestamp",
      },
    }),
  );
  assert.equal(badResume.ok, false);
});

test("Audit-7：ws-tickets 限流、sentSystemPushes 有界上限与编排方单账号云端 Agent 配额", async (t) => {
  const { idp, authenticator } = await createClientAuth();
  const gateway = await startLiveGatewayServer({
    clientAuthenticator: authenticator,
    maxWsTicketsPerAccountPerMinute: 10,
  });
  t.after(() => gateway.close());

  const accountId = "acc-dos-test";
  const token = await idp.issue(accountId, { scope: "agent.read" });

  let hit429 = false;
  for (let i = 0; i < 20; i += 1) {
    const res = await fetch(`${gateway.httpBaseUrl}/v1/ws-tickets`, {
      method: "POST",
      headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
      body: JSON.stringify({
        deviceId: `dev-${i}`,
        platform: "web",
        protocolVersion: CONTROL_PROTOCOL_VERSION,
      }),
    });
    if (res.status === 429) {
      hit429 = true;
      break;
    }
  }
  assert.equal(hit429, true, "高频申请 ws-ticket 必须触发 429 限流");

  gateway.kernel.registerMobilePushToken({
    accountId,
    deviceId: "dev-push-1",
    platform: "ios",
  });
  const signals = Array.from({ length: 12_000 }, (_, i) => ({
    pushId: `push-${i}`,
    accountId,
    agentId: "ag-1",
    conversationId: "c-1",
    convSeq: i,
    pts: i,
    priority: "normal_completion" as const,
    summary: "done",
  }));
  gateway.kernel.onPushSignals(signals);
  assert.ok(
    gateway.kernel.sentSystemPushes.length <= 10_000,
    `sentSystemPushes 长度应受限，实际为 ${gateway.kernel.sentSystemPushes.length}`,
  );

  // 编排方单账号云端 Agent 数量配额拦截
  const orchDb = new DatabaseSync(":memory:");
  t.after(() => orchDb.close());
  const launchStore = new LaunchStore(orchDb, 0);
  launchStore.beginAgent(accountId, "req-1", "a1", 1000, 2);
  launchStore.beginAgent(accountId, "req-2", "a2", 1000, 2);
  assert.throws(
    () => launchStore.beginAgent(accountId, "req-3", "a3", 1000, 2),
    { code: "CLOUD_AGENT_QUOTA_EXCEEDED" },
  );
});

test("Audit-8：exec-server 持续输出 >2 MiB 到 stdout/stderr 不因 OS 管道满载死锁", async (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "exec-pipe-drain-"));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  const fakeCodex = path.join(dir, "fake-codex.mjs");
  const doneFlag = path.join(dir, "wrote-all.txt");
  fs.writeFileSync(
    fakeCodex,
    `#!/usr/bin/env node
import * as fs from "node:fs";
import * as http from "node:http";
const writeAll = async (stream, chunk, count) => {
  for (let i = 0; i < count; i += 1) {
    if (!stream.write(chunk)) {
      await new Promise((resolve) => stream.once("drain", resolve));
    }
  }
};
const srv = http.createServer((_req, res) => { res.writeHead(200); res.end("ok"); });
srv.listen(0, "127.0.0.1", () => {
  const { port } = srv.address();
  process.stdout.write("ws://127.0.0.1:" + port + " \\n");
  setTimeout(async () => {
    const chunk = "x".repeat(8192) + "\\n";
    await Promise.all([
      writeAll(process.stdout, chunk, 256),
      writeAll(process.stderr, chunk, 256),
    ]);
    fs.writeFileSync(${JSON.stringify(doneFlag)}, "done");
  }, 30);
});
`,
    { mode: 0o755 },
  );

  const execProc = await startExecServer({
    codexPath: fakeCodex,
    machineId: "mc-pipe-test",
    workspaceDir: path.join(dir, "ws"),
  });
  t.after(() => execProc.stop());

  const deadline = Date.now() + 5_000;
  while (!fs.existsSync(doneFlag) && Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, 25));
  }
  assert.equal(fs.existsSync(doneFlag), true, "exec-server 写出 2 MiB 日志后不得在管道上阻塞死锁");
});

test("Audit-9：cloudfs-metadata 重复 pack_id 返回 400 而非 503，且拒绝超大 removed 数组", async (t) => {
  const secret = "s".repeat(40);
  const service = await startCloudfsMetadata({ dbPath: ":memory:", secret });
  t.after(() => service.close());

  const token = sessionToken(secret, "sess-1");
  const openRes = await fetch(`${service.url}/sessions/sess-1/open`, {
    method: "POST",
    headers: { Authorization: `Bearer ${token}` },
  });
  assert.equal(openRes.status, 200);
  const opened = (await openRes.json()) as { term: string; version: string };

  const commit1 = await fetch(`${service.url}/sessions/sess-1/commits`, {
    method: "POST",
    headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
    body: JSON.stringify({
      term: opened.term,
      base_version: opened.version,
      commit: "1",
      log_position: "1",
      added: { id: "100" },
      removed: [],
    }),
  });
  assert.equal(commit1.status, 200);

  const dupPack = await fetch(`${service.url}/sessions/sess-1/commits`, {
    method: "POST",
    headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
    body: JSON.stringify({
      term: opened.term,
      base_version: "1",
      commit: "2",
      log_position: "2",
      added: { id: "100" },
      removed: [],
    }),
  });
  assert.equal(dupPack.status, 400);

  const hugeRemoved = await fetch(`${service.url}/sessions/sess-1/commits`, {
    method: "POST",
    headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
    body: JSON.stringify({
      term: opened.term,
      base_version: "1",
      commit: "3",
      log_position: "3",
      added: { id: "101" },
      removed: Array.from({ length: 2_500 }, (_, i) => String(i)),
    }),
  });
  assert.equal(hugeRemoved.status, 400);
});

test("Audit-10：SOUTH_CREDENTIAL_ROTATE 单次 nonce 刷新防重放 + formatRawHttpResponseHead 阻断 CRLF 注入", async (t) => {
  // 1. 原始响应头 CRLF 注入拦截
  assert.throws(
    () => formatRawHttpResponseHead(200, "OK", { "x-ok": "val\r\nSet-Cookie: pwn=1" }),
    /Invalid HTTP response header value/,
  );
  assert.throws(
    () => formatRawHttpResponseHead(200, "OK", { "bad\r\nname": "val" }),
    /Invalid HTTP response header name/,
  );

  // 2. SOUTH_CREDENTIAL_ROTATE 复用旧 nonce 必须被立即拒绝断连
  const { authenticator } = await createClientAuth();
  const gateway = await startLiveGatewayServer({ clientAuthenticator: authenticator });
  t.after(() => gateway.close());

  const accountId = "acc-rot-1";
  const agentId = "ag_rot_1";
  const key0 = registerTestAgent(gateway.kernel, { agentId, accountId });
  const south = await openSouthConnection(gateway, "control", agentId);
  t.after(() => south.ws.close());

  const proof0 = await south.sign(key0, { agentId });
  south.send({
    type: "SOUTH_HELLO",
    proof: proof0,
    protocolVersion: CONTROL_PROTOCOL_VERSION,
    eventLogId: "log-rot",
    headPts: 0,
    hasPendingApprovals: false,
  });
  await new Promise<void>((resolve) => {
    const check = setInterval(() => {
      if (south.frames.some((f) => f.type === "SOUTH_WELCOME")) {
        clearInterval(check);
        resolve();
      }
    }, 10);
  });

  // 第一次轮换成功
  const key1 = await generateHostKey(Date.now());
  const rot1 = await signWithHostKey(key1, AGENT_JWS_TYPE.rotation, "jwk", {
    aud: gateway.httpBaseUrl,
    agentId,
    nonce: south.nonce,
  });
  south.send({ type: "SOUTH_CREDENTIAL_ROTATE", proof: rot1 });
  await new Promise<void>((resolve) => {
    const check = setInterval(() => {
      if (south.frames.some((f) => f.type === "SOUTH_CREDENTIAL_ROTATED")) {
        clearInterval(check);
        resolve();
      }
    }, 10);
  });

  // 第二次复用同一个旧 handshakeNonce 必须被网关拒绝并关闭连接
  const key2 = await generateHostKey(Date.now());
  const rot2 = await signWithHostKey(key2, AGENT_JWS_TYPE.rotation, "jwk", {
    aud: gateway.httpBaseUrl,
    agentId,
    nonce: south.nonce,
  });
  south.send({ type: "SOUTH_CREDENTIAL_ROTATE", proof: rot2 });
  const closed = await south.closed;
  assert.notEqual(closed.code, 1000, "复用旧 handshakeNonce 轮换凭证必须被拒绝并断连");
});
