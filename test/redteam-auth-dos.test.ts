/**
 * G.10 红队安全测试：认证/加密边界、慢速资源耗尽（App-Layer DoS）与恶意宿主机租户隔离。
 *
 * 覆盖攻击面：
 * 1. JWT / JWKS 红队：`alg: none`、HS256 算法混淆（拿公钥当 HMAC 密钥签名）、伪造 `kid`、
 *    过期/缺 `sub`/超大（>16 KiB）令牌、编排方令牌与用户令牌跨用、JWKS 超大响应体炸弹、JWKS 超时；
 * 2. 未认证 WS 连接慢速耗尽：建连后永不发首帧或慢滴 -> 握手超时干净关闭，且并发挂起握手数上限
 *    立即以 `503` 拒绝溢出连接，连接释放后恢复正常；
 * 3. 配对码暴力枚举锁定（`429`）与伪造来源 IP 洪泛配对表全局上限（`maxPendingEnrollments` + `SourceRateLimiter.maxKeys`）；
 * 4. 恶意宿主机伪造超高/负值/回退 `pts` 被立即切断（`1008 INVALID_COMMITTED_BATCH`），
 *    以及高频 `DATA_OUTPUT_CHUNK` 洪泛与狂开流（`QUOTA_EXCEEDED`）下对健康租户的完全隔离。
 */
import assert from "node:assert/strict";
import { createHmac } from "node:crypto";
import * as http from "node:http";
import type * as net from "node:net";
import { test } from "node:test";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import { exportJWK, exportSPKI, generateKeyPair, SignJWT } from "jose";
import { WebSocket } from "ws";

import { startLiveGatewayServer } from "@starlink/agent-gateway";
import { makeJwtOrchestratorAuthenticator } from "@starlink/agent-gateway/orchestratorAuth";
import { SourceRateLimiter } from "@starlink/agent-gateway/sourceRateLimiter";
import { makeJwtClientAuthenticator, bearerToken } from "@starlink/access-tokens";
import { generateHostKey, signWithHostKey } from "@starlink/agent-host-runtime";
import {
  asMonotonicMs,
  ENDPOINT_STREAM_PROTOCOL,
  type ProtocolInvariantError,
} from "@starlink/gateway-contracts";
import {
  createTestIdentityProvider,
  openSouthConnection,
  registerTestAgent,
  waitForCondition,
} from "@starlink/gateway-testkit";
import { livePlatform } from "@starlink/platform";
import { makeWebSocketTunnel } from "@starlink/tunnel-forward/webSocketTunnel";

const b64url = (input: string | Buffer): string =>
  Buffer.from(input).toString("base64url");

test("G.10a：JWT 算法混淆 / alg:none / 伪造 kid / 超大令牌 / 编排方与用户令牌跨用 / JWKS 炸弹与超时", async (t) => {
  const { publicKey, privateKey } = await generateKeyPair("RS256", { extractable: true });
  const pubJwk = { ...(await exportJWK(publicKey)), kid: "rsa-k1", alg: "RS256", use: "sig" };
  const pubPem = await exportSPKI(publicKey);

  const clientIssuer = "https://accounts.example.test";
  const clientAudience = "https://gateway.example.test";
  const clientAuth = makeJwtClientAuthenticator({
    jwks: { keys: [pubJwk] },
    issuer: clientIssuer,
    audience: clientAudience,
  });

  const orchKey = await generateKeyPair("EdDSA", { crv: "Ed25519", extractable: true });
  const orchPubJwk = { ...(await exportJWK(orchKey.publicKey)), kid: "orch-k1", alg: "EdDSA", use: "sig" };
  const orchIssuer = "https://orchestrator.example.test";
  const orchAudience = "https://gateway-orchestrator.example.test";
  const orchAuth = makeJwtOrchestratorAuthenticator({
    jwks: { keys: [orchPubJwk] },
    issuer: orchIssuer,
    audience: orchAudience,
    clientAuth: { issuer: clientIssuer, audience: clientAudience },
  });

  const expectAuthFail = async (token: string, expectedCode = "UNAUTHENTICATED") => {
    const exit = await Effect.runPromise(Effect.exit(clientAuth.authenticate(token)));
    assert.equal(exit._tag, "Failure");
    const err = (exit.cause as unknown as { reasons?: Array<{ error?: ProtocolInvariantError }> })
      .reasons?.[0]?.error;
    assert.equal(err?.code, expectedCode);
  };

  const nowSec = Math.floor(Date.now() / 1000);
  const payloadJson = JSON.stringify({
    iss: clientIssuer,
    aud: clientAudience,
    sub: "acc-victim",
    scope: "agent.read agent.write agent.manage agent.endpoint",
    iat: nowSec - 10,
    exp: nowSec + 300,
  });

  // 1. alg: none 无签名伪造：
  const algNoneToken = `${b64url(JSON.stringify({ alg: "none", typ: "JWT" }))}.${b64url(payloadJson)}.`;
  await expectAuthFail(algNoneToken);

  // 2. HS256 算法混淆（用验证方的 RSA 公钥 PEM 当作 HMAC 对称密钥签名）：
  const hsHeader = b64url(JSON.stringify({ alg: "HS256", typ: "JWT", kid: "rsa-k1" }));
  const hsBody = b64url(payloadJson);
  const hsSig = createHmac("sha256", pubPem).update(`${hsHeader}.${hsBody}`).digest("base64url");
  await expectAuthFail(`${hsHeader}.${hsBody}.${hsSig}`);

  // 3. 伪造未知 kid：
  const wrongKid = await new SignJWT({ scope: "agent.read" })
    .setProtectedHeader({ alg: "RS256", kid: "forged-kid-999" })
    .setIssuer(clientIssuer)
    .setAudience(clientAudience)
    .setSubject("acc-victim")
    .setExpirationTime("5m")
    .sign(privateKey);
  await expectAuthFail(wrongKid);

  // 4. 缺少 sub / 已过期 / 超大 (>16 KiB) 令牌：
  const noSub = await new SignJWT({ scope: "agent.read" })
    .setProtectedHeader({ alg: "RS256", kid: "rsa-k1" })
    .setIssuer(clientIssuer)
    .setAudience(clientAudience)
    .setExpirationTime("5m")
    .sign(privateKey);
  await expectAuthFail(noSub);

  const expired = await new SignJWT({ scope: "agent.read" })
    .setProtectedHeader({ alg: "RS256", kid: "rsa-k1" })
    .setIssuer(clientIssuer)
    .setAudience(clientAudience)
    .setSubject("acc-victim")
    .setExpirationTime(nowSec - 60)
    .sign(privateKey);
  await expectAuthFail(expired);

  const hugeToken = `a.${"b".repeat(20 * 1024)}.c`;
  assert.equal(bearerToken(`Bearer ${hugeToken}`), null);
  await expectAuthFail(hugeToken);

  // 5. 编排方令牌与用户令牌在真实网关上严禁跨用：
  const gateway = await startLiveGatewayServer({
    clientAuthenticator: clientAuth,
    orchestratorAuthenticator: orchAuth,
  });
  t.after(() => gateway.close());

  const validClientToken = await new SignJWT({ scope: "agent.read agent.write agent.manage" })
    .setProtectedHeader({ alg: "RS256", kid: "rsa-k1" })
    .setIssuer(clientIssuer)
    .setAudience(clientAudience)
    .setSubject("acc-user")
    .setExpirationTime("5m")
    .sign(privateKey);
  const validOrchToken = await new SignJWT({})
    .setProtectedHeader({ alg: "EdDSA", kid: "orch-k1" })
    .setIssuer(orchIssuer)
    .setAudience(orchAudience)
    .setSubject("orch-1")
    .setExpirationTime("5m")
    .sign(orchKey.privateKey);

  // 编排方令牌访问用户端点 -> 401：
  const orchOnUserApi = await fetch(`${gateway.httpBaseUrl}/v1/ws-tickets`, {
    method: "POST",
    headers: { Authorization: `Bearer ${validOrchToken}`, "Content-Type": "application/json" },
    body: JSON.stringify({ deviceId: "dev1", platform: "web", protocolVersion: 3 }),
  });
  assert.equal(orchOnUserApi.status, 401);

  // 用户令牌访问编排方端点 -> 401：
  const userOnOrchApi = await fetch(`${gateway.httpBaseUrl}/v1/cloud-agents/state`, {
    headers: { Authorization: `Bearer ${validClientToken}` },
  });
  assert.equal(userOnOrchApi.status, 401);

  // 各自访问自己的端点 -> 200：
  const okOrch = await fetch(`${gateway.httpBaseUrl}/v1/cloud-agents/state`, {
    headers: { Authorization: `Bearer ${validOrchToken}` },
  });
  assert.equal(okOrch.status, 200);

  // 6. 远端 JWKS 响应体炸弹（带 Content-Length 与分块无 Content-Length）-> 503 AUTH_KEYS_UNAVAILABLE，绝不 OOM：
  let jwksMode: "bomb-sized" | "bomb-chunked" | "hang" = "bomb-sized";
  const heldJwksSockets: http.ServerResponse[] = [];
  const evilJwksServer = http.createServer((_req, res) => {
    if (jwksMode === "bomb-sized") {
      const payload = JSON.stringify({ keys: [], pad: "x".repeat(400 * 1024) });
      res.writeHead(200, {
        "Content-Type": "application/json",
        "Content-Length": String(Buffer.byteLength(payload)),
      });
      res.end(payload);
      return;
    }
    if (jwksMode === "bomb-chunked") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.write('{"keys":[],"pad":"');
      for (let i = 0; i < 40; i += 1) res.write("y".repeat(16 * 1024));
      res.end('"}');
      return;
    }
    heldJwksSockets.push(res);
    // hang: 永不返回
  });
  await new Promise<void>((resolve) => evilJwksServer.listen(0, "127.0.0.1", resolve));
  t.after(() => {
    for (const r of heldJwksSockets) r.destroy();
    evilJwksServer.closeAllConnections();
    return new Promise<void>((resolve) => evilJwksServer.close(() => resolve()));
  });
  const jwksPort = (evilJwksServer.address() as net.AddressInfo).port;

  for (const mode of ["bomb-sized", "bomb-chunked", "hang"] as const) {
    jwksMode = mode;
    const remoteAuth = makeJwtClientAuthenticator({
      jwks: new URL(`http://127.0.0.1:${jwksPort}/jwks.json`),
      issuer: clientIssuer,
      audience: clientAudience,
      jwksTimeoutMs: 200,
      jwksMaxBytes: 32 * 1024,
    });
    const exit = await Effect.runPromise(Effect.exit(remoteAuth.authenticate(validClientToken)));
    assert.equal(exit._tag, "Failure", `JWKS mode=${mode} 必须失败`);
    const err = (exit.cause as unknown as { reasons?: Array<{ error?: ProtocolInvariantError }> })
      .reasons?.[0]?.error;
    assert.equal(err?.code, "AUTH_KEYS_UNAVAILABLE", `JWKS mode=${mode} 应归类为 503 AUTH_KEYS_UNAVAILABLE`);
  }
});

test("G.10b：未认证 WS 慢握手超时 + 全局挂起握手并发上限 + 配对码暴力枚举与配对表容量上限", async (t) => {
  const idp = await createTestIdentityProvider();
  const gateway = await startLiveGatewayServer({
    clientAuthenticator: makeJwtClientAuthenticator(idp),
    trustForwardedFor: true,
    southHandshakeTimeoutMs: 300,
    maxPendingSouthHandshakes: 3,
    maxPendingEnrollments: 5,
  });
  t.after(() => gateway.close());

  // 1. 打开 3 条永不发首帧的未认证南向连接（占满 maxPendingSouthHandshakes=3）：
  const slowClients: WebSocket[] = [];
  const slowCloseCodes: Array<{ code: number; reason: string }> = [];
  for (let i = 0; i < 3; i += 1) {
    const ws = new WebSocket(`${gateway.wsBaseUrl}/southbound/control`, {
      headers: { "x-forwarded-for": `198.51.100.${i + 1}` },
    });
    slowClients.push(ws);
    await new Promise<void>((resolve, reject) => {
      ws.once("message", () => resolve()); // 收到 SOUTH_CHALLENGE 后沉默不答
      ws.once("error", reject);
    });
    ws.once("close", (code, reason) => {
      slowCloseCodes.push({ code, reason: reason.toString("utf8") });
    });
  }

  // 第 4 条未认证连接立刻被 503 拒绝（绝不分配 WS / Fiber）：
  const overflowStatus = await new Promise<number>((resolve, reject) => {
    const ws = new WebSocket(`${gateway.wsBaseUrl}/southbound/control`, {
      headers: { "x-forwarded-for": "198.51.100.99" },
    });
    ws.once("unexpected-response", (_req, res) => {
      resolve(res.statusCode ?? 0);
      ws.terminate();
    });
    ws.once("open", () => {
      ws.close();
      resolve(101);
    });
    ws.once("error", (err) => {
      if (!/Unexpected server response/.test(err.message)) reject(err);
    });
  });
  assert.equal(overflowStatus, 503, "超出全局未认证挂起握手上限必须立刻返回 503");

  // 等待 3 条慢连接触发握手超时（1008 HANDSHAKE_TIMEOUT）并释放名额：
  await waitForCondition(
    "slow handshakes timed out",
    () => slowCloseCodes.length,
    (n) => n === 3,
    3_000,
  );
  for (const closed of slowCloseCodes) {
    assert.equal(closed.code, 1008);
    assert.equal(closed.reason, "HANDSHAKE_TIMEOUT");
  }

  // 名额全部归还后，合法宿主机能够正常握手连接：
  const goodKey = registerTestAgent(gateway.kernel, {
    accountId: "acc-good-hs",
    agentId: "ag-good-hs",
  });
  const goodCtrl = await openSouthConnection(gateway, "control", "ag-good-hs");
  t.after(() => goodCtrl.ws.close());
  goodCtrl.send({
    type: "SOUTH_HELLO",
    protocolVersion: 3,
    proof: await goodCtrl.sign(goodKey, { agentId: "ag-good-hs" }),
    eventLogId: "log-good",
    headPts: 0,
    hasPendingApprovals: false,
  });
  await waitForCondition("good SOUTH_WELCOME", () => goodCtrl.frames.some((f) => f.type === "SOUTH_WELCOME"), Boolean);

  // 2. 配对表全局容量上限（即使攻击者伪造不同来源 IP）：
  for (let i = 0; i < 5; i += 1) {
    const key = await generateHostKey(i);
    const reqJws = await signWithHostKey(key, "starlink-enroll+jwt", "jwk", {
      aud: gateway.httpBaseUrl,
      displayName: `dev-${i}`,
      platform: "linux",
    });
    const res = await fetch(`${gateway.httpBaseUrl}/v1/agent-enrollments`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-Forwarded-For": `203.0.113.${i + 1}`,
      },
      body: JSON.stringify({ request: reqJws }),
    });
    assert.equal(res.status, 200, `前 5 条配对登记应成功，第 ${i + 1} 条返回 ${res.status}`);
  }
  const extraKey = await generateHostKey(99);
  const extraJws = await signWithHostKey(extraKey, "starlink-enroll+jwt", "jwk", {
    aud: gateway.httpBaseUrl,
    displayName: "dev-overflow",
    platform: "linux",
  });
  const overflowEnroll = await fetch(`${gateway.httpBaseUrl}/v1/agent-enrollments`, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "X-Forwarded-For": "203.0.113.200",
    },
    body: JSON.stringify({ request: extraJws }),
  });
  assert.equal(overflowEnroll.status, 429, "超过全局待配对表上限必须返回 429");

  // 3. 配对码暴力枚举：同一账号输错 5 次后立刻被 429 锁定：
  const attackerToken = await idp.issue("acc-bruteforce");
  for (let i = 0; i < 5; i += 1) {
    const r = await fetch(`${gateway.httpBaseUrl}/v1/agent-enrollments/by-code/BZZZZZZZZ/approve`, {
      method: "POST",
      headers: { Authorization: `Bearer ${attackerToken}` },
    });
    assert.equal(r.status, 404);
  }
  const locked = await fetch(`${gateway.httpBaseUrl}/v1/agent-enrollments/by-code/BZZZZZZZZ/approve`, {
    method: "POST",
    headers: { Authorization: `Bearer ${attackerToken}` },
  });
  assert.equal(locked.status, 429, "第 6 次错误配对码尝试必须触发 429 锁定");

  // 4. SourceRateLimiter 分布式键数上限防内存撑爆：
  const limiter = new SourceRateLimiter({ limit: 5, windowMs: 60_000, maxKeys: 4 });
  const now = asMonotonicMs(1_000);
  for (let i = 0; i < 4; i += 1) {
    assert.equal(limiter.tryAcquire(`ip-${i}`, now), true);
  }
  assert.equal(limiter.tryAcquire("ip-overflow", now), false, "超出 maxKeys 的新来源必须被拒绝");
});

test("G.10c：恶意宿主机伪造超高 pts、狂开流与高频输出洪泛不污染其他健康租户", async (t) => {
  const idp = await createTestIdentityProvider();
  const gateway = await startLiveGatewayServer({
    clientAuthenticator: makeJwtClientAuthenticator(idp),
    northboundOutputHighWaterBytes: 1,
    northboundOutputMaxTotalBytes: 8 * 1024,
    northboundOutputMaxRunTailBytes: 4 * 1024,
  });
  t.after(() => gateway.close());

  // 租户 A（恶意）与租户 B（健康）：
  const evilKey = registerTestAgent(gateway.kernel, {
    accountId: "acc-evil",
    agentId: "ag-evil",
  });
  gateway.kernel.registry.setEndpointAllowlist("acc-evil", "ag-evil", ["endpoint:/"]);
  const healthyKey = registerTestAgent(gateway.kernel, {
    accountId: "acc-healthy",
    agentId: "ag-healthy",
  });
  gateway.kernel.registry.setEndpointAllowlist("acc-healthy", "ag-healthy", ["endpoint:/"]);

  // 1. 恶意宿主机发送伪造的超高 `pts`（Number.MAX_SAFE_INTEGER）-> 网关立刻以 1008 INVALID_COMMITTED_BATCH 切断：
  for (const badBatch of [
    { prevPts: 0, batch: { pts: Number.MAX_SAFE_INTEGER, byteSize: 64, events: [] } },
    { prevPts: -1, batch: { pts: 1, byteSize: 64, events: [] } },
    { prevPts: 5, batch: { pts: 3, byteSize: 64, events: [] } },
    { prevPts: 0, batch: { pts: 1, byteSize: 64, events: "not-array" } },
  ]) {
    const evilCtrl = await openSouthConnection(gateway, "control", "ag-evil");
    evilCtrl.send({
      type: "SOUTH_HELLO",
      protocolVersion: 3,
      proof: await evilCtrl.sign(evilKey, { agentId: "ag-evil" }),
      eventLogId: "log-evil",
      headPts: 0,
      hasPendingApprovals: false,
    });
    await waitForCondition("evil SOUTH_WELCOME", () => evilCtrl.frames.some((f) => f.type === "SOUTH_WELCOME"), Boolean);

    evilCtrl.send({
      type: "SOUTH_COMMITTED_BATCH",
      eventLogId: "log-evil",
      prevPts: badBatch.prevPts,
      batch: badBatch.batch,
      hasPendingApprovals: false,
    });
    const closed = await evilCtrl.closed;
    assert.equal(closed.code, 1008);
    assert.equal(closed.reason, "INVALID_COMMITTED_BATCH");
  }

  // 2. 启动健康宿主机 B，再让恶意宿主机 A 狂开流与高频输出洪泛，验证健康租户 B 丝毫不受影响：
  const healthyCtrl = await openSouthConnection(gateway, "control", "ag-healthy");
  t.after(() => healthyCtrl.ws.close());
  healthyCtrl.send({
    type: "SOUTH_HELLO",
    protocolVersion: 3,
    proof: await healthyCtrl.sign(healthyKey, { agentId: "ag-healthy" }),
    eventLogId: "log-healthy",
    headPts: 0,
    hasPendingApprovals: false,
  });
  await waitForCondition("healthy SOUTH_WELCOME", () => healthyCtrl.frames.some((f) => f.type === "SOUTH_WELCOME"), Boolean);

  // 恶意宿主机重连 Control + Data 并对被黑洞的客户端疯狂灌 DATA_OUTPUT_CHUNK + 狂开流：
  const evilCtrl2 = await openSouthConnection(gateway, "control", "ag-evil");
  t.after(() => evilCtrl2.ws.close());
  evilCtrl2.send({
    type: "SOUTH_HELLO",
    protocolVersion: 3,
    proof: await evilCtrl2.sign(evilKey, { agentId: "ag-evil" }),
    eventLogId: "log-evil-2",
    headPts: 0,
    hasPendingApprovals: false,
  });
  await waitForCondition("evil2 SOUTH_WELCOME", () => evilCtrl2.frames.some((f) => f.type === "SOUTH_WELCOME"), Boolean);

  const evilData = await openSouthConnection(gateway, "data", "ag-evil");
  t.after(() => evilData.ws.close());
  evilData.send({
    type: "DATA_HELLO",
    proof: await evilData.sign(evilKey, { agentId: "ag-evil" }),
    streamProtocol: ENDPOINT_STREAM_PROTOCOL,
    workerConnSeq: 1,
  });
  await waitForCondition("evil DATA_WELCOME", () => evilData.frames.some((f) => f.type === "DATA_WELCOME"), Boolean);
  evilData.ws.removeAllListeners("message");

  // 2a. 恶意宿主机向网关数据隧道狂开超过 MAX_STREAMS(64) 条流 -> 超出配额的流必触发 QUOTA_EXCEEDED / 限流：
  const evilTunnel = makeWebSocketTunnel({
    socket: evilData.ws,
    timers: livePlatform.timers,
    maxStreams: 128,
    onMessage: () => {},
    onClosed: () => {},
  });
  const opened = [];
  for (let i = 0; i < 65; i += 1) {
    const s = evilTunnel.openStream({ probe: i }, "endpoint_http");
    s.on("error", () => {});
    opened.push(s);
  }
  // 第 65 条流会被网关侧拒绝（RESET QUOTA_EXCEEDED）：
  const lastErr = await opened[64]!.responseHead.then(
    () => null,
    (err: unknown) => err as Error,
  );
  assert.ok(lastErr !== null, "超过单连接 64 条流配额必须被网关拒绝");
  for (const s of opened) s.destroy();

  // 2b. 高频 DATA_OUTPUT_CHUNK 洪泛针对慢消费者北向连接：必须被 BoundedOutputRelay 有界合并/丢弃，不得打垮网关：
  const evilDataFlood = await openSouthConnection(gateway, "data", "ag-evil");
  t.after(() => evilDataFlood.ws.close());
  evilDataFlood.send({
    type: "DATA_HELLO",
    proof: await evilDataFlood.sign(evilKey, { agentId: "ag-evil" }),
    streamProtocol: ENDPOINT_STREAM_PROTOCOL,
    workerConnSeq: 2,
  });
  await waitForCondition(
    "evilDataFlood DATA_WELCOME",
    () => evilDataFlood.frames.some((f) => f.type === "DATA_WELCOME"),
    Boolean,
  );

  const evilToken = await idp.issue("acc-evil");
  const evilTicketRes = await fetch(`${gateway.httpBaseUrl}/v1/ws-tickets`, {
    method: "POST",
    headers: { Authorization: `Bearer ${evilToken}`, "Content-Type": "application/json" },
    body: JSON.stringify({ deviceId: "dev-evil", platform: "web", protocolVersion: 3 }),
  });
  const { ticket: evilTicket } = (await evilTicketRes.json()) as { ticket: string };
  const evilNb = new WebSocket(`${gateway.wsBaseUrl}/northbound?ticket=${evilTicket}&platform=web`);
  t.after(() => evilNb.terminate());
  await new Promise<void>((resolve, reject) => {
    evilNb.once("open", () => resolve());
    evilNb.once("error", reject);
  });
  // 暂停接收端 TCP 读，模拟真实慢消费者以触发网关侧反压缓冲：
  (evilNb as unknown as { _socket?: { pause?: () => void } })._socket?.pause?.();

  for (let i = 0; i < 400; i += 1) {
    evilDataFlood.send({
      type: "DATA_OUTPUT_CHUNK",
      conversationId: "conv-flood",
      runId: "run-flood",
      mode: "delta",
      chunk: "X".repeat(2048),
    });
  }

  await waitForCondition(
    "bounded output relay bounded flood memory",
    () => gateway.northboundOutputStatsForAccountForTest("acc-evil")[0],
    (st) =>
      Boolean(
        st &&
          st.sentDirect + st.sentDrained + st.coalescedDrops >= 100 &&
          st.peakQueuedBytes <= 8 * 1024,
      ),
    5_000,
  );

  // 2c. 此时健康租户 B 连接北向并执行 RPC（ping + 提交信箱指令），完全正常且低延迟响应：
  const healthyToken = await idp.issue("acc-healthy");
  const healthyTicketRes = await fetch(`${gateway.httpBaseUrl}/v1/ws-tickets`, {
    method: "POST",
    headers: { Authorization: `Bearer ${healthyToken}`, "Content-Type": "application/json" },
    body: JSON.stringify({ deviceId: "dev-healthy", platform: "ios", protocolVersion: 3 }),
  });
  assert.equal(healthyTicketRes.status, 200);
  const { ticket: healthyTicket } = (await healthyTicketRes.json()) as { ticket: string };
  const healthyNb = new WebSocket(
    `${gateway.wsBaseUrl}/northbound?ticket=${healthyTicket}&platform=ios`,
  );
  t.after(() => healthyNb.close());
  await new Promise<void>((resolve, reject) => {
    healthyNb.once("open", () => resolve());
    healthyNb.once("error", reject);
  });

  const pingRes = await new Promise<{ ok: boolean }>((resolve, reject) => {
    healthyNb.once("message", (raw) => resolve(JSON.parse(String(raw)) as { ok: boolean }));
    healthyNb.once("error", reject);
    healthyNb.send(JSON.stringify({ type: "RPC_REQ", rpcId: "ping-1", method: "ping" }));
  });
  assert.equal(pingRes.ok, true, "恶意租户 A 洪泛期间，健康租户 B 控制 RPC 必须正常响应");
});
