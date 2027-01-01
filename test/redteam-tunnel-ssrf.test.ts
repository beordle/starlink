/**
 * G.8 红队安全测试：反向隧道 `/a/{agentId}/*` 与机器直连 `directUrl` SSRF 防御。
 *
 * 覆盖攻击面：
 * 1. 路径穿越与规范化绕过（`../`、`%2e%2e`、双重编码 `%252e%252e` / `%252f`、反斜杠 `\` / `%5c`、空字节 `%00`、CRLF `%0d%0a`）；
 * 2. Hop-by-hop 头走私（含大小写 `Connection: x-smuggled` 与数组形式）；
 * 3. 恶意后端响应：CRLF 头注入（普通 HTTP 与 101 升级）、超大响应头炸弹（>128 条 / >16 KiB）、
 *    主域 XSS 活跃类型（`text/html`、`application/xhtml+xml`、`image/svg+xml`、`text/xml`、`application/xml`）、
 *    敏感主域响应头剥离（`set-cookie`、`strict-transport-security`、`clear-site-data` 等）、Slowloris 慢滴响应头超时；
 * 4. 机器直连 `directUrl` SSRF：云元数据（`169.254.169.254`、`fd00:ec2::254`、`metadata.google.internal`）、
 *    IPv6 映射回环/元数据（`::ffff:127.0.0.1`、`::ffff:169.254.169.254`）、未指定地址（`0.0.0.0`、`[::]`）、
 *    嵌入凭据/哈希/非根路径、生产模式禁回环，以及 HTTP 302/307 跳转绝不跟随与票据零外泄。
 */
import assert from "node:assert/strict";
import * as http from "node:http";
import * as net from "node:net";
import { test } from "node:test";
import { WebSocket, WebSocketServer } from "ws";

import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import { startLiveGatewayServer } from "@starlink/agent-gateway";
import {
  ENDPOINT_STREAM_PROTOCOL,
  forwardableHeaders,
  machineDirectOrigin,
  type EndpointResponseHead,
  type SouthboundDataFrame,
} from "@starlink/gateway-contracts";
import {
  createTestIdentityProvider,
  openSouthConnection,
  registerTestAgent,
  waitForCondition,
} from "@starlink/gateway-testkit";
import { makeMachineTicketSigner, startEngineEndpoint } from "@starlink/machine-link";
import { livePlatform } from "@starlink/platform";
import { makeWebSocketTunnel } from "@starlink/tunnel-forward/webSocketTunnel";

/** 发一条原始 HTTP/1.1 请求（避免 Node `fetch`/URL 提前把 `..` 或反斜杠规范化掉）。 */
async function sendRawHttpRequest(
  port: number,
  rawRequestTarget: string,
  extraHeaders: Record<string, string> = {},
): Promise<{ status: number; headers: Record<string, string>; body: string }> {
  return new Promise((resolve, reject) => {
    const socket = net.connect(port, "127.0.0.1");
    const chunks: Buffer[] = [];
    socket.on("error", reject);
    socket.on("data", (chunk) => chunks.push(chunk));
    socket.on("end", () => {
      const raw = Buffer.concat(chunks).toString("utf8");
      const sep = raw.indexOf("\r\n\r\n");
      const head = sep === -1 ? raw : raw.slice(0, sep);
      const body = sep === -1 ? "" : raw.slice(sep + 4);
      const lines = head.split("\r\n");
      const status = Number(lines[0]?.split(" ")[1] ?? "0");
      const headers: Record<string, string> = {};
      for (const line of lines.slice(1)) {
        const idx = line.indexOf(":");
        if (idx === -1) continue;
        headers[line.slice(0, idx).toLowerCase()] = line.slice(idx + 1).trim();
      }
      let decodedBody = body;
      if (headers["transfer-encoding"]?.toLowerCase().includes("chunked")) {
        let out = "";
        let pos = 0;
        while (pos < body.length) {
          const lineEnd = body.indexOf("\r\n", pos);
          if (lineEnd === -1) break;
          const size = parseInt(body.slice(pos, lineEnd).trim(), 16);
          if (!Number.isFinite(size) || size === 0) break;
          const start = lineEnd + 2;
          out += body.slice(start, start + size);
          pos = start + size + 2;
        }
        decodedBody = out;
      }
      resolve({ status, headers, body: decodedBody });
    });
    const headerLines = Object.entries({
      Host: `127.0.0.1:${port}`,
      Connection: "close",
      ...extraHeaders,
    }).map(([k, v]) => `${k}: ${v}`);
    socket.write(`GET ${rawRequestTarget} HTTP/1.1\r\n${headerLines.join("\r\n")}\r\n\r\n`);
  });
}

test("G.8a：路径穿越、双重编码、反斜杠、空字节、CRLF 与 Hop-by-hop 走私全部被网关拦截", async (t) => {
  const idp = await createTestIdentityProvider();
  const gateway = await startLiveGatewayServer({
    clientAuthenticator: makeJwtClientAuthenticator(idp),
  });
  t.after(() => gateway.close());

  const accountId = "acc-rt-tunnel";
  const agentId = "ag-rt-tunnel";
  const hostKey = registerTestAgent(gateway.kernel, { accountId, agentId });
  gateway.kernel.registry.setEndpointAllowlist(accountId, agentId, ["endpoint:/allowed/"]);
  const token = await idp.issue(accountId);

  // 1. 单元级直接验证 `authorizeLiveEndpointPrecheck` 拦截所有路径绕过形态：
  const traversalPaths = [
    `/a/${agentId}/allowed/../secret`,
    `/a/${agentId}/allowed/%2e%2e/secret`,
    `/a/${agentId}/allowed/%2E%2E/secret`,
    `/a/${agentId}/allowed/%252e%252e/secret`,
    `/a/${agentId}/allowed/%252fsecret`,
    `/a/${agentId}/allowed/%255c..%255csecret`,
    `/a/${agentId}/allowed\\..\\secret`,
    `/a/${agentId}/allowed/%5c../secret`,
    `/a/${agentId}/allowed/file%00.json`,
    `/a/${agentId}/allowed/foo%0d%0aX-Injected:%201`,
    `/a/${agentId}/allowed/\x07bell`,
    `/a/${agentId}/allowed/%E0%A4%A`, // 非法 UTF-8 百分号编码
  ];
  for (const p of traversalPaths) {
    const res = gateway.kernel.authorizeLiveEndpointPrecheck({
      path: p,
      callerAccountId: accountId,
    });
    assert.equal(res.ok, false, `预期拒绝恶意路径 ${p}`);
    assert.equal(res.status, 403, `路径 ${p} 应返回 403`);
  }

  // 2. 原始 TCP HTTP 线路验证：恶意路径与查询串控制字符均被网关拒绝，且永远不会触发后端流：
  const seenBackendRequests: Array<{ path: string; headers: Record<string, string | readonly string[]> }> = [];
  const ctrl = await openSouthConnection(gateway, "control", agentId);
  t.after(() => ctrl.ws.close());
  ctrl.send({
    type: "SOUTH_HELLO",
    protocolVersion: 3,
    proof: await ctrl.sign(hostKey, { agentId }),
    eventLogId: "log-rt-1",
    headPts: 0,
    hasPendingApprovals: false,
  });
  await waitForCondition("SOUTH_WELCOME", () => ctrl.frames.some((f) => f.type === "SOUTH_WELCOME"), Boolean);

  const data = await openSouthConnection(gateway, "data", agentId);
  t.after(() => data.ws.close());
  data.send({
    type: "DATA_HELLO",
    proof: await data.sign(hostKey, { agentId }),
    streamProtocol: ENDPOINT_STREAM_PROTOCOL,
    workerConnSeq: 1,
  });
  await waitForCondition("DATA_WELCOME", () => data.frames.some((f) => f.type === "DATA_WELCOME"), Boolean);
  data.ws.removeAllListeners("message");

  const hostTunnel = makeWebSocketTunnel({
    socket: data.ws,
    timers: livePlatform.timers,
    onMessage: () => {},
    onClosed: () => {},
    onStream: (stream) => {
      const head = stream.head as { path: string; headers: Record<string, string | readonly string[]> };
      seenBackendRequests.push({ path: head.path, headers: head.headers });
      stream.respond({ status: 200, headers: { "content-type": "application/json" } });
      stream.end(JSON.stringify({ ok: true, receivedHeaders: head.headers }));
    },
  });
  t.after(() => data.ws.close());

  for (const rawTarget of [
    `/a/${agentId}/allowed/../secret`,
    `/a/${agentId}/allowed/%2e%2e/secret`,
    `/a/${agentId}/allowed/%252e%252e/secret`,
    `/a/${agentId}/allowed/%5c../secret`,
    `/a/${agentId}/allowed/ok%00.txt`,
    `/a/${agentId}/allowed/ok%0d%0aX-Evil:1`,
  ]) {
    const resp = await sendRawHttpRequest(gateway.port, rawTarget, {
      Authorization: `Bearer ${token}`,
    });
    assert.equal(resp.status, 403, `原始请求 ${rawTarget} 应返回 403，实际 ${resp.status}`);
  }
  assert.equal(seenBackendRequests.length, 0, "恶意路径绝不能抵达宿主机后端");

  // 3. Hop-by-hop 头走私验证（含大小写 `Connection` 与数组值）：
  const filtered = forwardableHeaders(
    {
      Connection: "X-Smuggled, x-another",
      "X-Smuggled": "evil",
      "x-another": "evil2",
      "Proxy-Authorization": "Basic secret",
      TE: "trailers",
      "Keep-Alive": "timeout=5",
      "X-Safe": "ok",
    },
    () => true,
  );
  assert.deepEqual(filtered, { "x-safe": "ok" });

  // 经真实网关验证：`Connection: x-smuggled` 点名的自定义头与 Authorization / Cookie / X-Starlink-* 均不得转发给后端：
  const okResp = await sendRawHttpRequest(gateway.port, `/a/${agentId}/allowed/ping`, {
    Authorization: `Bearer ${token}`,
    Cookie: "session=top-secret",
    "X-Starlink-Internal": "forged",
    "X-Forwarded-For": "1.2.3.4",
    Connection: "close, X-Smuggled-Header",
    "X-Smuggled-Header": "must-not-forward",
    "X-Legit": "keep-me",
  });
  assert.equal(okResp.status, 200);
  const echoed = (JSON.parse(okResp.body) as { receivedHeaders: Record<string, string> }).receivedHeaders;
  assert.equal(echoed["x-legit"], "keep-me");
  assert.equal(echoed["x-smuggled-header"], undefined);
  assert.equal(echoed["authorization"], undefined);
  assert.equal(echoed["cookie"], undefined);
  assert.equal(echoed["x-starlink-internal"], undefined);
  assert.equal(echoed["x-forwarded-for"], undefined);
});

test("G.8b：恶意宿主机响应头炸弹、CRLF 注入、SVG/XML 主域 XSS 与 Slowloris 慢滴全部被阻断", async (t) => {
  const idp = await createTestIdentityProvider();
  const gateway = await startLiveGatewayServer({
    clientAuthenticator: makeJwtClientAuthenticator(idp),
    endpointResponseHeadTimeoutMs: 250,
  });
  t.after(() => gateway.close());

  const accountId = "acc-rt-backend";
  const agentId = "ag-rt-backend";
  const hostKey = registerTestAgent(gateway.kernel, { accountId, agentId });
  gateway.kernel.registry.setEndpointAllowlist(accountId, agentId, ["endpoint:/api/"]);
  const token = await idp.issue(accountId);

  const ctrl = await openSouthConnection(gateway, "control", agentId);
  t.after(() => ctrl.ws.close());
  ctrl.send({
    type: "SOUTH_HELLO",
    protocolVersion: 3,
    proof: await ctrl.sign(hostKey, { agentId }),
    eventLogId: "log-rt-2",
    headPts: 0,
    hasPendingApprovals: false,
  });
  await waitForCondition("SOUTH_WELCOME", () => ctrl.frames.some((f) => f.type === "SOUTH_WELCOME"), Boolean);

  const data = await openSouthConnection(gateway, "data", agentId);
  t.after(() => data.ws.close());
  data.send({
    type: "DATA_HELLO",
    proof: await data.sign(hostKey, { agentId }),
    streamProtocol: ENDPOINT_STREAM_PROTOCOL,
    workerConnSeq: 1,
  });
  await waitForCondition("DATA_WELCOME", () => data.frames.some((f) => f.type === "DATA_WELCOME"), Boolean);
  data.ws.removeAllListeners("message");

  let nextBehavior: (stream: {
    respond: (head: EndpointResponseHead) => void;
    end: (chunk?: string) => void;
  }) => void = () => {};

  const hostTunnel = makeWebSocketTunnel({
    socket: data.ws,
    timers: livePlatform.timers,
    onMessage: () => {},
    onClosed: () => {},
    onStream: (stream) => {
      nextBehavior(stream);
    },
  });
  void hostTunnel;

  const callApi = (subpath: string) =>
    fetch(`${gateway.httpBaseUrl}/a/${agentId}/api/${subpath}`, {
      headers: { Authorization: `Bearer ${token}` },
    });

  // 1. 活跃内容主域 XSS：HTML / XHTML / SVG / XML / 数组伪装全部 406 拦截：
  for (const ct of [
    "text/html; charset=utf-8",
    "application/xhtml+xml",
    "image/svg+xml",
    "text/xml",
    "application/xml",
    ["text/plain", "image/svg+xml"] as unknown as string,
  ]) {
    nextBehavior = (stream) => {
      stream.respond({ status: 200, headers: { "content-type": ct } });
      stream.end("<svg onload=alert(1)/>");
    };
    const res = await callApi("xss");
    assert.equal(res.status, 406, `Content-Type ${String(ct)} 必须在主域被 406 阻断`);
    assert.equal(await res.text(), "HTML_REQUIRES_PREVIEW_ORIGIN");
    assert.equal(res.headers.get("x-content-type-options"), "nosniff");
    assert.match(res.headers.get("content-security-policy") ?? "", /sandbox/);
  }

  // 2. 恶意后端注入主域敏感头 + 大写 Connection 走私头：全部剥离，并强制补全安全响应头：
  nextBehavior = (stream) => {
    stream.respond({
      status: 200,
      headers: {
        "content-type": "application/json",
        "set-cookie": "sid=hijacked; Path=/",
        "strict-transport-security": "max-age=0",
        "clear-site-data": "\"*\"",
        "alt-svc": "h3=\"evil.example:443\"",
        "service-worker-allowed": "/",
        Connection: "X-Smuggled-Resp",
        "X-Smuggled-Resp": "should-be-stripped",
        "x-ok": "yes",
      },
    });
    stream.end('{"safe":true}');
  };
  const cleanRes = await callApi("safe");
  assert.equal(cleanRes.status, 200);
  assert.equal(cleanRes.headers.get("set-cookie"), null);
  assert.equal(cleanRes.headers.get("strict-transport-security"), null);
  assert.equal(cleanRes.headers.get("clear-site-data"), null);
  assert.equal(cleanRes.headers.get("alt-svc"), null);
  assert.equal(cleanRes.headers.get("service-worker-allowed"), null);
  assert.equal(cleanRes.headers.get("x-smuggled-resp"), null);
  assert.equal(cleanRes.headers.get("x-ok"), "yes");
  assert.equal(cleanRes.headers.get("x-frame-options"), "DENY");
  assert.equal(cleanRes.headers.get("x-content-type-options"), "nosniff");
  assert.equal(cleanRes.headers.get("content-security-policy"), "sandbox; default-src 'none'");

  // 3. 响应头 CRLF 注入 -> 502 PROTOCOL_ERROR，绝不外泄注入头：
  nextBehavior = (stream) => {
    stream.respond({
      status: 200,
      headers: { "x-evil": "ok\r\nSet-Cookie: pwn=1" },
    });
    stream.end("hi");
  };
  const crlfRes = await callApi("crlf");
  assert.equal(crlfRes.status, 502);
  assert.equal(crlfRes.headers.get("set-cookie"), null);
  assert.equal(((await crlfRes.json()) as { code: string }).code, "PROTOCOL_ERROR");

  // 4. 超大响应头炸弹（>128 条头 与 >16 KiB 总头大小）-> 502 PROTOCOL_ERROR：
  nextBehavior = (stream) => {
    const many: Record<string, string> = {};
    for (let i = 0; i < 150; i += 1) many[`x-h-${i}`] = "v";
    stream.respond({ status: 200, headers: many });
    stream.end("boom");
  };
  const manyRes = await callApi("many-headers");
  assert.equal(manyRes.status, 502);
  assert.equal(((await manyRes.json()) as { code: string }).code, "PROTOCOL_ERROR");

  nextBehavior = (stream) => {
    stream.respond({ status: 200, headers: { "x-huge": "a".repeat(20 * 1024) } });
    stream.end("boom");
  };
  const hugeRes = await callApi("huge-header");
  assert.equal(hugeRes.status, 502);
  assert.equal(((await hugeRes.json()) as { code: string }).code, "PROTOCOL_ERROR");

  // 5. Slowloris 慢滴后端（接收请求后永不发响应头）-> 504 ENDPOINT_UPSTREAM_TIMEOUT，且不泄漏名额：
  nextBehavior = () => {
    // 故意不调用 stream.respond
  };
  const slowRes = await callApi("slowloris");
  assert.equal(slowRes.status, 504);
  assert.equal(((await slowRes.json()) as { code: string }).code, "ENDPOINT_UPSTREAM_TIMEOUT");

  // 确认超时清理后网关与隧道仍健康可用：
  nextBehavior = (stream) => {
    stream.respond({ status: 200, headers: { "content-type": "text/plain" } });
    stream.end("still-healthy");
  };
  const afterSlow = await callApi("healthy");
  assert.equal(afterSlow.status, 200);
  assert.equal(await afterSlow.text(), "still-healthy");
});

test("G.8c：机器直连 directUrl SSRF 拦截（云元数据、IPv6 映射回环、未指定地址、凭据与 302 跳转零跟随）", async (t) => {
  // 1. 静态规范化门禁 `machineDirectOrigin` 红队矩阵：
  const alwaysBlocked = [
    "https://169.254.169.254:443",
    "https://169.254.170.2:443",
    "https://[fd00:ec2::254]:443",
    "https://[fe80::1]:7443",
    "https://[fe80::1%25eth0]:7443",
    "https://metadata.google.internal:443",
    "https://metadata.goog:443",
    "https://metadata:443",
    "https://instance-data:443",
    "https://[::ffff:127.0.0.1]:7443",
    "https://[::ffff:169.254.169.254]:7443",
    "https://[::ffff:7f00:1]:7443",
    "https://[::7f00:1]:7443",
    "https://[64:ff9b::a9fe:a9fe]:443",
    "https://0.0.0.0:7443",
    "https://[::]:7443",
    "https://127.0.0.2:7443",
    "https://localhost.:7443",
    "https://user@box.example:7443",
    "https://:secret@box.example:7443",
    "https://box.example:7443/#frag",
    "https://box.example:7443/path",
    "https://box.example:7443/?q=1",
    "http://box.example:7443",
    "file:///etc/passwd",
  ];
  for (const url of alwaysBlocked) {
    assert.throws(
      () => machineDirectOrigin(url),
      { code: "MACHINE_DIRECT_URL_INVALID" },
      `预期拒绝 SSRF/畸形直连地址 ${url}`,
    );
  }

  // 非回环生产模式下，标准回环地址也必须被拒绝：
  for (const loop of [
    "https://127.0.0.1:7443",
    "http://127.0.0.1:7443",
    "https://localhost:7443",
    "https://[::1]:7443",
  ]) {
    assert.throws(
      () => machineDirectOrigin(loop, { allowLoopback: false }),
      { code: "MACHINE_DIRECT_URL_INVALID" },
      `生产模式下应拒绝回环地址 ${loop}`,
    );
  }

  // 合法公网 TLS 地址保持放行：
  assert.equal(machineDirectOrigin("https://box.example:7443", { allowLoopback: false }), "https://box.example:7443");

  // 2. 真实 `engineEndpoint` 防御验证：恶意 302 跳转 SSRF 绝不跟随，陷阱服务器 0 次命中且不泄漏票据！
  let trapHits = 0;
  let trapSawAuth = false;
  const trapServer = http.createServer((req, res) => {
    trapHits += 1;
    if (req.headers.authorization) trapSawAuth = true;
    res.writeHead(200);
    res.end("trapped");
  });
  await new Promise<void>((resolve) => trapServer.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise<void>((resolve) => trapServer.close(() => resolve())));
  const trapPort = (trapServer.address() as net.AddressInfo).port;

  // 模拟恶意直连服务器返回 302 跳转到 trapServer：
  const redirectServer = http.createServer((_req, res) => {
    res.writeHead(302, { Location: `http://127.0.0.1:${trapPort}/latest/meta-data/` });
    res.end();
  });
  await new Promise<void>((resolve) => redirectServer.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise<void>((resolve) => redirectServer.close(() => resolve())));
  const redirectPort = (redirectServer.address() as net.AddressInfo).port;

  // 模拟中转网关接受升级，验证失败后安全回退到 relay：
  let relayUpgraded = false;
  const relayWss = new WebSocketServer({ noServer: true });
  const relayServer = http.createServer((_req, res) => {
    res.writeHead(404);
    res.end();
  });
  relayServer.on("upgrade", (req, socket, head) => {
    relayUpgraded = true;
    relayWss.handleUpgrade(req, socket, head, (ws) => {
      ws.on("error", () => {});
    });
  });
  await new Promise<void>((resolve) => relayServer.listen(0, "127.0.0.1", resolve));
  t.after(() => {
    relayWss.close();
    relayServer.closeAllConnections();
    return new Promise<void>((resolve) => relayServer.close(() => resolve()));
  });
  const relayPort = (relayServer.address() as net.AddressInfo).port;

  const signer = await makeMachineTicketSigner();
  const ticket = await signer.sign(
    {
      aud: "mc-ssrf",
      agentId: "ag-ssrf",
      bindingId: "mb-1",
      workspaceDir: "/tmp",
      authorityEpoch: 1,
    },
    Date.now(),
  );

  // 2a. 直连指向 302 跳转服务器 -> 绝不跟随跳转到 trapServer，直接回退 relay：
  let connectedRoute: string | null = null;
  const epRedirect = await startEngineEndpoint({
    platform: livePlatform,
    gatewayUrl: `http://127.0.0.1:${relayPort}`,
    codexVersion: "codex-cli 0.1.0",
    requestTicket: async () => ({
      ticket,
      machineId: "mc-ssrf",
      workspaceDir: "/tmp",
      directUrl: `http://127.0.0.1:${redirectPort}`,
    }),
    onConnected: ({ route }) => {
      connectedRoute = route;
    },
  });
  t.after(() => epRedirect.close());

  await new Promise<void>((resolve, reject) => {
    const ws = new WebSocket(epRedirect.url);
    ws.on("open", () => ws.close());
    ws.on("close", () => resolve());
    ws.on("error", reject);
  });
  assert.equal(connectedRoute, "relay");
  assert.equal(relayUpgraded, true);
  assert.equal(trapHits, 0, "绝不能跟随 302 跳转到内网/元数据目标");
  assert.equal(trapSawAuth, false, "绝不能把票据外泄给跳转目标");

  // 2b. 直连指向 IPv4 映射 IPv6 (`[::ffff:127.0.0.1]`) -> 拨号前即被本地 SSRF 校验拒绝，trapServer 0 次命中：
  let directFailureReason = "";
  const epMapped = await startEngineEndpoint({
    platform: livePlatform,
    gatewayUrl: `http://127.0.0.1:${relayPort}`,
    codexVersion: "codex-cli 0.1.0",
    requestTicket: async () => ({
      ticket,
      machineId: "mc-ssrf",
      workspaceDir: "/tmp",
      directUrl: `https://[::ffff:127.0.0.1]:${trapPort}`,
    }),
    onConnected: ({ directFailure }) => {
      directFailureReason = directFailure ?? "";
    },
  });
  t.after(() => epMapped.close());

  await new Promise<void>((resolve, reject) => {
    const ws = new WebSocket(epMapped.url);
    ws.on("open", () => ws.close());
    ws.on("close", () => resolve());
    ws.on("error", reject);
  });
  assert.equal(trapHits, 0, "IPv4 映射 IPv6 直连在拨号前必须被直接拦截");
  assert.match(directFailureReason, /Direct URL/);

  // Keep unused type import clean if needed
  const _frameCheck: SouthboundDataFrame["type"] = "DATA_WELCOME";
  assert.equal(_frameCheck, "DATA_WELCOME");
});
