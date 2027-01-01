/**
 * 规范 §9.6：经隧道访问 Agent 机器上的 HTTP 服务，边收边转。
 * 真实的网关、宿主机与本机 HTTP 服务；背压与断开的交错见 `tunnel-transport.property.test.ts`。
 */
import assert from "node:assert/strict";
import { createHash, randomBytes } from "node:crypto";
import { once } from "node:events";
import * as http from "node:http";
import type { AddressInfo, Socket } from "node:net";
import * as os from "node:os";
import { after, before, beforeEach, test } from "node:test";
import { WebSocket, WebSocketServer } from "ws";

import { startLiveGatewayServer, type LiveGatewayServerHandle } from "@starlink/agent-gateway";
import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import type { AgentHostDaemonHandle } from "@starlink/agent-host-runtime";
import {
  createTestIdentityProvider,
  openSouthConnection,
  registerTestAgent,
  startEnrolledHost,
  waitForCondition,
  type TestIdentityProvider,
} from "@starlink/gateway-testkit";

const ACCOUNT = "acc-1";
const HEAD_TIMEOUT_MS = 400;
const IDLE_MS = 300;

const idleProvider = {
  startTurn: () => {},
  interruptTurn: () => {},
  abortStartingTurn: () => ({ outcome: "terminated" as const }),
  applyDecision: () => {},
  inspectTurnAfterCrash: () => ({ status: "unknown" as const }),
};

let identity: TestIdentityProvider;
let gw: LiveGatewayServerHandle;
let host: AgentHostDaemonHandle;
let service: http.Server;
let serve: http.RequestListener;
let token: string;

const originOf = (server: http.Server): string =>
  `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

const startHost = (agentId: string, endpointOrigin?: string, gateway = gw) => {
  registerTestAgent(gateway.kernel, { agentId, accountId: ACCOUNT });
  gateway.kernel.registry.setEndpointAllowlist(ACCOUNT, agentId, ["endpoint:/"]);
  return startEnrolledHost(gateway, {
    agentId,
    accountId: ACCOUNT,
    dbPath: ":memory:",
    workspaceDir: os.tmpdir(),
    customProvider: idleProvider,
    endpointOrigin,
  });
};

before(async () => {
  identity = await createTestIdentityProvider();
  token = await identity.issue(ACCOUNT);
  gw = await startLiveGatewayServer({
    clientAuthenticator: makeJwtClientAuthenticator(identity),
    endpointResponseHeadTimeoutMs: HEAD_TIMEOUT_MS,
    forwardIdleCloseMs: IDLE_MS,
  });
  service = http.createServer((req, res) => serve(req, res));
  service.listen(0, "127.0.0.1");
  await once(service, "listening");
  host = await startHost("ag-1", originOf(service));
});
after(async () => {
  await host.close();
  await gw.close();
  service.close();
});
beforeEach(() => {
  serve = (_req, res) => void res.end();
});

/** 不用 fetch：测试需要自己决定何时读取响应体。 */
const request = (
  path: string,
  opts: http.RequestOptions = {},
  agentId = "ag-1",
): http.ClientRequest =>
  http.request(`${gw.httpBaseUrl}/a/${agentId}${path}`, {
    agent: false,
    ...opts,
    headers: { authorization: `Bearer ${token}`, ...opts.headers },
  });

const responseOf = async (req: http.ClientRequest): Promise<http.IncomingMessage> => {
  const [res] = (await once(req, "response")) as [http.IncomingMessage];
  return res;
};
const get = (path: string, opts?: http.RequestOptions, agentId?: string) => {
  const req = request(path, opts, agentId);
  req.end();
  return responseOf(req);
};
const textOf = async (res: http.IncomingMessage): Promise<string> => {
  const chunks: Buffer[] = [];
  for await (const chunk of res) chunks.push(chunk as Buffer);
  return Buffer.concat(chunks).toString("utf8");
};
const codeOf = async (res: http.IncomingMessage): Promise<string> =>
  (JSON.parse(await textOf(res)) as { code: string }).code;

const breakTunnels = (): void => {
  for (const ws of gw.debugSouthDataClients()) ws.terminate();
};

test("T159：调用方停下时服务随之停止产出，恢复后逐字节完整", async () => {
  const total = 96 * 1024 * 1024;
  const block = randomBytes(64 * 1024);
  let produced = 0;
  const sent = createHash("sha256");
  serve = (_req, res) => {
    res.writeHead(200, { "content-type": "video/mp4", "content-length": total });
    const fill = (): void => {
      while (produced < total) {
        produced += block.byteLength;
        sent.update(block);
        if (!res.write(block)) return void res.once("drain", fill);
      }
      res.end();
    };
    fill();
  };

  const res = await get("/big");
  assert.equal(res.headers["content-length"], String(total));
  await once(res, "readable");
  let last = -1;
  await waitForCondition(
    "服务停止产出",
    async () => {
      const stalled = produced === last;
      last = produced;
      await new Promise((resolve) => setTimeout(resolve, 200));
      return stalled;
    },
    (stalled) => stalled,
    10_000,
  );
  // 余量是三段回环 TCP 的内核缓冲，与响应大小无关。
  assert.ok(produced < total / 2, `停下时已产出 ${produced} 字节`);

  const received = createHash("sha256");
  let bytes = 0;
  for await (const chunk of res) {
    received.update(chunk as Buffer);
    bytes += (chunk as Buffer).byteLength;
  }
  assert.equal(bytes, total);
  assert.equal(received.digest("hex"), sent.digest("hex"));
});

test("T160：SSE 立即得到响应头，事件逐条到达", async () => {
  let stream!: http.ServerResponse;
  serve = (_req, res) => {
    res.writeHead(200, { "content-type": "text/event-stream" });
    res.flushHeaders();
    stream = res;
  };
  const res = await get("/events");
  assert.equal(res.headers["content-type"], "text/event-stream");
  // 比响应头时限更久没有事件也不受影响。
  await new Promise((resolve) => setTimeout(resolve, HEAD_TIMEOUT_MS + 100));
  for (const id of ["1", "2"]) {
    stream.write(`data: ${id}\n\n`);
    const [chunk] = (await once(res, "data")) as [Buffer];
    assert.equal(chunk.toString(), `data: ${id}\n\n`);
  }
  const serviceSide = once(stream, "close");
  res.destroy();
  await serviceSide;
});

test("T161：请求体流式上传，没有总大小上限", async () => {
  serve = (req, res) => {
    const hash = createHash("sha256");
    req.on("data", (chunk: Buffer) => hash.update(chunk));
    req.on("end", () => res.end(hash.digest("hex")));
  };
  const block = randomBytes(1024 * 1024);
  for (const headers of [{ "content-length": 24 * block.byteLength }, {}]) {
    const req = request("/upload", { method: "PUT", headers });
    const response = responseOf(req);
    const hash = createHash("sha256");
    for (let i = 0; i < 24; i++) {
      hash.update(block);
      if (!req.write(block)) await once(req, "drain");
    }
    req.end();
    assert.equal(await textOf(await response), hash.digest("hex"));
  }
});

test("服务不读完请求体就答复时，答复照常送达，连接上的下一个请求不受影响", async () => {
  serve = (req, res) => {
    if (req.method === "POST") {
      res.writeHead(413);
      res.end("too large");
    } else res.end("ok");
  };
  const agent = new http.Agent({ keepAlive: true, maxSockets: 1 });
  try {
    const req = request("/upload", { method: "POST", agent });
    const response = responseOf(req);
    req.end(randomBytes(4 * 1024 * 1024));
    const res = await response;
    assert.equal(res.statusCode, 413);
    assert.equal(await textOf(res), "too large");
    assert.equal(await textOf(await get("/next", { agent })), "ok");
  } finally {
    agent.destroy();
  }
});

test("T162：调用方中途离开，本机请求随即中止，隧道继续服务", async () => {
  const closed = Promise.withResolvers<void>();
  serve = (req, res) => {
    if (req.url === "/ok") return void res.end("ok");
    res.on("close", () => closed.resolve());
    res.writeHead(200);
    res.write("first");
  };
  const res = await get("/slow");
  await once(res, "data");
  const dials = host.getDataDialCount();
  res.destroy();
  await closed.promise;
  assert.equal(await textOf(await get("/ok")), "ok");
  assert.equal(host.getDataDialCount(), dials);
});

test("T163：隧道断开不重放；送出响应头之前报告结果未知，之后切断响应", async () => {
  let hits = 0;
  const arrived = Promise.withResolvers<void>();
  serve = () => {
    hits += 1;
    arrived.resolve();
  };
  const pending = get("/no-answer", { method: "POST" });
  await arrived.promise;
  breakTunnels();
  const failed = await pending;
  assert.equal(failed.statusCode, 502);
  assert.equal(await codeOf(failed), "OUTCOME_UNKNOWN");
  assert.equal(hits, 1);

  serve = (_req, res) => void res.write("partial");
  const res = await get("/partial");
  await once(res, "data");
  const error = once(res, "error") as Promise<[Error]>;
  breakTunnels();
  assert.equal(((await error)[0] as NodeJS.ErrnoException).code, "ECONNRESET");
});

test("服务一直不给响应头时按时限返回 504；连不上服务时返回 502", async () => {
  serve = () => {};
  const res = await get("/hang");
  assert.equal(res.statusCode, 504);
  assert.equal(await codeOf(res), "ENDPOINT_UPSTREAM_TIMEOUT");

  const gone = http.createServer().listen(0, "127.0.0.1");
  await once(gone, "listening");
  const origin = originOf(gone);
  gone.close();
  await once(gone, "close");
  const [refusing, closedOff] = await Promise.all([startHost("ag-refuse", origin), startHost("ag-none")]);
  try {
    const refused = await get("/x", {}, "ag-refuse");
    assert.equal(refused.statusCode, 502);
    assert.equal(await codeOf(refused), "UPSTREAM_ERROR");
    const none = await get("/x", {}, "ag-none");
    assert.equal(none.statusCode, 404);
    assert.equal(await codeOf(none), "ENDPOINT_NOT_CONFIGURED");
  } finally {
    await refusing.close();
    await closedOff.close();
  }
});

test("T165：WebSocket 升级后双向收发完整，关闭从任一端传到另一端", async () => {
  const wss = new WebSocketServer({ server: service, path: "/hmr" });
  try {
    const connect = async () => {
      const accepted = once(wss, "connection") as Promise<[WebSocket, http.IncomingMessage]>;
      const client = new WebSocket(`${gw.wsBaseUrl}/a/ag-1/hmr?v=1`, ["vite-hmr"], {
        headers: { authorization: `Bearer ${token}` },
      });
      await once(client, "open");
      const [server, req] = await accepted;
      return { client, server, req };
    };

    const { client, server, req } = await connect();
    assert.equal(client.protocol, "vite-hmr");
    assert.equal(req.url, "/hmr?v=1");
    assert.equal(req.headers.authorization, undefined);
    server.on("message", (data, isBinary) => server.send(data, { binary: isBinary }));
    for (const size of [1, 70_000, 3 * 1024 * 1024]) {
      const message = randomBytes(size);
      const echoed = once(client, "message") as Promise<[Buffer]>;
      client.send(message);
      assert.ok((await echoed)[0].equals(message));
    }
    const serverClosed = once(server, "close");
    client.close(1000, "bye");
    assert.equal((await serverClosed)[0], 1000);

    const second = await connect();
    const clientClosed = once(second.client, "close");
    second.server.terminate();
    await clientClosed;
  } finally {
    wss.close();
    service.removeAllListeners("upgrade");
  }
});

test("升级请求同样先鉴权；服务拒绝升级或请求其他协议时返回普通响应", async () => {
  const upgrade = async (headers: http.OutgoingHttpHeaders) => {
    const req = request("/hmr", {
      headers: {
        connection: "Upgrade",
        upgrade: "websocket",
        "sec-websocket-version": "13",
        "sec-websocket-key": "dGhlIHNhbXBsZSBub25jZQ==",
        ...headers,
      },
    });
    req.end();
    const res = await responseOf(req);
    await textOf(res);
    return res.statusCode;
  };
  assert.equal(await upgrade({ authorization: "Bearer bad" }), 401);
  assert.equal(await upgrade({ authorization: `Bearer ${await identity.issue("acc-2")}` }), 403);
  assert.equal(await upgrade({ upgrade: "h2c" }), 501);
  service.once("upgrade", (_req, socket: Socket) => {
    socket.end("HTTP/1.1 426 Upgrade Required\r\nconnection: close\r\ncontent-length: 2\r\n\r\nno");
  });
  assert.equal(await upgrade({}), 426);
});

test("T166：令牌与 Cookie 不离开网关，服务不能影响主域名", async () => {
  let seen!: http.IncomingMessage;
  serve = (req, res) => {
    seen = req;
    res.writeHead(206, {
      "content-range": "bytes 0-1/9",
      "set-cookie": "sid=1",
      "strict-transport-security": "max-age=1",
      "content-security-policy": "default-src *",
      "x-app": "yes",
    });
    res.end("ab");
  };
  const res = await get("/a%3Fb/@vite/%E4%BD%A0%20x?q=1%2F2", {
    headers: {
      cookie: "session=1",
      range: "bytes=0-1",
      "last-event-id": "7",
      "x-forwarded-for": "1.2.3.4",
      "x-api-key": "k",
    },
  });
  assert.equal(await textOf(res), "ab");
  assert.equal(seen.url, "/a%3Fb/@vite/%E4%BD%A0%20x?q=1%2F2");
  for (const withheld of ["authorization", "cookie", "x-forwarded-for"]) {
    assert.equal(seen.headers[withheld], undefined, withheld);
  }
  assert.equal(seen.headers.range, "bytes=0-1");
  assert.equal(seen.headers["last-event-id"], "7");
  assert.equal(seen.headers["x-api-key"], "k");

  assert.equal(res.statusCode, 206);
  assert.equal(res.headers["content-range"], "bytes 0-1/9");
  assert.equal(res.headers["x-app"], "yes");
  assert.equal(res.headers["set-cookie"], undefined);
  assert.equal(res.headers["strict-transport-security"], undefined);
  assert.equal(res.headers["content-security-policy"], "sandbox; default-src 'none'");
  assert.equal(res.headers["content-type"], "application/octet-stream");
});

test("T167：宿主机主动拨出的连接由网关闲置关闭，期间的长响应不会被关掉", async () => {
  await waitForCondition("先回到 0 条", () => gw.debugSouthDataClients().size, (n) => n === 0);
  host.emitBulkDataStreamForTest({ conversationId: "cv", runId: "r", chunkCount: 1, chunkBytes: 8 });
  await waitForCondition("宿主机拨出", () => gw.debugSouthDataClients().size, (n) => n === 1);
  const dials = host.getDataDialCount();
  serve = (_req, res) => {
    res.write("a");
    setTimeout(() => res.end("b"), IDLE_MS * 2);
  };
  assert.equal(await textOf(await get("/long")), "ab");
  assert.equal(host.getDataDialCount(), dials);
  await waitForCondition("闲置关闭", () => gw.debugSouthDataClients().size, (n) => n === 0);
  assert.equal(host.isDataTunnelConnected(), false);
});

test("T168：宿主机不支持当前流协议时只拒绝开流", async () => {
  const agentId = "ag-old";
  const key = registerTestAgent(gw.kernel, { agentId, accountId: ACCOUNT });
  gw.kernel.registry.setEndpointAllowlist(ACCOUNT, agentId, ["endpoint:/"]);
  const control = await openSouthConnection(gw, "control");
  const claims = { agentId, workerBootId: "boot-old" };
  control.send({
    type: "SOUTH_HELLO",
    protocolVersion: 3,
    proof: await control.sign(key, claims),
    eventLogId: "elog-old",
    headPts: 0,
    hasPendingApprovals: false,
  });
  await waitForCondition("control", () => control.frames.at(-1)?.type, (t) => t === "SOUTH_WELCOME");
  const pending = get("/x", {}, agentId);
  await waitForCondition("ensure", () => control.frames.at(-1)?.type, (t) => t === "ENSURE_FORWARD_TUNNEL");
  const data = await openSouthConnection(gw, "data");
  data.send({ type: "DATA_HELLO", proof: await data.sign(key, claims) });
  const res = await pending;
  assert.equal(res.statusCode, 502);
  assert.equal(await codeOf(res), "ENDPOINT_PROTOCOL_MISMATCH");
  assert.equal(data.ws.readyState, WebSocket.OPEN);
  data.ws.close();
  control.ws.close();
});

test("到达最长时间、解绑 Agent、关闭网关都会切断进行中的流", async () => {
  const own = await startLiveGatewayServer({
    clientAuthenticator: makeJwtClientAuthenticator(identity),
    endpointMaxLifetimeMs: 1_500,
  });
  serve = (_req, res) => void res.write("open");
  const hosts: AgentHostDaemonHandle[] = [];
  const openEndless = async (agentId: string): Promise<{ readonly cut: Promise<unknown> }> => {
    hosts.push(await startHost(agentId, originOf(service), own));
    const res = await responseOf(
      http.get(`${own.httpBaseUrl}/a/${agentId}/x`, {
        agent: false,
        headers: { authorization: `Bearer ${token}` },
      }),
    );
    await once(res, "data");
    return { cut: once(res, "error") };
  };
  try {
    const startedAt = Date.now();
    const aged = await openEndless("ag-aged");
    await aged.cut;
    assert.ok(Date.now() - startedAt >= 1_400);

    const revoked = await openEndless("ag-revoked");
    const revokedAt = Date.now();
    own.revokeAgent(ACCOUNT, "ag-revoked");
    await revoked.cut;
    assert.ok(Date.now() - revokedAt < 1_000);

    const open = await openEndless("ag-open");
    const closedAt = Date.now();
    await Promise.all([own.close(), open.cut]);
    assert.ok(Date.now() - closedAt < 1_000);
  } finally {
    for (const h of hosts) await h.close();
  }
});
