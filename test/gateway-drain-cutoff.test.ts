/**
 * 实时网关摘流 75 秒强制切断（`PodDrainStateMachine.advanceDrainClock`）端到端测试（C.8）：
 * 验证 `initiatePodDrain` 进入摘流后：
 * 1. 新建南向升级立即被拒绝；
 * 2. 达到 `hardStreamCutoffOffsetMs`（生产默认 75s，测试缩短为 250ms）时自动触发 `advanceDrainClock`，
 *    强制切断所有残余南向控制连接、数据隧道、在途 Endpoint 流与北向客户端 WebSocket（`DRAIN_DEADLINE`）。
 */
import assert from "node:assert/strict";
import { once } from "node:events";
import * as http from "node:http";
import type { AddressInfo } from "node:net";
import * as os from "node:os";
import { test } from "node:test";
import { WebSocket } from "ws";

import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import { startLiveGatewayServer } from "@starlink/agent-gateway";
import {
  createTestIdentityProvider,
  registerTestAgent,
  startEnrolledHost,
  waitForCondition,
} from "@starlink/gateway-testkit";

test("实时网关摘流到期自动调用 advanceDrainClock，以 DRAIN_DEADLINE 强制切断残余控制/数据/在途流与北向连接", async (t) => {
  const idp = await createTestIdentityProvider();
  const accountId = "acc-drain";
  const agentId = "ag-drain";

  // 挂一个永不主动结束的本机 SSE 服务，验证摘流到期能强制切断在途长连接流
  let upstreamStarted = false;
  const upstream = http.createServer((_req, res) => {
    upstreamStarted = true;
    res.writeHead(200, { "content-type": "text/event-stream" });
    res.write("data: keepalive\n\n");
  });
  upstream.listen(0, "127.0.0.1");
  await once(upstream, "listening");
  t.after(() => upstream.close());
  const upstreamPort = (upstream.address() as AddressInfo).port;

  const gw = await startLiveGatewayServer({
    clientAuthenticator: makeJwtClientAuthenticator(idp),
    drainTimings: {
      batchSignalWindowMs: 80,
      hardStreamCutoffOffsetMs: 250,
      totalGraceBudgetMs: 400,
    },
  });
  t.after(async () => gw.close());

  registerTestAgent(gw.kernel, { agentId, accountId });
  gw.kernel.registry.setEndpointAllowlist(accountId, agentId, ["endpoint:/"]);

  const host = await startEnrolledHost(gw, {
    agentId,
    accountId,
    dbPath: ":memory:",
    workspaceDir: os.tmpdir(),
    endpointOrigin: `http://127.0.0.1:${upstreamPort}`,
    reconnectDelayMs: 5_000,
    customProvider: {
      startTurn: () => {},
      interruptTurn: () => {},
      abortStartingTurn: () => ({ outcome: "terminated" }),
      applyDecision: () => {},
      inspectTurnAfterCrash: () => ({ status: "unknown" }),
    },
  });
  t.after(async () => host.close());

  // 建立北向客户端 WebSocket，记录关闭码与原因
  const token = await idp.issue(accountId);
  const ticketRes = await fetch(`${gw.httpBaseUrl}/v1/ws-tickets`, {
    method: "POST",
    headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
    body: JSON.stringify({ deviceId: "dev-drain", protocolVersion: 3 }),
  });
  const { ticket } = (await ticketRes.json()) as { ticket: string };
  const northWs = new WebSocket(`${gw.wsBaseUrl}/northbound?ticket=${encodeURIComponent(ticket)}&platform=web`);
  await once(northWs, "open");
  let northClosed: { code: number; reason: string } | null = null;
  northWs.once("close", (code, reason) => {
    northClosed = { code, reason: String(reason) };
  });
  t.after(() => northWs.terminate());

  // 发起一条正在传输的 Endpoint 长流，拉起南向 Data 隧道
  let streamEnded = false;
  const req = http.request(`${gw.httpBaseUrl}/a/${agentId}/events`, {
    agent: false,
    headers: { authorization: `Bearer ${token}` },
  });
  req.on("error", () => {
    streamEnded = true;
  });
  req.on("response", (res) => {
    res.resume();
    res.on("close", () => {
      streamEnded = true;
    });
    res.on("end", () => {
      streamEnded = true;
    });
  });
  req.end();
  await waitForCondition("upstream SSE started", () => upstreamStarted && host.isDataTunnelConnected(), Boolean);

  // 进入摘流阶段
  const entered = gw.initiatePodDrain();
  assert.equal(entered.newlyEntered, true);
  assert.equal(gw.podDrain.isDraining, true);
  assert.ok(gw.debugSouthControlClients().size >= 1);

  // 摘流期间新的北向/南向升级被拒绝（HTTP 503）
  const lateSouth = new WebSocket(`${gw.wsBaseUrl}/southbound/control?agentId=${agentId}`);
  const lateErr = await new Promise<Error>((resolve) => lateSouth.once("error", resolve));
  assert.match(lateErr.message, /503/);

  // 满 hardStreamCutoffOffsetMs (250ms) 后自动强制切断所有残余连接与在途流
  await waitForCondition(
    "northbound closed with DRAIN_DEADLINE",
    () => northClosed,
    (c) => c !== null && c.code === 1012 && c.reason === "DRAIN_DEADLINE",
    3_000,
  );
  await waitForCondition(
    "southbound control & data sockets forcefully cleared",
    () => gw.debugSouthControlClients().size === 0 && gw.debugSouthDataClients().size === 0 && streamEnded,
    Boolean,
    3_000,
  );
});
