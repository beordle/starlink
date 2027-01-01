/**
 * 规范 §6.3：换票前验证身份、逐 RPC 检查权限、连接内续期。
 * 全部走真实 HTTP / WebSocket 和真实签名，不注入假的验证器。
 */
import assert from "node:assert/strict";
import * as http from "node:http";
import type { AddressInfo } from "node:net";
import { after, before, test } from "node:test";
import { WebSocket } from "ws";

import * as Effect from "effect/Effect";

import { startLiveGatewayServer, type LiveGatewayServerHandle } from "@starlink/agent-gateway";
import { loadJwks, makeJwtClientAuthenticator } from "@starlink/access-tokens";
import { createAmgMobileWebSdk } from "@starlink/gateway-client-runtime";
import {
  ProtocolInvariantError,
  WS_CLOSE_AUTH_EXPIRED,
  type IssueWsTicketResponse,
} from "@starlink/gateway-contracts";
import {
  createTestIdentityProvider,
  registerTestAgent,
  waitForCondition,
  type TestIdentityProvider,
} from "@starlink/gateway-testkit";

let identity: TestIdentityProvider;
let gw: LiveGatewayServerHandle;

before(async () => {
  identity = await createTestIdentityProvider();
  gw = await startLiveGatewayServer({ clientAuthenticator: makeJwtClientAuthenticator(identity) });
  registerTestAgent(gw.kernel, { agentId: "ag-1", accountId: "acc-1" });
  gw.kernel.registry.setEndpointAllowlist("acc-1", "ag-1", ["endpoint:/api/"]);
});
after(() => gw.close());

const requestTicket = (token: string | null, body: object = { deviceId: "dev-1", platform: "ios" }) =>
  fetch(`${gw.httpBaseUrl}/v1/ws-tickets`, {
    method: "POST",
    headers: token === null ? {} : { Authorization: `Bearer ${token}` },
    body: JSON.stringify({ protocolVersion: 3, ...body }),
  });

interface RawClient {
  readonly ws: WebSocket;
  readonly closed: Promise<number>;
  readonly pushes: unknown[];
  readonly call: (
    method: string,
    params?: object,
  ) => Promise<{ ok: boolean; result?: any; error?: { code: string } }>;
}

const openRaw = async (token: string): Promise<RawClient> => {
  const { ticket } = (await (await requestTicket(token)).json()) as IssueWsTicketResponse;
  const ws = new WebSocket(`${gw.wsBaseUrl}/northbound?ticket=${encodeURIComponent(ticket)}`);
  const waiters = new Map<string, (frame: any) => void>();
  const pushes: unknown[] = [];
  ws.on("message", (raw) => {
    const frame = JSON.parse(String(raw));
    if (frame.type === "RPC_RES") waiters.get(frame.rpcId)?.(frame);
    else pushes.push(frame);
  });
  const closed = new Promise<number>((resolve) => ws.once("close", resolve));
  await new Promise((resolve, reject) => {
    ws.once("open", resolve);
    ws.once("error", reject);
  });
  let seq = 0;
  return {
    ws,
    closed,
    pushes,
    call: (method, params) =>
      new Promise((resolve) => {
        const rpcId = `r${++seq}`;
        waiters.set(rpcId, resolve);
        ws.send(JSON.stringify({ type: "RPC_REQ", rpcId, method, params }));
      }),
  };
};

const submitParams = (clientCommandId: string, command: object) => ({
  agentId: "ag-1",
  clientCommandId,
  submittedEventLogId: null,
  command,
});
const createCmd = (id: string) => ({ kind: "conversation.create", conversationId: id, title: "t" });

test("没有有效凭证换不到票据，也不能靠请求体自报账号", async () => {
  const other = await createTestIdentityProvider();
  const rejected: Record<string, string | null> = {
    无凭证: null,
    乱码: "not-a-token",
    他人签名: await other.issue("acc-1"),
    已过期: await identity.issue("acc-1", { ttlSeconds: -5 }),
    发给别的服务: await identity.issue("acc-1", { audience: "billing" }),
    无签名: `${Buffer.from('{"alg":"none"}').toString("base64url")}.${Buffer.from(
      JSON.stringify({ sub: "acc-1", iss: identity.issuer, aud: identity.audience, exp: 9e9 }),
    ).toString("base64url")}.`,
  };
  for (const [name, token] of Object.entries(rejected)) {
    const res = await requestTicket(token);
    assert.equal(res.status, 401, name);
    assert.equal(res.headers.get("www-authenticate"), "Bearer", name);
    assert.equal(((await res.json()) as { code: string }).code, "UNAUTHENTICATED", name);
  }

  const res = await requestTicket(await identity.issue("acc-evil"), {
    accountId: "acc-1",
    deviceId: "dev-1",
    platform: "ios",
  });
  assert.equal(((await res.json()) as IssueWsTicketResponse).accountId, "acc-evil");
});

test("取不到公钥是可重试的 503，不会让用户重新登录", async () => {
  const jwksServer = http.createServer((_req, res) => res.writeHead(500).end());
  await new Promise<void>((resolve) => jwksServer.listen(0, "127.0.0.1", resolve));
  const { port } = jwksServer.address() as AddressInfo;
  try {
    const auth = makeJwtClientAuthenticator({
      ...identity,
      jwks: loadJwks(`http://127.0.0.1:${port}/jwks.json`),
    });
    const err = await Effect.runPromise(
      Effect.flip(auth.authenticate(await identity.issue("acc-1"))),
    );
    assert.equal(err.code, "AUTH_KEYS_UNAVAILABLE");
    assert.equal(err.retryable, true);
  } finally {
    jwksServer.close();
  }
  assert.throws(() => loadJwks("http://identity.example/jwks.json"), /https/);
});

test("只读凭证能读不能写，写凭证不能代替用户审批", async () => {
  const code = async (client: RawClient, method: string, params: object) =>
    (await client.call(method, params)).error?.code ?? "ok";
  const approve = submitParams("cmd-approve", {
    kind: "interaction.resolve",
    conversationId: "cv-1",
    itemId: "it-1",
    interactionId: "in-1",
    expectedItemRevision: 1,
    optionId: "allow",
  });

  const reader = await openRaw(await identity.issue("acc-1", { scope: "agent.read" }));
  assert.equal(await code(reader, "mailbox.listPending", { agentId: "ag-1" }), "ok");
  assert.equal(
    await code(reader, "command.submit", submitParams("cmd-r", createCmd("cv-r"))),
    "INSUFFICIENT_SCOPE",
  );
  assert.equal(
    await code(reader, "mailbox.cancel", { agentId: "ag-1", clientCommandId: "x" }),
    "INSUFFICIENT_SCOPE",
  );

  const writer = await openRaw(await identity.issue("acc-1", { scope: "agent.write" }));
  assert.equal(await code(writer, "command.submit", approve), "INSUFFICIENT_SCOPE");
  assert.equal(
    await code(writer, "command.submit", submitParams("cmd-w", createCmd("cv-w"))),
    "ok",
  );
  assert.equal(
    await code(writer, "mailbox.listPending", { agentId: "ag-1" }),
    "INSUFFICIENT_SCOPE",
  );
  // 原型链上的名字不能绕过对照表。
  assert.equal(
    await code(writer, "command.submit", submitParams("cmd-p", { kind: "constructor" })),
    "UNKNOWN_COMMAND_KIND",
  );
  assert.equal(await code(writer, "toString", {}), "RPC_METHOD_NOT_FOUND");

  // 有审批权限时，同一请求不再因权限被拒（Agent 离线，因此是别的原因）。
  const approver = await openRaw(await identity.issue("acc-1", { scope: "agent.approve" }));
  assert.notEqual(await code(approver, "command.submit", approve), "INSUFFICIENT_SCOPE");

  // 推送也受读取权限约束：写连接提交指令时，只有读连接收到通知。
  assert.ok(reader.pushes.length > 0);
  assert.equal(writer.pushes.length, 0);
  for (const c of [reader, writer, approver]) c.ws.close();
});

test("授权到期即断开，连接内续期可延长，且不能借续期换账号", async () => {
  const [expiring, renewed] = await Promise.all([
    openRaw(await identity.issue("acc-1", { ttlSeconds: 2 })),
    openRaw(await identity.issue("acc-1", { ttlSeconds: 2 })),
  ]);
  const swap = await renewed.call("auth.refresh", { accessToken: await identity.issue("acc-2") });
  assert.equal(swap.error?.code, "AUTH_FORBIDDEN");
  const ok = await renewed.call("auth.refresh", { accessToken: await identity.issue("acc-1") });
  assert.ok(ok.result.authorizationTtlMs > 3_000_000);

  assert.equal(await expiring.closed, WS_CLOSE_AUTH_EXPIRED);
  assert.equal((await renewed.call("ping")).ok, true);
  renewed.ws.close();
});

test("SDK 在到期前自动续期，保持同一条连接", async () => {
  let issued = 0;
  const sdk = createAmgMobileWebSdk({
    gatewayHttpBaseUrl: gw.httpBaseUrl,
    gatewayWsBaseUrl: gw.wsBaseUrl,
    accessToken: () => identity.issue("acc-sdk", { ttlSeconds: ++issued === 1 ? 2 : 3_600 }),
    accountId: "acc-sdk",
    deviceId: "dev-sdk",
  });
  try {
    await sdk.connect();
    await waitForCondition("自动续期", () => issued, (n) => n === 2, 4_000);
    await new Promise((resolve) => setTimeout(resolve, 1_000));
    const verdict = await sdk.resumeForeground();
    assert.equal(verdict.winner, "existing_socket");
    assert.equal(verdict.socketGeneration, 1);
  } finally {
    await sdk.close();
  }
});

test("SDK 拒绝属于其他账号的令牌，并保留网关的错误码", async () => {
  const connectWith = async (accessToken: () => Promise<string>) => {
    const sdk = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accessToken,
      accountId: "acc-1",
      deviceId: "dev-mismatch",
    });
    try {
      await sdk.connect();
      return "connected";
    } catch (err) {
      return err instanceof ProtocolInvariantError ? `${err.code}:${err.retryable}` : String(err);
    } finally {
      await sdk.close();
    }
  };
  assert.equal(await connectWith(() => identity.issue("acc-2")), "AUTH_ACCOUNT_MISMATCH:false");
  assert.equal(await connectWith(async () => "bad"), "UNAUTHENTICATED:false");
});

test("/a/{agentId}/* 以凭证认账号，自报账号的请求头无效", async () => {
  const get = async (headers: Record<string, string>) =>
    (await fetch(`${gw.httpBaseUrl}/a/ag-1/api/x`, { headers })).status;
  assert.equal(await get({ "x-starlink-account-id": "acc-1" }), 401);
  assert.equal(
    await get({
      Authorization: `Bearer ${await identity.issue("acc-evil")}`,
      "x-starlink-account-id": "acc-1",
    }),
    403,
  );
  assert.equal(
    await get({
      Authorization: `Bearer ${await identity.issue("acc-1", { scope: "agent.read" })}`,
    }),
    403,
  );
});
