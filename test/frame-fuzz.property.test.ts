/**
 * 全网络边界畸形帧 Fuzzing 属性测试：
 * 对所有服务端与客户端 `effect/Schema` 帧解码器及实时网关 WebSocket 入口投喂：
 * - 随机/截断 UTF-8 与非法 JSON；
 * - 超出长度上限的大帧；
 * - 原型污染键（`__proto__` / `constructor` / `prototype`）与超深嵌套 JSON 炸弹；
 * - 结构近似但字段类型错误/缺字段/非法枚举/NaN 数值的变异帧。
 * 断言：任何外部输入绝不抛出未捕获异常、绝不污染 `Object.prototype`，实时连接至多优雅断开单条畸形连接，健康连接不受影响。
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { test } from "node:test";
import { WebSocket } from "ws";

import * as fc from "fast-check";

import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import { startLiveGatewayServer } from "@starlink/agent-gateway";
import { createTestIdentityProvider } from "@starlink/gateway-testkit/identity";
import { decodeNorthboundDownlinkFrame } from "../packages/gateway-client-runtime/wireSchemas.ts";
import {
  WIRE_LIMITS,
  decodeGatewayToMachineFrame,
  decodeIssueWsTicketRequest,
  decodeNorthboundRpcRequest,
  decodeSouthHelloEnvelope,
  decodeSouthboundControlGatewayToHostFrame,
  decodeSouthboundControlHostToGatewayFrame,
  decodeSouthboundDataFrame,
  decodeTunnelControlJson,
} from "@starlink/platform/wireSchemas";

import { checkProperty } from "./support/propertyCheck.ts";

const ALL_TEXT_DECODERS = [
  ["southHello", (s: string) => decodeSouthHelloEnvelope(s)],
  ["southControlHostToGw", (s: string) => decodeSouthboundControlHostToGatewayFrame(s)],
  ["southControlGwToHost", (s: string) => decodeSouthboundControlGatewayToHostFrame(s)],
  ["southData", (s: string) => decodeSouthboundDataFrame(s)],
  ["northRpcReq", (s: string) => decodeNorthboundRpcRequest(s)],
  ["gwToMachine", (s: string) => decodeGatewayToMachineFrame(s)],
  ["issueWsTicket", (s: string) => decodeIssueWsTicketRequest(s)],
  ["northDownlinkClient", (s: string) => decodeNorthboundDownlinkFrame(s)],
] as const;

const malformedInputArb: fc.Arbitrary<string> = fc.oneof(
  fc.string({ maxLength: 512 }),
  fc.jsonValue({ maxDepth: 4 }).map((v) => JSON.stringify(v)),
  fc.constantFrom(
    "",
    "{",
    "[1,2,3]",
    "null",
    "true",
    "12345",
    '{"type":"SOUTH_PONG","__proto__":{"polluted":true}}',
    '{"type":"RPC_REQ","rpcId":"1","method":"ping","constructor":{"prototype":{"p":1}}}',
    '{"type":"RPC_RES","rpcId":"r1","ok":false,"serverNowMs":1,"error":null}',
    '{"type":"RPC_RES","rpcId":"r1","ok":false,"serverNowMs":1,"error":{"code":"E"}}',
    '{"type":"MACHINE_WELCOME","serverNowMs":1,"access":{"bindings":[]}}',
    '{"type":"MACHINE_ACCESS","access":{"bindings":"not-array"}}',
    '{"type":"DATA_OUTPUT_CHUNK","conversationId":"c1","runId":"r1","mode":"evil","chunk":"hi"}',
    '{"type":"DATA_OUTPUT_CHUNK","conversationId":"c1","runId":"r1","mode":"delta","chunk":123}',
    '{"type":"SOUTH_HELLO","proof":123,"eventLogId":"e1","headPts":0,"hasPendingApprovals":false}',
    '{"type":"SOUTH_RPC_REQ","rpcId":"r1","method":"host.evil","params":{}}',
    '{"type":"SOUTH_RPC_REQ","rpcId":"r1","method":"host.getDifference","params":[]}',
    '{"type":"NOTIFY_HINT","agentId":"","eventLogId":"e1","latestPts":1,"serverNowMs":1}',
    '{"a":'.repeat(40) + "1" + "}".repeat(40),
  ),
);

test("Fuzz 属性：任意畸形/截断/超深/原型污染文本输入绝不使任何解码器抛错或污染原型", () =>
  checkProperty(
    fc.property(malformedInputArb, (payload) => {
      for (const [name, decode] of ALL_TEXT_DECODERS) {
        const res = decode(payload);
        assert.equal(typeof res.ok, "boolean", `${name} 必须返回布尔 ok`);
      }
      const tunnelRes = decodeTunnelControlJson(Buffer.from(payload, "utf8"));
      assert.equal(typeof tunnelRes.ok, "boolean");
      assert.equal(({} as Record<string, unknown>)["polluted"], undefined);
      assert.equal(({} as Record<string, unknown>)["p"], undefined);
    }),
    400,
  ));

test("边界防御：显式拦截原型污染、超深嵌套、超大帧与残缺 RPC_RES/MACHINE_WELCOME", () => {
  const protoPayloads = [
    '{"type":"SOUTH_PONG","nonce":"n1","headPts":1,"__proto__":{"polluted":true}}',
    '{"type":"RPC_REQ","rpcId":"1","method":"ping","params":{"constructor":{"prototype":{"x":1}}}}',
    '{"type":"RPC_RES","rpcId":"1","ok":true,"serverNowMs":1,"result":{"prototype":1}}',
  ];
  for (const p of protoPayloads) {
    for (const [, decode] of ALL_TEXT_DECODERS) {
      assert.equal(decode(p).ok, false, `必须拒绝原型污染载荷：${p}`);
    }
    assert.equal(decodeTunnelControlJson(Buffer.from(p, "utf8")).ok, false);
  }

  // 超深嵌套 JSON 炸弹
  const deepBomb = '{"a":'.repeat(WIRE_LIMITS.MAX_JSON_DEPTH + 5) + "1" + "}".repeat(WIRE_LIMITS.MAX_JSON_DEPTH + 5);
  assert.equal(decodeNorthboundRpcRequest(deepBomb).ok, false);
  assert.equal(decodeNorthboundDownlinkFrame(deepBomb).ok, false);
  assert.equal(decodeTunnelControlJson(Buffer.from(deepBomb, "utf8")).ok, false);

  // 超大帧
  const hugeHello = JSON.stringify({ type: "SOUTH_HELLO", proof: "x".repeat(WIRE_LIMITS.MAX_HELLO_BYTES + 128) });
  const helloRes = decodeSouthHelloEnvelope(hugeHello);
  assert.equal(helloRes.ok, false);
  if (!helloRes.ok) assert.equal(helloRes.code, "FRAME_TOO_LARGE");

  // 残缺错误帧（历史会触发 TypeError: Cannot read properties of null）
  assert.equal(
    decodeNorthboundDownlinkFrame('{"type":"RPC_RES","rpcId":"r1","ok":false,"serverNowMs":1,"error":null}').ok,
    false,
  );
  assert.equal(
    decodeGatewayToMachineFrame('{"type":"MACHINE_WELCOME","ticketKey":{"kty":"RSA"},"serverNowMs":1,"access":{"bindings":[]}}').ok,
    false,
  );
});

test("实时网关 WS Fuzz：向南北向端口发送畸形/原型污染/超大帧只断开单条恶意连接，不影响健康客户端", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-fuzz-gw-"));
  const idp = await createTestIdentityProvider();
  const gw = await startLiveGatewayServer({
    dbPath: path.join(dir, "gw.sqlite"),
    port: 0,
    clientAuthenticator: makeJwtClientAuthenticator(idp),
  });
  try {
    const token = await idp.issue("acc-fuzz");
    const issueTicket = async (deviceId: string): Promise<string> => {
      const resp = await fetch(`${gw.httpBaseUrl}/v1/ws-tickets`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${token}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({ deviceId, platform: "web", protocolVersion: 3 }),
      });
      assert.equal(resp.status, 200);
      return ((await resp.json()) as { ticket: string }).ticket;
    };

    // 1. 先建立一条健康北向连接
    const healthyTicket = await issueTicket("dev-healthy");
    const healthyWs = new WebSocket(`${gw.wsBaseUrl}/northbound?ticket=${healthyTicket}&platform=web`);
    await new Promise<void>((resolve, reject) => {
      healthyWs.once("open", () => resolve());
      healthyWs.once("error", reject);
    });

    // 2. 用畸形帧轰炸南向与北向连接
    const evilPayloads = [
      "{truncated",
      '{"type":"SOUTH_HELLO","proof":"x","__proto__":{"evil":1}}',
      '{"type":"SOUTH_HELLO","proof":"' + "a".repeat(12_000) + '"}',
      "null",
    ];
    for (const bad of evilPayloads) {
      const southWs = new WebSocket(`${gw.wsBaseUrl}/southbound/control`);
      await new Promise<void>((resolve) => {
        southWs.once("message", () => {
          southWs.send(bad);
        });
        southWs.once("close", () => resolve());
        southWs.once("error", () => resolve());
      });
    }

    const evilNorthTicket = await issueTicket("dev-evil");
    const evilNorthWs = new WebSocket(`${gw.wsBaseUrl}/northbound?ticket=${evilNorthTicket}&platform=web`);
    const northCloseCode = await new Promise<number>((resolve) => {
      evilNorthWs.once("open", () => evilNorthWs.send("{not-json"));
      evilNorthWs.once("close", (code) => resolve(code));
    });
    assert.equal(northCloseCode, 1007);

    // 3. 验证健康连接仍然能正常完成 ping RPC
    const pong = await new Promise<Record<string, unknown>>((resolve, reject) => {
      healthyWs.once("message", (raw) => resolve(JSON.parse(String(raw)) as Record<string, unknown>));
      healthyWs.once("error", reject);
      healthyWs.send(JSON.stringify({ type: "RPC_REQ", rpcId: "ping-1", method: "ping" }));
    });
    assert.equal(pong["ok"], true);
    healthyWs.close();
  } finally {
    await gw.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
