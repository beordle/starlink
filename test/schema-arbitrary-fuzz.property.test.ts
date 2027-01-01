/**
 * E.5 — `effect/Schema` ↔ `effect/Arbitrary` 协议往返与半合法边界 Fuzz 属性测试：
 *
 * 1. 基于 `packages/platform/wireSchemas.ts` 与 `packages/gateway-client-runtime/wireSchemas.ts` 导出的
 *    全部生产 Schema，使用 `effect/Arbitrary` (`Arbitrary.schema`) 自动派生合法帧样本；
 * 2. 验证每个帧变体都被覆盖，且 `JSON.stringify -> decode* -> JSON.stringify -> decode*` 满足严格往返幂等；
 * 3. 对合法样本做半合法字段变异（删必填键、类型互换、越界数值、超长字符串/数组、原型污染、深层嵌套、截断 JSON）
 *    并配 `fast-check` 属性探索，验证全网络边界解码器与 `WebSocketTunnel` 状态机绝不崩溃进程、绝不污染原型。
 */
import * as assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { describe, it } from "node:test";
import * as fc from "fast-check";

import * as Arbitrary from "effect/Arbitrary";
import * as Effect from "effect/Effect";
import type * as Schema from "effect/Schema";

import {
  NorthboundDownlinkFrameSchema,
  decodeNorthboundDownlinkFrame,
} from "@starlink/gateway-client-runtime/wireSchemas";
import { livePlatform } from "@starlink/platform";
import {
  GatewayToMachineFrameSchema,
  IssueWsTicketRequestSchema,
  NorthboundRpcEnvelopeSchema,
  SouthHelloEnvelopeSchema,
  SouthboundControlGatewayToHostSchema,
  SouthboundControlHostToGatewaySchema,
  SouthboundDataFrameSchema,
  WIRE_LIMITS,
  decodeGatewayToMachineFrame,
  decodeIssueWsTicketRequest,
  decodeNorthboundRpcRequest,
  decodeSouthHelloEnvelope,
  decodeSouthboundControlGatewayToHostFrame,
  decodeSouthboundControlHostToGatewayFrame,
  decodeSouthboundDataFrame,
  decodeTunnelControlJson,
  hasUnsafeJsonStructure,
  type WireDecodeResult,
} from "@starlink/platform/wireSchemas";
import { PodMemoryBudget } from "@starlink/tunnel-forward";
import { makeWebSocketTunnel, type TunnelSocket } from "@starlink/tunnel-forward/webSocketTunnel";

const RUNS_FACTOR = Math.max(1, Number(process.env.FC_RUNS_FACTOR ?? 1));
const FC_SEED =
  process.env.FC_SEED && process.env.FC_SEED !== "random"
    ? Number(process.env.FC_SEED)
    : 0x57a211;

interface SchemaSuiteEntry {
  readonly name: string;
  readonly schema: Schema.Top;
  readonly decode: (raw: string) => { readonly ok: boolean; readonly value?: unknown };
  readonly maxBytes: number;
  readonly expectedTypes?: readonly string[];
}

const ALL_WIRE_SCHEMAS: readonly SchemaSuiteEntry[] = [
  {
    name: "SouthHelloEnvelope",
    schema: SouthHelloEnvelopeSchema,
    decode: decodeSouthHelloEnvelope,
    maxBytes: WIRE_LIMITS.MAX_HELLO_BYTES,
  },
  {
    name: "SouthboundControlHostToGateway",
    schema: SouthboundControlHostToGatewaySchema,
    decode: decodeSouthboundControlHostToGatewayFrame,
    maxBytes: WIRE_LIMITS.MAX_CONTROL_FRAME_BYTES,
    expectedTypes: [
      "SOUTH_HELLO",
      "SOUTH_CREDENTIAL_ROTATE",
      "SOUTH_PONG",
      "SOUTH_HOST_STATE",
      "SOUTH_MACHINE_TICKET_REQ",
      "SOUTH_COMMITTED_BATCH",
      "SOUTH_PUSH_SIGNALS",
      "SOUTH_RPC_RES",
    ],
  },
  {
    name: "SouthboundControlGatewayToHost",
    schema: SouthboundControlGatewayToHostSchema,
    decode: decodeSouthboundControlGatewayToHostFrame,
    maxBytes: WIRE_LIMITS.MAX_CONTROL_FRAME_BYTES,
    expectedTypes: [
      "SOUTH_CHALLENGE",
      "SOUTH_WELCOME",
      "SOUTH_CREDENTIAL_ROTATED",
      "SOUTH_PING",
      "SOUTH_PUB_ACK",
      "ENSURE_FORWARD_TUNNEL",
      "SOUTH_DRAIN",
      "SOUTH_MACHINE_TICKET_RES",
      "SOUTH_RPC_REQ",
    ],
  },
  {
    name: "SouthboundDataFrame",
    schema: SouthboundDataFrameSchema,
    decode: decodeSouthboundDataFrame,
    maxBytes: WIRE_LIMITS.MAX_DATA_FRAME_BYTES,
    expectedTypes: [
      "SOUTH_CHALLENGE",
      "DATA_HELLO",
      "DATA_WELCOME",
      "DATA_OUTPUT_CHUNK",
      "FWD_DRAIN",
    ],
  },
  {
    name: "NorthboundRpcEnvelope",
    schema: NorthboundRpcEnvelopeSchema,
    decode: decodeNorthboundRpcRequest,
    maxBytes: WIRE_LIMITS.MAX_CONTROL_FRAME_BYTES,
    expectedTypes: ["RPC_REQ"],
  },
  {
    name: "GatewayToMachineFrame",
    schema: GatewayToMachineFrameSchema,
    decode: decodeGatewayToMachineFrame,
    maxBytes: WIRE_LIMITS.MAX_MACHINE_FRAME_BYTES,
    expectedTypes: ["SOUTH_CHALLENGE", "MACHINE_WELCOME", "MACHINE_ACCESS"],
  },
  {
    name: "IssueWsTicketRequest",
    schema: IssueWsTicketRequestSchema,
    decode: decodeIssueWsTicketRequest,
    maxBytes: WIRE_LIMITS.MAX_TICKET_REQ_BYTES,
  },
  {
    name: "NorthboundDownlinkFrame",
    schema: NorthboundDownlinkFrameSchema,
    decode: decodeNorthboundDownlinkFrame,
    maxBytes: 2 * 1024 * 1024,
    expectedTypes: [
      "RPC_RES",
      "NOTIFY_DATA",
      "NOTIFY_HINT",
      "MAILBOX_UPDATED",
      "OUTPUT_STREAM_FRAME",
    ],
  },
];

/** 递归净化 `Schema.Unknown` 派生出的非 JSON 值（如 `undefined` / `NaN` / `BigInt` / 原型键）。 */
function jsonSafeSample(value: unknown, depth = 0): unknown {
  if (depth >= 6) return null;
  if (value === null || typeof value === "boolean" || typeof value === "string") return value;
  if (typeof value === "number") return Number.isFinite(value) ? (Object.is(value, -0) ? 0 : value) : 0;
  if (typeof value === "bigint") return Number(value % 1000000n);
  if (Array.isArray(value)) return value.map((item) => jsonSafeSample(item, depth + 1));
  if (typeof value === "object") {
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
      if (k === "__proto__" || k === "constructor" || k === "prototype") continue;
      if (v === undefined) continue;
      out[k] = jsonSafeSample(v, depth + 1);
    }
    return out;
  }
  return null;
}

/** 对合法帧对象做 1 步对抗性半合法变异，测试边界拒绝与防崩溃能力。 */
function mutateSemiValidFrame(
  validObj: Record<string, unknown>,
  mutationKind: number,
  fieldIdx: number,
): string {
  const keys = Object.keys(validObj);
  const targetKey = keys.length > 0 ? keys[fieldIdx % keys.length]! : "type";
  const clone: Record<string, unknown> = structuredClone(validObj);

  switch (mutationKind % 9) {
    case 0: {
      // 删除关键字段
      delete clone[targetKey];
      return JSON.stringify(clone);
    }
    case 1: {
      // 类型互换（string <-> number <-> object <-> null）
      const cur = clone[targetKey];
      clone[targetKey] =
        typeof cur === "string"
          ? 123456
          : typeof cur === "number"
            ? "not-a-number"
            : typeof cur === "boolean"
              ? "true"
              : null;
      return JSON.stringify(clone);
    }
    case 2: {
      // 超长字符串攻击（超出 MAX_ID_LENGTH / MAX_PROOF_LENGTH）
      clone[targetKey] = "x".repeat(WIRE_LIMITS.MAX_PROOF_LENGTH + 64);
      return JSON.stringify(clone);
    }
    case 3: {
      // 原型污染键注入
      const base = JSON.stringify(clone);
      return `${base.slice(0, -1)},"__proto__":{"polluted":true}}`;
    }
    case 4: {
      // constructor / prototype 键注入
      clone["nested"] = { constructor: { prototype: { pwned: 1 } } };
      return JSON.stringify(clone);
    }
    case 5: {
      // 深度嵌套 JSON 炸弹（超过 MAX_JSON_DEPTH = 32）
      let deep: unknown = "boom";
      for (let i = 0; i < WIRE_LIMITS.MAX_JSON_DEPTH + 4; i += 1) {
        deep = { a: deep };
      }
      clone[targetKey] = deep;
      return JSON.stringify(clone);
    }
    case 6: {
      // 截断 JSON
      const s = JSON.stringify(clone);
      return s.slice(0, Math.max(1, Math.floor(s.length / 2)));
    }
    case 7: {
      // 伪造未知帧类型
      clone["type"] = "UNKNOWN_EVIL_FRAME_TYPE";
      return JSON.stringify(clone);
    }
    default: {
      // 非有限数值 / 空字符串 ID
      clone[targetKey] = typeof clone[targetKey] === "string" ? "" : "NaN";
      return JSON.stringify(clone);
    }
  }
}

describe("effect/Schema ↔ effect/Arbitrary 协议往返与半合法边界 Fuzz", () => {
  it("1. 全 8 组网络边界 Schema 由 effect/Arbitrary 自动派生合法样本，覆盖全部变体且满足往返幂等", async () => {
    const sampleCount = Math.min(200, 80 * RUNS_FACTOR);

    for (const entry of ALL_WIRE_SCHEMAS) {
      const arb = Arbitrary.schema(entry.schema as Schema.Schema<unknown>);
      const rawSamples = await Effect.runPromise(
        Arbitrary.sampleEffect(arb, {
          count: sampleCount,
          size: 4,
          seed: `starlink-${entry.name}-${FC_SEED}`,
        }),
      );
      assert.equal(rawSamples.length, sampleCount, `${entry.name} 采样数量不足`);

      const seenTypes = new Set<string>();
      let roundTripped = 0;

      for (const sample of rawSamples) {
        const clean = jsonSafeSample(sample);
        const wire1 = JSON.stringify(clean);
        if (Buffer.byteLength(wire1, "utf8") > entry.maxBytes) continue;
        if (hasUnsafeJsonStructure(clean)) continue;

        const first = entry.decode(wire1);
        assert.equal(
          first.ok,
          true,
          `${entry.name}: Arbitrary 派生的合法样本未能通过生产解码器: ${wire1.slice(0, 300)}`,
        );

        const decodedObj = first.value as Record<string, unknown>;
        if (typeof decodedObj["type"] === "string") {
          seenTypes.add(decodedObj["type"]);
        }

        // 二次往返幂等断言：decode(stringify(decode(wire1))) === decode(wire1)
        const wire2 = JSON.stringify(first.value);
        const second = entry.decode(wire2);
        assert.equal(second.ok, true, `${entry.name}: 二次往返解码失败`);
        assert.deepStrictEqual(second.value, first.value, `${entry.name}: 往返解码结果不一致`);
        roundTripped += 1;
      }

      assert.ok(roundTripped >= Math.floor(sampleCount / 2), `${entry.name} 有效往返样本过少: ${roundTripped}`);
      if (entry.expectedTypes) {
        for (const expectedType of entry.expectedTypes) {
          assert.ok(
            seenTypes.has(expectedType),
            `${entry.name} 的 Arbitrary 采样未覆盖变体 '${expectedType}'（已见：${[...seenTypes].join(", ")}）`,
          );
        }
      }
    }
  });

  it("2. 半合法边界变异 Fuzz：对 Arbitrary 合法帧施加结构/类型/长度/原型污染/截断变异，绝不抛异常或污染原型", async () => {
    // 预先为每个 Schema 准备种子合法样本池
    const pools = await Promise.all(
      ALL_WIRE_SCHEMAS.map(async (entry) => {
        const arb = Arbitrary.schema(entry.schema as Schema.Schema<unknown>);
        const samples = await Effect.runPromise(
          Arbitrary.sampleEffect(arb, {
            count: 24,
            size: 3,
            seed: `fuzz-seed-${entry.name}-${FC_SEED}`,
          }),
        );
        const valid = samples
          .map((s) => jsonSafeSample(s))
          .filter(
            (s): s is Record<string, unknown> =>
              typeof s === "object" && s !== null && !Array.isArray(s) && entry.decode(JSON.stringify(s)).ok,
          );
        assert.ok(valid.length > 0, `${entry.name} 种子池为空`);
        return { entry, valid };
      }),
    );

    fc.assert(
      fc.property(
        fc.integer({ min: 0, max: pools.length - 1 }),
        fc.integer({ min: 0, max: 1000 }),
        fc.integer({ min: 0, max: 8 }),
        fc.integer({ min: 0, max: 32 }),
        (poolIdx, sampleIdx, mutationKind, fieldIdx) => {
          const { entry, valid } = pools[poolIdx]!;
          const base = valid[sampleIdx % valid.length]!;
          const mutated = mutateSemiValidFrame(base, mutationKind, fieldIdx);

          // 任何半合法变异都不得抛出未捕获异常
          const res = entry.decode(mutated);
          assert.equal(typeof res.ok, "boolean");

          // 原型污染、深层嵌套、截断 JSON、未知帧类型、超长字符串（对非 Unknown 字段）必须严格拦截
          if (mutationKind === 3 || mutationKind === 4 || mutationKind === 5 || mutationKind === 6) {
            assert.equal(res.ok, false, `${entry.name} 未拦截危险变异 kind=${mutationKind}`);
          }
          if (mutationKind === 7 && entry.expectedTypes) {
            assert.equal(res.ok, false, `${entry.name} 未拦截未知帧类型`);
          }
          assert.equal(({} as Record<string, unknown>)["polluted"], undefined);
          assert.equal(({} as Record<string, unknown>)["pwned"], undefined);
        },
      ),
      { seed: FC_SEED, numRuns: 300 * RUNS_FACTOR },
    );
  });

  it("3. 随机字节与半合法二进制隧道帧 Fuzz：喂入 decodeTunnelControlJson 与 WebSocketTunnel，最多断单条连接、零进程崩溃、零内存泄漏", () => {
    fc.assert(
      fc.property(
        fc.array(
          fc.record({
            isBinary: fc.boolean(),
            frameType: fc.integer({ min: 0, max: 12 }),
            streamId: fc.integer({ min: 0, max: 10 }),
            payload: fc.oneof(
              fc.uint8Array({ minLength: 0, maxLength: 256 }),
              fc.constant(Buffer.from('{"__proto__":{"polluted":1},"mode":"endpoint_http","head":{}}')),
              fc.constant(Buffer.from('{"mode":"endpoint_http","head":{"method":"GET","path":"/"}}')),
              fc.constant(Buffer.from('{"code":"PROTOCOL_ERROR","message":"bad"}')),
              fc.constant(Buffer.from("{truncated")),
            ),
          }),
          { minLength: 1, maxLength: 20 },
        ),
        (frames) => {
          const budget = new PodMemoryBudget(256 * 1024);
          const emitter = new EventEmitter();
          let closed = false;
          const sock: TunnelSocket = {
            bufferedAmount: 0,
            OPEN: 1,
            get readyState() {
              return closed ? 3 : 1;
            },
            send: (_d, cb) => cb?.(),
            ping: () => {},
            close: () => {
              closed = true;
            },
            terminate: () => {
              closed = true;
            },
            on: (ev: string, fn: (...a: any[]) => void) => emitter.on(ev, fn),
            once: (ev: string, fn: (...a: any[]) => void) => emitter.once(ev, fn),
            off: (ev: string, fn: (...a: any[]) => void) => emitter.off(ev, fn),
          };
          const tunnel = makeWebSocketTunnel({
            socket: sock,
            memory: budget,
            timers: livePlatform.timers,
            onMessage: () => {},
            onStream: (s) => s.destroy(),
            onClosed: () => {},
          });

          try {
            for (const f of frames) {
              if (!f.isBinary) {
                emitter.emit("message", Buffer.from(f.payload).toString("utf8"), false);
                continue;
              }
              // 同时验证隧道控制头 JSON 解码器绝不抛异常
              const jsonRes: WireDecodeResult<Record<string, unknown>> = decodeTunnelControlJson(
                f.payload,
              );
              assert.equal(typeof jsonRes.ok, "boolean");

              const buf = Buffer.allocUnsafe(5 + f.payload.byteLength);
              buf[0] = f.frameType;
              buf.writeUInt32BE(f.streamId, 1);
              buf.set(f.payload, 5);
              emitter.emit("message", buf, true);
            }
          } finally {
            emitter.emit("close");
          }

          assert.equal(tunnel.isOpen, false);
          assert.equal(budget.currentUsedBytes, 0, "Fuzz 结束断开后内存配额必须全部归还");
          assert.equal(emitter.listenerCount("message"), 0, "断开后不得残留 message 监听器");
          assert.equal(({} as Record<string, unknown>)["polluted"], undefined);
        },
      ),
      { seed: FC_SEED, numRuns: 100 * RUNS_FACTOR },
    );
  });
});
