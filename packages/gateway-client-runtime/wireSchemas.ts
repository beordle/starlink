/**
 * 客户端北向下行帧的 `effect/Schema` 严格运行期解码器（零 Node.js 依赖，面向 QuickJS / 原生宿主）。
 *
 * 任何畸形、缺字段、类型错误、超大或含原型污染键的下行帧都只会返回 `ok: false`，绝不抛未捕获异常。
 */
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import {
  utf8ByteLength,
  type IssueWsTicketResponse,
  type NorthboundDownlinkFrame,
} from "@starlink/gateway-contracts";

export const CLIENT_WIRE_LIMITS = {
  MAX_DOWNLINK_FRAME_BYTES: 2 * 1024 * 1024,
  MAX_JSON_DEPTH: 32,
  MAX_ID_LENGTH: 256,
  MAX_TICKET_LENGTH: 4096,
  MAX_ERROR_MESSAGE_LENGTH: 4096,
  MAX_OUTPUT_CHUNK_LENGTH: 256 * 1024,
} as const;

export type ClientWireDecodeResult<T> =
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly code: "FRAME_TOO_LARGE" | "MALFORMED_JSON" | "INVALID_FRAME" };

const FORBIDDEN_KEYS = new Set(["__proto__", "constructor", "prototype"]);

function hasUnsafeStructure(value: unknown, maxDepth = CLIENT_WIRE_LIMITS.MAX_JSON_DEPTH): boolean {
  const stack: Array<{ readonly node: unknown; readonly depth: number }> = [{ node: value, depth: 0 }];
  while (stack.length > 0) {
    const cur = stack.pop()!;
    if (cur.depth > maxDepth) return true;
    if (cur.node === null || typeof cur.node !== "object") continue;
    if (Array.isArray(cur.node)) {
      for (let i = 0; i < cur.node.length; i += 1) {
        stack.push({ node: cur.node[i], depth: cur.depth + 1 });
      }
      continue;
    }
    const keys = Object.keys(cur.node as Record<string, unknown>);
    for (const key of keys) {
      if (FORBIDDEN_KEYS.has(key)) return true;
      stack.push({ node: (cur.node as Record<string, unknown>)[key], depth: cur.depth + 1 });
    }
  }
  return false;
}

const NonEmptyId = Schema.String.check(Schema.isMinLength(1)).check(
  Schema.isMaxLength(CLIENT_WIRE_LIMITS.MAX_ID_LENGTH),
);
const WireErrorSchema = Schema.Struct({
  code: NonEmptyId,
  message: Schema.String.check(Schema.isMaxLength(CLIENT_WIRE_LIMITS.MAX_ERROR_MESSAGE_LENGTH)),
  retryable: Schema.Boolean,
});
const PlainObject = Schema.Record(Schema.String, Schema.Unknown);

export const IssueWsTicketResponseSchema = Schema.Struct({
  ticket: Schema.String.check(Schema.isMinLength(1)).check(
    Schema.isMaxLength(CLIENT_WIRE_LIMITS.MAX_TICKET_LENGTH),
  ),
  expiresAtMs: Schema.Finite.check(Schema.isGreaterThan(0)),
  accountId: NonEmptyId,
  authorizationTtlMs: Schema.Finite.check(Schema.isGreaterThanOrEqualTo(0)),
});

export function decodeIssueWsTicketResponse(
  raw: unknown,
): ClientWireDecodeResult<IssueWsTicketResponse> {
  if (hasUnsafeStructure(raw)) {
    return { ok: false, code: "INVALID_FRAME" };
  }
  const decoded = Schema.decodeUnknownOption(
    IssueWsTicketResponseSchema as unknown as Schema.Decoder<IssueWsTicketResponse, never>,
  )(raw);
  if (Option.isNone(decoded)) {
    return { ok: false, code: "INVALID_FRAME" };
  }
  return { ok: true, value: decoded.value };
}

export const NorthboundDownlinkFrameSchema = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("RPC_RES"),
    rpcId: NonEmptyId,
    ok: Schema.Literal(true),
    serverNowMs: Schema.Finite,
    result: Schema.Unknown,
  }),
  Schema.Struct({
    type: Schema.Literal("RPC_RES"),
    rpcId: NonEmptyId,
    ok: Schema.Literal(false),
    serverNowMs: Schema.Finite,
    error: WireErrorSchema,
  }),
  Schema.Struct({
    type: Schema.Literal("NOTIFY_DATA"),
    agentId: NonEmptyId,
    eventLogId: NonEmptyId,
    prevPts: Schema.Finite,
    toPts: Schema.Finite,
    batch: PlainObject,
    serverNowMs: Schema.Finite,
  }),
  Schema.Struct({
    type: Schema.Literal("NOTIFY_HINT"),
    agentId: NonEmptyId,
    eventLogId: NonEmptyId,
    latestPts: Schema.Finite,
    serverNowMs: Schema.Finite,
  }),
  Schema.Struct({
    type: Schema.Literal("MAILBOX_UPDATED"),
    agentId: NonEmptyId,
    serverNowMs: Schema.Finite,
  }),
  Schema.Struct({
    type: Schema.Literal("OUTPUT_STREAM_FRAME"),
    agentId: NonEmptyId,
    conversationId: NonEmptyId,
    runId: NonEmptyId,
    mode: Schema.Literals(["delta", "replace", "reset"]),
    chunk: Schema.String.check(Schema.isMaxLength(CLIENT_WIRE_LIMITS.MAX_OUTPUT_CHUNK_LENGTH)),
  }),
]);

export function decodeNorthboundDownlinkFrame(
  raw: string,
): ClientWireDecodeResult<NorthboundDownlinkFrame> {
  if (typeof raw !== "string") return { ok: false, code: "MALFORMED_JSON" };
  if (utf8ByteLength(raw) > CLIENT_WIRE_LIMITS.MAX_DOWNLINK_FRAME_BYTES) {
    return { ok: false, code: "FRAME_TOO_LARGE" };
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return { ok: false, code: "MALFORMED_JSON" };
  }
  if (hasUnsafeStructure(parsed)) {
    return { ok: false, code: "INVALID_FRAME" };
  }
  const decoded = Schema.decodeUnknownOption(
    NorthboundDownlinkFrameSchema as unknown as Schema.Decoder<NorthboundDownlinkFrame, never>,
  )(parsed);
  if (Option.isNone(decoded)) {
    return { ok: false, code: "INVALID_FRAME" };
  }
  return { ok: true, value: decoded.value };
}
