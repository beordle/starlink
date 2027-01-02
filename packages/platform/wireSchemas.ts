/**
 * 全网络边界的 `effect/Schema` 严格运行期解码器。
 *
 * 彻底替代各入口的裸 `JSON.parse(...) as Frame`：
 * 1. 先校验字节上限，防止超大帧进入解析器；
 * 2. 解析后遍历防原型污染（拒绝 `__proto__` / `constructor` / `prototype` 自有键）与嵌套深度炸弹（≤ 32 层）；
 * 3. 用 `effect/Schema` 校验帧类型、必填字段、有限数值与字符串/数组长度上限；
 * 4. 绝不向调用方抛出未捕获异常，统一返回可判别结果 `{ ok: true, value } | { ok: false, code, reason }`。
 */
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import {
  MAX_BINDINGS_PER_MACHINE,
  utf8ByteLength,
  type AgentPublicJwk,
  type GatewayToMachineFrame,
  type IssueWsTicketRequest,
  type NorthboundRpcRequest,
  type SouthboundControlGatewayToHostFrame,
  type SouthboundControlHostToGatewayFrame,
  type SouthboundDataFrame,
} from "@starlink/gateway-contracts";

export const WIRE_LIMITS = {
  MAX_HELLO_BYTES: 8 * 1024,
  MAX_CONTROL_FRAME_BYTES: 1024 * 1024,
  MAX_DATA_FRAME_BYTES: 256 * 1024,
  MAX_MACHINE_FRAME_BYTES: 256 * 1024,
  MAX_TUNNEL_JSON_BYTES: 64 * 1024,
  MAX_TICKET_REQ_BYTES: 4 * 1024,
  MAX_JSON_DEPTH: 32,
  MAX_ID_LENGTH: 256,
  MAX_PROOF_LENGTH: 8192,
  MAX_TEXT_LENGTH: 256 * 1024,
  MAX_ERROR_MESSAGE_LENGTH: 4096,
  MAX_ARRAY_LENGTH: 512,
} as const;

export type WireDecodeFailureCode = "FRAME_TOO_LARGE" | "MALFORMED_JSON" | "INVALID_FRAME";

export type WireDecodeResult<T> =
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly code: WireDecodeFailureCode; readonly reason: string };

const FORBIDDEN_KEYS = new Set(["__proto__", "constructor", "prototype"]);

/** 检查任意 JSON 值中是否存在原型污染键或超出允许的嵌套深度。 */
export function hasUnsafeJsonStructure(value: unknown, maxDepth = WIRE_LIMITS.MAX_JSON_DEPTH): boolean {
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
      stack.push({
        node: (cur.node as Record<string, unknown>)[key],
        depth: cur.depth + 1,
      });
    }
  }
  return false;
}

/** 安全解析 JSON 文本：先验字节上限，再验原型污染与深度上限，绝不抛异常。 */
export function safeParseJsonText(raw: string, maxBytes: number): WireDecodeResult<unknown> {
  if (typeof raw !== "string") {
    return { ok: false, code: "MALFORMED_JSON", reason: "Payload is not text" };
  }
  if (utf8ByteLength(raw) > maxBytes) {
    return { ok: false, code: "FRAME_TOO_LARGE", reason: `Frame exceeds ${maxBytes} bytes` };
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return { ok: false, code: "MALFORMED_JSON", reason: "Malformed JSON" };
  }
  if (hasUnsafeJsonStructure(parsed)) {
    return { ok: false, code: "INVALID_FRAME", reason: "Unsafe JSON structure or prototype key" };
  }
  return { ok: true, value: parsed };
}

function decodeWithSchema<T>(
  raw: string,
  maxBytes: number,
  schema: Schema.Top,
): WireDecodeResult<T> {
  const parsed = safeParseJsonText(raw, maxBytes);
  if (!parsed.ok) return parsed;
  const decoded = Schema.decodeUnknownOption(schema as Schema.Decoder<T, never>)(parsed.value);
  if (Option.isNone(decoded)) {
    return { ok: false, code: "INVALID_FRAME", reason: "Frame failed schema validation" };
  }
  return { ok: true, value: decoded.value };
}

// ---------------- 基础受限原子 Schema ----------------

const NonEmptyId = Schema.String.check(Schema.isMinLength(1)).check(
  Schema.isMaxLength(WIRE_LIMITS.MAX_ID_LENGTH),
);
const BoundedStr = Schema.String.check(Schema.isMaxLength(WIRE_LIMITS.MAX_TEXT_LENGTH));
const ProofStr = Schema.String.check(Schema.isMinLength(1)).check(
  Schema.isMaxLength(WIRE_LIMITS.MAX_PROOF_LENGTH),
);
const ShortStr = Schema.String.check(Schema.isMaxLength(1024));
const ErrorMsgStr = Schema.String.check(Schema.isMaxLength(WIRE_LIMITS.MAX_ERROR_MESSAGE_LENGTH));
const FiniteNum = Schema.Finite;
const PlainObject = Schema.Record(Schema.String, Schema.Unknown);

const WireErrorSchema = Schema.Struct({
  code: NonEmptyId,
  message: ErrorMsgStr,
  retryable: Schema.Boolean,
});

const PublicJwkSchema = Schema.Struct({
  kty: Schema.Literal("OKP"),
  crv: Schema.Literal("Ed25519"),
  x: NonEmptyId,
});

const MachineBindingAccessSchema = Schema.Struct({
  bindingId: NonEmptyId,
  agentId: NonEmptyId,
  authorityEpoch: FiniteNum,
});

const MachineAccessSchema = Schema.Struct({
  bindings: Schema.Array(MachineBindingAccessSchema).check(
    Schema.isMaxLength(MAX_BINDINGS_PER_MACHINE * 2),
  ),
});

const MachineTicketGrantSchema = Schema.Struct({
  ticket: ProofStr,
  machineId: NonEmptyId,
  workspaceDir: ShortStr,
  directUrl: Schema.optionalKey(ShortStr),
});

// ---------------- 1. 通用南向首帧 Hello（Control / Data / Machine） ----------------

export const SouthHelloEnvelopeSchema = Schema.Struct({
  type: NonEmptyId,
  proof: ProofStr,
});

export function decodeSouthHelloEnvelope(
  raw: string,
  maxBytes = WIRE_LIMITS.MAX_HELLO_BYTES,
): WireDecodeResult<Record<string, unknown> & { readonly type: string; readonly proof: string }> {
  const parsed = safeParseJsonText(raw, maxBytes);
  if (!parsed.ok) return parsed;
  if (parsed.value === null || typeof parsed.value !== "object" || Array.isArray(parsed.value)) {
    return { ok: false, code: "INVALID_FRAME", reason: "Hello must be a JSON object" };
  }
  const checked = Schema.decodeUnknownOption(SouthHelloEnvelopeSchema)(parsed.value);
  if (Option.isNone(checked)) {
    return { ok: false, code: "INVALID_FRAME", reason: "Hello missing valid type or proof" };
  }
  return {
    ok: true,
    value: parsed.value as Record<string, unknown> & { readonly type: string; readonly proof: string },
  };
}

// ---------------- 2. 南向 Control（Host -> Gateway） ----------------

export const SouthboundControlHostToGatewaySchema = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("SOUTH_HELLO"),
    proof: ProofStr,
    protocolVersion: Schema.optionalKey(FiniteNum),
    eventLogId: NonEmptyId,
    headPts: FiniteNum,
    hasPendingApprovals: Schema.Boolean,
    workerConnSeq: Schema.optionalKey(FiniteNum),
  }),
  Schema.Struct({
    type: Schema.Literal("SOUTH_CREDENTIAL_ROTATE"),
    proof: ProofStr,
  }),
  Schema.Struct({
    type: Schema.Literal("SOUTH_PONG"),
    nonce: NonEmptyId,
    headPts: FiniteNum,
  }),
  Schema.Struct({
    type: Schema.Literal("SOUTH_HOST_STATE"),
    busy: Schema.Boolean,
    eventLogId: NonEmptyId,
    headPts: FiniteNum,
  }),
  Schema.Struct({
    type: Schema.Literal("SOUTH_MACHINE_TICKET_REQ"),
    requestId: NonEmptyId,
  }),
  Schema.Struct({
    type: Schema.Literal("SOUTH_COMMITTED_BATCH"),
    eventLogId: NonEmptyId,
    prevPts: FiniteNum,
    batch: PlainObject,
    hasPendingApprovals: Schema.Boolean,
  }),
  Schema.Struct({
    type: Schema.Literal("SOUTH_PUSH_SIGNALS"),
    signals: Schema.Array(PlainObject).check(Schema.isMaxLength(WIRE_LIMITS.MAX_ARRAY_LENGTH)),
  }),
  Schema.Struct({
    type: Schema.Literal("SOUTH_RPC_RES"),
    rpcId: NonEmptyId,
    ok: Schema.Literal(true),
    hostEventLogId: NonEmptyId,
    result: Schema.Unknown,
  }),
  Schema.Struct({
    type: Schema.Literal("SOUTH_RPC_RES"),
    rpcId: NonEmptyId,
    ok: Schema.Literal(false),
    hostEventLogId: NonEmptyId,
    error: WireErrorSchema,
  }),
]);

export function decodeSouthboundControlHostToGatewayFrame(
  raw: string,
): WireDecodeResult<SouthboundControlHostToGatewayFrame> {
  return decodeWithSchema<SouthboundControlHostToGatewayFrame>(
    raw,
    WIRE_LIMITS.MAX_CONTROL_FRAME_BYTES,
    SouthboundControlHostToGatewaySchema,
  );
}

// ---------------- 3. 南向 Control（Gateway -> Host） ----------------

const SouthRpcMethodSchema = Schema.Literals([
  "host.getDifference",
  "host.getTimelineRange",
  "host.loadOlderConversations",
  "host.getRunPromptDetail",
  "host.getRecoveryScope",
  "host.resumeConversationQueue",
  "host.consumeMailboxCommand",
  "host.reconcileOrCloseEligibility",
  "host.hasCommandReceipt",
]);

export const SouthboundControlGatewayToHostSchema = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("SOUTH_CHALLENGE"),
    nonce: NonEmptyId,
  }),
  Schema.Struct({
    type: Schema.Literal("SOUTH_WELCOME"),
    connectionGeneration: FiniteNum,
    authorityEpoch: FiniteNum,
    serverNowMs: FiniteNum,
    gatewayId: Schema.optionalKey(NonEmptyId),
    bootId: Schema.optionalKey(NonEmptyId),
    connId: Schema.optionalKey(NonEmptyId),
  }),
  Schema.Struct({
    type: Schema.Literal("SOUTH_CREDENTIAL_ROTATED"),
    credentialId: NonEmptyId,
  }),
  Schema.Struct({
    type: Schema.Literal("SOUTH_PING"),
    nonce: NonEmptyId,
    ackedPongNonce: Schema.optionalKey(NonEmptyId),
    serverNowMs: FiniteNum,
  }),
  Schema.Struct({
    type: Schema.Literal("SOUTH_PUB_ACK"),
    ackedPts: Schema.optionalKey(FiniteNum),
    ackedPushIds: Schema.optionalKey(
      Schema.Array(NonEmptyId).check(Schema.isMaxLength(WIRE_LIMITS.MAX_ARRAY_LENGTH)),
    ),
  }),
  Schema.Struct({
    type: Schema.Literal("ENSURE_FORWARD_TUNNEL"),
    pool: Schema.Literal("forward"),
    requestId: NonEmptyId,
    targetClusterId: NonEmptyId,
    deadlineMs: FiniteNum,
  }),
  Schema.Struct({
    type: Schema.Literal("SOUTH_DRAIN"),
    earliestRedialAtMs: FiniteNum,
    spreadMs: FiniteNum,
    hardCloseAtMs: FiniteNum,
    reason: ShortStr,
  }),
  Schema.Struct({
    type: Schema.Literal("SOUTH_MACHINE_TICKET_RES"),
    requestId: NonEmptyId,
    ok: Schema.Literal(true),
    grant: MachineTicketGrantSchema,
  }),
  Schema.Struct({
    type: Schema.Literal("SOUTH_MACHINE_TICKET_RES"),
    requestId: NonEmptyId,
    ok: Schema.Literal(false),
    error: WireErrorSchema,
  }),
  Schema.Struct({
    type: Schema.Literal("SOUTH_RPC_REQ"),
    rpcId: NonEmptyId,
    method: SouthRpcMethodSchema,
    params: PlainObject,
  }),
]);

export function decodeSouthboundControlGatewayToHostFrame(
  raw: string,
): WireDecodeResult<SouthboundControlGatewayToHostFrame> {
  return decodeWithSchema<SouthboundControlGatewayToHostFrame>(
    raw,
    WIRE_LIMITS.MAX_CONTROL_FRAME_BYTES,
    SouthboundControlGatewayToHostSchema,
  );
}

// ---------------- 4. 南向 Data / Forward 短消息帧 ----------------

export const SouthboundDataFrameSchema = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("SOUTH_CHALLENGE"),
    nonce: NonEmptyId,
  }),
  Schema.Struct({
    type: Schema.Literal("DATA_HELLO"),
    proof: ProofStr,
    workerConnSeq: Schema.optionalKey(FiniteNum),
    requestId: Schema.optionalKey(NonEmptyId),
    streamProtocol: Schema.optionalKey(FiniteNum),
  }),
  Schema.Struct({
    type: Schema.Literal("DATA_WELCOME"),
    streamProtocol: Schema.optionalKey(FiniteNum),
    connId: NonEmptyId,
    gatewayId: NonEmptyId,
    bootId: NonEmptyId,
    serverNowMs: FiniteNum,
  }),
  Schema.Struct({
    type: Schema.Literal("DATA_OUTPUT_CHUNK"),
    conversationId: NonEmptyId,
    runId: NonEmptyId,
    mode: Schema.Literals(["delta", "replace", "reset"]),
    chunk: BoundedStr,
  }),
  Schema.Struct({
    type: Schema.Literal("FWD_DRAIN"),
    earliestRedialAtMs: FiniteNum,
    spreadMs: FiniteNum,
    hardCloseAtMs: FiniteNum,
  }),
]);

export function decodeSouthboundDataFrame(raw: string): WireDecodeResult<SouthboundDataFrame> {
  return decodeWithSchema<SouthboundDataFrame>(
    raw,
    WIRE_LIMITS.MAX_DATA_FRAME_BYTES,
    SouthboundDataFrameSchema,
  );
}

// ---------------- 5. 北向客户端 RPC 请求（Client -> Gateway） ----------------

const NonNegInt = Schema.Int.check(Schema.isGreaterThanOrEqualTo(0));
const BoundedPositiveLimit = Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 500 }));
const BoundedDiffMaxBytes = Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 256 * 1024 }));
const BoundedHotWindowLimit = Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 500 }));
const RunIdStr = Schema.String.check(Schema.isMinLength(1)).check(Schema.isMaxLength(4096));
const AccessTokenStr = Schema.String.check(Schema.isMinLength(1)).check(
  Schema.isMaxLength(16 * 1024),
);
const FolderSchema = Schema.Literals(["primary", "automation", "archived"]);
const ChatListCursorSchema = Schema.Struct({
  pinOrder: FiniteNum,
  lastActivityAtMs: FiniteNum,
  agentId: Schema.optionalKey(NonEmptyId),
  conversationId: NonEmptyId,
});
const ExpectedRecoveryScopeSchema = Schema.Struct({
  log: NonEmptyId,
  ids: Schema.Array(NonEmptyId).check(Schema.isMaxLength(WIRE_LIMITS.MAX_ARRAY_LENGTH)),
  blockingAttemptIds: Schema.optionalKey(
    Schema.Array(NonEmptyId).check(Schema.isMaxLength(WIRE_LIMITS.MAX_ARRAY_LENGTH)),
  ),
  scopeDigest: Schema.optionalKey(NonEmptyId),
});

export const NorthboundRpcEnvelopeSchema = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("RPC_REQ"),
    rpcId: NonEmptyId,
    method: Schema.Literal("ping"),
    params: Schema.optionalKey(PlainObject),
  }),
  Schema.Struct({
    type: Schema.Literal("RPC_REQ"),
    rpcId: NonEmptyId,
    method: Schema.Literal("auth.refresh"),
    params: Schema.Struct({
      accessToken: AccessTokenStr,
    }),
  }),
  Schema.Struct({
    type: Schema.Literal("RPC_REQ"),
    rpcId: NonEmptyId,
    method: Schema.Literal("sync.getDifference"),
    params: Schema.Struct({
      agentId: NonEmptyId,
      eventLogId: Schema.NullOr(NonEmptyId),
      afterPts: Schema.NullOr(NonNegInt),
      maxBytes: Schema.optionalKey(BoundedDiffMaxBytes),
      hotWindowLimit: Schema.optionalKey(BoundedHotWindowLimit),
    }),
  }),
  Schema.Struct({
    type: Schema.Literal("RPC_REQ"),
    rpcId: NonEmptyId,
    method: Schema.Literal("sync.ack"),
    params: Schema.Struct({
      agentId: NonEmptyId,
      eventLogId: NonEmptyId,
      toPts: NonNegInt,
    }),
  }),
  Schema.Struct({
    type: Schema.Literal("RPC_REQ"),
    rpcId: NonEmptyId,
    method: Schema.Literal("timeline.getRange"),
    params: Schema.Struct({
      agentId: NonEmptyId,
      conversationId: NonEmptyId,
      fromSeq: NonNegInt,
      toSeq: NonNegInt,
    }),
  }),
  Schema.Struct({
    type: Schema.Literal("RPC_REQ"),
    rpcId: NonEmptyId,
    method: Schema.Literal("chatList.loadOlder"),
    params: Schema.Struct({
      agentId: NonEmptyId,
      folder: FolderSchema,
      cursor: ChatListCursorSchema,
      limit: BoundedPositiveLimit,
    }),
  }),
  Schema.Struct({
    type: Schema.Literal("RPC_REQ"),
    rpcId: NonEmptyId,
    method: Schema.Literal("run.getPromptDetail"),
    params: Schema.Struct({
      agentId: NonEmptyId,
      conversationId: NonEmptyId,
      runId: RunIdStr,
    }),
  }),
  Schema.Struct({
    type: Schema.Literal("RPC_REQ"),
    rpcId: NonEmptyId,
    method: Schema.Literal("recovery.getScope"),
    params: Schema.Struct({
      agentId: NonEmptyId,
      conversationId: NonEmptyId,
    }),
  }),
  Schema.Struct({
    type: Schema.Literal("RPC_REQ"),
    rpcId: NonEmptyId,
    method: Schema.Literal("recovery.resumeQueue"),
    params: Schema.Struct({
      agentId: NonEmptyId,
      conversationId: NonEmptyId,
      commandId: NonEmptyId,
      expectedRecovery: Schema.optionalKey(ExpectedRecoveryScopeSchema),
      nowMs: Schema.optionalKey(NonNegInt),
    }),
  }),
  Schema.Struct({
    type: Schema.Literal("RPC_REQ"),
    rpcId: NonEmptyId,
    method: Schema.Literal("command.submit"),
    params: Schema.Struct({
      agentId: NonEmptyId,
      clientCommandId: NonEmptyId,
      submittedEventLogId: Schema.NullOr(NonEmptyId),
      clientElapsedMs: Schema.optionalKey(NonNegInt),
      command: PlainObject,
    }),
  }),
  Schema.Struct({
    type: Schema.Literal("RPC_REQ"),
    rpcId: NonEmptyId,
    method: Schema.Literal("mailbox.listPending"),
    params: Schema.Struct({
      agentId: NonEmptyId,
    }),
  }),
  Schema.Struct({
    type: Schema.Literal("RPC_REQ"),
    rpcId: NonEmptyId,
    method: Schema.Literal("mailbox.cancel"),
    params: Schema.Struct({
      agentId: NonEmptyId,
      clientCommandId: NonEmptyId,
    }),
  }),
  Schema.Struct({
    type: Schema.Literal("RPC_REQ"),
    rpcId: NonEmptyId,
    method: Schema.Literal("mailbox.getOutcome"),
    params: Schema.Struct({
      agentId: NonEmptyId,
      clientCommandId: NonEmptyId,
      expectedPayloadSha256: Schema.optionalKey(NonEmptyId),
    }),
  }),
]);

export type NorthboundRpcDecodeResult =
  | { readonly ok: true; readonly value: NorthboundRpcRequest }
  | {
      readonly ok: false;
      readonly code: WireDecodeFailureCode;
      readonly reason: string;
      readonly rpcId?: string;
      readonly method?: string;
    };

export function decodeNorthboundRpcRequest(raw: string): NorthboundRpcDecodeResult {
  const parsed = safeParseJsonText(raw, WIRE_LIMITS.MAX_CONTROL_FRAME_BYTES);
  if (!parsed.ok) return parsed;
  const decoded = Schema.decodeUnknownOption(NorthboundRpcEnvelopeSchema)(parsed.value);
  if (Option.isSome(decoded)) {
    return { ok: true, value: decoded.value as unknown as NorthboundRpcRequest };
  }
  const obj =
    parsed.value !== null && typeof parsed.value === "object" && !Array.isArray(parsed.value)
      ? (parsed.value as Record<string, unknown>)
      : null;
  const rpcId =
    obj && obj["type"] === "RPC_REQ" && typeof obj["rpcId"] === "string" && obj["rpcId"].length > 0 && obj["rpcId"].length <= WIRE_LIMITS.MAX_ID_LENGTH
      ? obj["rpcId"]
      : undefined;
  const method =
    obj && typeof obj["method"] === "string" && obj["method"].length > 0 && obj["method"].length <= WIRE_LIMITS.MAX_ID_LENGTH
      ? obj["method"]
      : undefined;
  return {
    ok: false,
    code: "INVALID_FRAME",
    reason: "Northbound RPC failed schema validation",
    ...(rpcId !== undefined ? { rpcId } : {}),
    ...(method !== undefined ? { method } : {}),
  };
}

// ---------------- 6. 网关 -> 机器端帧（Gateway -> Machine Connector） ----------------

export const GatewayToMachineFrameSchema = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("SOUTH_CHALLENGE"),
    nonce: NonEmptyId,
  }),
  Schema.Struct({
    type: Schema.Literal("MACHINE_WELCOME"),
    ticketKey: PublicJwkSchema,
    serverNowMs: FiniteNum,
    access: MachineAccessSchema,
  }),
  Schema.Struct({
    type: Schema.Literal("MACHINE_ACCESS"),
    access: MachineAccessSchema,
  }),
]);

export function decodeGatewayToMachineFrame(raw: string): WireDecodeResult<GatewayToMachineFrame> {
  const res = decodeWithSchema<GatewayToMachineFrame>(
    raw,
    WIRE_LIMITS.MAX_MACHINE_FRAME_BYTES,
    GatewayToMachineFrameSchema,
  );
  if (!res.ok) return res;
  // 额外确认 ticketKey 满足 AgentPublicJwk 结构（类型对齐）
  if (res.value.type === "MACHINE_WELCOME") {
    const _k: AgentPublicJwk = res.value.ticketKey;
    void _k;
  }
  return res;
}

// ---------------- 7. WS 票据签发 HTTP 请求体 ----------------

export const IssueWsTicketRequestSchema = Schema.Struct({
  deviceId: Schema.optionalKey(NonEmptyId),
  platform: Schema.optionalKey(Schema.Literals(["ios", "android", "web", "desktop"])),
  protocolVersion: Schema.optionalKey(FiniteNum),
});

export function decodeIssueWsTicketRequest(
  raw: string,
): WireDecodeResult<Partial<IssueWsTicketRequest>> {
  return decodeWithSchema<Partial<IssueWsTicketRequest>>(
    raw,
    WIRE_LIMITS.MAX_TICKET_REQ_BYTES,
    IssueWsTicketRequestSchema,
  );
}

// ---------------- 8. 隧道二进制帧内嵌 JSON 控制头 ----------------

export function decodeTunnelControlJson(
  payload: Uint8Array,
  maxBytes = WIRE_LIMITS.MAX_TUNNEL_JSON_BYTES,
): WireDecodeResult<Record<string, unknown>> {
  if (payload.byteLength > maxBytes) {
    return { ok: false, code: "FRAME_TOO_LARGE", reason: `Tunnel JSON exceeds ${maxBytes} bytes` };
  }
  const text = Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength).toString("utf8");
  const parsed = safeParseJsonText(text, maxBytes);
  if (!parsed.ok) return parsed;
  if (parsed.value === null || typeof parsed.value !== "object" || Array.isArray(parsed.value)) {
    return { ok: false, code: "INVALID_FRAME", reason: "Tunnel JSON payload must be a plain object" };
  }
  return { ok: true, value: parsed.value as Record<string, unknown> };
}
