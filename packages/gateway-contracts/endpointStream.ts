/**
 * Agent Endpoint 流式转发的契约（规范 §9.6）：每条流的两个方向都先送一个头，再送字节。
 * 帧格式属于具体传输，不在这里。
 */

/** 两端一致才能开流；头的含义或帧格式变化时递增。 */
export const ENDPOINT_STREAM_PROTOCOL = 2;

export const ENDPOINT_STREAM_LIMITS = {
  /** 每条流每个方向的接收额度。 */
  WINDOW_BYTES: 256 * 1024,
  /** 单流额度用尽且毫无进展多久后重置。 */
  STALL_TIMEOUT_MS: 120_000,
  /** 请求体发完后等待响应头的时间。 */
  RESPONSE_HEAD_TIMEOUT_MS: 60_000,
  /** 请求只在开始时鉴权一次，因此流不能无限延续。 */
  MAX_LIFETIME_MS: 60 * 60_000,
} as const;

export type ForwardStreamMode = "interactive" | "batch" | "endpoint_http";

export type ForwardStreamResetCode =
  | "CANCELLED"
  | "SLOW_CONSUMER"
  | "STALE_ROUTE"
  | "EPOCH_FENCED"
  | "QUOTA_EXCEEDED"
  | "PROTOCOL_ERROR"
  | "DRAIN_DEADLINE"
  | "CREDENTIAL_REVOKED"
  | "ENDPOINT_NOT_CONFIGURED"
  | "UPSTREAM_ERROR";

export type EndpointHeaders = Readonly<Record<string, string | readonly string[]>>;

export interface EndpointRequestHead {
  readonly requestId: string;
  readonly expectedWorkerConnSeq: number;
  readonly authorityEpoch?: number;
  readonly method: string;
  /** 归一化后的路径与查询串。 */
  readonly path: string;
  readonly headers: EndpointHeaders;
  /** 请求升级为 WebSocket；响应头状态为 101 时，其后两个方向都是原始字节。 */
  readonly upgrade: boolean;
}

export interface EndpointResponseHead {
  readonly status: number;
  readonly headers: EndpointHeaders;
}

const HOP_BY_HOP = new Set([
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "proxy-connection",
  "te",
  "trailer",
  "transfer-encoding",
  "upgrade",
]);

/** 去掉只对单跳连接有意义的头，包括 `Connection` 点名的那些；其余由 `keep` 决定。 */
export function forwardableHeaders(
  headers: Readonly<Record<string, string | readonly string[] | undefined>>,
  keep: (name: string) => boolean,
): EndpointHeaders {
  const named = new Set<string>();
  for (const [rawName, value] of Object.entries(headers)) {
    if (rawName.toLowerCase() !== "connection" || value === undefined) continue;
    const values = Array.isArray(value) ? value : [value];
    for (const item of values) {
      for (const token of String(item).split(",")) {
        const clean = token.trim().toLowerCase();
        if (clean.length > 0) named.add(clean);
      }
    }
  }
  const kept: Record<string, string | readonly string[]> = {};
  for (const [rawName, value] of Object.entries(headers)) {
    const name = rawName.toLowerCase();
    if (value === undefined || HOP_BY_HOP.has(name) || named.has(name) || !keep(name)) continue;
    kept[name] = value;
  }
  return kept;
}
