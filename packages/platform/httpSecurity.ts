/**
 * HTTP / Upgrade / 原始套接字响应边界安全原语。
 *
 * 所有对外 HTTP 服务（网关、编排方、cloudfs-metadata、机器直连入口、引擎回环端点）统一收口到这里：
 * 1. `parseRequestUrl`：安全解析 `req.url`，绝不向 Node.js 同步事件回调抛出未捕获 `TypeError [ERR_INVALID_URL]`；
 * 2. `readBoundedBody`：同时强制字节上限与短请求体超时（防 Slowloris 长挂）；
 * 3. `formatRawHttpResponseHead`：对状态行与所有头名/头值执行 `http.validateHeaderName` / `http.validateHeaderValue`，
 *    根治原始 socket 写入场景的 CRLF 注入与 HTTP 响应拆分；
 * 4. `authorizeMetricsRequest`：`/metrics` 最严默认访问控制（默认仅允许直连本机回环且无代理转发头；
 *    启用反代 `trustForwardedFor` 或配置 `metricsToken` 时强制 Bearer 令牌常时间校验）。
 */
import * as http from "node:http";

import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import { ProtocolInvariantError } from "@starlink/gateway-contracts";

import { makeOptionalSecret, timingSafeEqualSecret, type SecretString } from "./secrets.ts";
import { safeParseJsonText } from "./wireSchemas.ts";

const DEFAULT_BODY_TIMEOUT_MS = 10_000;
const MAX_REQUEST_URL_BYTES = 16 * 1024;
const SAFE_STATUS_TEXT = /^[A-Za-z0-9 _.-]{0,64}$/;

/** 安全解析 HTTP/Upgrade 的 `req.url`；非法 URL、超长 URL 或含控制字符时返回 `null`。 */
export function parseRequestUrl(rawUrl: string | undefined, base: string): URL | null {
  const target = rawUrl ?? "/";
  if (
    target.length === 0 ||
    Buffer.byteLength(target, "utf8") > MAX_REQUEST_URL_BYTES ||
    /[\x00-\x1f\x7f]/.test(target)
  ) {
    return null;
  }
  try {
    return new URL(target, base);
  } catch {
    return null;
  }
}

/**
 * Effect 原生有界读取 HTTP 请求体（字节上限 + `Effect.timeoutOption` 独立超时，自动随纤程中断解除监听）。
 * 超长以 `REQUEST_BODY_TOO_LARGE` 失败，超时以 `REQUEST_BODY_TIMEOUT` 失败。
 */
export function readBoundedBodyEffect(
  req: http.IncomingMessage,
  opts: {
    readonly maxBytes: number;
    readonly timeoutMs?: number;
  },
): Effect.Effect<string, ProtocolInvariantError> {
  const timeoutMs = opts.timeoutMs ?? DEFAULT_BODY_TIMEOUT_MS;
  const readStream = Effect.callback<string, ProtocolInvariantError>((resume) => {
    const chunks: Buffer[] = [];
    let size = 0;
    let settled = false;

    const cleanup = (): void => {
      req.off("data", onData);
      req.off("end", onEnd);
      req.off("error", onError);
      req.off("aborted", onAborted);
    };

    const fail = (err: ProtocolInvariantError): void => {
      if (settled) return;
      settled = true;
      cleanup();
      resume(Effect.fail(err));
    };

    const onData = (chunk: Buffer | string): void => {
      if (settled) return;
      const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk, "utf8");
      size += buf.byteLength;
      if (size > opts.maxBytes) {
        fail(new ProtocolInvariantError("REQUEST_BODY_TOO_LARGE", "Request body too large", false));
        return;
      }
      chunks.push(buf);
    };

    const onEnd = (): void => {
      if (settled) return;
      settled = true;
      cleanup();
      resume(Effect.succeed(Buffer.concat(chunks).toString("utf8")));
    };

    const onError = (): void => {
      fail(new ProtocolInvariantError("INVALID_REQUEST", "Request body stream error", false));
    };

    const onAborted = (): void => {
      fail(new ProtocolInvariantError("INVALID_REQUEST", "Request body aborted", false));
    };

    req.on("data", onData);
    req.once("end", onEnd);
    req.once("error", onError);
    req.once("aborted", onAborted);

    return Effect.sync(cleanup);
  });

  return readStream.pipe(
    Effect.timeoutOption(Duration.millis(timeoutMs)),
    Effect.flatMap((opt) =>
      Option.isSome(opt)
        ? Effect.succeed(opt.value)
        : Effect.fail(
            new ProtocolInvariantError("REQUEST_BODY_TIMEOUT", "Request body read timed out", false),
          ),
    ),
  );
}

/**
 * 有界读取 `fetch` `Response` 文本体：先校验 `Content-Length`，再流式累加字节并立即 `cancel()` 超长响应，
 * 防止恶意或异常上游返回超大载荷触发客户端/编排方 OOM。
 */
export function readBoundedFetchText(res: Response, maxBytes: number): Promise<string> {
  const declared = Number(res.headers.get("content-length") ?? "");
  if (Number.isFinite(declared) && declared > maxBytes) {
    const cancel = res.body?.cancel().catch(() => {}) ?? Promise.resolve();
    return cancel.then(() => {
      throw new ProtocolInvariantError("RESPONSE_TOO_LARGE", `Response exceeds ${maxBytes} bytes`, true);
    });
  }
  if (res.body && typeof res.body.getReader === "function") {
    const reader = res.body.getReader();
    const chunks: Uint8Array[] = [];
    let total = 0;
    const pump = (): Promise<string> =>
      reader.read().then(({ done, value }) => {
        if (done) return Buffer.concat(chunks).toString("utf8");
        if (value) {
          total += value.byteLength;
          if (total > maxBytes) {
            return reader
              .cancel()
              .catch(() => {})
              .then(() => {
                throw new ProtocolInvariantError(
                  "RESPONSE_TOO_LARGE",
                  `Response exceeds ${maxBytes} bytes`,
                  true,
                );
              });
          }
          chunks.push(value);
        }
        return pump();
      });
    return pump().finally(() => {
      reader.releaseLock();
    });
  }
  return res.text().then((text) => {
    if (Buffer.byteLength(text, "utf8") > maxBytes) {
      throw new ProtocolInvariantError("RESPONSE_TOO_LARGE", `Response exceeds ${maxBytes} bytes`, true);
    }
    return text;
  });
}

/**
 * 有界读取并安全解析 `fetch` JSON 响应：串联字节上限、`safeParseJsonText`（防原型污染与嵌套深度炸弹）。
 */
export function readBoundedFetchJson(res: Response, maxBytes: number): Promise<unknown> {
  return readBoundedFetchText(res, maxBytes).then((text) => {
    const parsed = safeParseJsonText(text, maxBytes);
    if (!parsed.ok) {
      throw new ProtocolInvariantError(
        parsed.code === "FRAME_TOO_LARGE" ? "RESPONSE_TOO_LARGE" : "INVALID_JSON_RESPONSE",
        parsed.reason,
        true,
      );
    }
    return parsed.value;
  });
}

/**
 * 校验并序列化原始 `HTTP/1.1` 响应头，杜绝状态行与响应头 CRLF 注入。
 */
export function formatRawHttpResponseHead(
  status: number,
  statusText: string,
  headers: Readonly<Record<string, string | readonly string[] | undefined>>,
): string {
  if (!Number.isInteger(status) || status < 100 || status > 599) {
    throw new ProtocolInvariantError("PROTOCOL_ERROR", "Invalid HTTP status code", false);
  }
  const cleanText = SAFE_STATUS_TEXT.test(statusText) ? statusText : (http.STATUS_CODES[status] ?? "");
  const lines: string[] = [`HTTP/1.1 ${status}${cleanText ? ` ${cleanText}` : ""}`];
  for (const [name, rawValue] of Object.entries(headers)) {
    if (rawValue === undefined) continue;
    try {
      http.validateHeaderName(name);
    } catch {
      throw new ProtocolInvariantError("PROTOCOL_ERROR", "Invalid HTTP response header name", false);
    }
    const items = Array.isArray(rawValue) ? rawValue : [rawValue];
    for (const item of items) {
      if (typeof item !== "string") {
        throw new ProtocolInvariantError("PROTOCOL_ERROR", "HTTP response header value must be string", false);
      }
      try {
        http.validateHeaderValue(name, item);
      } catch {
        throw new ProtocolInvariantError("PROTOCOL_ERROR", "Invalid HTTP response header value", false);
      }
      lines.push(`${name}: ${item}`);
    }
  }
  return `${lines.join("\r\n")}\r\n\r\n`;
}

const LOOPBACK_ADDRS = new Set(["127.0.0.1", "::1", "::ffff:127.0.0.1"]);

/**
 * `/metrics` 访问控制（最严默认）：
 * 1. 配置了 `metricsToken` 时，始终要求 `Authorization: Bearer <metricsToken>` 常时间匹配（支持 `Redacted<string>`）；
 * 2. 未配置 `metricsToken` 时：
 *    - 若启用了 `trustForwardedFor`（位于反向代理后），默认一律拒绝（403）；
 *    - 若请求携带 `X-Forwarded-For` / `Forwarded` / `X-Real-IP` 代理头，一律拒绝（403）；
 *    - 仅允许直接来自本机回环套接字（`127.0.0.1` / `::1` / `::ffff:127.0.0.1`）的本机抓取。
 */
export function authorizeMetricsRequest(
  req: http.IncomingMessage,
  opts?: {
    readonly metricsToken?: string | SecretString;
    readonly trustForwardedFor?: boolean;
  },
): { readonly allowed: true } | { readonly allowed: false; readonly status: 401 | 403; readonly reason: string } {
  const secretToken = makeOptionalSecret(opts?.metricsToken, "metricsToken");
  if (secretToken !== undefined) {
    const auth = req.headers.authorization;
    const provided = typeof auth === "string" ? /^Bearer +(\S+)$/i.exec(auth)?.[1] : undefined;
    if (!provided || !timingSafeEqualSecret(secretToken, provided)) {
      return { allowed: false, status: 401, reason: "METRICS_UNAUTHORIZED" };
    }
    return { allowed: true };
  }

  if (opts?.trustForwardedFor) {
    return { allowed: false, status: 403, reason: "METRICS_REQUIRES_TOKEN_BEHIND_PROXY" };
  }
  if (
    req.headers["x-forwarded-for"] !== undefined ||
    req.headers["forwarded"] !== undefined ||
    req.headers["x-real-ip"] !== undefined
  ) {
    return { allowed: false, status: 403, reason: "METRICS_FORWARDED_DENIED" };
  }
  const remote = req.socket?.remoteAddress ?? "";
  if (!LOOPBACK_ADDRS.has(remote)) {
    return { allowed: false, status: 403, reason: "METRICS_LOOPBACK_ONLY" };
  }
  return { allowed: true };
}
