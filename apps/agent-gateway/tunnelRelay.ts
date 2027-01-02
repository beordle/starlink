/**
 * 把一个 HTTP 请求或 WebSocket 升级经隧道转给对端（规范 §9.6）。转给谁、谁能转由调用方决定：
 * `/a/{agentId}/*` 见 `endpointProxy.ts`，`/m/{machineId}` 见 `machineHub.ts`。
 *
 * 每个请求由一个 Effect 拥有：调用方离开即中断它，隧道名额与流随 `Scope` 归还。
 * 字节只在 Node 流之间流动，反压由 `pipe` 传递，这里不缓冲正文。
 */
import * as http from "node:http";
import { pipeline, type Duplex } from "node:stream";

import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import type * as Scope from "effect/Scope";

import {
  ENDPOINT_STREAM_LIMITS,
  ProtocolInvariantError,
  forwardableHeaders,
  type EndpointHeaders,
  type EndpointRequestHead,
  type EndpointResponseHead,
} from "@starlink/gateway-contracts";
import { formatRawHttpResponseHead } from "@starlink/platform/httpSecurity";
import type { OutboundTunnelStream, TunnelConnection } from "@starlink/tunnel-forward/transport";

export interface TunnelRelayOptions {
  readonly fork: (effect: Effect.Effect<void>) => Fiber.Fiber<void> | null;
  readonly responseHeadTimeoutMs?: number;
  readonly maxLifetimeMs?: number;
}

export interface RelayRequest {
  /** 取得隧道；占用的名额随这次转发结束而归还。 */
  readonly connect: Effect.Effect<
    { readonly connection: TunnelConnection; readonly workerConnSeq: number },
    ProtocolInvariantError,
    Scope.Scope
  >;
  readonly path: string;
  readonly requestId: string;
  /** 转给对端的请求头；逐跳的头总会去掉。 */
  readonly forwardsHeader: (name: string) => boolean;
  readonly req: http.IncomingMessage;
  /** 在升级请求中同样可用，直到确认 `101`。 */
  readonly res: http.ServerResponse;
  readonly upgrade?: UpgradeSocket;
}

/** 已确认升级为 WebSocket 时的原始连接。 */
export interface UpgradeSocket {
  readonly socket: Duplex;
  /** 随升级请求一起到达的首批字节。 */
  readonly first: Buffer;
}

const SECURITY_HEADERS = {
  "content-security-policy": "sandbox; default-src 'none'",
  "x-content-type-options": "nosniff",
  "x-frame-options": "DENY",
};

/** 这些响应头会影响所有 Agent 共用的主域名。 */
const WITHHELD_RESPONSE_HEADERS = new Set([
  "alt-svc",
  "clear-site-data",
  "service-worker-allowed",
  "set-cookie",
  "strict-transport-security",
]);
const forwardsToCaller = (name: string): boolean => !WITHHELD_RESPONSE_HEADERS.has(name);

const STATUS_BY_CODE: Readonly<Record<string, number>> = {
  AGENT_OFFLINE: 503,
  MACHINE_OFFLINE: 503,
  GATEWAY_DRAINING: 503,
  MACHINE_TICKET_INVALID: 401,
  QUOTA_EXCEEDED: 503,
  CREDENTIAL_REVOKED: 403,
  AUTH_FORBIDDEN: 403,
  ENDPOINT_NOT_CONFIGURED: 404,
  ENDPOINT_UPSTREAM_TIMEOUT: 504,
};

export const toProtocolError = (err: unknown): ProtocolInvariantError =>
  err instanceof ProtocolInvariantError
    ? err
    : new ProtocolInvariantError(
        "ENDPOINT_PROXY_FAILED",
        err instanceof Error ? err.message : String(err),
        false,
      );

const MAX_RESPONSE_HEADERS = 128;
const MAX_RESPONSE_HEAD_BYTES = 16 * 1024;

/** Host 不可信：校验形状、大小上限与头的内容，防止借响应头耗尽内存或注入额外的头。 */
function parseResponseHead(raw: unknown, upgrade: boolean): EndpointResponseHead {
  const { status, headers } = (raw ?? {}) as { status?: unknown; headers?: unknown };
  const valid =
    Number.isInteger(status) &&
    ((status as number) === 101 ? upgrade : (status as number) >= 200 && (status as number) <= 599) &&
    typeof headers === "object" &&
    headers !== null &&
    !Array.isArray(headers);
  if (!valid) throw new ProtocolInvariantError("PROTOCOL_ERROR", "Malformed response head", false);
  let headerCount = 0;
  let totalBytes = 0;
  for (const [name, value] of Object.entries(headers as Record<string, unknown>)) {
    try {
      http.validateHeaderName(name);
    } catch {
      throw new ProtocolInvariantError("PROTOCOL_ERROR", "Invalid response header name", false);
    }
    const items = Array.isArray(value) ? value : [value];
    for (const item of items) {
      if (typeof item !== "string") {
        throw new ProtocolInvariantError("PROTOCOL_ERROR", "Response header value must be string", false);
      }
      headerCount += 1;
      totalBytes += Buffer.byteLength(name, "utf8") + Buffer.byteLength(item, "utf8") + 4;
      if (headerCount > MAX_RESPONSE_HEADERS || totalBytes > MAX_RESPONSE_HEAD_BYTES) {
        throw new ProtocolInvariantError("PROTOCOL_ERROR", "Response head exceeds size limits", false);
      }
      try {
        http.validateHeaderValue(name, item);
      } catch {
        throw new ProtocolInvariantError("PROTOCOL_ERROR", "Invalid response header value", false);
      }
    }
  }
  return {
    status: status as number,
    headers: forwardableHeaders(headers as EndpointHeaders, forwardsToCaller),
  };
}

const waitForEnd = (
  start: (done: (err?: Error | null) => void) => void,
): Effect.Effect<void, ProtocolInvariantError> =>
  Effect.callback((resume) => {
    start((err) => resume(err ? Effect.fail(toProtocolError(err)) : Effect.void));
  });

export const reportFailure = (res: http.ServerResponse, err: ProtocolInvariantError): void => {
  if (res.headersSent) {
    // 状态码已送出，只能切断连接，让调用方知道响应不完整。
    res.destroy();
    return;
  }
  const status = STATUS_BY_CODE[err.code] ?? 502;
  res.writeHead(status, {
    "Content-Type": "application/json",
    ...(status === 503 ? { "Retry-After": "3" } : {}),
  });
  res.end(JSON.stringify({ code: err.code, message: err.message, retryable: err.retryable }));
};

export function makeTunnelRelay(opts: TunnelRelayOptions) {
  const responseHeadTimeoutMs =
    opts.responseHeadTimeoutMs ?? ENDPOINT_STREAM_LIMITS.RESPONSE_HEAD_TIMEOUT_MS;
  const maxLifetimeMs = opts.maxLifetimeMs ?? ENDPOINT_STREAM_LIMITS.MAX_LIFETIME_MS;

  const openStream = (connection: TunnelConnection, head: EndpointRequestHead) =>
    Effect.acquireRelease(
      Effect.try({
        try: () => connection.openStream(head, "endpoint_http"),
        catch: toProtocolError,
      }),
      (stream) => Effect.sync(() => stream.destroy()),
    );

  /** 时限从请求体发完算起，上传再久也不会误判服务没有响应。 */
  const awaitResponseHead = (stream: OutboundTunnelStream, upgrade: boolean) =>
    Effect.tryPromise({
      try: async () => parseResponseHead(await stream.responseHead, upgrade),
      catch: toProtocolError,
    }).pipe(
      Effect.raceFirst(
        (upgrade ? Effect.void : waitForEnd((done) => stream.once("finish", () => done()))).pipe(
          Effect.andThen(Effect.sleep(`${responseHeadTimeoutMs} millis`)),
          Effect.andThen(
            Effect.fail(
              new ProtocolInvariantError(
                "ENDPOINT_UPSTREAM_TIMEOUT",
                "Timed out waiting for the endpoint to respond",
                false,
              ),
            ),
          ),
        ),
      ),
    );

  const exchange = Effect.fnUntraced(function* (
    { connect, path, requestId, forwardsHeader, req, res, upgrade }: RelayRequest,
    onUpgraded: () => void,
  ) {
    const { connection, workerConnSeq } = yield* connect;
    const hasUnsizedBody = req.headers["transfer-encoding"] !== undefined;
    const stream = yield* openStream(connection, {
      requestId,
      expectedWorkerConnSeq: workerConnSeq,
      method: req.method ?? "GET",
      path,
      headers: {
        ...forwardableHeaders(req.headers, forwardsHeader),
        ...(hasUnsizedBody ? { "transfer-encoding": "chunked" } : {}),
      },
      upgrade: upgrade !== undefined,
    });
    if (!upgrade) req.pipe(stream);

    const { status, headers } = yield* awaitResponseHead(stream, upgrade !== undefined);
    if (upgrade && status === 101) {
      const { socket, first } = upgrade;
      onUpgraded();
      res.detachSocket(socket as Parameters<typeof res.detachSocket>[0]);
      socket.write(
        formatRawHttpResponseHead(101, "Switching Protocols", {
          connection: "Upgrade",
          upgrade: "websocket",
          ...headers,
        }),
      );
      if (first.byteLength > 0) stream.write(first);
      socket.pipe(stream);
      return yield* waitForEnd((done) => pipeline(stream, socket, done));
    }

    const rawContentType = headers["content-type"];
    const contentType = Array.isArray(rawContentType)
      ? rawContentType.join(", ")
      : String(rawContentType ?? "");
    if (
      /text\/html|application\/xhtml\+xml|image\/svg\+xml|text\/xml|application\/xml|application\/[a-z0-9.+-]+\+xml|multipart\/x-mixed-replace/i.test(
        contentType,
      )
    ) {
      const { "x-frame-options": _, ...blocked } = SECURITY_HEADERS;
      res.writeHead(406, { ...blocked, "content-type": "text/plain; charset=utf-8" });
      res.end("HTML_REQUIRES_PREVIEW_ORIGIN");
      return;
    }
    // 没有类型时浏览器会自行猜测，可能当成 HTML。
    const untyped = headers["content-type"] === undefined && status !== 204 && status !== 304;
    res.writeHead(status, {
      ...(headers as http.OutgoingHttpHeaders),
      ...(untyped ? { "content-type": "application/octet-stream" } : {}),
      ...SECURITY_HEADERS,
    });
    // 正文可能很久以后才来（SSE），先让调用方拿到响应头。
    res.flushHeaders();
    yield* waitForEnd((done) => pipeline(stream, res, done));
  }, Effect.scoped);

  /** 鉴权已通过。 */
  return (request: RelayRequest): void => {
    const { req, res, upgrade } = request;
    const caller = upgrade?.socket ?? res;
    if (caller.destroyed) return;
    let upgraded = false;
    let fiber: Fiber.Fiber<void> | null = null;
    const onCallerClose = (): void => {
      fiber?.interruptUnsafe();
    };
    caller.once("close", onCallerClose);
    fiber = opts.fork(
      exchange(request, () => {
        upgraded = true;
      }).pipe(
        Effect.timeoutOrElse({
          duration: `${maxLifetimeMs} millis`,
          orElse: () =>
            Effect.fail(
              new ProtocolInvariantError("CANCELLED", "Stream reached its maximum lifetime", true),
            ),
        }),
        Effect.catchCause((cause) =>
          Effect.sync(() => {
            if (Cause.hasInterruptsOnly(cause)) return;
            if (upgraded) {
              upgrade?.socket.destroy();
              return;
            }
            reportFailure(res, toProtocolError(Cause.squash(cause)));
          }),
        ),
        Effect.ensuring(
          Effect.sync(() => {
            caller.off("close", onCallerClose);
            // 没读完的请求体要排空，否则这条长连接无法承接下一个请求。
            req.unpipe();
            req.resume();
          }),
        ),
      ),
    );
    if (!fiber) {
      caller.off("close", onCallerClose);
      reportFailure(
        res,
        new ProtocolInvariantError("GATEWAY_DRAINING", "Gateway Pod is shutting down", true),
      );
    }
  };
}
