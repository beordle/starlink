/**
 * `/a/{agentId}/*`：把调用方的 HTTP 请求与 WebSocket 升级经隧道转给 Agent 机器上的服务（规范 §9.6）。
 *
 * 每个请求由一个 Effect 拥有：调用方离开即中断它，隧道名额与流随 `Scope` 归还。
 * 字节只在 Node 流之间流动，反压由 `pipe` 传递，这里不缓冲正文。
 */
import { randomUUID } from "node:crypto";
import * as http from "node:http";
import { pipeline, type Duplex } from "node:stream";

import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";

import {
  ENDPOINT_STREAM_LIMITS,
  ENDPOINT_STREAM_PROTOCOL,
  ProtocolInvariantError,
  forwardableHeaders,
  type EndpointHeaders,
  type EndpointRequestHead,
  type EndpointResponseHead,
} from "@starlink/gateway-contracts";
import type { ByomSecurityGate, OnDemandForwardPool } from "@starlink/tunnel-forward";
import type { OutboundTunnelStream, TunnelConnection } from "@starlink/tunnel-forward/transport";

import type { StatelessAgentGateway } from "./kernel.ts";

export interface ForwardTunnel {
  readonly connId: string;
  readonly workerConnSeq: number;
  /** 宿主机声明的流协议版本；旧版本宿主机没有。 */
  readonly streamProtocol: number | undefined;
  readonly connection: TunnelConnection;
}

export interface EndpointProxyOptions {
  readonly kernel: Pick<StatelessAgentGateway, "authorizeLiveEndpointPrecheck">;
  readonly securityGate: ByomSecurityGate;
  readonly poolFor: (agentId: string) => OnDemandForwardPool<ForwardTunnel>;
  readonly isDraining: () => boolean;
  readonly fork: (effect: Effect.Effect<void>) => Fiber.Fiber<void>;
  readonly dialBudgetMs: number;
  readonly responseHeadTimeoutMs?: number;
  readonly maxLifetimeMs?: number;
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

/** 访问令牌与主域名 Cookie 不离开网关；`expect` 已由网关自己应答。 */
const WITHHELD_REQUEST_HEADERS = new Set([
  "authorization",
  "cookie",
  "expect",
  "forwarded",
  "host",
  "x-real-ip",
]);
const forwardsToAgent = (name: string): boolean =>
  !WITHHELD_REQUEST_HEADERS.has(name) && !/^x-(starlink|forwarded)-/.test(name);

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
  QUOTA_EXCEEDED: 503,
  CREDENTIAL_REVOKED: 403,
  AUTH_FORBIDDEN: 403,
  ENDPOINT_NOT_CONFIGURED: 404,
  ENDPOINT_UPSTREAM_TIMEOUT: 504,
};

const toProtocolError = (err: unknown): ProtocolInvariantError =>
  err instanceof ProtocolInvariantError
    ? err
    : new ProtocolInvariantError(
        "ENDPOINT_PROXY_FAILED",
        err instanceof Error ? err.message : String(err),
        false,
      );

/**
 * 归一化路径是解码后的形式，白名单按它判断，因此转发的必须恰好是同一路径：
 * 重新编码，并单独处理会被当作查询串或片段起点的字符。
 */
const encodeSubpath = (normalized: string): string =>
  encodeURI(normalized).replace(/[?#]/g, encodeURIComponent);

/** Host 不可信：校验形状与头的内容，防止借原始升级响应注入额外的头。 */
function parseResponseHead(raw: unknown, upgrade: boolean): EndpointResponseHead {
  const { status, headers } = (raw ?? {}) as { status?: unknown; headers?: unknown };
  const valid =
    Number.isInteger(status) &&
    ((status as number) === 101 ? upgrade : (status as number) >= 200 && (status as number) <= 599) &&
    typeof headers === "object" &&
    headers !== null;
  if (!valid) throw new ProtocolInvariantError("PROTOCOL_ERROR", "Malformed response head", false);
  for (const [name, value] of Object.entries(headers as object)) {
    http.validateHeaderName(name);
    for (const item of Array.isArray(value) ? value : [value]) {
      http.validateHeaderValue(name, item as string);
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

export function makeEndpointProxy(opts: EndpointProxyOptions) {
  const responseHeadTimeoutMs =
    opts.responseHeadTimeoutMs ?? ENDPOINT_STREAM_LIMITS.RESPONSE_HEAD_TIMEOUT_MS;
  const maxLifetimeMs = opts.maxLifetimeMs ?? ENDPOINT_STREAM_LIMITS.MAX_LIFETIME_MS;

  const acquireTunnel = Effect.fnUntraced(function* (agentId: string) {
    const pool = opts.poolFor(agentId);
    const tunnel = yield* pool.acquireStream({ budgetMs: opts.dialBudgetMs });
    if (tunnel.connection.isOpen) return tunnel;
    // 刚断开、关闭事件还没到。请求尚未发出，可以换一条隧道。
    yield* pool.invalidateBrokenTunnel(tunnel, yield* Clock.currentTimeMillis);
    return yield* pool.acquireStream({ budgetMs: opts.dialBudgetMs });
  });

  const openStream = (tunnel: ForwardTunnel, head: EndpointRequestHead) =>
    Effect.acquireRelease(
      Effect.try({
        try: () => {
          if (tunnel.streamProtocol !== ENDPOINT_STREAM_PROTOCOL) {
            throw new ProtocolInvariantError(
              "ENDPOINT_PROTOCOL_MISMATCH",
              "The agent host must be upgraded to the gateway's version to serve endpoints",
              false,
            );
          }
          return tunnel.connection.openStream(head, "endpoint_http");
        },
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
    agentId: string,
    head: EndpointRequestHead,
    req: http.IncomingMessage,
    res: http.ServerResponse,
    upgrade: UpgradeSocket | undefined,
  ) {
    const tunnel = yield* acquireTunnel(agentId);
    const stream = yield* openStream(tunnel, {
      ...head,
      expectedWorkerConnSeq: tunnel.workerConnSeq,
    });
    if (!upgrade) req.pipe(stream);

    const { status, headers } = yield* awaitResponseHead(stream, upgrade !== undefined);
    if (upgrade && status === 101) {
      const { socket, first } = upgrade;
      res.detachSocket(socket as Parameters<typeof res.detachSocket>[0]);
      const lines = Object.entries(headers).flatMap(([name, value]) =>
        (Array.isArray(value) ? value : [value]).map((item) => `${name}: ${item}`),
      );
      socket.write(
        ["HTTP/1.1 101 Switching Protocols", "connection: Upgrade", "upgrade: websocket", ...lines]
          .join("\r\n")
          .concat("\r\n\r\n"),
      );
      if (first.byteLength > 0) stream.write(first);
      socket.pipe(stream);
      return yield* waitForEnd((done) => pipeline(stream, socket, done));
    }

    if (/text\/html|application\/xhtml\+xml/i.test(String(headers["content-type"]))) {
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

  const reportFailure = (res: http.ServerResponse, err: ProtocolInvariantError): void => {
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

  const rejectText = (res: http.ServerResponse, status: number, body: string): void => {
    res.writeHead(status, { "Content-Type": "text/plain; charset=utf-8" });
    res.end(body);
  };

  /** 鉴权已通过。`res` 在升级请求中同样可用，直到确认 `101`。 */
  return (
    req: http.IncomingMessage,
    res: http.ServerResponse,
    reqUrl: URL,
    callerAccountId: string,
    upgrade?: UpgradeSocket,
  ): void => {
    const targetHeader = req.headers["x-starlink-target-pod-ip"];
    const clientRequestedTargetAddress =
      typeof targetHeader === "string" ? targetHeader : undefined;
    const requestIdHeader = req.headers["x-request-id"];
    const requestId =
      typeof requestIdHeader === "string" ? requestIdHeader : `epreq_${randomUUID()}`;

    const precheck = opts.kernel.authorizeLiveEndpointPrecheck({
      path: reqUrl.pathname,
      callerAccountId,
    });
    try {
      opts.securityGate.authorizeStreamOpen({
        callerAccountId,
        // 预检未通过时只为记录并优先报告“指定内网目标”。
        tunnelOwnerAccountId: precheck.ok ? precheck.ownerAccountId : callerAccountId,
        agentId: precheck.ok ? precheck.agentId : (reqUrl.pathname.split("/")[2] ?? "unknown"),
        requestId,
        clientRequestedTargetAddress,
      });
    } catch (err) {
      return rejectText(res, 403, err instanceof ProtocolInvariantError ? err.code : "FORBIDDEN");
    }
    if (!precheck.ok) return rejectText(res, precheck.status, precheck.body);
    if (opts.isDraining()) {
      return reportFailure(
        res,
        new ProtocolInvariantError(
          "GATEWAY_DRAINING",
          "Gateway Pod is draining; retry against healthy Pod",
          true,
        ),
      );
    }

    const hasUnsizedBody = req.headers["transfer-encoding"] !== undefined;
    const head: EndpointRequestHead = {
      requestId,
      expectedWorkerConnSeq: 0,
      method: req.method ?? "GET",
      path: encodeSubpath(precheck.normSubpath) + reqUrl.search,
      headers: {
        ...forwardableHeaders(req.headers, forwardsToAgent),
        ...(hasUnsizedBody ? { "transfer-encoding": "chunked" } : {}),
      },
      upgrade: upgrade !== undefined,
    };

    const caller = upgrade?.socket ?? res;
    if (caller.destroyed) return;
    const fiber = opts.fork(
      exchange(precheck.agentId, head, req, res, upgrade).pipe(
        Effect.timeoutOrElse({
          duration: `${maxLifetimeMs} millis`,
          orElse: () =>
            Effect.fail(
              new ProtocolInvariantError("CANCELLED", "Stream reached its maximum lifetime", true),
            ),
        }),
        Effect.catchCause((cause) =>
          Effect.sync(() => {
            if (!Cause.hasInterruptsOnly(cause)) reportFailure(res, toProtocolError(Cause.squash(cause)));
          }),
        ),
        Effect.ensuring(
          Effect.sync(() => {
            // 没读完的请求体要排空，否则这条长连接无法承接下一个请求。
            req.unpipe();
            req.resume();
          }),
        ),
      ),
    );
    caller.once("close", () => fiber.interruptUnsafe());
  };
}
