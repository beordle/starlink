/**
 * 基于 `effect/http` 与 `@effect/platform-node/NodeHttpServer` 的统一 Effect HTTP 服务内核。
 *
 * 将所有对外 HTTP 服务的共性安全与可靠性收口到单一框架层：
 * 1. `parseRequestUrl` 前置拦截畸形 URL（同步回 400，绝不崩进程）；
 * 2. `NodeHttpServer.makeHandler` + `Effect.interruptible` 托管每个请求的 `Scope` 与纤程，
 *    客户端提前断开或服务关闭时自动中断在途处理；
 * 3. `readEffectJsonBody` / `readEffectTextBody` 同时强制字节上限（413）、独立读体超时（408）、
 *    `safeParseJsonText` 防原型污染与深度炸弹以及 `effect/Schema` 严格校验（400）；
 * 4. 内置 `GET /metrics` 端点并强制走 `authorizeMetricsRequest` 最严默认隔离（`Redacted` 令牌或直连回环）；
 * 5. `mapDomainErrorToHttpResponse` 通过 `Effect.catchTags` 穷举映射 `StarlinkDomainError`，
 *    编译期拦截漏处理错误分支；
 * 6. 通过 `@starlink/platform` `Network.listen` 启动底层 `http.Server`，保持全 mock 仿真 100% 兼容。
 */
import * as http from "node:http";
import type { Duplex } from "node:stream";

import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeHttpServerRequest from "@effect/platform-node/NodeHttpServerRequest";
import * as Cause from "effect/Cause";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";

import { openPlatform, type Network } from "./index.ts";
import {
  AuthError,
  ControlPlaneError,
  MachineError,
  MailboxError,
  RateLimitError,
  TunnelError,
  ValidationError,
  type StarlinkDomainError,
} from "./domainErrors.ts";
import {
  authorizeMetricsRequest,
  parseRequestUrl,
  readBoundedBodyEffect,
} from "./httpSecurity.ts";
import {
  renderPrometheusMetricsEffect,
  snapshotMetricsEffect,
  type InMemorySpanRecorder,
} from "./observability.ts";
import { makeOptionalSecret, type SecretString } from "./secrets.ts";
import { safeParseJsonText } from "./wireSchemas.ts";

export { HttpRouter, HttpServerRequest, HttpServerResponse };

export interface JsonResponseOptions {
  readonly status?: number;
  readonly headers?: Readonly<Record<string, string>>;
}

/** 构造统一 JSON 响应（带 `Content-Type: application/json`；4xx/5xx 可选关闭复用连接）。 */
export function jsonHttpResponse(
  body: unknown,
  opts?: JsonResponseOptions,
): HttpServerResponse.HttpServerResponse {
  const status = opts?.status ?? 200;
  const headers: Record<string, string> = {
    "content-type": "application/json",
    ...(opts?.headers ?? {}),
  };
  return HttpServerResponse.jsonUnsafe(body, { status, headers });
}

/**
 * 强类型有界读体：同时施加字节上限（413）与独立读体超时（408，防 Slowloris），
 * 返回类型化 `ValidationError` 而非未类型化异常。
 */
export function readEffectTextBody(
  request: HttpServerRequest.HttpServerRequest,
  opts: {
    readonly maxBytes: number;
    readonly timeoutMs?: number;
  },
): Effect.Effect<string, ValidationError> {
  const rawReq = NodeHttpServerRequest.toIncomingMessage(request) as http.IncomingMessage;
  return readBoundedBodyEffect(rawReq, opts).pipe(
    Effect.mapError(
      (err) =>
        new ValidationError({
          code: err.code,
          message: err.message,
          retryable: err.retryable,
        }),
    ),
  );
}

/**
 * 强类型 JSON + `effect/Schema` 严格解码：
 * 串联有界读体 + `safeParseJsonText`（防原型污染/嵌套炸弹）+ `Schema.decodeUnknownOption`。
 */
export function readEffectJsonBody<A, I>(
  request: HttpServerRequest.HttpServerRequest,
  schema: Schema.Codec<A, I, never, never>,
  opts: {
    readonly maxBytes: number;
    readonly timeoutMs?: number;
    readonly allowEmptyObject?: boolean;
  },
): Effect.Effect<A, ValidationError> {
  return Effect.gen(function* () {
    const rawText = yield* readEffectTextBody(request, {
      maxBytes: opts.maxBytes,
      ...(opts.timeoutMs !== undefined ? { timeoutMs: opts.timeoutMs } : {}),
    });
    const text = opts.allowEmptyObject && rawText.trim().length === 0 ? "{}" : rawText;
    const parsed = safeParseJsonText(text, opts.maxBytes);
    if (!parsed.ok) {
      return yield* Effect.fail(
        new ValidationError({
          code: parsed.code === "FRAME_TOO_LARGE" ? "REQUEST_BODY_TOO_LARGE" : parsed.code,
          message: parsed.reason,
          retryable: false,
        }),
      );
    }
    const decoded = Schema.decodeUnknownOption(schema)(parsed.value);
    if (Option.isNone(decoded)) {
      return yield* Effect.fail(
        new ValidationError({
          code: "INVALID_REQUEST",
          message: "Request body failed schema validation",
          retryable: false,
        }),
      );
    }
    return decoded.value;
  });
}

/** 从 `HttpServerRequest` 取出底层的 Node `IncomingMessage`（仅限确实需要 socket / 原始头的场景）。 */
export function rawIncomingMessage(
  request: HttpServerRequest.HttpServerRequest,
): http.IncomingMessage {
  return NodeHttpServerRequest.toIncomingMessage(request) as http.IncomingMessage;
}

/** 从 `HttpServerRequest` 安全解析 `URL`；畸形时以类型化 `ValidationError` 失败。 */
export function parsedEffectRequestUrl(
  request: HttpServerRequest.HttpServerRequest,
  base = "http://starlink.local",
): Effect.Effect<URL, ValidationError> {
  const parsed = parseRequestUrl(request.originalUrl || request.url, base);
  if (!parsed) {
    return Effect.fail(
      new ValidationError({
        code: "INVALID_REQUEST",
        message: "Malformed request URL",
        retryable: false,
      }),
    );
  }
  return Effect.succeed(parsed);
}

/** 根据 `StarlinkDomainError` 语义给出精确 HTTP 状态码（供 `Effect.catchTags` 穷举映射使用）。 */
export function httpStatusForDomainError(err: StarlinkDomainError): number {
  switch (err._tag) {
    case "AuthError":
      return err.code === "SCOPE_FORBIDDEN" ||
        err.code === "PERMISSION_DENIED" ||
        err.code === "METRICS_FORBIDDEN" ||
        err.code.startsWith("METRICS_")
        ? 403
        : 401;
    case "RateLimitError":
      return 429;
    case "ValidationError":
      if (err.code === "REQUEST_BODY_TOO_LARGE" || err.code === "FRAME_TOO_LARGE") return 413;
      if (err.code === "REQUEST_BODY_TIMEOUT") return 408;
      if (err.code === "NOT_FOUND") return 404;
      return 400;
    case "MailboxError":
      return err.code === "NOT_FOUND" ? 404 : 409;
    case "TunnelError":
      return 502;
    case "MachineError":
      return err.code === "NOT_FOUND" ? 404 : 503;
    case "ControlPlaneError":
      return err.code === "NOT_FOUND"
        ? 404
        : err.code === "CONTROL_PLANE_UNAVAILABLE" || err.code === "SERVICE_UNAVAILABLE"
          ? 503
          : 500;
  }
}

/**
 * 通过 `Effect.catchTags` 穷举处理全部 7 类 `StarlinkDomainError` 并映射为统一 JSON HTTP 响应。
 * 若未来新增错误标签未处理，TypeScript 编译期会直接报错。
 */
export function catchDomainErrorsToHttp<R>(
  effect: Effect.Effect<HttpServerResponse.HttpServerResponse, StarlinkDomainError, R>,
  formatBody: (err: StarlinkDomainError, status: number) => unknown = (err) => ({
    error: { code: err.code, message: err.message, retryable: err.retryable },
  }),
): Effect.Effect<HttpServerResponse.HttpServerResponse, never, R> {
  const toResponse = (err: StarlinkDomainError) => {
    const status = httpStatusForDomainError(err);
    const headers: Record<string, string> = {};
    if (status === 401) headers["www-authenticate"] = "Bearer";
    if (status >= 400 && status !== 409) headers["connection"] = "close";
    return Effect.succeed(jsonHttpResponse(formatBody(err, status), { status, headers }));
  };
  return effect.pipe(
    Effect.catchTags({
      AuthError: toResponse,
      RateLimitError: toResponse,
      ValidationError: toResponse,
      MailboxError: toResponse,
      TunnelError: toResponse,
      MachineError: toResponse,
      ControlPlaneError: toResponse,
    }),
  );
}

/** 创建标准的 `GET /metrics` Effect 处理程序（强制走最严默认 `authorizeMetricsRequest` 与 `Redacted` 令牌）。 */
export function makeMetricsHttpHandler(opts: {
  readonly spanRecorder: InMemorySpanRecorder;
  readonly nowMs: () => number;
  readonly metricsToken?: string | SecretString;
  readonly trustForwardedFor?: boolean;
}): (
  request: HttpServerRequest.HttpServerRequest,
) => Effect.Effect<HttpServerResponse.HttpServerResponse> {
  const redactedToken = makeOptionalSecret(opts.metricsToken, "metricsToken");
  return (request) =>
    Effect.gen(function* () {
      const rawReq = rawIncomingMessage(request);
      const gate = authorizeMetricsRequest(rawReq, {
        ...(redactedToken !== undefined ? { metricsToken: redactedToken } : {}),
        ...(opts.trustForwardedFor !== undefined
          ? { trustForwardedFor: opts.trustForwardedFor }
          : {}),
      });
      if (!gate.allowed) {
        return jsonHttpResponse(
          { error: gate.reason },
          {
            status: gate.status,
            headers: {
              ...(gate.status === 401 ? { "www-authenticate": "Bearer" } : {}),
              connection: "close",
            },
          },
        );
      }
      const parsed = parseRequestUrl(request.originalUrl || request.url, "http://metrics.local");
      const wantsJson =
        parsed?.searchParams.get("format") === "json" ||
        String(rawReq.headers.accept ?? "").includes("application/json");
      if (wantsJson) {
        const metrics = yield* snapshotMetricsEffect();
        return jsonHttpResponse(
          { metrics, spans: opts.spanRecorder.snapshot(), nowMs: opts.nowMs() },
          { status: 200, headers: { "cache-control": "no-store" } },
        );
      }
      const prom = yield* renderPrometheusMetricsEffect();
      return HttpServerResponse.text(prom, {
        status: 200,
        headers: {
          "content-type": "text/plain; version=0.0.4; charset=utf-8",
          "cache-control": "no-store",
        },
      });
    });
}

export interface StartEffectHttpServerOptions {
  readonly host: string;
  readonly port: number;
  /** 可选底层 `http.ServerOptions`（如网关长流上传 `requestTimeout`、`keepAlive`）。 */
  readonly serverOptions?: http.ServerOptions;
  /** 业务 Effect HTTP 应用（可使用 `HttpRouter` 或组合式 `Effect`）。 */
  readonly app: Effect.Effect<
    HttpServerResponse.HttpServerResponse,
    never,
    HttpServerRequest.HttpServerRequest | Scope.Scope
  >;
  /** 可选自定义超时（毫秒）；超时返回 `504` 并中断在途纤程。 */
  readonly requestTimeoutMs?: number;
  /** 可选裸请求分流器（如网关 `/a/{agentId}/*` 反向流式隧道，返回 `true` 表示已接管）。 */
  readonly rawIntercept?: (
    req: http.IncomingMessage,
    res: http.ServerResponse,
    parsedUrl: URL,
  ) => boolean;
  /** 可选 WebSocket `upgrade` 回调。 */
  readonly onUpgrade?: (req: http.IncomingMessage, socket: Duplex, head: Buffer) => void;
  /** 畸形 URL 响应体格式。 */
  readonly malformedUrlBody?: unknown;
}

export interface ScopedEffectHttpServer {
  readonly server: http.Server;
  readonly host: string;
  readonly port: number;
  readonly baseUrl: string;
}

/**
 * 在当前 Effect `Scope` 内启动托管的 Effect HTTP 服务器：
 * - 前置校验 `req.url`，畸形请求直接返回 `400` 且绝不崩溃；
 * - 常规 HTTP 请求全权交由 `NodeHttpServer.makeHandler` 调度，客户端断开即自动中断纤程；
 * - 通过 `@starlink/platform` `Network.listen` 绑定端口，退出 `Scope` 时自动优雅关闭连接。
 */
export function acquireEffectHttpServer(
  opts: StartEffectHttpServerOptions,
): Effect.Effect<ScopedEffectHttpServer, never, Network | Scope.Scope> {
  return Effect.gen(function* () {
    const scope = yield* Scope.Scope;
    const { network } = yield* openPlatform;

    const guardedApp: Effect.Effect<
      HttpServerResponse.HttpServerResponse,
      never,
      HttpServerRequest.HttpServerRequest | Scope.Scope
    > = Effect.interruptible(
      opts.requestTimeoutMs !== undefined
        ? opts.app.pipe(
            Effect.timeoutOption(Duration.millis(opts.requestTimeoutMs)),
            Effect.map((opt) =>
              Option.isSome(opt)
                ? opt.value
                : jsonHttpResponse(
                    { error: { code: "REQUEST_TIMEOUT", message: "Request timed out", retryable: true } },
                    { status: 504, headers: { connection: "close" } },
                  ),
            ),
          )
        : opts.app,
    ).pipe(
      Effect.catchCause((cause) => {
        if (Cause.hasInterruptsOnly(cause)) {
          return Effect.failCause(cause);
        }
        return Effect.succeed(
          jsonHttpResponse(
            { error: { code: "INTERNAL_ERROR", message: "Unhandled internal error", retryable: false } },
            { status: 500, headers: { connection: "close" } },
          ),
        );
      }),
    );

    const nodeHandler = yield* NodeHttpServer.makeHandler(guardedApp, { scope });

    const server = http.createServer(opts.serverOptions ?? {}, (req, res) => {
      const parsed = parseRequestUrl(req.url, "http://starlink.local");
      if (!parsed) {
        if (!res.destroyed) {
          const text = JSON.stringify(opts.malformedUrlBody ?? { error: "invalid_request" });
          res.setHeader("Connection", "close");
          res.writeHead(400, {
            "Content-Type": "application/json",
            "Content-Length": Buffer.byteLength(text),
          });
          res.end(text);
        }
        return;
      }
      if (opts.rawIntercept && opts.rawIntercept(req, res, parsed)) {
        return;
      }
      nodeHandler(req, res);
    });

    if (opts.onUpgrade) {
      server.on("upgrade", (req, socket, head) => {
        socket.on("error", () => {});
        opts.onUpgrade!(req, socket, head);
      });
    }

    const boundPort = yield* Effect.acquireRelease(
      Effect.promise(() => network.listen(server, { host: opts.host, port: opts.port })),
      () =>
        Effect.callback<void>((resume) => {
          server.close(() => resume(Effect.void));
          // 必须切断残留长轮询与慢滴连接，否则 server.close 会永久挂起阻塞停机。
          server.closeAllConnections();
        }),
    );

    return {
      server,
      host: opts.host,
      port: boundPort,
      baseUrl: `http://${opts.host}:${boundPort}`,
    };
  });
}

/** 便捷把 `HttpRouter` 转为完整兜底 404 的 `Effect` 应用。 */
export function routerToHttpApp(
  router: HttpRouter.HttpRouter,
  notFoundBody: unknown = { error: "not_found" },
): Effect.Effect<
  HttpServerResponse.HttpServerResponse,
  never,
  HttpServerRequest.HttpServerRequest | Scope.Scope
> {
  const base = router.asHttpEffect();
  return base.pipe(
    Effect.catch((err) => {
      if (
        err !== null &&
        typeof err === "object" &&
        "_tag" in err &&
        (err as { _tag?: unknown })._tag === "HttpServerError"
      ) {
        const reason = (err as { reason?: { _tag?: unknown } }).reason;
        if (reason && reason._tag === "RouteNotFound") {
          return Effect.succeed(jsonHttpResponse(notFoundBody, { status: 404 }));
        }
      }
      return Effect.succeed(
        jsonHttpResponse({ error: "unavailable" }, { status: 503, headers: { connection: "close" } }),
      );
    }),
  );
}

export { AuthError, ControlPlaneError, MachineError, MailboxError, RateLimitError, TunnelError, ValidationError };
export type { Exit };
