/**
 * vmia cloudfs 的元数据服务（规范 §6.7；协议见 vmia `runtime/refactor/63-cloudfs.md` 第 8 节）。
 *
 * vmia 的协议之外另有一个请求：`DELETE /sessions/{session}` 永久结束会话，供编排方删除数据前调用。
 *
 * 大脑每次 `fsync` 都经过这里，因此它独立部署，不依赖网关或编排方。只有两种 409 会让大脑放弃会话，
 * 其余任何回答都会被当作暂时故障重试，所以本服务重启或出错不会误停大脑。
 *
 * 全链路基于 Effect v4 原生能力构建：
 * - `@starlink/platform/effectHttp`（`HttpRouter` + `NodeHttpServer.makeHandler` + 客户端断连自动中断）；
 * - `effect/Schema` 严格解码请求体与分页参数；
 * - `effect/Redacted` 保护会话签名密钥与 `/metrics` 令牌，退出 `Scope` 时自动擦除；
 * - `Effect.catchTags` 穷举映射领域错误（`AuthError` / `ValidationError` / `MailboxError` / `ControlPlaneError`）。
 */
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Metric from "effect/Metric";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";

import { openPlatform, platformLive, type PlatformLayer } from "@starlink/platform";
import { makeStarlinkLoggerLayer } from "@starlink/platform/config";
import {
  AuthError,
  ControlPlaneError,
  MailboxError,
  ValidationError,
  type StarlinkDomainError,
} from "@starlink/platform/domainErrors";
import {
  HttpRouter,
  acquireEffectHttpServer,
  catchDomainErrorsToHttp,
  jsonHttpResponse,
  makeMetricsHttpHandler,
  parsedEffectRequestUrl,
  readEffectJsonBody,
  routerToHttpApp,
  type HttpServerRequest,
  type HttpServerResponse,
} from "@starlink/platform/effectHttp";
import { incrementCounter, makeInMemorySpanRecorder } from "@starlink/platform/observability";
import {
  makeOptionalSecret,
  makeSecret,
  unwrapSecret,
  wipeSecret,
  type SecretString,
} from "@starlink/platform/secrets";

import {
  InvalidCommitError,
  SessionConflict,
  SessionStore,
  type Pack,
  type SessionCommit,
} from "./sessionStore.ts";
import { endSessionToken, isToken, sessionToken } from "./sessionToken.ts";

const MAX_BODY_BYTES = 256 * 1024;
const BODY_TIMEOUT_MS = 10_000;
const MAX_REMOVED_PACKS_PER_COMMIT = 2_048;
const MAX_PACKS_PER_PAGE = 1_000;
const SESSION_NAME = /^[A-Za-z0-9._-]{1,128}$/;
const DECIMAL = /^\d{1,20}$/;

const metadataCommitsTotal = Metric.counter("starlink_cloudfs_commits_total", {
  description: "Total cloudfs metadata commits persisted",
});

const metadataRequestsTotal = Metric.counter("starlink_cloudfs_requests_total", {
  description: "Total cloudfs metadata HTTP requests handled",
});

export interface CloudfsMetadataHandle {
  /** 写进 vmia `STORE/remote` 的 `metadata` 一行。 */
  readonly url: string;
  readonly close: () => Promise<void>;
}

const DecimalString = Schema.String.check(Schema.isPattern(DECIMAL));
const SessionCommitSchema = Schema.Struct({
  term: DecimalString,
  base_version: DecimalString,
  commit: DecimalString,
  log_position: DecimalString,
  added: Schema.Record(Schema.String, Schema.Unknown).check(
    Schema.makeFilter((pack) => typeof pack["id"] === "string" && DECIMAL.test(pack["id"])),
  ),
  removed: Schema.Array(DecimalString).check(Schema.isMaxLength(MAX_REMOVED_PACKS_PER_COMMIT)),
});

const invalidError = (code = "invalid_request"): ValidationError =>
  new ValidationError({ code, message: code, retryable: false });

const notFoundError = (): ValidationError =>
  new ValidationError({ code: "NOT_FOUND", message: "not_found", retryable: false });

const unauthorizedError = (): AuthError =>
  new AuthError({ code: "UNAUTHORIZED", message: "unauthorized", retryable: false });

function mapStoreError(err: unknown): StarlinkDomainError {
  if (err instanceof SessionConflict) {
    return new MailboxError({ code: "SESSION_CONFLICT", message: err.reason, retryable: false });
  }
  if (err instanceof InvalidCommitError) {
    return new ValidationError({ code: "INVALID_COMMIT", message: err.message, retryable: false });
  }
  return new ControlPlaneError({
    code: "SERVICE_UNAVAILABLE",
    message: "unavailable",
    retryable: true,
  });
}

function parsePageNumber(raw: string | null): Effect.Effect<number, ValidationError> {
  if (raw === null || !/^\d{1,9}$/.test(raw)) {
    return Effect.fail(invalidError());
  }
  return Effect.succeed(Number(raw));
}

function formatMetadataErrorBody(err: StarlinkDomainError, status: number): { readonly error: string } {
  if (status === 413) return { error: "too_large" };
  if (status === 408) return { error: "request_timeout" };
  if (status === 404) return { error: "not_found" };
  if (status === 401) return { error: "unauthorized" };
  if (status === 409) return { error: err.message };
  if (status === 400) return { error: err.message || "invalid_request" };
  return { error: "unavailable" };
}

export async function startCloudfsMetadata(opts: {
  readonly dbPath: string;
  /** 与令牌的签发方共用，至少 32 字节（支持 `Redacted<string>`）。 */
  readonly secret: string | SecretString;
  readonly host?: string;
  readonly port?: number;
  readonly metricsToken?: string | SecretString;
  readonly trustForwardedFor?: boolean;
  readonly platform?: PlatformLayer;
}): Promise<CloudfsMetadataHandle> {
  const secretRaw = unwrapSecret(opts.secret);
  sessionToken(secretRaw, ""); // 密钥太短时在启动时就报错。
  const redactedSecret = makeSecret(secretRaw, "cloudfsSecret");
  const redactedMetricsToken = makeOptionalSecret(opts.metricsToken, "metricsToken");

  const spanRecorder = makeInMemorySpanRecorder();
  const runtime = ManagedRuntime.make(
    Layer.mergeAll(
      opts.platform ?? platformLive,
      spanRecorder.layer,
      makeStarlinkLoggerLayer({ mode: "silent" }),
    ),
  );
  const scope = await runtime.runPromise(Scope.make());

  const makeService = Effect.gen(function* () {
    const { timers } = yield* openPlatform;
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        wipeSecret(redactedSecret);
        if (redactedMetricsToken) wipeSecret(redactedMetricsToken);
      }),
    );

    const store = yield* Effect.acquireRelease(
      Effect.sync(() => new SessionStore(opts.dbPath)),
      (s) => Effect.sync(() => s.close()),
    );

    const authorizeSession = (
      request: HttpServerRequest.HttpServerRequest,
      session: string | undefined,
      ending: boolean,
    ): Effect.Effect<string, StarlinkDomainError> =>
      Effect.gen(function* () {
        yield* incrementCounter(metadataRequestsTotal);
        if (!session || !SESSION_NAME.test(session)) {
          return yield* Effect.fail(notFoundError());
        }
        const authHeader = request.headers["authorization"] ?? "";
        const token = /^Bearer (.+)$/.exec(authHeader)?.[1];
        const expected = (ending ? endSessionToken : sessionToken)(
          unwrapSecret(redactedSecret),
          session,
        );
        if (!token || !isToken(expected, token)) {
          return yield* Effect.fail(unauthorizedError());
        }
        return session;
      });

    const wrapRoute = (
      handler: (
        request: HttpServerRequest.HttpServerRequest,
      ) => Effect.Effect<HttpServerResponse.HttpServerResponse, StarlinkDomainError, HttpRouter.RouteContext>,
    ) =>
      (request: HttpServerRequest.HttpServerRequest) =>
        catchDomainErrorsToHttp(
          handler(request).pipe(Effect.withSpan("cloudfs.metadata.request")),
          formatMetadataErrorBody,
        );

    const router = yield* HttpRouter.make;

    yield* router.add(
      "GET",
      "/metrics",
      makeMetricsHttpHandler({
        spanRecorder,
        nowMs: () => timers.now(),
        ...(redactedMetricsToken !== undefined ? { metricsToken: redactedMetricsToken } : {}),
        ...(opts.trustForwardedFor !== undefined
          ? { trustForwardedFor: opts.trustForwardedFor }
          : {}),
      }),
    );

    yield* router.add(
      "DELETE",
      "/sessions/:session",
      wrapRoute((request) =>
        Effect.gen(function* () {
          const { session } = yield* HttpRouter.params;
          const validSession = yield* authorizeSession(request, session, true);
          const result = yield* Effect.try({
            try: () => store.end(validSession, timers.now()),
            catch: mapStoreError,
          });
          return jsonHttpResponse(result);
        }),
      ),
    );

    yield* router.add(
      "POST",
      "/sessions/:session/open",
      wrapRoute((request) =>
        Effect.gen(function* () {
          const { session } = yield* HttpRouter.params;
          const validSession = yield* authorizeSession(request, session, false);
          const result = yield* Effect.try({
            try: () => store.open(validSession),
            catch: mapStoreError,
          });
          return jsonHttpResponse(result);
        }),
      ),
    );

    yield* router.add(
      "POST",
      "/sessions/:session/commits",
      wrapRoute((request) =>
        Effect.gen(function* () {
          const { session } = yield* HttpRouter.params;
          const validSession = yield* authorizeSession(request, session, false);
          const decoded = yield* readEffectJsonBody(request, SessionCommitSchema, {
            maxBytes: MAX_BODY_BYTES,
            timeoutMs: BODY_TIMEOUT_MS,
          });
          const commit: SessionCommit = {
            term: decoded.term,
            base_version: decoded.base_version,
            commit: decoded.commit,
            log_position: decoded.log_position,
            added: decoded.added as unknown as Pack,
            removed: [...decoded.removed],
          };
          const committed = yield* Effect.try({
            try: () => store.commit(validSession, commit),
            catch: mapStoreError,
          });
          yield* incrementCounter(metadataCommitsTotal);
          return jsonHttpResponse(committed);
        }),
      ),
    );

    yield* router.add(
      "GET",
      "/sessions/:session/versions/:version/packs",
      wrapRoute((request) =>
        Effect.gen(function* () {
          const { session, version } = yield* HttpRouter.params;
          const validSession = yield* authorizeSession(request, session, false);
          if (!version) return yield* Effect.fail(notFoundError());
          const url = yield* parsedEffectRequestUrl(request, "http://metadata");
          const rawCount = yield* parsePageNumber(url.searchParams.get("count"));
          const first = yield* parsePageNumber(url.searchParams.get("first"));
          const count = Math.min(rawCount, MAX_PACKS_PER_PAGE);
          const packs = yield* Effect.try({
            try: () => store.packs(validSession, version, first, count),
            catch: mapStoreError,
          });
          return jsonHttpResponse({ packs });
        }),
      ),
    );

    const server = yield* acquireEffectHttpServer({
      host: opts.host ?? "127.0.0.1",
      port: opts.port ?? 0,
      app: routerToHttpApp(router, { error: "not_found" }),
      malformedUrlBody: { error: "invalid_request" },
    });
    return { url: server.baseUrl };
  });

  const close = async (): Promise<void> => {
    await runtime.runPromise(Scope.close(scope, Exit.void));
    await runtime.dispose();
  };
  try {
    const { url } = await runtime.runPromise(Scope.provide(makeService, scope));
    return { url, close };
  } catch (err) {
    await close();
    throw err;
  }
}
