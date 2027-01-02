/**
 * vmia cloudfs 的元数据服务（规范 §6.7；协议见 vmia `runtime/refactor/63-cloudfs.md` 第 8 节）。
 *
 * vmia 的协议之外另有一个请求：`DELETE /sessions/{session}` 永久结束会话，供编排方删除数据前调用。
 *
 * 大脑每次 `fsync` 都经过这里，因此它独立部署，不依赖网关或编排方。只有两种 409 会让大脑放弃会话，
 * 其余任何回答都会被当作暂时故障重试，所以本服务重启或出错不会误停大脑。
 * 全部请求体经 `effect/Schema` 严格解码，服务生命周期与数据库连接由 Effect `ManagedRuntime` + `Scope` + `Effect.acquireRelease` + `FiberSet` 托管。
 */
import * as http from "node:http";

import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FiberSet from "effect/FiberSet";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Metric from "effect/Metric";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";

import { openPlatform, platformLive, type PlatformLayer } from "@starlink/platform";
import {
  authorizeMetricsRequest,
  parseRequestUrl,
  readBoundedBody,
} from "@starlink/platform/httpSecurity";
import {
  incrementCounter,
  makeInMemorySpanRecorder,
  renderPrometheusMetricsEffect,
  snapshotMetricsEffect,
} from "@starlink/platform/observability";
import { safeParseJsonText } from "@starlink/platform/wireSchemas";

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

class RequestRefused extends Error {
  readonly status: number;

  constructor(status: number, code: string) {
    super(code);
    this.status = status;
  }
}

const invalid = (): RequestRefused => new RequestRefused(400, "invalid_request");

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

async function readBody(req: http.IncomingMessage): Promise<string> {
  try {
    return await readBoundedBody(req, { maxBytes: MAX_BODY_BYTES, timeoutMs: BODY_TIMEOUT_MS });
  } catch (err) {
    const code = (err as { code?: unknown } | null)?.code;
    if (code === "REQUEST_BODY_TOO_LARGE") throw new RequestRefused(413, "too_large");
    if (code === "REQUEST_BODY_TIMEOUT") throw new RequestRefused(408, "request_timeout");
    throw invalid();
  }
}

/** 包里除编号以外的内容原样保存，不解释；外层帧结构经 `effect/Schema` 严格校验。 */
function parseCommit(text: string): SessionCommit {
  const parsed = safeParseJsonText(text, MAX_BODY_BYTES);
  if (!parsed.ok) {
    if (parsed.code === "FRAME_TOO_LARGE") throw new RequestRefused(413, "too_large");
    throw invalid();
  }
  const decoded = Schema.decodeUnknownOption(SessionCommitSchema)(parsed.value);
  if (Option.isNone(decoded)) throw invalid();
  const { term, base_version, commit, log_position, added, removed } = decoded.value;
  return {
    term,
    base_version,
    commit,
    log_position,
    added: added as unknown as Pack,
    removed: [...removed],
  };
}

const pageNumber = (raw: string | null): number => {
  if (raw === null || !/^\d{1,9}$/.test(raw)) throw invalid();
  return Number(raw);
};

export async function startCloudfsMetadata(opts: {
  readonly dbPath: string;
  /** 与令牌的签发方共用，至少 32 字节。 */
  readonly secret: string;
  readonly host?: string;
  readonly port?: number;
  readonly metricsToken?: string;
  readonly trustForwardedFor?: boolean;
  readonly platform?: PlatformLayer;
}): Promise<CloudfsMetadataHandle> {
  sessionToken(opts.secret, ""); // 密钥太短时在启动时就报错。
  const spanRecorder = makeInMemorySpanRecorder();
  const runtime = ManagedRuntime.make(
    Layer.provideMerge(spanRecorder.layer)(opts.platform ?? platformLive),
  );
  const scope = Effect.runSync(Scope.make());

  const makeService = Effect.gen(function* () {
    const { timers, network } = yield* openPlatform;
    const store = yield* Effect.acquireRelease(
      Effect.sync(() => new SessionStore(opts.dbPath)),
      (s) => Effect.sync(() => s.close()),
    );
    const serve = yield* FiberSet.makeRuntime();

    const answer = (req: http.IncomingMessage, url: URL): Effect.Effect<unknown, unknown> =>
      Effect.gen(function* () {
        yield* incrementCounter(metadataRequestsTotal);
        const [root, session, ...action] = url.pathname.split("/").slice(1);
        if (root !== "sessions" || !session || !SESSION_NAME.test(session)) {
          return yield* Effect.fail(new RequestRefused(404, "not_found"));
        }
        const token = /^Bearer (.+)$/.exec(req.headers.authorization ?? "")?.[1];
        const ending = req.method === "DELETE" && action.length === 0;
        const expected = (ending ? endSessionToken : sessionToken)(opts.secret, session);
        if (!token || !isToken(expected, token)) {
          return yield* Effect.fail(new RequestRefused(401, "unauthorized"));
        }
        if (ending) {
          return yield* Effect.try({
            try: () => store.end(session, timers.now()),
            catch: (err) => err,
          });
        }
        const route = `${req.method} ${action[0]}`;
        if (route === "POST open" && action.length === 1) {
          return yield* Effect.try({
            try: () => store.open(session),
            catch: (err) => err,
          });
        }
        if (route === "POST commits" && action.length === 1) {
          const text = yield* Effect.tryPromise({
            try: () => readBody(req),
            catch: (err) => err,
          });
          const committed = yield* Effect.try({
            try: () => store.commit(session, parseCommit(text)),
            catch: (err) => err,
          });
          yield* incrementCounter(metadataCommitsTotal);
          return committed;
        }
        if (route === "GET versions" && action.length === 3 && action[2] === "packs") {
          return yield* Effect.try({
            try: () => {
              const count = Math.min(pageNumber(url.searchParams.get("count")), MAX_PACKS_PER_PAGE);
              const first = pageNumber(url.searchParams.get("first"));
              return { packs: store.packs(session, action[1]!, first, count) };
            },
            catch: (err) => err,
          });
        }
        return yield* Effect.fail(new RequestRefused(404, "not_found"));
      }).pipe(Effect.withSpan("cloudfs.metadata.request"));

    const handle = (req: http.IncomingMessage, res: http.ServerResponse): Effect.Effect<void> =>
      Effect.gen(function* () {
        const respond = (status: number, body: unknown): void => {
          if (res.destroyed) return;
          const text = JSON.stringify(body);
          // 正文可能没有读完，出错时不再复用连接。
          if (status >= 400 && status !== 409) res.setHeader("Connection", "close");
          res.writeHead(status, {
            "Content-Type": "application/json",
            "Content-Length": Buffer.byteLength(text),
          });
          res.end(text);
        };

        const url = parseRequestUrl(req.url, "http://metadata");
        if (!url) {
          respond(400, { error: "invalid_request" });
          return;
        }

        if (req.method === "GET" && url.pathname === "/metrics") {
          const gate = authorizeMetricsRequest(req, {
            metricsToken: opts.metricsToken,
            trustForwardedFor: opts.trustForwardedFor,
          });
          if (!gate.allowed) {
            if (gate.status === 401) res.setHeader("WWW-Authenticate", "Bearer");
            respond(gate.status, { error: gate.reason });
            return;
          }
          const wantsJson =
            url.searchParams.get("format") === "json" ||
            String(req.headers.accept ?? "").includes("application/json");
          if (wantsJson) {
            const metrics = yield* snapshotMetricsEffect();
            if (res.destroyed) return;
            const body = JSON.stringify({ metrics, spans: spanRecorder.snapshot(), nowMs: timers.now() });
            res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
            res.end(body);
            return;
          }
          const prom = yield* renderPrometheusMetricsEffect();
          if (res.destroyed) return;
          res.writeHead(200, {
            "Content-Type": "text/plain; version=0.0.4; charset=utf-8",
            "Cache-Control": "no-store",
          });
          res.end(prom);
          return;
        }

        const exit = yield* Effect.exit(answer(req, url));
        if (Exit.isSuccess(exit)) {
          respond(200, exit.value);
          return;
        }
        const err = Cause.squash(exit.cause);
        if (err instanceof SessionConflict) respond(409, { error: err.reason });
        else if (err instanceof InvalidCommitError) respond(400, { error: err.message });
        else if (err instanceof RequestRefused) respond(err.status, { error: err.message });
        else respond(503, { error: "unavailable" });
      });

    const server = http.createServer((req, res) => {
      const serving = serve(handle(req, res));
      res.once("close", () => serving.interruptUnsafe());
    });
    const host = opts.host ?? "127.0.0.1";
    const port = yield* Effect.acquireRelease(
      Effect.promise(() => network.listen(server, { host, port: opts.port ?? 0 })),
      () =>
        Effect.promise(async () => {
          const closed = new Promise<void>((resolve) => server.close(() => resolve()));
          server.closeIdleConnections();
          await closed;
        }),
    );
    return { url: `http://${host}:${port}` };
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
