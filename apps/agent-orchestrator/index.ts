/**
 * 云端编排方（规范 §6.7）：决定哪台 Agent 的大脑应当运行、在哪个 vmia 节点上运行。
 *
 * 大脑是否需要运行由网关判断，编排方只读；大脑是否在运行由节点上报。编排方停机不影响运行中的大脑，
 * 也不影响消息收发，只是这段时间里没有大脑被唤醒或休眠。同一时间只能运行一个编排方进程。
 */
import * as http from "node:http";
import { DatabaseSync } from "node:sqlite";

import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FiberHandle from "effect/FiberHandle";
import * as FiberSet from "effect/FiberSet";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Option from "effect/Option";
import * as RcMap from "effect/RcMap";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";

import {
  authHttpStatus,
  authenticateBearer,
  bearerToken,
  type ClientAuthenticator,
} from "@starlink/access-tokens";
import { sessionToken } from "@starlink/cloudfs-metadata/sessionToken";
import {
  NODE_SYNC_WAIT_MS,
  ProtocolInvariantError,
  type BrainSecrets,
  type CloudAgentStates,
  type NodeSyncRequest,
  type NodeSyncResponse,
} from "@starlink/gateway-contracts";
import { Network, openPlatform, platformLive, type PlatformLayer } from "@starlink/platform";
import {
  authorizeMetricsRequest,
  parseRequestUrl,
  readBoundedBody,
} from "@starlink/platform/httpSecurity";
import {
  incrementCounter,
  makeInMemorySpanRecorder,
  orchestratorReconcileTotal,
  renderPrometheusMetricsEffect,
  snapshotMetricsEffect,
  type InMemorySpanRecorder,
} from "@starlink/platform/observability";
import {
  exponentialBackoffSchedule,
  makeBackoffStepper,
  pollSchedule,
} from "@starlink/platform/schedules";
import { safeParseJsonText } from "@starlink/platform/wireSchemas";

import { BrainData, brainDataLayer } from "./brainData.ts";
import { GatewayClient } from "./gatewayClient.ts";
import { LaunchStore, type BrainDemand } from "./launchStore.ts";
import { isNodeToken, nodeToken } from "./nodeToken.ts";

export { GatewayClient, gatewayClientLayer, orchestratorJwks } from "./gatewayClient.ts";
export { nodeToken } from "./nodeToken.ts";

const MAX_BODY_BYTES = 256 * 1024;
const BODY_TIMEOUT_MS = 10_000;
const DEFAULT_IDLE_MS = 10 * 60_000;
const DEFAULT_DATA_RETENTION_MS = 7 * 24 * 60 * 60_000;
const DEFAULT_MAX_CLOUD_AGENTS_PER_ACCOUNT = 32;
/** 限期（空闲、失联、重试）到了也要重新计划，不能只等消息。 */
const PLAN_INTERVAL_MS = 1_000;
const GATEWAY_RETRY_MS = 2_000;
const IDENTIFIER = /^[A-Za-z0-9._-]{1,128}$/;
const LAUNCH_ID = /^[A-Za-z0-9_-]{1,64}$/;

export interface OrchestratorOptions {
  readonly dbPath: string;
  readonly gateway: Layer.Layer<GatewayClient, never, Network>;
  readonly clientAuthenticator: ClientAuthenticator;
  /** 签发节点令牌，至少 32 字节。 */
  readonly nodeSecret: string;
  /** 新启动的大脑使用的镜像；运行中的不受影响，下次唤醒时才换。 */
  readonly imageDigest: string;
  readonly storage: import("@starlink/gateway-contracts").BrainStorage & {
    /** 与 `cloudfs-metadata` 共用。 */
    readonly metadataSecret: string;
  };
  readonly engineEnv: Readonly<Record<string, string>>;
  /** 无事可做多久之后休眠。 */
  readonly idleMs?: number;
  /** 用户解绑多久之后删除大脑的数据，默认 7 天。删除后无法恢复。 */
  readonly dataRetentionMs?: number;
  /** 单账号最多同时拥有的云端 Agent 数（默认 32），防耗尽全节点池容量。 */
  readonly maxCloudAgentsPerAccount?: number;
  readonly metricsToken?: string;
  readonly trustForwardedFor?: boolean;
  readonly host?: string;
  readonly port?: number;
  readonly onNotice?: (notice: { readonly code: string; readonly message: string }) => void;
  readonly platform?: PlatformLayer;
}

export interface OrchestratorHandle {
  readonly url: string;
  readonly close: () => Promise<void>;
}

const HTTP_STATUS: Readonly<Record<string, number>> = {
  NOT_FOUND: 404,
  REQUEST_BODY_TIMEOUT: 408,
  REQUEST_BODY_TOO_LARGE: 413,
  NODE_TERM_STALE: 409,
  LAUNCH_NOT_WANTED: 409,
  CLOUD_AGENT_QUOTA_EXCEEDED: 429,
  GATEWAY_UNAVAILABLE: 503,
};

const refuse = (code: string, message: string, retryable = false): ProtocolInvariantError =>
  new ProtocolInvariantError(code, message, retryable);
const describe = (err: unknown): string => (err instanceof Error ? err.message : String(err));
const invalidRequest = (): ProtocolInvariantError => refuse("INVALID_REQUEST", "Request body is invalid");

const SafeInt = Schema.Number.check(Schema.makeFilter((n) => Number.isSafeInteger(n)));
const NonNegativeSafeInt = SafeInt.check(Schema.isGreaterThanOrEqualTo(0));

const BrainReportSchema = Schema.Struct({
  launchId: Schema.String.check(Schema.isPattern(LAUNCH_ID)),
  state: Schema.Literals(["running", "stopping", "exited"]),
});

const NodeSyncRequestSchema = Schema.Struct({
  term: SafeInt,
  capacity: NonNegativeSafeInt,
  brains: Schema.Array(BrainReportSchema).check(Schema.isMaxLength(2_048)),
});

const CreateCloudAgentRequestSchema = Schema.Struct({
  requestId: Schema.String.check(Schema.isPattern(IDENTIFIER)),
  displayName: Schema.optional(Schema.String.check(Schema.isMaxLength(256))),
});

async function readJsonBody(req: http.IncomingMessage): Promise<unknown> {
  const rawText = await readBoundedBody(req, {
    maxBytes: MAX_BODY_BYTES,
    timeoutMs: BODY_TIMEOUT_MS,
  });
  const parsed = safeParseJsonText(rawText, MAX_BODY_BYTES);
  if (!parsed.ok) {
    if (parsed.code === "FRAME_TOO_LARGE") {
      throw refuse("REQUEST_BODY_TOO_LARGE", "Request body too large");
    }
    throw invalidRequest();
  }
  return parsed.value;
}

const readBody = (req: http.IncomingMessage): Effect.Effect<unknown, ProtocolInvariantError> =>
  Effect.tryPromise({
    try: () => readJsonBody(req),
    catch: (err) => (err instanceof ProtocolInvariantError ? err : invalidRequest()),
  });

function decodeSchemaOrThrow<T>(raw: unknown, schema: Schema.Top): T {
  const decoded = Schema.decodeUnknownOption(schema as Schema.Decoder<T, never>)(raw);
  if (Option.isNone(decoded)) throw invalidRequest();
  return decoded.value;
}

function parseSync(body: unknown): NodeSyncRequest {
  return decodeSchemaOrThrow<NodeSyncRequest>(body, NodeSyncRequestSchema);
}

/** 节点是否有事要做：实际与应有不一致，而且它还没有着手处理。 */
function needsAction(request: NodeSyncRequest, { brains }: NodeSyncResponse): boolean {
  const actual = new Map(request.brains.map((brain) => [brain.launchId, brain.state]));
  const wanted = new Set(brains.map((brain) => brain.launchId));
  return (
    brains.some(({ launchId, action }) => {
      const state = actual.get(launchId);
      return state === undefined || (action === "stop" && state === "running");
    }) || [...actual].some(([launchId, state]) => !wanted.has(launchId) && state !== "stopping")
  );
}

/** 随 `Scope` 运行；关闭后不再接受请求，已向网关要到的授权会先记下来。 */
const makeOrchestrator = (opts: OrchestratorOptions, spanRecorder: InMemorySpanRecorder) =>
  Effect.gen(function* () {
    const gateway = yield* GatewayClient;
    const brainData = yield* BrainData;
    const { timers, network } = yield* openPlatform;
    const idleMs = opts.idleMs ?? DEFAULT_IDLE_MS;
    const dataRetentionMs = opts.dataRetentionMs ?? DEFAULT_DATA_RETENTION_MS;
    const notice = (code: string, err: unknown): void => opts.onNotice?.({ code, message: describe(err) });
    const db = yield* Effect.acquireRelease(
      Effect.sync(() => new DatabaseSync(opts.dbPath)),
      (it) => Effect.sync(() => it.close()),
    );
    const store = new LaunchStore(db, timers.monotonic());

    // -------------------------------------------------------------- 计划

    /** 从网关读到的最近一次状态，以及网关时钟减去本机单调时钟之差（免疫本机 NTP 墙钟跳变）。 */
    let latest: { readonly states: CloudAgentStates; readonly clockOffsetMs: number } | null = null;
    /** 应有列表下一次变化时完成。 */
    let changed = Deferred.makeUnsafe<void>();

    const demands = (): Map<string, BrainDemand> => {
      const gatewayNowMs = timers.monotonic() + (latest?.clockOffsetMs ?? 0);
      return new Map(
        (latest?.states.agents ?? []).map((agent) => [
          agent.agentId,
          agent.revoked
            ? "must_stop"
            : agent.needed
              ? "must_run"
              : gatewayNowMs - agent.idleSinceMs >= idleMs
                ? "must_stop"
                : "may_run",
        ]),
      );
    };

    const gatewayRetryBackoff = yield* makeBackoffStepper(
      exponentialBackoffSchedule({ baseMs: 250, maxMs: GATEWAY_RETRY_MS }),
    );

    const plan = Effect.gen(function* () {
      yield* incrementCounter(orchestratorReconcileTotal);
      const nowMs = timers.monotonic();
      try {
        if (!store.plan({ demands: demands(), imageDigest: opts.imageDigest, nowMs })) return;
      } catch (err) {
        notice("PLAN_FAILED", err); // 数据库暂时不可写，下一次再算。
        return;
      }
      const waiters = changed;
      changed = Deferred.makeUnsafe<void>();
      Deferred.doneUnsafe(waiters, Effect.void);
    }).pipe(Effect.withSpan("orchestrator.reconcile"));

    /**
     * 删除解绑已满期限的 Agent 的数据。只依据刚从网关读到的状态；失败的留到下一次读取再试。
     * 期限用网关的时钟计算，编排方自己的时钟不准也不会提前。
     */
    const eraseExpired = ({ agents, serverNowMs }: CloudAgentStates) =>
      Effect.forEach(
        agents.filter(
          ({ revoked, unboundAtMs }) =>
            revoked && unboundAtMs !== null && serverNowMs - unboundAtMs >= dataRetentionMs,
        ),
        ({ agentId }) =>
          Effect.gen(function* () {
            if (!store.holdsIdleData(agentId)) return;
            yield* brainData.erase(agentId);
            store.markDataDeleted(agentId, timers.now());
            notice("BRAIN_DATA_DELETED", agentId);
          }).pipe(
            Effect.catchCause((cause) =>
              Effect.sync(() => notice("BRAIN_DATA_DELETE_FAILED", Cause.squash(cause))),
            ),
          ),
        { discard: true },
      );

    const erasing = yield* FiberHandle.make();
    /** 擦除进行期间若网关推送了更新状态，记录下来以便当前轮次结束后继续处理。 */
    let pendingEraseStates: CloudAgentStates | null = null;
    const drainErase: Effect.Effect<void> = Effect.gen(function* () {
      while (pendingEraseStates !== null) {
        const nextStates = pendingEraseStates;
        pendingEraseStates = null;
        yield* eraseExpired(nextStates);
      }
    });
    const readGateway = Effect.gen(function* () {
      const states = yield* gateway.states(latest?.states.version ?? null);
      yield* gatewayRetryBackoff.reset;
      latest = { states, clockOffsetMs: states.serverNowMs - timers.monotonic() };
      yield* plan;
      pendingEraseStates = states;
      yield* FiberHandle.run(erasing, drainErase, { onlyIfMissing: true });
    }).pipe(
      Effect.catchCause((cause) =>
        Effect.gen(function* () {
          notice("GATEWAY_UNAVAILABLE", Cause.squash(cause));
          const delayMs = yield* gatewayRetryBackoff.nextDelayMs;
          yield* Effect.sleep(`${delayMs} millis`);
        }),
      ),
    );

    // -------------------------------------------------------------- 节点

    const sync = (nodeId: string, request: NodeSyncRequest) =>
      Effect.gen(function* () {
        if (store.accept(nodeId, request, timers.monotonic())) yield* plan;
        const current = (): NodeSyncResponse => ({ brains: store.desired(nodeId, request.term) });
        const untilActionNeeded = Effect.gen(function* () {
          for (;;) {
            const waiter = changed;
            if (needsAction(request, current())) return;
            yield* Deferred.await(waiter);
          }
        });
        yield* Effect.timeoutOption(untilActionNeeded, NODE_SYNC_WAIT_MS);
        const response = current();
        store.touchNode(nodeId, timers.monotonic());
        return response;
      });

    /** 同一台 Agent 的授权依次签发：网关只认最后一份，后来的启动不能被先前那次的请求覆盖。 */
    const granting = yield* RcMap.make({ lookup: (_agentId: string) => Semaphore.make(1) });
    const secretsFor = (nodeId: string, launchId: string) =>
      Effect.gen(function* () {
        const { agentId } = store.launchRequest(nodeId, launchId);
        const turn = yield* RcMap.get(granting, agentId);
        // 网关签发了就必须记下，所以这两步不能从中间打断。
        const { launchGrant } = yield* Effect.gen(function* () {
          const { request } = store.launchRequest(nodeId, launchId);
          const created = yield* gateway.createLaunch(agentId, request);
          store.markGranted(nodeId, launchId);
          return created;
        }).pipe(Effect.uninterruptible, turn.withPermits(1));
        const { metadataSecret, ...objectStore } = opts.storage;
        return {
          launchGrant,
          storage: { metadataToken: sessionToken(metadataSecret, agentId), ...objectStore },
          engineEnv: opts.engineEnv,
        } satisfies BrainSecrets;
      }).pipe(Effect.scoped);

    // -------------------------------------------------------------- HTTP

    const createAgent = (req: http.IncomingMessage) =>
      Effect.gen(function* () {
        const principal = yield* authenticateBearer(opts.clientAuthenticator, req.headers.authorization);
        if (!principal.scopes.has("agent.manage")) {
          return yield* Effect.fail(refuse("INSUFFICIENT_SCOPE", "This token cannot manage agents"));
        }
        const rawBody = yield* readBody(req);
        const { requestId, displayName } = yield* Effect.try({
          try: () =>
            decodeSchemaOrThrow<{ readonly requestId: string; readonly displayName?: string }>(
              rawBody,
              CreateCloudAgentRequestSchema,
            ),
          catch: (err) => (err instanceof ProtocolInvariantError ? err : invalidRequest()),
        });
        const { accountId } = principal;
        const begun = store.beginAgent(
          accountId,
          requestId,
          displayName ?? null,
          timers.now(),
          opts.maxCloudAgentsPerAccount ?? DEFAULT_MAX_CLOUD_AGENTS_PER_ACCOUNT,
        );
        const { agentId } = yield* gateway.createAgent({
          requestId: begun.creationId,
          accountId,
          displayName: begun.displayName ?? undefined,
        });
        store.finishAgent(begun.creationId, agentId);
        return { agentId };
      });

    const answer = (
      req: http.IncomingMessage,
      reqUrl: URL,
    ): Effect.Effect<unknown, ProtocolInvariantError> =>
      Effect.suspend((): Effect.Effect<unknown, ProtocolInvariantError> => {
        const route = `${req.method} ${reqUrl.pathname}`;
        if (route === "POST /v1/cloud-agents") return createAgent(req);
        const at = /^POST \/v1\/nodes\/([^/]+)\/(open|sync|launches\/([^/]+)\/secrets)$/.exec(route);
        const nodeId = at?.[1] ?? "";
        if (!at || !IDENTIFIER.test(nodeId)) return Effect.fail(refuse("NOT_FOUND", "No such route"));
        if (at[3] !== undefined && !LAUNCH_ID.test(at[3])) {
          return Effect.fail(refuse("NOT_FOUND", "No such route"));
        }
        const token = bearerToken(req.headers.authorization);
        if (token === null || !isNodeToken(opts.nodeSecret, nodeId, token)) {
          return Effect.fail(refuse("UNAUTHENTICATED", "Node token is invalid"));
        }
        if (at[2] === "open") return Effect.sync(() => ({ term: store.openNode(nodeId, timers.monotonic()) }));
        if (at[3] !== undefined) return secretsFor(nodeId, at[3]);
        return Effect.flatMap(readBody(req), (body) =>
          Effect.try({
            try: () => parseSync(body),
            catch: (err) => (err instanceof ProtocolInvariantError ? err : invalidRequest()),
          }).pipe(Effect.flatMap((parsed) => sync(nodeId, parsed))),
        );
      });

    const handle = (req: http.IncomingMessage, res: http.ServerResponse): Effect.Effect<void> =>
      Effect.gen(function* () {
        const respond = (status: number, body: unknown): void => {
          if (res.destroyed) return;
          // 请求体可能没有读完，出错时不再复用连接。
          if (status >= 400) res.setHeader("Connection", "close");
          res.writeHead(status, { "Content-Type": "application/json", "Cache-Control": "no-store" });
          res.end(JSON.stringify(body));
        };

        const reqUrl = parseRequestUrl(req.url, "http://orchestrator");
        if (!reqUrl) {
          respond(400, { code: "INVALID_REQUEST", message: "Malformed request URL", retryable: false });
          return;
        }

        if (req.method === "GET" && reqUrl.pathname === "/metrics") {
          const gate = authorizeMetricsRequest(req, {
            metricsToken: opts.metricsToken,
            trustForwardedFor: opts.trustForwardedFor,
          });
          if (!gate.allowed) {
            if (gate.status === 401) res.setHeader("WWW-Authenticate", "Bearer");
            respond(gate.status, { code: gate.reason, message: gate.reason, retryable: false });
            return;
          }
          const wantsJson =
            reqUrl.searchParams.get("format") === "json" ||
            String(req.headers.accept ?? "").includes("application/json");
          if (wantsJson) {
            const metrics = yield* snapshotMetricsEffect();
            if (res.destroyed) return;
            res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
            res.end(JSON.stringify({ metrics, spans: spanRecorder.snapshot(), nowMs: timers.now() }));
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

        const exit = yield* Effect.exit(answer(req, reqUrl));
        if (Exit.isSuccess(exit)) {
          respond(200, exit.value);
          return;
        }
        const err = Cause.squash(exit.cause);
        if (!(err instanceof ProtocolInvariantError)) {
          notice("REQUEST_FAILED", err);
          respond(503, { code: "ORCHESTRATOR_UNAVAILABLE", message: "Try again later", retryable: true });
          return;
        }
        const { code, message, retryable } = err;
        respond(authHttpStatus(err) ?? HTTP_STATUS[code] ?? (retryable ? 503 : 400), { code, message, retryable });
      });

    const serve = yield* FiberSet.makeRuntime();
    const server = http.createServer((req, res) => {
      const serving = serve(handle(req, res));
      res.once("close", () => serving.interruptUnsafe());
    });
    const host = opts.host ?? "127.0.0.1";
    const port = yield* Effect.acquireRelease(
      Effect.promise(() => network.listen(server, { host, port: opts.port ?? 0 })),
      () =>
        Effect.promise(async () => {
          const closed = new Promise((resolve) => server.close(resolve));
          server.closeAllConnections();
          await closed;
        }),
    );
    yield* Effect.forkScoped(Effect.forever(readGateway));
    yield* Effect.forkScoped(Effect.repeat(plan, pollSchedule(PLAN_INTERVAL_MS)));
    return { url: `http://${host}:${port}` };
  });

export async function startOrchestrator(opts: OrchestratorOptions): Promise<OrchestratorHandle> {
  nodeToken(opts.nodeSecret, ""); // 密钥太短时在启动时就报错。
  sessionToken(opts.storage.metadataSecret, "");
  if (!((opts.dataRetentionMs ?? 0) >= 0)) throw new Error("dataRetentionMs must be a non-negative number");
  const spanRecorder = makeInMemorySpanRecorder();
  const runtime = ManagedRuntime.make(
    Layer.merge(opts.gateway, brainDataLayer(opts.storage)).pipe(
      Layer.provideMerge(opts.platform ?? platformLive),
      Layer.provideMerge(spanRecorder.layer),
    ),
  );
  const scope = Effect.runSync(Scope.make());
  const close = async (): Promise<void> => {
    await runtime.runPromise(Scope.close(scope, Exit.void));
    await runtime.dispose();
  };
  try {
    const { url } = await runtime.runPromise(Scope.provide(makeOrchestrator(opts, spanRecorder), scope));
    return { url, close };
  } catch (err) {
    await close();
    throw err;
  }
}
