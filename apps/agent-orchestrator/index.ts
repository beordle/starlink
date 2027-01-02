/**
 * 云端编排方（规范 §6.7）：决定哪台 Agent 的大脑应当运行、在哪个 vmia 节点上运行。
 *
 * 大脑是否需要运行由网关判断，编排方只读；大脑是否在运行由节点上报。编排方停机不影响运行中的大脑，
 * 也不影响消息收发，只是这段时间里没有大脑被唤醒或休眠。同一时间只能运行一个编排方进程。
 *
 * 全链路采用 Effect v4 原生原语：
 * - `@starlink/platform/effectHttp`（`HttpRouter` + `NodeHttpServer.makeHandler` + 断连自动中断）；
 * - `Effect.retry` / `Effect.repeat` + `Schedule` 声明式驱动网关长轮询退避与周期计划；
 * - `effect/RcMap` + `Semaphore` 按 Agent 串行化启动授权签发；
 * - `effect/TxRef` 原子维护最新网关快照；
 * - `effect/Redacted` 保护 `nodeSecret`、`metadataSecret` 与 `metricsToken`，退出 `Scope` 自动擦除；
 * - `Effect.catchTags` 穷举映射领域错误（`AuthError` / `RateLimitError` / `ValidationError` / `MailboxError` / `ControlPlaneError`）。
 */
import { DatabaseSync } from "node:sqlite";

import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FiberHandle from "effect/FiberHandle";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as RcMap from "effect/RcMap";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as TxRef from "effect/TxRef";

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
import { makeStarlinkLoggerLayer } from "@starlink/platform/config";
import {
  AuthError,
  ControlPlaneError,
  MailboxError,
  RateLimitError,
  ValidationError,
  fromProtocolInvariantError,
  type StarlinkDomainError,
} from "@starlink/platform/domainErrors";
import {
  HttpRouter,
  acquireEffectHttpServer,
  jsonHttpResponse,
  makeMetricsHttpHandler,
  readEffectJsonBody,
  routerToHttpApp,
  type HttpServerRequest,
  type HttpServerResponse,
} from "@starlink/platform/effectHttp";
import {
  incrementCounter,
  makeInMemorySpanRecorder,
  orchestratorReconcileTotal,
  type InMemorySpanRecorder,
} from "@starlink/platform/observability";
import {
  exponentialBackoffSchedule,
  pollSchedule,
  repeatWithSchedule,
  retryWithSchedule,
} from "@starlink/platform/schedules";
import {
  makeOptionalSecret,
  makeSecret,
  unwrapSecret,
  wipeSecret,
  type SecretString,
} from "@starlink/platform/secrets";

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
  /** 签发节点令牌，至少 32 字节（支持 `Redacted<string>`）。 */
  readonly nodeSecret: string | SecretString;
  /** 新启动的大脑使用的镜像；运行中的不受影响，下次唤醒时才换。 */
  readonly imageDigest: string;
  readonly storage: import("@starlink/gateway-contracts").BrainStorage & {
    /** 与 `cloudfs-metadata` 共用（支持 `Redacted<string>`）。 */
    readonly metadataSecret: string | SecretString;
  };
  readonly engineEnv: Readonly<Record<string, string>>;
  /** 无事可做多久之后休眠。 */
  readonly idleMs?: number;
  /** 用户解绑多久之后删除大脑的数据，默认 7 天。删除后无法恢复。 */
  readonly dataRetentionMs?: number;
  /** 单账号最多同时拥有的云端 Agent 数（默认 32），防耗尽全节点池容量。 */
  readonly maxCloudAgentsPerAccount?: number;
  readonly metricsToken?: string | SecretString;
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

const describe = (err: unknown): string => (err instanceof Error ? err.message : String(err));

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

function toOrchestratorDomainError(err: unknown): StarlinkDomainError {
  if (err instanceof ProtocolInvariantError) {
    if (err.code === "CLOUD_AGENT_QUOTA_EXCEEDED") {
      return new RateLimitError({ code: err.code, message: err.message, retryable: err.retryable });
    }
    if (err.code === "NODE_TERM_STALE" || err.code === "LAUNCH_NOT_WANTED") {
      return new MailboxError({ code: err.code, message: err.message, retryable: err.retryable });
    }
    if (
      err.code === "UNAUTHENTICATED" ||
      err.code === "INSUFFICIENT_SCOPE" ||
      err.code === "AUTH_EXPIRED" ||
      err.code === "AUTH_FORBIDDEN" ||
      err.code === "AUTH_KEYS_UNAVAILABLE"
    ) {
      return new AuthError({ code: err.code, message: err.message, retryable: err.retryable });
    }
    return fromProtocolInvariantError(err);
  }
  return new ControlPlaneError({
    code: "ORCHESTRATOR_UNAVAILABLE",
    message: "Try again later",
    retryable: true,
  });
}

function statusForOrchestratorError(err: StarlinkDomainError): number {
  const authStatus = authHttpStatus(new ProtocolInvariantError(err.code, err.message, err.retryable));
  if (authStatus !== null) return authStatus;
  if (HTTP_STATUS[err.code] !== undefined) return HTTP_STATUS[err.code]!;
  if (err._tag === "RateLimitError") return 429;
  if (err._tag === "AuthError") return 401;
  if (err._tag === "MailboxError") return 409;
  if (err._tag === "ValidationError") return 400;
  return err.retryable ? 503 : 400;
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
const makeOrchestrator = (
  opts: OrchestratorOptions,
  spanRecorder: InMemorySpanRecorder,
  redactedNodeSecret: SecretString,
  redactedMetadataSecret: SecretString,
  redactedMetricsToken: SecretString | undefined,
) =>
  Effect.gen(function* () {
    const gateway = yield* GatewayClient;
    const brainData = yield* BrainData;
    const { timers } = yield* openPlatform;
    const idleMs = opts.idleMs ?? DEFAULT_IDLE_MS;
    const dataRetentionMs = opts.dataRetentionMs ?? DEFAULT_DATA_RETENTION_MS;
    const notice = (code: string, err: unknown): void => opts.onNotice?.({ code, message: describe(err) });

    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        wipeSecret(redactedNodeSecret);
        wipeSecret(redactedMetadataSecret);
        if (redactedMetricsToken) wipeSecret(redactedMetricsToken);
      }),
    );

    const db = yield* Effect.acquireRelease(
      Effect.sync(() => new DatabaseSync(opts.dbPath)),
      (it) => Effect.sync(() => it.close()),
    );
    const store = new LaunchStore(db, timers.monotonic());

    // -------------------------------------------------------------- 计划（TxRef 原子快照 + 声明式 Schedule）

    /** 从网关读到的最近一次状态，以及网关时钟减去本机单调时钟之差（免疫本机 NTP 墙钟跳变）。 */
    const latestRef = yield* TxRef.make<{
      readonly states: CloudAgentStates;
      readonly clockOffsetMs: number;
    } | null>(null);
    /** 应有列表下一次变化时完成。 */
    let changed = Deferred.makeUnsafe<void>();

    const computeDemands = (
      latest: { readonly states: CloudAgentStates; readonly clockOffsetMs: number } | null,
    ): Map<string, BrainDemand> => {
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

    const plan = Effect.gen(function* () {
      yield* incrementCounter(orchestratorReconcileTotal);
      const latest = yield* TxRef.get(latestRef);
      const nowMs = timers.monotonic();
      try {
        if (!store.plan({ demands: computeDemands(latest), imageDigest: opts.imageDigest, nowMs })) return;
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
    const pendingEraseRef = yield* TxRef.make<CloudAgentStates | null>(null);
    const drainErase: Effect.Effect<void> = Effect.gen(function* () {
      for (;;) {
        const nextStates = yield* TxRef.modify(pendingEraseRef, (cur) => [cur, null]);
        if (nextStates === null) break;
        yield* eraseExpired(nextStates);
      }
    });

    const readGatewayOnce = Effect.gen(function* () {
      const currentLatest = yield* TxRef.get(latestRef);
      const states = yield* gateway.states(currentLatest?.states.version ?? null);
      yield* Effect.tx(
        Effect.gen(function* () {
          yield* TxRef.set(latestRef, {
            states,
            clockOffsetMs: states.serverNowMs - timers.monotonic(),
          });
          yield* TxRef.set(pendingEraseRef, states);
        }),
      );
      yield* plan;
      yield* FiberHandle.run(erasing, drainErase, { onlyIfMissing: true });
    }).pipe(
      Effect.tapCause((cause) =>
        Effect.sync(() => {
          if (!Cause.hasInterruptsOnly(cause)) {
            notice("GATEWAY_UNAVAILABLE", Cause.squash(cause));
          }
        }),
      ),
    );

    // 使用声明式 Effect.retry + Schedule 替代手写退避步进器与 Effect.sleep 循环。
    const readGatewayLoop = Effect.forever(
      retryWithSchedule(
        readGatewayOnce,
        exponentialBackoffSchedule({ baseMs: 250, maxMs: GATEWAY_RETRY_MS }),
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
    const secretsFor = (nodeId: string, launchId: string): Effect.Effect<BrainSecrets, StarlinkDomainError> =>
      Effect.gen(function* () {
        const { agentId } = yield* Effect.try({
          try: () => store.launchRequest(nodeId, launchId),
          catch: toOrchestratorDomainError,
        });
        const turn = yield* RcMap.get(granting, agentId);
        // 网关签发了就必须记下，所以这两步不能从中间打断。
        const { launchGrant } = yield* Effect.gen(function* () {
          const { request } = yield* Effect.try({
            try: () => store.launchRequest(nodeId, launchId),
            catch: toOrchestratorDomainError,
          });
          const created = yield* gateway
            .createLaunch(agentId, request)
            .pipe(Effect.mapError(toOrchestratorDomainError));
          store.markGranted(nodeId, launchId);
          return created;
        }).pipe(Effect.uninterruptible, turn.withPermits(1));
        const { metadataSecret: _discard, ...objectStore } = opts.storage;
        return {
          launchGrant,
          storage: {
            metadataToken: sessionToken(unwrapSecret(redactedMetadataSecret), agentId),
            ...objectStore,
          },
          engineEnv: opts.engineEnv,
        } satisfies BrainSecrets;
      }).pipe(Effect.scoped);

    // -------------------------------------------------------------- HTTP（effect/http HttpRouter + catchTags）

    const authorizeNode = (
      request: HttpServerRequest.HttpServerRequest,
      nodeId: string | undefined,
    ): Effect.Effect<string, StarlinkDomainError> => {
      if (!nodeId || !IDENTIFIER.test(nodeId)) {
        return Effect.fail(
          new ValidationError({ code: "NOT_FOUND", message: "No such route", retryable: false }),
        );
      }
      const token = bearerToken(request.headers["authorization"]);
      if (token === null || !isNodeToken(unwrapSecret(redactedNodeSecret), nodeId, token)) {
        return Effect.fail(
          new AuthError({
            code: "UNAUTHENTICATED",
            message: "Node token is invalid",
            retryable: false,
          }),
        );
      }
      return Effect.succeed(nodeId);
    };

    const wrapRoute = (
      handler: (
        request: HttpServerRequest.HttpServerRequest,
      ) => Effect.Effect<HttpServerResponse.HttpServerResponse, StarlinkDomainError, HttpRouter.RouteContext>,
    ) => {
      const toHttp = (err: StarlinkDomainError): Effect.Effect<HttpServerResponse.HttpServerResponse> => {
        const status = statusForOrchestratorError(err);
        if (err.code === "ORCHESTRATOR_UNAVAILABLE") {
          notice("REQUEST_FAILED", err);
        }
        return Effect.succeed(
          jsonHttpResponse(
            { code: err.code, message: err.message, retryable: err.retryable },
            {
              status,
              headers: {
                "cache-control": "no-store",
                ...(status >= 400 ? { connection: "close" } : {}),
              },
            },
          ),
        );
      };
      return (request: HttpServerRequest.HttpServerRequest) =>
        handler(request).pipe(
          Effect.withSpan("orchestrator.http.request"),
          Effect.catchTags({
            AuthError: toHttp,
            RateLimitError: toHttp,
            ValidationError: toHttp,
            MailboxError: toHttp,
            TunnelError: toHttp,
            MachineError: toHttp,
            ControlPlaneError: toHttp,
          }),
        );
    };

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
      "POST",
      "/v1/cloud-agents",
      wrapRoute((request) =>
        Effect.gen(function* () {
          const principal = yield* authenticateBearer(
            opts.clientAuthenticator,
            request.headers["authorization"],
          ).pipe(Effect.mapError(toOrchestratorDomainError));
          if (!principal.scopes.has("agent.manage")) {
            return yield* Effect.fail(
              new AuthError({
                code: "INSUFFICIENT_SCOPE",
                message: "This token cannot manage agents",
                retryable: false,
              }),
            );
          }
          const { requestId, displayName } = yield* readEffectJsonBody(
            request,
            CreateCloudAgentRequestSchema,
            { maxBytes: MAX_BODY_BYTES, timeoutMs: BODY_TIMEOUT_MS },
          );
          const { accountId } = principal;
          const begun = yield* Effect.try({
            try: () =>
              store.beginAgent(
                accountId,
                requestId,
                displayName ?? null,
                timers.now(),
                opts.maxCloudAgentsPerAccount ?? DEFAULT_MAX_CLOUD_AGENTS_PER_ACCOUNT,
              ),
            catch: toOrchestratorDomainError,
          });
          const { agentId } = yield* gateway
            .createAgent({
              requestId: begun.creationId,
              accountId,
              displayName: begun.displayName ?? undefined,
            })
            .pipe(Effect.mapError(toOrchestratorDomainError));
          store.finishAgent(begun.creationId, agentId);
          return jsonHttpResponse({ agentId }, { headers: { "cache-control": "no-store" } });
        }),
      ),
    );

    yield* router.add(
      "POST",
      "/v1/nodes/:nodeId/open",
      wrapRoute((request) =>
        Effect.gen(function* () {
          const { nodeId } = yield* HttpRouter.params;
          const validNodeId = yield* authorizeNode(request, nodeId);
          const term = yield* Effect.try({
            try: () => store.openNode(validNodeId, timers.monotonic()),
            catch: toOrchestratorDomainError,
          });
          return jsonHttpResponse({ term }, { headers: { "cache-control": "no-store" } });
        }),
      ),
    );

    yield* router.add(
      "POST",
      "/v1/nodes/:nodeId/sync",
      wrapRoute((request) =>
        Effect.gen(function* () {
          const { nodeId } = yield* HttpRouter.params;
          const validNodeId = yield* authorizeNode(request, nodeId);
          const parsed = yield* readEffectJsonBody(request, NodeSyncRequestSchema, {
            maxBytes: MAX_BODY_BYTES,
            timeoutMs: BODY_TIMEOUT_MS,
          });
          const response = yield* sync(validNodeId, parsed).pipe(
            Effect.mapError(toOrchestratorDomainError),
          );
          return jsonHttpResponse(response, { headers: { "cache-control": "no-store" } });
        }),
      ),
    );

    yield* router.add(
      "POST",
      "/v1/nodes/:nodeId/launches/:launchId/secrets",
      wrapRoute((request) =>
        Effect.gen(function* () {
          const { nodeId, launchId } = yield* HttpRouter.params;
          if (!launchId || !LAUNCH_ID.test(launchId)) {
            return yield* Effect.fail(
              new ValidationError({ code: "NOT_FOUND", message: "No such route", retryable: false }),
            );
          }
          const validNodeId = yield* authorizeNode(request, nodeId);
          const secrets = yield* secretsFor(validNodeId, launchId);
          return jsonHttpResponse(secrets, { headers: { "cache-control": "no-store" } });
        }),
      ),
    );

    const server = yield* acquireEffectHttpServer({
      host: opts.host ?? "127.0.0.1",
      port: opts.port ?? 0,
      app: routerToHttpApp(router, {
        code: "NOT_FOUND",
        message: "No such route",
        retryable: false,
      }),
      malformedUrlBody: {
        code: "INVALID_REQUEST",
        message: "Malformed request URL",
        retryable: false,
      },
    });

    yield* Effect.forkScoped(readGatewayLoop);
    yield* Effect.forkScoped(repeatWithSchedule(plan, pollSchedule(PLAN_INTERVAL_MS)));
    return { url: server.baseUrl };
  });

export async function startOrchestrator(opts: OrchestratorOptions): Promise<OrchestratorHandle> {
  const rawNodeSecret = unwrapSecret(opts.nodeSecret);
  const rawMetadataSecret = unwrapSecret(opts.storage.metadataSecret);
  nodeToken(rawNodeSecret, ""); // 密钥太短时在启动时就报错。
  sessionToken(rawMetadataSecret, "");
  if (!((opts.dataRetentionMs ?? 0) >= 0)) throw new Error("dataRetentionMs must be a non-negative number");

  const redactedNodeSecret = makeSecret(rawNodeSecret, "nodeSecret");
  const redactedMetadataSecret = makeSecret(rawMetadataSecret, "metadataSecret");
  const redactedMetricsToken = makeOptionalSecret(opts.metricsToken, "metricsToken");

  const spanRecorder = makeInMemorySpanRecorder();
  const runtime = ManagedRuntime.make(
    Layer.merge(
      opts.gateway,
      brainDataLayer({
        ...opts.storage,
        metadataSecret: rawMetadataSecret,
      }),
    ).pipe(
      Layer.provideMerge(opts.platform ?? platformLive),
      Layer.provideMerge(spanRecorder.layer),
      Layer.provideMerge(makeStarlinkLoggerLayer({ mode: "silent" })),
    ),
  );
  const scope = await runtime.runPromise(Scope.make());
  const close = async (): Promise<void> => {
    await runtime.runPromise(Scope.close(scope, Exit.void));
    await runtime.dispose();
  };
  try {
    const { url } = await runtime.runPromise(
      Scope.provide(
        makeOrchestrator(
          opts,
          spanRecorder,
          redactedNodeSecret,
          redactedMetadataSecret,
          redactedMetricsToken,
        ),
        scope,
      ),
    );
    return { url, close };
  } catch (err) {
    await close();
    throw err;
  }
}
