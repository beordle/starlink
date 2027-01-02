/**
 * 登记与管理 Agent 的 HTTP 接口（规范 §6.6）。
 * 宿主机一侧的请求以待登记的私钥签名，App 一侧的请求使用带 `agent.manage` 的用户令牌。
 *
 * 全部 14 个路由直接注册至 `effect/http` `HttpRouter`：
 * - 零 `async` / 零 `new Promise` / 零 `Effect.run*` / 零 `new AbortController`；
 * - 全部请求体经 `readEffectJsonBody` + `effect/Schema` 严格解码（零 `Schema.Unknown`）；
 * - 全部领域错误经 `Effect.catchTags` 穷举映射为精确 HTTP 状态码；
 * - `GET /v1/cloud-agents/state` 长轮询直接运行在请求纤程内，客户端断连或网关停机即自动中断。
 */
import { createHash } from "node:crypto";
import type * as http from "node:http";

import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as PubSub from "effect/PubSub";
import * as Schema from "effect/Schema";

import { authHttpStatus } from "@starlink/access-tokens";
import {
  AGENT_JWS_TYPE,
  ProtocolInvariantError,
  type BindMachineRequest,
  type ClientPrincipal,
  type ClientScope,
  type CloudAgentStates,
  type LaunchRequest,
} from "@starlink/gateway-contracts";
import type { Timers } from "@starlink/platform";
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
  jsonHttpResponse,
  parsedEffectRequestUrl,
  rawIncomingMessage,
  readEffectJsonBody,
  type HttpServerRequest,
  type HttpServerResponse,
} from "@starlink/platform/effectHttp";

import { displayText, type EnrollmentService } from "./agentEnrollment.ts";
import type { AgentRegistry } from "./agentRegistry.ts";
import { invalidProof, verifyAgentJws, verifySelfSignedJws } from "./agentSignatures.ts";
import type { CloudAgents } from "./cloudAgents.ts";
import { toView, type MachineBindings } from "./machineBindings.ts";
import type { OrchestratorPrincipal } from "./orchestratorAuth.ts";

const MAX_BODY_BYTES = 8 * 1024;
const BODY_TIMEOUT_MS = 10_000;

/** 状态由多个网关副本写入，没有跨副本的通知，因此等待期间定时重算。 */
const CLOUD_STATE_POLL_MS = 500;
/** 短于常见代理的空闲超时。 */
const CLOUD_STATE_MAX_WAIT_MS = 25_000;

const HTTP_STATUS: Readonly<Record<string, number>> = {
  AGENT_PROOF_INVALID: 401,
  LAUNCH_GRANT_INVALID: 401,
  AUTH_FORBIDDEN: 403,
  AGENT_HOST_MODE_MISMATCH: 403,
  AGENT_NOT_FOUND: 404,
  MACHINE_NOT_FOUND: 404,
  ENROLLMENT_NOT_FOUND: 404,
  REQUEST_BODY_TIMEOUT: 408,
  AGENT_OWNED_BY_OTHER_ACCOUNT: 409,
  WORKSPACE_IN_USE: 409,
  MACHINE_BINDING_LIMIT: 409,
  ENROLLMENT_ACCOUNT_MISMATCH: 409,
  ENROLLMENT_NOT_APPROVED: 409,
  CREDENTIAL_SUPERSEDED: 409,
  CREDENTIAL_REVOKED: 409,
  LAUNCH_ALREADY_REDEEMED: 409,
  PREVIOUS_LEASE_ACTIVE: 409,
  REQUEST_ID_REUSED: 409,
  REQUEST_BODY_TOO_LARGE: 413,
  TOO_MANY_REQUESTS: 429,
};

const BoundedRequiredText = Schema.String.check(Schema.isMinLength(1)).check(
  Schema.isMaxLength(256),
);
const BoundedOptionalDisplayName = Schema.optional(
  Schema.NullOr(Schema.String.check(Schema.isMaxLength(256))),
);

const SignedBodySchema = Schema.Struct({
  request: Schema.String.check(Schema.isMinLength(1)).check(Schema.isMaxLength(MAX_BODY_BYTES)),
});

const CreateCloudAgentBodySchema = Schema.Struct({
  requestId: BoundedRequiredText,
  accountId: BoundedRequiredText,
  displayName: BoundedOptionalDisplayName,
});

const LaunchRequestSchema = Schema.Struct({
  launchId: BoundedRequiredText,
  previousInstance: Schema.Literals(["terminated", "unknown"]),
  dataOrigin: Schema.Literals(["same_volume", "restored_backup"]),
});

const BindMachineRequestSchema = Schema.Struct({
  machineId: BoundedRequiredText,
  workspaceDir: Schema.String.check(Schema.isMaxLength(4096)),
  shareWorkspace: Schema.optional(Schema.Boolean),
});

/** 同一编排方以相同 `requestId` 重试时得到同一个编号，无须另存幂等记录。 */
const cloudAgentId = (principal: OrchestratorPrincipal, requestId: string): string =>
  `ag_${createHash("sha256")
    .update(JSON.stringify([principal.orchestratorId, requestId]))
    .digest("hex")
    .slice(0, 32)}`;

function toAgentApiDomainError(err: unknown): StarlinkDomainError {
  if (err instanceof ProtocolInvariantError) {
    if (err.code === "TOO_MANY_REQUESTS") {
      return new RateLimitError({ code: err.code, message: err.message, retryable: err.retryable });
    }
    if (
      err.code === "AGENT_PROOF_INVALID" ||
      err.code === "LAUNCH_GRANT_INVALID" ||
      err.code === "UNAUTHENTICATED" ||
      err.code === "AUTH_EXPIRED" ||
      err.code === "INSUFFICIENT_SCOPE" ||
      err.code === "AUTH_FORBIDDEN" ||
      err.code === "AUTH_KEYS_UNAVAILABLE" ||
      err.code === "AGENT_HOST_MODE_MISMATCH"
    ) {
      return new AuthError({ code: err.code, message: err.message, retryable: err.retryable });
    }
    if (HTTP_STATUS[err.code] === 409) {
      return new MailboxError({ code: err.code, message: err.message, retryable: err.retryable });
    }
    return fromProtocolInvariantError(err);
  }
  return new ControlPlaneError({
    code: "CONTROL_PLANE_UNAVAILABLE",
    message: "Control plane is unavailable",
    retryable: true,
  });
}

function statusForAgentApiError(err: StarlinkDomainError): number {
  const authStatus = authHttpStatus(new ProtocolInvariantError(err.code, err.message, err.retryable));
  if (authStatus !== null) return authStatus;
  if (HTTP_STATUS[err.code] !== undefined) return HTTP_STATUS[err.code]!;
  if (err._tag === "RateLimitError") return 429;
  if (err._tag === "AuthError") return 401;
  if (err._tag === "MailboxError") return 409;
  if (err._tag === "ValidationError") {
    if (err.code === "REQUEST_BODY_TOO_LARGE" || err.code === "FRAME_TOO_LARGE") return 413;
    if (err.code === "REQUEST_BODY_TIMEOUT") return 408;
    return 400;
  }
  return err.code === "CONTROL_PLANE_UNAVAILABLE" ? 503 : 400;
}

export interface AgentHttpApiDeps {
  readonly enrollments: EnrollmentService;
  readonly audience: () => string;
  readonly sourceAddress: (req: http.IncomingMessage) => string;
  readonly authenticateClient: (
    authorizationHeader: string | undefined,
    required: ClientScope | null,
  ) => Effect.Effect<ClientPrincipal, ProtocolInvariantError>;
  /** 未配置编排方时为空，相应接口不存在。 */
  readonly authenticateOrchestrator?: (
    authorizationHeader: string | undefined,
  ) => Effect.Effect<OrchestratorPrincipal, ProtocolInvariantError>;
  readonly registry: AgentRegistry;
  readonly cloudAgents: CloudAgents;
  /** 本 Pod 云端大脑状态变化广播通道；用于让编排方长轮询立即唤醒，同时保留跨 Pod 兜底间隔。 */
  readonly cloudStatePubSub?: PubSub.PubSub<string>;
  readonly notifyCloudStateChanged?: (reason: string) => void;
  /** 网关停止服务时完成，让等待中的长轮询请求立即返回。 */
  readonly stopping: Deferred.Deferred<void>;
  readonly timers: Timers;
  readonly machineBindings: MachineBindings;
  readonly unbindAgent: (accountId: string, agentId: string) => void;
  readonly onEnrolled: (event: {
    readonly accountId: string;
    readonly agentId: string;
    readonly credentialId: string;
    readonly displayName: string;
  }) => void;
  readonly audit: (line: string) => void;
}

/**
 * 将全部 `/v1/agent-*`、`/v1/agents/*`、`/v1/machines` 与 `/v1/cloud-agents/state` 路由
 * 注册到网关的 `effect/http` `HttpRouter` 上。
 */
export function registerAgentHttpRoutes(
  router: HttpRouter.HttpRouter,
  deps: AgentHttpApiDeps,
): Effect.Effect<void> {
  const { enrollments, registry, cloudAgents, machineBindings, audit, timers } = deps;

  const notifyCloudState = (reason: string): void => {
    deps.notifyCloudStateChanged?.(reason);
    if (deps.cloudStatePubSub) {
      PubSub.publishUnsafe(deps.cloudStatePubSub, reason);
    }
  };

  const readSignedRequest = (
    request: HttpServerRequest.HttpServerRequest,
  ): Effect.Effect<string, StarlinkDomainError> =>
    readEffectJsonBody(request, SignedBodySchema, {
      maxBytes: MAX_BODY_BYTES,
      timeoutMs: BODY_TIMEOUT_MS,
    }).pipe(
      Effect.map((b) => b.request),
      Effect.mapError((err) =>
        err.code === "REQUEST_BODY_TOO_LARGE" || err.code === "REQUEST_BODY_TIMEOUT"
          ? err
          : toAgentApiDomainError(invalidProof()),
      ),
    );

  const authClient = (
    request: HttpServerRequest.HttpServerRequest,
    required: ClientScope | null,
  ): Effect.Effect<ClientPrincipal, StarlinkDomainError> =>
    deps
      .authenticateClient(request.headers["authorization"], required)
      .pipe(Effect.mapError(toAgentApiDomainError));

  const authOrchestrator = (
    request: HttpServerRequest.HttpServerRequest,
  ): Effect.Effect<OrchestratorPrincipal, StarlinkDomainError> =>
    deps.authenticateOrchestrator
      ? deps
          .authenticateOrchestrator(request.headers["authorization"])
          .pipe(Effect.mapError(toAgentApiDomainError))
      : Effect.fail(
          new ValidationError({ code: "NOT_FOUND", message: "No such route", retryable: false }),
        );

  const wrapRoute = (
    operation: string,
    handler: (
      request: HttpServerRequest.HttpServerRequest,
    ) => Effect.Effect<unknown, StarlinkDomainError, HttpRouter.RouteContext>,
  ) => {
    const toHttp = (err: StarlinkDomainError): Effect.Effect<HttpServerResponse.HttpServerResponse> => {
      audit(`REJECT ${operation} reason=${err.code}`);
      const status = statusForAgentApiError(err);
      return Effect.succeed(
        jsonHttpResponse(
          { code: err.code, message: err.message, retryable: err.retryable },
          {
            status,
            headers: {
              "cache-control": "no-store",
              connection: "close",
              ...(status === 401 ? { "www-authenticate": "Bearer" } : {}),
            },
          },
        ),
      );
    };
    return (request: HttpServerRequest.HttpServerRequest) =>
      handler(request).pipe(
        Effect.map((body) =>
          jsonHttpResponse(body ?? {}, { status: 200, headers: { "cache-control": "no-store" } }),
        ),
        Effect.withSpan(`gateway.http.${operation}`),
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

  /** 编排方手里的 `since` 仍是最新状态时，订阅 `cloudStatePubSub` 立即唤醒，并保留跨 Pod 兜底间隔。 */
  const waitCloudAgentStates = (
    request: HttpServerRequest.HttpServerRequest,
    { orchestratorId }: OrchestratorPrincipal,
  ): Effect.Effect<CloudAgentStates, StarlinkDomainError> =>
    Effect.gen(function* () {
      const url = yield* parsedEffectRequestUrl(request, "http://gateway");
      const since = url.searchParams.get("since");
      const giveUpAtMs = timers.monotonic() + CLOUD_STATE_MAX_WAIT_MS;

      const waitOneCycle = (waitMs: number): Effect.Effect<void> => {
        const stopWait = Deferred.await(deps.stopping);
        if (!deps.cloudStatePubSub) {
          return Effect.raceFirst(stopWait, Effect.sleep(`${waitMs} millis`)).pipe(Effect.asVoid);
        }
        const pubsub = deps.cloudStatePubSub;
        return Effect.scoped(
          Effect.gen(function* () {
            const sub = yield* PubSub.subscribe(pubsub);
            // 订阅建立后再二次核对版本，避免“先查版本后订阅”之间的竞态漏唤醒。
            if (
              cloudAgents.list(orchestratorId, timers.now()).version !== since ||
              Deferred.isDoneUnsafe(deps.stopping)
            ) {
              return;
            }
            yield* Effect.raceFirst(
              Effect.asVoid(PubSub.take(sub)),
              Effect.raceFirst(stopWait, Effect.sleep(`${waitMs} millis`)),
            );
          }),
        );
      };

      for (;;) {
        const states = yield* Effect.try({
          try: () => cloudAgents.list(orchestratorId, timers.now()),
          catch: toAgentApiDomainError,
        });
        if (
          states.version !== since ||
          Deferred.isDoneUnsafe(deps.stopping) ||
          timers.monotonic() >= giveUpAtMs
        ) {
          return states;
        }
        const remainingMs = Math.max(1, Math.min(CLOUD_STATE_POLL_MS, giveUpAtMs - timers.monotonic()));
        yield* waitOneCycle(remainingMs);
      }
    });

  return Effect.gen(function* () {
    yield* router.add(
      "POST",
      "/v1/agent-enrollments",
      wrapRoute("enrollment_create", (request) =>
        Effect.gen(function* () {
          const jws = yield* readSignedRequest(request);
          const signed = yield* Effect.tryPromise({
            try: () =>
              verifySelfSignedJws(jws, {
                type: AGENT_JWS_TYPE.enrollmentRequest,
                audience: deps.audience(),
              }),
            catch: toAgentApiDomainError,
          });
          const { agentId, displayName, platform, kind } = signed.payload;
          if (agentId !== undefined && typeof agentId !== "string") {
            return yield* Effect.fail(toAgentApiDomainError(invalidProof()));
          }
          if (kind !== undefined && kind !== "agent" && kind !== "machine") {
            return yield* Effect.fail(
              new ValidationError({
                code: "INVALID_REQUEST",
                message: "Request body is invalid",
                retryable: false,
              }),
            );
          }
          const created = yield* Effect.try({
            try: () =>
              enrollments.create({
                credentialId: signed.credentialId,
                publicKeyJwk: signed.publicKeyJwk,
                kind,
                agentId,
                displayName,
                platform,
                sourceAddress: deps.sourceAddress(rawIncomingMessage(request)),
              }),
            catch: toAgentApiDomainError,
          });
          audit(`ACCEPT enrollment_create credential=${signed.credentialId}`);
          return created;
        }),
      ),
    );

    yield* router.add(
      "GET",
      "/v1/agent-enrollments/by-code/:userCode",
      wrapRoute("enrollment_review", (request) =>
        Effect.gen(function* () {
          const { userCode } = yield* HttpRouter.params;
          const principal = yield* authClient(request, "agent.manage");
          return yield* Effect.try({
            try: () => enrollments.review(principal, userCode ?? ""),
            catch: toAgentApiDomainError,
          });
        }),
      ),
    );

    yield* router.add(
      "POST",
      "/v1/agent-enrollments/by-code/:userCode/approve",
      wrapRoute("enrollment_approve", (request) =>
        Effect.gen(function* () {
          const { userCode } = yield* HttpRouter.params;
          const principal = yield* authClient(request, "agent.manage");
          yield* Effect.try({
            try: () => {
              enrollments.approve(principal, userCode ?? "");
              audit(`ACCEPT enrollment_approve account=${principal.accountId}`);
            },
            catch: toAgentApiDomainError,
          });
          return {};
        }),
      ),
    );

    yield* router.add(
      "GET",
      "/v1/agent-enrollments/:enrollmentId",
      wrapRoute("enrollment_status", () =>
        Effect.gen(function* () {
          const { enrollmentId } = yield* HttpRouter.params;
          return yield* Effect.try({
            try: () => enrollments.status(enrollmentId ?? ""),
            catch: toAgentApiDomainError,
          });
        }),
      ),
    );

    yield* router.add(
      "POST",
      "/v1/agent-enrollments/:enrollmentId/confirm",
      wrapRoute("enrollment_confirm", (request) =>
        Effect.gen(function* () {
          const { enrollmentId } = yield* HttpRouter.params;
          const id = enrollmentId ?? "";
          const jws = yield* readSignedRequest(request);
          const publicKey = yield* Effect.try({
            try: () => enrollments.publicKeyOf(id),
            catch: toAgentApiDomainError,
          });
          const claims = yield* Effect.tryPromise({
            try: () =>
              verifyAgentJws(jws, {
                type: AGENT_JWS_TYPE.enrollmentConfirm,
                audience: deps.audience(),
                publicKey,
              }),
            catch: toAgentApiDomainError,
          });
          const expected = claims["expectedAccountId"];
          if (
            claims["enrollmentId"] !== id ||
            (expected !== undefined && typeof expected !== "string")
          ) {
            return yield* Effect.fail(toAgentApiDomainError(invalidProof()));
          }
          const { firstTime, displayName, ...enrolled } = yield* Effect.try({
            try: () => enrollments.confirm(id, expected),
            catch: toAgentApiDomainError,
          });
          if (firstTime) {
            audit(`ACCEPT activate agent=${enrolled.agentId} credential=${enrolled.credentialId}`);
            deps.onEnrolled({ ...enrolled, displayName });
          }
          return enrolled;
        }),
      ),
    );

    yield* router.add(
      "POST",
      "/v1/agent-launches/redeem",
      wrapRoute("launch_redeem", (request) =>
        Effect.gen(function* () {
          const jws = yield* readSignedRequest(request);
          const signed = yield* Effect.tryPromise({
            try: () =>
              verifySelfSignedJws(jws, {
                type: AGENT_JWS_TYPE.launchRedeem,
                audience: deps.audience(),
              }),
            catch: toAgentApiDomainError,
          });
          const { launchGrant } = signed.payload;
          if (typeof launchGrant !== "string") {
            return yield* Effect.fail(toAgentApiDomainError(invalidProof()));
          }
          const redeemed = yield* Effect.try({
            try: () =>
              registry.redeemLaunch({
                launchGrant,
                credentialId: signed.credentialId,
                publicKeyJwk: signed.publicKeyJwk,
                nowMs: timers.now(),
              }),
            catch: toAgentApiDomainError,
          });
          audit(`ACCEPT launch_redeem agent=${redeemed.agentId} credential=${redeemed.credentialId}`);
          return redeemed;
        }),
      ),
    );

    if (deps.authenticateOrchestrator) {
      yield* router.add(
        "POST",
        "/v1/agents",
        wrapRoute("cloud_agent_create", (request) =>
          Effect.gen(function* () {
            const principal = yield* authOrchestrator(request);
            const body = yield* readEffectJsonBody(request, CreateCloudAgentBodySchema, {
              maxBytes: MAX_BODY_BYTES,
              timeoutMs: BODY_TIMEOUT_MS,
            });
            const agentId = cloudAgentId(principal, body.requestId);
            yield* Effect.try({
              try: () =>
                cloudAgents.create(
                  {
                    agentId,
                    accountId: body.accountId,
                    displayName: displayText(body.displayName, "云端 Agent"),
                    orchestratorId: principal.orchestratorId,
                  },
                  timers.now(),
                ),
              catch: toAgentApiDomainError,
            });
            notifyCloudState(`create:${agentId}`);
            audit(`ACCEPT cloud_agent_create agent=${agentId} by=${principal.orchestratorId}`);
            return { agentId };
          }),
        ),
      );

      yield* router.add(
        "POST",
        "/v1/agents/:agentId/launches",
        wrapRoute("launch", (request) =>
          Effect.gen(function* () {
            const { agentId } = yield* HttpRouter.params;
            const principal = yield* authOrchestrator(request);
            const launchReq: LaunchRequest = yield* readEffectJsonBody(request, LaunchRequestSchema, {
              maxBytes: MAX_BODY_BYTES,
              timeoutMs: BODY_TIMEOUT_MS,
            });
            const created = yield* Effect.try({
              try: () => registry.createLaunch(agentId ?? "", launchReq, timers.now()),
              catch: toAgentApiDomainError,
            });
            notifyCloudState(`launch:${agentId}`);
            audit(
              `ACCEPT launch agent=${agentId} previous=${launchReq.previousInstance} data=${launchReq.dataOrigin} by=${principal.orchestratorId}`,
            );
            return created;
          }),
        ),
      );

      yield* router.add(
        "GET",
        "/v1/cloud-agents/state",
        wrapRoute("cloud_agent_state", (request) =>
          Effect.gen(function* () {
            const principal = yield* authOrchestrator(request);
            return yield* waitCloudAgentStates(request, principal);
          }),
        ),
      );
    }

    yield* router.add(
      "GET",
      "/v1/machines",
      wrapRoute("machine_list", (request) =>
        Effect.gen(function* () {
          const { accountId } = yield* authClient(request, "agent.manage");
          return yield* Effect.try({
            try: () => ({ machines: machineBindings.listMachines(accountId) }),
            catch: toAgentApiDomainError,
          });
        }),
      ),
    );

    yield* router.add(
      "GET",
      "/v1/agents/:agentId/machine",
      wrapRoute("machine_binding", (request) =>
        Effect.gen(function* () {
          const { agentId } = yield* HttpRouter.params;
          const { accountId } = yield* authClient(request, "agent.manage");
          return yield* Effect.try({
            try: () => {
              registry.requireUsable(accountId, agentId ?? "");
              const binding = machineBindings.forAgent(agentId ?? "");
              return { binding: binding && toView(binding) };
            },
            catch: toAgentApiDomainError,
          });
        }),
      ),
    );

    yield* router.add(
      "PUT",
      "/v1/agents/:agentId/machine",
      wrapRoute("machine_binding", (request) =>
        Effect.gen(function* () {
          const { agentId } = yield* HttpRouter.params;
          const { accountId } = yield* authClient(request, "agent.manage");
          const bindReq: BindMachineRequest = yield* readEffectJsonBody(
            request,
            BindMachineRequestSchema,
            { maxBytes: MAX_BODY_BYTES, timeoutMs: BODY_TIMEOUT_MS },
          );
          const binding = yield* Effect.try({
            try: () => machineBindings.bind(accountId, agentId ?? "", bindReq, timers.now()),
            catch: toAgentApiDomainError,
          });
          audit(`ACCEPT machine_bind agent=${agentId} machine=${binding.machineId} account=${accountId}`);
          return { binding: toView(binding) };
        }),
      ),
    );

    yield* router.add(
      "DELETE",
      "/v1/agents/:agentId/machine",
      wrapRoute("machine_binding", (request) =>
        Effect.gen(function* () {
          const { agentId } = yield* HttpRouter.params;
          const { accountId } = yield* authClient(request, "agent.manage");
          yield* Effect.try({
            try: () => {
              machineBindings.unbind(accountId, agentId ?? "");
              audit(`ACCEPT machine_unbind agent=${agentId} account=${accountId}`);
            },
            catch: toAgentApiDomainError,
          });
          return { binding: null };
        }),
      ),
    );

    yield* router.add(
      "DELETE",
      "/v1/agents/:agentId",
      wrapRoute("unbind", (request) =>
        Effect.gen(function* () {
          const { agentId } = yield* HttpRouter.params;
          const principal = yield* authClient(request, "agent.manage");
          yield* Effect.try({
            try: () => {
              deps.unbindAgent(principal.accountId, agentId ?? "");
              notifyCloudState(`unbind:${agentId}`);
              audit(`ACCEPT unbind agent=${agentId} account=${principal.accountId}`);
            },
            catch: toAgentApiDomainError,
          });
          return {};
        }),
      ),
    );
  });
}
