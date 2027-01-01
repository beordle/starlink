/**
 * 登记与管理 Agent 的 HTTP 接口（规范 §6.6）。
 * 宿主机一侧的请求以待登记的私钥签名，App 一侧的请求使用带 `agent.manage` 的用户令牌。
 */
import { createHash } from "node:crypto";
import type * as http from "node:http";

import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";

import {
  AGENT_JWS_TYPE,
  ProtocolInvariantError,
  type ClientPrincipal,
  type ClientScope,
  type CloudAgentStates,
  type BindMachineRequest,
  type LaunchRequest,
} from "@starlink/gateway-contracts";

import type { Timers } from "@starlink/platform";
import { safeParseJsonText } from "@starlink/platform/wireSchemas";
import { displayText, type EnrollmentService } from "./agentEnrollment.ts";
import type { AgentRegistry } from "./agentRegistry.ts";
import type { CloudAgents } from "./cloudAgents.ts";
import { invalidProof, verifyAgentJws, verifySelfSignedJws } from "./agentSignatures.ts";
import { toView, type MachineBindings } from "./machineBindings.ts";
import type { OrchestratorPrincipal } from "./orchestratorAuth.ts";

const MAX_BODY_BYTES = 8 * 1024;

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

const invalidRequest = (): ProtocolInvariantError =>
  new ProtocolInvariantError("INVALID_REQUEST", "Request body is invalid", false);

const BoundedRequiredText = Schema.String.check(Schema.isMinLength(1)).check(
  Schema.isMaxLength(256),
);

const SignedBodySchema = Schema.Struct({
  request: Schema.String,
});

const CreateCloudAgentBodySchema = Schema.Struct({
  requestId: BoundedRequiredText,
  accountId: BoundedRequiredText,
  displayName: Schema.optional(Schema.Unknown),
});

const LaunchRequestSchema = Schema.Struct({
  launchId: BoundedRequiredText,
  previousInstance: Schema.Literals(["terminated", "unknown"]),
  dataOrigin: Schema.Literals(["same_volume", "restored_backup"]),
});

const BindMachineRequestSchema = Schema.Struct({
  machineId: BoundedRequiredText,
  workspaceDir: Schema.String,
  shareWorkspace: Schema.optional(Schema.Boolean),
});

async function readJsonBody(req: http.IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req as AsyncIterable<Buffer>) {
    size += chunk.byteLength;
    if (size > MAX_BODY_BYTES) {
      throw new ProtocolInvariantError("REQUEST_BODY_TOO_LARGE", "Request body too large", false);
    }
    chunks.push(chunk);
  }
  const parsed = safeParseJsonText(Buffer.concat(chunks).toString("utf8"), MAX_BODY_BYTES);
  if (!parsed.ok) {
    if (parsed.code === "FRAME_TOO_LARGE") {
      throw new ProtocolInvariantError("REQUEST_BODY_TOO_LARGE", "Request body too large", false);
    }
    throw invalidRequest();
  }
  return parsed.value;
}

function decodeBodyOrThrow<T>(
  raw: unknown,
  schema: Schema.Top,
  onFailure: () => ProtocolInvariantError = invalidRequest,
): T {
  const decoded = Schema.decodeUnknownOption(schema as Schema.Decoder<T, never>)(raw);
  if (Option.isNone(decoded)) throw onFailure();
  return decoded.value;
}

async function readSignedBody(req: http.IncomingMessage): Promise<string> {
  const parsed = await readJsonBody(req);
  return decodeBodyOrThrow<{ readonly request: string }>(parsed, SignedBodySchema, invalidProof)
    .request;
}

/** 声明有误时必须拒绝，不能取缺省值：两项都关系到是否会双跑或丢数据。 */
function parseLaunchRequest(body: unknown): LaunchRequest {
  return decodeBodyOrThrow<LaunchRequest>(body, LaunchRequestSchema);
}

function parseBindRequest(body: unknown): BindMachineRequest {
  return decodeBodyOrThrow<BindMachineRequest>(body, BindMachineRequestSchema);
}

/** 同一编排方以相同 `requestId` 重试时得到同一个编号，无须另存幂等记录。 */
const cloudAgentId = (principal: OrchestratorPrincipal, requestId: string): string =>
  `ag_${createHash("sha256")
    .update(JSON.stringify([principal.orchestratorId, requestId]))
    .digest("hex")
    .slice(0, 32)}`;

const respond = (res: http.ServerResponse, status: number, body: unknown): void => {
  res.writeHead(status, { "Content-Type": "application/json", "Cache-Control": "no-store" });
  res.end(JSON.stringify(body));
};

export function makeAgentHttpApi(deps: {
  readonly enrollments: EnrollmentService;
  readonly audience: () => string;
  readonly sourceAddress: (req: http.IncomingMessage) => string;
  readonly withPrincipal: (
    req: http.IncomingMessage,
    res: http.ServerResponse,
    required: ClientScope,
    handle: (principal: ClientPrincipal) => void,
  ) => void;
  /** 未配置编排方时为空，相应接口不存在。 */
  readonly withOrchestrator?: (
    req: http.IncomingMessage,
    res: http.ServerResponse,
    handle: (principal: OrchestratorPrincipal) => void,
  ) => void;
  readonly registry: AgentRegistry;
  readonly cloudAgents: CloudAgents;
  /** 本 Pod 云端大脑状态变化广播通道；用于让编排方长轮询立即唤醒，同时保留跨 Pod 兜底间隔。 */
  readonly cloudStatePubSub?: PubSub.PubSub<string>;
  readonly notifyCloudStateChanged?: (reason: string) => void;
  /** 网关停止服务时触发，让等待中的请求立即返回。 */
  readonly stopping: AbortSignal;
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
}): (req: http.IncomingMessage, res: http.ServerResponse, path: string) => boolean {
  const { enrollments, registry, cloudAgents, machineBindings, audit, timers } = deps;
  const notifyCloudState = (reason: string): void => {
    deps.notifyCloudStateChanged?.(reason);
    if (deps.cloudStatePubSub) {
      PubSub.publishUnsafe(deps.cloudStatePubSub, reason);
    }
  };

  const run = (res: http.ServerResponse, operation: string, work: () => unknown): void => {
    void (async () => work())().then(
      (body) => respond(res, 200, body ?? {}),
      (err: unknown) => {
        const known = err instanceof ProtocolInvariantError;
        const code = known ? err.code : "CONTROL_PLANE_UNAVAILABLE";
        audit(`REJECT ${operation} reason=${code}`);
        if (res.headersSent) return;
        // 请求体可能没有读完，不再复用这条连接。
        res.setHeader("Connection", "close");
        respond(res, known ? (HTTP_STATUS[code] ?? 400) : 503, {
          code,
          message: known ? err.message : "Control plane is unavailable",
          retryable: known ? err.retryable : true,
        });
      },
    );
  };

  const create = async (req: http.IncomingMessage) => {
    const signed = await verifySelfSignedJws(await readSignedBody(req), {
      type: AGENT_JWS_TYPE.enrollmentRequest,
      audience: deps.audience(),
    });
    const { agentId, displayName, platform, kind } = signed.payload;
    if (agentId !== undefined && typeof agentId !== "string") throw invalidProof();
    if (kind !== undefined && kind !== "agent" && kind !== "machine") throw invalidRequest();
    const created = enrollments.create({
      credentialId: signed.credentialId,
      publicKeyJwk: signed.publicKeyJwk,
      kind,
      agentId,
      displayName,
      platform,
      sourceAddress: deps.sourceAddress(req),
    });
    audit(`ACCEPT enrollment_create credential=${signed.credentialId}`);
    return created;
  };

  const confirm = async (req: http.IncomingMessage, enrollmentId: string) => {
    const claims = await verifyAgentJws(await readSignedBody(req), {
      type: AGENT_JWS_TYPE.enrollmentConfirm,
      audience: deps.audience(),
      publicKey: enrollments.publicKeyOf(enrollmentId),
    });
    const expected = claims["expectedAccountId"];
    if (
      claims["enrollmentId"] !== enrollmentId ||
      (expected !== undefined && typeof expected !== "string")
    ) {
      throw invalidProof();
    }
    const { firstTime, displayName, ...enrolled } = enrollments.confirm(enrollmentId, expected);
    if (firstTime) {
      audit(`ACCEPT activate agent=${enrolled.agentId} credential=${enrolled.credentialId}`);
      deps.onEnrolled({ ...enrolled, displayName });
    }
    return enrolled;
  };

  const createCloudAgent = async (
    req: http.IncomingMessage,
    principal: OrchestratorPrincipal,
  ) => {
    const body = decodeBodyOrThrow<{
      readonly requestId: string;
      readonly accountId: string;
      readonly displayName?: unknown;
    }>(await readJsonBody(req), CreateCloudAgentBodySchema);
    const agentId = cloudAgentId(principal, body.requestId);
    cloudAgents.create(
      {
        agentId,
        accountId: body.accountId,
        displayName: displayText(body.displayName, "云端 Agent"),
        orchestratorId: principal.orchestratorId,
      },
      timers.now(),
    );
    notifyCloudState(`create:${agentId}`);
    audit(`ACCEPT cloud_agent_create agent=${agentId} by=${principal.orchestratorId}`);
    return { agentId };
  };

  const launch = async (
    req: http.IncomingMessage,
    principal: OrchestratorPrincipal,
    agentId: string,
  ) => {
    const request = parseLaunchRequest(await readJsonBody(req));
    const created = registry.createLaunch(agentId, request, timers.now());
    notifyCloudState(`launch:${agentId}`);
    audit(
      `ACCEPT launch agent=${agentId} previous=${request.previousInstance} data=${request.dataOrigin} by=${principal.orchestratorId}`,
    );
    return created;
  };

  /** 编排方手里的 `since` 仍是最新状态时，订阅 `cloudStatePubSub` 立即唤醒，并保留跨 Pod 兜底间隔。 */
  const cloudAgentStates = async (
    req: http.IncomingMessage,
    res: http.ServerResponse,
    { orchestratorId }: OrchestratorPrincipal,
  ): Promise<CloudAgentStates> => {
    const since = new URL(req.url ?? "/", "http://gateway").searchParams.get("since");
    const abandoned = new AbortController();
    res.once("close", () => abandoned.abort());
    const signal = AbortSignal.any([abandoned.signal, deps.stopping]);
    const giveUpAtMs = timers.monotonic() + CLOUD_STATE_MAX_WAIT_MS;

    const waitOneCycle = async (waitMs: number): Promise<void> => {
      if (!deps.cloudStatePubSub) {
        await timers.sleep(waitMs, signal).catch(() => {});
        return;
      }
      const pubsub = deps.cloudStatePubSub;
      const waitEffect = Effect.scoped(
        Effect.gen(function* () {
          const sub = yield* PubSub.subscribe(pubsub);
          // 订阅建立后再二次核对版本，避免“先查版本后订阅”之间的竞态漏唤醒。
          if (cloudAgents.list(orchestratorId, timers.now()).version !== since || signal.aborted) {
            return;
          }
          const abortEffect = Effect.callback<void>((resume) => {
            if (signal.aborted) {
              resume(Effect.void);
              return;
            }
            const onAbort = () => resume(Effect.void);
            signal.addEventListener("abort", onAbort, { once: true });
            return Effect.sync(() => signal.removeEventListener("abort", onAbort));
          });
          yield* Effect.raceFirst(
            Effect.asVoid(PubSub.take(sub)),
            Effect.raceFirst(
              abortEffect,
              Effect.promise(() => timers.sleep(waitMs, signal).catch(() => {})),
            ),
          );
        }),
      );
      await Effect.runPromise(waitEffect);
    };

    for (;;) {
      const states = cloudAgents.list(orchestratorId, timers.now());
      if (states.version !== since || signal.aborted || timers.monotonic() >= giveUpAtMs) return states;
      const remainingMs = Math.max(1, Math.min(CLOUD_STATE_POLL_MS, giveUpAtMs - timers.monotonic()));
      await waitOneCycle(remainingMs);
    }
  };

  const redeem = async (req: http.IncomingMessage) => {
    const signed = await verifySelfSignedJws(await readSignedBody(req), {
      type: AGENT_JWS_TYPE.launchRedeem,
      audience: deps.audience(),
    });
    const { launchGrant } = signed.payload;
    if (typeof launchGrant !== "string") throw invalidProof();
    const redeemed = registry.redeemLaunch({
      launchGrant,
      credentialId: signed.credentialId,
      publicKeyJwk: signed.publicKeyJwk,
      nowMs: timers.now(),
    });
    audit(`ACCEPT launch_redeem agent=${redeemed.agentId} credential=${redeemed.credentialId}`);
    return redeemed;
  };

  /** `/v1/agents/{agentId}/machine`：这台 Agent 在哪台机器上执行命令。 */
  const machineOf = async (
    req: http.IncomingMessage,
    { accountId }: ClientPrincipal,
    agentId: string,
  ) => {
    if (req.method === "GET") {
      registry.requireUsable(accountId, agentId);
      const binding = machineBindings.forAgent(agentId);
      return { binding: binding && toView(binding) };
    }
    if (req.method === "DELETE") {
      machineBindings.unbind(accountId, agentId);
      audit(`ACCEPT machine_unbind agent=${agentId} account=${accountId}`);
      return { binding: null };
    }
    const request = parseBindRequest(await readJsonBody(req));
    const binding = machineBindings.bind(accountId, agentId, request, timers.now());
    audit(`ACCEPT machine_bind agent=${agentId} machine=${binding.machineId} account=${accountId}`);
    return { binding: toView(binding) };
  };

  return (req, res, path) => {
    const parts = path.split("/").slice(1).map(safeDecode);
    if (parts[0] !== "v1") return false;
    const route = `${req.method} ${parts[1]}`;

    if (route === "POST agent-enrollments" && parts.length === 2) {
      run(res, "enrollment_create", () => create(req));
      return true;
    }
    if (parts[1] === "agent-enrollments" && parts[2] === "by-code" && parts[3]) {
      const userCode = parts[3];
      if (req.method === "GET" && parts.length === 4) {
        deps.withPrincipal(req, res, "agent.manage", (principal) =>
          run(res, "enrollment_review", () => enrollments.review(principal, userCode)),
        );
        return true;
      }
      if (req.method === "POST" && parts[4] === "approve" && parts.length === 5) {
        deps.withPrincipal(req, res, "agent.manage", (principal) =>
          run(res, "enrollment_approve", () => {
            enrollments.approve(principal, userCode);
            audit(`ACCEPT enrollment_approve account=${principal.accountId}`);
          }),
        );
        return true;
      }
      return false;
    }
    if (parts[1] === "agent-enrollments" && parts[2]) {
      const enrollmentId = parts[2];
      if (req.method === "GET" && parts.length === 3) {
        run(res, "enrollment_status", () => enrollments.status(enrollmentId));
        return true;
      }
      if (req.method === "POST" && parts[3] === "confirm" && parts.length === 4) {
        run(res, "enrollment_confirm", () => confirm(req, enrollmentId));
        return true;
      }
    }
    if (route === "POST agent-launches" && parts[2] === "redeem" && parts.length === 3) {
      run(res, "launch_redeem", () => redeem(req));
      return true;
    }
    if (route === "POST agents" && parts.length === 2 && deps.withOrchestrator) {
      deps.withOrchestrator(req, res, (principal) =>
        run(res, "cloud_agent_create", () => createCloudAgent(req, principal)),
      );
      return true;
    }
    if (
      route === "POST agents" &&
      parts[2] &&
      parts[3] === "launches" &&
      parts.length === 4 &&
      deps.withOrchestrator
    ) {
      const agentId = parts[2];
      deps.withOrchestrator(req, res, (principal) =>
        run(res, "launch", () => launch(req, principal, agentId)),
      );
      return true;
    }
    if (
      route === "GET cloud-agents" &&
      parts[2] === "state" &&
      parts.length === 3 &&
      deps.withOrchestrator
    ) {
      deps.withOrchestrator(req, res, (principal) =>
        run(res, "cloud_agent_state", () => cloudAgentStates(req, res, principal)),
      );
      return true;
    }
    if (route === "GET machines" && parts.length === 2) {
      deps.withPrincipal(req, res, "agent.manage", ({ accountId }) =>
        run(res, "machine_list", () => ({ machines: machineBindings.listMachines(accountId) })),
      );
      return true;
    }
    if (
      /^(GET|PUT|DELETE) agents$/.test(route) &&
      parts[2] &&
      parts[3] === "machine" &&
      parts.length === 4
    ) {
      const agentId = parts[2];
      deps.withPrincipal(req, res, "agent.manage", (principal) =>
        run(res, "machine_binding", () => machineOf(req, principal, agentId)),
      );
      return true;
    }
    if (route === "DELETE agents" && parts[2] && parts.length === 3) {
      const agentId = parts[2];
      deps.withPrincipal(req, res, "agent.manage", (principal) =>
        run(res, "unbind", () => {
          deps.unbindAgent(principal.accountId, agentId);
          notifyCloudState(`unbind:${agentId}`);
          audit(`ACCEPT unbind agent=${agentId} account=${principal.accountId}`);
        }),
      );
      return true;
    }
    return false;
  };
}

function safeDecode(part: string): string {
  try {
    return decodeURIComponent(part);
  } catch {
    return "";
  }
}
