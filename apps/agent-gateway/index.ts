/**
 * `apps/agent-gateway` — Real HTTP + Dual-Channel WebSocket Cloud Gateway Server powered by `Effect v4`.
 *
 * Wraps the `v5.3` `StatelessAgentGateway` SQLite control plane (`mailbox_commands`, `agent_registry`,
 * 10s one-time `wsTicket` `GETDEL`) with:
 * - `POST /v1/ws-tickets` (Bearer access token) -> issues short-lived single-use `wsTicket`
 * - `WS /northbound?ticket=...` -> Client multiplexed RPCs + real-time `NOTIFY_DATA` / `MAILBOX_UPDATED`
 * - `/v1/agent-enrollments*`, `DELETE /v1/agents/{agentId}` -> 宿主机配对与解绑（规范 §6.6）
 * - `WS /southbound/control` -> Agent Control WSS (per-conversation Mailbox ordering, online approvals,
 *   disconnect -> `dispatched_unconfirmed` reconciliation)
 * - `WS /southbound/data` -> Physically isolated Agent Data WSS (`OUTPUT_STREAM_FRAME` bypass streaming,
 *   zero head-of-line blocking against Control WSS!)
 */
import { randomUUID } from "node:crypto";
import * as http from "node:http";
import { DatabaseSync } from "node:sqlite";
import { URL } from "node:url";
import { WebSocketServer, type WebSocket } from "ws";

import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Scope from "effect/Scope";

import {
  AGENT_JWS_TYPE,
  AUTHORITY_LEASE_MS,
  CREDENTIAL_PROPAGATION_MS,
  PROTOCOL_LIMITS,
  ProtocolInvariantError,
  WS_CLOSE_AUTH_EXPIRED,
  assertRoutingIdentifierBounds,
  assertScope,
  assertSupportedProtocol,
  gatewayAudience,
  requiredScopeForRpc,
  type AuthRefreshResult,
  type ClientPrincipal,
  type ClientScope,
  type CommandReceiptStatus,
  type IssueWsTicketRequest,
  type IssueWsTicketResponse,
  type MailboxConsumeOutcome,
  type NorthboundDownlinkFrame,
  type NorthboundRpcRequest,
  type SouthboundControlGatewayToHostFrame,
  type SouthboundControlHostToGatewayFrame,
  type SouthboundDataFrame,
  type WireErrorPayload,
} from "@starlink/gateway-contracts";
import {
  BidirectionalHeartbeatMonitor,
  ByomSecurityGate,
  FourTierStreamMux,
  MultiClusterDirectory,
  OnDemandForwardPool,
  PodDrainStateMachine,
  PodMemoryBudget,
  TunnelBackoffController,
} from "@starlink/tunnel-forward";
import { EnrollmentService } from "./agentEnrollment.ts";
import { makeAgentHttpApi } from "./agentHttpApi.ts";
import type { CredentialEnded } from "./agentRegistry.ts";
import { invalidProof, verifySelfSignedJws } from "./agentSignatures.ts";
import { authHttpStatus, authenticateBearer, type ClientAuthenticator } from "./clientAuth.ts";
import {
  StatelessAgentGateway,
  type AgentConnectionHandle,
  type ConnectedDeviceSession,
} from "./kernel.ts";
import type { OrchestratorAuthenticator } from "./orchestratorAuth.ts";
import { makeMailboxDispatcher } from "./mailboxDispatcher.ts";
import { SourceRateLimiter } from "./sourceRateLimiter.ts";
import { closeSouthSocket, startSouthHandshake, type SouthIdentity } from "./southHandshake.ts";

/** `setTimeout` 的上限，超过会立即触发。 */
const MAX_TIMER_MS = 2 ** 31 - 1;

/** 凭证失效事件可能丢失（例如发生在别的 Pod）；定期复核保证在 `CREDENTIAL_PROPAGATION_MS` 内断开。 */
const CREDENTIAL_RECHECK_MS = 20_000;
/** 判断持有同一凭证的旧进程是否仍在运行时，等待其应答的时间。 */
const TAKEOVER_PROBE_MS = 2_000;
const MAX_SOUTH_UPGRADES_PER_SOURCE_PER_MINUTE = 600;

interface RemoteAgentControlSession {
  readonly agentId: string;
  readonly accountId: string;
  /** 连接内轮换密钥时更新。 */
  credentialId: string;
  /** 最近一次开始核对且通过的单调时刻；只为刚核对过的连接续租。 */
  credentialCheckedAtMs: number;
  lastPongNonce: string | undefined;
  /** 本连接握手时下发的 `nonce`，轮换新密钥时复用。 */
  readonly handshakeNonce: string;
  readonly livenessProbes: Map<string, () => void>;
  readonly connId: string;
  readonly workerBootId: string;
  readonly workerConnSeq: number;
  readonly ws: WebSocket;
  readonly handle: AgentConnectionHandle;
  readonly heartbeat: BidirectionalHeartbeatMonitor;
  heartbeatTimer: ReturnType<typeof setInterval> | null;
  readonly pendingRpcs: Map<
    string,
    Deferred.Deferred<{ readonly hostEventLogId: string; readonly result: unknown }, ProtocolInvariantError>
  >;
}

interface ActiveForwardTunnelHandle {
  readonly agentId: string;
  readonly accountId: string;
  readonly connId: string;
  readonly workerBootId: string;
  readonly workerConnSeq: number;
  readonly ws: WebSocket;
  readonly mux: FourTierStreamMux;
}

interface PendingGatewayHttpEndpointStream {
  readonly streamId: number;
  readonly requestId: string;
  readonly agentId: string;
  openConfirmed: boolean;
  httpStatus: number;
  contentType: string;
  headers: Readonly<Record<string, string>>;
  readonly responseChunks: Buffer[];
  readonly doneDeferred: Deferred.Deferred<
    {
      readonly status: number;
      readonly contentType: string;
      readonly headers: Readonly<Record<string, string>>;
      readonly body: Buffer;
    },
    ProtocolInvariantError
  >;
}

type SouthHello = Extract<SouthboundControlHostToGatewayFrame, { type: "SOUTH_HELLO" }>;
type DataHello = Extract<SouthboundDataFrame, { type: "DATA_HELLO" }>;

function toWireError(err: unknown): WireErrorPayload {
  if (err instanceof ProtocolInvariantError) {
    return { code: err.code, message: err.message, retryable: err.retryable };
  }
  return {
    code: "INTERNAL_GATEWAY_ERROR",
    message: err instanceof Error ? err.message : String(err),
    retryable: true,
  };
}

export interface LiveGatewayServerHandle {
  readonly port: number;
  readonly httpBaseUrl: string;
  readonly wsBaseUrl: string;
  readonly clusterId: string;
  readonly gatewayId: string;
  readonly bootId: string;
  readonly kernel: StatelessAgentGateway;
  readonly directory: MultiClusterDirectory;
  readonly securityGate: ByomSecurityGate;
  readonly podDrain: PodDrainStateMachine;
  readonly initiatePodDrain: (nowMs?: number) => ReturnType<PodDrainStateMachine["initiateDrain"]>;
  readonly revokeAgent: (
    accountId: string,
    agentId: string,
  ) => ReturnType<StatelessAgentGateway["revokeAgentCredential"]>;
  readonly terminateNorthboundSocketsForAccountForTest: (accountId: string) => number;
  readonly blackholeNorthboundSocketsForAccountForTest: (accountId: string) => number;
  readonly setSouthControlBlackholeForAgentForTest: (agentId: string, blackholed: boolean) => void;
  readonly sendRawCorruptFrameToAccountForTest: (accountId: string, rawText: string) => number;
  readonly debugSouthControlClients: () => ReadonlySet<WebSocket>;
  readonly debugSouthDataClients: () => ReadonlySet<WebSocket>;
  readonly close: () => Promise<void>;
}

export async function startLiveGatewayServer(opts: {
  readonly clientAuthenticator: ClientAuthenticator;
  readonly dbPath?: string;
  readonly port?: number;
  readonly onlineLeaseMs?: number;
  readonly clusterId?: string;
  readonly gatewayId?: string;
  readonly bootId?: string;
  /** 宿主机配置的网关地址，即签名的受众。缺省为本机监听地址，只适合本机调试。 */
  readonly publicUrl?: string;
  /** 仅当前面有可信代理时开启：以它追加的最后一项 `X-Forwarded-For` 作为来源地址。 */
  readonly trustForwardedFor?: boolean;
  readonly cellRoutingChar?: string;
  readonly credentialRecheckMs?: number;
  /** 云端编排方的身份验证；未配置时不提供启动接口。 */
  readonly orchestratorAuthenticator?: OrchestratorAuthenticator;
  /** 仅供测试缩短等待；`leaseMs` 须与宿主机的租约时长一致。 */
  readonly leaseTimings?: { readonly propagationMs: number; readonly leaseMs: number };
  readonly southHeartbeatIntervalMs?: number;
  readonly forwardIdleCloseMs?: number;
  readonly endpointDialBudgetMs?: number;
}): Promise<LiveGatewayServerHandle> {
  const onlineLeaseMs = opts.onlineLeaseMs ?? 30_000;
  const clusterId = opts.clusterId ?? "cell-local-1";
  const gatewayId = opts.gatewayId ?? "gw-1";
  const gatewayBootId = opts.bootId ?? `gboot_${randomUUID()}`;
  const southHeartbeatIntervalMs = opts.southHeartbeatIntervalMs ?? 20_000;
  const forwardIdleCloseMs = opts.forwardIdleCloseMs ?? 60_000;
  const endpointDialBudgetMs = opts.endpointDialBudgetMs ?? 5_000;

  const db = new DatabaseSync(opts.dbPath ?? ":memory:");
  if (opts.dbPath && opts.dbPath !== ":memory:") {
    db.exec("PRAGMA journal_mode = WAL;");
  }
  const { propagationMs, leaseMs } = opts.leaseTimings ?? {
    propagationMs: CREDENTIAL_PROPAGATION_MS,
    leaseMs: AUTHORITY_LEASE_MS,
  };
  const kernel = new StatelessAgentGateway(db, { previousLeaseMs: propagationMs + leaseMs });
  const directory = new MultiClusterDirectory();
  const securityGate = new ByomSecurityGate();
  const podDrain = new PodDrainStateMachine();
  const podMemoryBudget = new PodMemoryBudget();

  directory.renewGatewayProcessLease({
    clusterId,
    gatewayId,
    bootId: gatewayBootId,
    internalEndpoint: "127.0.0.1",
    draining: false,
    nowMs: Date.now(),
    ttlMs: 3_600_000,
  });

  const runtime = ManagedRuntime.make(Layer.empty);

  const controlSessions = new Map<string, RemoteAgentControlSession>();
  const dataSocketsByAgent = new Map<string, Map<WebSocket, { credentialId: string }>>();
  const activeForwardHandleByAgent = new Map<string, ActiveForwardTunnelHandle>();
  const pendingForwardDialByAgent = new Map<
    string,
    Deferred.Deferred<ActiveForwardTunnelHandle, ProtocolInvariantError>
  >();
  const forwardPoolsByAgent = new Map<string, OnDemandForwardPool<ActiveForwardTunnelHandle>>();
  const pendingEndpointStreams = new Map<number, PendingGatewayHttpEndpointStream>();
  const northboundSocketsByAccount = new Map<string, Set<WebSocket>>();
  const blackholedNorthboundSockets = new WeakSet<WebSocket>();
  const blackholedSouthControlAgents = new Set<string>();
  let nextSouthRpcSeq = 1;
  let nextSouthConnSeq = 1;
  let nextForwardStreamId = 1;

  const getOrCreateForwardPool = (
    agentId: string,
  ): OnDemandForwardPool<ActiveForwardTunnelHandle> => {
    let pool = forwardPoolsByAgent.get(agentId);
    if (!pool) {
      const backoff = new TunnelBackoffController({
        baseMs: 150,
        capMs: 3_000,
        minDialBudgetMs: 100,
      });
      pool = new OnDemandForwardPool<ActiveForwardTunnelHandle>({
        backoff,
        idleBaseMs: forwardIdleCloseMs,
        dial: (attemptEpoch) =>
          Effect.acquireRelease(
            Effect.gen(function* () {
              const existing = activeForwardHandleByAgent.get(agentId);
              if (existing && existing.ws.readyState === existing.ws.OPEN) {
                return existing;
              }
              const ctrl = controlSessions.get(agentId);
              if (!ctrl || !ctrl.handle.active || ctrl.ws.readyState !== ctrl.ws.OPEN) {
                return yield* Effect.fail(
                  new ProtocolInvariantError("AGENT_OFFLINE", `Agent ${agentId} is offline`, true),
                );
              }
              const waitDef = yield* Deferred.make<
                ActiveForwardTunnelHandle,
                ProtocolInvariantError
              >();
              pendingForwardDialByAgent.set(agentId, waitDef);
              const reqId = `fwd_dial_${agentId}_${attemptEpoch}`;
              if (ctrl.ws.readyState === ctrl.ws.OPEN) {
                ctrl.ws.send(
                  JSON.stringify({
                    type: "ENSURE_FORWARD_TUNNEL",
                    pool: "forward",
                    requestId: reqId,
                    targetClusterId: clusterId,
                    deadlineMs: Date.now() + endpointDialBudgetMs,
                  } satisfies SouthboundControlGatewayToHostFrame),
                );
              }
              return yield* Deferred.await(waitDef).pipe(
                Effect.ensuring(
                  Effect.sync(() => {
                    if (pendingForwardDialByAgent.get(agentId) === waitDef) {
                      pendingForwardDialByAgent.delete(agentId);
                    }
                  }),
                ),
              );
            }),
            (handle) =>
              Effect.sync(() => {
                if (activeForwardHandleByAgent.get(agentId) === handle) {
                  activeForwardHandleByAgent.delete(agentId);
                }
                try {
                  handle.ws.close(1000, "FORWARD_POOL_IDLE_CLOSE");
                } catch {
                  // ignore
                }
              }),
            { interruptible: true },
          ),
      });
      forwardPoolsByAgent.set(agentId, pool);
    }
    return pool;
  };

  const failPendingRpcs = (
    session: RemoteAgentControlSession,
    err: ProtocolInvariantError,
  ): void => {
    for (const d of session.pendingRpcs.values()) {
      Effect.runSync(Deferred.fail(d, err));
    }
    session.pendingRpcs.clear();
  };

  const retireControlSession = (
    session: RemoteAgentControlSession,
    err: ProtocolInvariantError,
  ): void => {
    if (session.heartbeatTimer) {
      clearInterval(session.heartbeatTimer);
      session.heartbeatTimer = null;
    }
    session.handle.active = false;
    failPendingRpcs(session, err);
  };

  /** 停用一条 Control 连接并断开它；在途指令按结果未知处理。 */
  const dropControlSession = (session: RemoteAgentControlSession, err: ProtocolInvariantError): void => {
    controlSessions.delete(session.agentId);
    retireControlSession(session, err);
    kernel.disconnectAgent(session.agentId, session.handle.connectionGeneration);
    closeSouthSocket(session.ws, err);
  };

  /** 凭证失效后立即断开仍在使用它的两种连接，并中止在途的 Endpoint 流（B10）。 */
  const disconnectCredential = ({ agentId, credentialId, reason }: CredentialEnded): void => {
    const err = new ProtocolInvariantError(reason, "Agent credential is no longer valid", false);
    const ctrl = controlSessions.get(agentId);
    if (ctrl?.credentialId === credentialId) dropControlSession(ctrl, err);
    const sockets = dataSocketsByAgent.get(agentId);
    for (const [ws, binding] of sockets ?? []) {
      if (binding.credentialId !== credentialId) continue;
      sockets!.delete(ws);
      if (activeForwardHandleByAgent.get(agentId)?.ws === ws) {
        activeForwardHandleByAgent.delete(agentId);
        for (const [sid, st] of [...pendingEndpointStreams.entries()]) {
          if (st.agentId === agentId) {
            pendingEndpointStreams.delete(sid);
            Effect.runSync(Deferred.fail(st.doneDeferred, err));
          }
        }
      }
      closeSouthSocket(ws, err);
    }
    securityGate.recordAudit(`DISCONNECT agent=${agentId} credential=${credentialId} reason=${reason}`);
  };
  kernel.registry.setOnCredentialEnded((ended) => {
    if (ended.rotatedTo === undefined) {
      disconnectCredential(ended);
      return;
    }
    const bindings = [
      controlSessions.get(ended.agentId),
      ...(dataSocketsByAgent.get(ended.agentId)?.values() ?? []),
    ];
    for (const binding of bindings) {
      if (binding?.credentialId === ended.credentialId) binding.credentialId = ended.rotatedTo;
    }
  });

  const initiatePodDrain: LiveGatewayServerHandle["initiatePodDrain"] = (nowMs = Date.now()) => {
    const res = podDrain.initiateDrain(nowMs);
    if (res.newlyEntered) {
      directory.markGatewayDraining({
        clusterId,
        gatewayId,
        bootId: gatewayBootId,
      });
      for (const df of res.drainFrames) {
        const ctrl = controlSessions.get(df.agentId);
        if (ctrl && ctrl.connId === df.connId) {
          sendJson(ctrl.ws, {
            type: "SOUTH_DRAIN",
            earliestRedialAtMs: df.earliestRedialAtMs,
            spreadMs: df.spreadMs,
            hardCloseAtMs: df.hardCloseAtMs,
            reason: "pod_draining",
          } satisfies SouthboundControlGatewayToHostFrame);
        }
        const fwd = activeForwardHandleByAgent.get(df.agentId);
        if (fwd && fwd.connId === df.connId) {
          sendJson(fwd.ws, {
            type: "FWD_DRAIN",
            earliestRedialAtMs: df.earliestRedialAtMs,
            spreadMs: df.spreadMs,
            hardCloseAtMs: df.hardCloseAtMs,
          } satisfies SouthboundDataFrame);
        }
      }
    }
    return res;
  };

  /** 更新的网关已迁移控制库，本副本再也写不进去：让出全部连接，由对端重连到新副本。 */
  const standDown = (): void => {
    initiatePodDrain();
    const err = new ProtocolInvariantError(
      "GATEWAY_SUPERSEDED",
      "A newer gateway version has taken over; reconnect",
      true,
    );
    for (const session of [...controlSessions.values()]) dropControlSession(session, err);
    for (const ws of wssNorthbound.clients) ws.close(1012, err.code);
  };

  /** 周期复核本副本持有的连接：凭证可能已在别的副本上失效，Agent 也可能已连到别的副本。 */
  const recheckConnections = (): void => {
    if (podDrain.isDraining && controlSessions.size === 0) return;
    try {
      if (!kernel.isSchemaCurrent()) return standDown();
    } catch {
      return; // 控制面暂不可用时保留连接，下次再查。
    }
    const inUse = new Map<string, string>();
    for (const s of controlSessions.values()) inUse.set(s.credentialId, s.agentId);
    for (const [agentId, sockets] of dataSocketsByAgent) {
      for (const { credentialId } of sockets.values()) inUse.set(credentialId, agentId);
    }
    for (const [credentialId, agentId] of inUse) {
      try {
        const checkedAtMs = performance.now();
        kernel.registry.requireActiveCredential(credentialId);
        const ctrl = controlSessions.get(agentId);
        if (ctrl?.credentialId !== credentialId) continue;
        if (kernel.registry.isCurrentConnection(ctrl.handle)) {
          ctrl.credentialCheckedAtMs = checkedAtMs;
          continue;
        }
        dropControlSession(
          ctrl,
          new ProtocolInvariantError(
            "STALE_CONNECTION_GENERATION",
            "This agent is now connected elsewhere",
            true,
          ),
        );
      } catch (err) {
        // 控制面暂不可用时保留连接，下次再查。
        if (!(err instanceof ProtocolInvariantError)) return;
        disconnectCredential({
          agentId,
          credentialId,
          reason: err.code as CredentialEnded["reason"],
        });
      }
    }
  };
  const recheckTimer = setInterval(recheckConnections, opts.credentialRecheckMs ?? CREDENTIAL_RECHECK_MS);
  recheckTimer.unref?.();

  const southUpgrades = new SourceRateLimiter({
    limit: MAX_SOUTH_UPGRADES_PER_SOURCE_PER_MINUTE,
    windowMs: 60_000,
  });
  const sourceAddress = (req: http.IncomingMessage): string => {
    const forwarded = opts.trustForwardedFor
      ? String(req.headers["x-forwarded-for"] ?? "").split(",").at(-1)?.trim()
      : undefined;
    return forwarded || (req.socket.remoteAddress ?? "unknown");
  };

  const sendJson = (ws: WebSocket, frame: unknown): void => {
    if (ws.readyState === ws.OPEN) {
      ws.send(JSON.stringify(frame));
    }
  };

  const callRemoteHostRpc = <T>(
    agentId: string,
    expectedAccountId: string | null,
    method: Extract<SouthboundControlGatewayToHostFrame, { type: "SOUTH_RPC_REQ" }>["method"],
    params: Record<string, unknown>,
  ): Effect.Effect<{ readonly hostEventLogId: string; readonly result: T }, ProtocolInvariantError> =>
    Effect.gen(function* () {
      const session = controlSessions.get(agentId);
      if (!session || !session.handle.active || session.ws.readyState !== session.ws.OPEN) {
        return yield* Effect.fail(
          new ProtocolInvariantError("AGENT_OFFLINE", `Agent ${agentId} is offline`, true),
        );
      }
      if (expectedAccountId !== null && session.accountId !== expectedAccountId) {
        return yield* Effect.fail(
          new ProtocolInvariantError("AUTH_FORBIDDEN", "Cross-account access denied", false),
        );
      }
      const rpcId = `srpc_${nextSouthRpcSeq++}`;
      const replyDeferred = yield* Deferred.make<
        { readonly hostEventLogId: string; readonly result: unknown },
        ProtocolInvariantError
      >();
      session.pendingRpcs.set(rpcId, replyDeferred);
      const reqFrame: SouthboundControlGatewayToHostFrame = {
        type: "SOUTH_RPC_REQ",
        rpcId,
        method,
        params,
      };
      sendJson(session.ws, reqFrame);
      const res = yield* Deferred.await(replyDeferred).pipe(
        Effect.ensuring(
          Effect.sync(() => {
            session.pendingRpcs.delete(rpcId);
          }),
        ),
      );
      return { hostEventLogId: res.hostEventLogId, result: res.result as T };
    });

  const dispatcherScope = await runtime.runPromise(Scope.make());
  const dispatcher = await runtime.runPromise(
    makeMailboxDispatcher({
      ledger: kernel,
      leaseMs: onlineLeaseMs,
      hosts: {
        activeConnection: (agentId) => {
          const session = controlSessions.get(agentId);
          return session && session.handle.active && session.ws.readyState === session.ws.OPEN
            ? session.handle
            : null;
        },
        consume: (connection, request) =>
          callRemoteHostRpc<MailboxConsumeOutcome>(
            connection.agentId,
            connection.accountId,
            "host.consumeMailboxCommand",
            { ...request },
          ).pipe(Effect.map(({ result }) => result)),
        reconcile: (connection, request) =>
          callRemoteHostRpc<{ readonly status: CommandReceiptStatus }>(
            connection.agentId,
            connection.accountId,
            "host.reconcileOrCloseEligibility",
            { ...request },
          ).pipe(Effect.map(({ result }) => result.status)),
      },
    }).pipe(Scope.provide(dispatcherScope)),
  );

  // HTTP Server + WebSocket Upgrade Router (`B24` `maxPayload` DoS bounds enforced at WS framing layer):
  const wssNorthbound = new WebSocketServer({
    noServer: true,
    maxPayload: 128 * 1024,
  });
  const wssSouthControl = new WebSocketServer({
    noServer: true,
    maxPayload: 128 * 1024,
  });
  const wssSouthData = new WebSocketServer({
    noServer: true,
    maxPayload: 256 * 1024,
  });

  /** 所有 HTTP 入口共用：先验证身份和权限，通过后才处理请求。 */
  const withPrincipal = (
    req: http.IncomingMessage,
    res: http.ServerResponse,
    required: ClientScope | null,
    handle: (principal: ClientPrincipal) => void,
  ): void =>
    whenAuthenticated(
      res,
      authenticateBearer(opts.clientAuthenticator, req.headers.authorization).pipe(
        Effect.tap((principal) =>
          Effect.try({
            try: () => assertScope(principal, required, Date.now()),
            catch: (err) => err as ProtocolInvariantError,
          }),
        ),
      ),
      handle,
    );

  const whenAuthenticated = <Principal>(
    res: http.ServerResponse,
    authentication: Effect.Effect<Principal, ProtocolInvariantError>,
    handle: (principal: Principal) => void,
  ): void => {
    void runtime
      .runPromise(Effect.exit(authentication))
      .then((exit) => {
        if (exit._tag === "Success") {
          handle(exit.value);
          return;
        }
        const err = Cause.squash(exit.cause);
        const status = (err instanceof ProtocolInvariantError && authHttpStatus(err)) || 500;
        res.writeHead(status, {
          "Content-Type": "application/json",
          // 未读完的请求体不再接收。
          Connection: "close",
          ...(status === 401 ? { "WWW-Authenticate": "Bearer" } : {}),
          ...(status === 503 ? { "Retry-After": "3" } : {}),
        });
        res.end(JSON.stringify(toWireError(err)));
      })
      .catch(() => res.destroy());
  };

  const proxyEndpointRequest = (
    req: http.IncomingMessage,
    res: http.ServerResponse,
    reqUrl: URL,
    callerAccountId: string,
  ): void => {
    const clientRequestedTargetAddress =
      typeof req.headers["x-starlink-target-pod-ip"] === "string"
        ? req.headers["x-starlink-target-pod-ip"]
        : undefined;
    const requestId =
      typeof req.headers["x-request-id"] === "string"
        ? req.headers["x-request-id"]
        : `epreq_${randomUUID()}`;

    const precheck = kernel.authorizeLiveEndpointPrecheck({
      path: reqUrl.pathname,
      callerAccountId,
    });
    if (!precheck.ok) {
      // Also record BYOM security audit if caller attempted arbitrary target IP or cross-tenant access:
      try {
        securityGate.authorizeStreamOpen({
          callerAccountId,
          tunnelOwnerAccountId: callerAccountId,
          agentId: reqUrl.pathname.split("/")[2] ?? "unknown",
          requestId,
          clientRequestedTargetAddress,
        });
      } catch (secErr) {
        if (
          secErr instanceof ProtocolInvariantError &&
          secErr.code === "ARBITRARY_TARGET_FORBIDDEN"
        ) {
          res.writeHead(403, { "Content-Type": "text/plain; charset=utf-8" });
          res.end("ARBITRARY_TARGET_FORBIDDEN");
          return;
        }
      }
      res.writeHead(precheck.status, { "Content-Type": "text/plain; charset=utf-8" });
      res.end(precheck.body);
      return;
    }

    try {
      securityGate.authorizeStreamOpen({
        callerAccountId,
        tunnelOwnerAccountId: precheck.ownerAccountId,
        agentId: precheck.agentId,
        requestId,
        clientRequestedTargetAddress,
      });
    } catch (secErr) {
      res.writeHead(403, { "Content-Type": "text/plain; charset=utf-8" });
      res.end(secErr instanceof ProtocolInvariantError ? secErr.code : "FORBIDDEN");
      return;
    }

    if (podDrain.isDraining) {
      res.writeHead(503, { "Content-Type": "application/json", "Retry-After": "3" });
      res.end(
        JSON.stringify({
          code: "GATEWAY_DRAINING",
          message: "Gateway Pod is draining; retry against healthy Pod",
          retryable: true,
        }),
      );
      return;
    }

    const bodyChunks: Buffer[] = [];
    let totalReqBytes = 0;
    let abortedReq = false;
    const maxReqBytes = 2 * 1024 * 1024;
    req.on("data", (chunk: Buffer) => {
      if (abortedReq) return;
      const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(String(chunk), "utf8");
      totalReqBytes += buf.byteLength;
      if (totalReqBytes > maxReqBytes) {
        abortedReq = true;
        res.writeHead(413, { "Content-Type": "application/json", Connection: "close" });
        res.end(
          JSON.stringify({
            code: "ENDPOINT_BODY_TOO_LARGE",
            message: "Endpoint request body exceeds 2MiB tunnel quota",
            retryable: false,
          }),
        );
        req.destroy();
        return;
      }
      bodyChunks.push(buf);
    });

    req.on("end", () => {
      if (abortedReq) return;
      const reqBody = Buffer.concat(bodyChunks);
      const pool = getOrCreateForwardPool(precheck.agentId);

      const proxyEffect = Effect.gen(function* () {
        const handle = yield* pool.acquireStream({ budgetMs: endpointDialBudgetMs });
        if (handle.ws.readyState !== handle.ws.OPEN) {
          yield* pool.invalidateBrokenTunnel(handle, Date.now());
          return yield* Effect.fail(
            new ProtocolInvariantError(
              "STREAM_INTERRUPTED",
              "Forward tunnel closed before OPEN",
              true,
            ),
          );
        }

        const streamId = nextForwardStreamId++;
        const muxOpen = handle.mux.openStreamSync({
          streamId,
          requestId,
          mode: "endpoint_http",
          nowMs: Date.now(),
        });
        if (!muxOpen.ok) {
          return yield* Effect.fail(
            new ProtocolInvariantError(muxOpen.code, "Forward tunnel stream quota exceeded", true),
          );
        }

        const doneDeferred = yield* Deferred.make<
          {
            readonly status: number;
            readonly contentType: string;
            readonly headers: Readonly<Record<string, string>>;
            readonly body: Buffer;
          },
          ProtocolInvariantError
        >();

        pendingEndpointStreams.set(streamId, {
          streamId,
          requestId,
          agentId: precheck.agentId,
          openConfirmed: false,
          httpStatus: 200,
          contentType: "application/octet-stream",
          headers: {},
          responseChunks: [],
          doneDeferred,
        });

        const safeHeaders: Record<string, string> = {};
        if (typeof req.headers["content-type"] === "string") {
          safeHeaders["content-type"] = req.headers["content-type"];
        }
        if (typeof req.headers["accept"] === "string") {
          safeHeaders["accept"] = req.headers["accept"];
        }

        const openFrame: SouthboundDataFrame = {
          type: "FWD_STREAM_OPEN",
          streamId,
          requestId,
          mode: "endpoint_http",
          expectedWorkerConnSeq: handle.workerConnSeq,
          remainingBudgetMs: endpointDialBudgetMs,
          httpMethod: req.method ?? "GET",
          subpath: precheck.normSubpath + reqUrl.search,
          headers: safeHeaders,
        };
        sendJson(handle.ws, openFrame);

        // Slice request body using synchronous zero-Fiber-allocation `FourTierStreamMux`:
        if (reqBody.byteLength > 0) {
          const pushed = handle.mux.pushChunkSync(streamId, reqBody, Date.now());
          if (!pushed.ok) {
            pendingEndpointStreams.delete(streamId);
            handle.mux.closeStreamNormallySync(streamId);
            return yield* Effect.fail(
              new ProtocolInvariantError(pushed.code, "Endpoint request backpressure", true),
            );
          }
          const slices = handle.mux.drainScheduledSlicesSync(Date.now(), 256);
          for (const sl of slices) {
            sendJson(handle.ws, {
              type: "FWD_STREAM_DATA",
              streamId: sl.streamId,
              chunkSeq: sl.chunkSeq,
              payloadBase64: Buffer.from(sl.payload).toString("base64"),
              byteLength: sl.payload.byteLength,
            } satisfies SouthboundDataFrame);
          }
        }
        sendJson(handle.ws, {
          type: "FWD_STREAM_EOF",
          streamId,
        } satisfies SouthboundDataFrame);

        const upstream = yield* Deferred.await(doneDeferred).pipe(
          Effect.timeoutOption(`${endpointDialBudgetMs} millis`),
          Effect.ensuring(
            Effect.sync(() => {
              pendingEndpointStreams.delete(streamId);
              handle.mux.closeStreamNormallySync(streamId);
            }),
          ),
        );

        if (upstream._tag === "None") {
          sendJson(handle.ws, {
            type: "FWD_STREAM_RST",
            streamId,
            code: "CANCELLED",
            message: "Endpoint upstream timeout",
          } satisfies SouthboundDataFrame);
          return yield* Effect.fail(
            new ProtocolInvariantError(
              "ENDPOINT_UPSTREAM_TIMEOUT",
              "Timed out waiting for Host endpoint response",
              true,
            ),
          );
        }
        return upstream.value;
      }).pipe(Effect.scoped);

      void runtime
        .runPromise(Effect.exit(proxyEffect))
        .then((exit) => {
          if (res.writableEnded) return;
          if (exit._tag === "Failure") {
            const err = Cause.squash(exit.cause);
            const wire = toWireError(err);
            const status =
              wire.code === "AGENT_OFFLINE"
                ? 503
                : wire.code === "CREDENTIAL_REVOKED" || wire.code === "AUTH_FORBIDDEN"
                  ? 403
                  : 502;
            res.writeHead(status, { "Content-Type": "application/json" });
            res.end(JSON.stringify(wire));
            return;
          }
          const up = exit.value;
          // Enforce strict main-origin HTML block & CSP (`handleEndpointHttpRequest` SSOT invariant!):
          if (/text\/html|application\/xhtml\+xml/i.test(up.contentType)) {
            res.writeHead(406, {
              "content-security-policy": "sandbox; default-src 'none'",
              "x-content-type-options": "nosniff",
              "content-type": "text/plain; charset=utf-8",
            });
            res.end("HTML_REQUIRES_PREVIEW_ORIGIN");
            return;
          }
          res.writeHead(up.status, {
            ...up.headers,
            "content-type": up.contentType,
            "content-security-policy": "sandbox; default-src 'none'",
            "x-content-type-options": "nosniff",
            "x-frame-options": "DENY",
          });
          res.end(up.body);
        })
        .catch(() => {});
    });
  };

  const issueTicketFor = (
    req: http.IncomingMessage,
    res: http.ServerResponse,
    principal: ClientPrincipal,
  ): void => {
    const chunks: Buffer[] = [];
    let byteLen = 0;
    let abortedTooLarge = false;
    req.on("data", (chunk: Buffer) => {
      if (abortedTooLarge) return;
      const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(String(chunk), "utf8");
      byteLen += buf.byteLength;
      if (byteLen > PROTOCOL_LIMITS.MAILBOX_MAX_COMMAND_BYTES) {
        abortedTooLarge = true;
        res.writeHead(413, { "Content-Type": "application/json", Connection: "close" });
        res.end(
          JSON.stringify({
            code: "REQUEST_BODY_TOO_LARGE",
            message: `wsTicket request exceeds ${PROTOCOL_LIMITS.MAILBOX_MAX_COMMAND_BYTES} bytes`,
            retryable: false,
          }),
        );
        req.destroy();
        return;
      }
      chunks.push(buf);
    });
    req.on("end", () => {
      if (abortedTooLarge) return;
      try {
        const parsed = JSON.parse(Buffer.concat(chunks).toString("utf8")) as Partial<IssueWsTicketRequest>;
        if (
          !parsed ||
          typeof parsed !== "object" ||
          typeof parsed.deviceId !== "string"
        ) {
          throw new ProtocolInvariantError(
            "INVALID_WS_TICKET_REQUEST",
            "deviceId must be a non-empty string",
            false,
          );
        }
        assertRoutingIdentifierBounds("deviceId", parsed.deviceId);
        if (
          parsed.platform !== undefined &&
          !["ios", "android", "web", "desktop"].includes(parsed.platform)
        ) {
          throw new ProtocolInvariantError(
            "INVALID_WS_TICKET_PLATFORM",
            "Unsupported client platform",
            false,
          );
        }
        assertSupportedProtocol(parsed.protocolVersion);
        const nowMs = Date.now();
        const issued: IssueWsTicketResponse = {
          ...kernel.issueWsTicket({ principal, deviceId: parsed.deviceId, nowMs }),
          accountId: principal.accountId,
          authorizationTtlMs: Math.max(0, principal.expiresAtMs - nowMs),
        };
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify(issued));
      } catch (err) {
        res.writeHead(400, { "Content-Type": "application/json" });
        res.end(JSON.stringify(toWireError(err)));
      }
    });
  };

  /** 监听成功后确定；在此之前不会有请求到达。 */
  let audience = "";
  const agentApi = makeAgentHttpApi({
    enrollments: new EnrollmentService({
      registry: kernel.registry,
      cellRoutingChar: opts.cellRoutingChar,
    }),
    audience: () => audience,
    sourceAddress,
    withPrincipal,
    withOrchestrator:
      opts.orchestratorAuthenticator &&
      ((req, res, handle) =>
        whenAuthenticated(
          res,
          authenticateBearer(opts.orchestratorAuthenticator!, req.headers.authorization),
          handle,
        )),
    registry: kernel.registry,
    unbindAgent: (accountId, agentId) => void kernel.revokeAgentCredential(accountId, agentId),
    onEnrolled: ({ accountId, agentId, credentialId, displayName }) =>
      kernel.onPushSignals([
        {
          pushId: `enrolled:${credentialId}`,
          accountId,
          agentId,
          conversationId: "",
          convSeq: 0,
          pts: 0,
          priority: "security_notice",
          summary: `新机器已接入：${displayName}`,
        },
      ]),
    audit: (line) => securityGate.recordAudit(line),
  });

  const httpServer = http.createServer((req, res) => {
    const reqUrl = new URL(req.url ?? "/", "http://127.0.0.1");
    if (req.method === "GET" && reqUrl.pathname === "/healthz") {
      if (podDrain.isDraining) {
        res.writeHead(503, { "Content-Type": "application/json", "Retry-After": "5" });
        res.end(JSON.stringify({ ok: false, draining: true, nowMs: Date.now() }));
        return;
      }
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, draining: false, nowMs: Date.now() }));
      return;
    }

    if (reqUrl.pathname.startsWith("/a/")) {
      withPrincipal(req, res, "agent.endpoint", (principal) =>
        proxyEndpointRequest(req, res, reqUrl, principal.accountId),
      );
      return;
    }

    if (req.method === "POST" && reqUrl.pathname === "/v1/ws-tickets") {
      withPrincipal(req, res, null, (principal) => issueTicketFor(req, res, principal));
      return;
    }

    if (agentApi(req, res, reqUrl.pathname)) return;

    res.writeHead(404, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ error: "Not Found" }));
  });

  /** 同一凭证的旧进程若仍在运行，则保留旧连接；没有应答才由新进程接管。 */
  const assertNoOtherProcessRunning = async (identity: SouthIdentity): Promise<void> => {
    for (;;) {
      const current = controlSessions.get(identity.agentId);
      if (
        !current ||
        current.workerBootId === identity.workerBootId ||
        current.ws.readyState !== current.ws.OPEN
      ) {
        return;
      }
      const nonce = `probe_${randomUUID()}`;
      const alive = await new Promise<boolean>((resolve) => {
        const timer = setTimeout(() => resolve(false), TAKEOVER_PROBE_MS);
        current.livenessProbes.set(nonce, () => {
          clearTimeout(timer);
          resolve(true);
        });
        sendJson(current.ws, {
          type: "SOUTH_PING",
          nonce,
          serverNowMs: Date.now(),
        } satisfies SouthboundControlGatewayToHostFrame);
      });
      current.livenessProbes.delete(nonce);
      if (alive) {
        throw new ProtocolInvariantError(
          "AGENT_ALREADY_RUNNING",
          "Another process is running with the same credential",
          true,
        );
      }
      // 等待期间可能又有别的进程接管，须对新的持有者重新判断。
      if (controlSessions.get(identity.agentId) === current) return;
    }
  };

  const rotateSessionCredential = async (
    session: RemoteAgentControlSession,
    proof: string,
  ): Promise<void> => {
    const next = await verifySelfSignedJws(proof, { type: AGENT_JWS_TYPE.rotation, audience });
    if (
      next.payload["nonce"] !== session.handshakeNonce ||
      next.payload["agentId"] !== session.agentId
    ) {
      throw invalidProof();
    }
    // 连接已被取代时放弃：宿主机会在新连接上重新决定使用哪把密钥。
    if (controlSessions.get(session.agentId) !== session || session.ws.readyState !== session.ws.OPEN) {
      return;
    }
    kernel.registry.rotateCredential({
      agentId: session.agentId,
      currentCredentialId: session.credentialId,
      nextCredentialId: next.credentialId,
      nextPublicKeyJwk: next.publicKeyJwk,
      nowMs: Date.now(),
    });
    securityGate.recordAudit(`ACCEPT rotate agent=${session.agentId} credential=${next.credentialId}`);
    sendJson(session.ws, {
      type: "SOUTH_CREDENTIAL_ROTATED",
      credentialId: next.credentialId,
    } satisfies SouthboundControlGatewayToHostFrame);
  };

  const openControlSession = async (
    ws: WebSocket,
    identity: SouthIdentity,
    hello: SouthHello,
    handshakeNonce: string,
  ): Promise<void> => {
    assertSupportedProtocol(hello.protocolVersion);
    await assertNoOtherProcessRunning(identity);
    if (ws.readyState !== ws.OPEN) return;
    const { agentId, accountId, workerBootId } = identity;
    const credentialCheckedAtMs = performance.now();
    const { authorityEpoch, connectionGeneration } = kernel.registry.openConnection(identity);
    const handle: AgentConnectionHandle = kernel.connectAgent({
      agentId,
      accountId,
      connectionGeneration,
      eventLogId: hello.eventLogId,
      headPts: hello.headPts,
      hasPendingApprovals: hello.hasPendingApprovals,
    });

    const prev = controlSessions.get(agentId);
    if (prev && prev.ws !== ws) {
      retireControlSession(
        prev,
        new ProtocolInvariantError(
          "AGENT_TRANSPORT_INTERRUPTED",
          "Superseded by newer southbound connection",
          true,
        ),
      );
      prev.ws.close();
    }

    const connId = `sctrl_${++nextSouthConnSeq}`;
    const workerConnSeq = hello.workerConnSeq ?? handle.connectionGeneration;

    directory.registerWorkerRoute({
      clusterId,
      pool: "control",
      accountId,
      agentId,
      gatewayId,
      bootId: gatewayBootId,
      connId,
      workerBootId,
      workerConnSeq,
      registeredAtMs: Date.now(),
    });
    podDrain.registerConnection(connId, agentId);

    const heartbeat = new BidirectionalHeartbeatMonitor({
      periodBaseMs: southHeartbeatIntervalMs,
    });
    const hbTimer =
      southHeartbeatIntervalMs > 0
        ? setInterval(() => {
            if (ws.readyState !== ws.OPEN) return;
            if (blackholedSouthControlAgents.has(agentId)) {
              // Simulated half-open TCP blackhole (`VF10`): probe fires into blackhole & counts missed Pong!
              const step = heartbeat.stepProbeTick();
              if (step.status === "dead_half_open") {
                ws.terminate();
              }
              return;
            }
            const step = heartbeat.stepProbeTick();
            if (step.status === "dead_half_open") {
              ws.terminate();
              return;
            }
            sendJson(ws, {
              type: "SOUTH_PING",
              nonce: step.nonce,
              ackedPongNonce:
                performance.now() - session.credentialCheckedAtMs < propagationMs
                  ? session.lastPongNonce
                  : undefined,
              serverNowMs: Date.now(),
            } satisfies SouthboundControlGatewayToHostFrame);
          }, southHeartbeatIntervalMs)
        : null;
    hbTimer?.unref?.();

    const session: RemoteAgentControlSession = {
      agentId,
      accountId,
      credentialId: identity.credentialId,
      credentialCheckedAtMs,
      lastPongNonce: undefined,
      handshakeNonce,
      livenessProbes: new Map(),
      connId,
      workerBootId,
      workerConnSeq,
      ws,
      handle,
      heartbeat,
      heartbeatTimer: hbTimer,
      pendingRpcs: new Map(),
    };
    controlSessions.set(agentId, session);

    ws.on("message", (raw) => {
      let frame: SouthboundControlHostToGatewayFrame;
      try {
        frame = JSON.parse(String(raw)) as SouthboundControlHostToGatewayFrame;
      } catch {
        ws.close(1007, "MALFORMED_JSON");
        return;
      }
      if (!frame || typeof frame !== "object" || !("type" in frame)) {
        ws.close(1007, "INVALID_FRAME");
        return;
      }

      if (blackholedSouthControlAgents.has(session.agentId)) {
        // Simulated half-open TCP blackhole (`VF10`): packets sent by Host never reach Gateway application layer!
        return;
      }

      if (frame.type === "SOUTH_PONG") {
        // ZERO Redis writes on heartbeat Pong (`Starlink-Forward` §5 / `VF6`)!
        session.livenessProbes.get(frame.nonce)?.();
        session.lastPongNonce = frame.nonce;
        session.heartbeat.receivePong(frame.nonce);
        return;
      }

      if (frame.type === "SOUTH_CREDENTIAL_ROTATE") {
        void rotateSessionCredential(session, frame.proof).catch((err) =>
          closeSouthSocket(ws, err),
        );
        return;
      }

      if (frame.type === "SOUTH_COMMITTED_BATCH") {
        kernel.onCommittedBatch({
          agentId: session.agentId,
          accountId: session.accountId,
          connectionGeneration: session.handle.connectionGeneration,
          eventLogId: frame.eventLogId,
          prevPts: frame.prevPts,
          batch: frame.batch,
          hasPendingApprovals: frame.hasPendingApprovals,
        });
        sendJson(ws, {
          type: "SOUTH_PUB_ACK",
          ackedPts: frame.batch.pts,
        } satisfies SouthboundControlGatewayToHostFrame);
        return;
      }

      if (frame.type === "SOUTH_PUSH_SIGNALS") {
        if (!Array.isArray(frame.signals)) {
          ws.close(1008, "INVALID_FRAME");
          return;
        }
        // 归属由连接决定，帧里自报的一律覆盖（B17）。
        kernel.onPushSignals(frame.signals.map((signal) => ({ ...signal, agentId, accountId })));
        sendJson(ws, {
          type: "SOUTH_PUB_ACK",
          ackedPushIds: frame.signals.map((s) => s.pushId),
        } satisfies SouthboundControlGatewayToHostFrame);
        return;
      }

      if (frame.type === "SOUTH_RPC_RES") {
        const pending = session.pendingRpcs.get(frame.rpcId);
        if (!pending) return;
        session.pendingRpcs.delete(frame.rpcId);
        const updater = (
          session.handle as AgentConnectionHandle & {
            __updateSyncMeta?: (logId: string, pts: number) => void;
          }
        ).__updateSyncMeta;
        updater?.(frame.hostEventLogId, session.handle.headPts);

        if (frame.ok) {
          Effect.runSync(
            Deferred.succeed(pending, {
              hostEventLogId: frame.hostEventLogId,
              result: frame.result,
            }),
          );
        } else {
          Effect.runSync(
            Deferred.fail(
              pending,
              new ProtocolInvariantError(
                frame.error.code,
                frame.error.message,
                frame.error.retryable,
              ),
            ),
          );
        }
      }
    });

    ws.on("close", () => {
      retireControlSession(
        session,
        new ProtocolInvariantError(
          "AGENT_TRANSPORT_INTERRUPTED",
          `Agent ${agentId} southbound control socket closed mid-RPC`,
          true,
        ),
      );
      directory.unregisterWorkerRouteCas({
        pool: "control",
        agentId,
        expectedGatewayId: gatewayId,
        expectedBootId: gatewayBootId,
        expectedConnId: connId,
      });
      if (controlSessions.get(agentId) === session) {
        controlSessions.delete(agentId);
      }
      kernel.disconnectAgent(agentId, handle.connectionGeneration);
    });

    const welcome: SouthboundControlGatewayToHostFrame = {
      type: "SOUTH_WELCOME",
      connectionGeneration: handle.connectionGeneration,
      authorityEpoch,
      serverNowMs: Date.now(),
      gatewayId,
      bootId: gatewayBootId,
      connId,
    };
    sendJson(ws, welcome);

    void runtime.runPromise(dispatcher.dispatchReady(agentId)).catch(() => {});
  };

  const openDataTunnel = (ws: WebSocket, identity: SouthIdentity, hello: DataHello): void => {
    const { agentId, accountId, credentialId, workerBootId } = identity;
    kernel.registry.requireLeaseHolder(credentialId, workerBootId);

    const dataConnId = `sfwd_${++nextSouthConnSeq}`;
    const workerConnSeq = hello.workerConnSeq ?? 1;
    const fwdHandle: ActiveForwardTunnelHandle = {
      agentId,
      accountId,
      connId: dataConnId,
      workerBootId,
      workerConnSeq,
      ws,
      mux: new FourTierStreamMux({ podBudget: podMemoryBudget }),
    };
    activeForwardHandleByAgent.set(agentId, fwdHandle);
    directory.registerWorkerRoute({
      clusterId,
      pool: "forward",
      accountId,
      agentId,
      gatewayId,
      bootId: gatewayBootId,
      connId: dataConnId,
      workerBootId,
      workerConnSeq,
      registeredAtMs: Date.now(),
    });
    podDrain.registerConnection(dataConnId, agentId);

    let dset = dataSocketsByAgent.get(agentId);
    if (!dset) {
      dset = new Map();
      dataSocketsByAgent.set(agentId, dset);
    }
    dset.set(ws, { credentialId: identity.credentialId });

    sendJson(ws, {
      type: "DATA_WELCOME",
      connId: dataConnId,
      gatewayId,
      bootId: gatewayBootId,
      serverNowMs: Date.now(),
    } satisfies SouthboundDataFrame);

    const waiter = pendingForwardDialByAgent.get(agentId);
    if (waiter) {
      pendingForwardDialByAgent.delete(agentId);
      Effect.runSync(Deferred.succeed(waiter, fwdHandle));
    }

    ws.once("close", () => {
      dset?.delete(ws);
      directory.unregisterWorkerRouteCas({
        pool: "forward",
        agentId,
        expectedGatewayId: gatewayId,
        expectedBootId: gatewayBootId,
        expectedConnId: dataConnId,
      });
      if (activeForwardHandleByAgent.get(agentId) === fwdHandle) {
        activeForwardHandleByAgent.delete(agentId);
      }
      const pool = forwardPoolsByAgent.get(agentId);
      if (pool) {
        void runtime
          .runPromise(pool.invalidateBrokenTunnel(fwdHandle, Date.now()))
          .catch(() => {});
      }
      // Zero auto-replay on transport break (`Starlink-Forward` §4 / `VF4`):
      const brokenOutcomes = fwdHandle.mux.abortEntireTunnelOnTransportBreakSync();
      for (const b of brokenOutcomes) {
        const pendingSt = pendingEndpointStreams.get(b.streamId);
        if (pendingSt) {
          pendingEndpointStreams.delete(b.streamId);
          Effect.runSync(
            Deferred.fail(
              pendingSt.doneDeferred,
              new ProtocolInvariantError(
                b.status,
                `Forward tunnel broke (${b.status}, autoReplayed=${b.autoReplayed})`,
                false,
              ),
            ),
          );
        }
      }
      // Also fail any streams waiting for response on this agent whose mux already drained request bytes:
      for (const [sid, st] of [...pendingEndpointStreams.entries()]) {
        if (st.agentId === agentId) {
          pendingEndpointStreams.delete(sid);
          Effect.runSync(
            Deferred.fail(
              st.doneDeferred,
              new ProtocolInvariantError(
                "STREAM_INTERRUPTED",
                "Forward tunnel closed mid-response; zero auto-replay enforced",
                false,
              ),
            ),
          );
        }
      }
    });

    ws.on("message", (raw) => {
      let frame: SouthboundDataFrame;
      try {
        frame = JSON.parse(String(raw)) as SouthboundDataFrame;
      } catch {
        ws.close(1007, "MALFORMED_JSON");
        return;
      }
      if (!frame || typeof frame !== "object" || !("type" in frame)) {
        ws.close(1007, "INVALID_FRAME");
        return;
      }

      if (frame.type === "FWD_PONG") {
        return;
      }

      if (frame.type === "FWD_STREAM_OPEN_OK") {
        const st = pendingEndpointStreams.get(frame.streamId);
        if (!st || st.agentId !== agentId) return;
        st.openConfirmed = true;
        st.httpStatus = frame.httpStatus ?? 200;
        st.contentType = frame.contentType ?? "application/octet-stream";
        st.headers = frame.headers ?? {};
        fwdHandle.mux.confirmOpenOkSync(frame.streamId, Date.now());
        return;
      }

      if (frame.type === "FWD_STREAM_OPEN_ERR") {
        const st = pendingEndpointStreams.get(frame.streamId);
        if (!st || st.agentId !== agentId) return;
        pendingEndpointStreams.delete(frame.streamId);
        Effect.runSync(
          Deferred.fail(
            st.doneDeferred,
            new ProtocolInvariantError(
              frame.code,
              frame.message,
              frame.code === "STALE_ROUTE",
            ),
          ),
        );
        return;
      }

      if (frame.type === "FWD_STREAM_DATA") {
        const st = pendingEndpointStreams.get(frame.streamId);
        if (!st || st.agentId !== agentId) return;
        st.responseChunks.push(Buffer.from(frame.payloadBase64, "base64"));
        return;
      }

      if (frame.type === "FWD_STREAM_EOF") {
        const st = pendingEndpointStreams.get(frame.streamId);
        if (!st || st.agentId !== agentId) return;
        pendingEndpointStreams.delete(frame.streamId);
        Effect.runSync(
          Deferred.succeed(st.doneDeferred, {
            status: st.httpStatus,
            contentType: st.contentType,
            headers: st.headers,
            body: Buffer.concat(st.responseChunks),
          }),
        );
        return;
      }

      if (frame.type === "FWD_STREAM_RST") {
        const st = pendingEndpointStreams.get(frame.streamId);
        if (!st || st.agentId !== agentId) return;
        pendingEndpointStreams.delete(frame.streamId);
        Effect.runSync(
          Deferred.fail(
            st.doneDeferred,
            new ProtocolInvariantError(frame.code, frame.message, false),
          ),
        );
        return;
      }

      if (frame.type === "DATA_OUTPUT_CHUNK") {
        // 只有仍持有 Control 连接的 Agent 才能输出（B8、B10）。
        if (!controlSessions.get(agentId)?.handle.active) return;
        forwardPoolsByAgent.get(agentId)?.noteTraffic(fwdHandle, Date.now());
        const targets = northboundSocketsByAccount.get(accountId);
        if (!targets) return;
        const outFrame: NorthboundDownlinkFrame = {
          type: "OUTPUT_STREAM_FRAME",
          agentId,
          conversationId: frame.conversationId,
          runId: frame.runId,
          mode: frame.mode,
          chunk: frame.chunk,
        };
        for (const clientWs of targets) {
          if (!blackholedNorthboundSockets.has(clientWs)) {
            sendJson(clientWs, outFrame);
          }
        }
      }
    });
  };

  httpServer.on("upgrade", (req, socket, head) => {
    const reqUrl = new URL(req.url ?? "/", "http://127.0.0.1");

    if (reqUrl.pathname === "/northbound") {
      const ticket = reqUrl.searchParams.get("ticket") ?? "";
      const platform = (reqUrl.searchParams.get("platform") ?? "ios") as
        | "ios"
        | "android"
        | "web"
        | "desktop";

      let clientWsRef: WebSocket | null = null;
      let session: ConnectedDeviceSession;
      try {
        session = kernel.upgradeClientWebSocketWithTicket({
          ticket,
          platform,
          nowMs: Date.now(),
          onFrame: (frame) => {
            if (!clientWsRef) return;
            const nowMs = Date.now();
            if (frame.type === "NOTIFY_DATA") {
              const wire: NorthboundDownlinkFrame = { ...frame, serverNowMs: nowMs };
              sendJson(clientWsRef, wire);
            } else if (frame.type === "NOTIFY_HINT") {
              const wire: NorthboundDownlinkFrame = { ...frame, serverNowMs: nowMs };
              sendJson(clientWsRef, wire);
            } else if (frame.type === "MAILBOX_UPDATED") {
              const wire: NorthboundDownlinkFrame = { ...frame, serverNowMs: nowMs };
              sendJson(clientWsRef, wire);
            }
          },
        });
      } catch {
        socket.write("HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n");
        socket.destroy();
        return;
      }

      wssNorthbound.handleUpgrade(req, socket, head, (ws) => {
        ws.on("error", () => {});
        clientWsRef = ws;
        let accSet = northboundSocketsByAccount.get(session.accountId);
        if (!accSet) {
          accSet = new Set();
          northboundSocketsByAccount.set(session.accountId, accSet);
        }
        accSet.add(ws);

        /** 授权到期即断开；续期后重新计时。 */
        let expiryTimer: ReturnType<typeof setTimeout> | undefined;
        const armExpiryTimer = (): void => {
          clearTimeout(expiryTimer);
          if (ws.readyState !== ws.OPEN) return;
          const leftMs = session.authorization.expiresAtMs - Date.now();
          if (leftMs <= 0) {
            ws.close(WS_CLOSE_AUTH_EXPIRED, "AUTH_EXPIRED");
            return;
          }
          expiryTimer = setTimeout(armExpiryTimer, Math.min(leftMs, MAX_TIMER_MS));
        };
        armExpiryTimer();

        ws.on("close", () => {
          accSet?.delete(ws);
          clearTimeout(expiryTimer);
          // B2：按连接注销，旧连接迟到的关闭不会影响同一设备的新连接。
          kernel.disconnectDevice(session);
        });

        ws.on("message", (raw) => {
          if (blackholedNorthboundSockets.has(ws)) {
            return;
          }
          let msg: NorthboundRpcRequest;
          try {
            msg = JSON.parse(String(raw)) as NorthboundRpcRequest;
          } catch {
            ws.close(1007, "MALFORMED_JSON");
            return;
          }
          if (
            !msg ||
            typeof msg !== "object" ||
            msg.type !== "RPC_REQ" ||
            typeof msg.rpcId !== "string" ||
            msg.rpcId.length === 0
          ) {
            return;
          }

          const handleReq = Effect.gen(function* () {
            if (
              msg.method !== "ping" &&
              (!("params" in msg) || !msg.params || typeof msg.params !== "object")
            ) {
              return yield* Effect.fail(
                new ProtocolInvariantError(
                  "INVALID_RPC_PARAMS",
                  `RPC '${String((msg as { method?: unknown }).method)}' requires a params object`,
                  false,
                ),
              );
            }

            yield* Effect.try({
              try: () => {
                const required = requiredScopeForRpc(msg);
                // 过期的连接仍可续期，其余请求一律拒绝。
                if (msg.method !== "auth.refresh") {
                  assertScope(session.authorization, required, Date.now());
                }
              },
              catch: (err) => err as ProtocolInvariantError,
            });

            switch (msg.method) {
              case "ping":
                return { pong: true };

              case "auth.refresh": {
                const principal = yield* opts.clientAuthenticator.authenticate(
                  String(msg.params.accessToken),
                );
                if (principal.accountId !== session.accountId) {
                  return yield* Effect.fail(
                    new ProtocolInvariantError(
                      "AUTH_FORBIDDEN",
                      "Cannot switch account on an open connection",
                      false,
                    ),
                  );
                }
                session.authorization = principal;
                armExpiryTimer();
                return {
                  authorizationTtlMs: Math.max(0, principal.expiresAtMs - Date.now()),
                } satisfies AuthRefreshResult;
              }

              case "sync.getDifference": {
                const { result } = yield* callRemoteHostRpc<{
                  kind: "delta" | "too_long";
                  eventLogId?: string;
                  toPts?: number;
                  snapshotPts?: number;
                  headPts?: number;
                  hasMore?: boolean;
                }>(msg.params.agentId, session.accountId, "host.getDifference", {
                  eventLogId: msg.params.eventLogId,
                  afterPts: msg.params.afterPts,
                  maxBytes: msg.params.maxBytes,
                  hotWindowLimit: msg.params.hotWindowLimit,
                });
                if (result.kind === "too_long" || !result.hasMore) {
                  const settledPts =
                    result.kind === "too_long"
                      ? Number(result.snapshotPts ?? result.headPts ?? 0)
                      : Number(result.toPts ?? 0);
                  if (result.eventLogId) {
                    kernel.markSynced(
                      session,
                      msg.params.agentId,
                      result.eventLogId,
                      settledPts,
                    );
                  }
                }
                return result;
              }

              case "sync.ack": {
                kernel.markSynced(
                  session,
                  msg.params.agentId,
                  msg.params.eventLogId,
                  msg.params.toPts,
                );
                return { acked: true };
              }

              case "timeline.getRange": {
                const { hostEventLogId, result } = yield* callRemoteHostRpc(
                  msg.params.agentId,
                  session.accountId,
                  "host.getTimelineRange",
                  {
                    conversationId: msg.params.conversationId,
                    fromSeq: msg.params.fromSeq,
                    toSeq: msg.params.toSeq,
                  },
                );
                return { hostEventLogId, res: result };
              }

              case "chatList.loadOlder": {
                const cur = msg.params.cursor as unknown as Record<string, unknown> | null;
                if (
                  !cur ||
                  typeof cur !== "object" ||
                  typeof cur.pinOrder !== "number" ||
                  !Number.isFinite(cur.pinOrder) ||
                  typeof cur.lastActivityAtMs !== "number" ||
                  !Number.isFinite(cur.lastActivityAtMs) ||
                  typeof cur.conversationId !== "string" ||
                  cur.conversationId.length === 0
                ) {
                  return yield* Effect.fail(
                    new ProtocolInvariantError(
                      "INVALID_CHAT_LIST_CURSOR",
                      "chatList.loadOlder requires a valid ChatListSortTuple cursor",
                      false,
                    ),
                  );
                }
                const { hostEventLogId, result } = yield* callRemoteHostRpc(
                  msg.params.agentId,
                  session.accountId,
                  "host.loadOlderConversations",
                  {
                    folder: msg.params.folder,
                    cursor: {
                      pinOrder: cur.pinOrder,
                      lastActivityAtMs: cur.lastActivityAtMs,
                      agentId:
                        typeof cur.agentId === "string" && cur.agentId.length > 0
                          ? cur.agentId
                          : msg.params.agentId,
                      conversationId: cur.conversationId,
                    },
                    limit: msg.params.limit,
                  },
                );
                return { hostEventLogId, page: result };
              }

              case "run.getPromptDetail": {
                const { result } = yield* callRemoteHostRpc(
                  msg.params.agentId,
                  session.accountId,
                  "host.getRunPromptDetail",
                  {
                    principalId: session.accountId,
                    conversationId: msg.params.conversationId,
                    runId: msg.params.runId,
                  },
                );
                return result;
              }

              case "recovery.getScope": {
                const { result } = yield* callRemoteHostRpc(
                  msg.params.agentId,
                  session.accountId,
                  "host.getRecoveryScope",
                  {
                    conversationId: msg.params.conversationId,
                  },
                );
                return result;
              }

              case "recovery.resumeQueue": {
                const { result } = yield* callRemoteHostRpc(
                  msg.params.agentId,
                  session.accountId,
                  "host.resumeConversationQueue",
                  {
                    principalId: session.accountId,
                    commandId: msg.params.commandId,
                    conversationId: msg.params.conversationId,
                    expectedRecovery: msg.params.expectedRecovery,
                    nowMs: msg.params.nowMs,
                  },
                );
                return result;
              }

              case "command.submit": {
                return yield* dispatcher.submit({
                  accountId: session.accountId,
                  agentId: msg.params.agentId,
                  clientCommandId: msg.params.clientCommandId,
                  submittedEventLogId: msg.params.submittedEventLogId,
                  clientElapsedMs: msg.params.clientElapsedMs,
                  command: msg.params.command,
                });
              }

              case "mailbox.listPending": {
                return kernel.listMailboxEntries(session.accountId, msg.params.agentId);
              }

              case "mailbox.cancel": {
                const cancelled = kernel.cancelMailboxCommand(
                  session.accountId,
                  msg.params.agentId,
                  msg.params.clientCommandId,
                );
                // 撤回可能让同会话的后序就绪。
                yield* dispatcher.dispatchReady(msg.params.agentId);
                return { cancelled };
              }

              case "mailbox.getOutcome": {
                return kernel.getMailboxCommandOutcome({
                  accountId: session.accountId,
                  agentId: msg.params.agentId,
                  clientCommandId: msg.params.clientCommandId,
                  expectedPayloadSha256: msg.params.expectedPayloadSha256,
                });
              }
            }
          });

          void runtime
            .runPromise(Effect.exit(handleReq))
            .then((exit) => {
              if (blackholedNorthboundSockets.has(ws)) {
                return;
              }
              if (exit._tag === "Success") {
                const resFrame: NorthboundDownlinkFrame = {
                  type: "RPC_RES",
                  rpcId: msg.rpcId,
                  ok: true,
                  serverNowMs: Date.now(),
                  result: exit.value,
                };
                sendJson(ws, resFrame);
              } else {
                const resFrame: NorthboundDownlinkFrame = {
                  type: "RPC_RES",
                  rpcId: msg.rpcId,
                  ok: false,
                  serverNowMs: Date.now(),
                  error: toWireError(Cause.squash(exit.cause)),
                };
                sendJson(ws, resFrame);
              }
            })
            .catch(() => {});
        });
      });
      return;
    }

    if (
      reqUrl.pathname.startsWith("/southbound/") &&
      !southUpgrades.tryAcquire(sourceAddress(req), Date.now())
    ) {
      socket.write(
        "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 30\r\nConnection: close\r\n\r\n",
      );
      socket.destroy();
      return;
    }

    if (reqUrl.pathname === "/southbound/control") {
      if (podDrain.isDraining) {
        podDrain.registerConnection(`draining_rej_${++nextSouthConnSeq}`, "draining");
        socket.write(
          "HTTP/1.1 503 Service Unavailable\r\nRetry-After: 5\r\nConnection: close\r\n\r\n",
        );
        socket.destroy();
        return;
      }

      wssSouthControl.handleUpgrade(req, socket, head, (ws) => {
        ws.on("error", () => {});
        startSouthHandshake<SouthHello>(ws, {
          registry: kernel.registry,
          pool: "control",
          helloType: "SOUTH_HELLO",
          audience,
          routedAgentId: reqUrl.searchParams.get("agentId"),
          onAccepted: (identity, hello, nonce) => openControlSession(ws, identity, hello, nonce),
          onRejected: (reason) =>
            securityGate.recordAudit(
              `REJECT south_handshake pool=control reason=${reason} source=${sourceAddress(req)}`,
            ),
        });
      });
      return;
    }

    if (reqUrl.pathname === "/southbound/data") {
      if (podDrain.isDraining) {
        podDrain.registerConnection(`draining_drej_${++nextSouthConnSeq}`, "draining");
        socket.write(
          "HTTP/1.1 503 Service Unavailable\r\nRetry-After: 5\r\nConnection: close\r\n\r\n",
        );
        socket.destroy();
        return;
      }

      wssSouthData.handleUpgrade(req, socket, head, (ws) => {
        ws.on("error", () => {});
        startSouthHandshake<DataHello>(ws, {
          registry: kernel.registry,
          pool: "forward",
          helloType: "DATA_HELLO",
          audience,
          routedAgentId: reqUrl.searchParams.get("agentId"),
          onAccepted: (identity, hello) => openDataTunnel(ws, identity, hello),
          onRejected: (reason) =>
            securityGate.recordAudit(
              `REJECT south_handshake pool=forward reason=${reason} source=${sourceAddress(req)}`,
            ),
        });
      });
      return;
    }

    socket.destroy();
  });

  const port = await new Promise<number>((resolve, reject) => {
    httpServer.once("error", reject);
    httpServer.listen(opts.port ?? 0, "127.0.0.1", () => {
      const addr = httpServer.address() as { port: number };
      resolve(addr.port);
    });
  });

  audience = gatewayAudience(opts.publicUrl ?? `http://127.0.0.1:${port}`);

  return {
    port,
    httpBaseUrl: `http://127.0.0.1:${port}`,
    wsBaseUrl: `ws://127.0.0.1:${port}`,
    clusterId,
    gatewayId,
    bootId: gatewayBootId,
    kernel,
    directory,
    securityGate,
    podDrain,
    initiatePodDrain,
    revokeAgent: (accountId, agentId) => kernel.revokeAgentCredential(accountId, agentId),
    terminateNorthboundSocketsForAccountForTest: (accountId) => {
      const set = northboundSocketsByAccount.get(accountId);
      if (!set) return 0;
      const count = set.size;
      for (const ws of set) {
        ws.terminate();
      }
      return count;
    },
    blackholeNorthboundSocketsForAccountForTest: (accountId) => {
      const set = northboundSocketsByAccount.get(accountId);
      if (!set) return 0;
      let count = 0;
      for (const ws of set) {
        blackholedNorthboundSockets.add(ws);
        count += 1;
      }
      return count;
    },
    setSouthControlBlackholeForAgentForTest: (agentId, blackholed) => {
      if (blackholed) {
        blackholedSouthControlAgents.add(agentId);
      } else {
        blackholedSouthControlAgents.delete(agentId);
      }
    },
    sendRawCorruptFrameToAccountForTest: (accountId, rawText) => {
      const set = northboundSocketsByAccount.get(accountId);
      if (!set) return 0;
      let count = 0;
      for (const ws of set) {
        if (ws.readyState === ws.OPEN) {
          ws.send(rawText);
          count += 1;
        }
      }
      return count;
    },
    debugSouthControlClients: () => wssSouthControl.clients,
    debugSouthDataClients: () => wssSouthData.clients,
    close: async () => {
      clearInterval(recheckTimer);
      for (const ctrl of controlSessions.values()) {
        if (ctrl.heartbeatTimer) {
          clearInterval(ctrl.heartbeatTimer);
          ctrl.heartbeatTimer = null;
        }
      }
      for (const pool of forwardPoolsByAgent.values()) {
        await runtime.runPromise(pool.shutdown()).catch(() => {});
      }
      for (const ws of wssNorthbound.clients) ws.terminate();
      for (const ws of wssSouthControl.clients) ws.terminate();
      for (const ws of wssSouthData.clients) ws.terminate();
      await new Promise<void>((resolve) => httpServer.close(() => resolve()));
      await runtime.runPromise(Scope.close(dispatcherScope, Exit.void));
      await runtime.dispose();
      try {
        db.close();
      } catch {
        // already closed
      }
    },
  };
}
