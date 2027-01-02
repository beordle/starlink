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
 * - `WS /southbound/machine`、`WS /m/{machineId}` -> 机器的常驻连接，以及大脑到机器的中转（规范 §6.7）
 * - `WS /southbound/data` -> Physically isolated Agent Data WSS (`OUTPUT_STREAM_FRAME` bypass streaming,
 *   zero head-of-line blocking against Control WSS!)
 */
import { randomBytes, randomUUID } from "node:crypto";
import * as http from "node:http";
import { isIP, type Socket } from "node:net";
import type { Duplex } from "node:stream";
import { DatabaseSync } from "node:sqlite";
import { URL } from "node:url";
import { WebSocketServer, type WebSocket } from "ws";

import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FiberHandle from "effect/FiberHandle";
import * as FiberMap from "effect/FiberMap";
import * as FiberSet from "effect/FiberSet";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Option from "effect/Option";
import * as PartitionedSemaphore from "effect/PartitionedSemaphore";
import * as PubSub from "effect/PubSub";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as TxHashMap from "effect/TxHashMap";

import {
  AGENT_JWS_TYPE,
  AUTHORITY_LEASE_MS,
  CODEX_VERSION_HEADER,
  CREDENTIAL_PROPAGATION_MS,
  ENDPOINT_STREAM_LIMITS,
  ENDPOINT_STREAM_PROTOCOL,
  PROTOCOL_LIMITS,
  ProtocolInvariantError,
  WS_CLOSE_AUTH_EXPIRED,
  assertRoutingIdentifierBounds,
  assertScope,
  assertSupportedProtocol,
  gatewayAudience,
  isLoopbackOrigin,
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
  MultiClusterDirectory,
  OnDemandForwardPool,
  PodDrainStateMachine,
  PodMemoryBudget,
  TunnelBackoffController,
} from "@starlink/tunnel-forward";
import {
  BoundedOutputRelay,
  type OutputRelayStats,
} from "@starlink/tunnel-forward/outputRelay";
import type { TunnelConnection } from "@starlink/tunnel-forward/transport";
import { makeMachineTicketSigner, type MachineTicketSigner } from "@starlink/machine-link";
import { openPlatform, platformLive, type PlatformLayer } from "@starlink/platform";
import { makeStarlinkLoggerLayer } from "@starlink/platform/config";
import {
  AuthError,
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
  readEffectTextBody,
  routerToHttpApp,
} from "@starlink/platform/effectHttp";
import {
  formatRawHttpResponseHead,
  parseRequestUrl,
} from "@starlink/platform/httpSecurity";
import {
  gatewayActiveNorthSessions,
  gatewayActiveSouthSessions,
  gatewayRpcErrorsTotal,
  gatewayRpcLatencyMs,
  gatewayRpcRequestsTotal,
  gatewaySouthHandshakesTotal,
  incrementCounter,
  makeInMemorySpanRecorder,
  recordHistogram,
  setGauge,
  type InMemorySpanRecorder,
} from "@starlink/platform/observability";
import { pollSchedule } from "@starlink/platform/schedules";
import {
  makeOptionalSecret,
  wipeSecret,
  type SecretString,
} from "@starlink/platform/secrets";
import {
  decodeNorthboundRpcRequest,
  decodeSouthboundControlHostToGatewayFrame,
  decodeSouthboundDataFrame,
  safeParseJsonText,
} from "@starlink/platform/wireSchemas";
import { makeWebSocketTunnel } from "@starlink/tunnel-forward/webSocketTunnel";
import { EnrollmentService } from "./agentEnrollment.ts";
import { registerAgentHttpRoutes } from "./agentHttpApi.ts";
import type { CredentialEnded } from "./agentRegistry.ts";
import { invalidProof, verifySelfSignedJws } from "./agentSignatures.ts";
import { authHttpStatus, authenticateBearer, type ClientAuthenticator } from "@starlink/access-tokens";
import {
  StatelessAgentGateway,
  type AgentConnectionHandle,
  type ConnectedDeviceSession,
} from "./kernel.ts";
import type { OrchestratorAuthenticator } from "./orchestratorAuth.ts";
import { makeMailboxDispatcher } from "./mailboxDispatcher.ts";
import type { MailboxCipher } from "./mailboxCipher.ts";
import { makeEndpointProxy, type ForwardTunnel } from "./endpointProxy.ts";
import { MachineHub, type MachineHello } from "./machineHub.ts";
import { SourceRateLimiter } from "./sourceRateLimiter.ts";
import { closeSouthSocket, startSouthHandshake, type SouthIdentity } from "./southHandshake.ts";
import { makeTunnelRelay, reportFailure, toProtocolError } from "./tunnelRelay.ts";

/** 定时器的上限，超过会立即触发。 */
const MAX_TIMER_MS = 2 ** 31 - 1;

/** 凭证失效事件可能丢失（例如发生在别的 Pod）；定期复核保证在 `CREDENTIAL_PROPAGATION_MS` 内断开。 */
const CREDENTIAL_RECHECK_MS = 20_000;
/** 判断持有同一凭证的旧进程是否仍在运行时，等待其应答的时间。 */
const TAKEOVER_PROBE_MS = 2_000;
const MAX_SOUTH_UPGRADES_PER_SOURCE_PER_MINUTE = 600;
const DEFAULT_MAX_PENDING_SOUTH_HANDSHAKES = 256;
const MAX_PTS_JUMP_PER_BATCH = 100_000;
const WS_TICKET_BODY_TIMEOUT_MS = 10_000;
const DEFAULT_MAX_WS_TICKETS_PER_ACCOUNT_PER_MINUTE = 60;
const DEFAULT_MAX_ROTATIONS_PER_AGENT_PER_HOUR = 5;
const DEFAULT_MAX_NORTHBOUND_INFLIGHT_RPCS = 32;
const DEFAULT_NORTHBOUND_RPC_TIMEOUT_MS = 30_000;
const DEFAULT_MAX_NORTHBOUND_CONNS_PER_ACCOUNT = 64;
const DEFAULT_MAX_NORTHBOUND_CONNS_GLOBAL = 4_096;

const HTTP_SERVER_OPTIONS: http.ServerOptions = {
  // 默认 5 分钟内必须收完请求体，会切断大文件上传；与单条流的最长时间一致。
  // 各 JSON 控制面 API 均在 `readBoundedBody` 中另行强制 10 秒短请求体超时防 Slowloris。
  requestTimeout: ENDPOINT_STREAM_LIMITS.MAX_LIFETIME_MS,
  // 安静的 SSE 不写数据，靠它发现已经消失的调用方。
  keepAlive: true,
  keepAliveInitialDelay: 30_000,
};

interface RemoteAgentControlSession {
  readonly agentId: string;
  readonly accountId: string;
  /** 连接内轮换密钥时更新。 */
  credentialId: string;
  /** 最近一次开始核对且通过的单调时刻；只为刚核对过的连接续租。 */
  credentialCheckedAtMs: number;
  lastPongNonce: string | undefined;
  /** 本连接握手时下发的 `nonce`，每次成功轮换密钥后刷新以防重放。 */
  handshakeNonce: string;
  readonly livenessProbes: Map<string, () => void>;
  readonly connId: string;
  readonly workerBootId: string;
  readonly workerConnSeq: number;
  readonly authorityEpoch: number;
  readonly ws: WebSocket;
  readonly handle: AgentConnectionHandle;
  readonly heartbeat: BidirectionalHeartbeatMonitor;
  readonly scope: Scope.Closeable;
  readonly pendingRpcs: Map<
    string,
    Deferred.Deferred<{ readonly hostEventLogId: string; readonly result: unknown }, ProtocolInvariantError>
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
  readonly spanRecorder: InMemorySpanRecorder;
  readonly initiatePodDrain: (nowMs?: number) => ReturnType<PodDrainStateMachine["initiateDrain"]>;
  readonly revokeAgent: (
    accountId: string,
    agentId: string,
  ) => ReturnType<StatelessAgentGateway["revokeAgentCredential"]>;
  readonly terminateNorthboundSocketsForAccountForTest: (accountId: string) => number;
  readonly blackholeNorthboundSocketsForAccountForTest: (accountId: string) => number;
  /** 让该 Agent 当前这条控制连接半开：宿主机发来的帧全部丢失、心跳得不到应答，直到被判死。新连接不受影响。 */
  readonly blackholeSouthControlSocketForAgentForTest: (agentId: string) => void;
  readonly sendRawCorruptFrameToAccountForTest: (accountId: string, rawText: string) => number;
  readonly northboundOutputStatsForAccountForTest: (accountId: string) => readonly OutputRelayStats[];
  readonly debugSouthControlClients: () => ReadonlySet<WebSocket>;
  readonly debugSouthDataClients: () => ReadonlySet<WebSocket>;
  readonly getActiveSouthControlHandleForTest: (agentId: string) => AgentConnectionHandle | null;
  readonly callSouthControlRpcForTest: <T>(
    agentId: string,
    accountId: string | null,
    method: Extract<SouthboundControlGatewayToHostFrame, { type: "SOUTH_RPC_REQ" }>["method"],
    params: Record<string, unknown>,
  ) => Promise<{ readonly hostEventLogId: string; readonly result: T }>;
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
  /** `/metrics` 的独立访问令牌（支持 `Redacted<string>`）；启用 `trustForwardedFor` 后必须配置才开放 `/metrics`。 */
  readonly metricsToken?: string | SecretString;
  readonly cellRoutingChar?: string;
  readonly credentialRecheckMs?: number;
  /** 云端编排方的身份验证；未配置时不提供启动接口。 */
  readonly orchestratorAuthenticator?: OrchestratorAuthenticator;
  /** 签发机器票据的密钥。多副本必须使用同一把；缺省时现场生成，只适合单副本。 */
  readonly machineTicketSigner?: MachineTicketSigner;
  /** 仅供测试缩短等待；`leaseMs` 须与宿主机的租约时长一致。 */
  readonly leaseTimings?: { readonly propagationMs: number; readonly leaseMs: number };
  readonly southHeartbeatIntervalMs?: number;
  readonly southHandshakeTimeoutMs?: number;
  readonly maxPendingSouthHandshakes?: number;
  readonly maxSouthUpgradesPerSourcePerMinute?: number;
  readonly maxWsTicketsPerAccountPerMinute?: number;
  readonly maxRotationsPerAgentPerHour?: number;
  readonly maxNorthboundInFlightRpcs?: number;
  readonly northboundRpcTimeoutMs?: number;
  readonly maxNorthboundConnectionsPerAccount?: number;
  readonly maxNorthboundConnections?: number;
  readonly maxPendingEnrollments?: number;
  readonly forwardIdleCloseMs?: number;
  readonly endpointDialBudgetMs?: number;
  readonly endpointResponseHeadTimeoutMs?: number;
  readonly endpointMaxLifetimeMs?: number;
  readonly northboundOutputHighWaterBytes?: number;
  readonly northboundOutputMaxTotalBytes?: number;
  readonly northboundOutputMaxRunTailBytes?: number;
  /** 规范 §6.5 信箱正文静态加密器；提供后 `mailbox_commands.command_json` 只存密文信封。 */
  readonly mailboxCipher?: MailboxCipher;
  /** 摘流阶段时长（默认 30s 通知 / 75s 强制切断 / 105s 总优雅宽限）。 */
  readonly drainTimings?: {
    readonly batchSignalWindowMs?: number;
    readonly hardStreamCutoffOffsetMs?: number;
    readonly totalGraceBudgetMs?: number;
  };
  /** 仅供模型精化重放测试关闭 `SOUTH_HELLO` 后的自动派发，由驱动逐步调度真实网络派发。 */
  readonly disableAutoDispatchForTest?: boolean;
  readonly platform?: PlatformLayer;
}): Promise<LiveGatewayServerHandle> {
  const platform = opts.platform ?? platformLive;
  const spanRecorder = makeInMemorySpanRecorder();
  const redactedMetricsToken = makeOptionalSecret(opts.metricsToken, "metricsToken");
  const runtime = ManagedRuntime.make(
    Layer.mergeAll(
      platform,
      spanRecorder.layer,
      makeStarlinkLoggerLayer({ mode: "silent" }),
    ),
  );
  const { timers, random } = await runtime.runPromise(openPlatform);
  const cloudStatePubSub = await runtime.runPromise(PubSub.sliding<string>(256));
  const notifyCloudState = (reason: string): void => {
    PubSub.publishUnsafe(cloudStatePubSub, reason);
  };
  const northboundEventsPubSub = await runtime.runPromise(
    PubSub.sliding<{ readonly ws: WebSocket; readonly frame: NorthboundDownlinkFrame }>(1024),
  );
  const onlineLeaseMs = opts.onlineLeaseMs ?? 30_000;
  const clusterId = opts.clusterId ?? "cell-local-1";
  const gatewayId = opts.gatewayId ?? "gw-1";
  const gatewayBootId = opts.bootId ?? `gboot_${randomUUID()}`;
  const southHeartbeatIntervalMs = opts.southHeartbeatIntervalMs ?? 20_000;
  const maxPendingSouthHandshakes =
    opts.maxPendingSouthHandshakes ?? DEFAULT_MAX_PENDING_SOUTH_HANDSHAKES;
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
  const kernel = new StatelessAgentGateway(db, {
    previousLeaseMs: propagationMs + leaseMs,
    now: timers.now,
    mailboxCipher: opts.mailboxCipher,
  });
  const directory = new MultiClusterDirectory();
  const securityGate = new ByomSecurityGate();
  const hardDrainCutoffOffsetMs = opts.drainTimings?.hardStreamCutoffOffsetMs ?? 75_000;
  const podDrain = new PodDrainStateMachine(opts.drainTimings);
  const podMemoryBudget = new PodMemoryBudget();

  directory.renewGatewayProcessLease({
    clusterId,
    gatewayId,
    bootId: gatewayBootId,
    internalEndpoint: "127.0.0.1",
    draining: false,
    nowMs: timers.now(),
    ttlMs: 3_600_000,
  });

  /** 监听成功后确定；在此之前不会有请求到达。 */
  let audience = "";
  const machines = new MachineHub({
    registry: kernel.registry,
    bindings: kernel.machineBindings,
    presence: kernel.machinePresence,
    onAgentUnblocked: (agentId) => dispatchReady(agentId),
    signer: opts.machineTicketSigner ?? (await makeMachineTicketSigner()),
    memory: podMemoryBudget,
    timers,
    allowLoopbackDirect: () => isLoopbackOrigin(audience),
  });

  const stoppingDeferred = Deferred.makeUnsafe<void>();

  const controlSessions = new Map<string, RemoteAgentControlSession>();
  const dataSocketsByAgent = new Map<
    string,
    Map<WebSocket, { credentialId: string; readonly connection: TunnelConnection }>
  >();
  const forwardPoolsByAgent = new Map<string, OnDemandForwardPool<ForwardTunnel>>();
  type OutputStreamFrame = Extract<NorthboundDownlinkFrame, { readonly type: "OUTPUT_STREAM_FRAME" }>;
  const northboundSocketsByAccount = new Map<string, Set<WebSocket>>();
  const northboundOutputRelays = new WeakMap<WebSocket, BoundedOutputRelay<OutputStreamFrame>>();
  const blackholedNorthboundSockets = new WeakSet<WebSocket>();
  const blackholedSouthControlSockets = new WeakSet<WebSocket>();
  let nextSouthRpcSeq = 1;
  let nextSouthConnSeq = 1;

  const getOrCreateForwardPool = (agentId: string): OnDemandForwardPool<ForwardTunnel> => {
    let pool = forwardPoolsByAgent.get(agentId);
    if (!pool) {
      pool = new OnDemandForwardPool<ForwardTunnel>({
        backoff: new TunnelBackoffController({ baseMs: 150, capMs: 3_000, minDialBudgetMs: 100, rng: random }),
        idleBaseMs: forwardIdleCloseMs,
        rng: random,
        // 只能请宿主机拨过来；连接到达后由 `openDataTunnel` 交给池，拨号随之完成。
        dial: (attemptEpoch) =>
          Effect.suspend(() => {
            const ctrl = controlSessions.get(agentId);
            if (!ctrl || !ctrl.handle.active || ctrl.ws.readyState !== ctrl.ws.OPEN) {
              return Effect.fail(
                new ProtocolInvariantError("AGENT_OFFLINE", `Agent ${agentId} is offline`, true),
              );
            }
            sendJson(ctrl.ws, {
              type: "ENSURE_FORWARD_TUNNEL",
              pool: "forward",
              requestId: `fwd_dial_${agentId}_${attemptEpoch}`,
              targetClusterId: clusterId,
              deadlineMs: timers.now() + endpointDialBudgetMs,
            } satisfies SouthboundControlGatewayToHostFrame);
            return Effect.never;
          }),
      });
      forwardPoolsByAgent.set(agentId, pool);
    }
    return pool;
  };

  /** 不论连接因何结束，在途请求的结果都是未知，不能把结束的原因当作 Host 的答复。 */
  const failPendingRpcs = (session: RemoteAgentControlSession, { message }: ProtocolInvariantError): void => {
    const err = new ProtocolInvariantError("AGENT_TRANSPORT_INTERRUPTED", message, true);
    for (const d of session.pendingRpcs.values()) Deferred.doneUnsafe(d, Exit.fail(err));
    session.pendingRpcs.clear();
  };

  const serverScope = await runtime.runPromise(Scope.make());
  const drainCutoffFiber = await runtime.runPromise(
    FiberHandle.make<void, never>().pipe(Scope.provide(serverScope)),
  );
  const southHeartbeatFibers = await runtime.runPromise(
    FiberMap.make<string, void, never>().pipe(Scope.provide(serverScope)),
  );
  const handshakeFibers = await runtime.runPromise(
    FiberSet.make<void, never>().pipe(Scope.provide(serverScope)),
  );
  const northboundConnCountsTx = await runtime.runPromise(TxHashMap.make<string, number>());
  if (redactedMetricsToken) {
    await runtime.runPromise(
      Scope.addFinalizer(
        serverScope,
        Effect.sync(() => wipeSecret(redactedMetricsToken)),
      ),
    );
  }

  let closingServer = false;
  const forkHandshake = (effect: Effect.Effect<void, never>) =>
    closingServer ? null : runtime.runSync(FiberSet.run(handshakeFibers, effect));
  const retireControlSession = (
    session: RemoteAgentControlSession,
    err: ProtocolInvariantError,
  ): void => {
    if (!closingServer) {
      void runtime.runFork(FiberMap.remove(southHeartbeatFibers, session.agentId));
      void runtime.runFork(Scope.close(session.scope, Exit.void));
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
      binding.connection.abort(err);
      closeSouthSocket(ws, err);
    }
    securityGate.recordAudit(`DISCONNECT agent=${agentId} credential=${credentialId} reason=${reason}`);
  };
  kernel.registry.setOnCredentialEnded((ended) => {
    machines.onCredentialEnded(ended);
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

  const enforceDrainCutoff = (cutoffNowMs: number): void => {
    const step = podDrain.advanceDrainClock(cutoffNowMs);
    if (step.phase !== "cutoff_75_90s") return;
    const err = new ProtocolInvariantError(
      "DRAIN_DEADLINE",
      "Gateway drain deadline reached; reconnect to a healthy Pod",
      true,
    );
    for (const session of [...controlSessions.values()]) {
      dropControlSession(session, err);
    }
    for (const [agentId, sockets] of [...dataSocketsByAgent.entries()]) {
      for (const [ws, binding] of [...sockets.entries()]) {
        sockets.delete(ws);
        binding.connection.abort(err);
        closeSouthSocket(ws, err);
      }
      dataSocketsByAgent.delete(agentId);
    }
    for (const pool of forwardPoolsByAgent.values()) {
      void runtime.runPromise(pool.shutdown()).catch(() => {});
    }
    for (const ws of wssNorthbound.clients) {
      ws.close(1012, "DRAIN_DEADLINE");
    }
  };

  const initiatePodDrain: LiveGatewayServerHandle["initiatePodDrain"] = (nowMs = timers.now()) => {
    const res = podDrain.initiateDrain(nowMs);
    if (res.newlyEntered) {
      Deferred.doneUnsafe(stoppingDeferred, Exit.void);
      directory.markGatewayDraining({
        clusterId,
        gatewayId,
        bootId: gatewayBootId,
      });
      machines.dropAll(
        new ProtocolInvariantError("GATEWAY_DRAINING", "Gateway Pod is draining; reconnect", true),
      );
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
        const fwd = forwardPoolsByAgent.get(df.agentId)?.current;
        if (fwd && fwd.connId === df.connId) {
          fwd.connection.sendMessage(
            JSON.stringify({
              type: "FWD_DRAIN",
              earliestRedialAtMs: df.earliestRedialAtMs,
              spreadMs: df.spreadMs,
              hardCloseAtMs: df.hardCloseAtMs,
            } satisfies SouthboundDataFrame),
          );
        }
      }
      // 满 hardDrainCutoffOffsetMs（默认 75 秒）自动推进摘流时钟并强制切断所有残余连接与在途流。
      runtime.runFork(
        FiberHandle.run(
          drainCutoffFiber,
          Effect.andThen(
            Effect.sleep(`${hardDrainCutoffOffsetMs} millis`),
            Effect.sync(() => enforceDrainCutoff(nowMs + hardDrainCutoffOffsetMs)),
          ),
        ),
      );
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
        const checkedAtMs = timers.monotonic();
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
    try {
      machines.recheck();
    } catch {
      // 控制面暂不可用时保留连接，下次再查。
    }
    // 别的副本收下的指令、连在别的副本上的机器，都没有通知，在这里补上。
    for (const agentId of controlSessions.keys()) dispatchReady(agentId);
  };
  const recheckIntervalMs = opts.credentialRecheckMs ?? CREDENTIAL_RECHECK_MS;
  await runtime.runPromise(
    Effect.forkIn(
      Effect.repeat(Effect.sync(recheckConnections), pollSchedule(recheckIntervalMs)),
      serverScope,
    ),
  );
  await runtime.runPromise(
    Effect.forkIn(
      Stream.fromPubSub(northboundEventsPubSub).pipe(
        Stream.runForEach(({ ws, frame }) =>
          Effect.sync(() => {
            if (!blackholedNorthboundSockets.has(ws) && ws.readyState === ws.OPEN) {
              sendJson(ws, frame);
            }
          }),
        ),
      ),
      serverScope,
    ),
  );

  const southUpgrades = new SourceRateLimiter({
    limit: opts.maxSouthUpgradesPerSourcePerMinute ?? MAX_SOUTH_UPGRADES_PER_SOURCE_PER_MINUTE,
    windowMs: 60_000,
  });
  const wsTicketAccountLimiter = new SourceRateLimiter({
    limit: opts.maxWsTicketsPerAccountPerMinute ?? DEFAULT_MAX_WS_TICKETS_PER_ACCOUNT_PER_MINUTE,
    windowMs: 60_000,
  });
  const credentialRotations = new SourceRateLimiter({
    limit: opts.maxRotationsPerAgentPerHour ?? DEFAULT_MAX_ROTATIONS_PER_AGENT_PER_HOUR,
    windowMs: 60 * 60_000,
  });
  const maxNorthboundInFlightRpcs =
    opts.maxNorthboundInFlightRpcs ?? DEFAULT_MAX_NORTHBOUND_INFLIGHT_RPCS;
  // 按账号分区的公平信号量：高负载租户无法饿死其他租户的北向 RPC 调度。
  const northboundRpcGate = PartitionedSemaphore.makeUnsafe<string>({
    permits: Math.max(maxNorthboundInFlightRpcs * 8, 64),
  });
  const northboundRpcTimeoutMs =
    opts.northboundRpcTimeoutMs ?? DEFAULT_NORTHBOUND_RPC_TIMEOUT_MS;
  const maxNorthboundConnectionsPerAccount =
    opts.maxNorthboundConnectionsPerAccount ?? DEFAULT_MAX_NORTHBOUND_CONNS_PER_ACCOUNT;
  const maxNorthboundConnections =
    opts.maxNorthboundConnections ?? DEFAULT_MAX_NORTHBOUND_CONNS_GLOBAL;
  let pendingSouthHandshakes = 0;
  const sourceAddress = (req: http.IncomingMessage): string => {
    if (opts.trustForwardedFor) {
      const rawHeader = req.headers["x-forwarded-for"];
      const rawText = Array.isArray(rawHeader) ? rawHeader.at(-1) : rawHeader;
      const candidate = typeof rawText === "string" ? rawText.split(",").at(-1)?.trim() ?? "" : "";
      if (candidate.length > 0 && candidate.length <= 64 && isIP(candidate) !== 0) {
        return candidate;
      }
    }
    const remote = req.socket.remoteAddress ?? "unknown";
    return remote.length <= 64 && !/[\s\x00-\x1f\x7f]/.test(remote) ? remote : "unknown";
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
      if (expectedAccountId !== null) {
        const reg = kernel.registry.find(agentId);
        if (reg && reg.accountId !== expectedAccountId) {
          return yield* Effect.fail(
            new ProtocolInvariantError("AUTH_FORBIDDEN", "Cross-account access denied", false),
          );
        }
      }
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
        Effect.timeoutOrElse({
          duration: `${northboundRpcTimeoutMs} millis`,
          orElse: () =>
            Effect.fail(
              new ProtocolInvariantError(
                "AGENT_RPC_TIMEOUT",
                `Timed out waiting for host RPC ${method}`,
                true,
              ),
            ),
        }),
        Effect.ensuring(
          Effect.sync(() => {
            session.pendingRpcs.delete(rpcId);
          }),
        ),
      );
      return { hostEventLogId: res.hostEventLogId, result: res.result as T };
    });

  /** 用户主动读取大脑里的内容。云端大脑若在休眠，这次仍返回离线，但会被唤醒；在运行则不急着休眠。 */
  const readFromHost: typeof callRemoteHostRpc = (agentId, accountId, method, params) =>
    Effect.suspend(() => {
      if (accountId !== null) {
        const reg = kernel.registry.find(agentId);
        if (reg && reg.accountId !== accountId) {
          return Effect.fail(
            new ProtocolInvariantError("AUTH_FORBIDDEN", "Cross-account access denied", false),
          );
        }
        if (reg && reg.accountId === accountId && !reg.revoked) {
          try {
            kernel.cloudAgents.requestWake(accountId, agentId, timers.now());
            notifyCloudState(`wake:${agentId}`);
          } catch {
            // 唤醒失败不阻断正常离线/错误路径
          }
        }
      }
      return callRemoteHostRpc(agentId, accountId, method, params);
    });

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
    }).pipe(Scope.provide(serverScope)),
  );
  const dispatchReady = (agentId: string): void => {
    if (closingServer || opts.disableAutoDispatchForTest) return;
    void runtime.runPromise(dispatcher.dispatchReady(agentId)).catch(() => {});
  };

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
  const wssSouthMachine = new WebSocketServer({
    noServer: true,
    maxPayload: 256 * 1024,
  });

  const authenticateClient = (
    authorizationHeader: string | undefined,
    required: ClientScope | null,
  ): Effect.Effect<ClientPrincipal, ProtocolInvariantError> =>
    authenticateBearer(opts.clientAuthenticator, authorizationHeader).pipe(
      Effect.tap((principal) =>
        Effect.try({
          try: () => assertScope(principal, required, timers.now()),
          catch: (err) => err as ProtocolInvariantError,
        }),
      ),
    );

  /** 仅用于 `/a/{agentId}/*` 原始流式反向隧道入口的鉴权包装。 */
  const withPrincipal = (
    req: http.IncomingMessage,
    res: http.ServerResponse,
    required: ClientScope | null,
    handle: (principal: ClientPrincipal) => void,
  ): void => {
    if (closingServer) {
      res.destroy();
      return;
    }
    void runtime
      .runPromise(Effect.exit(authenticateClient(req.headers.authorization, required)))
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

  const relayThroughTunnel = makeTunnelRelay({
    fork: (effect) => (closingServer ? null : runtime.runFork(effect)),
    responseHeadTimeoutMs: opts.endpointResponseHeadTimeoutMs,
    maxLifetimeMs: opts.endpointMaxLifetimeMs,
  });
  const proxyEndpointRequest = makeEndpointProxy({
    kernel,
    securityGate,
    poolFor: getOrCreateForwardPool,
    isDraining: () => podDrain.isDraining,
    relay: relayThroughTunnel,
    dialBudgetMs: endpointDialBudgetMs,
  });

  const toWsTicketDomainError = (err: unknown): StarlinkDomainError => {
    if (err instanceof ProtocolInvariantError) {
      if (err.code === "TOO_MANY_REQUESTS") {
        return new RateLimitError({ code: err.code, message: err.message, retryable: err.retryable });
      }
      if (authHttpStatus(err) !== null) {
        return new AuthError({ code: err.code, message: err.message, retryable: err.retryable });
      }
      return fromProtocolInvariantError(err);
    }
    return new ValidationError({
      code: "INVALID_WS_TICKET_REQUEST",
      message: err instanceof Error ? err.message : String(err),
      retryable: false,
    });
  };

  const wsTicketErrorToHttp = (err: StarlinkDomainError) => {
    const authStatus = authHttpStatus(new ProtocolInvariantError(err.code, err.message, err.retryable));
    const status =
      authStatus ??
      (err.code === "REQUEST_BODY_TOO_LARGE"
        ? 413
        : err.code === "REQUEST_BODY_TIMEOUT"
          ? 408
          : err.code === "TOO_MANY_REQUESTS" || err._tag === "RateLimitError"
            ? 429
            : 400);
    return Effect.succeed(
      jsonHttpResponse(
        { code: err.code, message: err.message, retryable: err.retryable },
        {
          status,
          headers: {
            connection: "close",
            ...(status === 401 ? { "www-authenticate": "Bearer" } : {}),
            ...(status === 429 ? { "retry-after": "5" } : {}),
            ...(status === 503 ? { "retry-after": "3" } : {}),
          },
        },
      ),
    );
  };

  const gatewayHttpRouter = await runtime.runPromise(
    Effect.gen(function* () {
      const router = yield* HttpRouter.make;
      yield* router.add("GET", "/healthz", () =>
        Effect.sync(() =>
          podDrain.isDraining
            ? jsonHttpResponse(
                { ok: false, draining: true, nowMs: timers.now() },
                { status: 503, headers: { "retry-after": "5" } },
              )
            : jsonHttpResponse({ ok: true, draining: false, nowMs: timers.now() }),
        ),
      );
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
      yield* router.add("POST", "/v1/ws-tickets", (request) =>
        Effect.gen(function* () {
          const principal = yield* authenticateClient(request.headers["authorization"], null).pipe(
            Effect.mapError(toWsTicketDomainError),
          );
          if (!wsTicketAccountLimiter.tryAcquire(principal.accountId, timers.monotonic())) {
            return yield* Effect.fail(
              new RateLimitError({
                code: "TOO_MANY_REQUESTS",
                message: "Too many wsTicket requests for this account",
                retryable: true,
              }),
            );
          }
          const rawBody = yield* readEffectTextBody(request, {
            maxBytes: PROTOCOL_LIMITS.MAILBOX_MAX_COMMAND_BYTES,
            timeoutMs: WS_TICKET_BODY_TIMEOUT_MS,
          });
          const parsedRes = safeParseJsonText(rawBody, PROTOCOL_LIMITS.MAILBOX_MAX_COMMAND_BYTES);
          if (!parsedRes.ok) {
            return yield* Effect.fail(
              new ValidationError({
                code: "INVALID_WS_TICKET_REQUEST",
                message: parsedRes.reason,
                retryable: false,
              }),
            );
          }
          const parsed = parsedRes.value as Partial<IssueWsTicketRequest> | null;
          if (
            !parsed ||
            typeof parsed !== "object" ||
            Array.isArray(parsed) ||
            typeof parsed.deviceId !== "string"
          ) {
            return yield* Effect.fail(
              new ValidationError({
                code: "INVALID_WS_TICKET_REQUEST",
                message: "deviceId must be a non-empty string",
                retryable: false,
              }),
            );
          }
          const issued: IssueWsTicketResponse = yield* Effect.try({
            try: () => {
              assertRoutingIdentifierBounds("deviceId", parsed.deviceId!);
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
              const nowMs = timers.now();
              return {
                ...kernel.issueWsTicket({ principal, deviceId: parsed.deviceId!, nowMs }),
                accountId: principal.accountId,
                authorizationTtlMs: Math.max(0, principal.expiresAtMs - nowMs),
              };
            },
            catch: toWsTicketDomainError,
          });
          return jsonHttpResponse(issued, { status: 200, headers: { "cache-control": "no-store" } });
        }).pipe(
          Effect.withSpan("gateway.http.ws_ticket"),
          Effect.catchTags({
            AuthError: wsTicketErrorToHttp,
            RateLimitError: wsTicketErrorToHttp,
            ValidationError: wsTicketErrorToHttp,
            MailboxError: wsTicketErrorToHttp,
            TunnelError: wsTicketErrorToHttp,
            MachineError: wsTicketErrorToHttp,
            ControlPlaneError: wsTicketErrorToHttp,
          }),
        ),
      );

      yield* registerAgentHttpRoutes(router, {
        enrollments: new EnrollmentService({
          registry: kernel.registry,
          cellRoutingChar: opts.cellRoutingChar,
          now: timers.now,
          monotonic: timers.monotonic,
          maxPendingEnrollments: opts.maxPendingEnrollments,
        }),
        audience: () => audience,
        sourceAddress,
        authenticateClient,
        authenticateOrchestrator:
          opts.orchestratorAuthenticator &&
          ((authHeader) => authenticateBearer(opts.orchestratorAuthenticator!, authHeader)),
        registry: kernel.registry,
        cloudAgents: kernel.cloudAgents,
        cloudStatePubSub,
        stopping: stoppingDeferred,
        timers,
        machineBindings: kernel.machineBindings,
        unbindAgent: (accountId, agentId) => {
          kernel.revokeAgentCredential(accountId, agentId);
          notifyCloudState(`unbind:${agentId}`);
        },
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

      return router;
    }),
  );

  /** 控制面 HTTP 接口已全部迁入 `gatewayHttpRouter`，此处仅保留 `/a/{agentId}/*` 原始流式反向隧道。 */
  const gatewayRawIntercept = (
    req: http.IncomingMessage,
    res: http.ServerResponse,
    reqUrl: URL,
  ): boolean => {
    if (reqUrl.pathname.startsWith("/a/")) {
      withPrincipal(req, res, "agent.endpoint", (principal) =>
        proxyEndpointRequest(req, res, reqUrl, principal.accountId),
      );
      return true;
    }
    return false;
  };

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
      const alive = await runtime.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const replied = yield* Deferred.make<void>();
            yield* Effect.acquireRelease(
              Effect.sync(() => {
                current.livenessProbes.set(nonce, () => {
                  Deferred.doneUnsafe(replied, Effect.void);
                });
                sendJson(current.ws, {
                  type: "SOUTH_PING",
                  nonce,
                  serverNowMs: timers.now(),
                } satisfies SouthboundControlGatewayToHostFrame);
              }),
              () =>
                Effect.sync(() => {
                  current.livenessProbes.delete(nonce);
                }),
            );
            const outcome = yield* Deferred.await(replied).pipe(
              Effect.timeoutOption(`${TAKEOVER_PROBE_MS} millis`),
            );
            return Option.isSome(outcome);
          }),
        ),
      );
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
    if (!credentialRotations.tryAcquire(session.agentId, timers.monotonic())) {
      throw new ProtocolInvariantError(
        "TOO_MANY_REQUESTS",
        "Too many credential rotations for this agent",
        false,
      );
    }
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
      nowMs: timers.now(),
    });
    // 单次消费后立即刷新 nonce，杜绝在同一连接上重放或无限制连环轮换。
    session.handshakeNonce = randomBytes(32).toString("base64url");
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
    const credentialCheckedAtMs = timers.monotonic();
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
      registeredAtMs: timers.now(),
    });
    podDrain.registerConnection(connId, agentId);

    const heartbeat = new BidirectionalHeartbeatMonitor({
      periodBaseMs: southHeartbeatIntervalMs,
      rng: random,
    });
    const sessionScope = Scope.forkUnsafe(serverScope);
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
      authorityEpoch,
      ws,
      handle,
      heartbeat,
      scope: sessionScope,
      pendingRpcs: new Map(),
    };
    controlSessions.set(agentId, session);

    if (southHeartbeatIntervalMs > 0) {
      runtime.runFork(
        FiberMap.run(
          southHeartbeatFibers,
          agentId,
          Effect.forever(
            Effect.andThen(
              Effect.sleep(`${southHeartbeatIntervalMs} millis`),
              Effect.sync(() => {
                if (ws.readyState !== ws.OPEN) return;
                if (blackholedSouthControlSockets.has(ws)) {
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
                    timers.monotonic() - session.credentialCheckedAtMs < propagationMs
                      ? session.lastPongNonce
                      : undefined,
                  serverNowMs: timers.now(),
                } satisfies SouthboundControlGatewayToHostFrame);
              }),
            ),
          ),
        ),
      );
    }

    ws.on("message", (raw) => {
      const decoded = decodeSouthboundControlHostToGatewayFrame(String(raw));
      if (!decoded.ok) {
        ws.close(decoded.code === "FRAME_TOO_LARGE" ? 1009 : 1007, decoded.code);
        return;
      }
      const frame = decoded.value;

      if (blackholedSouthControlSockets.has(ws)) {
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

      if (frame.type === "SOUTH_MACHINE_TICKET_REQ") {
        const { requestId } = frame;
        machines
          .issueTicket({
            agentId,
            authorityEpoch,
            connectionGeneration: handle.connectionGeneration,
          })
          .then(
            (grant) => ({ ok: true as const, grant }),
            (err: unknown) => ({ ok: false as const, error: toWireError(err) }),
          )
          .then((result) =>
            sendJson(ws, {
              type: "SOUTH_MACHINE_TICKET_RES",
              requestId,
              ...result,
            } satisfies SouthboundControlGatewayToHostFrame),
          );
        return;
      }

      if (frame.type === "SOUTH_HOST_STATE") {
        try {
          kernel.cloudAgents.recordHostState(session.handle, frame, timers.now());
          notifyCloudState(`host_state:${agentId}`);
        } catch (err) {
          // 没有记下就不能处理之后的应答，否则网关会以为大脑空闲。断开后宿主机重连时会再报告。
          if (controlSessions.get(agentId) !== session) return;
          dropControlSession(
            session,
            err instanceof ProtocolInvariantError
              ? err
              : new ProtocolInvariantError("CONTROL_PLANE_UNAVAILABLE", String(err), true),
          );
        }
        return;
      }

      if (frame.type === "SOUTH_COMMITTED_BATCH") {
        const batch = frame.batch as unknown as {
          pts?: unknown;
          byteSize?: unknown;
          events?: unknown;
        };
        const prevPts = frame.prevPts;
        const batchPts = batch?.pts;
        const byteSize = batch?.byteSize;
        const validPts =
          typeof prevPts === "number" &&
          Number.isSafeInteger(prevPts) &&
          prevPts >= 0 &&
          typeof batchPts === "number" &&
          Number.isSafeInteger(batchPts) &&
          batchPts >= prevPts &&
          batchPts - prevPts <= MAX_PTS_JUMP_PER_BATCH &&
          typeof byteSize === "number" &&
          Number.isSafeInteger(byteSize) &&
          byteSize >= 0 &&
          Array.isArray(batch?.events);
        if (!validPts) {
          securityGate.recordAudit(
            `REJECT invalid_committed_batch agent=${agentId} prevPts=${String(prevPts)} pts=${String(batchPts)}`,
          );
          ws.close(1008, "INVALID_COMMITTED_BATCH");
          return;
        }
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
        if (
          !Array.isArray(frame.signals) ||
          frame.signals.some(
            (s) =>
              !s ||
              typeof s !== "object" ||
              typeof s.pushId !== "string" ||
              s.pushId.length === 0 ||
              s.pushId.length > 256,
          )
        ) {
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
          Deferred.doneUnsafe(
            pending,
            Exit.succeed({
              hostEventLogId: frame.hostEventLogId,
              result: frame.result,
            }),
          );
        } else {
          Deferred.doneUnsafe(
            pending,
            Exit.fail(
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
      if (!closingServer) {
        runtime.runFork(setGauge(gatewayActiveSouthSessions, controlSessions.size));
      }
      notifyCloudState(`south_disconnect:${agentId}`);
    });

    const welcome: SouthboundControlGatewayToHostFrame = {
      type: "SOUTH_WELCOME",
      connectionGeneration: handle.connectionGeneration,
      authorityEpoch,
      serverNowMs: timers.now(),
      gatewayId,
      bootId: gatewayBootId,
      connId,
    };
    sendJson(ws, welcome);
    if (!closingServer) {
      runtime.runFork(
        Effect.gen(function* () {
          yield* incrementCounter(gatewaySouthHandshakesTotal);
          yield* setGauge(gatewayActiveSouthSessions, controlSessions.size);
        }).pipe(
          Effect.withSpan("south.handshake", {
            attributes: { connectionGeneration: handle.connectionGeneration },
          }),
        ),
      );
    }
    notifyCloudState(`south_connect:${agentId}`);

    dispatchReady(agentId);
  };

  const openDataTunnel = (ws: WebSocket, identity: SouthIdentity, hello: DataHello): void => {
    const { agentId, accountId, credentialId, workerBootId } = identity;
    kernel.registry.requireLeaseHolder(credentialId, workerBootId);

    const dataConnId = `sfwd_${++nextSouthConnSeq}`;
    const workerConnSeq = hello.workerConnSeq ?? 1;
    const pool = getOrCreateForwardPool(agentId);
    const receiveDataMessage = (text: string): void => {
      const decoded = decodeSouthboundDataFrame(text);
      if (!decoded.ok) {
        ws.close(decoded.code === "FRAME_TOO_LARGE" ? 1009 : 1007, decoded.code);
        return;
      }
      const frame = decoded.value;
      if (frame.type !== "DATA_OUTPUT_CHUNK") return;
      // 只有仍持有 Control 连接的 Agent 才能输出（B8、B10）。
      if (!controlSessions.get(agentId)?.handle.active) return;
      pool.noteTraffic(tunnel, timers.monotonic());
      const targets = northboundSocketsByAccount.get(accountId);
      if (!targets) return;
      const outFrame: OutputStreamFrame = {
        type: "OUTPUT_STREAM_FRAME",
        agentId,
        conversationId: frame.conversationId,
        runId: frame.runId,
        mode: frame.mode,
        chunk: frame.chunk,
      };
      for (const clientWs of targets) {
        if (!blackholedNorthboundSockets.has(clientWs)) {
          northboundOutputRelays.get(clientWs)?.enqueue(outFrame);
        }
      }
    };
    const connection = makeWebSocketTunnel({
      socket: ws,
      timers,
      memory: podMemoryBudget,
      onMessage: receiveDataMessage,
      onClosed: () => {
        dset.delete(ws);
        directory.unregisterWorkerRouteCas({
          pool: "forward",
          agentId,
          expectedGatewayId: gatewayId,
          expectedBootId: gatewayBootId,
          expectedConnId: dataConnId,
        });
        if (!closingServer) {
          void runtime.runPromise(pool.invalidateBrokenTunnel(tunnel, timers.monotonic())).catch(() => {});
        }
      },
    });
    const tunnel: ForwardTunnel = {
      connId: dataConnId,
      workerConnSeq,
      streamProtocol: hello.streamProtocol,
      connection,
    };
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
      registeredAtMs: timers.now(),
    });
    podDrain.registerConnection(dataConnId, agentId);

    const dset = dataSocketsByAgent.get(agentId) ?? new Map();
    dataSocketsByAgent.set(agentId, dset);
    dset.set(ws, { credentialId, connection });

    sendJson(ws, {
      type: "DATA_WELCOME",
      connId: dataConnId,
      gatewayId,
      bootId: gatewayBootId,
      serverNowMs: timers.now(),
      streamProtocol: ENDPOINT_STREAM_PROTOCOL,
    } satisfies SouthboundDataFrame);

    void runtime
      .runPromise(
        pool.adopt(
          tunnel,
          Effect.sync(() => ws.close(1000, "FORWARD_POOL_IDLE_CLOSE")),
        ),
      )
      .catch(() => {});
  };

  /** 直到确认 `101` 之前，升级请求与普通请求走同一套鉴权和错误应答。不是 WebSocket 时已经答复，返回空。 */
  const responseForUpgrade = (
    req: http.IncomingMessage,
    socket: Duplex,
  ): http.ServerResponse | null => {
    socket.on("error", () => {});
    const res = new http.ServerResponse(req);
    res.shouldKeepAlive = false;
    res.assignSocket(socket as Socket);
    res.once("finish", () => socket.end());
    if (req.headers.upgrade?.toLowerCase() === "websocket") return res;
    res.writeHead(501, { "Content-Type": "text/plain; charset=utf-8" });
    res.end("UPGRADE_NOT_SUPPORTED");
    return null;
  };

  const acceptEndpointUpgrade = (
    req: http.IncomingMessage,
    socket: Duplex,
    first: Buffer,
    reqUrl: URL,
  ): void => {
    const res = responseForUpgrade(req, socket);
    if (!res) return;
    withPrincipal(req, res, "agent.endpoint", (principal) =>
      proxyEndpointRequest(req, res, reqUrl, principal.accountId, { socket, first }),
    );
  };

  /** 大脑经网关连接机器（规范 §6.7）。票据原样转给机器，由机器决定是否放行。 */
  const acceptBrainUpgrade = (
    req: http.IncomingMessage,
    socket: Duplex,
    first: Buffer,
    machineId: string,
  ): void => {
    const res = responseForUpgrade(req, socket);
    if (!res) return;
    if (closingServer || podDrain.isDraining) {
      reportFailure(
        res,
        new ProtocolInvariantError(
          "GATEWAY_DRAINING",
          "Gateway Pod is draining; retry against healthy Pod",
          true,
        ),
      );
      return;
    }
    machines.authenticateBrain(req.headers.authorization, machineId).then(
      () => {
        if (closingServer || socket.destroyed) return;
        relayThroughTunnel({
          connect: machines
            .connectionTo(machineId)
            .pipe(Effect.map((connection) => ({ connection, workerConnSeq: 0 }))),
          path: "/",
          requestId: `brain_${randomUUID()}`,
          forwardsHeader: (name) =>
            name === "authorization" ||
            name === CODEX_VERSION_HEADER ||
            name.startsWith("sec-websocket-"),
          req,
          res,
          upgrade: { socket, first },
        });
      },
      (err: unknown) => {
        try {
          reportFailure(res, toProtocolError(err));
        } catch {
          socket.destroy();
        }
      },
    );
  };

  const handleUpgrade = (req: http.IncomingMessage, socket: Duplex, head: Buffer): void => {
    // Node.js 触发 upgrade 后会摘除 httpServer 内置的 socket 错误监听；必须立即兜底防止摘流/拒连窗口 ECONNRESET 崩进程。
    socket.on("error", () => {});
    const reqUrl = parseRequestUrl(req.url, "http://127.0.0.1");
    if (!reqUrl) {
      socket.end(formatRawHttpResponseHead(400, "Bad Request", { Connection: "close" }), () =>
        socket.destroy(),
      );
      return;
    }

    if (reqUrl.pathname.startsWith("/a/")) {
      acceptEndpointUpgrade(req, socket, head, reqUrl);
      return;
    }

    const brainTarget = /^\/m\/([A-Za-z0-9_-]+)$/.exec(reqUrl.pathname)?.[1];
    if (brainTarget !== undefined) {
      acceptBrainUpgrade(req, socket, head, brainTarget);
      return;
    }

    if (reqUrl.pathname === "/northbound") {
      if (closingServer || podDrain.isDraining || wssNorthbound.clients.size >= maxNorthboundConnections) {
        socket.end(
          formatRawHttpResponseHead(503, "Service Unavailable", {
            "Retry-After": "5",
            Connection: "close",
          }),
          () => socket.destroy(),
        );
        return;
      }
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
          nowMs: timers.now(),
          onFrame: (frame) => {
            if (!clientWsRef) return;
            const nowMs = timers.now();
            if (
              frame.type === "NOTIFY_DATA" ||
              frame.type === "NOTIFY_HINT" ||
              frame.type === "MAILBOX_UPDATED"
            ) {
              const wire: NorthboundDownlinkFrame = { ...frame, serverNowMs: nowMs };
              PubSub.publishUnsafe(northboundEventsPubSub, { ws: clientWsRef, frame: wire });
            }
          },
        });
      } catch {
        socket.end(formatRawHttpResponseHead(401, "Unauthorized", { Connection: "close" }), () =>
          socket.destroy(),
        );
        return;
      }

      if (closingServer) {
        kernel.disconnectDevice(session);
        socket.destroy();
        return;
      }
      const admitted = runtime.runSync(
        Effect.tx(
          Effect.gen(function* () {
            const cur = yield* TxHashMap.get(northboundConnCountsTx, session.accountId);
            const count = Option.isSome(cur) ? cur.value : 0;
            if (count >= maxNorthboundConnectionsPerAccount) return false;
            yield* TxHashMap.set(northboundConnCountsTx, session.accountId, count + 1);
            return true;
          }),
        ),
      );
      if (!admitted) {
        kernel.disconnectDevice(session);
        socket.end(
          formatRawHttpResponseHead(429, "Too Many Requests", {
            "Retry-After": "5",
            Connection: "close",
          }),
          () => socket.destroy(),
        );
        return;
      }

      let slotReleased = false;
      const releaseNorthboundSlot = (): void => {
        if (slotReleased) return;
        slotReleased = true;
        if (closingServer) return;
        runtime.runSync(
          Effect.tx(
            Effect.gen(function* () {
              const cur = yield* TxHashMap.get(northboundConnCountsTx, session.accountId);
              if (Option.isSome(cur) && cur.value > 1) {
                yield* TxHashMap.set(northboundConnCountsTx, session.accountId, cur.value - 1);
              } else {
                yield* TxHashMap.remove(northboundConnCountsTx, session.accountId);
              }
            }),
          ),
        );
      };
      // 防止 upgrade 握手半路断开导致 TxHashMap 槽位泄漏。
      socket.once("close", releaseNorthboundSlot);

      wssNorthbound.handleUpgrade(req, socket, head, (ws) => {
        ws.on("error", () => {});
        if (closingServer) {
          ws.terminate();
          return;
        }
        clientWsRef = ws;
        let accSet = northboundSocketsByAccount.get(session.accountId);
        if (!accSet) {
          accSet = new Set();
          northboundSocketsByAccount.set(session.accountId, accSet);
        }
        accSet.add(ws);
        runtime.runFork(setGauge(gatewayActiveNorthSessions, wssNorthbound.clients.size));
        const clientOutputRelay = new BoundedOutputRelay<OutputStreamFrame>({
          clock: timers.clock,
          keyOf: (frame) => `${frame.agentId}\0${frame.conversationId}\0${frame.runId}`,
          withPayload: (frame, mode, chunk) => ({ ...frame, mode, chunk }),
          isReady: () => ws.readyState === ws.OPEN && !blackholedNorthboundSockets.has(ws),
          bufferedAmount: () => ws.bufferedAmount,
          send: (frame) => sendJson(ws, frame),
          highWaterBytes: opts.northboundOutputHighWaterBytes,
          maxTotalBytes: opts.northboundOutputMaxTotalBytes,
          maxRunTailBytes: opts.northboundOutputMaxRunTailBytes,
        });
        northboundOutputRelays.set(ws, clientOutputRelay);

        // 每条北向连接拥有独立 Scope + FiberSet + Semaphore：连接关闭即自动中断全部在途 RPC 与定时器。
        const connScope = Scope.forkUnsafe(serverScope);
        const connRpcFibers = runtime.runSync(
          FiberSet.make<void, never>().pipe(Scope.provide(connScope)),
        );
        const rpcSlots = Semaphore.makeUnsafe(maxNorthboundInFlightRpcs);

        /** 授权到期即断开；续期后重新计时。 */
        const expiryFiber = runtime.runSync(
          FiberHandle.make<void, never>().pipe(Scope.provide(connScope)),
        );
        const armExpiryTimer = (): void => {
          if (closingServer) return;
          if (ws.readyState !== ws.OPEN) {
            runtime.runFork(FiberHandle.clear(expiryFiber));
            return;
          }
          const leftMs = session.authorization.expiresAtMs - timers.now();
          if (leftMs <= 0) {
            runtime.runFork(FiberHandle.clear(expiryFiber));
            ws.close(WS_CLOSE_AUTH_EXPIRED, "AUTH_EXPIRED");
            return;
          }
          runtime.runFork(
            FiberHandle.run(
              expiryFiber,
              Effect.andThen(
                Effect.sleep(`${Math.min(leftMs, MAX_TIMER_MS)} millis`),
                Effect.sync(armExpiryTimer),
              ),
            ),
          );
        };
        armExpiryTimer();

        ws.on("close", () => {
          accSet?.delete(ws);
          if (accSet && accSet.size === 0) {
            northboundSocketsByAccount.delete(session.accountId);
          }
          releaseNorthboundSlot();
          clientOutputRelay.close();
          if (!closingServer) {
            runtime.runFork(Scope.close(connScope, Exit.void));
            runtime.runFork(setGauge(gatewayActiveNorthSessions, wssNorthbound.clients.size));
          }
          // B2：按连接注销，旧连接迟到的关闭不会影响同一设备的新连接。
          kernel.disconnectDevice(session);
        });

        ws.on("message", (raw) => {
          if (blackholedNorthboundSockets.has(ws)) {
            return;
          }
          const decoded = decodeNorthboundRpcRequest(String(raw));
          if (!decoded.ok) {
            if (decoded.code === "MALFORMED_JSON" || decoded.code === "FRAME_TOO_LARGE") {
              ws.close(decoded.code === "FRAME_TOO_LARGE" ? 1009 : 1007, decoded.code);
              return;
            }
            if (decoded.rpcId !== undefined) {
              const knownMethods = new Set([
                "ping",
                "auth.refresh",
                "sync.getDifference",
                "sync.ack",
                "timeline.getRange",
                "chatList.loadOlder",
                "run.getPromptDetail",
                "recovery.getScope",
                "recovery.resumeQueue",
                "command.submit",
                "mailbox.listPending",
                "mailbox.cancel",
                "mailbox.getOutcome",
              ]);
              const code =
                decoded.method !== undefined && !knownMethods.has(decoded.method)
                  ? "RPC_METHOD_NOT_FOUND"
                  : decoded.method === "chatList.loadOlder"
                    ? "INVALID_CHAT_LIST_CURSOR"
                    : "INVALID_RPC_PARAMS";
              sendJson(ws, {
                type: "RPC_RES",
                rpcId: decoded.rpcId,
                ok: false,
                serverNowMs: timers.now(),
                error: { code, message: decoded.reason, retryable: false },
              } satisfies NorthboundDownlinkFrame);
            }
            return;
          }
          const msg = decoded.value;

          const handleReq = Effect.gen(function* () {
            yield* Effect.try({
              try: () => {
                const required = requiredScopeForRpc(msg);
                // 过期的连接仍可续期，其余请求一律拒绝。
                if (msg.method !== "auth.refresh") {
                  assertScope(session.authorization, required, timers.now());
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
                  authorizationTtlMs: Math.max(0, principal.expiresAtMs - timers.now()),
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
                }).pipe(
                  // 打开 App 就会同步，因此只在本账号名下的大脑确有新内容时才唤醒它（消除跨租户侧信道）。
                  Effect.tapError((err) =>
                    Effect.sync(() => {
                      if (err.code !== "AGENT_OFFLINE") return;
                      const reg = kernel.registry.find(msg.params.agentId);
                      if (!reg || reg.accountId !== session.accountId || reg.revoked) return;
                      if (kernel.cloudAgents.hasNewerThan(msg.params.agentId, msg.params)) {
                        try {
                          kernel.cloudAgents.requestWake(
                            session.accountId,
                            msg.params.agentId,
                            timers.now(),
                          );
                          notifyCloudState(`wake:${msg.params.agentId}`);
                        } catch {
                          // 唤醒失败不覆盖原 AGENT_OFFLINE 语义
                        }
                      }
                    }),
                  ),
                );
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
                yield* Effect.try({
                  try: () => kernel.registry.requireUsable(session.accountId, msg.params.agentId),
                  catch: (err) => err as ProtocolInvariantError,
                });
                kernel.markSynced(
                  session,
                  msg.params.agentId,
                  msg.params.eventLogId,
                  msg.params.toPts,
                );
                return { acked: true };
              }

              case "timeline.getRange": {
                const { hostEventLogId, result } = yield* readFromHost(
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
                const cur = msg.params.cursor;
                const { hostEventLogId, result } = yield* readFromHost(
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
                const { result } = yield* readFromHost(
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
                const { result } = yield* readFromHost(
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
                const { result } = yield* readFromHost(
                  msg.params.agentId,
                  session.accountId,
                  "host.resumeConversationQueue",
                  {
                    principalId: session.accountId,
                    commandId: msg.params.commandId,
                    conversationId: msg.params.conversationId,
                    expectedRecovery: msg.params.expectedRecovery,
                    // 一律使用服务端时钟，禁止采信客户端伪造的 nowMs。
                    nowMs: timers.now(),
                  },
                );
                return result;
              }

              case "command.submit": {
                const res = yield* dispatcher.submit({
                  accountId: session.accountId,
                  agentId: msg.params.agentId,
                  clientCommandId: msg.params.clientCommandId,
                  submittedEventLogId: msg.params.submittedEventLogId,
                  clientElapsedMs: msg.params.clientElapsedMs,
                  command: msg.params.command,
                });
                notifyCloudState(`submit:${msg.params.agentId}`);
                return res;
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
                notifyCloudState(`cancel:${msg.params.agentId}`);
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

          const rpcStartedAtMs = timers.monotonic();
          const spanName = msg.method === "command.submit" ? "rpc.submit" : `rpc.${msg.method}`;
          const instrumentedReq = Effect.gen(function* () {
            yield* incrementCounter(gatewayRpcRequestsTotal);
            return yield* northboundRpcGate.withPermit(session.accountId)(
              rpcSlots.withPermits(1)(handleReq),
            );
          }).pipe(
            Effect.tapError(() => incrementCounter(gatewayRpcErrorsTotal)),
            Effect.ensuring(
              Effect.suspend(() =>
                recordHistogram(gatewayRpcLatencyMs, Math.max(0, timers.monotonic() - rpcStartedAtMs)),
              ),
            ),
            Effect.withSpan(spanName, {
              attributes: { method: msg.method },
            }),
          );

          const dispatchRpc = Effect.exit(instrumentedReq).pipe(
            Effect.map((exit) => {
              if (blackholedNorthboundSockets.has(ws) || ws.readyState !== ws.OPEN) {
                return;
              }
              if (exit._tag === "Success") {
                const resFrame: NorthboundDownlinkFrame = {
                  type: "RPC_RES",
                  rpcId: msg.rpcId,
                  ok: true,
                  serverNowMs: timers.now(),
                  result: exit.value,
                };
                sendJson(ws, resFrame);
              } else if (!Cause.hasInterruptsOnly(exit.cause)) {
                const resFrame: NorthboundDownlinkFrame = {
                  type: "RPC_RES",
                  rpcId: msg.rpcId,
                  ok: false,
                  serverNowMs: timers.now(),
                  error: toWireError(Cause.squash(exit.cause)),
                };
                sendJson(ws, resFrame);
              }
            }),
          );

          if (closingServer) return;
          runtime.runFork(FiberSet.run(connRpcFibers, dispatchRpc));
        });
      });
      return;
    }

    if (reqUrl.pathname.startsWith("/southbound/")) {
      if (!southUpgrades.tryAcquire(sourceAddress(req), timers.monotonic())) {
        socket.end(
          formatRawHttpResponseHead(429, "Too Many Requests", {
            "Retry-After": "30",
            Connection: "close",
          }),
          () => socket.destroy(),
        );
        return;
      }
      if (pendingSouthHandshakes >= maxPendingSouthHandshakes) {
        securityGate.recordAudit(
          `REJECT south_handshake_cap pending=${pendingSouthHandshakes} source=${sourceAddress(req)}`,
        );
        socket.end(
          formatRawHttpResponseHead(503, "Service Unavailable", {
            "Retry-After": "5",
            Connection: "close",
          }),
          () => socket.destroy(),
        );
        return;
      }
    }

    const acquireHandshakeSlot = (): (() => void) => {
      pendingSouthHandshakes += 1;
      let released = false;
      return () => {
        if (released) return;
        released = true;
        pendingSouthHandshakes = Math.max(0, pendingSouthHandshakes - 1);
      };
    };

    if (reqUrl.pathname === "/southbound/control") {
      if (podDrain.isDraining) {
        podDrain.registerConnection(`draining_rej_${++nextSouthConnSeq}`, "draining");
        socket.end(
          formatRawHttpResponseHead(503, "Service Unavailable", {
            "Retry-After": "5",
            Connection: "close",
          }),
          () => socket.destroy(),
        );
        return;
      }

      const releaseSlot = acquireHandshakeSlot();
      socket.once("close", releaseSlot);
      wssSouthControl.handleUpgrade(req, socket, head, (ws) => {
        ws.on("error", () => {});
        startSouthHandshake<SouthHello>(ws, {
          registry: kernel.registry,
          pool: "control",
          helloType: "SOUTH_HELLO",
          audience,
          timers,
          timeoutMs: opts.southHandshakeTimeoutMs,
          routedAgentId: reqUrl.searchParams.get("agentId"),
          onAccepted: (identity, hello, nonce) => openControlSession(ws, identity, hello, nonce),
          onRejected: (reason) =>
            securityGate.recordAudit(
              `REJECT south_handshake pool=control reason=${reason} source=${sourceAddress(req)}`,
            ),
          onSettled: releaseSlot,
          fork: forkHandshake,
        });
      });
      return;
    }

    if (reqUrl.pathname === "/southbound/machine") {
      if (closingServer || podDrain.isDraining) {
        socket.end(
          formatRawHttpResponseHead(503, "Service Unavailable", {
            "Retry-After": "5",
            Connection: "close",
          }),
          () => socket.destroy(),
        );
        return;
      }
      const releaseSlot = acquireHandshakeSlot();
      socket.once("close", releaseSlot);
      wssSouthMachine.handleUpgrade(req, socket, head, (ws) => {
        ws.on("error", () => {});
        startSouthHandshake<MachineHello>(ws, {
          registry: kernel.registry,
          pool: "machine",
          helloType: "MACHINE_HELLO",
          audience,
          timers,
          timeoutMs: opts.southHandshakeTimeoutMs,
          routedAgentId: reqUrl.searchParams.get("machineId"),
          onAccepted: (identity, hello) => machines.accept(ws, identity, hello),
          onRejected: (reason) =>
            securityGate.recordAudit(
              `REJECT south_handshake pool=machine reason=${reason} source=${sourceAddress(req)}`,
            ),
          onSettled: releaseSlot,
          fork: forkHandshake,
        });
      });
      return;
    }

    if (reqUrl.pathname === "/southbound/data") {
      if (closingServer || podDrain.isDraining) {
        podDrain.registerConnection(`draining_drej_${++nextSouthConnSeq}`, "draining");
        socket.end(
          formatRawHttpResponseHead(503, "Service Unavailable", {
            "Retry-After": "5",
            Connection: "close",
          }),
          () => socket.destroy(),
        );
        return;
      }

      const releaseSlot = acquireHandshakeSlot();
      socket.once("close", releaseSlot);
      wssSouthData.handleUpgrade(req, socket, head, (ws) => {
        ws.on("error", () => {});
        startSouthHandshake<DataHello>(ws, {
          registry: kernel.registry,
          pool: "forward",
          helloType: "DATA_HELLO",
          audience,
          timers,
          timeoutMs: opts.southHandshakeTimeoutMs,
          routedAgentId: reqUrl.searchParams.get("agentId"),
          onAccepted: (identity, hello) => openDataTunnel(ws, identity, hello),
          onRejected: (reason) =>
            securityGate.recordAudit(
              `REJECT south_handshake pool=forward reason=${reason} source=${sourceAddress(req)}`,
            ),
          onSettled: releaseSlot,
          fork: forkHandshake,
        });
      });
      return;
    }

    socket.destroy();
  };

  const { port } = await runtime.runPromise(
    acquireEffectHttpServer({
      host: "127.0.0.1",
      port: opts.port ?? 0,
      serverOptions: HTTP_SERVER_OPTIONS,
      app: routerToHttpApp(gatewayHttpRouter, { error: "Not Found" }),
      rawIntercept: gatewayRawIntercept,
      onUpgrade: handleUpgrade,
      malformedUrlBody: {
        code: "INVALID_REQUEST",
        message: "Malformed request URL",
        retryable: false,
      },
    }).pipe(Scope.provide(serverScope)),
  );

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
    spanRecorder,
    initiatePodDrain,
    revokeAgent: (accountId, agentId) => {
      const res = kernel.revokeAgentCredential(accountId, agentId);
      notifyCloudState(`revoke:${agentId}`);
      return res;
    },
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
    blackholeSouthControlSocketForAgentForTest: (agentId) => {
      const session = controlSessions.get(agentId);
      if (!session) throw new Error(`NO_CONTROL_SESSION: ${agentId}`);
      blackholedSouthControlSockets.add(session.ws);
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
    northboundOutputStatsForAccountForTest: (accountId) => {
      const set = northboundSocketsByAccount.get(accountId);
      if (!set) return [];
      const stats: OutputRelayStats[] = [];
      for (const ws of set) {
        const relay = northboundOutputRelays.get(ws);
        if (relay) stats.push(relay.stats);
      }
      return stats;
    },
    debugSouthControlClients: () => wssSouthControl.clients,
    debugSouthDataClients: () => wssSouthData.clients,
    getActiveSouthControlHandleForTest: (agentId) => {
      const session = controlSessions.get(agentId);
      return session && session.handle.active && session.ws.readyState === session.ws.OPEN
        ? session.handle
        : null;
    },
    callSouthControlRpcForTest: (agentId, accountId, method, params) =>
      runtime.runPromise(callRemoteHostRpc(agentId, accountId, method, params)),
    close: async () => {
      closingServer = true;
      Deferred.doneUnsafe(stoppingDeferred, Exit.void);
      for (const pool of forwardPoolsByAgent.values()) {
        await runtime.runPromise(pool.shutdown()).catch(() => {});
      }
      for (const ws of wssNorthbound.clients) {
        northboundOutputRelays.get(ws)?.close();
        ws.terminate();
      }
      for (const ws of wssSouthControl.clients) ws.terminate();
      for (const ws of wssSouthData.clients) ws.terminate();
      for (const ws of wssSouthMachine.clients) ws.terminate();
      await runtime.runPromise(Scope.close(serverScope, Exit.void));
      await runtime.dispose();
      try {
        db.close();
      } catch {
        // already closed
      }
    },
  };
}
