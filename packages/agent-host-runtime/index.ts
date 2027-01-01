/**
 * `packages/agent-host-runtime` — Effect v4 Agent Host Daemon wrapping the full `v6.0`
 * 14-table SQLite WAL `EventSink` kernel + `Starlink-Forward` On-Demand Reverse Tunnel
 * (`1` permanent `Control/Notify` WSS + `0..1` on-demand `Data/Forward` WSS with single-flight dial,
 * `SOUTH_PUB_ACK` half-open survival, `WorkerActiveConnectionFence`, and streaming HTTP Endpoint forwarding)
 * + Real OS Subprocess `opencode acp` Provider.
 */
import { randomUUID } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import { WebSocket } from "ws";

import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Queue from "effect/Queue";
import * as Semaphore from "effect/Semaphore";

import {
  AGENT_JWS_TYPE,
  CONTROL_PROTOCOL_VERSION,
  ENDPOINT_STREAM_PROTOCOL,
  ProtocolInvariantError,
  WS_CLOSE_AGENT_ALREADY_RUNNING,
  WS_CLOSE_CREDENTIAL_REJECTED,
  gatewayAudience,
  isCredentialRejection,
  type ChatListSortTuple,
  type ConversationFolder,
  type EndpointRequestHead,
  type ExpectedRecoveryScope,
  type MachineTicketGrant,
  type MailboxCommand,
  type SouthboundControlGatewayToHostFrame,
  type SouthboundControlHostToGatewayFrame,
  type RotationProofClaims,
  type SouthProofClaims,
  type SouthboundChallengeFrame,
  type SouthboundDataFrame,
  type SouthboundPoolKind,
  type WireErrorPayload,
} from "@starlink/gateway-contracts";
import {
  BidirectionalHeartbeatMonitor,
  TunnelBackoffController,
  WorkerActiveConnectionFence,
} from "@starlink/tunnel-forward";
import type { InboundTunnelStream, TunnelConnection } from "@starlink/tunnel-forward/transport";
import { makeWebSocketTunnel } from "@starlink/tunnel-forward/webSocketTunnel";
import {
  NO_KEYS,
  defaultKeyFilePath,
  generateHostKey,
  lockHostData,
  makeFileHostKeyStore,
  signWithHostKey,
  type HostKey,
  type HostKeyStore,
} from "@starlink/device-identity";
import {
  endpointNotConfigured,
  makeLocalEndpointServer,
  parseEndpointOrigin,
} from "@starlink/tunnel-forward/localEndpoint";
import { AuthorityLease } from "./authorityLease.ts";
import {
  clearDisasterRecoveryFlag,
  prepareHostDatabase,
  readHostIdentity,
} from "./hostIdentity.ts";
import { openPlatform, platformLive, type PlatformLayer } from "@starlink/platform";
import {
  decodeSouthboundControlGatewayToHostFrame,
  decodeSouthboundDataFrame,
} from "@starlink/platform/wireSchemas";
import { HostStateReporter } from "./hostState.ts";
import { AgentHostRuntime, type ProviderAdapter } from "./kernel.ts";
import { startMachineExecution } from "./machineExecution.ts";
import { T3EffectAcpProvider } from "./t3EffectAcpProvider.ts";

export { HostStateReporter } from "./hostState.ts";
export { AgentHostRuntime } from "./kernel.ts";
export { enrollHost } from "./enroll.ts";
export { AuthorityLease } from "./authorityLease.ts";
export { redeemLaunchGrant, runCloudHost, type CloudHostHandle } from "./cloudHost.ts";
export {
  NO_KEYS,
  defaultKeyFilePath,
  generateHostKey,
  makeFileHostKeyStore,
  signWithHostKey,
  type HostKey,
  type HostKeys,
  type HostKeyStore,
  lockHostData,
  type EnrollmentPrompt,
} from "@starlink/device-identity";
export { prepareHostDatabase, readHostIdentity, writeHostIdentity } from "./hostIdentity.ts";
export { AcpLifecycleNormalizer } from "./acpNormalizer.ts";
export { T3EffectAcpProvider } from "./t3EffectAcpProvider.ts";

function toWireError(err: unknown): WireErrorPayload {
  if (err instanceof ProtocolInvariantError) {
    return { code: err.code, message: err.message, retryable: err.retryable };
  }
  return {
    code: "INTERNAL_HOST_ERROR",
    message: err instanceof Error ? err.message : String(err),
    retryable: false,
  };
}

/** 网关对握手的拒绝。`credential` 类说明这把密钥已无效，其余都可以退避重试。 */
class SouthConnectionClosed extends Error {
  readonly closeCode: number;
  readonly reason: string;
  constructor(pool: SouthboundPoolKind, closeCode: number, reason: string) {
    super(`Southbound ${pool} closed before welcome (${closeCode} ${reason})`);
    this.closeCode = closeCode;
    this.reason = reason;
  }
}

const gatewayUnreachable = (): ProtocolInvariantError =>
  new ProtocolInvariantError("GATEWAY_UNREACHABLE", "Not connected to the gateway", true);

const HANDSHAKE_TIMEOUT_MS = 15_000;
const TICKET_TIMEOUT_MS = 10_000;
const CLOSE_TIMEOUT_MS = 500;
const MAX_SOUTH_FRAME_BYTES = 256 * 1024;
/** 高于网关自己的上限，使网关刚归还的名额不会因本机稍晚释放而被拒。 */
const MAX_ENDPOINT_STREAMS = 128;
const DEFAULT_KEY_MAX_AGE_MS = 90 * 24 * 60 * 60_000;

export interface AgentHostDaemonHandle {
  readonly agentId: string;
  /** 凭证被网关判定无效后为真：已停止重连和认领副作用，需要重新配对。 */
  readonly isCredentialRejected: () => boolean;
  /** 云端托管的宿主机此刻能否认领新的外部副作用；本机托管只取决于凭证。 */
  readonly canClaimEffects: () => boolean;
  /**
   * 换下这个进程之前调用（规范 §5.5）：不再启动新任务，等正在执行的任务全部结束。
   * 期间照常收指令、停止和审批；新任务留在本地队列，由接替的进程启动。不可撤销。
   */
  readonly drain: () => Promise<void>;
  /**
   * 仅云端托管。停止认领副作用、放弃租约、清除密钥并断开连接，之后才能做内存快照。
   * 不可撤销：须以新的启动授权重建守护进程。
   */
  readonly prepareForSnapshot: () => Promise<void>;
  readonly kernel: AgentHostRuntime;
  readonly acpProvider: T3EffectAcpProvider | null;
  readonly workerFence: WorkerActiveConnectionFence;
  readonly isDataTunnelConnected: () => boolean;
  readonly getDataDialCount: () => number;
  readonly emitBulkDataStreamForTest: (input: {
    readonly conversationId: string;
    readonly runId: string;
    readonly chunkCount: number;
    readonly chunkBytes: number;
  }) => void;
  readonly close: () => Promise<void>;
}

export async function startAgentHostDaemon(opts: {
  readonly dbPath: string;
  /** 网关对外地址（http/https）；签名以它为受众，因此必须与网关自己的 `publicUrl` 一致。 */
  readonly gatewayUrl: string;
  readonly keyStore?: HostKeyStore;
  /** 本机托管的密钥使用多久后自动轮换；云端托管每次启动都换新密钥。 */
  readonly keyMaxAgeMs?: number;
  /** 云端托管的租约时长；不得长于网关等待旧实例的时间所假定的值。 */
  readonly authorityLeaseMs?: number;
  /** 凭证失效或做过快照准备之后调用一次：这个守护进程不会再恢复连接。 */
  readonly onIdentityEnded?: () => void;
  /** 需要提示用户的南向状态，例如凭证失效或同一凭证已在别处运行。 */
  readonly onNotice?: (notice: { readonly code: string; readonly message: string }) => void;
  readonly workspaceDir: string;
  readonly acpCommand?: string;
  readonly acpArgs?: readonly string[];
  readonly acpEnv?: Readonly<Record<string, string>>;
  readonly goldenTranscriptPath?: string;
  readonly customProvider?: ProviderAdapter;
  readonly earlyStopGraceMs?: number;
  readonly initialEventLogId?: string;
  readonly reconnectDelayMs?: number;
  readonly acpInitTimeoutMs?: number;
  /**
   * 命令与文件操作在用户为这台 Agent 选定的机器上执行，本机只运行引擎（规范 §6.7）。
   * 只支持 Codex；`workspaceDir` 此时只存放本机状态，工作目录由绑定决定。
   */
  readonly executeOnMachine?: { readonly codexPath: string };
  /** `/a/{agentId}/*` 转发到的本机 HTTP 服务，例如 `http://127.0.0.1:3000`；缺省不提供。 */
  readonly endpointOrigin?: string;
  readonly platform?: PlatformLayer;
}): Promise<AgentHostDaemonHandle> {
  const platform = opts.platform ?? platformLive;
  const services = await Effect.runPromise(Effect.provide(openPlatform, platform));
  const { timers, network, random } = services;
  const serveEndpoint = opts.endpointOrigin
    ? makeLocalEndpointServer(parseEndpointOrigin(opts.endpointOrigin), network)
    : endpointNotConfigured;

  const unlockData = lockHostData(opts.dbPath);
  const db = new DatabaseSync(opts.dbPath);
  if (opts.dbPath !== ":memory:") {
    db.exec("PRAGMA journal_mode = WAL;");
  }

  const keyStore = opts.keyStore ?? makeFileHostKeyStore(defaultKeyFilePath(opts.dbPath));
  const audience = gatewayAudience(opts.gatewayUrl);
  const gatewayWsBaseUrl = audience.replace(/^http/, "ws");
  const requireEnrollment = () => {
    prepareHostDatabase(db);
    const identity = readHostIdentity(db);
    const key = keyStore.load().active;
    if (!identity || !key) {
      throw new ProtocolInvariantError(
        "HOST_NOT_ENROLLED",
        "This machine is not paired with an account; run the enroll command first",
        false,
      );
    }
    return { identity, key };
  };
  let enrollment: ReturnType<typeof requireEnrollment>;
  try {
    enrollment = requireEnrollment();
  } catch (err) {
    db.close();
    unlockData();
    throw err;
  }
  const { agentId, accountId } = enrollment.identity;
  const isCloud = enrollment.identity.hostMode === "cloud_managed";
  const lease = new AuthorityLease({
    leaseMs: opts.authorityLeaseMs,
    clock: () => ({ monotonicMs: timers.monotonic(), wallMs: timers.now() }),
  });
  /** 当前 Control 连接使用的密钥；Data 连接与之相同。 */
  let sessionKey: HostKey | null = enrollment.key;

  const runtime = ManagedRuntime.make(platform);
  const hostLock = Semaphore.makeUnsafe(1);
  const workerWakeQueue = await runtime.runPromise(Queue.unbounded<boolean>());
  let stopping = false;
  let credentialRejected = false;
  let suspended = false;
  let draining = false;
  const drained = Promise.withResolvers<void>();
  // 没有人调用 `drain` 时，关闭不应产生未处理的拒绝。
  drained.promise.catch(() => {});
  /** 不再重连，也不再认领副作用。 */
  const isIdentityEnded = (): boolean => credentialRejected || suspended;
  const canClaimEffects = (): boolean => !isIdentityEnded() && (!isCloud || lease.isHeld());

  const workerFence = new WorkerActiveConnectionFence({});
  const controlBackoff = new TunnelBackoffController({
    baseMs: opts.reconnectDelayMs ?? 300,
    capMs: Math.max(1_000, (opts.reconnectDelayMs ?? 300) * 10),
    rng: random,
  });
  const controlHeartbeat = new BidirectionalHeartbeatMonitor({ periodBaseMs: 20_000, rng: random });

  let controlWs: WebSocket | null = null;
  let dataTunnel: TunnelConnection | null = null;
  let inFlightDataDial: Promise<void> | null = null;
  let dataDialCount = 0;

  const pendingDataFrames: SouthboundDataFrame[] = [];

  /** 所有尚未关闭的南向连接，包括正在拨号的；它们的回调都会用到数据库。 */
  const openSockets = new Set<WebSocket>();
  const dialSouth = (path: "control" | "data"): WebSocket => {
    const ws = new WebSocket(
      `${gatewayWsBaseUrl}/southbound/${path}?agentId=${encodeURIComponent(agentId)}`,
      { agent: network.agent, maxPayload: MAX_SOUTH_FRAME_BYTES },
    );
    openSockets.add(ws);
    ws.once("close", () => openSockets.delete(ws));
    return ws;
  };

  /** 等到每条连接都不会再有回调。对方不配合关闭握手时直接切断。 */
  const closeSockets = async (): Promise<void> => {
    await Promise.all(
      [...openSockets].map(
        (ws) =>
          new Promise<void>((resolve) => {
            const cancel = timers.after(CLOSE_TIMEOUT_MS, () => ws.terminate());
            ws.once("close", () => {
              cancel();
              resolve();
            });
            ws.on("error", () => {});
            ws.close();
          }),
      ),
    );
  };

  const signSouthProof = (key: HostKey, pool: SouthboundPoolKind, nonce: string): Promise<string> =>
    signWithHostKey(key, AGENT_JWS_TYPE.southProof, "kid", {
      aud: audience,
      pool,
      nonce,
      agentId,
      workerBootId: workerFence.workerBootId,
    } satisfies SouthProofClaims);

  /** 停止重连与认领副作用；本地数据和已在运行的任务不受影响。 */
  const stopForRejectedCredential = (reason: string): void => {
    if (credentialRejected) return;
    credentialRejected = true;
    pendingDataFrames.length = 0;
    opts.onNotice?.({
      code: reason,
      message: "Gateway no longer accepts this machine's credential; pair it again to continue",
    });
    opts.onIdentityEnded?.();
  };

  const sendControlFrame = (frame: SouthboundControlHostToGatewayFrame): void => {
    if (controlWs && controlWs.readyState === controlWs.OPEN) {
      controlWs.send(JSON.stringify(frame));
    }
  };

  const acceptEndpointStream = (connId: string, stream: InboundTunnelStream): void => {
    const head = stream.head as EndpointRequestHead;
    const fence = workerFence.evaluateIncomingOpenSync({
      incomingConnId: connId,
      incomingConnSeq: head.expectedWorkerConnSeq,
      requestAuthorityEpoch: head.authorityEpoch,
    });
    if (!fence.ok) {
      stream.destroy(new ProtocolInvariantError(fence.code, "Worker fenced incoming stream", true));
      return;
    }
    try {
      serveEndpoint(stream, head);
    } catch (err) {
      stream.destroy(err as Error);
    }
  };

  /** 握手已完成。此后何时闲置关闭由网关决定；本机只在网关要求迁移时关闭。 */
  const openDataTunnel = (ws: WebSocket, connId: string): void => {
    let draining = false;
    const closeIfDrained = (): void => {
      if (draining && connection.activeStreams === 0) ws.close(1000, "FWD_DRAIN_ACK");
    };
    const connection = makeWebSocketTunnel({
      socket: ws,
      timers,
      maxStreams: MAX_ENDPOINT_STREAMS,
      onStream: (stream) => {
        stream.once("close", closeIfDrained);
        acceptEndpointStream(connId, stream);
      },
      onMessage: (text) => {
        const decoded = decodeSouthboundDataFrame(text);
        if (!decoded.ok) {
          ws.close(decoded.code === "FRAME_TOO_LARGE" ? 1009 : 1007, decoded.code);
          return;
        }
        if (decoded.value.type !== "FWD_DRAIN") return;
        draining = true;
        // 新的输出改走别的 Pod；存量流留在这条连接上直到结束。
        if (dataTunnel === connection) dataTunnel = null;
        closeIfDrained();
      },
      onClosed: () => {
        if (dataTunnel === connection) dataTunnel = null;
      },
    });
    workerFence.activateNewConnectionSync(connId);
    dataTunnel = connection;
    for (const frame of pendingDataFrames.splice(0)) connection.sendMessage(JSON.stringify(frame));
  };

  const ensureDataTunnel = (requestId?: string): Promise<void> => {
    if (stopping || isIdentityEnded()) {
      return Promise.reject(new Error("Host stopping or credential rejected"));
    }
    if (dataTunnel?.isOpen) return Promise.resolve();
    if (inFlightDataDial) return inFlightDataDial;

    dataDialCount += 1;
    inFlightDataDial = new Promise<void>((resolve, reject) => {
      const ws = dialSouth("data");
      const cancelTimeout = timers.after(HANDSHAKE_TIMEOUT_MS, () => ws.terminate());

      const answerChallenge = async (nonce: string): Promise<void> => {
        if (!sessionKey) throw new Error("Credential has been cleared");
        const hello: SouthboundDataFrame = {
          type: "DATA_HELLO",
          proof: await signSouthProof(sessionKey, "forward", nonce),
          workerConnSeq: workerFence.current.activeConnSeq + 1,
          requestId,
          streamProtocol: ENDPOINT_STREAM_PROTOCOL,
        };
        if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(hello));
      };

      const onHandshake = (raw: unknown): void => {
        const decoded = decodeSouthboundDataFrame(String(raw));
        if (!decoded.ok) {
          ws.close(decoded.code === "FRAME_TOO_LARGE" ? 1009 : 1007, decoded.code);
          return;
        }
        const frame = decoded.value;
        if (frame.type === "SOUTH_CHALLENGE") {
          void answerChallenge(frame.nonce).catch(() => ws.terminate());
        } else if (frame.type === "DATA_WELCOME") {
          cancelTimeout();
          ws.off("message", onHandshake);
          openDataTunnel(ws, frame.connId);
          resolve();
        }
      };
      ws.on("message", onHandshake);
      ws.on("error", reject);
      // 凭证是否失效只由 Control 连接判断：轮换期间 Data 连接可能恰好用了刚被取代的密钥。
      ws.on("close", (code, reason) => {
        cancelTimeout();
        reject(new SouthConnectionClosed("forward", code, String(reason)));
      });
    }).finally(() => {
      inFlightDataDial = null;
    });
    return inFlightDataDial;
  };

  const sendDataFrame = (frame: SouthboundDataFrame): void => {
    if (stopping || isIdentityEnded()) return;
    if (dataTunnel?.isOpen) {
      dataTunnel.sendMessage(JSON.stringify(frame));
      return;
    }
    if (pendingDataFrames.length < 256) {
      pendingDataFrames.push(frame);
    }
    void ensureDataTunnel().catch(() => {});
  };

  /** 等待网关答复的领票请求。连接断开即失败，由引擎重连时再领。 */
  const pendingTickets = new Map<string, PromiseWithResolvers<MachineTicketGrant>>();
  const requestMachineTicket = async (): Promise<MachineTicketGrant> => {
    const ws = controlWs;
    if (!ws || ws.readyState !== ws.OPEN) throw gatewayUnreachable();
    const requestId = randomUUID();
    const answer = Promise.withResolvers<MachineTicketGrant>();
    pendingTickets.set(requestId, answer);
    const giveUp = (): void => answer.reject(gatewayUnreachable());
    const cancel = timers.after(TICKET_TIMEOUT_MS, giveUp);
    ws.once("close", giveUp);
    sendControlFrame({ type: "SOUTH_MACHINE_TICKET_REQ", requestId });
    try {
      return await answer.promise;
    } finally {
      cancel();
      ws.off("close", giveUp);
      pendingTickets.delete(requestId);
    }
  };
  let machineExecution: Effect.Success<ReturnType<typeof startMachineExecution>> | null = null;
  try {
    machineExecution = opts.executeOnMachine
      ? await runtime.runPromise(startMachineExecution({
          ...opts.executeOnMachine,
          platform: services,
          gatewayUrl: opts.gatewayUrl,
          requestTicket: requestMachineTicket,
          onNotice: opts.onNotice,
        }))
      : null;
  } catch (err) {
    await runtime.dispose();
    db.close();
    unlockData();
    throw err;
  }

  let kernelRef: AgentHostRuntime | null = null;

  const acpProvider =
    opts.customProvider !== undefined
      ? null
      : new T3EffectAcpProvider({
          platform,
          providerInstanceId: "inst_acp_local",
          workspaceDir: opts.workspaceDir,
          command: opts.acpCommand ?? (machineExecution ? "codex-acp" : "opencode"),
          args: opts.acpArgs ?? (machineExecution ? [] : ["acp", "--cwd", opts.workspaceDir]),
          env: opts.acpEnv,
          remote: machineExecution?.execution,
          goldenTranscriptPath: opts.goldenTranscriptPath,
          initTimeoutMs: opts.acpInitTimeoutMs,
          lookupConversationId: (runId) => {
            const row = db
              .prepare("SELECT conversation_id FROM runs WHERE run_id = ?")
              .get(runId) as { conversation_id: string } | undefined;
            return row?.conversation_id ?? "cv-unknown";
          },
          onReport: (ev) => {
            if (stopping || !kernelRef) return;
            void runtime
              .runPromise(
                hostLock.withPermits(1)(
                  Effect.sync(() => {
                    kernelRef!.reportFromProviderIfRunCurrent({
                      reportId: ev.reportId,
                      conversationId: ev.conversationId,
                      runId: ev.runId,
                      runAttemptId: ev.runAttemptId,
                      providerInstanceId: ev.providerInstanceId,
                      nowMs: timers.now(),
                      mutation: ev.mutation,
                    });
                    Queue.offerUnsafe(workerWakeQueue, true);
                  }),
                ),
              )
              .catch(() => {});
          },
          onStreamOutput: (ev) => {
            sendDataFrame({
              type: "DATA_OUTPUT_CHUNK",
              conversationId: ev.conversationId,
              runId: ev.runId,
              mode: ev.mode,
              chunk: ev.chunk,
            });
          },
        });

  const activeProvider = opts.customProvider ?? acpProvider!;
  // Mint a cryptographically unique `eventLogId` whenever initializing a brand-new empty SQLite DB
  // (existing persisted DBs retain their stored `sync_state.event_log_id`), AND enable `deferPublicationAck: true`
  // so `published_pts` and `push_outbox.dispatched` advance ONLY upon Gateway `SOUTH_PUB_ACK`!
  const kernel = new AgentHostRuntime({
    agentId,
    accountId,
    db,
    eventLogId: opts.initialEventLogId ?? `elog_${agentId}_${randomUUID()}`,
    defaultProviderInstanceId: "inst_acp_local",
    provider: activeProvider,
    deferPublicationAck: true,
  });
  kernel.registerProviderInstance({
    providerInstanceId: "inst_acp_local",
    providerKind: "acp",
    adapter: activeProvider,
  });
  kernelRef = kernel;

  // 1. Run crash recovery (`recoverAfterProcessLoss`) BEFORE connecting Southbound sockets!
  if (enrollment.identity.needsDisasterRecovery) {
    kernel.bootstrapFromAsyncDisasterBackup(`elog_${agentId}_${randomUUID()}`, timers.now());
    clearDisasterRecoveryFlag(db);
  }
  kernel.recoverAfterProcessLoss(timers.now());

  // 2. Define real-time `EventSink` committed batch & push listeners (`B32` + `SOUTH_PUB_ACK` Fix):
  const liveListeners = {
    onCommittedBatch: ({
      eventLogId,
      prevPts,
      batch,
    }: Parameters<NonNullable<Parameters<AgentHostRuntime["setListeners"]>[0]["onCommittedBatch"]>>[0]) => {
      sendControlFrame({
        type: "SOUTH_COMMITTED_BATCH",
        eventLogId,
        prevPts,
        batch,
        hasPendingApprovals: kernel.hasPendingApprovals(),
      });
      Queue.offerUnsafe(workerWakeQueue, true);
    },
    onPushSignal: ({
      agentId: _agentId,
      accountId: _accountId,
      ...signal
    }: Parameters<NonNullable<Parameters<AgentHostRuntime["setListeners"]>[0]["onPushSignal"]>>[0]) => {
      sendControlFrame({
        type: "SOUTH_PUSH_SIGNALS",
        signals: [signal],
      });
    },
  };
  kernel.setListeners({});

  /** 须在持有 `hostLock` 时调用，报告才与数据一致、且先于随后的应答发出。 */
  const hostState = isCloud ? new HostStateReporter(kernel) : null;
  const reportHostState = (): void => {
    if (controlWs?.readyState !== WebSocket.OPEN) return;
    const frame = hostState?.next();
    if (frame) sendControlFrame(frame);
  };

  // 3. Start Effect background `EffectOutbox` + deadline worker fiber (`B13` Fix):
  const workerLoopEffect = Effect.gen(function* () {
    while (!stopping) {
      let progressed = true;
      while (progressed && !stopping) {
        progressed = yield* hostLock.withPermits(1)(
          Effect.sync(() => {
            const nowMs = timers.now();
            const settled = kernel.settleDeadlines(nowMs, opts.earlyStopGraceMs);
            const eff = canClaimEffects()
              ? kernel.stepEffectWorker(undefined, nowMs, { startTurns: !draining })
              : null;
            if (draining && !kernel.hasTurnInProgress()) drained.resolve();
            if (eff !== null) {
              // Pre-warm on-demand Forward/Data tunnel as soon as an active Run dispatches to Provider
              // (99% idle Agents keep 0 Data WSS; active Runs stream chunks with 0ms cold-dial race,
              // and Gateway auto-closes idle Data WSS back to 0!):
              void ensureDataTunnel().catch(() => {});
            }
            return settled > 0 || eff !== null;
          }),
        );
      }
      if (stopping) break;
      const nextDeadlineMs = yield* hostLock.withPermits(1)(
        Effect.sync(() => {
          reportHostState();
          return kernel.nextDeadlineMs(opts.earlyStopGraceMs);
        }),
      );
      if (nextDeadlineMs !== null) {
        const maybeWake = yield* Queue.take(workerWakeQueue).pipe(
          Effect.timeoutOption(Math.max(1, nextDeadlineMs - timers.now())),
        );
        if (maybeWake._tag === "Some" && !maybeWake.value) break;
      } else {
        const keepGoing = yield* Queue.take(workerWakeQueue);
        if (!keepGoing) break;
      }
    }
  });
  const workerFiber = runtime.runFork(workerLoopEffect);

  // 4. Connect permanent Southbound Control/Notify WSS (`/southbound/control`) + optional eager or on-demand Data/Forward WSS (`/southbound/data`):
  const reconnectWakeQueue = await runtime.runPromise(Queue.unbounded<boolean>());
  let connectGeneration = 0;

  /** 应答只回到请求来自的那条连接：换连接后网关不再等它，新连接上的同号请求也不能收到它。 */
  const handleControlRpcReq = (
    ws: WebSocket,
    frame: Extract<SouthboundControlGatewayToHostFrame, { type: "SOUTH_RPC_REQ" }>,
  ): void => {
    const executeRpc = hostLock.withPermits(1)(
      Effect.sync(() => {
        const p = frame.params;
        let result: unknown;
        switch (frame.method) {
          case "host.getDifference":
            result = kernel.getDifference({
              eventLogId: (p.eventLogId as string | null) ?? null,
              afterPts: (p.afterPts as number | null) ?? null,
              maxBytes: p.maxBytes as number | undefined,
              hotWindowLimit: p.hotWindowLimit as number | undefined,
            });
            break;

          case "host.getTimelineRange":
            result = kernel.getTimelineRange({
              conversationId: String(p.conversationId),
              fromSeq: Number(p.fromSeq),
              toSeq: Number(p.toSeq),
            });
            break;

          case "host.loadOlderConversations": {
            const cur = p.cursor as Record<string, unknown> | null | undefined;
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
              throw new ProtocolInvariantError(
                "INVALID_CHAT_LIST_CURSOR",
                "host.loadOlderConversations requires a valid ChatListSortTuple",
                false,
              );
            }
            result = kernel.loadOlderConversations({
              folder: p.folder as ConversationFolder,
              beforeTuple: cur as unknown as ChatListSortTuple,
              limit: Number(p.limit),
            });
            break;
          }

          case "host.getRunPromptDetail":
            result = kernel.getRunPromptDetail({
              principalId: String(p.principalId ?? accountId),
              conversationId: String(p.conversationId),
              runId: String(p.runId),
            });
            break;

          case "host.getRecoveryScope":
            result = kernel.getConversationRecoveryScope(String(p.conversationId));
            break;

          case "host.resumeConversationQueue":
            result = kernel.resumeConversationQueue({
              principalId: String(p.principalId),
              commandId: String(p.commandId),
              conversationId: String(p.conversationId),
              expectedRecovery: p.expectedRecovery as ExpectedRecoveryScope,
              requireExpectedRecovery: true,
              nowMs: Number(p.nowMs ?? timers.now()),
            });
            Queue.offerUnsafe(workerWakeQueue, true);
            break;

          case "host.consumeMailboxCommand":
            result = kernel.consumeMailboxCommand({
              clientCommandId: String(p.clientCommandId),
              submittedEventLogId: (p.submittedEventLogId as string | null) ?? null,
              dispatchedEventLogId: (p.dispatchedEventLogId as string | null) ?? undefined,
              expectedHostEventLogId: (p.expectedHostEventLogId as string | null) ?? undefined,
              targetEventLogId: (p.targetEventLogId as string | null) ?? null,
              commandCreatedAtMs: p.commandCreatedAtMs as number | undefined,
              ttlExpiredAtGateway: Boolean(p.ttlExpiredAtGateway),
              claimNowMs: Number(p.claimNowMs ?? timers.now()),
              remainingBudgetMs: p.remainingBudgetMs as number | undefined,
              monotonicElapsedSinceClaimMs: Number(p.monotonicElapsedSinceClaimMs ?? 0),
              claimDispatchedAtMonotonicMs: kernel.nowMonotonicMs(),
              command: p.command as MailboxCommand,
            });
            Queue.offerUnsafe(workerWakeQueue, true);
            break;

          case "host.reconcileOrCloseEligibility":
            result = kernel.reconcileOrCloseCommandEligibility({
              principalId: String(p.principalId),
              commandId: String(p.commandId),
              submittedEventLogId: (p.submittedEventLogId as string | null) ?? null,
              dispatchedEventLogId: (p.dispatchedEventLogId as string | null) ?? null,
              commandCreatedAtMs: Number(p.commandCreatedAtMs ?? timers.now()),
              payloadSha256: String(p.payloadSha256 ?? ""),
              nowMs: Number(p.nowMs ?? timers.now()),
            });
            break;

          case "host.hasCommandReceipt":
            result = kernel.hasCommandReceipt(String(p.principalId), String(p.commandId));
            break;
        }
        reportHostState();
        return { hostEventLogId: kernel.syncMeta.eventLogId, result };
      }),
    );

    const respond = (
      response: Extract<SouthboundControlHostToGatewayFrame, { type: "SOUTH_RPC_RES" }>,
    ): void => {
      if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(response));
    };

    void runtime
      .runPromise(Effect.exit(executeRpc))
      .then((exit) => {
        if (exit._tag === "Success") {
          respond({
            type: "SOUTH_RPC_RES",
            rpcId: frame.rpcId,
            ok: true,
            hostEventLogId: exit.value.hostEventLogId,
            result: exit.value.result,
          });
        } else {
          respond({
            type: "SOUTH_RPC_RES",
            rpcId: frame.rpcId,
            ok: false,
            hostEventLogId: kernel.syncMeta.eventLogId,
            error: toWireError(Cause.squash(exit.cause)),
          });
        }
      })
      .catch(() => {});
  };

  /**
   * 轮换：先持久化新私钥，再提交公钥，确认后转正。任何一步中断，下次连接都会从持久化的状态继续。
   * 一条连接上至多尝试一次。
   */
  const rotateKey = async (ws: WebSocket, nonce: string): Promise<void> => {
    const next = await generateHostKey(timers.now());
    keyStore.update({ pendingRotation: next });
    const proof = await signWithHostKey(next, AGENT_JWS_TYPE.rotation, "jwk", {
      aud: audience,
      nonce,
      agentId,
    } satisfies RotationProofClaims);
    if (controlWs === ws) sendControlFrame({ type: "SOUTH_CREDENTIAL_ROTATE", proof });
  };

  const adoptKey = (key: HostKey): void => {
    sessionKey = key;
    const saved = keyStore.load();
    if (saved.active?.credentialId !== key.credentialId || saved.pendingRotation !== null) {
      keyStore.update({ active: key, pendingRotation: null });
    }
  };

  const connectControlOnce = async (key: HostKey): Promise<void> => {
    const myGen = ++connectGeneration;
    kernel.setListeners({});
    kernel.resetInFlightPublicationsOnDisconnect();
    controlHeartbeat.reset();

    const prevCtrl = controlWs;
    controlWs = null;
    if (prevCtrl) {
      prevCtrl.on("error", () => {});
      try {
        prevCtrl.close();
      } catch {
        // ignore
      }
    }

    const openedControlWs = await new Promise<WebSocket>((resolve, reject) => {
      const ws = dialSouth("control");
      let welcomed = false;
      let handshakeNonce = "";
      let rotationStarted = false;
      let helloSentAt = lease.now();
      const cancelTimeout = timers.after(HANDSHAKE_TIMEOUT_MS, () => ws.terminate());

      const answerChallenge = async (nonce: string): Promise<void> => {
        handshakeNonce = nonce;
        const proof = await signSouthProof(key, "control", nonce);
        if (ws.readyState !== ws.OPEN) return;
        controlWs = ws;
        const meta = kernel.syncMeta;
        helloSentAt = lease.now();
        sendControlFrame({
          type: "SOUTH_HELLO",
          proof,
          protocolVersion: CONTROL_PROTOCOL_VERSION,
          eventLogId: meta.eventLogId,
          headPts: meta.lastPts,
          hasPendingApprovals: kernel.hasPendingApprovals(),
          workerConnSeq: myGen,
        });
      };

      ws.on("message", (raw) => {
        const decoded = decodeSouthboundControlGatewayToHostFrame(String(raw));
        if (!decoded.ok) {
          ws.close(decoded.code === "FRAME_TOO_LARGE" ? 1009 : 1007, decoded.code);
          return;
        }
        const frame = decoded.value;
        if (frame.type === "SOUTH_CHALLENGE") {
          if (handshakeNonce === "") {
            void answerChallenge(frame.nonce).catch(() => ws.terminate());
          }
          return;
        }
        if (frame.type === "SOUTH_WELCOME") {
          if (!welcomed) {
            try {
              kernel.adoptAuthorityEpoch(frame.authorityEpoch);
              adoptKey(key);
            } catch (err) {
              reject(err);
              ws.terminate();
              return;
            }
            welcomed = true;
            cancelTimeout();
            // 网关在收到 HELLO 之后才核对凭证，因此可以从发出 HELLO 时起算。
            lease.renewFrom(helloSentAt);
            Queue.offerUnsafe(workerWakeQueue, true);
            controlBackoff.markReady(timers.monotonic());
            void runtime
              .runPromise(
                hostLock.withPermits(1)(
                  Effect.sync(() => {
                    if (controlWs === ws && ws.readyState === ws.OPEN) {
                      kernel.setListeners(liveListeners);
                      kernel.flushPendingPublications(timers.now());
                      hostState?.reset();
                      reportHostState();
                    }
                  }),
                ),
              )
              .finally(() => resolve(ws))
              .catch(() => resolve(ws));
          }
          return;
        }

        if (frame.type === "SOUTH_PING") {
          controlBackoff.recordValidPong(timers.monotonic());
          if (frame.ackedPongNonce !== undefined) {
            lease.renewFromPong(frame.ackedPongNonce);
            Queue.offerUnsafe(workerWakeQueue, true);
          }
          lease.recordPong(frame.nonce);
          sendControlFrame({
            type: "SOUTH_PONG",
            nonce: frame.nonce,
            headPts: kernel.syncMeta.lastPts,
          });
          const keyAgeMs = sessionKey ? timers.now() - sessionKey.createdAtMs : 0;
          if (!isCloud && !rotationStarted && keyAgeMs >= (opts.keyMaxAgeMs ?? DEFAULT_KEY_MAX_AGE_MS)) {
            rotationStarted = true;
            void rotateKey(ws, handshakeNonce).catch((err: unknown) =>
              opts.onNotice?.({ code: "KEY_ROTATION_FAILED", message: String(err) }),
            );
          }
          return;
        }

        if (frame.type === "SOUTH_CREDENTIAL_ROTATED") {
          const { pendingRotation } = keyStore.load();
          if (pendingRotation?.credentialId === frame.credentialId) adoptKey(pendingRotation);
          return;
        }

        if (frame.type === "SOUTH_MACHINE_TICKET_RES") {
          const answer = pendingTickets.get(frame.requestId);
          if (frame.ok) answer?.resolve(frame.grant);
          else {
            const { code, message, retryable } = frame.error;
            answer?.reject(new ProtocolInvariantError(code, message, retryable));
          }
          return;
        }

        if (frame.type === "SOUTH_PUB_ACK") {
          void runtime
            .runPromise(
              hostLock.withPermits(1)(
                Effect.sync(() => {
                  kernel.acknowledgePublications({
                    ackedPts: frame.ackedPts,
                    ackedPushIds: frame.ackedPushIds,
                  });
                }),
              ),
            )
            .catch(() => {});
          return;
        }

        if (frame.type === "ENSURE_FORWARD_TUNNEL") {
          void ensureDataTunnel(frame.requestId).catch(() => {});
          return;
        }

        if (frame.type === "SOUTH_DRAIN") {
          const wallNowMs = timers.now();
          controlBackoff.onRetryableFailure(timers.monotonic(), {
            retryAfterMs: Math.max(0, frame.earliestRedialAtMs - wallNowMs),
            spreadMs: frame.spreadMs,
          });
          return;
        }

        if (frame.type === "SOUTH_RPC_REQ") {
          handleControlRpcReq(ws, frame);
        }
      });

      ws.once("close", (code, reason) => {
        cancelTimeout();
        if (controlWs === ws) {
          kernel.setListeners({});
          kernel.resetInFlightPublicationsOnDisconnect();
          controlWs = null;
        }
        if (!welcomed) {
          reject(new SouthConnectionClosed("control", code, String(reason)));
          return;
        }
        if (code === WS_CLOSE_CREDENTIAL_REJECTED) {
          // 轮换中被取代的可能只是旧密钥，留给下一次握手判断。
          const superseded = String(reason) !== "CREDENTIAL_REVOKED";
          if (!(superseded && keyStore.load().pendingRotation)) {
            stopForRejectedCredential(String(reason));
            return;
          }
        }
        if (!stopping && myGen === connectGeneration) {
          controlBackoff.onRetryableFailure(timers.monotonic());
          Queue.offerUnsafe(reconnectWakeQueue, true);
        }
      });
      ws.on("error", (err) => {
        if (!welcomed) reject(err);
      });
    });
    if (openedControlWs.readyState === openedControlWs.OPEN) {
      controlWs = openedControlWs;
    }
  };

  /**
   * 建立 Control 连接。轮换可能在任意时刻中断，此时新旧两把密钥都可能是有效的那一把：
   * 先试新的，再试旧的；旧的若在此期间恰好被取代，再试一次新的。都被拒绝才算凭证失效。
   */
  const connectControl = async (): Promise<void> => {
    if (isIdentityEnded()) throw new Error("Credential has ended");
    const { active, pendingRotation } = keyStore.load();
    const candidates = [pendingRotation, active ?? sessionKey, pendingRotation].filter(
      (key) => key !== null,
    );
    for (const [i, key] of candidates.entries()) {
      try {
        await connectControlOnce(key);
        break;
      } catch (err) {
        if (!(err instanceof SouthConnectionClosed)) throw err;
        if (err.closeCode === WS_CLOSE_AGENT_ALREADY_RUNNING) {
          opts.onNotice?.({
            code: err.reason,
            message: "Another process is already running with this machine's credential",
          });
        }
        if (err.reason === "PROTOCOL_VERSION_TOO_OLD") {
          opts.onNotice?.({
            code: err.reason,
            message: "The gateway no longer supports this version; upgrade the agent host",
          });
        }
        if (err.closeCode !== WS_CLOSE_CREDENTIAL_REJECTED || !isCredentialRejection(err.reason)) {
          throw err;
        }
        if (err.reason === "CREDENTIAL_REVOKED" || i === candidates.length - 1) {
          stopForRejectedCredential(err.reason);
          throw err;
        }
      }
    }
  };

  const reconnectDelayMs = opts.reconnectDelayMs ?? 300;
  const reconnectLoopEffect = Effect.gen(function* () {
    while (!stopping && !isIdentityEnded()) {
      const wake = yield* Queue.take(reconnectWakeQueue);
      if (!wake || stopping || isIdentityEnded()) break;
      while (!stopping && !isIdentityEnded()) {
        const ctrlAlive = controlWs !== null && controlWs.readyState === controlWs.OPEN;
        if (ctrlAlive) break;
        const waitMs = Math.max(
          reconnectDelayMs,
          Math.min(2_000, controlBackoff.remainingCooldownMs(timers.monotonic())),
        );
        yield* Effect.sleep(`${waitMs} millis`);
        if (stopping || isIdentityEnded()) break;
        const reconnExit = yield* Effect.exit(
          Effect.tryPromise({
            try: () => connectControl(),
            catch: (e) => e,
          }),
        );
        if (reconnExit._tag === "Success") {
          break;
        }
        controlBackoff.onRetryableFailure(timers.monotonic());
      }
    }
  });
  const reconnectFiber = runtime.runFork(reconnectLoopEffect);

  // Trigger one initial worker pass in case startup recovery queued or promoted work:
  Queue.offerUnsafe(workerWakeQueue, true);

  const close = async (): Promise<void> => {
    stopping = true;
    Queue.offerUnsafe(workerWakeQueue, false);
    Queue.offerUnsafe(reconnectWakeQueue, false);
    await runtime.runPromise(Fiber.interrupt(workerFiber));
    await runtime.runPromise(Fiber.interrupt(reconnectFiber));
    if (acpProvider) {
      await acpProvider.shutdown();
    }
    await machineExecution?.close();
    await closeSockets();
    await runtime.dispose();
    try {
      db.close();
    } catch {
      // already closed
    }
    unlockData();
    drained.reject(new Error("Agent host closed before it was drained"));
  };

  try {
    await connectControl();
  } catch (err) {
    await close();
    throw err;
  }

  return {
    agentId,
    isCredentialRejected: () => credentialRejected,
    canClaimEffects,
    drain: () => {
      draining = true;
      Queue.offerUnsafe(workerWakeQueue, true);
      return drained.promise;
    },
    prepareForSnapshot: async () => {
      if (!isCloud) {
        throw new ProtocolInvariantError(
          "AGENT_HOST_MODE_MISMATCH",
          "Only cloud-managed hosts are snapshotted",
          false,
        );
      }
      if (suspended) return;
      // 持有 hostLock 时没有正在进行的认领；放开之后也不会再有新的。
      await runtime.runPromise(
        hostLock.withPermits(1)(
          Effect.sync(() => {
            suspended = true;
            lease.abandon();
          }),
        ),
      );
      sessionKey = null;
      pendingDataFrames.length = 0;
      keyStore.update(NO_KEYS);
      Queue.offerUnsafe(reconnectWakeQueue, false);
      for (const ws of openSockets) ws.terminate();
      opts.onIdentityEnded?.();
    },
    kernel,
    acpProvider,
    workerFence,
    isDataTunnelConnected: () => dataTunnel?.isOpen === true,
    getDataDialCount: () => dataDialCount,
    emitBulkDataStreamForTest: ({ conversationId, runId, chunkCount, chunkBytes }) => {
      const payload = "D".repeat(chunkBytes);
      for (let i = 0; i < chunkCount; i++) {
        sendDataFrame({
          type: "DATA_OUTPUT_CHUNK",
          conversationId,
          runId,
          mode: "delta",
          chunk: payload,
        });
      }
    },
    close,
  };
}
