/**
 * `packages/agent-host-runtime` — Effect v4 Agent Host Daemon wrapping the full `v6.0`
 * 14-table SQLite WAL `EventSink` kernel + `Starlink-Forward` On-Demand Reverse Tunnel
 * (`1` permanent `Control/Notify` WSS + `0..1` on-demand `Data/Forward` WSS with single-flight dial,
 * `SOUTH_PUB_ACK` half-open survival, `WorkerActiveConnectionFence`, and multiplexed HTTP Endpoint proxy)
 * + Real OS Subprocess `opencode acp` Provider.
 */
import { randomUUID } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import { WebSocket } from "ws";

import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Queue from "effect/Queue";
import * as Semaphore from "effect/Semaphore";

import {
  ProtocolInvariantError,
  type ChatListSortTuple,
  type ConversationFolder,
  type ExpectedRecoveryScope,
  type MailboxCommand,
  type SouthboundControlGatewayToHostFrame,
  type SouthboundControlHostToGatewayFrame,
  type SouthboundDataFrame,
  type WireErrorPayload,
} from "../gateway-contracts/index.ts";
import {
  BidirectionalHeartbeatMonitor,
  TunnelBackoffController,
  WorkerActiveConnectionFence,
} from "../tunnel-forward/index.ts";
import { AgentHostRuntime, type ProviderAdapter } from "./kernel.ts";
import { T3EffectAcpProvider } from "./t3EffectAcpProvider.ts";

export { AgentHostRuntime } from "./kernel.ts";
export { AcpLifecycleNormalizer } from "./acpNormalizer.ts";
export { T3EffectAcpProvider } from "./t3EffectAcpProvider.ts";

export interface LocalEndpointHttpRequest {
  readonly method: string;
  readonly subpath: string;
  readonly headers: Readonly<Record<string, string>>;
  readonly body: Uint8Array;
}

export interface LocalEndpointHttpResponse {
  readonly status: number;
  readonly contentType: string;
  readonly headers?: Readonly<Record<string, string>>;
  readonly body: string | Uint8Array;
}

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

export interface AgentHostDaemonHandle {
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
  readonly agentId: string;
  readonly accountId: string;
  readonly dbPath: string;
  readonly gatewayWsBaseUrl: string;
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
  readonly onDemandDataTunnel?: boolean;
  readonly forwardIdleCloseMs?: number;
  readonly controlDialTicketProvider?: () => string | undefined;
  readonly localEndpointHandler?: (
    req: LocalEndpointHttpRequest,
  ) => Promise<LocalEndpointHttpResponse> | LocalEndpointHttpResponse;
}): Promise<AgentHostDaemonHandle> {
  const db = new DatabaseSync(opts.dbPath);
  if (opts.dbPath !== ":memory:") {
    db.exec("PRAGMA journal_mode = WAL;");
  }

  const onDemandDataTunnel = opts.onDemandDataTunnel ?? true;
  const forwardIdleCloseMs = opts.forwardIdleCloseMs ?? 60_000;

  const runtime = ManagedRuntime.make(Layer.empty);
  const hostLock = Semaphore.makeUnsafe(1);
  const workerWakeQueue = await runtime.runPromise(Queue.unbounded<boolean>());
  let stopping = false;
  let terminalAuthRevoked = false;

  const workerFence = new WorkerActiveConnectionFence({});
  const controlBackoff = new TunnelBackoffController({
    baseMs: opts.reconnectDelayMs ?? 300,
    capMs: Math.max(1_000, (opts.reconnectDelayMs ?? 300) * 10),
  });
  const controlHeartbeat = new BidirectionalHeartbeatMonitor({ periodBaseMs: 20_000 });

  let controlWs: WebSocket | null = null;
  let dataWs: WebSocket | null = null;
  let dataWsWelcomed = false;
  let currentDataConnId = "";
  let inFlightDataDial: Promise<WebSocket> | null = null;
  let dataIdleTimer: ReturnType<typeof setTimeout> | null = null;
  let dataDialCount = 0;

  const pendingDataFrames: SouthboundDataFrame[] = [];
  const activeInboundHttpStreams = new Map<
    number,
    {
      readonly openFrame: Extract<SouthboundDataFrame, { type: "FWD_STREAM_OPEN" }>;
      readonly bodyChunks: Buffer[];
      aborted: boolean;
    }
  >();

  const sendControlFrame = (frame: SouthboundControlHostToGatewayFrame): void => {
    if (controlWs && controlWs.readyState === controlWs.OPEN) {
      controlWs.send(JSON.stringify(frame));
    }
  };

  const clearDataIdleTimer = (): void => {
    if (dataIdleTimer !== null) {
      clearTimeout(dataIdleTimer);
      dataIdleTimer = null;
    }
  };

  const scheduleDataIdleClose = (): void => {
    clearDataIdleTimer();
    if (!onDemandDataTunnel) return;
    if (!dataWs || dataWs.readyState !== dataWs.OPEN || activeInboundHttpStreams.size > 0) {
      return;
    }
    const targetWs = dataWs;
    dataIdleTimer = setTimeout(() => {
      if (
        dataWs === targetWs &&
        activeInboundHttpStreams.size === 0 &&
        pendingDataFrames.length === 0
      ) {
        dataWs = null;
        dataWsWelcomed = false;
        currentDataConnId = "";
        try {
          targetWs.close(1000, "FORWARD_IDLE_CLOSE");
        } catch {
          // ignore
        }
      }
    }, forwardIdleCloseMs);
    dataIdleTimer.unref?.();
  };

  const handleDataMessage = (ws: WebSocket, raw: unknown): void => {
    let frame: SouthboundDataFrame;
    try {
      frame = JSON.parse(String(raw)) as SouthboundDataFrame;
    } catch {
      return;
    }
    if (!frame || typeof frame !== "object" || !("type" in frame)) return;

    if (frame.type === "FWD_PING") {
      if (ws.readyState === ws.OPEN) {
        ws.send(JSON.stringify({ type: "FWD_PONG", nonce: frame.nonce } satisfies SouthboundDataFrame));
      }
      return;
    }

    if (frame.type === "FWD_DRAIN") {
      // Gateway Pod is draining: close once active streams finish so next stream dials a healthy Pod.
      if (activeInboundHttpStreams.size === 0) {
        if (dataWs === ws) {
          dataWs = null;
          dataWsWelcomed = false;
        }
        try {
          ws.close(1000, "FWD_DRAIN_ACK");
        } catch {
          // ignore
        }
      }
      return;
    }

    if (frame.type === "FWD_STREAM_OPEN") {
      clearDataIdleTimer();
      const fenceEval = workerFence.evaluateIncomingOpenSync({
        incomingConnId: currentDataConnId,
        incomingConnSeq: frame.expectedWorkerConnSeq ?? workerFence.current.activeConnSeq,
        requestAuthorityEpoch: frame.authorityEpoch,
      });
      if (!fenceEval.ok) {
        if (ws.readyState === ws.OPEN) {
          const errFrame: SouthboundDataFrame = {
            type: "FWD_STREAM_OPEN_ERR",
            streamId: frame.streamId,
            code: fenceEval.code,
            message: `Worker fenced incoming stream (${fenceEval.code})`,
            activeWorkerConnSeq: fenceEval.activeWorkerConnSeq,
          };
          ws.send(JSON.stringify(errFrame));
        }
        scheduleDataIdleClose();
        return;
      }

      activeInboundHttpStreams.set(frame.streamId, {
        openFrame: frame,
        bodyChunks: [],
        aborted: false,
      });
      return;
    }

    if (frame.type === "FWD_STREAM_DATA") {
      const st = activeInboundHttpStreams.get(frame.streamId);
      if (!st || st.aborted) return;
      st.bodyChunks.push(Buffer.from(frame.payloadBase64, "base64"));
      return;
    }

    if (frame.type === "FWD_STREAM_RST") {
      const st = activeInboundHttpStreams.get(frame.streamId);
      if (st) {
        st.aborted = true;
        activeInboundHttpStreams.delete(frame.streamId);
      }
      scheduleDataIdleClose();
      return;
    }

    if (frame.type === "FWD_STREAM_EOF") {
      const st = activeInboundHttpStreams.get(frame.streamId);
      if (!st || st.aborted) return;
      const reqBody = Buffer.concat(st.bodyChunks);
      const handler = opts.localEndpointHandler;

      void (async () => {
        try {
          const resp: LocalEndpointHttpResponse = handler
            ? await handler({
                method: st.openFrame.httpMethod ?? "GET",
                subpath: st.openFrame.subpath ?? "/",
                headers: st.openFrame.headers ?? {},
                body: reqBody,
              })
            : {
                status: 404,
                contentType: "application/json",
                body: JSON.stringify({ error: "NO_LOCAL_ENDPOINT_HANDLER" }),
              };
          if (st.aborted || ws.readyState !== ws.OPEN) return;

          const openOk: SouthboundDataFrame = {
            type: "FWD_STREAM_OPEN_OK",
            streamId: st.openFrame.streamId,
            httpStatus: resp.status,
            contentType: resp.contentType,
            headers: resp.headers,
          };
          ws.send(JSON.stringify(openOk));

          const bodyBuf =
            typeof resp.body === "string" ? Buffer.from(resp.body, "utf8") : Buffer.from(resp.body);
          const sliceSize = 16 * 1024;
          let seq = 1;
          for (let offset = 0; offset < bodyBuf.byteLength; offset += sliceSize) {
            if (st.aborted || ws.readyState !== ws.OPEN) return;
            const slice = bodyBuf.subarray(offset, Math.min(bodyBuf.byteLength, offset + sliceSize));
            const dataFrame: SouthboundDataFrame = {
              type: "FWD_STREAM_DATA",
              streamId: st.openFrame.streamId,
              chunkSeq: seq++,
              payloadBase64: slice.toString("base64"),
              byteLength: slice.byteLength,
            };
            ws.send(JSON.stringify(dataFrame));
          }
          if (!st.aborted && ws.readyState === ws.OPEN) {
            ws.send(
              JSON.stringify({
                type: "FWD_STREAM_EOF",
                streamId: st.openFrame.streamId,
              } satisfies SouthboundDataFrame),
            );
          }
        } catch (err) {
          if (!st.aborted && ws.readyState === ws.OPEN) {
            ws.send(
              JSON.stringify({
                type: "FWD_STREAM_RST",
                streamId: st.openFrame.streamId,
                code: "UPSTREAM_ERROR",
                message: err instanceof Error ? err.message : String(err),
              } satisfies SouthboundDataFrame),
            );
          }
        } finally {
          activeInboundHttpStreams.delete(st.openFrame.streamId);
          scheduleDataIdleClose();
        }
      })();
    }
  };

  const ensureDataWsConnected = (dialOpts?: {
    readonly dialTicket?: string;
    readonly requestId?: string;
  }): Promise<WebSocket> => {
    if (stopping || terminalAuthRevoked) {
      return Promise.reject(new Error("Host stopping or revoked"));
    }
    if (dataWs && dataWs.readyState === dataWs.OPEN && dataWsWelcomed) {
      scheduleDataIdleClose();
      return Promise.resolve(dataWs);
    }
    if (inFlightDataDial) {
      return inFlightDataDial;
    }

    dataDialCount += 1;
    const dialPromise = new Promise<WebSocket>((resolve, reject) => {
      const ws = new WebSocket(`${opts.gatewayWsBaseUrl}/southbound/data`);
      let welcomed = false;
      const candidateSeq = workerFence.current.activeConnSeq + 1;

      ws.on("message", (raw) => {
        if (!welcomed) {
          try {
            const first = JSON.parse(String(raw)) as SouthboundDataFrame;
            if (first.type === "DATA_WELCOME") {
              welcomed = true;
              currentDataConnId = first.connId;
              workerFence.activateNewConnectionSync(first.connId);
              dataWs = ws;
              dataWsWelcomed = true;
              while (pendingDataFrames.length > 0 && ws.readyState === ws.OPEN) {
                const next = pendingDataFrames.shift()!;
                ws.send(JSON.stringify(next));
              }
              scheduleDataIdleClose();
              resolve(ws);
              return;
            }
          } catch {
            // fallthrough
          }
        }
        handleDataMessage(ws, raw);
      });

      ws.once("open", () => {
        const hello: SouthboundDataFrame = {
          type: "DATA_HELLO",
          agentId: opts.agentId,
          accountId: opts.accountId,
          dialTicket: dialOpts?.dialTicket,
          workerBootId: workerFence.workerBootId,
          workerConnSeq: candidateSeq,
          requestId: dialOpts?.requestId,
        };
        ws.send(JSON.stringify(hello));
      });

      ws.once("error", (err) => {
        if (!welcomed) {
          reject(err);
        }
      });

      ws.on("close", (code) => {
        if (code === 1008) {
          terminalAuthRevoked = true;
          pendingDataFrames.length = 0;
        }
        if (dataWs === ws) {
          dataWs = null;
          dataWsWelcomed = false;
          currentDataConnId = "";
        }
        for (const st of activeInboundHttpStreams.values()) {
          st.aborted = true;
        }
        activeInboundHttpStreams.clear();
        clearDataIdleTimer();
        if (!welcomed) {
          reject(new Error(`Southbound data closed before DATA_WELCOME (${code})`));
        }
      });
    }).finally(() => {
      inFlightDataDial = null;
    });

    inFlightDataDial = dialPromise;
    return dialPromise;
  };

  const sendDataFrame = (frame: SouthboundDataFrame): void => {
    if (stopping || terminalAuthRevoked) return;
    if (dataWs && dataWs.readyState === dataWs.OPEN && dataWsWelcomed) {
      dataWs.send(JSON.stringify(frame));
      scheduleDataIdleClose();
      return;
    }
    if (pendingDataFrames.length < 256) {
      pendingDataFrames.push(frame);
    }
    void ensureDataWsConnected().catch(() => {});
  };

  let kernelRef: AgentHostRuntime | null = null;

  const acpProvider =
    opts.customProvider !== undefined
      ? null
      : new T3EffectAcpProvider({
          providerInstanceId: "inst_acp_local",
          workspaceDir: opts.workspaceDir,
          command: opts.acpCommand ?? "opencode",
          args: opts.acpArgs ?? ["acp", "--cwd", opts.workspaceDir],
          env: opts.acpEnv,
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
                      nowMs: Date.now(),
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
              agentId: opts.agentId,
              accountId: opts.accountId,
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
    agentId: opts.agentId,
    accountId: opts.accountId,
    db,
    eventLogId: opts.initialEventLogId ?? `elog_${opts.agentId}_${randomUUID()}`,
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
  kernel.recoverAfterProcessLoss(Date.now());

  // 2. Define real-time `EventSink` committed batch & push listeners (`B32` + `SOUTH_PUB_ACK` Fix):
  const liveListeners = {
    onCommittedBatch: ({
      agentId,
      accountId,
      eventLogId,
      prevPts,
      batch,
    }: Parameters<NonNullable<Parameters<AgentHostRuntime["setListeners"]>[0]["onCommittedBatch"]>>[0]) => {
      sendControlFrame({
        type: "SOUTH_COMMITTED_BATCH",
        agentId,
        accountId,
        eventLogId,
        prevPts,
        batch,
        hasPendingApprovals: kernel.hasPendingApprovals(),
      });
      Queue.offerUnsafe(workerWakeQueue, true);
    },
    onPushSignal: (
      sig: Parameters<NonNullable<Parameters<AgentHostRuntime["setListeners"]>[0]["onPushSignal"]>>[0],
    ) => {
      sendControlFrame({
        type: "SOUTH_PUSH_SIGNALS",
        agentId: opts.agentId,
        accountId: opts.accountId,
        signals: [sig],
      });
    },
  };
  kernel.setListeners({});

  // 3. Start Effect background `EffectOutbox` + `Early Stop` reaper worker fiber (`B13` Fix):
  const hasPendingEarlyStopCandidates = (): boolean => {
    const row = db
      .prepare(
        "SELECT 1 AS ok FROM run_attempts WHERE pending_interrupt = 1 AND provider_turn_started = 0 AND status = 'cancelling' LIMIT 1",
      )
      .get() as { ok: number } | undefined;
    return row !== undefined;
  };

  const workerLoopEffect = Effect.gen(function* () {
    while (!stopping) {
      let progressed = true;
      while (progressed && !stopping) {
        progressed = yield* hostLock.withPermits(1)(
          Effect.sync(() => {
            const nowMs = Date.now();
            const reaped = kernel.enforceEarlyStopGraceTimeout(nowMs, opts.earlyStopGraceMs);
            const eff = kernel.stepEffectWorker(undefined, nowMs);
            if (eff !== null) {
              // Pre-warm on-demand Forward/Data tunnel as soon as an active Run dispatches to Provider
              // (99% idle Agents keep 0 Data WSS; active Runs stream chunks with 0ms cold-dial race,
              // and idle reaper auto-closes Data WSS back to 0 after `forwardIdleCloseMs`!):
              void ensureDataWsConnected().catch(() => {});
            }
            return reaped > 0 || eff !== null;
          }),
        );
      }
      if (stopping) break;
      const needsGraceTick = yield* hostLock.withPermits(1)(
        Effect.sync(() => hasPendingEarlyStopCandidates()),
      );
      if (needsGraceTick) {
        const maybeWake = yield* Queue.take(workerWakeQueue).pipe(
          Effect.timeoutOption("50 millis"),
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

  const handleControlRpcReq = (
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
              principalId: String(p.principalId ?? opts.accountId),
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
              nowMs: Number(p.nowMs ?? Date.now()),
            });
            Queue.offerUnsafe(workerWakeQueue, true);
            break;

          case "host.consumeMailboxCommand":
            result = kernel.consumeMailboxCommand({
              clientCommandId: String(p.clientCommandId),
              submittedEventLogId: (p.submittedEventLogId as string | null) ?? null,
              dispatchedEventLogId: (p.dispatchedEventLogId as string | null) ?? undefined,
              expectedHostEventLogId: (p.expectedHostEventLogId as string | null) ?? undefined,
              commandCreatedAtMs: p.commandCreatedAtMs as number | undefined,
              ttlExpiredAtGateway: Boolean(p.ttlExpiredAtGateway),
              claimNowMs: Number(p.claimNowMs ?? Date.now()),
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
              commandCreatedAtMs: Number(p.commandCreatedAtMs ?? Date.now()),
              payloadSha256: String(p.payloadSha256 ?? ""),
              nowMs: Number(p.nowMs ?? Date.now()),
            });
            break;

          case "host.hasCommandReceipt":
            result = kernel.hasCommandReceipt(String(p.principalId), String(p.commandId));
            break;
        }
        return { hostEventLogId: kernel.syncMeta.eventLogId, result };
      }),
    );

    void runtime
      .runPromise(Effect.exit(executeRpc))
      .then((exit) => {
        if (exit._tag === "Success") {
          sendControlFrame({
            type: "SOUTH_RPC_RES",
            rpcId: frame.rpcId,
            ok: true,
            hostEventLogId: exit.value.hostEventLogId,
            result: exit.value.result,
          });
        } else {
          sendControlFrame({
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

  const connectControlOnce = async (): Promise<void> => {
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

    if (!onDemandDataTunnel) {
      await ensureDataWsConnected();
    }

    const openedControlWs = await new Promise<WebSocket>((resolve, reject) => {
      const ws = new WebSocket(`${opts.gatewayWsBaseUrl}/southbound/control`);
      let welcomed = false;

      ws.on("message", (raw) => {
        let frame: SouthboundControlGatewayToHostFrame;
        try {
          frame = JSON.parse(String(raw)) as SouthboundControlGatewayToHostFrame;
        } catch {
          return;
        }
        if (frame.type === "SOUTH_WELCOME") {
          if (!welcomed) {
            welcomed = true;
            controlBackoff.markReady(Date.now());
            void runtime
              .runPromise(
                hostLock.withPermits(1)(
                  Effect.sync(() => {
                    if (controlWs === ws && ws.readyState === ws.OPEN) {
                      kernel.setListeners(liveListeners);
                      kernel.flushPendingPublications(Date.now());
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
          controlBackoff.recordValidPong(Date.now());
          sendControlFrame({
            type: "SOUTH_PONG",
            nonce: frame.nonce,
            headPts: kernel.syncMeta.lastPts,
          });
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
          void ensureDataWsConnected({
            dialTicket: frame.dialTicket,
            requestId: frame.requestId,
          }).catch(() => {});
          return;
        }

        if (frame.type === "SOUTH_DRAIN") {
          const nowMs = Date.now();
          controlBackoff.onRetryableFailure(nowMs, {
            retryAfterMs: Math.max(0, frame.earliestRedialAtMs - nowMs),
            spreadMs: frame.spreadMs,
          });
          return;
        }

        if (frame.type === "SOUTH_RPC_REQ") {
          handleControlRpcReq(frame);
        }
      });

      ws.once("open", () => {
        controlWs = ws;
        const meta = kernel.syncMeta;
        const hello: SouthboundControlHostToGatewayFrame = {
          type: "SOUTH_HELLO",
          agentId: opts.agentId,
          accountId: opts.accountId,
          eventLogId: meta.eventLogId,
          headPts: meta.lastPts,
          hasPendingApprovals: kernel.hasPendingApprovals(),
          dialTicket: opts.controlDialTicketProvider?.(),
          workerBootId: workerFence.workerBootId,
          workerConnSeq: myGen,
        };
        ws.send(JSON.stringify(hello));
      });
      ws.once("close", (code) => {
        if (controlWs === ws) {
          kernel.setListeners({});
          kernel.resetInFlightPublicationsOnDisconnect();
        }
        if (code === 1008) {
          terminalAuthRevoked = true;
        }
        if (!welcomed) {
          reject(new Error(`Southbound control closed before SOUTH_WELCOME (${code})`));
        }
      });
      ws.once("error", reject);
    });
    openedControlWs.on("error", () => {});
    openedControlWs.on("close", (code) => {
      if (code === 1008) {
        terminalAuthRevoked = true;
      }
      if (!stopping && !terminalAuthRevoked && myGen === connectGeneration) {
        controlBackoff.onRetryableFailure(Date.now());
        Queue.offerUnsafe(reconnectWakeQueue, true);
      }
    });
    controlWs = openedControlWs;
  };

  await connectControlOnce();

  const reconnectDelayMs = opts.reconnectDelayMs ?? 300;
  const reconnectLoopEffect = Effect.gen(function* () {
    while (!stopping && !terminalAuthRevoked) {
      const wake = yield* Queue.take(reconnectWakeQueue);
      if (!wake || stopping || terminalAuthRevoked) break;
      while (!stopping && !terminalAuthRevoked) {
        const ctrlAlive = controlWs !== null && controlWs.readyState === controlWs.OPEN;
        const dataNeed = !onDemandDataTunnel;
        const dataAlive = !dataNeed || (dataWs !== null && dataWs.readyState === dataWs.OPEN);
        if (ctrlAlive && dataAlive) break;
        const waitMs = Math.max(
          reconnectDelayMs,
          Math.min(2_000, controlBackoff.remainingCooldownMs(Date.now())),
        );
        yield* Effect.sleep(`${waitMs} millis`);
        if (stopping || terminalAuthRevoked) break;
        const reconnExit = yield* Effect.exit(
          Effect.tryPromise({
            try: () => connectControlOnce(),
            catch: (e) => e,
          }),
        );
        if (reconnExit._tag === "Success") {
          break;
        }
      }
    }
  });
  const reconnectFiber = runtime.runFork(reconnectLoopEffect);

  // Trigger one initial worker pass in case startup recovery queued or promoted work:
  Queue.offerUnsafe(workerWakeQueue, true);

  return {
    kernel,
    acpProvider,
    workerFence,
    isDataTunnelConnected: () =>
      dataWs !== null && dataWs.readyState === dataWs.OPEN && dataWsWelcomed,
    getDataDialCount: () => dataDialCount,
    emitBulkDataStreamForTest: ({ conversationId, runId, chunkCount, chunkBytes }) => {
      const payload = "D".repeat(chunkBytes);
      for (let i = 0; i < chunkCount; i++) {
        sendDataFrame({
          type: "DATA_OUTPUT_CHUNK",
          agentId: opts.agentId,
          accountId: opts.accountId,
          conversationId,
          runId,
          mode: "delta",
          chunk: payload,
        });
      }
    },
    close: async () => {
      stopping = true;
      clearDataIdleTimer();
      Queue.offerUnsafe(workerWakeQueue, false);
      Queue.offerUnsafe(reconnectWakeQueue, false);
      await runtime.runPromise(Fiber.interrupt(workerFiber));
      await runtime.runPromise(Fiber.interrupt(reconnectFiber));
      if (acpProvider) {
        await acpProvider.shutdown();
      }
      controlWs?.close();
      dataWs?.close();
      await runtime.dispose();
      try {
        db.close();
      } catch {
        // already closed
      }
    },
  };
}
