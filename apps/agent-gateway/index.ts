/**
 * `apps/agent-gateway` — Real HTTP + Dual-Channel WebSocket Cloud Gateway Server powered by `Effect v4`.
 *
 * Wraps the `v5.3` `StatelessAgentGateway` SQLite control plane (`mailbox_commands`, `agent_registry`,
 * 10s one-time `wsTicket` `GETDEL`) with:
 * - `POST /auth/ws-ticket` -> issues short-lived single-use `wsTicket`
 * - `WS /northbound?ticket=...` -> Client multiplexed RPCs + real-time `NOTIFY_DATA` / `MAILBOX_UPDATED`
 * - `WS /southbound/control` -> Agent Control WSS (async `Semaphore(1)` FIFO Mailbox drain, online approvals,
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
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Semaphore from "effect/Semaphore";

import {
  COMMAND_POLICIES,
  PROTOCOL_LIMITS,
  ProtocolInvariantError,
  assertRoutingIdentifierBounds,
  isTerminalMailboxStatus,
  type AgentAuthorityLease,
  type CommandReceiptStatus,
  type IssueWsTicketRequest,
  type IssueWsTicketResponse,
  type MailboxCommand,
  type MailboxLedgerStatus,
  type NorthboundDownlinkFrame,
  type NorthboundRpcRequest,
  type RunStatus,
  type SouthboundControlGatewayToHostFrame,
  type SouthboundControlHostToGatewayFrame,
  type SouthboundDataFrame,
  type TimelineItemView,
  type WireErrorPayload,
} from "../../packages/gateway-contracts/index.ts";
import {
  BidirectionalHeartbeatMonitor,
  ByomSecurityGate,
  FourTierStreamMux,
  MultiClusterDirectory,
  OnDemandForwardPool,
  PodDrainStateMachine,
  PodMemoryBudget,
  TunnelBackoffController,
} from "../../packages/tunnel-forward/index.ts";
import type { AgentHostRuntime } from "../../packages/agent-host-runtime/kernel.ts";
import { StatelessAgentGateway, type AgentConnectionHandle } from "./kernel.ts";

interface RemoteAgentControlSession {
  readonly agentId: string;
  readonly accountId: string;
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
  readonly acquireLeaseForAgent: (accountId: string, agentId: string) => AgentAuthorityLease;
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

export async function startLiveGatewayServer(opts?: {
  readonly dbPath?: string;
  readonly port?: number;
  readonly onlineLeaseMs?: number;
  readonly clusterId?: string;
  readonly gatewayId?: string;
  readonly bootId?: string;
  readonly dialSecret?: string;
  readonly requireDialTickets?: boolean;
  readonly southHeartbeatIntervalMs?: number;
  readonly forwardIdleCloseMs?: number;
  readonly endpointDialBudgetMs?: number;
}): Promise<LiveGatewayServerHandle> {
  const onlineLeaseMs = opts?.onlineLeaseMs ?? 30_000;
  const clusterId = opts?.clusterId ?? "cell-local-1";
  const gatewayId = opts?.gatewayId ?? "gw-1";
  const gatewayBootId = opts?.bootId ?? `gboot_${randomUUID()}`;
  const requireDialTickets = opts?.requireDialTickets ?? false;
  const southHeartbeatIntervalMs = opts?.southHeartbeatIntervalMs ?? 20_000;
  const forwardIdleCloseMs = opts?.forwardIdleCloseMs ?? 60_000;
  const endpointDialBudgetMs = opts?.endpointDialBudgetMs ?? 5_000;

  const db = new DatabaseSync(opts?.dbPath ?? ":memory:");
  if (opts?.dbPath && opts.dbPath !== ":memory:") {
    db.exec("PRAGMA journal_mode = WAL;");
  }
  const kernel = new StatelessAgentGateway(db);
  const directory = new MultiClusterDirectory();
  const securityGate = new ByomSecurityGate(opts?.dialSecret ?? "amg-stage0-default-dial-secret");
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

  // Per-agent `Effect` Semaphore(1) guarantees strict FIFO serialization of Mailbox drain & online command pre-registration
  // without blocking read-only RPCs or Data-channel output streaming!
  const runtime = ManagedRuntime.make(Layer.empty);
  const agentLocks = new Map<string, Semaphore.Semaphore>();
  const getAgentLock = (agentId: string): Semaphore.Semaphore => {
    let lock = agentLocks.get(agentId);
    if (!lock) {
      lock = Semaphore.makeUnsafe(1);
      agentLocks.set(agentId, lock);
    }
    return lock;
  };

  const controlSessions = new Map<string, RemoteAgentControlSession>();
  const dataSocketsByAgent = new Map<string, Set<WebSocket>>();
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
            const dialTicket = securityGate.issueDialTicket({
              accountId: ctrl.accountId,
              agentId,
              targetClusterId: clusterId,
              pool: "forward",
              nowMs: Date.now(),
            });
            const reqId = `fwd_dial_${agentId}_${attemptEpoch}`;
            if (ctrl.ws.readyState === ctrl.ws.OPEN) {
              ctrl.ws.send(
                JSON.stringify({
                  type: "ENSURE_FORWARD_TUNNEL",
                  pool: "forward",
                  requestId: reqId,
                  targetClusterId: clusterId,
                  deadlineMs: Date.now() + endpointDialBudgetMs,
                  dialTicket,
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
        closeHandle: (handle) =>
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
      });
      forwardPoolsByAgent.set(agentId, pool);
    }
    return pool;
  };

  // B10 Fix: Immediately terminate all live Southbound Control & Data WebSockets, fail pending RPCs,
  // and abort any in-flight Endpoint HTTP streams whenever `kernel.revokeAgentCredential` is invoked!
  kernel.setOnAgentRevoked((revokedAgentId) => {
    const ctrl = controlSessions.get(revokedAgentId);
    if (ctrl) {
      controlSessions.delete(revokedAgentId);
      if (ctrl.heartbeatTimer) {
        clearInterval(ctrl.heartbeatTimer);
        ctrl.heartbeatTimer = null;
      }
      ctrl.handle.active = false;
      for (const d of ctrl.pendingRpcs.values()) {
        Effect.runSync(
          Deferred.fail(
            d,
            new ProtocolInvariantError("CREDENTIAL_REVOKED", "Agent credential revoked", false),
          ),
        );
      }
      ctrl.pendingRpcs.clear();
      ctrl.ws.close(1008, "CREDENTIAL_REVOKED");
    }
    for (const [sid, st] of [...pendingEndpointStreams.entries()]) {
      if (st.agentId === revokedAgentId) {
        pendingEndpointStreams.delete(sid);
        Effect.runSync(
          Deferred.fail(
            st.doneDeferred,
            new ProtocolInvariantError("CREDENTIAL_REVOKED", "Agent credential revoked", false),
          ),
        );
      }
    }
    const fwdHandle = activeForwardHandleByAgent.get(revokedAgentId);
    if (fwdHandle) {
      activeForwardHandleByAgent.delete(revokedAgentId);
    }
    const dataSet = dataSocketsByAgent.get(revokedAgentId);
    if (dataSet) {
      dataSocketsByAgent.delete(revokedAgentId);
      for (const dws of dataSet) {
        dws.close(1008, "CREDENTIAL_REVOKED");
      }
    }
  });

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

  // Async Two-Phase Mailbox Drain & Unconfirmed Receipt Reconciliation (`Effect` generator):
  const drainRemoteAgentMailboxEffect = (agentId: string): Effect.Effect<void> =>
    getAgentLock(agentId).withPermits(1)(
      Effect.gen(function* () {
        const session = controlSessions.get(agentId);
        if (!session || !session.handle.active) return;
        if (kernel.getPendingMailboxCount(agentId) === 0) return;

        const claimNowMs = Date.now();
        const { claim, entries, reconcileReceiptOnlyEntries } = kernel.claimMailboxBatch(
          session.handle,
          claimNowMs,
        );

        // 1. Reconcile prior `dispatched_unconfirmed` / expired receipt-only entries first:
        for (const rec of reconcileReceiptOnlyEntries) {
          const recNowMs = Date.now();
          const rpcExit = yield* Effect.exit(
            callRemoteHostRpc<{ status: CommandReceiptStatus }>(
              agentId,
              session.accountId,
              "host.reconcileOrCloseEligibility",
              {
                principalId: rec.accountId,
                commandId: rec.clientCommandId,
                submittedEventLogId: rec.submittedEventLogId,
                dispatchedEventLogId: rec.dispatchedEventLogId,
                commandCreatedAtMs: rec.createdAtMs,
                payloadSha256: rec.payloadSha256,
                nowMs: recNowMs,
              },
            ).pipe(Effect.timeoutOption(`${onlineLeaseMs} millis`)),
          );
          if (rpcExit._tag === "Failure" || rpcExit.value._tag === "None") {
            kernel.settleMailboxByClaim({
              agentId,
              mailboxSeq: rec.mailboxSeq,
              expectedClaim: {
                claimId: claim.claimId,
                connectionGeneration: session.handle.connectionGeneration,
              },
              transition: { kind: "mark_dispatched_unconfirmed", keepCommandJson: false },
              nowMs: Date.now(),
              strictClaimMatch: false,
            });
            kernel.broadcastMailboxUpdated(session.accountId, agentId);
            return;
          }
          const fence = rpcExit.value.value.result;
          kernel.settleClaimedMailboxEntry(session.handle, {
            claimId: claim.claimId,
            mailboxSeq: rec.mailboxSeq,
            clientCommandId: rec.clientCommandId,
            outcome:
              fence.status === "committed"
                ? { outcome: "committed" }
                : fence.status === "indeterminate_closed"
                  ? { outcome: "history_indeterminate" }
                  : { outcome: "expired_in_flight" },
            nowMs: Date.now(),
          });
        }

        // 2. Dispatch each claimed command entry in strict `mailbox_seq` order:
        for (const entry of entries) {
          const preSend = kernel.beginClaimedMailboxEntryDispatch(session.handle, {
            claimId: claim.claimId,
            authorityEpoch: claim.authorityEpoch,
            mailboxSeq: entry.mailboxSeq,
          });
          const dispatchNowMs = Date.now();
          const ttlExpiredAtDispatch =
            entry.ttlExpiredAtGateway || entry.commandExpiresAtMs < dispatchNowMs;
          const remainingBudgetAtDispatch = ttlExpiredAtDispatch
            ? 0
            : Math.max(0, entry.commandExpiresAtMs - dispatchNowMs);

          const rpcExit = yield* Effect.exit(
            callRemoteHostRpc<ReturnType<AgentHostRuntime["consumeMailboxCommand"]>>(
              agentId,
              session.accountId,
              "host.consumeMailboxCommand",
              {
                clientCommandId: entry.clientCommandId,
                submittedEventLogId: entry.submittedEventLogId,
                dispatchedEventLogId: preSend.dispatchedEventLogId,
                expectedHostEventLogId: preSend.liveHostEventLogId,
                commandCreatedAtMs: entry.createdAtMs,
                ttlExpiredAtGateway: ttlExpiredAtDispatch,
                claimNowMs: dispatchNowMs,
                remainingBudgetMs: remainingBudgetAtDispatch,
                monotonicElapsedSinceClaimMs: 0,
                command: entry.command,
              },
            ).pipe(Effect.timeoutOption(`${onlineLeaseMs} millis`)),
          );

          if (rpcExit._tag === "Failure" || rpcExit.value._tag === "None") {
            kernel.settleMailboxByClaim({
              agentId,
              mailboxSeq: entry.mailboxSeq,
              expectedClaim: {
                claimId: claim.claimId,
                connectionGeneration: session.handle.connectionGeneration,
              },
              transition: {
                kind: "mark_dispatched_unconfirmed",
                keepCommandJson: COMMAND_POLICIES[entry.command.kind].offlineAllowed,
              },
              nowMs: Date.now(),
              strictClaimMatch: false,
            });
            kernel.broadcastMailboxUpdated(session.accountId, agentId);
            return;
          }

          kernel.settleClaimedMailboxEntry(session.handle, {
            claimId: claim.claimId,
            mailboxSeq: entry.mailboxSeq,
            clientCommandId: entry.clientCommandId,
            outcome: rpcExit.value.value.result,
            nowMs: Date.now(),
          });
        }
      }),
    );

  // Unified Northbound Command Submission (Online fast-path + Offline Durable Mailbox):
  const submitNorthboundCommandEffect = (input: {
    readonly accountId: string;
    readonly agentId: string;
    readonly clientCommandId: string;
    readonly submittedEventLogId: string | null;
    readonly clientElapsedMs?: number;
    readonly command: MailboxCommand;
  }): Effect.Effect<
    | {
        delivery: "committed";
        status?: RunStatus;
        rejectedInTimelineCode?: string;
        resolvedItem?: TimelineItemView;
      }
    | {
        delivery: "accepted_by_mailbox";
        mailboxSeq: number;
        expiresAtMs: number;
        ledgerStatus?: MailboxLedgerStatus;
      }
    | {
        delivery: "already_settled_tombstone";
        outcome: MailboxLedgerStatus;
      },
    ProtocolInvariantError
  > =>
    Effect.gen(function* () {
      const session = controlSessions.get(input.agentId);
      const isOnline =
        session !== undefined &&
        session.handle.active &&
        session.ws.readyState === session.ws.OPEN;

      if (!isOnline) {
        return yield* Effect.try({
          try: () =>
            kernel.submitMailboxCommand({
              accountId: input.accountId,
              agentId: input.agentId,
              clientCommandId: input.clientCommandId,
              submittedEventLogId: input.submittedEventLogId,
              clientElapsedMs: input.clientElapsedMs,
              gatewayReceivedAtMs: Date.now(),
              command: input.command,
            }),
          catch: (err) =>
            err instanceof ProtocolInvariantError
              ? err
              : new ProtocolInvariantError("INTERNAL_ERROR", String(err), true),
        });
      }

      // Agent IS online: drain any queued backlog first under per-agent Semaphore(1), then dispatch online!
      yield* drainRemoteAgentMailboxEffect(input.agentId);

      return yield* getAgentLock(input.agentId).withPermits(1)(
        Effect.gen(function* () {
          const liveSession = controlSessions.get(input.agentId);
          if (
            !liveSession ||
            !liveSession.handle.active ||
            liveSession.ws.readyState !== liveSession.ws.OPEN
          ) {
            // Agent disconnected while draining backlog -> fall back to offline mailbox rules!
            return yield* Effect.try({
              try: () =>
                kernel.submitMailboxCommand({
                  accountId: input.accountId,
                  agentId: input.agentId,
                  clientCommandId: input.clientCommandId,
                  submittedEventLogId: input.submittedEventLogId,
                  clientElapsedMs: input.clientElapsedMs,
                  gatewayReceivedAtMs: Date.now(),
                  command: input.command,
                }),
              catch: (err) =>
                err instanceof ProtocolInvariantError
                  ? err
                  : new ProtocolInvariantError("INTERNAL_ERROR", String(err), true),
            });
          }

          const rxNowMs = Date.now();
          const pre = yield* Effect.try({
            try: () =>
              kernel.preregisterRemoteOnlineCommand(liveSession.handle, {
                accountId: input.accountId,
                agentId: input.agentId,
                clientCommandId: input.clientCommandId,
                submittedEventLogId: input.submittedEventLogId,
                clientElapsedMs: input.clientElapsedMs,
                onlineLeaseMs,
                command: input.command,
                nowMs: rxNowMs,
              }),
            catch: (err) =>
              err instanceof ProtocolInvariantError
                ? err
                : new ProtocolInvariantError("INTERNAL_ERROR", String(err), false),
          });

          if (pre.mode === "already_settled") {
            return { delivery: "already_settled_tombstone" as const, outcome: pre.outcome };
          }
          if (pre.mode === "already_in_flight") {
            return {
              delivery: "accepted_by_mailbox" as const,
              mailboxSeq: pre.mailboxSeq,
              expiresAtMs: pre.expiresAtMs,
              ledgerStatus: pre.ledgerStatus,
            };
          }

          const expectedClaim = {
            claimId: pre.claimId,
            connectionGeneration: pre.connectionGeneration,
            authorityEpoch: pre.authorityEpoch,
          };
          const dispatchNowMs = Date.now();
          const ttlExpiredAtDispatch =
            pre.hasFiniteTtl && pre.commandExpiresAtMs < dispatchNowMs;
          const remainingBudgetAtDispatch = pre.hasFiniteTtl
            ? ttlExpiredAtDispatch
              ? 0
              : Math.max(0, pre.commandExpiresAtMs - dispatchNowMs)
            : undefined;

          const policy = COMMAND_POLICIES[input.command.kind];
          const fenceAndSettleClosedOnlineClaim = (
            fallbackNowMs: number,
          ): Effect.Effect<
            {
              readonly applied: boolean;
              readonly currentStatus: MailboxLedgerStatus | "(deleted)";
              readonly transportFailed: boolean;
            },
            never
          > =>
            Effect.gen(function* () {
              const curRow = kernel.controlDb
                .prepare(
                  "SELECT status FROM mailbox_commands WHERE agent_id = ? AND mailbox_seq = ?",
                )
                .get(input.agentId, pre.mailboxSeq) as { status: MailboxLedgerStatus } | undefined;
              if (curRow && isTerminalMailboxStatus(curRow.status)) {
                return {
                  applied: false,
                  currentStatus: curRow.status,
                  transportFailed: false,
                };
              }
              const fenceTimeoutMs = Math.max(500, Math.min(2_000, onlineLeaseMs * 4));
              const fenceExit = yield* Effect.exit(
                callRemoteHostRpc<{ status: CommandReceiptStatus }>(
                  input.agentId,
                  input.accountId,
                  "host.reconcileOrCloseEligibility",
                  {
                    principalId: input.accountId,
                    commandId: input.clientCommandId,
                    submittedEventLogId: input.submittedEventLogId,
                    dispatchedEventLogId: pre.dispatchedEventLogId,
                    commandCreatedAtMs: pre.commandCreatedAtMs,
                    payloadSha256: pre.payloadSha256,
                    nowMs: Date.now(),
                  },
                ).pipe(Effect.timeoutOption(`${fenceTimeoutMs} millis`)),
              );
              if (fenceExit._tag === "Failure" || fenceExit.value._tag === "None") {
                const unsettled = kernel.settleMailboxByClaim({
                  agentId: input.agentId,
                  mailboxSeq: pre.mailboxSeq,
                  expectedClaim,
                  transition: {
                    kind: "mark_dispatched_unconfirmed",
                    keepCommandJson: policy.offlineAllowed,
                  },
                  nowMs: fallbackNowMs,
                  strictClaimMatch: false,
                });
                return { ...unsettled, transportFailed: true };
              }
              const fence = fenceExit.value.value.result;
              const closedOutcome =
                fence.status === "committed"
                  ? ({ outcome: "committed" } as const)
                  : fence.status === "indeterminate_closed"
                    ? ({ outcome: "history_indeterminate" } as const)
                    : ({ outcome: "expired_in_flight" } as const);
              const settledClosed = kernel.settleMailboxByClaim({
                agentId: input.agentId,
                mailboxSeq: pre.mailboxSeq,
                expectedClaim,
                transition: { kind: "outcome", outcome: closedOutcome },
                nowMs: Date.now(),
                strictClaimMatch: false,
              });
              return { ...settledClosed, transportFailed: false };
            });

          // B9 Fix: Enforce `onlineLeaseMs` bound on online `host.consumeMailboxCommand` RPC and fence
          // Host commit eligibility (`reconcileOrCloseEligibility`) BEFORE settling `expired`, AND never
          // delete `COMMAND_COMMIT_ELIGIBILITY_CLOSED` rows via `abort_pre_registered_online_rejection`!
          const rpcTimedExit = yield* Effect.exit(
            callRemoteHostRpc<ReturnType<AgentHostRuntime["consumeMailboxCommand"]>>(
              input.agentId,
              input.accountId,
              "host.consumeMailboxCommand",
              {
                clientCommandId: input.clientCommandId,
                submittedEventLogId: input.submittedEventLogId,
                dispatchedEventLogId: pre.dispatchedEventLogId,
                expectedHostEventLogId: pre.dispatchedEventLogId,
                commandCreatedAtMs: pre.commandCreatedAtMs,
                ttlExpiredAtGateway: ttlExpiredAtDispatch,
                claimNowMs: dispatchNowMs,
                remainingBudgetMs: remainingBudgetAtDispatch,
                monotonicElapsedSinceClaimMs: 0,
                command: input.command,
              },
            ).pipe(Effect.timeoutOption(`${onlineLeaseMs} millis`)),
          );

          if (rpcTimedExit._tag === "Failure") {
            const squashed = Cause.squash(rpcTimedExit.cause);
            const protoErr =
              squashed instanceof ProtocolInvariantError
                ? squashed
                : new ProtocolInvariantError(
                    "AGENT_TRANSPORT_INTERRUPTED",
                    squashed instanceof Error ? squashed.message : String(squashed),
                    true,
                  );

            if (protoErr.code === "COMMAND_COMMIT_ELIGIBILITY_CLOSED") {
              const fenced = yield* fenceAndSettleClosedOnlineClaim(Date.now());
              if (
                fenced.currentStatus !== "(deleted)" &&
                isTerminalMailboxStatus(fenced.currentStatus)
              ) {
                if (fenced.currentStatus === "committed") {
                  return {
                    delivery: "already_settled_tombstone" as const,
                    outcome: fenced.currentStatus,
                  };
                }
              }
              return yield* Effect.fail(protoErr);
            }

            if (
              protoErr.code === "AGENT_OFFLINE" ||
              protoErr.code === "AGENT_TRANSPORT_INTERRUPTED" ||
              protoErr.code === "CREDENTIAL_REVOKED"
            ) {
              kernel.settleMailboxByClaim({
                agentId: input.agentId,
                mailboxSeq: pre.mailboxSeq,
                expectedClaim,
                transition: {
                  kind: "mark_dispatched_unconfirmed",
                  keepCommandJson: policy.offlineAllowed,
                },
                nowMs: Date.now(),
                strictClaimMatch: false,
              });
            } else {
              kernel.settleMailboxByClaim({
                agentId: input.agentId,
                mailboxSeq: pre.mailboxSeq,
                expectedClaim,
                transition: { kind: "abort_pre_registered_online_rejection" },
                nowMs: Date.now(),
                strictClaimMatch: false,
              });
            }
            return yield* Effect.fail(protoErr);
          }

          if (rpcTimedExit.value._tag === "None") {
            const fenced = yield* fenceAndSettleClosedOnlineClaim(Date.now());
            if (fenced.currentStatus === "committed") {
              return {
                delivery: "already_settled_tombstone" as const,
                outcome: "committed" as const,
              };
            }
            if (fenced.transportFailed) {
              return yield* Effect.fail(
                new ProtocolInvariantError(
                  "AGENT_TRANSPORT_INTERRUPTED",
                  "Online command lease timed out and Host eligibility fence was unreachable",
                  true,
                ),
              );
            }
            if (fenced.currentStatus === "indeterminate") {
              return yield* Effect.fail(
                new ProtocolInvariantError(
                  "APPROVAL_OUTCOME_INDETERMINATE",
                  "Online command lease expired across indeterminate history gap",
                  false,
                ),
              );
            }
            return yield* Effect.fail(
              new ProtocolInvariantError(
                "MAILBOX_CLAIM_LEASE_EXPIRED",
                `Online command exceeded ${onlineLeaseMs}ms claim lease and eligibility was closed on Host`,
                false,
              ),
            );
          }

          const res = rpcTimedExit.value.value.result;
          if (res.outcome === "rejected_orphan") {
            const settled = kernel.settleMailboxByClaim({
              agentId: input.agentId,
              mailboxSeq: pre.mailboxSeq,
              expectedClaim,
              transition: policy.offlineAllowed
                ? { kind: "outcome", outcome: res }
                : { kind: "abort_pre_registered_online_rejection" },
              nowMs: Date.now(),
              strictClaimMatch: false,
            });
            if (policy.offlineAllowed && settled.applied) {
              kernel.broadcastMailboxUpdated(input.accountId, input.agentId);
            }
            if (!settled.applied && isTerminalMailboxStatus(settled.currentStatus)) {
              return {
                delivery: "already_settled_tombstone" as const,
                outcome: settled.currentStatus,
              };
            }
            return yield* Effect.fail(
              new ProtocolInvariantError(res.rejectCode, res.rejectMessage, false),
            );
          }

          const settled = kernel.settleMailboxByClaim({
            agentId: input.agentId,
            mailboxSeq: pre.mailboxSeq,
            expectedClaim,
            transition: { kind: "outcome", outcome: res },
            nowMs: Date.now(),
            strictClaimMatch: false,
          });
          if (settled.currentStatus !== "committed") {
            return {
              delivery: "already_settled_tombstone" as const,
              outcome: settled.currentStatus,
            };
          }

          return {
            delivery: "committed" as const,
            status: res.outcome === "committed" ? res.status : undefined,
            ...(res.outcome === "committed" && res.resolvedItem !== undefined
              ? { resolvedItem: res.resolvedItem }
              : {}),
            ...(res.outcome === "recorded_in_timeline"
              ? { rejectedInTimelineCode: res.rejectCode }
              : {}),
          };
        }),
      );
    });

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
      const callerAccountId =
        typeof req.headers["x-starlink-account-id"] === "string"
          ? req.headers["x-starlink-account-id"]
          : undefined;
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
            callerAccountId: callerAccountId ?? "(anonymous)",
            tunnelOwnerAccountId: callerAccountId ?? "(owner)",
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
          callerAccountId: callerAccountId!,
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
          const lease = yield* pool.acquireStream({ budgetMs: endpointDialBudgetMs });
          return yield* Effect.gen(function* () {
            const handle = lease.handle;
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
              accountId: precheck.ownerAccountId,
              agentId: precheck.agentId,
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
          }).pipe(Effect.ensuring(lease.releaseStream));
        });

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
      return;
    }

    if (req.method === "POST" && reqUrl.pathname === "/auth/ws-ticket") {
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
            typeof parsed.accountId !== "string" ||
            typeof parsed.deviceId !== "string"
          ) {
            throw new ProtocolInvariantError(
              "INVALID_WS_TICKET_REQUEST",
              "accountId and deviceId must be non-empty strings",
              false,
            );
          }
          assertRoutingIdentifierBounds("accountId", parsed.accountId);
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
          const issued: IssueWsTicketResponse = kernel.issueWsTicket({
            accountId: parsed.accountId,
            deviceId: parsed.deviceId,
            scopes: ["*"],
            nowMs: Date.now(),
          });
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end(JSON.stringify(issued));
        } catch (err) {
          res.writeHead(400, { "Content-Type": "application/json" });
          res.end(JSON.stringify(toWireError(err)));
        }
      });
      return;
    }

    res.writeHead(404, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ error: "Not Found" }));
  });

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
      let sessionDeviceId = "";
      let sessionAccountId = "";
      let boundDevSession: ReturnType<typeof kernel.upgradeClientWebSocketWithTicket> | null = null;
      try {
        const devSession = kernel.upgradeClientWebSocketWithTicket({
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
        boundDevSession = devSession;
        sessionDeviceId = devSession.deviceId;
        sessionAccountId = devSession.accountId;
      } catch {
        socket.write("HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n");
        socket.destroy();
        return;
      }

      wssNorthbound.handleUpgrade(req, socket, head, (ws) => {
        ws.on("error", () => {});
        clientWsRef = ws;
        let accSet = northboundSocketsByAccount.get(sessionAccountId);
        if (!accSet) {
          accSet = new Set();
          northboundSocketsByAccount.set(sessionAccountId, accSet);
        }
        accSet.add(ws);

        ws.on("close", () => {
          accSet?.delete(ws);
          // B2 Fix: Pass exact `boundDevSession` reference so an old zombie socket closing after
          // 150ms race replacement NEVER deletes the winning replacement socket's push registration!
          if (boundDevSession) {
            kernel.disconnectDevice(sessionDeviceId, boundDevSession);
          }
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

            switch (msg.method) {
              case "ping":
                return { pong: true };

              case "sync.getDifference": {
                const { result } = yield* callRemoteHostRpc<{
                  kind: "delta" | "too_long";
                  eventLogId?: string;
                  toPts?: number;
                  snapshotPts?: number;
                  headPts?: number;
                  hasMore?: boolean;
                }>(msg.params.agentId, sessionAccountId, "host.getDifference", {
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
                    kernel.markSyncReady(
                      sessionDeviceId,
                      msg.params.agentId,
                      result.eventLogId,
                      settledPts,
                      boundDevSession ?? undefined,
                    );
                  }
                }
                return result;
              }

              case "sync.ack": {
                kernel.ackSync(
                  sessionDeviceId,
                  msg.params.agentId,
                  msg.params.eventLogId,
                  msg.params.toPts,
                  boundDevSession ?? undefined,
                );
                return { acked: true };
              }

              case "timeline.getRange": {
                const { hostEventLogId, result } = yield* callRemoteHostRpc(
                  msg.params.agentId,
                  sessionAccountId,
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
                  sessionAccountId,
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
                  sessionAccountId,
                  "host.getRunPromptDetail",
                  {
                    principalId: sessionAccountId,
                    conversationId: msg.params.conversationId,
                    runId: msg.params.runId,
                  },
                );
                return result;
              }

              case "recovery.getScope": {
                const { result } = yield* callRemoteHostRpc(
                  msg.params.agentId,
                  sessionAccountId,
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
                  sessionAccountId,
                  "host.resumeConversationQueue",
                  {
                    principalId: sessionAccountId,
                    commandId: msg.params.commandId,
                    conversationId: msg.params.conversationId,
                    expectedRecovery: msg.params.expectedRecovery,
                    nowMs: msg.params.nowMs,
                  },
                );
                return result;
              }

              case "command.submit": {
                return yield* submitNorthboundCommandEffect({
                  accountId: sessionAccountId,
                  agentId: msg.params.agentId,
                  clientCommandId: msg.params.clientCommandId,
                  submittedEventLogId: msg.params.submittedEventLogId,
                  clientElapsedMs: msg.params.clientElapsedMs,
                  command: msg.params.command,
                });
              }

              case "mailbox.listPending": {
                return kernel.listMailboxEntries(sessionAccountId, msg.params.agentId);
              }

              case "mailbox.cancel": {
                const cancelled = kernel.cancelMailboxCommand(
                  sessionAccountId,
                  msg.params.agentId,
                  msg.params.clientCommandId,
                );
                return { cancelled };
              }

              case "mailbox.getOutcome": {
                return kernel.getMailboxCommandOutcome({
                  accountId: sessionAccountId,
                  agentId: msg.params.agentId,
                  clientCommandId: msg.params.clientCommandId,
                  expectedPayloadSha256: msg.params.expectedPayloadSha256,
                });
              }

              default: {
                return yield* Effect.fail(
                  new ProtocolInvariantError(
                    "RPC_METHOD_NOT_FOUND",
                    `Unknown northbound RPC method '${String((msg as { method?: unknown }).method)}'`,
                    false,
                  ),
                );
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
        let activeSession: RemoteAgentControlSession | null = null;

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

          if (frame.type === "SOUTH_HELLO") {
            if (requireDialTickets || frame.dialTicket !== undefined) {
              try {
                securityGate.verifyAndConsumeDialTicket({
                  ticket: frame.dialTicket ?? "",
                  expectedClusterId: clusterId,
                  expectedPool: "control",
                  claimedAccountId: frame.accountId,
                  claimedAgentId: frame.agentId,
                  nowMs: Date.now(),
                });
              } catch (err) {
                const code =
                  err instanceof ProtocolInvariantError ? err.code : "DIAL_TICKET_INVALID";
                ws.close(1008, code);
                return;
              }
            }

            let handle: AgentConnectionHandle;
            try {
              handle = kernel.registerRemoteWebSocketAgent({
                agentId: frame.agentId,
                accountId: frame.accountId,
                eventLogId: frame.eventLogId,
                headPts: frame.headPts,
                hasPendingApprovals: frame.hasPendingApprovals,
                nowMs: Date.now(),
              });
            } catch (err) {
              const code = err instanceof ProtocolInvariantError ? err.code : "SOUTH_AUTH_FAILED";
              ws.close(1008, code);
              return;
            }

            const prev = controlSessions.get(frame.agentId);
            if (prev && prev.ws !== ws) {
              if (prev.heartbeatTimer) {
                clearInterval(prev.heartbeatTimer);
                prev.heartbeatTimer = null;
              }
              for (const d of prev.pendingRpcs.values()) {
                Effect.runSync(
                  Deferred.fail(
                    d,
                    new ProtocolInvariantError(
                      "AGENT_TRANSPORT_INTERRUPTED",
                      "Superseded by newer southbound connection",
                      true,
                    ),
                  ),
                );
              }
              prev.pendingRpcs.clear();
              prev.ws.close();
            }

            const connId = `sctrl_${++nextSouthConnSeq}`;
            const workerBootId = frame.workerBootId ?? `wboot_${frame.agentId}`;
            const workerConnSeq = frame.workerConnSeq ?? handle.connectionGeneration;

            directory.registerWorkerRoute({
              clusterId,
              pool: "control",
              accountId: frame.accountId,
              agentId: frame.agentId,
              gatewayId,
              bootId: gatewayBootId,
              connId,
              workerBootId,
              workerConnSeq,
              registeredAtMs: Date.now(),
            });
            podDrain.registerConnection(connId, frame.agentId);

            const heartbeat = new BidirectionalHeartbeatMonitor({
              periodBaseMs: southHeartbeatIntervalMs,
            });
            const hbTimer =
              southHeartbeatIntervalMs > 0
                ? setInterval(() => {
                    if (ws.readyState !== ws.OPEN) return;
                    if (blackholedSouthControlAgents.has(frame.agentId)) {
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
                      serverNowMs: Date.now(),
                    } satisfies SouthboundControlGatewayToHostFrame);
                  }, southHeartbeatIntervalMs)
                : null;
            hbTimer?.unref?.();

            activeSession = {
              agentId: frame.agentId,
              accountId: frame.accountId,
              connId,
              workerBootId,
              workerConnSeq,
              ws,
              handle,
              heartbeat,
              heartbeatTimer: hbTimer,
              pendingRpcs: new Map(),
            };
            controlSessions.set(frame.agentId, activeSession);

            const welcome: SouthboundControlGatewayToHostFrame = {
              type: "SOUTH_WELCOME",
              connectionGeneration: handle.connectionGeneration,
              serverNowMs: Date.now(),
              gatewayId,
              bootId: gatewayBootId,
              connId,
            };
            sendJson(ws, welcome);

            // Immediately drain any offline queued Durable Mailbox commands (`.catch` prevents unhandled rejection on shutdown)!
            void runtime
              .runPromise(Effect.exit(drainRemoteAgentMailboxEffect(frame.agentId)))
              .catch(() => {});
            return;
          }

          if (!activeSession) return;
          const boundSouthSession = activeSession;

          if (blackholedSouthControlAgents.has(boundSouthSession.agentId)) {
            // Simulated half-open TCP blackhole (`VF10`): packets sent by Host never reach Gateway application layer!
            return;
          }

          if (frame.type === "SOUTH_PONG") {
            // ZERO Redis writes on heartbeat Pong (`Starlink-Forward` §5 / `VF6`)!
            boundSouthSession.heartbeat.receivePong(frame.nonce);
            return;
          }

          if (frame.type === "SOUTH_COMMITTED_BATCH") {
            // B17 Fix: Enforce strict Southbound session-identity binding (`ag-evil` can NEVER forge batches for `ag-victim`)!
            if (
              frame.agentId !== boundSouthSession.agentId ||
              frame.accountId !== boundSouthSession.accountId
            ) {
              ws.close(1008, "AUTH_FORBIDDEN");
              return;
            }
            kernel.onRemoteCommittedBatch({
              agentId: boundSouthSession.agentId,
              accountId: boundSouthSession.accountId,
              connectionGeneration: boundSouthSession.handle.connectionGeneration,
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
            // B17 Fix: Enforce strict Southbound session-identity binding on every PushSignal!
            if (
              frame.agentId !== boundSouthSession.agentId ||
              frame.accountId !== boundSouthSession.accountId ||
              !Array.isArray(frame.signals) ||
              frame.signals.some(
                (sig) =>
                  sig.agentId !== boundSouthSession.agentId ||
                  sig.accountId !== boundSouthSession.accountId,
              )
            ) {
              ws.close(1008, "AUTH_FORBIDDEN");
              return;
            }
            kernel.onRemotePushSignals(frame.signals);
            sendJson(ws, {
              type: "SOUTH_PUB_ACK",
              ackedPushIds: frame.signals.map((s) => s.pushId),
            } satisfies SouthboundControlGatewayToHostFrame);
            return;
          }

          if (frame.type === "SOUTH_RPC_RES") {
            const pending = activeSession.pendingRpcs.get(frame.rpcId);
            if (!pending) return;
            activeSession.pendingRpcs.delete(frame.rpcId);
            const updater = (
              activeSession.handle as AgentConnectionHandle & {
                __updateSyncMeta?: (logId: string, pts: number) => void;
              }
            ).__updateSyncMeta;
            updater?.(frame.hostEventLogId, activeSession.handle.headPts);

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
          if (!activeSession) return;
          const closedSession = activeSession;
          if (closedSession.heartbeatTimer) {
            clearInterval(closedSession.heartbeatTimer);
            closedSession.heartbeatTimer = null;
          }
          for (const d of closedSession.pendingRpcs.values()) {
            Effect.runSync(
              Deferred.fail(
                d,
                new ProtocolInvariantError(
                  "AGENT_TRANSPORT_INTERRUPTED",
                  `Agent ${closedSession.agentId} southbound control socket closed mid-RPC`,
                  true,
                ),
              ),
            );
          }
          closedSession.pendingRpcs.clear();
          directory.unregisterWorkerRouteCas({
            pool: "control",
            agentId: closedSession.agentId,
            expectedGatewayId: gatewayId,
            expectedBootId: gatewayBootId,
            expectedConnId: closedSession.connId,
          });
          if (controlSessions.get(closedSession.agentId) === closedSession) {
            controlSessions.delete(closedSession.agentId);
          }
          kernel.unregisterRemoteWebSocketAgent(
            closedSession.agentId,
            closedSession.handle.connectionGeneration,
          );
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
        let authorizedDataAgent: {
          readonly agentId: string;
          readonly accountId: string;
          readonly connId: string;
          readonly handle: ActiveForwardTunnelHandle;
        } | null = null;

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

          if (frame.type === "DATA_HELLO") {
            const ownerRow = kernel.controlDb
              .prepare("SELECT owner_account_id, revoked FROM agent_registry WHERE agent_id = ?")
              .get(frame.agentId) as { owner_account_id: string; revoked: number } | undefined;
            if (
              ownerRow &&
              (ownerRow.owner_account_id !== frame.accountId || Number(ownerRow.revoked) === 1)
            ) {
              ws.close(1008, "AUTH_FORBIDDEN");
              return;
            }
            if (requireDialTickets || frame.dialTicket !== undefined) {
              try {
                securityGate.verifyAndConsumeDialTicket({
                  ticket: frame.dialTicket ?? "",
                  expectedClusterId: clusterId,
                  expectedPool: "forward",
                  claimedAccountId: frame.accountId,
                  claimedAgentId: frame.agentId,
                  nowMs: Date.now(),
                });
              } catch (err) {
                const code =
                  err instanceof ProtocolInvariantError ? err.code : "DIAL_TICKET_INVALID";
                ws.close(1008, code);
                return;
              }
            }

            const dataConnId = `sfwd_${++nextSouthConnSeq}`;
            const workerBootId = frame.workerBootId ?? `wboot_${frame.agentId}`;
            const workerConnSeq = frame.workerConnSeq ?? 1;
            const fwdHandle: ActiveForwardTunnelHandle = {
              agentId: frame.agentId,
              accountId: frame.accountId,
              connId: dataConnId,
              workerBootId,
              workerConnSeq,
              ws,
              mux: new FourTierStreamMux({ podBudget: podMemoryBudget }),
            };
            authorizedDataAgent = {
              agentId: frame.agentId,
              accountId: frame.accountId,
              connId: dataConnId,
              handle: fwdHandle,
            };
            activeForwardHandleByAgent.set(frame.agentId, fwdHandle);
            directory.registerWorkerRoute({
              clusterId,
              pool: "forward",
              accountId: frame.accountId,
              agentId: frame.agentId,
              gatewayId,
              bootId: gatewayBootId,
              connId: dataConnId,
              workerBootId,
              workerConnSeq,
              registeredAtMs: Date.now(),
            });
            podDrain.registerConnection(dataConnId, frame.agentId);

            let dset = dataSocketsByAgent.get(frame.agentId);
            if (!dset) {
              dset = new Set();
              dataSocketsByAgent.set(frame.agentId, dset);
            }
            dset.add(ws);

            sendJson(ws, {
              type: "DATA_WELCOME",
              connId: dataConnId,
              gatewayId,
              bootId: gatewayBootId,
              serverNowMs: Date.now(),
            } satisfies SouthboundDataFrame);

            const waiter = pendingForwardDialByAgent.get(frame.agentId);
            if (waiter) {
              pendingForwardDialByAgent.delete(frame.agentId);
              Effect.runSync(Deferred.succeed(waiter, fwdHandle));
            }

            ws.once("close", () => {
              dset?.delete(ws);
              directory.unregisterWorkerRouteCas({
                pool: "forward",
                agentId: frame.agentId,
                expectedGatewayId: gatewayId,
                expectedBootId: gatewayBootId,
                expectedConnId: dataConnId,
              });
              if (activeForwardHandleByAgent.get(frame.agentId) === fwdHandle) {
                activeForwardHandleByAgent.delete(frame.agentId);
              }
              const pool = forwardPoolsByAgent.get(frame.agentId);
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
                if (st.agentId === frame.agentId) {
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
            return;
          }

          if (!authorizedDataAgent) {
            ws.close(1008, "AUTH_FORBIDDEN");
            return;
          }

          if (frame.type === "FWD_PONG") {
            return;
          }

          if (frame.type === "FWD_STREAM_OPEN_OK") {
            const st = pendingEndpointStreams.get(frame.streamId);
            if (!st || st.agentId !== authorizedDataAgent.agentId) return;
            st.openConfirmed = true;
            st.httpStatus = frame.httpStatus ?? 200;
            st.contentType = frame.contentType ?? "application/octet-stream";
            st.headers = frame.headers ?? {};
            authorizedDataAgent.handle.mux.confirmOpenOkSync(frame.streamId, Date.now());
            return;
          }

          if (frame.type === "FWD_STREAM_OPEN_ERR") {
            const st = pendingEndpointStreams.get(frame.streamId);
            if (!st || st.agentId !== authorizedDataAgent.agentId) return;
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
            if (!st || st.agentId !== authorizedDataAgent.agentId) return;
            st.responseChunks.push(Buffer.from(frame.payloadBase64, "base64"));
            return;
          }

          if (frame.type === "FWD_STREAM_EOF") {
            const st = pendingEndpointStreams.get(frame.streamId);
            if (!st || st.agentId !== authorizedDataAgent.agentId) return;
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
            if (!st || st.agentId !== authorizedDataAgent.agentId) return;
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
            // B8 & B10 Fix: Verify Data WSS sender authenticated via `DATA_HELLO`, matches active non-revoked Control session owner!
            const activeCtrl = controlSessions.get(frame.agentId);
            if (
              authorizedDataAgent.agentId !== frame.agentId ||
              authorizedDataAgent.accountId !== frame.accountId ||
              !activeCtrl ||
              !activeCtrl.handle.active ||
              activeCtrl.accountId !== frame.accountId
            ) {
              ws.close(1008, "AUTH_FORBIDDEN");
              return;
            }
            const targets = northboundSocketsByAccount.get(frame.accountId);
            if (!targets) return;
            const outFrame: NorthboundDownlinkFrame = {
              type: "OUTPUT_STREAM_FRAME",
              agentId: frame.agentId,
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
      });
      return;
    }

    socket.destroy();
  });

  const port = await new Promise<number>((resolve, reject) => {
    httpServer.once("error", reject);
    httpServer.listen(opts?.port ?? 0, "127.0.0.1", () => {
      const addr = httpServer.address() as { port: number };
      resolve(addr.port);
    });
  });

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
    initiatePodDrain: (nowMs = Date.now()) => {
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
    },
    acquireLeaseForAgent: (accountId, agentId) =>
      kernel.acquireAuthorityLease({
        accountId,
        agentId,
        holderInstanceId: `inst_${agentId}`,
        nowMs: Date.now(),
        ttlMs: 60_000,
      }),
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
      await runtime.dispose();
      try {
        db.close();
      } catch {
        // already closed
      }
    },
  };
}
