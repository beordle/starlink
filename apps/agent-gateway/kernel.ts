import { randomBytes } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import {
  GATEWAY_CONTROL_SCHEMA_SQL,
  GATEWAY_CONTROL_SCHEMA_VERSION,
} from "../../packages/gateway-contracts/schema.ts";
import {
  COMMAND_POLICIES,
  PROTOCOL_LIMITS,
  ProtocolInvariantError,
  computeCommandExecutionBudget,
  computeCommandPayloadSha256,
  assertRoutingIdentifierBounds,
  isTerminalMailboxStatus,
  resolveMailboxTransitionRule,
  validateCompleteExpectedRecoveryScope,
  type AgentAuthorityLease,
  type CommandKind,
  type CommandReceiptStatus,
  type ConversationSummaryView,
  type ExpectedRecoveryScope,
  type MailboxClaim,
  type MailboxCommand,
  type MailboxLedgerStatus,
  type MailboxSettlementTransitionRule,
  type MailboxTransitionRuleId,
  type MailboxTurnSubmitCommand,
  type PtsCommitBatch,
  type PushSignal,
  type RunPromptDetailView,
  type RunStatus,
  type TimelineItemView,
} from "../../packages/gateway-contracts/contracts.ts";
import type { AgentHostRuntime } from "../../packages/agent-host-runtime/kernel.ts";

export interface ConnectedDeviceSession {
  readonly deviceId: string;
  readonly accountId: string;
  readonly platform: "ios" | "android" | "web" | "desktop";
  foreground: boolean;
  focusedKey: string | null;
  scopes?: Set<string>;
  readonly syncWaitByAgent: Map<
    string,
    { syncWait: boolean; eventLogId: string; ackedPts: number }
  >;
  onFrame: (
    frame:
      | {
          type: "NOTIFY_DATA";
          agentId: string;
          eventLogId: string;
          prevPts: number;
          toPts: number;
          batch: PtsCommitBatch;
        }
      | { type: "NOTIFY_HINT"; agentId: string; eventLogId: string; latestPts: number }
      | { type: "MAILBOX_UPDATED"; agentId: string },
  ) => void;
}

export interface AgentConnectionHandle {
  readonly agentId: string;
  readonly connectionGeneration: number;
  readonly host: AgentHostRuntime;
  readonly isRemoteAsync?: boolean;
  eventLogId: string;
  headPts: number;
  active: boolean;
}

export interface SystemPushDelivery {
  readonly deviceId: string;
  readonly platform: ConnectedDeviceSession["platform"];
  readonly signal: PushSignal;
  readonly audibleAlert: boolean;
  readonly coalescedTitle?: string;
}

export class PublishShedder {
  private consecutiveSlowCount = 0;
  private sheddingUntilMs = 0;

  isShedding(nowMs: number): boolean {
    return nowMs < this.sheddingUntilMs;
  }

  runNonCriticalPublish<T>(
    nowMs: number,
    measuredDurationMs: number,
    fn: () => T,
  ): { executed: boolean; shed: boolean; isCanaryProbe: boolean; result?: T } {
    if (nowMs < this.sheddingUntilMs) {
      return { executed: false, shed: true, isCanaryProbe: false };
    }
    const isCanaryProbe = this.sheddingUntilMs > 0 && nowMs >= this.sheddingUntilMs;
    const result = fn();
    if (measuredDurationMs >= PROTOCOL_LIMITS.PUBLISH_SHED_SLOW_MS) {
      this.consecutiveSlowCount += 1;
      if (
        isCanaryProbe ||
        this.consecutiveSlowCount >= PROTOCOL_LIMITS.PUBLISH_SHED_CONSECUTIVE_SLOW
      ) {
        this.sheddingUntilMs = nowMs + PROTOCOL_LIMITS.PUBLISH_SHED_WINDOW_MS;
      }
    } else {
      this.consecutiveSlowCount = 0;
      this.sheddingUntilMs = 0;
    }
    return { executed: true, shed: false, isCanaryProbe, result };
  }
}

/**
 * v3.4 Pure SSOT Lightweight Cloud Gateway:
 * - ZERO permanent chat history tables.
 * - Single-table `mailbox_commands` ledger: merges payload storage + 30-day idempotency tombstone into ONE row!
 *   Upon `committed | cancelled | expired`, `command_json` is wiped to `NULL` in-place under a SQLite `CHECK` constraint,
 *   physically eliminating receipt-vs-body split-brain (T38), resurrection (T26), and `MAX(mailbox_seq)` rewind!
 * - `COMMAND_POLICIES` drives offline admission and Gateway-clock `command_expires_at_ms`, handing relative `remainingBudgetMs`
 *   to Agents so wake-from-sleep personal Mac clock skew can never misfire (T44)!
 */
export class StatelessAgentGateway {
  readonly controlDb: DatabaseSync;
  private redisGenState = new Map<string, { cur: number; ceil: number }>();
  private readonly activeAgentRoutes = new Map<string, AgentConnectionHandle>();
  private readonly devices = new Map<string, ConnectedDeviceSession>();
  private readonly deviceConnections = new Set<ConnectedDeviceSession>();
  private readonly registeredPushDevices = new Map<
    string,
    { deviceId: string; accountId: string; platform: "ios" | "android" }[]
  >();
  public readonly sentSystemPushes: SystemPushDelivery[] = [];
  private readonly dispatchedPushDedupe = new Set<string>();
  public dropNextNorthboundForward = false;
  public readonly activeTunnelStreams = new Map<string, Set<number>>();
  private onAgentRevokedCallback?: (agentId: string) => void;

  setOnAgentRevoked(cb: (agentId: string) => void): void {
    this.onAgentRevokedCallback = cb;
  }
  private readonly previewTickets = new Map<
    string,
    { accountId: string; agentId: string; expiresAtMs: number }
  >();
  private readonly redisWsTickets = new Map<
    string,
    { accountId: string; deviceId: string; scopes: readonly string[]; expiresAtMs: number }
  >();
  private wsTicketSeq = 0;
  public readonly publishShedder = new PublishShedder();
  public pushDispatchNowMs: number | null = null;
  private readonly activeApprovalAgentsByAccount = new Map<string, Set<string>>();
  private readonly nowFn?: () => number;
  private clockMs: number;

  constructor(
    controlDb?: DatabaseSync,
    opts?: { now?: () => number; initialNowMs?: number },
  ) {
    this.controlDb = controlDb ?? new DatabaseSync(":memory:");
    this.nowFn = opts?.now;
    this.clockMs = opts?.initialNowMs ?? 0;
    this.initControlSchema();
  }

  /**
   * Authoritative Gateway clock source (v3.5 Probe 07):
   * NEVER falls back to untrusted client `command.nowMs`!
   */
  private resolveGatewayNow(explicitGatewayMs?: number): number {
    if (explicitGatewayMs !== undefined) {
      if (explicitGatewayMs > this.clockMs) {
        this.clockMs = explicitGatewayMs;
      }
      return explicitGatewayMs;
    }
    if (this.nowFn) {
      const n = this.nowFn();
      if (n > this.clockMs) {
        this.clockMs = n;
      }
      return n;
    }
    return this.clockMs;
  }

  peekAuthoritativeNowMs(): number | undefined {
    if (this.nowFn) return this.resolveGatewayNow();
    return this.clockMs > 0 ? this.clockMs : undefined;
  }

  private initControlSchema(): void {
    this.controlDb.exec("BEGIN IMMEDIATE");
    try {
      const verRow = this.controlDb.prepare("PRAGMA user_version").get() as {
        user_version: number;
      };
      const existingVersion = Number(verRow.user_version);
      if (!Number.isInteger(existingVersion) || existingVersion < 0) {
        throw new ProtocolInvariantError(
          "GATEWAY_SCHEMA_CORRUPT",
          `Invalid Gateway control DB user_version=${String(verRow.user_version)}`,
          false,
        );
      }
      if (existingVersion > GATEWAY_CONTROL_SCHEMA_VERSION) {
        throw new ProtocolInvariantError(
          "GATEWAY_SCHEMA_NEWER",
          `Gateway control DB user_version=${existingVersion} is newer than supported ${GATEWAY_CONTROL_SCHEMA_VERSION}`,
          false,
        );
      }
      this.controlDb.exec(GATEWAY_CONTROL_SCHEMA_SQL);
      this.controlDb.exec(`PRAGMA user_version = ${GATEWAY_CONTROL_SCHEMA_VERSION}`);
      this.controlDb.exec("COMMIT");
    } catch (err) {
      this.controlDb.exec("ROLLBACK");
      throw err;
    }
  }

  simulateRedisMemoryLoss(): void {
    this.redisGenState.clear();
  }

  private ensureAgentRegistered(agentId: string, accountId: string): void {
    this.controlDb
      .prepare(
        "INSERT OR IGNORE INTO agent_registry (agent_id, owner_account_id) VALUES (?, ?)",
      )
      .run(agentId, accountId);
  }

  acquireAuthorityLease(input: {
    agentId: string;
    accountId: string;
    holderInstanceId: string;
    nowMs: number;
    ttlMs: number;
  }): AgentAuthorityLease {
    assertRoutingIdentifierBounds("accountId", input.accountId);
    assertRoutingIdentifierBounds("agentId", input.agentId);
    assertRoutingIdentifierBounds("holderInstanceId", input.holderInstanceId);
    this.controlDb.exec("BEGIN IMMEDIATE");
    try {
      this.ensureAgentRegistered(input.agentId, input.accountId);
      const row = this.controlDb
        .prepare("SELECT * FROM agent_registry WHERE agent_id = ?")
        .get(input.agentId) as Record<string, unknown>;
      if (String(row.owner_account_id) !== input.accountId) {
        throw new ProtocolInvariantError(
          "AUTH_FORBIDDEN",
          `Cross-account lease acquisition denied for ${input.agentId}`,
          false,
        );
      }
      if (Number(row.revoked) === 1) {
        throw new ProtocolInvariantError(
          "CREDENTIAL_REVOKED",
          `Cannot acquire authority lease for revoked agent ${input.agentId}`,
          false,
        );
      }
      const nextEpoch = Number(row.authority_epoch) + 1;
      const expiresAtMs = input.nowMs + input.ttlMs;
      this.controlDb
        .prepare(
          `UPDATE agent_registry
           SET authority_epoch = ?, lease_holder_id = ?, lease_expires_at_ms = ?
           WHERE agent_id = ?`,
        )
        .run(nextEpoch, input.holderInstanceId, expiresAtMs, input.agentId);
      this.controlDb.exec("COMMIT");
      return {
        agentId: input.agentId,
        authorityEpoch: nextEpoch,
        holderInstanceId: input.holderInstanceId,
        expiresAtMs,
      };
    } catch (err) {
      this.controlDb.exec("ROLLBACK");
      throw err;
    }
  }

  isAuthorityLeaseValid = (lease: AgentAuthorityLease, nowMs: number): boolean => {
    const row = this.controlDb
      .prepare(
        "SELECT revoked, authority_epoch, lease_holder_id, lease_expires_at_ms FROM agent_registry WHERE agent_id = ?",
      )
      .get(lease.agentId) as Record<string, unknown> | undefined;
    if (!row) return false;
    return (
      Number(row.revoked) === 0 &&
      Number(row.authority_epoch) === lease.authorityEpoch &&
      String(row.lease_holder_id) === lease.holderInstanceId &&
      nowMs < Number(row.lease_expires_at_ms)
    );
  };

  private allocateConnectionGeneration(agentId: string, accountId: string): number {
    assertRoutingIdentifierBounds("accountId", accountId);
    assertRoutingIdentifierBounds("agentId", agentId);
    this.ensureAgentRegistered(agentId, accountId);
    let state = this.redisGenState.get(agentId);
    if (!state || state.cur >= state.ceil) {
      this.controlDb.exec("BEGIN IMMEDIATE");
      const row = this.controlDb
        .prepare("SELECT allocated_gen_ceiling FROM agent_registry WHERE agent_id = ?")
        .get(agentId) as { allocated_gen_ceiling: number };
      const oldCeil = Number(row.allocated_gen_ceiling);
      const newCeil = oldCeil + PROTOCOL_LIMITS.GEN_ALLOCATION_STEP;
      this.controlDb
        .prepare("UPDATE agent_registry SET allocated_gen_ceiling = ? WHERE agent_id = ?")
        .run(newCeil, agentId);
      this.controlDb.exec("COMMIT");
      state = { cur: oldCeil, ceil: newCeil };
    }
    state.cur += 1;
    this.redisGenState.set(agentId, state);
    return state.cur;
  }

  registerMobilePushToken(input: {
    accountId: string;
    deviceId: string;
    platform: "ios" | "android";
  }): void {
    const list = this.registeredPushDevices.get(input.accountId) ?? [];
    if (!list.some((d) => d.deviceId === input.deviceId)) {
      list.push(input);
      this.registeredPushDevices.set(input.accountId, list);
    }
  }

  configureAgentRegistration(input: {
    agentId: string;
    accountId: string;
    hostMode: "local_hosted" | "cloud_managed";
    capabilities: readonly string[];
  }): void {
    assertRoutingIdentifierBounds("accountId", input.accountId);
    assertRoutingIdentifierBounds("agentId", input.agentId);
    this.ensureAgentRegistered(input.agentId, input.accountId);
    this.controlDb
      .prepare(
        "UPDATE agent_registry SET host_mode = ?, endpoint_allowlist_json = ?, revoked = 0 WHERE agent_id = ?",
      )
      .run(input.hostMode, JSON.stringify(input.capabilities), input.agentId);
  }

  private syncActiveApprovalState(accountId: string, agentId: string, hasPending: boolean): void {
    let set = this.activeApprovalAgentsByAccount.get(accountId);
    if (hasPending) {
      if (!set) {
        set = new Set();
        this.activeApprovalAgentsByAccount.set(accountId, set);
      }
      set.add(agentId);
    } else if (set) {
      set.delete(agentId);
      if (set.size === 0) {
        this.activeApprovalAgentsByAccount.delete(accountId);
      }
    }
  }

  connectAgent(host: AgentHostRuntime, gatewayNowMs?: number): AgentConnectionHandle {
    assertRoutingIdentifierBounds("accountId", host.accountId);
    assertRoutingIdentifierBounds("agentId", host.agentId);
    const resolvedNowMs = this.resolveGatewayNow(gatewayNowMs);
    const preReg = this.controlDb
      .prepare("SELECT owner_account_id, revoked FROM agent_registry WHERE agent_id = ?")
      .get(host.agentId) as { owner_account_id: string; revoked: number } | undefined;
    if (preReg && preReg.owner_account_id !== host.accountId) {
      throw new ProtocolInvariantError("AUTH_FORBIDDEN", "Agent owner mismatch", false);
    }
    if (preReg && Number(preReg.revoked) === 1) {
      throw new ProtocolInvariantError("CREDENTIAL_REVOKED", "Agent credential revoked", false);
    }
    host.assertAuthorityLeaseValid(resolvedNowMs);
    this.ensureAgentRegistered(host.agentId, host.accountId);
    const nextGen = this.allocateConnectionGeneration(host.agentId, host.accountId);

    const old = this.activeAgentRoutes.get(host.agentId);
    if (old) {
      old.active = false;
    }

    const meta = host.syncMeta;
    const handle: AgentConnectionHandle = {
      agentId: host.agentId,
      connectionGeneration: nextGen,
      host,
      eventLogId: meta.eventLogId,
      headPts: meta.lastPts,
      active: true,
    };
    this.activeAgentRoutes.set(host.agentId, handle);
    this.syncActiveApprovalState(host.accountId, host.agentId, host.hasPendingApprovals());

    host.setListeners({
      onCommittedBatch: ({ agentId, accountId, eventLogId, prevPts, batch }) => {
        handle.eventLogId = eventLogId;
        handle.headPts = batch.pts;
        this.syncActiveApprovalState(accountId, agentId, host.hasPendingApprovals());
        if (this.dropNextNorthboundForward) {
          this.dropNextNorthboundForward = false;
          return;
        }
        this.fanoutBatchToNorthbound({ agentId, accountId, eventLogId, prevPts, batch });
      },
      onEventLogRotated: ({ eventLogId, headPts }) => {
        handle.eventLogId = eventLogId;
        handle.headPts = headPts;
        this.reconcileSubscribersAgainstHeadPts(handle);
      },
      onPushSignal: (signal) => {
        this.evaluateAndDispatchPush(signal);
      },
    });

    host.flushPendingPublications(resolvedNowMs);
    this.drainDurableMailboxToOnlineAgent(handle, resolvedNowMs);
    this.reconcileSubscribersAgainstHeadPts(handle);
    return handle;
  }

  disconnectAgent(agentId: string): void {
    const cur = this.activeAgentRoutes.get(agentId);
    if (cur) {
      cur.active = false;
      cur.host.setListeners({});
      this.syncActiveApprovalState(cur.host.accountId, agentId, false);
      this.activeAgentRoutes.delete(agentId);
    }
  }

  /**
   * Pure read-only command outcome query by `clientCommandId` (`v4.5` Probes A & F + `v4.6` Probes A & E):
   * - Strict zero-mutation read path: NEVER implicitly registers unknown `agentId` into `agent_registry` and NEVER advances `this.clockMs`.
   * - Explicitly distinguishes `reason: "absent"` (never reached Gateway) from `reason: "retention_expired"` (settled tombstone aged past 30d).
   */
  getMailboxCommandOutcome(input: {
    accountId: string;
    agentId: string;
    clientCommandId: string;
    expectedPayloadSha256?: string;
    gatewayReceivedAtMs?: number;
  }):
    | {
        readonly found: false;
        readonly reason: "absent" | "retention_expired";
        readonly expiredOutcome?: MailboxLedgerStatus;
        readonly submittedEventLogId?: string | null;
      }
    | {
        readonly found: true;
        readonly mailboxSeq: number;
        readonly status: MailboxLedgerStatus;
        readonly submittedEventLogId: string | null;
        readonly dispatchedEventLogId: string | null;
      } {
    const rxNowMs =
      input.gatewayReceivedAtMs ?? (this.nowFn ? this.nowFn() : this.clockMs);
    const reg = this.controlDb
      .prepare("SELECT owner_account_id, revoked FROM agent_registry WHERE agent_id = ?")
      .get(input.agentId) as { owner_account_id: string; revoked: number } | undefined;
    if (reg && reg.owner_account_id !== input.accountId) {
      throw new ProtocolInvariantError("AUTH_FORBIDDEN", "Cross-account access denied", false);
    }
    if (reg && Number(reg.revoked) === 1) {
      throw new ProtocolInvariantError("CREDENTIAL_REVOKED", "Agent has been revoked", false);
    }
    if (!reg) {
      return { found: false, reason: "absent" };
    }
    const row = this.controlDb
      .prepare(
        "SELECT mailbox_seq, payload_sha256, submitted_event_log_id, dispatched_event_log_id, status, tombstone_expires_at_ms FROM mailbox_commands WHERE agent_id = ? AND client_command_id = ?",
      )
      .get(input.agentId, input.clientCommandId) as
      | {
          mailbox_seq: number;
          payload_sha256: string;
          submitted_event_log_id: string | null;
          dispatched_event_log_id: string | null;
          status: MailboxLedgerStatus;
          tombstone_expires_at_ms: number;
        }
      | undefined;
    if (!row) {
      return { found: false, reason: "absent" };
    }
    if (
      input.expectedPayloadSha256 !== undefined &&
      row.payload_sha256 !== "" &&
      row.payload_sha256 !== input.expectedPayloadSha256
    ) {
      throw new ProtocolInvariantError(
        "COMMAND_ID_PAYLOAD_MISMATCH",
        `ClientCommandId ${input.clientCommandId} queried with mismatched semantic payload`,
        false,
      );
    }
    if (isTerminalMailboxStatus(row.status) && rxNowMs > Number(row.tombstone_expires_at_ms)) {
      return {
        found: false,
        reason: "retention_expired",
        expiredOutcome: row.status,
        submittedEventLogId: row.submitted_event_log_id,
      };
    }
    return {
      found: true,
      mailboxSeq: Number(row.mailbox_seq),
      status: row.status,
      submittedEventLogId: row.submitted_event_log_id,
      dispatchedEventLogId: row.dispatched_event_log_id,
    };
  }

  /**
   * Unified command submission consulting `COMMAND_POLICIES` SSOT and Gateway authoritative `gatewayReceivedAtMs`!
   */
  submitMailboxCommand(input: {
    accountId: string;
    agentId: string;
    clientCommandId: string;
    submittedEventLogId: string | null;
    command: MailboxCommand;
    gatewayReceivedAtMs?: number;
    clientElapsedMs?: number;
  }):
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
      } {
    assertRoutingIdentifierBounds("accountId", input.accountId);
    assertRoutingIdentifierBounds("agentId", input.agentId);
    assertRoutingIdentifierBounds("clientCommandId", input.clientCommandId);
    assertRoutingIdentifierBounds("conversationId", input.command.conversationId);
    if (input.command.kind === "turn.submit") {
      assertRoutingIdentifierBounds("runId", input.command.runId, PROTOCOL_LIMITS.MAX_RUN_ID_BYTES);
      assertRoutingIdentifierBounds("userItemId", input.command.userItemId);
      assertRoutingIdentifierBounds("assistantItemId", input.command.assistantItemId);
    } else if (input.command.kind === "turn.interrupt") {
      assertRoutingIdentifierBounds("runId", input.command.runId, PROTOCOL_LIMITS.MAX_RUN_ID_BYTES);
    } else if (input.command.kind === "interaction.resolve") {
      assertRoutingIdentifierBounds("itemId", input.command.itemId);
      assertRoutingIdentifierBounds("interactionId", input.command.interactionId);
    } else if (
      input.command.kind === "conversation.create" &&
      input.command.providerInstanceId !== undefined
    ) {
      assertRoutingIdentifierBounds("providerInstanceId", input.command.providerInstanceId);
    }
    const rxNowMs = this.resolveGatewayNow(input.gatewayReceivedAtMs);
    const rxClockSampleMs = this.nowFn ? this.nowFn() : undefined;
    const payloadSha256 = computeCommandPayloadSha256(input.command);

    const reg = this.controlDb
      .prepare(
        "SELECT owner_account_id, host_mode, revoked FROM agent_registry WHERE agent_id = ?",
      )
      .get(input.agentId) as
      | { owner_account_id: string; host_mode: string; revoked: number }
      | undefined;
    if (reg && reg.owner_account_id !== input.accountId) {
      throw new ProtocolInvariantError("AUTH_FORBIDDEN", "Cross-account access denied", false);
    }
    if (reg && Number(reg.revoked) === 1) {
      throw new ProtocolInvariantError("CREDENTIAL_REVOKED", "Agent has been revoked", false);
    }

    // Check single-table `mailbox_commands` ledger FIRST for settled tombstones (`cancelled | committed | expired | rejected`) & payload hash!
    const existingLedger = this.controlDb
      .prepare(
        "SELECT mailbox_seq, payload_sha256, submitted_event_log_id, status, command_expires_at_ms, tombstone_expires_at_ms FROM mailbox_commands WHERE agent_id = ? AND client_command_id = ?",
      )
      .get(input.agentId, input.clientCommandId) as
      | {
          mailbox_seq: number;
          payload_sha256: string;
          submitted_event_log_id: string | null;
          status: MailboxLedgerStatus;
          command_expires_at_ms: number;
          tombstone_expires_at_ms: number;
        }
      | undefined;

    let shouldRecycleExpiredSettledTombstone = false;
    if (existingLedger) {
      const isSettledTombstone = isTerminalMailboxStatus(existingLedger.status);
      // v4.3 Probe B Fix: Unsettled (`pending | claimed | dispatched_unconfirmed`) rows MUST NEVER be purged by `tombstone_expires_at_ms`!
      // Only already-settled terminal tombstones past their 30d retention window are eligible for recycling, and ONLY after new request admission succeeds!
      if (!isSettledTombstone || rxNowMs <= Number(existingLedger.tombstone_expires_at_ms)) {
        if (
          existingLedger.payload_sha256 !== "" &&
          existingLedger.payload_sha256 !== payloadSha256
        ) {
          throw new ProtocolInvariantError(
            "COMMAND_ID_PAYLOAD_MISMATCH",
            `ClientCommandId ${input.clientCommandId} reused with mutated semantic payload`,
            false,
          );
        }
        if (isSettledTombstone) {
          return {
            delivery: "already_settled_tombstone",
            outcome: existingLedger.status,
          };
        }
        return {
          delivery: "accepted_by_mailbox",
          mailboxSeq: Number(existingLedger.mailbox_seq),
          expiresAtMs: Number(existingLedger.command_expires_at_ms),
          ledgerStatus: existingLedger.status,
        };
      }
      shouldRecycleExpiredSettledTombstone = true;
    }

    const policy = COMMAND_POLICIES[input.command.kind];
    const budget = computeCommandExecutionBudget(policy, rxNowMs, input.clientElapsedMs);
    if (budget.hasFiniteTtl && budget.isExpired) {
      throw new ProtocolInvariantError(
        "MAILBOX_COMMAND_TTL_EXPIRED",
        `Command ${input.command.kind} already exceeded its ${policy.offlineAllowed ? policy.ttlMs : 0}ms end-to-end TTL before reaching Gateway`,
        false,
      );
    }

    const tombstoneExpiresAtMs = rxNowMs + PROTOCOL_LIMITS.COMMAND_RECEIPT_RETENTION_MS;
    const active = this.activeAgentRoutes.get(input.agentId);
    if (active && active.active && !active.isRemoteAsync) {
      // Drain any previously queued/claimed Mailbox entries FIRST to guarantee strict FIFO ordering! (v3.7 P0-5)
      if (this.getPendingMailboxCount(input.agentId) > 0) {
        this.drainDurableMailboxToOnlineAgent(active, rxNowMs);
      }
      if (this.getPendingMailboxCount(input.agentId) === 0) {
        const onlineCommandJson = JSON.stringify(input.command);
        if (
          Buffer.byteLength(onlineCommandJson, "utf8") > PROTOCOL_LIMITS.MAILBOX_MAX_COMMAND_BYTES
        ) {
          throw new ProtocolInvariantError("MAILBOX_COMMAND_TOO_LARGE", "Exceeds 16KiB");
        }
        const preRule = resolveMailboxTransitionRule("preregister_online_claimed", {
          fromStatus: "(new_online)",
          offlineAllowed: policy.offlineAllowed,
          currentCommandJson: onlineCommandJson,
        });
        if (preRule.target === "(deleted)") {
          throw new ProtocolInvariantError("INVALID_MAILBOX_STATE_TRANSITION", "Unexpected delete");
        }

        // Pre-register online command with explicit `(preClaimId, active.connectionGeneration, authorityEpoch)` BEFORE invoking Agent.
        // All subsequent settlements/errors MUST route through the single `settleMailboxByClaim` CAS entrypoint so a late callback
        // from an old connection can NEVER overwrite a newer connection's terminal settlement! (v3.9 MailboxSettlement SSOT)
        let preSeq = 0;
        let preEpoch = 0;
        // v4.7 Probes D & D2: Always stamp `dispatched_event_log_id` from the Host's confirmed live `eventLogId` (never from stale pre-heartbeat cache or client `submittedEventLogId`)!
        active.eventLogId = active.host.syncMeta.eventLogId;
        const dispatchedEventLogId = active.eventLogId;
        const preClaimId = `online_${input.agentId}_${active.connectionGeneration}_${rxNowMs}_${input.clientCommandId}`;
        this.controlDb.exec("BEGIN IMMEDIATE");
        try {
          this.ensureAgentRegistered(input.agentId, input.accountId);
          if (shouldRecycleExpiredSettledTombstone) {
            this.controlDb
              .prepare(
                "DELETE FROM mailbox_commands WHERE agent_id = ? AND client_command_id = ? AND status IN ('committed', 'cancelled', 'expired', 'rejected', 'indeterminate')",
              )
              .run(input.agentId, input.clientCommandId);
            shouldRecycleExpiredSettledTombstone = false;
          }
          const seqRow = this.controlDb
            .prepare(
              "SELECT COALESCE(MAX(mailbox_seq), 0) AS max_seq FROM mailbox_commands WHERE agent_id = ?",
            )
            .get(input.agentId) as { max_seq: number };
          preSeq = Number(seqRow.max_seq) + 1;
          const regEpoch = this.controlDb
            .prepare("SELECT authority_epoch FROM agent_registry WHERE agent_id = ?")
            .get(input.agentId) as { authority_epoch: number };
          preEpoch = Number(regEpoch.authority_epoch);
          this.controlDb
            .prepare(
              `INSERT INTO mailbox_commands
               (agent_id, mailbox_seq, account_id, conversation_id, client_command_id, command_kind, payload_sha256, submitted_event_log_id, dispatched_event_log_id, command_json, status, claim_id, claim_conn_gen, claim_authority_epoch, claim_expires_at_ms, created_at_ms, command_expires_at_ms, tombstone_expires_at_ms)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
            )
            .run(
              input.agentId,
              preSeq,
              input.accountId,
              input.command.conversationId,
              input.clientCommandId,
              input.command.kind,
              payloadSha256,
              input.submittedEventLogId,
              dispatchedEventLogId,
              preRule.nextCommandJson,
              preRule.target,
              preClaimId,
              active.connectionGeneration,
              preEpoch,
              rxNowMs + 30_000,
              rxNowMs,
              budget.commandExpiresAtMs,
              tombstoneExpiresAtMs,
            );
          this.controlDb.exec("COMMIT");
        } catch (err) {
          this.controlDb.exec("ROLLBACK");
          throw err;
        }

        const expectedClaim = {
          claimId: preClaimId,
          connectionGeneration: active.connectionGeneration,
          authorityEpoch: preEpoch,
        };

        // v4.3 Probe C Fix: Deduct any backlog-draining wait time measured on Gateway's clock source against `budget.commandExpiresAtMs` at dispatch!
        const onlineWaitedMs =
          rxClockSampleMs !== undefined && this.nowFn
            ? Math.max(0, this.nowFn() - rxClockSampleMs)
            : 0;
        const dispatchNowMs = rxNowMs + onlineWaitedMs;
        const ttlExpiredAtDispatch =
          budget.hasFiniteTtl && budget.commandExpiresAtMs < dispatchNowMs;
        const remainingBudgetAtDispatch = budget.hasFiniteTtl
          ? ttlExpiredAtDispatch
            ? 0
            : Math.max(0, budget.commandExpiresAtMs - dispatchNowMs)
          : undefined;

        let res: ReturnType<AgentHostRuntime["consumeMailboxCommand"]>;
        try {
          const claimDispatchedAtMonotonicMs = active.host.nowMonotonicMs();
          res = active.host.consumeMailboxCommand({
            clientCommandId: input.clientCommandId,
            submittedEventLogId: input.submittedEventLogId,
            dispatchedEventLogId,
            expectedHostEventLogId: dispatchedEventLogId,
            commandCreatedAtMs: rxNowMs,
            ttlExpiredAtGateway: ttlExpiredAtDispatch,
            claimNowMs: dispatchNowMs,
            remainingBudgetMs: remainingBudgetAtDispatch,
            monotonicElapsedSinceClaimMs: 0,
            claimDispatchedAtMonotonicMs,
            command: input.command,
          });
        } catch (err) {
          if (err instanceof ProtocolInvariantError) {
            if (err.code === "COMMAND_COMMIT_ELIGIBILITY_CLOSED") {
              const curRow = this.controlDb
                .prepare(
                  "SELECT status FROM mailbox_commands WHERE agent_id = ? AND mailbox_seq = ?",
                )
                .get(input.agentId, preSeq) as { status: MailboxLedgerStatus } | undefined;
              if (curRow && isTerminalMailboxStatus(curRow.status)) {
                return { delivery: "already_settled_tombstone", outcome: curRow.status };
              }
              const fence = active.host.reconcileOrCloseCommandEligibility({
                principalId: input.accountId,
                commandId: input.clientCommandId,
                submittedEventLogId: input.submittedEventLogId,
                dispatchedEventLogId,
                commandCreatedAtMs: rxNowMs,
                payloadSha256,
                nowMs: dispatchNowMs,
              });
              const closedOutcome =
                fence.status === "indeterminate_closed"
                  ? ({ outcome: "history_indeterminate" } as const)
                  : fence.status === "committed"
                    ? ({ outcome: "committed" } as const)
                    : ({ outcome: "expired_in_flight" } as const);
              const closedSettle = this.settleMailboxByClaim({
                agentId: input.agentId,
                mailboxSeq: preSeq,
                expectedClaim,
                transition: { kind: "outcome", outcome: closedOutcome },
                nowMs: rxNowMs,
                strictClaimMatch: false,
              });
              return {
                delivery: "already_settled_tombstone",
                outcome: closedSettle.currentStatus,
              };
            }
            this.settleMailboxByClaim({
              agentId: input.agentId,
              mailboxSeq: preSeq,
              expectedClaim,
              transition: { kind: "abort_pre_registered_online_rejection" },
              nowMs: rxNowMs,
              strictClaimMatch: false,
            });
          } else {
            this.settleMailboxByClaim({
              agentId: input.agentId,
              mailboxSeq: preSeq,
              expectedClaim,
              transition: {
                kind: "mark_dispatched_unconfirmed",
                keepCommandJson: policy.offlineAllowed,
              },
              nowMs: rxNowMs,
              strictClaimMatch: false,
            });
          }
          throw err;
        }

        if (res.outcome === "rejected_orphan") {
          const settled = this.settleMailboxByClaim({
            agentId: input.agentId,
            mailboxSeq: preSeq,
            expectedClaim,
            transition: policy.offlineAllowed
              ? { kind: "outcome", outcome: res }
              : { kind: "abort_pre_registered_online_rejection" },
            nowMs: rxNowMs,
            strictClaimMatch: false,
          });
          if (policy.offlineAllowed && settled.applied) {
            this.broadcastMailboxUpdated(input.accountId, input.agentId);
          }
          if (!settled.applied && isTerminalMailboxStatus(settled.currentStatus)) {
            return { delivery: "already_settled_tombstone", outcome: settled.currentStatus };
          }
          throw new ProtocolInvariantError(res.rejectCode, res.rejectMessage, false);
        }

        const settled = this.settleMailboxByClaim({
          agentId: input.agentId,
          mailboxSeq: preSeq,
          expectedClaim,
          transition: { kind: "outcome", outcome: res },
          nowMs: rxNowMs,
          strictClaimMatch: false,
        });
        if (settled.currentStatus !== "committed") {
          return { delivery: "already_settled_tombstone", outcome: settled.currentStatus };
        }

        return {
          delivery: "committed",
          status: res.outcome === "committed" ? res.status : undefined,
          ...(res.outcome === "committed" && res.resolvedItem !== undefined
            ? { resolvedItem: res.resolvedItem }
            : {}),
          ...(res.outcome === "recorded_in_timeline"
            ? { rejectedInTimelineCode: res.rejectCode }
            : {}),
        };
      }
    }

    // Consult single SSOT `COMMAND_POLICIES[command.kind]` for offline admission & TTL!
    if (!policy.offlineAllowed) {
      throw new ProtocolInvariantError(
        "OFFLINE_COMMAND_KIND_FORBIDDEN",
        `${input.command.kind} is disallowed offline by COMMAND_POLICIES`,
        false,
      );
    }

    if (
      (reg?.host_mode ?? "local_hosted") === "local_hosted" &&
      input.command.kind === "turn.submit" &&
      input.command.hasPendingLocalAttachment === true
    ) {
      throw new ProtocolInvariantError(
        "OFFLINE_LOCAL_ATTACHMENT_UNSUPPORTED",
        "Local-Hosted Agent is offline; local attachments cannot enter text mailbox without cloud staging",
        false,
      );
    }

    const commandJson = JSON.stringify(input.command);
    if (Buffer.byteLength(commandJson, "utf8") > PROTOCOL_LIMITS.MAILBOX_MAX_COMMAND_BYTES) {
      throw new ProtocolInvariantError("MAILBOX_COMMAND_TOO_LARGE", "Exceeds 16KiB");
    }

    const offRule = resolveMailboxTransitionRule("enqueue_offline_pending", {
      fromStatus: "(new_offline)",
      offlineAllowed: policy.offlineAllowed,
      currentCommandJson: commandJson,
    });
    if (offRule.target === "(deleted)") {
      throw new ProtocolInvariantError("INVALID_MAILBOX_STATE_TRANSITION", "Unexpected delete");
    }
    const commandExpiresAtMs = budget.commandExpiresAtMs;

    this.controlDb.exec("BEGIN IMMEDIATE");
    let mailboxSeq = 0;
    try {
      this.ensureAgentRegistered(input.agentId, input.accountId);
      if (shouldRecycleExpiredSettledTombstone) {
        this.controlDb
          .prepare(
            "DELETE FROM mailbox_commands WHERE agent_id = ? AND client_command_id = ? AND status IN ('committed', 'cancelled', 'expired', 'rejected', 'indeterminate')",
          )
          .run(input.agentId, input.clientCommandId);
        shouldRecycleExpiredSettledTombstone = false;
      }
      const seqRow = this.controlDb
        .prepare(
          "SELECT COALESCE(MAX(mailbox_seq), 0) AS max_seq FROM mailbox_commands WHERE agent_id = ?",
        )
        .get(input.agentId) as { max_seq: number };
      mailboxSeq = Number(seqRow.max_seq) + 1;
      this.controlDb
        .prepare(
          `INSERT INTO mailbox_commands
           (agent_id, mailbox_seq, account_id, conversation_id, client_command_id, command_kind, payload_sha256, submitted_event_log_id, command_json, status, created_at_ms, command_expires_at_ms, tombstone_expires_at_ms)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          input.agentId,
          mailboxSeq,
          input.accountId,
          input.command.conversationId,
          input.clientCommandId,
          input.command.kind,
          payloadSha256,
          input.submittedEventLogId,
          offRule.nextCommandJson,
          offRule.target,
          rxNowMs,
          commandExpiresAtMs,
          tombstoneExpiresAtMs,
        );
      this.controlDb.exec("COMMIT");
    } catch (err) {
      this.controlDb.exec("ROLLBACK");
      throw err;
    }
    this.broadcastMailboxUpdated(input.accountId, input.agentId);
    return { delivery: "accepted_by_mailbox", mailboxSeq, expiresAtMs: commandExpiresAtMs };
  }

  submitTurnCommand(input: {
    accountId: string;
    agentId: string;
    clientCommandId: string;
    submittedEventLogId: string | null;
    command: MailboxTurnSubmitCommand;
    gatewayReceivedAtMs?: number;
  }) {
    const res = this.submitMailboxCommand(input);
    return res.delivery === "committed"
      ? { delivery: "committed" as const, status: res.status ?? ("queued" as RunStatus) }
      : res;
  }

  listMailboxEntries(
    accountId: string,
    agentId: string,
    gatewayNowMs?: number,
  ): {
    mailboxSeq: number;
    conversationId: string;
    clientCommandId: string;
    status: "pending" | "claimed" | "rejected";
    rejectCode: string | null;
    rejectMessage: string | null;
    command: MailboxCommand;
  }[] {
    const evalNowMs = this.resolveGatewayNow(gatewayNowMs);
    const rows = this.controlDb
      .prepare(
        `SELECT * FROM mailbox_commands
         WHERE account_id = ? AND agent_id = ?
           AND command_json IS NOT NULL
           AND (status IN ('pending', 'claimed') OR (status = 'rejected' AND command_expires_at_ms >= ?))
         ORDER BY mailbox_seq ASC`,
      )
      .all(accountId, agentId, evalNowMs) as Record<string, unknown>[];
    return rows.map((r) => ({
      mailboxSeq: Number(r.mailbox_seq),
      conversationId: String(r.conversation_id),
      clientCommandId: String(r.client_command_id),
      status: r.status as "pending" | "claimed" | "rejected",
      rejectCode: r.reject_code === null ? null : String(r.reject_code),
      rejectMessage: r.reject_message === null ? null : String(r.reject_message),
      command: JSON.parse(String(r.command_json)) as MailboxCommand,
    }));
  }

  /**
   * v3.9 SSOT #6 (`MailboxSettlement`):
   * Single monotonic settlement entrypoint for ALL `mailbox_commands` lifecycle transitions (online, offline, late failure,
   * receipt reconciliation, user cancel, and credential revocation).
   *
   * Hard invariants:
   * 1. Terminal states (`committed | cancelled | expired | rejected`) are strictly irreversible — zero transitions out.
   * 2. Claim-bound settlements verify `(claim_id, claim_conn_gen, claim_authority_epoch)`; stale connections read existing truth without overwriting.
   * 3. Credential revocation ONLY marks never-delivered `pending` rows as `cancelled`; `claimed` / `dispatched_unconfirmed` rows scrub
   *    `command_json = NULL` and stay `dispatched_unconfirmed` so already-committed Agent commands are never misrepresented as `cancelled`.
   */
  settleMailboxByClaim(input: {
    agentId: string;
    mailboxSeq: number;
    expectedClaim: {
      claimId: string;
      connectionGeneration: number;
      authorityEpoch?: number;
    };
    transition:
      | {
          kind: "outcome";
          outcome:
            | { outcome: "committed"; status?: RunStatus }
            | { outcome: "recorded_in_timeline"; rejectCode: string }
            | { outcome: "expired_in_flight" }
            | { outcome: "history_indeterminate" }
            | { outcome: "rejected_orphan"; rejectCode: string; rejectMessage: string };
        }
      | { kind: "mark_dispatched_unconfirmed"; keepCommandJson: boolean }
      | { kind: "abort_pre_registered_online_rejection" };
    nowMs: number;
    strictClaimMatch: boolean;
    rulesOverrideForTest?: readonly MailboxSettlementTransitionRule[];
  }): { applied: boolean; currentStatus: MailboxLedgerStatus } {
    this.controlDb.exec("BEGIN IMMEDIATE");
    try {
      const cur = this.controlDb
        .prepare(
          "SELECT status, command_kind, command_json, claim_id, claim_conn_gen, claim_authority_epoch FROM mailbox_commands WHERE agent_id = ? AND mailbox_seq = ?",
        )
        .get(input.agentId, input.mailboxSeq) as
        | {
            status: MailboxLedgerStatus;
            command_kind: CommandKind;
            command_json: string | null;
            claim_id: string | null;
            claim_conn_gen: number | null;
            claim_authority_epoch: number | null;
          }
        | undefined;

      if (!cur) {
        if (input.strictClaimMatch) {
          throw new ProtocolInvariantError(
            "STALE_MAILBOX_CLAIM",
            `Missing mailbox row for mailboxSeq=${input.mailboxSeq}`,
            false,
          );
        }
        this.controlDb.exec("COMMIT");
        return { applied: false, currentStatus: "expired" };
      }

      const claimMatches =
        !isTerminalMailboxStatus(cur.status) &&
        (cur.status === "claimed" || cur.status === "dispatched_unconfirmed") &&
        cur.claim_id === input.expectedClaim.claimId &&
        Number(cur.claim_conn_gen ?? -1) === input.expectedClaim.connectionGeneration &&
        (input.expectedClaim.authorityEpoch === undefined ||
          Number(cur.claim_authority_epoch ?? -1) === input.expectedClaim.authorityEpoch);

      if (!claimMatches) {
        if (input.strictClaimMatch) {
          throw new ProtocolInvariantError(
            "STALE_MAILBOX_CLAIM",
            `Stale or superseded claimId ${input.expectedClaim.claimId} for mailboxSeq=${input.mailboxSeq}`,
            false,
          );
        }
        this.controlDb.exec("COMMIT");
        return { applied: false, currentStatus: cur.status };
      }

      const offlineAllowed = COMMAND_POLICIES[cur.command_kind].offlineAllowed;
      let ruleId: MailboxTransitionRuleId;
      if (input.transition.kind === "abort_pre_registered_online_rejection") {
        ruleId = "abort_online_synchronous_rejection";
      } else if (input.transition.kind === "mark_dispatched_unconfirmed") {
        ruleId = "demote_transport_unconfirmed";
      } else {
        switch (input.transition.outcome.outcome) {
          case "committed":
          case "recorded_in_timeline":
            ruleId = "settle_committed";
            break;
          case "expired_in_flight":
            ruleId = "settle_expired_proven_unexecuted";
            break;
          case "history_indeterminate":
            ruleId = "settle_indeterminate_history_gap";
            break;
          case "rejected_orphan":
            ruleId = "settle_rejected_orphan_durable";
            break;
        }
      }

      const resolved = resolveMailboxTransitionRule(
        ruleId,
        {
          fromStatus: cur.status,
          offlineAllowed:
            input.transition.kind === "mark_dispatched_unconfirmed"
              ? input.transition.keepCommandJson
              : offlineAllowed,
          currentCommandJson: cur.command_json,
        },
        input.rulesOverrideForTest,
      );

      if (resolved.target === "(deleted)") {
        this.controlDb
          .prepare(
            `DELETE FROM mailbox_commands
             WHERE agent_id = ? AND mailbox_seq = ?
               AND status IN ('claimed', 'dispatched_unconfirmed')
               AND claim_id = ? AND claim_conn_gen = ?`,
          )
          .run(
            input.agentId,
            input.mailboxSeq,
            input.expectedClaim.claimId,
            input.expectedClaim.connectionGeneration,
          );
        this.controlDb.exec("COMMIT");
        return { applied: true, currentStatus: "rejected" };
      }

      if (
        input.transition.kind === "outcome" &&
        input.transition.outcome.outcome === "rejected_orphan"
      ) {
        const out = input.transition.outcome;
        const nextTombstoneExpiresAtMs =
          input.nowMs + PROTOCOL_LIMITS.COMMAND_RECEIPT_RETENTION_MS;
        this.controlDb
          .prepare(
            `UPDATE mailbox_commands
             SET status = ?, command_json = ?, reject_code = ?, reject_message = ?, command_expires_at_ms = ?,
                 tombstone_expires_at_ms = MAX(tombstone_expires_at_ms, ?), claim_id = NULL, claim_expires_at_ms = NULL
             WHERE agent_id = ? AND mailbox_seq = ?
               AND status IN ('claimed', 'dispatched_unconfirmed')
               AND claim_id = ? AND claim_conn_gen = ?`,
          )
          .run(
            resolved.target,
            resolved.nextCommandJson,
            out.rejectCode,
            out.rejectMessage,
            input.nowMs + PROTOCOL_LIMITS.MAILBOX_REJECTED_TTL_MS,
            nextTombstoneExpiresAtMs,
            input.agentId,
            input.mailboxSeq,
            input.expectedClaim.claimId,
            input.expectedClaim.connectionGeneration,
          );
        this.controlDb.exec("COMMIT");
        return { applied: true, currentStatus: resolved.target };
      }

      const nextTombstoneExpiresAtMs =
        input.nowMs + PROTOCOL_LIMITS.COMMAND_RECEIPT_RETENTION_MS;
      this.controlDb
        .prepare(
          `UPDATE mailbox_commands
           SET status = ?, command_json = ?, tombstone_expires_at_ms = MAX(tombstone_expires_at_ms, ?), claim_id = NULL, claim_expires_at_ms = NULL
           WHERE agent_id = ? AND mailbox_seq = ?
             AND status IN ('claimed', 'dispatched_unconfirmed')
             AND claim_id = ? AND claim_conn_gen = ?`,
        )
        .run(
          resolved.target,
          resolved.nextCommandJson,
          nextTombstoneExpiresAtMs,
          input.agentId,
          input.mailboxSeq,
          input.expectedClaim.claimId,
          input.expectedClaim.connectionGeneration,
        );
      this.controlDb.exec("COMMIT");
      return { applied: true, currentStatus: resolved.target };
    } catch (err) {
      this.controlDb.exec("ROLLBACK");
      throw err;
    }
  }

  convergeIndeterminateMailboxWithCommitProof(
    handle: AgentConnectionHandle,
    clientCommandId: string,
  ): { converged: boolean; status: MailboxLedgerStatus | null } {
    const cur = this.activeAgentRoutes.get(handle.agentId);
    if (!cur || !handle.active || cur.connectionGeneration !== handle.connectionGeneration) {
      throw new ProtocolInvariantError("STALE_CONNECTION_GENERATION", "Stale connection", true);
    }
    handle.eventLogId = handle.host.syncMeta.eventLogId;
    const row = this.controlDb
      .prepare(
        "SELECT mailbox_seq, account_id, command_kind, command_json, payload_sha256, status FROM mailbox_commands WHERE agent_id = ? AND client_command_id = ?",
      )
      .get(handle.agentId, clientCommandId) as
      | {
          mailbox_seq: number;
          account_id: string;
          command_kind: CommandKind;
          command_json: string | null;
          payload_sha256: string;
          status: MailboxLedgerStatus;
        }
      | undefined;
    if (!row) return { converged: false, status: null };
    if (row.status !== "indeterminate") return { converged: false, status: row.status };
    const verifiedCommitted = handle.host.hasCommandReceipt(
      row.account_id,
      clientCommandId,
      row.payload_sha256 || undefined,
    );
    if (!verifiedCommitted) {
      return { converged: false, status: "indeterminate" };
    }
    const resolved = resolveMailboxTransitionRule("converge_indeterminate_with_commit_proof", {
      fromStatus: row.status,
      offlineAllowed: COMMAND_POLICIES[row.command_kind].offlineAllowed,
      currentCommandJson: row.command_json,
    });
    if (resolved.target === "(deleted)") {
      throw new ProtocolInvariantError("INVALID_MAILBOX_STATE_TRANSITION", "Unexpected delete");
    }
    this.controlDb
      .prepare(
        "UPDATE mailbox_commands SET status = ?, command_json = ? WHERE agent_id = ? AND mailbox_seq = ? AND status = 'indeterminate'",
      )
      .run(resolved.target, resolved.nextCommandJson, handle.agentId, row.mailbox_seq);
    this.broadcastMailboxUpdated(row.account_id, handle.agentId);
    return { converged: true, status: resolved.target };
  }

  cancelMailboxCommand(accountId: string, agentId: string, clientCommandId: string): boolean {
    this.controlDb.exec("BEGIN IMMEDIATE");
    try {
      const row = this.controlDb
        .prepare(
          "SELECT status, command_kind, command_json FROM mailbox_commands WHERE account_id = ? AND agent_id = ? AND client_command_id = ?",
        )
        .get(accountId, agentId, clientCommandId) as
        | { status: MailboxLedgerStatus; command_kind: CommandKind; command_json: string | null }
        | undefined;
      if (!row || isTerminalMailboxStatus(row.status)) {
        this.controlDb.exec("COMMIT");
        return false;
      }
      if (row.status === "claimed" || row.status === "dispatched_unconfirmed") {
        this.controlDb.exec("ROLLBACK");
        throw new ProtocolInvariantError(
          "MAILBOX_ALREADY_CLAIMED",
          "Command has already been claimed by Agent; issue turn.interrupt instead",
          false,
        );
      }
      if (row.status !== "pending") {
        this.controlDb.exec("COMMIT");
        return false;
      }
      const resolved = resolveMailboxTransitionRule("cancel_pending_by_user_or_revoke", {
        fromStatus: row.status,
        offlineAllowed: COMMAND_POLICIES[row.command_kind].offlineAllowed,
        currentCommandJson: row.command_json,
      });
      if (resolved.target === "(deleted)") {
        throw new ProtocolInvariantError("INVALID_MAILBOX_STATE_TRANSITION", "Unexpected delete");
      }
      const upd = this.controlDb
        .prepare(
          `UPDATE mailbox_commands
           SET status = ?, command_json = ?
           WHERE account_id = ? AND agent_id = ? AND client_command_id = ? AND status = 'pending'`,
        )
        .run(resolved.target, resolved.nextCommandJson, accountId, agentId, clientCommandId);
      this.controlDb.exec("COMMIT");
      if (Number(upd.changes) !== 1) return false;
    } catch (err) {
      if (this.controlDb.isTransaction) {
        this.controlDb.exec("ROLLBACK");
      }
      throw err;
    }
    this.broadcastMailboxUpdated(accountId, agentId);
    return true;
  }

  claimMailboxBatch(
    handle: AgentConnectionHandle,
    gatewayClaimNowMs: number,
    leaseMs = 30_000,
  ): {
    claim: MailboxClaim;
    entries: {
      mailboxSeq: number;
      clientCommandId: string;
      submittedEventLogId: string | null;
      dispatchedEventLogId: string | null;
      createdAtMs: number;
      commandExpiresAtMs: number;
      ttlExpiredAtGateway: boolean;
      remainingBudgetMs: number;
      command: MailboxCommand;
    }[];
    reconcileReceiptOnlyEntries: {
      mailboxSeq: number;
      accountId: string;
      clientCommandId: string;
      submittedEventLogId: string | null;
      dispatchedEventLogId: string | null;
      createdAtMs: number;
      payloadSha256: string;
    }[];
  } {
    const cur = this.activeAgentRoutes.get(handle.agentId);
    if (!cur || !handle.active || cur.connectionGeneration !== handle.connectionGeneration) {
      throw new ProtocolInvariantError("STALE_CONNECTION_GENERATION", "Stale connection", true);
    }
    handle.eventLogId = handle.host.syncMeta.eventLogId;
    const reg = this.controlDb
      .prepare("SELECT authority_epoch FROM agent_registry WHERE agent_id = ?")
      .get(handle.agentId) as { authority_epoch: number };
    const claim: MailboxClaim = {
      claimId: `claim_${handle.agentId}_${handle.connectionGeneration}_${gatewayClaimNowMs}`,
      connectionGeneration: handle.connectionGeneration,
      authorityEpoch: Number(reg.authority_epoch),
      leaseExpiresAtMs: gatewayClaimNowMs + leaseMs,
    };

    // v4.0 Two-Phase Evidence-Based Claim-and-Settle (`Probe B` & `T52`):
    // 1. Gateway NEVER queries `handle.host` inside its DB transaction!
    // 2. Actively in-flight deliveries on the current live `(connectionGeneration, authorityEpoch)` with unexpired `claim_expires_at_ms`
    //    are NEVER reclaimed or expired mid-flight (`Probe B`)!
    // 3. Only orphaned `dispatched_unconfirmed` rows or superseded/expired `claimed` rows (including redacted `command_json IS NULL`
    //    approvals whose prior attempt is provably no longer in flight) are leased under `claim`, then reconciled/consumed outside DB TX
    //    and settled exclusively via `settleMailboxByClaim`!
    this.controlDb.exec("BEGIN IMMEDIATE");
    const replayRows: Record<string, unknown>[] = [];
    const reconcileOnlyRows: Record<string, unknown>[] = [];
    try {
      const openRows = this.controlDb
        .prepare(
          `SELECT * FROM mailbox_commands
           WHERE agent_id = ?
             AND status IN ('pending', 'claimed', 'dispatched_unconfirmed')
           ORDER BY mailbox_seq ASC`,
        )
        .all(handle.agentId) as Record<string, unknown>[];

      for (const r of openRows) {
        const st = String(r.status);
        const isReclaimableClaim =
          st === "dispatched_unconfirmed" ||
          (st === "claimed" &&
            (Number(r.claim_expires_at_ms ?? 0) < gatewayClaimNowMs ||
              Number(r.claim_authority_epoch ?? 0) < claim.authorityEpoch ||
              (Number(r.claim_authority_epoch ?? 0) === claim.authorityEpoch &&
                Number(r.claim_conn_gen ?? 0) < handle.connectionGeneration)));
        if (st === "pending" || isReclaimableClaim) {
          if (r.command_json === null) {
            reconcileOnlyRows.push(r);
          } else {
            replayRows.push(r);
          }
        } else {
          // Stop at the first actively-held in-flight claim so concurrent heartbeats or newer `pending` rows NEVER jump ahead!
          break;
        }
      }

      for (const r of [...reconcileOnlyRows, ...replayRows]) {
        const claimRule = resolveMailboxTransitionRule("claim_open_batch", {
          fromStatus: String(r.status) as MailboxLedgerStatus,
          offlineAllowed: COMMAND_POLICIES[String(r.command_kind) as CommandKind].offlineAllowed,
          currentCommandJson: r.command_json === null ? null : String(r.command_json),
        });
        if (claimRule.target === "(deleted)") {
          throw new ProtocolInvariantError("INVALID_MAILBOX_STATE_TRANSITION", "Unexpected delete");
        }
        // v4.9 Probe C Fix: Batch lease claim ONLY assigns the `(claimId, connGen, authorityEpoch, leaseExpiresAtMs)` lease
        // and preserves any prior `dispatched_event_log_id`. First-dispatch epoch is stamped per-entry immediately pre-send
        // (`beginClaimedMailboxEntryDispatch`) so tail entries never touched before a head transport failure are not tainted!
        this.controlDb
          .prepare(
            `UPDATE mailbox_commands
             SET status = ?, command_json = ?,
                 claim_id = ?, claim_conn_gen = ?, claim_authority_epoch = ?, claim_expires_at_ms = ?
             WHERE agent_id = ? AND mailbox_seq = ?
               AND status IN ('pending', 'claimed', 'dispatched_unconfirmed')`,
          )
          .run(
            claimRule.target,
            claimRule.nextCommandJson,
            claim.claimId,
            claim.connectionGeneration,
            claim.authorityEpoch,
            claim.leaseExpiresAtMs,
            handle.agentId,
            Number(r.mailbox_seq),
          );
      }
      this.controlDb.exec("COMMIT");
    } catch (err) {
      this.controlDb.exec("ROLLBACK");
      throw err;
    }

    if (replayRows.length > 0 || reconcileOnlyRows.length > 0) {
      this.broadcastMailboxUpdated(handle.host.accountId, handle.agentId);
    }

    return {
      claim,
      entries: replayRows.map((r) => {
        const expiresAt = Number(r.command_expires_at_ms);
        const ttlExpiredAtGateway = expiresAt < gatewayClaimNowMs;
        return {
          mailboxSeq: Number(r.mailbox_seq),
          clientCommandId: String(r.client_command_id),
          submittedEventLogId:
            r.submitted_event_log_id === null ? null : String(r.submitted_event_log_id),
          dispatchedEventLogId:
            r.dispatched_event_log_id === null ? null : String(r.dispatched_event_log_id),
          createdAtMs: Number(r.created_at_ms ?? 0),
          commandExpiresAtMs: expiresAt,
          ttlExpiredAtGateway,
          remainingBudgetMs: ttlExpiredAtGateway ? 0 : Math.max(0, expiresAt - gatewayClaimNowMs),
          command: JSON.parse(String(r.command_json)) as MailboxCommand,
        };
      }),
      reconcileReceiptOnlyEntries: reconcileOnlyRows.map((r) => ({
        mailboxSeq: Number(r.mailbox_seq),
        accountId: String(r.account_id),
        clientCommandId: String(r.client_command_id),
        submittedEventLogId:
          r.submitted_event_log_id === null ? null : String(r.submitted_event_log_id),
        dispatchedEventLogId:
          r.dispatched_event_log_id === null ? null : String(r.dispatched_event_log_id),
        createdAtMs: Number(r.created_at_ms ?? 0),
        payloadSha256: String(r.payload_sha256 ?? ""),
      })),
    };
  }

  /**
   * v4.9 Probe C Per-Entry Pre-Send Dispatch Evidence CAS:
   * Persists `dispatched_event_log_id = COALESCE(dispatched_event_log_id, liveHostEventLogId)` immediately before
   * handing a specific claimed entry to the transport layer, conditioned on the active `(claimId, connGen, authorityEpoch)` lease.
   */
  beginClaimedMailboxEntryDispatch(
    handle: AgentConnectionHandle,
    input: {
      claimId: string;
      authorityEpoch: number;
      mailboxSeq: number;
    },
  ): { dispatchedEventLogId: string; liveHostEventLogId: string } {
    const cur = this.activeAgentRoutes.get(handle.agentId);
    if (!cur || !handle.active || cur.connectionGeneration !== handle.connectionGeneration) {
      throw new ProtocolInvariantError("STALE_CONNECTION_GENERATION", "Stale connection", true);
    }
    handle.eventLogId = handle.host.syncMeta.eventLogId;
    const liveHostEventLogId = handle.eventLogId;
    this.controlDb.exec("BEGIN IMMEDIATE");
    try {
      const upd = this.controlDb
        .prepare(
          `UPDATE mailbox_commands
           SET dispatched_event_log_id = COALESCE(dispatched_event_log_id, ?)
           WHERE agent_id = ?
             AND mailbox_seq = ?
             AND status = 'claimed'
             AND claim_id = ?
             AND claim_conn_gen = ?
             AND claim_authority_epoch = ?`,
        )
        .run(
          liveHostEventLogId,
          handle.agentId,
          input.mailboxSeq,
          input.claimId,
          handle.connectionGeneration,
          input.authorityEpoch,
        );
      if (Number(upd.changes) !== 1) {
        throw new ProtocolInvariantError(
          "STALE_MAILBOX_CLAIM",
          `Claim ${input.claimId} lost before pre-send dispatch stamp on mailboxSeq=${input.mailboxSeq}`,
          true,
        );
      }
      const row = this.controlDb
        .prepare(
          "SELECT dispatched_event_log_id FROM mailbox_commands WHERE agent_id = ? AND mailbox_seq = ?",
        )
        .get(handle.agentId, input.mailboxSeq) as { dispatched_event_log_id: string };
      this.controlDb.exec("COMMIT");
      return {
        dispatchedEventLogId: row.dispatched_event_log_id,
        liveHostEventLogId,
      };
    } catch (err) {
      this.controlDb.exec("ROLLBACK");
      throw err;
    }
  }

  getRunPromptDetailViaGateway(input: {
    accountId: string;
    agentId: string;
    conversationId: string;
    runId: string;
  }): RunPromptDetailView {
    assertRoutingIdentifierBounds("accountId", input.accountId);
    assertRoutingIdentifierBounds("agentId", input.agentId);
    assertRoutingIdentifierBounds("conversationId", input.conversationId);
    assertRoutingIdentifierBounds("runId", input.runId, PROTOCOL_LIMITS.MAX_RUN_ID_BYTES);
    return this.routeToActiveAgent(input.accountId, input.agentId, (host) =>
      host.getRunPromptDetail({
        principalId: input.accountId,
        conversationId: input.conversationId,
        runId: input.runId,
      }),
    );
  }

  getConversationRecoveryScopeViaGateway(input: {
    accountId: string;
    agentId: string;
    conversationId: string;
  }): ExpectedRecoveryScope {
    assertRoutingIdentifierBounds("accountId", input.accountId);
    assertRoutingIdentifierBounds("agentId", input.agentId);
    assertRoutingIdentifierBounds("conversationId", input.conversationId);
    return this.routeToActiveAgent(input.accountId, input.agentId, (host) =>
      host.getConversationRecoveryScope(input.conversationId),
    );
  }

  resumeConversationQueueViaGateway(input: {
    accountId: string;
    agentId: string;
    commandId: string;
    conversationId: string;
    expectedRecovery?: ExpectedRecoveryScope;
    targetAttemptId?: string;
    expectedHandoffGeneration?: number;
    nowMs: number;
  }): ConversationSummaryView {
    assertRoutingIdentifierBounds("accountId", input.accountId);
    assertRoutingIdentifierBounds("agentId", input.agentId);
    assertRoutingIdentifierBounds("commandId", input.commandId);
    assertRoutingIdentifierBounds("conversationId", input.conversationId);
    const validatedScope =
      input.targetAttemptId === undefined
        ? validateCompleteExpectedRecoveryScope(input.expectedRecovery)
        : input.expectedRecovery;
    return this.routeToActiveAgent(input.accountId, input.agentId, (host) =>
      host.resumeConversationQueue({
        principalId: input.accountId,
        commandId: input.commandId,
        conversationId: input.conversationId,
        expectedRecovery: validatedScope,
        requireExpectedRecovery: input.targetAttemptId === undefined,
        targetAttemptId: input.targetAttemptId,
        expectedHandoffGeneration: input.expectedHandoffGeneration,
        nowMs: input.nowMs,
      }),
    );
  }

  settleClaimedMailboxEntry(
    handle: AgentConnectionHandle,
    input: {
      claimId: string;
      mailboxSeq: number;
      clientCommandId: string;
      outcome:
        | { outcome: "committed" }
        | { outcome: "recorded_in_timeline"; rejectCode: string }
        | { outcome: "expired_in_flight" }
        | { outcome: "history_indeterminate" }
        | { outcome: "rejected_orphan"; rejectCode: string; rejectMessage: string };
      nowMs: number;
    },
  ): void {
    this.settleMailboxByClaim({
      agentId: handle.agentId,
      mailboxSeq: input.mailboxSeq,
      expectedClaim: {
        claimId: input.claimId,
        connectionGeneration: handle.connectionGeneration,
      },
      transition: { kind: "outcome", outcome: input.outcome },
      nowMs: input.nowMs,
      strictClaimMatch: true,
    });
    this.broadcastMailboxUpdated(handle.host.accountId, handle.agentId);
  }

  broadcastMailboxUpdated(accountId: string, agentId: string): void {
    for (const dev of this.deviceConnections) {
      if (dev.accountId === accountId) {
        dev.onFrame({ type: "MAILBOX_UPDATED", agentId });
      }
    }
  }

  getPendingMailboxCount(agentId: string): number {
    const row = this.controlDb
      .prepare(
        `SELECT COUNT(*) AS cnt
         FROM mailbox_commands m
         WHERE m.agent_id = ?
           AND m.status IN ('pending', 'claimed', 'dispatched_unconfirmed')
           AND COALESCE((SELECT ar.revoked FROM agent_registry ar WHERE ar.agent_id = m.agent_id), 0) = 0`,
      )
      .get(agentId) as { cnt: number };
    return Number(row.cnt);
  }

  private drainDurableMailboxToOnlineAgent(
    handle: AgentConnectionHandle,
    gatewayNowMs: number,
  ): void {
    const drainStartSampleMs = this.nowFn ? this.nowFn() : undefined;
    const currentDrainGatewayNowMs = (): number =>
      drainStartSampleMs !== undefined && this.nowFn
        ? gatewayNowMs + Math.max(0, this.nowFn() - drainStartSampleMs)
        : gatewayNowMs;

    const { claim, entries, reconcileReceiptOnlyEntries } = this.claimMailboxBatch(
      handle,
      gatewayNowMs,
    );
    for (const rec of reconcileReceiptOnlyEntries) {
      const reconcileNowMs = currentDrainGatewayNowMs();
      let fence: { status: CommandReceiptStatus };
      try {
        fence = handle.host.reconcileOrCloseCommandEligibility({
          principalId: rec.accountId,
          commandId: rec.clientCommandId,
          submittedEventLogId: rec.submittedEventLogId,
          dispatchedEventLogId: rec.dispatchedEventLogId,
          commandCreatedAtMs: rec.createdAtMs,
          payloadSha256: rec.payloadSha256,
          nowMs: reconcileNowMs,
        });
      } catch (err) {
        this.settleMailboxByClaim({
          agentId: handle.agentId,
          mailboxSeq: rec.mailboxSeq,
          expectedClaim: {
            claimId: claim.claimId,
            connectionGeneration: handle.connectionGeneration,
          },
          transition: { kind: "mark_dispatched_unconfirmed", keepCommandJson: false },
          nowMs: reconcileNowMs,
          strictClaimMatch: false,
        });
        throw err;
      }
      this.settleClaimedMailboxEntry(handle, {
        claimId: claim.claimId,
        mailboxSeq: rec.mailboxSeq,
        clientCommandId: rec.clientCommandId,
        outcome:
          fence.status === "committed"
            ? { outcome: "committed" }
            : fence.status === "indeterminate_closed"
              ? { outcome: "history_indeterminate" }
              : { outcome: "expired_in_flight" },
        nowMs: reconcileNowMs,
      });
    }
    for (const entry of entries) {
      // v4.9 Probe C Fix: Persist first-dispatch epoch per-entry under active claim CAS right before transport invocation!
      const preSend = this.beginClaimedMailboxEntryDispatch(handle, {
        claimId: claim.claimId,
        authorityEpoch: claim.authorityEpoch,
        mailboxSeq: entry.mailboxSeq,
      });
      // v4.3 Probe C Fix: Re-evaluate remaining budget at actual per-entry dispatch time so preceding batch commands' elapsed time is deducted!
      const dispatchNowMs = currentDrainGatewayNowMs();
      const ttlExpiredAtDispatch =
        entry.ttlExpiredAtGateway || entry.commandExpiresAtMs < dispatchNowMs;
      const remainingBudgetAtDispatch = ttlExpiredAtDispatch
        ? 0
        : Math.max(0, entry.commandExpiresAtMs - dispatchNowMs);
      const claimDispatchedAtMonotonicMs = handle.host.nowMonotonicMs();
      let outcome: ReturnType<AgentHostRuntime["consumeMailboxCommand"]>;
      try {
        outcome = handle.host.consumeMailboxCommand({
          clientCommandId: entry.clientCommandId,
          submittedEventLogId: entry.submittedEventLogId,
          dispatchedEventLogId: preSend.dispatchedEventLogId,
          expectedHostEventLogId: preSend.liveHostEventLogId,
          commandCreatedAtMs: entry.createdAtMs,
          ttlExpiredAtGateway: ttlExpiredAtDispatch,
          claimNowMs: dispatchNowMs,
          remainingBudgetMs: remainingBudgetAtDispatch,
          monotonicElapsedSinceClaimMs: 0,
          claimDispatchedAtMonotonicMs,
          command: entry.command,
        });
      } catch (err) {
        this.settleMailboxByClaim({
          agentId: handle.agentId,
          mailboxSeq: entry.mailboxSeq,
          expectedClaim: {
            claimId: claim.claimId,
            connectionGeneration: handle.connectionGeneration,
          },
          transition: {
            kind: "mark_dispatched_unconfirmed",
            keepCommandJson: COMMAND_POLICIES[entry.command.kind].offlineAllowed,
          },
          nowMs: currentDrainGatewayNowMs(),
          strictClaimMatch: false,
        });
        throw err;
      }
      const settleNowMs = currentDrainGatewayNowMs();
      this.settleClaimedMailboxEntry(handle, {
        claimId: claim.claimId,
        mailboxSeq: entry.mailboxSeq,
        clientCommandId: entry.clientCommandId,
        outcome,
        nowMs: settleNowMs,
      });
    }
  }

  issuePreviewTicket(accountId: string, agentId: string, nowMs: number, ttlMs = 300_000): string {
    const reg = this.controlDb
      .prepare("SELECT owner_account_id, revoked FROM agent_registry WHERE agent_id = ?")
      .get(agentId) as { owner_account_id: string; revoked: number } | undefined;
    if (!reg || reg.owner_account_id !== accountId) {
      throw new ProtocolInvariantError("AUTH_FORBIDDEN", "Not owner of agent", false);
    }
    if (Number(reg.revoked) === 1) {
      throw new ProtocolInvariantError("CREDENTIAL_REVOKED", "Agent revoked", false);
    }
    const ticket = `ptk_${agentId}_${nowMs}`;
    this.previewTickets.set(ticket, { accountId, agentId, expiresAtMs: nowMs + ttlMs });
    return ticket;
  }

  private static normalizeSubpath(rawSubpath: string): string | null {
    const pathOnly = rawSubpath.split("?")[0] ?? rawSubpath;
    let decoded: string;
    try {
      decoded = decodeURIComponent(pathOnly);
    } catch {
      return null;
    }
    const segments = decoded.split("/");
    const resolved: string[] = [];
    for (const seg of segments) {
      if (seg === "" || seg === ".") continue;
      if (seg === "..") return null;
      resolved.push(seg);
    }
    const trailingSlash = decoded.endsWith("/") && resolved.length > 0 ? "/" : "";
    return "/" + resolved.join("/") + trailingSlash;
  }

  private static matchesEndpointPrefix(normSubpath: string, allowPrefix: string): boolean {
    if (allowPrefix === "/" || allowPrefix === "/*") return true;
    const clean = allowPrefix.endsWith("*") ? allowPrefix.slice(0, -1) : allowPrefix;
    if (clean.endsWith("/")) {
      return normSubpath === clean.slice(0, -1) || normSubpath.startsWith(clean);
    }
    return normSubpath === clean || normSubpath.startsWith(`${clean}/`);
  }

  authorizeLiveEndpointPrecheck(input: {
    readonly path: string;
    readonly callerAccountId?: string;
  }):
    | {
        readonly ok: true;
        readonly agentId: string;
        readonly normSubpath: string;
        readonly ownerAccountId: string;
      }
    | {
        readonly ok: false;
        readonly status: number;
        readonly body: string;
      } {
    const apiMatch = /^\/a\/([^/]+)(\/.*)$/.exec(input.path);
    if (!apiMatch || !apiMatch[1] || !apiMatch[2]) {
      return { ok: false, status: 404, body: "NOT_FOUND" };
    }
    const agentId = apiMatch[1];
    const normSubpath = StatelessAgentGateway.normalizeSubpath(apiMatch[2]);
    if (normSubpath === null) {
      return { ok: false, status: 403, body: "ENDPOINT_PATH_TRAVERSAL_DENIED" };
    }
    const reg = this.controlDb
      .prepare(
        "SELECT owner_account_id, endpoint_allowlist_json, revoked FROM agent_registry WHERE agent_id = ?",
      )
      .get(agentId) as
      | { owner_account_id: string; endpoint_allowlist_json: string; revoked: number }
      | undefined;
    if (!reg || Number(reg.revoked) === 1) {
      return { ok: false, status: 403, body: "FORBIDDEN" };
    }
    if (!input.callerAccountId || reg.owner_account_id !== input.callerAccountId) {
      return { ok: false, status: 403, body: "FORBIDDEN" };
    }
    const caps = JSON.parse(reg.endpoint_allowlist_json) as string[];
    if (
      !caps.some(
        (c) =>
          c.startsWith("endpoint:") &&
          StatelessAgentGateway.matchesEndpointPrefix(normSubpath, c.slice(9)),
      )
    ) {
      return { ok: false, status: 403, body: "ENDPOINT_CAPABILITY_DENIED" };
    }
    return {
      ok: true,
      agentId,
      normSubpath,
      ownerAccountId: reg.owner_account_id,
    };
  }

  handleEndpointHttpRequest(input: {
    hostHeader: string;
    path: string;
    callerAccountId?: string;
    nowMs: number;
    upstreamResponse: { status: number; contentType: string; body: string };
  }): { status: number; headers: Record<string, string>; body: string } {
    const previewMatch = /^([a-zA-Z0-9_-]+)--([a-zA-Z0-9_-]+)\.starlink-preview\.net$/.exec(
      input.hostHeader,
    );
    if (previewMatch && previewMatch[1] && previewMatch[2]) {
      const ticket = previewMatch[1];
      const agentId = previewMatch[2];
      const grant = this.previewTickets.get(ticket);
      if (!grant || grant.agentId !== agentId || input.nowMs > grant.expiresAtMs) {
        return { status: 401, headers: {}, body: "INVALID_PREVIEW_TICKET" };
      }
      const reg = this.controlDb
        .prepare(
          "SELECT owner_account_id, endpoint_allowlist_json, revoked FROM agent_registry WHERE agent_id = ?",
        )
        .get(agentId) as
        | { owner_account_id: string; endpoint_allowlist_json: string; revoked: number }
        | undefined;
      if (!reg || Number(reg.revoked) === 1 || reg.owner_account_id !== grant.accountId) {
        return { status: 403, headers: {}, body: "AGENT_REVOKED" };
      }
      const caps = JSON.parse(reg.endpoint_allowlist_json) as string[];
      if (!caps.includes("endpoint:/preview/")) {
        return { status: 403, headers: {}, body: "ENDPOINT_CAPABILITY_DENIED" };
      }
      return {
        status: input.upstreamResponse.status,
        headers: {
          "content-type": input.upstreamResponse.contentType,
          "x-starlink-isolated-preview": "1",
        },
        body: input.upstreamResponse.body,
      };
    }

    const apiMatch = /^\/a\/([^/]+)(\/.*)$/.exec(input.path);
    if (!apiMatch || !apiMatch[1] || !apiMatch[2]) {
      return { status: 404, headers: {}, body: "NOT_FOUND" };
    }
    const agentId = apiMatch[1];
    const normSubpath = StatelessAgentGateway.normalizeSubpath(apiMatch[2]);
    if (normSubpath === null) {
      return { status: 403, headers: {}, body: "ENDPOINT_PATH_TRAVERSAL_DENIED" };
    }
    const reg = this.controlDb
      .prepare(
        "SELECT owner_account_id, endpoint_allowlist_json, revoked FROM agent_registry WHERE agent_id = ?",
      )
      .get(agentId) as
      | { owner_account_id: string; endpoint_allowlist_json: string; revoked: number }
      | undefined;
    if (!reg || Number(reg.revoked) === 1 || reg.owner_account_id !== input.callerAccountId) {
      return { status: 403, headers: {}, body: "FORBIDDEN" };
    }
    const caps = JSON.parse(reg.endpoint_allowlist_json) as string[];
    if (
      !caps.some(
        (c) =>
          c.startsWith("endpoint:") &&
          StatelessAgentGateway.matchesEndpointPrefix(normSubpath, c.slice(9)),
      )
    ) {
      return { status: 403, headers: {}, body: "ENDPOINT_CAPABILITY_DENIED" };
    }
    if (/text\/html|application\/xhtml\+xml/i.test(input.upstreamResponse.contentType)) {
      return {
        status: 406,
        headers: {
          "content-security-policy": "sandbox; default-src 'none'",
          "x-content-type-options": "nosniff",
        },
        body: "HTML_REQUIRES_PREVIEW_ORIGIN",
      };
    }
    return {
      status: input.upstreamResponse.status,
      headers: {
        "content-type": input.upstreamResponse.contentType,
        "content-security-policy": "sandbox; default-src 'none'",
        "x-content-type-options": "nosniff",
        "x-frame-options": "DENY",
      },
      body: input.upstreamResponse.body,
    };
  }

  revokeAgentCredential(accountId: string, agentId: string): {
    closedLiveConnection: boolean;
    abortedTunnelStreams: number;
    purgedMailboxCommands: number;
  } {
    const reg = this.controlDb
      .prepare("SELECT owner_account_id FROM agent_registry WHERE agent_id = ?")
      .get(agentId) as { owner_account_id: string } | undefined;
    if (!reg || reg.owner_account_id !== accountId) {
      throw new ProtocolInvariantError("AUTH_FORBIDDEN", "Not owner", false);
    }
    this.controlDb.exec("BEGIN IMMEDIATE");
    let purgedCount = 0;
    try {
      this.controlDb
        .prepare(
          "UPDATE agent_registry SET revoked = 1, lease_holder_id = NULL, lease_expires_at_ms = 0 WHERE agent_id = ?",
        )
        .run(agentId);
      // Only never-delivered `pending` commands can be truthfully recorded as `cancelled`.
      // Already-dispatched (`claimed` / `dispatched_unconfirmed`) commands scrub `command_json = NULL` and stay `dispatched_unconfirmed`! (Probe C)
      const cancelRule = resolveMailboxTransitionRule("cancel_pending_by_user_or_revoke", {
        fromStatus: "pending",
        offlineAllowed: true,
        currentCommandJson: null,
      });
      const scrubRule = resolveMailboxTransitionRule("scrub_dispatched_on_revoke", {
        fromStatus: "claimed",
        offlineAllowed: false,
        currentCommandJson: null,
      });
      if (cancelRule.target === "(deleted)" || scrubRule.target === "(deleted)") {
        throw new ProtocolInvariantError("INVALID_MAILBOX_STATE_TRANSITION", "Unexpected delete");
      }
      const cancelPending = this.controlDb
        .prepare(
          "UPDATE mailbox_commands SET status = ?, command_json = ? WHERE agent_id = ? AND status = 'pending'",
        )
        .run(cancelRule.target, cancelRule.nextCommandJson, agentId);
      const scrubDispatched = this.controlDb
        .prepare(
          `UPDATE mailbox_commands
           SET status = ?, command_json = ?, claim_id = NULL, claim_expires_at_ms = NULL
           WHERE agent_id = ? AND status IN ('claimed', 'dispatched_unconfirmed')`,
        )
        .run(scrubRule.target, scrubRule.nextCommandJson, agentId);
      purgedCount = Number(cancelPending.changes) + Number(scrubDispatched.changes);
      this.controlDb.exec("COMMIT");
    } catch (err) {
      this.controlDb.exec("ROLLBACK");
      throw err;
    }
    this.syncActiveApprovalState(accountId, agentId, false);

    const active = this.activeAgentRoutes.get(agentId);
    let closedLiveConnection = false;
    if (active && active.active) {
      active.active = false;
      active.host.setListeners({});
      this.activeAgentRoutes.delete(agentId);
      closedLiveConnection = true;
    }
    const streams = this.activeTunnelStreams.get(agentId);
    const abortedTunnelStreams = streams ? streams.size : 0;
    this.activeTunnelStreams.delete(agentId);
    this.onAgentRevokedCallback?.(agentId);
    return {
      closedLiveConnection,
      abortedTunnelStreams,
      purgedMailboxCommands: purgedCount,
    };
  }

  receiveAgentHeartbeat(handle: AgentConnectionHandle, gatewayNowMs?: number): void {
    const current = this.activeAgentRoutes.get(handle.agentId);
    if (!current || current.connectionGeneration !== handle.connectionGeneration) return;
    const resolvedNowMs = this.resolveGatewayNow(gatewayNowMs);
    if (this.getPendingMailboxCount(handle.agentId) > 0) {
      this.drainDurableMailboxToOnlineAgent(current, resolvedNowMs);
    }
    const meta = handle.host.syncMeta;
    current.eventLogId = meta.eventLogId;
    current.headPts = meta.lastPts;
    this.syncActiveApprovalState(
      handle.host.accountId,
      handle.agentId,
      handle.host.hasPendingApprovals(),
    );
    this.reconcileSubscribersAgainstHeadPts(current);
  }

  private reconcileSubscribersAgainstHeadPts(handle: AgentConnectionHandle): void {
    for (const dev of this.deviceConnections) {
      if (dev.accountId !== handle.host.accountId) continue;
      const st = dev.syncWaitByAgent.get(handle.agentId);
      if (!st || st.eventLogId !== handle.eventLogId || st.ackedPts < handle.headPts) {
        dev.onFrame({
          type: "NOTIFY_HINT",
          agentId: handle.agentId,
          eventLogId: handle.eventLogId,
          latestPts: handle.headPts,
        });
      }
    }
  }

  dispatchCommandOverRoute<T>(
    handle: AgentConnectionHandle,
    fn: (host: AgentHostRuntime) => T,
  ): T {
    const current = this.activeAgentRoutes.get(handle.agentId);
    if (
      !current ||
      !handle.active ||
      current.connectionGeneration !== handle.connectionGeneration
    ) {
      throw new ProtocolInvariantError(
        "STALE_CONNECTION_GENERATION",
        `Connection gen ${handle.connectionGeneration} superseded by ${current?.connectionGeneration ?? "none"}`,
        true,
      );
    }
    return fn(current.host);
  }

  routeToActiveAgent<T>(accountId: string, agentId: string, fn: (host: AgentHostRuntime) => T): T {
    const current = this.activeAgentRoutes.get(agentId);
    if (!current || !current.active) {
      throw new ProtocolInvariantError("AGENT_OFFLINE", `Agent ${agentId} is offline`, true);
    }
    if (current.host.accountId !== accountId) {
      throw new ProtocolInvariantError("AUTH_FORBIDDEN", "Cross-account access denied", false);
    }
    return fn(current.host);
  }

  registerRemoteWebSocketAgent(input: {
    agentId: string;
    accountId: string;
    eventLogId: string;
    headPts: number;
    hasPendingApprovals: boolean;
    nowMs?: number;
  }): AgentConnectionHandle {
    assertRoutingIdentifierBounds("accountId", input.accountId);
    assertRoutingIdentifierBounds("agentId", input.agentId);
    const resolvedNowMs = this.resolveGatewayNow(input.nowMs);
    const preReg = this.controlDb
      .prepare("SELECT owner_account_id, revoked FROM agent_registry WHERE agent_id = ?")
      .get(input.agentId) as { owner_account_id: string; revoked: number } | undefined;
    if (preReg && preReg.owner_account_id !== input.accountId) {
      throw new ProtocolInvariantError("AUTH_FORBIDDEN", "Agent owner mismatch", false);
    }
    if (preReg && Number(preReg.revoked) === 1) {
      throw new ProtocolInvariantError("CREDENTIAL_REVOKED", "Agent credential revoked", false);
    }
    this.ensureAgentRegistered(input.agentId, input.accountId);
    const nextGen = this.allocateConnectionGeneration(input.agentId, input.accountId);
    const old = this.activeAgentRoutes.get(input.agentId);
    if (old) {
      old.active = false;
    }

    let liveEventLogId = input.eventLogId;
    let liveHeadPts = input.headPts;
    const remoteHostProxy = {
      agentId: input.agentId,
      accountId: input.accountId,
      get syncMeta() {
        return {
          eventLogId: liveEventLogId,
          lastPts: liveHeadPts,
          minRetainedPts: 1,
          publishedPts: liveHeadPts,
        };
      },
      setListeners: () => {},
    } as unknown as AgentHostRuntime;

    const handle: AgentConnectionHandle = {
      agentId: input.agentId,
      connectionGeneration: nextGen,
      host: remoteHostProxy,
      isRemoteAsync: true,
      eventLogId: input.eventLogId,
      headPts: input.headPts,
      active: true,
    };
    (
      handle as AgentConnectionHandle & {
        __updateSyncMeta?: (logId: string, pts: number) => void;
      }
    ).__updateSyncMeta = (logId: string, pts: number) => {
      liveEventLogId = logId;
      liveHeadPts = pts;
      handle.eventLogId = logId;
      handle.headPts = pts;
    };

    this.activeAgentRoutes.set(input.agentId, handle);
    this.syncActiveApprovalState(input.accountId, input.agentId, input.hasPendingApprovals);
    this.reconcileSubscribersAgainstHeadPts(handle);
    return handle;
  }

  unregisterRemoteWebSocketAgent(agentId: string, connectionGeneration: number): void {
    const cur = this.activeAgentRoutes.get(agentId);
    if (cur && cur.connectionGeneration === connectionGeneration) {
      cur.active = false;
      this.syncActiveApprovalState(cur.host.accountId, agentId, false);
      this.activeAgentRoutes.delete(agentId);
    }
  }

  onRemoteCommittedBatch(input: {
    agentId: string;
    accountId: string;
    connectionGeneration: number;
    eventLogId: string;
    prevPts: number;
    batch: PtsCommitBatch;
    hasPendingApprovals: boolean;
  }): void {
    const cur = this.activeAgentRoutes.get(input.agentId);
    if (!cur || !cur.active || cur.connectionGeneration !== input.connectionGeneration) {
      return;
    }
    const updater = (
      cur as AgentConnectionHandle & { __updateSyncMeta?: (logId: string, pts: number) => void }
    ).__updateSyncMeta;
    updater?.(input.eventLogId, input.batch.pts);
    this.syncActiveApprovalState(input.accountId, input.agentId, input.hasPendingApprovals);
    this.fanoutBatchToNorthbound({
      agentId: input.agentId,
      accountId: input.accountId,
      eventLogId: input.eventLogId,
      prevPts: input.prevPts,
      batch: input.batch,
    });
  }

  onRemotePushSignals(signals: readonly PushSignal[]): void {
    for (const sig of signals) {
      this.evaluateAndDispatchPush(sig);
    }
  }

  preregisterRemoteOnlineCommand(
    handle: AgentConnectionHandle,
    input: {
      accountId: string;
      agentId: string;
      clientCommandId: string;
      submittedEventLogId: string | null;
      command: MailboxCommand;
      clientElapsedMs?: number;
      onlineLeaseMs?: number;
      nowMs: number;
    },
  ):
    | {
        readonly mode: "already_settled";
        readonly outcome: MailboxLedgerStatus;
      }
    | {
        readonly mode: "already_in_flight";
        readonly mailboxSeq: number;
        readonly expiresAtMs: number;
        readonly ledgerStatus: MailboxLedgerStatus;
      }
    | {
        readonly mode: "preregistered";
        readonly mailboxSeq: number;
        readonly claimId: string;
        readonly connectionGeneration: number;
        readonly authorityEpoch: number;
        readonly dispatchedEventLogId: string;
        readonly payloadSha256: string;
        readonly commandCreatedAtMs: number;
        readonly commandExpiresAtMs: number;
        readonly hasFiniteTtl: boolean;
      } {
    assertRoutingIdentifierBounds("accountId", input.accountId);
    assertRoutingIdentifierBounds("agentId", input.agentId);
    assertRoutingIdentifierBounds("clientCommandId", input.clientCommandId);
    assertRoutingIdentifierBounds("conversationId", input.command.conversationId);
    if (input.command.kind === "interaction.resolve") {
      assertRoutingIdentifierBounds("itemId", input.command.itemId);
      assertRoutingIdentifierBounds("interactionId", input.command.interactionId);
    } else if (input.command.kind === "turn.submit") {
      assertRoutingIdentifierBounds("runId", input.command.runId, PROTOCOL_LIMITS.MAX_RUN_ID_BYTES);
      assertRoutingIdentifierBounds("userItemId", input.command.userItemId);
      assertRoutingIdentifierBounds("assistantItemId", input.command.assistantItemId);
    } else if (input.command.kind === "turn.interrupt") {
      assertRoutingIdentifierBounds("runId", input.command.runId, PROTOCOL_LIMITS.MAX_RUN_ID_BYTES);
    }

    const reg = this.controlDb
      .prepare("SELECT owner_account_id, revoked FROM agent_registry WHERE agent_id = ?")
      .get(input.agentId) as { owner_account_id: string; revoked: number } | undefined;
    if (reg && reg.owner_account_id !== input.accountId) {
      throw new ProtocolInvariantError("AUTH_FORBIDDEN", "Cross-account access denied", false);
    }
    if (reg && Number(reg.revoked) === 1) {
      throw new ProtocolInvariantError("CREDENTIAL_REVOKED", "Agent has been revoked", false);
    }

    const rxNowMs = input.nowMs;
    const payloadSha256 = computeCommandPayloadSha256(input.command);
    const existingLedger = this.controlDb
      .prepare(
        "SELECT mailbox_seq, payload_sha256, status, command_expires_at_ms, tombstone_expires_at_ms FROM mailbox_commands WHERE agent_id = ? AND client_command_id = ?",
      )
      .get(input.agentId, input.clientCommandId) as
      | {
          mailbox_seq: number;
          payload_sha256: string;
          status: MailboxLedgerStatus;
          command_expires_at_ms: number;
          tombstone_expires_at_ms: number;
        }
      | undefined;

    let shouldRecycleExpiredSettledTombstone = false;
    if (existingLedger) {
      const isSettledTombstone = isTerminalMailboxStatus(existingLedger.status);
      if (!isSettledTombstone || rxNowMs <= Number(existingLedger.tombstone_expires_at_ms)) {
        if (existingLedger.payload_sha256 !== "" && existingLedger.payload_sha256 !== payloadSha256) {
          throw new ProtocolInvariantError(
            "COMMAND_ID_PAYLOAD_MISMATCH",
            `ClientCommandId ${input.clientCommandId} reused with mutated semantic payload`,
            false,
          );
        }
        if (isSettledTombstone) {
          return { mode: "already_settled", outcome: existingLedger.status };
        }
        return {
          mode: "already_in_flight",
          mailboxSeq: Number(existingLedger.mailbox_seq),
          expiresAtMs: Number(existingLedger.command_expires_at_ms),
          ledgerStatus: existingLedger.status,
        };
      }
      shouldRecycleExpiredSettledTombstone = true;
    }

    const policy = COMMAND_POLICIES[input.command.kind];
    const budget = computeCommandExecutionBudget(policy, rxNowMs, input.clientElapsedMs);
    if (budget.hasFiniteTtl && budget.isExpired) {
      throw new ProtocolInvariantError(
        "MAILBOX_COMMAND_TTL_EXPIRED",
        `Command ${input.command.kind} exceeded TTL`,
        false,
      );
    }

    const onlineCommandJson = JSON.stringify(input.command);
    if (Buffer.byteLength(onlineCommandJson, "utf8") > PROTOCOL_LIMITS.MAILBOX_MAX_COMMAND_BYTES) {
      throw new ProtocolInvariantError("MAILBOX_COMMAND_TOO_LARGE", "Exceeds 16KiB");
    }
    const preRule = resolveMailboxTransitionRule("preregister_online_claimed", {
      fromStatus: "(new_online)",
      offlineAllowed: policy.offlineAllowed,
      currentCommandJson: onlineCommandJson,
    });
    if (preRule.target === "(deleted)") {
      throw new ProtocolInvariantError("INVALID_MAILBOX_STATE_TRANSITION", "Unexpected delete");
    }

    const dispatchedEventLogId = handle.eventLogId;
    const preClaimId = `online_${input.agentId}_${handle.connectionGeneration}_${rxNowMs}_${input.clientCommandId}`;
    const tombstoneExpiresAtMs = rxNowMs + PROTOCOL_LIMITS.COMMAND_RECEIPT_RETENTION_MS;
    let preSeq = 0;
    let preEpoch = 0;

    this.controlDb.exec("BEGIN IMMEDIATE");
    try {
      this.ensureAgentRegistered(input.agentId, input.accountId);
      if (shouldRecycleExpiredSettledTombstone) {
        this.controlDb
          .prepare(
            "DELETE FROM mailbox_commands WHERE agent_id = ? AND client_command_id = ? AND status IN ('committed', 'cancelled', 'expired', 'rejected', 'indeterminate')",
          )
          .run(input.agentId, input.clientCommandId);
      }
      const seqRow = this.controlDb
        .prepare("SELECT COALESCE(MAX(mailbox_seq), 0) AS max_seq FROM mailbox_commands WHERE agent_id = ?")
        .get(input.agentId) as { max_seq: number };
      preSeq = Number(seqRow.max_seq) + 1;
      const regEpoch = this.controlDb
        .prepare("SELECT authority_epoch FROM agent_registry WHERE agent_id = ?")
        .get(input.agentId) as { authority_epoch: number };
      preEpoch = Number(regEpoch.authority_epoch);
      this.controlDb
        .prepare(
          `INSERT INTO mailbox_commands
           (agent_id, mailbox_seq, account_id, conversation_id, client_command_id, command_kind, payload_sha256, submitted_event_log_id, dispatched_event_log_id, command_json, status, claim_id, claim_conn_gen, claim_authority_epoch, claim_expires_at_ms, created_at_ms, command_expires_at_ms, tombstone_expires_at_ms)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          input.agentId,
          preSeq,
          input.accountId,
          input.command.conversationId,
          input.clientCommandId,
          input.command.kind,
          payloadSha256,
          input.submittedEventLogId,
          dispatchedEventLogId,
          preRule.nextCommandJson,
          preRule.target,
          preClaimId,
          handle.connectionGeneration,
          preEpoch,
          rxNowMs + (input.onlineLeaseMs ?? 30_000),
          rxNowMs,
          budget.commandExpiresAtMs,
          tombstoneExpiresAtMs,
        );
      this.controlDb.exec("COMMIT");
    } catch (err) {
      this.controlDb.exec("ROLLBACK");
      throw err;
    }

    return {
      mode: "preregistered",
      mailboxSeq: preSeq,
      claimId: preClaimId,
      connectionGeneration: handle.connectionGeneration,
      authorityEpoch: preEpoch,
      dispatchedEventLogId,
      payloadSha256,
      commandCreatedAtMs: rxNowMs,
      commandExpiresAtMs: budget.commandExpiresAtMs,
      hasFiniteTtl: budget.hasFiniteTtl,
    };
  }

  disconnectDevice(deviceId: string, expectedSession?: ConnectedDeviceSession): void {
    if (expectedSession !== undefined) {
      this.deviceConnections.delete(expectedSession);
      if (this.devices.get(deviceId) === expectedSession) {
        this.devices.delete(deviceId);
        for (const candidate of this.deviceConnections) {
          if (candidate.deviceId === deviceId) {
            this.devices.set(deviceId, candidate);
          }
        }
      }
      return;
    }
    for (const candidate of [...this.deviceConnections]) {
      if (candidate.deviceId === deviceId) {
        this.deviceConnections.delete(candidate);
      }
    }
    this.devices.delete(deviceId);
  }

  connectDevice(session: Omit<ConnectedDeviceSession, "syncWaitByAgent">): ConnectedDeviceSession {
    const full: ConnectedDeviceSession = {
      ...session,
      syncWaitByAgent: new Map(),
    };
    this.deviceConnections.add(full);
    this.devices.set(session.deviceId, full);
    return full;
  }

  issueWsTicket(input: {
    accountId: string;
    deviceId: string;
    scopes: readonly string[];
    nowMs: number;
    ttlMs?: number;
  }): { ticket: string; expiresAtMs: number } {
    // B31 Fix: Sweep expired unconsumed one-time tickets and mint 128-bit CSPRNG random tokens!
    for (const [k, grant] of this.redisWsTickets.entries()) {
      if (input.nowMs > grant.expiresAtMs) {
        this.redisWsTickets.delete(k);
      }
    }
    const ttlMs = input.ttlMs ?? PROTOCOL_LIMITS.WS_TICKET_TTL_MS;
    const entropyHex = randomBytes(16).toString("hex");
    const ticket = `wst_${++this.wsTicketSeq}_${entropyHex}`;
    const expiresAtMs = input.nowMs + ttlMs;
    this.redisWsTickets.set(ticket, {
      accountId: input.accountId,
      deviceId: input.deviceId,
      scopes: [...input.scopes],
      expiresAtMs,
    });
    return { ticket, expiresAtMs };
  }

  upgradeClientWebSocketWithTicket(input: {
    ticket: string;
    platform: ConnectedDeviceSession["platform"];
    foreground?: boolean;
    focusedKey?: string | null;
    nowMs: number;
    onFrame: ConnectedDeviceSession["onFrame"];
  }): ConnectedDeviceSession {
    const grant = this.redisWsTickets.get(input.ticket);
    this.redisWsTickets.delete(input.ticket);
    if (!grant) {
      throw new ProtocolInvariantError(
        "WS_TICKET_INVALID_OR_REPLAYED",
        "401 Unauthorized: wsTicket missing or already consumed",
        false,
      );
    }
    if (input.nowMs > grant.expiresAtMs) {
      throw new ProtocolInvariantError(
        "WS_TICKET_EXPIRED",
        "401 Unauthorized: wsTicket expired (>10s)",
        false,
      );
    }
    return this.connectDevice({
      deviceId: grant.deviceId,
      accountId: grant.accountId,
      platform: input.platform,
      foreground: input.foreground ?? true,
      focusedKey: input.focusedKey ?? null,
      scopes: new Set(grant.scopes),
      onFrame: input.onFrame,
    });
  }

  assertClientRpcScope(deviceId: string, requiredScope: string): void {
    const dev = this.devices.get(deviceId);
    if (!dev) {
      throw new ProtocolInvariantError("SESSION_NOT_CONNECTED", "Device disconnected", true);
    }
    if (dev.scopes && !dev.scopes.has(requiredScope)) {
      throw new ProtocolInvariantError(
        "INSUFFICIENT_RPC_SCOPE",
        `403 Forbidden: missing scope ${requiredScope}`,
        false,
      );
    }
  }

  markSyncReady(
    deviceId: string,
    agentId: string,
    eventLogId: string,
    ackedPts: number,
    targetSession?: ConnectedDeviceSession,
  ): void {
    const dev = targetSession ?? this.devices.get(deviceId);
    if (!dev) return;
    dev.syncWaitByAgent.set(agentId, { syncWait: true, eventLogId, ackedPts });
  }

  ackSync(
    deviceId: string,
    agentId: string,
    eventLogId: string,
    pts: number,
    targetSession?: ConnectedDeviceSession,
  ): void {
    const dev = targetSession ?? this.devices.get(deviceId);
    if (!dev) return;
    dev.syncWaitByAgent.set(agentId, { syncWait: true, eventLogId, ackedPts: pts });
  }

  private fanoutBatchToNorthbound(input: {
    agentId: string;
    accountId: string;
    eventLogId: string;
    prevPts: number;
    batch: PtsCommitBatch;
  }): void {
    for (const dev of this.deviceConnections) {
      if (dev.accountId !== input.accountId) continue;
      const st = dev.syncWaitByAgent.get(input.agentId);
      if (
        st &&
        st.syncWait &&
        st.eventLogId === input.eventLogId &&
        st.ackedPts === input.prevPts &&
        input.batch.byteSize <= PROTOCOL_LIMITS.MAX_NOTIFY_DATA_BYTES
      ) {
        st.syncWait = false;
        dev.onFrame({
          type: "NOTIFY_DATA",
          agentId: input.agentId,
          eventLogId: input.eventLogId,
          prevPts: input.prevPts,
          toPts: input.batch.pts,
          batch: input.batch,
        });
      } else {
        dev.onFrame({
          type: "NOTIFY_HINT",
          agentId: input.agentId,
          eventLogId: input.eventLogId,
          latestPts: input.batch.pts,
        });
      }
    }
  }

  private evaluateAndDispatchPush(signal: PushSignal): void {
    if (this.dispatchedPushDedupe.has(signal.pushId)) return;
    const focusKey = `${signal.agentId}:${signal.conversationId}`;
    const onlineAccountDevices = [...this.deviceConnections].filter(
      (d) => d.accountId === signal.accountId,
    );

    const anyDeviceActivelyViewingConversation = onlineAccountDevices.some(
      (d) => d.foreground && d.focusedKey === focusKey,
    );
    if (anyDeviceActivelyViewingConversation) {
      this.dispatchedPushDedupe.add(signal.pushId);
      return;
    }

    const evalNowMs = this.pushDispatchNowMs ?? this.resolveGatewayNow();
    const eventAgeMs =
      signal.eventUpdatedAtMs !== undefined ? Math.max(0, evalNowMs - signal.eventUpdatedAtMs) : 0;
    const isStaleNormalCompletion =
      signal.priority === "normal_completion" &&
      eventAgeMs > PROTOCOL_LIMITS.TERMINAL_PUSH_FRESHNESS_MS;

    if (signal.priority === "high_approval") {
      this.syncActiveApprovalState(signal.accountId, signal.agentId, true);
    }
    const approvalAgentCount =
      this.activeApprovalAgentsByAccount.get(signal.accountId)?.size ?? 0;
    const coalescedTitle =
      signal.priority === "high_approval" && approvalAgentCount > 1
        ? `${approvalAgentCount} 个 Agent 等待你确认`
        : undefined;

    const mobileTargets = this.registeredPushDevices.get(signal.accountId) ?? [];
    for (const target of mobileTargets) {
      const liveMobile = this.devices.get(target.deviceId);
      if (liveMobile && liveMobile.foreground && signal.priority === "normal_completion") {
        continue;
      }
      this.sentSystemPushes.push({
        deviceId: target.deviceId,
        platform: target.platform,
        signal,
        audibleAlert: !isStaleNormalCompletion,
        coalescedTitle,
      });
    }
    this.dispatchedPushDedupe.add(signal.pushId);
  }
}

export function simulateWeakUplinkLatencyMs(opts: {
  mode: "single_socket" | "dual_control_and_data_sockets";
  uplinkBitsPerSec: number;
  inFlightPreviewChunksInKernelBuffer: number;
  previewChunkBytes: number;
  controlFrameBytes: number;
}): { controlDeliveryLatencyMs: number } {
  const bytesPerMs = opts.uplinkBitsPerSec / 8 / 1000;
  if (opts.mode === "single_socket") {
    const queuedBytesAhead = opts.inFlightPreviewChunksInKernelBuffer * opts.previewChunkBytes;
    const totalBytes = queuedBytesAhead + opts.controlFrameBytes;
    return { controlDeliveryLatencyMs: Math.round(totalBytes / bytesPerMs) };
  }
  const wireContentionBytes = 1460 + opts.controlFrameBytes;
  return { controlDeliveryLatencyMs: Math.round(wireContentionBytes / bytesPerMs) };
}
