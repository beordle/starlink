import { randomBytes, randomUUID } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import {
  GATEWAY_CONTROL_SCHEMA_SQL,
  GATEWAY_CONTROL_SCHEMA_VERSION,
} from "@starlink/gateway-contracts/schema";
import {
  COMMAND_POLICIES,
  PROTOCOL_LIMITS,
  ProtocolInvariantError,
  computeCommandExecutionBudget,
  computeCommandPayloadSha256,
  assertRoutingIdentifierBounds,
  isTerminalMailboxStatus,
  resolveMailboxTransitionRule,
  type AgentAuthorityLease,
  type CommandKind,
  type MailboxClaim,
  type MailboxCommand,
  type MailboxLedgerStatus,
  type MailboxSettlementTransitionRule,
  type MailboxTransitionRuleId,
  type PtsCommitBatch,
  type PushSignal,
  type RunStatus,
} from "@starlink/gateway-contracts/contracts";
import {
  mailboxPredecessors,
  targetRunIdOf,
  type ClientAuthorization,
  type ClientPrincipal,
  type CommandSubmitResult,
  type MailboxCommandOutcomeView,
  type MailboxLane,
  type MailboxRoute,
} from "@starlink/gateway-contracts";

export interface ConnectedDeviceSession {
  readonly deviceId: string;
  readonly accountId: string;
  readonly platform: "ios" | "android" | "web" | "desktop";
  foreground: boolean;
  focusedKey: string | null;
  /** 连接内续期（`auth.refresh`）时整体替换。 */
  authorization: ClientAuthorization;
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

/** 一条南向连接在网关内的身份；`active` 变为 false 后不再有权领取或结算指令。 */
export interface AgentConnectionHandle {
  readonly agentId: string;
  readonly accountId: string;
  readonly connectionGeneration: number;
  eventLogId: string;
  headPts: number;
  active: boolean;
}

/** 已被某条连接认领、等待派发或对账的指令。正文已清除的行（如审批）`command` 为 null，只能对账。 */
export interface ClaimedMailboxEntry {
  readonly mailboxSeq: number;
  readonly clientCommandId: string;
  readonly commandKind: CommandKind;
  readonly submittedEventLogId: string | null;
  readonly dispatchedEventLogId: string | null;
  readonly createdAtMs: number;
  readonly commandExpiresAtMs: number;
  readonly payloadSha256: string;
  readonly command: MailboxCommand | null;
}

export interface SubmitMailboxCommandInput {
  readonly accountId: string;
  readonly agentId: string;
  readonly clientCommandId: string;
  readonly submittedEventLogId: string | null;
  readonly command: MailboxCommand;
  readonly clientElapsedMs?: number;
}

interface AdmittedCommand {
  readonly rxNowMs: number;
  readonly payloadSha256: string;
  readonly commandJson: string;
  readonly commandExpiresAtMs: number;
}

/** 信箱中尚未结清的一行，只含定序与租约所需的列。 */
interface OpenMailboxRow extends MailboxRoute {
  readonly status: "pending" | "claimed" | "dispatched_unconfirmed";
  readonly connectionGeneration: number;
  readonly authorityEpoch: number;
  readonly leaseExpiresAtMs: number;
}

/** 租约是否仍归当前或更新的连接所有。旧连接的租约立即失效，不必等到期（T60）。 */
function isLeaseHeld(
  row: OpenMailboxRow,
  current: Pick<MailboxClaim, "connectionGeneration" | "authorityEpoch">,
  nowMs: number,
): boolean {
  if (row.leaseExpiresAtMs < nowMs || row.authorityEpoch < current.authorityEpoch) return false;
  return (
    row.authorityEpoch > current.authorityEpoch ||
    row.connectionGeneration >= current.connectionGeneration
  );
}

/** 各车道剩余的在途名额。`control` 有专用名额，`ordered` 全部卡住时停止与审批仍能发出。 */
function freeSlots(
  open: readonly OpenMailboxRow[],
  current: Pick<MailboxClaim, "connectionGeneration" | "authorityEpoch">,
  nowMs: number,
): Record<MailboxLane, number> {
  const inFlight = (lane: MailboxLane): number =>
    open.filter(
      (row) =>
        row.status === "claimed" &&
        COMMAND_POLICIES[row.commandKind].lane === lane &&
        isLeaseHeld(row, current, nowMs),
    ).length;
  return {
    ordered: Math.max(0, PROTOCOL_LIMITS.MAILBOX_ORDERED_INFLIGHT_MAX - inFlight("ordered")),
    control: Math.max(0, PROTOCOL_LIMITS.MAILBOX_CONTROL_INFLIGHT_RESERVED - inFlight("control")),
  };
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
  private readonly deviceConnections = new Set<ConnectedDeviceSession>();
  private readonly registeredPushDevices = new Map<
    string,
    { deviceId: string; accountId: string; platform: "ios" | "android" }[]
  >();
  public readonly sentSystemPushes: SystemPushDelivery[] = [];
  private readonly dispatchedPushDedupe = new Set<string>();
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
    { principal: ClientPrincipal; deviceId: string; expiresAtMs: number }
  >();
  private wsTicketSeq = 0;
  public readonly publishShedder = new PublishShedder();
  private readonly activeApprovalAgentsByAccount = new Map<string, Set<string>>();
  private readonly now: () => number;

  constructor(controlDb?: DatabaseSync, opts?: { readonly now?: () => number }) {
    this.controlDb = controlDb ?? new DatabaseSync(":memory:");
    this.now = opts?.now ?? Date.now;
    this.initControlSchema();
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
      if (existingVersion > 0 && existingVersion < 410) {
        // 410：定序所需的目标任务单独成列，从仍保留的正文回填；正文已清除的行都已停止派发。
        this.controlDb.exec(`
          ALTER TABLE mailbox_commands ADD COLUMN target_run_id TEXT;
          UPDATE mailbox_commands SET target_run_id = json_extract(command_json, '$.runId')
           WHERE command_kind IN ('turn.submit', 'turn.interrupt') AND command_json IS NOT NULL;
        `);
      }
      this.controlDb.exec(GATEWAY_CONTROL_SCHEMA_SQL);
      this.controlDb.exec(`PRAGMA user_version = ${GATEWAY_CONTROL_SCHEMA_VERSION}`);
      this.controlDb.exec("COMMIT");
    } catch (err) {
      this.controlDb.exec("ROLLBACK");
      throw err;
    }
  }

  private writeTx<T>(run: () => T): T {
    this.controlDb.exec("BEGIN IMMEDIATE");
    try {
      const out = run();
      this.controlDb.exec("COMMIT");
      return out;
    } catch (err) {
      this.controlDb.exec("ROLLBACK");
      throw err;
    }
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

  /**
   * Pure read-only command outcome query by `clientCommandId` (`v4.5` Probes A & F + `v4.6` Probes A & E):
   * - Strict zero-mutation read path: NEVER implicitly registers unknown `agentId` into `agent_registry`.
   * - Explicitly distinguishes `reason: "absent"` (never reached Gateway) from `reason: "retention_expired"` (settled tombstone aged past 30d).
   */
  getMailboxCommandOutcome(input: {
    accountId: string;
    agentId: string;
    clientCommandId: string;
    expectedPayloadSha256?: string;
  }): MailboxCommandOutcomeView {
    const rxNowMs = this.now();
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
   * 所有新指令的唯一准入：标识上限、归属与吊销、幂等摘要、TTL、大小。
   * 已登记过的同一指令直接返回既有结果；`admitted` 只表示可以登记，尚未写库。
   */
  private admitCommand(
    input: SubmitMailboxCommandInput,
  ): { readonly existing: CommandSubmitResult } | { readonly admitted: AdmittedCommand } {
    const { command } = input;
    assertRoutingIdentifierBounds("accountId", input.accountId);
    assertRoutingIdentifierBounds("agentId", input.agentId);
    assertRoutingIdentifierBounds("clientCommandId", input.clientCommandId);
    assertRoutingIdentifierBounds("conversationId", command.conversationId);
    if (command.kind === "turn.submit") {
      assertRoutingIdentifierBounds("runId", command.runId, PROTOCOL_LIMITS.MAX_RUN_ID_BYTES);
      assertRoutingIdentifierBounds("userItemId", command.userItemId);
      assertRoutingIdentifierBounds("assistantItemId", command.assistantItemId);
    } else if (command.kind === "turn.interrupt") {
      assertRoutingIdentifierBounds("runId", command.runId, PROTOCOL_LIMITS.MAX_RUN_ID_BYTES);
    } else if (command.kind === "interaction.resolve") {
      assertRoutingIdentifierBounds("itemId", command.itemId);
      assertRoutingIdentifierBounds("interactionId", command.interactionId);
    } else if (
      command.kind === "conversation.create" &&
      command.providerInstanceId !== undefined
    ) {
      assertRoutingIdentifierBounds("providerInstanceId", command.providerInstanceId);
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

    const rxNowMs = this.now();
    const payloadSha256 = computeCommandPayloadSha256(command);
    const ledger = this.controlDb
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
    // 未结算的行永不因墓碑到期而回收；只有超过保留期的终态墓碑才允许同一 ID 重新登记（T91）。
    if (
      ledger &&
      (!isTerminalMailboxStatus(ledger.status) || rxNowMs <= Number(ledger.tombstone_expires_at_ms))
    ) {
      if (ledger.payload_sha256 !== "" && ledger.payload_sha256 !== payloadSha256) {
        throw new ProtocolInvariantError(
          "COMMAND_ID_PAYLOAD_MISMATCH",
          `ClientCommandId ${input.clientCommandId} reused with mutated semantic payload`,
          false,
        );
      }
      return {
        existing: isTerminalMailboxStatus(ledger.status)
          ? { delivery: "already_settled_tombstone", outcome: ledger.status }
          : {
              delivery: "accepted_by_mailbox",
              mailboxSeq: Number(ledger.mailbox_seq),
              expiresAtMs: Number(ledger.command_expires_at_ms),
              ledgerStatus: ledger.status,
            },
      };
    }

    const policy = COMMAND_POLICIES[command.kind];
    const budget = computeCommandExecutionBudget(policy, rxNowMs, input.clientElapsedMs);
    if (budget.hasFiniteTtl && budget.isExpired) {
      throw new ProtocolInvariantError(
        "MAILBOX_COMMAND_TTL_EXPIRED",
        `Command ${command.kind} already exceeded its end-to-end TTL before reaching Gateway`,
        false,
      );
    }
    const commandJson = JSON.stringify(command);
    if (Buffer.byteLength(commandJson, "utf8") > PROTOCOL_LIMITS.MAILBOX_MAX_COMMAND_BYTES) {
      throw new ProtocolInvariantError("MAILBOX_COMMAND_TOO_LARGE", "Exceeds 16KiB");
    }
    return {
      admitted: {
        rxNowMs,
        payloadSha256,
        commandJson,
        commandExpiresAtMs: budget.commandExpiresAtMs,
      },
    };
  }

  /** 为新指令分配 `mailbox_seq`，并回收同一 ID 已过保留期的墓碑。必须在写事务内调用。 */
  private allocateMailboxSeq(input: SubmitMailboxCommandInput, nowMs: number): number {
    this.ensureAgentRegistered(input.agentId, input.accountId);
    this.controlDb
      .prepare(
        `DELETE FROM mailbox_commands
         WHERE agent_id = ? AND client_command_id = ? AND tombstone_expires_at_ms < ?
           AND status IN ('committed', 'cancelled', 'expired', 'rejected', 'indeterminate')`,
      )
      .run(input.agentId, input.clientCommandId, nowMs);
    const { next_seq } = this.controlDb
      .prepare(
        "SELECT COALESCE(MAX(mailbox_seq), 0) + 1 AS next_seq FROM mailbox_commands WHERE agent_id = ?",
      )
      .get(input.agentId) as { next_seq: number };
    return Number(next_seq);
  }

  /** 登记新行；`claim` 非空时该行直接归属当前连接。必须在写事务内调用。 */
  private insertCommand(
    input: SubmitMailboxCommandInput,
    admitted: AdmittedCommand,
    row: {
      readonly mailboxSeq: number;
      readonly status: MailboxLedgerStatus;
      readonly commandJson: string | null;
      readonly claim: MailboxClaim | null;
    },
  ): void {
    this.controlDb
      .prepare(
        `INSERT INTO mailbox_commands
         (agent_id, mailbox_seq, account_id, conversation_id, client_command_id, command_kind, target_run_id, payload_sha256, submitted_event_log_id, command_json, status, claim_id, claim_conn_gen, claim_authority_epoch, claim_expires_at_ms, created_at_ms, command_expires_at_ms, tombstone_expires_at_ms)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(
        input.agentId,
        row.mailboxSeq,
        input.accountId,
        input.command.conversationId,
        input.clientCommandId,
        input.command.kind,
        targetRunIdOf(input.command),
        admitted.payloadSha256,
        input.submittedEventLogId,
        row.commandJson,
        row.status,
        row.claim?.claimId ?? null,
        row.claim?.connectionGeneration ?? null,
        row.claim?.authorityEpoch ?? null,
        row.claim?.leaseExpiresAtMs ?? null,
        admitted.rxNowMs,
        admitted.commandExpiresAtMs,
        admitted.rxNowMs + PROTOCOL_LIMITS.COMMAND_RECEIPT_RETENTION_MS,
      );
  }

  /**
   * 未立即派发的指令写入信箱。离线入箱与在线等待前序共用这一条路径，区别只在依据的规则。
   * 必须在写事务内调用。
   */
  private insertPending(
    input: SubmitMailboxCommandInput,
    admitted: AdmittedCommand,
    mailboxSeq: number,
    reason: "enqueue_offline_pending" | "enqueue_online_blocked",
  ): CommandSubmitResult {
    const rule = resolveMailboxTransitionRule(reason, {
      fromStatus: reason === "enqueue_offline_pending" ? "(new_offline)" : "(new_online)",
      offlineAllowed: COMMAND_POLICIES[input.command.kind].offlineAllowed,
      currentCommandJson: admitted.commandJson,
    });
    if (rule.target === "(deleted)") {
      throw new ProtocolInvariantError("INVALID_MAILBOX_STATE_TRANSITION", "Unexpected delete");
    }
    this.insertCommand(input, admitted, {
      mailboxSeq,
      status: rule.target,
      commandJson: rule.nextCommandJson,
      claim: null,
    });
    return {
      delivery: "accepted_by_mailbox",
      mailboxSeq,
      expiresAtMs: admitted.commandExpiresAtMs,
    };
  }

  /** 本地附件还在提交者的设备上，文字信箱无法代为保存。 */
  private hasUnstagedAttachment(input: SubmitMailboxCommandInput): boolean {
    const { command } = input;
    if (command.kind !== "turn.submit" || command.hasPendingLocalAttachment !== true) return false;
    const reg = this.controlDb
      .prepare("SELECT host_mode FROM agent_registry WHERE agent_id = ?")
      .get(input.agentId) as { host_mode: string } | undefined;
    return (reg?.host_mode ?? "local_hosted") === "local_hosted";
  }

  /** Agent 不在线：按离线策略把指令写入信箱，等待其上线后领取。 */
  enqueueMailboxCommand(input: SubmitMailboxCommandInput): CommandSubmitResult {
    const result = this.writeTx((): CommandSubmitResult => {
      const admission = this.admitCommand(input);
      if ("existing" in admission) return admission.existing;
      const { admitted } = admission;
      if (!COMMAND_POLICIES[input.command.kind].offlineAllowed) {
        throw new ProtocolInvariantError(
          "OFFLINE_COMMAND_KIND_FORBIDDEN",
          `${input.command.kind} is disallowed offline by COMMAND_POLICIES`,
          false,
        );
      }
      if (this.hasUnstagedAttachment(input)) {
        throw new ProtocolInvariantError(
          "OFFLINE_LOCAL_ATTACHMENT_UNSUPPORTED",
          "Local-Hosted Agent is offline; local attachments cannot enter text mailbox without cloud staging",
          false,
        );
      }
      const seq = this.allocateMailboxSeq(input, admitted.rxNowMs);
      return this.insertPending(input, admitted, seq, "enqueue_offline_pending");
    });
    this.broadcastMailboxUpdated(input.accountId, input.agentId);
    return result;
  }

  /**
   * Agent 在线：在同一个写事务内登记并定序。就绪则直接归属当前连接，由调用方立即派发；
   * 否则入箱等待。不能入箱的指令（审批等）不留任何痕迹，由用户当面重试。
   */
  registerOnlineCommand(
    handle: AgentConnectionHandle,
    input: SubmitMailboxCommandInput,
    leaseMs: number,
  ):
    | { readonly accepted: CommandSubmitResult }
    | { readonly claim: MailboxClaim; readonly entry: ClaimedMailboxEntry } {
    this.assertCurrentConnection(handle);
    const { command } = input;
    const registered = this.writeTx(() => {
      const admission = this.admitCommand(input);
      if ("existing" in admission) return { accepted: admission.existing };
      const { admitted } = admission;
      const mailboxSeq = this.allocateMailboxSeq(input, admitted.rxNowMs);
      const claim = this.newClaim(handle, admitted.rxNowMs, leaseMs);
      const self: MailboxRoute = {
        seq: mailboxSeq,
        conversationId: command.conversationId,
        commandKind: command.kind,
        targetRunId: targetRunIdOf(command),
      };
      const open = this.openMailboxRows(handle.agentId);
      const blocked = mailboxPredecessors(self, open).length > 0;
      const { offlineAllowed, lane } = COMMAND_POLICIES[command.kind];
      if (blocked || freeSlots(open, claim, admitted.rxNowMs)[lane] === 0) {
        if (!offlineAllowed || this.hasUnstagedAttachment(input)) {
          throw blocked
            ? new ProtocolInvariantError(
                "MAILBOX_PREDECESSOR_PENDING",
                `${command.kind} must wait for an earlier command in this conversation to settle`,
                true,
              )
            : new ProtocolInvariantError(
                "MAILBOX_INFLIGHT_FULL",
                `Too many ${lane} commands are in flight for this Agent`,
                true,
              );
        }
        return {
          accepted: this.insertPending(input, admitted, mailboxSeq, "enqueue_online_blocked"),
        };
      }

      const rule = resolveMailboxTransitionRule("preregister_online_claimed", {
        fromStatus: "(new_online)",
        offlineAllowed,
        currentCommandJson: admitted.commandJson,
      });
      if (rule.target === "(deleted)") {
        throw new ProtocolInvariantError("INVALID_MAILBOX_STATE_TRANSITION", "Unexpected delete");
      }
      this.insertCommand(input, admitted, {
        mailboxSeq,
        status: rule.target,
        commandJson: rule.nextCommandJson,
        claim,
      });
      return {
        claim,
        entry: {
          mailboxSeq,
          clientCommandId: input.clientCommandId,
          commandKind: command.kind,
          submittedEventLogId: input.submittedEventLogId,
          dispatchedEventLogId: null,
          createdAtMs: admitted.rxNowMs,
          commandExpiresAtMs: admitted.commandExpiresAtMs,
          payloadSha256: admitted.payloadSha256,
          command,
        },
      };
    });
    if ("accepted" in registered) {
      this.broadcastMailboxUpdated(input.accountId, input.agentId);
    }
    return registered;
  }

  /** 必须在写事务内调用，`authorityEpoch` 才与随后写入的行一致。 */
  private newClaim(handle: AgentConnectionHandle, nowMs: number, leaseMs: number): MailboxClaim {
    const { authority_epoch } = this.controlDb
      .prepare("SELECT authority_epoch FROM agent_registry WHERE agent_id = ?")
      .get(handle.agentId) as { authority_epoch: number };
    return {
      claimId: `claim_${randomUUID()}`,
      connectionGeneration: handle.connectionGeneration,
      authorityEpoch: Number(authority_epoch),
      leaseExpiresAtMs: nowMs + leaseMs,
    };
  }

  /** 尚未结清的指令，按提交顺序。只读路由与租约列，不读正文。 */
  private openMailboxRows(agentId: string): OpenMailboxRow[] {
    const rows = this.controlDb
      .prepare(
        `SELECT mailbox_seq, conversation_id, command_kind, target_run_id, status,
                claim_conn_gen, claim_authority_epoch, claim_expires_at_ms
         FROM mailbox_commands
         WHERE agent_id = ? AND status IN ('pending', 'claimed', 'dispatched_unconfirmed')
         ORDER BY mailbox_seq ASC`,
      )
      .all(agentId) as Record<string, unknown>[];
    return rows.map((r) => ({
      seq: Number(r.mailbox_seq),
      conversationId: String(r.conversation_id),
      commandKind: String(r.command_kind) as CommandKind,
      targetRunId: r.target_run_id === null ? null : String(r.target_run_id),
      status: String(r.status) as OpenMailboxRow["status"],
      connectionGeneration: Number(r.claim_conn_gen ?? 0),
      authorityEpoch: Number(r.claim_authority_epoch ?? 0),
      leaseExpiresAtMs: Number(r.claim_expires_at_ms ?? 0),
    }));
  }

  private assertCurrentConnection(handle: AgentConnectionHandle): void {
    const cur = this.activeAgentRoutes.get(handle.agentId);
    if (!cur || !handle.active || cur.connectionGeneration !== handle.connectionGeneration) {
      throw new ProtocolInvariantError(
        "STALE_CONNECTION_GENERATION",
        `Connection gen ${handle.connectionGeneration} superseded by ${cur?.connectionGeneration ?? "none"}`,
        true,
      );
    }
  }

  listMailboxEntries(
    accountId: string,
    agentId: string,
  ): {
    mailboxSeq: number;
    conversationId: string;
    clientCommandId: string;
    status: "pending" | "claimed" | "rejected";
    rejectCode: string | null;
    rejectMessage: string | null;
    command: MailboxCommand;
  }[] {
    const evalNowMs = this.now();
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
           SET status = ?, command_json = ?, tombstone_expires_at_ms = MAX(tombstone_expires_at_ms, ?), claim_id = NULL,
               claim_expires_at_ms = CASE WHEN ? THEN claim_expires_at_ms END
           WHERE agent_id = ? AND mailbox_seq = ?
             AND status IN ('claimed', 'dispatched_unconfirmed')
             AND claim_id = ? AND claim_conn_gen = ?`,
        )
        .run(
          resolved.target,
          resolved.nextCommandJson,
          nextTombstoneExpiresAtMs,
          // 结果未知的行保留原租约期限：同一连接要等租约到期才再次对账，避免立刻反复重试。
          resolved.target === "dispatched_unconfirmed" ? 1 : 0,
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

  /**
   * 认领当前就绪、且各车道仍有名额的指令。未就绪的行不分配租约，仍可撤回。
   *
   * 认领只写租约：Host 从不在事务内被查询，`dispatched_event_log_id` 也留到真正发送前才登记，
   * 因此认领后从未发出的指令不会被误记为“可能已执行”。
   */
  claimMailboxBatch(
    handle: AgentConnectionHandle,
    leaseMs: number,
  ): { readonly claim: MailboxClaim; readonly entries: readonly ClaimedMailboxEntry[] } {
    this.assertCurrentConnection(handle);
    const nowMs = this.now();
    const { claim, claimedRows } = this.writeTx(() => {
      const claim = this.newClaim(handle, nowMs, leaseMs);
      const open = this.openMailboxRows(handle.agentId);
      const slots = freeSlots(open, claim, nowMs);
      const claimedRows: Record<string, unknown>[] = [];
      for (const row of open) {
        const { lane, offlineAllowed } = COMMAND_POLICIES[row.commandKind];
        if (
          slots[lane] === 0 ||
          (row.status !== "pending" && isLeaseHeld(row, claim, nowMs)) ||
          mailboxPredecessors(row, open).length > 0
        ) {
          continue;
        }
        slots[lane] -= 1;
        const full = this.controlDb
          .prepare("SELECT * FROM mailbox_commands WHERE agent_id = ? AND mailbox_seq = ?")
          .get(handle.agentId, row.seq) as Record<string, unknown>;
        const claimRule = resolveMailboxTransitionRule("claim_open_batch", {
          fromStatus: row.status,
          offlineAllowed,
          currentCommandJson: full.command_json === null ? null : String(full.command_json),
        });
        if (claimRule.target === "(deleted)") {
          throw new ProtocolInvariantError("INVALID_MAILBOX_STATE_TRANSITION", "Unexpected delete");
        }
        this.controlDb
          .prepare(
            `UPDATE mailbox_commands
             SET status = ?, command_json = ?,
                 claim_id = ?, claim_conn_gen = ?, claim_authority_epoch = ?, claim_expires_at_ms = ?
             WHERE agent_id = ? AND mailbox_seq = ?`,
          )
          .run(
            claimRule.target,
            claimRule.nextCommandJson,
            claim.claimId,
            claim.connectionGeneration,
            claim.authorityEpoch,
            claim.leaseExpiresAtMs,
            handle.agentId,
            row.seq,
          );
        claimedRows.push(full);
      }
      return { claim, claimedRows };
    });

    if (claimedRows.length > 0) {
      this.broadcastMailboxUpdated(handle.accountId, handle.agentId);
    }

    return {
      claim,
      entries: claimedRows.map((r) => ({
        mailboxSeq: Number(r.mailbox_seq),
        clientCommandId: String(r.client_command_id),
        commandKind: String(r.command_kind) as CommandKind,
        submittedEventLogId:
          r.submitted_event_log_id === null ? null : String(r.submitted_event_log_id),
        dispatchedEventLogId:
          r.dispatched_event_log_id === null ? null : String(r.dispatched_event_log_id),
        createdAtMs: Number(r.created_at_ms ?? 0),
        commandExpiresAtMs: Number(r.command_expires_at_ms),
        payloadSha256: String(r.payload_sha256 ?? ""),
        command:
          r.command_json === null ? null : (JSON.parse(String(r.command_json)) as MailboxCommand),
      })),
    };
  }

  /** 对账前延长租约。租约已被别的连接接管时抛出 `STALE_MAILBOX_CLAIM`。返回新的到期时间。 */
  renewMailboxClaim(
    handle: AgentConnectionHandle,
    claim: MailboxClaim,
    mailboxSeq: number,
    leaseMs: number,
  ): number {
    const leaseExpiresAtMs = this.now() + leaseMs;
    const { changes } = this.controlDb
      .prepare(
        `UPDATE mailbox_commands SET claim_expires_at_ms = ?
         WHERE agent_id = ? AND mailbox_seq = ? AND status = 'claimed'
           AND claim_id = ? AND claim_conn_gen = ? AND claim_authority_epoch = ?`,
      )
      .run(
        leaseExpiresAtMs,
        handle.agentId,
        mailboxSeq,
        claim.claimId,
        claim.connectionGeneration,
        claim.authorityEpoch,
      );
    if (Number(changes) !== 1) {
      throw new ProtocolInvariantError(
        "STALE_MAILBOX_CLAIM",
        `Claim ${claim.claimId} no longer owns mailboxSeq=${mailboxSeq}`,
        true,
      );
    }
    return leaseExpiresAtMs;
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
    this.assertCurrentConnection(handle);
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

  broadcastMailboxUpdated(accountId: string, agentId: string): void {
    for (const dev of this.readableDevices(accountId)) {
      dev.onFrame({ type: "MAILBOX_UPDATED", agentId });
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

  private reconcileSubscribersAgainstHeadPts(handle: AgentConnectionHandle): void {
    for (const dev of this.readableDevices(handle.accountId)) {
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

  connectAgent(input: {
    agentId: string;
    accountId: string;
    eventLogId: string;
    headPts: number;
    hasPendingApprovals: boolean;
  }): AgentConnectionHandle {
    assertRoutingIdentifierBounds("accountId", input.accountId);
    assertRoutingIdentifierBounds("agentId", input.agentId);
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

    const handle: AgentConnectionHandle = {
      agentId: input.agentId,
      accountId: input.accountId,
      connectionGeneration: nextGen,
      eventLogId: input.eventLogId,
      headPts: input.headPts,
      active: true,
    };
    this.activeAgentRoutes.set(input.agentId, handle);
    this.syncActiveApprovalState(input.accountId, input.agentId, input.hasPendingApprovals);
    this.reconcileSubscribersAgainstHeadPts(handle);
    return handle;
  }

  disconnectAgent(agentId: string, connectionGeneration: number): void {
    const cur = this.activeAgentRoutes.get(agentId);
    if (cur && cur.connectionGeneration === connectionGeneration) {
      cur.active = false;
      this.syncActiveApprovalState(cur.accountId, agentId, false);
      this.activeAgentRoutes.delete(agentId);
    }
  }

  onCommittedBatch(input: {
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
    cur.eventLogId = input.eventLogId;
    cur.headPts = input.batch.pts;
    this.syncActiveApprovalState(input.accountId, input.agentId, input.hasPendingApprovals);
    this.fanoutBatchToNorthbound({
      agentId: input.agentId,
      accountId: input.accountId,
      eventLogId: input.eventLogId,
      prevPts: input.prevPts,
      batch: input.batch,
    });
  }

  onPushSignals(signals: readonly PushSignal[]): void {
    for (const sig of signals) {
      this.evaluateAndDispatchPush(sig);
    }
  }

  disconnectDevice(session: ConnectedDeviceSession): void {
    this.deviceConnections.delete(session);
  }

  connectDevice(session: Omit<ConnectedDeviceSession, "syncWaitByAgent">): ConnectedDeviceSession {
    const full: ConnectedDeviceSession = {
      ...session,
      syncWaitByAgent: new Map(),
    };
    this.deviceConnections.add(full);
    return full;
  }

  issueWsTicket(input: {
    principal: ClientPrincipal;
    deviceId: string;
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
    // 票据不能比换取它的凭证活得更久。
    const expiresAtMs = Math.min(input.nowMs + ttlMs, input.principal.expiresAtMs);
    this.redisWsTickets.set(ticket, {
      principal: input.principal,
      deviceId: input.deviceId,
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
      accountId: grant.principal.accountId,
      platform: input.platform,
      foreground: input.foreground ?? true,
      focusedKey: input.focusedKey ?? null,
      authorization: grant.principal,
      onFrame: input.onFrame,
    });
  }

  /** 推送与 RPC 读取受同一个权限约束。 */
  private readableDevices(accountId: string): ConnectedDeviceSession[] {
    return [...this.deviceConnections].filter(
      (dev) => dev.accountId === accountId && dev.authorization.scopes.has("agent.read"),
    );
  }

  /** 记录这条连接已同步到的位置，下一批可以直接推送。 */
  markSynced(
    session: ConnectedDeviceSession,
    agentId: string,
    eventLogId: string,
    ackedPts: number,
  ): void {
    session.syncWaitByAgent.set(agentId, { syncWait: true, eventLogId, ackedPts });
  }

  private fanoutBatchToNorthbound(input: {
    agentId: string;
    accountId: string;
    eventLogId: string;
    prevPts: number;
    batch: PtsCommitBatch;
  }): void {
    for (const dev of this.readableDevices(input.accountId)) {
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

    const evalNowMs = this.now();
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
      const isForeground = onlineAccountDevices.some(
        (d) => d.deviceId === target.deviceId && d.foreground,
      );
      if (isForeground && signal.priority === "normal_completion") {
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
