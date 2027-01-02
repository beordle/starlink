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
  type ClientScope,
  type CommandSubmitResult,
  type MailboxCommandOutcomeView,
  type MailboxLane,
  type MailboxRoute,
} from "@starlink/gateway-contracts";
import { AgentRegistry } from "./agentRegistry.ts";
import { CloudAgents } from "./cloudAgents.ts";
import { ControlStore } from "./controlStore.ts";
import { MachineBindings } from "./machineBindings.ts";
import { MachinePresence } from "./machinePresence.ts";
import type { MailboxCipher, MailboxEnvelopeAad } from "./mailboxCipher.ts";
import { MailboxReadiness, type OpenMailboxRow } from "./mailboxReadiness.ts";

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

/** 每台 Agent 各车道同时在途的指令上限。`control` 是停止与审批的专用名额，`ordered` 不得占用。 */
export type MailboxLaneSlots = Readonly<Record<MailboxLane, number>>;

const DEFAULT_LANE_SLOTS: MailboxLaneSlots = {
  ordered: PROTOCOL_LIMITS.MAILBOX_ORDERED_INFLIGHT_MAX,
  control: PROTOCOL_LIMITS.MAILBOX_CONTROL_INFLIGHT_RESERVED,
};

/** 各车道剩余的在途名额。`ordered` 全部卡住时，停止与审批仍能发出。 */
function freeSlots(
  limits: MailboxLaneSlots,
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
    ordered: Math.max(0, limits.ordered - inFlight("ordered")),
    control: Math.max(0, limits.control - inFlight("control")),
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
  private readonly store: ControlStore;
  readonly registry: AgentRegistry;
  readonly machineBindings: MachineBindings;
  readonly machinePresence: MachinePresence;
  readonly cloudAgents: CloudAgents;
  private readonly mailbox: MailboxReadiness;
  private readonly activeAgentRoutes = new Map<string, AgentConnectionHandle>();
  private readonly deviceConnections = new Set<ConnectedDeviceSession>();
  private readonly registeredPushDevices = new Map<
    string,
    { deviceId: string; accountId: string; platform: "ios" | "android" }[]
  >();
  public readonly sentSystemPushes: SystemPushDelivery[] = [];
  private readonly dispatchedPushDedupe = new Set<string>();
  public readonly activeTunnelStreams = new Map<string, Set<number>>();
  private readonly previewTickets = new Map<
    string,
    { accountId: string; agentId: string; expiresAtMs: number }
  >();
  private wsTicketSeq = 0;
  public readonly publishShedder = new PublishShedder();
  private readonly activeApprovalAgentsByAccount = new Map<string, Set<string>>();
  private readonly now: () => number;
  private readonly laneSlots: MailboxLaneSlots;
  private readonly mailboxCipher: MailboxCipher | null;

  constructor(
    controlDb: DatabaseSync,
    opts: {
      readonly now: () => number;
      readonly previousLeaseMs?: number;
      readonly laneSlots?: MailboxLaneSlots;
      /** 规范 §6.5 信箱正文静态加密器；提供后 `command_json` 落盘只存密文信封。 */
      readonly mailboxCipher?: MailboxCipher;
    },
  ) {
    this.controlDb = controlDb;
    // 多 Pod 共享同一 SQLite WAL 控制库时，必须配置忙等超时避免并发 BEGIN IMMEDIATE 立即触发 SQLITE_BUSY
    this.controlDb.exec("PRAGMA busy_timeout = 5000;");
    this.store = new ControlStore(this.controlDb);
    this.now = opts.now;
    this.laneSlots = opts.laneSlots ?? DEFAULT_LANE_SLOTS;
    this.mailboxCipher = opts.mailboxCipher ?? null;
    this.initControlSchema();
    this.registry = new AgentRegistry(this.store, { previousLeaseMs: opts.previousLeaseMs });
    this.machineBindings = new MachineBindings(this.store, this.registry);
    this.machinePresence = new MachinePresence(this.store);
    this.mailbox = new MailboxReadiness(this.controlDb, this.machinePresence);
    this.cloudAgents = new CloudAgents(this.store, this.registry, this.mailbox);
  }

  private encodeStoredCommandJson(commandJson: string | null, aad: MailboxEnvelopeAad): string | null {
    if (commandJson === null) return null;
    return this.mailboxCipher ? this.mailboxCipher.encrypt(commandJson, aad) : commandJson;
  }

  private decodeStoredCommandJson(stored: string, aad: MailboxEnvelopeAad): MailboxCommand {
    const plaintext = this.mailboxCipher ? this.mailboxCipher.decrypt(stored, aad) : stored;
    return JSON.parse(plaintext) as MailboxCommand;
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
      if (existingVersion > 0 && existingVersion < 411) {
        // 411：旧的登记行都来自自报身份，没有凭证，不可信，一律停用，宿主机须重新登记（规范 §6.6）。
        this.controlDb.exec(`
          ALTER TABLE agent_registry ADD COLUMN active_credential_id TEXT;
          ALTER TABLE agent_registry ADD COLUMN display_name TEXT;
          ALTER TABLE agent_registry DROP COLUMN lease_expires_at_ms;
          UPDATE agent_registry SET revoked = 1, lease_holder_id = NULL;
        `);
      }
      if (existingVersion === 411) {
        // 412：凭证来源增加 'launch'。SQLite 不能修改 CHECK，只能重建表。
        this.controlDb.exec("ALTER TABLE agent_credentials RENAME TO agent_credentials_411");
      }
      if (existingVersion > 0 && existingVersion < 413) {
        // 413：连接代次由数据库逐次签发。原先预留的上限不小于任何已签发的代次，直接沿用即可保证不回退。
        this.controlDb.exec(
          "ALTER TABLE agent_registry RENAME COLUMN allocated_gen_ceiling TO connection_generation",
        );
      }
      if (existingVersion === 415) {
        // 416：用户解绑的时间。此前解绑的没有记录，它们的数据因此不会被自动删除。
        this.controlDb.exec("ALTER TABLE cloud_agents ADD COLUMN unbound_at_ms INTEGER");
      }
      if (existingVersion >= 415 && existingVersion < 417) {
        // 417：机器直连地址随在席记录落盘，使多 Pod 网关任意副本都能下发直连地址（同时新增 ws_tickets 表）。
        const cols = this.controlDb
          .prepare("PRAGMA table_info(machine_presence)")
          .all() as { readonly name: string }[];
        if (!cols.some((c) => c.name === "direct_url")) {
          this.controlDb.exec("ALTER TABLE machine_presence ADD COLUMN direct_url TEXT");
        }
      }
      this.controlDb.exec(GATEWAY_CONTROL_SCHEMA_SQL);
      if (existingVersion === 411) {
        this.controlDb.exec(`
          INSERT INTO agent_credentials SELECT * FROM agent_credentials_411;
          DROP TABLE agent_credentials_411;
        `);
      }
      this.controlDb.exec(`PRAGMA user_version = ${GATEWAY_CONTROL_SCHEMA_VERSION}`);
      this.controlDb.exec("COMMIT");
    } catch (err) {
      this.controlDb.exec("ROLLBACK");
      throw err;
    }
  }

  /** 为假说明更新的网关已迁移控制库：本副本再也写不进去，应当让出全部连接。 */
  isSchemaCurrent(): boolean {
    return this.store.isCurrent();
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

    this.registry.requireUsable(input.accountId, input.agentId);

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
        this.encodeStoredCommandJson(row.commandJson, {
          accountId: input.accountId,
          agentId: input.agentId,
          clientCommandId: input.clientCommandId,
        }),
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
    const result = this.store.writeTx((): CommandSubmitResult => {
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
    const { command } = input;
    const registered = this.store.writeTx(() => {
      const admission = this.admitCommand(input);
      if ("existing" in admission) return { accepted: admission.existing };
      this.assertCurrentConnection(handle);
      const { admitted } = admission;
      const mailboxSeq = this.allocateMailboxSeq(input, admitted.rxNowMs);
      const claim = this.newClaim(handle, admitted.rxNowMs, leaseMs);
      const self: MailboxRoute = {
        seq: mailboxSeq,
        conversationId: command.conversationId,
        commandKind: command.kind,
        targetRunId: targetRunIdOf(command),
      };
      const open = this.mailbox.open(handle.agentId, admitted.rxNowMs);
      const blocked = mailboxPredecessors(self, open.rows).length > 0;
      const awaitsMachine = open.awaitsMachine({
        ...self,
        status: "pending",
        commandExpiresAtMs: admitted.commandExpiresAtMs,
      });
      const { offlineAllowed, lane } = COMMAND_POLICIES[command.kind];
      if (
        blocked ||
        awaitsMachine ||
        freeSlots(this.laneSlots, open.rows, claim, admitted.rxNowMs)[lane] === 0
      ) {
        if (!offlineAllowed || this.hasUnstagedAttachment(input)) {
          throw blocked
            ? new ProtocolInvariantError(
                "MAILBOX_PREDECESSOR_PENDING",
                `${command.kind} must wait for an earlier command in this conversation to settle`,
                true,
              )
            : awaitsMachine
              ? new ProtocolInvariantError(
                  "MACHINE_OFFLINE",
                  "The machine is offline, and local attachments cannot wait in the mailbox",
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

  /** 必须在写事务内调用：别的副本随时可能接管这台 Agent，本进程的记忆不能作为依据。 */
  private assertCurrentConnection(handle: AgentConnectionHandle): void {
    if (!handle.active || !this.registry.isCurrentConnection(handle)) {
      throw new ProtocolInvariantError(
        "STALE_CONNECTION_GENERATION",
        `Connection gen ${handle.connectionGeneration} is no longer current`,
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
      command: this.decodeStoredCommandJson(String(r.command_json), {
        accountId: String(r.account_id),
        agentId: String(r.agent_id),
        clientCommandId: String(r.client_command_id),
      }),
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
    this.store.beginWrite();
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
    this.store.beginWrite();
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
    onlyClientCommandId?: string,
  ): { readonly claim: MailboxClaim; readonly entries: readonly ClaimedMailboxEntry[] } {
    const nowMs = this.now();
    const { claim, claimedRows } = this.store.writeTx(() => {
      this.assertCurrentConnection(handle);
      const claim = this.newClaim(handle, nowMs, leaseMs);
      const open = this.mailbox.open(handle.agentId, nowMs);
      const slots = freeSlots(this.laneSlots, open.rows, claim, nowMs);
      const claimedRows: Record<string, unknown>[] = [];
      for (const row of open.rows) {
        const { lane, offlineAllowed } = COMMAND_POLICIES[row.commandKind];
        if (
          slots[lane] === 0 ||
          (row.status !== "pending" && isLeaseHeld(row, claim, nowMs)) ||
          !open.isReady(row)
        ) {
          continue;
        }
        const full = this.controlDb
          .prepare("SELECT * FROM mailbox_commands WHERE agent_id = ? AND mailbox_seq = ?")
          .get(handle.agentId, row.seq) as Record<string, unknown>;
        if (
          onlyClientCommandId !== undefined &&
          String(full.client_command_id) !== onlyClientCommandId
        ) {
          continue;
        }
        slots[lane] -= 1;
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
          r.command_json === null
            ? null
            : this.decodeStoredCommandJson(String(r.command_json), {
                accountId: String(r.account_id),
                agentId: String(r.agent_id),
                clientCommandId: String(r.client_command_id),
              }),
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
    const { changes } = this.store.writeTx(() =>
      this.controlDb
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
        ),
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
  ): {
    dispatchedEventLogId: string;
    liveHostEventLogId: string;
    /** 停止所针对的时间线；其他指令为 null。 */
    targetEventLogId: string | null;
  } {
    const liveHostEventLogId = handle.eventLogId;
    this.store.beginWrite();
    try {
      this.assertCurrentConnection(handle);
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
          `SELECT dispatched_event_log_id, submitted_event_log_id, command_kind
           FROM mailbox_commands WHERE agent_id = ? AND mailbox_seq = ?`,
        )
        .get(handle.agentId, input.mailboxSeq) as {
        dispatched_event_log_id: string;
        submitted_event_log_id: string | null;
        command_kind: CommandKind;
      };
      const targetEventLogId =
        row.command_kind !== "turn.interrupt"
          ? null
          : this.wasTargetSubmittedOn(handle, input.mailboxSeq, liveHostEventLogId)
            ? liveHostEventLogId
            : row.submitted_event_log_id;
      this.controlDb.exec("COMMIT");
      return {
        dispatchedEventLogId: row.dispatched_event_log_id,
        liveHostEventLogId,
        targetEventLogId,
      };
    } catch (err) {
      this.controlDb.exec("ROLLBACK");
      throw err;
    }
  }

  /**
   * 停止要停的任务，是否由信箱里排在它之前的提交首次送到这条时间线上。若是，要停的就是当前这个任务，
   * 不必依赖用户的视图：客户端可能从未同步过，提交也可能在灾备恢复之后才送达（`specs/recovery.qnt`）。
   */
  private wasTargetSubmittedOn(
    handle: AgentConnectionHandle,
    stopSeq: number,
    eventLogId: string,
  ): boolean {
    return (
      this.controlDb
        .prepare(
          `SELECT 1 FROM mailbox_commands stop
           JOIN mailbox_commands submit
             ON submit.agent_id = stop.agent_id
            AND submit.conversation_id = stop.conversation_id
            AND submit.target_run_id = stop.target_run_id
            AND submit.command_kind = 'turn.submit'
            AND submit.mailbox_seq < stop.mailbox_seq
           WHERE stop.agent_id = ? AND stop.mailbox_seq = ? AND submit.dispatched_event_log_id = ?`,
        )
        .get(handle.agentId, stopSeq, eventLogId) !== undefined
    );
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
    if (/[\x00-\x1f\x7f]/.test(pathOnly)) return null;
    let decoded: string;
    try {
      decoded = decodeURIComponent(pathOnly);
    } catch {
      return null;
    }
    // 拒绝控制字符、空字节、反斜杠以及双重编码的路径分隔符/点段/CRLF。
    if (
      /[\x00-\x1f\x7f\\]/.test(decoded) ||
      /%(?:00|0d|0a|2e|2f|5c)/i.test(decoded)
    ) {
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
    this.store.beginWrite();
    let purgedCount = 0;
    let disconnectRevoked: () => void;
    let announceUnbound: () => void;
    try {
      disconnectRevoked = this.registry.revokeInTx(agentId, this.now());
      this.cloudAgents.recordUnboundInTx(agentId, this.now());
      announceUnbound = this.machineBindings.removeAllInTx(agentId);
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
    disconnectRevoked();
    announceUnbound();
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

  /** 让 `registry.openConnection` 授予的连接在本副本上生效。 */
  connectAgent(input: {
    agentId: string;
    accountId: string;
    connectionGeneration: number;
    eventLogId: string;
    headPts: number;
    hasPendingApprovals: boolean;
  }): AgentConnectionHandle {
    const old = this.activeAgentRoutes.get(input.agentId);
    if (old) {
      old.active = false;
    }

    const handle: AgentConnectionHandle = {
      agentId: input.agentId,
      accountId: input.accountId,
      connectionGeneration: input.connectionGeneration,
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
    maxActiveTickets?: number;
  }): { ticket: string; expiresAtMs: number } {
    const ttlMs = input.ttlMs ?? PROTOCOL_LIMITS.WS_TICKET_TTL_MS;
    const maxActiveTickets = input.maxActiveTickets ?? 10_000;
    const entropyHex = randomBytes(16).toString("hex");
    const ticket = `wst_${++this.wsTicketSeq}_${entropyHex}`;
    // 票据不能比换取它的凭证活得更久。
    const expiresAtMs = Math.min(input.nowMs + ttlMs, input.principal.expiresAtMs);
    const scopesJson = JSON.stringify([...input.principal.scopes]);
    this.store.writeTx(() => {
      this.controlDb
        .prepare("DELETE FROM ws_tickets WHERE expires_at_ms < ?")
        .run(input.nowMs);
      const { count } = this.controlDb
        .prepare("SELECT COUNT(*) AS count FROM ws_tickets")
        .get() as { count: number };
      if (Number(count) >= maxActiveTickets) {
        throw new ProtocolInvariantError(
          "TOO_MANY_REQUESTS",
          "Active wsTicket table is at capacity; try again shortly",
          true,
        );
      }
      this.controlDb
        .prepare(
          `INSERT INTO ws_tickets (
             ticket, account_id, verified_email, scopes_json, principal_expires_at_ms, device_id, expires_at_ms
           ) VALUES (?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          ticket,
          input.principal.accountId,
          input.principal.verifiedEmail ?? null,
          scopesJson,
          input.principal.expiresAtMs,
          input.deviceId,
          expiresAtMs,
        );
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
    const row = this.store.writeTx(() => {
      const found = this.controlDb
        .prepare(
          `SELECT account_id, verified_email, scopes_json, principal_expires_at_ms, device_id, expires_at_ms
             FROM ws_tickets
            WHERE ticket = ?`,
        )
        .get(input.ticket) as
        | {
            account_id: string;
            verified_email: string | null;
            scopes_json: string;
            principal_expires_at_ms: number;
            device_id: string;
            expires_at_ms: number;
          }
        | undefined;
      if (found) {
        this.controlDb.prepare("DELETE FROM ws_tickets WHERE ticket = ?").run(input.ticket);
      }
      return found;
    });
    if (!row) {
      throw new ProtocolInvariantError(
        "WS_TICKET_INVALID_OR_REPLAYED",
        "401 Unauthorized: wsTicket missing or already consumed",
        false,
      );
    }
    if (input.nowMs > Number(row.expires_at_ms)) {
      throw new ProtocolInvariantError(
        "WS_TICKET_EXPIRED",
        "401 Unauthorized: wsTicket expired (>10s)",
        false,
      );
    }
    const scopes = new Set<ClientScope>(JSON.parse(row.scopes_json) as ClientScope[]);
    const principal: ClientPrincipal = {
      accountId: row.account_id,
      verifiedEmail: row.verified_email ?? undefined,
      scopes,
      expiresAtMs: Number(row.principal_expires_at_ms),
    };
    return this.connectDevice({
      deviceId: row.device_id,
      accountId: principal.accountId,
      platform: input.platform,
      foreground: input.foreground ?? true,
      focusedKey: input.focusedKey ?? null,
      authorization: principal,
      onFrame: input.onFrame,
    });
  }

  /** 推送与 RPC 读取受同一个权限约束。 */
  private readableDevices(accountId: string): ConnectedDeviceSession[] {
    return [...this.deviceConnections].filter(
      (dev) => dev.accountId === accountId && dev.authorization.scopes.has("agent.read"),
    );
  }

  /** 记录这条连接已同步到的位置，下一批可以直接推送。限制单连接记录数防止无界键膨胀。 */
  markSynced(
    session: ConnectedDeviceSession,
    agentId: string,
    eventLogId: string,
    ackedPts: number,
  ): void {
    const MAX_SYNC_WAIT_AGENTS_PER_SESSION = 1_024;
    if (!session.syncWaitByAgent.has(agentId) && session.syncWaitByAgent.size >= MAX_SYNC_WAIT_AGENTS_PER_SESSION) {
      const oldest = session.syncWaitByAgent.keys().next().value;
      if (oldest !== undefined) session.syncWaitByAgent.delete(oldest);
    }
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

  private recordDispatchedPushId(pushId: string): void {
    const MAX_PUSH_DEDUPE_ENTRIES = 50_000;
    this.dispatchedPushDedupe.add(pushId);
    if (this.dispatchedPushDedupe.size > MAX_PUSH_DEDUPE_ENTRIES) {
      const oldest = this.dispatchedPushDedupe.values().next().value;
      if (oldest !== undefined) this.dispatchedPushDedupe.delete(oldest);
    }
  }

  private evaluateAndDispatchPush(signal: PushSignal): void {
    const MAX_SENT_SYSTEM_PUSHES = 10_000;
    if (this.dispatchedPushDedupe.has(signal.pushId)) return;
    const focusKey = `${signal.agentId}:${signal.conversationId}`;
    const onlineAccountDevices = [...this.deviceConnections].filter(
      (d) => d.accountId === signal.accountId,
    );

    const anyDeviceActivelyViewingConversation = onlineAccountDevices.some(
      (d) => d.foreground && d.focusedKey === focusKey,
    );
    if (anyDeviceActivelyViewingConversation) {
      this.recordDispatchedPushId(signal.pushId);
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
      if (this.sentSystemPushes.length > MAX_SENT_SYSTEM_PUSHES) {
        this.sentSystemPushes.splice(0, this.sentSystemPushes.length - MAX_SENT_SYSTEM_PUSHES);
      }
    }
    this.recordDispatchedPushId(signal.pushId);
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
