/**
 * 本地发件箱的落盘部分：`local_pending_commands` 的唯一读写方（规范 §7.4）。
 *
 * 指令先写进这里，才算被 SDK 接下；得到网关的持久受理或终态答复后才删除。何时发送由 `outbox.ts` 决定，
 * 这里只负责保存，以及回答“这条指令已经等了多久”。
 */
import {
  COMMAND_POLICIES,
  PROTOCOL_LIMITS,
  ProtocolInvariantError,
  assertRoutingIdentifierBounds,
  computeCommandExecutionBudget,
  computeCommandPayloadSha256,
  targetRunIdOf,
  utf8ByteLength,
  type CommandKind,
  type MailboxCommand,
  type MailboxRoute,
} from "@starlink/gateway-contracts";
import type { SqliteDatabase } from "./host.ts";

export interface OutboxEntry extends MailboxRoute {
  readonly agentId: string;
  readonly clientCommandId: string;
  readonly command: MailboxCommand;
  /** 用户操作时看到的日志代次，之后的同步不会改写它。 */
  readonly originEventLogId: string | null;
  /** 至少发出过一次，网关可能已经受理；此后只有网关能回答它的结果，本机不能再撤回。 */
  readonly attempted: boolean;
  /** 不会再发送的原因；仍在等待发送时为 null。 */
  readonly rejection: { readonly code: string; readonly message: string } | null;
  readonly enqueuedBootId: string;
  readonly enqueuedMonotonicMs: number | null;
  readonly enqueuedWallClockMs: number;
  readonly enqueuedServerClockMs: number | null;
}

export type OutboxAge =
  | { readonly kind: "sendable"; readonly clientElapsedMs: number }
  | { readonly kind: "expired" }
  /** 时钟证据不足以判断是否过期。 */
  | { readonly kind: "unprovable" };

export interface OutboxClock {
  /** 同一个值代表单调时钟连续；重启后必须不同。 */
  readonly bootId: string;
  readonly monotonicMs: () => number;
  readonly wallMs: () => number;
  /** 按最近一次权威应答推算的服务端时刻；本次启动还没有得到过应答时为 null。 */
  readonly serverMs: () => number | null;
  readonly maxUncertaintyMs: number;
}

export class OutboxStore {
  private readonly db: SqliteDatabase;
  private readonly accountId: string;
  private readonly clock: OutboxClock;

  constructor(opts: {
    readonly db: SqliteDatabase;
    readonly accountId: string;
    readonly clock: OutboxClock;
  }) {
    this.db = opts.db;
    this.accountId = opts.accountId;
    this.clock = opts.clock;
  }

  /**
   * 写入一条指令。同一 ID、同一内容重复提交时返回已有的那条；已被拒绝的则作为新的一次提交重新排队，
   * 但仍记得它发出过：之前的请求可能迟到，重新提交不会让它变回“从未发出”。
   */
  enqueue(input: {
    readonly agentId: string;
    readonly clientCommandId: string;
    readonly command: MailboxCommand;
    readonly originEventLogId: string | null;
  }): OutboxEntry {
    const { agentId, clientCommandId, command } = input;
    const payloadJson = JSON.stringify(command);
    this.assertAdmissible(agentId, clientCommandId, command, payloadJson);

    const existing = this.find(clientCommandId);
    if (existing) {
      if (
        existing.agentId !== agentId ||
        computeCommandPayloadSha256(existing.command) !== computeCommandPayloadSha256(command)
      ) {
        throw new ProtocolInvariantError(
          "COMMAND_ID_PAYLOAD_MISMATCH",
          `ClientCommandId ${clientCommandId} reused with mutated semantic payload`,
          false,
        );
      }
      if (existing.rejection === null) return existing;
      this.remove(existing.seq);
    }

    this.db
      .prepare(
        `INSERT INTO local_pending_commands
         (account_id, agent_id, client_command_id, conversation_id, command_kind, origin_event_log_id, enqueued_boot_id, enqueued_monotonic_ms, enqueued_wall_clock_ms, enqueued_server_clock_ms, payload_json, attempted, status)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'queued')`,
      )
      .run(
        this.accountId,
        agentId,
        clientCommandId,
        command.conversationId,
        command.kind,
        input.originEventLogId,
        this.clock.bootId,
        this.clock.monotonicMs(),
        this.clock.wallMs(),
        this.clock.serverMs(),
        payloadJson,
        existing?.attempted ? 1 : 0,
      );
    return this.find(clientCommandId)!;
  }

  private assertAdmissible(
    agentId: string,
    clientCommandId: string,
    command: MailboxCommand,
    payloadJson: string,
  ): void {
    if (!COMMAND_POLICIES[command.kind].offlineAllowed) {
      throw new ProtocolInvariantError(
        "OFFLINE_COMMAND_KIND_FORBIDDEN",
        `${command.kind} cannot enter local offline outbox`,
        false,
      );
    }
    assertRoutingIdentifierBounds("accountId", this.accountId);
    assertRoutingIdentifierBounds("agentId", agentId);
    assertRoutingIdentifierBounds("clientCommandId", clientCommandId);
    assertRoutingIdentifierBounds("conversationId", command.conversationId);
    if (command.kind === "turn.submit") {
      assertRoutingIdentifierBounds("runId", command.runId, PROTOCOL_LIMITS.MAX_RUN_ID_BYTES);
      assertRoutingIdentifierBounds("userItemId", command.userItemId);
      assertRoutingIdentifierBounds("assistantItemId", command.assistantItemId);
    } else if (command.kind === "turn.interrupt") {
      assertRoutingIdentifierBounds("runId", command.runId, PROTOCOL_LIMITS.MAX_RUN_ID_BYTES);
    } else if (command.kind === "conversation.create" && command.providerInstanceId !== undefined) {
      assertRoutingIdentifierBounds("providerInstanceId", command.providerInstanceId);
    }
    if (utf8ByteLength(payloadJson) > PROTOCOL_LIMITS.MAILBOX_MAX_COMMAND_BYTES) {
      throw new ProtocolInvariantError("MAILBOX_COMMAND_TOO_LARGE", "Exceeds 16KiB", false);
    }
  }

  /** 全部记录，按提交顺序。 */
  list(): OutboxEntry[] {
    return (
      this.db
        .prepare("SELECT * FROM local_pending_commands WHERE account_id = ? ORDER BY seq ASC")
        .all(this.accountId) as Record<string, unknown>[]
    ).map(toEntry);
  }

  find(clientCommandId: string): OutboxEntry | undefined {
    const row = this.db
      .prepare("SELECT * FROM local_pending_commands WHERE account_id = ? AND client_command_id = ?")
      .get(this.accountId, clientCommandId) as Record<string, unknown> | undefined;
    return row && toEntry(row);
  }

  /** 必须在发出之前写入：进程随后崩溃时，才知道它可能已经到过网关。 */
  markAttempted(seq: number): void {
    this.db.prepare("UPDATE local_pending_commands SET attempted = 1 WHERE seq = ?").run(seq);
  }

  reject(seq: number, code: string, message: string): void {
    this.db
      .prepare(
        "UPDATE local_pending_commands SET status = 'rejected', reject_code = ?, reject_message = ? WHERE seq = ?",
      )
      .run(code, message, seq);
  }

  remove(seq: number): void {
    this.db.prepare("DELETE FROM local_pending_commands WHERE seq = ?").run(seq);
  }

  age(entry: OutboxEntry): OutboxAge {
    const policy = COMMAND_POLICIES[entry.commandKind];
    if (!policy.offlineAllowed) return { kind: "expired" };
    const sameBoot = entry.enqueuedBootId === this.clock.bootId;
    const elapsedMs = sameBoot ? this.elapsedThisBootMs(entry) : this.elapsedAcrossBootsMs(entry);
    // 重启后无法证明短效的停止还在时限内，一律按过期处理。
    const lapsed =
      (!sameBoot && policy.scope === "runAttempt") ||
      (elapsedMs !== null && computeCommandExecutionBudget(policy, 0, elapsedMs).isExpired);
    if (lapsed) {
      // 发出过的不能由本地宣布“没有执行”。带着超限的耗时再问一次：网关收到过就给出真实结果，否则答复已过期。
      return entry.attempted
        ? { kind: "sendable", clientElapsedMs: Math.max(elapsedMs ?? 0, policy.ttlMs + 1) }
        : { kind: "expired" };
    }
    return elapsedMs === null
      ? { kind: "unprovable" }
      : { kind: "sendable", clientElapsedMs: elapsedMs };
  }

  private elapsedThisBootMs(entry: OutboxEntry): number | null {
    if (entry.enqueuedMonotonicMs === null) return null;
    const elapsedMs = this.clock.monotonicMs() - entry.enqueuedMonotonicMs;
    return elapsedMs >= 0 ? elapsedMs : null;
  }

  /**
   * 跨重启只能比较墙钟与服务端时刻。取所有可比证据中最大的年龄，被拨慢的设备时钟因此不能延长时限；
   * 负的差值说明时钟被回拨，不作为证据，也绝不截断为 0（T100、T103、T111）。
   */
  private elapsedAcrossBootsMs(entry: OutboxEntry): number | null {
    const policy = COMMAND_POLICIES[entry.commandKind];
    const serverNowMs = this.clock.serverMs();
    const { enqueuedWallClockMs: wallMs, enqueuedServerClockMs: serverMs } = entry;
    const anchored = serverNowMs !== null && serverMs !== null ? serverNowMs - serverMs : -1;
    const ages = [
      anchored,
      ...(wallMs > 0 ? [this.clock.wallMs() - wallMs] : []),
      ...(wallMs > 0 && serverNowMs !== null ? [serverNowMs - wallMs] : []),
    ].filter((ms) => ms >= 0);
    if (ages.length === 0) return null;
    const ageMs = Math.max(...ages);
    const straddlesTtl =
      policy.offlineAllowed &&
      ageMs <= policy.ttlMs &&
      ageMs + this.clock.maxUncertaintyMs > policy.ttlMs;
    return anchored < 0 && straddlesTtl ? null : ageMs;
  }
}

const nullableNumber = (value: unknown): number | null =>
  value === null || value === undefined ? null : Number(value);

function toEntry(row: Record<string, unknown>): OutboxEntry {
  const command = JSON.parse(String(row.payload_json)) as MailboxCommand;
  return {
    seq: Number(row.seq),
    agentId: String(row.agent_id),
    clientCommandId: String(row.client_command_id),
    conversationId: String(row.conversation_id),
    commandKind: String(row.command_kind) as CommandKind,
    targetRunId: targetRunIdOf(command),
    command,
    originEventLogId: row.origin_event_log_id === null ? null : String(row.origin_event_log_id),
    attempted: Number(row.attempted) === 1,
    rejection:
      row.status === "queued"
        ? null
        : { code: String(row.reject_code ?? ""), message: String(row.reject_message ?? "") },
    enqueuedBootId: String(row.enqueued_boot_id),
    enqueuedMonotonicMs: nullableNumber(row.enqueued_monotonic_ms),
    enqueuedWallClockMs: Number(row.enqueued_wall_clock_ms),
    enqueuedServerClockMs: nullableNumber(row.enqueued_server_clock_ms),
  };
}
