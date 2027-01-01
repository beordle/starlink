/**
 * 信箱里哪些指令现在可以派发，以及是否值得为它们唤醒大脑（规范 §6.2 第 3 条、§6.7 第 5 点）。
 * 两个判断共用同一份定序与机器在线规则，因此不会一个认为该做、另一个认为不必醒。
 */
import type { DatabaseSync } from "node:sqlite";

import { mailboxPredecessors, type CommandKind, type MailboxRoute } from "@starlink/gateway-contracts";

import type { MachinePresence } from "./machinePresence.ts";

/** 信箱中尚未结清的一行，只含定序与租约所需的列。 */
export interface OpenMailboxRow extends MailboxRoute {
  readonly status: "pending" | "claimed" | "dispatched_unconfirmed";
  readonly connectionGeneration: number;
  readonly authorityEpoch: number;
  readonly leaseExpiresAtMs: number;
  readonly commandExpiresAtMs: number;
}

/** 一台 Agent 在某一时刻的信箱。须与随后的写入一致时，在同一个写事务内取得。 */
export interface OpenMailbox {
  readonly rows: readonly OpenMailboxRow[];
  /**
   * 任务要在机器上执行，机器不在线就留在信箱，仍可撤回。已经发出过的不受影响：结果未知，
   * 只有大脑能回答。过期的也不受影响：大脑收下后只记一条过期提示。
   */
  readonly awaitsMachine: (
    row: Pick<OpenMailboxRow, "status" | "commandKind" | "commandExpiresAtMs">,
  ) => boolean;
  readonly isReady: (row: OpenMailboxRow) => boolean;
  /** 值得为之启动大脑：有指令不是在等机器，也不是可以等到下次顺便处理。 */
  readonly needsHost: () => boolean;
}

/** 只影响未读数，各客户端本地已经更新；大脑休眠时不为它单独唤醒。 */
const canWaitForNextWake = (row: OpenMailboxRow): boolean =>
  row.commandKind === "conversation.markRead";

export class MailboxReadiness {
  private readonly db: DatabaseSync;
  private readonly presence: MachinePresence;

  constructor(db: DatabaseSync, presence: MachinePresence) {
    this.db = db;
    this.presence = presence;
  }

  open(agentId: string, nowMs: number): OpenMailbox {
    const rows = this.openRows(agentId);
    const isMachineOffline = this.presence.isBoundMachineOffline(agentId, nowMs);
    const awaitsMachine: OpenMailbox["awaitsMachine"] = (row) =>
      isMachineOffline &&
      row.status === "pending" &&
      row.commandKind === "turn.submit" &&
      row.commandExpiresAtMs >= nowMs;
    const isBehindMachine = (row: OpenMailboxRow): boolean =>
      awaitsMachine(row) || mailboxPredecessors(row, rows).some(isBehindMachine);
    return {
      rows,
      awaitsMachine,
      isReady: (row) => !awaitsMachine(row) && mailboxPredecessors(row, rows).length === 0,
      needsHost: () => rows.some((row) => !canWaitForNextWake(row) && !isBehindMachine(row)),
    };
  }

  /** 尚未结清的指令，按提交顺序。只读路由与租约列，不读正文。 */
  private openRows(agentId: string): OpenMailboxRow[] {
    const rows = this.db
      .prepare(
        `SELECT mailbox_seq, conversation_id, command_kind, target_run_id, status,
                claim_conn_gen, claim_authority_epoch, claim_expires_at_ms, command_expires_at_ms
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
      commandExpiresAtMs: Number(r.command_expires_at_ms),
    }));
  }
}
