/**
 * 信箱定序规则的唯一真源（规范 §6.2 第 3 条、§7.4），客户端发件箱与网关共用。
 *
 * 只使用路由列，从不读取指令正文，因此正文加密后规则依然成立。
 */
import type { CommandKind, MailboxCommand } from "./contracts.ts";
import { COMMAND_POLICIES } from "./contracts.ts";

export type MailboxLane = (typeof COMMAND_POLICIES)[CommandKind]["lane"];

export interface MailboxRoute {
  /** 同一台 Agent 内单调递增的提交序号。 */
  readonly seq: number;
  readonly conversationId: string;
  readonly commandKind: CommandKind;
  /** `turn.submit` / `turn.interrupt` 指向的任务；其他指令为 null。 */
  readonly targetRunId: string | null;
}

export function targetRunIdOf(command: MailboxCommand): string | null {
  return command.kind === "turn.submit" || command.kind === "turn.interrupt"
    ? command.runId
    : null;
}

/** 在同一会话里，`later` 是否必须等 `earlier` 结清。 */
function mustWaitFor(later: MailboxRoute, earlier: MailboxRoute): boolean {
  switch (later.commandKind) {
    case "turn.interrupt":
      // 停止只等它要停的那次提交，保证不会先于任务到达。
      return earlier.commandKind === "turn.submit" && earlier.targetRunId === later.targetRunId;
    case "interaction.resolve":
      // 先停止、后批准时，批准不得抢先放行。
      return earlier.commandKind === "turn.interrupt";
    default:
      return COMMAND_POLICIES[earlier.commandKind].lane === "ordered";
  }
}

/**
 * `target` 必须等待的指令。`unsettled` 是同一台 Agent 尚未进入终态的指令，可以包含 `target` 自身。
 * 返回空数组即为就绪。依赖只指向更小的 `seq`，因此不会成环。
 */
export function mailboxPredecessors<R extends MailboxRoute>(
  target: MailboxRoute,
  unsettled: readonly R[],
): R[] {
  return unsettled.filter(
    (row) =>
      row.seq < target.seq &&
      row.conversationId === target.conversationId &&
      mustWaitFor(target, row),
  );
}
