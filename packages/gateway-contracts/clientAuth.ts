/**
 * 北向授权契约（规范 §6.3）：权限名称，以及“哪个操作需要哪个权限”的唯一对照表。
 *
 * 新增 RPC 方法或指令种类时，`satisfies` 会强制在这里声明所需权限，否则类型检查不通过。
 */
import type { NorthboundRpcRequest } from "./index.ts";
import { ProtocolInvariantError, type CommandKind } from "./contracts.ts";

export const CLIENT_SCOPES = [
  /** 读取会话、时间线、信箱状态，并接收实时推送。 */
  "agent.read",
  /** 提交、撤回和停止任务，管理会话。 */
  "agent.write",
  /** 回应 Agent 的审批请求，即允许它在宿主机上执行操作。 */
  "agent.approve",
  /** 访问 `/a/{agentId}/*` 反向代理。 */
  "agent.endpoint",
  /** 批准配对、解绑 Agent，即决定哪台机器能收到用户的指令。 */
  "agent.manage",
] as const;

export type ClientScope = (typeof CLIENT_SCOPES)[number];

/** 一次认证得到的授权；连接内续期时整体替换。 */
export interface ClientAuthorization {
  readonly scopes: ReadonlySet<ClientScope>;
  readonly expiresAtMs: number;
}

/** 已验证的调用者。`accountId` 只能来自凭证，不能来自请求内容。 */
export interface ClientPrincipal extends ClientAuthorization {
  readonly accountId: string;
  /** 账号系统核实过的邮箱；只用于让用户辨认账号，不参与授权。 */
  readonly verifiedEmail?: string;
}

/** 授权到期时网关关闭北向连接所用的代码；客户端应换取新凭证后重连。 */
export const WS_CLOSE_AUTH_EXPIRED = 4401;

const COMMAND_SCOPES = {
  "turn.submit": "agent.write",
  "turn.interrupt": "agent.write",
  "conversation.create": "agent.write",
  "conversation.markRead": "agent.write",
  "conversation.updateMeta": "agent.write",
  "conversation.resumeQueue": "agent.write",
  "conversation.switchProvider": "agent.write",
  "interaction.resolve": "agent.approve",
} as const satisfies Record<CommandKind, ClientScope>;

/** `null` 表示连接已认证即可；`"by_command"` 表示由指令种类决定。 */
const RPC_SCOPES = {
  ping: null,
  "auth.refresh": null,
  "sync.getDifference": "agent.read",
  "sync.ack": "agent.read",
  "timeline.getRange": "agent.read",
  "chatList.loadOlder": "agent.read",
  "run.getPromptDetail": "agent.read",
  "recovery.getScope": "agent.read",
  "recovery.resumeQueue": "agent.write",
  "command.submit": "by_command",
  "mailbox.listPending": "agent.read",
  "mailbox.cancel": "agent.write",
  "mailbox.getOutcome": "agent.read",
} as const satisfies Record<NorthboundRpcRequest["method"], ClientScope | null | "by_command">;

/** 请求来自网络，方法名和指令种类都可能不在表内；未知的一律拒绝。 */
export function requiredScopeForRpc(req: NorthboundRpcRequest): ClientScope | null {
  const method: string = req.method;
  if (!Object.hasOwn(RPC_SCOPES, method)) {
    throw new ProtocolInvariantError(
      "RPC_METHOD_NOT_FOUND",
      `Unknown northbound RPC method '${method}'`,
      false,
    );
  }
  const rule = RPC_SCOPES[req.method];
  if (rule !== "by_command") {
    return rule;
  }
  const kind = (req as Extract<NorthboundRpcRequest, { method: "command.submit" }>).params.command
    ?.kind;
  if (typeof kind !== "string" || !Object.hasOwn(COMMAND_SCOPES, kind)) {
    throw new ProtocolInvariantError(
      "UNKNOWN_COMMAND_KIND",
      `Unknown command kind '${String(kind)}'`,
      false,
    );
  }
  return COMMAND_SCOPES[kind];
}

export function assertScope(
  authorization: ClientAuthorization,
  required: ClientScope | null,
  nowMs: number,
): void {
  if (nowMs >= authorization.expiresAtMs) {
    throw new ProtocolInvariantError("AUTH_EXPIRED", "Client authorization has expired", true);
  }
  if (required !== null && !authorization.scopes.has(required)) {
    throw new ProtocolInvariantError(
      "INSUFFICIENT_SCOPE",
      `Missing required scope '${required}'`,
      false,
    );
  }
}
