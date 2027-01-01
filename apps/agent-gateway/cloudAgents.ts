/**
 * `cloud_agents` 的唯一写入者（规范 §6.7 第 5 点）：云端大脑最后一次报告的状态，以及用户是否正在等它。
 * “大脑此刻是否必须运行”由这张表与信箱推导，从不另存。
 */
import { createHash } from "node:crypto";
import type { DatabaseSync } from "node:sqlite";

import {
  WAKE_REQUEST_MS,
  ProtocolInvariantError,
  type CloudAgentState,
  type CloudAgentStates,
  type HostStateFrame,
} from "@starlink/gateway-contracts";

import type { AgentRegistry } from "./agentRegistry.ts";
import type { ControlStore } from "./controlStore.ts";
import type { MailboxReadiness } from "./mailboxReadiness.ts";

export class CloudAgents {
  private readonly store: ControlStore;
  private readonly db: DatabaseSync;
  private readonly registry: AgentRegistry;
  private readonly mailbox: MailboxReadiness;

  constructor(store: ControlStore, registry: AgentRegistry, mailbox: MailboxReadiness) {
    this.store = store;
    this.db = store.db;
    this.registry = registry;
    this.mailbox = mailbox;
  }

  /** 以同一 `agentId` 重复创建视为重试。 */
  create(
    input: {
      readonly agentId: string;
      readonly accountId: string;
      readonly displayName: string;
      readonly orchestratorId: string;
    },
    nowMs: number,
  ): void {
    this.store.writeTx(() => {
      this.registry.createCloudAgentInTx(input);
      this.db
        .prepare(
          `INSERT INTO cloud_agents (agent_id, orchestrator_id, idle_since_ms) VALUES (?, ?, ?)
           ON CONFLICT (agent_id) DO NOTHING`,
        )
        .run(input.agentId, input.orchestratorId, nowMs);
    });
  }

  /** 只采信当前连接的报告。内容没变（例如断线重连）时，空闲时间接着算。 */
  recordHostState(
    connection: { readonly agentId: string; readonly connectionGeneration: number },
    state: Omit<HostStateFrame, "type">,
    nowMs: number,
  ): void {
    const { busy, eventLogId, headPts } = state;
    if (
      typeof busy !== "boolean" ||
      typeof eventLogId !== "string" ||
      !Number.isSafeInteger(headPts)
    ) {
      throw new ProtocolInvariantError("INVALID_FRAME", "SOUTH_HOST_STATE is malformed", false);
    }
    this.store.writeTx(() => {
      if (!this.registry.isCurrentConnection(connection)) return;
      this.db
        .prepare(
          `UPDATE cloud_agents
           SET host_busy = ?1, host_event_log_id = ?2, host_head_pts = ?3, idle_since_ms = ?4
           WHERE agent_id = ?5
             AND (host_busy, host_event_log_id, host_head_pts) IS NOT (?1, ?2, ?3)`,
        )
        .run(busy ? 1 : 0, eventLogId, headPts, nowMs, connection.agentId);
    });
  }

  /** 用户解绑了它。编排方据此计算何时删除数据，所以只在用户亲自解绑时调用；重复解绑不重新计时。 */
  recordUnboundInTx(agentId: string, nowMs: number): void {
    this.db
      .prepare("UPDATE cloud_agents SET unbound_at_ms = ? WHERE agent_id = ? AND unbound_at_ms IS NULL")
      .run(nowMs, agentId);
  }

  /** 用户正在等大脑里的内容。不是云端 Agent 时什么也不做；短时间内重复请求只写一次。 */
  requestWake(accountId: string, agentId: string, nowMs: number): void {
    const due = this.db
      .prepare("SELECT 1 FROM cloud_agents WHERE agent_id = ? AND wake_requested_until_ms < ?")
      .get(agentId, nowMs + WAKE_REQUEST_MS / 2);
    if (!due) return;
    this.registry.requireUsable(accountId, agentId);
    this.store.writeTx(() =>
      this.db
        .prepare("UPDATE cloud_agents SET wake_requested_until_ms = ? WHERE agent_id = ?")
        .run(nowMs + WAKE_REQUEST_MS, agentId),
    );
  }

  /** 休眠的大脑里是否有这个客户端还没见过的内容。从未报告过的大脑里什么也没有。 */
  hasNewerThan(
    agentId: string,
    cursor: { readonly eventLogId: string | null; readonly afterPts: number | null },
  ): boolean {
    return (
      this.db
        .prepare(
          `SELECT 1 FROM cloud_agents
           WHERE agent_id = ? AND host_event_log_id IS NOT NULL
             AND (host_event_log_id, host_head_pts) IS NOT (?, ?)`,
        )
        .get(agentId, cursor.eventLogId, cursor.afterPts) !== undefined
    );
  }

  /** 一个编排方创建的全部 Agent。 */
  list(orchestratorId: string, nowMs: number): CloudAgentStates {
    const rows = this.db
      .prepare(
        `SELECT c.*, r.revoked FROM cloud_agents c JOIN agent_registry r ON r.agent_id = c.agent_id
         WHERE c.orchestrator_id = ? ORDER BY c.agent_id`,
      )
      .all(orchestratorId) as {
      agent_id: string;
      revoked: number;
      host_busy: number;
      idle_since_ms: number;
      wake_requested_until_ms: number;
      unbound_at_ms: number | null;
    }[];
    const agents = rows.map((row): CloudAgentState => {
      const agentId = row.agent_id;
      const revoked = Number(row.revoked) === 1;
      const wakeUntilMs = Number(row.wake_requested_until_ms);
      return {
        agentId,
        revoked,
        unboundAtMs: row.unbound_at_ms === null ? null : Number(row.unbound_at_ms),
        needed:
          !revoked &&
          (Number(row.host_busy) === 1 || wakeUntilMs > nowMs || this.mailbox.open(agentId, nowMs).needsHost()),
        idleSinceMs: Math.max(Number(row.idle_since_ms), wakeUntilMs),
      };
    });
    const version = createHash("sha256").update(JSON.stringify(agents)).digest("base64url");
    return { version, serverNowMs: nowMs, agents };
  }
}
