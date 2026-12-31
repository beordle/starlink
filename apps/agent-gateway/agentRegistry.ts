/**
 * `agent_registry` 与 `agent_credentials` 的唯一写入者（规范 §6.6）。
 *
 * - Agent 属于哪个账号：登记时写入一次，之后不变；
 * - 哪把密钥有效：只看 `active_credential_id` 这一个指针，`agent_credentials` 只记历史；
 * - 登记行只能由 `activateCredential` 创建，连接与提交指令都不得顺带建行。
 */
import { randomBytes } from "node:crypto";
import type { DatabaseSync } from "node:sqlite";

import {
  PROTOCOL_LIMITS,
  ProtocolInvariantError,
  assertRoutingIdentifierBounds,
  type AgentPublicJwk,
  type CredentialRejection,
} from "@starlink/gateway-contracts";

export type AgentHostMode = "local_hosted" | "cloud_managed";

export interface AgentRecord {
  readonly agentId: string;
  readonly accountId: string;
  readonly hostMode: AgentHostMode;
  readonly revoked: boolean;
  readonly displayName: string | null;
  readonly activeCredentialId: string | null;
  readonly authorityEpoch: number;
  readonly endpointAllowlist: readonly string[];
}

export type ActivationTarget =
  | {
      readonly kind: "new";
      readonly agentId: string;
      readonly hostMode: AgentHostMode;
    }
  | { readonly kind: "existing"; readonly agentId: string };

export interface CredentialEnded {
  readonly agentId: string;
  readonly credentialId: string;
  readonly reason: CredentialRejection;
  /** 由同一进程轮换而来的新凭证：它的连接应当沿用，而不是断开。 */
  readonly rotatedTo?: string;
}

export const newAgentId = (): string => `ag_${randomBytes(16).toString("hex")}`;

const rejected = (code: CredentialRejection): ProtocolInvariantError =>
  new ProtocolInvariantError(code, "Agent credential is not active", false);

export class AgentRegistry {
  private readonly db: DatabaseSync;
  private onCredentialEnded: (event: CredentialEnded) => void = () => {};

  constructor(db: DatabaseSync) {
    this.db = db;
  }

  /** 凭证失效并提交后通知，用于立即断开（或在轮换时改绑）仍在使用它的连接。 */
  setOnCredentialEnded(listener: (event: CredentialEnded) => void): void {
    this.onCredentialEnded = listener;
  }

  find(agentId: string): AgentRecord | null {
    const row = this.db
      .prepare(
        `SELECT owner_account_id, host_mode, revoked, display_name, active_credential_id,
                authority_epoch, endpoint_allowlist_json
         FROM agent_registry WHERE agent_id = ?`,
      )
      .get(agentId) as
      | {
          owner_account_id: string;
          host_mode: AgentHostMode;
          revoked: number;
          display_name: string | null;
          active_credential_id: string | null;
          authority_epoch: number;
          endpoint_allowlist_json: string;
        }
      | undefined;
    if (!row) return null;
    return {
      agentId,
      accountId: row.owner_account_id,
      hostMode: row.host_mode,
      revoked: Number(row.revoked) === 1,
      displayName: row.display_name,
      activeCredentialId: row.active_credential_id,
      authorityEpoch: Number(row.authority_epoch),
      endpointAllowlist: JSON.parse(row.endpoint_allowlist_json) as string[],
    };
  }

  /** 账号名下未解绑的 Agent；所有以账号身份访问 Agent 的入口都从这里取得记录。 */
  requireUsable(accountId: string, agentId: string): AgentRecord {
    const agent = this.find(agentId);
    if (!agent) {
      throw new ProtocolInvariantError("AGENT_NOT_FOUND", `Agent ${agentId} is not enrolled`, false);
    }
    if (agent.accountId !== accountId) {
      throw new ProtocolInvariantError("AUTH_FORBIDDEN", "Cross-account access denied", false);
    }
    if (agent.revoked) {
      throw new ProtocolInvariantError("CREDENTIAL_REVOKED", "Agent has been revoked", false);
    }
    return agent;
  }

  /**
   * 把一把公钥绑定为 Agent 唯一有效的密钥，旧密钥随即失效。所有登记途径都收口到这里。
   * 对同一公钥重复调用返回首次结果，因此应答丢失后可以安全重试。
   */
  activateCredential(input: {
    readonly target: ActivationTarget;
    readonly accountId: string;
    readonly credentialId: string;
    readonly publicKeyJwk: AgentPublicJwk;
    readonly displayName: string;
    readonly nowMs: number;
  }): { readonly agentId: string } {
    const { target, accountId, credentialId, nowMs } = input;
    assertRoutingIdentifierBounds("agentId", target.agentId);
    assertRoutingIdentifierBounds("accountId", accountId);
    let ended: CredentialEnded | null = null;
    const agentId = this.tx(() => {
      const known = this.db
        .prepare("SELECT agent_id, end_reason FROM agent_credentials WHERE credential_id = ?")
        .get(credentialId) as { agent_id: string; end_reason: string | null } | undefined;
      if (known) {
        const agent = this.find(known.agent_id);
        if (known.end_reason !== null || agent?.accountId !== accountId) {
          throw rejected(known.end_reason === "revoked" ? "CREDENTIAL_REVOKED" : "CREDENTIAL_SUPERSEDED");
        }
        return known.agent_id;
      }
      if (target.kind === "new") {
        this.db
          .prepare(
            "INSERT INTO agent_registry (agent_id, owner_account_id, host_mode) VALUES (?, ?, ?)",
          )
          .run(target.agentId, accountId, target.hostMode);
      } else {
        this.requireOwnedForEnrollment(accountId, target.agentId);
      }
      ended = this.replaceActive(target.agentId, credentialId, input.publicKeyJwk, "pairing", nowMs);
      this.db
        .prepare(
          `UPDATE agent_registry
           SET revoked = 0, display_name = ?, lease_holder_id = NULL, authority_epoch = authority_epoch + 1
           WHERE agent_id = ?`,
        )
        .run(input.displayName, target.agentId);
      return target.agentId;
    });
    this.notifyEnded(ended);
    return { agentId };
  }

  /** 恢复已有 Agent 前的归属检查；已解绑的 Agent 允许其所有者重新登记。 */
  requireOwnedForEnrollment(accountId: string, agentId: string): AgentRecord {
    const agent = this.find(agentId);
    if (!agent) {
      throw new ProtocolInvariantError("AGENT_NOT_FOUND", `Agent ${agentId} is not enrolled`, false);
    }
    if (agent.accountId !== accountId) {
      throw new ProtocolInvariantError(
        "AGENT_OWNED_BY_OTHER_ACCOUNT",
        "This machine's data belongs to an agent of another account",
        false,
      );
    }
    return agent;
  }

  /** 同一进程换用新密钥：租约与代次不变。重复提交同一公钥视为成功。 */
  rotateCredential(input: {
    readonly agentId: string;
    readonly currentCredentialId: string;
    readonly nextCredentialId: string;
    readonly nextPublicKeyJwk: AgentPublicJwk;
    readonly nowMs: number;
  }): void {
    const ended = this.tx(() => {
      const active = this.find(input.agentId)?.activeCredentialId;
      if (active === input.nextCredentialId) return null;
      if (active !== input.currentCredentialId) throw rejected("CREDENTIAL_SUPERSEDED");
      return this.replaceActive(
        input.agentId,
        input.nextCredentialId,
        input.nextPublicKeyJwk,
        "rotation",
        input.nowMs,
      );
    });
    this.notifyEnded(ended && { ...ended, rotatedTo: input.nextCredentialId });
  }

  /** 取得验证签名所需的公钥；凭证已失效时说明原因。 */
  requireActiveCredential(credentialId: string): {
    readonly agent: AgentRecord;
    readonly publicKeyJwk: AgentPublicJwk;
  } {
    const row = this.db
      .prepare("SELECT agent_id, public_key_jwk, end_reason FROM agent_credentials WHERE credential_id = ?")
      .get(credentialId) as
      | { agent_id: string; public_key_jwk: string; end_reason: string | null }
      | undefined;
    const agent = row && this.find(row.agent_id);
    if (!row || !agent) throw rejected("CREDENTIAL_UNKNOWN");
    if (agent.revoked || row.end_reason === "revoked") throw rejected("CREDENTIAL_REVOKED");
    if (agent.activeCredentialId !== credentialId) throw rejected("CREDENTIAL_SUPERSEDED");
    return { agent, publicKeyJwk: JSON.parse(row.public_key_jwk) as AgentPublicJwk };
  }

  /**
   * 让一个 Host 进程成为 Agent 的唯一写者。进程更换（`workerBootId` 不同）时代次递增，
   * 同一进程断线重连时不变。凭证在同一事务内复核，验签期间失效的密钥不会漏过。
   */
  acquireLease(input: { readonly credentialId: string; readonly workerBootId: string }): AgentRecord {
    assertRoutingIdentifierBounds("workerBootId", input.workerBootId);
    return this.tx(() => {
      const { agent } = this.requireActiveCredential(input.credentialId);
      this.db
        .prepare(
          `UPDATE agent_registry SET lease_holder_id = ?, authority_epoch = authority_epoch + 1
           WHERE agent_id = ? AND lease_holder_id IS NOT ?`,
        )
        .run(input.workerBootId, agent.agentId, input.workerBootId);
      return this.find(agent.agentId)!;
    });
  }

  /** Data 连接只能来自当前持有租约的进程。 */
  requireLeaseHolder(credentialId: string, workerBootId: string): AgentRecord {
    const { agent } = this.requireActiveCredential(credentialId);
    const row = this.db
      .prepare("SELECT lease_holder_id FROM agent_registry WHERE agent_id = ?")
      .get(agent.agentId) as { lease_holder_id: string | null };
    if (row.lease_holder_id !== workerBootId) {
      throw new ProtocolInvariantError(
        "AUTHORITY_LEASE_FENCED",
        "Data connection must come from the process that holds the control connection",
        true,
      );
    }
    return agent;
  }

  /** 解绑。必须在调用方的写事务内执行；提交后调用返回的函数以断开连接。 */
  revokeInTx(agentId: string, nowMs: number): () => void {
    const active = this.find(agentId)?.activeCredentialId ?? null;
    if (active !== null) this.endCredential(active, "revoked", nowMs);
    this.db
      .prepare(
        `UPDATE agent_registry SET revoked = 1, active_credential_id = NULL, lease_holder_id = NULL
         WHERE agent_id = ?`,
      )
      .run(agentId);
    return () =>
      this.notifyEnded(
        active === null ? null : { agentId, credentialId: active, reason: "CREDENTIAL_REVOKED" },
      );
  }

  setEndpointAllowlist(accountId: string, agentId: string, allowlist: readonly string[]): void {
    this.requireUsable(accountId, agentId);
    this.db
      .prepare("UPDATE agent_registry SET endpoint_allowlist_json = ? WHERE agent_id = ?")
      .run(JSON.stringify(allowlist), agentId);
  }

  /** 预留一段连接代次，返回该段的起点（不含）与终点（含）。 */
  reserveConnectionGenerations(agentId: string): { readonly from: number; readonly to: number } {
    return this.tx(() => {
      const row = this.db
        .prepare(
          `UPDATE agent_registry SET allocated_gen_ceiling = allocated_gen_ceiling + ?
           WHERE agent_id = ? RETURNING allocated_gen_ceiling AS ceiling`,
        )
        .get(PROTOCOL_LIMITS.GEN_ALLOCATION_STEP, agentId) as { ceiling: number } | undefined;
      if (!row) {
        throw new ProtocolInvariantError("AGENT_NOT_FOUND", `Agent ${agentId} is not enrolled`, false);
      }
      const to = Number(row.ceiling);
      return { from: to - PROTOCOL_LIMITS.GEN_ALLOCATION_STEP, to };
    });
  }

  private replaceActive(
    agentId: string,
    credentialId: string,
    publicKeyJwk: AgentPublicJwk,
    origin: "pairing" | "rotation",
    nowMs: number,
  ): CredentialEnded | null {
    const previous = this.find(agentId)?.activeCredentialId ?? null;
    if (previous !== null) this.endCredential(previous, "superseded", nowMs);
    this.db
      .prepare(
        `INSERT INTO agent_credentials (credential_id, agent_id, public_key_jwk, origin, created_at_ms)
         VALUES (?, ?, ?, ?, ?)`,
      )
      .run(credentialId, agentId, JSON.stringify(publicKeyJwk), origin, nowMs);
    this.db
      .prepare("UPDATE agent_registry SET active_credential_id = ? WHERE agent_id = ?")
      .run(credentialId, agentId);
    return previous === null
      ? null
      : { agentId, credentialId: previous, reason: "CREDENTIAL_SUPERSEDED" };
  }

  private endCredential(credentialId: string, reason: "superseded" | "revoked", nowMs: number): void {
    this.db
      .prepare("UPDATE agent_credentials SET ended_at_ms = ?, end_reason = ? WHERE credential_id = ?")
      .run(nowMs, reason, credentialId);
  }

  private notifyEnded(event: CredentialEnded | null): void {
    if (event) this.onCredentialEnded(event);
  }

  private tx<T>(run: () => T): T {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const out = run();
      this.db.exec("COMMIT");
      return out;
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }
}
