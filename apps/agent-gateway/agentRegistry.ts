/**
 * `agent_registry` 与 `agent_credentials` 的唯一写入者（规范 §6.6）。
 *
 * - Agent 属于哪个账号：登记时写入一次，之后不变；
 * - 哪把密钥有效：只看 `active_credential_id` 这一个指针，`agent_credentials` 只记历史；
 * - 登记行只能由 `activateCredential` 创建，连接与提交指令都不得顺带建行。
 */
import { createHash, randomBytes } from "node:crypto";
import type { DatabaseSync } from "node:sqlite";

import {
  AUTHORITY_LEASE_MS,
  CREDENTIAL_PROPAGATION_MS,
  LAUNCH_GRANT_TTL_MS,
  ProtocolInvariantError,
  assertRoutingIdentifierBounds,
  type AgentPublicJwk,
  type CredentialRejection,
  type LaunchCreated,
  type LaunchRedeemed,
  type LaunchRequest,
} from "@starlink/gateway-contracts";
import type { ControlStore } from "./controlStore.ts";

/** `machine` 不是 Agent：它没有会话，只供大脑执行命令（§6.7）。 */
export type AgentHostMode = "local_hosted" | "cloud_managed" | "machine";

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
  | {
      readonly kind: "existing";
      readonly agentId: string;
      /** 缺省为本机托管的 Agent。 */
      readonly hostMode?: AgentHostMode;
    };

export interface CredentialEnded {
  readonly agentId: string;
  readonly credentialId: string;
  readonly reason: CredentialRejection;
  /** 由同一进程轮换而来的新凭证：它的连接应当沿用，而不是断开。 */
  readonly rotatedTo?: string;
}

/** 控制面授予一条南向连接的身份与代次。 */
export interface AgentConnectionGrant {
  readonly agentId: string;
  readonly accountId: string;
  readonly connectionGeneration: number;
  readonly authorityEpoch: number;
}

/**
 * 更换或撤销凭证时，同时作废当前连接与写者租约。轮换除外：它发生在当前连接上，由同一进程完成。
 */
const VOID_CONNECTION_SQL =
  "lease_holder_id = NULL, connection_generation = connection_generation + 1";

export const newRegisteredId = (hostMode: AgentHostMode): string =>
  `${hostMode === "machine" ? "mc" : "ag"}_${randomBytes(16).toString("hex")}`;

const grantHash = (grant: string): string => createHash("sha256").update(grant).digest("hex");

const rejected = (code: CredentialRejection): ProtocolInvariantError =>
  new ProtocolInvariantError(code, "Agent credential is not active", false);

export class AgentRegistry {
  private readonly store: ControlStore;
  private readonly db: DatabaseSync;
  private readonly previousLeaseMs: number;
  private onCredentialEnded: (event: CredentialEnded) => void = () => {};

  /** `previousLeaseMs`：旧实例去向不明时，它最迟多久后必然停止认领副作用。 */
  constructor(
    store: ControlStore,
    opts: { readonly previousLeaseMs?: number } = {},
  ) {
    this.store = store;
    this.db = store.db;
    this.previousLeaseMs = opts.previousLeaseMs ?? CREDENTIAL_PROPAGATION_MS + AUTHORITY_LEASE_MS;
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
    if (!agent || agent.hostMode === "machine") {
      throw new ProtocolInvariantError("AGENT_NOT_FOUND", `Agent ${agentId} is not enrolled`, false);
    }
    return this.assertOwnedAndActive(accountId, agent);
  }

  requireMachine(accountId: string, machineId: string): AgentRecord {
    const machine = this.find(machineId);
    if (machine?.hostMode !== "machine") {
      throw new ProtocolInvariantError(
        "MACHINE_NOT_FOUND",
        `Machine ${machineId} is not enrolled`,
        false,
      );
    }
    return this.assertOwnedAndActive(accountId, machine);
  }

  listMachines(accountId: string): readonly Pick<AgentRecord, "agentId" | "displayName">[] {
    const rows = this.db
      .prepare(
        `SELECT agent_id, display_name FROM agent_registry
         WHERE owner_account_id = ? AND host_mode = 'machine' AND revoked = 0 ORDER BY agent_id`,
      )
      .all(accountId) as { agent_id: string; display_name: string | null }[];
    return rows.map((row) => ({ agentId: row.agent_id, displayName: row.display_name }));
  }

  private assertOwnedAndActive(accountId: string, agent: AgentRecord): AgentRecord {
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
    const agentId = this.store.writeTx(() => {
      const known = this.alreadyActivated(accountId, credentialId);
      if (known !== null) return known;
      if (target.kind === "new") {
        this.db
          .prepare(
            "INSERT INTO agent_registry (agent_id, owner_account_id, host_mode) VALUES (?, ?, ?)",
          )
          .run(target.agentId, accountId, target.hostMode);
      } else {
        this.requireOwnedForEnrollment(accountId, target.agentId, target.hostMode);
      }
      ended = this.replaceActive(target.agentId, credentialId, input.publicKeyJwk, "pairing", nowMs);
      this.db
        .prepare(
          `UPDATE agent_registry
           SET revoked = 0, display_name = ?, ${VOID_CONNECTION_SQL}, authority_epoch = authority_epoch + 1
           WHERE agent_id = ?`,
        )
        .run(input.displayName, target.agentId);
      return target.agentId;
    });
    this.notifyEnded(ended);
    return { agentId };
  }

  /** 恢复已有 Agent 前的归属检查；已解绑的 Agent 允许其所有者重新登记。 */
  requireOwnedForEnrollment(
    accountId: string,
    agentId: string,
    hostMode: AgentHostMode = "local_hosted",
  ): AgentRecord {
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
    if (agent.hostMode !== hostMode) {
      throw new ProtocolInvariantError(
        "AGENT_HOST_MODE_MISMATCH",
        `This identity is registered as ${agent.hostMode} and cannot be paired as ${hostMode}`,
        false,
      );
    }
    return agent;
  }

  /** 云端 Agent 由编排方创建，此时还没有凭证。以同一 `agentId` 重复创建视为重试。 */
  createCloudAgent(input: {
    readonly agentId: string;
    readonly accountId: string;
    readonly displayName: string;
  }): void {
    assertRoutingIdentifierBounds("agentId", input.agentId);
    assertRoutingIdentifierBounds("accountId", input.accountId);
    this.store.writeTx(() => {
      const existing = this.find(input.agentId);
      if (existing) {
        if (existing.accountId === input.accountId && existing.hostMode === "cloud_managed") return;
        throw new ProtocolInvariantError(
          "REQUEST_ID_REUSED",
          "This requestId already created an agent for another account",
          false,
        );
      }
      this.db
        .prepare(
          `INSERT INTO agent_registry (agent_id, owner_account_id, host_mode, display_name)
           VALUES (?, ?, 'cloud_managed', ?)`,
        )
        .run(input.agentId, input.accountId, input.displayName);
    });
  }

  /**
   * 为云端 Agent 的下一个实例签发一次性授权，旧实例的密钥立即失效。
   *
   * 以同一 `launchId` 重试会换发授权（只保存哈希，无法重复给出原值）。上一次授权尚未兑换时，
   * 它的等待时间与灾备标记继续有效：那次启动没有发生，编排方所说的“上一个实例”未必是真正的旧实例。
   */
  createLaunch(agentId: string, request: LaunchRequest, nowMs: number): LaunchCreated {
    let ended: CredentialEnded | null = null;
    const launch = this.store.writeTx(() => {
      const agent = this.find(agentId);
      if (!agent) {
        throw new ProtocolInvariantError("AGENT_NOT_FOUND", `Agent ${agentId} does not exist`, false);
      }
      if (agent.hostMode !== "cloud_managed") {
        throw new ProtocolInvariantError(
          "AGENT_HOST_MODE_MISMATCH",
          "The orchestrator can only launch cloud-managed agents",
          false,
        );
      }
      if (agent.revoked) throw rejected("CREDENTIAL_REVOKED");
      const last = this.db
        .prepare(
          `SELECT launch_id, redeemable_at_ms, needs_disaster_recovery, redeemed_credential_id
           FROM agent_launches WHERE agent_id = ?`,
        )
        .get(agentId) as
        | {
            launch_id: string;
            redeemable_at_ms: number;
            needs_disaster_recovery: number;
            redeemed_credential_id: string | null;
          }
        | undefined;
      const unredeemed = last?.redeemed_credential_id === null ? last : undefined;
      const isRetry = last?.launch_id === request.launchId;
      if (isRetry && !unredeemed) {
        throw new ProtocolInvariantError(
          "LAUNCH_ALREADY_REDEEMED",
          "This launch has already started an instance; use a new launchId",
          false,
        );
      }
      const waitMs = request.previousInstance === "unknown" && !isRetry ? this.previousLeaseMs : 0;
      const redeemableAtMs = Math.max(nowMs + waitMs, Number(unredeemed?.redeemable_at_ms ?? 0));
      const needsDisasterRecovery =
        request.dataOrigin === "restored_backup" ||
        Number(unredeemed?.needs_disaster_recovery ?? 0) === 1;
      const launchGrant = randomBytes(32).toString("base64url");
      this.db
        .prepare(
          `INSERT OR REPLACE INTO agent_launches
             (agent_id, launch_id, grant_sha256, redeemable_at_ms, expires_at_ms, needs_disaster_recovery)
           VALUES (?, ?, ?, ?, ?, ?)`,
        )
        .run(
          agentId,
          request.launchId,
          grantHash(launchGrant),
          redeemableAtMs,
          nowMs + LAUNCH_GRANT_TTL_MS,
          needsDisasterRecovery ? 1 : 0,
        );
      if (!isRetry) {
        const active = agent.activeCredentialId;
        if (active !== null) {
          this.endCredential(active, "superseded", nowMs);
          ended = { agentId, credentialId: active, reason: "CREDENTIAL_SUPERSEDED" };
        }
        this.db
          .prepare(
            `UPDATE agent_registry
             SET active_credential_id = NULL, ${VOID_CONNECTION_SQL}, authority_epoch = authority_epoch + 1
             WHERE agent_id = ?`,
          )
          .run(agentId);
      }
      return {
        launchGrant,
        redeemableInMs: redeemableAtMs - nowMs,
        expiresInMs: LAUNCH_GRANT_TTL_MS,
      };
    });
    this.notifyEnded(ended);
    return launch;
  }

  /** 兑换启动授权。同一公钥重复兑换返回首次结果；授权只对一把公钥有效。 */
  redeemLaunch(input: {
    readonly launchGrant: string;
    readonly credentialId: string;
    readonly publicKeyJwk: AgentPublicJwk;
    readonly nowMs: number;
  }): LaunchRedeemed {
    const { credentialId, nowMs } = input;
    return this.store.writeTx(() => {
      const launch = this.db
        .prepare(
          `SELECT agent_id, redeemable_at_ms, expires_at_ms, needs_disaster_recovery, redeemed_credential_id
           FROM agent_launches WHERE grant_sha256 = ?`,
        )
        .get(grantHash(input.launchGrant)) as
        | {
            agent_id: string;
            redeemable_at_ms: number;
            expires_at_ms: number;
            needs_disaster_recovery: number;
            redeemed_credential_id: string | null;
          }
        | undefined;
      const agent = launch && this.find(launch.agent_id);
      const usable =
        launch?.redeemed_credential_id === null
          ? nowMs < Number(launch.expires_at_ms)
          : launch?.redeemed_credential_id === credentialId;
      if (!launch || !agent || agent.revoked || !usable) {
        throw new ProtocolInvariantError(
          "LAUNCH_GRANT_INVALID",
          "Launch grant is unknown, expired, replaced or already used",
          false,
        );
      }
      if (nowMs < Number(launch.redeemable_at_ms)) {
        throw new ProtocolInvariantError(
          "PREVIOUS_LEASE_ACTIVE",
          "The previous instance may still be running",
          true,
        );
      }
      const { agentId, accountId } = agent;
      if (this.alreadyActivated(accountId, credentialId) === null) {
        this.replaceActive(agentId, credentialId, input.publicKeyJwk, "launch", nowMs);
        this.db
          .prepare("UPDATE agent_launches SET redeemed_credential_id = ? WHERE agent_id = ?")
          .run(credentialId, agentId);
      }
      return {
        agentId,
        accountId,
        credentialId,
        needsDisasterRecovery: Number(launch.needs_disaster_recovery) === 1,
      };
    });
  }

  /** 同一进程换用新密钥：租约与代次不变。重复提交同一公钥视为成功。 */
  rotateCredential(input: {
    readonly agentId: string;
    readonly currentCredentialId: string;
    readonly nextCredentialId: string;
    readonly nextPublicKeyJwk: AgentPublicJwk;
    readonly nowMs: number;
  }): void {
    const ended = this.store.writeTx(() => {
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
   * 让一个 Host 进程成为 Agent 的唯一写者，并把这条新连接登记为当前连接。进程更换（`workerBootId`
   * 不同）时写者代次递增，同一进程断线重连时不变；连接代次每次都递增，旧连接随即失去认领资格，
   * 不论它在哪个网关副本上。凭证在同一事务内复核，验签期间失效的密钥不会漏过。
   */
  openConnection(input: {
    readonly credentialId: string;
    readonly workerBootId: string;
  }): AgentConnectionGrant {
    assertRoutingIdentifierBounds("workerBootId", input.workerBootId);
    return this.store.writeTx(() => {
      const { agent } = this.requireActiveCredential(input.credentialId);
      const granted = this.db
        .prepare(
          `UPDATE agent_registry
           SET connection_generation = connection_generation + 1,
               authority_epoch = authority_epoch + (lease_holder_id IS NOT ?1),
               lease_holder_id = ?1
           WHERE agent_id = ?2
           RETURNING connection_generation AS generation, authority_epoch AS epoch`,
        )
        .get(input.workerBootId, agent.agentId) as { generation: number; epoch: number };
      return {
        agentId: agent.agentId,
        accountId: agent.accountId,
        connectionGeneration: Number(granted.generation),
        authorityEpoch: Number(granted.epoch),
      };
    });
  }

  /**
   * 这条连接是否仍是当前连接。只有数据库知道：Agent 可能已连到别的副本，凭证也可能在别处更换。
   * 需要与随后的写入保持一致时，须在同一个写事务内调用。
   */
  isCurrentConnection(connection: {
    readonly agentId: string;
    readonly connectionGeneration: number;
  }): boolean {
    const row = this.db
      .prepare("SELECT connection_generation AS generation FROM agent_registry WHERE agent_id = ?")
      .get(connection.agentId) as { generation: number } | undefined;
    return row !== undefined && Number(row.generation) === connection.connectionGeneration;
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
        `UPDATE agent_registry SET revoked = 1, active_credential_id = NULL, ${VOID_CONNECTION_SQL}
         WHERE agent_id = ?`,
      )
      .run(agentId);
    this.db.prepare("DELETE FROM agent_launches WHERE agent_id = ?").run(agentId);
    return () =>
      this.notifyEnded(
        active === null ? null : { agentId, credentialId: active, reason: "CREDENTIAL_REVOKED" },
      );
  }

  setEndpointAllowlist(accountId: string, agentId: string, allowlist: readonly string[]): void {
    this.requireUsable(accountId, agentId);
    this.store.writeTx(() =>
      this.db
        .prepare("UPDATE agent_registry SET endpoint_allowlist_json = ? WHERE agent_id = ?")
        .run(JSON.stringify(allowlist), agentId),
    );
  }

  /** 重复激活同一公钥时返回它所属的 Agent；已失效或属于别处的公钥不能重新激活。 */
  private alreadyActivated(accountId: string, credentialId: string): string | null {
    const known = this.db
      .prepare("SELECT agent_id, end_reason FROM agent_credentials WHERE credential_id = ?")
      .get(credentialId) as { agent_id: string; end_reason: string | null } | undefined;
    if (!known) return null;
    if (known.end_reason !== null || this.find(known.agent_id)?.accountId !== accountId) {
      throw rejected(known.end_reason === "revoked" ? "CREDENTIAL_REVOKED" : "CREDENTIAL_SUPERSEDED");
    }
    return known.agent_id;
  }

  private replaceActive(
    agentId: string,
    credentialId: string,
    publicKeyJwk: AgentPublicJwk,
    origin: "pairing" | "rotation" | "launch",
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
}
