/**
 * 本机是哪台 Agent（规范 §6.6）：身份跟随数据，保存在 Host SQLite，只由登记流程写入。
 */
import type { DatabaseSync } from "node:sqlite";

import {
  AGENT_HOST_SCHEMA_SQL,
  AGENT_HOST_SCHEMA_VERSION,
  ProtocolInvariantError,
} from "@starlink/gateway-contracts";

export interface HostIdentity {
  readonly agentId: string;
  readonly accountId: string;
  /** 本地数据可能不是最新的，下次启动须按 §5.3 灾备恢复引导。 */
  readonly needsDisasterRecovery: boolean;
}

/** 登记可能先于内核首次打开数据库，因此这里也要保证表存在；版本号仍由内核写入。 */
export function prepareHostDatabase(db: DatabaseSync): void {
  const { user_version: version } = db.prepare("PRAGMA user_version").get() as {
    user_version: number;
  };
  if (Number(version) > AGENT_HOST_SCHEMA_VERSION) {
    throw new ProtocolInvariantError(
      "HOST_SCHEMA_NEWER",
      `AgentHost SQLite user_version=${version} is newer than supported ${AGENT_HOST_SCHEMA_VERSION}`,
      false,
    );
  }
  db.exec(AGENT_HOST_SCHEMA_SQL);
}

export function readHostIdentity(db: DatabaseSync): HostIdentity | null {
  const row = db
    .prepare("SELECT agent_id, account_id, needs_disaster_recovery FROM host_identity")
    .get() as
    | { agent_id: string; account_id: string; needs_disaster_recovery: number }
    | undefined;
  return row
    ? {
        agentId: row.agent_id,
        accountId: row.account_id,
        needsDisasterRecovery: Number(row.needs_disaster_recovery) === 1,
      }
    : null;
}

export function writeHostIdentity(db: DatabaseSync, identity: HostIdentity): void {
  db.prepare(
    `INSERT INTO host_identity (singleton_id, agent_id, account_id, needs_disaster_recovery)
     VALUES (1, ?, ?, ?)
     ON CONFLICT(singleton_id) DO UPDATE SET
       agent_id = excluded.agent_id,
       account_id = excluded.account_id,
       needs_disaster_recovery = MAX(needs_disaster_recovery, excluded.needs_disaster_recovery)`,
  ).run(identity.agentId, identity.accountId, identity.needsDisasterRecovery ? 1 : 0);
}

export function clearDisasterRecoveryFlag(db: DatabaseSync): void {
  db.exec("UPDATE host_identity SET needs_disaster_recovery = 0");
}

/** 本地数据属于哪个账号；登记功能出现之前的数据库没有身份记录，以会话的归属为准。 */
export function localDataOwner(db: DatabaseSync): string | null {
  const identity = readHostIdentity(db);
  if (identity) return identity.accountId;
  const row = db.prepare("SELECT account_id FROM conversations LIMIT 1").get() as
    | { account_id: string }
    | undefined;
  return row?.account_id ?? null;
}

export const hasLocalData = (db: DatabaseSync): boolean =>
  db.prepare("SELECT 1 FROM sync_state").get() !== undefined;
