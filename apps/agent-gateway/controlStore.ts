/**
 * 网关控制库的写入口。
 *
 * 多个网关副本共用一个控制库，滚动升级时新副本先迁移表结构，旧副本仍在运行。
 * 同一时刻只允许一个结构版本写入：每个写事务都先核对版本，旧副本从此写不进去，
 * 也就不需要让每次迁移都兼容旧代码（规范 §5.4）。
 */
import type { DatabaseSync } from "node:sqlite";

import { GATEWAY_CONTROL_SCHEMA_VERSION, ProtocolInvariantError } from "@starlink/gateway-contracts";

export class ControlStore {
  readonly db: DatabaseSync;
  private readonly schemaVersion: number = GATEWAY_CONTROL_SCHEMA_VERSION;

  constructor(db: DatabaseSync) {
    this.db = db;
  }

  /** 为假说明更新的网关已接管控制库，本副本应当退出服务。 */
  isCurrent(): boolean {
    const { user_version } = this.db.prepare("PRAGMA user_version").get() as {
      user_version: number;
    };
    return Number(user_version) === this.schemaVersion;
  }

  /** 开始一个写事务，由调用方提交或回滚。版本不符时事务不会开始。 */
  beginWrite(): void {
    this.db.exec("BEGIN IMMEDIATE");
    let current = false;
    try {
      current = this.isCurrent();
    } finally {
      if (!current) this.db.exec("ROLLBACK");
    }
    if (!current) {
      throw new ProtocolInvariantError(
        "GATEWAY_SUPERSEDED",
        "A newer gateway version has taken over; retry on another replica",
        true,
      );
    }
  }

  writeTx<T>(run: () => T): T {
    this.beginWrite();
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
