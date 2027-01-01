/**
 * `machine_presence` 的唯一写入者（规范 §6.7 第 5 点）：哪台机器此刻连着某个网关副本。
 * 记录会过期，由持有连接的副本续期，因此副本崩溃后不会留下“在线”的假象。
 */
import type { DatabaseSync } from "node:sqlite";

import type { ControlStore } from "./controlStore.ts";

const PRESENCE_TTL_MS = 60_000;

export interface MachineConnection {
  readonly machineId: string;
  readonly connectionGeneration: number;
}

export class MachinePresence {
  private readonly store: ControlStore;
  private readonly db: DatabaseSync;

  constructor(store: ControlStore) {
    this.store = store;
    this.db = store.db;
  }

  /** 连上时与每次复核时调用。已被更新的连接取代的，不影响后者的记录。 */
  keepOnline(connections: readonly MachineConnection[], nowMs: number): void {
    if (connections.length === 0) return;
    this.store.writeTx(() => {
      const upsert = this.db.prepare(
        `INSERT INTO machine_presence (machine_id, connection_generation, online_until_ms)
         VALUES (?, ?, ?)
         ON CONFLICT (machine_id) DO UPDATE SET
           connection_generation = excluded.connection_generation,
           online_until_ms = excluded.online_until_ms
         WHERE excluded.connection_generation >= connection_generation`,
      );
      for (const { machineId, connectionGeneration } of connections) {
        upsert.run(machineId, connectionGeneration, nowMs + PRESENCE_TTL_MS);
      }
    });
  }

  markOffline({ machineId, connectionGeneration }: MachineConnection): void {
    this.store.writeTx(() =>
      this.db
        .prepare(
          `UPDATE machine_presence SET online_until_ms = 0
           WHERE machine_id = ? AND connection_generation = ?`,
        )
        .run(machineId, connectionGeneration),
    );
  }

  /** 这台 Agent 绑定了机器，而那台机器不在线。没有绑定时为假。 */
  isBoundMachineOffline(agentId: string, nowMs: number): boolean {
    return (
      this.db
        .prepare(
          `SELECT 1 FROM machine_bindings b
           LEFT JOIN machine_presence p ON p.machine_id = b.machine_id
           WHERE b.agent_id = ? AND COALESCE(p.online_until_ms, 0) <= ?`,
        )
        .get(agentId, nowMs) !== undefined
    );
  }
}
