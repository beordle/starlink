/**
 * 哪个节点运行哪次启动（规范 §6.7 第 6 点）。只有这里写 `launches` 与 `nodes`。
 *
 * 规则与 `specs/orchestrator.qnt` 逐条对应，由 `test/model/orchestrator.test.ts` 重放比对。
 * 大脑此刻是否需要运行不在这里保存，每次都由调用方给出从网关读到的最新状态。
 */
import { randomUUID } from "node:crypto";
import { DatabaseSync } from "node:sqlite";

import {
  NODE_LOST_AFTER_MS,
  ProtocolInvariantError,
  type BrainReport,
  type DesiredBrain,
  type LaunchRequest,
} from "@starlink/gateway-contracts";

const SCHEMA_VERSION = 2;
const SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS cloud_agents (
  account_id       TEXT NOT NULL,
  request_id       TEXT NOT NULL,
  -- 用作网关的 requestId，所以重试得到同一台 Agent
  creation_id      TEXT NOT NULL UNIQUE,
  display_name     TEXT,
  agent_id         TEXT UNIQUE,
  created_at_ms    INTEGER NOT NULL,
  -- 用户解绑满期限后，数据已从元数据服务与对象存储删除
  data_deleted_at_ms INTEGER,
  PRIMARY KEY (account_id, request_id)
);
CREATE TABLE IF NOT EXISTS nodes (
  node_id          TEXT PRIMARY KEY,
  term             INTEGER NOT NULL,
  capacity         INTEGER NOT NULL DEFAULT 0,
  last_seen_ms     INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS launches (
  seq              INTEGER PRIMARY KEY AUTOINCREMENT,
  launch_id        TEXT NOT NULL UNIQUE,
  agent_id         TEXT NOT NULL,
  node_id          TEXT NOT NULL,
  image_digest     TEXT NOT NULL,
  state            TEXT NOT NULL CHECK (state IN ('assigned', 'running', 'stopping', 'ended')),
  end_proof        TEXT CHECK (end_proof IN ('exited', 'node_lost')),
  -- 网关签发过授权，并已交给节点
  granted          INTEGER NOT NULL DEFAULT 0,
  stop_requested   INTEGER NOT NULL DEFAULT 0,
  created_at_ms    INTEGER NOT NULL,
  ended_at_ms      INTEGER,
  CHECK ((state = 'ended') = (end_proof IS NOT NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_launches_live ON launches (agent_id) WHERE state <> 'ended';
CREATE INDEX IF NOT EXISTS idx_launches_node ON launches (node_id) WHERE state <> 'ended';
CREATE INDEX IF NOT EXISTS idx_launches_agent ON launches (agent_id, seq);
`;

/** 启动后这么快就自己退出，视为没有启动成功。 */
const EARLY_EXIT_MS = 60_000;
const RETRY_BASE_MS = 2_000;
const RETRY_MAX_MS = 5 * 60_000;

interface LaunchRow {
  readonly seq: number;
  readonly launch_id: string;
  readonly agent_id: string;
  readonly node_id: string;
  readonly image_digest: string;
  readonly state: "assigned" | "running" | "stopping" | "ended";
  readonly end_proof: "exited" | "node_lost" | null;
  readonly granted: number;
  readonly stop_requested: number;
  readonly created_at_ms: number;
  readonly ended_at_ms: number | null;
}

/** 一台 Agent 的大脑此刻应当怎样：`may_run` 表示已在运行就不必停，没有运行也不必启动。 */
export type BrainDemand = "must_run" | "may_run" | "must_stop";

export interface PlanInput {
  readonly demands: ReadonlyMap<string, BrainDemand>;
  readonly imageDigest: string;
  readonly nowMs: number;
}

export class LaunchStore {
  private readonly db: DatabaseSync;
  private readonly newLaunchId: () => string;

  constructor(db: DatabaseSync, nowMs: number, newLaunchId: () => string = randomUUID) {
    this.db = db;
    this.newLaunchId = newLaunchId;
    db.exec("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA busy_timeout = 5000;");
    this.inTx(() => {
      const { user_version } = db.prepare("PRAGMA user_version").get() as { user_version: number };
      if (Number(user_version) > SCHEMA_VERSION) {
        throw new Error(`Database version ${user_version} is newer than supported ${SCHEMA_VERSION}`);
      }
      if (Number(user_version) === 1) {
        db.exec("ALTER TABLE cloud_agents ADD COLUMN data_deleted_at_ms INTEGER");
      }
      db.exec(SCHEMA_SQL);
      db.exec(`PRAGMA user_version = ${SCHEMA_VERSION}`);
      // 编排方自己停机或宿主机重启后单调时钟重新起算，为已知节点刷新起点，不误判失联。
      db.prepare("UPDATE nodes SET last_seen_ms = ?").run(nowMs);
    });
  }

  // ---------------------------------------------------------------- 云端 Agent

  /** 先记下，再去网关创建；应答丢失后以同一 `requestId` 重试，得到同一个 `creationId`。 */
  beginAgent(
    accountId: string,
    requestId: string,
    displayName: string | null,
    nowMs: number,
    maxAgentsPerAccount = 32,
  ) {
    return this.inTx(() => {
      const existing = this.db
        .prepare("SELECT creation_id, display_name FROM cloud_agents WHERE account_id = ? AND request_id = ?")
        .get(accountId, requestId) as { creation_id: string; display_name: string | null } | undefined;
      if (existing) {
        return { creationId: existing.creation_id, displayName: existing.display_name };
      }
      const { count } = this.db
        .prepare(
          "SELECT COUNT(*) AS count FROM cloud_agents WHERE account_id = ? AND data_deleted_at_ms IS NULL",
        )
        .get(accountId) as { count: number };
      if (Number(count) >= maxAgentsPerAccount) {
        throw new ProtocolInvariantError(
          "CLOUD_AGENT_QUOTA_EXCEEDED",
          `Account has reached the maximum of ${maxAgentsPerAccount} cloud agents`,
          false,
        );
      }
      this.db
        .prepare(
          `INSERT INTO cloud_agents (account_id, request_id, creation_id, display_name, created_at_ms)
           VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`,
        )
        .run(accountId, requestId, randomUUID(), displayName, nowMs);
      const row = this.db
        .prepare("SELECT creation_id, display_name FROM cloud_agents WHERE account_id = ? AND request_id = ?")
        .get(accountId, requestId) as { creation_id: string; display_name: string | null };
      return { creationId: row.creation_id, displayName: row.display_name };
    });
  }

  finishAgent(creationId: string, agentId: string): void {
    this.db.prepare("UPDATE cloud_agents SET agent_id = ? WHERE creation_id = ?").run(agentId, creationId);
  }

  /** 数据还在，也没有未结束的启动。不是在这里创建的 Agent 一律不删：那说明连错了网关或换过数据库。 */
  holdsIdleData(agentId: string): boolean {
    return (
      this.db
        .prepare(
          `SELECT 1 FROM cloud_agents a WHERE a.agent_id = ? AND a.data_deleted_at_ms IS NULL
             AND NOT EXISTS (SELECT 1 FROM launches l WHERE l.agent_id = a.agent_id AND l.state <> 'ended')`,
        )
        .get(agentId) !== undefined
    );
  }

  markDataDeleted(agentId: string, nowMs: number): void {
    this.db.prepare("UPDATE cloud_agents SET data_deleted_at_ms = ? WHERE agent_id = ?").run(nowMs, agentId);
  }

  // ---------------------------------------------------------------- 计划

  /** 该停的停下；没有在运行而又需要的，就在联系得上、有空位的节点上启动。返回有没有变化。 */
  plan({ demands, imageDigest, nowMs }: PlanInput): boolean {
    return this.inTx(() => {
      let changed = this.endLaunchesOfLostNodes(nowMs);
      const live = new Map(this.liveLaunches().map((launch) => [launch.agent_id, launch]));
      const starting: string[] = [];
      for (const [agentId, demand] of demands) {
        const launch = live.get(agentId);
        if (launch && demand === "must_stop" && launch.state !== "stopping") {
          this.db
            .prepare("UPDATE launches SET state = 'stopping', stop_requested = 1 WHERE seq = ?")
            .run(launch.seq);
          changed = true;
        } else if (!launch && demand === "must_run" && nowMs >= this.retryAtMs(agentId, nowMs)) {
          starting.push(agentId);
        }
      }
      for (const agentId of starting) {
        const nodeId = this.emptiestNode(nowMs);
        if (nodeId === null) break;
        this.db
          .prepare(
            `INSERT INTO launches (launch_id, agent_id, node_id, image_digest, state, created_at_ms)
             VALUES (?, ?, ?, ?, 'assigned', ?)`,
          )
          .run(this.newLaunchId(), agentId, nodeId, imageDigest, nowMs);
        changed = true;
      }
      return changed;
    });
  }

  private endLaunchesOfLostNodes(nowMs: number): boolean {
    const { changes } = this.db
      .prepare(
        `UPDATE launches SET state = 'ended', end_proof = 'node_lost', ended_at_ms = ?
         WHERE state <> 'ended' AND node_id IN (SELECT node_id FROM nodes WHERE last_seen_ms <= ?)`,
      )
      .run(nowMs, nowMs - NODE_LOST_AFTER_MS);
    return Number(changes) > 0;
  }

  private emptiestNode(nowMs: number): string | null {
    const row = this.db
      .prepare(
        `SELECT n.node_id,
                n.capacity - (SELECT COUNT(*) FROM launches l WHERE l.node_id = n.node_id AND l.state <> 'ended') AS free
         FROM nodes n WHERE n.last_seen_ms > ? AND free > 0 ORDER BY free DESC, n.node_id LIMIT 1`,
      )
      .get(nowMs - NODE_LOST_AFTER_MS) as { node_id: string } | undefined;
    return row?.node_id ?? null;
  }

  /** 连续启动不成功时逐次加倍等待，避免坏掉的镜像或数据让节点空转。 */
  private retryAtMs(agentId: string, nowMs: number): number {
    const recent = this.db
      .prepare("SELECT * FROM launches WHERE agent_id = ? ORDER BY seq DESC LIMIT 10")
      .all(agentId) as unknown as LaunchRow[];
    const healthy = recent.findIndex(
      (launch) =>
        launch.end_proof !== "exited" ||
        launch.stop_requested === 1 ||
        launch.ended_at_ms! - launch.created_at_ms >= EARLY_EXIT_MS,
    );
    const failures = healthy === -1 ? recent.length : healthy;
    if (failures === 0) return 0;
    const endedAt = recent[0]!.ended_at_ms!;
    // 单调时钟跨机器重启归零时，历史时间戳可能大于当前单调时钟，直接放行重试。
    if (endedAt > nowMs) return 0;
    return endedAt + Math.min(RETRY_BASE_MS * 2 ** (failures - 1), RETRY_MAX_MS);
  }

  // ---------------------------------------------------------------- 节点同步

  openNode(nodeId: string, nowMs: number): number {
    const { term } = this.db
      .prepare(
        `INSERT INTO nodes (node_id, term, last_seen_ms) VALUES (?, 1, ?)
         ON CONFLICT (node_id) DO UPDATE SET term = term + 1 RETURNING term`,
      )
      .get(nodeId, nowMs) as { term: number };
    return Number(term);
  }

  /** 记下节点的实际情况。状态只进不退，所以迟到和重复的上报无害。返回有没有变化。 */
  accept(
    nodeId: string,
    request: { readonly term: number; readonly capacity: number; readonly brains: readonly BrainReport[] },
    nowMs: number,
  ): boolean {
    return this.inTx(() => {
      this.requireTerm(nodeId, request.term);
      this.db
        .prepare("UPDATE nodes SET capacity = ?, last_seen_ms = MAX(last_seen_ms, ?) WHERE node_id = ?")
        .run(request.capacity, nowMs, nodeId);
      const markRunning = this.db.prepare(
        "UPDATE launches SET state = 'running' WHERE launch_id = ? AND node_id = ? AND state = 'assigned'",
      );
      const markExited = this.db.prepare(
        `UPDATE launches SET state = 'ended', end_proof = 'exited', ended_at_ms = ?
         WHERE launch_id = ? AND node_id = ? AND state <> 'ended'`,
      );
      let changes = 0;
      for (const { launchId, state } of request.brains) {
        const { changes: n } =
          state === "exited"
            ? markExited.run(nowMs, launchId, nodeId)
            : markRunning.run(launchId, nodeId);
        changes += Number(n);
      }
      return changes > 0;
    });
  }

  desired(nodeId: string, term: number): DesiredBrain[] {
    return this.inTx(() => {
      this.requireTerm(nodeId, term);
      const rows = this.db
        .prepare("SELECT * FROM launches WHERE node_id = ? AND state <> 'ended' ORDER BY seq")
        .all(nodeId) as unknown as LaunchRow[];
      return rows.map((row) => ({
        launchId: row.launch_id,
        action: row.state === "assigned" ? "start" : row.state === "running" ? "keep" : "stop",
        dataSession: row.agent_id,
        imageDigest: row.image_digest,
      }));
    });
  }

  /** 节点仍连着，只是暂时没有事要它做。 */
  touchNode(nodeId: string, nowMs: number): void {
    this.db.prepare("UPDATE nodes SET last_seen_ms = MAX(last_seen_ms, ?) WHERE node_id = ?").run(nowMs, nodeId);
  }

  // ---------------------------------------------------------------- 启动授权

  /** 这次启动可以向网关要怎样的授权；已不该运行时抛出。 */
  launchRequest(nodeId: string, launchId: string): { agentId: string; request: LaunchRequest } {
    return this.inTx(() => {
      const launch = this.requireStartable(nodeId, launchId);
      return {
        agentId: launch.agent_id,
        request: {
          launchId,
          previousInstance: this.previousMayRun(launch) ? "unknown" : "terminated",
          dataOrigin: "same_volume",
        },
      };
    });
  }

  /** 授权已经拿到。其间这次启动若已结束，授权不能交给节点。 */
  markGranted(nodeId: string, launchId: string): void {
    this.inTx(() => {
      const { seq } = this.requireStartable(nodeId, launchId);
      this.db.prepare("UPDATE launches SET granted = 1 WHERE seq = ?").run(seq);
    });
  }

  /** 只看上一次拿到授权的启动：没有授权的从来没有运行过；更早的，网关在那次授权时已经等过。 */
  private previousMayRun(launch: LaunchRow): boolean {
    const last = this.db
      .prepare(
        "SELECT end_proof FROM launches WHERE agent_id = ? AND seq < ? AND granted = 1 ORDER BY seq DESC LIMIT 1",
      )
      .get(launch.agent_id, launch.seq) as Pick<LaunchRow, "end_proof"> | undefined;
    return last?.end_proof === "node_lost";
  }

  private requireStartable(nodeId: string, launchId: string): LaunchRow {
    const row = this.db
      .prepare(
        "SELECT * FROM launches WHERE launch_id = ? AND node_id = ? AND state IN ('assigned', 'running')",
      )
      .get(launchId, nodeId) as unknown as LaunchRow | undefined;
    if (!row) {
      throw new ProtocolInvariantError("LAUNCH_NOT_WANTED", "This launch should not run any more", false);
    }
    return row;
  }

  private requireTerm(nodeId: string, term: number): void {
    const row = this.db.prepare("SELECT term FROM nodes WHERE node_id = ?").get(nodeId) as
      | { term: number }
      | undefined;
    if (!row || Number(row.term) !== term) {
      throw new ProtocolInvariantError("NODE_TERM_STALE", "Another run of this node has registered", false);
    }
  }

  private liveLaunches(): LaunchRow[] {
    return this.db.prepare("SELECT * FROM launches WHERE state <> 'ended'").all() as unknown as LaunchRow[];
  }

  private inTx<T>(work: () => T): T {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const result = work();
      this.db.exec("COMMIT");
      return result;
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }
}
