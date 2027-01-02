/**
 * 大脑数据的当前版本，以及谁能写（规范 §6.7 第 1、6 点）。只有这里写 `sessions` 与 `packs`。
 *
 * 规则由 vmia 的 cloudfs 定义：打开一次任期加一，旧任期不能再提交；一次提交要么全做要么不做，
 * 返回即已落盘；同一个提交重发，得到同样的结果。数据包的内容在对象存储里，这里只记它们的清单。
 */
import { DatabaseSync } from "node:sqlite";

const SCHEMA_VERSION = 2;
const SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS sessions (
  session        TEXT PRIMARY KEY,
  term           INTEGER NOT NULL,
  version        INTEGER NOT NULL DEFAULT 0,
  committed_term INTEGER NOT NULL DEFAULT 0,
  log_position   TEXT NOT NULL DEFAULT '0',
  last_commit    TEXT
);
CREATE TABLE IF NOT EXISTS packs (
  position  INTEGER PRIMARY KEY AUTOINCREMENT,
  session   TEXT NOT NULL,
  pack_id   TEXT NOT NULL,
  pack_json TEXT NOT NULL,
  UNIQUE (session, pack_id)
);
-- 已永久结束的会话；名字不能再用
CREATE TABLE IF NOT EXISTS ended_sessions (
  session     TEXT PRIMARY KEY,
  ended_at_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_packs_session ON packs (session, position);
`;

/** 64 位整数一律是十进制字符串：JavaScript 的数放不下。 */
export interface Pack {
  readonly id: string;
  readonly [field: string]: unknown;
}

export interface OpenedSession {
  readonly term: string;
  readonly version: string;
  readonly committed_term: string;
  readonly log_position: string;
  readonly pack_count: number;
}

export interface SessionCommit {
  readonly term: string;
  readonly base_version: string;
  readonly commit: string;
  readonly log_position: string;
  readonly added: Pack;
  readonly removed: readonly string[];
}

/** 实例收到后会放弃会话并结束，因此只用于“已被别人接管”或“会话已永久结束”，不能用来表示别的错误。 */
export class SessionConflict extends Error {
  readonly reason: "stale_term" | "stale_version";

  constructor(reason: SessionConflict["reason"]) {
    super(reason);
    this.reason = reason;
  }
}

/** 提交本身不合法（如重复 `pack_id`）；应返回 400 而不是 503，防止客户端无限重试。 */
export class InvalidCommitError extends Error {
  constructor(message: string) {
    super(message);
  }
}

interface SessionRow {
  readonly term: number;
  readonly version: number;
  readonly committed_term: number;
  readonly log_position: string;
  readonly last_commit: string | null;
}

export class SessionStore {
  private readonly db: DatabaseSync;

  constructor(dbPath: string) {
    this.db = new DatabaseSync(dbPath);
    // 大脑把“已提交”当作“机器没了也还在”，所以每次提交都必须落盘。
    this.db.exec("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA busy_timeout = 5000;");
    this.inTx(() => {
      const { user_version } = this.db.prepare("PRAGMA user_version").get() as {
        user_version: number;
      };
      if (Number(user_version) > SCHEMA_VERSION) {
        throw new Error(`Database version ${user_version} is newer than supported ${SCHEMA_VERSION}`);
      }
      this.db.exec(SCHEMA_SQL);
      this.db.exec(`PRAGMA user_version = ${SCHEMA_VERSION}`);
    });
  }

  /** 成为新的写者；此前的写者在下一次提交时被拒绝。会话不存在时建立。 */
  open(session: string): OpenedSession {
    return this.inTx(() => {
      if (this.db.prepare("SELECT 1 FROM ended_sessions WHERE session = ?").get(session)) {
        throw new SessionConflict("stale_term");
      }
      const row = this.db
        .prepare(
          `INSERT INTO sessions (session, term) VALUES (?, 1)
           ON CONFLICT (session) DO UPDATE SET term = term + 1
           RETURNING *`,
        )
        .get(session) as unknown as SessionRow;
      const { count } = this.db
        .prepare("SELECT COUNT(*) AS count FROM packs WHERE session = ?")
        .get(session) as { count: number };
      return {
        term: String(row.term),
        version: String(row.version),
        committed_term: String(row.committed_term),
        log_position: row.log_position,
        pack_count: Number(count),
      };
    });
  }

  /** 按提交顺序列出当前版本的包。别的版本已经不存在；已永久结束的会话一律拒绝。 */
  packs(session: string, version: string, first: number, count: number): Pack[] {
    return this.inTx(() => {
      if (this.db.prepare("SELECT 1 FROM ended_sessions WHERE session = ?").get(session)) {
        throw new SessionConflict("stale_term");
      }
      if (String(this.find(session)?.version ?? 0) !== version) {
        throw new SessionConflict("stale_version");
      }
      const rows = this.db
        .prepare("SELECT pack_json FROM packs WHERE session = ? ORDER BY position LIMIT ? OFFSET ?")
        .all(session, count, first) as { pack_json: string }[];
      return rows.map((row) => JSON.parse(row.pack_json) as Pack);
    });
  }

  commit(session: string, request: SessionCommit): { readonly version: string } {
    return this.inTx(() => {
      const row = this.find(session);
      // 应答丢失后的重发。此时可能已被接管，但那次提交确实成功了。
      if (row && row.last_commit === request.commit) return { version: String(row.version) };
      if (!row || String(row.term) !== request.term) throw new SessionConflict("stale_term");
      if (String(row.version) !== request.base_version) throw new SessionConflict("stale_version");
      const remove = this.db.prepare("DELETE FROM packs WHERE session = ? AND pack_id = ?");
      for (const id of request.removed) remove.run(session, id);
      try {
        this.db
          .prepare("INSERT INTO packs (session, pack_id, pack_json) VALUES (?, ?, ?)")
          .run(session, request.added.id, JSON.stringify(request.added));
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        if (msg.includes("UNIQUE") || (err as { errcode?: number })?.errcode === 2067) {
          throw new InvalidCommitError("duplicate_pack_id");
        }
        throw err;
      }
      this.db
        .prepare(
          `UPDATE sessions SET version = version + 1, committed_term = term, log_position = ?, last_commit = ?
           WHERE session = ?`,
        )
        .run(request.log_position, request.commit, session);
      return { version: String(row.version + 1) };
    });
  }

  /** 永久结束会话：清单删除，此后不能再打开或提交，于是对象存储里的内容可以放心删除。可以重复调用。 */
  end(session: string, nowMs: number): Record<string, never> {
    return this.inTx(() => {
      this.db.prepare("INSERT INTO ended_sessions VALUES (?, ?) ON CONFLICT DO NOTHING").run(session, nowMs);
      this.db.prepare("DELETE FROM packs WHERE session = ?").run(session);
      this.db.prepare("DELETE FROM sessions WHERE session = ?").run(session);
      return {};
    });
  }

  close(): void {
    this.db.close();
  }

  private find(session: string): SessionRow | undefined {
    return this.db.prepare("SELECT * FROM sessions WHERE session = ?").get(session) as unknown as
      | SessionRow
      | undefined;
  }

  private inTx<T>(run: () => T): T {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const result = run();
      this.db.exec("COMMIT");
      return result;
    } catch (err) {
      if (this.db.isTransaction) this.db.exec("ROLLBACK");
      throw err;
    }
  }
}
