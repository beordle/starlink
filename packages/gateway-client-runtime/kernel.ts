import { createHash, randomUUID } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import {
  CLIENT_REPLICA_SCHEMA_SQL,
  CLIENT_REPLICA_SCHEMA_VERSION,
} from "../gateway-contracts/schema.ts";
import {
  COMMAND_POLICIES,
  PROTOCOL_LIMITS,
  ProtocolInvariantError,
  computeCommandExecutionBudget,
  computeCommandPayloadSha256,
  assertRoutingIdentifierBounds,
  validateCompleteExpectedRecoveryScope,
  type CommandKind,
  type ConversationFolder,
  type ConversationSummaryView,
  type EventCompatibility,
  type ExpectedRecoveryScope,
  type GetDifferenceResponse,
  type MailboxCommand,
  type PtsCommitBatch,
  type RenderedApprovalTarget,
  type RunPromptDetailView,
  type TimelineItemView,
} from "../gateway-contracts/contracts.ts";
import type { StatelessAgentGateway } from "../../apps/agent-gateway/kernel.ts";

export type ApprovalCommandQueryResult =
  | TimelineItemView
  | {
      readonly status: "committed";
      readonly commandId: string;
      readonly originEventLogId: string;
      readonly itemId: string;
      readonly interactionId: string;
      readonly card: null;
      readonly detailStatus?: "agent_offline" | "detail_unavailable";
    };

export class ClientDatabaseRegistry {
  private readonly dbs = new Map<string, DatabaseSync>();
  private readonly dbDir?: string;

  constructor(dbDir?: string) {
    this.dbDir = dbDir;
  }

  openForScope(env: string, accountId: string): DatabaseSync {
    const scopeKey = `${env}::${accountId}`;
    let db = this.dbs.get(scopeKey);
    if (!db) {
      if (this.dbDir) {
        const safeName = `${env}__${accountId}`.replace(/[^a-zA-Z0-9._-]/g, "_");
        db = new DatabaseSync(`${this.dbDir}/${safeName}.sqlite`);
        db.exec("PRAGMA journal_mode = WAL;");
      } else {
        db = new DatabaseSync(":memory:");
      }
      this.dbs.set(scopeKey, db);
    }
    return db;
  }

  closeAll(): void {
    for (const db of this.dbs.values()) {
      try {
        db.close();
      } catch {
        // already closed
      }
    }
    this.dbs.clear();
  }
}

/**
 * v3.4 Pure SSOT Client Runtime:
 * - `local_conversations` & `local_timeline_items` write ONLY `row_json` (plus local cache staleness metadata),
 *   deriving all B-Tree indexed columns via SQLite `GENERATED ALWAYS AS (json_extract(row_json, ...)) VIRTUAL`
 *   so sort/revision columns can NEVER drift from `row_json`!
 * - `local_pending_commands` enforces `COMMAND_POLICIES[command_kind].ttlMs` via client local monotonic elapsed time
 *   so a stale offline `turn.interrupt` queued while the phone had no signal expires locally after 15m (T44)!
 */
export class GatewayClientRuntime {
  readonly env: string;
  readonly accountId: string;
  readonly deviceId: string;
  readonly bootId: string;
  readonly db: DatabaseSync;
  private readonly streamOverlay = new Map<string, string>();
  private shellLiveAgents = new Set<string>();
  private readonly monotonicClock?: () => number;
  private readonly wallClock?: () => number;
  private readonly maxClockUncertaintyMs: number;
  private lastServerClockAnchor: { serverMs: number; monotonicMs: number } | null = null;
  public hasAuthoritativeSync = false;

  constructor(opts: {
    env: string;
    accountId: string;
    deviceId: string;
    registry: ClientDatabaseRegistry;
    bootId?: string;
    monotonicClock?: () => number;
    wallClock?: () => number;
    maxClockUncertaintyMs?: number;
  }) {
    this.env = opts.env;
    this.accountId = opts.accountId;
    this.deviceId = opts.deviceId;
    // v4.8 Probes D & D2 Fix: Never fabricate a deterministic deviceId-based `bootId` across distinct runtime instances!
    // Without an explicit shared `bootId`, a newly constructed runtime cannot prove OS monotonic clock continuity.
    this.bootId = opts.bootId ?? `boot_${opts.deviceId}_ephemeral_${randomUUID()}`;
    this.monotonicClock = opts.monotonicClock;
    this.wallClock = opts.wallClock;
    this.maxClockUncertaintyMs = Math.max(0, opts.maxClockUncertaintyMs ?? 0);
    this.db = opts.registry.openForScope(opts.env, opts.accountId);
    this.initSchema();
  }

  /**
   * v4.9 Probe D Transactional Pre-Read Schema Migration:
   * Upgrades pre-v4.8/v4.9 SQLite client replica databases in place inside `BEGIN IMMEDIATE` without dropping
   * frozen approval intents (`local_approval_commands`) or pending offline commands (`local_pending_commands`).
   * When upgrading a legacy `local_agent_cursors` table that lacked `epoch_rotation_seen`, any pre-existing cursor
   * rows cannot be proven never-rotated, so they are conservatively initialized to `epoch_rotation_seen = 1`
   * (requiring render-time `renderedTarget` on new first-time approvals).
   */
  private initSchema(): void {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const verRow = this.db.prepare("PRAGMA user_version").get() as { user_version: number };
      const existingVersion = Number(verRow.user_version);
      if (!Number.isInteger(existingVersion) || existingVersion < 0) {
        throw new ProtocolInvariantError(
          "CLIENT_SCHEMA_CORRUPT",
          `Invalid client replica SQLite user_version=${String(verRow.user_version)}`,
          false,
        );
      }
      if (existingVersion > CLIENT_REPLICA_SCHEMA_VERSION) {
        throw new ProtocolInvariantError(
          "CLIENT_SCHEMA_NEWER",
          `Client replica user_version=${existingVersion} is newer than supported ${CLIENT_REPLICA_SCHEMA_VERSION}; upgrade client before opening`,
          false,
        );
      }
      const existingCursorCols = new Set(
        (
          this.db.prepare("PRAGMA table_info(local_agent_cursors)").all() as {
            name: string;
          }[]
        ).map((c) => String(c.name)),
      );
      const hadLegacyCursorsTable = existingCursorCols.size > 0;

      const existingConvCols = new Set(
        (
          this.db.prepare("PRAGMA table_info(local_conversations)").all() as {
            name: string;
          }[]
        ).map((c) => String(c.name)),
      );
      const hadLegacyConvTable = existingConvCols.size > 0;
      const existingItemCols = new Set(
        (
          this.db.prepare("PRAGMA table_info(local_timeline_items)").all() as {
            name: string;
          }[]
        ).map((c) => String(c.name)),
      );
      const hadLegacyItemTable = existingItemCols.size > 0;

      if (hadLegacyConvTable && !existingConvCols.has("synced_event_log_id")) {
        this.db.exec(
          "ALTER TABLE local_conversations ADD COLUMN synced_event_log_id TEXT NOT NULL DEFAULT ''",
        );
      }
      if (hadLegacyItemTable && !existingItemCols.has("synced_event_log_id")) {
        this.db.exec(
          "ALTER TABLE local_timeline_items ADD COLUMN synced_event_log_id TEXT NOT NULL DEFAULT ''",
        );
      }

      // v5.2 Provenance-Safe Migration to Schema 410 (`v5.1` Probe A):
      // NEVER infer or backfill row provenance (`synced_event_log_id`) from `local_agent_cursors.event_log_id`!
      // Any database upgraded from `< 410` (including v5.0 DBs lacking `synced_event_log_id` AND v5.1 `409` DBs
      // that used cursor-based backfill) preserves offline drafts/cursors and display rows, while resetting all
      // pre-existing rows to `(synced_event_log_id = '', stale = 1, synced_revision = 0)` BEFORE installing
      // `BEFORE INSERT / BEFORE UPDATE` SQLite triggers (`CLIENT_ROW_SOURCE_REQUIRED`).
      if (
        (hadLegacyConvTable || hadLegacyItemTable) &&
        (existingVersion < CLIENT_REPLICA_SCHEMA_VERSION ||
          !existingConvCols.has("synced_event_log_id") ||
          !existingItemCols.has("synced_event_log_id"))
      ) {
        if (hadLegacyConvTable) {
          this.db.exec(
            "UPDATE local_conversations SET synced_event_log_id = '', timeline_stale = 1, cached_timeline_revision = 0",
          );
        }
        if (hadLegacyItemTable) {
          this.db.exec(
            "UPDATE local_timeline_items SET synced_event_log_id = '', stale = 1, synced_revision = 0",
          );
        }
      }

      this.db.exec(CLIENT_REPLICA_SCHEMA_SQL);

      if (hadLegacyCursorsTable) {
        if (!existingCursorCols.has("epoch_rotation_seen")) {
          this.db.exec(
            "ALTER TABLE local_agent_cursors ADD COLUMN epoch_rotation_seen INTEGER NOT NULL DEFAULT 0",
          );
          // Conservative SSOT migration rule: historical rotations on pre-v4.8 cursor rows were not recorded,
          // so require explicit `renderedTarget` on new first-time approvals for those pre-existing cursors.
          this.db.exec("UPDATE local_agent_cursors SET epoch_rotation_seen = 1");
        }
        if (!existingCursorCols.has("epoch_observed_at_ms")) {
          this.db.exec(
            "ALTER TABLE local_agent_cursors ADD COLUMN epoch_observed_at_ms INTEGER NOT NULL DEFAULT 0",
          );
        }
        if (!existingCursorCols.has("agent_online")) {
          this.db.exec(
            "ALTER TABLE local_agent_cursors ADD COLUMN agent_online INTEGER NOT NULL DEFAULT 1",
          );
        }
        if (!existingCursorCols.has("upgrade_required")) {
          this.db.exec(
            "ALTER TABLE local_agent_cursors ADD COLUMN upgrade_required INTEGER NOT NULL DEFAULT 0",
          );
        }
      }

      const pendingCols = new Set(
        (
          this.db.prepare("PRAGMA table_info(local_pending_commands)").all() as {
            name: string;
          }[]
        ).map((c) => String(c.name)),
      );
      if (pendingCols.size > 0) {
        if (!pendingCols.has("origin_event_log_id")) {
          this.db.exec("ALTER TABLE local_pending_commands ADD COLUMN origin_event_log_id TEXT");
        }
        if (!pendingCols.has("enqueued_boot_id")) {
          this.db.exec(
            "ALTER TABLE local_pending_commands ADD COLUMN enqueued_boot_id TEXT NOT NULL DEFAULT ''",
          );
        }
        if (!pendingCols.has("enqueued_monotonic_ms")) {
          this.db.exec("ALTER TABLE local_pending_commands ADD COLUMN enqueued_monotonic_ms REAL");
        }
        if (!pendingCols.has("enqueued_wall_clock_ms")) {
          this.db.exec(
            "ALTER TABLE local_pending_commands ADD COLUMN enqueued_wall_clock_ms INTEGER NOT NULL DEFAULT 0",
          );
        }
        if (!pendingCols.has("enqueued_server_clock_ms")) {
          this.db.exec(
            "ALTER TABLE local_pending_commands ADD COLUMN enqueued_server_clock_ms INTEGER",
          );
        }
      }

      this.db.exec(`PRAGMA user_version = ${CLIENT_REPLICA_SCHEMA_VERSION}`);
      this.db.exec("COMMIT");
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }

  private recordServerClockAnchor(gateway: StatelessAgentGateway): void {
    const serverMs = gateway.peekAuthoritativeNowMs();
    if (serverMs !== undefined && this.monotonicClock) {
      this.lastServerClockAnchor = { serverMs, monotonicMs: this.monotonicClock() };
    }
  }

  private estimateEnqueuedServerClockMs(): number | null {
    if (!this.lastServerClockAnchor || !this.monotonicClock) {
      return null;
    }
    const deltaMono = this.monotonicClock() - this.lastServerClockAnchor.monotonicMs;
    if (deltaMono < 0) {
      return null;
    }
    return Math.round(this.lastServerClockAnchor.serverMs + deltaMono);
  }

  getCursor(agentId: string): { eventLogId: string | null; afterPts: number | null } {
    const row = this.db
      .prepare("SELECT event_log_id, last_pts FROM local_agent_cursors WHERE agent_id = ?")
      .get(agentId) as { event_log_id: string; last_pts: number } | undefined;
    return row
      ? { eventLogId: row.event_log_id, afterPts: Number(row.last_pts) }
      : { eventLogId: null, afterPts: null };
  }

  syncWithAgent(
    gateway: StatelessAgentGateway,
    agentId: string,
    opts?: { maxBytes?: number; hotWindowLimit?: number },
  ): void {
    while (true) {
      const cur = this.getCursor(agentId);
      const diff = gateway.routeToActiveAgent(this.accountId, agentId, (host) =>
        host.getDifference({
          eventLogId: cur.eventLogId,
          afterPts: cur.afterPts,
          maxBytes: opts?.maxBytes,
          hotWindowLimit: opts?.hotWindowLimit,
        }),
      );
      this.applyDifference(diff, cur);
      if (diff.kind === "too_long" || !diff.hasMore) {
        const updated = this.getCursor(agentId);
        this.shellLiveAgents.add(agentId);
        this.setAgentOnlineState(agentId, true);
        this.hasAuthoritativeSync = true;
        this.recordServerClockAnchor(gateway);
        gateway.markSyncReady(
          this.deviceId,
          agentId,
          updated.eventLogId!,
          updated.afterPts!,
        );
        break;
      }
    }
  }

  setAgentOnlineState(agentId: string, online: boolean): void {
    this.db
      .prepare("UPDATE local_agent_cursors SET agent_online = ? WHERE agent_id = ?")
      .run(online ? 1 : 0, agentId);
    if (!online) {
      this.shellLiveAgents.delete(agentId);
    }
  }

  markAgentSyncedFromRemote(agentId: string, serverNowMs: number): void {
    this.shellLiveAgents.add(agentId);
    this.setAgentOnlineState(agentId, true);
    this.hasAuthoritativeSync = true;
    if (this.monotonicClock) {
      this.lastServerClockAnchor = { serverMs: serverNowMs, monotonicMs: this.monotonicClock() };
    }
  }

  applyRemoteNotifyBatch(frame: {
    agentId: string;
    eventLogId: string;
    prevPts: number;
    toPts: number;
    batch: PtsCommitBatch;
    serverNowMs: number;
  }): "applied" | "gap_needs_resync" {
    const cur = this.getCursor(frame.agentId);
    if (cur.eventLogId !== frame.eventLogId || cur.afterPts !== frame.prevPts) {
      return "gap_needs_resync";
    }
    this.assertAgentNotUpgradeLockedForEpoch(frame.agentId, frame.eventLogId);
    this.applyDeltaBatches(frame.agentId, frame.eventLogId, [frame.batch], frame.toPts, cur);
    if (this.monotonicClock) {
      this.lastServerClockAnchor = {
        serverMs: frame.serverNowMs,
        monotonicMs: this.monotonicClock(),
      };
    }
    return "applied";
  }

  applyNotifyData(
    gateway: StatelessAgentGateway,
    frame: {
      agentId: string;
      eventLogId: string;
      prevPts: number;
      toPts: number;
      batch: PtsCommitBatch;
    },
  ): void {
    const cur = this.getCursor(frame.agentId);
    if (cur.eventLogId !== frame.eventLogId || cur.afterPts !== frame.prevPts) {
      this.syncWithAgent(gateway, frame.agentId);
      return;
    }
    this.assertAgentNotUpgradeLockedForEpoch(frame.agentId, frame.eventLogId);
    this.applyDeltaBatches(frame.agentId, frame.eventLogId, [frame.batch], frame.toPts, cur);
    this.recordServerClockAnchor(gateway);
    gateway.ackSync(this.deviceId, frame.agentId, frame.eventLogId, frame.toPts);
  }

  applyDifference(
    diff: GetDifferenceResponse,
    expectedCursor?: { readonly eventLogId: string | null; readonly afterPts: number | null },
  ): void {
    if (diff.kind === "too_long") {
      this.db.exec("BEGIN IMMEDIATE");
      try {
        const prevCursor = this.getCursor(diff.agentId);
        if (
          expectedCursor !== undefined &&
          (prevCursor.eventLogId !== expectedCursor.eventLogId ||
            prevCursor.afterPts !== expectedCursor.afterPts)
        ) {
          throw new ProtocolInvariantError(
            "STALE_EVENT_LOG_RELOAD_REQUIRED",
            `Local sync cursor for '${diff.agentId}' changed while getDifference was in flight; retry sync`,
            true,
          );
        }
        const epochRotated =
          prevCursor.eventLogId !== null && prevCursor.eventLogId !== diff.eventLogId;
        if (!epochRotated) {
          this.assertAgentNotUpgradeLockedForEpoch(diff.agentId, diff.eventLogId);
        }

        if (epochRotated) {
          this.db
            .prepare("DELETE FROM local_timeline_items WHERE agent_id = ?")
            .run(diff.agentId);
          this.db
            .prepare("DELETE FROM local_timeline_holes WHERE agent_id = ?")
            .run(diff.agentId);
        } else {
          // Purge known foreign-epoch rows (`synced_event_log_id != '' AND synced_event_log_id != diff.eventLogId`),
          // while preserving migrated legacy rows (`synced_event_log_id = ''`) as `stale = 1` display cache until range revalidation!
          this.db
            .prepare(
              "DELETE FROM local_timeline_items WHERE agent_id = ? AND synced_event_log_id != '' AND synced_event_log_id != ?",
            )
            .run(diff.agentId, diff.eventLogId);
          this.db
            .prepare("UPDATE local_conversations SET timeline_stale = 1 WHERE agent_id = ?")
            .run(diff.agentId);
          this.db
            .prepare("UPDATE local_timeline_items SET stale = 1 WHERE agent_id = ?")
            .run(diff.agentId);
        }

        const priorRevisions = new Map<string, number>();
        const priorRows = this.db
          .prepare(
            "SELECT conversation_id, cached_timeline_revision FROM local_conversations WHERE agent_id = ? AND synced_event_log_id = ?",
          )
          .all(diff.agentId, diff.eventLogId) as {
          conversation_id: string;
          cached_timeline_revision: number;
        }[];
        for (const r of priorRows) {
          priorRevisions.set(r.conversation_id, Number(r.cached_timeline_revision));
        }

        this.db
          .prepare("DELETE FROM local_conversations WHERE agent_id = ?")
          .run(diff.agentId);
        this.db
          .prepare("DELETE FROM local_chat_list_holes WHERE agent_id = ?")
          .run(diff.agentId);

        for (const conv of diff.conversations) {
          const prevCachedRev = epochRotated
            ? 0
            : (priorRevisions.get(conv.conversationId) ?? 0);
          // v5.1 Row-Level Evidence SSOT (`Probe B`):
          // NEVER trust conversation-level `prevCachedRev === conv.timelineRevision` alone to clear `stale = 0`!
          // Only rows individually proven at `(synced_event_log_id === diff.eventLogId, synced_revision >= conv.timelineRevision)` may become `stale = 0`.
          if (!epochRotated) {
            this.db
              .prepare(
                `UPDATE local_timeline_items
                 SET stale = CASE
                   WHEN synced_event_log_id = ? AND synced_revision >= ? THEN 0
                   ELSE 1
                 END
                 WHERE agent_id = ? AND conversation_id = ?`,
              )
              .run(diff.eventLogId, conv.timelineRevision, diff.agentId, conv.conversationId);
          }
          this.reconcileTailHoleInternal(diff.agentId, conv.conversationId, conv.maxConvSeq);
          const staleRowCnt = Number(
            (
              this.db
                .prepare(
                  "SELECT COUNT(*) AS cnt FROM local_timeline_items WHERE agent_id = ? AND conversation_id = ? AND stale = 1",
                )
                .get(diff.agentId, conv.conversationId) as { cnt: number }
            ).cnt,
          );
          const holeCnt = Number(
            (
              this.db
                .prepare(
                  "SELECT COUNT(*) AS cnt FROM local_timeline_holes WHERE agent_id = ? AND conversation_id = ?",
                )
                .get(diff.agentId, conv.conversationId) as { cnt: number }
            ).cnt,
          );
          const verifiedItemCnt = Number(
            (
              this.db
                .prepare(
                  "SELECT COUNT(*) AS cnt FROM local_timeline_items WHERE agent_id = ? AND conversation_id = ? AND stale = 0 AND synced_event_log_id = ? AND synced_revision >= ?",
                )
                .get(
                  diff.agentId,
                  conv.conversationId,
                  diff.eventLogId,
                  conv.timelineRevision,
                ) as { cnt: number }
            ).cnt,
          );
          const fullyVerified =
            !epochRotated &&
            holeCnt === 0 &&
            staleRowCnt === 0 &&
            (conv.maxConvSeq > 0
              ? verifiedItemCnt === conv.maxConvSeq
              : prevCachedRev === conv.timelineRevision && prevCachedRev > 0);
          const nextCachedRev = fullyVerified ? conv.timelineRevision : Math.min(prevCachedRev, conv.timelineRevision);
          const isStale = staleRowCnt > 0 || (prevCachedRev > 0 && conv.timelineRevision > prevCachedRev) ? 1 : 0;
          this.upsertConversationRowInternal(conv, nextCachedRev, isStale, diff.eventLogId);
        }

        const holesByFolder: Partial<
          Record<
            ConversationFolder,
            { pinOrder: number; lastActivityAtMs: number; conversationId: string } | null
          >
        > = diff.chatListHoles ?? { primary: diff.chatListHole };
        for (const folder of ["primary", "automation", "archived"] as const) {
          const hole = holesByFolder[folder];
          if (hole) {
            this.db
              .prepare(
                `INSERT INTO local_chat_list_holes
                 (agent_id, folder, upper_pin_order, upper_activity_at_ms, upper_conversation_id)
                 VALUES (?, ?, ?, ?, ?)`,
              )
              .run(
                diff.agentId,
                folder,
                hole.pinOrder,
                hole.lastActivityAtMs,
                hole.conversationId,
              );
          }
        }

        const observedEpochAtMs = epochRotated && this.wallClock ? this.wallClock() : 0;
        this.db
          .prepare(
            `INSERT INTO local_agent_cursors (agent_id, event_log_id, last_pts, epoch_rotation_seen, epoch_observed_at_ms, upgrade_required)
             VALUES (?, ?, ?, ?, ?, 0)
             ON CONFLICT(agent_id) DO UPDATE SET
               event_log_id = excluded.event_log_id,
               last_pts = excluded.last_pts,
               epoch_rotation_seen = CASE WHEN ? = 1 THEN 1 ELSE local_agent_cursors.epoch_rotation_seen END,
               epoch_observed_at_ms = CASE WHEN ? = 1 THEN excluded.epoch_observed_at_ms ELSE local_agent_cursors.epoch_observed_at_ms END,
               upgrade_required = CASE WHEN ? = 1 THEN 0 ELSE local_agent_cursors.upgrade_required END`,
          )
          .run(
            diff.agentId,
            diff.eventLogId,
            diff.snapshotPts,
            epochRotated ? 1 : 0,
            observedEpochAtMs,
            epochRotated ? 1 : 0,
            epochRotated ? 1 : 0,
            epochRotated ? 1 : 0,
          );

        this.db.exec("COMMIT");
      } catch (err) {
        this.db.exec("ROLLBACK");
        throw err;
      }
      return;
    }

    this.applyDeltaBatches(diff.agentId, diff.eventLogId, diff.batches, diff.toPts, expectedCursor);
  }

  private static readonly KNOWN_ITEM_KINDS = new Set([
    "user_message",
    "assistant_message",
    "tool_call_group",
    "interaction_card",
    "command_rejected_notice",
    "unknown_item",
  ]);

  private normalizeTimelineItemForClientVersion(rawItem: TimelineItemView): TimelineItemView {
    const rawKind = (rawItem.payload as { kind: string }).kind;
    if (GatewayClientRuntime.KNOWN_ITEM_KINDS.has(rawKind)) {
      return rawItem;
    }
    return {
      ...rawItem,
      payload: {
        kind: "unknown_item",
        originalKind: rawKind,
        rawPayloadJson: JSON.stringify(rawItem.payload),
      },
    };
  }

  isAgentUpgradeRequired(agentId: string): boolean {
    const row = this.db
      .prepare("SELECT upgrade_required FROM local_agent_cursors WHERE agent_id = ?")
      .get(agentId) as { upgrade_required: number } | undefined;
    return row ? Number(row.upgrade_required) === 1 : false;
  }

  /**
   * v5.3 Epoch-Scoped Critical Compatibility Fence (`Probe S1`):
   * Once an unknown `compatibility.critical = true` top-level event latches `upgrade_required = 1` on `(agent_id, event_log_id)`,
   * NO same-epoch `TooLongSnapshot`, `applyNotifyData`, `revalidateTimelineRange`, `paginateOlderUnifiedChatList`,
   * `inspectRunFullPrompt`, `bindRenderedApprovalTarget`, `clickApprovalOnClient`, or `resumeConversationQueueOnClient`
   * may bypass the lock or advance `last_pts` past the unread critical barrier! Only a client upgrade or an authoritative
   * Host rotation to a brand-new `eventLogId` (`targetEventLogId !== row.event_log_id`) lifts that epoch's lock.
   */
  public assertAgentNotUpgradeLockedForEpoch(
    agentId: string,
    targetEventLogId?: string | null,
  ): void {
    const row = this.db
      .prepare(
        "SELECT event_log_id, upgrade_required FROM local_agent_cursors WHERE agent_id = ?",
      )
      .get(agentId) as { event_log_id: string; upgrade_required: number } | undefined;
    if (!row || Number(row.upgrade_required) !== 1) {
      return;
    }
    if (
      targetEventLogId === undefined ||
      targetEventLogId === null ||
      targetEventLogId === row.event_log_id
    ) {
      this.shellLiveAgents.delete(agentId);
      throw new ProtocolInvariantError(
        "CLIENT_UPGRADE_REQUIRED_CRITICAL_EVENT",
        `Agent '${agentId}' is locked on eventLogId '${row.event_log_id}' pending client upgrade for an unread critical event`,
        false,
      );
    }
  }

  private applyDeltaBatches(
    agentId: string,
    eventLogId: string,
    batches: readonly PtsCommitBatch[],
    toPts: number,
    expectedCursor?: { readonly eventLogId: string | null; readonly afterPts: number | null },
  ): void {
    const windowTargetRevByConv = new Map<string, number>();
    for (const batch of batches) {
      for (const ev of batch.events) {
        if (ev.eventKind === "conv_upsert") {
          windowTargetRevByConv.set(ev.conversationId, ev.summary.timelineRevision);
        }
      }
    }

    let committedUpgradeLatch = false;
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const curInTx = this.getCursor(agentId);
      if (
        expectedCursor !== undefined &&
        (curInTx.eventLogId !== expectedCursor.eventLogId ||
          curInTx.afterPts !== expectedCursor.afterPts)
      ) {
        throw new ProtocolInvariantError(
          "STALE_EVENT_LOG_RELOAD_REQUIRED",
          `Local sync cursor for '${agentId}' changed while delta fetch was in flight; retry sync`,
          true,
        );
      }
      if (curInTx.eventLogId !== null && curInTx.eventLogId !== eventLogId) {
        throw new ProtocolInvariantError(
          "STALE_EVENT_LOG_RELOAD_REQUIRED",
          `Cannot apply delta for '${eventLogId}' onto local cursor '${curInTx.eventLogId}'`,
          false,
        );
      }
      this.assertAgentNotUpgradeLockedForEpoch(agentId, eventLogId);
      if (
        curInTx.eventLogId === eventLogId &&
        curInTx.afterPts !== null &&
        toPts < curInTx.afterPts
      ) {
        this.db.exec("COMMIT");
        return;
      }

      // v5.2 Write-TX Validated Upgrade Latch (`v5.1` Probe B):
      // NEVER mutate `upgrade_required` before verifying under `BEGIN IMMEDIATE` that `eventLogId` and `expectedCursor`
      // still match the current cursor! Stale pre-rotation critical events throw `STALE_EVENT_LOG_RELOAD_REQUIRED` above
      // without polluting the new log's `upgrade_required` flag.
      for (const batch of batches) {
        for (const ev of batch.events) {
          const rawEv = ev as {
            readonly eventKind: string;
            readonly compatibility?: EventCompatibility;
          };
          const knownTopLevel =
            rawEv.eventKind === "item_upsert" ||
            rawEv.eventKind === "conv_upsert" ||
            rawEv.eventKind === "conv_delete";
          if (!knownTopLevel && rawEv.compatibility?.critical === true) {
            this.db
              .prepare(
                `INSERT INTO local_agent_cursors (agent_id, event_log_id, last_pts, agent_online, upgrade_required)
                 VALUES (?, ?, 0, 1, 1)
                 ON CONFLICT(agent_id) DO UPDATE SET upgrade_required = 1`,
              )
              .run(agentId, eventLogId);
            this.db.exec("COMMIT");
            committedUpgradeLatch = true;
            this.shellLiveAgents.delete(agentId);
            throw new ProtocolInvariantError(
              "CLIENT_UPGRADE_REQUIRED_CRITICAL_EVENT",
              `Received unknown critical top-level event ${rawEv.eventKind}; halting cursor advance`,
              false,
            );
          }
        }
      }

      // Scope `updatedItemConvs` across the ENTIRE coalesced `batches` window so cross-batch coalescing never falsely marks fresh items `stale = 1`!
      const updatedItemConvs = new Set<string>();
      for (const batch of batches) {
        for (const ev of batch.events) {
          if (ev.eventKind === "item_upsert") {
            updatedItemConvs.add(ev.conversationId);
            this.applyItemUpsertInternal(
              this.normalizeTimelineItemForClientVersion(ev.item),
              windowTargetRevByConv.get(ev.conversationId) ?? 0,
              eventLogId,
            );
          } else if (ev.eventKind === "conv_delete") {
            this.db
              .prepare(
                "DELETE FROM local_conversations WHERE agent_id = ? AND conversation_id = ?",
              )
              .run(agentId, ev.conversationId);
            this.db
              .prepare(
                "DELETE FROM local_timeline_items WHERE agent_id = ? AND conversation_id = ?",
              )
              .run(agentId, ev.conversationId);
            this.db
              .prepare(
                "DELETE FROM local_timeline_holes WHERE agent_id = ? AND conversation_id = ?",
              )
              .run(agentId, ev.conversationId);
          } else if (ev.eventKind === "conv_upsert") {
            const existing = this.db
              .prepare(
                "SELECT cached_timeline_revision, timeline_stale, timeline_revision, synced_event_log_id FROM local_conversations WHERE agent_id = ? AND conversation_id = ?",
              )
              .get(agentId, ev.conversationId) as
              | {
                  cached_timeline_revision: number;
                  timeline_stale: number;
                  timeline_revision: number;
                  synced_event_log_id: string;
                }
              | undefined;
            const sameConvEpoch = existing !== undefined && existing.synced_event_log_id === eventLogId;
            const prevConvRev = sameConvEpoch ? Number(existing.timeline_revision) : 0;
            let cachedRev = sameConvEpoch ? Number(existing.cached_timeline_revision) : 0;
            let stale = sameConvEpoch ? Number(existing.timeline_stale) : 0;
            // Reconcile tail holes BEFORE checking `holeCnt === 0`! (v3.7 P0-4)
            this.reconcileTailHoleInternal(
              agentId,
              ev.conversationId,
              ev.summary.maxConvSeq,
            );
            if (updatedItemConvs.has(ev.conversationId)) {
              // Advance `synced_revision` ONLY on rows that were ALREADY verified at `prevConvRev` on `eventLogId` (or just upserted in this window);
              // any lagging row (`synced_revision < prevConvRev` or foreign `synced_event_log_id`) must remain/become `stale = 1`!
              if (prevConvRev > 0) {
                this.db
                  .prepare(
                    `UPDATE local_timeline_items
                     SET stale = 1
                     WHERE agent_id = ? AND conversation_id = ?
                       AND (synced_event_log_id != ? OR synced_revision < ?)`,
                  )
                  .run(agentId, ev.conversationId, eventLogId, prevConvRev);
                this.db
                  .prepare(
                    `UPDATE local_timeline_items
                     SET synced_revision = ?
                     WHERE agent_id = ? AND conversation_id = ?
                       AND stale = 0 AND synced_event_log_id = ? AND synced_revision >= ?`,
                  )
                  .run(
                    ev.summary.timelineRevision,
                    agentId,
                    ev.conversationId,
                    eventLogId,
                    prevConvRev,
                  );
              } else {
                this.db
                  .prepare(
                    `UPDATE local_timeline_items
                     SET stale = 1
                     WHERE agent_id = ? AND conversation_id = ?
                       AND (synced_event_log_id != ? OR synced_revision < ?)`,
                  )
                  .run(
                    agentId,
                    ev.conversationId,
                    eventLogId,
                    ev.summary.timelineRevision,
                  );
              }
              const holeCnt = Number(
                (
                  this.db
                    .prepare(
                      "SELECT COUNT(*) AS cnt FROM local_timeline_holes WHERE agent_id = ? AND conversation_id = ?",
                    )
                    .get(agentId, ev.conversationId) as { cnt: number }
                ).cnt,
              );
              const staleCnt = Number(
                (
                  this.db
                    .prepare(
                      "SELECT COUNT(*) AS cnt FROM local_timeline_items WHERE agent_id = ? AND conversation_id = ? AND stale = 1",
                    )
                    .get(agentId, ev.conversationId) as { cnt: number }
                ).cnt,
              );
              if (holeCnt === 0 && staleCnt === 0 && stale === 0) {
                cachedRev = ev.summary.timelineRevision;
              } else if (staleCnt > 0) {
                stale = 1;
              }
            } else if (
              sameConvEpoch &&
              prevConvRev > 0 &&
              ev.summary.timelineRevision === prevConvRev
            ) {
              // Metadata-only `conv_upsert` (`markRead` / `updateMeta` where `timelineRevision` did not change):
              // per-row `synced_revision` evidence remains untouched!
            } else if (cachedRev > 0 && ev.summary.timelineRevision > cachedRev) {
              stale = 1;
              this.db
                .prepare(
                  "UPDATE local_timeline_items SET stale = 1 WHERE agent_id = ? AND conversation_id = ?",
                )
                .run(agentId, ev.conversationId);
            }
            this.upsertConversationRowInternal(ev.summary, cachedRev, stale, eventLogId);
          }
        }
      }
      this.db
        .prepare(
          `INSERT INTO local_agent_cursors (agent_id, event_log_id, last_pts)
           VALUES (?, ?, ?)
           ON CONFLICT(agent_id) DO UPDATE SET event_log_id = excluded.event_log_id, last_pts = excluded.last_pts`,
        )
        .run(agentId, eventLogId, toPts);
      this.db.exec("COMMIT");
    } catch (err) {
      if (!committedUpgradeLatch) {
        this.db.exec("ROLLBACK");
      }
      throw err;
    }
  }

  /**
   * Pure SSOT write: writes ONLY `row_json` (plus cache-staleness & provenance tracking), while SQLite automatically computes all virtual B-Tree index columns!
   */
  private upsertConversationRowInternal(
    conv: ConversationSummaryView,
    cachedTimelineRevision: number,
    timelineStale: number,
    syncedEventLogId = "",
  ): void {
    this.db
      .prepare(
        `INSERT INTO local_conversations
         (agent_id, conversation_id, row_json, cached_timeline_revision, timeline_stale, synced_event_log_id)
         VALUES (?, ?, ?, ?, ?, ?)
         ON CONFLICT(agent_id, conversation_id) DO UPDATE SET
           row_json = excluded.row_json,
           cached_timeline_revision = excluded.cached_timeline_revision,
           timeline_stale = excluded.timeline_stale,
           synced_event_log_id = CASE WHEN excluded.synced_event_log_id != '' THEN excluded.synced_event_log_id ELSE local_conversations.synced_event_log_id END`,
      )
      .run(
        conv.agentId,
        conv.conversationId,
        JSON.stringify(conv),
        cachedTimelineRevision,
        timelineStale,
        syncedEventLogId,
      );
  }

  private applyItemUpsertInternal(
    item: TimelineItemView,
    syncedRevision = 0,
    syncedEventLogId = "",
  ): void {
    const existingMax = this.db
      .prepare(
        "SELECT MAX(conv_seq) AS max_seq FROM local_timeline_items WHERE agent_id = ? AND conversation_id = ?",
      )
      .get(item.agentId, item.conversationId) as { max_seq: number | null };

    const prevMaxSeq = existingMax.max_seq === null ? 0 : Number(existingMax.max_seq);
    if (item.convSeq > prevMaxSeq + 1) {
      this.mergeHoleIntervalInternal(
        item.agentId,
        item.conversationId,
        prevMaxSeq + 1,
        item.convSeq - 1,
      );
    }
    this.punchHoleAtSeqInternal(item.agentId, item.conversationId, item.convSeq);

    const curRow = this.db
      .prepare(
        "SELECT item_revision, synced_event_log_id FROM local_timeline_items WHERE agent_id = ? AND conversation_id = ? AND conv_seq = ?",
      )
      .get(item.agentId, item.conversationId, item.convSeq) as
      | { item_revision: number; synced_event_log_id: string }
      | undefined;
    if (
      curRow &&
      curRow.synced_event_log_id === syncedEventLogId &&
      Number(curRow.item_revision) > item.itemRevision
    ) {
      return;
    }

    this.db
      .prepare(
        `INSERT INTO local_timeline_items
         (agent_id, conversation_id, conv_seq, row_json, stale, synced_revision, synced_event_log_id)
         VALUES (?, ?, ?, ?, 0, ?, ?)
         ON CONFLICT(agent_id, conversation_id, conv_seq) DO UPDATE SET
           row_json = excluded.row_json,
           stale = 0,
           synced_revision = CASE
             WHEN excluded.synced_event_log_id != local_timeline_items.synced_event_log_id THEN excluded.synced_revision
             WHEN excluded.synced_revision > local_timeline_items.synced_revision THEN excluded.synced_revision
             ELSE local_timeline_items.synced_revision
           END,
           synced_event_log_id = excluded.synced_event_log_id`,
      )
      .run(
        item.agentId,
        item.conversationId,
        item.convSeq,
        JSON.stringify(item),
        syncedRevision,
        syncedEventLogId,
      );
    this.streamOverlay.delete(`${item.agentId}:${item.conversationId}:${item.itemId}`);
  }

  private reconcileTailHoleInternal(
    agentId: string,
    conversationId: string,
    serverMaxSeq: number,
  ): void {
    if (serverMaxSeq <= 0) return;
    const existingMax = this.db
      .prepare(
        "SELECT MAX(conv_seq) AS max_seq FROM local_timeline_items WHERE agent_id = ? AND conversation_id = ?",
      )
      .get(agentId, conversationId) as { max_seq: number | null };
    const prevMaxSeq = existingMax.max_seq === null ? 0 : Number(existingMax.max_seq);
    if (serverMaxSeq > prevMaxSeq) {
      this.mergeHoleIntervalInternal(agentId, conversationId, prevMaxSeq + 1, serverMaxSeq);
    }
  }

  /**
   * Exact Interval-Set Union for `local_timeline_holes` (v3.7 P0-4):
   * Merges `[fromSeq, toSeq]` with any overlapping or adjacent holes `[h.from_seq, h.to_seq]`,
   * NEVER truncating an existing wider `[2..10]` hole when `[2..4]` is inserted!
   */
  private mergeHoleIntervalInternal(
    agentId: string,
    conversationId: string,
    fromSeq: number,
    toSeq: number,
  ): void {
    if (fromSeq > toSeq) return;
    const overlapping = this.db
      .prepare(
        `SELECT from_seq, to_seq FROM local_timeline_holes
         WHERE agent_id = ? AND conversation_id = ?
           AND to_seq >= ? AND from_seq <= ?`,
      )
      .all(agentId, conversationId, fromSeq - 1, toSeq + 1) as {
      from_seq: number;
      to_seq: number;
    }[];

    let mergedFrom = fromSeq;
    let mergedTo = toSeq;
    for (const h of overlapping) {
      mergedFrom = Math.min(mergedFrom, Number(h.from_seq));
      mergedTo = Math.max(mergedTo, Number(h.to_seq));
      this.db
        .prepare(
          "DELETE FROM local_timeline_holes WHERE agent_id = ? AND conversation_id = ? AND from_seq = ?",
        )
        .run(agentId, conversationId, Number(h.from_seq));
    }

    this.db
      .prepare(
        `INSERT INTO local_timeline_holes (agent_id, conversation_id, from_seq, to_seq)
         VALUES (?, ?, ?, ?)`,
      )
      .run(agentId, conversationId, mergedFrom, mergedTo);
  }

  private punchHoleAtSeqInternal(
    agentId: string,
    conversationId: string,
    seq: number,
  ): void {
    const holes = this.db
      .prepare(
        `SELECT from_seq, to_seq FROM local_timeline_holes
         WHERE agent_id = ? AND conversation_id = ? AND from_seq <= ? AND to_seq >= ?`,
      )
      .all(agentId, conversationId, seq, seq) as { from_seq: number; to_seq: number }[];
    for (const hole of holes) {
      this.db
        .prepare(
          "DELETE FROM local_timeline_holes WHERE agent_id = ? AND conversation_id = ? AND from_seq = ?",
        )
        .run(agentId, conversationId, Number(hole.from_seq));
      if (Number(hole.from_seq) <= seq - 1) {
        this.db
          .prepare(
            "INSERT INTO local_timeline_holes (agent_id, conversation_id, from_seq, to_seq) VALUES (?, ?, ?, ?)",
          )
          .run(agentId, conversationId, Number(hole.from_seq), seq - 1);
      }
      if (seq + 1 <= Number(hole.to_seq)) {
        this.db
          .prepare(
            "INSERT INTO local_timeline_holes (agent_id, conversation_id, from_seq, to_seq) VALUES (?, ?, ?, ?)",
          )
          .run(agentId, conversationId, seq + 1, Number(hole.to_seq));
      }
    }
  }

  /**
   * v5.1 Write-Transaction Read-Epoch Re-Verification (`Probes C, C2 & C3`):
   * Cache-refinement reads (`revalidateTimelineRange`, `paginateOlderUnifiedChatList`) require an initialized
   * authoritative local cursor (`requestedLog !== null`, `current !== null`) AND re-check under `BEGIN IMMEDIATE`
   * that `current === requestedLog === replyLog`, discarding any late pre-rotation response before writing rows!
   */
  private checkReadEpochAtWrite(
    agentId: string,
    requestedLog: string | null,
    replyLog: string,
  ): void {
    const current = this.getCursor(agentId).eventLogId;
    if (
      requestedLog === null ||
      current === null ||
      current !== requestedLog ||
      current !== replyLog
    ) {
      throw new ProtocolInvariantError(
        "STALE_EVENT_LOG_RELOAD_REQUIRED",
        `Read epoch invalidated between request ('${String(requestedLog)}'), reply ('${replyLog}'), and current cursor ('${String(current)}'); syncWithAgent required`,
        false,
      );
    }
    this.assertAgentNotUpgradeLockedForEpoch(agentId, current);
  }

  revalidateTimelineRange(
    gateway: StatelessAgentGateway,
    agentId: string,
    conversationId: string,
    fromSeq: number,
    toSeq: number,
  ): void {
    this.assertAgentNotUpgradeLockedForEpoch(agentId);
    const knownEventLogId = this.getCursor(agentId).eventLogId;
    if (knownEventLogId === null) {
      throw new ProtocolInvariantError(
        "STALE_EVENT_LOG_RELOAD_REQUIRED",
        `Cannot revalidate timeline range for '${agentId}' before establishing an authoritative cursor via syncWithAgent`,
        false,
      );
    }
    const { hostEventLogId, res } = gateway.routeToActiveAgent(
      this.accountId,
      agentId,
      (host) => ({
        hostEventLogId: host.syncMeta.eventLogId,
        res: host.getTimelineRange({ conversationId, fromSeq, toSeq }),
      }),
    );
    if (hostEventLogId !== knownEventLogId) {
      throw new ProtocolInvariantError(
        "STALE_EVENT_LOG_RELOAD_REQUIRED",
        `Local cursor eventLogId '${knownEventLogId}' differs from Host '${hostEventLogId}'; syncWithAgent required before revalidating timeline range`,
        false,
      );
    }
    for (const item of res.items) {
      if (
        item.agentId !== agentId ||
        item.conversationId !== conversationId ||
        item.convSeq < fromSeq ||
        item.convSeq > toSeq
      ) {
        throw new ProtocolInvariantError(
          "TIMELINE_RANGE_TARGET_MISMATCH",
          `Timeline item '${item.itemId}' (${item.agentId}/${item.conversationId}#${item.convSeq}) mismatches requested (${agentId}/${conversationId}[${fromSeq}..${toSeq}])`,
          false,
        );
      }
    }
    this.db.exec("BEGIN IMMEDIATE");
    try {
      this.checkReadEpochAtWrite(agentId, knownEventLogId, hostEventLogId);
      const convMeta = this.db
        .prepare(
          "SELECT max_conv_seq, cached_timeline_revision FROM local_conversations WHERE agent_id = ? AND conversation_id = ?",
        )
        .get(agentId, conversationId) as
        | { max_conv_seq: number; cached_timeline_revision: number }
        | undefined;
      for (const item of res.items) {
        this.applyItemUpsertInternal(
          this.normalizeTimelineItemForClientVersion(item),
          res.timelineRevision,
          hostEventLogId,
        );
      }
      // v5.1 Row-Level Evidence SSOT (`Probe B`):
      // Unconditionally mark any cached row outside `[fromSeq, toSeq]` whose `synced_revision < res.timelineRevision`
      // (or foreign `synced_event_log_id`) as `stale = 1`, even when `timeline_stale` was `0` prior to this partial read!
      this.db
        .prepare(
          `UPDATE local_timeline_items
           SET stale = 1
           WHERE agent_id = ? AND conversation_id = ?
             AND (conv_seq < ? OR conv_seq > ?)
             AND (synced_event_log_id != ? OR synced_revision < ?)`,
        )
        .run(agentId, conversationId, fromSeq, toSeq, hostEventLogId, res.timelineRevision);
      if (convMeta) {
        this.reconcileTailHoleInternal(agentId, conversationId, Number(convMeta.max_conv_seq));
      }
      const remainingStale = this.db
        .prepare(
          "SELECT COUNT(*) AS cnt FROM local_timeline_items WHERE agent_id = ? AND conversation_id = ? AND stale = 1",
        )
        .get(agentId, conversationId) as { cnt: number };
      const remainingHoles = this.db
        .prepare(
          "SELECT COUNT(*) AS cnt FROM local_timeline_holes WHERE agent_id = ? AND conversation_id = ?",
        )
        .get(agentId, conversationId) as { cnt: number };
      if (Number(remainingStale.cnt) === 0 && Number(remainingHoles.cnt) === 0) {
        this.db
          .prepare(
            `UPDATE local_conversations
             SET cached_timeline_revision = CASE WHEN ? > cached_timeline_revision THEN ? ELSE cached_timeline_revision END,
                 timeline_stale = 0,
                 synced_event_log_id = ?
             WHERE agent_id = ? AND conversation_id = ?`,
          )
          .run(res.timelineRevision, res.timelineRevision, hostEventLogId, agentId, conversationId);
      } else if (Number(remainingStale.cnt) > 0) {
        this.db
          .prepare(
            `UPDATE local_conversations
             SET timeline_stale = 1
             WHERE agent_id = ? AND conversation_id = ?`,
          )
          .run(agentId, conversationId);
      }
      this.db.exec("COMMIT");
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }

  private isRowProvenCurrentForApproval(
    agentId: string,
    conversationId: string,
    expectedEventLogId: string,
    row: {
      stale: number;
      synced_revision: number;
      synced_event_log_id: string;
    },
  ): boolean {
    if (
      Number(row.stale) === 1 ||
      row.synced_event_log_id === "" ||
      row.synced_event_log_id !== expectedEventLogId
    ) {
      return false;
    }
    const convRow = this.db
      .prepare(
        "SELECT timeline_revision, synced_event_log_id FROM local_conversations WHERE agent_id = ? AND conversation_id = ?",
      )
      .get(agentId, conversationId) as
      | { timeline_revision: number; synced_event_log_id: string }
      | undefined;
    if (
      convRow !== undefined &&
      convRow.synced_event_log_id === expectedEventLogId &&
      Number(row.synced_revision) < Number(convRow.timeline_revision)
    ) {
      return false;
    }
    return true;
  }

  /**
   * v4.7 / v5.2 Render-Time Approval Target Binding (`Probe C` & Row-Level Provenance SSOT):
   * Hands UI buttons an immutable target token `{ eventLogId, itemId, interactionId, expectedItemRevision }` at render time
   * AFTER verifying per-row `stale === 0`, non-empty `synced_event_log_id === eventLogId`, and `synced_revision >= conv.timeline_revision`!
   */
  bindRenderedApprovalTarget(
    agentId: string,
    conversationId: string,
    convSeq: number,
  ): RenderedApprovalTarget {
    this.assertAgentNotUpgradeLockedForEpoch(agentId);
    if (!this.shellLiveAgents.has(agentId)) {
      throw new ProtocolInvariantError(
        "CACHE_UNVERIFIED_OFFLINE",
        "Cannot bind approval target on unverified painted cache before sync",
      );
    }
    const eventLogId = this.getCursor(agentId).eventLogId || null;
    if (!eventLogId) {
      throw new ProtocolInvariantError(
        "CACHE_UNVERIFIED_OFFLINE",
        "Cannot bind approval target without an authoritative synced eventLogId",
      );
    }
    const row = this.db
      .prepare(
        "SELECT item_id, item_revision, stale, synced_revision, synced_event_log_id, row_json FROM local_timeline_items WHERE agent_id = ? AND conversation_id = ? AND conv_seq = ?",
      )
      .get(agentId, conversationId, convSeq) as
      | {
          item_id: string;
          item_revision: number;
          stale: number;
          synced_revision: number;
          synced_event_log_id: string;
          row_json: string;
        }
      | undefined;
    if (!row) throw new ProtocolInvariantError("ITEM_NOT_CACHED", "Item not loaded");
    if (!this.isRowProvenCurrentForApproval(agentId, conversationId, eventLogId, row)) {
      throw new ProtocolInvariantError(
        "STALE_CACHE_REVALIDATION_REQUIRED",
        "Cached item revision or source epoch is stale; revalidate timeline before binding approval target",
      );
    }
    const item = JSON.parse(row.row_json) as TimelineItemView;
    if (item.payload.kind !== "interaction_card" || item.payload.state !== "pending") {
      throw new ProtocolInvariantError(
        "INTERACTION_NOT_PENDING",
        "Interaction card is no longer pending",
      );
    }
    return {
      eventLogId,
      itemId: item.itemId,
      interactionId: item.payload.interactionId,
      expectedItemRevision: Number(row.item_revision),
    };
  }

  /**
   * Pure read-only approval outcome query by `commandId` (`v4.6` Probes A & E + `v4.7` Probe E):
   * - NEVER deletes or overwrites `local_approval_commands`: Gateway `found: false` is NOT proof of a fresh command!
   * - Once Gateway confirms `ledger.status === "committed"` with verified ownership and canonical digest, optional card-detail
   *   failures (`AGENT_OFFLINE`, `DETAIL_TIMEOUT`, deleted conversation) NEVER mask the known `committed` settlement!
   */
  queryApprovalCommandResult(
    gateway: StatelessAgentGateway,
    input: { agentId: string; commandId: string },
  ): ApprovalCommandQueryResult | null {
    const prior = this.db
      .prepare(
        `SELECT conversation_id, conv_seq, item_id, interaction_id, expected_revision, option_id, origin_device_id, origin_event_log_id, payload_sha256, local_status, reject_code
         FROM local_approval_commands
         WHERE account_id = ? AND agent_id = ? AND client_command_id = ?`,
      )
      .get(this.accountId, input.agentId, input.commandId) as
      | {
          conversation_id: string;
          conv_seq: number;
          item_id: string;
          interaction_id: string;
          expected_revision: number;
          option_id: string;
          origin_device_id: string;
          origin_event_log_id: string;
          payload_sha256: string;
          local_status: "submitting" | "committed" | "rejected_pre_commit";
          reject_code: string | null;
        }
      | undefined;
    if (!prior) {
      return null;
    }
    const ledger = gateway.getMailboxCommandOutcome({
      accountId: this.accountId,
      agentId: input.agentId,
      clientCommandId: input.commandId,
      expectedPayloadSha256: prior.payload_sha256,
    });
    if (!ledger.found) {
      if (ledger.reason === "retention_expired" || prior.local_status === "committed") {
        throw new ProtocolInvariantError(
          "APPROVAL_EVIDENCE_RETENTION_EXPIRED",
          `Approval command '${input.commandId}' settlement tombstone exceeded 30-day retention window; frozen commandId cannot be reused`,
          false,
        );
      }
      if (prior.local_status === "rejected_pre_commit") {
        throw new ProtocolInvariantError(
          prior.reject_code ?? "APPROVAL_REJECTED",
          `Approval command '${input.commandId}' was rejected pre-commit (${prior.reject_code ?? "APPROVAL_REJECTED"}) and remains bound to '${prior.item_id}'`,
          false,
        );
      }
      throw new ProtocolInvariantError(
        "APPROVAL_DELIVERY_UNCONFIRMED",
        `Approval command '${input.commandId}' has no Gateway record; delivery was interrupted before Gateway admission`,
        true,
      );
    }
    if (
      ledger.status === "pending" ||
      ledger.status === "claimed" ||
      ledger.status === "dispatched_unconfirmed"
    ) {
      throw new ProtocolInvariantError(
        "APPROVAL_RECONCILIATION_PENDING",
        `Approval command '${input.commandId}' (${ledger.status}) is awaiting receipt reconciliation; do not issue a duplicate approval`,
        true,
      );
    }
    if (ledger.status === "indeterminate") {
      throw new ProtocolInvariantError(
        "APPROVAL_OUTCOME_INDETERMINATE",
        `Approval command '${input.commandId}' outcome is indeterminate across history gap; verify workspace state before acting`,
        false,
      );
    }
    if (ledger.status === "expired") {
      throw new ProtocolInvariantError(
        "APPROVAL_EXPIRED_UNEXECUTED",
        `Approval command '${input.commandId}' expired and was proven unexecuted`,
        false,
      );
    }
    if (ledger.status === "committed") {
      const authoritativeOriginLogId = ledger.submittedEventLogId ?? prior.origin_event_log_id;
      let refreshed:
        | {
            hostEventLogId: string;
            range: { timelineRevision: number; items: TimelineItemView[] } | null;
          }
        | null = null;
      try {
        refreshed = gateway.routeToActiveAgent(this.accountId, input.agentId, (host) => {
          const hostEventLogId = host.syncMeta.eventLogId;
          if (hostEventLogId !== authoritativeOriginLogId) {
            return { hostEventLogId, range: null };
          }
          return {
            hostEventLogId,
            range: host.getTimelineRange({
              conversationId: prior.conversation_id,
              fromSeq: Number(prior.conv_seq),
              toSeq: Number(prior.conv_seq),
            }),
          };
        });
      } catch (detailErr) {
        if (
          detailErr instanceof ProtocolInvariantError &&
          (detailErr.code === "AUTH_FORBIDDEN" || detailErr.code === "CREDENTIAL_REVOKED")
        ) {
          throw detailErr;
        }
        return {
          status: "committed",
          commandId: input.commandId,
          originEventLogId: authoritativeOriginLogId,
          itemId: prior.item_id,
          interactionId: prior.interaction_id,
          card: null,
          detailStatus:
            detailErr instanceof ProtocolInvariantError && detailErr.code === "AGENT_OFFLINE"
              ? "agent_offline"
              : "detail_unavailable",
        };
      }
      if (refreshed.hostEventLogId !== authoritativeOriginLogId) {
        throw new ProtocolInvariantError(
          "APPROVAL_COMMITTED_TARGET_ROTATED",
          `Approval command '${input.commandId}' already committed on prior timeline view '${authoritativeOriginLogId}'; resync conversation before acting`,
          false,
        );
      }
      const candidate = refreshed.range?.items[0];
      if (
        candidate &&
        candidate.itemId === prior.item_id &&
        candidate.payload.kind === "interaction_card" &&
        candidate.payload.interactionId === prior.interaction_id
      ) {
        return candidate;
      }
      throw new ProtocolInvariantError(
        "APPROVAL_COMMITTED_TARGET_ROTATED",
        `Approval command '${input.commandId}' already committed on prior timeline view '${authoritativeOriginLogId}'; resync conversation before acting`,
        false,
      );
    }
    throw new ProtocolInvariantError(
      "APPROVAL_REJECTED",
      `Approval command '${input.commandId}' settled as '${ledger.status}'`,
      false,
    );
  }

  private markLocalApprovalCommitted(agentId: string, commandId: string): void {
    this.db
      .prepare(
        `UPDATE local_approval_commands
         SET local_status = 'committed'
         WHERE account_id = ? AND agent_id = ? AND client_command_id = ?`,
      )
      .run(this.accountId, agentId, commandId);
  }

  private submitFrozenApprovalIntent(
    gateway: StatelessAgentGateway,
    intent: {
      agentId: string;
      commandId: string;
      conversationId: string;
      convSeq: number;
      itemId: string;
      interactionId: string;
      expectedItemRevision: number;
      optionId: string;
      originDeviceId: string;
      originEventLogId: string;
      payloadSha256: string;
      nowMs: number;
    },
  ): TimelineItemView {
    if (this.deviceId !== intent.originDeviceId) {
      throw new ProtocolInvariantError(
        "APPROVAL_DEVICE_IDENTITY_CHANGED",
        `Approval command '${intent.commandId}' was frozen under deviceId '${intent.originDeviceId}', current runtime is '${this.deviceId}'; re-confirm with a new commandId`,
        false,
      );
    }
    const approvalCommand: MailboxCommand = {
      kind: "interaction.resolve",
      conversationId: intent.conversationId,
      itemId: intent.itemId,
      interactionId: intent.interactionId,
      optionId: intent.optionId,
      deviceId: this.deviceId,
      expectedItemRevision: intent.expectedItemRevision,
      nowMs: intent.nowMs,
    };
    const recomputedSha256 = computeCommandPayloadSha256(approvalCommand);
    if (recomputedSha256 !== intent.payloadSha256) {
      throw new ProtocolInvariantError(
        "COMMAND_ID_PAYLOAD_MISMATCH",
        `Approval command '${intent.commandId}' canonical digest mismatch before dispatch`,
        false,
      );
    }
    let submitRes: ReturnType<StatelessAgentGateway["submitMailboxCommand"]>;
    try {
      submitRes = gateway.submitMailboxCommand({
        accountId: this.accountId,
        agentId: intent.agentId,
        clientCommandId: intent.commandId,
        submittedEventLogId: intent.originEventLogId,
        command: approvalCommand,
      });
    } catch (err) {
      if (err instanceof ProtocolInvariantError) {
        let persistedOnGateway = true;
        try {
          persistedOnGateway = gateway.getMailboxCommandOutcome({
            accountId: this.accountId,
            agentId: intent.agentId,
            clientCommandId: intent.commandId,
          }).found;
        } catch {
          persistedOnGateway = true;
        }
        if (!persistedOnGateway) {
          // NEVER delete frozen target row! Record `rejected_pre_commit` so this `commandId` can NEVER be rebound to another card (`v4.6` Probe A)!
          this.db
            .prepare(
              `UPDATE local_approval_commands
               SET local_status = 'rejected_pre_commit', reject_code = ?
               WHERE account_id = ? AND agent_id = ? AND client_command_id = ?`,
            )
            .run(err.code, this.accountId, intent.agentId, intent.commandId);
        }
      }
      throw err;
    }

    this.recordServerClockAnchor(gateway);
    if (submitRes.delivery === "committed" && submitRes.resolvedItem) {
      this.markLocalApprovalCommitted(intent.agentId, intent.commandId);
      return submitRes.resolvedItem;
    }
    if (submitRes.delivery === "accepted_by_mailbox") {
      throw new ProtocolInvariantError(
        "APPROVAL_RECONCILIATION_PENDING",
        `Approval command '${intent.commandId}' (${submitRes.ledgerStatus ?? "in_flight"}) is awaiting receipt reconciliation; do not issue a duplicate approval`,
        true,
      );
    }
    if (submitRes.delivery === "already_settled_tombstone") {
      const ledgerOutcome = gateway.getMailboxCommandOutcome({
        accountId: this.accountId,
        agentId: intent.agentId,
        clientCommandId: intent.commandId,
        expectedPayloadSha256: intent.payloadSha256,
      });
      const authoritativeOriginLogId =
        (ledgerOutcome.found ? ledgerOutcome.submittedEventLogId : null) ??
        intent.originEventLogId;
      if (submitRes.outcome === "committed") {
        this.markLocalApprovalCommitted(intent.agentId, intent.commandId);
        const refreshed = gateway.routeToActiveAgent(this.accountId, intent.agentId, (host) => ({
          hostEventLogId: host.syncMeta.eventLogId,
          range: host.getTimelineRange({
            conversationId: intent.conversationId,
            fromSeq: intent.convSeq,
            toSeq: intent.convSeq,
          }),
        }));
        const candidate = refreshed.range.items[0];
        if (
          refreshed.hostEventLogId === authoritativeOriginLogId &&
          candidate &&
          candidate.itemId === intent.itemId &&
          candidate.payload.kind === "interaction_card" &&
          candidate.payload.interactionId === intent.interactionId
        ) {
          return candidate;
        }
        throw new ProtocolInvariantError(
          "APPROVAL_COMMITTED_TARGET_ROTATED",
          `Approval command '${intent.commandId}' already committed on prior timeline view '${authoritativeOriginLogId}'; resync conversation before acting`,
          false,
        );
      }
      if (submitRes.outcome === "indeterminate") {
        throw new ProtocolInvariantError(
          "APPROVAL_OUTCOME_INDETERMINATE",
          `Approval command '${intent.commandId}' outcome is indeterminate across history gap; verify workspace state before acting`,
          false,
        );
      }
      if (submitRes.outcome === "expired") {
        throw new ProtocolInvariantError(
          "APPROVAL_EXPIRED_UNEXECUTED",
          `Approval command '${intent.commandId}' expired and was proven unexecuted`,
          false,
        );
      }
    }
    throw new ProtocolInvariantError(
      "APPROVAL_REJECTED",
      `Approval command '${intent.commandId}' did not commit (${JSON.stringify(submitRes)})`,
      false,
    );
  }

  clickApprovalOnClient(
    gateway: StatelessAgentGateway,
    input: {
      agentId: string;
      conversationId: string;
      convSeq: number;
      optionId: string;
      commandId: string;
      nowMs: number;
      renderedTarget?: RenderedApprovalTarget;
    },
  ): TimelineItemView {
    // 1. Immutable Command-ID Intent Check FIRST (`v4.5` Probes A & F + `v4.6` Probes A & E + `v4.7` Probe B):
    // Once a `commandId` is frozen in `local_approval_commands`, it can NEVER be erased or rebound to a different card!
    const priorIntent = this.db
      .prepare(
        `SELECT conversation_id, conv_seq, item_id, interaction_id, expected_revision, option_id, origin_device_id, origin_event_log_id, payload_sha256, local_status, reject_code
         FROM local_approval_commands
         WHERE account_id = ? AND agent_id = ? AND client_command_id = ?`,
      )
      .get(this.accountId, input.agentId, input.commandId) as
      | {
          conversation_id: string;
          conv_seq: number;
          item_id: string;
          interaction_id: string;
          expected_revision: number;
          option_id: string;
          origin_device_id: string;
          origin_event_log_id: string;
          payload_sha256: string;
          local_status: "submitting" | "committed" | "rejected_pre_commit";
          reject_code: string | null;
        }
      | undefined;
    if (priorIntent) {
      if (
        priorIntent.conversation_id !== input.conversationId ||
        Number(priorIntent.conv_seq) !== input.convSeq ||
        priorIntent.option_id !== input.optionId
      ) {
        throw new ProtocolInvariantError(
          "COMMAND_ID_PAYLOAD_MISMATCH",
          `Approval command '${input.commandId}' reused with mutated target or option`,
          false,
        );
      }
      try {
        const existingOutcome = this.queryApprovalCommandResult(gateway, {
          agentId: input.agentId,
          commandId: input.commandId,
        });
        if (existingOutcome !== null) {
          if ("convSeq" in existingOutcome) {
            this.markLocalApprovalCommitted(input.agentId, input.commandId);
            return existingOutcome;
          }
          // Gateway confirmed `committed`, while live card detail is currently unavailable (`card: null`):
          throw new ProtocolInvariantError(
            "APPROVAL_COMMITTED_TARGET_UNAVAILABLE",
            `Approval command '${input.commandId}' already committed; live card detail is temporarily unavailable`,
            true,
          );
        }
      } catch (err) {
        if (
          err instanceof ProtocolInvariantError &&
          err.code === "APPROVAL_DELIVERY_UNCONFIRMED" &&
          priorIntent.local_status === "submitting"
        ) {
          if (this.deviceId !== priorIntent.origin_device_id) {
            throw new ProtocolInvariantError(
              "APPROVAL_DEVICE_IDENTITY_CHANGED",
              `Approval command '${input.commandId}' was frozen under deviceId '${priorIntent.origin_device_id}', current runtime is '${this.deviceId}'; re-confirm with a new commandId`,
              false,
            );
          }
          // Gateway confirmed `found: false, reason: "absent"` for an interrupted in-flight submission (`LINK_DOWN`).
          // ONLY allow re-sending against the EXACT frozen target if local cursor & cached card still match that exact target!
          const curEpoch = this.getCursor(input.agentId).eventLogId;
          const cachedRow = this.db
            .prepare(
              "SELECT item_id, item_revision, stale, synced_revision, synced_event_log_id, row_json FROM local_timeline_items WHERE agent_id = ? AND conversation_id = ? AND conv_seq = ?",
            )
            .get(input.agentId, input.conversationId, input.convSeq) as
            | {
                item_id: string;
                item_revision: number;
                stale: number;
                synced_revision: number;
                synced_event_log_id: string;
                row_json: string;
              }
            | undefined;
          const cachedItem = cachedRow
            ? (JSON.parse(cachedRow.row_json) as TimelineItemView)
            : null;
          const stillSameFrozenTarget =
            this.shellLiveAgents.has(input.agentId) &&
            curEpoch === priorIntent.origin_event_log_id &&
            cachedRow !== undefined &&
            this.isRowProvenCurrentForApproval(
              input.agentId,
              input.conversationId,
              priorIntent.origin_event_log_id,
              cachedRow,
            ) &&
            Number(cachedRow.item_revision) === Number(priorIntent.expected_revision) &&
            cachedItem !== null &&
            cachedItem.itemId === priorIntent.item_id &&
            cachedItem.payload.kind === "interaction_card" &&
            cachedItem.payload.interactionId === priorIntent.interaction_id &&
            cachedItem.payload.state === "pending";
          if (!stillSameFrozenTarget) {
            throw new ProtocolInvariantError(
              "APPROVAL_TARGET_SUPERSEDED",
              `Approval command '${input.commandId}' remained unconfirmed on Gateway and its frozen target '${priorIntent.item_id}' on '${priorIntent.origin_event_log_id}' is no longer current; inspect current card and issue a new commandId`,
              false,
            );
          }
          return this.submitFrozenApprovalIntent(gateway, {
            agentId: input.agentId,
            commandId: input.commandId,
            conversationId: priorIntent.conversation_id,
            convSeq: Number(priorIntent.conv_seq),
            itemId: priorIntent.item_id,
            interactionId: priorIntent.interaction_id,
            expectedItemRevision: Number(priorIntent.expected_revision),
            optionId: priorIntent.option_id,
            originDeviceId: priorIntent.origin_device_id,
            originEventLogId: priorIntent.origin_event_log_id,
            payloadSha256: priorIntent.payload_sha256,
            nowMs: input.nowMs,
          });
        }
        throw err;
      }
    }

    this.assertAgentNotUpgradeLockedForEpoch(input.agentId);
    if (!this.shellLiveAgents.has(input.agentId)) {
      throw new ProtocolInvariantError(
        "CACHE_UNVERIFIED_OFFLINE",
        "Cannot approve on unverified painted cache before sync",
      );
    }
    const row = this.db
      .prepare(
        "SELECT item_id, item_revision, stale, synced_revision, synced_event_log_id, row_json FROM local_timeline_items WHERE agent_id = ? AND conversation_id = ? AND conv_seq = ?",
      )
      .get(input.agentId, input.conversationId, input.convSeq) as
      | {
          item_id: string;
          item_revision: number;
          stale: number;
          synced_revision: number;
          synced_event_log_id: string;
          row_json: string;
        }
      | undefined;
    if (!row) throw new ProtocolInvariantError("ITEM_NOT_CACHED", "Item not loaded");
    const cursorMeta = this.db
      .prepare(
        "SELECT event_log_id, epoch_rotation_seen, epoch_observed_at_ms FROM local_agent_cursors WHERE agent_id = ?",
      )
      .get(input.agentId) as
      | { event_log_id: string; epoch_rotation_seen: number; epoch_observed_at_ms: number }
      | undefined;
    const knownEventLogId = cursorMeta?.event_log_id || null;
    if (!knownEventLogId) {
      throw new ProtocolInvariantError(
        "CACHE_UNVERIFIED_OFFLINE",
        "Cannot approve without an authoritative synced eventLogId",
      );
    }
    if (
      !this.isRowProvenCurrentForApproval(
        input.agentId,
        input.conversationId,
        knownEventLogId,
        row,
      )
    ) {
      throw new ProtocolInvariantError(
        "STALE_CACHE_REVALIDATION_REQUIRED",
        "Cached item revision or source epoch is stale; revalidate timeline before approving",
      );
    }
    const item = JSON.parse(row.row_json) as TimelineItemView;
    if (item.payload.kind !== "interaction_card" || item.payload.state !== "pending") {
      throw new ProtocolInvariantError(
        "INTERACTION_NOT_PENDING",
        "Interaction card is no longer pending",
      );
    }
    const targetInteractionId = item.payload.interactionId;
    const expectedItemRevision = Number(row.item_revision);

    // v4.8 Probe A Fix: Verify rendered target identity BEFORE creating any local authorization binding!
    // Once a timeline has rotated (`epoch_rotation_seen === 1`), multiple cards can occupy the same `convSeq` across generations,
    // so timestamps alone CANNOT prove which card a first-time click saw — `renderedTarget` from `bindRenderedApprovalTarget` is mandatory!
    if (input.renderedTarget !== undefined) {
      if (
        input.renderedTarget.eventLogId !== knownEventLogId ||
        input.renderedTarget.itemId !== item.itemId ||
        input.renderedTarget.interactionId !== targetInteractionId ||
        input.renderedTarget.expectedItemRevision !== expectedItemRevision
      ) {
        throw new ProtocolInvariantError(
          "APPROVAL_RENDERED_TARGET_MISMATCH",
          `Rendered approval target '${input.renderedTarget.itemId}@${input.renderedTarget.eventLogId}' no longer matches current card '${item.itemId}@${knownEventLogId}'; re-confirm required`,
          false,
        );
      }
    } else if (Number(cursorMeta?.epoch_rotation_seen ?? 0) === 1) {
      throw new ProtocolInvariantError(
        "APPROVAL_RENDERED_TARGET_REQUIRED",
        `Timeline for agent '${input.agentId}' rotated across generations; first-time approval requires explicit renderedTarget from bindRenderedApprovalTarget`,
        false,
      );
    }

    const approvalCommand: MailboxCommand = {
      kind: "interaction.resolve",
      conversationId: input.conversationId,
      itemId: item.itemId,
      interactionId: targetInteractionId,
      optionId: input.optionId,
      deviceId: this.deviceId,
      expectedItemRevision,
      nowMs: input.nowMs,
    };
    const payloadSha256 = computeCommandPayloadSha256(approvalCommand);
    // Strict `INSERT` (NEVER `INSERT OR REPLACE`!) guarantees a minted `commandId` can NEVER be overwritten!
    this.db
      .prepare(
        `INSERT INTO local_approval_commands
         (account_id, agent_id, client_command_id, conversation_id, conv_seq, item_id, interaction_id, expected_revision, option_id, origin_device_id, origin_event_log_id, payload_sha256, local_status)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'submitting')`,
      )
      .run(
        this.accountId,
        input.agentId,
        input.commandId,
        input.conversationId,
        input.convSeq,
        item.itemId,
        targetInteractionId,
        expectedItemRevision,
        input.optionId,
        this.deviceId,
        knownEventLogId,
        payloadSha256,
      );

    return this.submitFrozenApprovalIntent(gateway, {
      agentId: input.agentId,
      commandId: input.commandId,
      conversationId: input.conversationId,
      convSeq: input.convSeq,
      itemId: item.itemId,
      interactionId: targetInteractionId,
      expectedItemRevision,
      optionId: input.optionId,
      originDeviceId: this.deviceId,
      originEventLogId: knownEventLogId,
      payloadSha256,
      nowMs: input.nowMs,
    });
  }

  submitTurnViaGateway(
    gateway: StatelessAgentGateway,
    input: {
      agentId: string;
      clientCommandId: string;
      conversationId: string;
      runId: string;
      userItemId: string;
      assistantItemId: string;
      promptText: string;
      nowMs: number;
      gatewayReceivedAtMs?: number;
    },
  ) {
    const knownEventLogId = this.getCursor(input.agentId).eventLogId;
    const res = gateway.submitTurnCommand({
      accountId: this.accountId,
      agentId: input.agentId,
      clientCommandId: input.clientCommandId,
      submittedEventLogId: knownEventLogId,
      gatewayReceivedAtMs: input.gatewayReceivedAtMs,
      command: {
        kind: "turn.submit",
        conversationId: input.conversationId,
        runId: input.runId,
        userItemId: input.userItemId,
        assistantItemId: input.assistantItemId,
        promptText: input.promptText,
        nowMs: input.nowMs,
      },
    });
    this.recordServerClockAnchor(gateway);
    return res;
  }

  enqueueOfflineCommand(input: {
    agentId: string;
    clientCommandId: string;
    command: MailboxCommand;
    enqueuedMonotonicMs?: number;
    originEventLogId?: string | null;
  }): void {
    const policy = COMMAND_POLICIES[input.command.kind];
    if (!policy.offlineAllowed) {
      throw new ProtocolInvariantError(
        "OFFLINE_COMMAND_KIND_FORBIDDEN",
        `${input.command.kind} cannot enter local offline outbox`,
        false,
      );
    }
    assertRoutingIdentifierBounds("accountId", this.accountId);
    assertRoutingIdentifierBounds("agentId", input.agentId);
    assertRoutingIdentifierBounds("clientCommandId", input.clientCommandId);
    assertRoutingIdentifierBounds("conversationId", input.command.conversationId);
    if (input.command.kind === "turn.submit") {
      assertRoutingIdentifierBounds("runId", input.command.runId, PROTOCOL_LIMITS.MAX_RUN_ID_BYTES);
      assertRoutingIdentifierBounds("userItemId", input.command.userItemId);
      assertRoutingIdentifierBounds("assistantItemId", input.command.assistantItemId);
    } else if (input.command.kind === "turn.interrupt") {
      assertRoutingIdentifierBounds("runId", input.command.runId, PROTOCOL_LIMITS.MAX_RUN_ID_BYTES);
    } else if (
      input.command.kind === "conversation.create" &&
      input.command.providerInstanceId !== undefined
    ) {
      assertRoutingIdentifierBounds("providerInstanceId", input.command.providerInstanceId);
    }
    const serializedCmd = JSON.stringify(input.command);
    if (Buffer.byteLength(serializedCmd, "utf8") > PROTOCOL_LIMITS.MAILBOX_MAX_COMMAND_BYTES) {
      throw new ProtocolInvariantError("MAILBOX_COMMAND_TOO_LARGE", "Exceeds 16KiB", false);
    }
    // v4.4 Probe A + v4.5 Probe D Fix:
    // 1. Freeze the user's observed `origin_event_log_id` at intent-creation time (never overwritten by subsequent `syncWithAgent`).
    // 2. Sample `this.monotonicClock()` when `enqueuedMonotonicMs` is omitted (preserving explicit `0` as a valid timestamp, and storing `NULL` if no monotonic clock exists).
    const frozenOriginEventLogId =
      input.originEventLogId !== undefined
        ? input.originEventLogId
        : this.getCursor(input.agentId).eventLogId;
    const resolvedEnqueuedMonotonicMs: number | null =
      input.enqueuedMonotonicMs !== undefined
        ? input.enqueuedMonotonicMs
        : this.monotonicClock
          ? this.monotonicClock()
          : null;
    const estimatedServerClockMs = this.estimateEnqueuedServerClockMs();
    this.db
      .prepare(
        `INSERT INTO local_pending_commands
         (account_id, agent_id, client_command_id, conversation_id, command_kind, origin_event_log_id, enqueued_boot_id, enqueued_monotonic_ms, enqueued_wall_clock_ms, enqueued_server_clock_ms, payload_json, status)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'queued')`,
      )
      .run(
        this.accountId,
        input.agentId,
        input.clientCommandId,
        input.command.conversationId,
        input.command.kind,
        frozenOriginEventLogId,
        this.bootId,
        resolvedEnqueuedMonotonicMs,
        input.command.nowMs,
        estimatedServerClockMs,
        JSON.stringify(input.command),
      );
  }

  enqueueOfflineTurnSubmit(input: {
    agentId: string;
    clientCommandId: string;
    conversationId: string;
    runId: string;
    userItemId: string;
    assistantItemId: string;
    promptText: string;
    nowMs: number;
    enqueuedMonotonicMs?: number;
  }): void {
    this.enqueueOfflineCommand({
      agentId: input.agentId,
      clientCommandId: input.clientCommandId,
      enqueuedMonotonicMs: input.enqueuedMonotonicMs,
      command: {
        kind: "turn.submit",
        conversationId: input.conversationId,
        runId: input.runId,
        userItemId: input.userItemId,
        assistantItemId: input.assistantItemId,
        promptText: input.promptText,
        nowMs: input.nowMs,
      },
    });
  }

  flushPendingCommands(
    gateway: StatelessAgentGateway,
    currentMonotonicMs?: number,
    gatewayReceivedAtMs?: number,
  ): { sent: number; failedPermanent: number; expiredLocally: number } {
    const rows = this.db
      .prepare(
        "SELECT * FROM local_pending_commands WHERE status = 'queued' ORDER BY seq ASC",
      )
      .all() as Record<string, unknown>[];
    let sent = 0;
    let failedPermanent = 0;
    let expiredLocally = 0;
    const haltedAgents = new Set<string>();

    const flushStartMonotonicSampleMs = this.monotonicClock ? this.monotonicClock() : undefined;
    const baseMonotonicMs =
      currentMonotonicMs !== undefined ? currentMonotonicMs : flushStartMonotonicSampleMs;
    const flushStartWallSampleMs = this.wallClock ? this.wallClock() : undefined;

    for (const r of rows) {
      if (String(r.account_id) !== this.accountId) {
        this.db
          .prepare("UPDATE local_pending_commands SET status = 'failed_permanent' WHERE seq = ?")
          .run(Number(r.seq));
        failedPermanent += 1;
        continue;
      }
      const agentId = String(r.agent_id);
      if (haltedAgents.has(agentId)) {
        // Strict per-agent FIFO: never send seq=2 past a transiently failed or unprovable-age seq=1! (v3.7 P2-3)
        continue;
      }
      const kind = String(r.command_kind) as CommandKind;
      const policy = COMMAND_POLICIES[kind];
      const sameBoot = String(r.enqueued_boot_id ?? "") === this.bootId;
      if (!sameBoot && policy.offlineAllowed && policy.scope === "runAttempt") {
        this.db.prepare("DELETE FROM local_pending_commands WHERE seq = ?").run(Number(r.seq));
        expiredLocally += 1;
        continue;
      }

      // v4.6 Conservative Cross-Reboot Time Evidence (`valid | expired | unprovable -> halt`, Probes D & E):
      // 1. Same boot: sample `this.monotonicClock()` when `currentMonotonicMs` is omitted; re-sample on every dequeued row.
      // 2. Across reboot (`!sameBoot`), combine all comparable time evidence (`anchoredServerAgeMs`, `serverAgeMs`, `deviceAgeMs`)
      //    using `Math.max` so a slow/rolled-back device clock can NEVER shorten true elapsed age below authoritative Gateway evidence;
      //    if zero comparable non-negative bounds exist, pause automatic flush for `agentId` (never clamp negative age to `0`).
      const resolveComparableWallAgeMs = (): {
        elapsedMs: number;
        itemGatewayReceivedAtMs: number | undefined;
      } | null => {
        const enqueuedWallMs = Number(r.enqueued_wall_clock_ms ?? 0);
        const enqueuedServerMs =
          r.enqueued_server_clock_ms === null || r.enqueued_server_clock_ms === undefined
            ? null
            : Number(r.enqueued_server_clock_ms);
        if (enqueuedWallMs <= 0 && (enqueuedServerMs === null || enqueuedServerMs <= 0)) {
          return null;
        }
        const localWallWaitedMs =
          flushStartWallSampleMs !== undefined && this.wallClock
            ? Math.max(0, this.wallClock() - flushStartWallSampleMs)
            : 0;
        const effectiveServerNowMs =
          gatewayReceivedAtMs !== undefined
            ? gatewayReceivedAtMs + localWallWaitedMs
            : gateway.peekAuthoritativeNowMs();
        const candidateAges: number[] = [];
        // v4.8 Probe C Fix: Explicit `gatewayReceivedAtMs` ONLY substitutes the server-clock sample (`effectiveServerNowMs`);
        // both explicit and implicit calls MUST evaluate the exact same candidate evidence set!
        const deviceNowMs = this.wallClock ? this.wallClock() : undefined;
        if (deviceNowMs !== undefined && enqueuedWallMs > 0 && deviceNowMs >= enqueuedWallMs) {
          candidateAges.push(deviceNowMs - enqueuedWallMs);
        }
        if (effectiveServerNowMs !== undefined) {
          if (
            enqueuedServerMs !== null &&
            enqueuedServerMs > 0 &&
            effectiveServerNowMs >= enqueuedServerMs
          ) {
            candidateAges.push(effectiveServerNowMs - enqueuedServerMs);
          }
          if (enqueuedWallMs > 0 && effectiveServerNowMs >= enqueuedWallMs) {
            candidateAges.push(effectiveServerNowMs - enqueuedWallMs);
          }
        }
        if (candidateAges.length === 0) {
          return null;
        }
        const bestAgeMs = Math.max(...candidateAges);
        const hasAnchoredServerProof =
          effectiveServerNowMs !== undefined &&
          enqueuedServerMs !== null &&
          enqueuedServerMs > 0 &&
          effectiveServerNowMs >= enqueuedServerMs;
        if (
          !hasAnchoredServerProof &&
          this.maxClockUncertaintyMs > 0 &&
          policy.offlineAllowed &&
          bestAgeMs <= policy.ttlMs &&
          bestAgeMs + this.maxClockUncertaintyMs > policy.ttlMs
        ) {
          // Uncertainty window `[bestAgeMs, bestAgeMs + maxClockUncertaintyMs]` straddles TTL cutoff without anchored server proof -> pause FIFO flush!
          return null;
        }
        return {
          elapsedMs: bestAgeMs,
          itemGatewayReceivedAtMs:
            gatewayReceivedAtMs !== undefined ? gatewayReceivedAtMs + localWallWaitedMs : undefined,
        };
      };

      let elapsedMs: number;
      let itemGatewayReceivedAtMs = gatewayReceivedAtMs;
      if (sameBoot) {
        const rowEnqueuedMonotonicMs =
          r.enqueued_monotonic_ms === null || r.enqueued_monotonic_ms === undefined
            ? null
            : Number(r.enqueued_monotonic_ms);
        if (rowEnqueuedMonotonicMs !== null && baseMonotonicMs !== undefined) {
          const localWaitedDuringFlushMs =
            flushStartMonotonicSampleMs !== undefined && this.monotonicClock
              ? Math.max(0, this.monotonicClock() - flushStartMonotonicSampleMs)
              : 0;
          const effectiveMonotonicNowMs = baseMonotonicMs + localWaitedDuringFlushMs;
          if (effectiveMonotonicNowMs < rowEnqueuedMonotonicMs) {
            haltedAgents.add(agentId);
            continue;
          }
          elapsedMs = effectiveMonotonicNowMs - rowEnqueuedMonotonicMs;
          if (itemGatewayReceivedAtMs !== undefined) {
            itemGatewayReceivedAtMs += localWaitedDuringFlushMs;
          }
        } else {
          const wallFallback = resolveComparableWallAgeMs();
          if (!wallFallback) {
            haltedAgents.add(agentId);
            continue;
          }
          elapsedMs = wallFallback.elapsedMs;
          itemGatewayReceivedAtMs = wallFallback.itemGatewayReceivedAtMs;
        }
      } else {
        const wallAge = resolveComparableWallAgeMs();
        if (!wallAge) {
          haltedAgents.add(agentId);
          continue;
        }
        elapsedMs = wallAge.elapsedMs;
        itemGatewayReceivedAtMs = wallAge.itemGatewayReceivedAtMs;
      }

      const localBudget = computeCommandExecutionBudget(policy, 0, elapsedMs);
      if (!policy.offlineAllowed || localBudget.isExpired) {
        this.db.prepare("DELETE FROM local_pending_commands WHERE seq = ?").run(Number(r.seq));
        expiredLocally += 1;
        continue;
      }

      const frozenSubmittedEventLogId =
        r.origin_event_log_id === null || r.origin_event_log_id === undefined
          ? null
          : String(r.origin_event_log_id);
      const command = JSON.parse(String(r.payload_json)) as MailboxCommand;
      try {
        gateway.submitMailboxCommand({
          accountId: this.accountId,
          agentId,
          clientCommandId: String(r.client_command_id),
          submittedEventLogId: frozenSubmittedEventLogId,
          command,
          gatewayReceivedAtMs: itemGatewayReceivedAtMs,
          clientElapsedMs: elapsedMs,
        });
        this.db.prepare("DELETE FROM local_pending_commands WHERE seq = ?").run(Number(r.seq));
        sent += 1;
      } catch (err) {
        if (err instanceof ProtocolInvariantError && !err.retryable) {
          this.db
            .prepare(
              "UPDATE local_pending_commands SET status = 'failed_permanent' WHERE seq = ?",
            )
            .run(Number(r.seq));
          failedPermanent += 1;
        } else {
          haltedAgents.add(agentId);
        }
      }
    }
    return { sent, failedPermanent, expiredLocally };
  }

  listUnifiedConversations(folder = "primary"): ConversationSummaryView[] {
    const rows = this.db
      .prepare(
        `SELECT row_json FROM local_conversations
         WHERE folder = ?
         ORDER BY pin_order DESC, last_activity_at_ms DESC, agent_id DESC, conversation_id DESC`,
      )
      .all(folder) as { row_json: string }[];
    return rows.map((r) => JSON.parse(r.row_json) as ConversationSummaryView);
  }

  paginateOlderUnifiedChatList(
    gateway: StatelessAgentGateway,
    folder: "primary" | "automation" | "archived" = "primary",
    limitPerAgent = 50,
  ): { loadedNewConversations: number; skippedOfflineAgentHoles: string[] } {
    const holes = this.db
      .prepare(
        `SELECT h.agent_id, h.upper_pin_order, h.upper_activity_at_ms, h.upper_conversation_id,
                COALESCE(c.agent_online, 0) AS agent_online
         FROM local_chat_list_holes h
         LEFT JOIN local_agent_cursors c ON c.agent_id = h.agent_id
         WHERE h.folder = ?`,
      )
      .all(folder) as {
      agent_id: string;
      upper_pin_order: number;
      upper_activity_at_ms: number;
      upper_conversation_id: string;
      agent_online: number;
    }[];

    let loadedNewConversations = 0;
    const skippedOfflineAgentHoles: string[] = [];

    for (const h of holes) {
      if (Number(h.agent_online) === 0) {
        skippedOfflineAgentHoles.push(h.agent_id);
        continue;
      }
      const knownCursorLogId = this.getCursor(h.agent_id).eventLogId;
      this.assertAgentNotUpgradeLockedForEpoch(h.agent_id);
      if (knownCursorLogId === null) {
        throw new ProtocolInvariantError(
          "STALE_EVENT_LOG_RELOAD_REQUIRED",
          `Cannot page older conversations for '${h.agent_id}' without an initialized local cursor`,
          false,
        );
      }
      const { hostEventLogId, page } = gateway.routeToActiveAgent(
        this.accountId,
        h.agent_id,
        (host) => ({
          hostEventLogId: host.syncMeta.eventLogId,
          page: host.loadOlderConversations({
            folder,
            beforeTuple: {
              pinOrder: Number(h.upper_pin_order),
              lastActivityAtMs: Number(h.upper_activity_at_ms),
              agentId: h.agent_id,
              conversationId: h.upper_conversation_id,
            },
            limit: limitPerAgent,
          }),
        }),
      );
      if (hostEventLogId !== knownCursorLogId) {
        throw new ProtocolInvariantError(
          "STALE_EVENT_LOG_RELOAD_REQUIRED",
          `Local cursor eventLogId '${knownCursorLogId}' differs from Host '${hostEventLogId}'; syncWithAgent required before paging chat list`,
          false,
        );
      }
      for (const conv of page.conversations) {
        if (conv.agentId !== h.agent_id || conv.folder !== folder) {
          throw new ProtocolInvariantError(
            "CHAT_PAGE_TARGET_MISMATCH",
            `Conversation '${conv.conversationId}' (${conv.agentId}/${conv.folder}) mismatches requested (${h.agent_id}/${folder})`,
            false,
          );
        }
      }
      this.db.exec("BEGIN IMMEDIATE");
      try {
        this.checkReadEpochAtWrite(h.agent_id, knownCursorLogId, hostEventLogId);
        const currentHole = this.db
          .prepare(
            `SELECT upper_pin_order, upper_activity_at_ms, upper_conversation_id
             FROM local_chat_list_holes
             WHERE agent_id = ? AND folder = ?`,
          )
          .get(h.agent_id, folder) as
          | {
              upper_pin_order: number;
              upper_activity_at_ms: number;
              upper_conversation_id: string;
            }
          | undefined;
        if (
          !currentHole ||
          Number(currentHole.upper_pin_order) !== Number(h.upper_pin_order) ||
          Number(currentHole.upper_activity_at_ms) !== Number(h.upper_activity_at_ms) ||
          currentHole.upper_conversation_id !== h.upper_conversation_id
        ) {
          throw new ProtocolInvariantError(
            "STALE_EVENT_LOG_RELOAD_REQUIRED",
            `Chat list pagination cursor for '${h.agent_id}/${folder}' changed while read was in flight; retry pagination`,
            false,
          );
        }
        for (const conv of page.conversations) {
          const prev = this.db
            .prepare(
              "SELECT cached_timeline_revision, timeline_stale, synced_event_log_id FROM local_conversations WHERE agent_id = ? AND conversation_id = ?",
            )
            .get(h.agent_id, conv.conversationId) as
            | {
                cached_timeline_revision: number;
                timeline_stale: number;
                synced_event_log_id: string;
              }
            | undefined;
          const sameEpoch = prev !== undefined && prev.synced_event_log_id === hostEventLogId;
          const prevRev = sameEpoch ? Number(prev.cached_timeline_revision) : 0;
          this.db
            .prepare(
              `UPDATE local_timeline_items
               SET stale = 1
               WHERE agent_id = ? AND conversation_id = ?
                 AND (synced_event_log_id != ? OR synced_revision < ?)`,
            )
            .run(h.agent_id, conv.conversationId, hostEventLogId, conv.timelineRevision);
          this.reconcileTailHoleInternal(h.agent_id, conv.conversationId, conv.maxConvSeq);
          const staleRowCnt = Number(
            (
              this.db
                .prepare(
                  "SELECT COUNT(*) AS cnt FROM local_timeline_items WHERE agent_id = ? AND conversation_id = ? AND stale = 1",
                )
                .get(h.agent_id, conv.conversationId) as { cnt: number }
            ).cnt,
          );
          const holeCnt = Number(
            (
              this.db
                .prepare(
                  "SELECT COUNT(*) AS cnt FROM local_timeline_holes WHERE agent_id = ? AND conversation_id = ?",
                )
                .get(h.agent_id, conv.conversationId) as { cnt: number }
            ).cnt,
          );
          const verifiedItemCnt = Number(
            (
              this.db
                .prepare(
                  "SELECT COUNT(*) AS cnt FROM local_timeline_items WHERE agent_id = ? AND conversation_id = ? AND stale = 0 AND synced_event_log_id = ? AND synced_revision >= ?",
                )
                .get(
                  h.agent_id,
                  conv.conversationId,
                  hostEventLogId,
                  conv.timelineRevision,
                ) as { cnt: number }
            ).cnt,
          );
          const fullyVerified =
            holeCnt === 0 &&
            staleRowCnt === 0 &&
            (conv.maxConvSeq > 0
              ? verifiedItemCnt === conv.maxConvSeq
              : prevRev === conv.timelineRevision && prevRev > 0);
          const nextCachedRev = fullyVerified
            ? conv.timelineRevision
            : Math.min(prevRev, conv.timelineRevision);
          const stale =
            staleRowCnt > 0 ||
            (sameEpoch && Number(prev.timeline_stale) === 1) ||
            (prevRev > 0 && conv.timelineRevision > prevRev)
              ? 1
              : 0;
          this.upsertConversationRowInternal(conv, nextCachedRev, stale, hostEventLogId);
          loadedNewConversations += 1;
        }
        if (page.nextHole) {
          this.db
            .prepare(
              `UPDATE local_chat_list_holes
               SET upper_pin_order = ?, upper_activity_at_ms = ?, upper_conversation_id = ?
               WHERE agent_id = ? AND folder = ?`,
            )
            .run(
              page.nextHole.pinOrder,
              page.nextHole.lastActivityAtMs,
              page.nextHole.conversationId,
              h.agent_id,
              folder,
            );
        } else {
          this.db
            .prepare("DELETE FROM local_chat_list_holes WHERE agent_id = ? AND folder = ?")
            .run(h.agent_id, folder);
        }
        this.db.exec("COMMIT");
      } catch (err) {
        this.db.exec("ROLLBACK");
        throw err;
      }
    }

    return { loadedNewConversations, skippedOfflineAgentHoles };
  }

  getCachedItems(agentId: string, conversationId: string): {
    item: TimelineItemView;
    stale: boolean;
  }[] {
    const rows = this.db
      .prepare(
        `SELECT stale, row_json FROM local_timeline_items
         WHERE agent_id = ? AND conversation_id = ?
         ORDER BY conv_seq ASC`,
      )
      .all(agentId, conversationId) as { stale: number; row_json: string }[];
    return rows.map((r) => ({
      item: JSON.parse(r.row_json) as TimelineItemView,
      stale: Number(r.stale) === 1,
    }));
  }

  /**
   * v4.9 Probe A Full-Prompt Verification Before DR Confirmation:
   * Fetches the verbatim `runs.prompt_text` from the authoritative Agent Host when a timeline `user_message`
   * was truncated to `<= 4KiB` inline preview (`payload.fullTextBlob` present), verifying SHA-256 integrity
   * against any locally cached `fullTextBlob` reference so users can distinguish long prompts differing only near the tail.
   */
  inspectRunFullPrompt(
    gateway: StatelessAgentGateway,
    input: {
      agentId: string;
      conversationId: string;
      runId: string;
    },
  ): RunPromptDetailView {
    this.assertAgentNotUpgradeLockedForEpoch(input.agentId);
    const knownLogBefore = this.getCursor(input.agentId).eventLogId;
    const detail = gateway.getRunPromptDetailViaGateway({
      accountId: this.accountId,
      agentId: input.agentId,
      conversationId: input.conversationId,
      runId: input.runId,
    });
    const knownLogAfter = this.getCursor(input.agentId).eventLogId;
    if (knownLogBefore !== knownLogAfter) {
      throw new ProtocolInvariantError(
        "STALE_EVENT_LOG_RELOAD_REQUIRED",
        `Local cursor eventLogId changed from '${String(knownLogBefore)}' to '${String(knownLogAfter)}' while reading full prompt; retry against current timeline`,
        false,
      );
    }
    if (
      !detail ||
      typeof detail.promptText !== "string" ||
      detail.agentId !== input.agentId ||
      detail.conversationId !== input.conversationId ||
      detail.runId !== input.runId ||
      (knownLogAfter !== null && detail.eventLogId !== knownLogAfter)
    ) {
      throw new ProtocolInvariantError(
        "PROMPT_DETAIL_TARGET_MISMATCH",
        `Full prompt response identity mismatches requested (${input.agentId}/${input.conversationId}/${input.runId}@${String(knownLogAfter)})`,
        false,
      );
    }
    const actualBytes = Buffer.byteLength(detail.promptText, "utf8");
    const actualSha256 = createHash("sha256").update(detail.promptText, "utf8").digest("hex");
    if (actualBytes !== detail.promptByteLength || actualSha256 !== detail.promptSha256) {
      throw new ProtocolInvariantError(
        "PROMPT_BLOB_DIGEST_MISMATCH",
        `Full prompt content (${actualBytes}B, sha256=${actualSha256}) disagrees with response metadata (${String(detail.promptByteLength)}B, sha256=${String(detail.promptSha256)})`,
        false,
      );
    }
    const cachedUserRow = this.db
      .prepare(
        `SELECT row_json, synced_event_log_id FROM local_timeline_items
         WHERE agent_id = ? AND conversation_id = ?
           AND json_extract(row_json, '$.runId') = ?
           AND json_extract(row_json, '$.payload.kind') = 'user_message'
         LIMIT 1`,
      )
      .get(input.agentId, input.conversationId, input.runId) as
      | { row_json: string; synced_event_log_id: string }
      | undefined;
    if (cachedUserRow) {
      if (
        cachedUserRow.synced_event_log_id !== "" &&
        cachedUserRow.synced_event_log_id !== detail.eventLogId
      ) {
        throw new ProtocolInvariantError(
          "STALE_EVENT_LOG_RELOAD_REQUIRED",
          `Cached user_message epoch '${cachedUserRow.synced_event_log_id}' disagrees with prompt detail epoch '${detail.eventLogId}'`,
          false,
        );
      }
      const parsed = JSON.parse(cachedUserRow.row_json) as TimelineItemView;
      if (parsed.payload.kind === "user_message") {
        if (parsed.payload.fullTextBlob !== undefined) {
          const previewPrefix = parsed.payload.textPreview.endsWith("…")
            ? parsed.payload.textPreview.slice(0, -1)
            : parsed.payload.textPreview;
          if (
            parsed.payload.fullTextBlob.sha256 !== actualSha256 ||
            parsed.payload.fullTextBlob.sizeBytes !== actualBytes ||
            !detail.promptText.startsWith(previewPrefix)
          ) {
            throw new ProtocolInvariantError(
              "PROMPT_BLOB_DIGEST_MISMATCH",
              `Full prompt (${actualBytes}B, sha256=${actualSha256}) does not match cached preview blob (${parsed.payload.fullTextBlob.sizeBytes}B, sha256=${parsed.payload.fullTextBlob.sha256}); resync required`,
              false,
            );
          }
        } else if (parsed.payload.textPreview !== detail.promptText) {
          throw new ProtocolInvariantError(
            "PROMPT_BLOB_DIGEST_MISMATCH",
            "Full prompt disagrees with untruncated cached user_message preview; resync required",
            false,
          );
        }
      }
    }
    return detail;
  }

  /**
   * v5.0 Complete Render-Time Recovery Scope Binding (`Probe A`):
   * Freezes `(log, ids, blockingAttemptIds, handoffReservations, scopeDigest)` when displaying the recovery confirmation dialog
   * and verifies digest integrity locally before handing the immutable scope token to UI.
   */
  bindRenderedRecoveryScope(
    gateway: StatelessAgentGateway,
    input: {
      agentId: string;
      conversationId: string;
    },
  ): ExpectedRecoveryScope {
    this.assertAgentNotUpgradeLockedForEpoch(input.agentId);
    const knownLogBefore = this.getCursor(input.agentId).eventLogId;
    const rawScope = gateway.getConversationRecoveryScopeViaGateway({
      accountId: this.accountId,
      agentId: input.agentId,
      conversationId: input.conversationId,
    });
    const scope = validateCompleteExpectedRecoveryScope(rawScope);
    const cur = this.getCursor(input.agentId);
    if (
      cur.eventLogId !== knownLogBefore ||
      (cur.eventLogId !== null && cur.eventLogId !== scope.log)
    ) {
      throw new ProtocolInvariantError(
        "STALE_EVENT_LOG_RELOAD_REQUIRED",
        `Local cursor eventLogId ('${String(knownLogBefore)}' -> '${String(cur.eventLogId)}') differs from Host recovery scope '${scope.log}'; syncWithAgent required before confirming recovery`,
        false,
      );
    }
    return scope;
  }

  resumeConversationQueueOnClient(
    gateway: StatelessAgentGateway,
    input: {
      agentId: string;
      conversationId: string;
      commandId: string;
      expectedRecovery: ExpectedRecoveryScope;
      nowMs: number;
    },
  ): ConversationSummaryView {
    this.assertAgentNotUpgradeLockedForEpoch(input.agentId);
    const validatedScope = validateCompleteExpectedRecoveryScope(input.expectedRecovery);
    return gateway.resumeConversationQueueViaGateway({
      accountId: this.accountId,
      agentId: input.agentId,
      commandId: input.commandId,
      conversationId: input.conversationId,
      expectedRecovery: validatedScope,
      nowMs: input.nowMs,
    });
  }
}

export function simulateResumeRaceReplacement(input: {
  oldSocketPongDelayMs: number | null;
  replacementHandshakeDelayMs: number;
  replacementThresholdMs?: number;
}): {
  winner: "existing_socket" | "replacement_socket";
  replacementDialed: boolean;
  abortedReplacement: boolean;
  forceClosedOldZombie: boolean;
  settledAtMs: number;
} {
  const thresholdMs = input.replacementThresholdMs ?? PROTOCOL_LIMITS.RESUME_REPLACEMENT_AFTER_MS;
  if (input.oldSocketPongDelayMs !== null && input.oldSocketPongDelayMs <= thresholdMs) {
    return {
      winner: "existing_socket",
      replacementDialed: false,
      abortedReplacement: false,
      forceClosedOldZombie: false,
      settledAtMs: input.oldSocketPongDelayMs,
    };
  }

  const replacementReadyAtMs = thresholdMs + input.replacementHandshakeDelayMs;
  const oldPongAtMs = input.oldSocketPongDelayMs ?? Number.POSITIVE_INFINITY;

  if (oldPongAtMs <= replacementReadyAtMs) {
    return {
      winner: "existing_socket",
      replacementDialed: true,
      abortedReplacement: true,
      forceClosedOldZombie: false,
      settledAtMs: oldPongAtMs,
    };
  }

  return {
    winner: "replacement_socket",
    replacementDialed: true,
    abortedReplacement: false,
    forceClosedOldZombie: true,
    settledAtMs: replacementReadyAtMs,
  };
}
