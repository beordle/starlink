import { createHash } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import { AGENT_HOST_SCHEMA_VERSION } from "@starlink/gateway-contracts/schema";
import { prepareHostDatabase } from "./hostIdentity.ts";
import {
  DEFAULT_PROVIDER_CAPABILITIES,
  PROTOCOL_LIMITS,
  ProtocolInvariantError,
  assertRoutingIdentifierBounds,
  compactWireConversations,
  computeCommandPayloadSha256,
  computeRecoveryScopeDigest,
  deriveBoundedAttemptId,
  deriveInteractionCardState,
  deriveRunStatus,
  doesDecisionImplySideEffectRisk,
  getMaxOfflineCommandTtlMs,
  isRemainingExecutionBudgetExpired,
  jsonEscapedStringBytes,
  projectBoundedNativeThreadRef,
  validateCompleteExpectedRecoveryScope,
  type AgentAuthorityLease,
  type BlobRef,
  type AttemptStatus,
  type ChatListSortTuple,
  type CommandReceiptStatus,
  type ConversationFolder,
  type ConversationSummaryView,
  type ConversationSyncMode,
  type EffectLane,
  type ExpectedRecoveryScope,
  type GetDifferenceResponse,
  type HandoffRecoveryTarget,
  type HandoffReservation,
  type InteractionOption,
  type LegacyPartialRecoveryScope,
  type MailboxCommand,
  type MailboxTurnSubmitCommand,
  type OutboxEffectRecord,
  type OutboxEffectStatus,
  type PermissionOptionEffect,
  type ProviderCapabilities,
  type PtsCommitBatch,
  type PtsDomainEvent,
  type PushSignal,
  type RunPromptDetailView,
  type RunQueueState,
  type RunStatus,
  type TimelineItemPayload,
  type TimelineItemView,
} from "@starlink/gateway-contracts/contracts";

export interface NativeProviderTurnInspection {
  readonly status: "completed" | "failed" | "running" | "unknown";
  readonly resultText?: string;
}

export type AbortStartingTurnResult =
  | { readonly outcome: "terminated" }
  | { readonly outcome: "already_completed"; readonly resultText?: string }
  | { readonly outcome: "unknown" };

export interface ProviderAdapter {
  startTurn(input: {
    executionKey: string;
    nativeThreadRef: string;
    runId: string;
    runAttemptId: string;
    prompt: string;
  }): void;
  interruptTurn(input: {
    nativeThreadRef: string;
    runId: string;
    runAttemptId: string;
    cancelledInteractionIds?: readonly string[];
  }): void;
  abortStartingTurn(input: {
    nativeThreadRef: string;
    runId: string;
    runAttemptId: string;
    reason: "early_stop_timeout";
  }): AbortStartingTurnResult;
  applyDecision(input: {
    nativeThreadRef: string;
    runId: string;
    interactionId: string;
    optionId: string;
  }): void;
  inspectTurnAfterCrash(input: {
    executionKey: string;
    nativeThreadRef: string;
    runId: string;
    runAttemptId: string;
  }): NativeProviderTurnInspection;
}

export class CommandOutputHub {
  private readonly tails = new Map<string, string>();
  private readonly subscribers = new Map<
    string,
    Set<{ pendingAppend: string; pendingBytes: number; needsReplace: boolean }>
  >();

  append(conversationId: string, itemId: string, chunk: string): void {
    const key = `${conversationId}\u0000${itemId}`;
    const chunkBytes = Buffer.byteLength(chunk, "utf8");
    const nextTail = (this.tails.get(key) ?? "") + chunk;
    this.tails.set(key, nextTail.slice(-64 * 1024));
    for (const sub of this.subscribers.get(key) ?? []) {
      if (!sub.needsReplace) {
        sub.pendingAppend += chunk;
        sub.pendingBytes += chunkBytes;
        if (sub.pendingBytes > PROTOCOL_LIMITS.COMMAND_OUTPUT_MAX_APPEND_BYTES) {
          sub.needsReplace = true;
          sub.pendingAppend = "";
          sub.pendingBytes = 0;
        }
      }
    }
  }

  subscribe(conversationId: string, itemId: string) {
    const key = `${conversationId}\u0000${itemId}`;
    const sub = { pendingAppend: "", pendingBytes: 0, needsReplace: true };
    let set = this.subscribers.get(key);
    if (!set) {
      set = new Set();
      this.subscribers.set(key, set);
    }
    set.add(sub);
    return {
      pollFrame: (): { mode: "replace" | "append"; text: string } | null => {
        if (sub.needsReplace) {
          sub.needsReplace = false;
          sub.pendingAppend = "";
          sub.pendingBytes = 0;
          return { mode: "replace", text: this.tails.get(key) ?? "" };
        }
        if (sub.pendingBytes > 0) {
          const text = sub.pendingAppend;
          sub.pendingAppend = "";
          sub.pendingBytes = 0;
          return { mode: "append", text };
        }
        return null;
      },
      unsubscribe: () => set?.delete(sub),
    };
  }
}

export interface AgentHostListeners {
  onCommittedBatch?: (input: {
    agentId: string;
    accountId: string;
    eventLogId: string;
    prevPts: number;
    batch: PtsCommitBatch;
  }) => void;
  onEventLogRotated?: (input: {
    agentId: string;
    accountId: string;
    eventLogId: string;
    headPts: number;
  }) => void;
  onPushSignal?: (signal: PushSignal) => void;
}

/**
 * v3.4 Pure SSOT Agent Host Runtime:
 * 1. `provider_instances` is the sole SSOT for `provider_kind` & `capabilities_json`.
 * 2. `conversations` holds ONLY default next-attempt routing (`default_provider_instance_id`, `default_native_thread_ref`) — NO `queue_held` flag!
 * 3. `isConversationQueueHeld` is purely derived from unresolved blocking incidents on `run_attempts` / `runs`.
 * 4. `runs` tracks ONLY queue intent (`queue_state`, `latest_attempt_id`) enforced by a SQLite `CHECK` constraint — NO duplicate `status` column!
 * 5. `run_attempts` holds immutable `(provider_instance_id, provider_kind, native_thread_ref, execution_key)` and is the sole `AttemptStatus` SSOT.
 * 6. `interactions` is a normalized relational table; card states in `timeline_items` are purely derived via `deriveInteractionCardState`.
 * 7. `effect_outbox` (`effect_key`, `run_attempt_id`) arbitrates approve-vs-cancel dispatch ownership atomically via SQLite CAS (T42).
 */
export class AgentHostRuntime {
  readonly agentId: string;
  readonly accountId: string;
  readonly instanceId: string;
  readonly defaultProviderInstanceId: string;
  readonly db: DatabaseSync;
  readonly outputHub = new CommandOutputHub();
  private readonly defaultProvider: ProviderAdapter;
  private readonly providersByInstance = new Map<string, ProviderAdapter>();
  private listeners: AgentHostListeners = {};
  private heldLease: AgentAuthorityLease | null = null;
  private verifyLeaseFn?: (lease: AgentAuthorityLease, nowMs: number) => boolean;
  private readonly monotonicClock?: () => number;
  private readonly deferPublicationAck: boolean;
  private inFlightSentPts = 0;
  private readonly inFlightSentPushIds = new Set<string>();

  public crashAfterCommitBeforePublish = false;
  public crashDuringRecoveryAfterReconcilingMark = false;
  public pauseAfterRecoveryChunkCountForTest: number | null = null;

  constructor(opts: {
    agentId: string;
    accountId: string;
    provider: ProviderAdapter;
    defaultProviderInstanceId?: string;
    instanceId?: string;
    db?: DatabaseSync;
    eventLogId?: string;
    lease?: AgentAuthorityLease;
    verifyLease?: (lease: AgentAuthorityLease, nowMs: number) => boolean;
    monotonicClock?: () => number;
    deferPublicationAck?: boolean;
  }) {
    assertRoutingIdentifierBounds("agentId", opts.agentId);
    assertRoutingIdentifierBounds("accountId", opts.accountId);
    this.agentId = opts.agentId;
    this.accountId = opts.accountId;
    this.instanceId = opts.instanceId ?? `inst_${opts.agentId}_default`;
    this.defaultProviderInstanceId = opts.defaultProviderInstanceId ?? "inst_acp_default";
    this.defaultProvider = opts.provider;
    this.heldLease = opts.lease ?? null;
    this.verifyLeaseFn = opts.verifyLease;
    this.monotonicClock = opts.monotonicClock;
    this.deferPublicationAck = opts.deferPublicationAck ?? false;
    this.db = opts.db ?? new DatabaseSync(":memory:");
    this.providersByInstance.set(this.defaultProviderInstanceId, opts.provider);
    this.initSchema(opts.eventLogId ?? `elog_${opts.agentId}_v1`);
  }

  nowMonotonicMs(): number | undefined {
    return this.monotonicClock ? this.monotonicClock() : undefined;
  }

  registerProviderInstance(input: {
    providerInstanceId: string;
    providerKind: string;
    adapter: ProviderAdapter;
    capabilities?: ProviderCapabilities;
  }): void {
    assertRoutingIdentifierBounds("providerInstanceId", input.providerInstanceId);
    assertRoutingIdentifierBounds("providerKind", input.providerKind);
    this.providersByInstance.set(input.providerInstanceId, input.adapter);
    this.db
      .prepare(
        `INSERT INTO provider_instances (provider_instance_id, provider_kind, capabilities_json)
         VALUES (?, ?, ?)
         ON CONFLICT(provider_instance_id) DO UPDATE SET
           provider_kind = excluded.provider_kind,
           capabilities_json = excluded.capabilities_json`,
      )
      .run(
        input.providerInstanceId,
        input.providerKind,
        JSON.stringify(input.capabilities ?? DEFAULT_PROVIDER_CAPABILITIES),
      );
  }

  /**
   * v3.5 P0 Fix (Probes 02 & 03): Strict `providerInstanceId` resolution — NEVER silently falls back to `defaultProvider`!
   * If a bound `RunAttempt` belongs to an instance not yet registered in memory, dispatch/inspection waits until that exact instance registers.
   */
  private getRegisteredAdapter(providerInstanceId: string): ProviderAdapter | undefined {
    return this.providersByInstance.get(providerInstanceId);
  }

  private ensureProviderInstanceRow(providerInstanceId: string, providerKind: string): void {
    this.db
      .prepare(
        `INSERT OR IGNORE INTO provider_instances (provider_instance_id, provider_kind, capabilities_json)
         VALUES (?, ?, ?)`,
      )
      .run(providerInstanceId, providerKind, JSON.stringify(DEFAULT_PROVIDER_CAPABILITIES));
  }

  setAuthorityLease(
    lease: AgentAuthorityLease,
    verifyLease: (lease: AgentAuthorityLease, nowMs: number) => boolean,
  ): void {
    this.heldLease = lease;
    this.verifyLeaseFn = verifyLease;
  }

  assertAuthorityLeaseValid(nowMs = Date.now()): void {
    if (!this.verifyLeaseFn) return;
    if (!this.heldLease || !this.verifyLeaseFn(this.heldLease, nowMs)) {
      throw new ProtocolInvariantError(
        "AUTHORITY_LEASE_FENCED",
        `Instance ${this.instanceId} no longer holds active AgentAuthorityLease for ${this.agentId}`,
        false,
      );
    }
    const row = this.db
      .prepare("SELECT min_fenced_authority_epoch FROM sync_state WHERE singleton_id = 1")
      .get() as { min_fenced_authority_epoch: number } | undefined;
    if (row) {
      const fenced = Number(row.min_fenced_authority_epoch);
      if (this.heldLease.authorityEpoch < fenced) {
        throw new ProtocolInvariantError(
          "AUTHORITY_LEASE_FENCED",
          `Local storage fenced at epoch ${fenced} > ${this.heldLease.authorityEpoch}`,
          false,
        );
      }
      if (this.heldLease.authorityEpoch > fenced) {
        this.db
          .prepare("UPDATE sync_state SET min_fenced_authority_epoch = ? WHERE singleton_id = 1")
          .run(this.heldLease.authorityEpoch);
      }
    }
  }

  /** 记下网关授予的写者代次；更小的代次说明对方的记录比本机旧，不能接受。 */
  adoptAuthorityEpoch(authorityEpoch: number): void {
    const { fenced } = this.db
      .prepare("SELECT min_fenced_authority_epoch AS fenced FROM sync_state WHERE singleton_id = 1")
      .get() as { fenced: number };
    if (authorityEpoch < Number(fenced)) {
      throw new ProtocolInvariantError(
        "AUTHORITY_LEASE_FENCED",
        `Gateway granted epoch ${authorityEpoch}, but this host already holds ${fenced}`,
        true,
      );
    }
    this.db
      .prepare("UPDATE sync_state SET min_fenced_authority_epoch = ? WHERE singleton_id = 1")
      .run(authorityEpoch);
  }

  setListeners(listeners: AgentHostListeners): void {
    this.listeners = listeners;
  }

  private initSchema(initialEventLogId: string): void {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const verRow = this.db.prepare("PRAGMA user_version").get() as { user_version: number };
      const existingVersion = Number(verRow.user_version);
      if (!Number.isInteger(existingVersion) || existingVersion < 0) {
        throw new ProtocolInvariantError(
          "HOST_SCHEMA_CORRUPT",
          `Invalid AgentHost SQLite user_version=${String(verRow.user_version)}`,
          false,
        );
      }
      if (existingVersion > AGENT_HOST_SCHEMA_VERSION) {
        throw new ProtocolInvariantError(
          "HOST_SCHEMA_NEWER",
          `AgentHost SQLite user_version=${existingVersion} is newer than supported ${AGENT_HOST_SCHEMA_VERSION}; upgrade runtime before opening`,
          false,
        );
      }
      prepareHostDatabase(this.db);

      const existing = this.db
        .prepare("SELECT singleton_id FROM sync_state WHERE singleton_id = 1")
        .get();
      if (!existing) {
        this.db
          .prepare(
            "INSERT INTO sync_state (singleton_id, event_log_id, last_pts, min_retained_pts, published_pts) VALUES (1, ?, 0, 1, 0)",
          )
          .run(initialEventLogId);
      }
      this.ensureProviderInstanceRow(this.defaultProviderInstanceId, "acp_native");
      this.db.exec(`PRAGMA user_version = ${AGENT_HOST_SCHEMA_VERSION}`);
      this.db.exec("COMMIT");
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }

  /**
   * Public SSOT inspection helpers (zero duplicate state columns!).
   */
  getHandoffReservation(runId: string): HandoffReservation | null {
    const row = this.db
      .prepare(
        `SELECT run_id, queue_state, handoff_generation, handoff_reserved_attempt_id, handoff_expires_at_ms
         FROM runs
         WHERE run_id = ?`,
      )
      .get(runId) as
      | {
          run_id: string;
          queue_state: RunQueueState;
          handoff_generation: number;
          handoff_reserved_attempt_id: string | null;
          handoff_expires_at_ms: number | null;
        }
      | undefined;
    if (
      !row ||
      row.queue_state !== "awaiting_handoff" ||
      row.handoff_reserved_attempt_id === null ||
      row.handoff_expires_at_ms === null
    ) {
      return null;
    }
    return {
      runId: row.run_id,
      attemptId: row.handoff_reserved_attempt_id,
      handoffGeneration: Number(row.handoff_generation),
      expiresAtMs: Number(row.handoff_expires_at_ms),
    };
  }

  getRunStatus(runId: string): RunStatus | undefined {
    const row = this.db
      .prepare(
        `SELECT r.queue_state, a.status AS attempt_status
         FROM runs r
         LEFT JOIN run_attempts a ON a.attempt_id = r.latest_attempt_id
         WHERE r.run_id = ?`,
      )
      .get(runId) as
      | { queue_state: RunQueueState; attempt_status: AttemptStatus | null }
      | undefined;
    if (!row) return undefined;
    return deriveRunStatus(row.queue_state, row.attempt_status);
  }

  /**
   * Single shared SSOT predicate for blocking attempt incidents (v3.5 Probes 05 & 06):
   * Used identically by `isConversationQueueHeld` AND `resumeConversationQueue`!
   */
  private static readonly BLOCKING_ATTEMPT_INCIDENT_SQL = `(
    status IN ('unknown', 'needs_user_confirmation')
    OR (status = 'failed' AND (failure_reason = 'CRASH_LOOP_ABORTED' OR side_effect_may_have_started = 1))
  )`;

  isConversationQueueHeld(conversationId: string): boolean {
    const attemptHold = this.db
      .prepare(
        `SELECT 1 AS held
         FROM run_attempts a
         JOIN runs r ON r.run_id = a.run_id
         WHERE r.conversation_id = ?
           AND a.incident_resolved_at_ms IS NULL
           AND ${AgentHostRuntime.BLOCKING_ATTEMPT_INCIDENT_SQL.replaceAll("status", "a.status").replaceAll("failure_reason", "a.failure_reason").replaceAll("side_effect_may_have_started", "a.side_effect_may_have_started")}
         LIMIT 1`,
      )
      .get(conversationId);
    if (attemptHold) return true;

    const queueHold = this.db
      .prepare(
        `SELECT 1 AS held
         FROM runs
         WHERE conversation_id = ?
           AND queue_state = 'needs_user_confirmation_in_queue'
           AND held_incident_resolved_at_ms IS NULL
         LIMIT 1`,
      )
      .get(conversationId);
    if (queueHold !== undefined) return true;

    // v4.9 Probe B Multi-Batch Recovery Barrier: Keep scheduling barrier raised until ALL confirmed recovery chunks complete!
    const recoveryDrainHold = this.db
      .prepare(
        `SELECT 1 AS held
         FROM queue_recovery_operations
         WHERE conversation_id = ? AND status = 'draining'
         LIMIT 1`,
      )
      .get(conversationId);
    return recoveryDrainHold !== undefined;
  }

  private hasOtherActiveOrReservedSlot(conversationId: string, excludeRunId?: string): boolean {
    const row = this.db
      .prepare(
        `SELECT 1 AS busy
         FROM runs r
         LEFT JOIN run_attempts a ON a.attempt_id = r.latest_attempt_id
         WHERE r.conversation_id = ?
           AND (? IS NULL OR r.run_id != ?)
           AND (
             r.queue_state = 'awaiting_handoff'
             OR (
               r.queue_state = 'delegated'
               AND a.status IN ('pending_dispatch', 'starting', 'running', 'waiting_interaction', 'cancelling')
             )
           )
         LIMIT 1`,
      )
      .get(conversationId, excludeRunId ?? null, excludeRunId ?? null);
    return row !== undefined;
  }

  /**
   * Single atomic SSOT entrypoint for rotating `sync_state.event_log_id` (`v4.6` Probe B):
   * Used uniformly by `bootstrapFromAsyncDisasterBackup`, `exportSnapshotDb({ rotateEventLogIdTo })`, and `rotateEventLogId`
   * so `event_log_id` rotation and `log_rotation_count` increment can NEVER diverge across recovery paths or test fixtures.
   */
  private static rotateSyncStateEventLogInternal(
    db: DatabaseSync,
    newEventLogId: string,
    opts?: { setDisasterRecoveryHold?: boolean },
  ): void {
    db.prepare(
      `UPDATE sync_state
       SET log_rotation_count = CASE WHEN event_log_id != ? THEN log_rotation_count + 1 ELSE log_rotation_count END,
           event_log_id = ?,
           disaster_recovery_hold = CASE WHEN ? = 1 THEN 1 ELSE disaster_recovery_hold END
       WHERE singleton_id = 1`,
    ).run(newEventLogId, newEventLogId, opts?.setDisasterRecoveryHold ? 1 : 0);
  }

  exportSnapshotDb(opts: { rotateEventLogIdTo?: string } = {}): DatabaseSync {
    const clone = new DatabaseSync(":memory:");
    this.initSchemaOnDb(clone);
    const tables = [
      "sync_state",
      "host_identity",
      "provider_instances",
      "conversations",
      "runs",
      "run_attempts",
      "interactions",
      "timeline_items",
      "pts_batches",
      "command_receipts",
      "effect_outbox",
      "push_outbox",
      "queue_recovery_operations",
    ];
    for (const tbl of tables) {
      const rows = this.db.prepare(`SELECT * FROM ${tbl}`).all() as Record<string, unknown>[];
      if (rows.length === 0) continue;
      clone.exec(`DELETE FROM ${tbl}`);
      const cols = Object.keys(rows[0]!);
      const placeholders = cols.map(() => "?").join(", ");
      const ins = clone.prepare(
        `INSERT INTO ${tbl} (${cols.join(", ")}) VALUES (${placeholders})`,
      );
      for (const r of rows) {
        ins.run(...cols.map((c) => r[c] as string | number | null));
      }
    }
    if (opts.rotateEventLogIdTo) {
      AgentHostRuntime.rotateSyncStateEventLogInternal(clone, opts.rotateEventLogIdTo);
    }
    return clone;
  }

  bootstrapFromAsyncDisasterBackup(newEventLogId: string, nowMs: number): void {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      AgentHostRuntime.rotateSyncStateEventLogInternal(this.db, newEventLogId, {
        setDisasterRecoveryHold: true,
      });

      // Cancel any pre-DR in-flight chunked recovery operation so an inherited confirmation from an older generation
      // NEVER resumes draining after an async disaster snapshot restore!
      this.db
        .prepare(
          "UPDATE queue_recovery_operations SET status = 'aborted_by_dr', completed_at_ms = ? WHERE status = 'draining'",
        )
        .run(nowMs);

      // Retire ALL inherited process_bound effects — including `queued`! (T27)
      this.db
        .prepare(
          `UPDATE effect_outbox
           SET status = 'retired'
           WHERE policy = 'process_bound' AND status IN ('queued', 'started', 'reconciling')`,
        )
        .run();

      // Freeze all `awaiting_handoff` runs, non-terminal attempts & queued runs into `needs_user_confirmation` (automatically deriving `queueHeld = true`!):
      this.db
        .prepare(
          `UPDATE runs
           SET queue_state = 'delegated',
               handoff_reserved_attempt_id = NULL,
               handoff_expires_at_ms = NULL,
               handoff_generation = handoff_generation + 1
           WHERE queue_state = 'awaiting_handoff'`,
        )
        .run();

      const openAttempts = this.db
        .prepare(
          `SELECT a.attempt_id, r.run_id, r.conversation_id, r.assistant_item_id
           FROM run_attempts a
           JOIN runs r ON r.run_id = a.run_id
           WHERE a.status IN ('pending_dispatch', 'starting', 'running', 'waiting_interaction', 'cancelling')
              OR (r.latest_attempt_id = a.attempt_id AND a.status = 'failed' AND a.failure_reason IN ('usage_limit', 'auth_required') AND a.side_effect_may_have_started = 0)`,
        )
        .all() as {
        attempt_id: string;
        run_id: string;
        conversation_id: string;
        assistant_item_id: string;
      }[];

      for (const a of openAttempts) {
        this.db
          .prepare(
            "UPDATE run_attempts SET status = 'needs_user_confirmation', incident_resolved_at_ms = NULL, settled_at_ms = ? WHERE attempt_id = ?",
          )
          .run(nowMs, a.attempt_id);
        this.prepareInteractionCancellationStateInternal(a.attempt_id, nowMs);
        // Re-project open interaction cards in exact byte-measured (`<= 24KiB` including `conv_upsert`) chunks inside DR bootstrap!
        const openCards = this.db
          .prepare("SELECT interaction_uid FROM interactions WHERE attempt_id = ?")
          .all(a.attempt_id) as { interaction_uid: number }[];
        let batchEvents: PtsDomainEvent[] = [];
        const flushCardBatch = () => {
          if (batchEvents.length === 0) return;
          const cPts = this.syncMeta.lastPts + 1;
          this.db.prepare("UPDATE sync_state SET last_pts = ? WHERE singleton_id = 1").run(cPts);
          this.db
            .prepare("UPDATE conversations SET updated_pts = ? WHERE conversation_id = ?")
            .run(cPts, a.conversation_id);
          const withConv = this.fitEventsConvSummariesToByteBudget(
            [
              ...batchEvents,
              {
                eventKind: "conv_upsert",
                conversationId: a.conversation_id,
                targetId: a.conversation_id,
                summary: this.buildSummaryView(a.conversation_id),
              },
            ],
            PROTOCOL_LIMITS.RECOVERY_CHUNK_MAX_BYTES,
          );
          const cJson = JSON.stringify(withConv);
          this.db
            .prepare("INSERT INTO pts_batches (pts, events_json, byte_size) VALUES (?, ?, ?)")
            .run(cPts, cJson, Buffer.byteLength(cJson, "utf8"));
          batchEvents = [];
        };
        for (const ic of openCards) {
          const uid = Number(ic.interaction_uid);
          if (!this.isInteractionProjectionOutdatedInternal(uid)) continue;
          this.db.exec("SAVEPOINT sp_dr_card");
          const nextPts = this.syncMeta.lastPts + 1;
          const cardUp = this.projectInteractionCardInternal(uid, false, nowMs, nextPts);
          const ev: PtsDomainEvent = {
            eventKind: "item_upsert",
            conversationId: a.conversation_id,
            targetId: cardUp.item.itemId,
            item: cardUp.item,
          };
          const candidateBytes = Buffer.byteLength(
            JSON.stringify([
              ...batchEvents,
              ev,
              {
                eventKind: "conv_upsert",
                conversationId: a.conversation_id,
                targetId: a.conversation_id,
                summary: cardUp.convSummary,
              },
            ]),
            "utf8",
          );
          if (
            batchEvents.length > 0 &&
            candidateBytes > PROTOCOL_LIMITS.RECOVERY_CHUNK_MAX_BYTES
          ) {
            this.db.exec("ROLLBACK TO sp_dr_card; RELEASE sp_dr_card");
            flushCardBatch();
            const retryPts = this.syncMeta.lastPts + 1;
            const retryUp = this.projectInteractionCardInternal(uid, false, nowMs, retryPts);
            batchEvents.push({
              eventKind: "item_upsert",
              conversationId: a.conversation_id,
              targetId: retryUp.item.itemId,
              item: retryUp.item,
            });
          } else {
            this.db.exec("RELEASE sp_dr_card");
            batchEvents.push(ev);
          }
        }
        flushCardBatch();

        const pts = this.syncMeta.lastPts + 1;
        this.db
          .prepare("UPDATE sync_state SET last_pts = ? WHERE singleton_id = 1")
          .run(pts);
        const up = this.upsertTimelineItemInternal({
          conversationId: a.conversation_id,
          itemId: a.assistant_item_id,
          runId: a.run_id,
          runAttemptId: a.attempt_id,
          countsAsUnread: true,
          payload: {
            kind: "assistant_message",
            runId: a.run_id,
            attemptId: a.attempt_id,
            status: "needs_user_confirmation",
            textPreview: "[实例从异步灾备快照恢复，原排队/运行任务已冻结，请核实后确认是否继续]",
          },
          nowMs,
          pts,
        });
        const evJson = JSON.stringify(
          this.fitEventsConvSummariesToByteBudget(
            this.eventsForUpsert(up.convSummary, up.item),
            PROTOCOL_LIMITS.RECOVERY_CHUNK_MAX_BYTES,
          ),
        );
        this.db
          .prepare("INSERT INTO pts_batches (pts, events_json, byte_size) VALUES (?, ?, ?)")
          .run(pts, evJson, Buffer.byteLength(evJson, "utf8"));
      }

      const unspawnedQueuedRuns = this.db
        .prepare(
          "SELECT run_id, conversation_id, assistant_item_id FROM runs WHERE queue_state = 'queued'",
        )
        .all() as { run_id: string; conversation_id: string; assistant_item_id: string }[];
      for (const qr of unspawnedQueuedRuns) {
        this.db
          .prepare(
            "UPDATE runs SET queue_state = 'needs_user_confirmation_in_queue' WHERE run_id = ?",
          )
          .run(qr.run_id);
        const pts = this.syncMeta.lastPts + 1;
        this.db
          .prepare("UPDATE sync_state SET last_pts = ? WHERE singleton_id = 1")
          .run(pts);
        const up = this.upsertTimelineItemInternal({
          conversationId: qr.conversation_id,
          itemId: qr.assistant_item_id,
          runId: qr.run_id,
          countsAsUnread: true,
          payload: {
            kind: "assistant_message",
            runId: qr.run_id,
            status: "needs_user_confirmation",
            textPreview: "[实例从异步灾备快照恢复，原排队任务已冻结]",
          },
          nowMs,
          pts,
        });
        const evJson = JSON.stringify(
          this.fitEventsConvSummariesToByteBudget(
            this.eventsForUpsert(up.convSummary, up.item),
            PROTOCOL_LIMITS.RECOVERY_CHUNK_MAX_BYTES,
          ),
        );
        this.db
          .prepare("INSERT INTO pts_batches (pts, events_json, byte_size) VALUES (?, ?, ?)")
          .run(pts, evJson, Buffer.byteLength(evJson, "utf8"));
      }

      this.db
        .prepare("UPDATE sync_state SET disaster_recovery_hold = 0 WHERE singleton_id = 1")
        .run();
      this.db.exec("COMMIT");
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
    const meta = this.syncMeta;
    this.listeners.onEventLogRotated?.({
      agentId: this.agentId,
      accountId: this.accountId,
      eventLogId: meta.eventLogId,
      headPts: meta.lastPts,
    });
  }

  private initSchemaOnDb(target: DatabaseSync): void {
    const tmp = new AgentHostRuntime({
      agentId: this.agentId,
      accountId: this.accountId,
      provider: this.defaultProvider,
      db: target,
    });
    void tmp;
  }

  get syncMeta(): {
    eventLogId: string;
    lastPts: number;
    minRetainedPts: number;
    publishedPts: number;
  } {
    const row = this.db
      .prepare(
        "SELECT event_log_id, last_pts, min_retained_pts, published_pts FROM sync_state WHERE singleton_id = 1",
      )
      .get() as {
      event_log_id: string;
      last_pts: number;
      min_retained_pts: number;
      published_pts: number;
    };
    return {
      eventLogId: row.event_log_id,
      lastPts: Number(row.last_pts),
      minRetainedPts: Number(row.min_retained_pts),
      publishedPts: Number(row.published_pts),
    };
  }

  rotateEventLogId(newEventLogId: string): void {
    AgentHostRuntime.rotateSyncStateEventLogInternal(this.db, newEventLogId);
    const meta = this.syncMeta;
    this.listeners.onEventLogRotated?.({
      agentId: this.agentId,
      accountId: this.accountId,
      eventLogId: meta.eventLogId,
      headPts: meta.lastPts,
    });
  }

  pruneEventLog(minRetainedPts: number): void {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      this.db.prepare("DELETE FROM pts_batches WHERE pts < ?").run(minRetainedPts);
      this.db
        .prepare("UPDATE sync_state SET min_retained_pts = ? WHERE singleton_id = 1")
        .run(minRetainedPts);
      this.db.exec("COMMIT");
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }

  /**
   * v4.9 Probe A Canonical Prompt vs. Bounded `<= 4KiB` Inline Preview Projection:
   * - `runs.prompt_text` always preserves the verbatim prompt character-for-character (used for execution & `getRunPromptDetail`).
   * - `timeline_items` stores a `user_message` projection guaranteed `<= MAX_INLINE_PAYLOAD_BYTES` (4,096 UTF-8 bytes including JSON escapes).
   * - When truncation occurs, attaches an `agent-local` `fullTextBlob` carrying the exact SHA-256 and UTF-8 byte length so clients can
   *   detect truncation and inspect the full prompt (`getRunPromptDetail` / `inspectRunFullPrompt`) before confirming DR recovery.
   */
  private buildUserMessagePayload(
    promptText: string,
    runId: string,
  ): Extract<TimelineItemPayload, { kind: "user_message" }> {
    const limit = PROTOCOL_LIMITS.MAX_INLINE_PAYLOAD_BYTES;
    const inlineFull: Extract<TimelineItemPayload, { kind: "user_message" }> = {
      kind: "user_message",
      textPreview: promptText,
    };
    if (Buffer.byteLength(JSON.stringify(inlineFull), "utf8") <= limit) {
      return inlineFull;
    }

    const promptSha = createHash("sha256").update(promptText, "utf8").digest("hex");
    const fullTextBlob: BlobRef = {
      blobId:
        jsonEscapedStringBytes(runId) <= PROTOCOL_LIMITS.MAX_COMPACT_ATTEMPT_RUN_ID_BYTES
          ? `run_prompt:id:${runId}`
          : `run_prompt:sha256:${promptSha}`,
      sha256: promptSha,
      mime: "text/plain;charset=utf-8",
      sizeBytes: Buffer.byteLength(promptText, "utf8"),
      storageScope: "agent-local",
    };
    const buildTruncated = (prefix: string): Extract<TimelineItemPayload, { kind: "user_message" }> => ({
      kind: "user_message",
      textPreview: `${prefix}…`,
      fullTextBlob,
    });

    let remaining = limit - Buffer.byteLength(JSON.stringify(buildTruncated("")), "utf8");
    const codePoints: string[] = [];
    for (const char of promptText) {
      const cost = Buffer.byteLength(JSON.stringify(char), "utf8") - 2;
      if (cost > remaining) break;
      remaining -= cost;
      codePoints.push(char);
    }
    while (
      codePoints.length > 0 &&
      Buffer.byteLength(JSON.stringify(buildTruncated(codePoints.join(""))), "utf8") > limit
    ) {
      codePoints.pop();
    }
    return buildTruncated(codePoints.join(""));
  }

  getRunPromptDetail(input: {
    principalId: string;
    conversationId: string;
    runId: string;
  }): RunPromptDetailView {
    if (input.principalId !== this.accountId && input.principalId !== `agent:${this.agentId}`) {
      throw new ProtocolInvariantError("AUTH_FORBIDDEN", "Account mismatch", false);
    }
    const row = this.db
      .prepare(
        `SELECT r.run_id, r.conversation_id, r.ordinal, r.queue_state, r.prompt_text, a.status AS attempt_status
         FROM runs r
         LEFT JOIN run_attempts a ON a.attempt_id = r.latest_attempt_id
         WHERE r.run_id = ? AND r.conversation_id = ?`,
      )
      .get(input.runId, input.conversationId) as
      | {
          run_id: string;
          conversation_id: string;
          ordinal: number;
          queue_state: RunQueueState;
          prompt_text: string;
          attempt_status: AttemptStatus | null;
        }
      | undefined;
    if (!row) {
      throw new ProtocolInvariantError("RUN_NOT_FOUND", `Run ${input.runId} not found`, false);
    }
    const promptText = row.prompt_text;
    const promptSha256 = createHash("sha256").update(promptText, "utf8").digest("hex");
    const promptByteLength = Buffer.byteLength(promptText, "utf8");
    const userItemRow = this.db
      .prepare(
        `SELECT payload_json FROM timeline_items
         WHERE conversation_id = ? AND run_id = ? AND json_extract(payload_json, '$.kind') = 'user_message'
         LIMIT 1`,
      )
      .get(input.conversationId, input.runId) as { payload_json: string } | undefined;
    let isPreviewTruncated =
      Buffer.byteLength(
        JSON.stringify({ kind: "user_message", textPreview: promptText }),
        "utf8",
      ) > PROTOCOL_LIMITS.MAX_INLINE_PAYLOAD_BYTES;
    if (userItemRow) {
      const parsed = JSON.parse(userItemRow.payload_json) as TimelineItemPayload;
      if (parsed.kind === "user_message") {
        isPreviewTruncated =
          parsed.fullTextBlob !== undefined || parsed.textPreview !== promptText;
      }
    }
    return {
      agentId: this.agentId,
      eventLogId: this.syncMeta.eventLogId,
      conversationId: row.conversation_id,
      runId: row.run_id,
      ordinal: Number(row.ordinal),
      status: deriveRunStatus(row.queue_state, row.attempt_status),
      promptText,
      promptSha256,
      promptByteLength,
      isPreviewTruncated,
    };
  }

  private static sliceUnicodeCodePoints(text: string, maxCodePoints: number): string {
    const out: string[] = [];
    for (const ch of text) {
      if (out.length >= maxCodePoints) break;
      out.push(ch);
    }
    return out.join("");
  }

  private assertConversationTitleSize(title: string): void {
    const escapedBytes = Buffer.byteLength(JSON.stringify(title), "utf8") - 2;
    if (escapedBytes > PROTOCOL_LIMITS.MAX_CONVERSATION_TITLE_BYTES) {
      throw new ProtocolInvariantError(
        "CONVERSATION_TITLE_TOO_LARGE",
        `Conversation title JSON UTF-8 size (${escapedBytes}B) exceeds MAX_CONVERSATION_TITLE_BYTES (${PROTOCOL_LIMITS.MAX_CONVERSATION_TITLE_BYTES}B)`,
        false,
      );
    }
  }

  private boundConversationTitleForSummary(
    rawTitle: string,
    maxEscapedBytes: number = PROTOCOL_LIMITS.MAX_CONVERSATION_TITLE_BYTES,
  ): string {
    return AgentHostRuntime.truncateTextToEscapedByteBudget(rawTitle, maxEscapedBytes);
  }

  private static truncateTextToEscapedByteBudget(rawText: string, maxEscapedBytes: number): string {
    if (maxEscapedBytes <= 0) return "";
    if (jsonEscapedStringBytes(rawText) <= maxEscapedBytes) {
      return rawText;
    }
    const ellipsisBytes = jsonEscapedStringBytes("…");
    if (maxEscapedBytes < ellipsisBytes) {
      return "";
    }
    let remaining = maxEscapedBytes - ellipsisBytes;
    const cps: string[] = [];
    for (const ch of rawText) {
      const cost = jsonEscapedStringBytes(ch);
      if (cost > remaining) break;
      remaining -= cost;
      cps.push(ch);
    }
    return `${cps.join("")}…`;
  }

  private normalizeInlinePayloadToLimit(payload: TimelineItemPayload): TimelineItemPayload {
    const limit = PROTOCOL_LIMITS.MAX_INLINE_PAYLOAD_BYTES;
    if (Buffer.byteLength(JSON.stringify(payload), "utf8") <= limit) {
      return payload;
    }
    if (payload.kind === "assistant_message") {
      const buildCandidate = (preview: string): TimelineItemPayload => ({
        ...payload,
        textPreview: preview,
      });
      const baseBytes = Buffer.byteLength(JSON.stringify(buildCandidate("")), "utf8");
      const allowed = Math.max(0, limit - baseBytes);
      let fitted = buildCandidate(
        AgentHostRuntime.truncateTextToEscapedByteBudget(payload.textPreview, allowed),
      );
      while (
        (fitted as Extract<TimelineItemPayload, { kind: "assistant_message" }>).textPreview.length >
          0 &&
        Buffer.byteLength(JSON.stringify(fitted), "utf8") > limit
      ) {
        const cur = (fitted as Extract<TimelineItemPayload, { kind: "assistant_message" }>)
          .textPreview;
        const cps = Array.from(cur.endsWith("…") ? cur.slice(0, -1) : cur);
        cps.pop();
        fitted = buildCandidate(cps.length > 0 ? `${cps.join("")}…` : "");
      }
      return fitted;
    }
    if (payload.kind === "command_rejected_notice") {
      const buildCandidate = (reason: string): TimelineItemPayload => ({
        ...payload,
        reasonText: reason,
      });
      const baseBytes = Buffer.byteLength(JSON.stringify(buildCandidate("")), "utf8");
      const allowed = Math.max(0, limit - baseBytes);
      return buildCandidate(
        AgentHostRuntime.truncateTextToEscapedByteBudget(payload.reasonText, allowed),
      );
    }
    return payload;
  }

  private assembleConversationSummaryViewInternal(input: {
    row: Record<string, unknown>;
    nonTerminal: readonly { runId: string; attemptId: string | null; derived: RunStatus }[];
    queueHeld: boolean;
  }): ConversationSummaryView {
    const { row, nonTerminal, queueHeld } = input;
    const active = nonTerminal.find((r) => r.derived !== "queued") ?? nonTerminal[0] ?? null;
    const queuedCount = nonTerminal.filter((r) => r.derived === "queued").length;
    return {
      agentId: this.agentId,
      conversationId: String(row.conversation_id),
      accountId: String(row.account_id),
      providerInstanceId: String(row.default_provider_instance_id),
      providerKind: String(row.provider_kind),
      nativeThreadRef: projectBoundedNativeThreadRef(String(row.default_native_thread_ref)),
      capabilities: JSON.parse(String(row.capabilities_json)) as ProviderCapabilities,
      folder: row.folder as ConversationFolder,
      title: this.boundConversationTitleForSummary(String(row.title)),
      pinOrder: Number(row.pin_order),
      muted: Number(row.muted) === 1,
      syncMode: row.sync_mode as ConversationSyncMode,
      deleted: Number(row.deleted) === 1,
      maxConvSeq: Number(row.max_conv_seq),
      maxVisibleSeq: Number(row.max_visible_seq),
      readVisibleSeq: Number(row.read_visible_seq),
      timelineRevision: Number(row.timeline_revision),
      activeRunId: active ? active.runId : null,
      activeRunAttemptId: active ? active.attemptId : null,
      activeRunState: active ? active.derived : "idle",
      queuedRunCount: queuedCount,
      queueHeld,
      lastActivityAtMs: Number(row.last_activity_at_ms),
      lastPreviewText: String(row.last_preview_text),
      updatedPts: Number(row.updated_pts),
    };
  }

  /**
   * v5.1 Atomic Event + Summary Joint Byte-Budget Fitter (`Probes A & A2`):
   * Canonical `conversations.title` and `conversations.default_native_thread_ref` stay 100% verbatim in Host SQLite.
   * When a minimum atomic batch `[...itemEvents, conv_upsert]` still exceeds `maxBatchBytes` (e.g. `16,000B` title
   * combined with a promoted `3,900B` `runId` appearing in `item.runId`, `payload.runId`, and `summary.activeRunId`),
   * projects `conv_upsert.summary.title` (and `lastPreviewText` if needed) to the exact remaining UTF-8 byte budget!
   */
  private fitEventsConvSummariesToByteBudget(
    events: readonly PtsDomainEvent[],
    maxBatchBytes: number,
  ): PtsDomainEvent[] {
    if (Buffer.byteLength(JSON.stringify(events), "utf8") <= maxBatchBytes) {
      return [...events];
    }
    const fitted = events.map((ev) => ({ ...ev }));
    for (let i = fitted.length - 1; i >= 0; i -= 1) {
      const ev = fitted[i]!;
      if (ev.eventKind !== "conv_upsert") continue;
      const origSummary = ev.summary;

      // 1. Fit `summary.lastPreviewText` first if trimming `title` alone wouldn't suffice, otherwise keep `lastPreviewText` intact and binary-search `title`:
      const titleCodePoints = Array.from(origSummary.title);
      const makeWithTitle = (cpCount: number, previewText: string): PtsDomainEvent => {
        const nextTitle =
          cpCount >= titleCodePoints.length
            ? origSummary.title
            : cpCount <= 0
              ? ""
              : `${titleCodePoints.slice(0, cpCount).join("")}…`;
        return {
          ...ev,
          summary: {
            ...origSummary,
            title: nextTitle,
            lastPreviewText: previewText,
          },
        };
      };

      // Probe whether keeping `lastPreviewText` and emptying `title` fits:
      fitted[i] = makeWithTitle(0, origSummary.lastPreviewText);
      let targetPreview = origSummary.lastPreviewText;
      if (Buffer.byteLength(JSON.stringify(fitted), "utf8") > maxBatchBytes) {
        targetPreview = "";
        fitted[i] = makeWithTitle(0, targetPreview);
      }

      if (Buffer.byteLength(JSON.stringify(fitted), "utf8") <= maxBatchBytes) {
        let lo = 0;
        let hi = titleCodePoints.length;
        while (lo < hi) {
          const mid = Math.ceil((lo + hi) / 2);
          fitted[i] = makeWithTitle(mid, targetPreview);
          if (Buffer.byteLength(JSON.stringify(fitted), "utf8") <= maxBatchBytes) {
            lo = mid;
          } else {
            hi = mid - 1;
          }
        }
        fitted[i] = makeWithTitle(lo, targetPreview);
      }

      if (Buffer.byteLength(JSON.stringify(fitted), "utf8") <= maxBatchBytes) {
        break;
      }
    }
    return fitted;
  }

  /**
   * Single shared SSOT reader for conversation recovery authorization targets (`v5.0` Probe A):
   * Used identically by `getConversationRecoveryScope` (render-time binding) and `resumeConversationQueue` (write-TX verification).
   */
  private readConversationRecoveryTargetsInternal(conversationId: string): {
    scope: ExpectedRecoveryScope;
    heldQueueRows: { run_id: string; assistant_item_id: string }[];
    blockingAttempts: { attempt_id: string }[];
    awaitingHandoffRows: {
      run_id: string;
      handoff_generation: number;
      handoff_reserved_attempt_id: string | null;
    }[];
  } {
    const conv = this.db
      .prepare("SELECT 1 AS ok FROM conversations WHERE conversation_id = ? AND deleted = 0")
      .get(conversationId);
    if (!conv) {
      throw new ProtocolInvariantError(
        "CONVERSATION_NOT_FOUND",
        `Missing ${conversationId}`,
        false,
      );
    }
    const log = this.syncMeta.eventLogId;
    const heldQueueRows = this.db
      .prepare(
        `SELECT run_id, assistant_item_id FROM runs
         WHERE conversation_id = ? AND queue_state = 'needs_user_confirmation_in_queue'
         ORDER BY ordinal ASC`,
      )
      .all(conversationId) as { run_id: string; assistant_item_id: string }[];
    const blockingAttempts = this.db
      .prepare(
        `SELECT a.attempt_id
         FROM run_attempts a
         JOIN runs r ON r.run_id = a.run_id
         WHERE r.conversation_id = ?
           AND a.incident_resolved_at_ms IS NULL
           AND ${AgentHostRuntime.BLOCKING_ATTEMPT_INCIDENT_SQL.replaceAll("status", "a.status").replaceAll("failure_reason", "a.failure_reason").replaceAll("side_effect_may_have_started", "a.side_effect_may_have_started")}
         ORDER BY r.ordinal ASC, a.attempt_no ASC`,
      )
      .all(conversationId) as { attempt_id: string }[];
    const awaitingHandoffRows = this.db
      .prepare(
        `SELECT run_id, handoff_generation, handoff_reserved_attempt_id
         FROM runs
         WHERE conversation_id = ? AND queue_state = 'awaiting_handoff'
         ORDER BY ordinal ASC`,
      )
      .all(conversationId) as {
      run_id: string;
      handoff_generation: number;
      handoff_reserved_attempt_id: string | null;
    }[];
    const ids = heldQueueRows.map((r) => r.run_id);
    const blockingAttemptIds = blockingAttempts.map((a) => a.attempt_id);
    const handoffReservations: HandoffRecoveryTarget[] = awaitingHandoffRows.map((h) => ({
      runId: h.run_id,
      attemptId: String(h.handoff_reserved_attempt_id ?? ""),
      handoffGeneration: Number(h.handoff_generation),
    }));
    const scopeDigest = computeRecoveryScopeDigest({
      log,
      ids,
      blockingAttemptIds,
      handoffReservations,
    });
    return {
      scope: {
        log,
        ids,
        blockingAttemptIds,
        handoffReservations,
        scopeDigest,
      },
      heldQueueRows,
      blockingAttempts,
      awaitingHandoffRows,
    };
  }

  getConversationRecoveryScope(conversationId: string): ExpectedRecoveryScope {
    return this.readConversationRecoveryTargetsInternal(conversationId).scope;
  }

  private assertPayloadSize(payload: TimelineItemPayload): string {
    const json = JSON.stringify(payload);
    if (Buffer.byteLength(json, "utf8") > PROTOCOL_LIMITS.MAX_INLINE_PAYLOAD_BYTES) {
      throw new ProtocolInvariantError(
        "INLINE_PAYLOAD_TOO_LARGE",
        `TimelineItemPayload exceeds ${PROTOCOL_LIMITS.MAX_INLINE_PAYLOAD_BYTES}B`,
      );
    }
    return json;
  }

  private withEventSinkTx<T>(
    principalId: string,
    commandId: string,
    nowMs: number,
    decideAndApply: (allocPts: () => number) => {
      result: T;
      events: PtsDomainEvent[];
      pushes?: { signal: PushSignal; targetInteractionId?: string; ttlMs?: number }[];
    },
    payloadSha256 = "",
  ): T {
    this.assertAuthorityLeaseValid(nowMs);
    if (principalId !== this.accountId && principalId !== `agent:${this.agentId}`) {
      throw new ProtocolInvariantError("AUTH_FORBIDDEN", "Account mismatch", false);
    }
    if (principalId === this.accountId && payloadSha256 === "") {
      throw new ProtocolInvariantError(
        "MISSING_CANONICAL_PAYLOAD_DIGEST",
        `User command ${commandId} must supply canonical payloadSha256`,
        false,
      );
    }
    this.db.exec("BEGIN IMMEDIATE");
    let committedPts: number | null = null;
    let prevPts = 0;
    let committedBatch: PtsCommitBatch | null = null;
    let eventLogId = "";
    try {
      const receipt = this.db
        .prepare(
          "SELECT event_log_id, payload_sha256, receipt_status, response_json FROM command_receipts WHERE principal_id = ? AND command_id = ?",
        )
        .get(principalId, commandId) as
        | {
            event_log_id: string;
            payload_sha256: string;
            receipt_status: CommandReceiptStatus;
            response_json: string;
          }
        | undefined;
      if (receipt) {
        if (
          payloadSha256 !== "" &&
          receipt.payload_sha256 !== "" &&
          receipt.payload_sha256 !== payloadSha256
        ) {
          throw new ProtocolInvariantError(
            "COMMAND_ID_PAYLOAD_MISMATCH",
            `CommandId ${commandId} reused with mutated semantic payload`,
            false,
          );
        }
        if (receipt.receipt_status !== "committed") {
          throw new ProtocolInvariantError(
            "COMMAND_COMMIT_ELIGIBILITY_CLOSED",
            `CommandId ${commandId} commit eligibility was closed (${receipt.receipt_status})`,
            false,
          );
        }
        this.db.exec("COMMIT");
        return JSON.parse(receipt.response_json) as T;
      }

      const meta = this.syncMeta;
      prevPts = meta.lastPts;
      eventLogId = meta.eventLogId;
      let allocatedPts: number | null = null;
      const allocPts = (): number => {
        if (allocatedPts === null) {
          allocatedPts = prevPts + 1;
          this.db
            .prepare("UPDATE sync_state SET last_pts = ? WHERE singleton_id = 1")
            .run(allocatedPts);
        }
        return allocatedPts;
      };

      const { result, events: rawEvents, pushes = [] } = decideAndApply(allocPts);
      if (rawEvents.length > 0) {
        const events = this.fitEventsConvSummariesToByteBudget(
          rawEvents,
          PROTOCOL_LIMITS.MAX_PTS_BATCH_BYTES,
        );
        const pts = allocPts();
        const eventsJson = JSON.stringify(events);
        const byteSize = Buffer.byteLength(eventsJson, "utf8");
        if (byteSize > PROTOCOL_LIMITS.MAX_PTS_BATCH_BYTES) {
          throw new ProtocolInvariantError(
            "PTS_BATCH_TOO_LARGE",
            `Single transaction batch (${byteSize}B) exceeds MAX_PTS_BATCH_BYTES (${PROTOCOL_LIMITS.MAX_PTS_BATCH_BYTES}B)`,
          );
        }
        this.db
          .prepare("INSERT INTO pts_batches (pts, events_json, byte_size) VALUES (?, ?, ?)")
          .run(pts, eventsJson, byteSize);
        committedPts = pts;
        committedBatch = { pts, events, byteSize };
        for (const p of pushes) {
          this.db
            .prepare(
              `INSERT INTO push_outbox
               (push_id, pts, conversation_id, target_interaction_id, priority, expires_at_ms, signal_json, dispatched)
               VALUES (?, ?, ?, ?, ?, ?, ?, 0)`,
            )
            .run(
              p.signal.pushId,
              pts,
              p.signal.conversationId,
              p.targetInteractionId ?? null,
              p.signal.priority,
              nowMs + (p.ttlMs ?? 3_600_000),
              JSON.stringify(p.signal),
            );
        }
      }

      this.db
        .prepare(
          "INSERT INTO command_receipts (principal_id, command_id, event_log_id, payload_sha256, receipt_status, response_json, created_at_ms) VALUES (?, ?, ?, ?, 'committed', ?, ?)",
        )
        .run(principalId, commandId, eventLogId, payloadSha256, JSON.stringify(result), nowMs);
      this.db.exec("COMMIT");
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }

    if (this.crashAfterCommitBeforePublish) {
      throw new Error("SIMULATED_PROCESS_CRASH_AFTER_COMMIT_BEFORE_PUBLISH");
    }

    this.flushCommittedNotifications(eventLogId, prevPts, committedPts, committedBatch, nowMs);
    return JSON.parse(
      (
        this.db
          .prepare(
            "SELECT response_json FROM command_receipts WHERE principal_id = ? AND command_id = ?",
          )
          .get(principalId, commandId) as { response_json: string }
      ).response_json,
    ) as T;
  }

  private getDerivedInteractionStateByUid(
    interactionUid: number,
  ): ReturnType<typeof deriveInteractionCardState> | null {
    const row = this.db
      .prepare(
        `SELECT i.selected_option_id, i.provider_applied_at_ms, i.cancelled_at_ms, a.incident_resolved_at_ms, e.status AS respond_status, a.status AS attempt_status
         FROM interactions i
         JOIN run_attempts a ON a.attempt_id = i.attempt_id
         LEFT JOIN effect_outbox e ON e.effect_id = i.respond_effect_id
         WHERE i.interaction_uid = ?`,
      )
      .get(interactionUid) as
      | {
          selected_option_id: string | null;
          provider_applied_at_ms: number | null;
          cancelled_at_ms: number | null;
          incident_resolved_at_ms: number | null;
          respond_status: OutboxEffectStatus | null;
          attempt_status: AttemptStatus;
        }
      | undefined;
    if (!row) return null;
    return deriveInteractionCardState({
      selectedOptionId: row.selected_option_id,
      providerAppliedAtMs:
        row.provider_applied_at_ms === null ? null : Number(row.provider_applied_at_ms),
      cancelledAtMs:
        row.cancelled_at_ms === null || row.cancelled_at_ms === undefined
          ? null
          : Number(row.cancelled_at_ms),
      attemptIncidentResolvedAtMs:
        row.incident_resolved_at_ms === null || row.incident_resolved_at_ms === undefined
          ? null
          : Number(row.incident_resolved_at_ms),
      respondEffectStatus: row.respond_status,
      attemptStatus: row.attempt_status,
    });
  }

  resetInFlightPublicationsOnDisconnect(): void {
    this.inFlightSentPts = 0;
    this.inFlightSentPushIds.clear();
  }

  acknowledgePublications(input: {
    readonly ackedPts?: number;
    readonly ackedPushIds?: readonly string[];
  }): void {
    if (
      typeof input.ackedPts === "number" &&
      Number.isFinite(input.ackedPts) &&
      input.ackedPts > 0
    ) {
      const targetPts = Math.trunc(input.ackedPts);
      this.db
        .prepare(
          "UPDATE sync_state SET published_pts = MAX(published_pts, MIN(last_pts, ?)) WHERE singleton_id = 1",
        )
        .run(targetPts);
    }
    if (Array.isArray(input.ackedPushIds) && input.ackedPushIds.length > 0) {
      const stmt = this.db.prepare("UPDATE push_outbox SET dispatched = 1 WHERE push_id = ?");
      for (const pushId of input.ackedPushIds) {
        if (typeof pushId === "string" && pushId.length > 0) {
          stmt.run(pushId);
          this.inFlightSentPushIds.delete(pushId);
        }
      }
    }
  }

  flushPendingPublications(nowMs = Date.now()): void {
    const meta = this.syncMeta;
    const startPts = this.deferPublicationAck
      ? Math.max(meta.publishedPts, this.inFlightSentPts)
      : meta.publishedPts;
    if (startPts < meta.lastPts && this.listeners.onCommittedBatch) {
      const rows = this.db
        .prepare(
          "SELECT pts, events_json, byte_size FROM pts_batches WHERE pts > ? ORDER BY pts ASC",
        )
        .all(startPts) as { pts: number; events_json: string; byte_size: number }[];
      let cursor = startPts;
      for (const row of rows) {
        const batch: PtsCommitBatch = {
          pts: Number(row.pts),
          events: JSON.parse(row.events_json) as PtsDomainEvent[],
          byteSize: Number(row.byte_size),
        };
        this.listeners.onCommittedBatch({
          agentId: this.agentId,
          accountId: this.accountId,
          eventLogId: meta.eventLogId,
          prevPts: cursor,
          batch,
        });
        cursor = batch.pts;
        if (this.deferPublicationAck) {
          this.inFlightSentPts = cursor;
        } else {
          this.db
            .prepare("UPDATE sync_state SET published_pts = ? WHERE singleton_id = 1")
            .run(cursor);
        }
      }
    }
    if (!this.listeners.onPushSignal) {
      return;
    }
    const pendingPushes = this.db
      .prepare(
        "SELECT push_id, target_interaction_id, priority, expires_at_ms, signal_json FROM push_outbox WHERE dispatched = 0 ORDER BY pts ASC",
      )
      .all() as {
      push_id: string;
      target_interaction_id: string | null;
      priority: string;
      expires_at_ms: number;
      signal_json: string;
    }[];
    for (const row of pendingPushes) {
      if (this.deferPublicationAck && this.inFlightSentPushIds.has(row.push_id)) {
        continue;
      }
      let shouldSend = nowMs <= Number(row.expires_at_ms);
      // Relational SSOT check on `interactions` by Host-owned `interaction_uid`:
      if (shouldSend && row.priority === "high_approval" && row.target_interaction_id) {
        const cardState = this.getDerivedInteractionStateByUid(Number(row.target_interaction_id));
        if (cardState !== null && cardState !== "pending") {
          shouldSend = false;
        }
      }
      if (!shouldSend) {
        this.db.prepare("UPDATE push_outbox SET dispatched = 1 WHERE push_id = ?").run(row.push_id);
        continue;
      }
      if (this.deferPublicationAck) {
        this.inFlightSentPushIds.add(row.push_id);
        this.listeners.onPushSignal(JSON.parse(row.signal_json) as PushSignal);
      } else {
        this.listeners.onPushSignal(JSON.parse(row.signal_json) as PushSignal);
        this.db.prepare("UPDATE push_outbox SET dispatched = 1 WHERE push_id = ?").run(row.push_id);
      }
    }
  }

  private flushCommittedNotifications(
    eventLogId: string,
    prevPts: number,
    committedPts: number | null,
    committedBatch: PtsCommitBatch | null,
    nowMs: number,
  ): void {
    if (this.deferPublicationAck) {
      this.flushPendingPublications(nowMs);
      return;
    }
    if (
      committedPts !== null &&
      committedBatch !== null &&
      this.listeners.onCommittedBatch
    ) {
      const meta = this.syncMeta;
      if (meta.publishedPts === prevPts) {
        this.listeners.onCommittedBatch({
          agentId: this.agentId,
          accountId: this.accountId,
          eventLogId,
          prevPts,
          batch: committedBatch,
        });
        this.db
          .prepare("UPDATE sync_state SET published_pts = ? WHERE singleton_id = 1")
          .run(committedPts);
      }
    }
    this.flushPendingPublications(nowMs);
  }

  private buildSummaryView(conversationId: string): ConversationSummaryView {
    const row = this.db
      .prepare(
        `SELECT c.*, p.provider_kind, p.capabilities_json
         FROM conversations c
         JOIN provider_instances p ON p.provider_instance_id = c.default_provider_instance_id
         WHERE c.conversation_id = ?`,
      )
      .get(conversationId) as Record<string, unknown> | undefined;
    if (!row) {
      throw new ProtocolInvariantError("CONVERSATION_NOT_FOUND", `Missing ${conversationId}`);
    }

    const openRuns = this.db
      .prepare(
        `SELECT r.run_id, r.queue_state, r.latest_attempt_id, a.status AS attempt_status
         FROM runs r
         LEFT JOIN run_attempts a ON a.attempt_id = r.latest_attempt_id
         WHERE r.conversation_id = ?
           AND (
             r.queue_state IN ('queued', 'awaiting_handoff')
             OR (
               r.queue_state = 'delegated'
               AND a.status IN ('pending_dispatch', 'starting', 'running', 'waiting_interaction', 'cancelling')
             )
           )
         ORDER BY r.ordinal ASC`,
      )
      .all(conversationId) as {
      run_id: string;
      queue_state: RunQueueState;
      latest_attempt_id: string | null;
      attempt_status: AttemptStatus | null;
    }[];

    const nonTerminal = openRuns
      .map((r) => ({
        runId: r.run_id,
        attemptId: r.latest_attempt_id,
        derived: deriveRunStatus(r.queue_state, r.attempt_status),
      }))
      .filter(
        (r) =>
          !["completed", "interrupted", "failed", "unknown", "needs_user_confirmation"].includes(
            r.derived,
          ),
      );

    return this.assembleConversationSummaryViewInternal({
      row,
      nonTerminal,
      queueHeld: this.isConversationQueueHeld(conversationId),
    });
  }

  private upsertTimelineItemInternal(input: {
    conversationId: string;
    itemId: string;
    runId: string | null;
    runAttemptId?: string | null;
    countsAsUnread: boolean;
    payload: TimelineItemPayload;
    nowMs: number;
    pts: number;
  }): { item: TimelineItemView; convSummary: ConversationSummaryView } {
    const normalizedPayload = this.normalizeInlinePayloadToLimit(input.payload);
    const payloadJson = this.assertPayloadSize(normalizedPayload);
    const conv = this.db
      .prepare("SELECT * FROM conversations WHERE conversation_id = ? AND deleted = 0")
      .get(input.conversationId) as Record<string, unknown> | undefined;
    if (!conv) {
      throw new ProtocolInvariantError("CONVERSATION_NOT_FOUND", "Conversation missing or deleted");
    }

    const existing = this.db
      .prepare("SELECT * FROM timeline_items WHERE conversation_id = ? AND item_id = ?")
      .get(input.conversationId, input.itemId) as Record<string, unknown> | undefined;

    let convSeq: number;
    let visibleSeq: number | null;
    let countsAsUnread: boolean;
    let itemRevision: number;
    let createdAtMs: number;
    let nextMaxConvSeq = Number(conv.max_conv_seq);
    let nextMaxVisibleSeq = Number(conv.max_visible_seq);
    const nextTimelineRevision = Number(conv.timeline_revision) + 1;
    const runAttemptId = input.runAttemptId ?? null;

    if (!existing) {
      nextMaxConvSeq += 1;
      convSeq = nextMaxConvSeq;
      countsAsUnread = input.countsAsUnread;
      if (countsAsUnread) {
        nextMaxVisibleSeq += 1;
        visibleSeq = nextMaxVisibleSeq;
      } else {
        visibleSeq = null;
      }
      itemRevision = 1;
      createdAtMs = input.nowMs;
      this.db
        .prepare(
          `INSERT INTO timeline_items
           (conversation_id, conv_seq, item_id, run_id, run_attempt_id, counts_as_unread, visible_seq, item_revision, created_at_ms, updated_at_ms, payload_json)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          input.conversationId,
          convSeq,
          input.itemId,
          input.runId,
          runAttemptId,
          countsAsUnread ? 1 : 0,
          visibleSeq,
          itemRevision,
          createdAtMs,
          input.nowMs,
          payloadJson,
        );
    } else {
      convSeq = Number(existing.conv_seq);
      const alreadyUnread = Number(existing.counts_as_unread) === 1;
      if (!alreadyUnread && input.countsAsUnread) {
        nextMaxVisibleSeq += 1;
        visibleSeq = nextMaxVisibleSeq;
        countsAsUnread = true;
      } else {
        visibleSeq = existing.visible_seq === null ? null : Number(existing.visible_seq);
        countsAsUnread = alreadyUnread;
      }
      itemRevision = Number(existing.item_revision) + 1;
      createdAtMs = Number(existing.created_at_ms);
      this.db
        .prepare(
          `UPDATE timeline_items
           SET run_attempt_id = COALESCE(?, run_attempt_id),
               counts_as_unread = ?,
               visible_seq = ?,
               item_revision = ?,
               updated_at_ms = ?,
               payload_json = ?
           WHERE conversation_id = ? AND conv_seq = ?`,
        )
        .run(
          runAttemptId,
          countsAsUnread ? 1 : 0,
          visibleSeq,
          itemRevision,
          input.nowMs,
          payloadJson,
          input.conversationId,
          convSeq,
        );
    }

    const preview =
      input.payload.kind === "user_message" || input.payload.kind === "assistant_message"
        ? AgentHostRuntime.sliceUnicodeCodePoints(input.payload.textPreview, 120)
        : input.payload.kind === "interaction_card"
          ? `[待确认] ${AgentHostRuntime.sliceUnicodeCodePoints(input.payload.promptPreview, 100)}`
          : "[工具执行]";

    this.db
      .prepare(
        `UPDATE conversations
         SET max_conv_seq = ?, max_visible_seq = ?, timeline_revision = ?, last_activity_at_ms = ?, last_preview_text = ?, updated_pts = ?
         WHERE conversation_id = ?`,
      )
      .run(
        nextMaxConvSeq,
        nextMaxVisibleSeq,
        nextTimelineRevision,
        Math.max(Number(conv.last_activity_at_ms), input.nowMs),
        preview,
        input.pts,
        input.conversationId,
      );

    const item: TimelineItemView = {
      agentId: this.agentId,
      conversationId: input.conversationId,
      convSeq,
      itemId: input.itemId,
      runId: input.runId,
      ...(runAttemptId ? { runAttemptId } : {}),
      countsAsUnread,
      visibleSeq,
      itemRevision,
      createdAtMs,
      updatedAtMs: input.nowMs,
      payload: normalizedPayload,
    };
    return { item, convSummary: this.buildSummaryView(input.conversationId) };
  }

  /**
   * Projects a relational `interactions` row into `timeline_items` via pure `deriveInteractionCardState`!
   */
  private projectInteractionCardInternal(
    interactionUid: number,
    countsAsUnread: boolean,
    nowMs: number,
    pts: number,
  ): { item: TimelineItemView; convSummary: ConversationSummaryView } {
    const row = this.db
      .prepare(
        `SELECT i.*, a.run_id, a.status AS attempt_status, a.incident_resolved_at_ms, r.conversation_id, e.status AS respond_status
         FROM interactions i
         JOIN run_attempts a ON a.attempt_id = i.attempt_id
         JOIN runs r ON r.run_id = a.run_id
         LEFT JOIN effect_outbox e ON e.effect_id = i.respond_effect_id
         WHERE i.interaction_uid = ?`,
      )
      .get(interactionUid) as Record<string, unknown>;

    const derivedState = deriveInteractionCardState({
      selectedOptionId:
        row.selected_option_id === null ? null : String(row.selected_option_id),
      providerAppliedAtMs:
        row.provider_applied_at_ms === null ? null : Number(row.provider_applied_at_ms),
      cancelledAtMs:
        row.cancelled_at_ms === null || row.cancelled_at_ms === undefined
          ? null
          : Number(row.cancelled_at_ms),
      attemptIncidentResolvedAtMs:
        row.incident_resolved_at_ms === null || row.incident_resolved_at_ms === undefined
          ? null
          : Number(row.incident_resolved_at_ms),
      respondEffectStatus:
        row.respond_status === null ? null : (String(row.respond_status) as OutboxEffectStatus),
      attemptStatus: String(row.attempt_status) as AttemptStatus,
    });

    const payload: TimelineItemPayload = {
      kind: "interaction_card",
      runId: String(row.run_id),
      attemptId: String(row.attempt_id),
      interactionId: String(row.interaction_id),
      interactionKind: row.interaction_kind as "approval" | "question",
      promptPreview: String(row.prompt_preview),
      options: JSON.parse(String(row.options_json)) as InteractionOption[],
      state: derivedState,
      ...(row.selected_option_id !== null && derivedState !== "cancelled"
        ? {
            resolution: {
              optionId: String(row.selected_option_id),
              decidedByDeviceId: String(row.decided_by_device_id),
              decidedAtMs: Number(row.decided_at_ms),
            },
          }
        : {}),
    };

    return this.upsertTimelineItemInternal({
      conversationId: String(row.conversation_id),
      itemId: String(row.item_id),
      runId: String(row.run_id),
      runAttemptId: String(row.attempt_id),
      countsAsUnread,
      payload,
      nowMs,
      pts,
    });
  }

  createConversation(input: {
    principalId: string;
    commandId: string;
    conversationId: string;
    title: string;
    providerInstanceId?: string;
    providerKind?: string;
    nativeThreadRef?: string;
    folder?: ConversationFolder;
    syncMode?: ConversationSyncMode;
    pinOrder?: number;
    nowMs: number;
  }): ConversationSummaryView {
    assertRoutingIdentifierBounds("commandId", input.commandId);
    assertRoutingIdentifierBounds("conversationId", input.conversationId);
    if (input.providerInstanceId !== undefined) {
      assertRoutingIdentifierBounds("providerInstanceId", input.providerInstanceId);
    }
    if (input.providerKind !== undefined) {
      assertRoutingIdentifierBounds("providerKind", input.providerKind);
    }
    return this.withEventSinkTx(input.principalId, input.commandId, input.nowMs, (allocPts) => {
      this.assertConversationTitleSize(input.title);
      const providerKind = input.providerKind ?? "acp_native";
      const providerInstanceId = input.providerInstanceId ?? this.defaultProviderInstanceId;
      this.ensureProviderInstanceRow(providerInstanceId, providerKind);

      const nativeRef = input.nativeThreadRef ?? `native_${input.conversationId}`;
      const existingOwner = this.db
        .prepare(
          "SELECT conversation_id FROM conversations WHERE default_provider_instance_id = ? AND default_native_thread_ref = ?",
        )
        .get(providerInstanceId, nativeRef) as { conversation_id: string } | undefined;
      if (existingOwner && existingOwner.conversation_id !== input.conversationId) {
        throw new ProtocolInvariantError(
          "NATIVE_THREAD_ALREADY_OWNED",
          `(${providerInstanceId}, ${nativeRef}) already bound to ${existingOwner.conversation_id}`,
        );
      }
      const pts = allocPts();
      this.db
        .prepare(
          `INSERT INTO conversations
           (conversation_id, account_id, default_provider_instance_id, default_native_thread_ref, folder, title, pin_order, muted, sync_mode, deleted, max_conv_seq, max_visible_seq, read_visible_seq, timeline_revision, last_activity_at_ms, last_preview_text, updated_pts)
           VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, 0, 0, 0, 0, 1, ?, '', ?)`,
        )
        .run(
          input.conversationId,
          this.accountId,
          providerInstanceId,
          nativeRef,
          input.folder ?? "primary",
          input.title,
          input.pinOrder ?? 0,
          input.syncMode ?? "normal",
          input.nowMs,
          pts,
        );
      const summary = this.buildSummaryView(input.conversationId);
      return {
        result: summary,
        events: [
          {
            eventKind: "conv_upsert",
            conversationId: input.conversationId,
            targetId: input.conversationId,
            summary,
          },
        ],
      };
    }, computeCommandPayloadSha256({
      kind: "conversation.create",
      conversationId: input.conversationId,
      title: input.title,
      folder: input.folder,
      providerInstanceId: input.providerInstanceId,
      nativeThreadRef: input.nativeThreadRef,
    }));
  }

  hasPendingApprovals(): boolean {
    const row = this.db
      .prepare(
        `SELECT 1 AS ok
         FROM run_attempts a
         JOIN runs r ON r.latest_attempt_id = a.attempt_id
         JOIN conversations c ON c.conversation_id = r.conversation_id
         WHERE c.deleted = 0 AND a.status = 'waiting_interaction'
         LIMIT 1`,
      )
      .get();
    return row !== undefined;
  }

  markConversationRead(input: {
    principalId: string;
    commandId: string;
    conversationId: string;
    readVisibleSeq: number;
    nowMs: number;
  }): ConversationSummaryView {
    assertRoutingIdentifierBounds("commandId", input.commandId);
    assertRoutingIdentifierBounds("conversationId", input.conversationId);
    return this.withEventSinkTx(
      input.principalId,
      input.commandId,
      input.nowMs,
      (allocPts) => {
        const cur = this.db
          .prepare(
            "SELECT max_visible_seq, read_visible_seq FROM conversations WHERE conversation_id = ? AND deleted = 0",
          )
          .get(input.conversationId) as
          | { max_visible_seq: number; read_visible_seq: number }
          | undefined;
        if (!cur) {
          throw new ProtocolInvariantError("CONVERSATION_NOT_FOUND", "Missing conversation");
        }
        const clampedRead = Math.max(
          Number(cur.read_visible_seq),
          Math.min(Number(cur.max_visible_seq), input.readVisibleSeq),
        );
        if (clampedRead === Number(cur.read_visible_seq)) {
          return { result: this.buildSummaryView(input.conversationId), events: [] };
        }
        const pts = allocPts();
        this.db
          .prepare(
            "UPDATE conversations SET read_visible_seq = ?, updated_pts = ? WHERE conversation_id = ?",
          )
          .run(clampedRead, pts, input.conversationId);
        const summary = this.buildSummaryView(input.conversationId);
        return {
          result: summary,
          events: [
            {
              eventKind: "conv_upsert",
              conversationId: input.conversationId,
              targetId: input.conversationId,
              summary,
            },
          ],
        };
      },
      computeCommandPayloadSha256({
        kind: "conversation.markRead",
        conversationId: input.conversationId,
        readVisibleSeq: input.readVisibleSeq,
      }),
    );
  }

  updateConversationMeta(input: {
    principalId: string;
    commandId: string;
    conversationId: string;
    title?: string;
    folder?: ConversationFolder;
    pinOrder?: number;
    muted?: boolean;
    expectedTimelineRevision?: number;
    nowMs: number;
  }): ConversationSummaryView {
    assertRoutingIdentifierBounds("commandId", input.commandId);
    assertRoutingIdentifierBounds("conversationId", input.conversationId);
    return this.withEventSinkTx(
      input.principalId,
      input.commandId,
      input.nowMs,
      (allocPts) => {
        const cur = this.db
          .prepare(
            "SELECT title, folder, pin_order, muted, timeline_revision FROM conversations WHERE conversation_id = ? AND deleted = 0",
          )
          .get(input.conversationId) as
          | {
              title: string;
              folder: ConversationFolder;
              pin_order: number;
              muted: number;
              timeline_revision: number;
            }
          | undefined;
        if (!cur) {
          throw new ProtocolInvariantError("CONVERSATION_NOT_FOUND", "Missing conversation");
        }
        if (input.title !== undefined) {
          this.assertConversationTitleSize(input.title);
        }
        if (
          input.expectedTimelineRevision !== undefined &&
          Number(cur.timeline_revision) !== input.expectedTimelineRevision
        ) {
          throw new ProtocolInvariantError(
            "CONVERSATION_REVISION_CONFLICT",
            `Expected timelineRevision ${input.expectedTimelineRevision}, got ${String(cur.timeline_revision)}`,
          );
        }
        const pts = allocPts();
        this.db
          .prepare(
            `UPDATE conversations
             SET title = ?, folder = ?, pin_order = ?, muted = ?, updated_pts = ?
             WHERE conversation_id = ?`,
          )
          .run(
            input.title ?? cur.title,
            input.folder ?? cur.folder,
            input.pinOrder ?? Number(cur.pin_order),
            input.muted === undefined ? Number(cur.muted) : input.muted ? 1 : 0,
            pts,
            input.conversationId,
          );
        const summary = this.buildSummaryView(input.conversationId);
        return {
          result: summary,
          events: [
            {
              eventKind: "conv_upsert",
              conversationId: input.conversationId,
              targetId: input.conversationId,
              summary,
            },
          ],
        };
      },
      computeCommandPayloadSha256({
        kind: "conversation.updateMeta",
        conversationId: input.conversationId,
        title: input.title,
        folder: input.folder,
        pinOrder: input.pinOrder,
        muted: input.muted,
        expectedTimelineRevision: input.expectedTimelineRevision,
      }),
    );
  }

  private spawnAttemptAndStartEffectInternal(input: {
    conversationId: string;
    runId: string;
    attemptNo: number;
    providerInstanceId: string;
    nativeThreadRef: string;
    nowMs: number;
  }): string {
    const inst = this.db
      .prepare("SELECT provider_kind FROM provider_instances WHERE provider_instance_id = ?")
      .get(input.providerInstanceId) as { provider_kind: string };
    const attemptId = deriveBoundedAttemptId(input.runId, input.attemptNo);
    const executionKey = `exec:turn:${attemptId}`;
    this.db
      .prepare(
        `INSERT INTO run_attempts
         (attempt_id, run_id, attempt_no, provider_instance_id, provider_kind, native_thread_ref, execution_key, status, created_at_ms)
         VALUES (?, ?, ?, ?, ?, ?, ?, 'pending_dispatch', ?)`,
      )
      .run(
        attemptId,
        input.runId,
        input.attemptNo,
        input.providerInstanceId,
        inst.provider_kind,
        input.nativeThreadRef,
        executionKey,
        input.nowMs,
      );
    this.db
      .prepare(
        `UPDATE runs
         SET queue_state = 'delegated',
             latest_attempt_id = ?,
             handoff_reserved_attempt_id = NULL,
             handoff_expires_at_ms = NULL,
             handoff_generation = handoff_generation + 1
         WHERE run_id = ?`,
      )
      .run(attemptId, input.runId);
    const run = this.db
      .prepare("SELECT prompt_text FROM runs WHERE run_id = ?")
      .get(input.runId) as { prompt_text: string };
    this.db
      .prepare(
        `INSERT OR IGNORE INTO effect_outbox
         (effect_key, run_attempt_id, lane, policy, effect_type, payload_json, status)
         VALUES (?, ?, 'turns', 'process_bound', 'provider.turn.start', ?, 'queued')`,
      )
      .run(
        `effect:start:${attemptId}`,
        attemptId,
        JSON.stringify({ prompt: run.prompt_text }),
      );
    return attemptId;
  }

  submitTurn(input: {
    principalId: string;
    commandId: string;
    conversationId: string;
    runId: string;
    userItemId: string;
    assistantItemId: string;
    promptText: string;
    hasPendingLocalAttachment?: boolean;
    cloudAttachments?: readonly BlobRef[];
    payloadSha256?: string;
    nowMs: number;
  }): { runId: string; runAttemptId: string | null; status: RunStatus } {
    assertRoutingIdentifierBounds("commandId", input.commandId);
    assertRoutingIdentifierBounds("conversationId", input.conversationId);
    assertRoutingIdentifierBounds("runId", input.runId, PROTOCOL_LIMITS.MAX_RUN_ID_BYTES);
    assertRoutingIdentifierBounds("userItemId", input.userItemId);
    assertRoutingIdentifierBounds("assistantItemId", input.assistantItemId);
    if (input.userItemId === input.assistantItemId) {
      throw new ProtocolInvariantError(
        "DUPLICATE_TIMELINE_ITEM_ID",
        `userItemId and assistantItemId must differ ('${input.userItemId}')`,
        false,
      );
    }
    return this.withEventSinkTx(input.principalId, input.commandId, input.nowMs, (allocPts) => {
      const existingRun = this.db
        .prepare("SELECT conversation_id FROM runs WHERE run_id = ?")
        .get(input.runId);
      if (existingRun) {
        throw new ProtocolInvariantError(
          "DUPLICATE_RUN_ID",
          `RunId '${input.runId}' already exists under another commandId`,
          false,
        );
      }
      const conflictingItem = this.db
        .prepare(
          "SELECT item_id FROM timeline_items WHERE conversation_id = ? AND item_id IN (?, ?) LIMIT 1",
        )
        .get(input.conversationId, input.userItemId, input.assistantItemId) as
        | { item_id: string }
        | undefined;
      if (conflictingItem) {
        throw new ProtocolInvariantError(
          "DUPLICATE_TIMELINE_ITEM_ID",
          `Timeline itemId '${conflictingItem.item_id}' already exists in conversation '${input.conversationId}'`,
          false,
        );
      }
      const pts = allocPts();
      const convRow = this.db
        .prepare(
          "SELECT default_provider_instance_id, default_native_thread_ref FROM conversations WHERE conversation_id = ?",
        )
        .get(input.conversationId) as
        | { default_provider_instance_id: string; default_native_thread_ref: string }
        | undefined;
      if (!convRow) throw new ProtocolInvariantError("CONVERSATION_NOT_FOUND", "Missing conv");
      const queueHeld = this.isConversationQueueHeld(input.conversationId);

      const busyCountRow = this.db
        .prepare(
          `SELECT COUNT(*) AS cnt
           FROM runs r
           LEFT JOIN run_attempts a ON a.attempt_id = r.latest_attempt_id
           WHERE r.conversation_id = ?
             AND (
               r.queue_state IN ('queued', 'awaiting_handoff')
               OR (r.queue_state = 'delegated' AND a.status IN ('pending_dispatch', 'starting', 'running', 'waiting_interaction', 'cancelling'))
             )`,
        )
        .get(input.conversationId) as { cnt: number };

      const ordinalRow = this.db
        .prepare(
          "SELECT COALESCE(MAX(ordinal), 0) AS max_ord FROM runs WHERE conversation_id = ?",
        )
        .get(input.conversationId) as { max_ord: number };
      const ordinal = Number(ordinalRow.max_ord) + 1;

      this.db
        .prepare(
          `INSERT INTO runs (run_id, conversation_id, ordinal, queue_state, latest_attempt_id, prompt_text, assistant_item_id, created_at_ms)
           VALUES (?, ?, ?, 'queued', NULL, ?, ?, ?)`,
        )
        .run(
          input.runId,
          input.conversationId,
          ordinal,
          input.promptText,
          input.assistantItemId,
          input.nowMs,
        );

      // v3.6 Fix 1 (T51): Never synthesize a phantom `runAttemptId` when queued (`latest_attempt_id IS NULL`)!
      let runAttemptId: string | null = null;
      if (!queueHeld && Number(busyCountRow.cnt) === 0) {
        runAttemptId = this.spawnAttemptAndStartEffectInternal({
          conversationId: input.conversationId,
          runId: input.runId,
          attemptNo: 1,
          providerInstanceId: convRow.default_provider_instance_id,
          nativeThreadRef: convRow.default_native_thread_ref,
          nowMs: input.nowMs,
        });
      }

      const userUpsert = this.upsertTimelineItemInternal({
        conversationId: input.conversationId,
        itemId: input.userItemId,
        runId: input.runId,
        countsAsUnread: false,
        payload: this.buildUserMessagePayload(input.promptText, input.runId),
        nowMs: input.nowMs,
        pts,
      });

      const assistantUpsert = this.upsertTimelineItemInternal({
        conversationId: input.conversationId,
        itemId: input.assistantItemId,
        runId: input.runId,
        runAttemptId,
        countsAsUnread: false,
        payload: {
          kind: "assistant_message",
          runId: input.runId,
          ...(runAttemptId !== null ? { attemptId: runAttemptId } : {}),
          status: "queued",
          textPreview: "",
        },
        nowMs: input.nowMs,
        pts,
      });

      const emitItems =
        assistantUpsert.convSummary.syncMode !== "digest_only" &&
        assistantUpsert.convSummary.folder !== "automation";

      const events: PtsDomainEvent[] = emitItems
        ? [
            {
              eventKind: "item_upsert",
              conversationId: input.conversationId,
              targetId: userUpsert.item.itemId,
              item: userUpsert.item,
            },
            {
              eventKind: "item_upsert",
              conversationId: input.conversationId,
              targetId: assistantUpsert.item.itemId,
              item: assistantUpsert.item,
            },
            {
              eventKind: "conv_upsert",
              conversationId: input.conversationId,
              targetId: input.conversationId,
              summary: assistantUpsert.convSummary,
            },
          ]
        : [
            {
              eventKind: "conv_upsert",
              conversationId: input.conversationId,
              targetId: input.conversationId,
              summary: assistantUpsert.convSummary,
            },
          ];

      return {
        result: { runId: input.runId, runAttemptId, status: "queued" as RunStatus },
        events,
      };
    }, input.payloadSha256 ?? computeCommandPayloadSha256({
      kind: "turn.submit",
      conversationId: input.conversationId,
      runId: input.runId,
      userItemId: input.userItemId,
      assistantItemId: input.assistantItemId,
      promptText: input.promptText,
      hasPendingLocalAttachment: input.hasPendingLocalAttachment,
      cloudAttachments: input.cloudAttachments,
    }));
  }

  /**
   * Single SSOT approval side-effect risk query (v3.9 `PermissionDecision`):
   * Zero string-guessing on `selected_option_id`! Reads frozen `selected_decision_effect` (`'grant' | 'deny' | 'unknown'`).
   * Only a verified `'deny'` proves zero approval side-effect risk; `'grant'` or `'unknown'` implies risk once claimed or applied.
   */
  private hasDispatchedApprovalDecisionInternal(attemptId: string): boolean {
    const row = this.db
      .prepare(
        `SELECT 1 AS ok
         FROM interactions i
         LEFT JOIN effect_outbox e ON e.effect_id = i.respond_effect_id
         WHERE i.attempt_id = ?
           AND i.interaction_kind = 'approval'
           AND i.selected_option_id IS NOT NULL
           AND COALESCE(i.selected_decision_effect, 'unknown') != 'deny'
           AND (e.claimed_at_ms IS NOT NULL OR i.provider_applied_at_ms IS NOT NULL)
         LIMIT 1`,
      )
      .get(attemptId);
    return row !== undefined;
  }

  /**
   * Cross-Provider Handoff creating an immutable `Attempt N+1` on a new `providerInstanceId`.
   * Requires BOTH:
   * 1. Verified absence of side-effect risk (`side_effect_may_have_started = 0` and zero dispatched non-deny approval decisions).
   * 2. An active, non-expired `HandoffReservation` on `runs` (`queue_state = 'awaiting_handoff'`), matching optional
   *    `(expectedAttemptId, expectedHandoffGeneration)` — immediately invalidated if the user clicked Stop (`interruptTurn`)!
   */
  handoffRunToProvider(input: {
    principalId: string;
    commandId: string;
    conversationId: string;
    runId: string;
    newProviderInstanceId: string;
    newNativeThreadRef: string;
    expectedAttemptId: string;
    expectedHandoffGeneration: number;
    nowMs: number;
  }): { runAttemptId: string } {
    if (
      typeof input.expectedAttemptId !== "string" ||
      input.expectedAttemptId.length === 0 ||
      typeof input.expectedHandoffGeneration !== "number" ||
      !Number.isInteger(input.expectedHandoffGeneration)
    ) {
      throw new ProtocolInvariantError(
        "HANDOFF_RESERVATION_BINDING_REQUIRED",
        "handoffRunToProvider requires mandatory expectedAttemptId and expectedHandoffGeneration",
      );
    }
    assertRoutingIdentifierBounds("commandId", input.commandId);
    assertRoutingIdentifierBounds("conversationId", input.conversationId);
    assertRoutingIdentifierBounds("runId", input.runId, PROTOCOL_LIMITS.MAX_RUN_ID_BYTES);
    assertRoutingIdentifierBounds("newProviderInstanceId", input.newProviderInstanceId);
    return this.withEventSinkTx(input.principalId, input.commandId, input.nowMs, (allocPts) => {
      const prev = this.db
        .prepare(
          `SELECT r.assistant_item_id, r.queue_state, r.handoff_generation, r.handoff_reserved_attempt_id, r.handoff_expires_at_ms,
                  a.attempt_id, a.attempt_no, a.status, a.failure_reason, a.side_effect_may_have_started, a.stop_requested_at_ms
           FROM runs r
           JOIN run_attempts a ON a.attempt_id = r.latest_attempt_id
           WHERE r.run_id = ? AND r.conversation_id = ?`,
        )
        .get(input.runId, input.conversationId) as
        | {
            assistant_item_id: string;
            queue_state: RunQueueState;
            handoff_generation: number;
            handoff_reserved_attempt_id: string | null;
            handoff_expires_at_ms: number | null;
            attempt_id: string;
            attempt_no: number;
            status: AttemptStatus;
            failure_reason: string | null;
            side_effect_may_have_started: number;
            stop_requested_at_ms: number | null;
          }
        | undefined;
      if (!prev) throw new ProtocolInvariantError("RUN_NOT_FOUND", "Run missing");

      if (
        Number(prev.side_effect_may_have_started) === 1 ||
        this.hasDispatchedApprovalDecisionInternal(prev.attempt_id) ||
        prev.status === "unknown" ||
        prev.status === "needs_user_confirmation" ||
        !(prev.status === "failed" && ["usage_limit", "auth_required"].includes(prev.failure_reason ?? ""))
      ) {
        throw new ProtocolInvariantError(
          "UNSAFE_HANDOFF_UNVERIFIED_SIDE_EFFECTS",
          `Cannot automatically hand off from status=${prev.status} (sideEffect=${String(prev.side_effect_may_have_started)}, reason=${String(prev.failure_reason)})`,
        );
      }

      if (
        prev.stop_requested_at_ms !== null ||
        prev.queue_state !== "awaiting_handoff" ||
        prev.handoff_reserved_attempt_id !== prev.attempt_id ||
        prev.handoff_expires_at_ms === null ||
        input.nowMs >= Number(prev.handoff_expires_at_ms) ||
        input.expectedAttemptId !== prev.handoff_reserved_attempt_id ||
        input.expectedHandoffGeneration !== Number(prev.handoff_generation)
      ) {
        throw new ProtocolInvariantError(
          "HANDOFF_RESERVATION_INVALIDATED",
          `Handoff reservation for run ${input.runId} is no longer valid (queue_state=${prev.queue_state})`,
        );
      }

      // v3.5 P1 Fix (Probe 04): Enforce single serial execution slot across handoff, retry, and normal queue promotion!
      if (
        this.isConversationQueueHeld(input.conversationId) ||
        this.hasOtherActiveOrReservedSlot(input.conversationId, input.runId)
      ) {
        throw new ProtocolInvariantError(
          "CONVERSATION_SLOT_BUSY",
          `Conversation ${input.conversationId} already has an active or blocked run slot; cannot spawn concurrent handoff attempt`,
        );
      }

      this.ensureProviderInstanceRow(
        input.newProviderInstanceId,
        (
          this.db
            .prepare("SELECT provider_kind FROM provider_instances WHERE provider_instance_id = ?")
            .get(input.newProviderInstanceId) as { provider_kind: string } | undefined
        )?.provider_kind ?? "acp_native",
      );

      const pts = allocPts();
      // Update conversation's default future binding while leaving `Attempt 1` in `run_attempts` 100% IMMUTABLE!
      this.db
        .prepare(
          `UPDATE conversations
           SET default_provider_instance_id = ?, default_native_thread_ref = ?, updated_pts = ?
           WHERE conversation_id = ?`,
        )
        .run(
          input.newProviderInstanceId,
          input.newNativeThreadRef,
          pts,
          input.conversationId,
        );

      const nextAttemptId = this.spawnAttemptAndStartEffectInternal({
        conversationId: input.conversationId,
        runId: input.runId,
        attemptNo: Number(prev.attempt_no) + 1,
        providerInstanceId: input.newProviderInstanceId,
        nativeThreadRef: input.newNativeThreadRef,
        nowMs: input.nowMs,
      });

      const up = this.upsertTimelineItemInternal({
        conversationId: input.conversationId,
        itemId: prev.assistant_item_id,
        runId: input.runId,
        runAttemptId: nextAttemptId,
        countsAsUnread: false,
        payload: {
          kind: "assistant_message",
          runId: input.runId,
          attemptId: nextAttemptId,
          status: "queued",
          textPreview: "",
        },
        nowMs: input.nowMs,
        pts,
      });
      return {
        result: { runAttemptId: nextAttemptId },
        events: this.eventsForUpsert(up.convSummary, up.item),
      };
    }, computeCommandPayloadSha256({
      kind: "handoffRunToProvider",
      conversationId: input.conversationId,
      runId: input.runId,
      newProviderInstanceId: input.newProviderInstanceId,
      newNativeThreadRef: input.newNativeThreadRef,
      expectedAttemptId: input.expectedAttemptId,
      expectedHandoffGeneration: input.expectedHandoffGeneration,
    }));
  }

  hasCommandReceipt(principalId: string, commandId: string, expectedPayloadSha256?: string): boolean {
    const row = this.db
      .prepare(
        "SELECT payload_sha256, receipt_status FROM command_receipts WHERE principal_id = ? AND command_id = ?",
      )
      .get(principalId, commandId) as
      | { payload_sha256: string; receipt_status: CommandReceiptStatus }
      | undefined;
    if (!row) return false;
    if (
      expectedPayloadSha256 &&
      row.payload_sha256 !== "" &&
      row.payload_sha256 !== expectedPayloadSha256
    ) {
      throw new ProtocolInvariantError(
        "COMMAND_ID_PAYLOAD_MISMATCH",
        `CommandId ${commandId} reused with mutated semantic payload`,
        false,
      );
    }
    return row.receipt_status === "committed";
  }

  /**
   * v4.3 Three-Valued Historical Evidence & Commit-Eligibility Fence (`Probe A`):
   * 1. If a matching `'committed'` receipt exists -> returns `'committed'` (even across DR log rotation if snapshot captured it).
   * 2. If a prior close fence (`'expired_closed' | 'indeterminate_closed'`) exists -> idempotently returns that exact status.
   * 3. If no receipt exists, ALWAYS inserts a closing fence in `command_receipts` so future/stalled commits are impossible,
   *    and distinguishes:
   *    - `'expired_closed'` ONLY when a non-null trusted dispatch/origin `eventLogId` matches `currentLogId` AND `receipt_history_floor_ms`
   *      provably covers `commandCreatedAtMs` (zero GC gap, zero DR log rotation, zero clock-skew dependence!);
   *    - `'indeterminate_closed'` whenever trusted `eventLogId` is missing (`null`), rotated by async DR backup, or preceded by GC floor.
   */
  reconcileOrCloseCommandEligibility(input: {
    principalId: string;
    commandId: string;
    submittedEventLogId: string | null;
    dispatchedEventLogId?: string | null;
    commandCreatedAtMs?: number;
    payloadSha256: string;
    nowMs: number;
  }): { status: CommandReceiptStatus } {
    this.assertAuthorityLeaseValid(input.nowMs);
    if (input.principalId !== this.accountId && input.principalId !== `agent:${this.agentId}`) {
      throw new ProtocolInvariantError("AUTH_FORBIDDEN", "Account mismatch", false);
    }
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const existing = this.db
        .prepare(
          "SELECT payload_sha256, receipt_status FROM command_receipts WHERE principal_id = ? AND command_id = ?",
        )
        .get(input.principalId, input.commandId) as
        | { payload_sha256: string; receipt_status: CommandReceiptStatus }
        | undefined;
      if (existing) {
        if (
          input.payloadSha256 !== "" &&
          existing.payload_sha256 !== "" &&
          existing.payload_sha256 !== input.payloadSha256
        ) {
          throw new ProtocolInvariantError(
            "COMMAND_ID_PAYLOAD_MISMATCH",
            `CommandId ${input.commandId} reused with mutated semantic payload`,
            false,
          );
        }
        this.db.exec("COMMIT");
        return { status: existing.receipt_status };
      }

      const metaRow = this.db
        .prepare(
          "SELECT event_log_id, receipt_history_floor_ms FROM sync_state WHERE singleton_id = 1",
        )
        .get() as {
        event_log_id: string;
        receipt_history_floor_ms: number;
      };
      const currentLogId = metaRow.event_log_id;
      const trustedOriginLogId =
        input.dispatchedEventLogId !== undefined
          ? input.dispatchedEventLogId
          : input.submittedEventLogId;
      const hasLogGenerationGap =
        trustedOriginLogId === null || trustedOriginLogId !== currentLogId;
      const hasGcFloorGap =
        input.commandCreatedAtMs !== undefined
          ? Number(metaRow.receipt_history_floor_ms) > input.commandCreatedAtMs
          : Number(metaRow.receipt_history_floor_ms) > 0;
      const closedStatus: CommandReceiptStatus =
        hasLogGenerationGap || hasGcFloorGap ? "indeterminate_closed" : "expired_closed";
      const responseMarker =
        closedStatus === "indeterminate_closed"
          ? '{"indeterminateClosed":true}'
          : '{"expiredClosed":true}';

      this.db
        .prepare(
          `INSERT INTO command_receipts
           (principal_id, command_id, event_log_id, payload_sha256, receipt_status, response_json, created_at_ms)
           VALUES (?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          input.principalId,
          input.commandId,
          trustedOriginLogId ?? currentLogId,
          input.payloadSha256,
          closedStatus,
          responseMarker,
          input.nowMs,
        );
      this.db.exec("COMMIT");
      return { status: closedStatus };
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }

  recordExpiredClaimedCommandNotice(input: {
    clientCommandId: string;
    command: MailboxCommand;
    nowMs: number;
  }): boolean {
    const convExists = this.db
      .prepare(
        "SELECT conversation_id FROM conversations WHERE conversation_id = ? AND deleted = 0",
      )
      .get(input.command.conversationId);
    if (!convExists) return false;
    const noticeSha = computeCommandPayloadSha256({
      kind: "expired_claimed_command_notice",
      clientCommandId: input.clientCommandId,
      command: input.command,
    });
    this.withEventSinkTx(
      this.accountId,
      `expired_notice:${input.clientCommandId}`,
      input.nowMs,
      (allocPts) => {
        const pts = allocPts();
        const up = this.upsertTimelineItemInternal({
          conversationId: input.command.conversationId,
          itemId: `expired_notice_${input.clientCommandId}`,
          runId: null,
          countsAsUnread: true,
          payload: {
            kind: "command_rejected_notice",
            sourceCommandId: input.clientCommandId,
            commandKind: input.command.kind,
            rejectCode: "MAILBOX_COMMAND_TTL_EXPIRED",
            reasonText: "Offline command exceeded COMMAND_POLICIES TTL and was not executed",
          },
          nowMs: input.nowMs,
          pts,
        });
        return {
          result: true,
          events: this.eventsForUpsert(up.convSummary, up.item),
        };
      },
      noticeSha,
    );
    return true;
  }

  consumeMailboxCommand(input: {
    clientCommandId: string;
    submittedEventLogId: string | null;
    dispatchedEventLogId?: string | null;
    expectedHostEventLogId?: string | null;
    commandCreatedAtMs?: number;
    ttlExpiredAtGateway?: boolean;
    claimNowMs?: number;
    remainingBudgetMs?: number;
    monotonicElapsedSinceClaimMs?: number;
    claimDispatchedAtMonotonicMs?: number;
    command: MailboxCommand;
  }):
    | { outcome: "committed"; status?: RunStatus; resolvedItem?: TimelineItemView }
    | { outcome: "recorded_in_timeline"; rejectCode: string }
    | { outcome: "expired_in_flight" }
    | { outcome: "history_indeterminate" }
    | { outcome: "rejected_orphan"; rejectCode: string; rejectMessage: string } {
    const payloadSha = computeCommandPayloadSha256(input.command);
    const localMonotonicElapsedMs =
      input.claimDispatchedAtMonotonicMs !== undefined && this.monotonicClock
        ? Math.max(0, this.monotonicClock() - input.claimDispatchedAtMonotonicMs)
        : 0;
    const effectiveElapsedSinceClaimMs = Math.max(
      input.monotonicElapsedSinceClaimMs ?? 0,
      localMonotonicElapsedMs,
    );
    const effectiveNowMs = (input.claimNowMs ?? input.command.nowMs) + effectiveElapsedSinceClaimMs;

    // 0. Check local `command_receipts` FIRST (before expiry or `convExists`!) so an already-committed command
    // whose conversation was later deleted or whose TTL later elapsed always settles honestly as `committed`!
    if (this.hasCommandReceipt(this.accountId, input.clientCommandId, payloadSha)) {
      return { outcome: "committed" };
    }

    // v4.8 Three-Epoch Separation (`v4.6` Probes D & D2 + `v4.7` Probe B):
    // 1. `expectedHostEventLogId` guards ONLY the current live delivery attempt (catching in-flight rotation between Gateway claim and Host receive).
    // 2. `dispatchedEventLogId` preserves historical first-dispatch proof (NEVER overwritten on post-DR reclaim!).
    // 3. `submittedEventLogId` preserves the user-observed view generation.
    const currentLogId = this.syncMeta.eventLogId;
    if (
      input.expectedHostEventLogId !== undefined &&
      input.expectedHostEventLogId !== null &&
      input.expectedHostEventLogId !== currentLogId
    ) {
      throw new ProtocolInvariantError(
        "STALE_DISPATCH_EVENT_LOG_EPOCH",
        `Gateway dispatched delivery attempt against '${input.expectedHostEventLogId}', but Host is now on '${currentLogId}'`,
        true,
      );
    }

    const priorDispatchRotated =
      input.dispatchedEventLogId !== undefined &&
      input.dispatchedEventLogId !== null &&
      input.dispatchedEventLogId !== currentLogId;

    const isExpired =
      input.ttlExpiredAtGateway === true ||
      isRemainingExecutionBudgetExpired(input.remainingBudgetMs, effectiveElapsedSinceClaimMs);

    if (isExpired) {
      const fence = this.reconcileOrCloseCommandEligibility({
        principalId: this.accountId,
        commandId: input.clientCommandId,
        submittedEventLogId: input.submittedEventLogId,
        dispatchedEventLogId:
          input.dispatchedEventLogId !== undefined
            ? input.dispatchedEventLogId
            : currentLogId,
        commandCreatedAtMs: input.commandCreatedAtMs,
        payloadSha256: payloadSha,
        nowMs: effectiveNowMs,
      });
      if (fence.status === "committed") {
        return { outcome: "committed" };
      }
      if (fence.status === "indeterminate_closed") {
        return { outcome: "history_indeterminate" };
      }
      if (input.command.kind === "conversation.create") {
        return { outcome: "expired_in_flight" };
      }
      const recorded = this.recordExpiredClaimedCommandNotice({
        clientCommandId: input.clientCommandId,
        command: input.command,
        nowMs: effectiveNowMs,
      });
      if (!recorded) {
        return {
          outcome: "rejected_orphan",
          rejectCode: "CONVERSATION_NOT_FOUND",
          rejectMessage: `Conversation ${input.command.conversationId} was deleted before expired command settled`,
        };
      }
      return { outcome: "expired_in_flight" };
    }

    // If this command was ALREADY dispatched once to an older `eventLogId` before DR (`priorDispatchRotated`)
    // and its receipt is missing on the restored Host:
    // - Non-`turn.submit` durable commands (`conversation.create/markRead/updateMeta`) reconcile to `history_indeterminate`
    //   without silently re-mutating rotated history (`turn.interrupt` / `interaction.resolve` enforce explicit epoch guards).
    // - `turn.submit` parks into `needs_user_confirmation_in_queue` with user prompt + warning bubble if the conversation exists,
    //   or reconciles to `history_indeterminate` if the conversation itself is absent from the older snapshot!
    if (
      priorDispatchRotated &&
      (input.command.kind === "conversation.create" ||
        input.command.kind === "conversation.markRead" ||
        input.command.kind === "conversation.updateMeta")
    ) {
      const fence = this.reconcileOrCloseCommandEligibility({
        principalId: this.accountId,
        commandId: input.clientCommandId,
        submittedEventLogId: input.submittedEventLogId,
        dispatchedEventLogId: input.dispatchedEventLogId,
        commandCreatedAtMs: input.commandCreatedAtMs,
        payloadSha256: payloadSha,
        nowMs: effectiveNowMs,
      });
      return fence.status === "committed"
        ? { outcome: "committed" }
        : { outcome: "history_indeterminate" };
    }

    if (input.command.kind === "conversation.create") {
      try {
        this.createConversation({
          principalId: this.accountId,
          commandId: input.clientCommandId,
          conversationId: input.command.conversationId,
          title: input.command.title,
          folder: input.command.folder,
          providerInstanceId: input.command.providerInstanceId,
          nativeThreadRef: input.command.nativeThreadRef,
          nowMs: effectiveNowMs,
        });
        return { outcome: "committed" };
      } catch (err) {
        if (
          err instanceof ProtocolInvariantError &&
          err.retryable === false &&
          ![
            "AUTH_FORBIDDEN",
            "AUTHORITY_LEASE_FENCED",
            "COMMAND_COMMIT_ELIGIBILITY_CLOSED",
            "COMMAND_ID_PAYLOAD_MISMATCH",
            "MISSING_CANONICAL_PAYLOAD_DIGEST",
          ].includes(err.code)
        ) {
          return {
            outcome: "rejected_orphan",
            rejectCode: err.code,
            rejectMessage: err.message,
          };
        }
        throw err;
      }
    }

    const convExists = this.db
      .prepare("SELECT conversation_id FROM conversations WHERE conversation_id = ? AND deleted = 0")
      .get(input.command.conversationId);
    if (!convExists) {
      if (priorDispatchRotated) {
        const fence = this.reconcileOrCloseCommandEligibility({
          principalId: this.accountId,
          commandId: input.clientCommandId,
          submittedEventLogId: input.submittedEventLogId,
          dispatchedEventLogId: input.dispatchedEventLogId,
          commandCreatedAtMs: input.commandCreatedAtMs,
          payloadSha256: payloadSha,
          nowMs: effectiveNowMs,
        });
        return fence.status === "committed"
          ? { outcome: "committed" }
          : { outcome: "history_indeterminate" };
      }
      return {
        outcome: "rejected_orphan",
        rejectCode: "CONVERSATION_NOT_FOUND",
        rejectMessage: `Conversation ${input.command.conversationId} was deleted while Agent was offline`,
      };
    }

    if (input.command.kind === "conversation.markRead") {
      this.markConversationRead({
        principalId: this.accountId,
        commandId: input.clientCommandId,
        conversationId: input.command.conversationId,
        readVisibleSeq: input.command.readVisibleSeq,
        nowMs: effectiveNowMs,
      });
      return { outcome: "committed" };
    }

    if (input.command.kind === "conversation.updateMeta") {
      try {
        this.updateConversationMeta({
          principalId: this.accountId,
          commandId: input.clientCommandId,
          conversationId: input.command.conversationId,
          title: input.command.title,
          folder: input.command.folder,
          pinOrder: input.command.pinOrder,
          muted: input.command.muted,
          expectedTimelineRevision: input.command.expectedTimelineRevision,
          nowMs: effectiveNowMs,
        });
        return { outcome: "committed" };
      } catch (err) {
        if (
          err instanceof ProtocolInvariantError &&
          ![
            "COMMAND_COMMIT_ELIGIBILITY_CLOSED",
            "COMMAND_ID_PAYLOAD_MISMATCH",
            "MISSING_CANONICAL_PAYLOAD_DIGEST",
            "STALE_AUTHORITY_LEASE",
          ].includes(err.code)
        ) {
          this.withEventSinkTx(
            this.accountId,
            input.clientCommandId,
            effectiveNowMs,
            (allocPts) => {
              const pts = allocPts();
              const up = this.upsertTimelineItemInternal({
                conversationId: input.command.conversationId,
                itemId: `reject_notice_${input.clientCommandId}`,
                runId: null,
                countsAsUnread: true,
                payload: {
                  kind: "command_rejected_notice",
                  sourceCommandId: input.clientCommandId,
                  commandKind: input.command.kind,
                  rejectCode: err.code,
                  reasonText: err.message,
                },
                nowMs: effectiveNowMs,
                pts,
              });
              return {
                result: { rejected: true, code: err.code },
                events: this.eventsForUpsert(up.convSummary, up.item),
              };
            },
            payloadSha,
          );
          return { outcome: "recorded_in_timeline", rejectCode: err.code };
        }
        throw err;
      }
    }

    if (input.command.kind === "turn.interrupt") {
      const cmd = input.command;
      try {
        this.interruptTurn({
          principalId: this.accountId,
          commandId: input.clientCommandId,
          conversationId: cmd.conversationId,
          runId: cmd.runId,
          expectedRunAttemptId: cmd.expectedRunAttemptId,
          expectedEventLogId: input.submittedEventLogId,
          requireExplicitEventLogIdIfRotated: true,
          payloadSha256: payloadSha,
          nowMs: effectiveNowMs,
        });
        return { outcome: "committed" };
      } catch (err) {
        if (
          err instanceof ProtocolInvariantError &&
          (err.code === "INTERRUPT_TARGET_ALREADY_SETTLED" ||
            err.code === "INTERRUPT_VIEW_EPOCH_REQUIRED")
        ) {
          const rejectCode = err.code;
          this.withEventSinkTx(
            this.accountId,
            input.clientCommandId,
            effectiveNowMs,
            (allocPts) => {
              const pts = allocPts();
              const up = this.upsertTimelineItemInternal({
                conversationId: cmd.conversationId,
                itemId: `reject_notice_${input.clientCommandId}`,
                runId: null,
                countsAsUnread: true,
                payload: {
                  kind: "command_rejected_notice",
                  sourceCommandId: input.clientCommandId,
                  commandKind: cmd.kind,
                  rejectCode,
                  reasonText: err.message,
                },
                nowMs: effectiveNowMs,
                pts,
              });
              return {
                result: { rejected: true },
                events: this.eventsForUpsert(up.convSummary, up.item),
              };
            },
            payloadSha,
          );
          return { outcome: "recorded_in_timeline", rejectCode };
        }
        throw err;
      }
    }

    if (input.command.kind === "interaction.resolve") {
      const resolvedItem = this.resolveInteraction({
        principalId: this.accountId,
        commandId: input.clientCommandId,
        conversationId: input.command.conversationId,
        itemId: input.command.itemId,
        interactionId: input.command.interactionId,
        optionId: input.command.optionId,
        deviceId: input.command.deviceId,
        expectedItemRevision: input.command.expectedItemRevision,
        expectedEventLogId: input.submittedEventLogId,
        requireExplicitEventLogIdIfRotated: true,
        payloadSha256: payloadSha,
        nowMs: effectiveNowMs,
      });
      return { outcome: "committed", resolvedItem };
    }

    const turnRes = this.consumeMailboxTurnCommand({
      clientCommandId: input.clientCommandId,
      submittedEventLogId: input.submittedEventLogId,
      dispatchedEventLogId: input.dispatchedEventLogId,
      effectiveNowMs,
      command: input.command,
    });
    if ("rejectCode" in turnRes) {
      return { outcome: "recorded_in_timeline", rejectCode: turnRes.rejectCode };
    }
    return { outcome: "committed", status: turnRes.status };
  }

  emitFutureUnknownEventForTest(input: {
    conversationId: string;
    itemId: string;
    futureItemKind: string;
    includeUnknownTopLevelEvent?: boolean;
    unknownTopLevelCritical?: boolean;
    nowMs: number;
  }): void {
    this.withEventSinkTx(`agent:${this.agentId}`, `future:${input.itemId}`, input.nowMs, (allocPts) => {
      const pts = allocPts();
      const conv = this.db
        .prepare("SELECT max_conv_seq, timeline_revision FROM conversations WHERE conversation_id = ?")
        .get(input.conversationId) as { max_conv_seq: number; timeline_revision: number };
      const convSeq = Number(conv.max_conv_seq) + 1;
      const nextRev = Number(conv.timeline_revision) + 1;
      const futurePayload = {
        kind: input.futureItemKind,
        futureField: "v3_subagent_dag",
      } as unknown as TimelineItemPayload;
      this.db
        .prepare(
          `INSERT INTO timeline_items
           (conversation_id, conv_seq, item_id, run_id, run_attempt_id, counts_as_unread, visible_seq, item_revision, created_at_ms, updated_at_ms, payload_json)
           VALUES (?, ?, ?, NULL, NULL, 0, NULL, 1, ?, ?, ?)`,
        )
        .run(
          input.conversationId,
          convSeq,
          input.itemId,
          input.nowMs,
          input.nowMs,
          JSON.stringify(futurePayload),
        );
      this.db
        .prepare(
          "UPDATE conversations SET max_conv_seq = ?, timeline_revision = ?, updated_pts = ? WHERE conversation_id = ?",
        )
        .run(convSeq, nextRev, pts, input.conversationId);
      const summary = this.buildSummaryView(input.conversationId);
      const events: PtsDomainEvent[] = [
        {
          eventKind: "item_upsert",
          conversationId: input.conversationId,
          targetId: input.itemId,
          item: {
            agentId: this.agentId,
            conversationId: input.conversationId,
            convSeq,
            itemId: input.itemId,
            runId: null,
            countsAsUnread: false,
            visibleSeq: null,
            itemRevision: 1,
            createdAtMs: input.nowMs,
            updatedAtMs: input.nowMs,
            payload: futurePayload,
          },
        },
        {
          eventKind: "conv_upsert",
          conversationId: input.conversationId,
          targetId: input.conversationId,
          summary,
        },
      ];
      if (input.includeUnknownTopLevelEvent) {
        events.push({
          eventKind: "future_agent_metric_v9" as unknown as "conv_upsert",
          conversationId: input.conversationId,
          targetId: input.conversationId,
          summary,
          compatibility: {
            minReaderVersion: 9,
            critical: input.unknownTopLevelCritical === true,
          },
        });
      }
      return { result: true, events };
    });
  }

  loadOlderConversations(input: {
    folder: ConversationFolder;
    beforeTuple: ChatListSortTuple;
    limit: number;
  }): { conversations: ConversationSummaryView[]; nextHole: ChatListSortTuple | null } {
    const rows = this.db
      .prepare(
        `SELECT conversation_id FROM conversations
         WHERE deleted = 0 AND folder = ?
           AND (
             pin_order < ?
             OR (pin_order = ? AND last_activity_at_ms < ?)
             OR (pin_order = ? AND last_activity_at_ms = ? AND conversation_id < ?)
           )
         ORDER BY pin_order DESC, last_activity_at_ms DESC, conversation_id DESC
         LIMIT ?`,
      )
      .all(
        input.folder,
        input.beforeTuple.pinOrder,
        input.beforeTuple.pinOrder,
        input.beforeTuple.lastActivityAtMs,
        input.beforeTuple.pinOrder,
        input.beforeTuple.lastActivityAtMs,
        input.beforeTuple.conversationId,
        input.limit + 1,
      ) as { conversation_id: string }[];
    const hasMore = rows.length > input.limit;
    const slice = hasMore ? rows.slice(0, input.limit) : rows;
    const conversations = slice.map((r) => this.buildSummaryView(r.conversation_id));
    const last = conversations.at(-1);
    return {
      conversations,
      nextHole:
        hasMore && last
          ? {
              pinOrder: last.pinOrder,
              lastActivityAtMs: last.lastActivityAtMs,
              agentId: this.agentId,
              conversationId: last.conversationId,
            }
          : null,
    };
  }

  runBackgroundGc(
    nowMs: number,
    receiptRetentionMs = PROTOCOL_LIMITS.COMMAND_RECEIPT_RETENTION_MS,
  ): { deletedReceipts: number } {
    const minRequired = 2 * getMaxOfflineCommandTtlMs();
    if (receiptRetentionMs < minRequired) {
      throw new ProtocolInvariantError(
        "UNSAFE_RECEIPT_GC_TTL",
        `command_receipts retention (${receiptRetentionMs}ms) must be >= 2x max COMMAND_POLICIES TTL (${minRequired}ms)`,
      );
    }
    const cutoff = nowMs - receiptRetentionMs;
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const res = this.db
        .prepare("DELETE FROM command_receipts WHERE created_at_ms < ?")
        .run(cutoff);
      this.db
        .prepare(
          "UPDATE sync_state SET receipt_history_floor_ms = MAX(receipt_history_floor_ms, ?) WHERE singleton_id = 1",
        )
        .run(cutoff);
      this.db.exec("COMMIT");
      return { deletedReceipts: Number(res.changes) };
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }

  consumeMailboxTurnCommand(input: {
    clientCommandId: string;
    submittedEventLogId: string | null;
    dispatchedEventLogId?: string | null;
    effectiveNowMs?: number;
    command: MailboxTurnSubmitCommand;
  }): { status: RunStatus } | { rejectCode: string } {
    const nowMs = input.effectiveNowMs ?? input.command.nowMs;
    const payloadSha = computeCommandPayloadSha256(input.command);
    const currentLogId = this.syncMeta.eventLogId;
    const hasReceipt = this.hasCommandReceipt(this.accountId, input.clientCommandId, payloadSha);
    const priorDispatchedMismatch =
      input.dispatchedEventLogId !== undefined &&
      input.dispatchedEventLogId !== null &&
      input.dispatchedEventLogId !== currentLogId;
    const priorSubmittedMismatch =
      input.submittedEventLogId !== null && input.submittedEventLogId !== currentLogId;

    if (!hasReceipt && (priorSubmittedMismatch || priorDispatchedMismatch)) {
      return this.withEventSinkTx(
        this.accountId,
        input.clientCommandId,
        nowMs,
        (allocPts) => {
          const pts = allocPts();
          const existingRun = this.db
            .prepare("SELECT run_id FROM runs WHERE run_id = ?")
            .get(input.command.runId);
          if (!existingRun) {
            const ordinalRow = this.db
              .prepare(
                "SELECT COALESCE(MAX(ordinal), 0) AS max_ord FROM runs WHERE conversation_id = ?",
              )
              .get(input.command.conversationId) as { max_ord: number };
            const ordinal = Number(ordinalRow.max_ord) + 1;
            this.db
              .prepare(
                `INSERT INTO runs (run_id, conversation_id, ordinal, queue_state, latest_attempt_id, prompt_text, assistant_item_id, created_at_ms)
                 VALUES (?, ?, ?, 'needs_user_confirmation_in_queue', NULL, ?, ?, ?)`,
              )
              .run(
                input.command.runId,
                input.command.conversationId,
                ordinal,
                input.command.promptText,
                input.command.assistantItemId,
                nowMs,
              );
          }
          const userUp = this.upsertTimelineItemInternal({
            conversationId: input.command.conversationId,
            itemId: input.command.userItemId,
            runId: input.command.runId,
            countsAsUnread: false,
            payload: this.buildUserMessagePayload(
              input.command.promptText,
              input.command.runId,
            ),
            nowMs,
            pts,
          });
          const up = this.upsertTimelineItemInternal({
            conversationId: input.command.conversationId,
            itemId: input.command.assistantItemId,
            runId: input.command.runId,
            countsAsUnread: true,
            payload: {
              kind: "assistant_message",
              runId: input.command.runId,
              status: "needs_user_confirmation",
              textPreview: priorDispatchedMismatch
                ? "[该请求曾于灾备前派发但快照缺少执行回执，为避免重复副作用已挂起，请核实后确认是否继续]"
                : "[实例经历灾备快照恢复，为避免重复副作用已挂起，请确认后继续执行]",
            },
            nowMs,
            pts,
          });
          const emitItems =
            up.convSummary.syncMode !== "digest_only" && up.convSummary.folder !== "automation";
          return {
            result: { status: "needs_user_confirmation" as RunStatus },
            events: emitItems
              ? [
                  {
                    eventKind: "item_upsert",
                    conversationId: input.command.conversationId,
                    targetId: userUp.item.itemId,
                    item: userUp.item,
                  },
                  ...this.eventsForUpsert(up.convSummary, up.item),
                ]
              : [
                  {
                    eventKind: "conv_upsert",
                    conversationId: input.command.conversationId,
                    targetId: input.command.conversationId,
                    summary: up.convSummary,
                  },
                ],
          };
        },
        payloadSha,
      );
    }

    try {
      const res = this.submitTurn({
        principalId: this.accountId,
        commandId: input.clientCommandId,
        conversationId: input.command.conversationId,
        runId: input.command.runId,
        userItemId: input.command.userItemId,
        assistantItemId: input.command.assistantItemId,
        promptText: input.command.promptText,
        hasPendingLocalAttachment: input.command.hasPendingLocalAttachment,
        cloudAttachments: input.command.cloudAttachments,
        payloadSha256: payloadSha,
        nowMs,
      });
      return { status: res.status };
    } catch (err) {
      if (
        err instanceof ProtocolInvariantError &&
        (err.code === "DUPLICATE_RUN_ID" || err.code === "DUPLICATE_TIMELINE_ITEM_ID")
      ) {
        const rejectCode = err.code;
        this.withEventSinkTx(
          this.accountId,
          input.clientCommandId,
          nowMs,
          (allocPts) => {
            const pts = allocPts();
            const baseNoticeId = `reject_notice_${input.clientCommandId}`;
            const existingItem = this.db
              .prepare(
                "SELECT payload_json FROM timeline_items WHERE conversation_id = ? AND item_id = ?",
              )
              .get(input.command.conversationId, baseNoticeId) as
              | { payload_json: string }
              | undefined;
            const noticeItemId =
              existingItem &&
              (JSON.parse(existingItem.payload_json) as { kind: string }).kind !==
                "command_rejected_notice"
                ? `${baseNoticeId}:sys:${pts}`
                : baseNoticeId;
            const up = this.upsertTimelineItemInternal({
              conversationId: input.command.conversationId,
              itemId: noticeItemId,
              runId: null,
              countsAsUnread: true,
              payload: {
                kind: "command_rejected_notice",
                sourceCommandId: input.clientCommandId,
                commandKind: input.command.kind,
                rejectCode,
                reasonText: err.message,
              },
              nowMs,
              pts,
            });
            return {
              result: { rejected: true, code: rejectCode },
              events: this.eventsForUpsert(up.convSummary, up.item),
            };
          },
          payloadSha,
        );
        return { rejectCode };
      }
      throw err;
    }
  }

  submitBulkItemsInSingleTx(input: {
    principalId: string;
    commandId: string;
    conversationId: string;
    items: { itemId: string; text: string }[];
    nowMs: number;
  }): number {
    return this.withEventSinkTx(input.principalId, input.commandId, input.nowMs, (allocPts) => {
      const pts = allocPts();
      const events: PtsDomainEvent[] = [];
      let latestSummary: ConversationSummaryView | null = null;
      for (const it of input.items) {
        const up = this.upsertTimelineItemInternal({
          conversationId: input.conversationId,
          itemId: it.itemId,
          runId: null,
          countsAsUnread: false,
          payload: { kind: "user_message", textPreview: it.text },
          nowMs: input.nowMs,
          pts,
        });
        events.push({
          eventKind: "item_upsert",
          conversationId: input.conversationId,
          targetId: up.item.itemId,
          item: up.item,
        });
        latestSummary = up.convSummary;
      }
      if (latestSummary) {
        events.push({
          eventKind: "conv_upsert",
          conversationId: input.conversationId,
          targetId: input.conversationId,
          summary: latestSummary,
        });
      }
      return { result: events.length, events };
    }, computeCommandPayloadSha256({
      kind: "submitBulkItemsInSingleTx",
      conversationId: input.conversationId,
      items: input.items,
    }));
  }

  /**
   * Re-projects open/unapplied interactions for an attempt using `deriveInteractionCardState`!
   * Note: If an interaction's `respond` effect was ALREADY dispatched (`started | completed`),
   * `deriveInteractionCardState` returns `'decision_accepted'` (NOT `'cancelled'`) so UI never lies! (T42)
   */
  private isInteractionProjectionOutdatedInternal(interactionUid: number): boolean {
    const derived = this.getDerivedInteractionStateByUid(interactionUid);
    if (!derived) return false;
    const row = this.db
      .prepare(
        `SELECT t.payload_json
         FROM interactions i
         JOIN run_attempts a ON a.attempt_id = i.attempt_id
         JOIN runs r ON r.run_id = a.run_id
         JOIN timeline_items t ON t.conversation_id = r.conversation_id AND t.item_id = i.item_id
         WHERE i.interaction_uid = ?`,
      )
      .get(interactionUid) as { payload_json: string } | undefined;
    if (!row) return true;
    const parsed = JSON.parse(row.payload_json) as TimelineItemPayload;
    return parsed.kind !== "interaction_card" || parsed.state !== derived;
  }

  private prepareInteractionCancellationStateInternal(attemptId: string, nowMs: number): void {
    this.db
      .prepare(
        `UPDATE effect_outbox
         SET status = 'cancelled_before_dispatch'
         WHERE run_attempt_id = ?
           AND effect_type = 'provider.interaction.respond'
           AND status = 'queued'`,
      )
      .run(attemptId);
    this.db
      .prepare(
        `UPDATE interactions
         SET cancelled_at_ms = ?
         WHERE attempt_id = ?
           AND provider_applied_at_ms IS NULL
           AND cancelled_at_ms IS NULL
           AND (
             selected_option_id IS NULL
             OR respond_effect_id IN (
               SELECT effect_id FROM effect_outbox WHERE status = 'cancelled_before_dispatch'
             )
           )`,
      )
      .run(nowMs, attemptId);
  }

  /**
   * Post-commit resumable view-projection drain (`<= 24KiB` exact serialized UTF-8 bytes per `pts` batch, v5.0):
   * Uses SQLite `SAVEPOINT` rollback so every emitted `[...cardEvents, conv_upsert]` array is measured after actual
   * summary construction (including arbitrarily long valid `conversation.title` up to `16KiB`) with zero heuristic margin!
   */
  private flushOutdatedInteractionProjectionsChunked(
    attemptIds: readonly string[],
    conversationId: string,
    nowMs: number,
    commandPrefix: string,
    reserveBytes = 0,
  ): void {
    if (attemptIds.length === 0) return;
    const placeholders = attemptIds.map(() => "?").join(", ");
    let chunkIdx = 0;
    while (true) {
      const candidates = this.db
        .prepare(
          `SELECT i.interaction_uid, LENGTH(CAST(t.payload_json AS BLOB)) AS payload_bytes
           FROM interactions i
           JOIN timeline_items t ON t.conversation_id = ? AND t.item_id = i.item_id
           WHERE i.attempt_id IN (${placeholders})`,
        )
        .all(conversationId, ...attemptIds) as {
        interaction_uid: number;
        payload_bytes: number;
      }[];

      const outdated = candidates.filter((c) =>
        this.isInteractionProjectionOutdatedInternal(Number(c.interaction_uid)),
      );
      const estimatedRemainingBytes = outdated.reduce(
        (sum, r) => sum + Number(r.payload_bytes) + 380,
        0,
      );
      if (outdated.length === 0 || estimatedRemainingBytes <= reserveBytes) {
        break;
      }

      chunkIdx += 1;
      let madeProgress = false;
      this.withEventSinkTx(
        `agent:${this.agentId}`,
        `${commandPrefix}:card_chunk:${chunkIdx}`,
        nowMs,
        (allocPts) => {
          const pts = allocPts();
          const events: PtsDomainEvent[] = [];
          for (const c of outdated) {
            const uid = Number(c.interaction_uid);
            if (!this.isInteractionProjectionOutdatedInternal(uid)) continue;
            this.db.exec("SAVEPOINT sp_drain_card");
            const up = this.projectInteractionCardInternal(uid, false, nowMs, pts);
            const ev: PtsDomainEvent = {
              eventKind: "item_upsert",
              conversationId,
              targetId: up.item.itemId,
              item: up.item,
            };
            const candidateFinal: PtsDomainEvent[] = [
              ...events,
              ev,
              {
                eventKind: "conv_upsert",
                conversationId,
                targetId: conversationId,
                summary: up.convSummary,
              },
            ];
            const exactBytes = Buffer.byteLength(JSON.stringify(candidateFinal), "utf8");
            if (events.length > 0 && exactBytes > PROTOCOL_LIMITS.RECOVERY_CHUNK_MAX_BYTES) {
              this.db.exec("ROLLBACK TO sp_drain_card; RELEASE sp_drain_card");
              break;
            }
            this.db.exec("RELEASE sp_drain_card");
            events.push(ev);
          }
          if (events.length === 0) return { result: true, events: [] };
          madeProgress = true;
          events.push({
            eventKind: "conv_upsert",
            conversationId,
            targetId: conversationId,
            summary: this.buildSummaryView(conversationId),
          });
          return {
            result: true,
            events: this.fitEventsConvSummariesToByteBudget(
              events,
              PROTOCOL_LIMITS.RECOVERY_CHUNK_MAX_BYTES,
            ),
          };
        },
      );
      if (!madeProgress) {
        break;
      }
    }
  }

  private collectOutdatedInteractionEventsInternal(
    attemptIds: readonly string[],
    nowMs: number,
    pts: number,
    opts?: {
      readonly priorEvents?: readonly PtsDomainEvent[];
      readonly trailingItemReserveBytes?: number;
    },
  ): PtsDomainEvent[] {
    if (attemptIds.length === 0) return [];
    const priorEvents = opts?.priorEvents ?? [];
    const trailingReserve = opts?.trailingItemReserveBytes ?? 0;
    const placeholders = attemptIds.map(() => "?").join(", ");
    const rows = this.db
      .prepare(`SELECT interaction_uid FROM interactions WHERE attempt_id IN (${placeholders})`)
      .all(...attemptIds) as { interaction_uid: number }[];
    const extraEvents: PtsDomainEvent[] = [];
    for (const r of rows) {
      const uid = Number(r.interaction_uid);
      if (!this.isInteractionProjectionOutdatedInternal(uid)) continue;
      this.db.exec("SAVEPOINT sp_inline_card");
      const up = this.projectInteractionCardInternal(uid, false, nowMs, pts);
      const ev: PtsDomainEvent = {
        eventKind: "item_upsert",
        conversationId: up.item.conversationId,
        targetId: up.item.itemId,
        item: up.item,
      };
      const exactBytes = Buffer.byteLength(
        JSON.stringify([
          ...priorEvents,
          ...extraEvents,
          ev,
          {
            eventKind: "conv_upsert",
            conversationId: up.item.conversationId,
            targetId: up.item.conversationId,
            summary: up.convSummary,
          },
        ]),
        "utf8",
      );
      const canDefer =
        priorEvents.length > 0 || extraEvents.length > 0 || trailingReserve > 0;
      if (
        canDefer &&
        exactBytes + trailingReserve > PROTOCOL_LIMITS.RECOVERY_CHUNK_MAX_BYTES
      ) {
        // Roll back this card projection and leave remaining cards for post-commit `flushOutdatedInteractionProjectionsChunked`!
        this.db.exec("ROLLBACK TO sp_inline_card; RELEASE sp_inline_card");
        break;
      }
      this.db.exec("RELEASE sp_inline_card");
      extraEvents.push(ev);
    }
    return extraEvents;
  }

  private reprojectOpenInteractionsForAttemptInternal(
    attemptId: string,
    nowMs: number,
    pts: number,
  ): PtsDomainEvent[] {
    this.prepareInteractionCancellationStateInternal(attemptId, nowMs);
    return this.collectOutdatedInteractionEventsInternal([attemptId], nowMs, pts, {
      trailingItemReserveBytes: PROTOCOL_LIMITS.MAX_INLINE_PAYLOAD_BYTES + 512,
    });
  }

  /**
   * v3.8 Probe B & C Fix:
   * - Preserves `expectedRunAttemptId` in canonical `payloadSha256` so Mailbox replays match 100% while mutated targets fail.
   * - Zero pre-transaction mutations! All decision state (`effect_outbox`, `interactions.cancelled_at_ms`, `run_attempts`, `command_receipts`)
   *   commits atomically in ONE `withEventSinkTx`, followed by resumable post-commit projection drain if >22KiB of cards remain.
   */
  interruptTurn(input: {
    principalId: string;
    commandId: string;
    conversationId: string;
    runId: string;
    expectedRunAttemptId?: string | null;
    expectedEventLogId?: string | null;
    requireExplicitEventLogIdIfRotated?: boolean;
    payloadSha256?: string;
    nowMs: number;
  }): { status: RunStatus } {
    assertRoutingIdentifierBounds("commandId", input.commandId);
    assertRoutingIdentifierBounds("conversationId", input.conversationId);
    assertRoutingIdentifierBounds("runId", input.runId, PROTOCOL_LIMITS.MAX_RUN_ID_BYTES);
    const payloadSha =
      input.payloadSha256 ??
      computeCommandPayloadSha256({
        kind: "turn.interrupt",
        conversationId: input.conversationId,
        runId: input.runId,
        ...(input.expectedRunAttemptId !== undefined
          ? { expectedRunAttemptId: input.expectedRunAttemptId }
          : {}),
      });
    let affectedAttemptId: string | null = null;

    const txResult = this.withEventSinkTx(
      input.principalId,
      input.commandId,
      input.nowMs,
      (allocPts) => {
        const syncRow = this.db
          .prepare(
            "SELECT event_log_id, log_rotation_count FROM sync_state WHERE singleton_id = 1",
          )
          .get() as { event_log_id: string; log_rotation_count: number };
        if (input.expectedEventLogId !== undefined) {
          if (
            input.expectedEventLogId !== null &&
            input.expectedEventLogId !== syncRow.event_log_id
          ) {
            throw new ProtocolInvariantError(
              "INTERRUPT_TARGET_ALREADY_SETTLED",
              `Interrupt origin eventLogId '${input.expectedEventLogId}' was superseded by '${syncRow.event_log_id}'`,
            );
          }
          if (
            input.expectedEventLogId === null &&
            input.requireExplicitEventLogIdIfRotated === true &&
            Number(syncRow.log_rotation_count) > 0
          ) {
            throw new ProtocolInvariantError(
              "INTERRUPT_VIEW_EPOCH_REQUIRED",
              `Agent timeline has rotated (${String(syncRow.log_rotation_count)}x); interrupt execution requires explicit user-observed submittedEventLogId`,
              false,
            );
          }
        }
        const run = this.db
          .prepare(
            `SELECT r.*, a.attempt_id, a.attempt_no, a.status AS attempt_status, a.provider_turn_started
             FROM runs r
             LEFT JOIN run_attempts a ON a.attempt_id = r.latest_attempt_id
             WHERE r.run_id = ? AND r.conversation_id = ?`,
          )
          .get(input.runId, input.conversationId) as Record<string, unknown> | undefined;
        if (!run) throw new ProtocolInvariantError("RUN_NOT_FOUND", "Run not found");

        const queueState = String(run.queue_state) as RunQueueState;
        const attemptId = run.attempt_id === null ? null : String(run.attempt_id);
        const attemptNo = run.attempt_no === null ? null : Number(run.attempt_no);
        const attemptStatus =
          run.attempt_status === null ? null : (String(run.attempt_status) as AttemptStatus);
        const curDerived = deriveRunStatus(queueState, attemptStatus);

        const isInterruptible = [
          "queued",
          "awaiting_handoff",
          "starting",
          "running",
          "waiting_interaction",
          "cancelling",
          "needs_user_confirmation",
        ].includes(curDerived);

        // Unified target qualification inside the authoritative `interruptTurn` transaction (v4.0 Probe G):
        if (input.expectedRunAttemptId !== undefined) {
          const matchesNullTarget =
            input.expectedRunAttemptId === null &&
            isInterruptible &&
            (attemptId === null || attemptNo === 1);
          const matchesExplicitAttempt =
            typeof input.expectedRunAttemptId === "string" &&
            isInterruptible &&
            attemptId === input.expectedRunAttemptId;
          if (!matchesNullTarget && !matchesExplicitAttempt) {
            throw new ProtocolInvariantError(
              "INTERRUPT_TARGET_ALREADY_SETTLED",
              `Target run attempt '${String(input.expectedRunAttemptId)}' was superseded or already settled`,
            );
          }
        }

        if (!isInterruptible) {
          return { result: { status: curDerived }, events: [] };
        }
        affectedAttemptId = attemptId;

        // Case 0: Run is holding `awaiting_handoff` reservation -> release slot, update `assistant_message` in `timeline_items`, & promote next queued run!
        if (queueState === "awaiting_handoff") {
          const pts = allocPts();
          const itemEvents = this.releaseAwaitingHandoffRunsInternal(
            input.conversationId,
            input.nowMs,
            pts,
          );
          this.promoteNextQueuedRunIfIdle(input.conversationId, input.nowMs);
          return {
            result: { status: "failed" as RunStatus },
            events: [
              ...itemEvents,
              {
                eventKind: "conv_upsert",
                conversationId: input.conversationId,
                targetId: input.conversationId,
                summary: this.buildSummaryView(input.conversationId),
              },
            ],
          };
        }

        // Case 0b: Disaster-recovery frozen run (`needs_user_confirmation` or `needs_user_confirmation_in_queue`) explicitly cancelled by user!
        if (queueState === "needs_user_confirmation_in_queue" || attemptStatus === "needs_user_confirmation") {
          const pts = allocPts();
          if (attemptId === null) {
            this.db
              .prepare(
                "UPDATE runs SET queue_state = 'cancelled_in_queue', held_incident_resolved_at_ms = ? WHERE run_id = ?",
              )
              .run(input.nowMs, input.runId);
          } else {
            this.db
              .prepare(
                "UPDATE run_attempts SET status = 'interrupted', incident_resolved_at_ms = ?, settled_at_ms = ? WHERE attempt_id = ?",
              )
              .run(input.nowMs, input.nowMs, attemptId);
          }
          const cardEvents = attemptId
            ? this.reprojectOpenInteractionsForAttemptInternal(attemptId, input.nowMs, pts)
            : [];
          const up = this.upsertTimelineItemInternal({
            conversationId: input.conversationId,
            itemId: String(run.assistant_item_id),
            runId: input.runId,
            runAttemptId: attemptId,
            countsAsUnread: false,
            payload: {
              kind: "assistant_message",
              runId: input.runId,
              ...(attemptId ? { attemptId } : {}),
              status: "interrupted",
              textPreview: "[已取消冻结任务]",
            },
            nowMs: input.nowMs,
            pts,
          });
          this.promoteNextQueuedRunIfIdle(input.conversationId, input.nowMs);
          return {
            result: { status: "interrupted" as RunStatus },
            events: [
              ...cardEvents,
              {
                eventKind: "item_upsert",
                conversationId: input.conversationId,
                targetId: up.item.itemId,
                item: up.item,
              },
              {
                eventKind: "conv_upsert",
                conversationId: input.conversationId,
                targetId: input.conversationId,
                summary: this.buildSummaryView(input.conversationId),
              },
            ],
          };
        }

        // Case 1: Queued Run with NO attempt spawned yet (e.g., Run B in T16):
        if (attemptId === null) {
          const pts = allocPts();
          this.db
            .prepare("UPDATE runs SET queue_state = 'cancelled_in_queue' WHERE run_id = ?")
            .run(input.runId);
          const up = this.upsertTimelineItemInternal({
            conversationId: input.conversationId,
            itemId: String(run.assistant_item_id),
            runId: input.runId,
            countsAsUnread: false,
            payload: {
              kind: "assistant_message",
              runId: input.runId,
              status: "interrupted",
              textPreview: "[已取消排队]",
            },
            nowMs: input.nowMs,
            pts,
          });
          this.promoteNextQueuedRunIfIdle(input.conversationId, input.nowMs);
          return {
            result: { status: "interrupted" as RunStatus },
            events: [
              {
                eventKind: "item_upsert",
                conversationId: input.conversationId,
                targetId: up.item.itemId,
                item: up.item,
              },
              {
                eventKind: "conv_upsert",
                conversationId: input.conversationId,
                targetId: input.conversationId,
                summary: this.buildSummaryView(input.conversationId),
              },
            ],
          };
        }

        // Case 2: Attempt exists in `pending_dispatch` (`provider.turn.start` still `queued` in `effect_outbox`):
        if (attemptStatus === "pending_dispatch") {
          const pts = allocPts();
          this.db
            .prepare(
              "UPDATE effect_outbox SET status = 'cancelled_before_dispatch' WHERE run_attempt_id = ? AND effect_type = 'provider.turn.start' AND status = 'queued'",
            )
            .run(attemptId);
          this.db
            .prepare(
              "UPDATE run_attempts SET status = 'interrupted', settled_at_ms = ? WHERE attempt_id = ?",
            )
            .run(input.nowMs, attemptId);
          const up = this.upsertTimelineItemInternal({
            conversationId: input.conversationId,
            itemId: String(run.assistant_item_id),
            runId: input.runId,
            runAttemptId: attemptId,
            countsAsUnread: false,
            payload: {
              kind: "assistant_message",
              runId: input.runId,
              attemptId,
              status: "interrupted",
              textPreview: "[已取消排队]",
            },
            nowMs: input.nowMs,
            pts,
          });
          this.promoteNextQueuedRunIfIdle(input.conversationId, input.nowMs);
          return {
            result: { status: "interrupted" as RunStatus },
            events: [
              {
                eventKind: "item_upsert",
                conversationId: input.conversationId,
                targetId: up.item.itemId,
                item: up.item,
              },
              {
                eventKind: "conv_upsert",
                conversationId: input.conversationId,
                targetId: input.conversationId,
                summary: this.buildSummaryView(input.conversationId),
              },
            ],
          };
        }

        this.prepareInteractionCancellationStateInternal(attemptId, input.nowMs);

        const cancelledInteractionRows = this.db
          .prepare(
            `SELECT i.interaction_id
             FROM interactions i
             LEFT JOIN effect_outbox e ON e.effect_id = i.respond_effect_id
             WHERE i.attempt_id = ?
               AND i.provider_applied_at_ms IS NULL
               AND (i.selected_option_id IS NULL OR e.status = 'cancelled_before_dispatch')`,
          )
          .all(attemptId) as { interaction_id: string }[];
        const cancelledInteractionIds = cancelledInteractionRows.map((r) => r.interaction_id);

        // Case 3: Early Stop Gate (`provider_turn_started === 0`, T31):
        const providerTurnStarted = Number(run.provider_turn_started ?? 0) === 1;
        if (!providerTurnStarted) {
          const pts = allocPts();
          this.db
            .prepare(
              "UPDATE run_attempts SET status = 'cancelling', stop_requested_at_ms = COALESCE(stop_requested_at_ms, ?), pending_interrupt = 1, pending_interrupt_at_ms = COALESCE(pending_interrupt_at_ms, ?) WHERE attempt_id = ?",
            )
            .run(input.nowMs, input.nowMs, attemptId);
          const cardEvents = this.collectOutdatedInteractionEventsInternal(
            [attemptId],
            input.nowMs,
            pts,
          );
          const summary = this.buildSummaryView(input.conversationId);
          return {
            result: { status: "cancelling" as RunStatus },
            events: [
              ...cardEvents,
              {
                eventKind: "conv_upsert",
                conversationId: input.conversationId,
                targetId: input.conversationId,
                summary,
              },
            ],
          };
        }

        // Case 4: Active `running` / `waiting_interaction` / re-cancelled `cancelling` Attempt:
        const activeInterruptEffect = this.db
          .prepare(
            `SELECT 1 AS ok FROM effect_outbox
             WHERE run_attempt_id = ? AND effect_type = 'provider.turn.interrupt' AND status IN ('queued', 'started')
             LIMIT 1`,
          )
          .get(attemptId);
        if (attemptStatus === "cancelling" && activeInterruptEffect !== undefined) {
          return { result: { status: "cancelling" as RunStatus }, events: [] };
        }

        const pts = allocPts();
        this.db
          .prepare(
            "UPDATE run_attempts SET status = 'cancelling', stop_requested_at_ms = COALESCE(stop_requested_at_ms, ?) WHERE attempt_id = ?",
          )
          .run(input.nowMs, attemptId);
        const cardEvents = this.collectOutdatedInteractionEventsInternal(
          [attemptId],
          input.nowMs,
          pts,
        );
        const existingInterruptCnt = this.db
          .prepare(
            "SELECT COUNT(*) AS cnt FROM effect_outbox WHERE run_attempt_id = ? AND effect_type = 'provider.turn.interrupt'",
          )
          .get(attemptId) as { cnt: number };
        const effectKey =
          Number(existingInterruptCnt.cnt) === 0
            ? `effect:interrupt:${attemptId}`
            : `effect:interrupt:${attemptId}:${input.commandId}`;
        this.db
          .prepare(
            `INSERT OR IGNORE INTO effect_outbox
             (effect_key, run_attempt_id, lane, policy, effect_type, payload_json, status)
             VALUES (?, ?, 'control', 'process_bound', 'provider.turn.interrupt', ?, 'queued')`,
          )
          .run(effectKey, attemptId, JSON.stringify({ cancelledInteractionIds }));
        const summary = this.buildSummaryView(input.conversationId);
        return {
          result: { status: "cancelling" as RunStatus },
          events: [
            ...cardEvents,
            {
              eventKind: "conv_upsert",
              conversationId: input.conversationId,
              targetId: input.conversationId,
              summary,
            },
          ],
        };
      },
      payloadSha,
    );

    if (affectedAttemptId !== null) {
      this.flushOutdatedInteractionProjectionsChunked(
        [affectedAttemptId],
        input.conversationId,
        input.nowMs,
        `interrupt_post:${input.commandId}:${affectedAttemptId}`,
      );
    }
    return txResult;
  }

  private reprojectUncertainInteractionsForAttemptsInternal(
    attemptIds: readonly string[],
    nowMs: number,
    pts: number,
    opts?: {
      readonly priorEvents?: readonly PtsDomainEvent[];
      readonly trailingItemReserveBytes?: number;
    },
  ): PtsDomainEvent[] {
    return this.collectOutdatedInteractionEventsInternal(attemptIds, nowMs, pts, opts);
  }

  private releaseAwaitingHandoffRunsInternal(
    conversationId: string,
    nowMs: number,
    pts: number,
    onlyOlderThanMs?: number,
    filter?: { onlyAttemptId?: string; expectedHandoffGeneration?: number },
  ): PtsDomainEvent[] {
    const waitingRows = this.db
      .prepare(
        `SELECT r.run_id, r.assistant_item_id, r.handoff_generation, r.handoff_reserved_attempt_id,
                a.attempt_id, a.failure_reason, a.settled_at_ms
         FROM runs r
         JOIN run_attempts a ON a.attempt_id = r.latest_attempt_id
         WHERE r.conversation_id = ? AND r.queue_state = 'awaiting_handoff'`,
      )
      .all(conversationId) as {
      run_id: string;
      assistant_item_id: string;
      handoff_generation: number;
      handoff_reserved_attempt_id: string | null;
      attempt_id: string;
      failure_reason: string | null;
      settled_at_ms: number | null;
    }[];

    const events: PtsDomainEvent[] = [];
    for (const w of waitingRows) {
      if (
        onlyOlderThanMs !== undefined &&
        nowMs - Number(w.settled_at_ms ?? nowMs) < onlyOlderThanMs
      ) {
        continue;
      }
      if (
        filter?.onlyAttemptId !== undefined &&
        w.handoff_reserved_attempt_id !== filter.onlyAttemptId
      ) {
        continue;
      }
      if (
        filter?.expectedHandoffGeneration !== undefined &&
        Number(w.handoff_generation) !== filter.expectedHandoffGeneration
      ) {
        continue;
      }
      this.db
        .prepare(
          `UPDATE runs
           SET queue_state = 'delegated',
               handoff_reserved_attempt_id = NULL,
               handoff_expires_at_ms = NULL,
               handoff_generation = handoff_generation + 1
           WHERE run_id = ?`,
        )
        .run(w.run_id);
      const existingItem = this.db
        .prepare("SELECT payload_json FROM timeline_items WHERE conversation_id = ? AND item_id = ?")
        .get(conversationId, w.assistant_item_id) as { payload_json: string } | undefined;
      const prevText =
        existingItem &&
        (JSON.parse(existingItem.payload_json) as TimelineItemPayload).kind === "assistant_message"
          ? ((JSON.parse(existingItem.payload_json) as Extract<
              TimelineItemPayload,
              { kind: "assistant_message" }
            >).textPreview ?? "")
          : "[已放弃跨引擎接力]";
      const up = this.upsertTimelineItemInternal({
        conversationId,
        itemId: w.assistant_item_id,
        runId: w.run_id,
        runAttemptId: w.attempt_id,
        countsAsUnread: false,
        payload: {
          kind: "assistant_message",
          runId: w.run_id,
          attemptId: w.attempt_id,
          status: "failed",
          ...(w.failure_reason ? { errorCode: w.failure_reason } : {}),
          textPreview: prevText,
        },
        nowMs,
        pts,
      });
      events.push({
        eventKind: "item_upsert",
        conversationId,
        targetId: up.item.itemId,
        item: up.item,
      });
    }
    return events;
  }

  expireStaleHandoffReservations(nowMs: number): number {
    const convs = this.db
      .prepare(
        `SELECT DISTINCT r.conversation_id
         FROM runs r
         JOIN run_attempts a ON a.attempt_id = r.latest_attempt_id
         WHERE r.queue_state = 'awaiting_handoff'
           AND (? - COALESCE(a.settled_at_ms, ?)) >= ?`,
      )
      .all(nowMs, nowMs, PROTOCOL_LIMITS.HANDOFF_RESERVATION_TTL_MS) as {
      conversation_id: string;
    }[];
    let released = 0;
    for (const c of convs) {
      this.withEventSinkTx(
        `agent:${this.agentId}`,
        `handoff_ttl_expire:${c.conversation_id}:${nowMs}`,
        nowMs,
        (allocPts) => {
          const pts = allocPts();
          const itemEvents = this.releaseAwaitingHandoffRunsInternal(
            c.conversation_id,
            nowMs,
            pts,
            PROTOCOL_LIMITS.HANDOFF_RESERVATION_TTL_MS,
          );
          if (itemEvents.length === 0) return { result: 0, events: [] };
          released += itemEvents.length;
          this.promoteNextQueuedRunIfIdle(c.conversation_id, nowMs);
          const summary = this.buildSummaryView(c.conversation_id);
          return {
            result: itemEvents.length,
            events: [
              ...itemEvents,
              {
                eventKind: "conv_upsert",
                conversationId: c.conversation_id,
                targetId: c.conversation_id,
                summary,
              },
            ],
          };
        },
      );
    }
    return released;
  }

  /**
   * v5.0 Exact Final-Serialization Recovery Chunk Packer (`Probes B & B2`):
   * Shared identically by Batch 0 (`resumeConversationQueue`) and Continuation Batches `1..N` (`drainQueueRecoveryOperation`).
   * Uses SQLite `SAVEPOINT` rollback + exact `Buffer.byteLength(JSON.stringify(finalEvents), "utf8")` measurement — including
   * probing post-promotion `ConversationSummaryView` field changes (`activeRunId`, `activeRunAttemptId`, `queuedRunCount`, `queueHeld`)
   * on the final remaining item — so EVERY emitted recovery batch is mathematically guaranteed `<= RECOVERY_CHUNK_MAX_BYTES` (24,576B)
   * without any fixed or heuristic byte margin!
   */
  private packExactFrozenRecoveryChunkInternal(input: {
    commandId: string;
    conversationId: string;
    remainingRows: readonly { run_id: string; assistant_item_id: string }[];
    priorEvents: readonly PtsDomainEvent[];
    advanceChunkIndex: boolean;
    pts: number;
    nowMs: number;
  }): {
    releasedEvents: PtsDomainEvent[];
    allDone: boolean;
    summary: ConversationSummaryView;
    finalEvents: PtsDomainEvent[];
  } {
    const acceptedEvents: PtsDomainEvent[] = [];
    let releasedCount = 0;

    for (let idx = 0; idx < input.remainingRows.length; idx += 1) {
      const hq = input.remainingRows[idx]!;
      const spItem = `sp_rec_item_${idx}`;
      this.db.exec(`SAVEPOINT ${spItem}`);

      this.db
        .prepare(
          `UPDATE runs
           SET queue_state = 'queued', held_incident_resolved_at_ms = ?
           WHERE run_id = ? AND queue_state = 'needs_user_confirmation_in_queue'`,
        )
        .run(input.nowMs, hq.run_id);
      const up = this.upsertTimelineItemInternal({
        conversationId: input.conversationId,
        itemId: hq.assistant_item_id,
        runId: hq.run_id,
        countsAsUnread: false,
        payload: {
          kind: "assistant_message",
          runId: hq.run_id,
          status: "queued",
          textPreview: "",
        },
        nowMs: input.nowMs,
        pts: input.pts,
      });
      const ev: PtsDomainEvent = {
        eventKind: "item_upsert",
        conversationId: input.conversationId,
        targetId: up.item.itemId,
        item: up.item,
      };

      const wouldFinishAll = idx === input.remainingRows.length - 1;
      this.db.exec("SAVEPOINT sp_rec_finalize_probe");
      if (wouldFinishAll) {
        this.db
          .prepare(
            "UPDATE queue_recovery_operations SET status = 'completed', completed_at_ms = ? WHERE command_id = ?",
          )
          .run(input.nowMs, input.commandId);
      }
      this.db
        .prepare("UPDATE conversations SET updated_pts = ? WHERE conversation_id = ?")
        .run(input.pts, input.conversationId);
      if (wouldFinishAll) {
        this.promoteNextQueuedRunIfIdle(input.conversationId, input.nowMs);
      }
      const probedSummary = this.buildSummaryView(input.conversationId);
      const candidateFinalEvents: PtsDomainEvent[] = [
        ...input.priorEvents,
        ...acceptedEvents,
        ev,
        {
          eventKind: "conv_upsert",
          conversationId: input.conversationId,
          targetId: input.conversationId,
          summary: probedSummary,
        },
      ];
      const exactFinalBytes = Buffer.byteLength(JSON.stringify(candidateFinalEvents), "utf8");
      this.db.exec("ROLLBACK TO sp_rec_finalize_probe; RELEASE sp_rec_finalize_probe");

      const hasExistingEventInTx = input.priorEvents.length + acceptedEvents.length > 0;
      if (
        hasExistingEventInTx &&
        exactFinalBytes > PROTOCOL_LIMITS.RECOVERY_CHUNK_MAX_BYTES
      ) {
        this.db.exec(`ROLLBACK TO ${spItem}; RELEASE ${spItem}`);
        break;
      }

      this.db.exec(`RELEASE ${spItem}`);
      acceptedEvents.push(ev);
      releasedCount += 1;
    }

    const allDone = releasedCount === input.remainingRows.length;
    if (allDone) {
      this.db
        .prepare(
          `UPDATE queue_recovery_operations
           SET status = 'completed',
               next_chunk_index = next_chunk_index + ?,
               completed_at_ms = ?
           WHERE command_id = ?`,
        )
        .run(input.advanceChunkIndex ? 1 : 0, input.nowMs, input.commandId);
    } else if (input.advanceChunkIndex) {
      this.db
        .prepare(
          "UPDATE queue_recovery_operations SET next_chunk_index = next_chunk_index + 1 WHERE command_id = ?",
        )
        .run(input.commandId);
    }

    this.db
      .prepare("UPDATE conversations SET updated_pts = ? WHERE conversation_id = ?")
      .run(input.pts, input.conversationId);
    if (allDone) {
      this.promoteNextQueuedRunIfIdle(input.conversationId, input.nowMs);
    }
    const rawSummary = this.buildSummaryView(input.conversationId);
    const finalEvents = this.fitEventsConvSummariesToByteBudget(
      [
        ...input.priorEvents,
        ...acceptedEvents,
        {
          eventKind: "conv_upsert",
          conversationId: input.conversationId,
          targetId: input.conversationId,
          summary: rawSummary,
        },
      ],
      PROTOCOL_LIMITS.RECOVERY_CHUNK_MAX_BYTES,
    );
    const fittedConvEv = finalEvents.find(
      (e): e is Extract<PtsDomainEvent, { eventKind: "conv_upsert" }> =>
        e.eventKind === "conv_upsert",
    );
    return {
      releasedEvents: acceptedEvents,
      allDone,
      summary: fittedConvEv ? fittedConvEv.summary : rawSummary,
      finalEvents,
    };
  }

  resumeConversationQueue(input: {
    principalId: string;
    commandId: string;
    conversationId: string;
    expectedRecovery?: ExpectedRecoveryScope | LegacyPartialRecoveryScope;
    requireExpectedRecovery?: boolean;
    targetAttemptId?: string;
    expectedHandoffGeneration?: number;
    nowMs: number;
  }): ConversationSummaryView {
    assertRoutingIdentifierBounds("commandId", input.commandId);
    assertRoutingIdentifierBounds("conversationId", input.conversationId);
    if (input.expectedHandoffGeneration !== undefined && input.targetAttemptId === undefined) {
      throw new ProtocolInvariantError(
        "RESUME_RESERVATION_TARGET_REQUIRED",
        "expectedHandoffGeneration is scoped per Run and must be paired with targetAttemptId",
      );
    }
    const isTargeted = input.targetAttemptId !== undefined;
    if (input.requireExpectedRecovery === true && !isTargeted) {
      validateCompleteExpectedRecoveryScope(input.expectedRecovery);
    }
    const canonicalExpectedRecovery = input.expectedRecovery
      ? {
          log: input.expectedRecovery.log,
          ids: [...input.expectedRecovery.ids],
          ...(input.expectedRecovery.blockingAttemptIds !== undefined
            ? { blockingAttemptIds: [...input.expectedRecovery.blockingAttemptIds] }
            : {}),
          ...(input.expectedRecovery.handoffReservations !== undefined
            ? {
                handoffReservations: input.expectedRecovery.handoffReservations.map((h) => ({
                  runId: h.runId,
                  attemptId: h.attemptId,
                  handoffGeneration: h.handoffGeneration,
                })),
              }
            : {}),
          ...(input.expectedRecovery.scopeDigest !== undefined
            ? { scopeDigest: input.expectedRecovery.scopeDigest }
            : {}),
        }
      : undefined;

    const payloadSha = computeCommandPayloadSha256({
      kind: "conversation.resumeQueue",
      conversationId: input.conversationId,
      targetAttemptId: input.targetAttemptId,
      ...(canonicalExpectedRecovery !== undefined
        ? { expectedRecovery: canonicalExpectedRecovery }
        : {}),
      ...(input.expectedHandoffGeneration !== undefined
        ? { expectedHandoffGeneration: input.expectedHandoffGeneration }
        : {}),
    });
    let resolvedAttemptIds: string[] = [];
    let needsChunkedQueueDrain = false;

    const summaryRes = this.withEventSinkTx(
      input.principalId,
      input.commandId,
      input.nowMs,
      (allocPts) => {
        if (isTargeted && input.targetAttemptId!.length === 0) {
          throw new ProtocolInvariantError(
            "RESUME_TARGET_INVALIDATED",
            "targetAttemptId must be non-empty when specified",
          );
        }

        const liveTargets = this.readConversationRecoveryTargetsInternal(input.conversationId);
        const matchingAttempts = isTargeted
          ? liveTargets.blockingAttempts.filter((a) => a.attempt_id === input.targetAttemptId)
          : liveTargets.blockingAttempts;
        const awaitingHandoffRows = liveTargets.awaitingHandoffRows;

        const matchingAwaitingHandoffRows = awaitingHandoffRows.filter((r) => {
          if (isTargeted && r.handoff_reserved_attempt_id !== input.targetAttemptId) {
            return false;
          }
          if (
            input.expectedHandoffGeneration !== undefined &&
            Number(r.handoff_generation) !== input.expectedHandoffGeneration
          ) {
            return false;
          }
          return true;
        });

        if (
          input.expectedHandoffGeneration !== undefined &&
          awaitingHandoffRows.length > 0 &&
          matchingAwaitingHandoffRows.length === 0
        ) {
          throw new ProtocolInvariantError(
            "RESUME_TARGET_INVALIDATED",
            `Expected handoff generation ${String(input.expectedHandoffGeneration)} is no longer current`,
          );
        }

        // v4.1 Probe C Fix: A targeted resume (`targetAttemptId !== undefined`) is scoped strictly to that attempt's
        // unresolved blocking incident or `awaiting_handoff` reservation; it MUST NOT release a newer attempt's reservation
        // or unfreeze unrelated disaster-recovery queue items!
        if (isTargeted && matchingAttempts.length === 0 && matchingAwaitingHandoffRows.length === 0) {
          throw new ProtocolInvariantError(
            "RESUME_TARGET_INVALIDATED",
            `Target attempt '${input.targetAttemptId}' has no active blocking incident or handoff reservation`,
          );
        }

        const heldQueueRows = isTargeted ? [] : liveTargets.heldQueueRows;

        // v5.0 Complete Recovery Authorization Verification (`v4.9` Probe A):
        // 1. Public Client/Gateway calls (`requireExpectedRecovery === true`) ALREADY validated all 5 required fields.
        // 2. Even on direct Host calls passing a partial `{ log, ids }`, omitted `blockingAttemptIds` or `handoffReservations`
        //    NEVER default to authorized — they default to `[]` (authorizing ZERO unacknowledged incidents/handoffs)!
        const observed = input.expectedRecovery;
        if (observed !== undefined) {
          const currentScope = liveTargets.scope;
          const expectedBlockingIds = observed.blockingAttemptIds ?? [];
          const expectedHandoffs = observed.handoffReservations ?? [];
          const idsMatch =
            observed.ids.length === currentScope.ids.length &&
            currentScope.ids.every((id, idx) => id === observed.ids[idx]);
          const blockingMatch =
            expectedBlockingIds.length === currentScope.blockingAttemptIds.length &&
            currentScope.blockingAttemptIds.every((id, idx) => id === expectedBlockingIds[idx]);
          const handoffsMatch =
            expectedHandoffs.length === currentScope.handoffReservations.length &&
            currentScope.handoffReservations.every((h, idx) => {
              const exp = expectedHandoffs[idx]!;
              return (
                h.runId === exp.runId &&
                h.attemptId === exp.attemptId &&
                h.handoffGeneration === exp.handoffGeneration
              );
            });
          const digestMatch =
            observed.scopeDigest === undefined ||
            observed.scopeDigest === currentScope.scopeDigest;
          if (
            isTargeted ||
            observed.log !== currentScope.log ||
            !idsMatch ||
            !blockingMatch ||
            !handoffsMatch ||
            !digestMatch
          ) {
            throw new ProtocolInvariantError(
              "RESUME_SCOPE_CHANGED",
              "Recovery targets changed. Refresh the timeline and confirm again.",
              false,
            );
          }
        }

        resolvedAttemptIds = matchingAttempts.map((m) => m.attempt_id);

        for (const ma of matchingAttempts) {
          this.db
            .prepare(
              "UPDATE run_attempts SET incident_resolved_at_ms = COALESCE(incident_resolved_at_ms, ?) WHERE attempt_id = ?",
            )
            .run(input.nowMs, ma.attempt_id);
        }

        if (
          matchingAttempts.length === 0 &&
          heldQueueRows.length === 0 &&
          matchingAwaitingHandoffRows.length === 0
        ) {
          return {
            result: this.buildSummaryView(input.conversationId),
            events: [],
          };
        }

        const pts = allocPts();

        // v3.6 Fix 4 (T54) + v4.1 Probe C Scope Filter: Only release matching `awaiting_handoff` reservation(s)!
        const handoffReleaseEvents = this.releaseAwaitingHandoffRunsInternal(
          input.conversationId,
          input.nowMs,
          pts,
          undefined,
          {
            onlyAttemptId: input.targetAttemptId,
            expectedHandoffGeneration: input.expectedHandoffGeneration,
          },
        );
        // v3.6 Fix 5 (T55): Transition any remaining `decision_uncertain` cards on resolved attempts to `decision_superseded`!
        const supersededCardEvents = this.reprojectUncertainInteractionsForAttemptsInternal(
          matchingAttempts.map((m) => m.attempt_id),
          input.nowMs,
          pts,
          { priorEvents: handoffReleaseEvents },
        );

        const priorEvents: PtsDomainEvent[] = [
          ...handoffReleaseEvents,
          ...supersededCardEvents,
        ];

        if (heldQueueRows.length > 0) {
          const currentLogId = this.syncMeta.eventLogId;
          // Freeze the confirmed ordered `target_run_ids` in `queue_recovery_operations` (`status = 'draining'`)
          // so `isConversationQueueHeld` maintains a strict scheduling barrier until ALL chunks complete!
          this.db
            .prepare(
              `INSERT INTO queue_recovery_operations
               (command_id, principal_id, conversation_id, event_log_id, payload_sha256, target_run_ids, next_chunk_index, status, created_at_ms)
               VALUES (?, ?, ?, ?, ?, ?, 1, 'draining', ?)`,
            )
            .run(
              input.commandId,
              input.principalId,
              input.conversationId,
              currentLogId,
              payloadSha,
              JSON.stringify(heldQueueRows.map((r) => r.run_id)),
              input.nowMs,
            );

          const packed = this.packExactFrozenRecoveryChunkInternal({
            commandId: input.commandId,
            conversationId: input.conversationId,
            remainingRows: heldQueueRows,
            priorEvents,
            advanceChunkIndex: false,
            pts,
            nowMs: input.nowMs,
          });
          if (!packed.allDone) {
            needsChunkedQueueDrain = true;
          }
          return {
            result: packed.summary,
            events: packed.finalEvents,
          };
        }

        this.db
          .prepare("UPDATE conversations SET updated_pts = ? WHERE conversation_id = ?")
          .run(pts, input.conversationId);
        this.promoteNextQueuedRunIfIdle(input.conversationId, input.nowMs);
        const rawSummary = this.buildSummaryView(input.conversationId);
        const fittedEvents = this.fitEventsConvSummariesToByteBudget(
          [
            ...priorEvents,
            {
              eventKind: "conv_upsert",
              conversationId: input.conversationId,
              targetId: input.conversationId,
              summary: rawSummary,
            },
          ],
          PROTOCOL_LIMITS.RECOVERY_CHUNK_MAX_BYTES,
        );
        const fittedConvEv = fittedEvents.find(
          (e): e is Extract<PtsDomainEvent, { eventKind: "conv_upsert" }> =>
            e.eventKind === "conv_upsert",
        );
        return {
          result: fittedConvEv ? fittedConvEv.summary : rawSummary,
          events: fittedEvents,
        };
      },
      payloadSha,
    );

    // Resumable post-commit chunked queue recovery drain (handles both initial >24KiB call AND same-`commandId` retry after mid-drain crash!):
    const pendingDrainOp = this.db
      .prepare(
        "SELECT status FROM queue_recovery_operations WHERE command_id = ? AND principal_id = ?",
      )
      .get(input.commandId, input.principalId) as { status: string } | undefined;
    if (needsChunkedQueueDrain || pendingDrainOp?.status === "draining") {
      this.drainQueueRecoveryOperation(input.commandId, input.nowMs);
    }

    if (resolvedAttemptIds.length > 0) {
      this.flushOutdatedInteractionProjectionsChunked(
        resolvedAttemptIds,
        input.conversationId,
        input.nowMs,
        `resume_post:${input.commandId}`,
      );
    }
    if (
      needsChunkedQueueDrain ||
      pendingDrainOp !== undefined ||
      resolvedAttemptIds.length > 0
    ) {
      return this.buildSummaryView(input.conversationId);
    }
    return summaryRes;
  }

  /**
   * v5.0 Resumable Exact-Byte (`<= 24KiB`) Chunked Queue Recovery Drain:
   * Shares `packExactFrozenRecoveryChunkInternal` with Batch 0, releasing ONLY frozen `target_run_ids`
   * behind the `status = 'draining'` barrier until the final chunk converges.
   */
  private drainQueueRecoveryOperation(commandId: string, nowMs: number): void {
    let chunksExecutedInCall = 0;
    while (true) {
      if (
        this.pauseAfterRecoveryChunkCountForTest !== null &&
        chunksExecutedInCall >= this.pauseAfterRecoveryChunkCountForTest
      ) {
        return;
      }
      const op = this.db
        .prepare(
          `SELECT command_id, principal_id, conversation_id, event_log_id, target_run_ids, next_chunk_index, status
           FROM queue_recovery_operations
           WHERE command_id = ?`,
        )
        .get(commandId) as
        | {
            command_id: string;
            principal_id: string;
            conversation_id: string;
            event_log_id: string;
            target_run_ids: string;
            next_chunk_index: number;
            status: string;
          }
        | undefined;
      if (!op || op.status !== "draining") {
        return;
      }

      const chunkIdx = Number(op.next_chunk_index);
      const targetIds = JSON.parse(op.target_run_ids) as string[];
      let finished = false;

      this.withEventSinkTx(
        `agent:${this.agentId}`,
        `resume_chunk:${commandId}:${chunkIdx}`,
        nowMs,
        (allocPts) => {
          const freshOp = this.db
            .prepare(
              "SELECT status, event_log_id, next_chunk_index FROM queue_recovery_operations WHERE command_id = ?",
            )
            .get(commandId) as
            | { status: string; event_log_id: string; next_chunk_index: number }
            | undefined;
          if (!freshOp || freshOp.status !== "draining") {
            finished = true;
            return { result: true, events: [] };
          }
          if (freshOp.event_log_id !== this.syncMeta.eventLogId) {
            this.db
              .prepare(
                "UPDATE queue_recovery_operations SET status = 'aborted_by_dr', completed_at_ms = ? WHERE command_id = ?",
              )
              .run(nowMs, commandId);
            finished = true;
            return { result: true, events: [] };
          }

          const remainingRows =
            targetIds.length === 0
              ? []
              : (this.db
                  .prepare(
                    `SELECT run_id, assistant_item_id
                     FROM runs
                     WHERE conversation_id = ?
                       AND queue_state = 'needs_user_confirmation_in_queue'
                       AND run_id IN (${targetIds.map(() => "?").join(", ")})
                     ORDER BY ordinal ASC`,
                  )
                  .all(op.conversation_id, ...targetIds) as {
                  run_id: string;
                  assistant_item_id: string;
                }[]);

          const pts = allocPts();
          const packed = this.packExactFrozenRecoveryChunkInternal({
            commandId,
            conversationId: op.conversation_id,
            remainingRows,
            priorEvents: [],
            advanceChunkIndex: true,
            pts,
            nowMs,
          });
          if (packed.allDone) {
            finished = true;
            this.db
              .prepare(
                "UPDATE command_receipts SET response_json = ? WHERE principal_id = ? AND command_id = ?",
              )
              .run(JSON.stringify(packed.summary), op.principal_id, op.command_id);
          }
          return {
            result: true,
            events: packed.finalEvents,
          };
        },
      );

      chunksExecutedInCall += 1;
      if (finished) {
        return;
      }
    }
  }

  resolveInteraction(input: {
    principalId: string;
    commandId: string;
    conversationId: string;
    itemId: string;
    interactionId: string;
    optionId: string;
    deviceId: string;
    expectedItemRevision?: number;
    expectedEventLogId?: string | null;
    requireExplicitEventLogIdIfRotated?: boolean;
    payloadSha256?: string;
    nowMs: number;
  }): TimelineItemView {
    assertRoutingIdentifierBounds("commandId", input.commandId);
    assertRoutingIdentifierBounds("conversationId", input.conversationId);
    assertRoutingIdentifierBounds("itemId", input.itemId);
    assertRoutingIdentifierBounds("interactionId", input.interactionId);
    assertRoutingIdentifierBounds("optionId", input.optionId);
    assertRoutingIdentifierBounds("deviceId", input.deviceId);
    return this.withEventSinkTx(input.principalId, input.commandId, input.nowMs, (allocPts) => {
      const syncRow = this.db
        .prepare(
          "SELECT event_log_id, log_rotation_count FROM sync_state WHERE singleton_id = 1",
        )
        .get() as { event_log_id: string; log_rotation_count: number };
      if (input.expectedEventLogId !== undefined) {
        if (
          input.expectedEventLogId !== null &&
          input.expectedEventLogId !== syncRow.event_log_id
        ) {
          throw new ProtocolInvariantError(
            "STALE_EVENT_LOG_RELOAD_REQUIRED",
            `Approval view eventLogId '${input.expectedEventLogId}' does not match current '${syncRow.event_log_id}'; resync required`,
            false,
          );
        }
        if (
          input.expectedEventLogId === null &&
          input.requireExplicitEventLogIdIfRotated === true &&
          Number(syncRow.log_rotation_count) > 0
        ) {
          throw new ProtocolInvariantError(
            "APPROVAL_VIEW_EPOCH_REQUIRED",
            `Agent timeline has rotated (${String(syncRow.log_rotation_count)}x); approval execution requires explicit user-observed submittedEventLogId`,
            false,
          );
        }
      }
      const itemRow = this.db
        .prepare("SELECT item_revision FROM timeline_items WHERE conversation_id = ? AND item_id = ?")
        .get(input.conversationId, input.itemId) as { item_revision: number } | undefined;
      if (!itemRow) throw new ProtocolInvariantError("ITEM_NOT_FOUND", "Interaction item missing");
      if (
        input.expectedItemRevision !== undefined &&
        Number(itemRow.item_revision) !== input.expectedItemRevision
      ) {
        throw new ProtocolInvariantError(
          "STALE_ITEM_REVISION",
          `Expected revision ${input.expectedItemRevision}, actual ${String(itemRow.item_revision)}`,
        );
      }

      const ixRow = this.db
        .prepare(
          `SELECT i.*, a.status AS attempt_status, a.run_id, r.conversation_id
           FROM interactions i
           JOIN run_attempts a ON a.attempt_id = i.attempt_id
           JOIN runs r ON r.run_id = a.run_id
           WHERE i.interaction_id = ? AND i.item_id = ? AND r.conversation_id = ?
           ORDER BY i.interaction_uid DESC
           LIMIT 1`,
        )
        .get(input.interactionId, input.itemId, input.conversationId) as
        | Record<string, unknown>
        | undefined;
      if (!ixRow) {
        throw new ProtocolInvariantError("INVALID_INTERACTION_ITEM", "Not matching interaction");
      }

      const interactionUid = Number(ixRow.interaction_uid);
      const currentCardState = this.getDerivedInteractionStateByUid(interactionUid);
      if (currentCardState !== "pending") {
        throw new ProtocolInvariantError(
          "INTERACTION_ALREADY_RESOLVED",
          `Interaction is already ${String(currentCardState)}`,
        );
      }

      const attemptId = String(ixRow.attempt_id);
      const attemptStatus = String(ixRow.attempt_status) as AttemptStatus;
      if (!["running", "waiting_interaction"].includes(attemptStatus)) {
        throw new ProtocolInvariantError("RUN_NOT_ACTIVE", "Owning attempt is no longer active");
      }

      const offeredOptions = JSON.parse(String(ixRow.options_json)) as InteractionOption[];
      const matchedOption = offeredOptions.find((o) => o.id === input.optionId);
      if (!matchedOption) {
        throw new ProtocolInvariantError(
          "INVALID_INTERACTION_OPTION",
          `Option '${input.optionId}' is not among offered options for interaction '${input.interactionId}'`,
        );
      }
      const frozenDecisionEffect: PermissionOptionEffect = matchedOption.effect ?? "unknown";

      const pts = allocPts();
      const insEffect = this.db
        .prepare(
          `INSERT INTO effect_outbox
           (effect_key, run_attempt_id, lane, policy, effect_type, payload_json, status)
           VALUES (?, ?, 'control', 'process_bound', 'provider.interaction.respond', ?, 'queued')`,
        )
        .run(
          `effect:respond:${attemptId}:${interactionUid}`,
          attemptId,
          JSON.stringify({
            interactionId: input.interactionId,
            optionId: matchedOption.id,
          }),
        );
      const respondEffectId = Number(insEffect.lastInsertRowid);

      this.db
        .prepare(
          `UPDATE interactions
           SET selected_option_id = ?,
               selected_decision_effect = ?,
               selected_item_revision = ?,
               decided_by_device_id = ?,
               decided_at_ms = ?,
               respond_effect_id = ?
           WHERE interaction_uid = ?`,
        )
        .run(
          matchedOption.id,
          frozenDecisionEffect,
          Number(itemRow.item_revision),
          input.deviceId,
          input.nowMs,
          respondEffectId,
          interactionUid,
        );

      const up = this.projectInteractionCardInternal(
        interactionUid,
        false,
        input.nowMs,
        pts,
      );

      return {
        result: up.item,
        events: this.eventsForUpsert(up.convSummary, up.item),
      };
    }, input.payloadSha256 ?? computeCommandPayloadSha256({
      kind: "interaction.resolve",
      conversationId: input.conversationId,
      itemId: input.itemId,
      interactionId: input.interactionId,
      optionId: input.optionId,
      deviceId: input.deviceId,
      expectedItemRevision: input.expectedItemRevision,
    }));
  }

  reportFromProviderIfRunCurrent(input: {
    reportId: string;
    conversationId: string;
    runId: string;
    runAttemptId: string;
    providerInstanceId?: string;
    nowMs: number;
    mutation:
      | { kind: "turn_started" }
      | { kind: "tool_side_effect_started" }
      | {
          kind: "interaction_requested";
          itemId: string;
          interactionId?: string;
          providerConnectionEpoch?: number;
          promptPreview: string;
          options: readonly InteractionOption[];
        }
      | { kind: "interaction_applied"; itemId: string }
      | {
          kind: "turn_finished";
          outcome: "completed" | "failed" | "interrupted";
          failureReason?: string;
          textPreview: string;
        };
  }): { applied: boolean } {
    assertRoutingIdentifierBounds("reportId", input.reportId);
    assertRoutingIdentifierBounds("conversationId", input.conversationId);
    assertRoutingIdentifierBounds("runId", input.runId, PROTOCOL_LIMITS.MAX_RUN_ID_BYTES);
    if (input.providerInstanceId !== undefined) {
      assertRoutingIdentifierBounds("providerInstanceId", input.providerInstanceId);
    }
    if (input.mutation.kind === "interaction_requested") {
      assertRoutingIdentifierBounds("itemId", input.mutation.itemId);
      if (input.mutation.interactionId !== undefined && input.mutation.interactionId.length > 0) {
        assertRoutingIdentifierBounds("interactionId", input.mutation.interactionId);
      }
      for (const opt of input.mutation.options) {
        assertRoutingIdentifierBounds("optionId", opt.id);
      }
    } else if (input.mutation.kind === "interaction_applied") {
      assertRoutingIdentifierBounds("itemId", input.mutation.itemId);
    }
    const reportRes = this.withEventSinkTx<{ applied: boolean }>(
      `agent:${this.agentId}`,
      input.reportId,
      input.nowMs,
      (allocPts) => {
        const row = this.db
          .prepare(
            `SELECT r.latest_attempt_id, r.assistant_item_id, a.attempt_id, a.provider_instance_id, a.status, a.pending_interrupt, a.stop_requested_at_ms
             FROM run_attempts a
             JOIN runs r ON r.run_id = a.run_id
             WHERE a.attempt_id = ? AND r.run_id = ? AND r.conversation_id = ?`,
          )
          .get(input.runAttemptId, input.runId, input.conversationId) as
          | Record<string, unknown>
          | undefined;

        if (!row || String(row.latest_attempt_id) !== input.runAttemptId) {
          return { result: { applied: false }, events: [] };
        }
        // Immutable `provider_instance_id` check on `run_attempts` (T45)!
        if (
          input.providerInstanceId !== undefined &&
          String(row.provider_instance_id) !== input.providerInstanceId
        ) {
          return { result: { applied: false }, events: [] };
        }

        const curStatus = String(row.status) as AttemptStatus;
        if (
          ["completed", "failed", "interrupted", "unknown", "needs_user_confirmation"].includes(
            curStatus,
          )
        ) {
          return { result: { applied: false }, events: [] };
        }

        const m = input.mutation;
        if (m.kind === "tool_side_effect_started") {
          this.db
            .prepare(
              "UPDATE run_attempts SET side_effect_may_have_started = 1 WHERE attempt_id = ?",
            )
            .run(input.runAttemptId);
          return { result: { applied: true }, events: [] };
        }

        const pts = allocPts();
        if (m.kind === "turn_started") {
          const hadPendingInterrupt = Number(row.pending_interrupt ?? 0) === 1;
          if (hadPendingInterrupt) {
            this.db
              .prepare(
                "UPDATE run_attempts SET provider_turn_started = 1, pending_interrupt = 0, status = 'cancelling' WHERE attempt_id = ?",
              )
              .run(input.runAttemptId);
            this.db
              .prepare(
                `INSERT OR IGNORE INTO effect_outbox
                 (effect_key, run_attempt_id, lane, policy, effect_type, payload_json, status)
                 VALUES (?, ?, 'control', 'process_bound', 'provider.turn.interrupt', '{}', 'queued')`,
              )
              .run(`effect:interrupt:${input.runAttemptId}`, input.runAttemptId);
          } else {
            this.db
              .prepare(
                "UPDATE run_attempts SET provider_turn_started = 1, status = CASE WHEN status IN ('pending_dispatch', 'starting') THEN 'running' ELSE status END WHERE attempt_id = ?",
              )
              .run(input.runAttemptId);
          }
          const nextStatus: RunStatus = hadPendingInterrupt ? "cancelling" : "running";
          const up = this.upsertTimelineItemInternal({
            conversationId: input.conversationId,
            itemId: String(row.assistant_item_id),
            runId: input.runId,
            runAttemptId: input.runAttemptId,
            countsAsUnread: false,
            payload: {
              kind: "assistant_message",
              runId: input.runId,
              attemptId: input.runAttemptId,
              status: nextStatus,
              textPreview: "",
            },
            nowMs: input.nowMs,
            pts,
          });
          return {
            result: { applied: true },
            events: this.eventsForUpsert(up.convSummary, up.item),
          };
        }

        if (m.kind === "interaction_requested") {
          if (curStatus === "cancelling") {
            return { result: { applied: false }, events: [] };
          }
          const rawFallbackIxId = `ix:${this.agentId}:${input.runAttemptId}:${pts}`;
          const resolvedInteractionId =
            m.interactionId && m.interactionId.length > 0
              ? m.interactionId
              : jsonEscapedStringBytes(rawFallbackIxId) <= 256
                ? rawFallbackIxId
                : `ix_h_${createHash("sha256").update(rawFallbackIxId, "utf8").digest("hex")}:${pts}~`;
          assertRoutingIdentifierBounds("interactionId", resolvedInteractionId);
          this.db
            .prepare(
              "UPDATE run_attempts SET provider_turn_started = 1, status = 'waiting_interaction' WHERE attempt_id = ?",
            )
            .run(input.runAttemptId);
          const insIx = this.db
            .prepare(
              `INSERT INTO interactions
               (interaction_id, provider_connection_epoch, attempt_id, item_id, interaction_kind, prompt_preview, options_json)
               VALUES (?, ?, ?, ?, 'approval', ?, ?)`,
            )
            .run(
              resolvedInteractionId,
              m.providerConnectionEpoch ?? null,
              input.runAttemptId,
              m.itemId,
              m.promptPreview,
              JSON.stringify(m.options),
            );
          const interactionUid = Number(insIx.lastInsertRowid);
          const up = this.projectInteractionCardInternal(
            interactionUid,
            true,
            input.nowMs,
            pts,
          );
          const push: PushSignal = {
            pushId: `push:${this.agentId}:${pts}`,
            accountId: this.accountId,
            agentId: this.agentId,
            conversationId: input.conversationId,
            convSeq: up.item.convSeq,
            pts,
            priority: "high_approval",
            summary: m.promptPreview,
          };
          return {
            result: { applied: true },
            events: this.eventsForUpsert(up.convSummary, up.item),
            pushes: up.convSummary.muted
              ? []
              : [{ signal: push, targetInteractionId: String(interactionUid) }],
          };
        }

        if (m.kind === "interaction_applied") {
          const ix = this.db
            .prepare(
              "SELECT interaction_uid, interaction_kind, selected_option_id, selected_decision_effect, cancelled_at_ms FROM interactions WHERE attempt_id = ? AND item_id = ?",
            )
            .get(input.runAttemptId, m.itemId) as
            | {
                interaction_uid: number;
                interaction_kind: string;
                selected_option_id: string | null;
                selected_decision_effect: PermissionOptionEffect | null;
                cancelled_at_ms: number | null;
              }
            | undefined;
          if (!ix || ix.selected_option_id === null || ix.cancelled_at_ms !== null) {
            return { result: { applied: false }, events: [] };
          }
          const ixUid = Number(ix.interaction_uid);
          this.db
            .prepare(
              "UPDATE interactions SET provider_applied_at_ms = ? WHERE interaction_uid = ?",
            )
            .run(input.nowMs, ixUid);

          const otherPending = this.db
            .prepare(
              `SELECT 1 AS ok FROM interactions
               WHERE attempt_id = ?
                 AND selected_option_id IS NULL
                 AND cancelled_at_ms IS NULL
                 AND provider_applied_at_ms IS NULL
               LIMIT 1`,
            )
            .get(input.runAttemptId);
          const nextAttemptStatus: AttemptStatus =
            curStatus === "cancelling"
              ? "cancelling"
              : otherPending !== undefined
                ? "waiting_interaction"
                : "running";
          const impliesRisk =
            ix.interaction_kind === "approval" &&
            doesDecisionImplySideEffectRisk(ix.selected_decision_effect);
          this.db
            .prepare(
              `UPDATE run_attempts
               SET status = ?,
                   side_effect_may_have_started = CASE WHEN ? = 1 THEN 1 ELSE side_effect_may_have_started END
               WHERE attempt_id = ?`,
            )
            .run(nextAttemptStatus, impliesRisk ? 1 : 0, input.runAttemptId);
          const up = this.projectInteractionCardInternal(
            ixUid,
            false,
            input.nowMs,
            pts,
          );
          return {
            result: { applied: true },
            events: this.eventsForUpsert(up.convSummary, up.item),
          };
        }

        // `turn_finished`:
        const attemptMeta = this.db
          .prepare(
            `SELECT a.side_effect_may_have_started, p.capabilities_json
             FROM run_attempts a
             JOIN provider_instances p ON p.provider_instance_id = a.provider_instance_id
             WHERE a.attempt_id = ?`,
          )
          .get(input.runAttemptId) as {
          side_effect_may_have_started: number;
          capabilities_json: string;
        };
        const dispatchedApproval = this.hasDispatchedApprovalDecisionInternal(input.runAttemptId);
        if (dispatchedApproval) {
          this.db
            .prepare(
              "UPDATE run_attempts SET side_effect_may_have_started = 1 WHERE attempt_id = ?",
            )
            .run(input.runAttemptId);
        }
        const sideEffectStarted =
          Number(attemptMeta.side_effect_may_have_started) === 1 || dispatchedApproval;
        const stopIntentRecorded =
          curStatus === "cancelling" ||
          Number(row.pending_interrupt ?? 0) === 1 ||
          (row.stop_requested_at_ms !== null && row.stop_requested_at_ms !== undefined);
        const caps = JSON.parse(attemptMeta.capabilities_json) as ProviderCapabilities;
        const reserveForHandoff =
          m.outcome === "failed" &&
          !sideEffectStarted &&
          !stopIntentRecorded &&
          ["usage_limit", "auth_required"].includes(m.failureReason ?? "") &&
          caps.supportsProviderSwitchingViaHandoff;

        this.db
          .prepare(
            "UPDATE run_attempts SET status = ?, failure_reason = ?, incident_resolved_at_ms = NULL, settled_at_ms = ? WHERE attempt_id = ?",
          )
          .run(m.outcome, m.failureReason ?? null, input.nowMs, input.runAttemptId);
        if (reserveForHandoff) {
          this.db
            .prepare(
              `UPDATE runs
               SET queue_state = 'awaiting_handoff',
                   handoff_reserved_attempt_id = ?,
                   handoff_expires_at_ms = ?,
                   handoff_generation = handoff_generation + 1
               WHERE run_id = ?`,
            )
            .run(
              input.runAttemptId,
              input.nowMs + PROTOCOL_LIMITS.HANDOFF_RESERVATION_TTL_MS,
              input.runId,
            );
        }
        // Cancel any still-queued respond effects on settlement
        this.db
          .prepare(
            "UPDATE effect_outbox SET status = 'cancelled_before_dispatch' WHERE run_attempt_id = ? AND status = 'queued'",
          )
          .run(input.runAttemptId);
        const cardEvents = this.reprojectOpenInteractionsForAttemptInternal(
          input.runAttemptId,
          input.nowMs,
          pts,
        );
        const countsAsUnread = m.outcome === "completed" || m.outcome === "failed";
        const projectedRunStatus: RunStatus = reserveForHandoff ? "awaiting_handoff" : m.outcome;
        const up = this.upsertTimelineItemInternal({
          conversationId: input.conversationId,
          itemId: String(row.assistant_item_id),
          runId: input.runId,
          runAttemptId: input.runAttemptId,
          countsAsUnread,
          payload: {
            kind: "assistant_message",
            runId: input.runId,
            attemptId: input.runAttemptId,
            status: projectedRunStatus,
            ...(m.failureReason ? { errorCode: m.failureReason } : {}),
            textPreview: m.textPreview,
          },
          nowMs: input.nowMs,
          pts,
        });
        this.promoteNextQueuedRunIfIdle(input.conversationId, input.nowMs);
        const summary = this.buildSummaryView(input.conversationId);
        const events = [...cardEvents, ...this.eventsForUpsert(summary, up.item)];
        const pushes =
          !summary.muted && countsAsUnread
            ? [
                {
                  signal: {
                    pushId: `push:${this.agentId}:${pts}`,
                    accountId: this.accountId,
                    agentId: this.agentId,
                    conversationId: input.conversationId,
                    convSeq: up.item.convSeq,
                    pts,
                    priority:
                      m.outcome === "failed"
                        ? ("high_failure" as const)
                        : ("normal_completion" as const),
                    summary: m.textPreview,
                    eventUpdatedAtMs: input.nowMs,
                  },
                },
              ]
            : [];
        return { result: { applied: true }, events, pushes };
      },
    );

    if (reportRes.applied && input.mutation.kind === "turn_finished") {
      this.flushOutdatedInteractionProjectionsChunked(
        [input.runAttemptId],
        input.conversationId,
        input.nowMs,
        `finish_post:${input.reportId}:${input.runAttemptId}`,
      );
    }
    return reportRes;
  }

  private promoteNextQueuedRunIfIdle(conversationId: string, nowMs: number): void {
    if (this.isConversationQueueHeld(conversationId)) return;
    if (this.hasOtherActiveOrReservedSlot(conversationId)) return;

    const nextQueued = this.db
      .prepare(
        "SELECT run_id FROM runs WHERE conversation_id = ? AND queue_state = 'queued' ORDER BY ordinal ASC LIMIT 1",
      )
      .get(conversationId) as { run_id: string } | undefined;
    if (nextQueued) {
      const conv = this.db
        .prepare(
          "SELECT default_provider_instance_id, default_native_thread_ref FROM conversations WHERE conversation_id = ?",
        )
        .get(conversationId) as {
        default_provider_instance_id: string;
        default_native_thread_ref: string;
      };
      this.spawnAttemptAndStartEffectInternal({
        conversationId,
        runId: nextQueued.run_id,
        attemptNo: 1,
        providerInstanceId: conv.default_provider_instance_id,
        nativeThreadRef: conv.default_native_thread_ref,
        nowMs,
      });
    }
  }

  private eventsForUpsert(
    summary: ConversationSummaryView,
    item: TimelineItemView,
  ): PtsDomainEvent[] {
    if (summary.syncMode === "digest_only" || summary.folder === "automation") {
      return [
        {
          eventKind: "conv_upsert",
          conversationId: summary.conversationId,
          targetId: summary.conversationId,
          summary,
        },
      ];
    }
    return [
      {
        eventKind: "item_upsert",
        conversationId: summary.conversationId,
        targetId: item.itemId,
        item,
      },
      {
        eventKind: "conv_upsert",
        conversationId: summary.conversationId,
        targetId: summary.conversationId,
        summary,
      },
    ];
  }

  stepEffectWorker(laneFilter?: EffectLane, nowMs = Date.now()): OutboxEffectRecord | null {
    this.assertAuthorityLeaseValid(nowMs);
    const holdRow = this.db
      .prepare("SELECT disaster_recovery_hold FROM sync_state WHERE singleton_id = 1")
      .get() as { disaster_recovery_hold: number };
    if (Number(holdRow.disaster_recovery_hold) === 1) {
      return null;
    }

    const baseSql = `
      SELECT e.*, a.run_id, a.provider_instance_id, a.native_thread_ref, a.execution_key AS turn_execution_key, a.status AS attempt_status, r.conversation_id
      FROM effect_outbox e
      JOIN run_attempts a ON a.attempt_id = e.run_attempt_id
      JOIN runs r ON r.run_id = a.run_id
      WHERE e.status = 'queued'
    `;
    const candidates = (
      laneFilter
        ? this.db.prepare(`${baseSql} AND e.lane = ? ORDER BY e.effect_id ASC`).all(laneFilter)
        : this.db
            .prepare(
              `${baseSql} ORDER BY CASE e.lane WHEN 'control' THEN 0 WHEN 'turns' THEN 1 ELSE 2 END, e.effect_id ASC`,
            )
            .all()
    ) as Record<string, unknown>[];

    // v3.5 P0 Fix (Probe 02): Only claim effects whose bound `provider_instance_id` is registered in memory!
    // Never dispatch an effect bound to instance `A` onto `defaultProvider`!
    const row = candidates.find((c) =>
      this.providersByInstance.has(String(c.provider_instance_id)),
    );
    if (!row) return null;

    const effectId = Number(row.effect_id);
    const effectType = String(row.effect_type) as OutboxEffectRecord["effectType"];
    const effectKey = String(row.effect_key);
    const runAttemptId = String(row.run_attempt_id);
    const runId = String(row.run_id);
    const conversationId = String(row.conversation_id);
    const providerInstanceId = String(row.provider_instance_id);
    const nativeThreadRef = String(row.native_thread_ref);
    const turnExecutionKey = String(row.turn_execution_key);
    const payload = JSON.parse(String(row.payload_json)) as Record<string, unknown>;
    const adapter = this.getRegisteredAdapter(providerInstanceId)!;

    // Atomic dispatch-ownership claim transaction (T36, T42 & Probe 01):
    let retiredInsteadOfStarted = false;
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const freshAttempt = this.db
        .prepare("SELECT status FROM run_attempts WHERE attempt_id = ?")
        .get(runAttemptId) as { status: AttemptStatus };
      if (
        effectType === "provider.interaction.respond" &&
        !["running", "waiting_interaction"].includes(freshAttempt.status)
      ) {
        // Attempt already moved to `cancelling` or terminal -> atomically mark `cancelled_before_dispatch` with ZERO dispatch! (T42)
        this.db
          .prepare(
            "UPDATE effect_outbox SET status = 'cancelled_before_dispatch' WHERE effect_id = ? AND status = 'queued'",
          )
          .run(effectId);
        retiredInsteadOfStarted = true;
      } else {
        const claimUpd = this.db
          .prepare(
            "UPDATE effect_outbox SET status = 'started', claimed_at_ms = ? WHERE effect_id = ? AND status = 'queued'",
          )
          .run(nowMs, effectId);
        if (Number(claimUpd.changes) !== 1) {
          retiredInsteadOfStarted = true;
        } else if (effectType === "provider.turn.start") {
          this.db
            .prepare(
              "UPDATE run_attempts SET status = CASE WHEN status = 'pending_dispatch' THEN 'starting' ELSE status END WHERE attempt_id = ?",
            )
            .run(runAttemptId);
        } else if (effectType === "provider.interaction.respond") {
          // Consult frozen `selected_decision_effect` SSOT (zero string guessing!):
          const ixDecision = this.db
            .prepare(
              `SELECT interaction_kind, selected_decision_effect
               FROM interactions
               WHERE respond_effect_id = ?`,
            )
            .get(effectId) as
            | {
                interaction_kind: string;
                selected_decision_effect: PermissionOptionEffect | null;
              }
            | undefined;
          if (
            ixDecision &&
            ixDecision.interaction_kind === "approval" &&
            doesDecisionImplySideEffectRisk(ixDecision.selected_decision_effect)
          ) {
            this.db
              .prepare(
                "UPDATE run_attempts SET side_effect_may_have_started = 1 WHERE attempt_id = ?",
              )
              .run(runAttemptId);
          }
        }
      }
      this.db.exec("COMMIT");
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }

    if (retiredInsteadOfStarted) {
      return this.stepEffectWorker(laneFilter, nowMs);
    }

    if (effectType === "provider.turn.start") {
      adapter.startTurn({
        executionKey: turnExecutionKey,
        nativeThreadRef,
        runId,
        runAttemptId,
        prompt: String(payload.prompt ?? ""),
      });
    } else if (effectType === "provider.turn.interrupt") {
      adapter.interruptTurn({
        nativeThreadRef,
        runId,
        runAttemptId,
        cancelledInteractionIds:
          (payload.cancelledInteractionIds as readonly string[] | undefined) ?? [],
      });
    } else if (effectType === "provider.interaction.respond") {
      adapter.applyDecision({
        nativeThreadRef,
        runId,
        interactionId: String(payload.interactionId ?? ""),
        optionId: String(payload.optionId ?? ""),
      });
    }

    this.db
      .prepare("UPDATE effect_outbox SET status = 'completed' WHERE effect_id = ?")
      .run(effectId);

    return {
      effectId,
      effectKey,
      runAttemptId,
      runId,
      conversationId,
      lane: row.lane as EffectLane,
      policy: row.policy as OutboxEffectRecord["policy"],
      effectType,
      payloadJson: String(row.payload_json),
      status: "completed",
    };
  }

  simulateProviderStartThenCrashBeforeCommit(nowMs = Date.now()): void {
    this.assertAuthorityLeaseValid(nowMs);
    const row = this.db
      .prepare(
        `SELECT e.*, a.run_id, a.provider_instance_id, a.native_thread_ref, a.execution_key AS turn_execution_key
         FROM effect_outbox e
         JOIN run_attempts a ON a.attempt_id = e.run_attempt_id
         WHERE e.status = 'queued' AND e.effect_type = 'provider.turn.start'
         ORDER BY e.effect_id ASC LIMIT 1`,
      )
      .get() as Record<string, unknown> | undefined;
    if (!row) throw new Error("No queued start effect");
    const attemptId = String(row.run_attempt_id);
    const adapter = this.getRegisteredAdapter(String(row.provider_instance_id));
    if (!adapter) {
      throw new ProtocolInvariantError(
        "PROVIDER_INSTANCE_NOT_REGISTERED",
        `Provider instance ${String(row.provider_instance_id)} is not registered`,
      );
    }
    this.db.exec("BEGIN IMMEDIATE");
    this.db
      .prepare("UPDATE effect_outbox SET status = 'started', claimed_at_ms = ? WHERE effect_id = ?")
      .run(nowMs, Number(row.effect_id));
    this.db
      .prepare("UPDATE run_attempts SET status = 'running' WHERE attempt_id = ?")
      .run(attemptId);
    this.db.exec("COMMIT");

    const payload = JSON.parse(String(row.payload_json)) as Record<string, string>;
    adapter.startTurn({
      executionKey: String(row.turn_execution_key),
      nativeThreadRef: String(row.native_thread_ref),
      runId: String(row.run_id),
      runAttemptId: attemptId,
      prompt: payload.prompt!,
    });
  }

  private cancelPendingInteractionCardsChunked(
    attemptId: string,
    conversationId: string,
    nowMs: number,
    recoveryPrefix: string,
  ): void {
    let chunkIdx = 0;
    while (true) {
      const actionable = this.db
        .prepare(
          `SELECT i.interaction_uid, LENGTH(CAST(t.payload_json AS BLOB)) AS payload_bytes
           FROM interactions i
           JOIN timeline_items t ON t.conversation_id = ? AND t.item_id = i.item_id
           LEFT JOIN effect_outbox e ON e.effect_id = i.respond_effect_id
           WHERE i.attempt_id = ?
             AND i.provider_applied_at_ms IS NULL
             AND i.cancelled_at_ms IS NULL
             AND (i.selected_option_id IS NULL OR e.status = 'queued')`,
        )
        .all(conversationId, attemptId) as { interaction_uid: number; payload_bytes: number }[];

      const estimatedRemainingBytes = actionable.reduce(
        (sum, r) => sum + Number(r.payload_bytes) + 380,
        0,
      );
      if (estimatedRemainingBytes <= PROTOCOL_LIMITS.RECOVERY_FINAL_TX_CARD_RESERVE_BYTES) {
        break;
      }

      const chunk: { interaction_uid: number; payload_bytes: number }[] = [];
      let chunkEstimatedBytes = 900;
      for (const r of actionable) {
        const itemWireEst = Number(r.payload_bytes) + 380;
        if (
          chunk.length > 0 &&
          chunkEstimatedBytes + itemWireEst > PROTOCOL_LIMITS.RECOVERY_CHUNK_MAX_BYTES
        ) {
          break;
        }
        chunk.push(r);
        chunkEstimatedBytes += itemWireEst;
      }

      chunkIdx += 1;
      this.withEventSinkTx(
        `agent:${this.agentId}`,
        `${recoveryPrefix}:card_chunk:${chunkIdx}`,
        nowMs,
        (allocPts) => {
          const pts = allocPts();
          const events: PtsDomainEvent[] = [];
          for (const c of chunk) {
            const uid = Number(c.interaction_uid);
            this.db
              .prepare(
                `UPDATE effect_outbox SET status = 'cancelled_before_dispatch'
                 WHERE effect_id = (SELECT respond_effect_id FROM interactions WHERE interaction_uid = ?)
                   AND status = 'queued'`,
              )
              .run(uid);
            this.db
              .prepare("UPDATE interactions SET cancelled_at_ms = ? WHERE interaction_uid = ?")
              .run(nowMs, uid);
            const up = this.projectInteractionCardInternal(uid, false, nowMs, pts);
            events.push({
              eventKind: "item_upsert",
              conversationId,
              targetId: up.item.itemId,
              item: up.item,
            });
          }
          events.push({
            eventKind: "conv_upsert",
            conversationId,
            targetId: conversationId,
            summary: this.buildSummaryView(conversationId),
          });
          return { result: true, events };
        },
      );
    }
  }

  private reconcileSingleAttemptAfterCrash(input: {
    effectId: number | null;
    attemptId: string;
    nowMs: number;
  }): void {
    const { effectId, attemptId, nowMs } = input;
    const metaRow = this.db
      .prepare(
        `SELECT a.*, r.conversation_id, r.assistant_item_id, r.crash_recovery_count
         FROM run_attempts a
         JOIN runs r ON r.run_id = a.run_id
         WHERE a.attempt_id = ?`,
      )
      .get(attemptId) as Record<string, unknown>;

    if (
      ["completed", "failed", "interrupted", "unknown", "needs_user_confirmation"].includes(
        String(metaRow.status),
      )
    ) {
      if (effectId !== null) {
        this.db
          .prepare(
            "UPDATE effect_outbox SET status = 'retired' WHERE effect_id = ? AND status IN ('started', 'reconciling')",
          )
          .run(effectId);
      }
      return;
    }

    const runId = String(metaRow.run_id);
    const convId = String(metaRow.conversation_id);
    const providerInstanceId = String(metaRow.provider_instance_id);
    const nativeThreadRef = String(metaRow.native_thread_ref);
    const turnExecutionKey = String(metaRow.execution_key);

    // v3.5 P0 Fix (Probe 03): Never inspect an unregistered `providerInstanceId` against `defaultProvider`!
    // Leave the attempt safely suspended until the exact bound `providerInstanceId` is registered.
    const adapter = this.getRegisteredAdapter(providerInstanceId);
    if (!adapter) {
      if (effectId !== null) {
        this.db
          .prepare("UPDATE effect_outbox SET status = 'reconciling' WHERE effect_id = ?")
          .run(effectId);
      }
      return;
    }

    this.db.exec("BEGIN IMMEDIATE");
    try {
      if (effectId !== null) {
        this.db
          .prepare("UPDATE effect_outbox SET status = 'reconciling' WHERE effect_id = ?")
          .run(effectId);
      }
      const curAttempt = this.db
        .prepare("SELECT reconciling_marked FROM run_attempts WHERE attempt_id = ?")
        .get(attemptId) as { reconciling_marked: number };
      if (Number(curAttempt.reconciling_marked) === 0) {
        this.db
          .prepare("UPDATE run_attempts SET reconciling_marked = 1 WHERE attempt_id = ?")
          .run(attemptId);
        this.db
          .prepare(
            "UPDATE runs SET crash_recovery_count = crash_recovery_count + 1 WHERE run_id = ?",
          )
          .run(runId);
      }
      this.db.exec("COMMIT");
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }

    if (this.crashDuringRecoveryAfterReconcilingMark) {
      throw new Error("SIMULATED_SECOND_CRASH_DURING_RECOVERY_RECONCILING");
    }

    const counters = this.db
      .prepare(
        `SELECT r.crash_recovery_count, a.reconciliation_attempt_count
         FROM run_attempts a
         JOIN runs r ON r.run_id = a.run_id
         WHERE a.attempt_id = ?`,
      )
      .get(attemptId) as { crash_recovery_count: number; reconciliation_attempt_count: number };

    const execCrashCount = Number(counters.crash_recovery_count);
    const prevReconTries = Number(counters.reconciliation_attempt_count);
    const exceededExecCrashCap = execCrashCount >= PROTOCOL_LIMITS.MAX_CRASH_RECOVERIES_PER_RUN;
    const exceededReconLoopCap =
      prevReconTries >= PROTOCOL_LIMITS.MAX_RECONCILIATION_ATTEMPTS_PER_RUN;

    // Route crash inspection strictly to the attempt's immutable `providerInstanceId`! (T45 & Probe 03)
    let inspection: NativeProviderTurnInspection;
    if (exceededExecCrashCap) {
      inspection = { status: "failed" };
    } else if (exceededReconLoopCap) {
      inspection = { status: "unknown" };
    } else {
      this.db
        .prepare(
          "UPDATE run_attempts SET reconciliation_attempt_count = reconciliation_attempt_count + 1 WHERE attempt_id = ?",
        )
        .run(attemptId);
      inspection = adapter.inspectTurnAfterCrash({
        executionKey: turnExecutionKey,
        nativeThreadRef,
        runId,
        runAttemptId: attemptId,
      });
    }

    const recoveryPrefix =
      effectId !== null ? `recovery:eff:${effectId}:${attemptId}` : `recovery:orphan:${attemptId}`;

    this.withEventSinkTx(
      `agent:${this.agentId}`,
      `${recoveryPrefix}:settle`,
      nowMs,
      (allocPts) => {
        if (effectId !== null) {
          this.db
            .prepare("UPDATE effect_outbox SET status = 'retired' WHERE effect_id = ?")
            .run(effectId);
        }
        // Fact-preserving atomic retirement inside `:settle` TX (Probe 01 & v3.8 Probe C):
        this.db
          .prepare(
            "UPDATE effect_outbox SET status = 'cancelled_before_dispatch' WHERE run_attempt_id = ? AND status = 'queued'",
          )
          .run(attemptId);
        this.db
          .prepare(
            "UPDATE effect_outbox SET status = 'retired' WHERE run_attempt_id = ? AND status IN ('started', 'reconciling')",
          )
          .run(attemptId);

        const freshAttempt = this.db
          .prepare("SELECT status FROM run_attempts WHERE attempt_id = ?")
          .get(attemptId) as { status: AttemptStatus };
        if (
          ["completed", "failed", "interrupted", "unknown", "needs_user_confirmation"].includes(
            freshAttempt.status,
          )
        ) {
          return { result: true, events: [] };
        }

        const pts = allocPts();

        if (exceededExecCrashCap) {
          // Setting `failure_reason = 'CRASH_LOOP_ABORTED'` with `incident_resolved_at_ms = NULL` automatically causes `isConversationQueueHeld` to derive `true`!
          this.db
            .prepare(
              "UPDATE run_attempts SET status = 'failed', failure_reason = 'CRASH_LOOP_ABORTED', incident_resolved_at_ms = NULL, settled_at_ms = ? WHERE attempt_id = ?",
            )
            .run(nowMs, attemptId);
          const cardEvents = this.reprojectOpenInteractionsForAttemptInternal(attemptId, nowMs, pts);
          const up = this.upsertTimelineItemInternal({
            conversationId: convId,
            itemId: String(metaRow.assistant_item_id),
            runId,
            runAttemptId: attemptId,
            countsAsUnread: true,
            payload: {
              kind: "assistant_message",
              runId,
              attemptId,
              status: "failed",
              errorCode: "CRASH_LOOP_ABORTED",
              textPreview: "[同一任务连续执行崩溃达到 3 次上限，已自动熔断并暂停后续队列]",
            },
            nowMs,
            pts,
          });
          return {
            result: true,
            events: [
              ...cardEvents,
              ...this.eventsForUpsert(this.buildSummaryView(convId), up.item),
            ],
          };
        }

        if (inspection.status === "completed") {
          this.db
            .prepare(
              "UPDATE run_attempts SET status = 'completed', settled_at_ms = ? WHERE attempt_id = ?",
            )
            .run(nowMs, attemptId);
          const cardEvents = this.reprojectOpenInteractionsForAttemptInternal(attemptId, nowMs, pts);
          const up = this.upsertTimelineItemInternal({
            conversationId: convId,
            itemId: String(metaRow.assistant_item_id),
            runId,
            runAttemptId: attemptId,
            countsAsUnread: true,
            payload: {
              kind: "assistant_message",
              runId,
              attemptId,
              status: "completed",
              textPreview: inspection.resultText ?? "",
            },
            nowMs,
            pts,
          });
          this.promoteNextQueuedRunIfIdle(convId, nowMs);
          return {
            result: true,
            events: [
              ...cardEvents,
              ...this.eventsForUpsert(this.buildSummaryView(convId), up.item),
            ],
          };
        }

        // Setting `status = 'unknown'` with `incident_resolved_at_ms = NULL` automatically causes `isConversationQueueHeld(convId)` to derive `true`! (Probe 06)
        this.db
          .prepare(
            "UPDATE run_attempts SET status = 'unknown', failure_reason = ?, incident_resolved_at_ms = NULL, settled_at_ms = ? WHERE attempt_id = ?",
          )
          .run(exceededReconLoopCap ? "RECONCILIATION_LOOP_ABORTED" : null, nowMs, attemptId);
        const cardEvents = this.reprojectOpenInteractionsForAttemptInternal(attemptId, nowMs, pts);
        const up = this.upsertTimelineItemInternal({
          conversationId: convId,
          itemId: String(metaRow.assistant_item_id),
          runId,
          runAttemptId: attemptId,
          countsAsUnread: true,
          payload: {
            kind: "assistant_message",
            runId,
            attemptId,
            status: "unknown",
            ...(exceededReconLoopCap ? { errorCode: "RECONCILIATION_LOOP_ABORTED" } : {}),
            textPreview: exceededReconLoopCap
              ? "[恢复核对连续崩溃 3 次，已熔断对账并置为结果未知，后续队列已暂停]"
              : "[执行进程异常重启，结果无法自动确认，后续排队任务已暂停，请核对后决定]",
          },
          nowMs,
          pts,
        });
        return {
          result: true,
          events: [
            ...cardEvents,
            ...this.eventsForUpsert(this.buildSummaryView(convId), up.item),
          ],
        };
      },
    );

    this.flushOutdatedInteractionProjectionsChunked([attemptId], convId, nowMs, recoveryPrefix);
  }

  recoverAfterProcessLoss(nowMs: number): void {
    this.assertAuthorityLeaseValid(nowMs);
    this.flushPendingPublications(nowMs);

    const inFlightEffects = this.db
      .prepare(
        "SELECT effect_id, run_attempt_id FROM effect_outbox WHERE policy = 'process_bound' AND status IN ('started', 'reconciling') ORDER BY effect_id ASC",
      )
      .all() as { effect_id: number; run_attempt_id: string }[];

    for (const eff of inFlightEffects) {
      this.reconcileSingleAttemptAfterCrash({
        effectId: Number(eff.effect_id),
        attemptId: eff.run_attempt_id,
        nowMs,
      });
    }

    const orphanAttempts = this.db
      .prepare(
        "SELECT attempt_id FROM run_attempts WHERE status IN ('starting', 'running', 'waiting_interaction', 'cancelling')",
      )
      .all() as { attempt_id: string }[];
    for (const oa of orphanAttempts) {
      this.reconcileSingleAttemptAfterCrash({
        effectId: null,
        attemptId: oa.attempt_id,
        nowMs,
      });
    }

    // Resume any interrupted post-commit chunked queue-recovery operations (`<= 24KiB` batches, v4.9 Probe B):
    const drainingRecoveries = this.db
      .prepare(
        "SELECT command_id FROM queue_recovery_operations WHERE status = 'draining' ORDER BY created_at_ms ASC, command_id ASC",
      )
      .all() as { command_id: string }[];
    for (const drOp of drainingRecoveries) {
      this.drainQueueRecoveryOperation(drOp.command_id, nowMs);
    }

    // Resume any interrupted post-commit view-projection drains (>22KiB card batches, v3.8 Probe C):
    const attemptsWithInteractions = this.db
      .prepare(
        `SELECT DISTINCT i.attempt_id, r.conversation_id
         FROM interactions i
         JOIN run_attempts a ON a.attempt_id = i.attempt_id
         JOIN runs r ON r.run_id = a.run_id`,
      )
      .all() as { attempt_id: string; conversation_id: string }[];
    for (const ai of attemptsWithInteractions) {
      if (
        (
          this.db
            .prepare("SELECT interaction_uid FROM interactions WHERE attempt_id = ?")
            .all(ai.attempt_id) as { interaction_uid: number }[]
        ).some((x) => this.isInteractionProjectionOutdatedInternal(Number(x.interaction_uid)))
      ) {
        this.flushOutdatedInteractionProjectionsChunked(
          [ai.attempt_id],
          ai.conversation_id,
          nowMs,
          `recovery:proj_drain:${ai.attempt_id}`,
        );
      }
    }
  }

  enforceEarlyStopGraceTimeout(
    nowMs: number,
    graceMs: number = PROTOCOL_LIMITS.EARLY_STOP_GRACE_MS,
  ): number {
    const stuck = this.db
      .prepare(
        `SELECT a.attempt_id, a.run_id, a.provider_instance_id, a.native_thread_ref, a.pending_interrupt_at_ms,
                r.conversation_id, r.assistant_item_id
         FROM run_attempts a
         JOIN runs r ON r.run_id = a.run_id
         WHERE a.pending_interrupt = 1 AND a.provider_turn_started = 0 AND a.status = 'cancelling'`,
      )
      .all() as {
      attempt_id: string;
      run_id: string;
      provider_instance_id: string;
      native_thread_ref: string;
      pending_interrupt_at_ms: number;
      conversation_id: string;
      assistant_item_id: string;
    }[];
    let handled = 0;
    for (const r of stuck) {
      if (nowMs - Number(r.pending_interrupt_at_ms) < graceMs) {
        continue;
      }
      handled += 1;
      const adapter = this.getRegisteredAdapter(r.provider_instance_id);
      let abortRes: AbortStartingTurnResult;
      if (!adapter) {
        abortRes = { outcome: "unknown" };
      } else {
        try {
          abortRes = adapter.abortStartingTurn({
            nativeThreadRef: r.native_thread_ref,
            runId: r.run_id,
            runAttemptId: r.attempt_id,
            reason: "early_stop_timeout",
          });
        } catch {
          abortRes = { outcome: "unknown" };
        }
      }

      this.withEventSinkTx(
        `agent:${this.agentId}`,
        `early_stop_timeout:${r.attempt_id}`,
        nowMs,
        (allocPts) => {
          const cur = this.db
            .prepare(
              "SELECT status, pending_interrupt, provider_turn_started FROM run_attempts WHERE attempt_id = ?",
            )
            .get(r.attempt_id) as
            | { status: string; pending_interrupt: number; provider_turn_started: number }
            | undefined;
          if (
            !cur ||
            cur.status !== "cancelling" ||
            Number(cur.pending_interrupt) !== 1 ||
            Number(cur.provider_turn_started) !== 0
          ) {
            return { result: false, events: [] };
          }
          const pts = allocPts();
          if (abortRes.outcome === "terminated") {
            this.db
              .prepare(
                "UPDATE run_attempts SET status = 'interrupted', pending_interrupt = 0, settled_at_ms = ? WHERE attempt_id = ?",
              )
              .run(nowMs, r.attempt_id);
            const up = this.upsertTimelineItemInternal({
              conversationId: r.conversation_id,
              itemId: r.assistant_item_id,
              runId: r.run_id,
              runAttemptId: r.attempt_id,
              countsAsUnread: false,
              payload: {
                kind: "assistant_message",
                runId: r.run_id,
                attemptId: r.attempt_id,
                status: "interrupted",
                textPreview: "[启动超时已确认终止]",
              },
              nowMs,
              pts,
            });
            this.promoteNextQueuedRunIfIdle(r.conversation_id, nowMs);
            return {
              result: true,
              events: this.eventsForUpsert(this.buildSummaryView(r.conversation_id), up.item),
            };
          }

          if (abortRes.outcome === "already_completed") {
            this.db
              .prepare(
                "UPDATE run_attempts SET status = 'completed', pending_interrupt = 0, settled_at_ms = ? WHERE attempt_id = ?",
              )
              .run(nowMs, r.attempt_id);
            const up = this.upsertTimelineItemInternal({
              conversationId: r.conversation_id,
              itemId: r.assistant_item_id,
              runId: r.run_id,
              runAttemptId: r.attempt_id,
              countsAsUnread: true,
              payload: {
                kind: "assistant_message",
                runId: r.run_id,
                attemptId: r.attempt_id,
                status: "completed",
                textPreview: abortRes.resultText ?? "",
              },
              nowMs,
              pts,
            });
            this.promoteNextQueuedRunIfIdle(r.conversation_id, nowMs);
            return {
              result: true,
              events: this.eventsForUpsert(this.buildSummaryView(r.conversation_id), up.item),
            };
          }

          // Setting `status = 'unknown'` with `incident_resolved_at_ms = NULL` automatically holds conversation queue via `isConversationQueueHeld`!
          this.db
            .prepare(
              "UPDATE run_attempts SET status = 'unknown', pending_interrupt = 0, failure_reason = 'EARLY_STOP_ABORT_UNCONFIRMED', incident_resolved_at_ms = NULL, settled_at_ms = ? WHERE attempt_id = ?",
            )
            .run(nowMs, r.attempt_id);
          const up = this.upsertTimelineItemInternal({
            conversationId: r.conversation_id,
            itemId: r.assistant_item_id,
            runId: r.run_id,
            runAttemptId: r.attempt_id,
            countsAsUnread: true,
            payload: {
              kind: "assistant_message",
              runId: r.run_id,
              attemptId: r.attempt_id,
              status: "unknown",
              errorCode: "EARLY_STOP_ABORT_UNCONFIRMED",
              textPreview: "[启动超时且无法确认后台进程已终止，后续排队任务已暂停]",
            },
            nowMs,
            pts,
          });
          return {
            result: true,
            events: this.eventsForUpsert(this.buildSummaryView(r.conversation_id), up.item),
          };
        },
      );
    }
    return handled;
  }

  getRetryableIncident(runId: string): {
    runId: string;
    attemptId: string;
    attemptNo: number;
    status: AttemptStatus;
  } | null {
    const row = this.db
      .prepare(
        `SELECT r.run_id, a.attempt_id, a.attempt_no, a.status, a.incident_resolved_at_ms
         FROM runs r
         JOIN run_attempts a ON a.attempt_id = r.latest_attempt_id
         WHERE r.run_id = ?`,
      )
      .get(runId) as
      | {
          run_id: string;
          attempt_id: string;
          attempt_no: number;
          status: AttemptStatus;
          incident_resolved_at_ms: number | null;
        }
      | undefined;
    if (
      !row ||
      row.incident_resolved_at_ms !== null ||
      !["unknown", "needs_user_confirmation"].includes(row.status)
    ) {
      return null;
    }
    return {
      runId: row.run_id,
      attemptId: row.attempt_id,
      attemptNo: Number(row.attempt_no),
      status: row.status,
    };
  }

  retryUnknownRun(input: {
    principalId: string;
    commandId: string;
    conversationId: string;
    runId: string;
    expectedAttemptId: string;
    nowMs: number;
  }): { runAttemptId: string } {
    if (typeof input.expectedAttemptId !== "string" || input.expectedAttemptId.length === 0) {
      throw new ProtocolInvariantError(
        "RETRY_TARGET_BINDING_REQUIRED",
        "retryUnknownRun requires mandatory expectedAttemptId binding the observed unknown/frozen attempt",
      );
    }
    assertRoutingIdentifierBounds("commandId", input.commandId);
    assertRoutingIdentifierBounds("conversationId", input.conversationId);
    assertRoutingIdentifierBounds("runId", input.runId, PROTOCOL_LIMITS.MAX_RUN_ID_BYTES);
    const payloadSha = computeCommandPayloadSha256({
      kind: "retryUnknownRun",
      conversationId: input.conversationId,
      runId: input.runId,
      expectedAttemptId: input.expectedAttemptId,
    });
    let supersededAttemptId: string | null = null;

    const retryRes = this.withEventSinkTx(
      input.principalId,
      input.commandId,
      input.nowMs,
      (allocPts) => {
        const prev = this.db
          .prepare(
            `SELECT r.assistant_item_id, a.attempt_id, a.attempt_no, a.status, a.incident_resolved_at_ms, a.provider_instance_id, a.native_thread_ref
             FROM runs r
             JOIN run_attempts a ON a.attempt_id = r.latest_attempt_id
             WHERE r.run_id = ? AND r.conversation_id = ?`,
          )
          .get(input.runId, input.conversationId) as Record<string, unknown> | undefined;
        if (!prev) {
          throw new ProtocolInvariantError("RUN_NOT_FOUND", "Run missing");
        }
        if (
          String(prev.attempt_id) !== input.expectedAttemptId ||
          prev.incident_resolved_at_ms !== null
        ) {
          throw new ProtocolInvariantError(
            "RETRY_TARGET_INVALIDATED",
            `Expected retry target '${input.expectedAttemptId}' was already superseded or resolved (latest='${String(prev.attempt_id)}')`,
          );
        }
        if (!["unknown", "needs_user_confirmation"].includes(String(prev.status))) {
          throw new ProtocolInvariantError(
            "RUN_NOT_RETRYABLE",
            "Run is not in unknown or needs_user_confirmation state",
          );
        }
        if (this.hasOtherActiveOrReservedSlot(input.conversationId, input.runId)) {
          throw new ProtocolInvariantError(
            "CONVERSATION_SLOT_BUSY",
            `Conversation ${input.conversationId} already has an active attempt`,
          );
        }
        const pts = allocPts();
        const prevAttemptId = String(prev.attempt_id);
        supersededAttemptId = prevAttemptId;
        // User explicitly acknowledged the `unknown / needs_user_confirmation` attempt by retrying -> mark previous attempt's incident resolved
        this.db
          .prepare(
            "UPDATE run_attempts SET incident_resolved_at_ms = COALESCE(incident_resolved_at_ms, ?) WHERE attempt_id = ?",
          )
          .run(input.nowMs, prevAttemptId);
        // v3.6 Fix 5 (T55): Close any remaining `decision_uncertain` cards on the superseded attempt -> `decision_superseded`!
        const supersededCardEvents = this.reprojectUncertainInteractionsForAttemptsInternal(
          [prevAttemptId],
          input.nowMs,
          pts,
          { trailingItemReserveBytes: PROTOCOL_LIMITS.MAX_INLINE_PAYLOAD_BYTES + 512 },
        );

        const nextAttemptId = this.spawnAttemptAndStartEffectInternal({
          conversationId: input.conversationId,
          runId: input.runId,
          attemptNo: Number(prev.attempt_no) + 1,
          providerInstanceId: String(prev.provider_instance_id),
          nativeThreadRef: String(prev.native_thread_ref),
          nowMs: input.nowMs,
        });

        const up = this.upsertTimelineItemInternal({
          conversationId: input.conversationId,
          itemId: String(prev.assistant_item_id),
          runId: input.runId,
          runAttemptId: nextAttemptId,
          countsAsUnread: false,
          payload: {
            kind: "assistant_message",
            runId: input.runId,
            attemptId: nextAttemptId,
            status: "queued",
            textPreview: "",
          },
          nowMs: input.nowMs,
          pts,
        });
        return {
          result: { runAttemptId: nextAttemptId },
          events: [...supersededCardEvents, ...this.eventsForUpsert(up.convSummary, up.item)],
        };
      },
      payloadSha,
    );

    if (supersededAttemptId !== null) {
      this.flushOutdatedInteractionProjectionsChunked(
        [supersededAttemptId],
        input.conversationId,
        input.nowMs,
        `retry_post:${input.commandId}:${supersededAttemptId}`,
      );
    }
    return retryRes;
  }

  getDifference(input: {
    eventLogId: string | null;
    afterPts: number | null;
    maxBytes?: number;
    hotWindowLimit?: number;
  }): GetDifferenceResponse {
    const maxBytes = input.maxBytes ?? PROTOCOL_LIMITS.MAX_DIFF_BATCH_BYTES;
    if (maxBytes < PROTOCOL_LIMITS.MAX_PTS_BATCH_BYTES) {
      throw new ProtocolInvariantError(
        "INVALID_MAX_BYTES_BUDGET",
        `maxBytes (${maxBytes}) must be >= MAX_PTS_BATCH_BYTES (${PROTOCOL_LIMITS.MAX_PTS_BATCH_BYTES})`,
      );
    }
    const hotLimit = input.hotWindowLimit ?? PROTOCOL_LIMITS.HOT_WINDOW_TOP_CONVERSATIONS;
    const meta = this.syncMeta;

    if (
      input.afterPts === null ||
      input.eventLogId !== meta.eventLogId ||
      input.afterPts < meta.minRetainedPts - 1 ||
      input.afterPts > meta.lastPts
    ) {
      // v3.8 Probes D & G Fix:
      // 1. Constant `O(1)` SQL query count (exactly 4 SQL statements total regardless of 1, 10, 150, or 50,000 conversations!).
      // 2. Wire byte-budget enforcement on `too_long` snapshot (`<= maxBytes`, 65,536B) with exact per-folder continuation `chatListHoles`!
      const topConvsCte = `
        WITH top_primary AS (
          SELECT c.*, p.provider_kind, p.capabilities_json
          FROM conversations c
          JOIN provider_instances p ON p.provider_instance_id = c.default_provider_instance_id
          WHERE c.deleted = 0 AND c.folder = 'primary'
          ORDER BY c.pin_order DESC, c.last_activity_at_ms DESC, c.conversation_id DESC
          LIMIT ?
        ),
        top_automation AS (
          SELECT c.*, p.provider_kind, p.capabilities_json
          FROM conversations c
          JOIN provider_instances p ON p.provider_instance_id = c.default_provider_instance_id
          WHERE c.deleted = 0 AND c.folder = 'automation'
          ORDER BY c.pin_order DESC, c.last_activity_at_ms DESC, c.conversation_id DESC
          LIMIT ?
        ),
        top_archived AS (
          SELECT c.*, p.provider_kind, p.capabilities_json
          FROM conversations c
          JOIN provider_instances p ON p.provider_instance_id = c.default_provider_instance_id
          WHERE c.deleted = 0 AND c.folder = 'archived'
          ORDER BY c.pin_order DESC, c.last_activity_at_ms DESC, c.conversation_id DESC
          LIMIT ?
        ),
        top_convs AS (
          SELECT * FROM top_primary
          UNION ALL
          SELECT * FROM top_automation
          UNION ALL
          SELECT * FROM top_archived
        )
      `;
      const fetchLimit = hotLimit + 1;
      const convRows = this.db
        .prepare(`${topConvsCte} SELECT * FROM top_convs`)
        .all(fetchLimit, fetchLimit, fetchLimit) as Record<string, unknown>[];

      const runRows = this.db
        .prepare(
          `${topConvsCte}
           SELECT r.conversation_id, r.run_id, r.queue_state, r.latest_attempt_id, a.status AS attempt_status
           FROM runs r
           LEFT JOIN run_attempts a ON a.attempt_id = r.latest_attempt_id
           WHERE r.conversation_id IN (SELECT conversation_id FROM top_convs)
             AND (
               r.queue_state IN ('queued', 'awaiting_handoff')
               OR (
                 r.queue_state = 'delegated'
                 AND a.status IN ('pending_dispatch', 'starting', 'running', 'waiting_interaction', 'cancelling')
               )
             )
           ORDER BY r.conversation_id ASC, r.ordinal ASC`,
        )
        .all(fetchLimit, fetchLimit, fetchLimit) as {
        conversation_id: string;
        run_id: string;
        queue_state: RunQueueState;
        latest_attempt_id: string | null;
        attempt_status: AttemptStatus | null;
      }[];

      const heldRows = this.db
        .prepare(
          `${topConvsCte}
           SELECT DISTINCT r.conversation_id
           FROM run_attempts a
           JOIN runs r ON r.run_id = a.run_id
           WHERE r.conversation_id IN (SELECT conversation_id FROM top_convs)
             AND a.incident_resolved_at_ms IS NULL
             AND ${AgentHostRuntime.BLOCKING_ATTEMPT_INCIDENT_SQL.replaceAll("status", "a.status").replaceAll("failure_reason", "a.failure_reason").replaceAll("side_effect_may_have_started", "a.side_effect_may_have_started")}
           UNION
           SELECT DISTINCT conversation_id
           FROM runs
           WHERE conversation_id IN (SELECT conversation_id FROM top_convs)
             AND queue_state = 'needs_user_confirmation_in_queue'
             AND held_incident_resolved_at_ms IS NULL
           UNION
           SELECT DISTINCT conversation_id
           FROM queue_recovery_operations
           WHERE conversation_id IN (SELECT conversation_id FROM top_convs)
             AND status = 'draining'`,
        )
        .all(fetchLimit, fetchLimit, fetchLimit) as { conversation_id: string }[];

      const runsByConv = new Map<
        string,
        { runId: string; attemptId: string | null; derived: RunStatus }[]
      >();
      for (const r of runRows) {
        const derived = deriveRunStatus(r.queue_state, r.attempt_status);
        if (
          ["completed", "interrupted", "failed", "unknown", "needs_user_confirmation"].includes(
            derived,
          )
        ) {
          continue;
        }
        let arr = runsByConv.get(r.conversation_id);
        if (!arr) {
          arr = [];
          runsByConv.set(r.conversation_id, arr);
        }
        arr.push({ runId: r.run_id, attemptId: r.latest_attempt_id, derived });
      }
      const heldConvSet = new Set(heldRows.map((h) => h.conversation_id));

      const toSummary = (row: Record<string, unknown>): ConversationSummaryView => {
        const convId = String(row.conversation_id);
        return this.assembleConversationSummaryViewInternal({
          row,
          nonTerminal: runsByConv.get(convId) ?? [],
          queueHeld: heldConvSet.has(convId),
        });
      };

      const folders: readonly ConversationFolder[] = ["primary", "automation", "archived"];
      const keptByFolder: Record<ConversationFolder, ConversationSummaryView[]> = {
        primary: [],
        automation: [],
        archived: [],
      };
      const hasOlderByFolder: Record<ConversationFolder, boolean> = {
        primary: false,
        automation: false,
        archived: false,
      };

      for (const folder of folders) {
        const rawFolderRows = convRows.filter((r) => r.folder === folder);
        hasOlderByFolder[folder] = rawFolderRows.length > hotLimit;
        const slice = hasOlderByFolder[folder]
          ? rawFolderRows.slice(0, hotLimit)
          : rawFolderRows;
        keptByFolder[folder] = slice.map(toSummary);
      }

      const buildSnapshotState = () => {
        const conversations: ConversationSummaryView[] = [
          ...keptByFolder.primary,
          ...keptByFolder.automation,
          ...keptByFolder.archived,
        ];
        const chatListHoles: Partial<Record<ConversationFolder, ChatListSortTuple | null>> = {};
        for (const folder of folders) {
          const last = keptByFolder[folder].at(-1);
          if (hasOlderByFolder[folder]) {
            chatListHoles[folder] = last
              ? {
                  pinOrder: last.pinOrder,
                  lastActivityAtMs: last.lastActivityAtMs,
                  agentId: this.agentId,
                  conversationId: last.conversationId,
                }
              : {
                  pinOrder: Number.MAX_SAFE_INTEGER,
                  lastActivityAtMs: Number.MAX_SAFE_INTEGER,
                  agentId: this.agentId,
                  conversationId: "\uffff",
                };
          } else {
            chatListHoles[folder] = null;
          }
        }
        return { conversations, chatListHoles };
      };

      let snapState = buildSnapshotState();
      const trimPriority: readonly ConversationFolder[] = ["archived", "automation", "primary"];
      while (snapState.conversations.length > 1) {
        const compactEnvelope = {
          kind: "too_long" as const,
          agentId: this.agentId,
          eventLogId: meta.eventLogId,
          snapshotPts: meta.lastPts,
          conversations: compactWireConversations(snapState.conversations),
          chatListHole: snapState.chatListHoles.primary ?? null,
          chatListHoles: snapState.chatListHoles,
        };
        if (Buffer.byteLength(JSON.stringify(compactEnvelope), "utf8") <= maxBytes) {
          break;
        }
        // Trim from the folder with the largest kept count (tie-breaking `archived -> automation -> primary` so `primary` gets highest retention):
        let chosenFolder: ConversationFolder | null = null;
        let bestLen = 0;
        for (const f of trimPriority) {
          if (keptByFolder[f].length > bestLen) {
            bestLen = keptByFolder[f].length;
            chosenFolder = f;
          }
        }
        if (!chosenFolder || bestLen === 0) break;
        keptByFolder[chosenFolder].pop();
        hasOlderByFolder[chosenFolder] = true;
        snapState = buildSnapshotState();
      }

      return {
        kind: "too_long",
        agentId: this.agentId,
        eventLogId: meta.eventLogId,
        snapshotPts: meta.lastPts,
        conversations: snapState.conversations,
        chatListHole: snapState.chatListHoles.primary ?? null,
        chatListHoles: snapState.chatListHoles,
      };
    }

    const batchRows = this.db
      .prepare(
        "SELECT pts, events_json, byte_size FROM pts_batches WHERE pts > ? ORDER BY pts ASC LIMIT 200",
      )
      .all(input.afterPts) as { pts: number; events_json: string; byte_size: number }[];

    if (batchRows.length === 0) {
      return {
        kind: "delta",
        agentId: this.agentId,
        eventLogId: meta.eventLogId,
        fromPts: input.afterPts,
        toPts: input.afterPts,
        batches: [],
        hasMore: false,
      };
    }

    const payloadBudget = maxBytes - PROTOCOL_LIMITS.ENVELOPE_RESERVE_BYTES;
    const selected: { pts: number; events: PtsDomainEvent[]; byteSize: number }[] = [];
    let usedBytes = 0;
    for (const row of batchRows) {
      const size = Number(row.byte_size);
      if (selected.length > 0 && usedBytes + size > payloadBudget) {
        break;
      }
      selected.push({
        pts: Number(row.pts),
        events: JSON.parse(row.events_json) as PtsDomainEvent[],
        byteSize: size,
      });
      usedBytes += size;
    }

    const afterPts = input.afterPts;
    const buildCoalescedResponse = (
      slice: readonly { pts: number; events: PtsDomainEvent[]; byteSize: number }[],
    ): GetDifferenceResponse => {
      const latestPos = new Map<string, { batchIdx: number; eventIdx: number }>();
      slice.forEach((b, bIdx) => {
        b.events.forEach((ev, eIdx) => {
          const fullEntityKey = `${ev.conversationId}\u0000${ev.eventKind}\u0000${ev.targetId}`;
          latestPos.set(fullEntityKey, { batchIdx: bIdx, eventIdx: eIdx });
        });
      });

      const coalescedBatches: PtsCommitBatch[] = slice
        .map((b, bIdx) => {
          const kept = b.events.filter((ev, eIdx) => {
            const fullEntityKey = `${ev.conversationId}\u0000${ev.eventKind}\u0000${ev.targetId}`;
            const pos = latestPos.get(fullEntityKey)!;
            return pos.batchIdx === bIdx && pos.eventIdx === eIdx;
          });
          const json = JSON.stringify(kept);
          return { pts: b.pts, events: kept, byteSize: Buffer.byteLength(json, "utf8") };
        })
        .filter((b) => b.events.length > 0);

      const exactToPts = slice.at(-1)!.pts;
      return {
        kind: "delta",
        agentId: this.agentId,
        eventLogId: meta.eventLogId,
        fromPts: afterPts,
        toPts: exactToPts,
        batches: coalescedBatches,
        hasMore: exactToPts < meta.lastPts,
      };
    };

    let response = buildCoalescedResponse(selected);
    while (
      selected.length > 1 &&
      Buffer.byteLength(JSON.stringify(response), "utf8") > maxBytes
    ) {
      selected.pop();
      response = buildCoalescedResponse(selected);
    }
    return response;
  }

  insertExactSizedBatchForTest(targetBytes: number, nowMs: number): number {
    if (targetBytes > PROTOCOL_LIMITS.MAX_PTS_BATCH_BYTES) {
      throw new RangeError("Exceeds 32KiB");
    }
    this.db.exec("BEGIN IMMEDIATE");
    const pts = this.syncMeta.lastPts + 1;
    this.db.prepare("UPDATE sync_state SET last_pts = ? WHERE singleton_id = 1").run(pts);
    const events: PtsDomainEvent[] = [];
    let idx = 0;
    while (true) {
      const curLen = Buffer.byteLength(JSON.stringify(events), "utf8");
      const remaining = targetBytes - curLen;
      if (remaining <= 500) break;
      const textLen = Math.min(2000, Math.max(10, remaining - 400));
      idx += 1;
      events.push({
        eventKind: "item_upsert",
        conversationId: "conv-exact",
        targetId: `it-${pts}-${idx}`,
        item: {
          agentId: this.agentId,
          conversationId: "conv-exact",
          convSeq: pts * 100 + idx,
          itemId: `it-${pts}-${idx}`,
          runId: null,
          countsAsUnread: false,
          visibleSeq: null,
          itemRevision: 1,
          createdAtMs: nowMs,
          updatedAtMs: nowMs,
          payload: { kind: "user_message", textPreview: "a".repeat(textLen) },
        },
      });
    }
    const lastEv = events.at(-1)!;
    if (lastEv.eventKind === "item_upsert" && lastEv.item.payload.kind === "user_message") {
      const baseLen = Buffer.byteLength(JSON.stringify(events), "utf8");
      const delta = targetBytes - baseLen;
      if (delta > 0) {
        (lastEv.item.payload as { textPreview: string }).textPreview += "b".repeat(delta);
      }
    }
    const json = JSON.stringify(events);
    const actualBytes = Buffer.byteLength(json, "utf8");
    this.db
      .prepare("INSERT INTO pts_batches (pts, events_json, byte_size) VALUES (?, ?, ?)")
      .run(pts, json, actualBytes);
    this.db.exec("COMMIT");
    return actualBytes;
  }

  getTimelineRange(input: {
    conversationId: string;
    fromSeq: number;
    toSeq: number;
  }): { timelineRevision: number; items: TimelineItemView[] } {
    const conv = this.buildSummaryView(input.conversationId);
    const rows = this.db
      .prepare(
        `SELECT * FROM timeline_items
         WHERE conversation_id = ? AND conv_seq >= ? AND conv_seq <= ?
         ORDER BY conv_seq ASC`,
      )
      .all(input.conversationId, input.fromSeq, input.toSeq) as Record<string, unknown>[];
    return {
      timelineRevision: conv.timelineRevision,
      items: rows.map((r) => ({
        agentId: this.agentId,
        conversationId: String(r.conversation_id),
        convSeq: Number(r.conv_seq),
        itemId: String(r.item_id),
        runId: r.run_id === null ? null : String(r.run_id),
        ...(r.run_attempt_id !== null ? { runAttemptId: String(r.run_attempt_id) } : {}),
        countsAsUnread: Number(r.counts_as_unread) === 1,
        visibleSeq: r.visible_seq === null ? null : Number(r.visible_seq),
        itemRevision: Number(r.item_revision),
        createdAtMs: Number(r.created_at_ms),
        updatedAtMs: Number(r.updated_at_ms),
        payload: JSON.parse(String(r.payload_json)) as TimelineItemPayload,
      })),
    };
  }
}
