import { DatabaseSync } from "node:sqlite";
import { AGENT_HOST_SCHEMA_VERSION } from "@starlink/gateway-contracts/schema";
import type { MailboxConsumeOutcome } from "@starlink/gateway-contracts";
import { prepareHostDatabaseInTx } from "./hostIdentity.ts";
import {
  DEFAULT_PROVIDER_CAPABILITIES,
  PROTOCOL_LIMITS,
  ProtocolInvariantError,
  assertRoutingIdentifierBounds,
  deriveRunStatus,
  type AgentAuthorityLease,
  type AttemptStatus,
  type BlobRef,
  type ChatListSortTuple,
  type CommandReceiptStatus,
  type ConversationFolder,
  type ConversationSummaryView,
  type ConversationSyncMode,
  type EffectLane,
  type ExpectedRecoveryScope,
  type GetDifferenceResponse,
  type InteractionOption,
  type LegacyPartialRecoveryScope,
  type MailboxCommand,
  type MailboxTurnSubmitCommand,
  type OutboxEffectRecord,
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
import type { HostKernelContext } from "./kernel/context.ts";
import {
  assertPayloadSize,
  fitEventsConvSummariesToByteBudget,
  normalizeInlinePayloadToLimit,
  sliceUnicodeCodePoints,
} from "./kernel/payloadBudget.ts";
import {
  BLOCKING_ATTEMPT_INCIDENT_SQL,
  CommandOutputHub,
  type AgentHostListeners,
  type ProviderAdapter,
  type SyncMeta,
} from "./kernel/types.ts";
import * as syncViews from "./kernel/syncViews.ts";
import * as interactions from "./kernel/interactions.ts";
import * as recovery from "./kernel/recovery.ts";
import * as mailbox from "./kernel/mailbox.ts";
import * as execution from "./kernel/execution.ts";

export {
  CommandOutputHub,
  type AbortStartingTurnResult,
  type AgentHostListeners,
  type NativeProviderTurnInspection,
  type ProviderAdapter,
} from "./kernel/types.ts";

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
  private readonly ctx: HostKernelContext;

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
    this.ctx = this.createKernelContext();
    this.initSchema(opts.eventLogId ?? `elog_${opts.agentId}_v1`);
  }

  private createKernelContext(): HostKernelContext {
    const self = this;
    return {
      get agentId() {
        return self.agentId;
      },
      get accountId() {
        return self.accountId;
      },
      get instanceId() {
        return self.instanceId;
      },
      get defaultProviderInstanceId() {
        return self.defaultProviderInstanceId;
      },
      get db() {
        return self.db;
      },
      get outputHub() {
        return self.outputHub;
      },
      get syncMeta() {
        return self.syncMeta;
      },
      get listeners() {
        return self.listeners;
      },
      get crashAfterCommitBeforePublish() {
        return self.crashAfterCommitBeforePublish;
      },
      get crashDuringRecoveryAfterReconcilingMark() {
        return self.crashDuringRecoveryAfterReconcilingMark;
      },
      get pauseAfterRecoveryChunkCountForTest() {
        return self.pauseAfterRecoveryChunkCountForTest;
      },
      nowMonotonicMs: () => self.nowMonotonicMs(),
      getRegisteredAdapter: (id) => self.getRegisteredAdapter(id),
      hasRegisteredAdapter: (id) => self.providersByInstance.has(id),
      ensureProviderInstanceRow: (id, kind) => self.ensureProviderInstanceRow(id, kind),
      assertAuthorityLeaseValid: (nowMs) => self.assertAuthorityLeaseValid(nowMs),
      initSchemaOnDb: (target) => self.initSchemaOnDb(target),
      rotateSyncStateEventLogInternal: (db, newEventLogId, opts) =>
        AgentHostRuntime.rotateSyncStateEventLogInternal(db, newEventLogId, opts),
      getRunStatus: (runId) => self.getRunStatus(runId),
      isConversationQueueHeld: (conversationId) => self.isConversationQueueHeld(conversationId),
      hasOtherActiveOrReservedSlot: (conversationId, excludeRunId) =>
        self.hasOtherActiveOrReservedSlot(conversationId, excludeRunId),
      withEventSinkTx: (principalId, commandId, nowMs, decideAndApply, payloadSha256) =>
        self.withEventSinkTx(principalId, commandId, nowMs, decideAndApply, payloadSha256),
      flushPendingPublications: (nowMs) => self.flushPendingPublications(nowMs),
      upsertTimelineItemInternal: (input) => self.upsertTimelineItemInternal(input),
      buildSummaryView: (conversationId) => syncViews.buildSummaryView(self.ctx, conversationId),
      readConversationRecoveryTargetsInternal: (conversationId) =>
        syncViews.readConversationRecoveryTargetsInternal(self.ctx, conversationId),
      getDerivedInteractionStateByUid: (uid) =>
        interactions.getDerivedInteractionStateByUid(self.ctx, uid),
      projectInteractionCardInternal: (uid, countsAsUnread, nowMs, pts) =>
        interactions.projectInteractionCardInternal(self.ctx, uid, countsAsUnread, nowMs, pts),
      isInteractionProjectionOutdatedInternal: (uid) =>
        interactions.isInteractionProjectionOutdatedInternal(self.ctx, uid),
      prepareInteractionCancellationStateInternal: (attemptId, nowMs) =>
        interactions.prepareInteractionCancellationStateInternal(self.ctx, attemptId, nowMs),
      flushOutdatedInteractionProjectionsChunked: (
        attemptIds,
        conversationId,
        nowMs,
        commandPrefix,
        reserveBytes,
      ) =>
        interactions.flushOutdatedInteractionProjectionsChunked(
          self.ctx,
          attemptIds,
          conversationId,
          nowMs,
          commandPrefix,
          reserveBytes,
        ),
      collectOutdatedInteractionEventsInternal: (attemptIds, nowMs, pts, opts) =>
        interactions.collectOutdatedInteractionEventsInternal(self.ctx, attemptIds, nowMs, pts, opts),
      reprojectOpenInteractionsForAttemptInternal: (attemptId, nowMs, pts) =>
        interactions.reprojectOpenInteractionsForAttemptInternal(self.ctx, attemptId, nowMs, pts),
      reprojectUncertainInteractionsForAttemptsInternal: (attemptIds, nowMs, pts, opts) =>
        interactions.reprojectUncertainInteractionsForAttemptsInternal(
          self.ctx,
          attemptIds,
          nowMs,
          pts,
          opts,
        ),
      resolveInteraction: (input) => self.resolveInteraction(input),
      createConversation: (input) => self.createConversation(input),
      markConversationRead: (input) => self.markConversationRead(input),
      updateConversationMeta: (input) => self.updateConversationMeta(input),
      spawnAttemptAndStartEffectInternal: (input) =>
        execution.spawnAttemptAndStartEffectInternal(self.ctx, input),
      submitTurn: (input) => self.submitTurn(input),
      interruptTurn: (input) => self.interruptTurn(input),
      promoteNextQueuedRunIfIdle: (conversationId, nowMs) =>
        execution.promoteNextQueuedRunIfIdle(self.ctx, conversationId, nowMs),
    };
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

  assertAuthorityLeaseValid(nowMs: number): void {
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
      prepareHostDatabaseInTx(this.db);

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

  private initSchemaOnDb(target: DatabaseSync): void {
    const tmp = new AgentHostRuntime({
      agentId: this.agentId,
      accountId: this.accountId,
      provider: this.defaultProvider,
      db: target,
    });
    void tmp;
  }

  get syncMeta(): SyncMeta {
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
   * Public SSOT inspection helpers (zero duplicate state columns!).
   */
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

  isConversationQueueHeld(conversationId: string): boolean {
    const attemptHold = this.db
      .prepare(
        `SELECT 1 AS held
         FROM run_attempts a
         JOIN runs r ON r.run_id = a.run_id
         WHERE r.conversation_id = ?
           AND a.incident_resolved_at_ms IS NULL
           AND ${BLOCKING_ATTEMPT_INCIDENT_SQL.replaceAll("status", "a.status").replaceAll("failure_reason", "a.failure_reason").replaceAll("side_effect_may_have_started", "a.side_effect_may_have_started")}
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
           AND r.queue_state = 'delegated'
           AND a.status IN ('pending_dispatch', 'starting', 'running', 'waiting_interaction', 'cancelling')
         LIMIT 1`,
      )
      .get(conversationId, excludeRunId ?? null, excludeRunId ?? null);
    return row !== undefined;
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
        const events = fitEventsConvSummariesToByteBudget(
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

  flushPendingPublications(nowMs: number): void {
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
      if (shouldSend && row.priority === "high_approval" && row.target_interaction_id) {
        const cardState = interactions.getDerivedInteractionStateByUid(
          this.ctx,
          Number(row.target_interaction_id),
        );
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
    const normalizedPayload = normalizeInlinePayloadToLimit(input.payload);
    const payloadJson = assertPayloadSize(normalizedPayload);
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
        ? sliceUnicodeCodePoints(input.payload.textPreview, 120)
        : input.payload.kind === "interaction_card"
          ? `[待确认] ${sliceUnicodeCodePoints(input.payload.promptPreview, 100)}`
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
    return { item, convSummary: syncViews.buildSummaryView(this.ctx, input.conversationId) };
  }

  // =========================================================================
  // 对外门面方法（委托到 kernel/*.ts 各职责模块）
  // =========================================================================

  // --- 视图与只读查询 (kernel/syncViews.ts) ---

  getRunPromptDetail(input: {
    principalId: string;
    conversationId: string;
    runId: string;
  }): RunPromptDetailView {
    return syncViews.getRunPromptDetail(this.ctx, input);
  }

  getConversationRecoveryScope(conversationId: string): ExpectedRecoveryScope {
    return syncViews.getConversationRecoveryScope(this.ctx, conversationId);
  }

  hasPendingApprovals(): boolean {
    return syncViews.hasPendingApprovals(this.ctx);
  }

  hasTurnInProgress(): boolean {
    return syncViews.hasTurnInProgress(this.ctx);
  }

  hasUnfinishedWork(): boolean {
    return syncViews.hasUnfinishedWork(this.ctx);
  }

  loadOlderConversations(input: {
    folder: ConversationFolder;
    beforeTuple: ChatListSortTuple;
    limit: number;
  }): { conversations: ConversationSummaryView[]; nextHole: ChatListSortTuple | null } {
    return syncViews.loadOlderConversations(this.ctx, input);
  }

  getDifference(input: {
    eventLogId: string | null;
    afterPts: number | null;
    maxBytes?: number;
    hotWindowLimit?: number;
  }): GetDifferenceResponse {
    return syncViews.getDifference(this.ctx, input);
  }

  insertExactSizedBatchForTest(targetBytes: number, nowMs: number): number {
    return syncViews.insertExactSizedBatchForTest(this.ctx, targetBytes, nowMs);
  }

  getTimelineRange(input: {
    conversationId: string;
    fromSeq: number;
    toSeq: number;
  }): { timelineRevision: number; items: TimelineItemView[] } {
    return syncViews.getTimelineRange(this.ctx, input);
  }

  // --- 会话、执行与副作用调度 (kernel/execution.ts) ---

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
    return execution.createConversation(this.ctx, input);
  }

  markConversationRead(input: {
    principalId: string;
    commandId: string;
    conversationId: string;
    readVisibleSeq: number;
    nowMs: number;
  }): ConversationSummaryView {
    return execution.markConversationRead(this.ctx, input);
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
    return execution.updateConversationMeta(this.ctx, input);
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
    return execution.submitTurn(this.ctx, input);
  }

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
    return execution.interruptTurn(this.ctx, input);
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
    return execution.reportFromProviderIfRunCurrent(this.ctx, input);
  }

  stepEffectWorker(
    laneFilter: EffectLane | undefined,
    nowMs: number,
    opts: { readonly startTurns: boolean } = { startTurns: true },
  ): OutboxEffectRecord | null {
    return execution.stepEffectWorker(this.ctx, laneFilter, nowMs, opts);
  }

  simulateProviderStartThenCrashBeforeCommit(nowMs: number): void {
    return execution.simulateProviderStartThenCrashBeforeCommit(this.ctx, nowMs);
  }

  emitFutureUnknownEventForTest(input: {
    conversationId: string;
    itemId: string;
    futureItemKind: string;
    includeUnknownTopLevelEvent?: boolean;
    unknownTopLevelCritical?: boolean;
    nowMs: number;
  }): void {
    return execution.emitFutureUnknownEventForTest(this.ctx, input);
  }

  submitBulkItemsInSingleTx(input: {
    principalId: string;
    commandId: string;
    conversationId: string;
    items: { itemId: string; text: string }[];
    nowMs: number;
  }): number {
    return execution.submitBulkItemsInSingleTx(this.ctx, input);
  }

  // --- 交互卡片决议 (kernel/interactions.ts) ---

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
    return interactions.resolveInteraction(this.ctx, input);
  }

  // --- 信箱消费、回执与 GC (kernel/mailbox.ts) ---

  hasCommandReceipt(
    principalId: string,
    commandId: string,
    expectedPayloadSha256?: string,
  ): boolean {
    return mailbox.hasCommandReceipt(this.ctx, principalId, commandId, expectedPayloadSha256);
  }

  reconcileOrCloseCommandEligibility(input: {
    principalId: string;
    commandId: string;
    submittedEventLogId: string | null;
    dispatchedEventLogId?: string | null;
    commandCreatedAtMs?: number;
    payloadSha256: string;
    nowMs: number;
  }): { status: CommandReceiptStatus } {
    return mailbox.reconcileOrCloseCommandEligibility(this.ctx, input);
  }

  recordExpiredClaimedCommandNotice(input: {
    clientCommandId: string;
    command: MailboxCommand;
    nowMs: number;
  }): boolean {
    return mailbox.recordExpiredClaimedCommandNotice(this.ctx, input);
  }

  consumeMailboxCommand(input: {
    clientCommandId: string;
    submittedEventLogId: string | null;
    dispatchedEventLogId?: string | null;
    expectedHostEventLogId?: string | null;
    targetEventLogId?: string | null;
    commandCreatedAtMs?: number;
    ttlExpiredAtGateway?: boolean;
    claimNowMs?: number;
    remainingBudgetMs?: number;
    monotonicElapsedSinceClaimMs?: number;
    claimDispatchedAtMonotonicMs?: number;
    command: MailboxCommand;
  }): MailboxConsumeOutcome {
    return mailbox.consumeMailboxCommand(this.ctx, input);
  }

  consumeMailboxTurnCommand(input: {
    clientCommandId: string;
    submittedEventLogId: string | null;
    dispatchedEventLogId?: string | null;
    effectiveNowMs?: number;
    command: MailboxTurnSubmitCommand;
  }): { status: RunStatus } | { rejectCode: string } {
    return mailbox.consumeMailboxTurnCommand(this.ctx, input);
  }

  runBackgroundGc(
    nowMs: number,
    receiptRetentionMs = PROTOCOL_LIMITS.COMMAND_RECEIPT_RETENTION_MS,
  ): { deletedReceipts: number } {
    return mailbox.runBackgroundGc(this.ctx, nowMs, receiptRetentionMs);
  }

  // --- 快照、灾备、崩溃恢复与超时结算 (kernel/recovery.ts) ---

  exportSnapshotDb(opts: { rotateEventLogIdTo?: string } = {}): DatabaseSync {
    return recovery.exportSnapshotDb(this.ctx, opts);
  }

  bootstrapFromAsyncDisasterBackup(newEventLogId: string, nowMs: number): void {
    return recovery.bootstrapFromAsyncDisasterBackup(this.ctx, newEventLogId, nowMs);
  }

  resumeConversationQueue(input: {
    principalId: string;
    commandId: string;
    conversationId: string;
    expectedRecovery?: ExpectedRecoveryScope | LegacyPartialRecoveryScope;
    requireExpectedRecovery?: boolean;
    targetAttemptId?: string;
    nowMs: number;
  }): ConversationSummaryView {
    return recovery.resumeConversationQueue(this.ctx, input);
  }

  recoverAfterProcessLoss(nowMs: number): void {
    return recovery.recoverAfterProcessLoss(this.ctx, nowMs);
  }

  settleDeadlines(nowMs: number, earlyStopGraceMs?: number): number {
    return recovery.settleDeadlines(this.ctx, nowMs, earlyStopGraceMs);
  }

  nextDeadlineMs(earlyStopGraceMs: number = PROTOCOL_LIMITS.EARLY_STOP_GRACE_MS): number | null {
    return recovery.nextDeadlineMs(this.ctx, earlyStopGraceMs);
  }

  enforceEarlyStopGraceTimeout(
    nowMs: number,
    graceMs: number = PROTOCOL_LIMITS.EARLY_STOP_GRACE_MS,
  ): number {
    return recovery.enforceEarlyStopGraceTimeout(this.ctx, nowMs, graceMs);
  }

  getRetryableIncident(runId: string): {
    runId: string;
    attemptId: string;
    attemptNo: number;
    status: AttemptStatus;
  } | null {
    return recovery.getRetryableIncident(this.ctx, runId);
  }

  retryUnknownRun(input: {
    principalId: string;
    commandId: string;
    conversationId: string;
    runId: string;
    expectedAttemptId: string;
    nowMs: number;
  }): { runAttemptId: string } {
    return recovery.retryUnknownRun(this.ctx, input);
  }
}
