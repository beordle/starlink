import { DatabaseSync } from "node:sqlite";
import {
  PROTOCOL_LIMITS,
  ProtocolInvariantError,
  assertRoutingIdentifierBounds,
  computeCommandPayloadSha256,
  deriveBoundedAttemptId,
  validateCompleteExpectedRecoveryScope,
  type AttemptStatus,
  type ConversationSummaryView,
  type ExpectedRecoveryScope,
  type LegacyPartialRecoveryScope,
  type OutboxEffectStatus,
  type PtsDomainEvent,
  type PushSignal,
  type RunQueueState,
} from "@starlink/gateway-contracts/contracts";
import type { HostKernelContext } from "./context.ts";
import {
  eventsForUpsert,
  fitEventsConvSummariesToByteBudget,
} from "./payloadBudget.ts";
import {
  BLOCKING_ATTEMPT_INCIDENT_SQL,
  type AbortStartingTurnResult,
  type NativeProviderTurnInspection,
} from "./types.ts";


export function exportSnapshotDb(ctx: HostKernelContext, opts: { rotateEventLogIdTo?: string } = {}): DatabaseSync {
  const clone = new DatabaseSync(":memory:");
  ctx.initSchemaOnDb(clone);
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
    const rows = ctx.db.prepare(`SELECT * FROM ${tbl}`).all() as Record<string, unknown>[];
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
    ctx.rotateSyncStateEventLogInternal(clone, opts.rotateEventLogIdTo);
  }
  return clone;
}

export function bootstrapFromAsyncDisasterBackup(ctx: HostKernelContext, newEventLogId: string, nowMs: number): void {
  ctx.db.exec("BEGIN IMMEDIATE");
  try {
    ctx.rotateSyncStateEventLogInternal(ctx.db, newEventLogId, {
      setDisasterRecoveryHold: true,
    });

    // Cancel any pre-DR in-flight chunked recovery operation so an inherited confirmation from an older generation
    // NEVER resumes draining after an async disaster snapshot restore!
    ctx.db
      .prepare(
        "UPDATE queue_recovery_operations SET status = 'aborted_by_dr', completed_at_ms = ? WHERE status = 'draining'",
      )
      .run(nowMs);

    // Retire ALL inherited process_bound effects — including `queued`! (T27)
    ctx.db
      .prepare(
        `UPDATE effect_outbox
         SET status = 'retired'
         WHERE policy = 'process_bound' AND status IN ('queued', 'started', 'reconciling')`,
      )
      .run();

    // Freeze all non-terminal attempts & queued runs into `needs_user_confirmation` (automatically deriving `queueHeld = true`!):
    const openAttempts = ctx.db
      .prepare(
        `SELECT a.attempt_id, r.run_id, r.conversation_id, r.assistant_item_id
         FROM run_attempts a
         JOIN runs r ON r.run_id = a.run_id
         WHERE a.status IN ('pending_dispatch', 'starting', 'running', 'waiting_interaction', 'cancelling')`,
      )
      .all() as {
      attempt_id: string;
      run_id: string;
      conversation_id: string;
      assistant_item_id: string;
    }[];

    for (const a of openAttempts) {
      ctx.db
        .prepare(
          "UPDATE run_attempts SET status = 'needs_user_confirmation', incident_resolved_at_ms = NULL, settled_at_ms = ? WHERE attempt_id = ?",
        )
        .run(nowMs, a.attempt_id);
      ctx.prepareInteractionCancellationStateInternal(a.attempt_id, nowMs);
      // Re-project open interaction cards in exact byte-measured (`<= 24KiB` including `conv_upsert`) chunks inside DR bootstrap!
      const openCards = ctx.db
        .prepare("SELECT interaction_uid FROM interactions WHERE attempt_id = ?")
        .all(a.attempt_id) as { interaction_uid: number }[];
      let batchEvents: PtsDomainEvent[] = [];
      const flushCardBatch = () => {
        if (batchEvents.length === 0) return;
        const cPts = ctx.syncMeta.lastPts + 1;
        ctx.db.prepare("UPDATE sync_state SET last_pts = ? WHERE singleton_id = 1").run(cPts);
        ctx.db
          .prepare("UPDATE conversations SET updated_pts = ? WHERE conversation_id = ?")
          .run(cPts, a.conversation_id);
        const withConv = fitEventsConvSummariesToByteBudget(
          [
            ...batchEvents,
            {
              eventKind: "conv_upsert",
              conversationId: a.conversation_id,
              targetId: a.conversation_id,
              summary: ctx.buildSummaryView(a.conversation_id),
            },
          ],
          PROTOCOL_LIMITS.RECOVERY_CHUNK_MAX_BYTES,
        );
        const cJson = JSON.stringify(withConv);
        ctx.db
          .prepare("INSERT INTO pts_batches (pts, events_json, byte_size) VALUES (?, ?, ?)")
          .run(cPts, cJson, Buffer.byteLength(cJson, "utf8"));
        batchEvents = [];
      };
      for (const ic of openCards) {
        const uid = Number(ic.interaction_uid);
        if (!ctx.isInteractionProjectionOutdatedInternal(uid)) continue;
        ctx.db.exec("SAVEPOINT sp_dr_card");
        const nextPts = ctx.syncMeta.lastPts + 1;
        const cardUp = ctx.projectInteractionCardInternal(uid, false, nowMs, nextPts);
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
          ctx.db.exec("ROLLBACK TO sp_dr_card; RELEASE sp_dr_card");
          flushCardBatch();
          const retryPts = ctx.syncMeta.lastPts + 1;
          const retryUp = ctx.projectInteractionCardInternal(uid, false, nowMs, retryPts);
          batchEvents.push({
            eventKind: "item_upsert",
            conversationId: a.conversation_id,
            targetId: retryUp.item.itemId,
            item: retryUp.item,
          });
        } else {
          ctx.db.exec("RELEASE sp_dr_card");
          batchEvents.push(ev);
        }
      }
      flushCardBatch();

      const pts = ctx.syncMeta.lastPts + 1;
      ctx.db
        .prepare("UPDATE sync_state SET last_pts = ? WHERE singleton_id = 1")
        .run(pts);
      const up = ctx.upsertTimelineItemInternal({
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
        fitEventsConvSummariesToByteBudget(
          eventsForUpsert(up.convSummary, up.item),
          PROTOCOL_LIMITS.RECOVERY_CHUNK_MAX_BYTES,
        ),
      );
      ctx.db
        .prepare("INSERT INTO pts_batches (pts, events_json, byte_size) VALUES (?, ?, ?)")
        .run(pts, evJson, Buffer.byteLength(evJson, "utf8"));
    }

    const unspawnedQueuedRuns = ctx.db
      .prepare(
        "SELECT run_id, conversation_id, assistant_item_id FROM runs WHERE queue_state = 'queued'",
      )
      .all() as { run_id: string; conversation_id: string; assistant_item_id: string }[];
    for (const qr of unspawnedQueuedRuns) {
      ctx.db
        .prepare(
          "UPDATE runs SET queue_state = 'needs_user_confirmation_in_queue' WHERE run_id = ?",
        )
        .run(qr.run_id);
      const pts = ctx.syncMeta.lastPts + 1;
      ctx.db
        .prepare("UPDATE sync_state SET last_pts = ? WHERE singleton_id = 1")
        .run(pts);
      const up = ctx.upsertTimelineItemInternal({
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
        fitEventsConvSummariesToByteBudget(
          eventsForUpsert(up.convSummary, up.item),
          PROTOCOL_LIMITS.RECOVERY_CHUNK_MAX_BYTES,
        ),
      );
      ctx.db
        .prepare("INSERT INTO pts_batches (pts, events_json, byte_size) VALUES (?, ?, ?)")
        .run(pts, evJson, Buffer.byteLength(evJson, "utf8"));
    }

    ctx.db
      .prepare("UPDATE sync_state SET disaster_recovery_hold = 0 WHERE singleton_id = 1")
      .run();
    ctx.db.exec("COMMIT");
  } catch (err) {
    ctx.db.exec("ROLLBACK");
    throw err;
  }
  const meta = ctx.syncMeta;
  ctx.listeners.onEventLogRotated?.({
    agentId: ctx.agentId,
    accountId: ctx.accountId,
    eventLogId: meta.eventLogId,
    headPts: meta.lastPts,
  });
}

/**
 * v5.0 Exact Final-Serialization Recovery Chunk Packer (`Probes B & B2`):
 * Shared identically by Batch 0 (`resumeConversationQueue`) and Continuation Batches `1..N` (`drainQueueRecoveryOperation`).
 * Uses SQLite `SAVEPOINT` rollback + exact `Buffer.byteLength(JSON.stringify(finalEvents), "utf8")` measurement — including
 * probing post-promotion `ConversationSummaryView` field changes (`activeRunId`, `activeRunAttemptId`, `queuedRunCount`, `queueHeld`)
 * on the final remaining item — so EVERY emitted recovery batch is mathematically guaranteed `<= RECOVERY_CHUNK_MAX_BYTES` (24,576B)
 * without any fixed or heuristic byte margin!
 */
export function packExactFrozenRecoveryChunkInternal(ctx: HostKernelContext, input: {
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
    ctx.db.exec(`SAVEPOINT ${spItem}`);

    ctx.db
      .prepare(
        `UPDATE runs
         SET queue_state = 'queued', held_incident_resolved_at_ms = ?
         WHERE run_id = ? AND queue_state = 'needs_user_confirmation_in_queue'`,
      )
      .run(input.nowMs, hq.run_id);
    const up = ctx.upsertTimelineItemInternal({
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
    ctx.db.exec("SAVEPOINT sp_rec_finalize_probe");
    if (wouldFinishAll) {
      ctx.db
        .prepare(
          "UPDATE queue_recovery_operations SET status = 'completed', completed_at_ms = ? WHERE command_id = ?",
        )
        .run(input.nowMs, input.commandId);
    }
    ctx.db
      .prepare("UPDATE conversations SET updated_pts = ? WHERE conversation_id = ?")
      .run(input.pts, input.conversationId);
    if (wouldFinishAll) {
      ctx.promoteNextQueuedRunIfIdle(input.conversationId, input.nowMs);
    }
    const probedSummary = ctx.buildSummaryView(input.conversationId);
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
    ctx.db.exec("ROLLBACK TO sp_rec_finalize_probe; RELEASE sp_rec_finalize_probe");

    const hasExistingEventInTx = input.priorEvents.length + acceptedEvents.length > 0;
    if (
      hasExistingEventInTx &&
      exactFinalBytes > PROTOCOL_LIMITS.RECOVERY_CHUNK_MAX_BYTES
    ) {
      ctx.db.exec(`ROLLBACK TO ${spItem}; RELEASE ${spItem}`);
      break;
    }

    ctx.db.exec(`RELEASE ${spItem}`);
    acceptedEvents.push(ev);
    releasedCount += 1;
  }

  const allDone = releasedCount === input.remainingRows.length;
  if (allDone) {
    ctx.db
      .prepare(
        `UPDATE queue_recovery_operations
         SET status = 'completed',
             next_chunk_index = next_chunk_index + ?,
             completed_at_ms = ?
         WHERE command_id = ?`,
      )
      .run(input.advanceChunkIndex ? 1 : 0, input.nowMs, input.commandId);
  } else if (input.advanceChunkIndex) {
    ctx.db
      .prepare(
        "UPDATE queue_recovery_operations SET next_chunk_index = next_chunk_index + 1 WHERE command_id = ?",
      )
      .run(input.commandId);
  }

  ctx.db
    .prepare("UPDATE conversations SET updated_pts = ? WHERE conversation_id = ?")
    .run(input.pts, input.conversationId);
  if (allDone) {
    ctx.promoteNextQueuedRunIfIdle(input.conversationId, input.nowMs);
  }
  const rawSummary = ctx.buildSummaryView(input.conversationId);
  const finalEvents = fitEventsConvSummariesToByteBudget(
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

export function resumeConversationQueue(ctx: HostKernelContext, input: {
  principalId: string;
  commandId: string;
  conversationId: string;
  expectedRecovery?: ExpectedRecoveryScope | LegacyPartialRecoveryScope;
  requireExpectedRecovery?: boolean;
  targetAttemptId?: string;
  nowMs: number;
}): ConversationSummaryView {
  assertRoutingIdentifierBounds("commandId", input.commandId);
  assertRoutingIdentifierBounds("conversationId", input.conversationId);
  const isTargeted = input.targetAttemptId !== undefined;
  const observedRecovery =
    input.requireExpectedRecovery === true && !isTargeted
      ? validateCompleteExpectedRecoveryScope(input.expectedRecovery)
      : input.expectedRecovery;
  const canonicalExpectedRecovery = observedRecovery
    ? {
        log: observedRecovery.log,
        ids: [...observedRecovery.ids],
        ...(observedRecovery.blockingAttemptIds !== undefined
          ? { blockingAttemptIds: [...observedRecovery.blockingAttemptIds] }
          : {}),
        ...(observedRecovery.scopeDigest !== undefined
          ? { scopeDigest: observedRecovery.scopeDigest }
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
  });
  let resolvedAttemptIds: string[] = [];
  let needsChunkedQueueDrain = false;

  const summaryRes = ctx.withEventSinkTx(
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

      const liveTargets = ctx.readConversationRecoveryTargetsInternal(input.conversationId);
      const matchingAttempts = isTargeted
        ? liveTargets.blockingAttempts.filter((a) => a.attempt_id === input.targetAttemptId)
        : liveTargets.blockingAttempts;

      // Targeted resume (`targetAttemptId !== undefined`) is scoped strictly to that attempt's
      // unresolved blocking incident; it MUST NOT unfreeze unrelated disaster-recovery queue items.
      if (isTargeted && matchingAttempts.length === 0) {
        throw new ProtocolInvariantError(
          "RESUME_TARGET_INVALIDATED",
          `Target attempt '${input.targetAttemptId}' has no active blocking incident`,
        );
      }

      const heldQueueRows = isTargeted ? [] : liveTargets.heldQueueRows;

      // Complete Recovery Authorization Verification:
      // 1. Public Client/Gateway calls (`requireExpectedRecovery === true`) ALREADY validated all 4 required fields.
      // 2. Even on direct Host calls passing a partial `{ log, ids }`, omitted `blockingAttemptIds`
      //    NEVER default to authorized — they default to `[]` (authorizing ZERO unacknowledged incidents)!
      const observed = observedRecovery;
      if (observed !== undefined) {
        const currentScope = liveTargets.scope;
        const expectedBlockingIds = observed.blockingAttemptIds ?? [];
        const idsMatch =
          observed.ids.length === currentScope.ids.length &&
          currentScope.ids.every((id, idx) => id === observed.ids[idx]);
        const blockingMatch =
          expectedBlockingIds.length === currentScope.blockingAttemptIds.length &&
          currentScope.blockingAttemptIds.every((id, idx) => id === expectedBlockingIds[idx]);
        const digestMatch =
          observed.scopeDigest === undefined ||
          observed.scopeDigest === currentScope.scopeDigest;
        if (
          isTargeted ||
          observed.log !== currentScope.log ||
          !idsMatch ||
          !blockingMatch ||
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
        ctx.db
          .prepare(
            "UPDATE run_attempts SET incident_resolved_at_ms = COALESCE(incident_resolved_at_ms, ?) WHERE attempt_id = ?",
          )
          .run(input.nowMs, ma.attempt_id);
      }

      if (matchingAttempts.length === 0 && heldQueueRows.length === 0) {
        return {
          result: ctx.buildSummaryView(input.conversationId),
          events: [],
        };
      }

      const pts = allocPts();

      // Transition any remaining `decision_uncertain` cards on resolved attempts to `decision_superseded`!
      const supersededCardEvents = ctx.reprojectUncertainInteractionsForAttemptsInternal(
        matchingAttempts.map((m) => m.attempt_id),
        input.nowMs,
        pts,
      );

      const priorEvents: PtsDomainEvent[] = [...supersededCardEvents];

      if (heldQueueRows.length > 0) {
        const currentLogId = ctx.syncMeta.eventLogId;
        // Freeze the confirmed ordered `target_run_ids` in `queue_recovery_operations` (`status = 'draining'`)
        // so `isConversationQueueHeld` maintains a strict scheduling barrier until ALL chunks complete!
        ctx.db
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

        const packed = packExactFrozenRecoveryChunkInternal(ctx, {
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

      ctx.db
        .prepare("UPDATE conversations SET updated_pts = ? WHERE conversation_id = ?")
        .run(pts, input.conversationId);
      ctx.promoteNextQueuedRunIfIdle(input.conversationId, input.nowMs);
      const rawSummary = ctx.buildSummaryView(input.conversationId);
      const fittedEvents = fitEventsConvSummariesToByteBudget(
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
  const pendingDrainOp = ctx.db
    .prepare(
      "SELECT status FROM queue_recovery_operations WHERE command_id = ? AND principal_id = ?",
    )
    .get(input.commandId, input.principalId) as { status: string } | undefined;
  if (needsChunkedQueueDrain || pendingDrainOp?.status === "draining") {
    drainQueueRecoveryOperation(ctx, input.commandId, input.nowMs);
  }

  if (resolvedAttemptIds.length > 0) {
    ctx.flushOutdatedInteractionProjectionsChunked(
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
    return ctx.buildSummaryView(input.conversationId);
  }
  return summaryRes;
}

/**
 * v5.0 Resumable Exact-Byte (`<= 24KiB`) Chunked Queue Recovery Drain:
 * Shares `packExactFrozenRecoveryChunkInternal` with Batch 0, releasing ONLY frozen `target_run_ids`
 * behind the `status = 'draining'` barrier until the final chunk converges.
 */
export function drainQueueRecoveryOperation(ctx: HostKernelContext, commandId: string, nowMs: number): void {
  let chunksExecutedInCall = 0;
  while (true) {
    if (
      ctx.pauseAfterRecoveryChunkCountForTest !== null &&
      chunksExecutedInCall >= ctx.pauseAfterRecoveryChunkCountForTest
    ) {
      return;
    }
    const op = ctx.db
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

    ctx.withEventSinkTx(
      `agent:${ctx.agentId}`,
      `resume_chunk:${commandId}:${chunkIdx}`,
      nowMs,
      (allocPts) => {
        const freshOp = ctx.db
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
        if (freshOp.event_log_id !== ctx.syncMeta.eventLogId) {
          ctx.db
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
            : (ctx.db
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
        const packed = packExactFrozenRecoveryChunkInternal(ctx, {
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
          ctx.db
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

export function reconcileSingleAttemptAfterCrash(ctx: HostKernelContext, input: {
  effectId: number | null;
  attemptId: string;
  nowMs: number;
}): void {
  const { effectId, attemptId, nowMs } = input;
  const metaRow = ctx.db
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
      ctx.db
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
  const adapter = ctx.getRegisteredAdapter(providerInstanceId);
  if (!adapter) {
    if (effectId !== null) {
      ctx.db
        .prepare("UPDATE effect_outbox SET status = 'reconciling' WHERE effect_id = ?")
        .run(effectId);
    }
    return;
  }

  ctx.db.exec("BEGIN IMMEDIATE");
  try {
    if (effectId !== null) {
      ctx.db
        .prepare("UPDATE effect_outbox SET status = 'reconciling' WHERE effect_id = ?")
        .run(effectId);
    }
    const curAttempt = ctx.db
      .prepare("SELECT reconciling_marked FROM run_attempts WHERE attempt_id = ?")
      .get(attemptId) as { reconciling_marked: number };
    if (Number(curAttempt.reconciling_marked) === 0) {
      ctx.db
        .prepare("UPDATE run_attempts SET reconciling_marked = 1 WHERE attempt_id = ?")
        .run(attemptId);
      ctx.db
        .prepare(
          "UPDATE runs SET crash_recovery_count = crash_recovery_count + 1 WHERE run_id = ?",
        )
        .run(runId);
    }
    ctx.db.exec("COMMIT");
  } catch (err) {
    ctx.db.exec("ROLLBACK");
    throw err;
  }

  if (ctx.crashDuringRecoveryAfterReconcilingMark) {
    throw new Error("SIMULATED_SECOND_CRASH_DURING_RECOVERY_RECONCILING");
  }

  const counters = ctx.db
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
    ctx.db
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

  ctx.withEventSinkTx(
    `agent:${ctx.agentId}`,
    `${recoveryPrefix}:settle`,
    nowMs,
    (allocPts) => {
      if (effectId !== null) {
        ctx.db
          .prepare("UPDATE effect_outbox SET status = 'retired' WHERE effect_id = ?")
          .run(effectId);
      }
      // Fact-preserving atomic retirement inside `:settle` TX (Probe 01 & v3.8 Probe C):
      ctx.db
        .prepare(
          "UPDATE effect_outbox SET status = 'cancelled_before_dispatch' WHERE run_attempt_id = ? AND status = 'queued'",
        )
        .run(attemptId);
      ctx.db
        .prepare(
          "UPDATE effect_outbox SET status = 'retired' WHERE run_attempt_id = ? AND status IN ('started', 'reconciling')",
        )
        .run(attemptId);

      const freshAttempt = ctx.db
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
        ctx.db
          .prepare(
            "UPDATE run_attempts SET status = 'failed', failure_reason = 'CRASH_LOOP_ABORTED', incident_resolved_at_ms = NULL, settled_at_ms = ? WHERE attempt_id = ?",
          )
          .run(nowMs, attemptId);
        const cardEvents = ctx.reprojectOpenInteractionsForAttemptInternal(attemptId, nowMs, pts);
        const up = ctx.upsertTimelineItemInternal({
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
            ...eventsForUpsert(ctx.buildSummaryView(convId), up.item),
          ],
        };
      }

      if (inspection.status === "completed") {
        ctx.db
          .prepare(
            "UPDATE run_attempts SET status = 'completed', settled_at_ms = ? WHERE attempt_id = ?",
          )
          .run(nowMs, attemptId);
        const cardEvents = ctx.reprojectOpenInteractionsForAttemptInternal(attemptId, nowMs, pts);
        const up = ctx.upsertTimelineItemInternal({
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
        ctx.promoteNextQueuedRunIfIdle(convId, nowMs);
        return {
          result: true,
          events: [
            ...cardEvents,
            ...eventsForUpsert(ctx.buildSummaryView(convId), up.item),
          ],
        };
      }

      // Setting `status = 'unknown'` with `incident_resolved_at_ms = NULL` automatically causes `isConversationQueueHeld(convId)` to derive `true`! (Probe 06)
      ctx.db
        .prepare(
          "UPDATE run_attempts SET status = 'unknown', failure_reason = ?, incident_resolved_at_ms = NULL, settled_at_ms = ? WHERE attempt_id = ?",
        )
        .run(exceededReconLoopCap ? "RECONCILIATION_LOOP_ABORTED" : null, nowMs, attemptId);
      const cardEvents = ctx.reprojectOpenInteractionsForAttemptInternal(attemptId, nowMs, pts);
      const up = ctx.upsertTimelineItemInternal({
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
          ...eventsForUpsert(ctx.buildSummaryView(convId), up.item),
        ],
      };
    },
  );

  ctx.flushOutdatedInteractionProjectionsChunked([attemptId], convId, nowMs, recoveryPrefix);
}

export function recoverAfterProcessLoss(ctx: HostKernelContext, nowMs: number): void {
  ctx.assertAuthorityLeaseValid(nowMs);
  ctx.flushPendingPublications(nowMs);

  const inFlightEffects = ctx.db
    .prepare(
      "SELECT effect_id, run_attempt_id FROM effect_outbox WHERE policy = 'process_bound' AND status IN ('started', 'reconciling') ORDER BY effect_id ASC",
    )
    .all() as { effect_id: number; run_attempt_id: string }[];

  for (const eff of inFlightEffects) {
    reconcileSingleAttemptAfterCrash(ctx, {
      effectId: Number(eff.effect_id),
      attemptId: eff.run_attempt_id,
      nowMs,
    });
  }

  const orphanAttempts = ctx.db
    .prepare(
      "SELECT attempt_id FROM run_attempts WHERE status IN ('starting', 'running', 'waiting_interaction', 'cancelling')",
    )
    .all() as { attempt_id: string }[];
  for (const oa of orphanAttempts) {
    reconcileSingleAttemptAfterCrash(ctx, {
      effectId: null,
      attemptId: oa.attempt_id,
      nowMs,
    });
  }

  // Resume any interrupted post-commit chunked queue-recovery operations (`<= 24KiB` batches, v4.9 Probe B):
  const drainingRecoveries = ctx.db
    .prepare(
      "SELECT command_id FROM queue_recovery_operations WHERE status = 'draining' ORDER BY created_at_ms ASC, command_id ASC",
    )
    .all() as { command_id: string }[];
  for (const drOp of drainingRecoveries) {
    drainQueueRecoveryOperation(ctx, drOp.command_id, nowMs);
  }

  // Resume any interrupted post-commit view-projection drains (>22KiB card batches, v3.8 Probe C):
  const attemptsWithInteractions = ctx.db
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
        ctx.db
          .prepare("SELECT interaction_uid FROM interactions WHERE attempt_id = ?")
          .all(ai.attempt_id) as { interaction_uid: number }[]
      ).some((x) => ctx.isInteractionProjectionOutdatedInternal(Number(x.interaction_uid)))
    ) {
      ctx.flushOutdatedInteractionProjectionsChunked(
        [ai.attempt_id],
        ai.conversation_id,
        nowMs,
        `recovery:proj_drain:${ai.attempt_id}`,
      );
    }
  }
}

/** 处理所有已到期的事项：等不到开始信号的停止。返回处理了几项。 */
export function settleDeadlines(ctx: HostKernelContext, nowMs: number, earlyStopGraceMs?: number): number {
  return enforceEarlyStopGraceTimeout(ctx, nowMs, earlyStopGraceMs);
}

/** 下一次需要调用 `settleDeadlines` 的时刻；没有待到期的事项时为 null。 */
export function nextDeadlineMs(ctx: HostKernelContext, earlyStopGraceMs: number = PROTOCOL_LIMITS.EARLY_STOP_GRACE_MS): number | null {
  const { due } = ctx.db
    .prepare(
      `SELECT MIN(pending_interrupt_at_ms + ?) AS due
       FROM run_attempts
       WHERE pending_interrupt = 1 AND provider_turn_started = 0 AND status = 'cancelling'`,
    )
    .get(earlyStopGraceMs) as { due: number | null };
  return due === null ? null : Number(due);
}

export function enforceEarlyStopGraceTimeout(
  ctx: HostKernelContext,
  nowMs: number,
  graceMs: number = PROTOCOL_LIMITS.EARLY_STOP_GRACE_MS,
): number {
  const stuck = ctx.db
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
    const adapter = ctx.getRegisteredAdapter(r.provider_instance_id);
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

    ctx.withEventSinkTx(
      `agent:${ctx.agentId}`,
      `early_stop_timeout:${r.attempt_id}`,
      nowMs,
      (allocPts) => {
        const cur = ctx.db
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
          ctx.db
            .prepare(
              "UPDATE run_attempts SET status = 'interrupted', pending_interrupt = 0, settled_at_ms = ? WHERE attempt_id = ?",
            )
            .run(nowMs, r.attempt_id);
          const up = ctx.upsertTimelineItemInternal({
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
          ctx.promoteNextQueuedRunIfIdle(r.conversation_id, nowMs);
          return {
            result: true,
            events: eventsForUpsert(ctx.buildSummaryView(r.conversation_id), up.item),
          };
        }

        if (abortRes.outcome === "already_completed") {
          ctx.db
            .prepare(
              "UPDATE run_attempts SET status = 'completed', pending_interrupt = 0, settled_at_ms = ? WHERE attempt_id = ?",
            )
            .run(nowMs, r.attempt_id);
          const up = ctx.upsertTimelineItemInternal({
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
          ctx.promoteNextQueuedRunIfIdle(r.conversation_id, nowMs);
          return {
            result: true,
            events: eventsForUpsert(ctx.buildSummaryView(r.conversation_id), up.item),
          };
        }

        // Setting `status = 'unknown'` with `incident_resolved_at_ms = NULL` automatically holds conversation queue via `isConversationQueueHeld`!
        ctx.db
          .prepare(
            "UPDATE run_attempts SET status = 'unknown', pending_interrupt = 0, failure_reason = 'EARLY_STOP_ABORT_UNCONFIRMED', incident_resolved_at_ms = NULL, settled_at_ms = ? WHERE attempt_id = ?",
          )
          .run(nowMs, r.attempt_id);
        const up = ctx.upsertTimelineItemInternal({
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
          events: eventsForUpsert(ctx.buildSummaryView(r.conversation_id), up.item),
        };
      },
    );
  }
  return handled;
}

export function getRetryableIncident(ctx: HostKernelContext, runId: string): {
  runId: string;
  attemptId: string;
  attemptNo: number;
  status: AttemptStatus;
} | null {
  const row = ctx.db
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

export function retryUnknownRun(ctx: HostKernelContext, input: {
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

  const retryRes = ctx.withEventSinkTx(
    input.principalId,
    input.commandId,
    input.nowMs,
    (allocPts) => {
      const prev = ctx.db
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
      if (ctx.hasOtherActiveOrReservedSlot(input.conversationId, input.runId)) {
        throw new ProtocolInvariantError(
          "CONVERSATION_SLOT_BUSY",
          `Conversation ${input.conversationId} already has an active attempt`,
        );
      }
      const pts = allocPts();
      const prevAttemptId = String(prev.attempt_id);
      supersededAttemptId = prevAttemptId;
      // User explicitly acknowledged the `unknown / needs_user_confirmation` attempt by retrying -> mark previous attempt's incident resolved
      ctx.db
        .prepare(
          "UPDATE run_attempts SET incident_resolved_at_ms = COALESCE(incident_resolved_at_ms, ?) WHERE attempt_id = ?",
        )
        .run(input.nowMs, prevAttemptId);
      // v3.6 Fix 5 (T55): Close any remaining `decision_uncertain` cards on the superseded attempt -> `decision_superseded`!
      const supersededCardEvents = ctx.reprojectUncertainInteractionsForAttemptsInternal(
        [prevAttemptId],
        input.nowMs,
        pts,
        { trailingItemReserveBytes: PROTOCOL_LIMITS.MAX_INLINE_PAYLOAD_BYTES + 512 },
      );

      const nextAttemptId = ctx.spawnAttemptAndStartEffectInternal({
        conversationId: input.conversationId,
        runId: input.runId,
        attemptNo: Number(prev.attempt_no) + 1,
        providerInstanceId: String(prev.provider_instance_id),
        nativeThreadRef: String(prev.native_thread_ref),
        nowMs: input.nowMs,
      });

      const up = ctx.upsertTimelineItemInternal({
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
        events: [...supersededCardEvents, ...eventsForUpsert(up.convSummary, up.item)],
      };
    },
    payloadSha,
  );

  if (supersededAttemptId !== null) {
    ctx.flushOutdatedInteractionProjectionsChunked(
      [supersededAttemptId],
      input.conversationId,
      input.nowMs,
      `retry_post:${input.commandId}:${supersededAttemptId}`,
    );
  }
  return retryRes;
}
