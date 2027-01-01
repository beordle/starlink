import {
  PROTOCOL_LIMITS,
  ProtocolInvariantError,
  assertRoutingIdentifierBounds,
  computeCommandPayloadSha256,
  deriveInteractionCardState,
  doesDecisionImplySideEffectRisk,
  type AttemptStatus,
  type ConversationSummaryView,
  type InteractionOption,
  type OutboxEffectStatus,
  type PermissionOptionEffect,
  type PtsDomainEvent,
  type TimelineItemPayload,
  type TimelineItemView,
} from "@starlink/gateway-contracts/contracts";
import type { HostKernelContext } from "./context.ts";
import {
  eventsForUpsert,
  fitEventsConvSummariesToByteBudget,
} from "./payloadBudget.ts";


export function getDerivedInteractionStateByUid(
  ctx: HostKernelContext,
  interactionUid: number,
): ReturnType<typeof deriveInteractionCardState> | null {
  const row = ctx.db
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

/**
 * Projects a relational `interactions` row into `timeline_items` via pure `deriveInteractionCardState`!
 */
export function projectInteractionCardInternal(
  ctx: HostKernelContext,
  interactionUid: number,
  countsAsUnread: boolean,
  nowMs: number,
  pts: number,
): { item: TimelineItemView; convSummary: ConversationSummaryView } {
  const row = ctx.db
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

  return ctx.upsertTimelineItemInternal({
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

/**
 * Re-projects open/unapplied interactions for an attempt using `deriveInteractionCardState`!
 * Note: If an interaction's `respond` effect was ALREADY dispatched (`started | completed`),
 * `deriveInteractionCardState` returns `'decision_accepted'` (NOT `'cancelled'`) so UI never lies! (T42)
 */
export function isInteractionProjectionOutdatedInternal(ctx: HostKernelContext, interactionUid: number): boolean {
  const derived = ctx.getDerivedInteractionStateByUid(interactionUid);
  if (!derived) return false;
  const row = ctx.db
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

export function prepareInteractionCancellationStateInternal(ctx: HostKernelContext, attemptId: string, nowMs: number): void {
  ctx.db
    .prepare(
      `UPDATE effect_outbox
       SET status = 'cancelled_before_dispatch'
       WHERE run_attempt_id = ?
         AND effect_type = 'provider.interaction.respond'
         AND status = 'queued'`,
    )
    .run(attemptId);
  ctx.db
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
export function flushOutdatedInteractionProjectionsChunked(
  ctx: HostKernelContext,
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
    const candidates = ctx.db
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
      ctx.isInteractionProjectionOutdatedInternal(Number(c.interaction_uid)),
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
    ctx.withEventSinkTx(
      `agent:${ctx.agentId}`,
      `${commandPrefix}:card_chunk:${chunkIdx}`,
      nowMs,
      (allocPts) => {
        const pts = allocPts();
        const events: PtsDomainEvent[] = [];
        for (const c of outdated) {
          const uid = Number(c.interaction_uid);
          if (!ctx.isInteractionProjectionOutdatedInternal(uid)) continue;
          ctx.db.exec("SAVEPOINT sp_drain_card");
          const up = ctx.projectInteractionCardInternal(uid, false, nowMs, pts);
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
            ctx.db.exec("ROLLBACK TO sp_drain_card; RELEASE sp_drain_card");
            break;
          }
          ctx.db.exec("RELEASE sp_drain_card");
          events.push(ev);
        }
        if (events.length === 0) return { result: true, events: [] };
        madeProgress = true;
        events.push({
          eventKind: "conv_upsert",
          conversationId,
          targetId: conversationId,
          summary: ctx.buildSummaryView(conversationId),
        });
        return {
          result: true,
          events: fitEventsConvSummariesToByteBudget(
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

export function collectOutdatedInteractionEventsInternal(
  ctx: HostKernelContext,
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
  const rows = ctx.db
    .prepare(`SELECT interaction_uid FROM interactions WHERE attempt_id IN (${placeholders})`)
    .all(...attemptIds) as { interaction_uid: number }[];
  const extraEvents: PtsDomainEvent[] = [];
  for (const r of rows) {
    const uid = Number(r.interaction_uid);
    if (!ctx.isInteractionProjectionOutdatedInternal(uid)) continue;
    ctx.db.exec("SAVEPOINT sp_inline_card");
    const up = ctx.projectInteractionCardInternal(uid, false, nowMs, pts);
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
      ctx.db.exec("ROLLBACK TO sp_inline_card; RELEASE sp_inline_card");
      break;
    }
    ctx.db.exec("RELEASE sp_inline_card");
    extraEvents.push(ev);
  }
  return extraEvents;
}

export function reprojectOpenInteractionsForAttemptInternal(
  ctx: HostKernelContext,
  attemptId: string,
  nowMs: number,
  pts: number,
): PtsDomainEvent[] {
  ctx.prepareInteractionCancellationStateInternal(attemptId, nowMs);
  return ctx.collectOutdatedInteractionEventsInternal([attemptId], nowMs, pts, {
    trailingItemReserveBytes: PROTOCOL_LIMITS.MAX_INLINE_PAYLOAD_BYTES + 512,
  });
}

export function reprojectUncertainInteractionsForAttemptsInternal(
  ctx: HostKernelContext,
  attemptIds: readonly string[],
  nowMs: number,
  pts: number,
  opts?: {
    readonly priorEvents?: readonly PtsDomainEvent[];
    readonly trailingItemReserveBytes?: number;
  },
): PtsDomainEvent[] {
  return ctx.collectOutdatedInteractionEventsInternal(attemptIds, nowMs, pts, opts);
}

export function cancelPendingInteractionCardsChunked(
  ctx: HostKernelContext,
  attemptId: string,
  conversationId: string,
  nowMs: number,
  recoveryPrefix: string,
): void {
  let chunkIdx = 0;
  while (true) {
    const actionable = ctx.db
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
    ctx.withEventSinkTx(
      `agent:${ctx.agentId}`,
      `${recoveryPrefix}:card_chunk:${chunkIdx}`,
      nowMs,
      (allocPts) => {
        const pts = allocPts();
        const events: PtsDomainEvent[] = [];
        for (const c of chunk) {
          const uid = Number(c.interaction_uid);
          ctx.db
            .prepare(
              `UPDATE effect_outbox SET status = 'cancelled_before_dispatch'
               WHERE effect_id = (SELECT respond_effect_id FROM interactions WHERE interaction_uid = ?)
                 AND status = 'queued'`,
            )
            .run(uid);
          ctx.db
            .prepare("UPDATE interactions SET cancelled_at_ms = ? WHERE interaction_uid = ?")
            .run(nowMs, uid);
          const up = ctx.projectInteractionCardInternal(uid, false, nowMs, pts);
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
          summary: ctx.buildSummaryView(conversationId),
        });
        return { result: true, events };
      },
    );
  }
}

export function resolveInteraction(ctx: HostKernelContext, input: {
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
  return ctx.withEventSinkTx(input.principalId, input.commandId, input.nowMs, (allocPts) => {
    const syncRow = ctx.db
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
    const itemRow = ctx.db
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

    const ixRow = ctx.db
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
    const currentCardState = ctx.getDerivedInteractionStateByUid(interactionUid);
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
    const insEffect = ctx.db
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

    ctx.db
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

    const up = ctx.projectInteractionCardInternal(
      interactionUid,
      false,
      input.nowMs,
      pts,
    );

    return {
      result: up.item,
      events: eventsForUpsert(up.convSummary, up.item),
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
