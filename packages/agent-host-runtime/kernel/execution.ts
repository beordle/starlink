import { createHash } from "node:crypto";
import {
  PROTOCOL_LIMITS,
  ProtocolInvariantError,
  assertRoutingIdentifierBounds,
  computeCommandPayloadSha256,
  deriveBoundedAttemptId,
  deriveRunStatus,
  doesDecisionImplySideEffectRisk,
  jsonEscapedStringBytes,
  type AttemptStatus,
  type BlobRef,
  type ConversationFolder,
  type ConversationSummaryView,
  type ConversationSyncMode,
  type EffectLane,
  type InteractionOption,
  type OutboxEffectRecord,
  type PermissionOptionEffect,
  type PtsDomainEvent,
  type PushSignal,
  type RunQueueState,
  type RunStatus,
  type TimelineItemPayload,
} from "@starlink/gateway-contracts/contracts";
import type { HostKernelContext } from "./context.ts";
import {
  assertConversationTitleSize,
  buildUserMessagePayload,
  eventsForUpsert,
} from "./payloadBudget.ts";


export function createConversation(ctx: HostKernelContext, input: {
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
  return ctx.withEventSinkTx(input.principalId, input.commandId, input.nowMs, (allocPts) => {
    assertConversationTitleSize(input.title);
    const providerKind = input.providerKind ?? "acp_native";
    const providerInstanceId = input.providerInstanceId ?? ctx.defaultProviderInstanceId;
    ctx.ensureProviderInstanceRow(providerInstanceId, providerKind);

    const nativeRef = input.nativeThreadRef ?? `native_${input.conversationId}`;
    const existingOwner = ctx.db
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
    ctx.db
      .prepare(
        `INSERT INTO conversations
         (conversation_id, account_id, default_provider_instance_id, default_native_thread_ref, folder, title, pin_order, muted, sync_mode, deleted, max_conv_seq, max_visible_seq, read_visible_seq, timeline_revision, last_activity_at_ms, last_preview_text, updated_pts)
         VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, 0, 0, 0, 0, 1, ?, '', ?)`,
      )
      .run(
        input.conversationId,
        ctx.accountId,
        providerInstanceId,
        nativeRef,
        input.folder ?? "primary",
        input.title,
        input.pinOrder ?? 0,
        input.syncMode ?? "normal",
        input.nowMs,
        pts,
      );
    const summary = ctx.buildSummaryView(input.conversationId);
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

export function markConversationRead(ctx: HostKernelContext, input: {
  principalId: string;
  commandId: string;
  conversationId: string;
  readVisibleSeq: number;
  nowMs: number;
}): ConversationSummaryView {
  assertRoutingIdentifierBounds("commandId", input.commandId);
  assertRoutingIdentifierBounds("conversationId", input.conversationId);
  return ctx.withEventSinkTx(
    input.principalId,
    input.commandId,
    input.nowMs,
    (allocPts) => {
      const cur = ctx.db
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
        return { result: ctx.buildSummaryView(input.conversationId), events: [] };
      }
      const pts = allocPts();
      ctx.db
        .prepare(
          "UPDATE conversations SET read_visible_seq = ?, updated_pts = ? WHERE conversation_id = ?",
        )
        .run(clampedRead, pts, input.conversationId);
      const summary = ctx.buildSummaryView(input.conversationId);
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

export function updateConversationMeta(ctx: HostKernelContext, input: {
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
  return ctx.withEventSinkTx(
    input.principalId,
    input.commandId,
    input.nowMs,
    (allocPts) => {
      const cur = ctx.db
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
        assertConversationTitleSize(input.title);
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
      ctx.db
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
      const summary = ctx.buildSummaryView(input.conversationId);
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

export function spawnAttemptAndStartEffectInternal(ctx: HostKernelContext, input: {
  conversationId: string;
  runId: string;
  attemptNo: number;
  providerInstanceId: string;
  nativeThreadRef: string;
  nowMs: number;
}): string {
  const inst = ctx.db
    .prepare("SELECT provider_kind FROM provider_instances WHERE provider_instance_id = ?")
    .get(input.providerInstanceId) as { provider_kind: string };
  const attemptId = deriveBoundedAttemptId(input.runId, input.attemptNo);
  const executionKey = `exec:turn:${attemptId}`;
  ctx.db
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
  ctx.db
    .prepare(
      `UPDATE runs
       SET queue_state = 'delegated',
           latest_attempt_id = ?
       WHERE run_id = ?`,
    )
    .run(attemptId, input.runId);
  const run = ctx.db
    .prepare("SELECT prompt_text FROM runs WHERE run_id = ?")
    .get(input.runId) as { prompt_text: string };
  ctx.db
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

/**
 * Single SSOT approval side-effect risk query (v3.9 `PermissionDecision`):
 * Zero string-guessing on `selected_option_id`! Reads frozen `selected_decision_effect` (`'grant' | 'deny' | 'unknown'`).
 * Only a verified `'deny'` proves zero approval side-effect risk; `'grant'` or `'unknown'` implies risk once claimed or applied.
 */
export function hasDispatchedApprovalDecisionInternal(ctx: HostKernelContext, attemptId: string): boolean {
  const row = ctx.db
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

export function submitTurn(ctx: HostKernelContext, input: {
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
  return ctx.withEventSinkTx(input.principalId, input.commandId, input.nowMs, (allocPts) => {
    const existingRun = ctx.db
      .prepare("SELECT conversation_id FROM runs WHERE run_id = ?")
      .get(input.runId);
    if (existingRun) {
      throw new ProtocolInvariantError(
        "DUPLICATE_RUN_ID",
        `RunId '${input.runId}' already exists under another commandId`,
        false,
      );
    }
    const conflictingItem = ctx.db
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
    const convRow = ctx.db
      .prepare(
        "SELECT default_provider_instance_id, default_native_thread_ref FROM conversations WHERE conversation_id = ?",
      )
      .get(input.conversationId) as
      | { default_provider_instance_id: string; default_native_thread_ref: string }
      | undefined;
    if (!convRow) throw new ProtocolInvariantError("CONVERSATION_NOT_FOUND", "Missing conv");
    const queueHeld = ctx.isConversationQueueHeld(input.conversationId);

    const busyCountRow = ctx.db
      .prepare(
        `SELECT COUNT(*) AS cnt
         FROM runs r
         LEFT JOIN run_attempts a ON a.attempt_id = r.latest_attempt_id
         WHERE r.conversation_id = ?
           AND (
             r.queue_state = 'queued'
             OR (r.queue_state = 'delegated' AND a.status IN ('pending_dispatch', 'starting', 'running', 'waiting_interaction', 'cancelling'))
           )`,
      )
      .get(input.conversationId) as { cnt: number };

    const ordinalRow = ctx.db
      .prepare(
        "SELECT COALESCE(MAX(ordinal), 0) AS max_ord FROM runs WHERE conversation_id = ?",
      )
      .get(input.conversationId) as { max_ord: number };
    const ordinal = Number(ordinalRow.max_ord) + 1;

    ctx.db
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
      runAttemptId = ctx.spawnAttemptAndStartEffectInternal({
        conversationId: input.conversationId,
        runId: input.runId,
        attemptNo: 1,
        providerInstanceId: convRow.default_provider_instance_id,
        nativeThreadRef: convRow.default_native_thread_ref,
        nowMs: input.nowMs,
      });
    }

    const userUpsert = ctx.upsertTimelineItemInternal({
      conversationId: input.conversationId,
      itemId: input.userItemId,
      runId: input.runId,
      countsAsUnread: false,
      payload: buildUserMessagePayload(input.promptText, input.runId),
      nowMs: input.nowMs,
      pts,
    });

    const assistantUpsert = ctx.upsertTimelineItemInternal({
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
 * v3.8 Probe B & C Fix:
 * - Preserves `expectedRunAttemptId` in canonical `payloadSha256` so Mailbox replays match 100% while mutated targets fail.
 * - Zero pre-transaction mutations! All decision state (`effect_outbox`, `interactions.cancelled_at_ms`, `run_attempts`, `command_receipts`)
 *   commits atomically in ONE `withEventSinkTx`, followed by resumable post-commit projection drain if >22KiB of cards remain.
 */
export function interruptTurn(ctx: HostKernelContext, input: {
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

  const txResult = ctx.withEventSinkTx(
    input.principalId,
    input.commandId,
    input.nowMs,
    (allocPts) => {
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
      const run = ctx.db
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

      // Case 0: Disaster-recovery frozen run (`needs_user_confirmation` or `needs_user_confirmation_in_queue`) explicitly cancelled by user!
      if (queueState === "needs_user_confirmation_in_queue" || attemptStatus === "needs_user_confirmation") {
        const pts = allocPts();
        if (attemptId === null) {
          ctx.db
            .prepare(
              "UPDATE runs SET queue_state = 'cancelled_in_queue', held_incident_resolved_at_ms = ? WHERE run_id = ?",
            )
            .run(input.nowMs, input.runId);
        } else {
          ctx.db
            .prepare(
              "UPDATE run_attempts SET status = 'interrupted', incident_resolved_at_ms = ?, settled_at_ms = ? WHERE attempt_id = ?",
            )
            .run(input.nowMs, input.nowMs, attemptId);
        }
        const cardEvents = attemptId
          ? ctx.reprojectOpenInteractionsForAttemptInternal(attemptId, input.nowMs, pts)
          : [];
        const up = ctx.upsertTimelineItemInternal({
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
        ctx.promoteNextQueuedRunIfIdle(input.conversationId, input.nowMs);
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
              summary: ctx.buildSummaryView(input.conversationId),
            },
          ],
        };
      }

      // Case 1: Queued Run with NO attempt spawned yet (e.g., Run B in T16):
      if (attemptId === null) {
        const pts = allocPts();
        ctx.db
          .prepare("UPDATE runs SET queue_state = 'cancelled_in_queue' WHERE run_id = ?")
          .run(input.runId);
        const up = ctx.upsertTimelineItemInternal({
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
        ctx.promoteNextQueuedRunIfIdle(input.conversationId, input.nowMs);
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
              summary: ctx.buildSummaryView(input.conversationId),
            },
          ],
        };
      }

      // Case 2: Attempt exists in `pending_dispatch` (`provider.turn.start` still `queued` in `effect_outbox`):
      if (attemptStatus === "pending_dispatch") {
        const pts = allocPts();
        ctx.db
          .prepare(
            "UPDATE effect_outbox SET status = 'cancelled_before_dispatch' WHERE run_attempt_id = ? AND effect_type = 'provider.turn.start' AND status = 'queued'",
          )
          .run(attemptId);
        ctx.db
          .prepare(
            "UPDATE run_attempts SET status = 'interrupted', settled_at_ms = ? WHERE attempt_id = ?",
          )
          .run(input.nowMs, attemptId);
        const up = ctx.upsertTimelineItemInternal({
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
        ctx.promoteNextQueuedRunIfIdle(input.conversationId, input.nowMs);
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
              summary: ctx.buildSummaryView(input.conversationId),
            },
          ],
        };
      }

      ctx.prepareInteractionCancellationStateInternal(attemptId, input.nowMs);

      const cancelledInteractionRows = ctx.db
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
        ctx.db
          .prepare(
            "UPDATE run_attempts SET status = 'cancelling', stop_requested_at_ms = COALESCE(stop_requested_at_ms, ?), pending_interrupt = 1, pending_interrupt_at_ms = COALESCE(pending_interrupt_at_ms, ?) WHERE attempt_id = ?",
          )
          .run(input.nowMs, input.nowMs, attemptId);
        const cardEvents = ctx.collectOutdatedInteractionEventsInternal(
          [attemptId],
          input.nowMs,
          pts,
        );
        const summary = ctx.buildSummaryView(input.conversationId);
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
      const activeInterruptEffect = ctx.db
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
      ctx.db
        .prepare(
          "UPDATE run_attempts SET status = 'cancelling', stop_requested_at_ms = COALESCE(stop_requested_at_ms, ?) WHERE attempt_id = ?",
        )
        .run(input.nowMs, attemptId);
      const cardEvents = ctx.collectOutdatedInteractionEventsInternal(
        [attemptId],
        input.nowMs,
        pts,
      );
      const existingInterruptCnt = ctx.db
        .prepare(
          "SELECT COUNT(*) AS cnt FROM effect_outbox WHERE run_attempt_id = ? AND effect_type = 'provider.turn.interrupt'",
        )
        .get(attemptId) as { cnt: number };
      const effectKey =
        Number(existingInterruptCnt.cnt) === 0
          ? `effect:interrupt:${attemptId}`
          : `effect:interrupt:${attemptId}:${input.commandId}`;
      ctx.db
        .prepare(
          `INSERT OR IGNORE INTO effect_outbox
           (effect_key, run_attempt_id, lane, policy, effect_type, payload_json, status)
           VALUES (?, ?, 'control', 'process_bound', 'provider.turn.interrupt', ?, 'queued')`,
        )
        .run(effectKey, attemptId, JSON.stringify({ cancelledInteractionIds }));
      const summary = ctx.buildSummaryView(input.conversationId);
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
    ctx.flushOutdatedInteractionProjectionsChunked(
      [affectedAttemptId],
      input.conversationId,
      input.nowMs,
      `interrupt_post:${input.commandId}:${affectedAttemptId}`,
    );
  }
  return txResult;
}

export function reportFromProviderIfRunCurrent(ctx: HostKernelContext, input: {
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
  const reportRes = ctx.withEventSinkTx<{ applied: boolean }>(
    `agent:${ctx.agentId}`,
    input.reportId,
    input.nowMs,
    (allocPts) => {
      const row = ctx.db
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
        ctx.db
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
          ctx.db
            .prepare(
              "UPDATE run_attempts SET provider_turn_started = 1, pending_interrupt = 0, status = 'cancelling' WHERE attempt_id = ?",
            )
            .run(input.runAttemptId);
          ctx.db
            .prepare(
              `INSERT OR IGNORE INTO effect_outbox
               (effect_key, run_attempt_id, lane, policy, effect_type, payload_json, status)
               VALUES (?, ?, 'control', 'process_bound', 'provider.turn.interrupt', '{}', 'queued')`,
            )
            .run(`effect:interrupt:${input.runAttemptId}`, input.runAttemptId);
        } else {
          ctx.db
            .prepare(
              "UPDATE run_attempts SET provider_turn_started = 1, status = CASE WHEN status IN ('pending_dispatch', 'starting') THEN 'running' ELSE status END WHERE attempt_id = ?",
            )
            .run(input.runAttemptId);
        }
        const nextStatus: RunStatus = hadPendingInterrupt ? "cancelling" : "running";
        const up = ctx.upsertTimelineItemInternal({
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
          events: eventsForUpsert(up.convSummary, up.item),
        };
      }

      if (m.kind === "interaction_requested") {
        if (curStatus === "cancelling") {
          return { result: { applied: false }, events: [] };
        }
        const rawFallbackIxId = `ix:${ctx.agentId}:${input.runAttemptId}:${pts}`;
        const resolvedInteractionId =
          m.interactionId && m.interactionId.length > 0
            ? m.interactionId
            : jsonEscapedStringBytes(rawFallbackIxId) <= 256
              ? rawFallbackIxId
              : `ix_h_${createHash("sha256").update(rawFallbackIxId, "utf8").digest("hex")}:${pts}~`;
        assertRoutingIdentifierBounds("interactionId", resolvedInteractionId);
        ctx.db
          .prepare(
            "UPDATE run_attempts SET provider_turn_started = 1, status = 'waiting_interaction' WHERE attempt_id = ?",
          )
          .run(input.runAttemptId);
        const insIx = ctx.db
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
        const up = ctx.projectInteractionCardInternal(
          interactionUid,
          true,
          input.nowMs,
          pts,
        );
        const push: PushSignal = {
          pushId: `push:${ctx.agentId}:${pts}`,
          accountId: ctx.accountId,
          agentId: ctx.agentId,
          conversationId: input.conversationId,
          convSeq: up.item.convSeq,
          pts,
          priority: "high_approval",
          summary: m.promptPreview,
        };
        return {
          result: { applied: true },
          events: eventsForUpsert(up.convSummary, up.item),
          pushes: up.convSummary.muted
            ? []
            : [{ signal: push, targetInteractionId: String(interactionUid) }],
        };
      }

      if (m.kind === "interaction_applied") {
        const ix = ctx.db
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
        ctx.db
          .prepare(
            "UPDATE interactions SET provider_applied_at_ms = ? WHERE interaction_uid = ?",
          )
          .run(input.nowMs, ixUid);

        const otherPending = ctx.db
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
        ctx.db
          .prepare(
            `UPDATE run_attempts
             SET status = ?,
                 side_effect_may_have_started = CASE WHEN ? = 1 THEN 1 ELSE side_effect_may_have_started END
             WHERE attempt_id = ?`,
          )
          .run(nextAttemptStatus, impliesRisk ? 1 : 0, input.runAttemptId);
        const up = ctx.projectInteractionCardInternal(
          ixUid,
          false,
          input.nowMs,
          pts,
        );
        return {
          result: { applied: true },
          events: eventsForUpsert(up.convSummary, up.item),
        };
      }

      // `turn_finished`:
      const dispatchedApproval = hasDispatchedApprovalDecisionInternal(ctx, input.runAttemptId);
      if (dispatchedApproval) {
        ctx.db
          .prepare(
            "UPDATE run_attempts SET side_effect_may_have_started = 1 WHERE attempt_id = ?",
          )
          .run(input.runAttemptId);
      }

      ctx.db
        .prepare(
          "UPDATE run_attempts SET status = ?, failure_reason = ?, incident_resolved_at_ms = NULL, settled_at_ms = ? WHERE attempt_id = ?",
        )
        .run(m.outcome, m.failureReason ?? null, input.nowMs, input.runAttemptId);
      // Cancel any still-queued respond effects on settlement
      ctx.db
        .prepare(
          "UPDATE effect_outbox SET status = 'cancelled_before_dispatch' WHERE run_attempt_id = ? AND status = 'queued'",
        )
        .run(input.runAttemptId);
      const cardEvents = ctx.reprojectOpenInteractionsForAttemptInternal(
        input.runAttemptId,
        input.nowMs,
        pts,
      );
      const countsAsUnread = m.outcome === "completed" || m.outcome === "failed";
      const up = ctx.upsertTimelineItemInternal({
        conversationId: input.conversationId,
        itemId: String(row.assistant_item_id),
        runId: input.runId,
        runAttemptId: input.runAttemptId,
        countsAsUnread,
        payload: {
          kind: "assistant_message",
          runId: input.runId,
          attemptId: input.runAttemptId,
          status: m.outcome,
          ...(m.failureReason ? { errorCode: m.failureReason } : {}),
          textPreview: m.textPreview,
        },
        nowMs: input.nowMs,
        pts,
      });
      ctx.promoteNextQueuedRunIfIdle(input.conversationId, input.nowMs);
      const summary = ctx.buildSummaryView(input.conversationId);
      const events = [...cardEvents, ...eventsForUpsert(summary, up.item)];
      const pushes =
        !summary.muted && countsAsUnread
          ? [
              {
                signal: {
                  pushId: `push:${ctx.agentId}:${pts}`,
                  accountId: ctx.accountId,
                  agentId: ctx.agentId,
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
    ctx.flushOutdatedInteractionProjectionsChunked(
      [input.runAttemptId],
      input.conversationId,
      input.nowMs,
      `finish_post:${input.reportId}:${input.runAttemptId}`,
    );
  }
  return reportRes;
}

export function promoteNextQueuedRunIfIdle(ctx: HostKernelContext, conversationId: string, nowMs: number): void {
  if (ctx.isConversationQueueHeld(conversationId)) return;
  if (ctx.hasOtherActiveOrReservedSlot(conversationId)) return;

  const nextQueued = ctx.db
    .prepare(
      "SELECT run_id FROM runs WHERE conversation_id = ? AND queue_state = 'queued' ORDER BY ordinal ASC LIMIT 1",
    )
    .get(conversationId) as { run_id: string } | undefined;
  if (nextQueued) {
    const conv = ctx.db
      .prepare(
        "SELECT default_provider_instance_id, default_native_thread_ref FROM conversations WHERE conversation_id = ?",
      )
      .get(conversationId) as {
      default_provider_instance_id: string;
      default_native_thread_ref: string;
    };
    ctx.spawnAttemptAndStartEffectInternal({
      conversationId,
      runId: nextQueued.run_id,
      attemptNo: 1,
      providerInstanceId: conv.default_provider_instance_id,
      nativeThreadRef: conv.default_native_thread_ref,
      nowMs,
    });
  }
}

/** `startTurns` 为假时不启动新任务，停止与审批照常派发。 */
export function stepEffectWorker(
  ctx: HostKernelContext,
  laneFilter: EffectLane | undefined,
  nowMs: number,
  opts: { readonly startTurns: boolean } = { startTurns: true },
): OutboxEffectRecord | null {
  ctx.assertAuthorityLeaseValid(nowMs);
  const holdRow = ctx.db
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
    WHERE e.status = 'queued'${opts.startTurns ? "" : " AND e.effect_type <> 'provider.turn.start'"}
  `;
  const candidates = (
    laneFilter
      ? ctx.db.prepare(`${baseSql} AND e.lane = ? ORDER BY e.effect_id ASC`).all(laneFilter)
      : ctx.db
          .prepare(
            `${baseSql} ORDER BY CASE e.lane WHEN 'control' THEN 0 WHEN 'turns' THEN 1 ELSE 2 END, e.effect_id ASC`,
          )
          .all()
  ) as Record<string, unknown>[];

  // v3.5 P0 Fix (Probe 02): Only claim effects whose bound `provider_instance_id` is registered in memory!
  // Never dispatch an effect bound to instance `A` onto `defaultProvider`!
  const row = candidates.find((c) =>
    ctx.hasRegisteredAdapter(String(c.provider_instance_id)),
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
  const adapter = ctx.getRegisteredAdapter(providerInstanceId)!;

  // Atomic dispatch-ownership claim transaction (T36, T42 & Probe 01):
  let retiredInsteadOfStarted = false;
  ctx.db.exec("BEGIN IMMEDIATE");
  try {
    const freshAttempt = ctx.db
      .prepare("SELECT status FROM run_attempts WHERE attempt_id = ?")
      .get(runAttemptId) as { status: AttemptStatus };
    if (
      effectType === "provider.interaction.respond" &&
      !["running", "waiting_interaction"].includes(freshAttempt.status)
    ) {
      // Attempt already moved to `cancelling` or terminal -> atomically mark `cancelled_before_dispatch` with ZERO dispatch! (T42)
      ctx.db
        .prepare(
          "UPDATE effect_outbox SET status = 'cancelled_before_dispatch' WHERE effect_id = ? AND status = 'queued'",
        )
        .run(effectId);
      retiredInsteadOfStarted = true;
    } else {
      const claimUpd = ctx.db
        .prepare(
          "UPDATE effect_outbox SET status = 'started', claimed_at_ms = ? WHERE effect_id = ? AND status = 'queued'",
        )
        .run(nowMs, effectId);
      if (Number(claimUpd.changes) !== 1) {
        retiredInsteadOfStarted = true;
      } else if (effectType === "provider.turn.start") {
        ctx.db
          .prepare(
            "UPDATE run_attempts SET status = CASE WHEN status = 'pending_dispatch' THEN 'starting' ELSE status END WHERE attempt_id = ?",
          )
          .run(runAttemptId);
      } else if (effectType === "provider.interaction.respond") {
        // Consult frozen `selected_decision_effect` SSOT (zero string guessing!):
        const ixDecision = ctx.db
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
          ctx.db
            .prepare(
              "UPDATE run_attempts SET side_effect_may_have_started = 1 WHERE attempt_id = ?",
            )
            .run(runAttemptId);
        }
      }
    }
    ctx.db.exec("COMMIT");
  } catch (err) {
    ctx.db.exec("ROLLBACK");
    throw err;
  }

  if (retiredInsteadOfStarted) {
    return stepEffectWorker(ctx, laneFilter, nowMs, opts);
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

  ctx.db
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

export function simulateProviderStartThenCrashBeforeCommit(ctx: HostKernelContext, nowMs: number): void {
  ctx.assertAuthorityLeaseValid(nowMs);
  const row = ctx.db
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
  const adapter = ctx.getRegisteredAdapter(String(row.provider_instance_id));
  if (!adapter) {
    throw new ProtocolInvariantError(
      "PROVIDER_INSTANCE_NOT_REGISTERED",
      `Provider instance ${String(row.provider_instance_id)} is not registered`,
    );
  }
  ctx.db.exec("BEGIN IMMEDIATE");
  ctx.db
    .prepare("UPDATE effect_outbox SET status = 'started', claimed_at_ms = ? WHERE effect_id = ?")
    .run(nowMs, Number(row.effect_id));
  ctx.db
    .prepare("UPDATE run_attempts SET status = 'running' WHERE attempt_id = ?")
    .run(attemptId);
  ctx.db.exec("COMMIT");

  const payload = JSON.parse(String(row.payload_json)) as Record<string, string>;
  adapter.startTurn({
    executionKey: String(row.turn_execution_key),
    nativeThreadRef: String(row.native_thread_ref),
    runId: String(row.run_id),
    runAttemptId: attemptId,
    prompt: payload.prompt!,
  });
}

export function emitFutureUnknownEventForTest(ctx: HostKernelContext, input: {
  conversationId: string;
  itemId: string;
  futureItemKind: string;
  includeUnknownTopLevelEvent?: boolean;
  unknownTopLevelCritical?: boolean;
  nowMs: number;
}): void {
  ctx.withEventSinkTx(`agent:${ctx.agentId}`, `future:${input.itemId}`, input.nowMs, (allocPts) => {
    const pts = allocPts();
    const conv = ctx.db
      .prepare("SELECT max_conv_seq, timeline_revision FROM conversations WHERE conversation_id = ?")
      .get(input.conversationId) as { max_conv_seq: number; timeline_revision: number };
    const convSeq = Number(conv.max_conv_seq) + 1;
    const nextRev = Number(conv.timeline_revision) + 1;
    const futurePayload = {
      kind: input.futureItemKind,
      futureField: "v3_subagent_dag",
    } as unknown as TimelineItemPayload;
    ctx.db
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
    ctx.db
      .prepare(
        "UPDATE conversations SET max_conv_seq = ?, timeline_revision = ?, updated_pts = ? WHERE conversation_id = ?",
      )
      .run(convSeq, nextRev, pts, input.conversationId);
    const summary = ctx.buildSummaryView(input.conversationId);
    const events: PtsDomainEvent[] = [
      {
        eventKind: "item_upsert",
        conversationId: input.conversationId,
        targetId: input.itemId,
        item: {
          agentId: ctx.agentId,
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

export function submitBulkItemsInSingleTx(ctx: HostKernelContext, input: {
  principalId: string;
  commandId: string;
  conversationId: string;
  items: { itemId: string; text: string }[];
  nowMs: number;
}): number {
  return ctx.withEventSinkTx(input.principalId, input.commandId, input.nowMs, (allocPts) => {
    const pts = allocPts();
    const events: PtsDomainEvent[] = [];
    let latestSummary: ConversationSummaryView | null = null;
    for (const it of input.items) {
      const up = ctx.upsertTimelineItemInternal({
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
