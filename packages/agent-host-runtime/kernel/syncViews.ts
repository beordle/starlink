import { createHash } from "node:crypto";
import {
  PROTOCOL_LIMITS,
  ProtocolInvariantError,
  compactWireConversations,
  computeRecoveryScopeDigest,
  deriveRunStatus,
  type AttemptStatus,
  type ChatListSortTuple,
  type ConversationFolder,
  type ConversationSummaryView,
  type ExpectedRecoveryScope,
  type GetDifferenceResponse,
  type PtsCommitBatch,
  type PtsDomainEvent,
  type RunPromptDetailView,
  type RunQueueState,
  type RunStatus,
  type TimelineItemPayload,
  type TimelineItemView,
} from "@starlink/gateway-contracts/contracts";
import type { HostKernelContext } from "./context.ts";
import { assembleConversationSummaryView } from "./payloadBudget.ts";
import { BLOCKING_ATTEMPT_INCIDENT_SQL } from "./types.ts";


export function getRunPromptDetail(ctx: HostKernelContext, input: {
  principalId: string;
  conversationId: string;
  runId: string;
}): RunPromptDetailView {
  if (input.principalId !== ctx.accountId && input.principalId !== `agent:${ctx.agentId}`) {
    throw new ProtocolInvariantError("AUTH_FORBIDDEN", "Account mismatch", false);
  }
  const row = ctx.db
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
  const userItemRow = ctx.db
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
    agentId: ctx.agentId,
    eventLogId: ctx.syncMeta.eventLogId,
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

/**
 * Single shared SSOT reader for conversation recovery authorization targets (`v5.0` Probe A):
 * Used identically by `getConversationRecoveryScope` (render-time binding) and `resumeConversationQueue` (write-TX verification).
 */
export function readConversationRecoveryTargetsInternal(ctx: HostKernelContext, conversationId: string): {
  scope: ExpectedRecoveryScope;
  heldQueueRows: { run_id: string; assistant_item_id: string }[];
  blockingAttempts: { attempt_id: string }[];
} {
  const conv = ctx.db
    .prepare("SELECT 1 AS ok FROM conversations WHERE conversation_id = ? AND deleted = 0")
    .get(conversationId);
  if (!conv) {
    throw new ProtocolInvariantError(
      "CONVERSATION_NOT_FOUND",
      `Missing ${conversationId}`,
      false,
    );
  }
  const log = ctx.syncMeta.eventLogId;
  const heldQueueRows = ctx.db
    .prepare(
      `SELECT run_id, assistant_item_id FROM runs
       WHERE conversation_id = ? AND queue_state = 'needs_user_confirmation_in_queue'
       ORDER BY ordinal ASC`,
    )
    .all(conversationId) as { run_id: string; assistant_item_id: string }[];
  const blockingAttempts = ctx.db
    .prepare(
      `SELECT a.attempt_id
       FROM run_attempts a
       JOIN runs r ON r.run_id = a.run_id
       WHERE r.conversation_id = ?
         AND a.incident_resolved_at_ms IS NULL
         AND ${BLOCKING_ATTEMPT_INCIDENT_SQL.replaceAll("status", "a.status").replaceAll("failure_reason", "a.failure_reason").replaceAll("side_effect_may_have_started", "a.side_effect_may_have_started")}
       ORDER BY r.ordinal ASC, a.attempt_no ASC`,
    )
    .all(conversationId) as { attempt_id: string }[];
  const ids = heldQueueRows.map((r) => r.run_id);
  const blockingAttemptIds = blockingAttempts.map((a) => a.attempt_id);
  const scopeDigest = computeRecoveryScopeDigest({
    log,
    ids,
    blockingAttemptIds,
  });
  return {
    scope: {
      log,
      ids,
      blockingAttemptIds,
      scopeDigest,
    },
    heldQueueRows,
    blockingAttempts,
  };
}

export function getConversationRecoveryScope(ctx: HostKernelContext, conversationId: string): ExpectedRecoveryScope {
  return ctx.readConversationRecoveryTargetsInternal(conversationId).scope;
}

export function buildSummaryView(ctx: HostKernelContext, conversationId: string): ConversationSummaryView {
  const row = ctx.db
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

  const openRuns = ctx.db
    .prepare(
      `SELECT r.run_id, r.queue_state, r.latest_attempt_id, a.status AS attempt_status
       FROM runs r
       LEFT JOIN run_attempts a ON a.attempt_id = r.latest_attempt_id
       WHERE r.conversation_id = ?
         AND (
           r.queue_state = 'queued'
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

  return assembleConversationSummaryView({
        agentId: ctx.agentId,
    row,
    nonTerminal,
    queueHeld: ctx.isConversationQueueHeld(conversationId),
  });
}

export function hasPendingApprovals(ctx: HostKernelContext): boolean {
  const row = ctx.db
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

/** 是否有任务已交给引擎、尚未结束。排队中的任务只在本地数据里，换进程后照常继续。 */
export function hasTurnInProgress(ctx: HostKernelContext): boolean {
  return (
    ctx.db
      .prepare(
        `SELECT 1 FROM run_attempts
         WHERE status IN ('starting', 'running', 'waiting_interaction', 'cancelling') LIMIT 1`,
      )
      .get() !== undefined
  );
}

/**
 * 是否还有不必等用户就会继续的任务：已交给引擎或等待审批的，以及排在未被暂停的队列里的。
 * 云端大脑据此报告忙闲（规范 §6.7 第 5 点）；队列因故暂停时，要等用户确认，不需要大脑一直运行。
 */
export function hasUnfinishedWork(ctx: HostKernelContext): boolean {
  const isActive = ctx.db
    .prepare(
      `SELECT 1 FROM run_attempts
       WHERE status IN ('pending_dispatch', 'starting', 'running', 'waiting_interaction', 'cancelling')
       LIMIT 1`,
    )
    .get();
  if (isActive) return true;
  const queued = ctx.db
    .prepare("SELECT DISTINCT conversation_id FROM runs WHERE queue_state = 'queued'")
    .all() as { conversation_id: string }[];
  return queued.some((row) => !ctx.isConversationQueueHeld(row.conversation_id));
}

export function loadOlderConversations(ctx: HostKernelContext, input: {
  folder: ConversationFolder;
  beforeTuple: ChatListSortTuple;
  limit: number;
}): { conversations: ConversationSummaryView[]; nextHole: ChatListSortTuple | null } {
  const safeLimit = Number.isFinite(input.limit)
    ? Math.max(1, Math.min(200, Math.floor(input.limit)))
    : 50;
  const rows = ctx.db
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
      safeLimit + 1,
    ) as { conversation_id: string }[];
  const hasMore = rows.length > safeLimit;
  const slice = hasMore ? rows.slice(0, safeLimit) : rows;
  const conversations = slice.map((r) => ctx.buildSummaryView(r.conversation_id));
  const last = conversations.at(-1);
  return {
    conversations,
    nextHole:
      hasMore && last
        ? {
            pinOrder: last.pinOrder,
            lastActivityAtMs: last.lastActivityAtMs,
            agentId: ctx.agentId,
            conversationId: last.conversationId,
          }
        : null,
  };
}

export function getDifference(ctx: HostKernelContext, input: {
  eventLogId: string | null;
  afterPts: number | null;
  maxBytes?: number;
  hotWindowLimit?: number;
}): GetDifferenceResponse {
  const rawMaxBytes = input.maxBytes ?? PROTOCOL_LIMITS.MAX_DIFF_BATCH_BYTES;
  if (!Number.isFinite(rawMaxBytes) || rawMaxBytes < PROTOCOL_LIMITS.MAX_PTS_BATCH_BYTES) {
    throw new ProtocolInvariantError(
      "INVALID_MAX_BYTES_BUDGET",
      `maxBytes (${rawMaxBytes}) must be >= MAX_PTS_BATCH_BYTES (${PROTOCOL_LIMITS.MAX_PTS_BATCH_BYTES})`,
    );
  }
  const maxBytes = Math.min(rawMaxBytes, PROTOCOL_LIMITS.MAX_DIFF_BATCH_BYTES * 2);
  const rawHotLimit = input.hotWindowLimit ?? PROTOCOL_LIMITS.HOT_WINDOW_TOP_CONVERSATIONS;
  const hotLimit = Number.isFinite(rawHotLimit)
    ? Math.max(1, Math.min(200, Math.floor(rawHotLimit)))
    : PROTOCOL_LIMITS.HOT_WINDOW_TOP_CONVERSATIONS;
  const meta = ctx.syncMeta;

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
    const convRows = ctx.db
      .prepare(`${topConvsCte} SELECT * FROM top_convs`)
      .all(fetchLimit, fetchLimit, fetchLimit) as Record<string, unknown>[];

    const runRows = ctx.db
      .prepare(
        `${topConvsCte}
         SELECT r.conversation_id, r.run_id, r.queue_state, r.latest_attempt_id, a.status AS attempt_status
         FROM runs r
         LEFT JOIN run_attempts a ON a.attempt_id = r.latest_attempt_id
         WHERE r.conversation_id IN (SELECT conversation_id FROM top_convs)
           AND (
             r.queue_state = 'queued'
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

    const heldRows = ctx.db
      .prepare(
        `${topConvsCte}
         SELECT DISTINCT r.conversation_id
         FROM run_attempts a
         JOIN runs r ON r.run_id = a.run_id
         WHERE r.conversation_id IN (SELECT conversation_id FROM top_convs)
           AND a.incident_resolved_at_ms IS NULL
           AND ${BLOCKING_ATTEMPT_INCIDENT_SQL.replaceAll("status", "a.status").replaceAll("failure_reason", "a.failure_reason").replaceAll("side_effect_may_have_started", "a.side_effect_may_have_started")}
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
      return assembleConversationSummaryView({
        agentId: ctx.agentId,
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
                agentId: ctx.agentId,
                conversationId: last.conversationId,
              }
            : {
                pinOrder: Number.MAX_SAFE_INTEGER,
                lastActivityAtMs: Number.MAX_SAFE_INTEGER,
                agentId: ctx.agentId,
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
        agentId: ctx.agentId,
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
      agentId: ctx.agentId,
      eventLogId: meta.eventLogId,
      snapshotPts: meta.lastPts,
      conversations: snapState.conversations,
      chatListHole: snapState.chatListHoles.primary ?? null,
      chatListHoles: snapState.chatListHoles,
    };
  }

  const batchRows = ctx.db
    .prepare(
      "SELECT pts, events_json, byte_size FROM pts_batches WHERE pts > ? ORDER BY pts ASC LIMIT 200",
    )
    .all(input.afterPts) as { pts: number; events_json: string; byte_size: number }[];

  if (batchRows.length === 0) {
    return {
      kind: "delta",
      agentId: ctx.agentId,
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
      agentId: ctx.agentId,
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

export function insertExactSizedBatchForTest(ctx: HostKernelContext, targetBytes: number, nowMs: number): number {
  if (targetBytes > PROTOCOL_LIMITS.MAX_PTS_BATCH_BYTES) {
    throw new RangeError("Exceeds 32KiB");
  }
  ctx.db.exec("BEGIN IMMEDIATE");
  const pts = ctx.syncMeta.lastPts + 1;
  ctx.db.prepare("UPDATE sync_state SET last_pts = ? WHERE singleton_id = 1").run(pts);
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
        agentId: ctx.agentId,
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
  ctx.db
    .prepare("INSERT INTO pts_batches (pts, events_json, byte_size) VALUES (?, ?, ?)")
    .run(pts, json, actualBytes);
  ctx.db.exec("COMMIT");
  return actualBytes;
}

export function getTimelineRange(ctx: HostKernelContext, input: {
  conversationId: string;
  fromSeq: number;
  toSeq: number;
}): { timelineRevision: number; items: TimelineItemView[] } {
  const conv = ctx.buildSummaryView(input.conversationId);
  const rows = ctx.db
    .prepare(
      `SELECT * FROM timeline_items
       WHERE conversation_id = ? AND conv_seq >= ? AND conv_seq <= ?
       ORDER BY conv_seq ASC
       LIMIT 200`,
    )
    .all(input.conversationId, input.fromSeq, input.toSeq) as Record<string, unknown>[];
  return {
    timelineRevision: conv.timelineRevision,
    items: rows.map((r) => ({
      agentId: ctx.agentId,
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
