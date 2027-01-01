import type { MailboxConsumeOutcome } from "@starlink/gateway-contracts";
import {
  PROTOCOL_LIMITS,
  ProtocolInvariantError,
  computeCommandPayloadSha256,
  getMaxOfflineCommandTtlMs,
  isRemainingExecutionBudgetExpired,
  type CommandReceiptStatus,
  type MailboxCommand,
  type MailboxTurnSubmitCommand,
  type RunStatus,
  type TimelineItemPayload,
} from "@starlink/gateway-contracts/contracts";
import type { HostKernelContext } from "./context.ts";
import {
  buildUserMessagePayload,
  eventsForUpsert,
} from "./payloadBudget.ts";


export function hasCommandReceipt(ctx: HostKernelContext, principalId: string, commandId: string, expectedPayloadSha256?: string): boolean {
  const row = ctx.db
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
export function reconcileOrCloseCommandEligibility(ctx: HostKernelContext, input: {
  principalId: string;
  commandId: string;
  submittedEventLogId: string | null;
  dispatchedEventLogId?: string | null;
  commandCreatedAtMs?: number;
  payloadSha256: string;
  nowMs: number;
}): { status: CommandReceiptStatus } {
  ctx.assertAuthorityLeaseValid(input.nowMs);
  if (input.principalId !== ctx.accountId && input.principalId !== `agent:${ctx.agentId}`) {
    throw new ProtocolInvariantError("AUTH_FORBIDDEN", "Account mismatch", false);
  }
  ctx.db.exec("BEGIN IMMEDIATE");
  try {
    const metaRow = ctx.db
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

    const existing = ctx.db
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
      // 只有 `committed` 回执在跨灾备时间线上单调有效；旧时间线留下的 `expired_closed` 无法排除
      // 指令曾在另一条兄弟灾备时间线上已提交执行（见 specs/recovery.qnt 与 test/recovery-branched-dr.test.ts）。
      const status: CommandReceiptStatus =
        existing.receipt_status === "expired_closed" && hasLogGenerationGap
          ? "indeterminate_closed"
          : existing.receipt_status;
      ctx.db.exec("COMMIT");
      return { status };
    }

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

    ctx.db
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
    ctx.db.exec("COMMIT");
    return { status: closedStatus };
  } catch (err) {
    ctx.db.exec("ROLLBACK");
    throw err;
  }
}

export function recordExpiredClaimedCommandNotice(ctx: HostKernelContext, input: {
  clientCommandId: string;
  command: MailboxCommand;
  nowMs: number;
}): boolean {
  const convExists = ctx.db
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
  ctx.withEventSinkTx(
    ctx.accountId,
    `expired_notice:${input.clientCommandId}`,
    input.nowMs,
    (allocPts) => {
      const pts = allocPts();
      const up = ctx.upsertTimelineItemInternal({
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
        events: eventsForUpsert(up.convSummary, up.item),
      };
    },
    noticeSha,
  );
  return true;
}

export function consumeMailboxCommand(ctx: HostKernelContext, input: {
  clientCommandId: string;
  submittedEventLogId: string | null;
  dispatchedEventLogId?: string | null;
  expectedHostEventLogId?: string | null;
  /** 停止所针对的时间线，由网关按信箱里的提交确定；缺省时以用户的视图为准。 */
  targetEventLogId?: string | null;
  commandCreatedAtMs?: number;
  ttlExpiredAtGateway?: boolean;
  claimNowMs?: number;
  remainingBudgetMs?: number;
  monotonicElapsedSinceClaimMs?: number;
  claimDispatchedAtMonotonicMs?: number;
  command: MailboxCommand;
}): MailboxConsumeOutcome {
  const payloadSha = computeCommandPayloadSha256(input.command);
  const monoNow = ctx.nowMonotonicMs();
  const localMonotonicElapsedMs =
    input.claimDispatchedAtMonotonicMs !== undefined && monoNow !== undefined
      ? Math.max(0, monoNow - input.claimDispatchedAtMonotonicMs)
      : 0;
  const effectiveElapsedSinceClaimMs = Math.max(
    input.monotonicElapsedSinceClaimMs ?? 0,
    localMonotonicElapsedMs,
  );
  const effectiveNowMs = (input.claimNowMs ?? input.command.nowMs) + effectiveElapsedSinceClaimMs;

  // 0. Check local `command_receipts` FIRST (before expiry or `convExists`!) so an already-committed command
  // whose conversation was later deleted or whose TTL later elapsed always settles honestly as `committed`!
  if (hasCommandReceipt(ctx, ctx.accountId, input.clientCommandId, payloadSha)) {
    return { outcome: "committed" };
  }

  // v4.8 Three-Epoch Separation (`v4.6` Probes D & D2 + `v4.7` Probe B):
  // 1. `expectedHostEventLogId` guards ONLY the current live delivery attempt (catching in-flight rotation between Gateway claim and Host receive).
  // 2. `dispatchedEventLogId` preserves historical first-dispatch proof (NEVER overwritten on post-DR reclaim!).
  // 3. `submittedEventLogId` preserves the user-observed view generation.
  const currentLogId = ctx.syncMeta.eventLogId;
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

  /** 封口：没有提交过的指令从此不能再提交，迟到的同一请求也不例外。 */
  const closeEligibility = (): CommandReceiptStatus =>
    reconcileOrCloseCommandEligibility(ctx, {
      principalId: ctx.accountId,
      commandId: input.clientCommandId,
      submittedEventLogId: input.submittedEventLogId,
      dispatchedEventLogId:
        input.dispatchedEventLogId !== undefined ? input.dispatchedEventLogId : currentLogId,
      commandCreatedAtMs: input.commandCreatedAtMs,
      payloadSha256: payloadSha,
      nowMs: effectiveNowMs,
    }).status;
  /** 答复“拒绝”之前先封口，否则会话随后建立时，旧连接上迟到的请求会让它重新执行。 */
  const rejectAsOrphan = (rejectCode: string, rejectMessage: string): MailboxConsumeOutcome => {
    const receipt = closeEligibility();
    if (receipt === "committed") return { outcome: "committed" };
    if (receipt === "indeterminate_closed") return { outcome: "history_indeterminate" };
    return { outcome: "rejected_orphan", rejectCode, rejectMessage };
  };

  if (isExpired) {
    const receipt = closeEligibility();
    if (receipt === "committed") {
      return { outcome: "committed" };
    }
    if (receipt === "indeterminate_closed") {
      return { outcome: "history_indeterminate" };
    }
    if (input.command.kind === "conversation.create") {
      return { outcome: "expired_in_flight" };
    }
    const recorded = recordExpiredClaimedCommandNotice(ctx, {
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
    return closeEligibility() === "committed"
      ? { outcome: "committed" }
      : { outcome: "history_indeterminate" };
  }

  if (input.command.kind === "conversation.create") {
    try {
      ctx.createConversation({
        principalId: ctx.accountId,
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
        return rejectAsOrphan(err.code, err.message);
      }
      throw err;
    }
  }

  const convExists = ctx.db
    .prepare("SELECT conversation_id FROM conversations WHERE conversation_id = ? AND deleted = 0")
    .get(input.command.conversationId);
  if (!convExists) {
    if (priorDispatchRotated) {
      return closeEligibility() === "committed"
        ? { outcome: "committed" }
        : { outcome: "history_indeterminate" };
    }
    return rejectAsOrphan(
      "CONVERSATION_NOT_FOUND",
      `Conversation ${input.command.conversationId} was deleted while Agent was offline`,
    );
  }

  if (input.command.kind === "conversation.markRead") {
    ctx.markConversationRead({
      principalId: ctx.accountId,
      commandId: input.clientCommandId,
      conversationId: input.command.conversationId,
      readVisibleSeq: input.command.readVisibleSeq,
      nowMs: effectiveNowMs,
    });
    return { outcome: "committed" };
  }

  if (input.command.kind === "conversation.updateMeta") {
    try {
      ctx.updateConversationMeta({
        principalId: ctx.accountId,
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
        return recordRejection(ctx, input.clientCommandId, input.command, err, effectiveNowMs);
      }
      throw err;
    }
  }

  if (input.command.kind === "turn.interrupt") {
    const cmd = input.command;
    try {
      ctx.interruptTurn({
        principalId: ctx.accountId,
        commandId: input.clientCommandId,
        conversationId: cmd.conversationId,
        runId: cmd.runId,
        expectedRunAttemptId: cmd.expectedRunAttemptId,
        expectedEventLogId: input.targetEventLogId ?? input.submittedEventLogId,
        requireExplicitEventLogIdIfRotated: true,
        payloadSha256: payloadSha,
        nowMs: effectiveNowMs,
      });
      return { outcome: "committed" };
    } catch (err) {
      if (
        err instanceof ProtocolInvariantError &&
        ["RUN_NOT_FOUND", "INTERRUPT_TARGET_ALREADY_SETTLED", "INTERRUPT_VIEW_EPOCH_REQUIRED"].includes(
          err.code,
        )
      ) {
        return recordRejection(ctx, input.clientCommandId, cmd, err, effectiveNowMs);
      }
      throw err;
    }
  }

  if (input.command.kind === "interaction.resolve") {
    const resolvedItem = ctx.resolveInteraction({
      principalId: ctx.accountId,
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

  const turnRes = consumeMailboxTurnCommand(ctx, {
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

/**
 * 业务拒绝不静默吞单（规范 §6.2 第 5 条）：在同一事务里写入时间线提示和已提交回执，
 * 指令因此就此结清，不会反复重发，也不会挡住同会话的后序。
 */
export function recordRejection(
  ctx: HostKernelContext,
  clientCommandId: string,
  command: MailboxCommand,
  rejection: ProtocolInvariantError,
  nowMs: number,
): { readonly outcome: "recorded_in_timeline"; readonly rejectCode: string } {
  const { conversationId } = command;
  const rejectCode = rejection.code;
  ctx.withEventSinkTx(
    ctx.accountId,
    clientCommandId,
    nowMs,
    (allocPts) => {
      const pts = allocPts();
      const noticeId = `reject_notice_${clientCommandId}`;
      const existing = ctx.db
        .prepare(
          "SELECT payload_json FROM timeline_items WHERE conversation_id = ? AND item_id = ?",
        )
        .get(conversationId, noticeId) as { payload_json: string } | undefined;
      // 客户端自选的 itemId 可能恰好占用了提示的位置，不能覆盖用户的内容。
      const isTaken =
        existing !== undefined &&
        (JSON.parse(existing.payload_json) as TimelineItemPayload).kind !==
          "command_rejected_notice";
      const up = ctx.upsertTimelineItemInternal({
        conversationId,
        itemId: isTaken ? `${noticeId}:sys:${pts}` : noticeId,
        runId: null,
        countsAsUnread: true,
        payload: {
          kind: "command_rejected_notice",
          sourceCommandId: clientCommandId,
          commandKind: command.kind,
          rejectCode,
          reasonText: rejection.message,
        },
        nowMs,
        pts,
      });
      return {
        result: { rejected: true, code: rejectCode },
        events: eventsForUpsert(up.convSummary, up.item),
      };
    },
    computeCommandPayloadSha256(command),
  );
  return { outcome: "recorded_in_timeline", rejectCode };
}

export function consumeMailboxTurnCommand(ctx: HostKernelContext, input: {
  clientCommandId: string;
  submittedEventLogId: string | null;
  dispatchedEventLogId?: string | null;
  effectiveNowMs?: number;
  command: MailboxTurnSubmitCommand;
}): { status: RunStatus } | { rejectCode: string } {
  const nowMs = input.effectiveNowMs ?? input.command.nowMs;
  const payloadSha = computeCommandPayloadSha256(input.command);
  const currentLogId = ctx.syncMeta.eventLogId;
  const hasReceipt = hasCommandReceipt(ctx, ctx.accountId, input.clientCommandId, payloadSha);
  const priorDispatchedMismatch =
    input.dispatchedEventLogId !== undefined &&
    input.dispatchedEventLogId !== null &&
    input.dispatchedEventLogId !== currentLogId;
  const priorSubmittedMismatch =
    input.submittedEventLogId !== null && input.submittedEventLogId !== currentLogId;

  if (!hasReceipt && (priorSubmittedMismatch || priorDispatchedMismatch)) {
    return ctx.withEventSinkTx(
      ctx.accountId,
      input.clientCommandId,
      nowMs,
      (allocPts) => {
        const pts = allocPts();
        const existingRun = ctx.db
          .prepare("SELECT run_id FROM runs WHERE run_id = ?")
          .get(input.command.runId);
        if (!existingRun) {
          const ordinalRow = ctx.db
            .prepare(
              "SELECT COALESCE(MAX(ordinal), 0) AS max_ord FROM runs WHERE conversation_id = ?",
            )
            .get(input.command.conversationId) as { max_ord: number };
          const ordinal = Number(ordinalRow.max_ord) + 1;
          ctx.db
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
        const userUp = ctx.upsertTimelineItemInternal({
          conversationId: input.command.conversationId,
          itemId: input.command.userItemId,
          runId: input.command.runId,
          countsAsUnread: false,
          payload: buildUserMessagePayload(
            input.command.promptText,
            input.command.runId,
          ),
          nowMs,
          pts,
        });
        const up = ctx.upsertTimelineItemInternal({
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
                ...eventsForUpsert(up.convSummary, up.item),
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
    const res = ctx.submitTurn({
      principalId: ctx.accountId,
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
      const { rejectCode } = recordRejection(ctx, input.clientCommandId, input.command, err, nowMs);
      return { rejectCode };
    }
    throw err;
  }
}

export function runBackgroundGc(
  ctx: HostKernelContext,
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
  ctx.db.exec("BEGIN IMMEDIATE");
  try {
    const res = ctx.db
      .prepare("DELETE FROM command_receipts WHERE created_at_ms < ?")
      .run(cutoff);
    ctx.db
      .prepare(
        "UPDATE sync_state SET receipt_history_floor_ms = MAX(receipt_history_floor_ms, ?) WHERE singleton_id = 1",
      )
      .run(cutoff);
    ctx.db.exec("COMMIT");
    return { deletedReceipts: Number(res.changes) };
  } catch (err) {
    ctx.db.exec("ROLLBACK");
    throw err;
  }
}
