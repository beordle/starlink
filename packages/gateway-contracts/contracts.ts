import { createHash } from "node:crypto";

export const PROTOCOL_LIMITS = {
  MAX_INLINE_PAYLOAD_BYTES: 4 * 1024,
  MAX_CONVERSATION_TITLE_BYTES: 16 * 1024,
  MAX_ROUTING_ID_BYTES: 512,
  MAX_RUN_ID_BYTES: 3900,
  MAX_COMPACT_ATTEMPT_RUN_ID_BYTES: 128,
  MAX_SUMMARY_NATIVE_THREAD_REF_BYTES: 256,
  MAX_PTS_BATCH_BYTES: 32 * 1024,
  MAX_DIFF_BATCH_BYTES: 64 * 1024,
  ENVELOPE_RESERVE_BYTES: 1024,
  RECOVERY_CHUNK_MAX_BYTES: 24 * 1024,
  RECOVERY_FINAL_TX_CARD_RESERVE_BYTES: 16 * 1024,
  MAX_NOTIFY_DATA_BYTES: 16 * 1024,
  HOT_WINDOW_TOP_CONVERSATIONS: 50,
  COMMAND_OUTPUT_MAX_APPEND_BYTES: 16 * 1024,
  MAILBOX_MAX_COMMAND_BYTES: 16 * 1024,
  /** 每台 Agent 同时在途的 `ordered` 指令上限（初值，待压测校准）。 */
  MAILBOX_ORDERED_INFLIGHT_MAX: 8,
  /** `control` 指令的专用名额，`ordered` 不得占用（初值，待压测校准）。 */
  MAILBOX_CONTROL_INFLIGHT_RESERVED: 4,
  MAILBOX_REJECTED_TTL_MS: 48 * 3600_000,
  COMMAND_RECEIPT_RETENTION_MS: 30 * 24 * 3600_000,
  WS_TICKET_TTL_MS: 10_000,
  RESUME_REPLACEMENT_AFTER_MS: 150,
  UNANSWERED_REQUEST_PROBE_MS: 1_000,
  EARLY_STOP_GRACE_MS: 3_000,
  ACP_CANCEL_SETTLE_TIMEOUT_MS: 15_000,
  ACP_STARTUP_HANDSHAKE_TIMEOUT_MS: 90_000,
  MAX_CRASH_RECOVERIES_PER_RUN: 3,
  MAX_RECONCILIATION_ATTEMPTS_PER_RUN: 3,
  HANDOFF_RESERVATION_TTL_MS: 30 * 60_000,
  TERMINAL_PUSH_FRESHNESS_MS: 2 * 60_000,
  PUBLISH_SHED_SLOW_MS: 3_000,
  PUBLISH_SHED_CONSECUTIVE_SLOW: 3,
  PUBLISH_SHED_WINDOW_MS: 30_000,
  TUNNEL_FRAME_CHUNK_BYTES: 64 * 1024,
  GEN_ALLOCATION_STEP: 100,
} as const;

/**
 * v3.4 SSOT #1: Single compile-time CommandPolicy registry shared by Client local outbox,
 * Cloud Gateway `mailbox_commands`, and Agent Host `EventSink` (`satisfies Record<CommandKind, CommandPolicy>`).
 */
export type CommandKind =
  | "turn.submit"
  | "turn.interrupt"
  | "interaction.resolve"
  | "conversation.create"
  | "conversation.markRead"
  | "conversation.updateMeta"
  | "conversation.resumeQueue"
  | "conversation.switchProvider";

export type CommandPolicy =
  | {
      readonly lane: "ordered" | "control";
      readonly offlineAllowed: true;
      readonly ttlMs: number;
      readonly scope: "conversation" | "runAttempt";
    }
  | {
      /** `ordered` 在会话内按提交顺序执行；`control`（停止、审批）使用专用名额，可以越过无关指令。 */
      readonly lane: "ordered" | "control";
      readonly offlineAllowed: false;
      readonly scope: "conversation" | "interaction";
    };

export const COMMAND_POLICIES = {
  "turn.submit": {
    lane: "ordered",
    offlineAllowed: true,
    ttlMs: 7 * 24 * 3600_000,
    scope: "conversation",
  },
  "turn.interrupt": {
    lane: "control",
    offlineAllowed: true,
    ttlMs: 15 * 60_000, // 15-minute short TTL prevents day-old offline Stop from ambushing woken tasks (T44)
    scope: "runAttempt",
  },
  "conversation.create": {
    lane: "ordered",
    offlineAllowed: true,
    ttlMs: 7 * 24 * 3600_000,
    scope: "conversation",
  },
  "conversation.markRead": {
    lane: "ordered",
    offlineAllowed: true,
    ttlMs: 7 * 24 * 3600_000,
    scope: "conversation",
  },
  "conversation.updateMeta": {
    lane: "ordered",
    offlineAllowed: true,
    ttlMs: 7 * 24 * 3600_000,
    scope: "conversation",
  },
  "interaction.resolve": {
    lane: "control",
    offlineAllowed: false,
    scope: "interaction",
  },
  "conversation.resumeQueue": {
    lane: "ordered",
    offlineAllowed: false,
    scope: "conversation",
  },
  "conversation.switchProvider": {
    lane: "ordered",
    offlineAllowed: false,
    scope: "conversation",
  },
} as const satisfies Record<CommandKind, CommandPolicy>;

export function getMaxOfflineCommandTtlMs(): number {
  let maxTtl = 0;
  for (const policy of Object.values(COMMAND_POLICIES)) {
    if (policy.offlineAllowed && policy.ttlMs > maxTtl) {
      maxTtl = policy.ttlMs;
    }
  }
  return maxTtl;
}

/**
 * v4.4 Unified 3-Layer Execution Budget (`Probes B & C`, `T86`, `T92`, `T94`):
 * Single pure calculator shared by Client Outbox, Gateway Ingress, and Host Execution.
 * Exact equality semantics across ALL three layers: `elapsedMs <= policy.ttlMs` is valid (at `elapsedMs === policy.ttlMs`,
 * `remainingBudgetMs === 0`, valid iff `0ms` further elapses); `elapsedMs > policy.ttlMs` (`isExpired === true`) is expired.
 */
export function computeCommandExecutionBudget(
  policy: CommandPolicy,
  gatewayNowMs: number,
  clientElapsedMs?: number,
): {
  readonly hasFiniteTtl: boolean;
  readonly isExpired: boolean;
  readonly remainingBudgetMs: number | undefined;
  readonly commandExpiresAtMs: number;
} {
  if (!policy.offlineAllowed) {
    return {
      hasFiniteTtl: false,
      isExpired: false,
      remainingBudgetMs: undefined,
      commandExpiresAtMs: gatewayNowMs,
    };
  }
  const normalizedElapsedMs = Math.max(0, clientElapsedMs ?? 0);
  const isExpired = normalizedElapsedMs > policy.ttlMs;
  const remainingBudgetMs = isExpired ? 0 : policy.ttlMs - normalizedElapsedMs;
  return {
    hasFiniteTtl: true,
    isExpired,
    remainingBudgetMs,
    commandExpiresAtMs: gatewayNowMs + (policy.ttlMs - Math.min(policy.ttlMs, normalizedElapsedMs)),
  };
}

/**
 * Shared Host-side post-dispatch budget expiry predicate (`v4.5`):
 * Pairs with `computeCommandExecutionBudget` under the exact same strict inequality (`elapsed > remainingBudgetMs`),
 * so `elapsed === remainingBudgetMs` remains valid at zero excess delay while `elapsed > remainingBudgetMs` expires.
 */
export function isRemainingExecutionBudgetExpired(
  remainingBudgetMs: number | undefined,
  elapsedSinceDispatchMs: number,
): boolean {
  return (
    remainingBudgetMs !== undefined &&
    Math.max(0, elapsedSinceDispatchMs) > remainingBudgetMs
  );
}

export interface ProviderCapabilities {
  readonly supportsActiveSteering: boolean;
  readonly supportsSteeringByInterruptRestart: boolean;
  readonly appCanCheckpointFilesystem: boolean;
  readonly providerCanRollbackConversation: boolean;
  readonly supportsProviderSwitchingViaHandoff: boolean;
  readonly supportsNativeInspectionAfterCrash: boolean;
  readonly approvalCallbacksAreLiveOnly: boolean;
  readonly supportedApprovalModes: readonly ("supervised" | "auto-edit" | "full-access")[];
  readonly supportsSubagents: boolean;
}

export const DEFAULT_PROVIDER_CAPABILITIES: ProviderCapabilities = {
  supportsActiveSteering: false,
  supportsSteeringByInterruptRestart: true,
  appCanCheckpointFilesystem: true,
  providerCanRollbackConversation: false,
  supportsProviderSwitchingViaHandoff: true,
  supportsNativeInspectionAfterCrash: false,
  approvalCallbacksAreLiveOnly: true,
  supportedApprovalModes: ["supervised", "full-access"],
  supportsSubagents: false,
};

export type ConversationFolder = "primary" | "automation" | "archived";
export type ConversationSyncMode = "normal" | "digest_only";

/**
 * v3.4 SSOT #2: `AttemptStatus` is the ONLY authoritative execution state machine (stored solely on `run_attempts.status`).
 * `runs.queue_state` tracks queue intent BEFORE/BETWEEN attempts; public `RunStatus` is purely derived via `deriveRunStatus`.
 */
export type AttemptStatus =
  | "pending_dispatch"
  | "starting"
  | "running"
  | "waiting_interaction"
  | "cancelling"
  | "completed"
  | "interrupted"
  | "failed"
  | "unknown"
  | "needs_user_confirmation";

export type RunQueueState =
  | "queued"
  | "delegated"
  | "awaiting_handoff"
  | "cancelled_in_queue"
  | "needs_user_confirmation_in_queue";

export type RunStatus =
  | "queued"
  | "awaiting_handoff"
  | Exclude<AttemptStatus, "pending_dispatch">;

export function deriveRunStatus(
  queueState: RunQueueState,
  latestAttemptStatus: AttemptStatus | null,
): RunStatus {
  switch (queueState) {
    case "queued":
      return "queued";
    case "cancelled_in_queue":
      return "interrupted";
    case "needs_user_confirmation_in_queue":
      return "needs_user_confirmation";
    case "awaiting_handoff":
      return "awaiting_handoff";
    case "delegated":
      if (!latestAttemptStatus) {
        throw new ProtocolInvariantError(
          "INVARIANT_DELEGATED_RUN_MISSING_ATTEMPT",
          "Run with queue_state='delegated' must reference an existing RunAttempt",
        );
      }
      return latestAttemptStatus === "pending_dispatch" ? "queued" : latestAttemptStatus;
  }
}

export type InteractionCardState =
  | "pending"
  | "decision_accepted"
  | "decision_uncertain"
  | "decision_superseded"
  | "decision_applied"
  | "expired"
  | "cancelled";

/**
 * v3.9 SSOT #4 (`PermissionDecision` & `PermissionOptionEffect`):
 * Protocol adapters normalize native permission option hints (e.g. ACP `allow_once / allow_always / reject_once / reject_always`)
 * into `"grant" | "deny" | "unknown"`. AgentHost freezes the chosen option's effect on `interactions` at decision time
 * and NEVER guesses semantics from `optionId` strings. Only a verified `"deny"` proves zero approval side-effect risk.
 */
export type PermissionOptionEffect = "grant" | "deny" | "unknown";

export interface InteractionOption {
  readonly id: string;
  readonly label: string;
  readonly effect?: PermissionOptionEffect;
}

/**
 * v4.7 Render-Time Approval Target Binding (`Probe C`):
 * Immutable read-only target token bound when an approval card is rendered in UI and verified BEFORE freezing a new `commandId`.
 */
export interface RenderedApprovalTarget {
  readonly eventLogId: string;
  readonly itemId: string;
  readonly interactionId: string;
  readonly expectedItemRevision: number;
}

export function normalizeAcpPermissionKind(kind: unknown): PermissionOptionEffect {
  if (kind === "allow_once" || kind === "allow_always") return "grant";
  if (kind === "reject_once" || kind === "reject_always") return "deny";
  return "unknown";
}

export function doesDecisionImplySideEffectRisk(
  effect: PermissionOptionEffect | null | undefined,
): boolean {
  return effect !== "deny";
}

/**
 * v3.9 SSOT #5 (`HandoffReservation`):
 * Explicit head-of-line handoff reservation owned by `runs` (`queue_state = 'awaiting_handoff'`).
 * Invalidated atomically upon explicit Stop (`interruptTurn`), TTL expiry, queue resume, disaster recovery, or consumption.
 */
export interface HandoffReservation {
  readonly runId: string;
  readonly attemptId: string;
  readonly handoffGeneration: number;
  readonly expiresAtMs: number;
}

export type OutboxEffectStatus =
  | "queued"
  | "started"
  | "reconciling"
  | "completed"
  | "cancelled_before_dispatch"
  | "retired";

/**
 * v3.6 Fact-Preserving SSOT (`deriveInteractionCardState`):
 * - `cancelled_before_dispatch` is ONLY reachable from `queued` (`claimed_at_ms IS NULL`), proving 0 dispatches occurred.
 * - `retired` after acquiring dispatch (`started | reconciling -> retired`) projects `"decision_uncertain"` while the owning
 *   attempt incident is unresolved, and transitions cleanly to `"decision_superseded"` once the user resolves/retries the incident (`T55`).
 */
export function deriveInteractionCardState(input: {
  selectedOptionId: string | null;
  providerAppliedAtMs: number | null;
  cancelledAtMs?: number | null;
  attemptIncidentResolvedAtMs?: number | null;
  respondEffectStatus: OutboxEffectStatus | null;
  attemptStatus: AttemptStatus;
}): InteractionCardState {
  if (input.providerAppliedAtMs !== null) {
    return "decision_applied";
  }
  if (input.selectedOptionId !== null) {
    if (input.respondEffectStatus === "cancelled_before_dispatch") {
      return "cancelled";
    }
    if (input.respondEffectStatus === "retired") {
      if (
        input.attemptIncidentResolvedAtMs !== null &&
        input.attemptIncidentResolvedAtMs !== undefined
      ) {
        return "decision_superseded";
      }
      return "decision_uncertain";
    }
    return "decision_accepted";
  }
  // User has NOT selected an option:
  if (
    (input.cancelledAtMs !== null && input.cancelledAtMs !== undefined) ||
    input.attemptStatus === "cancelling" ||
    input.attemptStatus === "interrupted" ||
    input.attemptStatus === "completed" ||
    input.attemptStatus === "failed" ||
    input.attemptStatus === "unknown" ||
    input.attemptStatus === "needs_user_confirmation"
  ) {
    return "cancelled";
  }
  return "pending";
}

export interface AgentAuthorityLease {
  readonly agentId: string;
  readonly authorityEpoch: number;
  readonly holderInstanceId: string;
  readonly expiresAtMs: number;
}

export interface BlobRef {
  readonly blobId: string;
  readonly sha256: string;
  readonly mime: string;
  readonly sizeBytes: number;
  readonly storageScope: "agent-local" | "cloud-object";
}

export type TimelineItemPayload =
  | {
      readonly kind: "user_message";
      readonly textPreview: string;
      readonly fullTextBlob?: BlobRef;
    }
  | {
      readonly kind: "assistant_message";
      readonly runId: string;
      readonly attemptId?: string | null;
      readonly status: RunStatus;
      readonly textPreview: string;
      readonly fullTextBlob?: BlobRef;
      readonly errorCode?: string;
    }
  | {
      readonly kind: "tool_call_group";
      readonly runId: string;
      readonly attemptId?: string;
      readonly stepsInline: readonly {
        readonly callId: string;
        readonly toolName: string;
        readonly status: "running" | "succeeded" | "failed";
        readonly summary: string;
        readonly outputBlob?: BlobRef;
      }[];
      readonly stepsOverflowBlob?: BlobRef;
    }
  | {
      readonly kind: "interaction_card";
      readonly runId: string;
      readonly attemptId?: string;
      readonly interactionId: string;
      readonly interactionKind: "approval" | "question";
      readonly promptPreview: string;
      readonly detailBlob?: BlobRef;
      readonly options: readonly InteractionOption[];
      readonly state: InteractionCardState;
      readonly resolution?: {
        readonly optionId: string;
        readonly decidedByDeviceId: string;
        readonly decidedAtMs: number;
      };
    }
  | {
      readonly kind: "command_rejected_notice";
      readonly sourceCommandId: string;
      readonly commandKind: string;
      readonly rejectCode: string;
      readonly reasonText: string;
    }
  | {
      readonly kind: "unknown_item";
      readonly originalKind: string;
      readonly rawPayloadJson: string;
    };

export interface ConversationSummaryView {
  readonly agentId: string;
  readonly conversationId: string;
  readonly accountId: string;
  readonly providerInstanceId: string;
  readonly providerKind: string;
  readonly nativeThreadRef: string;
  readonly capabilities: ProviderCapabilities;
  readonly folder: ConversationFolder;
  readonly title: string;
  readonly pinOrder: number;
  readonly muted: boolean;
  readonly syncMode: ConversationSyncMode;
  readonly deleted: boolean;
  readonly maxConvSeq: number;
  readonly maxVisibleSeq: number;
  readonly readVisibleSeq: number;
  readonly timelineRevision: number;
  readonly activeRunId: string | null;
  readonly activeRunAttemptId?: string | null;
  readonly activeRunState: RunStatus | "idle";
  readonly queuedRunCount: number;
  readonly queueHeld: boolean;
  readonly lastActivityAtMs: number;
  readonly lastPreviewText: string;
  readonly updatedPts: number;
}

export interface TimelineItemView {
  readonly agentId: string;
  readonly conversationId: string;
  readonly convSeq: number;
  readonly itemId: string;
  readonly runId: string | null;
  readonly runAttemptId?: string | null;
  readonly countsAsUnread: boolean;
  readonly visibleSeq: number | null;
  readonly itemRevision: number;
  readonly createdAtMs: number;
  readonly updatedAtMs: number;
  readonly payload: TimelineItemPayload;
}

/**
 * v5.0 Complete Render-Time Queue Recovery Authorization Scope (`ExpectedRecoveryScope`):
 * Frozen when the user inspects a held conversation queue before clicking Resume.
 * Public Client & Gateway entrypoints require ALL five fields (`log`, `ids`, `blockingAttemptIds`,
 * `handoffReservations`, `scopeDigest`) so omitted categories can NEVER silently authorize newly
 * arrived blocking incidents or handoff reservations (`v4.9` Probe A).
 */
export interface HandoffRecoveryTarget {
  readonly runId: string;
  readonly attemptId: string;
  readonly handoffGeneration: number;
}

export interface ExpectedRecoveryScope {
  readonly log: string;
  readonly ids: readonly string[];
  readonly blockingAttemptIds: readonly string[];
  readonly handoffReservations: readonly HandoffRecoveryTarget[];
  readonly scopeDigest: string;
}

export interface LegacyPartialRecoveryScope {
  readonly log: string;
  readonly ids: readonly string[];
  readonly blockingAttemptIds?: readonly string[];
  readonly handoffReservations?: readonly HandoffRecoveryTarget[];
  readonly scopeDigest?: string;
}

export interface RunPromptDetailView {
  readonly agentId: string;
  readonly eventLogId: string;
  readonly conversationId: string;
  readonly runId: string;
  readonly ordinal: number;
  readonly status: RunStatus;
  readonly promptText: string;
  readonly promptSha256: string;
  readonly promptByteLength: number;
  readonly isPreviewTruncated: boolean;
}

export interface EventCompatibility {
  readonly minReaderVersion: number;
  readonly critical: boolean;
}

export interface MailboxClaim {
  readonly claimId: string;
  readonly connectionGeneration: number;
  readonly authorityEpoch: number;
  readonly leaseExpiresAtMs: number;
}

export type CommandReceiptStatus = "committed" | "expired_closed" | "indeterminate_closed";

export type MailboxLedgerStatus =
  | "pending"
  | "claimed"
  | "dispatched_unconfirmed"
  | "committed"
  | "cancelled"
  | "expired"
  | "rejected"
  | "indeterminate";

export const TERMINAL_MAILBOX_STATUSES: ReadonlySet<MailboxLedgerStatus> = new Set([
  "committed",
  "cancelled",
  "expired",
  "rejected",
  "indeterminate",
]);

export function isTerminalMailboxStatus(status: MailboxLedgerStatus): boolean {
  return TERMINAL_MAILBOX_STATUSES.has(status);
}

export type MailboxTransitionRuleId =
  | "enqueue_offline_pending"
  | "enqueue_online_blocked"
  | "preregister_online_claimed"
  | "claim_open_batch"
  | "demote_transport_unconfirmed"
  | "cancel_pending_by_user_or_revoke"
  | "scrub_dispatched_on_revoke"
  | "settle_committed"
  | "settle_expired_proven_unexecuted"
  | "settle_indeterminate_history_gap"
  | "settle_rejected_orphan_durable"
  | "abort_online_synchronous_rejection"
  | "converge_indeterminate_with_commit_proof";

export type MailboxTransitionOrigin = MailboxLedgerStatus | "(new_offline)" | "(new_online)";
export type MailboxTransitionTarget = MailboxLedgerStatus | "(deleted)";
export type MailboxBodyDisposition =
  | "not_null"
  | "null"
  | "policy_dependent"
  | "preserve"
  | "deleted";

export interface MailboxSettlementTransitionRule {
  readonly ruleId: MailboxTransitionRuleId;
  readonly fromStatuses: readonly MailboxTransitionOrigin[];
  readonly pathGuard: "any_policy" | "offline_allowed" | "online_only";
  readonly trigger: string;
  readonly to: MailboxTransitionTarget;
  readonly commandJsonRule: MailboxBodyDisposition;
  readonly authority: string;
}

/**
 * Authoritative Executable Mailbox State Transition Table (`v4.2` §6.2 SSOT).
 * Directly drives `StatelessAgentGateway` runtime transitions via `resolveMailboxTransitionRule(...)`,
 * generates §6.2 Markdown via `syncSpec.ts`, and is verified row-by-row + mutation-tested in `T88`.
 */
export const MAILBOX_SETTLEMENT_TRANSITIONS: readonly MailboxSettlementTransitionRule[] = [
  {
    ruleId: "enqueue_offline_pending",
    fromStatuses: ["(new_offline)"],
    pathGuard: "offline_allowed",
    trigger: "submitMailboxCommand (Agent offline)",
    to: "pending",
    commandJsonRule: "not_null",
    authority: "Gateway clock & COMMAND_POLICIES",
  },
  {
    ruleId: "enqueue_online_blocked",
    fromStatuses: ["(new_online)"],
    pathGuard: "offline_allowed",
    trigger: "submitMailboxCommand (Agent online, predecessors unsettled or lane slots exhausted)",
    to: "pending",
    commandJsonRule: "not_null",
    authority: "Gateway mailboxPredecessors + lane slots",
  },
  {
    ruleId: "preregister_online_claimed",
    fromStatuses: ["(new_online)"],
    pathGuard: "any_policy",
    trigger: "submitMailboxCommand pre-dispatch (bound to claimId + connGen + authorityEpoch)",
    to: "claimed",
    commandJsonRule: "policy_dependent",
    authority: "Gateway active route lease (offlineAllowed=false stores command_json=NULL)",
  },
  {
    ruleId: "claim_open_batch",
    fromStatuses: ["pending", "dispatched_unconfirmed", "claimed"],
    pathGuard: "any_policy",
    trigger: "claimMailboxBatch (connGen superseded or lease expired; lease-only claim)",
    to: "claimed",
    commandJsonRule: "preserve",
    authority: "Gateway two-phase lease claim (preserves prior dispatched_event_log_id; first-dispatch epoch stamped per-entry pre-send)",
  },
  {
    ruleId: "demote_transport_unconfirmed",
    fromStatuses: ["claimed", "dispatched_unconfirmed"],
    pathGuard: "any_policy",
    trigger: "RPC transport / reconciliation failure before Host proof",
    to: "dispatched_unconfirmed",
    commandJsonRule: "policy_dependent",
    authority: "settleMailboxByClaim CAS (non-cancellable until Host receipt check)",
  },
  {
    ruleId: "cancel_pending_by_user_or_revoke",
    fromStatuses: ["pending"],
    pathGuard: "offline_allowed",
    trigger: "cancelMailboxCommand OR revokeAgentCredential on never-delivered row",
    to: "cancelled",
    commandJsonRule: "null",
    authority: "Gateway CAS (ONLY never-delivered pending rows may become cancelled)",
  },
  {
    ruleId: "scrub_dispatched_on_revoke",
    fromStatuses: ["claimed", "dispatched_unconfirmed"],
    pathGuard: "any_policy",
    trigger: "revokeAgentCredential on already-dispatched row",
    to: "dispatched_unconfirmed",
    commandJsonRule: "null",
    authority: "Gateway revocation scrub (purges body, preserves unverified delivery fact)",
  },
  {
    ruleId: "settle_committed",
    fromStatuses: ["claimed", "dispatched_unconfirmed"],
    pathGuard: "any_policy",
    trigger: "Host EventSink commit ACK OR Host reconcileOrCloseCommandEligibility -> committed",
    to: "committed",
    commandJsonRule: "null",
    authority: "Host command_receipts(receipt_status='committed') + settleMailboxByClaim CAS",
  },
  {
    ruleId: "settle_expired_proven_unexecuted",
    fromStatuses: ["claimed", "dispatched_unconfirmed"],
    pathGuard: "any_policy",
    trigger: "Host TTL expiry notice OR Host reconcileOrCloseCommandEligibility -> expired_closed",
    to: "expired",
    commandJsonRule: "null",
    authority: "Host complete history + command_receipts(receipt_status='expired_closed') + settleMailboxByClaim CAS",
  },
  {
    ruleId: "settle_indeterminate_history_gap",
    fromStatuses: ["claimed", "dispatched_unconfirmed"],
    pathGuard: "any_policy",
    trigger: "Host reconcileOrCloseCommandEligibility -> indeterminate_closed (DR log rotation or GC floor gap)",
    to: "indeterminate",
    commandJsonRule: "null",
    authority: "Host sync_state(event_log_id, receipt_history_floor_ms) + command_receipts(receipt_status='indeterminate_closed')",
  },
  {
    ruleId: "settle_rejected_orphan_durable",
    fromStatuses: ["claimed", "dispatched_unconfirmed"],
    pathGuard: "offline_allowed",
    trigger: "Host reports target conversation deleted (rejected_orphan, offlineAllowed=true, online or offline)",
    to: "rejected",
    commandJsonRule: "not_null",
    authority: "Host conversation check + settleMailboxByClaim CAS (48h visible notice)",
  },
  {
    ruleId: "abort_online_synchronous_rejection",
    fromStatuses: ["claimed", "dispatched_unconfirmed"],
    pathGuard: "any_policy",
    trigger: "Online synchronous ProtocolInvariantError OR online-only (offlineAllowed=false) rejected_orphan",
    to: "(deleted)",
    commandJsonRule: "deleted",
    authority: "settleMailboxByClaim CAS (zero persisted approval body on disk)",
  },
  {
    ruleId: "converge_indeterminate_with_commit_proof",
    fromStatuses: ["indeterminate"],
    pathGuard: "any_policy",
    trigger: "Verified Host command_receipts(receipt_status='committed') proof presented later",
    to: "committed",
    commandJsonRule: "null",
    authority: "Host verified commit receipt proof + Gateway CAS",
  },
] as const;

export function resolveMailboxTransitionRule(
  ruleId: MailboxTransitionRuleId,
  context: {
    readonly fromStatus: MailboxTransitionOrigin;
    readonly offlineAllowed: boolean;
    readonly currentCommandJson: string | null;
  },
  rulesTable: readonly MailboxSettlementTransitionRule[] = MAILBOX_SETTLEMENT_TRANSITIONS,
): {
  readonly rule: MailboxSettlementTransitionRule;
  readonly target: MailboxTransitionTarget;
  readonly nextCommandJson: string | null;
} {
  const rule = rulesTable.find((r) => r.ruleId === ruleId);
  if (!rule) {
    throw new ProtocolInvariantError(
      "INVALID_MAILBOX_TRANSITION_RULE",
      `Unknown mailbox transition rule '${ruleId}'`,
      false,
    );
  }
  if (!rule.fromStatuses.includes(context.fromStatus)) {
    throw new ProtocolInvariantError(
      "INVALID_MAILBOX_STATE_TRANSITION",
      `Rule '${ruleId}' disallows origin '${context.fromStatus}' (allowed: ${rule.fromStatuses.join(", ")})`,
      false,
    );
  }
  if (rule.pathGuard === "offline_allowed" && !context.offlineAllowed) {
    throw new ProtocolInvariantError(
      "INVALID_MAILBOX_POLICY_GUARD",
      `Rule '${ruleId}' requires offlineAllowed=true`,
      false,
    );
  }
  if (rule.pathGuard === "online_only" && context.offlineAllowed) {
    throw new ProtocolInvariantError(
      "INVALID_MAILBOX_POLICY_GUARD",
      `Rule '${ruleId}' requires offlineAllowed=false`,
      false,
    );
  }

  let nextCommandJson: string | null = null;
  switch (rule.commandJsonRule) {
    case "not_null":
      if (context.currentCommandJson === null) {
        throw new ProtocolInvariantError(
          "MAILBOX_BODY_REQUIRED",
          `Rule '${ruleId}' requires non-null command_json`,
          false,
        );
      }
      nextCommandJson = context.currentCommandJson;
      break;
    case "null":
    case "deleted":
      nextCommandJson = null;
      break;
    case "preserve":
      nextCommandJson = context.currentCommandJson;
      break;
    case "policy_dependent":
      nextCommandJson = context.offlineAllowed ? context.currentCommandJson : null;
      break;
  }

  return {
    rule,
    target: rule.to,
    nextCommandJson,
  };
}

export type PtsDomainEvent =
  | {
      readonly eventKind: "conv_upsert";
      readonly conversationId: string;
      readonly targetId: string;
      readonly summary: ConversationSummaryView;
      readonly compatibility?: EventCompatibility;
    }
  | {
      readonly eventKind: "conv_delete";
      readonly conversationId: string;
      readonly targetId: string;
      readonly deletedAtMs: number;
      readonly timelineRevision: number;
      readonly compatibility?: EventCompatibility;
    }
  | {
      readonly eventKind: "item_upsert";
      readonly conversationId: string;
      readonly targetId: string;
      readonly item: TimelineItemView;
      readonly compatibility?: EventCompatibility;
    };

export interface PtsCommitBatch {
  readonly pts: number;
  readonly events: readonly PtsDomainEvent[];
  readonly byteSize: number;
}

export interface ChatListSortTuple {
  readonly pinOrder: number;
  readonly lastActivityAtMs: number;
  readonly agentId: string;
  readonly conversationId: string;
}

export type GetDifferenceResponse =
  | {
      readonly kind: "too_long";
      readonly agentId: string;
      readonly eventLogId: string;
      readonly snapshotPts: number;
      readonly conversations: readonly ConversationSummaryView[];
      readonly chatListHole: ChatListSortTuple | null;
      readonly chatListHoles?: Partial<Record<ConversationFolder, ChatListSortTuple | null>>;
    }
  | {
      readonly kind: "delta";
      readonly agentId: string;
      readonly eventLogId: string;
      readonly fromPts: number;
      readonly toPts: number;
      readonly batches: readonly PtsCommitBatch[];
      readonly hasMore: boolean;
    };

export type EffectLane = "control" | "turns" | "housekeeping";
export type EffectLifecyclePolicy = "process_bound" | "replay_safe";

export interface OutboxEffectRecord {
  readonly effectId: number;
  readonly effectKey: string;
  readonly runAttemptId: string;
  readonly runId: string;
  readonly conversationId: string;
  readonly lane: EffectLane;
  readonly policy: EffectLifecyclePolicy;
  readonly effectType:
    | "provider.turn.start"
    | "provider.turn.interrupt"
    | "provider.interaction.respond"
    | "housekeeping.title";
  readonly payloadJson: string;
  readonly status: OutboxEffectStatus;
}

export interface PushSignal {
  readonly pushId: string;
  readonly accountId: string;
  readonly agentId: string;
  readonly conversationId: string;
  readonly convSeq: number;
  readonly pts: number;
  readonly priority: "high_approval" | "high_failure" | "normal_completion" | "security_notice";
  readonly summary: string;
  readonly eventUpdatedAtMs?: number;
}

export interface CompactConversationWireFrame {
  readonly v: 1;
  readonly ids: readonly string[];
  readonly caps: readonly ProviderCapabilities[];
  readonly rows: readonly Record<string, unknown>[];
}

const CONV_WIRE_DEFAULTS = {
  folder: "primary" as ConversationFolder,
  pinOrder: 0,
  muted: false,
  syncMode: "normal" as ConversationSyncMode,
  deleted: false,
  readVisibleSeq: 0,
  activeRunId: null as string | null,
  activeRunAttemptId: null as string | null,
  activeRunState: "idle" as RunStatus | "idle",
  queuedRunCount: 0,
  queueHeld: false,
  lastPreviewText: "",
};

/**
 * Pure-JSON lossless wire compaction combining default elision and top-level `ids` + `caps` interning (T35).
 */
export function compactWireConversations(
  conversations: readonly ConversationSummaryView[],
): CompactConversationWireFrame {
  const ids: string[] = [];
  const indexByStr = new Map<string, number>();
  const intern = (s: string): number => {
    let idx = indexByStr.get(s);
    if (idx === undefined) {
      idx = ids.length;
      ids.push(s);
      indexByStr.set(s, idx);
    }
    return idx;
  };

  const caps: ProviderCapabilities[] = [];
  const capIndexByJson = new Map<string, number>();
  const internCap = (cap: ProviderCapabilities): number => {
    const key = JSON.stringify(cap);
    let idx = capIndexByJson.get(key);
    if (idx === undefined) {
      idx = caps.length;
      caps.push(cap);
      capIndexByJson.set(key, idx);
    }
    return idx;
  };

  const rows = conversations.map((c) => {
    const r: Record<string, unknown> = {
      a: intern(c.agentId),
      c: intern(c.conversationId),
      u: intern(c.accountId),
      pi: intern(c.providerInstanceId),
      p: intern(c.providerKind),
      cap: internCap(c.capabilities),
      n: c.nativeThreadRef,
      t: c.title,
      mc: c.maxConvSeq,
      mv: c.maxVisibleSeq,
      tr: c.timelineRevision,
      la: c.lastActivityAtMs,
      up: c.updatedPts,
    };
    if (c.folder !== CONV_WIRE_DEFAULTS.folder) r.f = c.folder;
    if (c.pinOrder !== CONV_WIRE_DEFAULTS.pinOrder) r.po = c.pinOrder;
    if (c.muted !== CONV_WIRE_DEFAULTS.muted) r.m = c.muted;
    if (c.syncMode !== CONV_WIRE_DEFAULTS.syncMode) r.sm = c.syncMode;
    if (c.deleted !== CONV_WIRE_DEFAULTS.deleted) r.d = c.deleted;
    if (c.readVisibleSeq !== CONV_WIRE_DEFAULTS.readVisibleSeq) r.rv = c.readVisibleSeq;
    if (c.activeRunId !== CONV_WIRE_DEFAULTS.activeRunId && c.activeRunId !== null) {
      r.ar = intern(c.activeRunId);
    }
    if (
      c.activeRunAttemptId !== undefined &&
      c.activeRunAttemptId !== CONV_WIRE_DEFAULTS.activeRunAttemptId &&
      c.activeRunAttemptId !== null
    ) {
      r.aa = intern(c.activeRunAttemptId);
    }
    if (c.activeRunState !== CONV_WIRE_DEFAULTS.activeRunState) r.as = c.activeRunState;
    if (c.queuedRunCount !== CONV_WIRE_DEFAULTS.queuedRunCount) r.qc = c.queuedRunCount;
    if (c.queueHeld !== CONV_WIRE_DEFAULTS.queueHeld) r.qh = c.queueHeld;
    if (c.lastPreviewText !== CONV_WIRE_DEFAULTS.lastPreviewText) r.lp = c.lastPreviewText;
    return r;
  });

  return { v: 1, ids, caps, rows };
}

export function expandWireConversations(
  frame: CompactConversationWireFrame,
): ConversationSummaryView[] {
  const deref = (idx: unknown): string => {
    const s = frame.ids[Number(idx)];
    if (s === undefined) {
      throw new ProtocolInvariantError("WIRE_ID_OUT_OF_RANGE", `Missing interned ID ${String(idx)}`);
    }
    return s;
  };
  const derefCap = (idx: unknown): ProviderCapabilities => {
    const c = frame.caps[Number(idx)];
    if (c === undefined) {
      throw new ProtocolInvariantError("WIRE_CAP_OUT_OF_RANGE", `Missing interned cap ${String(idx)}`);
    }
    return c;
  };
  return frame.rows.map((r) => ({
    agentId: deref(r.a),
    conversationId: deref(r.c),
    accountId: deref(r.u),
    providerInstanceId: deref(r.pi),
    providerKind: deref(r.p),
    capabilities: derefCap(r.cap),
    nativeThreadRef: String(r.n),
    folder: (r.f as ConversationFolder | undefined) ?? CONV_WIRE_DEFAULTS.folder,
    title: String(r.t),
    pinOrder: (r.po as number | undefined) ?? CONV_WIRE_DEFAULTS.pinOrder,
    muted: (r.m as boolean | undefined) ?? CONV_WIRE_DEFAULTS.muted,
    syncMode: (r.sm as ConversationSyncMode | undefined) ?? CONV_WIRE_DEFAULTS.syncMode,
    deleted: (r.d as boolean | undefined) ?? CONV_WIRE_DEFAULTS.deleted,
    maxConvSeq: Number(r.mc),
    maxVisibleSeq: Number(r.mv),
    readVisibleSeq: (r.rv as number | undefined) ?? CONV_WIRE_DEFAULTS.readVisibleSeq,
    timelineRevision: Number(r.tr),
    activeRunId: r.ar === undefined ? CONV_WIRE_DEFAULTS.activeRunId : deref(r.ar),
    activeRunAttemptId:
      r.aa === undefined ? CONV_WIRE_DEFAULTS.activeRunAttemptId : deref(r.aa),
    activeRunState: (r.as as RunStatus | "idle" | undefined) ?? CONV_WIRE_DEFAULTS.activeRunState,
    queuedRunCount: (r.qc as number | undefined) ?? CONV_WIRE_DEFAULTS.queuedRunCount,
    queueHeld: (r.qh as boolean | undefined) ?? CONV_WIRE_DEFAULTS.queueHeld,
    lastActivityAtMs: Number(r.la),
    lastPreviewText: (r.lp as string | undefined) ?? CONV_WIRE_DEFAULTS.lastPreviewText,
    updatedPts: Number(r.up),
  }));
}

export type MailboxCommand =
  | {
      readonly kind: "turn.submit";
      readonly conversationId: string;
      readonly runId: string;
      readonly userItemId: string;
      readonly assistantItemId: string;
      readonly promptText: string;
      readonly hasPendingLocalAttachment?: boolean;
      readonly cloudAttachments?: readonly BlobRef[];
      readonly nowMs: number;
    }
  | {
      readonly kind: "turn.interrupt";
      readonly conversationId: string;
      readonly runId: string;
      readonly expectedRunAttemptId: string | null;
      readonly nowMs: number;
    }
  | {
      readonly kind: "interaction.resolve";
      readonly conversationId: string;
      readonly itemId: string;
      readonly interactionId: string;
      readonly optionId: string;
      readonly deviceId: string;
      readonly expectedItemRevision?: number;
      readonly nowMs: number;
    }
  | {
      readonly kind: "conversation.create";
      readonly conversationId: string;
      readonly title: string;
      readonly folder?: ConversationFolder;
      readonly providerInstanceId?: string;
      readonly nativeThreadRef?: string;
      readonly nowMs: number;
    }
  | {
      readonly kind: "conversation.markRead";
      readonly conversationId: string;
      readonly readVisibleSeq: number;
      readonly nowMs: number;
    }
  | {
      readonly kind: "conversation.updateMeta";
      readonly conversationId: string;
      readonly title?: string;
      readonly folder?: ConversationFolder;
      readonly pinOrder?: number;
      readonly muted?: boolean;
      readonly expectedTimelineRevision?: number;
      readonly nowMs: number;
    };

function canonicalizeSemanticPayload(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(canonicalizeSemanticPayload);
  }
  if (value !== null && typeof value === "object") {
    const out: Record<string, unknown> = {};
    for (const key of Object.keys(value as Record<string, unknown>).sort()) {
      if (key === "nowMs") continue;
      const v = (value as Record<string, unknown>)[key];
      if (v !== undefined) {
        out[key] = canonicalizeSemanticPayload(v);
      }
    }
    return out;
  }
  return value;
}

export function computeCommandPayloadSha256(payload: unknown): string {
  return createHash("sha256")
    .update(JSON.stringify(canonicalizeSemanticPayload(payload)), "utf8")
    .digest("hex");
}

export function computeRecoveryScopeDigest(scope: {
  readonly log: string;
  readonly ids: readonly string[];
  readonly blockingAttemptIds: readonly string[];
  readonly handoffReservations: readonly HandoffRecoveryTarget[];
}): string {
  return computeCommandPayloadSha256({
    kind: "conversation.recoveryScope",
    log: scope.log,
    ids: [...scope.ids],
    blockingAttemptIds: [...scope.blockingAttemptIds],
    handoffReservations: scope.handoffReservations.map((h) => ({
      runId: h.runId,
      attemptId: h.attemptId,
      handoffGeneration: h.handoffGeneration,
    })),
  });
}

export function validateCompleteExpectedRecoveryScope(raw: unknown): ExpectedRecoveryScope {
  if (raw === null || typeof raw !== "object") {
    throw new ProtocolInvariantError(
      "RESUME_SCOPE_REQUIRED",
      "Whole-queue recovery requires a complete ExpectedRecoveryScope bound at render time",
      false,
    );
  }
  const candidate = raw as Record<string, unknown>;
  const log = candidate.log;
  const ids = candidate.ids;
  const blockingAttemptIds = candidate.blockingAttemptIds;
  const handoffReservations = candidate.handoffReservations;
  const scopeDigest = candidate.scopeDigest;
  if (
    typeof log !== "string" ||
    log.length === 0 ||
    !Array.isArray(ids) ||
    !ids.every((x) => typeof x === "string") ||
    !Array.isArray(blockingAttemptIds) ||
    !blockingAttemptIds.every((x) => typeof x === "string") ||
    !Array.isArray(handoffReservations) ||
    !handoffReservations.every(
      (h) =>
        h !== null &&
        typeof h === "object" &&
        typeof (h as Record<string, unknown>).runId === "string" &&
        typeof (h as Record<string, unknown>).attemptId === "string" &&
        Number.isInteger((h as Record<string, unknown>).handoffGeneration),
    ) ||
    typeof scopeDigest !== "string" ||
    scopeDigest.length === 0
  ) {
    throw new ProtocolInvariantError(
      "RESUME_SCOPE_REQUIRED",
      "Whole-queue recovery requires complete ExpectedRecoveryScope (log, ids, blockingAttemptIds, handoffReservations, scopeDigest)",
      false,
    );
  }
  const normalized: ExpectedRecoveryScope = {
    log,
    ids: [...(ids as string[])],
    blockingAttemptIds: [...(blockingAttemptIds as string[])],
    handoffReservations: (handoffReservations as HandoffRecoveryTarget[]).map((h) => ({
      runId: h.runId,
      attemptId: h.attemptId,
      handoffGeneration: h.handoffGeneration,
    })),
    scopeDigest,
  };
  if (computeRecoveryScopeDigest(normalized) !== normalized.scopeDigest) {
    throw new ProtocolInvariantError(
      "RESUME_SCOPE_CHANGED",
      "ExpectedRecoveryScope digest is inconsistent with its declared targets; refresh and confirm again",
      false,
    );
  }
  return normalized;
}

export type MailboxTurnSubmitCommand = Extract<MailboxCommand, { readonly kind: "turn.submit" }>;

/**
 * v5.1 Atomic Joint Event-Budget Helpers (`Probes A & A2`):
 * - Measures exact JSON-escaped UTF-8 string content bytes (`JSON.stringify(value)` minus outer quotes).
 * - Enforces non-truncatable routing identifier ingress bounds (`MAX_ROUTING_ID_BYTES = 512`, `MAX_RUN_ID_BYTES = 3900`).
 * - Projects arbitrarily long `native_thread_ref` (`12KiB+` verbatim preserved in Host SQLite) onto a bounded
 *   `<= MAX_SUMMARY_NATIVE_THREAD_REF_BYTES` (256B) content-addressed wire handle `ref:sha256:<64-hex>` when oversized.
 */
export function jsonEscapedStringBytes(value: string): number {
  return Buffer.byteLength(JSON.stringify(value), "utf8") - 2;
}

export function assertRoutingIdentifierBounds(
  label: string,
  value: string,
  maxBytes: number = PROTOCOL_LIMITS.MAX_ROUTING_ID_BYTES,
): void {
  const bytes = jsonEscapedStringBytes(value);
  if (bytes > maxBytes) {
    throw new ProtocolInvariantError(
      "IDENTIFIER_TOO_LARGE",
      `Identifier '${label}' (${bytes} JSON-escaped UTF-8 bytes) exceeds protocol limit (${maxBytes}B)`,
      false,
    );
  }
}

export function projectBoundedNativeThreadRef(rawNativeThreadRef: string): string {
  if (
    jsonEscapedStringBytes(rawNativeThreadRef) <=
    PROTOCOL_LIMITS.MAX_SUMMARY_NATIVE_THREAD_REF_BYTES
  ) {
    return rawNativeThreadRef;
  }
  const digest = createHash("sha256").update(rawNativeThreadRef, "utf8").digest("hex");
  return `ref:sha256:${digest}`;
}

/**
 * v5.2 Strictly Injective (Collision-Free) Bounded `attemptId` Derivation (`v5.1` Probe D):
 * Partitioned into three pairwise-disjoint output formats across ALL valid `(runId, attemptNo)`:
 * 1. Short `runId <= 128B` matching legacy v5.1 compact stem `/^att_[0-9a-f]{32}$/` -> `${runId}:raw${attemptNo}`
 *    (avoids colliding with any persisted v5.1 `att_<32hex>:att<N>` row in an upgraded Host SQLite DB).
 * 2. All other short `runId <= 128B` -> `${runId}:att${attemptNo}` (ends in ASCII digit `[0-9]`).
 * 3. Long `runId > 128B` -> `at_${sha256Hex64}:att${attemptNo}~` (`74B` max, 256-bit SHA-256 stem `at_<64hex>` <= 128B,
 *    ending in `'~'`, mathematically disjoint from ALL literal `:att<N>` and `:raw<N>` codomains!).
 */
export function deriveBoundedAttemptId(runId: string, attemptNo: number): string {
  if (jsonEscapedStringBytes(runId) <= PROTOCOL_LIMITS.MAX_COMPACT_ATTEMPT_RUN_ID_BYTES) {
    if (/^att_[0-9a-f]{32}$/.test(runId)) {
      return `${runId}:raw${attemptNo}`;
    }
    return `${runId}:att${attemptNo}`;
  }
  const digest64 = createHash("sha256").update(runId, "utf8").digest("hex");
  return `at_${digest64}:att${attemptNo}~`;
}

export class ProtocolInvariantError extends Error {
  readonly code: string;
  readonly retryable: boolean;
  constructor(code: string, message: string, retryable = false) {
    super(message);
    this.code = code;
    this.retryable = retryable;
  }
}
