import type { DatabaseSync } from "node:sqlite";
import type {
  BlobRef,
  ConversationFolder,
  ConversationSummaryView,
  ConversationSyncMode,
  ExpectedRecoveryScope,
  PtsDomainEvent,
  PushSignal,
  RunStatus,
  TimelineItemPayload,
  TimelineItemView,
  deriveInteractionCardState,
} from "@starlink/gateway-contracts/contracts";
import type {
  AgentHostListeners,
  CommandOutputHub,
  ProviderAdapter,
  SyncMeta,
} from "./types.ts";

/**
 * `AgentHostRuntime` 内部子模块共享的内核上下文。
 * 只供 `kernel/*.ts` 内部协作，不作为包外公开 API 暴露。
 */
export interface HostKernelContext {
  readonly agentId: string;
  readonly accountId: string;
  readonly instanceId: string;
  readonly defaultProviderInstanceId: string;
  readonly db: DatabaseSync;
  readonly outputHub: CommandOutputHub;
  readonly syncMeta: SyncMeta;
  readonly listeners: AgentHostListeners;
  readonly crashAfterCommitBeforePublish: boolean;
  readonly crashDuringRecoveryAfterReconcilingMark: boolean;
  readonly pauseAfterRecoveryChunkCountForTest: number | null;

  nowMonotonicMs(): number | undefined;
  getRegisteredAdapter(providerInstanceId: string): ProviderAdapter | undefined;
  hasRegisteredAdapter(providerInstanceId: string): boolean;
  ensureProviderInstanceRow(providerInstanceId: string, providerKind: string): void;
  assertAuthorityLeaseValid(nowMs: number): void;
  initSchemaOnDb(target: DatabaseSync): void;
  rotateSyncStateEventLogInternal(
    db: DatabaseSync,
    newEventLogId: string,
    opts?: { setDisasterRecoveryHold?: boolean },
  ): void;

  getRunStatus(runId: string): RunStatus | undefined;
  isConversationQueueHeld(conversationId: string): boolean;
  hasOtherActiveOrReservedSlot(conversationId: string, excludeRunId?: string): boolean;

  withEventSinkTx<T>(
    principalId: string,
    commandId: string,
    nowMs: number,
    decideAndApply: (allocPts: () => number) => {
      result: T;
      events: PtsDomainEvent[];
      pushes?: { signal: PushSignal; targetInteractionId?: string; ttlMs?: number }[];
    },
    payloadSha256?: string,
  ): T;

  flushPendingPublications(nowMs: number): void;

  upsertTimelineItemInternal(input: {
    conversationId: string;
    itemId: string;
    runId: string | null;
    runAttemptId?: string | null;
    countsAsUnread: boolean;
    payload: TimelineItemPayload;
    nowMs: number;
    pts: number;
  }): { item: TimelineItemView; convSummary: ConversationSummaryView };

  // 跨模块协作（视图 / 交互 / 执行 / 恢复）
  buildSummaryView(conversationId: string): ConversationSummaryView;
  readConversationRecoveryTargetsInternal(conversationId: string): {
    scope: ExpectedRecoveryScope;
    heldQueueRows: { run_id: string; assistant_item_id: string }[];
    blockingAttempts: { attempt_id: string }[];
  };

  getDerivedInteractionStateByUid(
    interactionUid: number,
  ): ReturnType<typeof deriveInteractionCardState> | null;
  projectInteractionCardInternal(
    interactionUid: number,
    countsAsUnread: boolean,
    nowMs: number,
    pts: number,
  ): { item: TimelineItemView; convSummary: ConversationSummaryView };
  isInteractionProjectionOutdatedInternal(interactionUid: number): boolean;
  prepareInteractionCancellationStateInternal(attemptId: string, nowMs: number): void;
  flushOutdatedInteractionProjectionsChunked(
    attemptIds: readonly string[],
    conversationId: string,
    nowMs: number,
    commandPrefix: string,
    reserveBytes?: number,
  ): void;
  collectOutdatedInteractionEventsInternal(
    attemptIds: readonly string[],
    nowMs: number,
    pts: number,
    opts?: {
      readonly priorEvents?: readonly PtsDomainEvent[];
      readonly trailingItemReserveBytes?: number;
    },
  ): PtsDomainEvent[];
  reprojectOpenInteractionsForAttemptInternal(
    attemptId: string,
    nowMs: number,
    pts: number,
  ): PtsDomainEvent[];
  reprojectUncertainInteractionsForAttemptsInternal(
    attemptIds: readonly string[],
    nowMs: number,
    pts: number,
    opts?: {
      readonly priorEvents?: readonly PtsDomainEvent[];
      readonly trailingItemReserveBytes?: number;
    },
  ): PtsDomainEvent[];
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
  }): TimelineItemView;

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
  }): ConversationSummaryView;
  markConversationRead(input: {
    principalId: string;
    commandId: string;
    conversationId: string;
    readVisibleSeq: number;
    nowMs: number;
  }): ConversationSummaryView;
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
  }): ConversationSummaryView;
  spawnAttemptAndStartEffectInternal(input: {
    conversationId: string;
    runId: string;
    attemptNo: number;
    providerInstanceId: string;
    nativeThreadRef: string;
    nowMs: number;
  }): string;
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
  }): { runId: string; runAttemptId: string | null; status: RunStatus };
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
  }): { status: RunStatus };
  promoteNextQueuedRunIfIdle(conversationId: string, nowMs: number): void;
}
