/**
 * `@starlink/gateway-contracts` — Pure TypeScript SSOT Domain & Wire Contracts (`v5.3` + Stage-0 Wire Envelopes).
 *
 * ARCHITECTURAL RED LINE:
 * ZERO imports from `effect` or `ws` are permitted anywhere in `packages/gateway-contracts`.
 */
export * from "./agentAuth.ts";
export * from "./clientAuth.ts";
export * from "./contracts.ts";
export * from "./mailboxOrdering.ts";
export * from "./protocolVersion.ts";
export * from "./schema.ts";

import type { SouthboundPoolKind } from "./agentAuth.ts";
import type {
  ChatListSortTuple,
  ConversationFolder,
  ConversationSummaryView,
  ExpectedRecoveryScope,
  GetDifferenceResponse,
  MailboxClaim,
  MailboxCommand,
  MailboxLedgerStatus,
  PtsCommitBatch,
  PushSignal,
  RenderedApprovalTarget,
  RunPromptDetailView,
  RunStatus,
  TimelineItemView,
} from "./contracts.ts";

/** 请求须带 `Authorization: Bearer <访问令牌>`；账号由令牌决定，不接受请求体自报。 */
export interface IssueWsTicketRequest {
  readonly deviceId: string;
  readonly platform: "ios" | "android" | "web" | "desktop";
  /** 见 `CONTROL_PROTOCOL_VERSION`。 */
  readonly protocolVersion?: number;
}

export interface IssueWsTicketResponse {
  readonly ticket: string;
  readonly expiresAtMs: number;
  /** 令牌所属账号；客户端据此确认没有把另一个账号的数据写进本地库。 */
  readonly accountId: string;
  /** 授权剩余时长。用相对值，避免依赖客户端时钟。 */
  readonly authorizationTtlMs: number;
}

/** `auth.refresh`（规范 §6.3 的 `AUTH_REFRESH`）的应答。 */
export interface AuthRefreshResult {
  readonly authorizationTtlMs: number;
}

/** Host 对一条信箱指令的答复。 */
export type MailboxConsumeOutcome =
  | {
      readonly outcome: "committed";
      readonly status?: RunStatus;
      readonly resolvedItem?: TimelineItemView;
    }
  | { readonly outcome: "recorded_in_timeline"; readonly rejectCode: string }
  | { readonly outcome: "expired_in_flight" }
  | { readonly outcome: "history_indeterminate" }
  | {
      readonly outcome: "rejected_orphan";
      readonly rejectCode: string;
      readonly rejectMessage: string;
    };

/** `command.submit` 的应答。 */
export type CommandSubmitResult =
  | {
      readonly delivery: "committed";
      readonly status?: RunStatus;
      readonly rejectedInTimelineCode?: string;
      readonly resolvedItem?: TimelineItemView;
    }
  | {
      readonly delivery: "accepted_by_mailbox";
      readonly mailboxSeq: number;
      readonly expiresAtMs: number;
      readonly ledgerStatus?: MailboxLedgerStatus;
    }
  | { readonly delivery: "already_settled_tombstone"; readonly outcome: MailboxLedgerStatus };

/** SDK 提交指令的回执：网关的答复，或“已保存在本机，稍后自动发送”。 */
export type CommandSubmitReceipt =
  | CommandSubmitResult
  | {
      readonly delivery: "queued_on_device";
      /** 暂时没有送出的原因，例如没有网络或需要重新登录。 */
      readonly reason: WireErrorPayload;
    };

/** 本机发件箱里的一条指令。得到网关受理或终态答复后就从这里消失，转由时间线与信箱体现。 */
export interface OutboxEntryView {
  readonly agentId: string;
  readonly clientCommandId: string;
  readonly command: MailboxCommand;
  /**
   * - `queued`：从未发出，撤回立即生效；
   * - `sending`：已发出，正在等答复；
   * - `unconfirmed`：发出过但没有得到答复，结果未知；联网后以同一 ID 核对，不会重复执行；
   * - `rejected`：不会再发送，留到用户清除或重新提交。
   */
  readonly status: "queued" | "sending" | "unconfirmed" | "rejected";
  /** 仅 `rejected` 时非空；过期为 `MAILBOX_COMMAND_TTL_EXPIRED`。 */
  readonly rejection: { readonly code: string; readonly message: string } | null;
}

/** `mailbox.getOutcome` 的应答：区分“从未到达网关”和“结算记录已过保留期”。 */
export type MailboxCommandOutcomeView =
  | {
      readonly found: false;
      readonly reason: "absent" | "retention_expired";
      readonly expiredOutcome?: MailboxLedgerStatus;
      readonly submittedEventLogId?: string | null;
    }
  | {
      readonly found: true;
      readonly mailboxSeq: number;
      readonly status: MailboxLedgerStatus;
      readonly submittedEventLogId: string | null;
      readonly dispatchedEventLogId: string | null;
    };

export interface WireErrorPayload {
  readonly code: string;
  readonly message: string;
  readonly retryable: boolean;
}

// ---------------- Northbound (Client <-> Gateway) WSS Wire Frames ----------------

export type NorthboundRpcRequest =
  | {
      readonly type: "RPC_REQ";
      readonly rpcId: string;
      readonly method: "ping";
    }
  | {
      readonly type: "RPC_REQ";
      readonly rpcId: string;
      readonly method: "auth.refresh";
      readonly params: { readonly accessToken: string };
    }
  | {
      readonly type: "RPC_REQ";
      readonly rpcId: string;
      readonly method: "sync.getDifference";
      readonly params: {
        readonly agentId: string;
        readonly eventLogId: string | null;
        readonly afterPts: number | null;
        readonly maxBytes?: number;
        readonly hotWindowLimit?: number;
      };
    }
  | {
      readonly type: "RPC_REQ";
      readonly rpcId: string;
      readonly method: "sync.ack";
      readonly params: {
        readonly agentId: string;
        readonly eventLogId: string;
        readonly toPts: number;
      };
    }
  | {
      readonly type: "RPC_REQ";
      readonly rpcId: string;
      readonly method: "timeline.getRange";
      readonly params: {
        readonly agentId: string;
        readonly conversationId: string;
        readonly fromSeq: number;
        readonly toSeq: number;
      };
    }
  | {
      readonly type: "RPC_REQ";
      readonly rpcId: string;
      readonly method: "chatList.loadOlder";
      readonly params: {
        readonly agentId: string;
        readonly folder: ConversationFolder;
        readonly cursor: ChatListSortTuple;
        readonly limit: number;
      };
    }
  | {
      readonly type: "RPC_REQ";
      readonly rpcId: string;
      readonly method: "run.getPromptDetail";
      readonly params: {
        readonly agentId: string;
        readonly conversationId: string;
        readonly runId: string;
      };
    }
  | {
      readonly type: "RPC_REQ";
      readonly rpcId: string;
      readonly method: "recovery.getScope";
      readonly params: {
        readonly agentId: string;
        readonly conversationId: string;
      };
    }
  | {
      readonly type: "RPC_REQ";
      readonly rpcId: string;
      readonly method: "recovery.resumeQueue";
      readonly params: {
        readonly agentId: string;
        readonly conversationId: string;
        readonly commandId: string;
        readonly expectedRecovery: ExpectedRecoveryScope;
        readonly nowMs: number;
      };
    }
  | {
      readonly type: "RPC_REQ";
      readonly rpcId: string;
      readonly method: "command.submit";
      readonly params: {
        readonly agentId: string;
        readonly clientCommandId: string;
        readonly submittedEventLogId: string | null;
        readonly clientElapsedMs?: number;
        readonly command: MailboxCommand;
      };
    }
  | {
      readonly type: "RPC_REQ";
      readonly rpcId: string;
      readonly method: "mailbox.listPending";
      readonly params: {
        readonly agentId: string;
      };
    }
  | {
      readonly type: "RPC_REQ";
      readonly rpcId: string;
      readonly method: "mailbox.cancel";
      readonly params: {
        readonly agentId: string;
        readonly clientCommandId: string;
      };
    }
  | {
      readonly type: "RPC_REQ";
      readonly rpcId: string;
      readonly method: "mailbox.getOutcome";
      readonly params: {
        readonly agentId: string;
        readonly clientCommandId: string;
        readonly expectedPayloadSha256?: string;
      };
    };

export type NorthboundDownlinkFrame =
  | {
      readonly type: "RPC_RES";
      readonly rpcId: string;
      readonly ok: true;
      readonly serverNowMs: number;
      readonly result: unknown;
    }
  | {
      readonly type: "RPC_RES";
      readonly rpcId: string;
      readonly ok: false;
      readonly serverNowMs: number;
      readonly error: WireErrorPayload;
    }
  | {
      readonly type: "NOTIFY_DATA";
      readonly agentId: string;
      readonly eventLogId: string;
      readonly prevPts: number;
      readonly toPts: number;
      readonly batch: PtsCommitBatch;
      readonly serverNowMs: number;
    }
  | {
      readonly type: "NOTIFY_HINT";
      readonly agentId: string;
      readonly eventLogId: string;
      readonly latestPts: number;
      readonly serverNowMs: number;
    }
  | {
      readonly type: "MAILBOX_UPDATED";
      readonly agentId: string;
      readonly serverNowMs: number;
    }
  | {
      readonly type: "OUTPUT_STREAM_FRAME";
      readonly agentId: string;
      readonly conversationId: string;
      readonly runId: string;
      readonly mode: "delta" | "replace" | "reset";
      readonly chunk: string;
    };

// ---------------- Multi-Cluster Starlink-Forward Routing & Ticket Contracts ----------------

export interface GatewayProcessLease {
  readonly clusterId: string;
  readonly gatewayId: string;
  readonly bootId: string;
  readonly internalEndpoint: string;
  readonly draining: boolean;
  readonly expiresAtMs: number;
}

export interface WorkerFourTupleRoute {
  readonly clusterId: string;
  readonly pool: SouthboundPoolKind;
  readonly accountId: string;
  readonly agentId: string;
  readonly gatewayId: string;
  readonly bootId: string;
  readonly connId: string;
  readonly workerBootId: string;
  readonly workerConnSeq: number;
  readonly registeredAtMs: number;
}

export interface BackoffServerHint {
  readonly retryAfterHeader?: string | number;
  readonly responseDateHeaderMs?: number;
  readonly retryAfterMs?: number;
  readonly spreadMs?: number;
}

// ---------------- Southbound Control WSS (Gateway <-> Agent Host) ----------------

/** 两种南向连接建立后网关发出的第一帧。 */
export interface SouthboundChallengeFrame {
  readonly type: "SOUTH_CHALLENGE";
  readonly nonce: string;
}

/** 推送信号不带归属：网关按连接的身份补上。 */
export type SouthboundPushSignal = Omit<PushSignal, "accountId" | "agentId">;

export type SouthboundControlHostToGatewayFrame =
  | {
      readonly type: "SOUTH_HELLO";
      /** 对 `SOUTH_CHALLENGE.nonce` 的签名；身份只从这里得出，之后的帧不再携带。 */
      readonly proof: string;
      /** 见 `CONTROL_PROTOCOL_VERSION`。 */
      readonly protocolVersion?: number;
      readonly eventLogId: string;
      readonly headPts: number;
      readonly hasPendingApprovals: boolean;
      readonly workerConnSeq?: number;
    }
  | {
      /** 以新密钥签名的轮换请求。 */
      readonly type: "SOUTH_CREDENTIAL_ROTATE";
      readonly proof: string;
    }
  | {
      readonly type: "SOUTH_PONG";
      readonly nonce: string;
      readonly headPts: number;
    }
  | {
      readonly type: "SOUTH_COMMITTED_BATCH";
      readonly eventLogId: string;
      readonly prevPts: number;
      readonly batch: PtsCommitBatch;
      readonly hasPendingApprovals: boolean;
    }
  | {
      readonly type: "SOUTH_PUSH_SIGNALS";
      readonly signals: readonly SouthboundPushSignal[];
    }
  | {
      readonly type: "SOUTH_RPC_RES";
      readonly rpcId: string;
      readonly ok: true;
      readonly hostEventLogId: string;
      readonly result: unknown;
    }
  | {
      readonly type: "SOUTH_RPC_RES";
      readonly rpcId: string;
      readonly ok: false;
      readonly hostEventLogId: string;
      readonly error: WireErrorPayload;
    };

export type SouthboundControlGatewayToHostFrame =
  | SouthboundChallengeFrame
  | {
      readonly type: "SOUTH_CREDENTIAL_ROTATED";
      readonly credentialId: string;
    }
  | {
      readonly type: "SOUTH_WELCOME";
      readonly connectionGeneration: number;
      readonly authorityEpoch: number;
      readonly serverNowMs: number;
      readonly gatewayId?: string;
      readonly bootId?: string;
      readonly connId?: string;
    }
  | {
      readonly type: "SOUTH_PING";
      readonly nonce: string;
      /**
       * 网关最近收到的 `SOUTH_PONG` 的 `nonce`，仅在刚复核过凭证时携带。
       * 云端宿主机据此续租，从自己发出那次 `SOUTH_PONG` 的时刻起算。
       */
      readonly ackedPongNonce?: string;
      readonly serverNowMs: number;
    }
  | {
      readonly type: "SOUTH_PUB_ACK";
      readonly ackedPts?: number;
      readonly ackedPushIds?: readonly string[];
    }
  | {
      readonly type: "ENSURE_FORWARD_TUNNEL";
      readonly pool: "forward";
      readonly requestId: string;
      readonly targetClusterId: string;
      readonly deadlineMs: number;
    }
  | {
      readonly type: "SOUTH_DRAIN";
      readonly earliestRedialAtMs: number;
      readonly spreadMs: number;
      readonly hardCloseAtMs: number;
      readonly reason: string;
    }
  | {
      readonly type: "SOUTH_RPC_REQ";
      readonly rpcId: string;
      readonly method:
        | "host.getDifference"
        | "host.getTimelineRange"
        | "host.loadOlderConversations"
        | "host.getRunPromptDetail"
        | "host.getRecoveryScope"
        | "host.resumeConversationQueue"
        | "host.consumeMailboxCommand"
        | "host.reconcileOrCloseEligibility"
        | "host.hasCommandReceipt";
      readonly params: Record<string, unknown>;
    };

// ---------------- Southbound Data / Forward WSS (Agent Host <-> Gateway) ----------------

export type ForwardStreamMode = "interactive" | "batch" | "endpoint_http";

export type ForwardStreamResetCode =
  | "CANCELLED"
  | "SLOW_CONSUMER"
  | "STALE_ROUTE"
  | "QUOTA_EXCEEDED"
  | "PROTOCOL_ERROR"
  | "DRAIN_DEADLINE"
  | "CREDENTIAL_REVOKED"
  | "UPSTREAM_ERROR";

export type SouthboundDataFrame =
  | SouthboundChallengeFrame
  | {
      readonly type: "DATA_HELLO";
      readonly proof: string;
      readonly workerConnSeq?: number;
      readonly requestId?: string;
    }
  | {
      readonly type: "DATA_WELCOME";
      readonly connId: string;
      readonly gatewayId: string;
      readonly bootId: string;
      readonly serverNowMs: number;
    }
  | {
      readonly type: "DATA_OUTPUT_CHUNK";
      readonly conversationId: string;
      readonly runId: string;
      readonly mode: "delta" | "replace" | "reset";
      readonly chunk: string;
    }
  | {
      readonly type: "FWD_PING";
      readonly nonce: string;
    }
  | {
      readonly type: "FWD_PONG";
      readonly nonce: string;
    }
  | {
      readonly type: "FWD_DRAIN";
      readonly earliestRedialAtMs: number;
      readonly spreadMs: number;
      readonly hardCloseAtMs: number;
    }
  | {
      readonly type: "FWD_STREAM_OPEN";
      readonly streamId: number;
      readonly requestId: string;
      readonly mode: ForwardStreamMode;
      readonly expectedWorkerConnSeq?: number;
      readonly authorityEpoch?: number;
      readonly remainingBudgetMs: number;
      readonly httpMethod?: string;
      readonly subpath?: string;
      readonly headers?: Readonly<Record<string, string>>;
    }
  | {
      readonly type: "FWD_STREAM_OPEN_OK";
      readonly streamId: number;
      readonly httpStatus?: number;
      readonly contentType?: string;
      readonly headers?: Readonly<Record<string, string>>;
    }
  | {
      readonly type: "FWD_STREAM_OPEN_ERR";
      readonly streamId: number;
      readonly code:
        | "STALE_ROUTE"
        | "AUTH_FORBIDDEN"
        | "EPOCH_FENCED"
        | "QUOTA_EXCEEDED"
        | "ENDPOINT_DENIED"
        | "UPSTREAM_ERROR";
      readonly message: string;
      readonly activeWorkerConnSeq?: number;
    }
  | {
      readonly type: "FWD_STREAM_DATA";
      readonly streamId: number;
      readonly chunkSeq: number;
      readonly payloadBase64: string;
      readonly byteLength: number;
    }
  | {
      readonly type: "FWD_STREAM_CREDIT";
      readonly streamId: number;
      readonly grantBytes: number;
    }
  | {
      readonly type: "FWD_STREAM_EOF";
      readonly streamId: number;
    }
  | {
      readonly type: "FWD_STREAM_RST";
      readonly streamId: number;
      readonly code: ForwardStreamResetCode;
      readonly message: string;
    };

// ---------------- Pure UI Facade Contract (Zero Effect Types) ----------------

export interface AmgClientUiSnapshot {
  readonly connected: boolean;
  readonly connectionPhase: "disconnected" | "connecting" | "connected" | "racing_replacement";
  readonly socketGeneration: number;
  readonly conversations: readonly ConversationSummaryView[];
  readonly pendingMailboxCountByAgent: Readonly<Record<string, number>>;
  /** 仍在本机的指令，按提交顺序。 */
  readonly outbox: readonly OutboxEntryView[];
  readonly liveOutputByRunId: Readonly<Record<string, string>>;
}

export interface AmgMobileWebSdk {
  getSnapshot(): AmgClientUiSnapshot;
  subscribe(listener: () => void): () => void;
  /** 建立连接。此后意外断开会自动重连，状态见快照的 `connectionPhase`。 */
  connect(): Promise<void>;
  /** 在 `AppState` 进入后台的回调里直接调用；后台无请求等待连接满 30 秒后停止自动重连。 */
  enterBackground(): void;
  /** 在 `AppState` 回到前台的回调里直接调用：恢复自动重连，并立即检查现有连接。 */
  resumeForeground(): Promise<{
    readonly winner: "existing_socket" | "replacement_socket";
    readonly socketGeneration: number;
    readonly replacementDialed: boolean;
  }>;
  syncAgent(agentId: string): Promise<void>;
  paginateOlderChatList(
    folder?: ConversationFolder,
    limitPerAgent?: number,
  ): Promise<{
    readonly loadedNewConversations: number;
    readonly skippedOfflineAgentHoles: readonly string[];
  }>;
  loadTimelineRange(
    agentId: string,
    conversationId: string,
    fromSeq: number,
    toSeq: number,
  ): Promise<readonly TimelineItemView[]>;
  getTimelineItems(agentId: string, conversationId: string): readonly TimelineItemView[];
  /**
   * 提交一条指令。允许离线的指令先存入本机发件箱（立即出现在快照的 `outbox`），再按会话顺序发送：
   * 网关答复后返回答复；没有网络时返回 `queued_on_device`，联网后自动发送，不需要重新提交。
   * 审批等不允许离线的指令只在联网时直接发送，失败即告知，不会留在本机。
   */
  submitMailboxCommand(input: {
    readonly agentId: string;
    readonly clientCommandId: string;
    readonly command: MailboxCommand;
  }): Promise<CommandSubmitReceipt>;
  listPendingMailbox(agentId: string): Promise<ReadonlyArray<{ readonly clientCommandId: string; readonly status: string }>>;
  /** 撤回一条指令，或清除 `outbox` 中被拒绝的记录。返回 true 即保证它不会执行；从未发出的指令离线也能撤回。 */
  cancelPendingMailbox(agentId: string, clientCommandId: string): Promise<boolean>;
  bindApprovalTarget(
    agentId: string,
    conversationId: string,
    convSeq: number,
  ): RenderedApprovalTarget;
  approveCard(input: {
    readonly agentId: string;
    readonly conversationId: string;
    readonly convSeq: number;
    readonly optionId: string;
    readonly commandId: string;
    readonly renderedTarget: RenderedApprovalTarget;
  }): Promise<TimelineItemView>;
  fetchRecoveryScope(agentId: string, conversationId: string): Promise<ExpectedRecoveryScope>;
  resumeHeldQueue(input: {
    readonly agentId: string;
    readonly conversationId: string;
    readonly commandId: string;
    readonly expectedRecovery: ExpectedRecoveryScope;
  }): Promise<ConversationSummaryView>;
  inspectFullPrompt(
    agentId: string,
    conversationId: string,
    runId: string,
  ): Promise<RunPromptDetailView>;
  close(): Promise<void>;
}

export type { MailboxClaim };
