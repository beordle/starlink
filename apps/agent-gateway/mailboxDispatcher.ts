/**
 * 信箱派发的唯一执行路径。
 *
 * 在线提交与存量派发只在“指令如何被认领”上不同；认领之后的派发、对账与结算都走 `deliver`。
 * 先后关系由账本在写事务内按会话判定，本模块不加锁：能认领到的指令彼此没有依赖，可以并发派发。
 * 账本（`StatelessAgentGateway`）决定状态能否转移，本模块决定何时与 Host 通信，
 * Host 通过 `HostCommandPort` 接入，因此本模块不知道连接是 WebSocket 还是测试替身。
 */
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as FiberSet from "effect/FiberSet";
import * as Scope from "effect/Scope";

import {
  COMMAND_POLICIES,
  ProtocolInvariantError,
  isTerminalMailboxStatus,
  type CommandReceiptStatus,
  type CommandSubmitResult,
  type MailboxClaim,
  type MailboxCommand,
  type MailboxConsumeOutcome,
  type MailboxLedgerStatus,
} from "@starlink/gateway-contracts";
import {
  gatewayMailboxDispatchedTotal,
  gatewayMailboxSettledTotal,
  incrementCounter,
} from "@starlink/platform/observability";
import type {
  AgentConnectionHandle,
  ClaimedMailboxEntry,
  StatelessAgentGateway,
  SubmitMailboxCommandInput,
} from "./kernel.ts";

export interface ConsumeCommandRequest {
  readonly clientCommandId: string;
  readonly submittedEventLogId: string | null;
  readonly dispatchedEventLogId: string;
  readonly expectedHostEventLogId: string;
  /** 停止所针对的时间线；其他指令为 null。 */
  readonly targetEventLogId: string | null;
  readonly commandCreatedAtMs: number;
  readonly ttlExpiredAtGateway: boolean;
  readonly claimNowMs: number;
  readonly remainingBudgetMs: number | undefined;
  readonly monotonicElapsedSinceClaimMs: number;
  readonly command: MailboxCommand;
}

export interface ReconcileCommandRequest {
  readonly principalId: string;
  readonly commandId: string;
  readonly submittedEventLogId: string | null;
  readonly dispatchedEventLogId: string | null;
  readonly commandCreatedAtMs: number;
  readonly payloadSha256: string;
  readonly nowMs: number;
}

export interface HostCommandPort {
  /** 该 Agent 当前可用的连接；离线时为 null。 */
  readonly activeConnection: (agentId: string) => AgentConnectionHandle | null;
  readonly consume: (
    connection: AgentConnectionHandle,
    request: ConsumeCommandRequest,
  ) => Effect.Effect<MailboxConsumeOutcome, ProtocolInvariantError>;
  readonly reconcile: (
    connection: AgentConnectionHandle,
    request: ReconcileCommandRequest,
  ) => Effect.Effect<CommandReceiptStatus, ProtocolInvariantError>;
}

/**
 * 一次派发的结果：
 * - `answered`：Host 给出了业务答复，已结算；
 * - `reconciled`：没有拿到业务答复，但 Host 已确认该指令是否提交过，并关闭了迟到提交的可能；
 * - `unconfirmed`：结果未知，行保留为 `dispatched_unconfirmed`，等待以后对账；
 * - `refused`：Host 同步拒绝，且尚未向用户承诺受理，行已删除。
 */
type Delivery =
  | {
      readonly kind: "answered";
      readonly outcome: MailboxConsumeOutcome;
      readonly applied: boolean;
      readonly status: MailboxLedgerStatus;
    }
  | {
      readonly kind: "reconciled";
      readonly status: MailboxLedgerStatus;
      readonly cause: ProtocolInvariantError | null;
    }
  | { readonly kind: "unconfirmed"; readonly error: ProtocolInvariantError }
  | { readonly kind: "refused"; readonly error: ProtocolInvariantError };

/** 租约比等待 Host 的时限略长，保证超时后的结算仍在租约内，不会被另一次认领抢走。 */
const LEASE_MARGIN_MS = 1_000;

const LEASE_EXPIRED = "MAILBOX_CLAIM_LEASE_EXPIRED";
const TRANSPORT_LOSS_CODES: ReadonlySet<string> = new Set([
  "AGENT_OFFLINE",
  "AGENT_TRANSPORT_INTERRUPTED",
  "CREDENTIAL_REVOKED",
]);

const toProtocolError = (err: unknown): ProtocolInvariantError =>
  err instanceof ProtocolInvariantError
    ? err
    : new ProtocolInvariantError(
        "AGENT_TRANSPORT_INTERRUPTED",
        err instanceof Error ? err.message : String(err),
        true,
      );

const attempt = <A>(run: () => A): Effect.Effect<A, ProtocolInvariantError> =>
  Effect.try({
    try: run,
    catch: (err) =>
      err instanceof ProtocolInvariantError
        ? err
        : new ProtocolInvariantError("INTERNAL_ERROR", String(err), true),
  });

export interface MailboxDispatcher {
  readonly submit: (
    input: SubmitMailboxCommandInput,
  ) => Effect.Effect<CommandSubmitResult, ProtocolInvariantError>;
  /**
   * 重新计算就绪指令并在后台派发。Agent 上线、或信箱因本模块以外的原因变化（如用户撤回）时调用；
   * 指令结算与租约到期后会自动触发。
   */
  readonly dispatchReady: (agentId: string) => Effect.Effect<void>;
}

export const makeMailboxDispatcher = Effect.fnUntraced(function* (opts: {
  readonly ledger: StatelessAgentGateway;
  readonly hosts: HostCommandPort;
  readonly leaseMs: number;
  readonly now?: () => number;
}): Effect.fn.Return<MailboxDispatcher, never, Scope.Scope> {
  const { ledger, hosts, leaseMs } = opts;
  const now = opts.now ?? (yield* Clock.Clock).currentTimeMillisUnsafe;
  // 有调用方在等待时，对账必须很快给出结论，不能再等一个完整租约。
  const callerReconcileTimeoutMs = Math.max(500, Math.min(2_000, leaseMs * 4));

  // 后台派发由本模块持有，Scope 关闭时全部中断；未结算的行保留租约，由下一条连接接管。
  const background = yield* FiberSet.make<void>();

  const withTimeout = <A>(
    effect: Effect.Effect<A, ProtocolInvariantError>,
    timeoutMs: number,
  ): Effect.Effect<A, ProtocolInvariantError> =>
    effect.pipe(
      Effect.timeoutOrElse({
        duration: `${timeoutMs} millis`,
        orElse: () =>
          Effect.fail(
            new ProtocolInvariantError(
              LEASE_EXPIRED,
              `Command exceeded ${leaseMs}ms claim lease`,
              false,
            ),
          ),
      }),
    );

  const deliver = (
    connection: AgentConnectionHandle,
    claim: MailboxClaim,
    entry: ClaimedMailboxEntry,
    /** 提交者是否仍在等待应答，即尚未向用户承诺“已受理”。 */
    callerWaiting: boolean,
    /** 对账前延长租约时，通知持有者新的到期时间。 */
    onLeaseRenewed: (expiresAtMs: number) => void,
  ): Effect.Effect<Delivery, ProtocolInvariantError> =>
    Effect.gen(function* () {
      const { offlineAllowed } = COMMAND_POLICIES[entry.commandKind];
      const settle = (
        transition: Parameters<StatelessAgentGateway["settleMailboxByClaim"]>[0]["transition"],
      ) =>
        attempt(() => {
          const settled = ledger.settleMailboxByClaim({
            agentId: connection.agentId,
            mailboxSeq: entry.mailboxSeq,
            expectedClaim: claim,
            transition,
            nowMs: now(),
            strictClaimMatch: false,
          });
          // 提交者当场得到“已提交”时，其他设备从未见过这条指令，无需刷新排队列表。
          if (!callerWaiting || settled.currentStatus !== "committed") {
            ledger.broadcastMailboxUpdated(connection.accountId, connection.agentId);
          }
          return settled;
        }).pipe(
          Effect.tap((settled) =>
            isTerminalMailboxStatus(settled.currentStatus)
              ? incrementCounter(gatewayMailboxSettledTotal)
              : Effect.void,
          ),
        );

      const markUnconfirmed = (error: ProtocolInvariantError) =>
        settle({
          kind: "mark_dispatched_unconfirmed",
          keepCommandJson: entry.command !== null && offlineAllowed,
        }).pipe(Effect.map((): Delivery => ({ kind: "unconfirmed", error })));

      /** 向 Host 查证是否已提交；未提交则同时封口，之后迟到的派发不会再生效。 */
      const reconcile = (
        dispatchedEventLogId: string | null,
        cause: ProtocolInvariantError | null,
      ): Effect.Effect<Delivery, ProtocolInvariantError> =>
        Effect.gen(function* () {
          const timeoutMs = callerWaiting ? callerReconcileTimeoutMs : leaseMs;
          onLeaseRenewed(
            yield* attempt(() =>
              ledger.renewMailboxClaim(
                connection,
                claim,
                entry.mailboxSeq,
                timeoutMs + LEASE_MARGIN_MS,
              ),
            ),
          );
          const exit = yield* Effect.exit(
            withTimeout(
              hosts.reconcile(connection, {
                principalId: connection.accountId,
                commandId: entry.clientCommandId,
                submittedEventLogId: entry.submittedEventLogId,
                dispatchedEventLogId,
                commandCreatedAtMs: entry.createdAtMs,
                payloadSha256: entry.payloadSha256,
                nowMs: now(),
              }),
              timeoutMs,
            ),
          );
          if (exit._tag === "Failure") {
            return yield* markUnconfirmed(
              new ProtocolInvariantError(
                "AGENT_TRANSPORT_INTERRUPTED",
                "Command outcome is unknown and the Host could not be reached to reconcile it",
                true,
              ),
            );
          }
          const settled = yield* settle({
            kind: "outcome",
            outcome:
              exit.value === "committed"
                ? { outcome: "committed" }
                : exit.value === "indeterminate_closed"
                  ? { outcome: "history_indeterminate" }
                  : { outcome: "expired_in_flight" },
          });
          return { kind: "reconciled", status: settled.currentStatus, cause };
        });

      if (entry.command === null) {
        return yield* reconcile(entry.dispatchedEventLogId, null);
      }

      const stamped = yield* attempt(() =>
        ledger.beginClaimedMailboxEntryDispatch(connection, {
          claimId: claim.claimId,
          authorityEpoch: claim.authorityEpoch,
          mailboxSeq: entry.mailboxSeq,
        }),
      );
      yield* incrementCounter(gatewayMailboxDispatchedTotal);
      const dispatchNowMs = now();
      const exit = yield* Effect.exit(
        withTimeout(
          hosts.consume(connection, {
            clientCommandId: entry.clientCommandId,
            submittedEventLogId: entry.submittedEventLogId,
            dispatchedEventLogId: stamped.dispatchedEventLogId,
            expectedHostEventLogId: stamped.liveHostEventLogId,
            targetEventLogId: stamped.targetEventLogId,
            commandCreatedAtMs: entry.createdAtMs,
            ttlExpiredAtGateway: offlineAllowed && entry.commandExpiresAtMs < dispatchNowMs,
            claimNowMs: dispatchNowMs,
            remainingBudgetMs: offlineAllowed
              ? Math.max(0, entry.commandExpiresAtMs - dispatchNowMs)
              : undefined,
            monotonicElapsedSinceClaimMs: 0,
            command: entry.command,
          }),
          leaseMs,
        ),
      );

      if (exit._tag === "Success") {
        const outcome = exit.value;
        const settled = yield* settle(
          outcome.outcome === "rejected_orphan" && !offlineAllowed
            ? { kind: "abort_pre_registered_online_rejection" }
            : { kind: "outcome", outcome },
        );
        return {
          kind: "answered",
          outcome,
          applied: settled.applied,
          status: settled.currentStatus,
        } satisfies Delivery;
      }

      const error = toProtocolError(Cause.squash(exit.cause));
      if (
        error.code === "COMMAND_COMMIT_ELIGIBILITY_CLOSED" ||
        (callerWaiting && error.code === LEASE_EXPIRED)
      ) {
        return yield* reconcile(stamped.dispatchedEventLogId, error);
      }
      if (callerWaiting && !TRANSPORT_LOSS_CODES.has(error.code)) {
        yield* settle({ kind: "abort_pre_registered_online_rejection" });
        return { kind: "refused", error } satisfies Delivery;
      }
      return yield* markUnconfirmed(error);
    }).pipe(
      Effect.withSpan("mailbox.dispatch", {
        attributes: {
          agentId: connection.agentId,
          commandKind: entry.commandKind,
        },
      }),
    );

  /**
   * 派发一条已认领的指令，并负责它结束之后的接续。它让出了名额，也可能解开了后序，因此立即重新计算；
   * 结果未知时，它自己仍受租约保护，到期满再对账。
   */
  const run = (
    connection: AgentConnectionHandle,
    claim: MailboxClaim,
    entry: ClaimedMailboxEntry,
    callerWaiting: boolean,
  ): Effect.Effect<Delivery, ProtocolInvariantError> =>
    Effect.suspend(() => {
      let leaseExpiresAtMs = claim.leaseExpiresAtMs;
      return deliver(connection, claim, entry, callerWaiting, (expiresAtMs) => {
        leaseExpiresAtMs = expiresAtMs;
      }).pipe(
        Effect.onExit((exit) => {
          const settled = exit._tag === "Success" && exit.value.kind !== "unconfirmed";
          const next = dispatchReady(connection.agentId);
          return FiberSet.run(
            background,
            settled
              ? next
              : next.pipe(
                  Effect.andThen(
                    Effect.sleep(`${Math.max(0, leaseExpiresAtMs - now() + 1)} millis`),
                  ),
                  Effect.andThen(next),
                ),
          );
        }),
      );
    });

  /** 认领当前就绪的指令并各自并发派发；互不依赖的指令不互相等待。 */
  const dispatchReady = (agentId: string): Effect.Effect<void> =>
    Effect.gen(function* () {
      const connection = hosts.activeConnection(agentId);
      if (!connection || ledger.getPendingMailboxCount(agentId) === 0) return;
      const { claim, entries } = yield* attempt(() =>
        ledger.claimMailboxBatch(connection, leaseMs + LEASE_MARGIN_MS),
      );
      for (const entry of entries) {
        yield* FiberSet.run(background, Effect.ignore(run(connection, claim, entry, false)));
      }
    }).pipe(
      // 只有连接刚被取代时会失败；新连接上线时会重新触发。
      Effect.ignore,
    );

  const submit: MailboxDispatcher["submit"] = (input) =>
    Effect.gen(function* () {
      const enqueue = attempt(() => ledger.enqueueMailboxCommand(input)).pipe(
        Effect.tap(() => dispatchReady(input.agentId)),
      );
      const connection = hosts.activeConnection(input.agentId);
      if (!connection) return yield* enqueue;
      const registering = attempt(() =>
        ledger.registerOnlineCommand(connection, input, leaseMs + LEASE_MARGIN_MS),
      );
      const registered = yield* COMMAND_POLICIES[input.command.kind].offlineAllowed
        ? // Agent 已连到别的副本，这条连接只是还没关闭：对本副本而言它就是离线。
          registering.pipe(
            Effect.catchIf(
              (err) => err.code === "STALE_CONNECTION_GENERATION",
              () => Effect.map(enqueue, (accepted) => ({ accepted })),
            ),
          )
        : registering;
      if ("accepted" in registered) return registered.accepted;
      return yield* toSubmitResult(
        yield* run(connection, registered.claim, registered.entry, true),
      );
    });

  return { submit, dispatchReady };
});

function toSubmitResult(
  delivery: Delivery,
): Effect.Effect<CommandSubmitResult, ProtocolInvariantError> {
  switch (delivery.kind) {
    case "unconfirmed":
    case "refused":
      return Effect.fail(delivery.error);

    case "reconciled":
      if (delivery.status === "committed") {
        return Effect.succeed({
          delivery: "already_settled_tombstone",
          outcome: delivery.status,
        });
      }
      if (delivery.status === "indeterminate") {
        return Effect.fail(
          new ProtocolInvariantError(
            "APPROVAL_OUTCOME_INDETERMINATE",
            "Command outcome cannot be determined across a Host history gap",
            false,
          ),
        );
      }
      return Effect.fail(
        delivery.cause ??
          new ProtocolInvariantError(LEASE_EXPIRED, "Command was closed unexecuted on Host", false),
      );

    case "answered": {
      const { outcome, status } = delivery;
      if (outcome.outcome === "rejected_orphan") {
        return !delivery.applied && isTerminalMailboxStatus(status)
          ? Effect.succeed({ delivery: "already_settled_tombstone", outcome: status })
          : Effect.fail(
              new ProtocolInvariantError(outcome.rejectCode, outcome.rejectMessage, false),
            );
      }
      if (status !== "committed") {
        return Effect.succeed({ delivery: "already_settled_tombstone", outcome: status });
      }
      return Effect.succeed({
        delivery: "committed",
        ...(outcome.outcome === "committed"
          ? { status: outcome.status, resolvedItem: outcome.resolvedItem }
          : {}),
        ...(outcome.outcome === "recorded_in_timeline"
          ? { rejectedInTimelineCode: outcome.rejectCode }
          : {}),
      });
    }
  }
}
