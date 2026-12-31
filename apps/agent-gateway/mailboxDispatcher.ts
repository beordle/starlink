/**
 * 信箱派发的唯一执行路径。
 *
 * 在线提交与离线排空只在“指令如何被认领”上不同；认领之后的派发、对账与结算都走 `deliver`。
 * 账本（`StatelessAgentGateway`）决定状态能否转移，本模块决定何时与 Host 通信，
 * Host 通过 `HostCommandPort` 接入，因此本模块不知道连接是 WebSocket 还是测试替身。
 */
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Semaphore from "effect/Semaphore";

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
  /** 认领并派发该 Agent 的存量指令；遇到结果未知的指令即停止，不越过它。 */
  readonly drain: (agentId: string) => Effect.Effect<void, ProtocolInvariantError>;
}

export function makeMailboxDispatcher(opts: {
  readonly ledger: StatelessAgentGateway;
  readonly hosts: HostCommandPort;
  readonly leaseMs: number;
  readonly now?: () => number;
}): MailboxDispatcher {
  const { ledger, hosts, leaseMs } = opts;
  const now = opts.now ?? Date.now;
  // 有调用方在等待时，对账必须很快给出结论，不能再等一个完整租约。
  const callerReconcileTimeoutMs = Math.max(500, Math.min(2_000, leaseMs * 4));

  const locks = new Map<string, Semaphore.Semaphore>();
  const withAgentLock = (agentId: string) => {
    let lock = locks.get(agentId);
    if (!lock) {
      lock = Semaphore.makeUnsafe(1);
      locks.set(agentId, lock);
    }
    return lock.withPermits(1);
  };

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
        });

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
              callerWaiting ? callerReconcileTimeoutMs : leaseMs,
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
      const dispatchNowMs = now();
      const exit = yield* Effect.exit(
        withTimeout(
          hosts.consume(connection, {
            clientCommandId: entry.clientCommandId,
            submittedEventLogId: entry.submittedEventLogId,
            dispatchedEventLogId: stamped.dispatchedEventLogId,
            expectedHostEventLogId: stamped.liveHostEventLogId,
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
        };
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
        return { kind: "refused", error };
      }
      return yield* markUnconfirmed(error);
    });

  const drain: MailboxDispatcher["drain"] = (agentId) =>
    withAgentLock(agentId)(
      Effect.gen(function* () {
        const connection = hosts.activeConnection(agentId);
        if (!connection || ledger.getPendingMailboxCount(agentId) === 0) return;
        const { claim, entries } = yield* attempt(() =>
          ledger.claimMailboxBatch(connection, leaseMs),
        );
        for (const entry of entries) {
          const delivery = yield* deliver(connection, claim, entry, false);
          if (delivery.kind === "unconfirmed") return;
        }
      }),
    );

  const submit: MailboxDispatcher["submit"] = (input) =>
    Effect.gen(function* () {
      if (hosts.activeConnection(input.agentId)) {
        yield* drain(input.agentId);
      }
      return yield* withAgentLock(input.agentId)(
        Effect.gen(function* () {
          const connection = hosts.activeConnection(input.agentId);
          if (!connection) {
            return yield* attempt(() => ledger.enqueueMailboxCommand(input));
          }
          const registered = yield* attempt(() =>
            ledger.claimNewMailboxCommand(connection, input, leaseMs),
          );
          if ("existing" in registered) return registered.existing;
          return yield* toSubmitResult(
            yield* deliver(connection, registered.claim, registered.entry, true),
          );
        }),
      );
    });

  return { submit, drain };
}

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
