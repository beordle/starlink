/**
 * 本地发件箱的唯一发送方（规范 §7.4）。
 *
 * 所有允许离线的指令都先落盘，再由这里发出；在线与离线走同一条路径，区别只在何时轮到它。
 * 任何可能改变“谁可以发送”的事件（新提交、连上网关、得到答复、重试到期）之后都调用一次 `pump`，
 * 它从落盘记录重新计算，不依赖之前算到哪里。连接归 supervisor 所有，这里只请求它、读取它的状态。
 *
 * 重发总是使用同一个 `clientCommandId`，网关据此去重，所以答复丢失后重发不会让任务执行两遍。
 */
import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FiberSet from "effect/FiberSet";
import * as Random from "effect/Random";
import type * as Scope from "effect/Scope";

import {
  ProtocolInvariantError,
  mailboxPredecessors,
  targetRunIdOf,
  type CommandSubmitReceipt,
  type CommandSubmitResult,
  type MailboxCommand,
  type MailboxCommandOutcomeView,
  type OutboxEntryView,
} from "@starlink/gateway-contracts";
import type { OutboxEntry, OutboxStore } from "./outboxStore.ts";

/** 网关可重试地拒绝、或本地暂时不能发送时的等待上限，逐次翻倍；重新连上后从头算起。 */
const RETRY_BASE_MS = 500;
const RETRY_CAP_MS = 30_000;

export interface OutboxGateway {
  readonly isConnected: () => boolean;
  /** 向 supervisor 请求一条可用连接。 */
  readonly connect: Effect.Effect<unknown, ProtocolInvariantError>;
  readonly submit: (
    entry: OutboxEntry,
    clientElapsedMs: number,
  ) => Effect.Effect<CommandSubmitResult, ProtocolInvariantError>;
  readonly cancel: (
    agentId: string,
    clientCommandId: string,
  ) => Effect.Effect<boolean, ProtocolInvariantError>;
  readonly getOutcome: (
    agentId: string,
    clientCommandId: string,
  ) => Effect.Effect<MailboxCommandOutcomeView, ProtocolInvariantError>;
}

export interface Outbox {
  /**
   * 落盘后尽快发送。网关答复即返回答复；暂时送不出去则返回 `queued_on_device`，此后不必再管它。
   * 网关拒绝时失败，且不留记录。
   */
  readonly submit: (input: {
    readonly agentId: string;
    readonly clientCommandId: string;
    readonly command: MailboxCommand;
    readonly originEventLogId: string | null;
  }) => Effect.Effect<CommandSubmitReceipt, ProtocolInvariantError>;
  /** 撤回一条指令，或清除一条已被拒绝的记录。返回 true 即保证它不会执行。 */
  readonly withdraw: (
    agentId: string,
    clientCommandId: string,
  ) => Effect.Effect<boolean, ProtocolInvariantError>;
  /** 不进发件箱的指令（例如审批）发送前调用：它不得越过仍在本机的前序。 */
  readonly assertNoPredecessor: (
    agentId: string,
    command: MailboxCommand,
  ) => Effect.Effect<void, ProtocolInvariantError>;
  /** 连接可用时同步调用。 */
  readonly onConnected: () => void;
  readonly view: () => readonly OutboxEntryView[];
}

const toProtocolError = (cause: Cause.Cause<unknown>): ProtocolInvariantError => {
  const err = Cause.squash(cause);
  return err instanceof ProtocolInvariantError
    ? err
    : new ProtocolInvariantError("COMMAND_SUBMIT_FAILED", String(err), true);
};

const attempt = <A>(run: () => A): Effect.Effect<A, ProtocolInvariantError> =>
  Effect.try({
    try: run,
    catch: (err) =>
      err instanceof ProtocolInvariantError
        ? err
        : new ProtocolInvariantError("OUTBOX_STORE_FAILED", String(err), false),
  });

export const makeOutbox = (opts: {
  readonly store: OutboxStore;
  readonly gateway: OutboxGateway;
  /** 该 Agent 暂时不允许写入时抛错（例如等待客户端升级）。 */
  readonly assertWritable: (agentId: string) => void;
  readonly onChange: () => void;
}): Effect.Effect<Outbox, never, Scope.Scope> =>
  Effect.gen(function* () {
    const { store, gateway } = opts;
    const run = yield* FiberSet.makeRuntime<never, void, never>();

    const waiters = new Map<number, Deferred.Deferred<CommandSubmitReceipt, ProtocolInvariantError>[]>();
    const sending = new Set<number>();
    /** 正在撤回的记录，期间不得重发。同一条可以被同时撤回多次，所以不是集合。 */
    const withdrawing: number[] = [];
    /** 发送失败过的记录；`waitingFor` 非空时处于等待期。 */
    const retries = new Map<number, { readonly failures: number; waitingFor: ProtocolInvariantError | null }>();
    let connectRequests = 0;
    let offlineCause = new ProtocolInvariantError("NORTHBOUND_WS_CLOSED", "Not connected", true);
    let closed = false;
    let view: readonly OutboxEntryView[] = [];

    const refreshView = (): void => {
      view = store.list().map((entry) => ({
        agentId: entry.agentId,
        clientCommandId: entry.clientCommandId,
        command: entry.command,
        status: entry.rejection
          ? "rejected"
          : sending.has(entry.seq)
            ? "sending"
            : entry.attempted
              ? "unconfirmed"
              : "queued",
        rejection: entry.rejection,
      }));
    };
    /** 记录或发送状态有变动，尚未反映到快照。 */
    let dirty = false;

    const complete = (
      seq: number,
      result: Effect.Effect<CommandSubmitReceipt, ProtocolInvariantError>,
    ): boolean => {
      const waiting = waiters.get(seq);
      waiters.delete(seq);
      waiting?.forEach((waiter) => Deferred.doneUnsafe(waiter, result));
      return waiting !== undefined;
    };
    /** 告诉提交者：指令留在本机，稍后自动发送。 */
    const release = (seq: number, { code, message, retryable }: ProtocolInvariantError): void => {
      complete(
        seq,
        Effect.succeed({ delivery: "queued_on_device", reason: { code, message, retryable } }),
      );
    };

    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        closed = true;
        const cause = new ProtocolInvariantError("CLIENT_CLOSED", "Client runtime is closed", false);
        for (const seq of [...waiters.keys()]) release(seq, cause);
      }),
    );

    const settle = (seq: number, result: CommandSubmitResult): void => {
      dirty = true;
      store.remove(seq);
      retries.delete(seq);
      complete(seq, Effect.succeed(result));
    };

    /** 拒绝只交付一次：提交者还在等就交给他，否则留在快照里，直到用户看到并清除。 */
    const reject = (seq: number, err: ProtocolInvariantError): void => {
      dirty = true;
      retries.delete(seq);
      if (complete(seq, Effect.fail(err))) store.remove(seq);
      else store.reject(seq, err.code, err.message);
    };

    const retryLater = (seq: number, cause: ProtocolInvariantError): void => {
      const failures = (retries.get(seq)?.failures ?? 0) + 1;
      const record: { readonly failures: number; waitingFor: ProtocolInvariantError | null } = {
        failures,
        waitingFor: cause,
      };
      retries.set(seq, record);
      const ceilingMs = Math.min(RETRY_CAP_MS, RETRY_BASE_MS * 2 ** (failures - 1));
      run(
        Random.nextBetween(ceilingMs / 2, ceilingMs).pipe(
          Effect.flatMap((ms) => Effect.sleep(`${ms} millis`)),
          Effect.map(() => {
            record.waitingFor = null;
            if (retries.get(seq) === record) pump();
          }),
        ),
      );
    };

    const send = (entry: OutboxEntry, clientElapsedMs: number): void => {
      const { seq } = entry;
      store.markAttempted(seq);
      sending.add(seq);
      dirty = true;
      run(
        Effect.exit(gateway.submit(entry, clientElapsedMs)).pipe(
          Effect.map((exit) => {
            sending.delete(seq);
            dirty = true;
            // 等待答复期间可能已经撤回。
            if (store.find(entry.clientCommandId)?.seq === seq) {
              if (exit._tag === "Success") settle(seq, exit.value);
              else {
                const err = toProtocolError(exit.cause);
                if (err.retryable) retryLater(seq, err);
                else reject(seq, err);
              }
            }
            pump();
          }),
        ),
      );
    };

    /** 暂时不能发送的原因；可以发送则为 null。 */
    const blockedBy = (entry: OutboxEntry): ProtocolInvariantError | null => {
      try {
        opts.assertWritable(entry.agentId);
        return null;
      } catch (err) {
        return err instanceof ProtocolInvariantError
          ? err
          : new ProtocolInvariantError("OUTBOX_AGENT_NOT_WRITABLE", String(err), true);
      }
    };

    /** 发出此刻所有可以发送的指令，并答复那些暂时发不出去的提交者。返回是否需要再算一遍。 */
    const pumpOnce = (): boolean => {
      const connected = gateway.isConnected();
      const entries = store.list().filter((entry) => entry.rejection === null);
      const stalled = new Map<number, ProtocolInvariantError>();
      let expiredAny = false;

      for (const entry of entries) {
        const { seq } = entry;
        if (sending.has(seq) || withdrawing.includes(seq)) continue;

        const age = store.age(entry);
        if (age.kind === "expired") {
          reject(
            seq,
            new ProtocolInvariantError(
              "MAILBOX_COMMAND_TTL_EXPIRED",
              `${entry.commandKind} expired on this device before it could be sent`,
              false,
            ),
          );
          expiredAny = true;
          continue;
        }

        const predecessors = mailboxPredecessors(
          entry,
          entries.filter((other) => other.agentId === entry.agentId),
        );
        const stall = (cause: ProtocolInvariantError): void => {
          stalled.set(seq, cause);
          release(seq, cause);
        };
        const inherited =
          retries.get(seq)?.waitingFor ??
          predecessors.map((p) => stalled.get(p.seq)).find((cause) => cause !== undefined);
        if (inherited) {
          stall(inherited);
        } else if (!connected) {
          if (connectRequests === 0) stall(offlineCause);
        } else if (predecessors.length === 0) {
          const cause =
            blockedBy(entry) ??
            (age.kind === "unprovable"
              ? new ProtocolInvariantError(
                  "OUTBOX_AGE_UNPROVABLE",
                  "Cannot prove how long the command has waited; holding it and its dependents",
                  true,
                )
              : null);
          if (cause) {
            retryLater(seq, cause);
            stall(cause);
          } else if (age.kind === "sendable") {
            send(entry, age.clientElapsedMs);
          }
        }
      }
      return expiredAny;
    };

    const pump = (): void => {
      if (closed) return;
      // 一条过期会让出它的后序，所以重算到没有变化为止。
      while (pumpOnce());
      if (!dirty) return;
      dirty = false;
      refreshView();
      opts.onChange();
    };

    const requestConnection = (): void => {
      connectRequests += 1;
      run(
        Effect.exit(gateway.connect).pipe(
          Effect.map((exit) => {
            connectRequests -= 1;
            if (exit._tag === "Failure") offlineCause = toProtocolError(exit.cause);
            pump();
          }),
        ),
      );
    };

    const submit: Outbox["submit"] = (input) =>
      // 落盘在第一步里同步完成：连续提交几条而不逐条等待时，保存的先后就是调用的先后。
      Effect.flatMap(
        attempt(() => {
          opts.assertWritable(input.agentId);
          const { seq } = store.enqueue(input);
          const waiter = Deferred.makeUnsafe<CommandSubmitReceipt, ProtocolInvariantError>();
          waiters.set(seq, [...(waiters.get(seq) ?? []), waiter]);
          // 用户再次提交同一条，即立即重试。
          retries.delete(seq);
          dirty = true;
          if (!gateway.isConnected()) requestConnection();
          pump();
          return waiter;
        }),
        Deferred.await,
      );

    const withdrawFromGateway = (
      entry: OutboxEntry,
    ): Effect.Effect<boolean, ProtocolInvariantError> =>
      Effect.gen(function* () {
        const { seq, agentId, clientCommandId } = entry;
        if (!(yield* gateway.cancel(agentId, clientCommandId))) {
          const outcome = yield* gateway.getOutcome(agentId, clientCommandId);
          // 已有结果，撤不回来；随后的重发会取回这个结果并清除本地记录。
          if (outcome.found || outcome.reason !== "absent") return false;
          if (sending.has(seq)) {
            return yield* Effect.fail(
              new ProtocolInvariantError(
                "OUTBOX_SUBMISSION_IN_FLIGHT",
                "Command is on its way to the Gateway; retry the withdrawal",
                true,
              ),
            );
          }
        }
        settle(seq, { delivery: "already_settled_tombstone", outcome: "cancelled" });
        return true;
      }).pipe(
        (effect) =>
          Effect.acquireUseRelease(
            Effect.sync(() => withdrawing.push(entry.seq)),
            () => effect,
            () =>
              Effect.sync(() => {
                withdrawing.splice(withdrawing.indexOf(entry.seq), 1);
                pump();
              }),
          ),
      );

    const withdraw: Outbox["withdraw"] = (agentId, clientCommandId) =>
      Effect.flatten(
        // 判断“从未发出”与删除必须在同一步完成，否则它可能在两步之间发出。
        attempt(() => {
          const entry = store.find(clientCommandId);
          if (!entry || entry.agentId !== agentId) return gateway.cancel(agentId, clientCommandId);
          if (entry.attempted && entry.rejection === null) return withdrawFromGateway(entry);
          settle(entry.seq, { delivery: "already_settled_tombstone", outcome: "cancelled" });
          pump();
          return Effect.succeed(true);
        }),
      );

    const assertNoPredecessor: Outbox["assertNoPredecessor"] = (agentId, command) =>
      attempt(() => {
        const ahead = mailboxPredecessors(
          {
            seq: Number.POSITIVE_INFINITY,
            conversationId: command.conversationId,
            commandKind: command.kind,
            targetRunId: targetRunIdOf(command),
          },
          store.list().filter((entry) => entry.agentId === agentId && entry.rejection === null),
        );
        if (ahead.length > 0) {
          throw new ProtocolInvariantError(
            "MAILBOX_PREDECESSOR_PENDING",
            `${command.kind} must wait for an earlier command in this conversation to be delivered`,
            true,
          );
        }
      });

    refreshView();
    return {
      submit,
      withdraw,
      assertNoPredecessor,
      onConnected: () => {
        retries.clear();
        pump();
      },
      view: () => view,
    };
  });
