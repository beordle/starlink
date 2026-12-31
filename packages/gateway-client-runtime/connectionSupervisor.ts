/**
 * 北向连接的唯一 owner（规范 §7.3）。
 *
 * 只有 supervisor fiber 会拨号、换代和关闭连接；其他代码只能读取已发布的状态，或向它提交请求。
 * supervisor 从不等待使用连接的一方（同步、审批等），所以使用方可以在持有自己的锁时请求连接，
 * 不会形成环路。换代之后要做的事（重新同步）由订阅 `onReplaced` 的一方在自己的 fiber 里完成。
 */
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";
import * as Scope from "effect/Scope";

import {
  PROTOCOL_LIMITS,
  ProtocolInvariantError,
  type AmgClientUiSnapshot,
} from "../gateway-contracts/index.ts";

/** 拨号卡住会挡住所有后续请求，因此必须有上限；与一次性票据的有效期一致。 */
const DIAL_TIMEOUT_MS = PROTOCOL_LIMITS.WS_TICKET_TTL_MS;

/** supervisor 对连接的全部要求；具体协议（RPC、推送帧）与它无关。 */
export interface SupervisedTransport {
  readonly isAlive: () => boolean;
  readonly ping: Effect.Effect<void, ProtocolInvariantError>;
}

export interface ForegroundResumeVerdict {
  readonly winner: "existing_socket" | "replacement_socket";
  readonly socketGeneration: number;
  readonly replacementDialed: boolean;
}

export interface ConnectionState<T> {
  readonly phase: AmgClientUiSnapshot["connectionPhase"];
  /** 当前连接的代次；没有连接时为 0。 */
  readonly generation: number;
  readonly transport: T | null;
}

export interface ConnectionSupervisor<T> {
  readonly state: () => ConnectionState<T>;
  /** 返回一条存活的连接，必要时拨号。并发请求共用同一次拨号。 */
  readonly acquire: Effect.Effect<T, ProtocolInvariantError>;
  /** 亮屏竞速：探测现有连接，150ms 无应答则并行拨号，先成功者胜出。 */
  readonly resumeForeground: Effect.Effect<ForegroundResumeVerdict, ProtocolInvariantError>;
}

interface Lease<T> {
  readonly transport: T;
  readonly scope: Scope.Closeable;
  readonly generation: number;
}

type Request<T> =
  | { readonly kind: "acquire"; readonly reply: Deferred.Deferred<T, ProtocolInvariantError> }
  | {
      readonly kind: "resume";
      readonly reply: Deferred.Deferred<ForegroundResumeVerdict, ProtocolInvariantError>;
    };

export const makeConnectionSupervisor = <T extends SupervisedTransport>(opts: {
  readonly dial: Effect.Effect<T, ProtocolInvariantError, Scope.Scope>;
  readonly onStateChange: () => void;
  /** 新连接取代旧连接后同步调用；实现方不得在此阻塞。 */
  readonly onReplaced: () => void;
}): Effect.Effect<ConnectionSupervisor<T>, never, Scope.Scope> =>
  Effect.gen(function* () {
    let lease: Lease<T> | null = null;
    let phase: ConnectionState<T>["phase"] = "disconnected";
    let lastGeneration = 0;

    const setPhase = (next: ConnectionState<T>["phase"]): void => {
      phase = next;
      opts.onStateChange();
    };

    const dialCandidate = Effect.gen(function* () {
      const scope = yield* Scope.make();
      const transport = yield* opts.dial.pipe(
        Scope.provide(scope),
        Effect.timeoutOrElse({
          duration: `${DIAL_TIMEOUT_MS} millis`,
          orElse: () =>
            Effect.fail(
              new ProtocolInvariantError(
                "NORTHBOUND_DIAL_TIMEOUT",
                `Northbound dial did not finish within ${DIAL_TIMEOUT_MS}ms`,
                true,
              ),
            ),
        }),
        Effect.onError(() => Scope.close(scope, Exit.void)),
      );
      return { transport, scope };
    });

    const install = (candidate: Omit<Lease<T>, "generation">): Effect.Effect<Lease<T>> =>
      Effect.gen(function* () {
        const prev = lease;
        const next: Lease<T> = { ...candidate, generation: ++lastGeneration };
        lease = next;
        if (prev) {
          yield* Scope.close(prev.scope, Exit.void);
        }
        setPhase("connected");
        if (next.generation > 1) {
          opts.onReplaced();
        }
        return next;
      });

    /** 当前没有可用连接时拨号；失败则如实回到 disconnected，由下一次请求重试。 */
    const redial = Effect.gen(function* () {
      if (lease) {
        const dead = lease;
        lease = null;
        yield* Scope.close(dead.scope, Exit.void);
      }
      setPhase("connecting");
      const candidate = yield* dialCandidate.pipe(
        Effect.onError(() => Effect.sync(() => setPhase("disconnected"))),
      );
      return yield* install(candidate);
    });

    const handleAcquire = Effect.suspend(() =>
      lease?.transport.isAlive()
        ? Effect.succeed(lease.transport)
        : Effect.map(redial, (next) => next.transport),
    );

    const handleResume: Effect.Effect<ForegroundResumeVerdict, ProtocolInvariantError> = Effect.gen(
      function* () {
        const cur = lease;
        if (!cur?.transport.isAlive()) {
          const next = yield* redial;
          return {
            winner: "replacement_socket" as const,
            socketGeneration: next.generation,
            replacementDialed: true,
          };
        }

        // PONG 得 true；探测期间旧连接出错得 false。
        const probe = yield* Deferred.make<boolean>();
        const probeFiber = yield* cur.transport.ping.pipe(
          Effect.matchEffect({
            onSuccess: () => Deferred.succeed(probe, true),
            onFailure: () => Deferred.succeed(probe, false),
          }),
          Effect.forkChild,
        );
        const keepExisting = (replacementDialed: boolean): ForegroundResumeVerdict => ({
          winner: "existing_socket",
          socketGeneration: cur.generation,
          replacementDialed,
        });

        return yield* Effect.gen(function* () {
          const fast = yield* Deferred.await(probe).pipe(
            Effect.timeoutOption(`${PROTOCOL_LIMITS.RESUME_REPLACEMENT_AFTER_MS} millis`),
          );
          if (fast._tag === "Some" && fast.value) {
            return keepExisting(false);
          }

          setPhase("racing_replacement");
          let dialed: Omit<Lease<T>, "generation"> | null = null;
          const winner = yield* Effect.raceFirst(
            Deferred.await(probe).pipe(
              Effect.flatMap((ok) => (ok ? Effect.succeed("existing" as const) : Effect.never)),
            ),
            dialCandidate.pipe(
              Effect.map((candidate) => {
                dialed = candidate;
                return candidate;
              }),
            ),
          ).pipe(Effect.onError(() => Effect.sync(() => setPhase("connected"))));

          if (winner === "existing") {
            // 两边同一时刻完成时，落选的新连接也必须关闭。
            const loser = dialed as Omit<Lease<T>, "generation"> | null;
            if (loser) {
              yield* Scope.close(loser.scope, Exit.void);
            }
            setPhase("connected");
            return keepExisting(true);
          }
          const next = yield* install(winner);
          return {
            winner: "replacement_socket" as const,
            socketGeneration: next.generation,
            replacementDialed: true,
          };
        }).pipe(Effect.ensuring(Fiber.interrupt(probeFiber)));
      },
    );

    const requests = yield* Queue.unbounded<Request<T>>();
    const stopped = yield* Deferred.make<never, ProtocolInvariantError>();

    yield* Effect.addFinalizer(() =>
      Effect.gen(function* () {
        yield* Deferred.fail(
          stopped,
          new ProtocolInvariantError("CLIENT_CLOSED", "Client runtime is closed", false),
        );
        const cur = lease;
        lease = null;
        phase = "disconnected";
        if (cur) {
          yield* Scope.close(cur.scope, Exit.void);
        }
      }),
    );

    yield* Queue.take(requests).pipe(
      Effect.flatMap((req) =>
        req.kind === "acquire"
          ? Effect.exit(handleAcquire).pipe(Effect.flatMap((exit) => Deferred.done(req.reply, exit)))
          : Effect.exit(handleResume).pipe(Effect.flatMap((exit) => Deferred.done(req.reply, exit))),
      ),
      Effect.forever,
      Effect.forkScoped,
    );

    const submit = <A>(
      makeRequest: (reply: Deferred.Deferred<A, ProtocolInvariantError>) => Request<T>,
    ): Effect.Effect<A, ProtocolInvariantError> =>
      Effect.gen(function* () {
        const reply = yield* Deferred.make<A, ProtocolInvariantError>();
        yield* Queue.offer(requests, makeRequest(reply));
        return yield* Effect.raceFirst(Deferred.await(reply), Deferred.await(stopped));
      });

    return {
      state: () => ({
        phase,
        generation: lease?.generation ?? 0,
        transport: lease?.transport ?? null,
      }),
      // 连接存活时直接读取，不排队：亮屏竞速期间的普通 RPC 不应被它拖住。
      acquire: Effect.suspend(() =>
        lease?.transport.isAlive()
          ? Effect.succeed(lease.transport)
          : submit<T>((reply) => ({ kind: "acquire", reply })),
      ),
      resumeForeground: submit<ForegroundResumeVerdict>((reply) => ({ kind: "resume", reply })),
    };
  });
