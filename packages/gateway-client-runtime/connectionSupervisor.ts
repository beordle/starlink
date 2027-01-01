/**
 * 北向连接的唯一 owner（规范 §7.3）。
 *
 * 只有 supervisor fiber 会拨号、换代和关闭连接；其他代码只能读取已发布的状态，或向它提交请求。
 * supervisor 从不等待使用连接的一方（同步、审批等），所以使用方可以在持有自己的锁时请求连接，
 * 不会形成环路。换上新连接之后要做的事（重新同步）由订阅 `onInstalled` 的一方在自己的 fiber 里完成。
 *
 * 请求、断线、静默和重试定时器都进入同一个队列，逐个处理；每处理完一个就核对一次状态（`reconcile`）：
 * 没有可用连接而又应当保持连接时，必有一个重试定时器在走。
 */
import * as Clock from "effect/Clock";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";
import * as Random from "effect/Random";
import * as Schedule from "effect/Schedule";
import * as Scope from "effect/Scope";

import {
  PROTOCOL_LIMITS,
  ProtocolInvariantError,
  type AmgClientUiSnapshot,
} from "@starlink/gateway-contracts";

/** 拨号卡住会挡住所有后续请求，因此必须有上限；与一次性票据的有效期一致。 */
const DIAL_TIMEOUT_MS = PROTOCOL_LIMITS.WS_TICKET_TTL_MS;

/** 重连间隔在 0 与指数上限之间均匀取值，避免网关重启后所有客户端同时拨号。 */
const RECONNECT_BASE_MS = 500;
const RECONNECT_CAP_MS = 15_000;
/** 连接至少保持这么久才重新从最短间隔算起；否则一连上就断开的网关会被反复快速重拨。 */
const STABLE_CONNECTION_MS = 60_000;
/** App 在后台且没有请求等待连接满这么久，就停止自动重连。 */
const BACKGROUND_RETRY_LIMIT_MS = 30_000;

/** 连接自己发现、需要 supervisor 处理的情况；可以在任何时候同步调用，过期的报告会被忽略。 */
export type TransportReport =
  /** 连接已经断开。 */
  | "closed"
  /** 请求发出后，整条连接在 `UNANSWERED_REQUEST_PROBE_MS` 内没有任何下行帧。 */
  | "unanswered";
export type ReportTransport = (report: TransportReport) => void;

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
  /**
   * 前后台切换，决定断线后自动重连持续多久。两者都同步生效：快速来回切换时以最后一次为准，
   * 进程随后被冻结也不会丢失。
   */
  readonly enterForeground: () => void;
  readonly enterBackground: () => void;
}

interface Lease<T> {
  readonly transport: T;
  readonly scope: Scope.Closeable;
  readonly generation: number;
  readonly installedAtMs: number;
}

interface RetryTimer {
  fiber: Fiber.Fiber<void> | null;
}

type Request<T> =
  | { readonly kind: "acquire"; readonly reply: Deferred.Deferred<T, ProtocolInvariantError> }
  | {
      readonly kind: "resume";
      readonly reply: Deferred.Deferred<ForegroundResumeVerdict, ProtocolInvariantError>;
    }
  | { readonly kind: "report"; readonly from: Scope.Closeable; readonly report: TransportReport }
  | { readonly kind: "retry"; readonly timer: RetryTimer };

export const makeConnectionSupervisor = <T extends SupervisedTransport>(opts: {
  readonly dial: (
    report: ReportTransport,
  ) => Effect.Effect<T, ProtocolInvariantError, Scope.Scope>;
  readonly onStateChange: () => void;
  /** 每条新连接（包括第一条）启用后同步调用一次；实现方不得在此阻塞。 */
  readonly onInstalled: () => void;
}): Effect.Effect<ConnectionSupervisor<T>, never, Scope.Scope> =>
  Effect.gen(function* () {
    let lease: Lease<T> | null = null;
    let phase: ConnectionState<T>["phase"] = "disconnected";
    let lastGeneration = 0;
    /** 是否自动保持连接：由请求开启；拨号得到不可重试的错误（例如需要重新登录）后停下，等下一次请求。 */
    let keepConnected = false;
    let retry: RetryTimer | null = null;
    /** 声明式指数退避上限序列（纯 Effect，零 Node 依赖，QuickJS 安全）。 */
    const reconnectSchedule = Schedule.exponential(Duration.millis(RECONNECT_BASE_MS), 2).pipe(
      Schedule.modifyDelay(({ duration }) =>
        Effect.succeed(Duration.min(duration, Duration.millis(RECONNECT_CAP_MS))),
      ),
    );
    const makeReconnectStep = Schedule.toStep(reconnectSchedule);
    let reconnectStep = yield* makeReconnectStep;
    const resetReconnectBackoff = Effect.gen(function* () {
      reconnectStep = yield* makeReconnectStep;
    });
    const nextReconnectCeilingMs = Effect.gen(function* () {
      const now = yield* Clock.currentTimeMillis;
      const stepped = yield* Effect.exit(reconnectStep(now, undefined));
      if (stepped._tag === "Success") {
        return Math.round(Duration.toMillis(stepped.value[1]));
      }
      reconnectStep = yield* makeReconnectStep;
      return RECONNECT_CAP_MS;
    });
    /** 在后台时，最近一次进入后台或处理完请求的时刻；前台为 null。 */
    let backgroundQuietSinceMs: number | null = null;

    const clock = yield* Clock.Clock;
    const nowMs = (): number => Number(clock.monotonicTimeNanosUnsafe() / 1_000_000n);
    const requests = yield* Queue.unbounded<Request<T>>();

    const setPhase = (next: ConnectionState<T>["phase"]): void => {
      phase = next;
      opts.onStateChange();
    };

    /**
     * 所有连接（含拨号中的）都归这个 scope 所有，因此无论 supervisor 停在哪一步，关闭时都能全部释放。
     * 它先于 supervisor fiber 登记，所以在 fiber 停下之后才关闭。
     */
    const connections = yield* Scope.make();
    const stopped = yield* Deferred.make<never, ProtocolInvariantError>();
    yield* Effect.addFinalizer(() =>
      Effect.gen(function* () {
        yield* Deferred.fail(
          stopped,
          new ProtocolInvariantError("CLIENT_CLOSED", "Client runtime is closed", false),
        );
        lease = null;
        phase = "disconnected";
        yield* Scope.close(connections, Exit.void);
      }),
    );

    /** 按连接的真实存活情况发布状态；已断开的租约就地释放，不会冒充 connected。 */
    const settlePhase = Effect.suspend(() => {
      if (lease?.transport.isAlive()) {
        setPhase("connected");
        return Effect.void;
      }
      const dead = lease;
      lease = null;
      setPhase("disconnected");
      return releaseDead(dead);
    });

    const releaseDead = (dead: Lease<T> | null): Effect.Effect<void> => {
      if (!dead) return Effect.void;
      const shouldReset = nowMs() - dead.installedAtMs >= STABLE_CONNECTION_MS;
      return Effect.andThen(
        shouldReset ? resetReconnectBackoff : Effect.void,
        Scope.close(dead.scope, Exit.void),
      );
    };

    /** 候选连接的 scope 先于拨号存在：要么随 `install` 成为租约，要么在离开时关闭。 */
    const withCandidate = <A, E>(
      use: (scope: Scope.Closeable, dial: Effect.Effect<T, ProtocolInvariantError>) => Effect.Effect<A, E>,
    ): Effect.Effect<A, E> =>
      Effect.acquireUseRelease(
        Scope.fork(connections),
        (scope) =>
          use(
            scope,
            opts.dial((report) => {
              Queue.offerUnsafe(requests, { kind: "report", from: scope, report });
            }).pipe(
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
              Effect.tapError((err) =>
                Effect.sync(() => {
                  if (!err.retryable) keepConnected = false;
                }),
              ),
            ),
          ),
        (scope) => (lease?.scope === scope ? Effect.void : Scope.close(scope, Exit.void)),
      );

    const install = (scope: Scope.Closeable, transport: T): Effect.Effect<Lease<T>> =>
      Effect.gen(function* () {
        const prev = lease;
        const next: Lease<T> = {
          transport,
          scope,
          generation: ++lastGeneration,
          installedAtMs: nowMs(),
        };
        lease = next;
        keepConnected = true;
        yield* settlePhase;
        if (prev) {
          yield* Scope.close(prev.scope, Exit.void);
        }
        opts.onInstalled();
        return next;
      });

    const disarmRetry = Effect.suspend(() => {
      const fiber = retry?.fiber;
      retry = null;
      return fiber ? Fiber.interrupt(fiber) : Effect.void;
    });

    /** 当前没有可用连接时拨号；失败则如实回到 disconnected，由 `reconcile` 安排重试。 */
    const redial = Effect.gen(function* () {
      yield* disarmRetry;
      const dead = lease;
      lease = null;
      yield* releaseDead(dead);
      setPhase("connecting");
      return yield* withCandidate((scope, dial) =>
        dial.pipe(
          Effect.onError(() => settlePhase),
          Effect.flatMap((transport) => install(scope, transport)),
        ),
      );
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
          return yield* withCandidate((scope, dial) =>
            Effect.raceFirst(
              Deferred.await(probe).pipe(
                Effect.flatMap((ok) => (ok ? Effect.succeed(null) : Effect.never)),
              ),
              dial,
            ).pipe(
              Effect.onError(() => settlePhase),
              Effect.flatMap((replacement) =>
                replacement === null
                  ? Effect.as(settlePhase, keepExisting(true))
                  : Effect.map(
                      install(scope, replacement),
                      (next): ForegroundResumeVerdict => ({
                        winner: "replacement_socket",
                        socketGeneration: next.generation,
                        replacementDialed: true,
                      }),
                    ),
              ),
            ),
          );
        }).pipe(Effect.ensuring(Fiber.interrupt(probeFiber)));
      },
    );

    const backgroundRetryExpired = (): boolean =>
      backgroundQuietSinceMs !== null &&
      nowMs() - backgroundQuietSinceMs >= BACKGROUND_RETRY_LIMIT_MS;

    /** 断线即发布 disconnected；应当保持连接时确保有一个重试定时器。 */
    const reconcile = Effect.gen(function* () {
      if (lease?.transport.isAlive()) return;
      if (lease) yield* settlePhase;
      if (!keepConnected || retry || backgroundRetryExpired()) return;
      const ceilingMs = yield* nextReconnectCeilingMs;
      const delayMs = yield* Random.nextBetween(0, ceilingMs);
      const timer: RetryTimer = { fiber: null };
      retry = timer;
      timer.fiber = yield* Effect.sleep(`${delayMs} millis`).pipe(
        Effect.andThen(Queue.offer(requests, { kind: "retry", timer })),
        Effect.asVoid,
        Effect.forkChild,
      );
    });

    const handle = (req: Request<T>): Effect.Effect<unknown> => {
      switch (req.kind) {
        case "acquire":
          keepConnected = true;
          return Effect.exit(handleAcquire).pipe(
            Effect.flatMap((exit) => {
              if (backgroundQuietSinceMs !== null) backgroundQuietSinceMs = nowMs();
              return Deferred.done(req.reply, exit);
            }),
          );
        case "resume":
          keepConnected = true;
          return Effect.andThen(
            resetReconnectBackoff,
            Effect.exit(handleResume).pipe(
              Effect.flatMap((exit) => Deferred.done(req.reply, exit)),
            ),
          );
        case "report":
          // 断线由随后的 `reconcile` 处理；静默则与亮屏一样探测并竞速，没有应答的连接会被取代。
          return req.report === "unanswered" &&
            lease?.scope === req.from &&
            lease.transport.isAlive()
            ? Effect.exit(handleResume)
            : Effect.void;
        case "retry":
          if (retry !== req.timer) return Effect.void;
          retry = null;
          return backgroundRetryExpired() ? Effect.void : Effect.exit(redial);
      }
    };

    yield* Queue.take(requests).pipe(
      Effect.flatMap(handle),
      Effect.andThen(reconcile),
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
      enterForeground: () => {
        backgroundQuietSinceMs = null;
      },
      enterBackground: () => {
        backgroundQuietSinceMs ??= nowMs();
      },
    };
  });
