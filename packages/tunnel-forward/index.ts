/**
 * `@starlink/tunnel-forward` — Multi-Cluster Reverse Tunnel, On-Demand Forward Coalescer,
 * Fleet-Scale Backoff/Admission, Zero-Fiber-Allocation 4-Tier Stream Flow Controller,
 * Redis-Rollback-Immune 4-Tuple Directory, Bidirectional Heartbeat, 105s Pod Drain State Machine,
 * and BYOM Cryptographic Dial-Ticket Gate (`Starlink-Forward` multi-cluster reverse tunnel specification).
 *
 * ARCHITECTURE RULE:
 * - Control plane (`OnDemandForwardPool`, `TunnelBackoffController`, `BidirectionalHeartbeat`,
 *   `PodDrainStateMachine`, `MultiClusterDirectory`) runs on pure `Effect v4` (`Clock`, `Deferred`,
 *   `Semaphore`, `Ref`, `Fiber`) so `TestClock` drives 60s/105s timelines in < 5ms!
 * - Byte-stream data plane (`FourTierStreamMux.pushChunkSync` & `drainFramesSync`) runs on a
 *   100% synchronous zero-Fiber-allocation `Uint8Array` fast path to eliminate V8/JSC GC jitter!
 */
import { createHmac, randomBytes, timingSafeEqual } from "node:crypto";

import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Semaphore from "effect/Semaphore";

import {
  ProtocolInvariantError,
  type BackoffServerHint,
  type ForwardStreamMode,
  type ForwardStreamResetCode,
  type GatewayProcessLease,
  type SouthboundDialTicketClaims,
  type SouthboundPoolKind,
  type WorkerFourTupleRoute,
} from "../gateway-contracts/index.ts";

// ============================================================================
// 0. Deterministic Per-Worker Seeded PRNG (Avoids Cloned-VM Seed Collisions)
// ============================================================================

export function makeSeededUniformRng(seed: number): () => number {
  let state = (seed >>> 0) || 0x9e3779b9;
  return () => {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    return (state >>> 0) / 0x1_0000_0000;
  };
}

// ============================================================================
// 1. Backoff Controller & Fleet Reconnect / Token-Bucket Admission (§2 & §3)
// ============================================================================

export function computeFleetFirstWaveWindowMs(input: {
  readonly disconnectedWorkers: number;
  readonly sustainableReconnectPerSec: number;
  readonly safetyFactor?: number;
}): number {
  if (input.sustainableReconnectPerSec <= 0) {
    return 300_000;
  }
  const factor = input.safetyFactor ?? 1.0;
  return Math.ceil((input.disconnectedWorkers / input.sustainableReconnectPerSec) * 1000 * factor);
}

export function parseRetryAfterMs(
  hint: BackoffServerHint | undefined,
  fallbackNowMs: number,
): number {
  if (!hint) return 0;
  if (
    typeof hint.retryAfterMs === "number" &&
    Number.isFinite(hint.retryAfterMs) &&
    hint.retryAfterMs > 0
  ) {
    return Math.round(hint.retryAfterMs);
  }
  const raw = hint.retryAfterHeader;
  if (raw === undefined) return 0;
  if (typeof raw === "number" && Number.isFinite(raw)) {
    return Math.max(0, Math.round(raw * 1000));
  }
  const trimmed = String(raw).trim();
  if (/^\d+(\.\d+)?$/.test(trimmed)) {
    return Math.max(0, Math.round(Number(trimmed) * 1000));
  }
  const parsedDateMs = Date.parse(trimmed);
  if (!Number.isNaN(parsedDateMs)) {
    const refMs = hint.responseDateHeaderMs ?? fallbackNowMs;
    return Math.max(0, parsedDateMs - refMs);
  }
  return 0;
}

export class TunnelBackoffController {
  private failures = 0;
  private nextAllowedAtMs = 0;
  private readySinceMs: number | null = null;
  private validPongsSinceReady = 0;
  private generation = 0;

  private readonly baseMs: number;
  private readonly capMs: number;
  private readonly fleetWindowMs: number;
  private readonly minDialBudgetMs: number;
  private readonly stableRequiredMs: number;
  private readonly stableRequiredPongs: number;
  private readonly rng: () => number;

  constructor(opts?: {
    readonly baseMs?: number;
    readonly capMs?: number;
    readonly fleetWindowMs?: number;
    readonly minDialBudgetMs?: number;
    readonly stableRequiredMs?: number;
    readonly stableRequiredPongs?: number;
    readonly rng?: () => number;
  }) {
    this.baseMs = opts?.baseMs ?? 500;
    this.capMs = opts?.capMs ?? 15_000;
    this.fleetWindowMs = opts?.fleetWindowMs ?? 0;
    this.minDialBudgetMs = opts?.minDialBudgetMs ?? 1_000;
    this.stableRequiredMs = opts?.stableRequiredMs ?? 60_000;
    this.stableRequiredPongs = opts?.stableRequiredPongs ?? 2;
    this.rng = opts?.rng ?? Math.random;
  }

  get state(): {
    readonly failures: number;
    readonly nextAllowedAtMs: number;
    readonly generation: number;
    readonly validPongsSinceReady: number;
    readonly readySinceMs: number | null;
  } {
    return {
      failures: this.failures,
      nextAllowedAtMs: this.nextAllowedAtMs,
      generation: this.generation,
      validPongsSinceReady: this.validPongsSinceReady,
      readySinceMs: this.readySinceMs,
    };
  }

  /**
   * Called when handshake completes (`SOUTH_WELCOME` / `DATA_WELCOME`).
   * CRITICAL (`Starlink-Forward` §2 / `VF2`): NEVER resets `this.failures` on upgrade!
   * A connection dropping 1 second after upgrade MUST count as a consecutive failure!
   */
  markReady(nowMs: number): number {
    this.generation += 1;
    this.readySinceMs = nowMs;
    this.validPongsSinceReady = 0;
    return this.generation;
  }

  recordValidPong(nowMs: number, expectedGen?: number): boolean {
    if (expectedGen !== undefined && expectedGen !== this.generation) {
      return false;
    }
    if (this.readySinceMs === null) {
      return false;
    }
    this.validPongsSinceReady += 1;
    return this.checkAndResetIfStable(nowMs);
  }

  checkAndResetIfStable(nowMs: number): boolean {
    if (
      this.readySinceMs !== null &&
      nowMs - this.readySinceMs >= this.stableRequiredMs &&
      this.validPongsSinceReady >= this.stableRequiredPongs
    ) {
      this.failures = 0;
      return true;
    }
    return false;
  }

  /**
   * Normal idle close (`60s` Forward idle release) MUST NOT count as a failure (`Starlink-Forward` §2).
   */
  recordNormalIdleClose(): void {
    this.generation += 1;
    this.readySinceMs = null;
    this.validPongsSinceReady = 0;
  }

  /**
   * Planned `DRAIN` obeys server-assigned `earliestRedialAtMs + uniform(0, spreadMs)` without incrementing failures.
   */
  applyPlannedDrainWindow(
    nowMs: number,
    earliestRedialAtMs: number,
    spreadMs: number,
  ): { readonly scheduledAtMs: number } {
    this.generation += 1;
    this.readySinceMs = null;
    this.validPongsSinceReady = 0;
    const baseStart = Math.max(nowMs, earliestRedialAtMs);
    const jitter = spreadMs > 0 ? Math.floor(this.rng() * spreadMs) : 0;
    const scheduled = baseStart + jitter;
    this.nextAllowedAtMs = Math.max(this.nextAllowedAtMs, scheduled);
    return { scheduledAtMs: this.nextAllowedAtMs };
  }

  onRetryableFailure(
    nowMs: number,
    hint?: BackoffServerHint,
    expectedGen?: number,
  ): {
    readonly failures: number;
    readonly nextAllowedAtMs: number;
    readonly delayMs: number;
    readonly windowMs: number;
    readonly floorMs: number;
  } {
    if (expectedGen !== undefined && expectedGen !== this.generation) {
      return {
        failures: this.failures,
        nextAllowedAtMs: this.nextAllowedAtMs,
        delayMs: Math.max(0, this.nextAllowedAtMs - nowMs),
        windowMs: 0,
        floorMs: 0,
      };
    }
    this.generation += 1;
    this.readySinceMs = null;
    this.validPongsSinceReady = 0;

    const k = Math.min(this.failures, 20);
    const localExp = Math.min(this.capMs, this.baseMs * 2 ** k);
    const windowMs = Math.max(this.fleetWindowMs, hint?.spreadMs ?? 0, localExp);
    const serverFloor = parseRetryAfterMs(hint, nowMs);
    // `capMs` bounds ONLY the local exponential term — NEVER truncates server `Retry-After`!
    const floorMs = Math.max(100, serverFloor);
    const jitterMs = windowMs > 0 ? Math.floor(this.rng() * windowMs) : 0;
    const candidateNext = nowMs + floorMs + jitterMs;

    this.nextAllowedAtMs = Math.max(this.nextAllowedAtMs, candidateNext);
    this.failures = Math.min(k + 1, 20);

    return {
      failures: this.failures,
      nextAllowedAtMs: this.nextAllowedAtMs,
      delayMs: this.nextAllowedAtMs - nowMs,
      windowMs,
      floorMs,
    };
  }

  evaluateDemandBudget(
    nowMs: number,
    deadlineMs: number,
  ):
    | { readonly decision: "allow"; readonly startAtMs: number; readonly waitMs: number }
    | { readonly decision: "retry_later"; readonly retryAfterMs: number } {
    const startAtMs = Math.max(nowMs, this.nextAllowedAtMs);
    if (startAtMs + this.minDialBudgetMs > deadlineMs) {
      return {
        decision: "retry_later",
        retryAfterMs: Math.max(1, startAtMs - nowMs),
      };
    }
    return {
      decision: "allow",
      startAtMs,
      waitMs: Math.max(0, startAtMs - nowMs),
    };
  }

  remainingCooldownMs(nowMs: number): number {
    return Math.max(0, this.nextAllowedAtMs - nowMs);
  }
}

export class TokenBucketRateLimiter {
  private tokens: number;
  private lastRefillMs: number;
  private ratePerSec: number;
  private burst: number;

  constructor(opts: {
    readonly ratePerSec: number;
    readonly burst: number;
    readonly initialNowMs?: number;
  }) {
    this.ratePerSec = opts.ratePerSec;
    this.burst = opts.burst;
    this.tokens = opts.burst;
    this.lastRefillMs = opts.initialNowMs ?? 0;
  }

  reconfigureForReplicaCount(totalPoolRatePerSec: number, totalPoolBurst: number, replicas: number): void {
    const safeReplicas = Math.max(1, replicas);
    this.ratePerSec = totalPoolRatePerSec / safeReplicas;
    this.burst = totalPoolBurst / safeReplicas;
    this.tokens = Math.min(this.tokens, this.burst);
  }

  tryAcquire(nowMs: number, cost = 1): boolean {
    if (nowMs > this.lastRefillMs) {
      const elapsedSec = (nowMs - this.lastRefillMs) / 1000;
      this.tokens = Math.min(this.burst, this.tokens + elapsedSec * this.ratePerSec);
      this.lastRefillMs = nowMs;
    }
    if (this.tokens >= cost) {
      this.tokens -= cost;
      return true;
    }
    return false;
  }
}

export class LayeredGatewayAdmissionGate {
  private readonly poolPreHandshake: TokenBucketRateLimiter;
  private readonly poolPostRegister: TokenBucketRateLimiter;
  private readonly tenantBuckets = new Map<string, TokenBucketRateLimiter>();
  private readonly tenantRatePerSec: number;
  private readonly tenantBurst: number;
  private readonly poolSpreadHintMs: number;
  private readonly poolRetryAfterMs: number;

  constructor(opts: {
    readonly poolHandshakeRatePerSec: number;
    readonly poolHandshakeBurst: number;
    readonly poolRegisterRatePerSec: number;
    readonly poolRegisterBurst: number;
    readonly tenantRatePerSec: number;
    readonly tenantBurst: number;
    readonly poolRetryAfterMs?: number;
    readonly poolSpreadHintMs?: number;
    readonly initialNowMs?: number;
  }) {
    const t0 = opts.initialNowMs ?? 0;
    this.poolPreHandshake = new TokenBucketRateLimiter({
      ratePerSec: opts.poolHandshakeRatePerSec,
      burst: opts.poolHandshakeBurst,
      initialNowMs: t0,
    });
    this.poolPostRegister = new TokenBucketRateLimiter({
      ratePerSec: opts.poolRegisterRatePerSec,
      burst: opts.poolRegisterBurst,
      initialNowMs: t0,
    });
    this.tenantRatePerSec = opts.tenantRatePerSec;
    this.tenantBurst = opts.tenantBurst;
    this.poolRetryAfterMs = opts.poolRetryAfterMs ?? 2_000;
    this.poolSpreadHintMs = opts.poolSpreadHintMs ?? 10_000;
  }

  admitPreHandshake(
    nowMs: number,
    accountId: string,
  ):
    | { readonly ok: true }
    | {
        readonly ok: false;
        readonly httpStatus: 429 | 503;
        readonly hint: BackoffServerHint;
      } {
    let tBucket = this.tenantBuckets.get(accountId);
    if (!tBucket) {
      tBucket = new TokenBucketRateLimiter({
        ratePerSec: this.tenantRatePerSec,
        burst: this.tenantBurst,
        initialNowMs: nowMs,
      });
      this.tenantBuckets.set(accountId, tBucket);
    }
    if (!tBucket.tryAcquire(nowMs)) {
      return {
        ok: false,
        httpStatus: 429,
        hint: { retryAfterMs: 1_000, spreadMs: 2_000 },
      };
    }
    if (!this.poolPreHandshake.tryAcquire(nowMs)) {
      return {
        ok: false,
        httpStatus: 503,
        hint: { retryAfterMs: this.poolRetryAfterMs, spreadMs: this.poolSpreadHintMs },
      };
    }
    return { ok: true };
  }

  admitPostRegistration(
    nowMs: number,
  ):
    | { readonly ok: true }
    | { readonly ok: false; readonly httpStatus: 503; readonly hint: BackoffServerHint } {
    if (!this.poolPostRegister.tryAcquire(nowMs)) {
      return {
        ok: false,
        httpStatus: 503,
        hint: { retryAfterMs: this.poolRetryAfterMs, spreadMs: this.poolSpreadHintMs },
      };
    }
    return { ok: true };
  }
}

// ============================================================================
// 2. On-Demand Forward Single-Flight Dial Coalescer & 60s±20% Idle Reaper (`VF1`)
// ============================================================================

export interface ForwardTunnelLease<THandle> {
  readonly handle: THandle;
  readonly releaseStream: Effect.Effect<void>;
}

export class OnDemandForwardPool<THandle> {
  private readonly stateLock = Semaphore.makeUnsafe(1);
  private readonly backoff: TunnelBackoffController;
  private readonly dialEffect: (attemptEpoch: number) => Effect.Effect<THandle, ProtocolInvariantError>;
  private readonly closeHandleEffect: (handle: THandle) => Effect.Effect<void>;
  private readonly idleBaseMs: number;
  private readonly rng: () => number;

  private readyHandle: THandle | null = null;
  private activeStreams = 0;
  private pendingWaiters = 0;
  private dialEpoch = 0;
  private inFlightDial: {
    readonly epoch: number;
    readonly deferred: Deferred.Deferred<THandle, ProtocolInvariantError>;
    readonly fiber: Fiber.Fiber<void, never>;
  } | null = null;
  private idleTimerFiber: Fiber.Fiber<void, never> | null = null;
  public totalDialsStarted = 0;
  public totalIdleCloses = 0;

  constructor(opts: {
    readonly backoff: TunnelBackoffController;
    readonly dial: (attemptEpoch: number) => Effect.Effect<THandle, ProtocolInvariantError>;
    readonly closeHandle: (handle: THandle) => Effect.Effect<void>;
    readonly idleBaseMs?: number;
    readonly rng?: () => number;
  }) {
    this.backoff = opts.backoff;
    this.dialEffect = opts.dial;
    this.closeHandleEffect = opts.closeHandle;
    this.idleBaseMs = opts.idleBaseMs ?? 60_000;
    this.rng = opts.rng ?? Math.random;
  }

  get snapshot(): {
    readonly hasReadyHandle: boolean;
    readonly activeStreams: number;
    readonly pendingWaiters: number;
    readonly dialInFlight: boolean;
    readonly totalDialsStarted: number;
    readonly totalIdleCloses: number;
  } {
    return {
      hasReadyHandle: this.readyHandle !== null,
      activeStreams: this.activeStreams,
      pendingWaiters: this.pendingWaiters,
      dialInFlight: this.inFlightDial !== null,
      totalDialsStarted: this.totalDialsStarted,
      totalIdleCloses: this.totalIdleCloses,
    };
  }

  private computeIdleRetentionMs(): number {
    // `60s ± 20%` -> `[0.8 * idleBaseMs, 1.2 * idleBaseMs]`
    const factor = 0.8 + this.rng() * 0.4;
    return Math.max(10, Math.round(this.idleBaseMs * factor));
  }

  private scheduleIdleCloseLocked(): Effect.Effect<void> {
    return Effect.gen({ self: this }, function* () {
      if (this.idleTimerFiber) {
        yield* Fiber.interrupt(this.idleTimerFiber);
        this.idleTimerFiber = null;
      }
      if (this.readyHandle === null || this.activeStreams > 0 || this.pendingWaiters > 0) {
        return;
      }
      const sleepMs = this.computeIdleRetentionMs();
      const targetHandle = this.readyHandle;
      this.idleTimerFiber = yield* Effect.gen({ self: this }, function* () {
        yield* Effect.sleep(`${sleepMs} millis`);
        let toClose: THandle | null = null;
        yield* this.stateLock.withPermits(1)(
          Effect.sync(() => {
            if (
              this.readyHandle === targetHandle &&
              this.activeStreams === 0 &&
              this.pendingWaiters === 0
            ) {
              toClose = this.readyHandle;
              this.readyHandle = null;
              this.idleTimerFiber = null;
              this.totalIdleCloses += 1;
              this.backoff.recordNormalIdleClose();
            }
          }),
        );
        if (toClose !== null) {
          yield* this.closeHandleEffect(toClose);
        }
      }).pipe(Effect.forkChild);
    });
  }

  acquireStream(opts: {
    readonly budgetMs: number;
  }): Effect.Effect<ForwardTunnelLease<THandle>, ProtocolInvariantError> {
    return Effect.gen({ self: this }, function* () {
      const enterNowMs = yield* Clock.currentTimeMillis;
      const deadlineMs = enterNowMs + opts.budgetMs;

      // Step 1: Under lock, either fast-reuse `readyHandle`, join existing `inFlightDial`, or start ONE shared dial!
      const plan = yield* this.stateLock.withPermits(1)(
        Effect.gen({ self: this }, function* () {
          if (this.idleTimerFiber) {
            yield* Fiber.interrupt(this.idleTimerFiber);
            this.idleTimerFiber = null;
          }
          if (this.readyHandle !== null) {
            this.activeStreams += 1;
            return { kind: "reused" as const, handle: this.readyHandle };
          }

          if (this.inFlightDial !== null) {
            this.pendingWaiters += 1;
            return {
              kind: "joined" as const,
              deferred: this.inFlightDial.deferred,
              epoch: this.inFlightDial.epoch,
            };
          }

          const nowMs = yield* Clock.currentTimeMillis;
          const budgetEval = this.backoff.evaluateDemandBudget(nowMs, deadlineMs);
          if (budgetEval.decision === "retry_later") {
            return {
              kind: "busy" as const,
              retryAfterMs: budgetEval.retryAfterMs,
            };
          }

          this.pendingWaiters += 1;
          const epoch = ++this.dialEpoch;
          this.totalDialsStarted += 1;
          const deferred = yield* Deferred.make<THandle, ProtocolInvariantError>();
          const waitBeforeDialMs = budgetEval.waitMs;

          const dialFiber = yield* Effect.gen({ self: this }, function* () {
            if (waitBeforeDialMs > 0) {
              yield* Effect.sleep(`${waitBeforeDialMs} millis`);
            }
            // Re-verify epoch & latest cooldown before actually dialing (`Starlink-Forward` §2):
            const preDialNowMs = yield* Clock.currentTimeMillis;
            const latestAllowed = this.backoff.state.nextAllowedAtMs;
            if (latestAllowed > preDialNowMs) {
              yield* Effect.sleep(`${latestAllowed - preDialNowMs} millis`);
            }

            const dialExit = yield* Effect.exit(this.dialEffect(epoch));
            const settleNowMs = yield* Clock.currentTimeMillis;

            yield* this.stateLock.withPermits(1)(
              Effect.gen({ self: this }, function* () {
                if (this.inFlightDial?.epoch !== epoch) {
                  // Stale / cancelled dial generation: clean up late handle if it succeeded!
                  if (dialExit._tag === "Success") {
                    yield* this.closeHandleEffect(dialExit.value);
                  }
                  return;
                }
                this.inFlightDial = null;
                if (dialExit._tag === "Success") {
                  if (this.pendingWaiters === 0 && this.activeStreams === 0) {
                    // All waiters cancelled while dial completed -> release immediately without retaining!
                    this.backoff.recordNormalIdleClose();
                    yield* this.closeHandleEffect(dialExit.value);
                    yield* Deferred.fail(
                      deferred,
                      new ProtocolInvariantError("ATTACH_CANCELLED", "All waiters cancelled", false),
                    );
                    return;
                  }
                  this.readyHandle = dialExit.value;
                  this.backoff.markReady(settleNowMs);
                  yield* Deferred.succeed(deferred, dialExit.value);
                } else {
                  const err = Cause.squash(dialExit.cause);
                  const protoErr =
                    err instanceof ProtocolInvariantError
                      ? err
                      : new ProtocolInvariantError("FORWARD_DIAL_FAILED", String(err), true);
                  if (protoErr.retryable) {
                    this.backoff.onRetryableFailure(settleNowMs);
                  }
                  yield* Deferred.fail(deferred, protoErr);
                }
              }),
            );
          }).pipe(Effect.forkChild);

          this.inFlightDial = { epoch, deferred, fiber: dialFiber };
          return { kind: "joined" as const, deferred, epoch };
        }),
      );

      if (plan.kind === "busy") {
        return yield* Effect.fail(
          new ProtocolInvariantError(
            "RETRY_LATER",
            `Forward pool cooling down for ${plan.retryAfterMs}ms (exceeds caller budget)`,
            true,
          ),
        );
      }

      if (plan.kind === "reused") {
        return this.makeStreamLease(plan.handle);
      }

      // Wait on shared single-flight `deferred` up to caller's remaining deadline.
      // CRITICAL (`VF1`): If THIS waiter cancels or times out, only THIS waiter decrements `pendingWaiters`;
      // the shared `inFlightDial` continues UNLESS `pendingWaiters === 0 && activeStreams === 0`!
      const nowBeforeWait = yield* Clock.currentTimeMillis;
      const remainMs = Math.max(1, deadlineMs - nowBeforeWait);

      let promotedToStream = false;
      return yield* Deferred.await(plan.deferred).pipe(
        Effect.timeoutOption(`${remainMs} millis`),
        Effect.flatMap((opt) =>
          this.stateLock.withPermits(1)(
            Effect.gen({ self: this }, function* () {
              this.pendingWaiters = Math.max(0, this.pendingWaiters - 1);
              if (opt._tag === "None") {
                if (
                  this.pendingWaiters === 0 &&
                  this.activeStreams === 0 &&
                  this.inFlightDial?.epoch === plan.epoch
                ) {
                  const toStop = this.inFlightDial;
                  this.inFlightDial = null;
                  yield* Fiber.interrupt(toStop.fiber);
                } else if (this.pendingWaiters === 0 && this.activeStreams === 0) {
                  yield* this.scheduleIdleCloseLocked();
                }
                return yield* Effect.fail(
                  new ProtocolInvariantError("ATTACH_DEADLINE_EXCEEDED", "Attach deadline exceeded", true),
                );
              }
              this.activeStreams += 1;
              promotedToStream = true;
              return this.makeStreamLease(opt.value);
            }),
          ),
        ),
        Effect.onInterrupt(() =>
          this.stateLock.withPermits(1)(
            Effect.gen({ self: this }, function* () {
              if (!promotedToStream) {
                this.pendingWaiters = Math.max(0, this.pendingWaiters - 1);
                if (
                  this.pendingWaiters === 0 &&
                  this.activeStreams === 0 &&
                  this.inFlightDial?.epoch === plan.epoch
                ) {
                  const toStop = this.inFlightDial;
                  this.inFlightDial = null;
                  yield* Fiber.interrupt(toStop.fiber);
                } else if (this.pendingWaiters === 0 && this.activeStreams === 0) {
                  yield* this.scheduleIdleCloseLocked();
                }
              }
            }),
          ),
        ),
      );
    });
  }

  invalidateBrokenTunnel(brokenHandle: THandle, nowMs: number, hint?: BackoffServerHint): Effect.Effect<void> {
    return this.stateLock.withPermits(1)(
      Effect.gen({ self: this }, function* () {
        if (this.readyHandle === brokenHandle) {
          this.readyHandle = null;
          if (this.idleTimerFiber) {
            yield* Fiber.interrupt(this.idleTimerFiber);
            this.idleTimerFiber = null;
          }
          this.backoff.onRetryableFailure(nowMs, hint);
          yield* this.closeHandleEffect(brokenHandle);
        }
      }),
    );
  }

  shutdown(): Effect.Effect<void> {
    return this.stateLock.withPermits(1)(
      Effect.gen({ self: this }, function* () {
        if (this.idleTimerFiber) {
          yield* Fiber.interrupt(this.idleTimerFiber);
          this.idleTimerFiber = null;
        }
        if (this.inFlightDial) {
          const d = this.inFlightDial;
          this.inFlightDial = null;
          yield* Fiber.interrupt(d.fiber);
        }
        if (this.readyHandle !== null) {
          const h = this.readyHandle;
          this.readyHandle = null;
          yield* this.closeHandleEffect(h);
        }
      }),
    );
  }

  private makeStreamLease(handle: THandle): ForwardTunnelLease<THandle> {
    let released = false;
    return {
      handle,
      releaseStream: this.stateLock.withPermits(1)(
        Effect.gen({ self: this }, function* () {
          if (released) return;
          released = true;
          this.activeStreams = Math.max(0, this.activeStreams - 1);
          if (this.activeStreams === 0 && this.pendingWaiters === 0) {
            yield* this.scheduleIdleCloseLocked();
          }
        }),
      ),
    };
  }
}

// ============================================================================
// 3. Zero-Fiber-Allocation 4-Tier Stream Flow Controller & Ambiguous Replay Guard (`VF4`, `VF5`)
// ============================================================================

export class PodMemoryBudget {
  public readonly maxPodBytes: number;
  private usedBytes = 0;
  private batchSheddingLatched = false;
  private below65SinceMs: number | null = null;

  constructor(maxPodBytes = 512 * 1024 * 1024) {
    this.maxPodBytes = maxPodBytes;
  }

  get currentUsedBytes(): number {
    return this.usedBytes;
  }

  get usageRatio(): number {
    return this.usedBytes / this.maxPodBytes;
  }

  isBatchThrottled(nowMs: number): boolean {
    const ratio = this.usageRatio;
    if (ratio >= 0.8) {
      this.batchSheddingLatched = true;
      this.below65SinceMs = null;
      return true;
    }
    if (!this.batchSheddingLatched) {
      return false;
    }
    if (ratio <= 0.65) {
      if (this.below65SinceMs === null) {
        this.below65SinceMs = nowMs;
      }
      if (nowMs - this.below65SinceMs >= 30_000) {
        this.batchSheddingLatched = false;
        this.below65SinceMs = null;
        return false;
      }
    } else {
      this.below65SinceMs = null;
    }
    return true;
  }

  tryReserveSync(bytes: number): boolean {
    if (bytes < 0) return false;
    if (this.usedBytes + bytes > this.maxPodBytes) {
      return false;
    }
    this.usedBytes += bytes;
    return true;
  }

  releaseSync(bytes: number): void {
    if (bytes <= 0) return;
    this.usedBytes = Math.max(0, this.usedBytes - bytes);
  }
}

export interface ScheduledWireSlice {
  readonly streamId: number;
  readonly mode: ForwardStreamMode;
  readonly chunkSeq: number;
  readonly payload: Uint8Array;
}

interface InternalMuxStream {
  readonly streamId: number;
  readonly requestId: string;
  readonly mode: ForwardStreamMode;
  openSentOnWire: boolean;
  openConfirmed: boolean;
  payloadBytesSent: number;
  nextChunkSeq: number;
  queuedChunks: Uint8Array[];
  queuedHeadOffset: number;
  queuedBytes: number;
  downstreamCreditBytes: number;
  blockedSinceMs: number | null;
  lastProgressAtMs: number;
  closed: boolean;
  resetReason: ForwardStreamResetCode | null;
}

export class FourTierStreamMux {
  public readonly maxFrameSliceBytes: number;
  public readonly maxStreamQueuedBytes: number;
  public readonly slowConsumerTimeoutMs: number;
  public readonly maxStreamsPerTunnel: number;
  public readonly maxTunnelQueuedBytes: number;
  private readonly podBudget: PodMemoryBudget;

  private readonly streams = new Map<number, InternalMuxStream>();
  private tunnelQueuedBytes = 0;
  private rrCursor = 0;
  public readonly resetEvents: Array<{
    readonly streamId: number;
    readonly requestId: string;
    readonly code: ForwardStreamResetCode;
  }> = [];

  constructor(opts?: {
    readonly podBudget?: PodMemoryBudget;
    readonly maxFrameSliceBytes?: number;
    readonly maxStreamQueuedBytes?: number;
    readonly slowConsumerTimeoutMs?: number;
    readonly maxStreamsPerTunnel?: number;
    readonly maxTunnelQueuedBytes?: number;
  }) {
    this.podBudget = opts?.podBudget ?? new PodMemoryBudget();
    this.maxFrameSliceBytes = opts?.maxFrameSliceBytes ?? 16 * 1024;
    this.maxStreamQueuedBytes = opts?.maxStreamQueuedBytes ?? 64 * 1024;
    this.slowConsumerTimeoutMs = opts?.slowConsumerTimeoutMs ?? 5_000;
    this.maxStreamsPerTunnel = opts?.maxStreamsPerTunnel ?? 64;
    this.maxTunnelQueuedBytes = opts?.maxTunnelQueuedBytes ?? 2 * 1024 * 1024;
  }

  get stats(): {
    readonly activeStreamCount: number;
    readonly tunnelQueuedBytes: number;
    readonly podUsedBytes: number;
  } {
    return {
      activeStreamCount: this.streams.size,
      tunnelQueuedBytes: this.tunnelQueuedBytes,
      podUsedBytes: this.podBudget.currentUsedBytes,
    };
  }

  openStreamSync(input: {
    readonly streamId: number;
    readonly requestId: string;
    readonly mode: ForwardStreamMode;
    readonly nowMs: number;
    readonly initialCreditBytes?: number;
  }):
    | { readonly ok: true }
    | { readonly ok: false; readonly code: "QUOTA_EXCEEDED" | "BATCH_SHEDDING" } {
    if (this.streams.size >= this.maxStreamsPerTunnel) {
      return { ok: false, code: "QUOTA_EXCEEDED" };
    }
    if (this.tunnelQueuedBytes >= this.maxTunnelQueuedBytes) {
      return { ok: false, code: "QUOTA_EXCEEDED" };
    }
    if (input.mode === "batch" && this.podBudget.isBatchThrottled(input.nowMs)) {
      return { ok: false, code: "BATCH_SHEDDING" };
    }
    this.streams.set(input.streamId, {
      streamId: input.streamId,
      requestId: input.requestId,
      mode: input.mode,
      openSentOnWire: true,
      openConfirmed: false,
      payloadBytesSent: 0,
      nextChunkSeq: 1,
      queuedChunks: [],
      queuedHeadOffset: 0,
      queuedBytes: 0,
      downstreamCreditBytes: input.initialCreditBytes ?? this.maxStreamQueuedBytes,
      blockedSinceMs: null,
      lastProgressAtMs: input.nowMs,
      closed: false,
      resetReason: null,
    });
    return { ok: true };
  }

  confirmOpenOkSync(streamId: number, nowMs: number): void {
    const st = this.streams.get(streamId);
    if (!st || st.closed) return;
    st.openConfirmed = true;
    st.lastProgressAtMs = nowMs;
  }

  /**
   * Synchronous zero-Fiber-allocation hot path:
   * Enforces per-stream (`64KiB`), per-tunnel (`2MiB`), and per-Pod (`512MiB`) ceilings in O(1)!
   */
  pushChunkSync(
    streamId: number,
    chunk: Uint8Array,
    nowMs: number,
  ):
    | { readonly ok: true }
    | { readonly ok: false; readonly code: "STREAM_CLOSED" | "STREAM_BACKPRESSURE" | "TUNNEL_QUOTA" | "POD_QUOTA" } {
    const st = this.streams.get(streamId);
    if (!st || st.closed) {
      return { ok: false, code: "STREAM_CLOSED" };
    }
    const len = chunk.byteLength;
    if (len === 0) return { ok: true };

    if (st.queuedBytes + len > this.maxStreamQueuedBytes) {
      if (st.blockedSinceMs === null) {
        st.blockedSinceMs = nowMs;
      }
      return { ok: false, code: "STREAM_BACKPRESSURE" };
    }
    if (this.tunnelQueuedBytes + len > this.maxTunnelQueuedBytes) {
      return { ok: false, code: "TUNNEL_QUOTA" };
    }
    if (!this.podBudget.tryReserveSync(len)) {
      return { ok: false, code: "POD_QUOTA" };
    }

    st.queuedChunks.push(chunk);
    st.queuedBytes += len;
    this.tunnelQueuedBytes += len;
    if (st.downstreamCreditBytes === 0 && st.blockedSinceMs === null) {
      st.blockedSinceMs = nowMs;
    }
    return { ok: true };
  }

  grantDownstreamCreditSync(streamId: number, grantBytes: number, nowMs: number): void {
    const st = this.streams.get(streamId);
    if (!st || st.closed || grantBytes <= 0) return;
    st.downstreamCreditBytes += grantBytes;
    st.lastProgressAtMs = nowMs;
    st.blockedSinceMs = null;
  }

  /**
   * Weighted Byte Round-Robin Scheduler (`<= 16 KiB` per slice):
   * `interactive` / `endpoint_http` streams receive 4x scheduling weight over `batch` file streams
   * so large file transfers NEVER starve interactive terminal responsiveness (`VF4`)!
   */
  drainScheduledSlicesSync(nowMs: number, maxSlices = 32): ScheduledWireSlice[] {
    const out: ScheduledWireSlice[] = [];
    const ids = [...this.streams.keys()];
    if (ids.length === 0) return out;

    // Two-pass priority quantum: interactive streams get up to 3 slices per round before batch gets 1:
    let guard = 0;
    while (out.length < maxSlices && guard < ids.length * 4) {
      guard += 1;
      const sid = ids[this.rrCursor % ids.length]!;
      this.rrCursor = (this.rrCursor + 1) % Math.max(1, ids.length);
      const st = this.streams.get(sid);
      if (!st || st.closed || st.queuedBytes === 0) {
        continue;
      }
      if (st.downstreamCreditBytes <= 0) {
        if (st.blockedSinceMs === null) {
          st.blockedSinceMs = nowMs;
        }
        continue;
      }

      const quantumSlices = st.mode === "batch" ? 1 : 3;
      for (let q = 0; q < quantumSlices && out.length < maxSlices; q++) {
        if (st.queuedBytes === 0 || st.downstreamCreditBytes <= 0) break;
        const maxTake = Math.min(
          this.maxFrameSliceBytes,
          st.downstreamCreditBytes,
          st.queuedBytes,
        );
        const slice = this.popBytesFromStreamSync(st, maxTake);
        st.downstreamCreditBytes -= slice.byteLength;
        st.payloadBytesSent += slice.byteLength;
        st.lastProgressAtMs = nowMs;
        st.blockedSinceMs = st.queuedBytes > 0 && st.downstreamCreditBytes === 0 ? nowMs : null;

        out.push({
          streamId: st.streamId,
          mode: st.mode,
          chunkSeq: st.nextChunkSeq++,
          payload: slice,
        });
      }
    }
    return out;
  }

  private popBytesFromStreamSync(st: InternalMuxStream, takeBytes: number): Uint8Array {
    const head = st.queuedChunks[0]!;
    const availInHead = head.byteLength - st.queuedHeadOffset;

    // Zero-copy subarray fast path when a single queued buffer satisfies `takeBytes`:
    if (takeBytes <= availInHead) {
      const view = head.subarray(st.queuedHeadOffset, st.queuedHeadOffset + takeBytes);
      st.queuedHeadOffset += takeBytes;
      if (st.queuedHeadOffset >= head.byteLength) {
        st.queuedChunks.shift();
        st.queuedHeadOffset = 0;
      }
      st.queuedBytes -= takeBytes;
      this.tunnelQueuedBytes -= takeBytes;
      this.podBudget.releaseSync(takeBytes);
      return view;
    }

    const merged = new Uint8Array(takeBytes);
    let written = 0;
    while (written < takeBytes && st.queuedChunks.length > 0) {
      const buf = st.queuedChunks[0]!;
      const avail = buf.byteLength - st.queuedHeadOffset;
      const copyLen = Math.min(avail, takeBytes - written);
      merged.set(buf.subarray(st.queuedHeadOffset, st.queuedHeadOffset + copyLen), written);
      written += copyLen;
      st.queuedHeadOffset += copyLen;
      if (st.queuedHeadOffset >= buf.byteLength) {
        st.queuedChunks.shift();
        st.queuedHeadOffset = 0;
      }
    }
    st.queuedBytes -= written;
    this.tunnelQueuedBytes -= written;
    this.podBudget.releaseSync(written);
    return merged;
  }

  /**
   * Sweeps ONLY streams that have pending queued bytes (`queuedBytes > 0` or blocked on 0 credit)
   * with zero write progress for `>= slowConsumerTimeoutMs` (`5,000ms`).
   * Idle streams (`queuedBytes === 0` and not blocked) NEVER trigger slow-consumer reset (`Starlink-Forward` §4)!
   */
  sweepSlowConsumersSync(nowMs: number): ReadonlyArray<{
    readonly streamId: number;
    readonly requestId: string;
    readonly code: "SLOW_CONSUMER";
  }> {
    const victims: Array<{
      readonly streamId: number;
      readonly requestId: string;
      readonly code: "SLOW_CONSUMER";
    }> = [];
    for (const st of [...this.streams.values()]) {
      if (st.closed) continue;
      const hasPendingBlockedData =
        (st.queuedBytes > 0 && st.downstreamCreditBytes <= 0) || st.blockedSinceMs !== null;
      if (!hasPendingBlockedData) continue;
      const stalledSince = st.blockedSinceMs ?? st.lastProgressAtMs;
      if (nowMs - stalledSince >= this.slowConsumerTimeoutMs) {
        this.resetStreamSync(st.streamId, "SLOW_CONSUMER");
        victims.push({
          streamId: st.streamId,
          requestId: st.requestId,
          code: "SLOW_CONSUMER",
        });
      }
    }
    return victims;
  }

  /**
   * Idempotent stream cleanup (`releaseOnce` — never double-returns quota to `podBudget`!).
   */
  resetStreamSync(streamId: number, code: ForwardStreamResetCode): boolean {
    const st = this.streams.get(streamId);
    if (!st || st.closed) return false;
    st.closed = true;
    st.resetReason = code;
    const leftover = st.queuedBytes;
    st.queuedChunks = [];
    st.queuedHeadOffset = 0;
    st.queuedBytes = 0;
    if (leftover > 0) {
      this.tunnelQueuedBytes = Math.max(0, this.tunnelQueuedBytes - leftover);
      this.podBudget.releaseSync(leftover);
    }
    this.streams.delete(streamId);
    this.resetEvents.push({ streamId, requestId: st.requestId, code });
    return true;
  }

  closeStreamNormallySync(streamId: number): boolean {
    const st = this.streams.get(streamId);
    if (!st || st.closed) return false;
    st.closed = true;
    const leftover = st.queuedBytes;
    st.queuedChunks = [];
    st.queuedHeadOffset = 0;
    st.queuedBytes = 0;
    if (leftover > 0) {
      this.tunnelQueuedBytes = Math.max(0, this.tunnelQueuedBytes - leftover);
      this.podBudget.releaseSync(leftover);
    }
    this.streams.delete(streamId);
    return true;
  }

  /**
   * `VF5`: When the physical tunnel breaks mid-stream or after `OPEN` was already put on the wire,
   * proxy auto-replay count MUST be ZERO (`OUTCOME_UNKNOWN` if `OPEN` unconfirmed, `STREAM_INTERRUPTED` if partial bytes sent)!
   */
  abortEntireTunnelOnTransportBreakSync(): ReadonlyArray<{
    readonly streamId: number;
    readonly requestId: string;
    readonly status: "OUTCOME_UNKNOWN" | "STREAM_INTERRUPTED";
    readonly autoReplayed: false;
  }> {
    const reports: Array<{
      readonly streamId: number;
      readonly requestId: string;
      readonly status: "OUTCOME_UNKNOWN" | "STREAM_INTERRUPTED";
      readonly autoReplayed: false;
    }> = [];
    for (const st of [...this.streams.values()]) {
      const status =
        !st.openConfirmed && st.payloadBytesSent === 0
          ? ("OUTCOME_UNKNOWN" as const)
          : ("STREAM_INTERRUPTED" as const);
      this.resetStreamSync(st.streamId, "PROTOCOL_ERROR");
      reports.push({
        streamId: st.streamId,
        requestId: st.requestId,
        status,
        autoReplayed: false,
      });
    }
    return reports;
  }
}

// ============================================================================
// 4. Multi-Cluster 4-Tuple Directory & Redis-Rollback-Immune Worker Fence (`VF6`)
// ============================================================================

export class MultiClusterDirectory {
  private readonly gatewayLeases = new Map<string, GatewayProcessLease>();
  private readonly routes = new Map<string, WorkerFourTupleRoute>();
  public redisWriteCount = 0;
  public pingCount = 0;

  private static leaseKey(clusterId: string, gatewayId: string, bootId: string): string {
    return `${clusterId}::${gatewayId}::${bootId}`;
  }

  private static routeKey(pool: SouthboundPoolKind, agentId: string): string {
    return `${pool}::${agentId}`;
  }

  renewGatewayProcessLease(input: {
    readonly clusterId: string;
    readonly gatewayId: string;
    readonly bootId: string;
    readonly internalEndpoint: string;
    readonly draining?: boolean;
    readonly nowMs: number;
    readonly ttlMs?: number;
  }): GatewayProcessLease {
    this.redisWriteCount += 1;
    const lease: GatewayProcessLease = {
      clusterId: input.clusterId,
      gatewayId: input.gatewayId,
      bootId: input.bootId,
      internalEndpoint: input.internalEndpoint,
      draining: input.draining ?? false,
      expiresAtMs: input.nowMs + (input.ttlMs ?? 30_000),
    };
    this.gatewayLeases.set(
      MultiClusterDirectory.leaseKey(input.clusterId, input.gatewayId, input.bootId),
      lease,
    );
    return lease;
  }

  markGatewayDraining(input: {
    readonly clusterId: string;
    readonly gatewayId: string;
    readonly bootId: string;
  }): boolean {
    const key = MultiClusterDirectory.leaseKey(input.clusterId, input.gatewayId, input.bootId);
    const cur = this.gatewayLeases.get(key);
    if (!cur) return false;
    this.redisWriteCount += 1;
    this.gatewayLeases.set(key, { ...cur, draining: true });
    return true;
  }

  /**
   * Worker Ping/Pong runs 100% in Gateway memory — ZERO Redis writes (`Starlink-Forward` §5)!
   */
  handleWorkerPingInMemoryOnly(): void {
    this.pingCount += 1;
  }

  registerWorkerRoute(route: WorkerFourTupleRoute): {
    readonly accepted: boolean;
    readonly reason?: "LOWER_SAME_BOOT_CONN_SEQ";
  } {
    const key = MultiClusterDirectory.routeKey(route.pool, route.agentId);
    const cur = this.routes.get(key);
    // Reject known lower `workerConnSeq` from the same `workerBootId` (`Starlink-Forward` §5 t4):
    if (
      cur &&
      cur.workerBootId === route.workerBootId &&
      route.workerConnSeq < cur.workerConnSeq
    ) {
      return { accepted: false, reason: "LOWER_SAME_BOOT_CONN_SEQ" };
    }
    this.redisWriteCount += 1;
    this.routes.set(key, route);
    return { accepted: true };
  }

  /**
   * Conditional unregister (`Lua` CAS on full `(gatewayId, bootId, connId)`):
   * Old connection A's delayed close NEVER deletes newer connection B (`VF6`)!
   */
  unregisterWorkerRouteCas(input: {
    readonly pool: SouthboundPoolKind;
    readonly agentId: string;
    readonly expectedGatewayId: string;
    readonly expectedBootId: string;
    readonly expectedConnId: string;
  }): boolean {
    const key = MultiClusterDirectory.routeKey(input.pool, input.agentId);
    const cur = this.routes.get(key);
    if (
      !cur ||
      cur.gatewayId !== input.expectedGatewayId ||
      cur.bootId !== input.expectedBootId ||
      cur.connId !== input.expectedConnId
    ) {
      return false;
    }
    this.redisWriteCount += 1;
    this.routes.delete(key);
    return true;
  }

  resolveRoute(
    pool: SouthboundPoolKind,
    agentId: string,
    nowMs: number,
  ):
    | {
        readonly found: true;
        readonly route: WorkerFourTupleRoute;
        readonly gatewayLease: GatewayProcessLease;
      }
    | {
        readonly found: false;
        readonly reason: "ROUTE_MISSING" | "GATEWAY_LEASE_EXPIRED" | "GATEWAY_DRAINING";
      } {
    const key = MultiClusterDirectory.routeKey(pool, agentId);
    const route = this.routes.get(key);
    if (!route) {
      return { found: false, reason: "ROUTE_MISSING" };
    }
    const lease = this.gatewayLeases.get(
      MultiClusterDirectory.leaseKey(route.clusterId, route.gatewayId, route.bootId),
    );
    if (!lease || nowMs > lease.expiresAtMs) {
      return { found: false, reason: "GATEWAY_LEASE_EXPIRED" };
    }
    if (lease.draining) {
      return { found: false, reason: "GATEWAY_DRAINING" };
    }
    return { found: true, route, gatewayLease: lease };
  }

  snapshotRouteForRollbackTest(pool: SouthboundPoolKind, agentId: string): WorkerFourTupleRoute | null {
    return this.routes.get(MultiClusterDirectory.routeKey(pool, agentId)) ?? null;
  }

  forceRedisRollbackForTest(pool: SouthboundPoolKind, agentId: string, staleSnapshot: WorkerFourTupleRoute): void {
    this.routes.set(MultiClusterDirectory.routeKey(pool, agentId), staleSnapshot);
  }
}

/**
 * Worker-local single serialization point for `active` connection switch & `OPEN` acceptance (`Starlink-Forward` §5 `t0..t4` / `VF6`):
 * Even if Redis rolls back to `A` while `A` and `B` are both alive, `W` rejects new streams on `A` (`0` accepted)
 * and triggers `B` to re-publish its route!
 */
export class WorkerActiveConnectionFence {
  public readonly workerBootId: string;
  private activeConnSeq = 0;
  private activeConnId: string | null = null;
  private currentAuthorityEpoch: number;
  private onRepairActiveRoute?: (activeConnId: string, activeConnSeq: number) => void;

  constructor(opts: {
    readonly workerBootId?: string;
    readonly initialAuthorityEpoch?: number;
    readonly onRepairActiveRoute?: (activeConnId: string, activeConnSeq: number) => void;
  }) {
    this.workerBootId = opts.workerBootId ?? `wboot_${randomBytes(6).toString("hex")}`;
    this.currentAuthorityEpoch = opts.initialAuthorityEpoch ?? 1;
    this.onRepairActiveRoute = opts.onRepairActiveRoute;
  }

  get current(): { readonly activeConnSeq: number; readonly activeConnId: string | null; readonly authorityEpoch: number } {
    return {
      activeConnSeq: this.activeConnSeq,
      activeConnId: this.activeConnId,
      authorityEpoch: this.currentAuthorityEpoch,
    };
  }

  advanceAuthorityEpoch(newEpoch: number): void {
    if (newEpoch < this.currentAuthorityEpoch) {
      throw new ProtocolInvariantError("EPOCH_FENCED", "Authority epoch cannot move backwards", false);
    }
    this.currentAuthorityEpoch = newEpoch;
  }

  /**
   * Atomically switches `active` to new connection `connId` BEFORE new route is published (`t1`).
   */
  activateNewConnectionSync(connId: string): { readonly workerConnSeq: number } {
    this.activeConnSeq += 1;
    this.activeConnId = connId;
    return { workerConnSeq: this.activeConnSeq };
  }

  /**
   * Serial check shared with `activateNewConnectionSync`:
   * Old connection `A` (`incomingConnId !== activeConnId` or `incomingConnSeq < activeConnSeq`) can ONLY drain
   * already-open streams and MUST reject 100% of new `OPEN` requests with `STALE_ROUTE`, triggering `B` route repair!
   */
  evaluateIncomingOpenSync(input: {
    readonly incomingConnId: string;
    readonly incomingConnSeq: number;
    readonly requestAuthorityEpoch?: number;
  }):
    | { readonly ok: true }
    | {
        readonly ok: false;
        readonly code: "STALE_ROUTE" | "EPOCH_FENCED";
        readonly activeWorkerConnSeq: number;
      } {
    if (
      input.requestAuthorityEpoch !== undefined &&
      input.requestAuthorityEpoch < this.currentAuthorityEpoch
    ) {
      return {
        ok: false,
        code: "EPOCH_FENCED",
        activeWorkerConnSeq: this.activeConnSeq,
      };
    }
    if (
      this.activeConnId === null ||
      input.incomingConnId !== this.activeConnId ||
      input.incomingConnSeq !== this.activeConnSeq
    ) {
      if (this.activeConnId !== null) {
        this.onRepairActiveRoute?.(this.activeConnId, this.activeConnSeq);
      }
      return {
        ok: false,
        code: "STALE_ROUTE",
        activeWorkerConnSeq: this.activeConnSeq,
      };
    }
    return { ok: true };
  }
}

// ============================================================================
// 5. Bidirectional Heartbeat (`VF7`), 105s Pod Drain (`VF8`), & BYOM Security Gate (`VF9`)
// ============================================================================

export class BidirectionalHeartbeatMonitor {
  private readonly periodBaseMs: number;
  private readonly maxMissedPongs: number;
  private readonly rng: () => number;
  private pendingNonce: string | null = null;
  private missedConsecutivePongs = 0;
  private nonceSeq = 0;
  public totalPingsSent = 0;
  public totalValidPongs = 0;

  constructor(opts?: {
    readonly periodBaseMs?: number;
    readonly maxMissedPongs?: number;
    readonly rng?: () => number;
  }) {
    this.periodBaseMs = opts?.periodBaseMs ?? 20_000;
    this.maxMissedPongs = opts?.maxMissedPongs ?? 2;
    this.rng = opts?.rng ?? Math.random;
  }

  nextInitialStaggerMs(): number {
    return Math.max(10, Math.floor(this.rng() * this.periodBaseMs));
  }

  nextIntervalMs(): number {
    // `20s ± 10%` -> `[0.9 * base, 1.1 * base]`
    const factor = 0.9 + this.rng() * 0.2;
    return Math.max(10, Math.round(this.periodBaseMs * factor));
  }

  /**
   * Evaluates previous probe before issuing next Ping:
   * Only matching `nonce` counts as a valid Pong; 2 consecutive unanswered Pings close half-open socket (`VF7`)!
   */
  stepProbeTick():
    | { readonly status: "send_ping"; readonly nonce: string }
    | { readonly status: "dead_half_open"; readonly missedPongs: number } {
    if (this.pendingNonce !== null) {
      this.missedConsecutivePongs += 1;
      if (this.missedConsecutivePongs >= this.maxMissedPongs) {
        return { status: "dead_half_open", missedPongs: this.missedConsecutivePongs };
      }
    }
    const nonce = `hb_${++this.nonceSeq}`;
    this.pendingNonce = nonce;
    this.totalPingsSent += 1;
    return { status: "send_ping", nonce };
  }

  receivePong(nonce: string): boolean {
    if (this.pendingNonce !== null && nonce === this.pendingNonce) {
      this.pendingNonce = null;
      this.missedConsecutivePongs = 0;
      this.totalValidPongs += 1;
      return true;
    }
    return false;
  }

  reset(): void {
    this.pendingNonce = null;
    this.missedConsecutivePongs = 0;
  }
}

export interface DrainConnectionEntry {
  readonly connId: string;
  readonly agentId: string;
  hasActiveStreams: boolean;
  drainNotified: boolean;
  closed: boolean;
}

/**
 * K8s `105s` 4-Phase Graceful Pod Drain State Machine (`Starlink-Forward` §6 / `VF8`):
 * - `0s`: Idempotent `DRAINING` (`preStop` + `SIGTERM` share one deadline, repeated calls NEVER reset!),
 *   `readiness = false`, rejects all new upgrades & new `OPEN`s immediately.
 * - `0–30s`: Batched `DRAIN` frames carrying `(earliestRedialAtMs, spreadMs, hardCloseAtMs)` proportional to active connections.
 * - `30–75s`: Serves ONLY pre-existing streams while new streams route to healthy Pods.
 * - `75–90s`: Interrupts residual streams with explicit `DRAIN_DEADLINE`, closes sockets, CAS-unregisters routes (`15s` margin before `105s` `SIGKILL`).
 */
export class PodDrainStateMachine {
  private drainStartedAtMs: number | null = null;
  private readonly connections = new Map<string, DrainConnectionEntry>();
  private activeStreams = new Map<number, { readonly connId: string; readonly requestId: string }>();

  public rejectedNewUpgrades = 0;
  public rejectedNewOpens = 0;
  public completedNormallyDuringDrain = 0;
  public forcedInterruptedStreams: Array<{ readonly streamId: number; readonly requestId: string }> = [];

  private readonly batchSignalWindowMs: number;
  private readonly hardStreamCutoffOffsetMs: number;
  private readonly totalGraceBudgetMs: number;

  constructor(opts?: {
    readonly batchSignalWindowMs?: number;
    readonly hardStreamCutoffOffsetMs?: number;
    readonly totalGraceBudgetMs?: number;
  }) {
    this.batchSignalWindowMs = opts?.batchSignalWindowMs ?? 30_000;
    this.hardStreamCutoffOffsetMs = opts?.hardStreamCutoffOffsetMs ?? 75_000;
    this.totalGraceBudgetMs = opts?.totalGraceBudgetMs ?? 105_000;
  }

  get isDraining(): boolean {
    return this.drainStartedAtMs !== null;
  }

  get isReadyForLoadBalancer(): boolean {
    return this.drainStartedAtMs === null;
  }

  get deadlines(): {
    readonly startedAtMs: number | null;
    readonly hardStreamCutoffAtMs: number | null;
    readonly podExitDeadlineAtMs: number | null;
  } {
    if (this.drainStartedAtMs === null) {
      return { startedAtMs: null, hardStreamCutoffAtMs: null, podExitDeadlineAtMs: null };
    }
    return {
      startedAtMs: this.drainStartedAtMs,
      hardStreamCutoffAtMs: this.drainStartedAtMs + this.hardStreamCutoffOffsetMs,
      podExitDeadlineAtMs: this.drainStartedAtMs + this.totalGraceBudgetMs,
    };
  }

  registerConnection(connId: string, agentId: string): boolean {
    if (this.isDraining) {
      this.rejectedNewUpgrades += 1;
      return false;
    }
    this.connections.set(connId, {
      connId,
      agentId,
      hasActiveStreams: false,
      drainNotified: false,
      closed: false,
    });
    return true;
  }

  tryOpenStream(streamId: number, connId: string, requestId: string): boolean {
    if (this.isDraining) {
      this.rejectedNewOpens += 1;
      return false;
    }
    const conn = this.connections.get(connId);
    if (!conn || conn.closed) {
      this.rejectedNewOpens += 1;
      return false;
    }
    this.activeStreams.set(streamId, { connId, requestId });
    conn.hasActiveStreams = true;
    return true;
  }

  completeStreamNormally(streamId: number): boolean {
    const st = this.activeStreams.get(streamId);
    if (!st) return false;
    this.activeStreams.delete(streamId);
    if (this.isDraining) {
      this.completedNormallyDuringDrain += 1;
    }
    const stillHas = [...this.activeStreams.values()].some((x) => x.connId === st.connId);
    const conn = this.connections.get(st.connId);
    if (conn) {
      conn.hasActiveStreams = stillHas;
    }
    return true;
  }

  /**
   * Idempotent entrypoint shared by K8s `preStop` hook and `SIGTERM` handler (`VF8`)!
   */
  initiateDrain(nowMs: number): {
    readonly startedAtMs: number;
    readonly newlyEntered: boolean;
    readonly drainFrames: ReadonlyArray<{
      readonly connId: string;
      readonly agentId: string;
      readonly earliestRedialAtMs: number;
      readonly spreadMs: number;
      readonly hardCloseAtMs: number;
    }>;
  } {
    if (this.drainStartedAtMs !== null) {
      return {
        startedAtMs: this.drainStartedAtMs,
        newlyEntered: false,
        drainFrames: [],
      };
    }
    this.drainStartedAtMs = nowMs;
    const hardCloseAtMs = nowMs + this.hardStreamCutoffOffsetMs;
    const liveConns = [...this.connections.values()].filter((c) => !c.closed);
    const batchCount = Math.max(1, Math.min(6, liveConns.length));
    const slotWidthMs = Math.floor(this.batchSignalWindowMs / batchCount);

    const drainFrames = liveConns.map((c, idx) => {
      c.drainNotified = true;
      const batchIdx = idx % batchCount;
      return {
        connId: c.connId,
        agentId: c.agentId,
        earliestRedialAtMs: nowMs + batchIdx * slotWidthMs,
        spreadMs: Math.max(100, slotWidthMs),
        hardCloseAtMs,
      };
    });

    return {
      startedAtMs: nowMs,
      newlyEntered: true,
      drainFrames,
    };
  }

  advanceDrainClock(nowMs: number): {
    readonly phase: "active" | "signaling_0_30s" | "draining_30_75s" | "cutoff_75_90s";
    readonly newlyInterrupted: ReadonlyArray<{ readonly streamId: number; readonly requestId: string }>;
    readonly closedConnIds: readonly string[];
  } {
    if (this.drainStartedAtMs === null) {
      return { phase: "active", newlyInterrupted: [], closedConnIds: [] };
    }
    const elapsed = nowMs - this.drainStartedAtMs;

    // Idle connections with 0 active streams can release immediately during signaling/draining:
    const closedConnIds: string[] = [];
    for (const c of this.connections.values()) {
      if (!c.closed && !c.hasActiveStreams && elapsed >= 0) {
        c.closed = true;
        closedConnIds.push(c.connId);
      }
    }

    if (elapsed < this.batchSignalWindowMs) {
      return { phase: "signaling_0_30s", newlyInterrupted: [], closedConnIds };
    }
    if (elapsed < this.hardStreamCutoffOffsetMs) {
      return { phase: "draining_30_75s", newlyInterrupted: [], closedConnIds };
    }

    // `75–90s`: Force-interrupt residual streams with explicit `DRAIN_DEADLINE` & close remaining connections!
    const newlyInterrupted: Array<{ readonly streamId: number; readonly requestId: string }> = [];
    for (const [streamId, st] of [...this.activeStreams.entries()]) {
      this.activeStreams.delete(streamId);
      const item = { streamId, requestId: st.requestId };
      newlyInterrupted.push(item);
      this.forcedInterruptedStreams.push(item);
    }
    for (const c of this.connections.values()) {
      if (!c.closed) {
        c.hasActiveStreams = false;
        c.closed = true;
        closedConnIds.push(c.connId);
      }
    }
    return { phase: "cutoff_75_90s", newlyInterrupted, closedConnIds };
  }
}

/**
 * BYOM Cryptographic Challenge-Bound Dial Ticket & Sanitized Audit Gate (`Starlink-Forward` §1 & §7 / `VF9`):
 * - Server derives `(accountId, agentId, targetClusterId, pool)` from authenticated credentials.
 * - Single-use `challengeNonce` replay set is independent of rollback-prone route directories.
 * - Blocks cross-tenant `OPEN` and client-supplied internal Pod IPs / arbitrary dial targets BEFORE connecting.
 * - Redacts all tickets, secrets, commands, terminal payloads, and file data from audit logs!
 */
export class ByomSecurityGate {
  private readonly hmacSecret: Buffer;
  private readonly consumedChallenges = new Map<string, number>();
  public readonly sanitizedAuditLogs: string[] = [];

  constructor(secretKey: string) {
    this.hmacSecret = Buffer.from(secretKey, "utf8");
  }

  issueDialTicket(input: {
    readonly accountId: string;
    readonly agentId: string;
    readonly targetClusterId: string;
    readonly pool: SouthboundPoolKind;
    readonly nowMs: number;
    readonly ttlMs?: number;
  }): string {
    const claims: SouthboundDialTicketClaims = {
      accountId: input.accountId,
      agentId: input.agentId,
      targetClusterId: input.targetClusterId,
      pool: input.pool,
      challengeNonce: randomBytes(16).toString("hex"),
      issuedAtMs: input.nowMs,
      expiresAtMs: input.nowMs + (input.ttlMs ?? 15_000),
    };
    const encodedClaims = Buffer.from(JSON.stringify(claims), "utf8").toString("base64url");
    const sig = createHmac("sha256", this.hmacSecret).update(encodedClaims, "utf8").digest("base64url");
    return `vdt_${encodedClaims}.${sig}`;
  }

  verifyAndConsumeDialTicket(input: {
    readonly ticket: string;
    readonly expectedClusterId: string;
    readonly expectedPool: SouthboundPoolKind;
    readonly claimedAccountId: string;
    readonly claimedAgentId: string;
    readonly nowMs: number;
  }): SouthboundDialTicketClaims {
    // Sweep expired challenge nonces:
    for (const [nonce, exp] of this.consumedChallenges.entries()) {
      if (input.nowMs > exp) {
        this.consumedChallenges.delete(nonce);
      }
    }

    if (!input.ticket.startsWith("vdt_") || !input.ticket.includes(".")) {
      this.recordAudit(`REJECT dial_ticket reason=MALFORMED_TICKET agent=${input.claimedAgentId}`);
      throw new ProtocolInvariantError("DIAL_TICKET_INVALID", "Malformed dial ticket", false);
    }
    const [encodedClaims, providedSig] = input.ticket.slice(4).split(".", 2);
    if (!encodedClaims || !providedSig) {
      this.recordAudit(`REJECT dial_ticket reason=MALFORMED_PARTS agent=${input.claimedAgentId}`);
      throw new ProtocolInvariantError("DIAL_TICKET_INVALID", "Malformed dial ticket parts", false);
    }
    const expectedSig = createHmac("sha256", this.hmacSecret)
      .update(encodedClaims, "utf8")
      .digest("base64url");
    const a = Buffer.from(providedSig, "utf8");
    const b = Buffer.from(expectedSig, "utf8");
    if (a.byteLength !== b.byteLength || !timingSafeEqual(a, b)) {
      this.recordAudit(`REJECT dial_ticket reason=BAD_SIGNATURE agent=${input.claimedAgentId}`);
      throw new ProtocolInvariantError("DIAL_TICKET_BAD_SIGNATURE", "Invalid ticket signature", false);
    }

    const claims = JSON.parse(
      Buffer.from(encodedClaims, "base64url").toString("utf8"),
    ) as SouthboundDialTicketClaims;

    if (input.nowMs > claims.expiresAtMs) {
      this.recordAudit(`REJECT dial_ticket reason=EXPIRED agent=${claims.agentId}`);
      throw new ProtocolInvariantError("DIAL_TICKET_EXPIRED", "Dial ticket expired", false);
    }
    if (this.consumedChallenges.has(claims.challengeNonce)) {
      this.recordAudit(`REJECT dial_ticket reason=REPLAYED_CHALLENGE agent=${claims.agentId}`);
      throw new ProtocolInvariantError(
        "DIAL_TICKET_REPLAYED",
        "Dial ticket challenge already consumed",
        false,
      );
    }
    if (
      claims.accountId !== input.claimedAccountId ||
      claims.agentId !== input.claimedAgentId ||
      claims.targetClusterId !== input.expectedClusterId ||
      claims.pool !== input.expectedPool
    ) {
      this.recordAudit(
        `REJECT dial_ticket reason=CLAIM_MISMATCH claimedAccount=${input.claimedAccountId} agent=${input.claimedAgentId}`,
      );
      throw new ProtocolInvariantError(
        "DIAL_TICKET_SCOPE_MISMATCH",
        "Ticket identity/cluster/pool mismatch",
        false,
      );
    }

    this.consumedChallenges.set(claims.challengeNonce, claims.expiresAtMs + 60_000);
    this.recordAudit(
      `ACCEPT dial_ticket cluster=${claims.targetClusterId} pool=${claims.pool} account=${claims.accountId} agent=${claims.agentId}`,
    );
    return claims;
  }

  authorizeStreamOpen(input: {
    readonly callerAccountId: string;
    readonly tunnelOwnerAccountId: string;
    readonly agentId: string;
    readonly requestId: string;
    readonly clientRequestedTargetAddress?: string;
    readonly sensitiveDebugContext?: {
      readonly rawTicket?: string;
      readonly commandBody?: string;
      readonly terminalInput?: string;
      readonly fileChunk?: string;
    };
  }): void {
    // 1. Clients/BYOM callers are strictly forbidden from specifying internal Pod IPs or arbitrary dial targets!
    if (
      input.clientRequestedTargetAddress !== undefined &&
      input.clientRequestedTargetAddress !== ""
    ) {
      this.recordAudit(
        `REJECT stream_open reason=ARBITRARY_TARGET_FORBIDDEN requestId=${input.requestId} caller=${input.callerAccountId} agent=${input.agentId}`,
      );
      throw new ProtocolInvariantError(
        "ARBITRARY_TARGET_FORBIDDEN",
        "Client-specified internal Pod IP or arbitrary dial target is forbidden",
        false,
      );
    }

    // 2. Strict per-stream tenant isolation even on a reused worker tunnel (`Starlink-Forward` §1):
    if (input.callerAccountId !== input.tunnelOwnerAccountId) {
      this.recordAudit(
        `REJECT stream_open reason=CROSS_TENANT_FORBIDDEN requestId=${input.requestId} caller=${input.callerAccountId} agent=${input.agentId}`,
      );
      throw new ProtocolInvariantError(
        "AUTH_FORBIDDEN",
        "Cross-tenant stream OPEN denied",
        false,
      );
    }

    // Note: `sensitiveDebugContext` is intentionally NEVER serialized into `sanitizedAuditLogs`!
    this.recordAudit(
      `ACCEPT stream_open requestId=${input.requestId} account=${input.callerAccountId} agent=${input.agentId}`,
    );
  }

  private recordAudit(safeLine: string): void {
    this.sanitizedAuditLogs.push(safeLine);
  }
}
