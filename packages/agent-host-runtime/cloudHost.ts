/**
 * 云端实例的宿主机（规范 §6.6 第 4 点）：用编排方给的一次性启动授权换取身份，再运行守护进程。
 *
 * 一份授权对应一次运行。凭证失效或做过快照准备之后，当前守护进程不再恢复，
 * 而是等到新的授权后整体重建：从同一份内存快照恢复出的多个进程因此不会共享任何身份。
 *
 * 主循环、守护进程生命周期与退避等待由 Effect `ManagedRuntime` + `Scope` + `Effect.acquireRelease` +
 * `TxRef` + `Deferred` + `Effect.retry` / `Schedule` + `Redacted` 托管，
 * 消除可变标志位、手工退避步进器与裸 `new Promise` 定时回调。
 */
import { createHash } from "node:crypto";
import { DatabaseSync } from "node:sqlite";

import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Scope from "effect/Scope";
import * as TxRef from "effect/TxRef";

import {
  AGENT_JWS_TYPE,
  ProtocolInvariantError,
  gatewayAudience,
  type LaunchRedeemClaims,
  type LaunchRedeemed,
} from "@starlink/gateway-contracts";
import {
  gatewayRequest,
  generateHostKey,
  lockHostData,
  signWithHostKey,
  type HostKeyStore,
} from "@starlink/device-identity";

import { openPlatform, platformLive, type Platform } from "@starlink/platform";
import { makeStarlinkLoggerLayer } from "@starlink/platform/config";
import { exponentialBackoffSchedule, retryWhileWithSchedule } from "@starlink/platform/schedules";
import { makeSecret, unwrapSecret, wipeSecret } from "@starlink/platform/secrets";

import { prepareHostDatabase, readHostIdentity, writeHostIdentity } from "./hostIdentity.ts";
import { startAgentHostDaemon, type AgentHostDaemonHandle } from "./index.ts";

type DaemonOptions = Parameters<typeof startAgentHostDaemon>[0];

export interface CloudHostOptions extends DaemonOptions {
  /** 必须只存在于内存（tmpfs），不得随磁盘快照保存。 */
  readonly keyStore: HostKeyStore;
  /** 从不进入快照的通道（实例元数据服务等）读取当前授权；还没有时返回 `null`。 */
  readonly readLaunchGrant: () => Promise<string | null>;
  readonly onReady?: (daemon: AgentHostDaemonHandle) => void;
  readonly retryIntervalMs?: number;
}

export interface CloudHostHandle {
  /** 当前正在运行的守护进程；等待授权期间为 `null`。 */
  readonly current: () => AgentHostDaemonHandle | null;
  /** 见 `AgentHostDaemonHandle.drain`。 */
  readonly drain: () => Promise<void>;
  /** 做内存快照之前必须调用，完成后才能拍摄；编排方须在拍摄之后才签发下一份授权。 */
  readonly prepareForSnapshot: () => Promise<void>;
  readonly close: () => Promise<void>;
}

const hashOf = (grant: string): string => createHash("sha256").update(grant).digest("hex");

/** 兑换授权并写入身份；同一授权重复调用沿用同一把密钥，因此丢失应答或中途崩溃后可以重试。 */
export async function redeemLaunchGrant(opts: {
  readonly gatewayUrl: string;
  readonly dbPath: string;
  readonly keyStore: HostKeyStore;
  readonly launchGrant: string;
  readonly platform: Platform;
}): Promise<void> {
  // 先占用数据再兑换：上一个进程还没退出时，不应让它的凭证失效。
  const unlockData = lockHostData(opts.dbPath);
  try {
    await redeemWithDataLocked(opts);
  } finally {
    unlockData();
  }
}

async function redeemWithDataLocked(opts: Parameters<typeof redeemLaunchGrant>[0]): Promise<void> {
  const { keyStore, platform } = opts;
  const grantSecret = makeSecret(opts.launchGrant, "launchGrant");
  try {
    const grantHash = hashOf(unwrapSecret(grantSecret));
    const saved = keyStore.load();
    // 实例内仅宿主机进程重启：密钥仍在 tmpfs，直接继续使用。
    if (saved.active && saved.redeemedGrantHash === grantHash) return;

    let pending = saved.pendingLaunch;
    if (pending?.grantHash !== grantHash) {
      pending = { key: await generateHostKey(platform.timers.now()), grantHash };
      keyStore.update({ pendingLaunch: pending });
    }
    const audience = gatewayAudience(opts.gatewayUrl);
    const redeemed = await gatewayRequest<LaunchRedeemed>(
      platform,
      `${audience}/v1/agent-launches/redeem`,
      {
        request: await signWithHostKey(pending.key, AGENT_JWS_TYPE.launchRedeem, "jwk", {
          aud: audience,
          launchGrant: unwrapSecret(grantSecret),
        } satisfies LaunchRedeemClaims),
      },
    );

    const db = new DatabaseSync(opts.dbPath);
    try {
      prepareHostDatabase(db);
      const existing = readHostIdentity(db);
      if (existing && existing.agentId !== redeemed.agentId) {
        throw new ProtocolInvariantError(
          "LAUNCH_DATA_MISMATCH",
          `This volume belongs to ${existing.agentId}, not ${redeemed.agentId}`,
          false,
        );
      }
      writeHostIdentity(db, {
        agentId: redeemed.agentId,
        accountId: redeemed.accountId,
        hostMode: "cloud_managed",
        needsDisasterRecovery: redeemed.needsDisasterRecovery,
      });
    } finally {
      db.close();
    }
    keyStore.update({
      active: pending.key,
      pendingRotation: null,
      pendingLaunch: null,
      redeemedGrantHash: grantHash,
    });
  } finally {
    wipeSecret(grantSecret);
  }
}

export function runCloudHost(opts: CloudHostOptions): CloudHostHandle {
  const retryIntervalMs = Math.max(20, opts.retryIntervalMs ?? 2_000);
  const runtime = ManagedRuntime.make(
    Layer.mergeAll(opts.platform ?? platformLive, makeStarlinkLoggerLayer({ mode: "silent" })),
  );
  const platform = runtime.runSync(openPlatform);
  const hostScope = Effect.runSync(Scope.make());
  const shutdownSignal = Deferred.makeUnsafe<void>();
  const isShutdown = (): boolean => Deferred.isDoneUnsafe(shutdownSignal);

  let daemon: AgentHostDaemonHandle | null = null;
  /** 这份授权的那次运行已经结束，不能再用它重新开始。 */
  const finishedGrantHashRef = Effect.runSync(TxRef.make<string | null>(null));
  let snapshotPreparation: Promise<void> | null = null;

  const runOnce = (grant: string): Effect.Effect<void, unknown> =>
    Effect.scoped(
      Effect.gen(function* () {
        const grantSecret = makeSecret(grant, "launchGrant");
        yield* Effect.addFinalizer(() => Effect.sync(() => wipeSecret(grantSecret)));
        yield* Effect.tryPromise({
          try: () =>
            redeemLaunchGrant({
              ...opts,
              platform,
              launchGrant: unwrapSecret(grantSecret),
            }),
          catch: (err) => err,
        });
        if (isShutdown()) return;
        const identityEnded = yield* Deferred.make<void>();
        const grantHash = hashOf(unwrapSecret(grantSecret));
        const running = yield* Effect.acquireRelease(
          Effect.tryPromise({
            try: () =>
              startAgentHostDaemon({
                ...opts,
                onIdentityEnded: () => {
                  runtime.runFork(TxRef.set(finishedGrantHashRef, grantHash));
                  Deferred.doneUnsafe(identityEnded, Exit.void);
                },
              }),
            catch: (err) => err,
          }),
          (started) =>
            Effect.promise(async () => {
              if (daemon === started) daemon = null;
              await snapshotPreparation;
              await started.close();
            }),
        );
        daemon = running;
        if (isShutdown()) return;
        opts.onReady?.(running);
        yield* Effect.raceFirst(Deferred.await(identityEnded), Deferred.await(shutdownSignal));
      }),
    );

  const pollAndRunOnce: Effect.Effect<boolean, unknown> = Effect.gen(function* () {
    const grant = yield* Effect.tryPromise({
      try: () => opts.readLaunchGrant(),
      catch: (err) => err,
    });
    const finished = yield* TxRef.get(finishedGrantHashRef);
    if (grant !== null && hashOf(grant) !== finished) {
      yield* runOnce(grant).pipe(
        Effect.tapCause((cause) =>
          Effect.gen(function* () {
            if (Cause.hasInterruptsOnly(cause)) return;
            const err = Cause.squash(cause);
            const known = err instanceof ProtocolInvariantError;
            opts.onNotice?.({
              code: known ? err.code : "CLOUD_HOST_START_FAILED",
              message: err instanceof Error ? err.message : String(err),
            });
            // 被明确拒绝的授权不再重试，等待编排方给出新的。
            if (known && !err.retryable) {
              yield* TxRef.set(finishedGrantHashRef, hashOf(grant));
            }
          }),
        ),
      );
      return true;
    }
    return false;
  });

  const retrySchedule = exponentialBackoffSchedule({
    baseMs: retryIntervalMs,
    maxMs: retryIntervalMs,
  });

  const supervisorLoop: Effect.Effect<void> = Effect.raceFirst(
    Effect.forever(
      Effect.gen(function* () {
        const ran = yield* retryWhileWithSchedule(pollAndRunOnce, {
          schedule: retrySchedule,
          while: () => !isShutdown(),
        });
        if (!ran && !isShutdown()) {
          yield* Effect.sleep(`${retryIntervalMs} millis`);
        }
      }),
    ),
    Deferred.await(shutdownSignal),
  ).pipe(Effect.ignore);

  const loopFiber = runtime.runSync(Effect.forkIn(supervisorLoop, hostScope));

  const requireRunning = (): AgentHostDaemonHandle => {
    if (!daemon) throw new ProtocolInvariantError("HOST_NOT_READY", "Host is not running yet", true);
    return daemon;
  };

  return {
    current: () => daemon,
    drain: async () => requireRunning().drain(),
    prepareForSnapshot: async () => {
      const running = requireRunning();
      snapshotPreparation ??= running.prepareForSnapshot().finally(() => {
        snapshotPreparation = null;
      });
      return snapshotPreparation;
    },
    close: async () => {
      Deferred.doneUnsafe(shutdownSignal, Exit.void);
      await runtime.runPromise(Effect.ignore(Fiber.await(loopFiber)));
      await runtime.runPromise(Scope.close(hostScope, Exit.void));
      await runtime.dispose();
    },
  };
}
