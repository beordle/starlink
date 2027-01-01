/**
 * 按需转发隧道池的交错测试：多个互不相干的请求在任意时刻取用、放弃和归还同一条隧道。
 * 固定场景见 `tunnel-forward.test.ts` 的 VF1。
 */
import assert from "node:assert/strict";
import { test } from "node:test";

import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import type * as Fiber from "effect/Fiber";
import * as Scope from "effect/Scope";
import * as fc from "fast-check";

import { ProtocolInvariantError, asMonotonicMs } from "@starlink/gateway-contracts";
import {
  OnDemandForwardPool,
  TunnelBackoffController,
} from "@starlink/tunnel-forward";

import { pacingArbitrary, runInterleaved } from "./support/interleaving.ts";
import { checkProperty } from "./support/propertyCheck.ts";

const IDLE_MS = 60_000;

type DialPlan = "ok" | "refused" | "hangs";
type UserStep =
  | { readonly kind: "acquire"; readonly budgetMs: number }
  | { readonly kind: "cancel" | "release" | "break"; readonly pick: number }
  | { readonly kind: "shutdown" | "adopt" }
  | { readonly kind: "advance"; readonly ms: number };

const pick = fc.nat(7);
const userStep: fc.Arbitrary<UserStep> = fc.oneof(
  {
    weight: 5,
    arbitrary: fc.record({
      kind: fc.constant("acquire" as const),
      budgetMs: fc.constantFrom(200, 5_000, 30_000),
    }),
  },
  { weight: 2, arbitrary: fc.record({ kind: fc.constant("cancel" as const), pick }) },
  { weight: 3, arbitrary: fc.record({ kind: fc.constant("release" as const), pick }) },
  { weight: 1, arbitrary: fc.record({ kind: fc.constant("break" as const), pick }) },
  { weight: 1, arbitrary: fc.record({ kind: fc.constantFrom("shutdown" as const, "adopt" as const) }) },
  {
    weight: 3,
    arbitrary: fc.record({
      kind: fc.constant("advance" as const),
      ms: fc.constantFrom(1, 200, 5_000, IDLE_MS),
    }),
  },
);

interface Tunnel {
  readonly id: number;
}

test("隧道池属性：请求必在预算内有结果，无论隧道由哪一端建立，使用中的隧道不被关闭，闲置后全部释放", () =>
  checkProperty(
    fc.asyncProperty(
      fc.scheduler(),
      pacingArbitrary,
      fc.array(fc.constantFrom<DialPlan>("ok", "ok", "ok", "refused", "hangs"), {
        minLength: 1,
        maxLength: 5,
      }),
      fc.array(userStep, { minLength: 1, maxLength: 14, size: "max" }),
      (events, pacing, dials, steps) =>
        runInterleaved(events, pacing, (interleaving) =>
          Effect.gen(function* () {
            const { check } = interleaving;
            const open = new Set<number>();
            const broken = new Set<number>();
            /** 正在使用隧道的请求：关闭 `scope` 即归还。 */
            const leases = new Map<string, { readonly tunnel: Tunnel; readonly scope: Scope.Closeable }>();
            const waiting = new Map<string, Fiber.Fiber<unknown, unknown>>();
            const services = yield* Effect.context<never>();
            const start = Effect.runForkWith(services);
            let dialing = 0;
            let stopped = false;
            // 被放弃的拨号或隧道一旦开始收尾，新的拨号就可以开始；只有 fiber 会在收尾中途让出时两者才重叠。
            const teardownMayOverlap = pacing.maxOpsBeforeYield < 2048;

            const pool = new OnDemandForwardPool<Tunnel>({
              backoff: new TunnelBackoffController({ rng: () => 0.5 }),
              idleBaseMs: IDLE_MS,
              rng: () => 0.5,
              dial: (id) =>
                Effect.acquireRelease(
                  Effect.gen(function* () {
                    const outcome = dials[(id - 1) % dials.length]!;
                    dialing += 1;
                    check(dialing === 1 || teardownMayOverlap, "同一时刻只能有一次拨号");
                    if (outcome === "hangs") return yield* Effect.never;
                    yield* interleaving.arrival(`拨号 ${id} ${outcome}`);
                    if (outcome === "refused") {
                      return yield* Effect.fail(
                        new ProtocolInvariantError("FORWARD_DIAL_FAILED", "refused", true),
                      );
                    }
                  }).pipe(
                    Effect.ensuring(Effect.sync(() => (dialing -= 1))),
                    Effect.interruptible,
                    Effect.map((): Tunnel => {
                      open.add(id);
                      check(open.size === 1 || teardownMayOverlap, "最多保持一条隧道");
                      return { id };
                    }),
                  ),
                  () =>
                    Effect.sync(() => {
                      const inUse = [...leases.values()].some(({ tunnel }) => tunnel.id === id);
                      check(!inUse || broken.has(id) || stopped, `隧道 ${id} 仍在使用就被关闭`);
                      open.delete(id);
                    }),
                ),
            });

            const nth = <T>(map: Map<string, T>, index: number): [string, T] | undefined =>
              [...map][index % Math.max(1, map.size)];

            const acquire = (name: string, budgetMs: number): void => {
              const scope = Scope.makeUnsafe();
              const fiber = start(pool.acquireStream({ budgetMs }).pipe(Scope.provide(scope)));
              waiting.set(name, fiber);
              fiber.addObserver((exit) => {
                waiting.delete(name);
                if (Exit.isSuccess(exit)) leases.set(name, { tunnel: exit.value, scope });
                else start(Scope.close(scope, exit));
              });
            };

            interleaving.sequence(
              steps.map((step, i) => ({
                label: step.kind === "advance" ? `时间 +${step.ms}ms` : step.kind,
                run: () => {
                  switch (step.kind) {
                    case "acquire":
                      return acquire(`请求 ${i}`, step.budgetMs);
                    case "cancel":
                      return nth(waiting, step.pick)?.[1].interruptUnsafe();
                    case "release": {
                      const entry = nth(leases, step.pick);
                      if (!entry) return;
                      leases.delete(entry[0]);
                      return interleaving.fork(Scope.close(entry[1].scope, Exit.void));
                    }
                    case "break": {
                      const entry = nth(leases, step.pick);
                      if (!entry) return;
                      broken.add(entry[1].tunnel.id);
                      return interleaving.fork(pool.invalidateBrokenTunnel(entry[1].tunnel, asMonotonicMs(0)));
                    }
                    case "adopt": {
                      // 对端只在旧隧道已不可用时才主动建立，因此现有的那条允许被关掉。
                      for (const id of open) broken.add(id);
                      const tunnel = { id: 1_000 + i };
                      open.add(tunnel.id);
                      const release = Effect.sync(() => {
                        const inUse = [...leases.values()].some((lease) => lease.tunnel === tunnel);
                        check(!inUse || broken.has(tunnel.id) || stopped, "接管的隧道仍在使用就被关闭");
                        open.delete(tunnel.id);
                      });
                      return interleaving.fork(pool.adopt(tunnel, release));
                    }
                    case "shutdown":
                      stopped = true;
                      return interleaving.fork(pool.shutdown());
                    case "advance":
                      return interleaving.advanceClock(step.ms);
                  }
                },
              })),
            );

            yield* Effect.promise(async () => {
              await interleaving.drain();
              await interleaving.advanceClock(30_000);
              await interleaving.drain();
            });
            assert.deepEqual([...waiting.keys()], [], "预算用完之后仍有请求没有结果");

            for (const { scope } of leases.values()) interleaving.fork(Scope.close(scope, Exit.void));
            leases.clear();
            yield* Effect.promise(async () => {
              await interleaving.drain();
              await interleaving.advanceClock(IDLE_MS * 1.2);
              await interleaving.drain();
            });
            assert.deepEqual([...open], [], "闲置期满之后隧道没有关闭");
            const { activeStreams, pendingWaiters, dialInFlight } = pool.snapshot;
            assert.deepEqual(
              { activeStreams, pendingWaiters, dialInFlight },
              { activeStreams: 0, pendingWaiters: 0, dialInFlight: false },
            );
          }),
        ),
    ),
    300,
  ));
