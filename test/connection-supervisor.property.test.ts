/**
 * 连接 supervisor 的交错测试（规范 §7.3）：拨号、探测、断线、超时与关闭以任意先后发生时，不变量始终成立。
 * 固定场景的行为测试见 `connection-supervisor.test.ts`。
 */
import assert from "node:assert/strict";
import { test } from "node:test";

import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Scope from "effect/Scope";
import * as fc from "fast-check";

import {
  makeConnectionSupervisor,
  type ConnectionSupervisor,
} from "@starlink/gateway-client-runtime/connectionSupervisor";
import { ProtocolInvariantError } from "@starlink/gateway-contracts";

import { runInterleaved, pacingArbitrary, type Interleaving } from "./support/interleaving.ts";
import { checkProperty } from "./support/propertyCheck.ts";

type DialPlan = "ok" | "refused" | "hangs";
type PingPlan = "pong" | "silent";
type UserStep =
  | { readonly kind: "acquire" | "resume" | "drop" | "close" }
  | { readonly kind: "advance"; readonly ms: number };

interface World {
  readonly dials: readonly DialPlan[];
  readonly pings: readonly PingPlan[];
  /** 释放连接需要等待外部事件，而不是当场完成。 */
  readonly slowRelease: boolean;
}

interface Socket {
  readonly id: number;
  readonly isAlive: () => boolean;
  readonly ping: Effect.Effect<void, ProtocolInvariantError>;
}

const userStep: fc.Arbitrary<UserStep> = fc.oneof(
  { weight: 4, arbitrary: fc.constant({ kind: "acquire" as const }) },
  { weight: 4, arbitrary: fc.constant({ kind: "resume" as const }) },
  { weight: 4, arbitrary: fc.constant({ kind: "drop" as const }) },
  { weight: 1, arbitrary: fc.constant({ kind: "close" as const }) },
  {
    weight: 3,
    // 竞速阈值与拨号上限的两侧。
    arbitrary: fc.constantFrom(1, 149, 150, 9_999, 10_000).map((ms) => ({
      kind: "advance" as const,
      ms,
    })),
  },
);

const world: fc.Arbitrary<World> = fc.record({
  dials: fc.array(fc.constantFrom<DialPlan>("ok", "ok", "ok", "refused", "hangs"), {
    minLength: 1,
    maxLength: 6,
  }),
  pings: fc.array(fc.constantFrom<PingPlan>("pong", "silent"), { minLength: 1, maxLength: 4 }),
  slowRelease: fc.boolean(),
});

/** 模拟网络：记录每条连接从建立到释放的过程，并在违反独占时立即报错。 */
const makeNetwork = (interleaving: Interleaving, plan: World) => {
  const { check } = interleaving;
  const open = new Map<number, { alive: boolean; readonly died: Deferred.Deferred<void> }>();
  let dials = 0;
  let dialing = 0;
  let pings = 0;

  const dial: Effect.Effect<Socket, ProtocolInvariantError, Scope.Scope> = Effect.gen(function* () {
    const id = ++dials;
    const outcome = plan.dials[(id - 1) % plan.dials.length]!;
    check(dialing === 0, "同一时刻只能有一次拨号");
    dialing += 1;
    yield* (outcome === "hangs" ? Effect.never : interleaving.arrival(`拨号 ${id} ${outcome}`)).pipe(
      Effect.ensuring(Effect.sync(() => (dialing -= 1))),
    );
    if (outcome === "refused") {
      return yield* Effect.fail(new ProtocolInvariantError("WS_UPGRADE_FAILED", "refused", true));
    }
    const state = { alive: true, died: Deferred.makeUnsafe<void>() };
    yield* Effect.acquireRelease(
      Effect.sync(() => {
        open.set(id, state);
        check(open.size <= 2, "最多只有当前连接与一条替换连接");
      }),
      () =>
        Effect.gen(function* () {
          kill(id);
          if (plan.slowRelease) yield* interleaving.arrival(`释放 ${id}`);
          open.delete(id);
        }),
    );
    return {
      id,
      isAlive: () => state.alive,
      ping: Effect.suspend(() => {
        const answer = plan.pings[pings++ % plan.pings.length]!;
        return Effect.raceFirst(
          answer === "pong" ? interleaving.arrival(`PONG ${id}`) : Effect.never,
          Deferred.await(state.died).pipe(
            Effect.andThen(
              Effect.fail(new ProtocolInvariantError("NORTHBOUND_WS_CLOSED", "dropped", true)),
            ),
          ),
        );
      }),
    };
  });

  const kill = (id: number): void => {
    const state = open.get(id);
    if (!state?.alive) return;
    state.alive = false;
    Deferred.doneUnsafe(state.died, Effect.void);
  };

  return {
    dial,
    kill,
    openIds: () => [...open.keys()],
    aliveIds: () => [...open].filter(([, s]) => s.alive).map(([id]) => id),
    dialCount: () => dials,
  };
};

test("supervisor 属性：任意交错下请求都有结果，连接不泄漏，状态如实", () =>
  checkProperty(
    fc.asyncProperty(
      fc.scheduler(),
      pacingArbitrary,
      world,
      fc.array(userStep, { minLength: 1, maxLength: 12, size: "max" }),
      (events, pacing, plan, steps) =>
        runInterleaved(events, pacing, (interleaving) =>
          Effect.gen(function* () {
            const { check } = interleaving;
            const network = makeNetwork(interleaving, plan);
            const scope = yield* Scope.make();
            let closed = false;
            let released = false;
            let replaced = 0;
            let lastGeneration = 0;
            const pending = new Set<string>();

            const supervisor: ConnectionSupervisor<Socket> = yield* makeConnectionSupervisor({
              dial: network.dial,
              onStateChange: () => {
                check(!released, "关闭完成之后不再发布状态");
                const { phase, generation, transport } = supervisor.state();
                check(generation > 0 === (transport !== null), "有连接才有代次");
                if (phase === "connected") {
                  check(transport?.isAlive() === true, "不得把已断开的连接发布为 connected");
                }
                if (generation > 0) {
                  check(generation >= lastGeneration, "代次只增不减");
                  lastGeneration = generation;
                }
              },
              onReplaced: () => {
                replaced += 1;
              },
            }).pipe(Scope.provide(scope));

            let requests = 0;
            const request = <A>(
              kind: string,
              effect: Effect.Effect<A, ProtocolInvariantError>,
              socketIdOf: (value: A) => number | null,
            ): void => {
              const name = `${kind}#${++requests}`;
              const alreadyDead = new Set(
                Array.from({ length: network.dialCount() }, (_, i) => i + 1).filter(
                  (id) => network.openIds().includes(id) && !network.aliveIds().includes(id),
                ),
              );
              const submittedAfterClose = released;
              pending.add(name);
              interleaving.fork(
                Effect.exit(effect).pipe(
                  Effect.map((exit) => {
                    pending.delete(name);
                    if (Exit.isSuccess(exit)) {
                      check(!submittedAfterClose, `${name}：关闭之后的请求不能成功`);
                      const id = socketIdOf(exit.value);
                      check(id === null || !alreadyDead.has(id), `${name} 拿到了早已断开的连接`);
                    }
                  }),
                ),
              );
            };
            const close = (): void => {
              if (closed) return;
              closed = true;
              interleaving.fork(
                Scope.close(scope, Exit.void).pipe(
                  Effect.andThen(Effect.sync(() => (released = true))),
                ),
              );
            };

            interleaving.sequence(
              steps.map((step) => ({
                label: step.kind === "advance" ? `时间 +${step.ms}ms` : step.kind,
                run: () => {
                  switch (step.kind) {
                    case "acquire":
                      return request("acquire", supervisor.acquire, (socket) => socket.id);
                    case "resume":
                      return request("resume", supervisor.resumeForeground, () => null);
                    case "drop":
                      return network.aliveIds().forEach(network.kill);
                    case "advance":
                      return interleaving.advanceClock(step.ms);
                    case "close":
                      return close();
                  }
                },
              })),
            );
            yield* Effect.promise(async () => {
              await interleaving.drain();
              // 剩下的请求只可能在等拨号超时；每条最多占用一次拨号上限。
              for (let i = 0; i <= requests; i++) {
                await interleaving.advanceClock(10_000);
                await interleaving.drain();
              }
            });

            assert.deepEqual([...pending], [], "所有请求都必须得到结果");
            const { phase, transport } = supervisor.state();
            if (!closed) {
              assert.ok(phase === "connected" || phase === "disconnected", `停在了 ${phase}`);
              assert.equal(phase === "connected", transport !== null);
              // 刚换上就断开的连接不会被发布，但换代确实发生过，所以通知次数可以更多。
              assert.ok(replaced >= lastGeneration - 1, "已发布的每次换代都要通知");
              assert.ok(replaced <= Math.max(0, network.dialCount() - 1), "没有换代就不通知");
            }
            assert.deepEqual(
              network.openIds(),
              transport === null ? [] : [transport.id],
              "只有当前连接可以保持打开",
            );

            close();
            yield* Effect.promise(() => interleaving.drain());
            assert.ok(released, "关闭必须能够完成");
            assert.deepEqual(network.openIds(), [], "关闭之后所有连接都已释放");
          }),
        ),
    ),
    400,
  ));
