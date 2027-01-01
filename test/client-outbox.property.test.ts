/**
 * 发件箱的交错测试：真实的 `AmgClientService`、supervisor 与磁盘上的 SQLite，加上一个会断线、会暂时拒绝的网关替身。
 * 无论提交、撤回、断网、答复丢失与重启 App 以何种先后发生，最终联网后每条指令都有唯一的下落。
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { test } from "node:test";

import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Random from "effect/Random";
import * as Ref from "effect/Ref";
import * as Scope from "effect/Scope";
import * as fc from "fast-check";

import {
  AmgClientService,
  NorthboundTransportDriver,
  nodeClientLocalLayer,
  type NorthboundRpcCallPayload,
  type ScopedNorthboundTransport,
} from "@starlink/gateway-client-runtime";
import type { ReportTransport } from "@starlink/gateway-client-runtime/connectionSupervisor";
import { ProtocolInvariantError, type MailboxCommand } from "@starlink/gateway-contracts";

import { pacingArbitrary, runInterleaved, type Interleaving } from "./support/interleaving.ts";
import { checkProperty } from "./support/propertyCheck.ts";

const AGENT = "ag-1";

const commandArbitrary: fc.Arbitrary<MailboxCommand> = fc
  .record({
    kind: fc.constantFrom("submit", "submit", "stop", "read"),
    conversationId: fc.constantFrom("cv-a", "cv-b"),
    run: fc.nat(2),
  })
  .map(({ kind, conversationId, run }): MailboxCommand => {
    const runId = `${conversationId}-r${run}`;
    switch (kind) {
      case "submit":
        return {
          kind: "turn.submit",
          conversationId,
          runId,
          userItemId: `u-${runId}`,
          assistantItemId: `a-${runId}`,
          promptText: runId,
          nowMs: 1,
        };
      case "stop":
        return { kind: "turn.interrupt", conversationId, runId, expectedRunAttemptId: null, nowMs: 1 };
      default:
        return { kind: "conversation.markRead", conversationId, readVisibleSeq: run, nowMs: 1 };
    }
  });

/** 期望的依赖关系按规范 §6.2 直接写出，不复用被测实现。 */
const mustFollow = (later: MailboxCommand, earlier: MailboxCommand): boolean =>
  later.conversationId === earlier.conversationId &&
  (later.kind === "turn.interrupt"
    ? earlier.kind === "turn.submit" && earlier.runId === later.runId
    : earlier.kind !== "turn.interrupt");

interface Socket {
  alive: boolean;
  readonly died: Deferred.Deferred<void>;
  readonly report: ReportTransport;
}

/**
 * 按 `clientCommandId` 去重的网关；每条连接的上行与下行各自保序。断线后在途的下行帧都丢失，
 * 上行帧则滞留在路上，由 `deliverStragglers` 决定何时到达：客户端可能早已换了连接。
 */
const makeGateway = (interleaving: Interleaving, refusals: readonly boolean[]) => {
  /** 登记先后即插入先后。 */
  const ledger = new Map<string, "pending" | "committed" | "cancelled">();
  const sockets: Socket[] = [];
  /** 断线时仍在路上的请求，按发出先后。 */
  const stragglers: (() => void)[] = [];
  let reachable = false;
  let dials = 0;
  let submissions = 0;

  const submit = (id: string): unknown => {
    const known = ledger.get(id);
    if (known === "pending") return { delivery: "accepted_by_mailbox" };
    if (known) return { delivery: "already_settled_tombstone", outcome: known };
    if (refusals[submissions++]) throw new ProtocolInvariantError("BUSY", "later", true);
    // 一半留在信箱里可以撤回，一半立即执行。
    const status = Number(id.slice(1)) % 2 === 0 ? "pending" : "committed";
    ledger.set(id, status);
    return { delivery: status === "pending" ? "accepted_by_mailbox" : "committed" };
  };
  const cancel = (id: string): unknown => {
    if (ledger.get(id) !== "pending") return { cancelled: false };
    ledger.set(id, "cancelled");
    return { cancelled: true };
  };
  const answer = (req: NorthboundRpcCallPayload): unknown => {
    switch (req.method) {
      case "command.submit":
        return submit(req.params.clientCommandId);
      case "mailbox.cancel":
        return cancel(req.params.clientCommandId);
      case "ping":
        return {};
      default:
        throw new Error(`未预期的 RPC ${req.method}`);
    }
  };

  const kill = (socket: Socket): void => {
    if (!socket.alive) return;
    socket.alive = false;
    Deferred.doneUnsafe(socket.died, Effect.void);
    socket.report("closed");
  };

  const connect = (
    _onPush: unknown,
    report: ReportTransport,
  ): Effect.Effect<ScopedNorthboundTransport, ProtocolInvariantError, Scope.Scope> =>
    Effect.gen(function* () {
      const id = ++dials;
      yield* interleaving.arrival(`拨号 ${id}`);
      if (!reachable) {
        return yield* Effect.fail(new ProtocolInvariantError("WS_UPGRADE_FAILED", "offline", true));
      }
      const socket: Socket = { alive: true, died: Deferred.makeUnsafe<void>(), report };
      yield* Effect.acquireRelease(
        Effect.sync(() => sockets.push(socket)),
        () => Effect.sync(() => kill(socket)),
      );
      const channel = (direction: string, onDead: (frame: () => void) => void) => {
        const queue: (() => void)[] = [];
        return (label: string, run: () => void): void => {
          queue.push(run);
          interleaving.event(`${direction} ${id} ${label}`, () => {
            const next = queue.shift()!;
            if (socket.alive) next();
            else onDead(next);
          });
        };
      };
      const uplink = channel("上行", (frame) => stragglers.push(frame));
      const downlink = channel("下行", () => {});
      const closed = Effect.fail(new ProtocolInvariantError("NORTHBOUND_WS_CLOSED", "dropped", true));
      const rpc = (req: NorthboundRpcCallPayload) =>
        Effect.suspend(() => {
          if (!socket.alive) return closed;
          const reply = Deferred.makeUnsafe<
            { readonly result: unknown; readonly serverNowMs: number },
            ProtocolInvariantError
          >();
          uplink(req.method, () => {
            const exit = Effect.runSyncExit(
              Effect.try({ try: () => answer(req), catch: (e) => e as ProtocolInvariantError }),
            );
            downlink(req.method, () =>
              Deferred.doneUnsafe(reply, Exit.map(exit, (result) => ({ result, serverNowMs: 1 }))),
            );
          });
          return Effect.raceFirst(
            Deferred.await(reply),
            Effect.andThen(Deferred.await(socket.died), closed),
          );
        });
      return {
        socketId: `s${id}`,
        isAlive: () => socket.alive,
        lastFrameAtMs: yield* Ref.make(0),
        ping: Effect.asVoid(rpc({ method: "ping" })),
        rpc: rpc as ScopedNorthboundTransport["rpc"],
      };
    });

  return {
    ledger,
    connect,
    dropAll: () => sockets.forEach(kill),
    deliverStragglers: () => stragglers.splice(0).forEach((deliver) => deliver()),
    setReachable: (next: boolean) => {
      reachable = next;
      if (!next) sockets.forEach(kill);
    },
  };
};

type UserStep =
  | { readonly kind: "submit"; readonly command: MailboxCommand }
  | { readonly kind: "withdraw"; readonly pick: number }
  | { readonly kind: "online" | "offline" | "drop" | "straggle" | "resume" | "restart" | "wait" };

const only = <K extends string>(kind: K) => fc.constant({ kind });
const userStep: fc.Arbitrary<UserStep> = fc.oneof(
  {
    weight: 10,
    arbitrary: fc.record({ kind: fc.constant("submit" as const), command: commandArbitrary }),
  },
  { weight: 3, arbitrary: fc.record({ kind: fc.constant("withdraw" as const), pick: fc.nat(9) }) },
  { weight: 3, arbitrary: only("online") },
  { weight: 1, arbitrary: only("offline") },
  { weight: 2, arbitrary: only("drop") },
  { weight: 1, arbitrary: only("straggle") },
  { weight: 2, arbitrary: only("resume") },
  { weight: 1, arbitrary: only("restart") },
  { weight: 2, arbitrary: only("wait") },
);

const startApp = (gateway: ReturnType<typeof makeGateway>, dbDir: string) =>
  Effect.gen(function* () {
    const scope = yield* Scope.make();
    const context = yield* Layer.build(
      AmgClientService.makeLayer({ accountId: "acc-1", deviceId: "dev-1", dbDir }).pipe(
        Layer.provide(
          Layer.succeed(
            NorthboundTransportDriver,
            NorthboundTransportDriver.of({ connect: gateway.connect }),
          ),
        ),
        Layer.provide(nodeClientLocalLayer),
      ),
    ).pipe(Scope.provide(scope), Random.withSeed(0));
    return { scope, client: yield* Effect.provide(AmgClientService, context) };
  });

test("发件箱属性：断网、丢答复、请求迟到、撤回与重启任意交错，联网后每条指令恰有一个下落且不越序", () =>
  checkProperty(
    fc.asyncProperty(
      fc.scheduler(),
      pacingArbitrary,
      fc.array(userStep, { minLength: 1, maxLength: 16, size: "max" }),
      fc.array(fc.boolean(), { maxLength: 6 }),
      async (events, pacing, steps, refusals) => {
        const dbDir = fs.mkdtempSync(path.join(os.tmpdir(), "outbox-"));
        try {
          await runInterleaved(events, pacing, (interleaving) =>
            Effect.gen(function* () {
              const { check } = interleaving;
              // 墙钟从 0 开始会被当作“没有时间证据”。
              yield* Effect.promise(() => interleaving.advanceClock(1_000));
              const gateway = makeGateway(interleaving, refusals);
              const services = yield* Effect.context<never>();
              const run = Effect.runPromiseWith(services);
              let app = yield* startApp(gateway, dbDir);

              const submitted: MailboxCommand[] = [];
              const receipts = new Map<number, string>();
              const withdrawn = new Set<number>();
              let restarted = false;

              const request = <A>(
                effect: Effect.Effect<A, ProtocolInvariantError>,
                done: (exit: Exit.Exit<A, ProtocolInvariantError>) => void,
              ) =>
                interleaving.fork(
                  Effect.exit(effect).pipe(
                    Effect.map((exit) => {
                      check(!Exit.hasDies(exit), `未预期的缺陷：${String(exit)}`);
                      done(exit);
                    }),
                  ),
                );

              interleaving.sequence(
                steps.map((step) => ({
                  label: step.kind,
                  run: async () => {
                    const { client } = app;
                    switch (step.kind) {
                      case "submit": {
                        const i = submitted.push(step.command) - 1;
                        return request(
                          client.submitMailboxCommand({
                            agentId: AGENT,
                            clientCommandId: `c${i}`,
                            command: step.command,
                          }),
                          (exit) => {
                            check(Exit.isSuccess(exit), `c${i} 不应被拒绝：${String(exit)}`);
                            if (Exit.isSuccess(exit)) receipts.set(i, exit.value.delivery);
                            if (Exit.isSuccess(exit) && exit.value.delivery === "committed") {
                              check(gateway.ledger.has(`c${i}`), `c${i} 从未到达却答复已执行`);
                            }
                          },
                        );
                      }
                      case "withdraw": {
                        const i = step.pick;
                        if (i >= submitted.length) return;
                        return request(client.cancelPendingMailbox(AGENT, `c${i}`), (exit) => {
                          if (Exit.isSuccess(exit) && exit.value) withdrawn.add(i);
                        });
                      }
                      case "online":
                        return gateway.setReachable(true);
                      case "offline":
                        return gateway.setReachable(false);
                      case "drop":
                        return gateway.dropAll();
                      case "straggle":
                        return gateway.deliverStragglers();
                      case "resume":
                        return request(client.resumeForeground, () => {});
                      case "wait":
                        return interleaving.advanceClock(600);
                      case "restart":
                        restarted = true;
                        await run(Scope.close(app.scope, Exit.void));
                        app = await run(startApp(gateway, dbDir));
                        return;
                    }
                  },
                })),
              );

              yield* Effect.promise(async () => {
                await interleaving.drain();
                gateway.setReachable(true);
                request(app.client.connect, () => {});
                await interleaving.drain();
                // 每次暂时拒绝最多再等一轮重试。
                for (let i = 0; i <= refusals.length; i++) {
                  await interleaving.advanceClock(30_000);
                  await interleaving.drain();
                }
                // 最不利的情形：滞留的请求在一切都有了结果之后才到达。
                gateway.deliverStragglers();
                await interleaving.drain();
              });

              const left = new Map(
                app.client
                  .getSnapshotSync()
                  .outbox.map((e) => [e.clientCommandId, `${e.status}:${e.rejection?.code}`]),
              );
              const arrival = [...gateway.ledger.keys()];
              submitted.forEach((command, i) => {
                const id = `c${i}`;
                assert.ok(receipts.has(i), `${id} 的提交者没有得到答复`);
                const status = gateway.ledger.get(id);
                if (withdrawn.has(i)) {
                  assert.ok(!status || status === "cancelled", `${id} 已答复撤回，却仍被执行`);
                  assert.ok(!left.has(id));
                } else if (left.has(id)) {
                  // 只有重启前没来得及发出的停止会作废，而且要留下提示。
                  assert.equal(left.get(id), "rejected:MAILBOX_COMMAND_TTL_EXPIRED");
                  assert.ok(restarted && command.kind === "turn.interrupt" && !status, id);
                } else {
                  assert.ok(status, `${id} 丢失了`);
                }
                submitted.slice(0, i).forEach((earlier, j) => {
                  if (status && gateway.ledger.has(`c${j}`) && mustFollow(command, earlier)) {
                    assert.ok(arrival.indexOf(`c${j}`) < arrival.indexOf(id), `${id} 越过了 c${j}`);
                  }
                });
              });
              yield* Scope.close(app.scope, Exit.void);
            }),
          );
        } finally {
          fs.rmSync(dbDir, { recursive: true, force: true });
        }
      },
    ),
    200,
  ));
