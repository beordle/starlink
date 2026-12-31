/**
 * 连接 supervisor 的确定性测试（规范 §7.3）：真实业务代码 + `TestClock`，不等待真实时间。
 */
import assert from "node:assert/strict";
import * as http from "node:http";
import type { AddressInfo } from "node:net";
import { test } from "node:test";

import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import type * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";

import { makeConnectionSupervisor } from "@starlink/gateway-client-runtime/connectionSupervisor";
import {
  AmgClientService,
  NorthboundTransportDriver,
  makeLiveWebSocketDriverLayer,
  type ScopedNorthboundTransport,
} from "@starlink/gateway-client-runtime";
import { ProtocolInvariantError } from "@starlink/gateway-contracts";

interface FakeSocket {
  readonly id: number;
  readonly isAlive: () => boolean;
  readonly ping: Effect.Effect<void, ProtocolInvariantError>;
  readonly drop: () => void;
}

function fakeDialer(
  onDial: (id: number) => Effect.Effect<void, ProtocolInvariantError> = () => Effect.void,
  ping: Effect.Effect<void, ProtocolInvariantError> = Effect.void,
) {
  const sockets: FakeSocket[] = [];
  let dials = 0;
  const dial: Effect.Effect<FakeSocket, ProtocolInvariantError, Scope.Scope> = Effect.gen(
    function* () {
      const id = ++dials;
      yield* onDial(id);
      let alive = true;
      const drop = () => {
        alive = false;
      };
      const socket: FakeSocket = { id, isAlive: () => alive, ping, drop };
      yield* Effect.acquireRelease(
        Effect.sync(() => sockets.push(socket)),
        () => Effect.sync(drop),
      );
      return socket;
    },
  );
  return { dial, sockets, dialCount: () => dials };
}

const runWithTestClock = <A, E>(effect: Effect.Effect<A, E, Scope.Scope>): Promise<A> =>
  Effect.runPromise(Effect.scoped(effect).pipe(Effect.provide(TestClock.layer())));

test("supervisor: 并发请求共用一次拨号，断线后换代并只通知一次", () =>
  runWithTestClock(
    Effect.gen(function* () {
      const dialer = fakeDialer(() => Effect.sleep("20 millis"));
      let replaced = 0;
      const supervisor = yield* makeConnectionSupervisor({
        dial: dialer.dial,
        onStateChange: () => {},
        onReplaced: () => {
          replaced += 1;
        },
      });
      const acquireTen = Effect.all(
        Array.from({ length: 10 }, () => supervisor.acquire),
        { concurrency: "unbounded" },
      );

      const first = yield* Effect.forkChild(acquireTen);
      yield* TestClock.adjust("20 millis");
      assert.deepEqual(new Set((yield* Fiber.join(first)).map((s) => s.id)), new Set([1]));
      assert.equal(replaced, 0);

      dialer.sockets[0]!.drop();
      const second = yield* Effect.forkChild(acquireTen);
      yield* TestClock.adjust("20 millis");
      assert.deepEqual(new Set((yield* Fiber.join(second)).map((s) => s.id)), new Set([2]));
      assert.equal(replaced, 1);
      assert.equal(supervisor.state().generation, 2);
    }),
  ));

test("supervisor: 拨号失败或超时后回到 disconnected，下一次请求可以成功", () =>
  runWithTestClock(
    Effect.gen(function* () {
      const dialer = fakeDialer((id) =>
        id === 1
          ? Effect.fail(new ProtocolInvariantError("WS_UPGRADE_FAILED", "refused", true))
          : id === 2
            ? Effect.never
            : Effect.void,
      );
      const supervisor = yield* makeConnectionSupervisor({
        dial: dialer.dial,
        onStateChange: () => {},
        onReplaced: () => {},
      });
      assert.equal((yield* Effect.flip(supervisor.acquire)).code, "WS_UPGRADE_FAILED");
      assert.equal(supervisor.state().phase, "disconnected");

      const hung = yield* Effect.forkChild(Effect.flip(supervisor.acquire));
      yield* TestClock.adjust("10 seconds");
      assert.equal((yield* Fiber.join(hung)).code, "NORTHBOUND_DIAL_TIMEOUT");

      assert.equal((yield* supervisor.acquire).id, 3);
      assert.equal(supervisor.state().phase, "connected");
    }),
  ));

test("supervisor: 竞速拨号失败时保留现有连接，且竞速期间普通请求不排队", () =>
  runWithTestClock(
    Effect.gen(function* () {
      const dialer = fakeDialer(
        (id) =>
          id === 1
            ? Effect.void
            : Effect.sleep("50 millis").pipe(
                Effect.andThen(
                  Effect.fail(new ProtocolInvariantError("WS_UPGRADE_FAILED", "refused", true)),
                ),
              ),
        Effect.never,
      );
      const supervisor = yield* makeConnectionSupervisor({
        dial: dialer.dial,
        onStateChange: () => {},
        onReplaced: () => {},
      });
      yield* supervisor.acquire;
      const race = yield* Effect.forkChild(Effect.flip(supervisor.resumeForeground));
      yield* TestClock.adjust("150 millis");
      assert.equal(supervisor.state().phase, "racing_replacement");
      assert.equal((yield* supervisor.acquire).id, 1);
      yield* TestClock.adjust("50 millis");
      assert.equal((yield* Fiber.join(race)).code, "WS_UPGRADE_FAILED");
      assert.equal(supervisor.state().phase, "connected");
      assert.equal(dialer.sockets[0]!.isAlive(), true);
    }),
  ));

test("supervisor: 竞速期间旧连接断开、拨号又失败时，如实回到 disconnected", () =>
  runWithTestClock(
    Effect.gen(function* () {
      const dialer = fakeDialer((id) => (id === 1 ? Effect.void : Effect.never), Effect.never);
      const supervisor = yield* makeConnectionSupervisor({
        dial: dialer.dial,
        onStateChange: () => {},
        onReplaced: () => {},
      });
      yield* supervisor.acquire;
      const race = yield* Effect.forkChild(Effect.flip(supervisor.resumeForeground));
      yield* TestClock.adjust("150 millis");
      dialer.sockets[0]!.drop();
      yield* TestClock.adjust("10 seconds");
      assert.equal((yield* Fiber.join(race)).code, "NORTHBOUND_DIAL_TIMEOUT");
      assert.deepEqual(supervisor.state(), { phase: "disconnected", generation: 0, transport: null });
    }),
  ));

test("supervisor: 关闭时等待中的请求立即失败，连接被释放", async () => {
  const dialer = fakeDialer((id) => (id === 1 ? Effect.void : Effect.never));
  const pending = await Effect.runPromise(
    Effect.gen(function* () {
      const fiber = yield* Effect.scoped(
        Effect.gen(function* () {
          const supervisor = yield* makeConnectionSupervisor({
            dial: dialer.dial,
            onStateChange: () => {},
            onReplaced: () => {},
          });
          yield* supervisor.acquire;
          dialer.sockets[0]!.drop();
          const waiting = yield* Effect.forkDetach(Effect.flip(supervisor.acquire));
          yield* Effect.yieldNow;
          return waiting;
        }),
      );
      return yield* Fiber.join(fiber);
    }),
  );
  assert.equal(pending.code, "CLIENT_CLOSED");
  assert.ok(dialer.sockets.every((s) => !s.isAlive()));
});

test("B11 回归：同步途中连接断开且同时亮屏恢复，两者都能完成", async () => {
  let dials = 0;
  const firstRequestSent = Deferred.makeUnsafe<void>();
  const dropFirst = Deferred.makeUnsafe<void>();
  const driver = Layer.succeed(
    NorthboundTransportDriver,
    NorthboundTransportDriver.of({
      connect: () =>
        Effect.gen(function* () {
          const id = ++dials;
          let alive = true;
          const lastFrameAtMs = yield* Ref.make(0);
          const rpc = (req: { readonly method: string }) =>
            Effect.gen(function* () {
              if (id === 1 && req.method === "sync.getDifference") {
                yield* Deferred.succeed(firstRequestSent, undefined);
                yield* Deferred.await(dropFirst);
                alive = false;
                return yield* Effect.fail(
                  new ProtocolInvariantError("NORTHBOUND_WS_CLOSED", "dropped", true),
                );
              }
              return {
                serverNowMs: 1,
                result: {
                  kind: "delta",
                  agentId: "ag-1",
                  eventLogId: "log-1",
                  fromPts: 0,
                  toPts: 0,
                  hasMore: false,
                  batches: [],
                },
              };
            });
          const transport: ScopedNorthboundTransport = {
            socketId: `s${id}`,
            isAlive: () => alive,
            lastFrameAtMs,
            ping: Effect.void,
            rpc: rpc as ScopedNorthboundTransport["rpc"],
          };
          return transport;
        }),
    }),
  );
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const client = yield* AmgClientService;
        yield* client.connect;
        client.kernel.db
          .prepare(
            "INSERT INTO local_agent_cursors (agent_id, event_log_id, last_pts, agent_online) VALUES ('ag-1', 'log-1', 0, 1)",
          )
          .run();
        const sync = yield* Effect.forkChild(client.syncAgent("ag-1"));
        yield* Deferred.await(firstRequestSent);
        yield* Deferred.succeed(dropFirst, undefined);
        const resume = yield* Effect.forkChild(client.resumeForeground);
        yield* Fiber.join(resume);
        yield* Fiber.join(sync);
        assert.equal(client.getSnapshotSync().connectionPhase, "connected");
        assert.equal(dials, 2);
      }).pipe(
        Effect.provide(
          AmgClientService.makeLayer({ accountId: "acc-1", deviceId: "dev-1" }).pipe(
            Layer.provide(driver),
          ),
        ),
      ),
    ),
  );
});

test("真实驱动：升级握手迟迟没有应答时，拨号按时失败，套接字随之释放", async () => {
  const upgradeReceived = Deferred.makeUnsafe<void>();
  const socketClosed = Deferred.makeUnsafe<void>();
  const server = http.createServer((_req, res) => {
    res.end(JSON.stringify({ ticket: "t", accountId: "acc-1", authorizationTtlMs: 600_000 }));
  });
  server.on("upgrade", (_req, socket) => {
    socket.on("error", () => {});
    socket.on("end", () => {
      socket.destroy();
      Deferred.doneUnsafe(socketClosed, Effect.void);
    });
    socket.resume();
    Deferred.doneUnsafe(upgradeReceived, Effect.void);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  try {
    await runWithTestClock(
      Effect.gen(function* () {
        const client = yield* AmgClientService;
        const connecting = yield* Effect.forkChild(Effect.flip(client.connect));
        yield* Deferred.await(upgradeReceived);
        yield* TestClock.adjust("10 seconds");
        assert.equal((yield* Fiber.join(connecting)).code, "NORTHBOUND_DIAL_TIMEOUT");
        assert.equal(client.getSnapshotSync().connectionPhase, "disconnected");
        yield* Deferred.await(socketClosed);
      }).pipe(
        Effect.provide(
          AmgClientService.makeLayer({ accountId: "acc-1", deviceId: "dev-1" }).pipe(
            Layer.provide(
              makeLiveWebSocketDriverLayer({
                gatewayHttpBaseUrl: `http://127.0.0.1:${port}`,
                gatewayWsBaseUrl: `ws://127.0.0.1:${port}`,
                accessToken: async () => "token",
                accountId: "acc-1",
                deviceId: "dev-1",
                platform: "ios",
              }),
            ),
          ),
        ),
      ),
    );
  } finally {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
});
