/**
 * 连接 supervisor 的确定性测试（规范 §7.3）：真实业务代码 + `TestClock`，不等待真实时间。
 */
import assert from "node:assert/strict";
import * as http from "node:http";
import type { AddressInfo } from "node:net";
import { test } from "node:test";

import * as Deferred from "effect/Deferred";
import type * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import type * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";
import { WebSocketServer } from "ws";

import {
  makeConnectionSupervisor,
  type ReportTransport,
} from "@starlink/gateway-client-runtime/connectionSupervisor";
import {
  AmgClientService,
  NorthboundTransportDriver,
  createAmgMobileWebSdk,
  makeLiveWebSocketDriverLayer,
  nodeClientLocalLayer,
  type ScopedNorthboundTransport,
} from "@starlink/gateway-client-runtime";
import { ProtocolInvariantError } from "@starlink/gateway-contracts";
import { platformLive } from "@starlink/platform";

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
  const dial = (
    report: ReportTransport,
  ): Effect.Effect<FakeSocket, ProtocolInvariantError, Scope.Scope> =>
    Effect.gen(function* () {
      const id = ++dials;
      yield* onDial(id);
      let alive = true;
      const drop = () => {
        alive = false;
        report("closed");
      };
      const socket: FakeSocket = { id, isAlive: () => alive, ping, drop };
      yield* Effect.acquireRelease(
        Effect.sync(() => sockets.push(socket)),
        () => Effect.sync(drop),
      );
      return socket;
    });
  return { dial, sockets, dialCount: () => dials };
}

/**
 * 前进虚拟时间。`TestClock.adjust` 只等待由它唤醒的 fiber，而断线等外部事件是同步触发的，
 * 所以先让它们引出的 fiber 停下来，时间才不会越过尚未登记的定时器。
 */
const advance = (duration: Duration.Input): Effect.Effect<void> =>
  Effect.promise(async () => {
    for (let turn = 0; turn < 5; turn++) await new Promise((resolve) => setImmediate(resolve));
  }).pipe(Effect.andThen(TestClock.adjust(duration)));

const runWithTestClock = <A, E>(effect: Effect.Effect<A, E, Scope.Scope>): Promise<A> =>
  Effect.runPromise(Effect.scoped(effect).pipe(Effect.provide(TestClock.layer())));

test("supervisor: 并发请求共用一次拨号，断线后换代并只通知一次", () =>
  runWithTestClock(
    Effect.gen(function* () {
      const dialer = fakeDialer(() => Effect.sleep("20 millis"));
      let installed = 0;
      const supervisor = yield* makeConnectionSupervisor({
        dial: dialer.dial,
        onStateChange: () => {},
        onInstalled: () => {
          installed += 1;
        },
      });
      const acquireTen = Effect.all(
        Array.from({ length: 10 }, () => supervisor.acquire),
        { concurrency: "unbounded" },
      );

      const first = yield* Effect.forkChild(acquireTen);
      yield* advance("20 millis");
      assert.deepEqual(new Set((yield* Fiber.join(first)).map((s) => s.id)), new Set([1]));
      assert.equal(installed, 1);

      dialer.sockets[0]!.drop();
      const second = yield* Effect.forkChild(acquireTen);
      yield* advance("20 millis");
      assert.deepEqual(new Set((yield* Fiber.join(second)).map((s) => s.id)), new Set([2]));
      assert.equal(installed, 2);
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
        onInstalled: () => {},
      });
      assert.equal((yield* Effect.flip(supervisor.acquire)).code, "WS_UPGRADE_FAILED");
      assert.equal(supervisor.state().phase, "disconnected");

      const hung = yield* Effect.forkChild(Effect.flip(supervisor.acquire));
      yield* advance("10 seconds");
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
        onInstalled: () => {},
      });
      yield* supervisor.acquire;
      const race = yield* Effect.forkChild(Effect.flip(supervisor.resumeForeground));
      yield* advance("150 millis");
      assert.equal(supervisor.state().phase, "racing_replacement");
      assert.equal((yield* supervisor.acquire).id, 1);
      yield* advance("50 millis");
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
        onInstalled: () => {},
      });
      yield* supervisor.acquire;
      const race = yield* Effect.forkChild(Effect.flip(supervisor.resumeForeground));
      yield* advance("150 millis");
      dialer.sockets[0]!.drop();
      yield* advance("10 seconds");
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
            onInstalled: () => {},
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

const refused = new ProtocolInvariantError("WS_UPGRADE_FAILED", "refused", true);

/** 已建立第 1 条连接的 supervisor；`onDial` 决定之后的每次拨号。 */
const connectedSupervisor = (
  onDial: (id: number) => Effect.Effect<void, ProtocolInvariantError>,
  ping?: Effect.Effect<void, ProtocolInvariantError>,
) =>
  Effect.gen(function* () {
    const dialer = fakeDialer((id) => (id === 1 ? Effect.void : onDial(id)), ping);
    const phases: string[] = [];
    const supervisor = yield* makeConnectionSupervisor({
      dial: dialer.dial,
      onStateChange: () => phases.push(supervisor.state().phase),
      onInstalled: () => {},
    });
    yield* supervisor.acquire;
    return { dialer, supervisor, phases, drop: () => dialer.sockets.at(-1)!.drop() };
  });

test("supervisor: 意外断开后立即发布 disconnected，并自动退避重连直到成功", () =>
  runWithTestClock(
    Effect.gen(function* () {
      const { dialer, supervisor, phases, drop } = yield* connectedSupervisor((id) =>
        id < 4 ? Effect.fail(refused) : Effect.void,
      );
      drop();
      yield* advance(0);
      assert.equal(phases.at(-1), "disconnected");
      yield* advance("10 seconds");
      assert.equal(dialer.dialCount(), 4);
      assert.deepEqual([supervisor.state().phase, supervisor.state().generation], ["connected", 2]);
    }),
  ));

test("supervisor: 一连上就断开的网关不会被高频重拨", () =>
  runWithTestClock(
    Effect.gen(function* () {
      const { dialer, drop } = yield* connectedSupervisor(() => Effect.void);
      for (let elapsedMs = 0; elapsedMs < 600_000; elapsedMs += 100) {
        drop();
        yield* advance("100 millis");
      }
      // 间隔上限 15 秒、均匀抖动，平均约 7.5 秒一次；若每次连上都清零则会有两千次以上。
      assert.ok(dialer.dialCount() < 160, `十分钟内拨号 ${dialer.dialCount()} 次`);
    }),
  ));

test("supervisor: 需要重新登录时停止自动重连，下一次请求恢复", () =>
  runWithTestClock(
    Effect.gen(function* () {
      const { dialer, supervisor, drop } = yield* connectedSupervisor((id) =>
        id === 2
          ? Effect.fail(new ProtocolInvariantError("UNAUTHENTICATED", "expired", false))
          : Effect.void,
      );
      drop();
      yield* advance("10 minutes");
      assert.equal(dialer.dialCount(), 2);
      assert.equal((yield* supervisor.acquire).id, 3);
      drop();
      yield* advance("1 second");
      assert.equal(supervisor.state().phase, "connected");
    }),
  ));

test("supervisor: 后台满 30 秒停止重连，回到前台立即恢复", () =>
  runWithTestClock(
    Effect.gen(function* () {
      let online = false;
      const { dialer, supervisor, drop } = yield* connectedSupervisor(() =>
        online ? Effect.void : Effect.fail(refused),
      );
      supervisor.enterBackground();
      drop();
      yield* advance("30 seconds");
      const dialsInBackground = dialer.dialCount();
      assert.ok(dialsInBackground > 2, "前 30 秒仍在重试");
      yield* advance("1 hour");
      assert.equal(dialer.dialCount(), dialsInBackground);

      // 后台仍有请求等待连接时，从它得到结果起重新计 30 秒。
      yield* Effect.flip(supervisor.acquire);
      yield* advance("30 seconds");
      const dialsAfterRequest = dialer.dialCount();
      assert.ok(dialsAfterRequest > dialsInBackground + 1);
      yield* advance("1 hour");
      assert.equal(dialer.dialCount(), dialsAfterRequest);

      online = true;
      supervisor.enterForeground();
      assert.equal((yield* supervisor.resumeForeground).winner, "replacement_socket");
      drop();
      yield* advance("1 second");
      assert.equal(supervisor.state().phase, "connected");
    }),
  ));

test("supervisor: 请求迟迟没有下行帧时探活，有应答则保留，无应答则换代", () =>
  runWithTestClock(
    Effect.gen(function* () {
      let answers = true;
      let report: ReportTransport = () => {};
      const dialer = fakeDialer(
        undefined,
        Effect.suspend(() => (answers ? Effect.void : Effect.never)),
      );
      const supervisor = yield* makeConnectionSupervisor({
        dial: (send) => {
          report = send;
          return dialer.dial(send);
        },
        onStateChange: () => {},
        onInstalled: () => {},
      });
      yield* supervisor.acquire;
      report("unanswered");
      yield* advance("1 second");
      assert.equal(dialer.dialCount(), 1);

      answers = false;
      const reportFirst = report;
      reportFirst("unanswered");
      yield* advance("150 millis");
      assert.equal(supervisor.state().generation, 2);
      assert.equal(dialer.sockets[0]!.isAlive(), false);

      reportFirst("unanswered");
      yield* advance("1 second");
      assert.equal(dialer.dialCount(), 2, "已被取代的连接的报告不再起作用");
    }),
  ));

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
            Layer.provide(nodeClientLocalLayer),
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
    res.end(JSON.stringify({ ticket: "t", expiresAtMs: 60_000, accountId: "acc-1", authorizationTtlMs: 600_000 }));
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
        yield* advance("10 seconds");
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
              }).pipe(Layer.provide(platformLive)),
            ),
            Layer.provide(nodeClientLocalLayer),
          ),
        ),
      ),
    );
  } finally {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
});

test("真实驱动：1 秒没有下行帧即探活，慢请求不断线，半开连接很快被取代", async () => {
  let halfOpen = false;
  let connections = 0;
  let pings = 0;
  const server = http.createServer((_req, res) => {
    res.end(JSON.stringify({ ticket: "t", expiresAtMs: 60_000, accountId: "acc-1", authorizationTtlMs: 600_000 }));
  });
  const wss = new WebSocketServer({ server });
  wss.on("connection", (ws) => {
    const id = ++connections;
    ws.on("message", (raw) => {
      if (halfOpen && id === 1) return;
      const req = JSON.parse(String(raw)) as { rpcId: string; method: string };
      if (req.method === "ping") pings += 1;
      const reply = () =>
        ws.send(JSON.stringify({ type: "RPC_RES", rpcId: req.rpcId, ok: true, result: [], serverNowMs: 1 }));
      if (req.method === "mailbox.listPending" && id === 1) setTimeout(reply, 1_600);
      else reply();
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  const sdk = createAmgMobileWebSdk({
    gatewayHttpBaseUrl: `http://127.0.0.1:${port}`,
    gatewayWsBaseUrl: `ws://127.0.0.1:${port}`,
    accessToken: async () => "token",
    accountId: "acc-1",
    deviceId: "dev-1",
    // 小于慢请求的耗时：没有探活就会误杀连接。
    silentRpcTimeoutMs: 1_500,
  });
  try {
    await sdk.connect();
    await sdk.listPendingMailbox("ag-1");
    assert.equal(pings, 1);
    assert.equal(sdk.getSnapshot().socketGeneration, 1);

    halfOpen = true;
    const startedAt = performance.now();
    await sdk.listPendingMailbox("ag-1");
    assert.ok(performance.now() - startedAt < 1_450, "应在判定连接已死之前就换到新连接");
    assert.equal(sdk.getSnapshot().socketGeneration, 2);
  } finally {
    await sdk.close();
    wss.close();
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
});
