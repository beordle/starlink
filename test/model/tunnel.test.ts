/**
 * 用 `specs/tunnel.qnt` 生成操作序列，重放到真实的 `OnDemandForwardPool` 与 `makeTunnelRelay` 上，
 * 逐步比对隧道状态、流阶段、101 分离后绝不写 HTTP `res`（S6）、闲置回收与解绑关闭。
 */
import assert from "node:assert/strict";
import type * as http from "node:http";
import { Duplex, PassThrough } from "node:stream";
import { test } from "node:test";

import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";

import {
  ProtocolInvariantError,
  type EndpointRequestHead,
  type EndpointResponseHead,
} from "@starlink/gateway-contracts";
import { clockMonotonicMs } from "@starlink/platform";
import { OnDemandForwardPool, TunnelBackoffController } from "@starlink/tunnel-forward";
import type { OutboundTunnelStream, TunnelConnection } from "@starlink/tunnel-forward/transport";
import { makeTunnelRelay } from "@starlink/agent-gateway/tunnelRelay";

import { mapValues, replayModel } from "./support.ts";

interface SpecStream {
  readonly phase: string;
  readonly isUpgrade: boolean;
  readonly tunnelId: bigint;
  readonly detached: boolean;
  readonly socketDestroyed: boolean;
}

interface SpecState {
  readonly poolClosed: boolean;
  readonly tunnel: string;
  readonly tunnelId: bigint;
  readonly idleArmed: boolean;
  readonly streams: ReadonlyMap<string, SpecStream>;
  readonly wroteDetachedRes: boolean;
  readonly idleCutActiveStream: boolean;
}

const viewOfSpec = (s: SpecState) => ({
  poolClosed: s.poolClosed,
  tunnel: s.tunnel,
  wroteDetachedRes: s.wroteDetachedRes,
  idleCutActiveStream: s.idleCutActiveStream,
  streams: mapValues(s.streams, (st) => ({
    phase: st.phase,
    detached: st.detached,
    socketDestroyed: st.socketDestroyed,
  })),
});

class FakeOutboundStream extends Duplex implements OutboundTunnelStream {
  readonly id: number;
  readonly head: EndpointRequestHead;
  readonly responseHead: Promise<EndpointResponseHead>;
  private resolveHead!: (head: EndpointResponseHead) => void;
  private rejectHead!: (err: unknown) => void;
  private headSettled = false;

  constructor(id: number, head: EndpointRequestHead) {
    super();
    this.id = id;
    this.head = head;
    this.responseHead = new Promise((resolve, reject) => {
      this.resolveHead = resolve;
      this.rejectHead = reject;
    });
    // 防止在流提前销毁且无人 await 时触发 unhandledRejection。
    this.responseHead.catch(() => {});
    this.on("error", () => {});
  }

  deliverHead(head: EndpointResponseHead): void {
    if (this.headSettled) return;
    this.headSettled = true;
    this.resolveHead(head);
  }

  failHead(err: Error): void {
    if (this.headSettled) return;
    this.headSettled = true;
    this.rejectHead(err);
  }

  override _read(): void {}
  override _write(_chunk: Buffer, _encoding: string, cb: () => void): void {
    cb();
  }
  override _destroy(err: Error | null, cb: (err?: Error | null) => void): void {
    this.failHead(err ?? new ProtocolInvariantError("STREAM_CLOSED", "Stream destroyed", true));
    cb(err);
  }
}

class FakeTunnelHandle implements TunnelConnection {
  readonly tunnelId: number;
  isOpen = true;
  private nextStreamId = 1;
  readonly streams = new Map<string, FakeOutboundStream>();

  constructor(tunnelId: number) {
    this.tunnelId = tunnelId;
  }

  openStream(head: EndpointRequestHead): OutboundTunnelStream {
    if (!this.isOpen) {
      throw new ProtocolInvariantError("TUNNEL_CLOSED", "Tunnel is closed", true);
    }
    const stream = new FakeOutboundStream(this.nextStreamId++, head);
    this.streams.set(head.requestId, stream);
    stream.once("close", () => {
      if (this.streams.get(head.requestId) === stream) this.streams.delete(head.requestId);
    });
    return stream;
  }

  get activeStreams(): number {
    return this.streams.size;
  }

  sendMessage(): void {}

  abort(reason: ProtocolInvariantError): void {
    this.close(reason);
  }

  close(reason?: ProtocolInvariantError): void {
    if (!this.isOpen) return;
    this.isOpen = false;
    const err = reason ?? new ProtocolInvariantError("TUNNEL_CLOSED", "Tunnel closed", true);
    for (const stream of [...this.streams.values()]) {
      stream.destroy(err);
    }
    this.streams.clear();
  }
}

class FakeServerResponse extends PassThrough {
  headersSent = false;
  detached = false;
  wroteAfterDetach = false;

  detachSocket(_socket: unknown): void {
    this.detached = true;
  }

  writeHead(_status: number, _headers?: Record<string, unknown>): this {
    if (this.detached) this.wroteAfterDetach = true;
    this.headersSent = true;
    return this;
  }

  flushHeaders(): void {
    if (this.detached) this.wroteAfterDetach = true;
    this.headersSent = true;
  }
}

interface TrackedStream {
  readonly id: string;
  phase: "idle" | "waiting" | "open_http" | "upgraded" | "closed";
  isUpgrade: boolean;
  detached: boolean;
  socketDestroyed: boolean;
  req?: PassThrough;
  res?: FakeServerResponse;
  socket?: PassThrough;
  outbound?: FakeOutboundStream;
}

const STREAM_IDS = ["r1", "r2", "r3"] as const;

class TunnelReplayWorld {
  private readonly runtime = ManagedRuntime.make(TestClock.layer());
  private readonly scope = Effect.runSync(Scope.make());
  private readonly pool: OnDemandForwardPool<FakeTunnelHandle>;
  private readonly relay: ReturnType<typeof makeTunnelRelay>;
  private readonly streams = new Map<string, TrackedStream>();

  private poolClosed = false;
  private pendingDial: {
    readonly epoch: number;
    readonly result: Deferred.Deferred<FakeTunnelHandle, ProtocolInvariantError>;
  } | null = null;
  private activeHandle: FakeTunnelHandle | null = null;
  private wroteDetachedRes = false;
  private idleCutActiveStream = false;

  constructor() {
    for (const id of STREAM_IDS) {
      this.streams.set(id, {
        id,
        phase: "idle",
        isUpgrade: false,
        detached: false,
        socketDestroyed: false,
      });
    }
    const backoff = new TunnelBackoffController({
      baseMs: 10,
      capMs: 10,
      rng: () => 0,
    });
    this.pool = new OnDemandForwardPool<FakeTunnelHandle>({
      backoff,
      idleBaseMs: 10_000,
      rng: () => 0.5,
      dial: (attemptEpoch) =>
        Effect.gen({ self: this }, function* () {
          const result = yield* Deferred.make<FakeTunnelHandle, ProtocolInvariantError>();
          const entry = { epoch: attemptEpoch, result };
          this.pendingDial = entry;
          const handle = yield* Deferred.await(result).pipe(
            Effect.onInterrupt(() =>
              Effect.sync(() => {
                if (this.pendingDial === entry) this.pendingDial = null;
              }),
            ),
          );
          yield* Effect.addFinalizer(() =>
            Effect.sync(() => {
              if (this.activeHandle === handle) {
                if (this.liveStreamCount() > 0 && !this.poolClosed) {
                  // 若由闲置回收触发且尚有活跃流，记为违规。
                  this.idleCutActiveStream = true;
                }
                this.activeHandle = null;
              }
              handle.close();
            }),
          );
          this.activeHandle = handle;
          return handle;
        }),
    });

    this.relay = makeTunnelRelay({
      fork: (effect) =>
        this.runtime.runSync(
          Effect.forkIn(effect, this.scope),
        ),
      responseHeadTimeoutMs: 600_000,
      maxLifetimeMs: 600_000,
    });
  }

  private liveStreamCount(): number {
    let n = 0;
    for (const st of this.streams.values()) {
      if (st.phase === "open_http" || st.phase === "upgraded") n += 1;
    }
    return n;
  }

  private async flush(advanceMs = 0): Promise<void> {
    if (advanceMs > 0) {
      await this.runtime.runPromise(TestClock.adjust(`${advanceMs} millis`));
    } else {
      await this.runtime.runPromise(TestClock.adjust(0));
    }
    for (let i = 0; i < 6; i += 1) {
      await new Promise<void>((resolve) => setImmediate(resolve));
      await this.runtime.runPromise(TestClock.adjust(0));
    }
    for (const st of this.streams.values()) {
      if (st.res?.wroteAfterDetach) this.wroteDetachedRes = true;
      if (st.res?.detached) st.detached = true;
      if (st.detached && st.socket?.destroyed) st.socketDestroyed = true;
    }
  }

  async requestStart(r: string, isUpgrade: boolean): Promise<void> {
    const st = this.streams.get(r)!;
    st.isUpgrade = isUpgrade;
    const req = Object.assign(new PassThrough(), {
      method: "GET",
      headers: {},
    });
    req.end();
    const res = new FakeServerResponse();
    res.on("error", () => {});
    const socket = isUpgrade ? new PassThrough() : undefined;
    socket?.on("error", () => {});
    st.req = req;
    st.res = res;
    st.socket = socket;
    st.phase = this.pool.snapshot.hasReadyHandle ? "open_http" : "waiting";

    this.relay({
      connect: this.pool.acquireStream({ budgetMs: 60_000 }).pipe(
        Effect.map((connection) => ({ connection, workerConnSeq: connection.tunnelId })),
      ),
      path: `/a/${r}`,
      requestId: r,
      forwardsHeader: () => true,
      req: req as unknown as http.IncomingMessage,
      res: res as unknown as http.ServerResponse,
      upgrade: socket ? { socket, first: Buffer.alloc(0) } : undefined,
    });
    await this.flush(200);
    if (st.phase === "open_http" && this.activeHandle) {
      st.outbound = this.activeHandle.streams.get(r);
    }
  }

  async dialSucceed(): Promise<void> {
    await this.flush(200);
    assert.ok(this.pendingDial, "期望存在进行中的按需拨号");
    const { epoch, result } = this.pendingDial;
    this.pendingDial = null;
    const handle = new FakeTunnelHandle(epoch);
    Effect.runSync(Deferred.succeed(result, handle));
    await this.flush(0);
    for (const st of this.streams.values()) {
      if (st.phase === "waiting") {
        st.phase = "open_http";
        st.outbound = handle.streams.get(st.id);
      }
    }
  }

  async dialFail(): Promise<void> {
    await this.flush(200);
    assert.ok(this.pendingDial, "期望存在进行中的按需拨号");
    const { result } = this.pendingDial;
    this.pendingDial = null;
    Effect.runSync(
      Deferred.fail(result, new ProtocolInvariantError("FORWARD_DIAL_FAILED", "dial failed", true)),
    );
    await this.flush(0);
    for (const st of this.streams.values()) {
      if (st.phase === "waiting") st.phase = "closed";
    }
  }

  async upgrade101(r: string): Promise<void> {
    const st = this.streams.get(r)!;
    const outbound = st.outbound ?? this.activeHandle?.streams.get(r);
    assert.ok(outbound, `流 ${r} 未打开出向隧道流`);
    st.outbound = outbound;
    outbound.deliverHead({ status: 101, headers: { "sec-websocket-accept": "ok" } });
    await this.flush(0);
    st.phase = "upgraded";
    assert.equal(st.detached, true, `流 ${r} 收到 101 后必须分离 socket`);
  }

  async streamComplete(r: string): Promise<void> {
    const st = this.streams.get(r)!;
    const outbound = st.outbound ?? this.activeHandle?.streams.get(r);
    assert.ok(outbound, `流 ${r} 未打开出向隧道流`);
    if (st.phase === "open_http") {
      outbound.deliverHead({ status: 200, headers: { "content-type": "text/plain" } });
      await this.flush(0);
      outbound.push(null);
    } else {
      outbound.push(null);
      st.socket?.end();
      await this.flush(0);
      st.socket?.destroy();
    }
    await this.flush(0);
    st.phase = "closed";
  }

  async streamMaxLifetime(r: string): Promise<void> {
    const st = this.streams.get(r)!;
    const outbound = st.outbound ?? this.activeHandle?.streams.get(r);
    assert.ok(outbound, `流 ${r} 未打开出向隧道流`);
    outbound.destroy(
      new ProtocolInvariantError("CANCELLED", "Stream reached its maximum lifetime", true),
    );
    await this.flush(0);
    st.phase = "closed";
  }

  async callerDisconnect(r: string): Promise<void> {
    const st = this.streams.get(r)!;
    const caller = st.socket ?? st.res;
    assert.ok(caller, `流 ${r} 尚未启动`);
    caller.destroy();
    await this.flush(0);
    st.phase = "closed";
  }

  async idleReap(): Promise<void> {
    const before = this.pool.snapshot.totalIdleCloses;
    await this.flush(20_000);
    assert.equal(
      this.pool.snapshot.totalIdleCloses,
      before + 1,
      "空闲隧道到期后必须由 OnDemandForwardPool 闲置回收",
    );
  }

  async tunnelBroken(): Promise<void> {
    const handle = this.activeHandle;
    assert.ok(handle, "期望存在就绪隧道");
    // 先把活跃流标为 closed（真实断开时会连同隧道关闭全部流，不应被误记为闲置切流）。
    for (const st of this.streams.values()) {
      if (st.phase === "open_http" || st.phase === "upgraded") st.phase = "closed";
    }
    const nowMs = await this.runtime.runPromise(
      Effect.clockWith((clock) => Effect.sync(() => clockMonotonicMs(clock))),
    );
    await this.runtime.runPromise(this.pool.invalidateBrokenTunnel(handle, nowMs));
    await this.flush(0);
  }

  async unbindOrShutdown(): Promise<void> {
    this.poolClosed = true;
    for (const st of this.streams.values()) {
      if (st.phase === "waiting" || st.phase === "open_http" || st.phase === "upgraded") {
        st.phase = "closed";
      }
    }
    await this.runtime.runPromise(this.pool.shutdown());
    await this.flush(0);
  }

  view() {
    const snap = this.pool.snapshot;
    const tunnel = snap.hasReadyHandle ? "ready" : snap.dialInFlight ? "dialing" : "none";
    return {
      poolClosed: this.poolClosed,
      tunnel,
      wroteDetachedRes: this.wroteDetachedRes,
      idleCutActiveStream: this.idleCutActiveStream,
      streams: mapValues(this.streams, (st) => ({
        phase: st.phase,
        detached: st.detached,
        socketDestroyed: st.socketDestroyed,
      })),
    };
  }

  async close(): Promise<void> {
    this.poolClosed = true;
    await this.runtime.runPromise(this.pool.shutdown()).catch(() => {});
    await this.runtime.runPromise(Scope.close(this.scope, Exit.void)).catch(() => {});
    await this.runtime.dispose();
  }
}

test("按需隧道池与流转发：按 specs/tunnel.qnt 序列重放，状态与安全性质逐步一致", async (t) => {
  await replayModel<TunnelReplayWorld, SpecState>(t, {
    spec: "tunnel.qnt",
    initPick: "scenario",
    boot: () => new TunnelReplayWorld(),
    viewOfSpec,
    maxSteps: 30,
    actions: {
      RequestStart: {
        picks: ["r", "isUpgrade"],
        run: (w, { r, isUpgrade }) => w.requestStart(r, isUpgrade),
      },
      DialSucceed: { picks: [], run: (w) => w.dialSucceed() },
      DialFail: { picks: [], run: (w) => w.dialFail() },
      Upgrade101: { picks: ["r"], run: (w, { r }) => w.upgrade101(r) },
      StreamComplete: { picks: ["r"], run: (w, { r }) => w.streamComplete(r) },
      StreamMaxLifetime: { picks: ["r"], run: (w, { r }) => w.streamMaxLifetime(r) },
      CallerDisconnect: { picks: ["r"], run: (w, { r }) => w.callerDisconnect(r) },
      IdleReap: { picks: [], run: (w) => w.idleReap() },
      TunnelBroken: { picks: [], run: (w) => w.tunnelBroken() },
      UnbindOrShutdown: { picks: [], run: (w) => w.unbindOrShutdown() },
    },
  });
});

test("隧道转发固定回归：101 升级后真实 maxLifetimeMs 到期只销毁 socket、不写已分离 res，随后闲置回收隧道", async () => {
  const runtime = ManagedRuntime.make(TestClock.layer());
  const scope = Effect.runSync(Scope.make());
  const handle = new FakeTunnelHandle(1);
  const pool = new OnDemandForwardPool<FakeTunnelHandle>({
    backoff: new TunnelBackoffController({ baseMs: 10, capMs: 10, rng: () => 0 }),
    idleBaseMs: 5_000,
    rng: () => 0.5,
    dial: () =>
      Effect.acquireRelease(
        Effect.succeed(handle),
        (h) => Effect.sync(() => h.close()),
      ),
  });
  const relay = makeTunnelRelay({
    fork: (effect) => runtime.runSync(Effect.forkIn(effect, scope)),
    responseHeadTimeoutMs: 10_000,
    maxLifetimeMs: 500,
  });

  const req = Object.assign(new PassThrough(), { method: "GET", headers: {} });
  req.end();
  const res = new FakeServerResponse();
  const socket = new PassThrough();
  socket.on("error", () => {});

  relay({
    connect: pool.acquireStream({ budgetMs: 5_000 }).pipe(
      Effect.map((connection) => ({ connection, workerConnSeq: 1 })),
    ),
    path: "/ws",
    requestId: "ws-maxlife",
    forwardsHeader: () => true,
    req: req as unknown as http.IncomingMessage,
    res: res as unknown as http.ServerResponse,
    upgrade: { socket, first: Buffer.alloc(0) },
  });

  await runtime.runPromise(TestClock.adjust(0));
  await new Promise<void>((resolve) => setImmediate(resolve));
  const outbound = handle.streams.get("ws-maxlife");
  assert.ok(outbound);
  outbound.deliverHead({ status: 101, headers: { "sec-websocket-accept": "abc" } });
  await new Promise<void>((resolve) => setImmediate(resolve));
  assert.equal(res.detached, true);
  assert.equal(pool.snapshot.activeStreams, 1);

  // 推进超过 maxLifetimeMs（500ms）：必须销毁 socket，绝不向已分离的 res 写响应，且归还隧道名额。
  await runtime.runPromise(TestClock.adjust("600 millis"));
  for (let i = 0; i < 4; i += 1) {
    await new Promise<void>((resolve) => setImmediate(resolve));
    await runtime.runPromise(TestClock.adjust(0));
  }
  assert.equal(res.wroteAfterDetach, false, "101 分离后 maxLifetimeMs 到期绝不能写 res");
  assert.equal(socket.destroyed, true, "101 分离后 maxLifetimeMs 到期必须销毁 socket");
  assert.equal(pool.snapshot.activeStreams, 0);

  // 继续推进超过 idleBaseMs（5s）：空闲隧道应自动关闭回收。
  await runtime.runPromise(TestClock.adjust("10 seconds"));
  for (let i = 0; i < 4; i += 1) {
    await new Promise<void>((resolve) => setImmediate(resolve));
    await runtime.runPromise(TestClock.adjust(0));
  }
  assert.equal(pool.snapshot.hasReadyHandle, false);
  assert.equal(pool.snapshot.totalIdleCloses, 1);

  await runtime.runPromise(pool.shutdown());
  await runtime.runPromise(Scope.close(scope, Exit.void));
  await runtime.dispose();
});
