/**
 * 传输接口的 WebSocket 实现（规范 §9.6）：两端之间的每一帧何时到达、谁何时读取、取消或断线，
 * 都由 fast-check 决定。只通过 `TunnelConnection` 与线上的帧观察，不看内部状态。
 */
import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import type { Duplex } from "node:stream";
import { test } from "node:test";

import * as Effect from "effect/Effect";
import * as fc from "fast-check";

import { ProtocolInvariantError, asMonotonicMs } from "@starlink/gateway-contracts";
import { PodMemoryBudget } from "@starlink/tunnel-forward";
import type { InboundTunnelStream, OutboundTunnelStream } from "@starlink/tunnel-forward/transport";
import {
  makeWebSocketTunnel,
  type TunnelTimers,
  type TunnelSocket,
  type WebSocketTunnelOptions,
} from "@starlink/tunnel-forward/webSocketTunnel";

import { pacingArbitrary, runInterleaved } from "./support/interleaving.ts";
import { checkProperty } from "./support/propertyCheck.ts";

const WINDOW = 16;
const SLICE = 3;
const QUEUE = 8;
/** 时间不前进。 */
const frozen: TunnelTimers = { monotonic: () => asMonotonicMs(0), every: () => () => {} };
/** 交给读取方之前最多停留多少：额度，加上 Node 流自己的缓冲。 */
const MAX_UNREAD = WINDOW + WINDOW / 4 + SLICE;
const DATA = 3;
const SOCKET_BUFFER = 24;
/** 单独一条就能占满发送缓冲。 */
const messageText = (n: number): string => String(n).padStart(SOCKET_BUFFER, "0");

/** 一对相连的 socket。帧按序送达；`deliver` 决定何时送出队首的一帧。 */
class FakeSocket extends EventEmitter implements TunnelSocket {
  readonly OPEN = 1;
  readyState = 1;
  peer!: FakeSocket;
  closedWith: { readonly code: number; readonly reason: string } | null = null;
  private readonly outgoing: { readonly data: string | Uint8Array; readonly done?: () => void }[] = [];
  private readonly schedule: (socket: FakeSocket) => void;

  constructor(schedule: (socket: FakeSocket) => void) {
    super();
    this.schedule = schedule;
  }

  static pair(schedule: (socket: FakeSocket) => void): [FakeSocket, FakeSocket] {
    const [a, b] = [new FakeSocket(schedule), new FakeSocket(schedule)];
    a.peer = b;
    b.peer = a;
    return [a, b];
  }

  get bufferedAmount(): number {
    return this.outgoing.reduce((sum, { data }) => sum + data.length, 0);
  }
  send(data: string | Uint8Array, done?: () => void): void {
    assert.equal(this.readyState, this.OPEN, "向已关闭的 socket 发送");
    this.outgoing.push({ data, done });
    this.schedule(this);
  }
  deliver(): void {
    const next = this.outgoing.shift();
    if (!next || this.readyState !== this.OPEN) return;
    this.peer.emit("message", next.data, typeof next.data !== "string");
    next.done?.();
  }
  ping(): void {
    if (this.peer.readyState === this.OPEN) this.emit("pong");
  }
  close(code: number, reason: string): void {
    this.closedWith = { code, reason };
    this.drop();
    this.peer.drop();
  }
  terminate(): void {
    this.drop();
  }
  /** 本端得知断线；在途的帧全部丢失。 */
  drop(): void {
    if (this.readyState !== this.OPEN) return;
    this.readyState = 3;
    this.outgoing.length = 0;
    this.emit("close");
  }
}

const limits = {
  windowBytes: WINDOW,
  sliceBytes: SLICE,
  streamQueueBytes: QUEUE,
  socketBufferBytes: SOCKET_BUFFER,
} satisfies Partial<WebSocketTunnelOptions>;

interface StreamPlan {
  readonly requestBytes: number;
  readonly responseBytes: number;
  /** 每次写入的大小。 */
  readonly chunk: number;
  /** 服务先读完请求再答复，或立即答复。 */
  readonly respondAfterRequest: boolean;
  /** 一直读，或只在 `read` 步骤里读。 */
  readonly callerReads: "always" | "manual";
  readonly serviceReads: "always" | "manual";
}

type Step =
  | { readonly kind: "open"; readonly plan: StreamPlan }
  | { readonly kind: "read" | "cancel" | "fail"; readonly pick: number }
  | { readonly kind: "message" | "breakCaller" | "breakService" };

const reads = fc.constantFrom("always" as const, "manual" as const);
const plan: fc.Arbitrary<StreamPlan> = fc.record({
  requestBytes: fc.constantFrom(0, 1, 5, WINDOW, 60),
  responseBytes: fc.constantFrom(0, 1, 5, WINDOW, 60),
  chunk: fc.constantFrom(1, 4, 7, 40),
  respondAfterRequest: fc.boolean(),
  callerReads: reads,
  serviceReads: reads,
});
const pick = fc.nat(7);
const step: fc.Arbitrary<Step> = fc.oneof(
  { weight: 5, arbitrary: fc.record({ kind: fc.constant("open" as const), plan }) },
  { weight: 5, arbitrary: fc.record({ kind: fc.constant("read" as const), pick }) },
  { weight: 2, arbitrary: fc.record({ kind: fc.constantFrom("cancel" as const, "fail" as const), pick }) },
  { weight: 1, arbitrary: fc.constant({ kind: "message" as const }) },
  {
    weight: 1,
    arbitrary: fc.record({ kind: fc.constantFrom("breakCaller" as const, "breakService" as const) }),
  },
);

/** 一个方向上写入与读到的字节。 */
class Flow {
  readonly expected: Buffer;
  received = Buffer.alloc(0);
  /** 已由传输层送到读取端的正文字节数，从线上观察。 */
  arrived = 0;
  ended = false;
  private readonly chunk: number;

  constructor(bytes: number, chunk: number, salt: number) {
    this.expected = Buffer.from(Array.from({ length: bytes }, (_, i) => (i * 7 + salt) % 251));
    this.chunk = chunk;
  }
  /** 遵守反压地写完并结束。 */
  writeTo(stream: Duplex): void {
    let offset = 0;
    const next = (): void => {
      while (offset < this.expected.length) {
        if (stream.destroyed) return;
        const slice = this.expected.subarray(offset, offset + this.chunk);
        offset += slice.length;
        if (!stream.write(slice)) return void stream.once("drain", next);
      }
      stream.end();
    };
    next();
  }
  readFrom(stream: Duplex, mode: "always" | "manual"): void {
    stream.on("end", () => (this.ended = true));
    if (mode === "always") this.readAll(stream);
  }
  readAll(stream: Duplex): void {
    stream.on("data", (chunk: Buffer) => this.take(chunk));
  }
  readOnce(stream: Duplex): void {
    const chunk = stream.read() as Buffer | null;
    if (chunk && stream.listenerCount("data") === 0) this.take(chunk);
  }
  private take(chunk: Buffer): void {
    this.received = Buffer.concat([this.received, chunk]);
  }
  get complete(): boolean {
    return this.ended && this.received.equals(this.expected);
  }
  get isPrefix(): boolean {
    return this.received.equals(this.expected.subarray(0, this.received.length));
  }
}

interface Exchange {
  readonly id: number;
  readonly plan: StreamPlan;
  readonly request: Flow;
  readonly response: Flow;
  readonly caller: OutboundTunnelStream;
  service: InboundTunnelStream | null;
  head: "pending" | "received" | string;
  disturbed: boolean;
}

test("隧道传输属性：逐字节有序，未读数据不超额度，慢流不拖累别人，断线与取消后全部归还", () =>
  checkProperty(
    fc.asyncProperty(
      fc.scheduler(),
      pacingArbitrary,
      fc.array(step, { minLength: 1, maxLength: 16, size: "max" }),
      (events, pacing, steps) =>
        runInterleaved(events, pacing, (interleaving) =>
          Effect.promise(async () => {
            const { check } = interleaving;
            const exchanges = new Map<number, Exchange>();
            const [callerSocket, serviceSocket] = FakeSocket.pair((socket) =>
              interleaving.event("帧到达", () => socket.deliver()),
            );
            let broken = false;

            const watch = (socket: FakeSocket, flowOf: (e: Exchange) => Flow): void => {
              socket.prependListener("message", (data: Uint8Array, isBinary: boolean) => {
                if (!isBinary || data[0] !== DATA) return;
                const exchange = exchanges.get(Buffer.from(data).readUInt32BE(1));
                if (!exchange) return;
                const flow = flowOf(exchange);
                flow.arrived += data.length - 5;
                check(data.length - 5 <= SLICE, "切片过大");
                check(flow.arrived - flow.received.length <= MAX_UNREAD, "未读数据超过额度");
              });
            };
            watch(callerSocket, (e) => e.response);
            watch(serviceSocket, (e) => e.request);

            const memory = { caller: new PodMemoryBudget(), service: new PodMemoryBudget() };
            const closedCount = { caller: 0, service: 0 };
            const messages: string[] = [];
            let sentMessages = 0;

            const serviceEnd = makeWebSocketTunnel({
              ...limits,
              timers: frozen,
              socket: serviceSocket,
              memory: memory.service,
              onMessage: (text) => void messages.push(text),
              onClosed: () => (closedCount.service += 1),
              onStream: (stream) => {
                const exchange = exchanges.get((stream.head as { id: number }).id)!;
                exchange.service = stream;
                exchange.request.readFrom(stream, exchange.plan.serviceReads);
                const answer = (): void => {
                  if (stream.destroyed) return;
                  stream.respond({ ok: exchange.id });
                  exchange.response.writeTo(stream);
                };
                if (exchange.plan.respondAfterRequest) stream.once("end", answer);
                else answer();
              },
            });
            const callerEnd = makeWebSocketTunnel({
              ...limits,
              timers: frozen,
              socket: callerSocket,
              memory: memory.caller,
              onMessage: () => check(false, "没有发过的消息"),
              onClosed: () => (closedCount.caller += 1),
            });

            const open = (p: StreamPlan): void => {
              if (!callerEnd.isOpen) {
                assert.throws(() => callerEnd.openStream({}, "endpoint_http"), ProtocolInvariantError);
                return;
              }
              const id = exchanges.size + 1;
              const caller = callerEnd.openStream({ id }, "endpoint_http");
              const exchange: Exchange = {
                id,
                plan: p,
                request: new Flow(p.requestBytes, p.chunk, id),
                response: new Flow(p.responseBytes, p.chunk, id + 100),
                caller,
                service: null,
                head: "pending",
                disturbed: false,
              };
              exchanges.set(id, exchange);
              caller.responseHead.then(
                (head) => {
                  check((head as { ok: number }).ok === id, "收到了别的流的头");
                  exchange.head = "received";
                },
                (err: ProtocolInvariantError) => (exchange.head = err.code),
              );
              exchange.response.readFrom(caller, p.callerReads);
              exchange.request.writeTo(caller);
            };

            const nth = (index: number): Exchange | undefined =>
              [...exchanges.values()][index % Math.max(1, exchanges.size)];

            interleaving.sequence(
              steps.map((s) => ({
                label: s.kind,
                run: () => {
                  switch (s.kind) {
                    case "open":
                      return open(s.plan);
                    case "read": {
                      const e = nth(s.pick);
                      if (e?.plan.callerReads === "manual") e.response.readOnce(e.caller);
                      if (e?.plan.serviceReads === "manual" && e.service) e.request.readOnce(e.service);
                      return;
                    }
                    case "cancel":
                    case "fail": {
                      const e = nth(s.pick);
                      const target = s.kind === "cancel" ? e?.caller : e?.service;
                      if (!e || !target) return;
                      e.disturbed = true;
                      target.destroy(s.kind === "fail" ? new Error("service failed") : undefined);
                      return;
                    }
                    case "message":
                      if (callerEnd.isOpen) callerEnd.sendMessage(messageText(++sentMessages));
                      return;
                    case "breakCaller":
                    case "breakService": {
                      if (broken) return;
                      broken = true;
                      const [first, second] =
                        s.kind === "breakCaller"
                          ? [callerSocket, serviceSocket]
                          : [serviceSocket, callerSocket];
                      first.drop();
                      // 另一端稍后才发现。
                      interleaving.event("另一端得知断线", () => second.drop());
                    }
                  }
                },
              })),
            );
            await interleaving.drain();

            const live = [...exchanges.values()].filter((e) => !e.disturbed);
            if (!broken) {
              for (const e of live) {
                // 只要这条流自己的读取方在读，就必须传完，无论别的流是否停着。
                const requestFlows = e.plan.serviceReads === "always";
                const responseFlows =
                  e.plan.callerReads === "always" && (requestFlows || !e.plan.respondAfterRequest);
                if (requestFlows) assert.ok(e.request.complete, `流 ${e.id} 的请求没有传完`);
                if (responseFlows) assert.ok(e.response.complete, `流 ${e.id} 的响应没有传完`);
              }
              assert.equal(messages.length, sentMessages);
            }
            assert.deepEqual(messages, messages.map((_, i) => messageText(i + 1)));

            // 停着的读取方恢复之后，一切都要收尾。
            for (const e of exchanges.values()) {
              if (e.plan.callerReads === "manual") e.response.readAll(e.caller);
              if (e.plan.serviceReads === "manual" && e.service) e.request.readAll(e.service);
            }
            await interleaving.drain();

            for (const e of exchanges.values()) {
              assert.ok(e.request.isPrefix && e.response.isPrefix, `流 ${e.id} 的字节错乱`);
              assert.ok(e.caller.destroyed, `流 ${e.id} 在调用方没有结束`);
              assert.ok(!e.service || e.service.destroyed, `流 ${e.id} 在服务端没有结束`);
              assert.notEqual(e.head, "pending");
              if (e.response.ended) assert.ok(e.response.complete, "把不完整的响应当成正常结束");
              if (e.request.ended) assert.ok(e.request.complete, "把不完整的请求当成正常结束");
              if (!broken && !e.disturbed) assert.ok(e.request.complete && e.response.complete);
              if (broken && !e.disturbed && e.head !== "received") {
                assert.equal(e.head, "OUTCOME_UNKNOWN");
              }
            }
            for (const socket of [callerSocket, serviceSocket]) {
              assert.equal(socket.closedWith, null, "把合法的帧当成了违规");
            }
            assert.equal(callerEnd.activeStreams + serviceEnd.activeStreams, 0);
            assert.equal(memory.caller.currentUsedBytes + memory.service.currentUsedBytes, 0);
            assert.deepEqual(closedCount, broken ? { caller: 1, service: 1 } : { caller: 0, service: 0 });
          }),
        ),
    ),
    1_000,
  ));

// ---------------- 时间与违规：固定场景 ----------------

const STALL_MS = 5_000;

/** 立即送达的一对隧道，时间由测试推进。 */
const connectedPair = (onStream: (stream: InboundTunnelStream) => void) => {
  let nowMs = 0;
  const ticks = new Set<() => void>();
  const timers: TunnelTimers = {
    monotonic: () => asMonotonicMs(nowMs),
    every: (_ms, run) => {
      ticks.add(run);
      return () => ticks.delete(run);
    },
  };
  const [callerSocket, serviceSocket] = FakeSocket.pair((socket) => setImmediate(() => socket.deliver()));
  const common = { ...limits, timers, stallTimeoutMs: STALL_MS, onMessage: () => {}, onClosed: () => {} };
  const service = makeWebSocketTunnel({ ...common, socket: serviceSocket, onStream });
  const caller = makeWebSocketTunnel({ ...common, socket: callerSocket });
  const settle = async (): Promise<void> => {
    for (let i = 0; i < 50; i++) await new Promise((resolve) => setImmediate(resolve));
  };
  return {
    caller,
    service,
    callerSocket,
    serviceSocket,
    settle,
    advance: async (ms: number) => {
      for (const end = nowMs + ms; nowMs < end; ) {
        nowMs += 1_000;
        for (const tick of [...ticks]) tick();
        await settle();
      }
    },
    timers: () => ticks.size,
  };
};

test("T164：毫无进展的流按时限单独重置，仍有进展或只是安静的流不受影响", async () => {
  const pair = connectedPair((stream) => {
    stream.respond({});
    if ((stream.head as { quiet: boolean }).quiet) return;
    stream.write(Buffer.alloc(200, 1));
  });
  const stalled = pair.caller.openStream({ quiet: false }, "endpoint_http");
  const slow = pair.caller.openStream({ quiet: false }, "endpoint_http");
  const quiet = pair.caller.openStream({ quiet: true }, "endpoint_http");
  let error: ProtocolInvariantError | undefined;
  stalled.on("error", (err) => (error = err as ProtocolInvariantError));
  await pair.settle();
  for (let i = 0; i < 4; i++) {
    await pair.advance(STALL_MS - 2_000);
    slow.read(4);
    await pair.settle();
  }
  assert.equal(error?.code, "SLOW_CONSUMER");
  assert.equal(slow.destroyed, false);
  assert.equal(quiet.destroyed, false);
  assert.equal(pair.caller.activeStreams, 2);
});

test("已经传完、只是还没读的响应不受断线影响；解绑等主动中止则一律切断", async () => {
  for (const aborted of [false, true]) {
    const pair = connectedPair((stream) => {
      stream.respond({});
      stream.end(Buffer.alloc(WINDOW, 7));
    });
    const stream = pair.caller.openStream({}, "endpoint_http");
    stream.end();
    await pair.settle();
    if (aborted) pair.caller.abort(new ProtocolInvariantError("CREDENTIAL_REVOKED", "revoked", false));
    pair.callerSocket.drop();
    let received = 0;
    let error: ProtocolInvariantError | undefined;
    stream.on("error", (err) => (error = err as ProtocolInvariantError));
    stream.on("data", (chunk: Buffer) => (received += chunk.length));
    await pair.settle();
    assert.equal(stream.destroyed, true);
    assert.equal(received, aborted ? 0 : WINDOW);
    assert.equal(error?.code, aborted ? "CREDENTIAL_REVOKED" : undefined);
  }
});

test("对端静默超过时限即视为断线，并停止计时", async () => {
  const pair = connectedPair((stream) => stream.respond({}));
  const stream = pair.caller.openStream({}, "endpoint_http");
  await pair.advance(100_000);
  assert.equal(pair.caller.isOpen, true, "有应答的连接一直保持");
  // 半开：对端进程消失，但本端没有收到关闭事件。
  pair.serviceSocket.drop();
  await pair.advance(46_000);
  assert.equal(pair.caller.isOpen, false);
  assert.equal(stream.destroyed, true);
  assert.equal(pair.timers(), 0);
});

test("超出额度或违反帧顺序的对端会被断开", async () => {
  const frame = (type: number, id: number, body: Uint8Array = Buffer.alloc(0)): Buffer => {
    const header = Buffer.alloc(5);
    header[0] = type;
    header.writeUInt32BE(id, 1);
    return Buffer.concat([header, body]);
  };
  const head = Buffer.from("{}");
  const violations: Record<string, readonly Buffer[]> = {
    超出额度: [frame(2, 1, head), frame(DATA, 1, Buffer.alloc(WINDOW + 1))],
    头之前的正文: [frame(DATA, 1, Buffer.alloc(1))],
    重复的头: [frame(2, 1, head), frame(2, 1, head)],
    结束后的正文: [frame(2, 1, head), frame(5, 1), frame(DATA, 1, Buffer.alloc(1))],
    不存在的流: [frame(DATA, 9, Buffer.alloc(1))],
    未知类型: [frame(99, 1)],
    截断: [Buffer.from([DATA, 0])],
    损坏的头: [frame(2, 1, Buffer.from("{"))],
    不允许的开流: [frame(1, 1, head)],
  };
  for (const [name, frames] of Object.entries(violations)) {
    const pair = connectedPair(() => {});
    const stream = pair.caller.openStream({}, "endpoint_http");
    for (const data of frames) pair.callerSocket.emit("message", data, true);
    assert.equal(pair.callerSocket.closedWith?.code, 1002, name);
    assert.equal(stream.destroyed, true, name);
  }
});
