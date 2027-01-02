/**
 * 传输接口的 WebSocket 实现：文本帧是短消息，二进制帧承载多路复用的流。
 *
 * 帧：`类型(1) | 流编号(4，大端) | 内容`。WebSocket 本身有序可靠，所以没有序号与重传；
 * 它只有一条共享的字节流，所以额度、切片与轮转由这里负责。每个数据块只走同步代码。
 */
import { Duplex } from "node:stream";

import * as Effect from "effect/Effect";
import * as Scope from "effect/Scope";

import {
  ENDPOINT_STREAM_LIMITS,
  ProtocolInvariantError,
  type ForwardStreamMode,
  type ForwardStreamResetCode,
} from "@starlink/gateway-contracts";

import type { Timers } from "@starlink/platform";
import { decodeTunnelControlJson } from "@starlink/platform/wireSchemas";

import { FourTierStreamMux, PodMemoryBudget } from "./index.ts";
import type {
  InboundTunnelStream,
  OutboundTunnelStream,
  TunnelConnection,
  TunnelConnectionHandlers,
} from "./transport.ts";

/** `ws` 的 `WebSocket` 满足此接口。 */
export interface TunnelSocket {
  readonly bufferedAmount: number;
  readonly readyState: number;
  readonly OPEN: number;
  send(data: string | Uint8Array, done?: (err?: Error) => void): void;
  ping(): void;
  close(code: number, reason: string): void;
  terminate(): void;
  on(event: "message", listener: (data: unknown, isBinary: boolean) => void): unknown;
  on(event: "pong" | "ping", listener: () => void): unknown;
  once(event: "close", listener: () => void): unknown;
  off?(event: "message" | "pong" | "ping" | "close", listener: (...args: any[]) => void): unknown;
  removeListener?(
    event: "message" | "pong" | "ping" | "close",
    listener: (...args: any[]) => void,
  ): unknown;
}

export type TunnelTimers = Pick<Timers, "monotonic" | "every">;

export interface WebSocketTunnelOptions extends TunnelConnectionHandlers {
  readonly socket: TunnelSocket;
  /** 本进程所有隧道共用的内存配额。 */
  readonly memory?: PodMemoryBudget;
  readonly timers: TunnelTimers;
  readonly maxStreams?: number;
  /** 两端必须相同。 */
  readonly windowBytes?: number;
  readonly sliceBytes?: number;
  readonly streamQueueBytes?: number;
  readonly socketBufferBytes?: number;
  readonly stallTimeoutMs?: number;
}

const FRAME = { OPEN: 1, ACCEPT: 2, DATA: 3, CREDIT: 4, FIN: 5, RESET: 6 } as const;
type FrameType = (typeof FRAME)[keyof typeof FRAME];
const HEADER_BYTES = 5;
const EMPTY = Buffer.alloc(0);

const MAX_STREAMS = 64;
/** 每条流的待发积压；64 条合计 2 MiB。 */
const STREAM_QUEUE_BYTES = 32 * 1024;
/** 交给 socket 但尚未写入内核的上限；再多就会让后到的短消息和其他流排队。 */
const SOCKET_BUFFER_BYTES = 256 * 1024;
const TICK_MS = 1_000;
const PING_INTERVAL_MS = 20_000;
const SILENCE_LIMIT_MS = 45_000;

const encodeFrame = (type: FrameType, streamId: number, payload: Uint8Array): Buffer => {
  const frame = Buffer.allocUnsafe(HEADER_BYTES + payload.byteLength);
  frame[0] = type;
  frame.writeUInt32BE(streamId, 1);
  frame.set(payload, HEADER_BYTES);
  return frame;
};

const jsonBytes = (value: object): Buffer => Buffer.from(JSON.stringify(value), "utf8");

class PeerViolation extends Error {}

const RESET_CODES: ReadonlySet<string> = new Set<ForwardStreamResetCode>([
  "CANCELLED",
  "SLOW_CONSUMER",
  "STALE_ROUTE",
  "EPOCH_FENCED",
  "QUOTA_EXCEEDED",
  "PROTOCOL_ERROR",
  "DRAIN_DEADLINE",
  "CREDENTIAL_REVOKED",
  "ENDPOINT_NOT_CONFIGURED",
  "UPSTREAM_ERROR",
]);
/** 对端在执行请求之前就拒绝了，重试是安全的。 */
const RETRYABLE_RESETS: ReadonlySet<string> = new Set(["STALE_ROUTE", "QUOTA_EXCEEDED"]);

const detachSocketListener = (
  socket: TunnelSocket,
  event: "message" | "pong" | "ping" | "close",
  listener: (...args: any[]) => void,
): void => {
  if (socket.off) socket.off(event, listener);
  else socket.removeListener?.(event, listener);
};

class WebSocketTunnel implements TunnelConnection {
  readonly windowBytes: number;
  private readonly socket: TunnelSocket;
  private readonly handlers: TunnelConnectionHandlers;
  private readonly timers: TunnelTimers;
  private readonly mux: FourTierStreamMux;
  private readonly socketBufferBytes: number;
  private readonly streams = new Map<number, MuxStream>();
  private readonly cleanups: Array<() => void> = [];
  private open = true;
  private lastOpenedId = 0;
  private lastAcceptedId = 0;
  private pumping = false;
  private lastHeardAtMs: number;
  private lastPingAtMs: number;

  constructor(opts: WebSocketTunnelOptions) {
    this.socket = opts.socket;
    this.handlers = opts;
    this.timers = opts.timers;
    this.windowBytes = opts.windowBytes ?? ENDPOINT_STREAM_LIMITS.WINDOW_BYTES;
    this.socketBufferBytes = opts.socketBufferBytes ?? SOCKET_BUFFER_BYTES;
    const maxStreams = opts.maxStreams ?? MAX_STREAMS;
    const streamQueueBytes = opts.streamQueueBytes ?? STREAM_QUEUE_BYTES;
    this.mux = new FourTierStreamMux({
      podBudget: opts.memory,
      maxStreamsPerTunnel: maxStreams,
      maxFrameSliceBytes: opts.sliceBytes,
      maxStreamQueuedBytes: streamQueueBytes,
      // 恰好容纳全部流各自排满：停滞的流因此占不掉别人的空间。
      maxTunnelQueuedBytes: maxStreams * streamQueueBytes,
      slowConsumerTimeoutMs: opts.stallTimeoutMs,
      receiveWindowBytes: this.windowBytes,
    });
    this.lastHeardAtMs = this.lastPingAtMs = this.timers.monotonic();

    const onMessage = (data: unknown, isBinary: boolean): void => {
      this.lastHeardAtMs = this.timers.monotonic();
      if (!this.open) return;
      if (!isBinary) {
        this.handlers.onMessage(String(data));
        return;
      }
      try {
        this.receive(data as Buffer);
      } catch (err) {
        if (!(err instanceof PeerViolation)) throw err;
        this.socket.close(1002, "PROTOCOL_ERROR");
        this.shutdown(new ProtocolInvariantError("STREAM_INTERRUPTED", err.message, false));
      }
    };
    const heard = (): void => void (this.lastHeardAtMs = this.timers.monotonic());
    const onClose = (): void => this.shutdown(null);

    try {
      const stopTick = this.timers.every(TICK_MS, () => this.tick());
      this.cleanups.push(stopTick);
      this.socket.on("message", onMessage);
      this.socket.on("ping", heard);
      this.socket.on("pong", heard);
      this.socket.once("close", onClose);
      this.cleanups.push(() => {
        detachSocketListener(this.socket, "message", onMessage);
        detachSocketListener(this.socket, "ping", heard);
        detachSocketListener(this.socket, "pong", heard);
        detachSocketListener(this.socket, "close", onClose);
      });
    } catch (err) {
      this.releaseResources();
      throw err;
    }
  }

  private releaseResources(): void {
    while (this.cleanups.length > 0) {
      const cleanup = this.cleanups.pop()!;
      try {
        cleanup();
      } catch {
        // 幂等释放时忽略个别清理异常
      }
    }
  }

  get isOpen(): boolean {
    return this.open && this.socket.readyState === this.socket.OPEN;
  }

  get activeStreams(): number {
    return this.streams.size;
  }

  get bufferedAmount(): number {
    return this.socket.bufferedAmount;
  }

  openStream(head: object, mode: ForwardStreamMode): OutboundTunnelStream {
    if (!this.isOpen) {
      throw new ProtocolInvariantError("STREAM_INTERRUPTED", "Tunnel is closed", true);
    }
    const id = this.lastOpenedId + 1;
    if (!this.admit(id, mode)) {
      throw new ProtocolInvariantError("QUOTA_EXCEEDED", "Too many concurrent streams", true);
    }
    this.lastOpenedId = id;
    const stream = new OutboundMuxStream(this, id);
    this.streams.set(id, stream);
    this.sendFrame(FRAME.OPEN, id, jsonBytes({ mode, head }));
    return stream;
  }

  sendMessage(text: string): void {
    // 与流共用发送缓冲：写完后也要唤醒等待中的流。
    if (this.isOpen) this.socket.send(text, this.onFlushed);
  }

  abort(reason: ProtocolInvariantError): void {
    this.shutdown(reason);
  }

  // ---- 供流调用 ----

  /** 尽量放入发送队列，返回接收了多少字节。 */
  enqueue(id: number, bytes: Uint8Array): number {
    const accepted = Math.min(bytes.byteLength, this.mux.writableBytesOf(id));
    if (accepted > 0) this.mux.pushChunkSync(id, bytes.subarray(0, accepted), this.timers.monotonic());
    return accepted;
  }

  hasQueued(id: number): boolean {
    return this.mux.queuedBytesOf(id) > 0;
  }

  sendAccept(id: number, head: object): void {
    this.mux.confirmOpenOkSync(id, this.timers.monotonic());
    this.sendFrame(FRAME.ACCEPT, id, jsonBytes(head));
  }

  sendFin(id: number): void {
    this.sendFrame(FRAME.FIN, id, EMPTY);
  }

  sendCredit(id: number, bytes: number): void {
    if (!Number.isSafeInteger(bytes) || bytes <= 0 || bytes > 0xffff_ffff) {
      throw new ProtocolInvariantError("PROTOCOL_ERROR", `Invalid credit bytes: ${String(bytes)}`, false);
    }
    const payload = Buffer.allocUnsafe(4);
    payload.writeUInt32BE(bytes);
    this.sendFrame(FRAME.CREDIT, id, payload);
  }

  /** 流已结束：归还配额；对端还不知道时通知它。 */
  release(id: number, reset: { readonly code: string; readonly message: string } | null): void {
    if (!this.streams.delete(id)) return;
    this.mux.closeStreamSync(id);
    if (reset) this.sendFrame(FRAME.RESET, id, jsonBytes(reset));
  }

  /** 发到 socket 缓冲区写满或没有可发的为止；由新数据、新额度或缓冲区写出触发。 */
  pump(): void {
    if (this.pumping || !this.isOpen) return;
    this.pumping = true;
    try {
      for (;;) {
        for (const stream of [...this.streams.values()]) stream.advanceWrite();
        if (this.socket.bufferedAmount >= this.socketBufferBytes) return;
        const slices = this.mux.drainScheduledSlicesSync(this.timers.monotonic(), 4);
        if (slices.length === 0) return;
        for (const { streamId, payload } of slices) this.sendFrame(FRAME.DATA, streamId, payload);
      }
    } finally {
      this.pumping = false;
    }
  }

  // ---- 内部 ----

  private readonly onFlushed = (err?: Error): void => {
    if (!err) this.pump();
  };

  private sendFrame(type: FrameType, id: number, payload: Uint8Array): void {
    if (this.isOpen) this.socket.send(encodeFrame(type, id, payload), this.onFlushed);
  }

  private admit(id: number, mode: ForwardStreamMode): boolean {
    return this.mux.openStreamSync({
      streamId: id,
      requestId: String(id),
      mode,
      nowMs: this.timers.monotonic(),
      initialCreditBytes: this.windowBytes,
    }).ok;
  }

  private receive(frame: Buffer): void {
    if (frame.byteLength < HEADER_BYTES) throw new PeerViolation("Truncated frame");
    const type = frame[0];
    const id = frame.readUInt32BE(1);
    const payload = frame.subarray(HEADER_BYTES);
    if (type === FRAME.OPEN) return this.receiveOpen(id, payload);

    const stream = this.streams.get(id);
    if (!stream) {
      // 刚结束的流仍会有在途的帧；从未存在过的则是对端出错。
      if (id === 0 || id > Math.max(this.lastOpenedId, this.lastAcceptedId)) {
        throw new PeerViolation(`Frame for unknown stream ${id}`);
      }
      return;
    }
    switch (type) {
      case FRAME.ACCEPT:
        if (!(stream instanceof OutboundMuxStream)) throw new PeerViolation("Unexpected ACCEPT");
        this.mux.confirmOpenOkSync(id, this.timers.monotonic());
        return stream.receiveHead(parseJson(payload));
      case FRAME.DATA:
        return stream.receiveData(payload);
      case FRAME.CREDIT:
        if (payload.byteLength !== 4) throw new PeerViolation("Malformed CREDIT");
        this.mux.grantDownstreamCreditSync(id, payload.readUInt32BE(), this.timers.monotonic());
        return this.pump();
      case FRAME.FIN:
        return stream.receiveFin();
      case FRAME.RESET:
        return stream.receiveReset(parseJson(payload));
      default:
        throw new PeerViolation(`Unknown frame type ${type}`);
    }
  }

  private receiveOpen(id: number, payload: Buffer): void {
    if (id <= this.lastAcceptedId || !this.handlers.onStream) throw new PeerViolation("Bad OPEN");
    this.lastAcceptedId = id;
    const { mode, head } = parseJson(payload);
    if (!this.admit(id, mode === "batch" || mode === "interactive" ? mode : "endpoint_http")) {
      this.sendFrame(
        FRAME.RESET,
        id,
        jsonBytes({ code: "QUOTA_EXCEEDED", message: "Too many concurrent streams" }),
      );
      return;
    }
    const stream = new InboundMuxStream(this, id, head);
    this.streams.set(id, stream);
    this.handlers.onStream(stream);
  }

  private tick(): void {
    const nowMs = this.timers.monotonic();
    if (nowMs - this.lastHeardAtMs >= SILENCE_LIMIT_MS) {
      this.socket.terminate();
      this.shutdown(null);
      return;
    }
    if (this.isOpen && nowMs - this.lastPingAtMs >= PING_INTERVAL_MS) {
      this.lastPingAtMs = nowMs;
      this.socket.ping();
    }
    for (const { streamId } of this.mux.sweepSlowConsumersSync(nowMs)) {
      this.streams
        .get(streamId)
        ?.destroy(new ProtocolInvariantError("SLOW_CONSUMER", "Receiver made no progress", false));
    }
  }

  private shutdown(reason: ProtocolInvariantError | null): void {
    if (!this.open) return;
    this.open = false;
    this.releaseResources();
    for (const { streamId, status } of this.mux.abortEntireTunnelOnTransportBreakSync()) {
      const stream = this.streams.get(streamId);
      // 数据已经到齐、只是还没读完的流不受断线影响。
      if (!stream || (reason === null && stream.isTransferred)) continue;
      stream.destroy(reason ?? new ProtocolInvariantError(status, "Tunnel closed; not replayed", false));
    }
    this.handlers.onClosed();
  }
}

const parseJson = (payload: Buffer): Record<string, unknown> => {
  const decoded = decodeTunnelControlJson(payload);
  if (!decoded.ok) throw new PeerViolation(decoded.reason);
  return decoded.value;
};

abstract class MuxStream extends Duplex {
  protected readonly tunnel: WebSocketTunnel;
  protected readonly id: number;

  /** 已收到、尚未交给读取方的数据；总量受 `window` 约束。 */
  private readonly inbox: Buffer[] = [];
  private readerWaiting = false;
  private finReceived = false;
  /** 对端还可以发送多少字节。 */
  private window: number;
  /** 已被读走、尚未归还给对端的额度。 */
  private unreturned = 0;

  private pendingWrite: { bytes: Uint8Array; readonly done: () => void } | null = null;
  private pendingFin: (() => void) | null = null;
  private finSent = false;
  private resetReceived = false;

  constructor(tunnel: WebSocketTunnel, id: number) {
    // Node 流自带的缓冲不计入额度，所以取额度的一小部分。
    const highWaterMark = Math.min(16 * 1024, tunnel.windowBytes / 4);
    super({ readableHighWaterMark: highWaterMark, writableHighWaterMark: highWaterMark });
    this.tunnel = tunnel;
    this.id = id;
    this.window = tunnel.windowBytes;
    // 流的失败由 `close` 与 `responseHead` 报告；没有人监听 `error` 不应终止进程。
    this.on("error", () => {});
  }

  /** 未说明原因的 `destroy` 以什么代码通知对端。 */
  protected abstract readonly defaultResetCode: ForwardStreamResetCode;

  /** 两个方向都已传完，不再需要连接。 */
  get isTransferred(): boolean {
    return this.finSent && this.finReceived;
  }

  receiveData(bytes: Buffer): void {
    if (this.finReceived) throw new PeerViolation("DATA after FIN");
    this.window -= bytes.byteLength;
    if (this.window < 0) throw new PeerViolation("Flow-control window exceeded");
    if (bytes.byteLength === 0) return;
    this.inbox.push(bytes);
    this.deliver();
  }

  receiveFin(): void {
    if (this.finReceived) throw new PeerViolation("Duplicate FIN");
    this.finReceived = true;
    this.deliver();
  }

  receiveReset(payload: Record<string, unknown>): void {
    this.resetReceived = true;
    const code = RESET_CODES.has(String(payload["code"])) ? String(payload["code"]) : "PROTOCOL_ERROR";
    this.destroy(
      new ProtocolInvariantError(code, String(payload["message"] ?? code), RETRYABLE_RESETS.has(code)),
    );
  }

  private deliver(): void {
    while (this.readerWaiting && this.inbox.length > 0) {
      const chunk = this.inbox.shift()!;
      this.readerWaiting = this.push(chunk);
      this.returnCredit(chunk.byteLength);
    }
    if (this.readerWaiting && this.finReceived && this.inbox.length === 0) {
      this.readerWaiting = false;
      this.push(null);
    }
  }

  /** 攒到额度的八分之一再归还，既少发帧，也让很慢的读取方仍被视为有进展。 */
  private returnCredit(bytes: number): void {
    this.unreturned += bytes;
    if (this.finReceived || this.destroyed || this.unreturned < this.tunnel.windowBytes / 8) return;
    this.window += this.unreturned;
    this.tunnel.sendCredit(this.id, this.unreturned);
    this.unreturned = 0;
  }

  override _read(): void {
    this.readerWaiting = true;
    this.deliver();
  }

  override _write(chunk: Buffer, _encoding: BufferEncoding, done: () => void): void {
    this.pendingWrite = { bytes: chunk, done };
    this.tunnel.pump();
    // 正在 `pump` 之中时上面不会执行；它的循环会再次调用 `advanceWrite`。
  }

  override _final(done: () => void): void {
    this.pendingFin = done;
    this.tunnel.pump();
  }

  /** 把待写数据移入发送队列；全部发完后送出 FIN。 */
  advanceWrite(): void {
    while (this.pendingWrite) {
      const { bytes, done } = this.pendingWrite;
      const accepted = this.tunnel.enqueue(this.id, bytes);
      if (accepted < bytes.byteLength) {
        this.pendingWrite.bytes = bytes.subarray(accepted);
        return;
      }
      this.pendingWrite = null;
      done();
    }
    if (this.pendingFin && !this.tunnel.hasQueued(this.id)) {
      const done = this.pendingFin;
      this.pendingFin = null;
      this.finSent = true;
      this.tunnel.sendFin(this.id);
      done();
    }
  }

  override _destroy(err: Error | null, done: (err: Error | null) => void): void {
    this.inbox.length = 0;
    this.pendingWrite = null;
    this.pendingFin = null;
    const peerKnows = this.resetReceived || this.isTransferred;
    this.tunnel.release(
      this.id,
      peerKnows
        ? null
        : {
            code: err instanceof ProtocolInvariantError ? err.code : this.defaultResetCode,
            message: err?.message ?? "Stream closed",
          },
    );
    done(err);
  }
}

class OutboundMuxStream extends MuxStream implements OutboundTunnelStream {
  protected override readonly defaultResetCode = "CANCELLED";
  readonly responseHead: Promise<unknown>;
  private settleHead: { resolve(head: unknown): void; reject(err: Error): void } | null = null;

  constructor(tunnel: WebSocketTunnel, id: number) {
    super(tunnel, id);
    const { promise, resolve, reject } = Promise.withResolvers<unknown>();
    this.responseHead = promise;
    this.settleHead = { resolve, reject };
    this.responseHead.catch(() => {});
  }

  receiveHead(head: Record<string, unknown>): void {
    if (!this.settleHead) throw new PeerViolation("Duplicate ACCEPT");
    this.settleHead.resolve(head);
    this.settleHead = null;
  }

  override receiveData(bytes: Buffer): void {
    if (this.settleHead) throw new PeerViolation("DATA before ACCEPT");
    super.receiveData(bytes);
  }

  override receiveFin(): void {
    if (this.settleHead) throw new PeerViolation("FIN before ACCEPT");
    super.receiveFin();
  }

  override _destroy(err: Error | null, done: (err: Error | null) => void): void {
    this.settleHead?.reject(
      err ?? new ProtocolInvariantError("CANCELLED", "Stream closed before response", false),
    );
    this.settleHead = null;
    super._destroy(err, done);
  }
}

class InboundMuxStream extends MuxStream implements InboundTunnelStream {
  protected override readonly defaultResetCode = "UPSTREAM_ERROR";
  readonly head: unknown;
  private responded = false;

  constructor(tunnel: WebSocketTunnel, id: number, head: unknown) {
    super(tunnel, id);
    this.head = head;
  }

  respond(head: object): void {
    if (this.responded) throw new Error("respond() may only be called once");
    this.responded = true;
    if (!this.destroyed) this.tunnel.sendAccept(this.id, head);
  }

  override _write(chunk: Buffer, encoding: BufferEncoding, done: (err?: Error) => void): void {
    if (this.responded) super._write(chunk, encoding, done);
    else done(new Error("respond() must be called before writing"));
  }

  override _final(done: (err?: Error) => void): void {
    if (this.responded) super._final(done);
    else done(new Error("respond() must be called before end()"));
  }
}

/** 在已完成握手的 WebSocket 上建立隧道；此后由隧道独占这条连接的收发。 */
export const makeWebSocketTunnel = (opts: WebSocketTunnelOptions): TunnelConnection =>
  new WebSocketTunnel(opts);

/** 将 WebSocket 隧道生命周期绑定到调用方 `Scope`，退出或被 `Fiber.interrupt` 时自动中止并释放全部监听与定时器。 */
export const makeScopedWebSocketTunnel = (
  opts: WebSocketTunnelOptions,
): Effect.Effect<TunnelConnection, never, Scope.Scope> =>
  Effect.acquireRelease(
    Effect.sync(() => makeWebSocketTunnel(opts)),
    (tunnel) =>
      Effect.sync(() =>
        tunnel.abort(new ProtocolInvariantError("STREAM_INTERRUPTED", "Tunnel scope closed", true)),
      ),
  );
