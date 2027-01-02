/**
 * 有界实时输出中继（`DATA_OUTPUT_CHUNK` / `OUTPUT_STREAM_FRAME` 反压与尾部合并）。
 *
 * 设计目标：
 * 1. 快消费者零额外延迟：底层 socket 未积压且该 run 无挂起缓冲时直接同步发送。
 * 2. 慢消费者严格内存上界：挂起字节数恒满足 `queuedBytes <= maxTotalBytes`、队列键数恒满足
 *    `queuedRuns <= maxQueuedRuns`；单 run 溢出 `maxRunTailBytes` 时按 UTF-8 字符边界截取尾部并
 *    显式升格为 `mode: "replace"`，确保下游恢复后收敛到最新内容而不 OOM。
 * 3. 单一 Effect 排空纤程（`Queue.sliding(1)` + `Scope`）：空闲时不轮询、关闭时零定时器残留。
 */
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Queue from "effect/Queue";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import { capUtf8Tail, utf8ByteLength } from "@starlink/gateway-contracts";

export interface OutputStreamPayload {
  readonly mode: "delta" | "replace" | "reset";
  readonly chunk: string;
}

export interface OutputRelayStats {
  readonly queuedRuns: number;
  readonly queuedBytes: number;
  readonly peakQueuedBytes: number;
  readonly maxTotalBytes: number;
  readonly sentDirect: number;
  readonly sentDrained: number;
  readonly coalescedDrops: number;
  readonly evictedRuns: number;
}

export interface BoundedOutputRelayOptions<T extends OutputStreamPayload> {
  readonly clock: Clock.Clock;
  readonly keyOf: (item: T) => string;
  readonly withPayload: (item: T, mode: T["mode"], chunk: string) => T;
  readonly isReady: () => boolean;
  readonly bufferedAmount: () => number;
  readonly send: (item: T) => void;
  readonly maxTotalBytes?: number;
  readonly maxRunTailBytes?: number;
  readonly maxQueuedRuns?: number;
  readonly highWaterBytes?: number;
  readonly lowWaterBytes?: number;
  readonly drainPollMs?: number;
}

interface QueuedEntry<T extends OutputStreamPayload> {
  item: T;
  bytes: number;
}

export class BoundedOutputRelay<T extends OutputStreamPayload> {
  private readonly clock: Clock.Clock;
  private readonly keyOf: (item: T) => string;
  private readonly withPayload: (item: T, mode: T["mode"], chunk: string) => T;
  private readonly isReady: () => boolean;
  private readonly bufferedAmount: () => number;
  private readonly send: (item: T) => void;

  private readonly maxTotalBytes: number;
  private readonly maxRunTailBytes: number;
  private readonly maxQueuedRuns: number;
  private readonly highWaterBytes: number;
  private readonly lowWaterBytes: number;
  private readonly drainPollMs: number;

  private readonly runtime: ManagedRuntime.ManagedRuntime<never, never>;
  private readonly scope = Scope.makeUnsafe();
  private readonly wake: Queue.Queue<boolean>;
  private readonly pending = new Map<string, QueuedEntry<T>>();
  private closed = false;

  private queuedBytes = 0;
  private peakQueuedBytes = 0;
  private sentDirect = 0;
  private sentDrained = 0;
  private coalescedDrops = 0;
  private evictedRuns = 0;

  constructor(opts: BoundedOutputRelayOptions<T>) {
    this.clock = opts.clock;
    this.keyOf = opts.keyOf;
    this.withPayload = opts.withPayload;
    this.isReady = opts.isReady;
    this.bufferedAmount = opts.bufferedAmount;
    this.send = opts.send;

    this.maxTotalBytes = Math.max(1024, opts.maxTotalBytes ?? 256 * 1024);
    this.maxRunTailBytes = Math.max(
      512,
      Math.min(this.maxTotalBytes, opts.maxRunTailBytes ?? 64 * 1024),
    );
    this.maxQueuedRuns = Math.max(1, opts.maxQueuedRuns ?? 64);
    this.highWaterBytes = Math.max(1, opts.highWaterBytes ?? 256 * 1024);
    this.lowWaterBytes = Math.max(
      0,
      Math.min(this.highWaterBytes, opts.lowWaterBytes ?? Math.floor(this.highWaterBytes / 2)),
    );
    this.drainPollMs = Math.max(1, opts.drainPollMs ?? 15);
    this.runtime = ManagedRuntime.make(Layer.succeed(Clock.Clock, this.clock));
    this.wake = this.runtime.runSync(Queue.sliding<boolean>(1));

    const drainPending: Effect.Effect<void> = Effect.gen({ self: this }, function* () {
      while (!this.closed && this.pending.size > 0) {
        if (!this.isReady() || this.bufferedAmount() > this.lowWaterBytes) {
          yield* Effect.sleep(`${this.drainPollMs} millis`);
          continue;
        }
        const flushed = this.flushOne();
        if (!flushed) break;
        // 单次发送后若已触及高水位，等下一拍继续排空，让出事件循环。
        if (this.pending.size > 0 && this.bufferedAmount() >= this.highWaterBytes) {
          yield* Effect.sleep(`${this.drainPollMs} millis`);
        }
      }
    });

    // 拉模型 Effect Stream 排空管线：空闲时挂起在 Queue 上零轮询，关闭或收到终止信号即自动收束。
    const drainStream = Stream.fromQueue(this.wake).pipe(
      Stream.takeWhile((cont) => cont && !this.closed),
      Stream.runForEach(() => drainPending),
    );

    this.runtime.runSync(Effect.forkIn(drainStream, this.scope));
  }

  get stats(): OutputRelayStats {
    return {
      queuedRuns: this.pending.size,
      queuedBytes: this.queuedBytes,
      peakQueuedBytes: this.peakQueuedBytes,
      maxTotalBytes: this.maxTotalBytes,
      sentDirect: this.sentDirect,
      sentDrained: this.sentDrained,
      coalescedDrops: this.coalescedDrops,
      evictedRuns: this.evictedRuns,
    };
  }

  enqueue(incoming: T): void {
    if (this.closed) return;
    const key = this.keyOf(incoming);
    const hasQueuedForKey = this.pending.has(key);

    if (!hasQueuedForKey && this.isReady() && this.bufferedAmount() < this.highWaterBytes) {
      const capped =
        incoming.mode === "reset"
          ? incoming
          : utf8ByteLength(incoming.chunk) > this.maxRunTailBytes
            ? this.withPayload(incoming, "replace", capUtf8Tail(incoming.chunk, this.maxRunTailBytes))
            : incoming;
      if (capped !== incoming) this.coalescedDrops += 1;
      this.send(capped);
      this.sentDirect += 1;
      return;
    }

    this.mergeIntoQueue(key, incoming);
    this.triggerDrain();
  }

  triggerDrain(): void {
    if (this.closed || this.pending.size === 0) return;
    Queue.offerUnsafe(this.wake, true);
  }

  clear(): void {
    this.pending.clear();
    this.queuedBytes = 0;
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.clear();
    Queue.offerUnsafe(this.wake, false);
    void this.runtime
      .runPromise(Scope.close(this.scope, Exit.void))
      .finally(() => this.runtime.dispose())
      .catch(() => {});
  }

  private mergeIntoQueue(key: string, incoming: T): void {
    const existing = this.pending.get(key);
    let nextItem: T;

    if (incoming.mode === "reset") {
      nextItem = this.withPayload(incoming, "reset", "");
    } else if (!existing || incoming.mode === "replace") {
      const rawBytes = utf8ByteLength(incoming.chunk);
      if (rawBytes > this.maxRunTailBytes) {
        this.coalescedDrops += 1;
        nextItem = this.withPayload(incoming, "replace", capUtf8Tail(incoming.chunk, this.maxRunTailBytes));
      } else {
        if (existing) this.coalescedDrops += 1;
        nextItem = incoming;
      }
    } else if (existing.item.mode === "reset") {
      const rawBytes = utf8ByteLength(incoming.chunk);
      if (rawBytes > this.maxRunTailBytes) {
        this.coalescedDrops += 1;
        nextItem = this.withPayload(incoming, "replace", capUtf8Tail(incoming.chunk, this.maxRunTailBytes));
      } else {
        nextItem = this.withPayload(incoming, "replace", incoming.chunk);
      }
    } else {
      const combined = existing.item.chunk + incoming.chunk;
      const combinedBytes = utf8ByteLength(combined);
      if (combinedBytes > this.maxRunTailBytes) {
        this.coalescedDrops += 1;
        nextItem = this.withPayload(incoming, "replace", capUtf8Tail(combined, this.maxRunTailBytes));
      } else {
        const mode: T["mode"] = existing.item.mode === "replace" ? "replace" : "delta";
        nextItem = this.withPayload(incoming, mode, combined);
      }
    }

    const nextBytes = utf8ByteLength(nextItem.chunk);
    if (existing) {
      this.queuedBytes -= existing.bytes;
      this.pending.delete(key);
    }
    this.pending.set(key, { item: nextItem, bytes: nextBytes });
    this.queuedBytes += nextBytes;

    // 严格约束队列键数与总字节上界，优先淘汰最久未更新的 run。
    while (
      this.pending.size > this.maxQueuedRuns ||
      (this.queuedBytes > this.maxTotalBytes && this.pending.size > 1)
    ) {
      const oldestKey = this.pending.keys().next().value;
      if (oldestKey === undefined) break;
      const oldest = this.pending.get(oldestKey)!;
      this.pending.delete(oldestKey);
      this.queuedBytes -= oldest.bytes;
      this.evictedRuns += 1;
    }

    if (this.queuedBytes > this.peakQueuedBytes) {
      this.peakQueuedBytes = this.queuedBytes;
    }
  }

  private flushOne(): boolean {
    if (!this.isReady()) return false;
    const oldestKey = this.pending.keys().next().value;
    if (oldestKey === undefined) return false;
    const entry = this.pending.get(oldestKey)!;
    this.pending.delete(oldestKey);
    this.queuedBytes -= entry.bytes;
    this.send(entry.item);
    this.sentDrained += 1;
    return true;
  }
}
