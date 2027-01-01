import { asMonotonicMs, type MonotonicMs } from "@starlink/gateway-contracts";

/** 对尚未鉴权的请求按来源地址限流：固定窗口计数，窗口结束即遗忘；同时限制总键数防止伪造来源撑爆内存。 */
export class SourceRateLimiter {
  private readonly limit: number;
  private readonly windowMs: number;
  private readonly maxKeys: number;
  private windowStartMs: MonotonicMs = asMonotonicMs(0);
  private readonly counts = new Map<string, number>();

  constructor(opts: {
    readonly limit: number;
    readonly windowMs: number;
    readonly maxKeys?: number;
  }) {
    this.limit = opts.limit;
    this.windowMs = opts.windowMs;
    this.maxKeys = opts.maxKeys ?? 10_000;
  }

  /** 是否还有余量；不计数。 */
  allows(key: string, nowMs: MonotonicMs): boolean {
    this.roll(nowMs);
    const current = this.counts.get(key);
    if (current === undefined && this.counts.size >= this.maxKeys) return false;
    return (current ?? 0) < this.limit;
  }

  record(key: string, nowMs: MonotonicMs): void {
    this.roll(nowMs);
    const current = this.counts.get(key);
    if (current === undefined && this.counts.size >= this.maxKeys) return;
    this.counts.set(key, (current ?? 0) + 1);
  }

  tryAcquire(key: string, nowMs: MonotonicMs): boolean {
    if (!this.allows(key, nowMs)) return false;
    this.record(key, nowMs);
    return true;
  }

  private roll(nowMs: MonotonicMs): void {
    if (nowMs - this.windowStartMs >= this.windowMs) {
      this.windowStartMs = nowMs;
      this.counts.clear();
    }
  }
}
