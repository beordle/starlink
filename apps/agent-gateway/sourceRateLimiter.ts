import { asMonotonicMs, type MonotonicMs } from "@starlink/gateway-contracts";

/** 对尚未鉴权的请求按来源地址限流：固定窗口计数，窗口结束即遗忘。 */
export class SourceRateLimiter {
  private readonly limit: number;
  private readonly windowMs: number;
  private windowStartMs: MonotonicMs = asMonotonicMs(0);
  private readonly counts = new Map<string, number>();

  constructor(opts: { readonly limit: number; readonly windowMs: number }) {
    this.limit = opts.limit;
    this.windowMs = opts.windowMs;
  }

  /** 是否还有余量；不计数。 */
  allows(key: string, nowMs: MonotonicMs): boolean {
    this.roll(nowMs);
    return (this.counts.get(key) ?? 0) < this.limit;
  }

  record(key: string, nowMs: MonotonicMs): void {
    this.roll(nowMs);
    this.counts.set(key, (this.counts.get(key) ?? 0) + 1);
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
