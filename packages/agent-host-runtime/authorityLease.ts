/**
 * 云端宿主机认领外部副作用的租约（规范 §6.6 第 4 点）。
 *
 * 网关停不掉失联的旧实例，只能靠旧实例自己到期停手，因此有效期只能算短、不能算长：
 * 从本机发出“被网关确认的那一帧”的时刻起算，网络延迟只会缩短租约。
 * 单调时钟与系统时钟都要在期内，任何一个跳变都按过期处理。
 */
import { AUTHORITY_LEASE_MS, type MonotonicMs, type WallClockMs } from "@starlink/gateway-contracts";

export interface LeaseInstant {
  readonly monotonicMs: MonotonicMs;
  readonly wallMs: WallClockMs;
}
type Instant = LeaseInstant;

/** 只需记住最近几次应答；更早的早已不足以续租。 */
const MAX_REMEMBERED_PONGS = 16;

export class AuthorityLease {
  private readonly leaseMs: number;
  private readonly clock: () => Instant;
  private readonly pongs = new Map<string, Instant>();
  private startedAt: Instant | null = null;
  private abandoned = false;

  constructor(opts: { readonly leaseMs?: number; readonly clock: () => Instant }) {
    this.leaseMs = opts.leaseMs ?? AUTHORITY_LEASE_MS;
    this.clock = opts.clock;
  }

  now(): Instant {
    return this.clock();
  }

  recordPong(nonce: string): void {
    this.pongs.set(nonce, this.clock());
    if (this.pongs.size > MAX_REMEMBERED_PONGS) {
      this.pongs.delete(this.pongs.keys().next().value!);
    }
  }

  renewFromPong(nonce: string): void {
    const sentAt = this.pongs.get(nonce);
    if (sentAt) this.renewFrom(sentAt);
  }

  renewFrom(sentAt: Instant): void {
    if (!this.startedAt || sentAt.monotonicMs > this.startedAt.monotonicMs) this.startedAt = sentAt;
  }

  /** 不可恢复：放弃之后只能以新的启动授权重新开始。 */
  abandon(): void {
    this.abandoned = true;
  }

  isHeld(): boolean {
    if (this.abandoned || !this.startedAt) return false;
    const now = this.clock();
    const elapsed = [
      now.monotonicMs - this.startedAt.monotonicMs,
      now.wallMs - this.startedAt.wallMs,
    ];
    return elapsed.every((ms) => ms >= 0 && ms < this.leaseMs);
  }
}
