/**
 * 编译期隔离系统墙钟（`WallClockMs`）与单调时钟（`MonotonicMs`）。
 *
 * 历史缺陷（S3、看门狗误杀）的根因是拿会受 NTP 跳变影响的墙钟去算超时、租约与空闲回收。
 * 两者都是运行期零开销的 `number` 品牌类型：
 * - 允许作为普通 `number` 读取（序列化、SQLite 持久化、差值运算）；
 * - 禁止把 `WallClockMs` 或裸 `number` 传给要求 `MonotonicMs` 的超时/租约/退避/看门狗接口，编译期直接拦截。
 */
declare const WallClockMsBrand: unique symbol;
declare const MonotonicMsBrand: unique symbol;

/** 系统墙钟时间戳（Unix 毫秒），可能因 NTP 校时向前或向后跳变。只用于持久化时间、日志与跨进程签名有效期。 */
export type WallClockMs = number & { readonly [WallClockMsBrand]: "WallClockMs" };

/** 单调递增时钟（毫秒），不受 NTP 跳变影响。所有超时、租约、退避、闲置回收、心跳与看门狗只接受它。 */
export type MonotonicMs = number & { readonly [MonotonicMsBrand]: "MonotonicMs" };

export const asWallClockMs = (ms: number): WallClockMs => ms as WallClockMs;

export const asMonotonicMs = (ms: number): MonotonicMs => ms as MonotonicMs;

export const addMonotonicMs = (base: MonotonicMs, deltaMs: number): MonotonicMs =>
  (base + deltaMs) as MonotonicMs;

export const elapsedMonotonicMs = (later: MonotonicMs, earlier: MonotonicMs): number =>
  later - earlier;
