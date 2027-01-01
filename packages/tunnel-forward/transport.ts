/**
 * 隧道传输接口（规范 §9.6）。上层只依赖这里；换传输（例如 QUIC）时上层不改。
 *
 * 流以 Node 的 `Duplex` 表示：可靠有序，写入方在对端来不及消费时自然停下（反压），
 * `destroy(err)` 立即取消并通知对端。帧格式、额度与心跳是具体传输的内部细节。
 */
import type { Duplex } from "node:stream";

import type { ForwardStreamMode, ProtocolInvariantError } from "@starlink/gateway-contracts";

/** 本端打开的流：先收到对端的头，之后读到的都是正文。 */
export interface OutboundTunnelStream extends Duplex {
  /** 对端给出头之前流就结束时以 `ProtocolInvariantError` 拒绝。 */
  readonly responseHead: Promise<unknown>;
}

/** 对端打开的流。 */
export interface InboundTunnelStream extends Duplex {
  /** 来自对端，使用前须校验。 */
  readonly head: unknown;
  /** 送出本端的头；必须先于正文，且只能一次。 */
  respond(head: object): void;
}

export interface TunnelConnection {
  readonly isOpen: boolean;
  readonly activeStreams: number;
  /** 底层尚未写出内核的待发字节数；不支持该指标的实现可省略。 */
  readonly bufferedAmount?: number;
  /** 配额不足时抛出 `QUOTA_EXCEEDED`；连接已断开时抛出 `STREAM_INTERRUPTED`。 */
  openStream(head: object, mode: ForwardStreamMode): OutboundTunnelStream;
  /** 按序送达的短消息，不参与流控；连接已断开时丢弃。 */
  sendMessage(text: string): void;
  /** 连接已由别处关闭或即将关闭：立即以 `reason` 结束全部流，此后不再开流。 */
  abort(reason: ProtocolInvariantError): void;
}

export interface TunnelConnectionHandlers {
  /** 不提供则拒绝对端开流。 */
  readonly onStream?: (stream: InboundTunnelStream) => void;
  readonly onMessage: (text: string) => void;
  /** 只调用一次；没传完的流都已结束，已传完的仍可读完。 */
  readonly onClosed: () => void;
}
