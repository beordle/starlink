/**
 * 云端大脑向网关报告自己的忙闲与数据位置（规范 §6.7 第 5 点）。
 * 只决定“有没有新东西要说”；调用方持有宿主机的锁，并按发送顺序送出。
 */
import type { HostStateFrame } from "@starlink/gateway-contracts";

import type { AgentHostRuntime } from "./kernel.ts";

export class HostStateReporter {
  private readonly kernel: AgentHostRuntime;
  private sent = "";

  constructor(kernel: AgentHostRuntime) {
    this.kernel = kernel;
  }

  /** 新连接上还什么都没说过。 */
  reset(): void {
    this.sent = "";
  }

  /** 与这条连接上最近一次报告相比没有变化时返回 `null`。忙的时候数据一直在变，不逐次报告。 */
  next(): HostStateFrame | null {
    const busy = this.kernel.hasUnfinishedWork();
    const { eventLogId, lastPts: headPts } = this.kernel.syncMeta;
    const key = busy ? "busy" : `${eventLogId}:${headPts}`;
    if (key === this.sent) return null;
    this.sent = key;
    return { type: "SOUTH_HOST_STATE", busy, eventLogId, headPts };
  }
}
