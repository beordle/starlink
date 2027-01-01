/**
 * 云端大脑的忙闲，以及编排方据此启停大脑的接口（规范 §6.7 第 5 点）。
 * 两处都只传“现在是什么样”，丢失或重启之后重新发一次即可。
 */

/**
 * 云端宿主机在每次连上、以及以下任意一项变化后发送。必须先于引起变化的那条指令的应答，
 * 网关才不会在“指令已结算”与“大脑正忙”之间看到一段空档。
 */
export interface HostStateFrame {
  readonly type: "SOUTH_HOST_STATE";
  /** 本地还有会自行继续的任务：执行中、等待审批或排队中。等用户确认才继续的不算。 */
  readonly busy: boolean;
  /** 本地数据的最新位置；大脑休眠后，网关据此判断客户端是否还缺内容。 */
  readonly eventLogId: string;
  readonly headPts: number;
}

export interface CloudAgentState {
  readonly agentId: string;
  /** 已解绑：停止大脑，且不再启动。 */
  readonly revoked: boolean;
  /**
   * 用户何时解绑了它（网关时钟），没有解绑过为 `null`。删除数据只以此为准，不看 `revoked`：
   * 凭证也可能因升级或运维而作废，那不是用户要求删除。
   */
  readonly unboundAtMs: number | null;
  /** 大脑此刻是否必须运行。编排方不另存这个判断。 */
  readonly needed: boolean;
  /** `needed` 为假时，从何时起无事可做（网关时钟）。 */
  readonly idleSinceMs: number;
}

/** 总是该编排方的全部 Agent。带上次的 `version` 来问，则等到有变化或超时才返回。 */
export interface CloudAgentStates {
  readonly version: string;
  readonly serverNowMs: number;
  readonly agents: readonly CloudAgentState[];
}

/** 用户主动读取大脑里的内容之后，让它继续运行多久。 */
export const WAKE_REQUEST_MS = 60_000;
