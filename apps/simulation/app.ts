/** 手机 App 中 SDK 之外的那部分：打开时逐个同步 Agent，并让每个会话的时间线保持完整。 */
import type { AmgMobileWebSdk } from "@starlink/gateway-contracts";

/** 连不上时 SDK 会自己重试，App 只需在快照变化时看看还缺什么。 */
export const runApp = (sdk: AmgMobileWebSdk, agents: readonly string[]): void => {
  const loading = new Set<string>();
  const loadMissing = (): void => {
    for (const { agentId, conversationId, maxConvSeq } of sdk.getSnapshot().conversations) {
      if (loading.has(conversationId)) continue;
      if (sdk.getTimelineItems(agentId, conversationId).length >= maxConvSeq) continue;
      loading.add(conversationId);
      // 大脑休眠时这次读取会失败并唤醒它；它上线后 SDK 重新同步，快照随之变化，再取一次。
      sdk
        .loadTimelineRange(agentId, conversationId, 1, maxConvSeq)
        .catch(() => {})
        .finally(() => loading.delete(conversationId));
    }
  };
  sdk.subscribe(loadMissing);
  for (const agentId of agents) sdk.syncAgent(agentId).catch(() => {});
  sdk.connect().catch(() => {});
};
