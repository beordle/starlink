import { PROTOCOL_LIMITS } from "@starlink/gateway-contracts/contracts";
import type { PtsCommitBatch, PushSignal } from "@starlink/gateway-contracts/contracts";

export interface NativeProviderTurnInspection {
  readonly status: "completed" | "failed" | "running" | "unknown";
  readonly resultText?: string;
}

export type AbortStartingTurnResult =
  | { readonly outcome: "terminated" }
  | { readonly outcome: "already_completed"; readonly resultText?: string }
  | { readonly outcome: "unknown" };

export interface ProviderAdapter {
  startTurn(input: {
    executionKey: string;
    nativeThreadRef: string;
    runId: string;
    runAttemptId: string;
    prompt: string;
  }): void;
  interruptTurn(input: {
    nativeThreadRef: string;
    runId: string;
    runAttemptId: string;
    cancelledInteractionIds?: readonly string[];
  }): void;
  abortStartingTurn(input: {
    nativeThreadRef: string;
    runId: string;
    runAttemptId: string;
    reason: "early_stop_timeout";
  }): AbortStartingTurnResult;
  applyDecision(input: {
    nativeThreadRef: string;
    runId: string;
    interactionId: string;
    optionId: string;
  }): void;
  inspectTurnAfterCrash(input: {
    executionKey: string;
    nativeThreadRef: string;
    runId: string;
    runAttemptId: string;
  }): NativeProviderTurnInspection;
}

export class CommandOutputHub {
  private readonly maxEntries: number;
  private readonly maxSubscribersPerKey: number;
  private readonly tails = new Map<string, string>();
  private readonly subscribers = new Map<
    string,
    Set<{ pendingAppend: string; pendingBytes: number; needsReplace: boolean }>
  >();

  constructor(opts?: { readonly maxEntries?: number; readonly maxSubscribersPerKey?: number }) {
    this.maxEntries = Math.max(1, opts?.maxEntries ?? 256);
    this.maxSubscribersPerKey = Math.max(1, opts?.maxSubscribersPerKey ?? 32);
  }

  get entryCount(): number {
    return this.tails.size;
  }

  append(conversationId: string, itemId: string, chunk: string): void {
    const key = `${conversationId}\u0000${itemId}`;
    const chunkBytes = Buffer.byteLength(chunk, "utf8");
    const nextTail = (this.tails.get(key) ?? "") + chunk;
    // 刷新 LRU 位置，并严格控制缓存条目上限。
    this.tails.delete(key);
    this.tails.set(key, nextTail.slice(-64 * 1024));
    while (this.tails.size > this.maxEntries) {
      let evicted = false;
      for (const candidate of this.tails.keys()) {
        if ((this.subscribers.get(candidate)?.size ?? 0) === 0) {
          this.tails.delete(candidate);
          evicted = true;
          break;
        }
      }
      if (!evicted) {
        const oldest = this.tails.keys().next().value;
        if (oldest === undefined) break;
        this.tails.delete(oldest);
      }
    }
    for (const sub of this.subscribers.get(key) ?? []) {
      if (!sub.needsReplace) {
        sub.pendingAppend += chunk;
        sub.pendingBytes += chunkBytes;
        if (sub.pendingBytes > PROTOCOL_LIMITS.COMMAND_OUTPUT_MAX_APPEND_BYTES) {
          sub.needsReplace = true;
          sub.pendingAppend = "";
          sub.pendingBytes = 0;
        }
      }
    }
  }

  subscribe(conversationId: string, itemId: string) {
    const key = `${conversationId}\u0000${itemId}`;
    const sub = { pendingAppend: "", pendingBytes: 0, needsReplace: true };
    let set = this.subscribers.get(key);
    if (!set) {
      set = new Set();
      this.subscribers.set(key, set);
    }
    while (set.size >= this.maxSubscribersPerKey) {
      const oldestSub = set.values().next().value;
      if (!oldestSub) break;
      set.delete(oldestSub);
    }
    set.add(sub);
    return {
      pollFrame: (): { mode: "replace" | "append"; text: string } | null => {
        if (sub.needsReplace) {
          sub.needsReplace = false;
          sub.pendingAppend = "";
          sub.pendingBytes = 0;
          return { mode: "replace", text: this.tails.get(key) ?? "" };
        }
        if (sub.pendingBytes > 0) {
          const text = sub.pendingAppend;
          sub.pendingAppend = "";
          sub.pendingBytes = 0;
          return { mode: "append", text };
        }
        return null;
      },
      unsubscribe: () => {
        set?.delete(sub);
        if (set && set.size === 0) {
          this.subscribers.delete(key);
        }
      },
    };
  }
}

export interface AgentHostListeners {
  onCommittedBatch?: (input: {
    agentId: string;
    accountId: string;
    eventLogId: string;
    prevPts: number;
    batch: PtsCommitBatch;
  }) => void;
  onEventLogRotated?: (input: {
    agentId: string;
    accountId: string;
    eventLogId: string;
    headPts: number;
  }) => void;
  onPushSignal?: (signal: PushSignal) => void;
}

export interface SyncMeta {
  readonly eventLogId: string;
  readonly lastPts: number;
  readonly minRetainedPts: number;
  readonly publishedPts: number;
}

/**
 * Single shared SSOT predicate for blocking attempt incidents (v3.5 Probes 05 & 06):
 * Used identically by `isConversationQueueHeld`, `readConversationRecoveryTargets`, `getDifference`, and `resumeConversationQueue`.
 */
export const BLOCKING_ATTEMPT_INCIDENT_SQL = `(
    status IN ('unknown', 'needs_user_confirmation')
    OR (status = 'failed' AND (failure_reason = 'CRASH_LOOP_ABORTED' OR side_effect_may_have_started = 1))
  )`;
