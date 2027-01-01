import { createHash } from "node:crypto";
import {
  PROTOCOL_LIMITS,
  ProtocolInvariantError,
  jsonEscapedStringBytes,
  projectBoundedNativeThreadRef,
  type BlobRef,
  type ConversationFolder,
  type ConversationSummaryView,
  type ConversationSyncMode,
  type ProviderCapabilities,
  type PtsDomainEvent,
  type RunStatus,
  type TimelineItemPayload,
  type TimelineItemView,
} from "@starlink/gateway-contracts/contracts";

export function sliceUnicodeCodePoints(text: string, maxCodePoints: number): string {
  const out: string[] = [];
  for (const ch of text) {
    if (out.length >= maxCodePoints) break;
    out.push(ch);
  }
  return out.join("");
}

export function truncateTextToEscapedByteBudget(rawText: string, maxEscapedBytes: number): string {
  if (maxEscapedBytes <= 0) return "";
  if (jsonEscapedStringBytes(rawText) <= maxEscapedBytes) {
    return rawText;
  }
  const ellipsisBytes = jsonEscapedStringBytes("…");
  if (maxEscapedBytes < ellipsisBytes) {
    return "";
  }
  let remaining = maxEscapedBytes - ellipsisBytes;
  const cps: string[] = [];
  for (const ch of rawText) {
    const cost = jsonEscapedStringBytes(ch);
    if (cost > remaining) break;
    remaining -= cost;
    cps.push(ch);
  }
  return `${cps.join("")}…`;
}

export function assertConversationTitleSize(title: string): void {
  const escapedBytes = Buffer.byteLength(JSON.stringify(title), "utf8") - 2;
  if (escapedBytes > PROTOCOL_LIMITS.MAX_CONVERSATION_TITLE_BYTES) {
    throw new ProtocolInvariantError(
      "CONVERSATION_TITLE_TOO_LARGE",
      `Conversation title JSON UTF-8 size (${escapedBytes}B) exceeds MAX_CONVERSATION_TITLE_BYTES (${PROTOCOL_LIMITS.MAX_CONVERSATION_TITLE_BYTES}B)`,
      false,
    );
  }
}

export function boundConversationTitleForSummary(
  rawTitle: string,
  maxEscapedBytes: number = PROTOCOL_LIMITS.MAX_CONVERSATION_TITLE_BYTES,
): string {
  return truncateTextToEscapedByteBudget(rawTitle, maxEscapedBytes);
}

/**
 * v4.9 Probe A Canonical Prompt vs. Bounded `<= 4KiB` Inline Preview Projection:
 * - `runs.prompt_text` always preserves the verbatim prompt character-for-character (used for execution & `getRunPromptDetail`).
 * - `timeline_items` stores a `user_message` projection guaranteed `<= MAX_INLINE_PAYLOAD_BYTES` (4,096 UTF-8 bytes including JSON escapes).
 * - When truncation occurs, attaches an `agent-local` `fullTextBlob` carrying the exact SHA-256 and UTF-8 byte length so clients can
 *   detect truncation and inspect the full prompt (`getRunPromptDetail` / `inspectRunFullPrompt`) before confirming DR recovery.
 */
export function buildUserMessagePayload(
  promptText: string,
  runId: string,
): Extract<TimelineItemPayload, { kind: "user_message" }> {
  const limit = PROTOCOL_LIMITS.MAX_INLINE_PAYLOAD_BYTES;
  const inlineFull: Extract<TimelineItemPayload, { kind: "user_message" }> = {
    kind: "user_message",
    textPreview: promptText,
  };
  if (Buffer.byteLength(JSON.stringify(inlineFull), "utf8") <= limit) {
    return inlineFull;
  }

  const promptSha = createHash("sha256").update(promptText, "utf8").digest("hex");
  const fullTextBlob: BlobRef = {
    blobId:
      jsonEscapedStringBytes(runId) <= PROTOCOL_LIMITS.MAX_COMPACT_ATTEMPT_RUN_ID_BYTES
        ? `run_prompt:id:${runId}`
        : `run_prompt:sha256:${promptSha}`,
    sha256: promptSha,
    mime: "text/plain;charset=utf-8",
    sizeBytes: Buffer.byteLength(promptText, "utf8"),
    storageScope: "agent-local",
  };
  const buildTruncated = (
    prefix: string,
  ): Extract<TimelineItemPayload, { kind: "user_message" }> => ({
    kind: "user_message",
    textPreview: `${prefix}…`,
    fullTextBlob,
  });

  let remaining = limit - Buffer.byteLength(JSON.stringify(buildTruncated("")), "utf8");
  const codePoints: string[] = [];
  for (const char of promptText) {
    const cost = Buffer.byteLength(JSON.stringify(char), "utf8") - 2;
    if (cost > remaining) break;
    remaining -= cost;
    codePoints.push(char);
  }
  while (
    codePoints.length > 0 &&
    Buffer.byteLength(JSON.stringify(buildTruncated(codePoints.join(""))), "utf8") > limit
  ) {
    codePoints.pop();
  }
  return buildTruncated(codePoints.join(""));
}

export function normalizeInlinePayloadToLimit(payload: TimelineItemPayload): TimelineItemPayload {
  const limit = PROTOCOL_LIMITS.MAX_INLINE_PAYLOAD_BYTES;
  if (Buffer.byteLength(JSON.stringify(payload), "utf8") <= limit) {
    return payload;
  }
  if (payload.kind === "assistant_message") {
    const buildCandidate = (preview: string): TimelineItemPayload => ({
      ...payload,
      textPreview: preview,
    });
    const baseBytes = Buffer.byteLength(JSON.stringify(buildCandidate("")), "utf8");
    const allowed = Math.max(0, limit - baseBytes);
    let fitted = buildCandidate(truncateTextToEscapedByteBudget(payload.textPreview, allowed));
    while (
      (fitted as Extract<TimelineItemPayload, { kind: "assistant_message" }>).textPreview.length >
        0 &&
      Buffer.byteLength(JSON.stringify(fitted), "utf8") > limit
    ) {
      const cur = (fitted as Extract<TimelineItemPayload, { kind: "assistant_message" }>)
        .textPreview;
      const cps = Array.from(cur.endsWith("…") ? cur.slice(0, -1) : cur);
      cps.pop();
      fitted = buildCandidate(cps.length > 0 ? `${cps.join("")}…` : "");
    }
    return fitted;
  }
  if (payload.kind === "command_rejected_notice") {
    const buildCandidate = (reason: string): TimelineItemPayload => ({
      ...payload,
      reasonText: reason,
    });
    const baseBytes = Buffer.byteLength(JSON.stringify(buildCandidate("")), "utf8");
    const allowed = Math.max(0, limit - baseBytes);
    return buildCandidate(truncateTextToEscapedByteBudget(payload.reasonText, allowed));
  }
  return payload;
}

export function assertPayloadSize(payload: TimelineItemPayload): string {
  const serialized = JSON.stringify(payload);
  const bytes = Buffer.byteLength(serialized, "utf8");
  if (bytes > PROTOCOL_LIMITS.MAX_INLINE_PAYLOAD_BYTES) {
    throw new ProtocolInvariantError(
      "INLINE_PAYLOAD_TOO_LARGE",
      `Timeline item payload (${bytes}B) exceeds MAX_INLINE_PAYLOAD_BYTES (${PROTOCOL_LIMITS.MAX_INLINE_PAYLOAD_BYTES}B)`,
    );
  }
  return serialized;
}

export function assembleConversationSummaryView(input: {
  agentId: string;
  row: Record<string, unknown>;
  nonTerminal: readonly { runId: string; attemptId: string | null; derived: RunStatus }[];
  queueHeld: boolean;
}): ConversationSummaryView {
  const { agentId, row, nonTerminal, queueHeld } = input;
  const active = nonTerminal.find((r) => r.derived !== "queued") ?? nonTerminal[0] ?? null;
  const queuedCount = nonTerminal.filter((r) => r.derived === "queued").length;
  return {
    agentId,
    conversationId: String(row.conversation_id),
    accountId: String(row.account_id),
    providerInstanceId: String(row.default_provider_instance_id),
    providerKind: String(row.provider_kind),
    nativeThreadRef: projectBoundedNativeThreadRef(String(row.default_native_thread_ref)),
    capabilities: JSON.parse(String(row.capabilities_json)) as ProviderCapabilities,
    folder: row.folder as ConversationFolder,
    title: boundConversationTitleForSummary(String(row.title)),
    pinOrder: Number(row.pin_order),
    muted: Number(row.muted) === 1,
    syncMode: row.sync_mode as ConversationSyncMode,
    deleted: Number(row.deleted) === 1,
    maxConvSeq: Number(row.max_conv_seq),
    maxVisibleSeq: Number(row.max_visible_seq),
    readVisibleSeq: Number(row.read_visible_seq),
    timelineRevision: Number(row.timeline_revision),
    activeRunId: active ? active.runId : null,
    activeRunAttemptId: active ? active.attemptId : null,
    activeRunState: active ? active.derived : "idle",
    queuedRunCount: queuedCount,
    queueHeld,
    lastActivityAtMs: Number(row.last_activity_at_ms),
    lastPreviewText: String(row.last_preview_text),
    updatedPts: Number(row.updated_pts),
  };
}

/**
 * v5.1 Atomic Event + Summary Joint Byte-Budget Fitter (`Probes A & A2`):
 * Canonical `conversations.title` and `conversations.default_native_thread_ref` stay 100% verbatim in Host SQLite.
 * When a minimum atomic batch `[...itemEvents, conv_upsert]` still exceeds `maxBatchBytes` (e.g. `16,000B` title
 * combined with a promoted `3,900B` `runId` appearing in `item.runId`, `payload.runId`, and `summary.activeRunId`),
 * projects `conv_upsert.summary.title` (and `lastPreviewText` if needed) to the exact remaining UTF-8 byte budget!
 */
export function fitEventsConvSummariesToByteBudget(
  events: readonly PtsDomainEvent[],
  maxBatchBytes: number,
): PtsDomainEvent[] {
  if (Buffer.byteLength(JSON.stringify(events), "utf8") <= maxBatchBytes) {
    return [...events];
  }
  const fitted = events.map((ev) => ({ ...ev }));
  for (let i = fitted.length - 1; i >= 0; i -= 1) {
    const ev = fitted[i]!;
    if (ev.eventKind !== "conv_upsert") continue;
    const origSummary = ev.summary;

    const titleCodePoints = Array.from(origSummary.title);
    const makeWithTitle = (cpCount: number, previewText: string): PtsDomainEvent => {
      const nextTitle =
        cpCount >= titleCodePoints.length
          ? origSummary.title
          : cpCount <= 0
            ? ""
            : `${titleCodePoints.slice(0, cpCount).join("")}…`;
      return {
        ...ev,
        summary: {
          ...origSummary,
          title: nextTitle,
          lastPreviewText: previewText,
        },
      };
    };

    fitted[i] = makeWithTitle(0, origSummary.lastPreviewText);
    let targetPreview = origSummary.lastPreviewText;
    if (Buffer.byteLength(JSON.stringify(fitted), "utf8") > maxBatchBytes) {
      targetPreview = "";
      fitted[i] = makeWithTitle(0, targetPreview);
    }

    if (Buffer.byteLength(JSON.stringify(fitted), "utf8") <= maxBatchBytes) {
      let lo = 0;
      let hi = titleCodePoints.length;
      while (lo < hi) {
        const mid = Math.ceil((lo + hi) / 2);
        fitted[i] = makeWithTitle(mid, targetPreview);
        if (Buffer.byteLength(JSON.stringify(fitted), "utf8") <= maxBatchBytes) {
          lo = mid;
        } else {
          hi = mid - 1;
        }
      }
      fitted[i] = makeWithTitle(lo, targetPreview);
    }

    if (Buffer.byteLength(JSON.stringify(fitted), "utf8") <= maxBatchBytes) {
      break;
    }
  }
  return fitted;
}

export function eventsForUpsert(
  summary: ConversationSummaryView,
  item: TimelineItemView,
): PtsDomainEvent[] {
  if (summary.syncMode === "digest_only" || summary.folder === "automation") {
    return [
      {
        eventKind: "conv_upsert",
        conversationId: summary.conversationId,
        targetId: summary.conversationId,
        summary,
      },
    ];
  }
  return [
    {
      eventKind: "item_upsert",
      conversationId: summary.conversationId,
      targetId: item.itemId,
      item,
    },
    {
      eventKind: "conv_upsert",
      conversationId: summary.conversationId,
      targetId: summary.conversationId,
      summary,
    },
  ];
}
