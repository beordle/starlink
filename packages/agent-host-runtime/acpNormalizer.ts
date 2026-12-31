import { createHash } from "node:crypto";
import {
  type InteractionOption,
  jsonEscapedStringBytes,
  normalizeAcpPermissionKind,
} from "@starlink/gateway-contracts/contracts";

export type AcpSessionLifecycleState = "idle" | "running" | "requires_action" | "unknown";

export type AcpV2ReplayCursor =
  | string
  | {
      readonly type: string;
      readonly [key: string]: unknown;
    };

export type NormalizedProviderEvent =
  | { readonly type: "session_authenticated"; readonly methodUsed: "authenticate" | "auth/login" }
  | {
      readonly type: "session_state_synchronized";
      readonly sessionId: string;
      readonly state: AcpSessionLifecycleState;
    }
  | {
      readonly type: "session_restored";
      readonly sessionId: string;
      readonly droppedReplayUpdates: number;
      readonly synchronizedState?: AcpSessionLifecycleState;
    }
  | {
      readonly type: "session_restore_failed";
      readonly sessionId: string;
      readonly code: number;
      readonly message: string;
    }
  | { readonly type: "prompt_accepted"; readonly messageId: string }
  | { readonly type: "turn_started" }
  | { readonly type: "output_delta"; readonly text: string }
  | {
      readonly type: "interaction_requested";
      readonly interactionId: string;
      readonly externalInteractionId?: string;
      readonly rpcRequestId: string | number;
      readonly sessionId: string;
      readonly connectionEpoch: number;
      readonly promptPreview: string;
      readonly options: readonly InteractionOption[];
    }
  | { readonly type: "turn_completed"; readonly textPreview: string }
  | { readonly type: "turn_cancelled" }
  | {
      readonly type: "turn_failed";
      readonly failureReason: "usage_limit" | "auth_required" | "general";
      readonly message: string;
    };

export type AcpJsonRpcFrame =
  | {
      readonly jsonrpc: "2.0";
      readonly id: string | number;
      readonly method: string;
      readonly params?: Record<string, unknown>;
    }
  | {
      readonly jsonrpc: "2.0";
      readonly method: string;
      readonly params?: Record<string, unknown>;
    }
  | {
      readonly jsonrpc: "2.0";
      readonly id: string | number;
      readonly result: Record<string, unknown>;
    }
  | {
      readonly jsonrpc: "2.0";
      readonly id: string | number;
      readonly error: { readonly code: number; readonly message: string };
    };

/**
 * Version-isolated ACP Lifecycle Normalizer (`AcpV1Session` vs `AcpV2Session`).
 * - Always allocates a host-owned `interactionId` bound to `(providerInstanceId, connectionEpoch, sessionId, typedRpcId, inboundSeq)`;
 *   untrusted external `params.interactionId` is preserved solely as non-key metadata `externalInteractionId` (Probes E & F).
 * - Preserves JSON-RPC 2.0 `id` runtime type (`number` vs `string`) verbatim on permission responses.
 * - Normalizes ACP `PermissionOption.kind` into `InteractionOption.effect` (`grant | deny | unknown`).
 * - Ignores historical/repeated `state_update: idle` snapshots carrying a prior turn's `lastStopReason`.
 */
export class AcpLifecycleNormalizer {
  private static nextNormalizerSeq = 1;

  readonly protocolVersion: 1 | 2;
  readonly providerInstanceId: string;
  private currentConnectionEpoch: number;
  readonly outgoingFrames: AcpJsonRpcFrame[] = [];
  readonly emittedEvents: NormalizedProviderEvent[] = [];

  private nextRpcId = 1;
  private nextInboundPermissionSeq = 1;
  private authInFlightId: number | null = null;
  private restoreInFlightId: number | null = null;
  private droppedReplayCount = 0;
  private restoringSessionId = "";
  private activeSessionId: string | null = null;
  private synchronizedRestoreState: AcpSessionLifecycleState | undefined = undefined;
  private activePromptRpcId: number | null = null;
  private turnOpen = false;
  private turnStartedEmitted = false;
  private acceptedMessageId: string | null = null;
  private cancelRequestedForTurn = false;
  private foregroundActivityObserved = false;
  private accumulatedText = "";
  private readonly openPermissionRpcByInteractionId = new Map<
    string,
    { readonly connectionEpoch: number; readonly sessionId: string; readonly rpcId: string | number }
  >();

  constructor(
    negotiatedVersion: 1 | 2,
    opts?: { readonly providerInstanceId?: string; readonly connectionEpoch?: number },
  ) {
    this.protocolVersion = negotiatedVersion;
    const seq = AcpLifecycleNormalizer.nextNormalizerSeq++;
    this.providerInstanceId = opts?.providerInstanceId ?? `acpinst_${seq}`;
    this.currentConnectionEpoch = opts?.connectionEpoch ?? seq;
  }

  get connectionEpoch(): number {
    return this.currentConnectionEpoch;
  }

  rotateConnectionEpoch(nextEpoch?: number): number {
    this.currentConnectionEpoch =
      nextEpoch !== undefined && nextEpoch > this.currentConnectionEpoch
        ? nextEpoch
        : this.currentConnectionEpoch + 1;
    this.openPermissionRpcByInteractionId.clear();
    return this.currentConnectionEpoch;
  }

  private allocId(): number {
    return this.nextRpcId++;
  }

  beginAuth(authMethodId: string): number {
    const id = this.allocId();
    this.authInFlightId = id;
    const method = this.protocolVersion === 2 ? "auth/login" : "authenticate";
    this.outgoingFrames.push({
      jsonrpc: "2.0",
      id,
      method,
      params: { methodId: authMethodId },
    });
    return id;
  }

  beginRestoreSession(input: {
    sessionId: string;
    cwd: string;
    replayFrom?: AcpV2ReplayCursor;
    replayFromCursor?: AcpV2ReplayCursor;
  }): number {
    const id = this.allocId();
    this.restoreInFlightId = id;
    this.droppedReplayCount = 0;
    this.restoringSessionId = input.sessionId;
    this.activeSessionId = input.sessionId;
    this.synchronizedRestoreState = undefined;
    this.openPermissionRpcByInteractionId.clear();
    const replayCursor = input.replayFrom ?? input.replayFromCursor;
    if (this.protocolVersion === 2) {
      this.outgoingFrames.push({
        jsonrpc: "2.0",
        id,
        method: "session/resume",
        params: {
          sessionId: input.sessionId,
          cwd: input.cwd,
          ...(replayCursor !== undefined ? { replayFrom: replayCursor } : {}),
        },
      });
    } else {
      this.outgoingFrames.push({
        jsonrpc: "2.0",
        id,
        method: "session/load",
        params: { sessionId: input.sessionId, cwd: input.cwd, mcpServers: [] },
      });
    }
    return id;
  }

  private static parseAcpV2LifecycleState(
    update: Record<string, unknown>,
  ): AcpSessionLifecycleState {
    const raw = String(update.state ?? update.status ?? "unknown");
    if (raw === "idle" || raw === "running" || raw === "requires_action") {
      return raw;
    }
    return "unknown";
  }

  sendPrompt(input: { sessionId: string; text: string }): number {
    const id = this.allocId();
    this.activeSessionId = input.sessionId;
    this.activePromptRpcId = id;
    this.turnOpen = true;
    this.turnStartedEmitted = false;
    this.acceptedMessageId = null;
    this.cancelRequestedForTurn = false;
    this.foregroundActivityObserved = false;
    this.accumulatedText = "";
    this.outgoingFrames.push({
      jsonrpc: "2.0",
      id,
      method: "session/prompt",
      params: {
        sessionId: input.sessionId,
        prompt: [{ type: "text", text: input.text }],
      },
    });
    return id;
  }

  sendCancel(input: { sessionId: string; cancelledInteractionIds?: readonly string[] }): void {
    if (this.turnOpen && (this.activeSessionId === null || this.activeSessionId === input.sessionId)) {
      this.cancelRequestedForTurn = true;
    }
    for (const ixId of input.cancelledInteractionIds ?? [...this.openPermissionRpcByInteractionId.keys()]) {
      const binding = this.openPermissionRpcByInteractionId.get(ixId);
      if (
        binding !== undefined &&
        binding.connectionEpoch === this.currentConnectionEpoch &&
        binding.sessionId === input.sessionId
      ) {
        this.openPermissionRpcByInteractionId.delete(ixId);
        this.outgoingFrames.push({
          jsonrpc: "2.0",
          id: binding.rpcId,
          result: { outcome: { outcome: "cancelled" } },
        });
      }
    }
    this.outgoingFrames.push({
      jsonrpc: "2.0",
      method: "session/cancel",
      params: { sessionId: input.sessionId },
    });
  }

  replyPermissionSelected(
    interactionId: string,
    optionId: string,
    expected?: { readonly connectionEpoch?: number; readonly sessionId?: string },
  ): boolean {
    const binding = this.openPermissionRpcByInteractionId.get(interactionId);
    if (binding === undefined) return false;
    if (binding.connectionEpoch !== this.currentConnectionEpoch) return false;
    if (
      expected?.connectionEpoch !== undefined &&
      expected.connectionEpoch !== binding.connectionEpoch
    ) {
      return false;
    }
    if (expected?.sessionId !== undefined && expected.sessionId !== binding.sessionId) {
      return false;
    }
    this.openPermissionRpcByInteractionId.delete(interactionId);
    this.outgoingFrames.push({
      jsonrpc: "2.0",
      id: binding.rpcId,
      result: { outcome: { outcome: "selected", optionId } },
    });
    return true;
  }

  ingestFrame(frame: AcpJsonRpcFrame): void {
    // 1. Incoming request from Agent -> Host (`session/request_permission`)
    if ("method" in frame && "id" in frame) {
      if (frame.method === "session/request_permission") {
        const reqSessionId = frame.params?.sessionId;
        if (
          this.activeSessionId !== null &&
          typeof reqSessionId === "string" &&
          reqSessionId !== this.activeSessionId
        ) {
          return;
        }
        if (this.turnOpen) {
          this.foregroundActivityObserved = true;
          if (!this.turnStartedEmitted) {
            this.turnStartedEmitted = true;
            this.emittedEvents.push({ type: "turn_started" });
          }
        }
        const params = frame.params ?? {};
        const sessionKey =
          typeof reqSessionId === "string" && reqSessionId.length > 0
            ? reqSessionId
            : (this.activeSessionId ?? "default");
        const rpcTypeTag =
          typeof frame.id === "number" ? `n${String(frame.id)}` : `s${String(frame.id)}`;
        const inboundSeq = this.nextInboundPermissionSeq++;
        // Host-allocated immutable correlation ID; external `params.interactionId` is metadata only! (Probes E & F)
        // v5.3 Bounded Injective Correlation ID (`<= 256B << MAX_ROUTING_ID_BYTES = 512B`, Probe S2):
        // Preserves human-readable composite ID when `<= 256B`, and switches to a 256-bit SHA-256 domain-separated
        // `~`-suffixed ID when `providerInstanceId` (`<= 512B`) or `sessionKey` (`<= 12KiB+`) is large, so generated
        // ACP approval cards are ALWAYS routable and approvable through Gateway `MAX_ROUTING_ID_BYTES`!
        const rawCompositeId = `acp_perm_${this.providerInstanceId}_e${this.currentConnectionEpoch}_${sessionKey}_${rpcTypeTag}_k${inboundSeq}`;
        const interactionId =
          jsonEscapedStringBytes(rawCompositeId) <= 256
            ? rawCompositeId
            : `acp_perm_h_${createHash("sha256")
                .update(
                  JSON.stringify([
                    this.providerInstanceId,
                    sessionKey,
                    typeof frame.id,
                    String(frame.id),
                  ]),
                  "utf8",
                )
                .digest("hex")}_e${this.currentConnectionEpoch}_k${inboundSeq}~`;
        const externalInteractionId =
          typeof params.interactionId === "string" ? params.interactionId : undefined;

        this.openPermissionRpcByInteractionId.set(interactionId, {
          connectionEpoch: this.currentConnectionEpoch,
          sessionId: sessionKey,
          rpcId: frame.id,
        });
        const rawOpts =
          (params.options as
            | { optionId: string; name: string; kind?: unknown }[]
            | undefined) ?? [];
        const toolCall = params.toolCall as { title?: unknown } | undefined;
        this.emittedEvents.push({
          type: "interaction_requested",
          interactionId,
          ...(externalInteractionId !== undefined ? { externalInteractionId } : {}),
          rpcRequestId: frame.id,
          sessionId: sessionKey,
          connectionEpoch: this.currentConnectionEpoch,
          promptPreview: String(params.title ?? toolCall?.title ?? "Permission requested"),
          options: rawOpts.map((o) => ({
            id: o.optionId,
            label: o.name,
            effect: normalizeAcpPermissionKind(o.kind),
          })),
        });
      }
      return;
    }

    // 2. Incoming notification from Agent -> Host (`session/update`)
    if ("method" in frame) {
      if (frame.method === "session/update") {
        const notifSessionId = frame.params?.sessionId;
        const expectedSessionId =
          this.restoreInFlightId !== null ? this.restoringSessionId : this.activeSessionId;
        if (
          expectedSessionId !== null &&
          expectedSessionId !== "" &&
          typeof notifSessionId === "string" &&
          notifSessionId !== expectedSessionId
        ) {
          return;
        }
        const update = (frame.params?.update as Record<string, unknown> | undefined) ?? {};
        const updateKind = String(update.sessionUpdate ?? update.type ?? "");

        if (this.restoreInFlightId !== null) {
          if (this.protocolVersion === 2 && updateKind === "state_update") {
            const snapState = AcpLifecycleNormalizer.parseAcpV2LifecycleState(update);
            this.synchronizedRestoreState = snapState;
            this.emittedEvents.push({
              type: "session_state_synchronized",
              sessionId: this.restoringSessionId,
              state: snapState,
            });
            return;
          }
          this.droppedReplayCount += 1;
          return;
        }

        if (updateKind === "tool_call" || updateKind === "tool_call_update") {
          if (this.turnOpen) {
            this.foregroundActivityObserved = true;
            if (!this.turnStartedEmitted) {
              this.turnStartedEmitted = true;
              this.emittedEvents.push({ type: "turn_started" });
            }
          }
          return;
        }

        if (updateKind === "agent_message_chunk") {
          if (this.turnOpen) {
            this.foregroundActivityObserved = true;
            if (!this.turnStartedEmitted) {
              this.turnStartedEmitted = true;
              this.emittedEvents.push({ type: "turn_started" });
            }
          }
          const delta = String((update.content as { text?: string } | undefined)?.text ?? "");
          this.accumulatedText += delta;
          this.emittedEvents.push({ type: "output_delta", text: delta });
          return;
        }

        if (this.protocolVersion === 2 && updateKind === "state_update") {
          const state = AcpLifecycleNormalizer.parseAcpV2LifecycleState(update);
          if ((state === "running" || state === "requires_action") && this.turnOpen) {
            this.foregroundActivityObserved = true;
            if (!this.turnStartedEmitted) {
              this.turnStartedEmitted = true;
              this.emittedEvents.push({ type: "turn_started" });
            }
          } else if (state === "idle" && this.turnOpen) {
            const explicitStopReason = update.stopReason ?? update.lastStopReason;
            const attributedMessageId =
              typeof update.messageId === "string"
                ? update.messageId
                : typeof update.lastMessageId === "string"
                  ? update.lastMessageId
                  : null;
            const matchesAcceptedPrompt =
              this.acceptedMessageId !== null && attributedMessageId === this.acceptedMessageId;
            const isActiveCancelIdle =
              this.cancelRequestedForTurn && String(explicitStopReason ?? "") === "cancelled";

            if (this.foregroundActivityObserved || matchesAcceptedPrompt || isActiveCancelIdle) {
              this.turnOpen = false;
              this.acceptedMessageId = null;
              this.cancelRequestedForTurn = false;
              this.foregroundActivityObserved = false;
              this.activePromptRpcId = null;
              this.openPermissionRpcByInteractionId.clear();
              const stopReason = String(explicitStopReason ?? "end_turn");
              if (stopReason === "cancelled") {
                this.emittedEvents.push({ type: "turn_cancelled" });
              } else {
                this.emittedEvents.push({
                  type: "turn_completed",
                  textPreview: this.accumulatedText,
                });
              }
            }
          }
        }
      }
      return;
    }

    // 3. Incoming JSON-RPC response to our outgoing request
    if ("result" in frame) {
      if (this.restoreInFlightId === frame.id) {
        this.restoreInFlightId = null;
        this.emittedEvents.push({
          type: "session_restored",
          sessionId: this.restoringSessionId,
          droppedReplayUpdates: this.droppedReplayCount,
          ...(this.synchronizedRestoreState !== undefined
            ? { synchronizedState: this.synchronizedRestoreState }
            : {}),
        });
        return;
      }

      if (this.activePromptRpcId === frame.id) {
        if (this.protocolVersion === 2) {
          if (this.turnOpen && typeof frame.result.messageId === "string") {
            this.acceptedMessageId = frame.result.messageId;
            this.emittedEvents.push({
              type: "prompt_accepted",
              messageId: frame.result.messageId,
            });
          }
          return;
        }

        if (!this.turnOpen) return;
        if (!this.turnStartedEmitted) {
          this.turnStartedEmitted = true;
          this.emittedEvents.push({ type: "turn_started" });
        }
        this.turnOpen = false;
        this.activePromptRpcId = null;
        this.acceptedMessageId = null;
        this.cancelRequestedForTurn = false;
        this.foregroundActivityObserved = false;
        this.openPermissionRpcByInteractionId.clear();
        const stopReason = String(frame.result.stopReason ?? "end_turn");
        if (stopReason === "cancelled") {
          this.emittedEvents.push({ type: "turn_cancelled" });
        } else {
          this.emittedEvents.push({
            type: "turn_completed",
            textPreview: this.accumulatedText,
          });
        }
        return;
      }

      if (this.authInFlightId === frame.id) {
        this.authInFlightId = null;
        this.emittedEvents.push({
          type: "session_authenticated",
          methodUsed: this.protocolVersion === 2 ? "auth/login" : "authenticate",
        });
      }
      return;
    }

    if ("error" in frame) {
      if (this.restoreInFlightId === frame.id) {
        const failedSessionId = this.restoringSessionId;
        this.restoreInFlightId = null;
        this.droppedReplayCount = 0;
        this.synchronizedRestoreState = undefined;
        this.emittedEvents.push({
          type: "session_restore_failed",
          sessionId: failedSessionId,
          code: frame.error.code,
          message: frame.error.message,
        });
        return;
      }

      if (this.authInFlightId === frame.id) {
        this.authInFlightId = null;
        this.emittedEvents.push({
          type: "turn_failed",
          failureReason: "auth_required",
          message: frame.error.message,
        });
        return;
      }

      if (this.activePromptRpcId === frame.id && this.turnOpen) {
        this.turnOpen = false;
        this.activePromptRpcId = null;
        this.acceptedMessageId = null;
        this.cancelRequestedForTurn = false;
        this.foregroundActivityObserved = false;
        this.openPermissionRpcByInteractionId.clear();
        const isQuota = /quota|rate.?limit|usage.?limit|429/i.test(frame.error.message);
        const isAuth = /auth|unauthorized|401|forbidden|credential/i.test(frame.error.message);
        this.emittedEvents.push({
          type: "turn_failed",
          failureReason: isQuota ? "usage_limit" : isAuth ? "auth_required" : "general",
          message: frame.error.message,
        });
      }
    }
  }

  isTurnStillOpen(): boolean {
    return this.turnOpen;
  }
}
