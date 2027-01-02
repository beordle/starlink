/**
 * Real OS Subprocess ACP Provider Adapter (`opencode acp` v1.1.31 over `stdio` JSON-RPC 2.0).
 *
 * - Spawns real `/opt/homebrew/bin/opencode acp --cwd <workspaceDir>` in a detached POSIX process
 *   group (`detached: true`, `-pgid`) so `abortStartingTurn` and shutdown finalizers reap the entire
 *   process tree (`SIGTERM -> SIGKILL`) with zero orphan child/grandchild processes.
 * - Persists `nativeThreadRef -> realOpenCodeSessionId` in `<workspaceDir>/.amg-acp-sessions.json`
 *   so after a hard `SIGKILL` (`kill -9`) host restart, subsequent turns automatically invoke
 *   real `session/load` (`SessionLoadGate` filtering historical replay frames) before `session/prompt`!
 * - Records every raw inbound & outbound JSON-RPC frame to `goldenTranscriptPath` (`.ndjson`).
 */
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { randomBytes } from "node:crypto";
import * as fs from "node:fs";
import * as path from "node:path";
import { StringDecoder } from "node:string_decoder";

import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Option from "effect/Option";

import { AcpLifecycleNormalizer, type AcpJsonRpcFrame } from "./acpNormalizer.ts";
import type {
  AbortStartingTurnResult,
  NativeProviderTurnInspection,
  ProviderAdapter,
} from "./kernel.ts";
import type { InteractionOption } from "@starlink/gateway-contracts";

export interface ProviderReportCallbackInput {
  readonly reportId: string;
  readonly conversationId: string;
  readonly runId: string;
  readonly runAttemptId: string;
  readonly providerInstanceId: string;
  readonly mutation:
    | { readonly kind: "turn_started" }
    | { readonly kind: "tool_side_effect_started" }
    | {
        readonly kind: "interaction_requested";
        readonly itemId: string;
        readonly interactionId: string;
        readonly providerConnectionEpoch: number;
        readonly promptPreview: string;
        readonly options: readonly InteractionOption[];
      }
    | { readonly kind: "interaction_applied"; readonly itemId: string }
    | {
        readonly kind: "turn_finished";
        readonly outcome: "completed" | "failed" | "interrupted";
        readonly failureReason?: string;
        readonly textPreview: string;
      };
}

export interface StreamOutputCallbackInput {
  readonly conversationId: string;
  readonly runId: string;
  readonly mode: "delta" | "replace" | "reset";
  readonly chunk: string;
}

interface ActiveTurnBinding {
  readonly conversationId: string;
  readonly runId: string;
  readonly runAttemptId: string;
  readonly nativeThreadRef: string;
  realSessionId: string | null;
}

function killProcessGroup(pgid: number, signal: NodeJS.Signals): void {
  try {
    process.kill(-pgid, signal);
  } catch {
    try {
      process.kill(pgid, signal);
    } catch {
      // already exited
    }
  }
}

export class RealOpenCodeAcpProvider implements ProviderAdapter {
  readonly providerInstanceId: string;
  private readonly workspaceDir: string;
  private readonly xdgConfigDir: string;
  private readonly xdgDataDir: string;
  private readonly opencodeBin: string;
  private readonly goldenTranscriptPath?: string;
  private readonly lookupConversationId: (runId: string) => string;
  private readonly onReport: (ev: ProviderReportCallbackInput) => void;
  private readonly onStreamOutput: (ev: StreamOutputCallbackInput) => void;

  private child: ChildProcessWithoutNullStreams | null = null;
  private normalizer: AcpLifecycleNormalizer;
  private initReadyPromise: Promise<void> | null = null;
  private resolveInitReady: (() => void) | null = null;
  private readonly pendingRpcResolvers = new Map<
    number | string,
    { resolve: (res: Record<string, unknown>) => void; reject: (err: Error) => void }
  >();
  private readonly loadedSessionsInCurrentProcess = new Set<string>();
  private readonly activeTurnByNativeThread = new Map<string, ActiveTurnBinding>();
  private readonly activeTurnByRunId = new Map<string, ActiveTurnBinding>();
  private readonly itemIdByInteractionId = new Map<string, string>();
  private sessionRestoreWaiter: (() => void) | null = null;
  private readonly bootNonce = randomBytes(4).toString("hex");
  private reportSeq = 1;
  private cardSeq = 1;
  private rawRpcIdSeq = 10_000;

  constructor(opts: {
    readonly providerInstanceId: string;
    readonly workspaceDir: string;
    readonly xdgConfigDir?: string;
    readonly xdgDataDir?: string;
    readonly opencodeBin?: string;
    readonly goldenTranscriptPath?: string;
    readonly lookupConversationId: (runId: string) => string;
    readonly onReport: (ev: ProviderReportCallbackInput) => void;
    readonly onStreamOutput: (ev: StreamOutputCallbackInput) => void;
  }) {
    this.providerInstanceId = opts.providerInstanceId;
    this.workspaceDir = opts.workspaceDir;
    this.xdgConfigDir = opts.xdgConfigDir ?? path.join(opts.workspaceDir, ".xdg-config");
    this.xdgDataDir = opts.xdgDataDir ?? path.join(opts.workspaceDir, ".xdg-data");
    this.opencodeBin = opts.opencodeBin ?? "opencode";
    this.goldenTranscriptPath = opts.goldenTranscriptPath;
    this.lookupConversationId = opts.lookupConversationId;
    this.onReport = opts.onReport;
    this.onStreamOutput = opts.onStreamOutput;
    fs.mkdirSync(this.workspaceDir, { recursive: true });
    fs.mkdirSync(this.xdgConfigDir, { recursive: true });
    fs.mkdirSync(this.xdgDataDir, { recursive: true });
    this.normalizer = new AcpLifecycleNormalizer(1, {
      providerInstanceId: this.providerInstanceId,
      connectionEpoch: 1,
    });
  }

  get currentPid(): number | null {
    return this.child?.pid ?? null;
  }

  private get sessionMapPath(): string {
    return path.join(this.workspaceDir, ".amg-acp-sessions.json");
  }

  private readPersistedSessionMap(): Record<string, string> {
    try {
      if (!fs.existsSync(this.sessionMapPath)) return {};
      return JSON.parse(fs.readFileSync(this.sessionMapPath, "utf8")) as Record<string, string>;
    } catch {
      return {};
    }
  }

  private writePersistedSession(nativeThreadRef: string, realSessionId: string): void {
    const cur = this.readPersistedSessionMap();
    cur[nativeThreadRef] = realSessionId;
    const tmp = `${this.sessionMapPath}.${process.pid}.${randomBytes(4).toString("hex")}.tmp`;
    const payload = JSON.stringify(cur, null, 2);
    try {
      const fd = fs.openSync(tmp, "wx", 0o600);
      try {
        fs.writeFileSync(fd, payload, "utf8");
        fs.fsyncSync(fd);
      } finally {
        fs.closeSync(fd);
      }
      fs.renameSync(tmp, this.sessionMapPath);
    } catch (err) {
      fs.rmSync(tmp, { force: true });
      throw err;
    }
  }

  private recordTranscript(direction: "host->acp" | "acp->host", frame: unknown): void {
    if (!this.goldenTranscriptPath) return;
    fs.mkdirSync(path.dirname(this.goldenTranscriptPath), { recursive: true });
    fs.appendFileSync(
      this.goldenTranscriptPath,
      `${JSON.stringify({ tsMs: Date.now(), direction, frame })}\n`,
    );
  }

  private writeFrameToChild(frame: AcpJsonRpcFrame): void {
    if (!this.child || !this.child.stdin.writable) {
      throw new Error("ACP subprocess stdin is not writable");
    }
    this.recordTranscript("host->acp", frame);
    this.child.stdin.write(`${JSON.stringify(frame)}\n`);
  }

  private flushNormalizerOutgoing(): void {
    while (this.normalizer.outgoingFrames.length > 0) {
      const f = this.normalizer.outgoingFrames.shift()!;
      this.writeFrameToChild(f);
    }
  }

  private ensureSubprocessStarted(): Promise<void> {
    if (this.child && this.child.exitCode === null && this.child.signalCode === null && this.initReadyPromise) {
      return this.initReadyPromise;
    }

    const nextEpoch = this.normalizer.rotateConnectionEpoch();
    this.normalizer = new AcpLifecycleNormalizer(1, {
      providerInstanceId: this.providerInstanceId,
      connectionEpoch: nextEpoch,
    });
    this.loadedSessionsInCurrentProcess.clear();

    const proc = spawn(this.opencodeBin, ["acp", "--cwd", this.workspaceDir], {
      cwd: this.workspaceDir,
      detached: true,
      env: {
        ...process.env,
        XDG_CONFIG_HOME: this.xdgConfigDir,
        XDG_DATA_HOME: this.xdgDataDir,
      },
      stdio: ["pipe", "pipe", "pipe"],
    });
    this.child = proc;

    const initDeferred = Promise.withResolvers<void>();
    this.initReadyPromise = initDeferred.promise;
    this.resolveInitReady = initDeferred.resolve;

    const MAX_ACP_LINE_BYTES = 16 * 1024 * 1024;
    const decoder = new StringDecoder("utf8");
    let lineBuffer = "";
    proc.stdout.on("data", (chunk: Buffer) => {
      lineBuffer += decoder.write(chunk);
      if (Buffer.byteLength(lineBuffer, "utf8") > MAX_ACP_LINE_BYTES) {
        lineBuffer = "";
        proc.kill("SIGKILL");
        return;
      }
      let idx = lineBuffer.indexOf("\n");
      while (idx !== -1) {
        const line = lineBuffer.slice(0, idx).trim();
        lineBuffer = lineBuffer.slice(idx + 1);
        if (line) {
          this.handleInboundJsonLine(line);
        }
        idx = lineBuffer.indexOf("\n");
      }
    });

    proc.once("close", () => {
      this.failAllPendingRpcWaiters(new Error("ACP subprocess closed"));
      this.child = null;
      this.initReadyPromise = null;
    });

    const initId = this.rawRpcIdSeq++;
    this.pendingRpcResolvers.set(initId, {
      resolve: () => {
        this.resolveInitReady?.();
      },
      reject: (err) => {
        initDeferred.reject(err);
      },
    });
    this.writeFrameToChild({
      jsonrpc: "2.0",
      id: initId,
      method: "initialize",
      params: {
        protocolVersion: 1,
        clientCapabilities: {},
        clientInfo: { name: "starlink-amg-host", version: "0.1.0" },
      },
    });

    return this.awaitWithTimeout(initDeferred.promise, 30_000, "ACP initialize timed out", () => {
      this.pendingRpcResolvers.delete(initId);
    });
  }

  private failAllPendingRpcWaiters(err: Error): void {
    for (const waiter of this.pendingRpcResolvers.values()) {
      waiter.reject(err);
    }
    this.pendingRpcResolvers.clear();
    const restoreWaiter = this.sessionRestoreWaiter;
    this.sessionRestoreWaiter = null;
    restoreWaiter?.();
  }

  private awaitWithTimeout<T>(
    promise: Promise<T>,
    timeoutMs: number,
    message: string,
    onTimeout?: () => void,
  ): Promise<T> {
    const runtime = ManagedRuntime.make(Layer.empty);
    return runtime
      .runPromise(
        Effect.tryPromise({
          try: () => promise,
          catch: (err) => (err instanceof Error ? err : new Error(String(err))),
        }).pipe(Effect.timeoutOption(`${timeoutMs} millis`)),
      )
      .then((result) => {
        if (Option.isNone(result)) {
          onTimeout?.();
          throw new Error(message);
        }
        return result.value;
      })
      .finally(() => runtime.dispose());
  }

  private handleInboundJsonLine(line: string): void {
    let frame: AcpJsonRpcFrame;
    try {
      const parsed = JSON.parse(line) as unknown;
      if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return;
      frame = parsed as AcpJsonRpcFrame;
    } catch {
      return;
    }
    this.recordTranscript("acp->host", frame);

    // Intercept control responses (`initialize`, `session/new`) allocated from `rawRpcIdSeq`:
    if ("id" in frame && ("result" in frame || "error" in frame)) {
      const pending = this.pendingRpcResolvers.get(frame.id);
      if (pending) {
        this.pendingRpcResolvers.delete(frame.id);
        if ("result" in frame) {
          pending.resolve(frame.result);
        } else {
          pending.reject(new Error(frame.error.message));
        }
        return;
      }
    }

    this.normalizer.ingestFrame(frame);
    this.drainNormalizerEvents();
  }

  private drainNormalizerEvents(): void {
    while (this.normalizer.emittedEvents.length > 0) {
      const ev = this.normalizer.emittedEvents.shift()!;
      if (ev.type === "session_restored" || ev.type === "session_restore_failed") {
        const w = this.sessionRestoreWaiter;
        this.sessionRestoreWaiter = null;
        w?.();
        continue;
      }

      // Locate active turn binding:
      const active = [...this.activeTurnByRunId.values()][0];
      if (!active) continue;

      if (ev.type === "turn_started") {
        this.onReport({
          reportId: `acp_rep_${this.bootNonce}_${this.reportSeq++}`,
          conversationId: active.conversationId,
          runId: active.runId,
          runAttemptId: active.runAttemptId,
          providerInstanceId: this.providerInstanceId,
          mutation: { kind: "turn_started" },
        });
      } else if (ev.type === "output_delta") {
        this.onStreamOutput({
          conversationId: active.conversationId,
          runId: active.runId,
          mode: "delta",
          chunk: ev.text,
        });
      } else if (ev.type === "interaction_requested") {
        const itemId = `acp_card_${active.runAttemptId.replace(/[^a-zA-Z0-9_-]/g, "_")}_${this.cardSeq++}`;
        this.itemIdByInteractionId.set(ev.interactionId, itemId);
        this.onReport({
          reportId: `acp_rep_${this.bootNonce}_${this.reportSeq++}`,
          conversationId: active.conversationId,
          runId: active.runId,
          runAttemptId: active.runAttemptId,
          providerInstanceId: this.providerInstanceId,
          mutation: {
            kind: "interaction_requested",
            itemId,
            interactionId: ev.interactionId,
            providerConnectionEpoch: ev.connectionEpoch,
            promptPreview: ev.promptPreview,
            options: ev.options,
          },
        });
      } else if (ev.type === "turn_completed") {
        this.activeTurnByRunId.delete(active.runId);
        this.activeTurnByNativeThread.delete(active.nativeThreadRef);
        this.onReport({
          reportId: `acp_rep_${this.bootNonce}_${this.reportSeq++}`,
          conversationId: active.conversationId,
          runId: active.runId,
          runAttemptId: active.runAttemptId,
          providerInstanceId: this.providerInstanceId,
          mutation: {
            kind: "turn_finished",
            outcome: "completed",
            textPreview: ev.textPreview || "(completed)",
          },
        });
      } else if (ev.type === "turn_cancelled") {
        this.activeTurnByRunId.delete(active.runId);
        this.activeTurnByNativeThread.delete(active.nativeThreadRef);
        this.onReport({
          reportId: `acp_rep_${this.bootNonce}_${this.reportSeq++}`,
          conversationId: active.conversationId,
          runId: active.runId,
          runAttemptId: active.runAttemptId,
          providerInstanceId: this.providerInstanceId,
          mutation: {
            kind: "turn_finished",
            outcome: "interrupted",
            textPreview: "Interrupted by user",
          },
        });
      } else if (ev.type === "turn_failed") {
        this.activeTurnByRunId.delete(active.runId);
        this.activeTurnByNativeThread.delete(active.nativeThreadRef);
        this.onReport({
          reportId: `acp_rep_${this.bootNonce}_${this.reportSeq++}`,
          conversationId: active.conversationId,
          runId: active.runId,
          runAttemptId: active.runAttemptId,
          providerInstanceId: this.providerInstanceId,
          mutation: {
            kind: "turn_finished",
            outcome: "failed",
            failureReason: ev.failureReason,
            textPreview: ev.message,
          },
        });
      }
    }
  }

  private async runStartTurnAsync(binding: ActiveTurnBinding, prompt: string): Promise<void> {
    await this.ensureSubprocessStarted();
    const persistedMap = this.readPersistedSessionMap();
    let realSessionId = persistedMap[binding.nativeThreadRef] ?? null;

    if (!realSessionId) {
      const newSessRpcId = this.rawRpcIdSeq++;
      const deferred = Promise.withResolvers<Record<string, unknown>>();
      this.pendingRpcResolvers.set(newSessRpcId, deferred);
      this.writeFrameToChild({
        jsonrpc: "2.0",
        id: newSessRpcId,
        method: "session/new",
        params: { cwd: this.workspaceDir, mcpServers: [] },
      });
      const res = await this.awaitWithTimeout(
        deferred.promise,
        30_000,
        "ACP session/new timed out",
        () => {
          this.pendingRpcResolvers.delete(newSessRpcId);
        },
      );
      realSessionId = String(res.sessionId);
      this.writePersistedSession(binding.nativeThreadRef, realSessionId);
      this.loadedSessionsInCurrentProcess.add(realSessionId);
    } else if (!this.loadedSessionsInCurrentProcess.has(realSessionId)) {
      // Restarted after crash/SIGKILL -> invoke real ACP `session/load` through `SessionLoadGate`!
      const restoreDeferred = Promise.withResolvers<void>();
      this.sessionRestoreWaiter = restoreDeferred.resolve;
      this.normalizer.beginRestoreSession({
        sessionId: realSessionId,
        cwd: this.workspaceDir,
      });
      this.flushNormalizerOutgoing();
      await this.awaitWithTimeout(
        restoreDeferred.promise,
        30_000,
        "ACP session/load timed out",
        () => {
          if (this.sessionRestoreWaiter === restoreDeferred.resolve) {
            this.sessionRestoreWaiter = null;
          }
        },
      );
      this.loadedSessionsInCurrentProcess.add(realSessionId);
    }

    // Verify run was not already cancelled while session was initializing:
    if (!this.activeTurnByRunId.has(binding.runId)) {
      return;
    }
    binding.realSessionId = realSessionId;
    this.normalizer.sendPrompt({ sessionId: realSessionId, text: prompt });
    this.flushNormalizerOutgoing();
  }

  startTurn(input: {
    executionKey: string;
    nativeThreadRef: string;
    runId: string;
    runAttemptId: string;
    prompt: string;
  }): void {
    const conversationId = this.lookupConversationId(input.runId);
    const binding: ActiveTurnBinding = {
      conversationId,
      runId: input.runId,
      runAttemptId: input.runAttemptId,
      nativeThreadRef: input.nativeThreadRef,
      realSessionId: null,
    };
    this.activeTurnByRunId.set(input.runId, binding);
    this.activeTurnByNativeThread.set(input.nativeThreadRef, binding);
    void this.runStartTurnAsync(binding, input.prompt).catch((err) => {
      if (!this.activeTurnByRunId.has(input.runId)) return;
      this.activeTurnByRunId.delete(input.runId);
      this.activeTurnByNativeThread.delete(input.nativeThreadRef);
      this.onReport({
        reportId: `acp_rep_${this.bootNonce}_${this.reportSeq++}`,
        conversationId,
        runId: input.runId,
        runAttemptId: input.runAttemptId,
        providerInstanceId: this.providerInstanceId,
        mutation: {
          kind: "turn_finished",
          outcome: "failed",
          failureReason: "general",
          textPreview: err instanceof Error ? err.message : String(err),
        },
      });
    });
  }

  interruptTurn(input: {
    nativeThreadRef: string;
    runId: string;
    runAttemptId: string;
    cancelledInteractionIds?: readonly string[];
  }): void {
    const binding =
      this.activeTurnByRunId.get(input.runId) ??
      this.activeTurnByNativeThread.get(input.nativeThreadRef);
    const sessionId =
      binding?.realSessionId ?? this.readPersistedSessionMap()[input.nativeThreadRef];
    if (sessionId && this.child && this.child.stdin.writable) {
      this.normalizer.sendCancel({
        sessionId,
        cancelledInteractionIds: input.cancelledInteractionIds,
      });
      this.flushNormalizerOutgoing();
    }
  }

  abortStartingTurn(input: {
    nativeThreadRef: string;
    runId: string;
    runAttemptId: string;
    reason: "early_stop_timeout";
  }): AbortStartingTurnResult {
    this.activeTurnByRunId.delete(input.runId);
    this.activeTurnByNativeThread.delete(input.nativeThreadRef);
    if (this.child?.pid !== undefined) {
      killProcessGroup(this.child.pid, "SIGKILL");
      this.child = null;
      this.initReadyPromise = null;
    }
    return { outcome: "terminated" };
  }

  applyDecision(input: {
    nativeThreadRef: string;
    runId: string;
    interactionId: string;
    optionId: string;
  }): void {
    const binding =
      this.activeTurnByRunId.get(input.runId) ??
      this.activeTurnByNativeThread.get(input.nativeThreadRef);
    const sessionId =
      binding?.realSessionId ?? this.readPersistedSessionMap()[input.nativeThreadRef];
    const ok = this.normalizer.replyPermissionSelected(
      input.interactionId,
      input.optionId,
      sessionId ? { sessionId } : undefined,
    );
    if (ok) {
      this.flushNormalizerOutgoing();
      const itemId = this.itemIdByInteractionId.get(input.interactionId);
      if (itemId && binding) {
        this.onReport({
          reportId: `acp_rep_${this.bootNonce}_${this.reportSeq++}`,
          conversationId: binding.conversationId,
          runId: binding.runId,
          runAttemptId: binding.runAttemptId,
          providerInstanceId: this.providerInstanceId,
          mutation: { kind: "interaction_applied", itemId },
        });
      }
    }
  }

  inspectTurnAfterCrash(_input: {
    executionKey: string;
    nativeThreadRef: string;
    runId: string;
    runAttemptId: string;
  }): NativeProviderTurnInspection {
    // External tool side-effects after hard OS `SIGKILL` cannot be proven safe without user confirmation:
    // returning `{ status: "unknown" }` transitions the run to `unknown` (`queueHeld = true`) per SSOT spec!
    return { status: "unknown" };
  }

  async shutdown(): Promise<void> {
    this.failAllPendingRpcWaiters(new Error("ACP provider shutdown"));
    const proc = this.child;
    const pid = proc?.pid;
    if (proc && pid !== undefined) {
      this.child = null;
      this.initReadyPromise = null;
      killProcessGroup(pid, "SIGKILL");
      if (proc.exitCode === null && proc.signalCode === null) {
        const closed = Promise.withResolvers<void>();
        const onClose = (): void => closed.resolve();
        proc.once("close", onClose);
        await this.awaitWithTimeout(closed.promise, 2_000, "ACP shutdown timed out", () => {
          proc.off("close", onClose);
        }).catch(() => {});
      }
    }
  }
}
