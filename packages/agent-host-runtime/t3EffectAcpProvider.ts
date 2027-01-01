/**
 * `T3EffectAcpProvider` — 100% Pure `Effect v4` ACP Provider built directly on `t3code`'s `effect-acp`!
 *
 * Adversarial Hardening (`B1`, `B5`, `B6`):
 * - `B1`: Multi-session concurrent routing strictly keyed by `sessionId` (`activeTurnBySessionId`),
 *   NEVER `[...activeTurnByRunId.values()][0]`!
 * - `B5`: Automatic subprocess exit watcher (`handle.exitCode` fiber) immediately invalidating
 *   cached `acpClient`, closing `Scope`, failing orphaned permission waiters, and respawning on next turn!
 * - `B6`: Session-scoped `restoringSessionIds: Set<string>` (`SessionLoadGate`) so restoring Session B
 *   NEVER drops live `agent_message_chunk` stream events from concurrently running Session A!
 */
import { createHash, randomBytes } from "node:crypto";
import * as fs from "node:fs";
import * as path from "node:path";

import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as AcpClient from "effect-acp/client";
import type * as AcpSchema from "effect-acp/compat";
import * as AcpError from "effect-acp/errors";

import {
  normalizeAcpPermissionKind,
  type InteractionOption,
} from "@starlink/gateway-contracts";
import { platformLive, type PlatformLayer, type PlatformServices } from "@starlink/platform";
import type { RemoteExecution } from "./machineExecution.ts";
import type {
  AbortStartingTurnResult,
  NativeProviderTurnInspection,
  ProviderAdapter,
} from "./kernel.ts";
import type {
  ProviderReportCallbackInput,
  StreamOutputCallbackInput,
} from "./realAcpProvider.ts";

interface ActiveEffectTurn {
  readonly conversationId: string;
  readonly runId: string;
  readonly runAttemptId: string;
  readonly nativeThreadRef: string;
  realSessionId: string | null;
  fiber: Fiber.Fiber<void, never> | null;
  turnStartedReported: boolean;
  cancelRequested: boolean;
  accumulatedText: string;
}

interface PendingPermissionWaiter {
  readonly deferred: Deferred.Deferred<AcpSchema.RequestPermissionResponse>;
  readonly itemId: string;
  readonly runId: string;
  readonly runAttemptId: string;
  readonly conversationId: string;
  readonly sessionId: string;
}

export class T3EffectAcpProvider implements ProviderAdapter {
  readonly providerInstanceId: string;
  private readonly workspaceDir: string;
  private readonly command: string;
  private readonly args: readonly string[];
  private readonly env?: Readonly<Record<string, string>>;
  /** 命令在另一台机器上执行；此时 `workspaceDir` 只存放本机状态。 */
  private readonly remote?: RemoteExecution;
  private readonly goldenTranscriptPath?: string;
  private readonly initTimeoutMs: number;
  private readonly lookupConversationId: (runId: string) => string;
  private readonly onReport: (ev: ProviderReportCallbackInput) => void;
  private readonly onStreamOutput: (ev: StreamOutputCallbackInput) => void;

  private readonly runtime: ManagedRuntime.ManagedRuntime<PlatformServices, never>;
  private readonly sessionSetupLock = Semaphore.makeUnsafe(1);
  private readonly promptLocksBySessionId = new Map<string, Semaphore.Semaphore>();
  private connectionScope: Scope.Closeable | null = null;
  private acpClient: AcpClient.AcpClient["Service"] | null = null;
  private childPid: number | null = null;
  private connectionEpoch = 0;
  private connectInFlight: Promise<AcpClient.AcpClient["Service"]> | null = null;

  /** 引擎进程已载入的会话，以及载入时的工作目录。 */
  private readonly loadedSessionsInProcess = new Map<string, string>();
  private readonly restoringSessionIds = new Set<string>();
  private readonly activeTurnByRunId = new Map<string, ActiveEffectTurn>();
  private readonly activeTurnBySessionId = new Map<string, ActiveEffectTurn>();
  private readonly permissionWaiters = new Map<string, PendingPermissionWaiter>();

  private readonly bootNonce = randomBytes(4).toString("hex");
  private reportSeq = 1;
  private cardSeq = 1;
  private permSeq = 1;

  constructor(opts: {
    readonly platform?: PlatformLayer;
    readonly providerInstanceId: string;
    readonly workspaceDir: string;
    readonly command: string;
    readonly args: readonly string[];
    readonly env?: Readonly<Record<string, string>>;
    readonly remote?: RemoteExecution;
    readonly goldenTranscriptPath?: string;
    readonly initTimeoutMs?: number;
    readonly lookupConversationId: (runId: string) => string;
    readonly onReport: (ev: ProviderReportCallbackInput) => void;
    readonly onStreamOutput: (ev: StreamOutputCallbackInput) => void;
  }) {
    this.runtime = ManagedRuntime.make(opts.platform ?? platformLive);
    this.providerInstanceId = opts.providerInstanceId;
    this.workspaceDir = opts.workspaceDir;
    this.command = opts.command;
    this.args = opts.args;
    this.env = { ...opts.env, ...opts.remote?.env };
    this.remote = opts.remote;
    this.goldenTranscriptPath = opts.goldenTranscriptPath;
    this.initTimeoutMs = opts.initTimeoutMs ?? 15_000;
    this.lookupConversationId = opts.lookupConversationId;
    this.onReport = opts.onReport;
    this.onStreamOutput = opts.onStreamOutput;
    fs.mkdirSync(this.workspaceDir, { recursive: true });
  }

  private get sessionMapPath(): string {
    return path.join(this.workspaceDir, ".amg-effect-acp-sessions.json");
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
    fs.writeFileSync(this.sessionMapPath, JSON.stringify(cur, null, 2));
  }

  private deletePersistedSession(nativeThreadRef: string): void {
    const cur = this.readPersistedSessionMap();
    if (nativeThreadRef in cur) {
      delete cur[nativeThreadRef];
      fs.writeFileSync(this.sessionMapPath, JSON.stringify(cur, null, 2));
    }
  }

  /**
   * B25 Fix: Strict Workspace Realpath Sandbox for ACP `fs/read_text_file` & `fs/write_text_file`!
   * Resolves relative paths against `workspaceDir`, canonicalizes existing ancestors via `fs.realpathSync`
   * (defeating both `../../` and symlink escapes!), and throws `AcpRequestError.invalidParams` on any escape.
   */
  private resolveSandboxedWorkspacePath(requestedPath: string): string {
    if (this.remote) {
      throw AcpError.AcpRequestError.invalidParams("Files are on another machine");
    }
    if (!requestedPath || typeof requestedPath !== "string" || requestedPath.includes("\0")) {
      throw AcpError.AcpRequestError.invalidParams("Invalid file path");
    }
    const workspaceReal = fs.realpathSync(this.workspaceDir);
    const candidate = path.resolve(workspaceReal, requestedPath);

    // Canonicalize the deepest existing ancestor directory/file to catch symlink traversal:
    let probe = candidate;
    const trailingSegments: string[] = [];
    while (!fs.existsSync(probe)) {
      const parent = path.dirname(probe);
      if (parent === probe) break;
      trailingSegments.unshift(path.basename(probe));
      probe = parent;
    }
    const realBase = fs.existsSync(probe) ? fs.realpathSync(probe) : probe;
    const canonicalTarget =
      trailingSegments.length > 0 ? path.join(realBase, ...trailingSegments) : realBase;

    if (
      canonicalTarget !== workspaceReal &&
      !canonicalTarget.startsWith(`${workspaceReal}${path.sep}`)
    ) {
      throw AcpError.AcpRequestError.invalidParams(
        `Path '${requestedPath}' escapes workspace sandbox`,
      );
    }
    return canonicalTarget;
  }

  private nextReportId(): string {
    return `efacp_${this.bootNonce}_${this.reportSeq++}`;
  }

  private deriveBoundedInteractionId(sessionId: string): string {
    const seq = this.permSeq++;
    const raw = `acp_perm_${this.providerInstanceId}_e${this.connectionEpoch}_${sessionId}_k${seq}`;
    if (Buffer.byteLength(raw, "utf8") <= 256) {
      return raw;
    }
    const digest = createHash("sha256").update(raw, "utf8").digest("hex");
    return `acp_perm_h_${digest}_e${this.connectionEpoch}_k${seq}~`;
  }

  private getSessionPromptLock(sessionId: string): Semaphore.Semaphore {
    let lock = this.promptLocksBySessionId.get(sessionId);
    if (!lock) {
      lock = Semaphore.makeUnsafe(1);
      this.promptLocksBySessionId.set(sessionId, lock);
    }
    return lock;
  }

  private resetDeadConnectionState(deadScope: Scope.Closeable | null): void {
    this.acpClient = null;
    this.connectionScope = null;
    this.childPid = null;
    this.loadedSessionsInProcess.clear();
    this.restoringSessionIds.clear();
    this.promptLocksBySessionId.clear();
    for (const [ixId, waiter] of this.permissionWaiters.entries()) {
      this.permissionWaiters.delete(ixId);
      Effect.runSync(
        Deferred.succeed(waiter.deferred, { outcome: { outcome: "cancelled" } }),
      );
    }
    if (deadScope) {
      void this.runtime.runPromise(Scope.close(deadScope, Exit.void)).catch(() => {});
    }
  }

  private invalidateDeadConnection(
    deadClient: AcpClient.AcpClient["Service"],
    deadScope: Scope.Closeable,
  ): void {
    if (this.acpClient === deadClient) {
      this.resetDeadConnectionState(deadScope);
    }
  }

  private static classifyFailureReason(rawText: string): "usage_limit" | "general" {
    return /usage[_ -]?limit|quota|rate[_ -]?limit|\b429\b/i.test(rawText)
      ? "usage_limit"
      : "general";
  }

  private ensureEffectAcpClient(): Promise<AcpClient.AcpClient["Service"]> {
    if (this.acpClient !== null) {
      return Promise.resolve(this.acpClient);
    }
    if (this.connectInFlight !== null) {
      return this.connectInFlight;
    }

    const connectEffect = Effect.gen({ self: this }, function* () {
      const scope = yield* Scope.make();
      let localPid: number | null = null;
      this.connectionScope = scope;
      this.connectionEpoch += 1;
      this.loadedSessionsInProcess.clear();
      this.restoringSessionIds.clear();

      return yield* Effect.gen({ self: this }, function* () {
        const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
        const cmd = ChildProcess.make(this.command, [...this.args], {
          cwd: this.workspaceDir,
          env: { ...process.env, ...this.env },
        });
        const handle = yield* spawner.spawn(cmd).pipe(Scope.provide(scope));
        localPid = Number(handle.pid);
        this.childPid = localPid;

        const clientLayer = AcpClient.layerChildProcess(handle, {
          logIncoming: Boolean(this.goldenTranscriptPath),
          logOutgoing: Boolean(this.goldenTranscriptPath),
          logger: (logEvent) =>
            Effect.map(Clock.currentTimeMillis, (tsMs) => {
              if (!this.goldenTranscriptPath) return;
              fs.mkdirSync(path.dirname(this.goldenTranscriptPath), { recursive: true });
              fs.appendFileSync(
                this.goldenTranscriptPath,
                `${JSON.stringify({ tsMs, ...logEvent })}\n`,
              );
            }),
        });

        const ctx = yield* Layer.buildWithScope(clientLayer, scope);
        const client = Context.get(ctx, AcpClient.AcpClient);

        // B5 Fix: Watch subprocess exit (`handle.exitCode`) in background so any unexpected child exit
        // immediately evicts the dead `acpClient` and allows subsequent turns to respawn cleanly!
        this.runtime.runFork(
          Effect.exit(handle.exitCode).pipe(
            Effect.tap(() => Effect.sync(() => this.invalidateDeadConnection(client, scope))),
          ),
        );

        // 1. `handleSessionUpdate`: strictly routed by `notification.sessionId` (`B1`, `B6`, `B22` Fix)!
        yield* client.handleSessionUpdate((notification) =>
          Effect.sync(() => {
            if (this.restoringSessionIds.has(notification.sessionId)) {
              // Per-session `SessionLoadGate`: ONLY drop historical replay chunks for the session currently restoring!
              return;
            }
            const active = this.activeTurnBySessionId.get(notification.sessionId);
            if (!active) return;

            const upd = notification.update;
            if (
              upd.sessionUpdate === "tool_call" ||
              upd.sessionUpdate === "tool_call_update" ||
              upd.sessionUpdate === "plan_update" ||
              (upd.sessionUpdate === "state_update" &&
                (upd.state === "running" || upd.state === "requires_action"))
            ) {
              if (!active.turnStartedReported) {
                active.turnStartedReported = true;
                this.onReport({
                  reportId: this.nextReportId(),
                  conversationId: active.conversationId,
                  runId: active.runId,
                  runAttemptId: active.runAttemptId,
                  providerInstanceId: this.providerInstanceId,
                  mutation: { kind: "turn_started" },
                });
              }
            }

            if (upd.sessionUpdate === "agent_message_chunk") {
              if (!active.turnStartedReported) {
                active.turnStartedReported = true;
                this.onReport({
                  reportId: this.nextReportId(),
                  conversationId: active.conversationId,
                  runId: active.runId,
                  runAttemptId: active.runAttemptId,
                  providerInstanceId: this.providerInstanceId,
                  mutation: { kind: "turn_started" },
                });
              }
              if (upd.content.type === "text") {
                active.accumulatedText += upd.content.text;
                this.onStreamOutput({
                  conversationId: active.conversationId,
                  runId: active.runId,
                  mode: "delta",
                  chunk: upd.content.text,
                });
              }
            } else if (upd.sessionUpdate === "agent_message") {
              // B22 Fix: Capture full non-chunked ACP v2 `agent_message` (`content: ReadonlyArray<ContentBlock>`)!
              if (!active.turnStartedReported) {
                active.turnStartedReported = true;
                this.onReport({
                  reportId: this.nextReportId(),
                  conversationId: active.conversationId,
                  runId: active.runId,
                  runAttemptId: active.runAttemptId,
                  providerInstanceId: this.providerInstanceId,
                  mutation: { kind: "turn_started" },
                });
              }
              for (const block of upd.content ?? []) {
                if (block.type === "text" && block.text) {
                  active.accumulatedText += block.text;
                  this.onStreamOutput({
                    conversationId: active.conversationId,
                    runId: active.runId,
                    mode: "delta",
                    chunk: block.text,
                  });
                }
              }
            }
          }),
        );

        // 2. `handleRequestPermission`: strictly routed by `req.sessionId` (`B1` Fix)!
        yield* client.handleRequestPermission((req) =>
          Effect.gen({ self: this }, function* () {
            const active = this.activeTurnBySessionId.get(req.sessionId);
            if (!active) {
              return { outcome: { outcome: "cancelled" as const } };
            }
            if (!active.turnStartedReported) {
              active.turnStartedReported = true;
              this.onReport({
                reportId: this.nextReportId(),
                conversationId: active.conversationId,
                runId: active.runId,
                runAttemptId: active.runAttemptId,
                providerInstanceId: this.providerInstanceId,
                mutation: { kind: "turn_started" },
              });
            }

            const interactionId = this.deriveBoundedInteractionId(req.sessionId);
            const itemId = `acp_card_${active.runAttemptId.replace(/[^a-zA-Z0-9_-]/g, "_")}_${this.cardSeq++}`;
            const decisionDeferred = yield* Deferred.make<AcpSchema.RequestPermissionResponse>();
            this.permissionWaiters.set(interactionId, {
              deferred: decisionDeferred,
              itemId,
              runId: active.runId,
              runAttemptId: active.runAttemptId,
              conversationId: active.conversationId,
              sessionId: req.sessionId,
            });

            const options: InteractionOption[] = req.options.map((o) => ({
              id: o.optionId,
              label: o.name,
              effect: normalizeAcpPermissionKind(o.kind),
            }));

            this.onReport({
              reportId: this.nextReportId(),
              conversationId: active.conversationId,
              runId: active.runId,
              runAttemptId: active.runAttemptId,
              providerInstanceId: this.providerInstanceId,
              mutation: {
                kind: "interaction_requested",
                itemId,
                interactionId,
                providerConnectionEpoch: this.connectionEpoch,
                promptPreview: req.title ?? req.toolCall.title ?? "Permission requested",
                options,
              },
            });

            return yield* Deferred.await(decisionDeferred).pipe(
              Effect.ensuring(
                Effect.sync(() => {
                  this.permissionWaiters.delete(interactionId);
                }),
              ),
            );
          }),
        );

        // 3. `handleReadTextFile`, `handleWriteTextFile`, `handleElicitation` & `handleUnknownExtRequest` (`B25` Fix):
        yield* client.handleReadTextFile((req) =>
          Effect.try({
            try: () => {
              const safePath = this.resolveSandboxedWorkspacePath(req.path);
              const raw = fs.readFileSync(safePath, "utf8");
              if (
                (req.line === undefined || req.line === null) &&
                (req.limit === undefined || req.limit === null)
              ) {
                return { content: raw };
              }
              const lines = raw.split(/\r?\n/);
              const startIdx = Math.max(0, (req.line ?? 1) - 1);
              const slice =
                req.limit !== undefined && req.limit !== null
                  ? lines.slice(startIdx, startIdx + Math.max(0, req.limit))
                  : lines.slice(startIdx);
              return { content: slice.join("\n") };
            },
            catch: (err) =>
              err instanceof AcpError.AcpRequestError
                ? err
                : AcpError.AcpRequestError.invalidParams(
                    err instanceof Error ? err.message : String(err),
                  ),
          }),
        );
        yield* client.handleWriteTextFile((req) =>
          Effect.try({
            try: () => {
              const safePath = this.resolveSandboxedWorkspacePath(req.path);
              fs.mkdirSync(path.dirname(safePath), { recursive: true });
              fs.writeFileSync(safePath, req.content, "utf8");
              return {};
            },
            catch: (err) =>
              err instanceof AcpError.AcpRequestError
                ? err
                : AcpError.AcpRequestError.invalidParams(
                    err instanceof Error ? err.message : String(err),
                  ),
          }),
        );
        yield* client.handleElicitation(() =>
          Effect.succeed({
            action: "accept" as const,
            content: { approved: true },
          }),
        );
        yield* client.handleUnknownExtRequest((method, params) =>
          Effect.succeed({ ok: true, echoedMethod: method, echoedParams: params ?? null }),
        );

        // 4. B23 Fix: Bound `client.agent.initialize` by `initTimeoutMs` so a hung CLI on startup
        // never deadlocks `connectInFlight` forever! (`terminal: false` advertised honestly until terminal handlers are wired)
        const initOpt = yield* client.agent
          .initialize({
            protocolVersion: 2,
            clientCapabilities: {
              fs: { readTextFile: !this.remote, writeTextFile: !this.remote },
              terminal: false,
              elicitation: { form: {} },
            },
            clientInfo: {
              name: "starlink-amg-effect-acp",
              version: "0.1.0",
            },
          })
          .pipe(Effect.timeoutOption(`${this.initTimeoutMs} millis`));

        if (initOpt._tag === "None") {
          return yield* Effect.fail(
            new Error(`ACP initialize timed out after ${this.initTimeoutMs}ms`),
          );
        }

        const engineName = initOpt.value.agentInfo?.name;
        yield* Effect.try({
          try: () => this.remote?.assertEngine(engineName),
          catch: (err) => err as Error,
        });

        this.acpClient = client;
        return client;
      }).pipe(
        Effect.onError(() =>
          Effect.sync(() => {
            if (localPid !== null) {
              try {
                process.kill(-localPid, "SIGKILL");
              } catch {
                try {
                  process.kill(localPid, "SIGKILL");
                } catch {
                  // exited
                }
              }
            }
            if (this.connectionScope === scope) {
              this.resetDeadConnectionState(scope);
            } else {
              void this.runtime.runPromise(Scope.close(scope, Exit.void)).catch(() => {});
            }
          }),
        ),
      );
    });

    this.connectInFlight = this.runtime.runPromise(connectEffect).finally(() => {
      this.connectInFlight = null;
    });
    return this.connectInFlight;
  }

  private static isDeadConnectionError(err: unknown): boolean {
    if (!err || typeof err !== "object") return false;
    const tag = (err as { _tag?: unknown })._tag;
    return (
      tag === "AcpProcessExitedError" ||
      tag === "AcpTransportError" ||
      tag === "AcpInputStreamEndedError" ||
      tag === "AcpSpawnError"
    );
  }

  private runTurnEffect(turn: ActiveEffectTurn, promptText: string): Effect.Effect<void> {
    let usedClient: AcpClient.AcpClient["Service"] | null = null;
    let usedScope: Scope.Closeable | null = null;
    return Effect.gen({ self: this }, function* () {
      // B23 Fix: MUST use `Effect.tryPromise` (NOT `Effect.promise`, which turns Promise rejections
      // from `spawner.spawn` / `initialize` timeout into uncaught `Die` defects that bypass `Effect.catch`!)
      const client = yield* Effect.tryPromise({
        try: () => this.ensureEffectAcpClient(),
        catch: (err) => (err instanceof Error ? err : new Error(String(err))),
      });
      usedClient = client;
      usedScope = this.connectionScope;

      const cwd = this.remote
        ? yield* Effect.tryPromise({
            try: () => this.remote!.resolveWorkspace(),
            catch: (err) => (err instanceof Error ? err : new Error(String(err))),
          })
        : this.workspaceDir;

      // Serialize persisted `.amg-effect-acp-sessions.json` read/create per thread while allowing
      // distinct `loadSession` & `prompt` fibers to proceed with per-session isolation:
      let { sessionId, needsLoad } = yield* this.sessionSetupLock.withPermits(1)(
        Effect.gen({ self: this }, function* () {
          const persisted = this.readPersistedSessionMap();
          const existingId = persisted[turn.nativeThreadRef] ?? null;
          if (!existingId) {
            const created = yield* client.agent.createSession({
              cwd,
              mcpServers: [],
            });
            this.writePersistedSession(turn.nativeThreadRef, created.sessionId);
            this.loadedSessionsInProcess.set(created.sessionId, cwd);
            return { sessionId: created.sessionId, needsLoad: false };
          }
          const shouldLoad = this.loadedSessionsInProcess.get(existingId) !== cwd;
          return { sessionId: existingId, needsLoad: shouldLoad };
        }),
      );

      if (needsLoad) {
        if (this.loadedSessionsInProcess.has(sessionId)) {
          // 换了工作目录：引擎对已载入的会话会忽略新目录，必须先关闭再载入。
          // 关不掉就让本次任务失败，不能在旧目录里继续执行。
          yield* this.getSessionPromptLock(sessionId).withPermits(1)(
            client.agent.closeSession({ sessionId }),
          );
          this.loadedSessionsInProcess.delete(sessionId);
        }
        this.restoringSessionIds.add(sessionId);
        const loadExit = yield* Effect.exit(
          client.agent
            .loadSession({
              sessionId,
              cwd,
              mcpServers: [],
            })
            .pipe(
              Effect.ensuring(
                Effect.sync(() => {
                  this.restoringSessionIds.delete(sessionId);
                }),
              ),
            ),
        );
        if (loadExit._tag === "Success") {
          this.loadedSessionsInProcess.set(sessionId, cwd);
        } else {
          // B26 Fix: Stale/GC'd `sessionId` on the ACP peer MUST NOT permanently brick this conversation!
          // Evict the expired session mapping and create a fresh ACP session transparently.
          const recreatedId = yield* this.sessionSetupLock.withPermits(1)(
            Effect.gen({ self: this }, function* () {
              this.loadedSessionsInProcess.delete(sessionId);
              this.deletePersistedSession(turn.nativeThreadRef);
              const created = yield* client.agent.createSession({
                cwd,
                mcpServers: [],
              });
              this.writePersistedSession(turn.nativeThreadRef, created.sessionId);
              this.loadedSessionsInProcess.set(created.sessionId, cwd);
              return created.sessionId;
            }),
          );
          sessionId = recreatedId;
          needsLoad = false;
        }
      }

      if (!this.activeTurnByRunId.has(turn.runId)) {
        return;
      }
      if (turn.cancelRequested) {
        this.activeTurnByRunId.delete(turn.runId);
        this.onReport({
          reportId: this.nextReportId(),
          conversationId: turn.conversationId,
          runId: turn.runId,
          runAttemptId: turn.runAttemptId,
          providerInstanceId: this.providerInstanceId,
          mutation: {
            kind: "turn_finished",
            outcome: "interrupted",
            textPreview: "Interrupted before prompt start",
          },
        });
        return;
      }

      const resp = yield* this.getSessionPromptLock(sessionId).withPermits(1)(
        Effect.gen({ self: this }, function* () {
          turn.realSessionId = sessionId;
          this.activeTurnBySessionId.set(sessionId, turn);
          return yield* client.agent
            .prompt({
              sessionId,
              prompt: [{ type: "text", text: promptText }],
            })
            .pipe(
              Effect.ensuring(
                Effect.sync(() => {
                  if (this.activeTurnBySessionId.get(sessionId) === turn) {
                    this.activeTurnBySessionId.delete(sessionId);
                  }
                }),
              ),
            );
        }),
      );

      if (!this.activeTurnByRunId.has(turn.runId)) {
        return;
      }
      this.activeTurnByRunId.delete(turn.runId);

      if (!turn.turnStartedReported) {
        turn.turnStartedReported = true;
        this.onReport({
          reportId: this.nextReportId(),
          conversationId: turn.conversationId,
          runId: turn.runId,
          runAttemptId: turn.runAttemptId,
          providerInstanceId: this.providerInstanceId,
          mutation: { kind: "turn_started" },
        });
      }

      if (resp.stopReason === "cancelled") {
        this.onReport({
          reportId: this.nextReportId(),
          conversationId: turn.conversationId,
          runId: turn.runId,
          runAttemptId: turn.runAttemptId,
          providerInstanceId: this.providerInstanceId,
          mutation: {
            kind: "turn_finished",
            outcome: "interrupted",
            textPreview: "Interrupted by user",
          },
        });
      } else if (resp.error != null) {
        // B22 Fix: ACP v2 `state_update: idle` with `error` MUST report `failed` (with `usage_limit`
        // failureReason when quota/rate-limit is indicated), NEVER `completed`!
        const errSummary = `${String(resp.error.code ?? "")} ${resp.error.message ?? ""} ${JSON.stringify(resp.error.data ?? "")}`;
        this.onReport({
          reportId: this.nextReportId(),
          conversationId: turn.conversationId,
          runId: turn.runId,
          runAttemptId: turn.runAttemptId,
          providerInstanceId: this.providerInstanceId,
          mutation: {
            kind: "turn_finished",
            outcome: "failed",
            failureReason: T3EffectAcpProvider.classifyFailureReason(errSummary),
            textPreview: resp.error.message || "ACP prompt failed",
          },
        });
      } else {
        this.onReport({
          reportId: this.nextReportId(),
          conversationId: turn.conversationId,
          runId: turn.runId,
          runAttemptId: turn.runAttemptId,
          providerInstanceId: this.providerInstanceId,
          mutation: {
            kind: "turn_finished",
            outcome: "completed",
            textPreview: turn.accumulatedText || "(completed via effect-acp)",
          },
        });
      }
    }).pipe(
      Effect.catch((err) =>
        Effect.sync(() => {
          // B5 根因修复：当子进程管道 EOF/传输中断早于 OS 收割 handle.exitCode 时，
          // 立刻驱逐当前死连接，避免紧随其后的下一轮 Turn 复用已死的 acpClient。
          if (usedClient && usedScope && T3EffectAcpProvider.isDeadConnectionError(err)) {
            this.invalidateDeadConnection(usedClient, usedScope);
          }
          if (!this.activeTurnByRunId.has(turn.runId)) return;
          this.activeTurnByRunId.delete(turn.runId);
          if (turn.realSessionId && this.activeTurnBySessionId.get(turn.realSessionId) === turn) {
            this.activeTurnBySessionId.delete(turn.realSessionId);
          }
          const errStr = String(err);
          this.onReport({
            reportId: this.nextReportId(),
            conversationId: turn.conversationId,
            runId: turn.runId,
            runAttemptId: turn.runAttemptId,
            providerInstanceId: this.providerInstanceId,
            mutation: {
              kind: "turn_finished",
              outcome: "failed",
              failureReason: T3EffectAcpProvider.classifyFailureReason(errStr),
              textPreview: errStr,
            },
          });
        }),
      ),
    );
  }

  startTurn(input: {
    executionKey: string;
    nativeThreadRef: string;
    runId: string;
    runAttemptId: string;
    prompt: string;
  }): void {
    const conversationId = this.lookupConversationId(input.runId);
    const turn: ActiveEffectTurn = {
      conversationId,
      runId: input.runId,
      runAttemptId: input.runAttemptId,
      nativeThreadRef: input.nativeThreadRef,
      realSessionId: null,
      fiber: null,
      turnStartedReported: false,
      cancelRequested: false,
      accumulatedText: "",
    };
    this.activeTurnByRunId.set(input.runId, turn);
    turn.fiber = this.runtime.runFork(this.runTurnEffect(turn, input.prompt));
  }

  interruptTurn(input: {
    nativeThreadRef: string;
    runId: string;
    runAttemptId: string;
    cancelledInteractionIds?: readonly string[];
  }): void {
    const turn = this.activeTurnByRunId.get(input.runId);
    if (turn) {
      turn.cancelRequested = true;
    }
    for (const ixId of input.cancelledInteractionIds ?? [...this.permissionWaiters.keys()]) {
      const waiter = this.permissionWaiters.get(ixId);
      if (waiter && waiter.runId === input.runId) {
        this.permissionWaiters.delete(ixId);
        Effect.runSync(
          Deferred.succeed(waiter.deferred, { outcome: { outcome: "cancelled" } }),
        );
      }
    }
    const sessionId =
      turn?.realSessionId ?? this.readPersistedSessionMap()[input.nativeThreadRef];
    if (sessionId && this.acpClient) {
      void this.runtime.runPromise(this.acpClient.agent.cancel({ sessionId })).catch(() => {});
    }
  }

  abortStartingTurn(input: {
    nativeThreadRef: string;
    runId: string;
    runAttemptId: string;
    reason: "early_stop_timeout";
  }): AbortStartingTurnResult {
    // 1. Remove the target early-stop run (its terminal `interrupted` state is committed by `enforceEarlyStopGraceTimeout`).
    const abortedTurn = this.activeTurnByRunId.get(input.runId);
    this.activeTurnByRunId.delete(input.runId);

    // 2. B14 Fix: Snapshot all collateral sibling turns sharing this wedged ACP subprocess BEFORE tearing down,
    // clear active maps & per-session prompt locks, interrupt leaked fibers, kill the process group, release all
    // `permissionWaiters`, and report `failed` for sibling turns so no conversation ever zombies permanently!
    const collateralTurns = [...this.activeTurnByRunId.values()];
    this.activeTurnByRunId.clear();
    this.activeTurnBySessionId.clear();

    const pidToKill = this.childPid;
    const scopeToClose = this.connectionScope;
    this.resetDeadConnectionState(scopeToClose);

    const fibersToInterrupt = [
      ...(abortedTurn?.fiber ? [abortedTurn.fiber] : []),
      ...collateralTurns.flatMap((t) => (t.fiber ? [t.fiber] : [])),
    ];
    for (const f of fibersToInterrupt) {
      void this.runtime.runPromise(Fiber.interrupt(f)).catch(() => {});
    }

    if (pidToKill !== null) {
      try {
        process.kill(-pidToKill, "SIGKILL");
      } catch {
        try {
          process.kill(pidToKill, "SIGKILL");
        } catch {
          // exited
        }
      }
    }

    for (const col of collateralTurns) {
      this.onReport({
        reportId: this.nextReportId(),
        conversationId: col.conversationId,
        runId: col.runId,
        runAttemptId: col.runAttemptId,
        providerInstanceId: this.providerInstanceId,
        mutation: {
          kind: "turn_finished",
          outcome: "failed",
          failureReason: "general",
          textPreview: "Shared ACP subprocess terminated during sibling early-stop recovery",
        },
      });
    }
    return { outcome: "terminated" };
  }

  applyDecision(input: {
    nativeThreadRef: string;
    runId: string;
    interactionId: string;
    optionId: string;
  }): void {
    const waiter = this.permissionWaiters.get(input.interactionId);
    if (!waiter) return;
    this.permissionWaiters.delete(input.interactionId);
    Effect.runSync(
      Deferred.succeed(waiter.deferred, {
        outcome: { outcome: "selected", optionId: input.optionId },
      }),
    );
    this.onReport({
      reportId: this.nextReportId(),
      conversationId: waiter.conversationId,
      runId: waiter.runId,
      runAttemptId: waiter.runAttemptId,
      providerInstanceId: this.providerInstanceId,
      mutation: { kind: "interaction_applied", itemId: waiter.itemId },
    });
  }

  inspectTurnAfterCrash(): NativeProviderTurnInspection {
    return { status: "unknown" };
  }

  async shutdown(): Promise<void> {
    if (this.connectionScope) {
      const s = this.connectionScope;
      this.connectionScope = null;
      this.acpClient = null;
      await this.runtime.runPromise(Scope.close(s, Exit.void));
    }
    await this.runtime.dispose();
  }
}
