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
import * as FiberHandle from "effect/FiberHandle";
import * as FiberSet from "effect/FiberSet";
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
  private readonly lifecycleScope = Scope.makeUnsafe();
  private readonly connectionLock = Semaphore.makeUnsafe(1);
  private readonly exitWatcherHandle: FiberHandle.FiberHandle<void, never>;
  private readonly turnFibers: FiberSet.FiberSet<void, never>;
  private readonly sessionSetupLock = Semaphore.makeUnsafe(1);
  private readonly promptLocksBySessionId = new Map<string, Semaphore.Semaphore>();
  private connectionScope: Scope.Closeable | null = null;
  private acpClient: AcpClient.AcpClient["Service"] | null = null;
  private childPid: number | null = null;
  private connectionEpoch = 0;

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
    this.exitWatcherHandle = this.runtime.runSync(
      FiberHandle.make<void, never>().pipe(Scope.provide(this.lifecycleScope)),
    );
    this.turnFibers = this.runtime.runSync(
      FiberSet.make<void, never>().pipe(Scope.provide(this.lifecycleScope)),
    );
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
      const parsed = JSON.parse(fs.readFileSync(this.sessionMapPath, "utf8")) as unknown;
      if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return {};
      return parsed as Record<string, string>;
    } catch {
      return {};
    }
  }

  private writePersistedSessionMapAtomic(map: Record<string, string>): void {
    const tmp = `${this.sessionMapPath}.${process.pid}.${randomBytes(4).toString("hex")}.tmp`;
    const payload = JSON.stringify(map, null, 2);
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

  private writePersistedSession(nativeThreadRef: string, realSessionId: string): void {
    const cur = this.readPersistedSessionMap();
    cur[nativeThreadRef] = realSessionId;
    this.writePersistedSessionMapAtomic(cur);
  }

  private deletePersistedSession(nativeThreadRef: string): void {
    const cur = this.readPersistedSessionMap();
    if (nativeThreadRef in cur) {
      delete cur[nativeThreadRef];
      this.writePersistedSessionMapAtomic(cur);
    }
  }

  /**
   * 严格的 ACP 工作区沙箱路径解析：转发到导出的无状态实现，便于单元测试与红队验证。
   */
  private resolveSandboxedWorkspacePath(requestedPath: string): string {
    if (this.remote) {
      throw AcpError.AcpRequestError.invalidParams("Files are on another machine");
    }
    return resolveSandboxedWorkspacePath(this.workspaceDir, requestedPath);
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

  private resetDeadConnectionStateSync(): Scope.Closeable | null {
    const deadScope = this.connectionScope;
    this.acpClient = null;
    this.connectionScope = null;
    this.childPid = null;
    this.loadedSessionsInProcess.clear();
    this.restoringSessionIds.clear();
    this.promptLocksBySessionId.clear();
    for (const [ixId, waiter] of this.permissionWaiters.entries()) {
      this.permissionWaiters.delete(ixId);
      Deferred.doneUnsafe(waiter.deferred, Exit.succeed({ outcome: { outcome: "cancelled" } }));
    }
    return deadScope;
  }

  private invalidateDeadConnectionEffect(targetEpoch: number): Effect.Effect<void> {
    return this.connectionLock.withPermits(1)(
      Effect.gen({ self: this }, function* () {
        if (this.connectionEpoch !== targetEpoch || this.connectionScope === null) return;
        const deadScope = this.resetDeadConnectionStateSync();
        if (deadScope) {
          yield* Scope.close(deadScope, Exit.void).pipe(Effect.ignore);
        }
      }),
    );
  }

  private static classifyFailureReason(rawText: string): "usage_limit" | "general" {
    return /usage[_ -]?limit|quota|rate[_ -]?limit|\b429\b/i.test(rawText)
      ? "usage_limit"
      : "general";
  }

  private ensureConnectionEffect(): Effect.Effect<
    { readonly client: AcpClient.AcpClient["Service"]; readonly epoch: number },
    unknown,
    PlatformServices
  > {
    return this.connectionLock.withPermits(1)(
      Effect.gen({ self: this }, function* () {
        if (this.acpClient !== null) {
          return { client: this.acpClient, epoch: this.connectionEpoch };
        }
        const scope = yield* Scope.make();
        let localPid: number | null = null;
        this.connectionScope = scope;
        const myEpoch = ++this.connectionEpoch;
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

          // B5 Fix: Watch subprocess exit (`handle.exitCode`) via FiberHandle so replacement or shutdown
          // automatically interrupts stale watchers, and eviction serializes through `connectionLock`!
          yield* FiberHandle.run(
            this.exitWatcherHandle,
            Effect.exit(handle.exitCode).pipe(
              Effect.andThen(this.invalidateDeadConnectionEffect(myEpoch)),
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

        // 3. `handleReadTextFile`, `handleWriteTextFile`, `handleElicitation` & `handleUnknownExtRequest` (`B25` + G.9 软链/TOCTOU 加固):
        yield* client.handleReadTextFile((req) =>
          Effect.try({
            try: () => {
              if (this.remote) {
                throw AcpError.AcpRequestError.invalidParams("Files are on another machine");
              }
              return {
                content: readSandboxedWorkspaceTextFile(this.workspaceDir, req.path, {
                  line: req.line,
                  limit: req.limit,
                }),
              };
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
              if (this.remote) {
                throw AcpError.AcpRequestError.invalidParams("Files are on another machine");
              }
              writeSandboxedWorkspaceTextFile(this.workspaceDir, req.path, req.content);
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
        return { client, epoch: myEpoch };
      }).pipe(
        Effect.onError(() =>
          Effect.gen({ self: this }, function* () {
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
              const deadScope = this.resetDeadConnectionStateSync();
              if (deadScope) {
                yield* Scope.close(deadScope, Exit.void).pipe(Effect.ignore);
              }
            } else {
              yield* Scope.close(scope, Exit.void).pipe(Effect.ignore);
            }
          }),
        ),
      );
      }),
    );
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

  private runTurnEffect(
    turn: ActiveEffectTurn,
    promptText: string,
  ): Effect.Effect<void, never, PlatformServices> {
    let usedEpoch: number | null = null;
    return Effect.gen({ self: this }, function* () {
      const { client, epoch } = yield* this.ensureConnectionEffect();
      usedEpoch = epoch;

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
        Effect.gen({ self: this }, function* () {
          // B5 根因修复：当子进程管道 EOF/传输中断早于 OS 收割 handle.exitCode 时，
          // 经 connectionLock 串行驱逐对应 epoch 的死连接，与 exitWatcher 绝不竞态。
          if (usedEpoch !== null && T3EffectAcpProvider.isDeadConnectionError(err)) {
            yield* this.invalidateDeadConnectionEffect(usedEpoch);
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
    turn.fiber = this.runtime.runSync(
      FiberSet.run(this.turnFibers, this.runTurnEffect(turn, input.prompt)),
    );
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
        Deferred.doneUnsafe(waiter.deferred, Exit.succeed({ outcome: { outcome: "cancelled" } }));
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
    this.activeTurnByRunId.delete(input.runId);

    // 2. B14 Fix: Snapshot all collateral sibling turns sharing this wedged ACP subprocess BEFORE tearing down,
    // clear active maps & per-session prompt locks, interrupt all fibers via FiberSet/FiberHandle, kill the
    // process group, release all `permissionWaiters`, and report `failed` for sibling turns.
    const collateralTurns = [...this.activeTurnByRunId.values()];
    this.activeTurnByRunId.clear();
    this.activeTurnBySessionId.clear();

    const pidToKill = this.childPid;
    const deadScope = this.resetDeadConnectionStateSync();
    void this.runtime
      .runPromise(
        Effect.all(
          [
            FiberHandle.clear(this.exitWatcherHandle),
            FiberSet.clear(this.turnFibers),
            deadScope ? Scope.close(deadScope, Exit.void).pipe(Effect.ignore) : Effect.void,
          ],
          { concurrency: "unbounded" },
        ),
      )
      .catch(() => {});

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
    Deferred.doneUnsafe(
      waiter.deferred,
      Exit.succeed({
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

  private shutdownPromise: Promise<void> | null = null;

  async shutdown(): Promise<void> {
    if (this.shutdownPromise) return this.shutdownPromise;
    this.shutdownPromise = (async () => {
      await this.runtime.runPromise(Scope.close(this.lifecycleScope, Exit.void));
      await this.runtime.runPromise(
        this.connectionLock.withPermits(1)(
          Effect.gen({ self: this }, function* () {
            const deadScope = this.resetDeadConnectionStateSync();
            if (deadScope) {
              yield* Scope.close(deadScope, Exit.void).pipe(Effect.ignore);
            }
          }),
        ),
      );
      await this.runtime.dispose();
    })();
    return this.shutdownPromise;
  }
}

const MAX_SYMLINK_HOPS = 40;
const MAX_SANDBOX_READ_BYTES = 16 * 1024 * 1024;

function lstatOrNull(targetPath: string): fs.Stats | null {
  try {
    return fs.lstatSync(targetPath);
  } catch (err) {
    const code = (err as NodeJS.ErrnoException | null)?.code;
    if (code === "ENOENT" || code === "ENOTDIR") return null;
    throw err;
  }
}

function assertWithinWorkspace(
  workspaceReal: string,
  candidateReal: string,
  requestedPath: string,
): void {
  if (candidateReal !== workspaceReal && !candidateReal.startsWith(`${workspaceReal}${path.sep}`)) {
    throw AcpError.AcpRequestError.invalidParams(
      `Path '${requestedPath}' escapes workspace sandbox`,
    );
  }
}

/**
 * 严格的 ACP 工作区沙箱路径解析（G.9 软链逃逸 + 悬空软链根治）：
 * 使用 `lstatSync` 逐层识别并展开符号链接（包括目标尚不存在的悬空软链！），
 * 防止 `existsSync` 跳过悬空软链导致写入越狱到工作区之外。
 */
export function resolveSandboxedWorkspacePath(workspaceDir: string, requestedPath: string): string {
  if (!requestedPath || typeof requestedPath !== "string" || requestedPath.includes("\0")) {
    throw AcpError.AcpRequestError.invalidParams("Invalid file path");
  }
  const workspaceReal = fs.realpathSync(workspaceDir);
  let current = path.isAbsolute(requestedPath)
    ? path.resolve(requestedPath)
    : path.resolve(workspaceReal, requestedPath);

  for (let hop = 0; hop < MAX_SYMLINK_HOPS; hop += 1) {
    let probe = current;
    const trailingSegments: string[] = [];
    let stat = lstatOrNull(probe);
    while (stat === null) {
      const parent = path.dirname(probe);
      if (parent === probe) break;
      trailingSegments.unshift(path.basename(probe));
      probe = parent;
      stat = lstatOrNull(probe);
    }

    if (stat !== null && stat.isSymbolicLink()) {
      const linkTarget = fs.readlinkSync(probe);
      const resolvedLink = path.resolve(path.dirname(probe), linkTarget);
      current =
        trailingSegments.length > 0
          ? path.join(resolvedLink, ...trailingSegments)
          : resolvedLink;
      continue;
    }

    const realBase = stat !== null ? fs.realpathSync(probe) : probe;
    const canonicalTarget =
      trailingSegments.length > 0 ? path.join(realBase, ...trailingSegments) : realBase;
    assertWithinWorkspace(workspaceReal, canonicalTarget, requestedPath);
    return canonicalTarget;
  }

  throw AcpError.AcpRequestError.invalidParams(
    `Path '${requestedPath}' exceeded symbolic link resolution limit`,
  );
}

/**
 * 在工作区沙箱内读取文本文件：使用 `O_NOFOLLOW` 拒绝末级软链 TOCTOU 替换，
 * 拒绝 FIFO/设备等非普通文件，并在打开后二次校验父目录仍在工作区根内。
 */
export function readSandboxedWorkspaceTextFile(
  workspaceDir: string,
  requestedPath: string,
  opts?: { readonly line?: number | null; readonly limit?: number | null },
): string {
  const workspaceReal = fs.realpathSync(workspaceDir);
  const safePath = resolveSandboxedWorkspacePath(workspaceReal, requestedPath);
  const openFlags =
    fs.constants.O_RDONLY | (fs.constants.O_NOFOLLOW ?? 0) | (fs.constants.O_NONBLOCK ?? 0);

  let fd: number;
  try {
    fd = fs.openSync(safePath, openFlags);
  } catch (err) {
    const code = (err as NodeJS.ErrnoException | null)?.code;
    if (code === "ELOOP") {
      throw AcpError.AcpRequestError.invalidParams(
        `Refusing to follow symbolic link at '${requestedPath}'`,
      );
    }
    throw err;
  }

  try {
    const st = fs.fstatSync(fd);
    if (!st.isFile()) {
      throw AcpError.AcpRequestError.invalidParams(
        `Refusing to read non-regular file '${requestedPath}'`,
      );
    }
    if (st.size > MAX_SANDBOX_READ_BYTES) {
      throw AcpError.AcpRequestError.invalidParams(
        `File '${requestedPath}' exceeds sandbox read size limit`,
      );
    }
    const parentReal = fs.realpathSync(path.dirname(safePath));
    assertWithinWorkspace(workspaceReal, parentReal, requestedPath);
    const raw = fs.readFileSync(fd, "utf8");
    const line = opts?.line;
    const limit = opts?.limit;
    if ((line === undefined || line === null) && (limit === undefined || limit === null)) {
      return raw;
    }
    const lines = raw.split(/\r?\n/);
    const startIdx = Math.max(0, (line ?? 1) - 1);
    const slice =
      limit !== undefined && limit !== null
        ? lines.slice(startIdx, startIdx + Math.max(0, limit))
        : lines.slice(startIdx);
    return slice.join("\n");
  } finally {
    fs.closeSync(fd);
  }
}

/**
 * 在工作区沙箱内写入文本文件：逐级校验/创建父目录（绝不盲目 `mkdirSync(..., { recursive: true })`
 * 穿越潜在软链），并用 `O_NOFOLLOW` 打开目标文件从内核层阻断末级软链 TOCTOU 替换。
 */
export function writeSandboxedWorkspaceTextFile(
  workspaceDir: string,
  requestedPath: string,
  content: string,
): void {
  const workspaceReal = fs.realpathSync(workspaceDir);
  const safePath = resolveSandboxedWorkspacePath(workspaceReal, requestedPath);
  if (safePath === workspaceReal) {
    throw AcpError.AcpRequestError.invalidParams("Cannot overwrite workspace root directory");
  }

  const relativeDir = path.relative(workspaceReal, path.dirname(safePath));
  if (relativeDir.startsWith("..") || path.isAbsolute(relativeDir)) {
    throw AcpError.AcpRequestError.invalidParams(
      `Path '${requestedPath}' escapes workspace sandbox`,
    );
  }

  let curDir = workspaceReal;
  if (relativeDir.length > 0 && relativeDir !== ".") {
    for (const segment of relativeDir.split(path.sep)) {
      if (!segment || segment === ".") continue;
      if (segment === "..") {
        throw AcpError.AcpRequestError.invalidParams(
          `Path '${requestedPath}' escapes workspace sandbox`,
        );
      }
      curDir = path.join(curDir, segment);
      const st = lstatOrNull(curDir);
      if (st === null) {
        fs.mkdirSync(curDir);
      } else if (st.isSymbolicLink()) {
        throw AcpError.AcpRequestError.invalidParams(
          `Refusing to traverse symbolic link directory in '${requestedPath}'`,
        );
      } else if (!st.isDirectory()) {
        throw AcpError.AcpRequestError.invalidParams(
          `Parent path component in '${requestedPath}' is not a directory`,
        );
      }
      const curReal = fs.realpathSync(curDir);
      assertWithinWorkspace(workspaceReal, curReal, requestedPath);
    }
  }

  const parentReal = fs.realpathSync(path.dirname(safePath));
  assertWithinWorkspace(workspaceReal, parentReal, requestedPath);

  const openFlags =
    fs.constants.O_WRONLY |
    fs.constants.O_CREAT |
    fs.constants.O_TRUNC |
    (fs.constants.O_NOFOLLOW ?? 0);

  let fd: number;
  try {
    fd = fs.openSync(safePath, openFlags, 0o666);
  } catch (err) {
    const code = (err as NodeJS.ErrnoException | null)?.code;
    if (code === "ELOOP") {
      throw AcpError.AcpRequestError.invalidParams(
        `Refusing to write through symbolic link at '${requestedPath}'`,
      );
    }
    throw err;
  }

  try {
    fs.writeFileSync(fd, content, "utf8");
  } finally {
    fs.closeSync(fd);
  }
}
