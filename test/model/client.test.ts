/**
 * 用 `specs/client.qnt` 生成操作序列，在真实的 `AmgClientService`（真实 SQLite 落盘、`OutboxStore`、
 * `Outbox`、`approveCard`）与可控假网关上逐步重放，比对本地发件箱、审批冻结表与网关账本。
 */
import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";

import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Random from "effect/Random";
import * as Ref from "effect/Ref";
import * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";

import {
  AmgClientService,
  ClientSqlite,
  NorthboundTransportDriver,
  nodeRandomIdLayer,
  type NorthboundRpcCallPayload,
  type ScopedNorthboundTransport,
  type SqliteDatabase,
} from "@starlink/gateway-client-runtime";
import type { ReportTransport } from "@starlink/gateway-client-runtime/connectionSupervisor";
import {
  DEFAULT_PROVIDER_CAPABILITIES,
  ProtocolInvariantError,
  type CommandSubmitResult,
  type MailboxCommand,
  type RenderedApprovalTarget,
  type TimelineItemView,
} from "@starlink/gateway-contracts";

import { mapValues, replayModel } from "./support.ts";

const AGENT = "ag-1";
const CONV = "cv-1";
const NOW_MS = 10_000;

const COMMANDS: Record<string, MailboxCommand> = {
  t1: {
    kind: "turn.submit",
    conversationId: CONV,
    runId: "run-1",
    userItemId: "u-1",
    assistantItemId: "a-1",
    promptText: "hello",
    nowMs: NOW_MS,
  },
  s1: {
    kind: "turn.interrupt",
    conversationId: CONV,
    runId: "run-1",
    expectedRunAttemptId: null,
    nowMs: NOW_MS,
  },
};

const makeCard = (
  epoch: number,
  state: "pending" | "decision_applied",
  rev: number,
): TimelineItemView => ({
  agentId: AGENT,
  conversationId: CONV,
  convSeq: 1,
  itemId: `item-${epoch}`,
  runId: "run-1",
  countsAsUnread: false,
  visibleSeq: 1,
  itemRevision: rev,
  createdAtMs: 1_000,
  updatedAtMs: 1_000,
  payload: {
    kind: "interaction_card",
    runId: "run-1",
    interactionId: `int-${epoch}`,
    interactionKind: "approval",
    state,
    promptPreview: `approval-log-${epoch}`,
    options: [{ id: "allow", label: "允许", effect: "grant" }],
    ...(state === "decision_applied"
      ? { resolution: { optionId: "allow", decidedByDeviceId: "dev-1", decidedAtMs: NOW_MS } }
      : {}),
  },
});

interface SpecOutboxRow {
  readonly status: string;
  readonly attempted: boolean;
}

interface SpecState {
  readonly outbox: ReadonlyMap<string, SpecOutboxRow>;
  readonly approval: { readonly status: string };
  readonly connected: boolean;
  readonly inFlight: ReadonlySet<string>;
  readonly gwLedger: ReadonlyMap<string, string>;
  readonly cardEpoch: bigint;
  readonly appliedEpoch: bigint;
  readonly approvalExecs: bigint;
}

function viewOfSpec(s: SpecState) {
  return {
    outbox: mapValues(s.outbox, (row) => ({ status: row.status, attempted: row.attempted })),
    inFlight: [...s.inFlight].sort(),
    approvalStatus: s.approval.status,
    connected: s.connected,
    gwLedger: mapValues(s.gwLedger, (st) => st),
    cardEpoch: Number(s.cardEpoch),
    appliedEpoch: Number(s.appliedEpoch),
    approvalExecs: Number(s.approvalExecs),
  };
}

class ClientWorld {
  /** 经 `ClientSqlite` Service 注入的共享内存库：跨 `Restart` 保留所有持久化表，免除 400 次磁盘 fsync。 */
  private readonly sharedDb = new DatabaseSync(":memory:");
  private readonly runtime = ManagedRuntime.make(TestClock.layer());
  private appScope: Scope.Closeable | null = null;
  private client!: AmgClientService["Service"];
  private initialTarget!: RenderedApprovalTarget;

  private nowMs = NOW_MS;
  private connected = true;
  private activeSocket: { alive: boolean; readonly report: ReportTransport } | null = null;
  private readonly inFlight = new Map<
    string,
    Deferred.Deferred<{ readonly result: CommandSubmitResult; readonly serverNowMs: number }, ProtocolInvariantError>
  >();
  private readonly stragglers = new Set<string>();
  private readonly gwLedger = new Map<string, "absent" | "pending" | "committed" | "cancelled">([
    ["t1", "absent"],
    ["s1", "absent"],
    ["a1", "absent"],
  ]);
  private cardEpoch = 1;
  private appliedEpoch = 0;
  private approvalExecs = 0;
  private nextApproveOutcome: "commit" | "ack_lost" | "drop_before" = "commit";

  static async boot(): Promise<ClientWorld> {
    const world = new ClientWorld();
    await world.runtime.runPromise(TestClock.setTime(NOW_MS));
    await world.bootApp(true);
    world.initialTarget = world.client.kernel.bindRenderedApprovalTarget(AGENT, CONV, 1);
    return world;
  }

  private sqliteLayer(): Layer.Layer<ClientSqlite> {
    const db = this.sharedDb;
    const handle: SqliteDatabase = {
      exec: (sql) => db.exec(sql),
      prepare: (sql) => db.prepare(sql) as unknown as ReturnType<SqliteDatabase["prepare"]>,
      // App 重启时保留同一份“落盘”数据库，直到整条轨迹 close() 才真正释放。
      close: () => {},
    };
    return Layer.succeed(ClientSqlite, ClientSqlite.of({ open: () => handle }));
  }

  private driverLayer(): Layer.Layer<NorthboundTransportDriver> {
    const self = this;
    return Layer.succeed(
      NorthboundTransportDriver,
      NorthboundTransportDriver.of({
        connect: (_onPush, report) =>
          Effect.gen(function* () {
            if (!self.connected) {
              return yield* Effect.fail(
                new ProtocolInvariantError("WS_UPGRADE_FAILED", "offline", true),
              );
            }
            const sock = { alive: true, report };
            self.activeSocket = sock;
            const lastFrameAtMs = yield* Ref.make(NOW_MS);

            const rpc = (req: NorthboundRpcCallPayload) =>
              Effect.gen(function* () {
                if (!sock.alive) {
                  return yield* Effect.fail(
                    new ProtocolInvariantError("NORTHBOUND_WS_CLOSED", "closed", true),
                  );
                }

                if (req.method === "command.submit") {
                  const { clientCommandId, command, submittedEventLogId } = req.params;
                  if (command.kind === "interaction.resolve") {
                    const outcome = self.nextApproveOutcome;
                    if (outcome === "drop_before") {
                      self.dropTransport();
                      return yield* Effect.fail(
                        new ProtocolInvariantError("NORTHBOUND_WS_CLOSED", "drop_before", true),
                      );
                    }
                    if (submittedEventLogId !== `log-${self.cardEpoch}`) {
                      return yield* Effect.fail(
                        new ProtocolInvariantError("INTERACTION_NOT_PENDING", "wrong epoch", false),
                      );
                    }
                    if (self.gwLedger.get("a1") === "absent") {
                      self.gwLedger.set("a1", "committed");
                      self.appliedEpoch = self.cardEpoch;
                      self.approvalExecs += 1;
                    }
                    if (outcome === "ack_lost") {
                      self.dropTransport();
                      return yield* Effect.fail(
                        new ProtocolInvariantError("NORTHBOUND_WS_CLOSED", "ack_lost", true),
                      );
                    }
                    return {
                      serverNowMs: self.nowMs,
                      result: {
                        delivery: "committed",
                        resolvedItem: makeCard(self.cardEpoch, "decision_applied", 2),
                      },
                    };
                  }

                  // 发件箱指令 t1 / s1：挂起等待 GatewayAccept 或断线。
                  const d = yield* Deferred.make<
                    { readonly result: CommandSubmitResult; readonly serverNowMs: number },
                    ProtocolInvariantError
                  >();
                  self.inFlight.set(clientCommandId, d);
                  return yield* Deferred.await(d);
                }

                if (req.method === "mailbox.cancel") {
                  const id = req.params.clientCommandId;
                  if (self.gwLedger.get(id) === "pending") {
                    self.gwLedger.set(id, "cancelled");
                    return { serverNowMs: self.nowMs, result: { cancelled: true } };
                  }
                  return { serverNowMs: self.nowMs, result: { cancelled: false } };
                }

                if (req.method === "mailbox.getOutcome") {
                  const status = self.gwLedger.get(req.params.clientCommandId) ?? "absent";
                  if (status === "absent") {
                    return { serverNowMs: self.nowMs, result: { found: false, reason: "absent" } };
                  }
                  return {
                    serverNowMs: self.nowMs,
                    result: {
                      found: true,
                      mailboxSeq: 1,
                      status,
                      submittedEventLogId: `log-${self.appliedEpoch || 1}`,
                      dispatchedEventLogId: `log-${self.appliedEpoch || 1}`,
                    },
                  };
                }

                if (req.method === "sync.getDifference") {
                  const rev = self.gwLedger.get("a1") === "committed" ? 2 : 1;
                  return {
                    serverNowMs: self.nowMs,
                    result: {
                      kind: "too_long",
                      agentId: AGENT,
                      eventLogId: `log-${self.cardEpoch}`,
                      snapshotPts: rev,
                      conversations: [self.conversationSummary(rev)],
                      chatListHole: null,
                    },
                  };
                }

                if (req.method === "timeline.getRange") {
                  const committed = self.gwLedger.get("a1") === "committed";
                  const rev = committed ? 2 : 1;
                  return {
                    serverNowMs: self.nowMs,
                    result: {
                      hostEventLogId: `log-${self.cardEpoch}`,
                      res: {
                        timelineRevision: rev,
                        items: [
                          makeCard(
                            self.cardEpoch,
                            committed ? "decision_applied" : "pending",
                            rev,
                          ),
                        ],
                      },
                    },
                  };
                }

                return { serverNowMs: NOW_MS, result: {} };
              });

            return {
              socketId: `s-${Math.random()}`,
              isAlive: () => sock.alive,
              lastFrameAtMs,
              ping: Effect.void,
              rpc: rpc as ScopedNorthboundTransport["rpc"],
            };
          }),
      }),
    );
  }

  private conversationSummary(rev: number) {
    return {
      agentId: AGENT,
      conversationId: CONV,
      accountId: "acc-1",
      providerInstanceId: "prov-1",
      providerKind: "codex",
      nativeThreadRef: "t-1",
      capabilities: DEFAULT_PROVIDER_CAPABILITIES,
      folder: "primary" as const,
      title: "模型重放",
      pinOrder: 0,
      muted: false,
      syncMode: "normal" as const,
      deleted: false,
      maxConvSeq: 1,
      maxVisibleSeq: 1,
      readVisibleSeq: 1,
      timelineRevision: rev,
      activeRunId: "run-1",
      activeRunState: "running" as const,
      queuedRunCount: 0,
      queueHeld: false,
      lastActivityAtMs: 1_000,
      lastPreviewText: "",
      updatedPts: rev,
    };
  }

  private seedLocalCard(): void {
    const committed = this.gwLedger.get("a1") === "committed";
    const rev = committed ? 2 : 1;
    this.client.kernel.applyDifference(
      {
        kind: "too_long",
        agentId: AGENT,
        eventLogId: `log-${this.cardEpoch}`,
        snapshotPts: rev,
        conversations: [this.conversationSummary(rev)],
        chatListHole: null,
      },
      this.client.kernel.getCursor(AGENT),
    );
    this.client.kernel.markAgentSyncedFromRemote(AGENT, this.nowMs);
    this.client.kernel.applyTimelineRange({
      agentId: AGENT,
      conversationId: CONV,
      fromSeq: 1,
      toSeq: 1,
      requestedEventLogId: `log-${this.cardEpoch}`,
      hostEventLogId: `log-${this.cardEpoch}`,
      res: {
        timelineRevision: rev,
        items: [makeCard(this.cardEpoch, committed ? "decision_applied" : "pending", rev)],
      },
    });
  }

  private async bootApp(connectNow: boolean): Promise<void> {
    const scope = Effect.runSync(Scope.make());
    this.appScope = scope;
    const ctx = await this.runtime.runPromise(
      Layer.build(
        AmgClientService.makeLayer({
          accountId: "acc-1",
          deviceId: "dev-1",
        }).pipe(
          Layer.provide(this.driverLayer()),
          Layer.provide(this.sqliteLayer()),
          Layer.provide(nodeRandomIdLayer),
        ),
      ).pipe(Scope.provide(scope), Random.withSeed(0)),
    );
    this.client = Effect.runSync(Effect.provide(AmgClientService, ctx));
    this.seedLocalCard();
    if (connectNow) {
      await this.runtime.runPromise(this.client.connect);
    }
  }

  private dropTransport(): void {
    this.connected = false;
    if (this.activeSocket && this.activeSocket.alive) {
      this.activeSocket.alive = false;
      this.activeSocket.report("closed");
    }
    this.activeSocket = null;
    for (const [id, d] of this.inFlight) {
      this.stragglers.add(id);
      Deferred.doneUnsafe(
        d,
        Effect.fail(new ProtocolInvariantError("NORTHBOUND_WS_CLOSED", "dropped", true)),
      );
    }
    this.inFlight.clear();
  }

  private registerOnGateway(c: string): CommandSubmitResult {
    const existing = this.gwLedger.get(c)!;
    if (existing !== "absent") {
      return existing === "pending"
        ? { delivery: "accepted_by_mailbox", mailboxSeq: 1, expiresAtMs: this.nowMs + 600_000 }
        : { delivery: "already_settled_tombstone", outcome: existing };
    }
    if (c === "t1") {
      this.gwLedger.set("t1", "pending");
      return { delivery: "accepted_by_mailbox", mailboxSeq: 1, expiresAtMs: this.nowMs + 600_000 };
    }
    this.gwLedger.set(c, "committed");
    return { delivery: "committed" };
  }

  async enqueueOutbox(c: string): Promise<void> {
    this.runtime.runFork(
      Effect.ignore(
        this.client.submitMailboxCommand({
          agentId: AGENT,
          clientCommandId: c,
          command: COMMANDS[c]!,
        }),
      ),
    );
    await this.settle();
  }

  async gatewayAccept(c: string): Promise<void> {
    const d = this.inFlight.get(c);
    assert.ok(d, `期望 ${c} 正在 inFlight`);
    this.inFlight.delete(c);
    const result = this.registerOnGateway(c);
    Deferred.doneUnsafe(d, Effect.succeed({ result, serverNowMs: this.nowMs }));
    await this.settle();
  }

  async loseConnection(): Promise<void> {
    this.dropTransport();
    await this.settle();
  }

  stragglerArrives(c: string): void {
    assert.ok(this.stragglers.has(c), `期望 ${c} 在 stragglers 中`);
    this.stragglers.delete(c);
    this.registerOnGateway(c);
  }

  async withdraw(c: string): Promise<void> {
    const ok = await this.runtime.runPromise(this.client.cancelPendingMailbox(AGENT, c));
    assert.equal(ok, true);
    await this.settle();
  }

  async approveAttempt(outcome: "commit" | "ack_lost" | "drop_before"): Promise<void> {
    this.nextApproveOutcome = outcome;
    const exit = await this.runtime.runPromise(
      Effect.exit(
        this.client.approveCard({
          agentId: AGENT,
          conversationId: CONV,
          convSeq: 1,
          optionId: "allow",
          commandId: "a1",
          renderedTarget: this.initialTarget,
        }),
      ),
    );
    if (outcome === "commit" && this.cardEpoch === 1) {
      assert.equal(exit._tag, "Success");
    } else {
      assert.equal(exit._tag, "Failure");
    }
    await this.settle();
  }

  rotateCard(): void {
    this.cardEpoch = 2;
    this.seedLocalCard();
  }

  async reconnect(): Promise<void> {
    this.connected = true;
    await this.runtime.runPromise(this.client.connect);
    await this.settle();
  }

  async restart(): Promise<void> {
    this.dropTransport();
    if (this.appScope) {
      await this.runtime.runPromise(Scope.close(this.appScope, Exit.void));
      this.appScope = null;
    }
    await this.bootApp(false);
    await this.settle();
  }

  async advancePastStopTtl(): Promise<void> {
    const stepMs = 16 * 60_000;
    this.nowMs += stepMs;
    await this.runtime.runPromise(TestClock.adjust(`${stepMs} millis`));
    await this.settle();
  }

  async settle(): Promise<void> {
    // 推进 0ms 并让出多轮，确保同步/异步发件箱 pump 与回调全部落定。
    for (let i = 0; i < 6; i += 1) {
      await this.runtime.runPromise(TestClock.adjust(0));
      await new Promise((resolve) => setImmediate(resolve));
    }
    // 顺手守卫一条关键负向不变量：任何在本机已 attempted 且仍 queued 的条目都不允许被撤回。
    const rows = this.client.kernel.db
      .prepare("SELECT client_command_id, status, attempted FROM local_pending_commands")
      .all() as Array<{ client_command_id: string; status: string; attempted: number }>;
    for (const row of rows) {
      if (row.status === "queued" && Number(row.attempted) === 1) {
        const err = await this.runtime.runPromise(
          Effect.flip(this.client.cancelPendingMailbox(AGENT, row.client_command_id)),
        );
        assert.equal(err.code, "OUTBOX_DELIVERY_UNKNOWN");
      }
    }
  }

  view() {
    const outboxRows = this.client.kernel.db
      .prepare("SELECT client_command_id, status, attempted FROM local_pending_commands")
      .all() as Array<{ client_command_id: string; status: string; attempted: number }>;
    const byId = new Map(outboxRows.map((r) => [r.client_command_id, r]));

    const approvalRow = this.client.kernel.db
      .prepare("SELECT local_status FROM local_approval_commands WHERE client_command_id = 'a1'")
      .get() as { local_status: string } | undefined;

    return {
      outbox: mapValues(
        ["t1", "s1"].map((id) => {
          const row = byId.get(id);
          return [
            id,
            row
              ? { status: row.status, attempted: Number(row.attempted) === 1 }
              : { status: "absent", attempted: false },
          ] as const;
        }),
        (v) => v,
      ),
      inFlight: [...this.inFlight.keys()].sort(),
      approvalStatus: approvalRow?.local_status ?? "none",
      connected: this.connected,
      gwLedger: mapValues(this.gwLedger, (st) => st),
      cardEpoch: this.cardEpoch,
      appliedEpoch: this.appliedEpoch,
      approvalExecs: this.approvalExecs,
    };
  }

  async close(): Promise<void> {
    this.dropTransport();
    if (this.appScope) {
      await this.runtime.runPromise(Scope.close(this.appScope, Exit.void));
      this.appScope = null;
    }
    await this.runtime.dispose();
    this.sharedDb.close();
  }
}

test("客户端发件箱与审批冻结：按模型的操作序列重放，本地状态与网关账本逐步一致", { timeout: 300_000 }, (t) =>
  replayModel<ClientWorld, SpecState>(t, {
    spec: "client.qnt",
    boot: () => ClientWorld.boot(),
    viewOfSpec,
    actions: {
      EnqueueOutbox: { picks: ["c"], run: (w, { c }) => w.enqueueOutbox(c) },
      GatewayAccept: { picks: ["c"], run: (w, { c }) => w.gatewayAccept(c) },
      LoseConnection: { picks: [], run: (w) => w.loseConnection() },
      StragglerArrives: { picks: ["c"], run: (w, { c }) => w.stragglerArrives(c) },
      Withdraw: { picks: ["c"], run: (w, { c }) => w.withdraw(c) },
      ApproveAttempt: { picks: ["outcome"], run: (w, { outcome }) => w.approveAttempt(outcome) },
      RotateCard: { picks: [], run: (w) => w.rotateCard() },
      Reconnect: { picks: [], run: (w) => w.reconnect() },
      Restart: { picks: [], run: (w) => w.restart() },
      AdvancePastStopTtl: { picks: [], run: (w) => w.advancePastStopTtl() },
    },
  }),
);
