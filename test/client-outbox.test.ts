/** 客户端发件箱（规范 §7.4）：落盘与时限、定序、重试、撤回。随机交错见 client-outbox.property.test.ts。 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { test } from "node:test";

import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as TestClock from "effect/testing/TestClock";
import type * as Scope from "effect/Scope";

import { startLiveGatewayServer } from "@starlink/agent-gateway";
import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import {
  GatewayClientRuntime,
  createAmgMobileWebSdk,
  createNodeDatabaseRegistry,
  type SqliteDatabase,
} from "@starlink/gateway-client-runtime";
import { makeOutbox, type Outbox } from "@starlink/gateway-client-runtime/outbox";
import { OutboxStore } from "@starlink/gateway-client-runtime/outboxStore";
import {
  ProtocolInvariantError,
  type CommandSubmitResult,
  type MailboxCommand,
} from "@starlink/gateway-contracts";
import {
  createTestIdentityProvider,
  registerTestAgent,
  waitForCondition,
} from "@starlink/gateway-testkit";

const AGENT = "ag-1";
const MINUTE = 60_000;
const DAY = 24 * 60 * MINUTE;

const submitTurn = (conversationId: string, runId: string): MailboxCommand => ({
  kind: "turn.submit",
  conversationId,
  runId,
  userItemId: `u-${runId}`,
  assistantItemId: `a-${runId}`,
  promptText: runId,
  nowMs: 1,
});
const stop = (conversationId: string, runId: string): MailboxCommand => ({
  kind: "turn.interrupt",
  conversationId,
  runId,
  expectedRunAttemptId: null,
  nowMs: 1,
});
const approve = (conversationId: string): MailboxCommand => ({
  kind: "interaction.resolve",
  conversationId,
  itemId: "card",
  interactionId: "ix",
  optionId: "yes",
  deviceId: "dev-1",
  nowMs: 1,
});

// ---------------------------------------------------------------- 落盘与时限

/** 同一台手机：数据库与墙钟一直都在，每次 `boot` 换一个启动标识，单调时钟重新计时。 */
function phone() {
  const registry = createNodeDatabaseRegistry();
  const kernel = new GatewayClientRuntime({
    env: "test",
    accountId: "acc-1",
    deviceId: "dev-1",
    bootId: "boot-phone-init",
    registry,
  });
  const clock = { monotonic: 1_000, wall: 100 * DAY, server: null as number | null };
  let boots = 0;
  const boot = (maxUncertaintyMs = 0) => {
    const bootId = `boot-${++boots}`;
    return new OutboxStore({
      db: kernel.db,
      accountId: "acc-1",
      clock: {
        bootId,
        monotonicMs: () => clock.monotonic,
        wallMs: () => clock.wall,
        serverMs: () => clock.server,
        maxUncertaintyMs,
      },
    });
  };
  return { clock, boot };
}

const put = (store: OutboxStore, clientCommandId: string, command: MailboxCommand) =>
  store.enqueue({ agentId: AGENT, clientCommandId, command, originEventLogId: "log-1" });

test("时限按单调时钟计：恰好等于时限仍可发送，超过才过期", () => {
  const { clock, boot } = phone();
  const store = boot();
  const entry = put(store, "s1", stop("cv", "r1"));
  clock.wall += 30 * DAY; // 墙钟怎么跳都不影响同一次启动
  clock.monotonic += 15 * MINUTE;
  assert.deepEqual(store.age(entry), { kind: "sendable", clientElapsedMs: 15 * MINUTE });
  clock.monotonic += 1;
  assert.deepEqual(store.age(entry), { kind: "expired" });
  clock.monotonic = 0;
  assert.deepEqual(store.age(entry), { kind: "unprovable" });
});

test("重启后：停止在 15 分钟内仍有效、超时才作废；任务与停止共用墙钟与服务端证据，没有证据就暂停", () => {
  const { clock, boot } = phone();
  clock.server = 100 * DAY;
  const before = boot();
  const halt = put(before, "s1", stop("cv", "r1"));
  const draft = put(before, "t1", submitTurn("cv", "r1"));
  const after = boot(2 * MINUTE);
  clock.server = null;

  clock.wall += 5 * MINUTE;
  assert.deepEqual(after.age(halt), { kind: "sendable", clientElapsedMs: 5 * MINUTE });

  // 误差（2 分钟）跨越 15 分钟停止时限且无服务端锚点时，暂停等待证据而非放行。
  clock.wall += 9 * MINUTE; // 共 14 分钟，14 + 2 > 15
  assert.deepEqual(after.age(halt), { kind: "unprovable" });

  // 超过 15 分钟后本地判定过期。
  clock.wall += 2 * MINUTE; // 共 16 分钟
  assert.deepEqual(after.age(halt), { kind: "expired" });

  clock.wall = 100 * DAY + DAY;
  assert.deepEqual(after.age(draft), { kind: "sendable", clientElapsedMs: DAY });
  clock.wall -= 2 * DAY; // 设备时钟被拨回入队之前
  assert.deepEqual(after.age(draft), { kind: "unprovable" });
  clock.server = 108 * DAY;
  assert.deepEqual(after.age(draft), { kind: "expired" });
});

test("时钟误差跨越时限而又没有服务端证据时不作判断", () => {
  const { clock, boot } = phone();
  const draft = put(boot(), "t1", submitTurn("cv", "r1"));
  const after = boot(2 * MINUTE);
  clock.wall += 7 * DAY - MINUTE;
  assert.deepEqual(after.age(draft), { kind: "unprovable" });
  clock.wall -= 2 * MINUTE;
  assert.equal(after.age(draft).kind, "sendable");
});

test("发出过的指令不由本地宣布过期，而是带着超限的耗时再问一次网关", () => {
  const { clock, boot } = phone();
  const before = boot();
  const halt = put(before, "s1", stop("cv", "r1"));
  before.markAttempted(halt.seq);
  clock.wall += 16 * MINUTE;
  const store = boot();
  assert.deepEqual(store.age(store.find("s1")!), {
    kind: "sendable",
    clientElapsedMs: 16 * MINUTE,
  });
});

test("同一 ID 只保存一份：内容不同则拒绝，已被拒绝的重新排队；审批不得保存", () => {
  const { boot } = phone();
  const store = boot();
  const first = put(store, "t1", submitTurn("cv", "r1"));
  assert.equal(put(store, "t1", { ...submitTurn("cv", "r1"), nowMs: 9 }).seq, first.seq);
  assert.throws(() => put(store, "t1", submitTurn("cv", "r2")), /mutated semantic payload/);
  put(store, "t2", submitTurn("cv", "r2"));
  store.reject(first.seq, "X", "x");
  const again = put(store, "t1", submitTurn("cv", "r1"));
  assert.deepEqual([again.rejection, again.attempted], [null, false]);
  assert.deepEqual(store.list().map((e) => e.clientCommandId), ["t2", "t1"]);
  assert.throws(() => put(store, "a1", approve("cv")), /cannot enter local offline outbox/);
});

test("发出过的事实不会丢：重启后仍在，被拒绝后重新提交也仍在", () => {
  const { boot } = phone();
  const before = boot();
  before.markAttempted(put(before, "t1", submitTurn("cv", "r1")).seq);
  put(before, "t2", submitTurn("cv", "r2"));
  const store = boot();
  assert.deepEqual(store.list().map((e) => e.attempted), [true, false]);
  store.reject(store.find("t1")!.seq, "X", "x");
  assert.equal(put(store, "t1", submitTurn("cv", "r1")).attempted, true);
});

test("旧库升级：保留排队中的指令并按可能已送达处理，也不作废已有来源证据的缓存行", () => {
  const registry = createNodeDatabaseRegistry();
  const open = () =>
    new GatewayClientRuntime({
      env: "test",
      accountId: "acc-1",
      deviceId: "dev-1",
      bootId: "boot-upgrade-test",
      registry,
    });
  const db: SqliteDatabase = open().db;
  db.exec(`
    ALTER TABLE local_pending_commands DROP COLUMN attempted;
    ALTER TABLE local_pending_commands DROP COLUMN reject_code;
    ALTER TABLE local_pending_commands DROP COLUMN reject_message;
    INSERT INTO local_conversations (agent_id, conversation_id, row_json, synced_event_log_id, timeline_stale, cached_timeline_revision)
      VALUES ('ag-1', 'cv', '{}', 'log-1', 0, 7);
    PRAGMA user_version = 410;`);
  db.prepare(
    `INSERT INTO local_pending_commands (account_id, agent_id, client_command_id, conversation_id, command_kind, payload_json, status)
     VALUES ('acc-1', 'ag-1', 't1', 'cv', 'turn.submit', ?, 'queued')`,
  ).run(JSON.stringify(submitTurn("cv", "r1")));
  open();
  const row = db.prepare("SELECT attempted FROM local_pending_commands").get() as {
    attempted: number;
  };
  assert.equal(row.attempted, 1);
  const cached = db.prepare("SELECT cached_timeline_revision AS rev FROM local_conversations").get() as {
    rev: number;
  };
  assert.equal(cached.rev, 7);
});

// ---------------------------------------------------------------- 发送

type Answer = CommandSubmitResult | ProtocolInvariantError;
const COMMITTED: CommandSubmitResult = { delivery: "committed" };
const lost = new ProtocolInvariantError("NORTHBOUND_WS_CLOSED", "lost", true);

interface Bench {
  readonly outbox: Outbox;
  readonly clock: ReturnType<typeof phone>["clock"];
  /** 已发出、尚未答复的指令。 */
  readonly inFlight: () => string[];
  readonly sent: string[];
  readonly answer: (id: string, answer: Answer) => Effect.Effect<void>;
  readonly setConnected: (connected: boolean) => Effect.Effect<void>;
  readonly submit: (
    id: string,
    command: MailboxCommand,
  ) => Effect.Effect<Fiber.Fiber<string>, never, Scope.Scope>;
  readonly status: () => Record<string, string>;
  readonly gateway: {
    cancel: Effect.Effect<boolean, ProtocolInvariantError>;
  };
  readonly writable: { error: ProtocolInvariantError | null };
}

const settleFibers = TestClock.adjust("0 millis");

const withBench = (body: (bench: Bench) => Effect.Effect<void, unknown, Scope.Scope>) =>
  Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { clock, boot } = phone();
        const pending = new Map<string, Deferred.Deferred<CommandSubmitResult, ProtocolInvariantError>>();
        const sent: string[] = [];
        let connected = false;
        const gateway: Bench["gateway"] = {
          cancel: Effect.succeed(false),
        };
        const writable: Bench["writable"] = { error: null };
        const outbox = yield* makeOutbox({
          store: boot(),
          gateway: {
            isConnected: () => connected,
            connect: Effect.suspend(() => (connected ? Effect.void : Effect.fail(lost))),
            submit: (entry) =>
              Effect.suspend(() => {
                sent.push(entry.clientCommandId);
                const reply = Deferred.makeUnsafe<CommandSubmitResult, ProtocolInvariantError>();
                pending.set(entry.clientCommandId, reply);
                return Deferred.await(reply);
              }),
            cancel: () => gateway.cancel,
          },
          assertWritable: () => {
            if (writable.error) throw writable.error;
          },
          onChange: () => {},
        });
        yield* body({
          outbox,
          clock,
          sent,
          gateway,
          writable,
          inFlight: () => [...pending.keys()],
          answer: (id, answer) =>
            Effect.suspend(() => {
              const reply = pending.get(id)!;
              pending.delete(id);
              Deferred.doneUnsafe(
                reply,
                answer instanceof ProtocolInvariantError ? Effect.fail(answer) : Effect.succeed(answer),
              );
              return settleFibers;
            }),
          setConnected: (next) =>
            Effect.suspend(() => {
              connected = next;
              if (next) outbox.onConnected();
              return settleFibers;
            }),
          submit: (id, command) =>
            outbox
              .submit({ agentId: AGENT, clientCommandId: id, command, originEventLogId: null })
              .pipe(
                Effect.match({ onSuccess: (r) => r.delivery, onFailure: (e) => `!${e.code}` }),
                Effect.forkScoped,
                Effect.tap(() => settleFibers),
              ),
          status: () =>
            Object.fromEntries(outbox.view().map((e) => [e.clientCommandId, e.status])),
        });
      }),
    ).pipe(Effect.provide(TestClock.layer())),
  );

test("离线提交立即答复已保存；联网后各会话互不等待，停止等它的目标提交", () =>
  withBench((b) =>
    Effect.gen(function* () {
      const first = yield* b.submit("a1", submitTurn("cv-a", "r1"));
      assert.equal(yield* Fiber.join(first), "queued_on_device");
      yield* b.submit("a1-stop", stop("cv-a", "r1"));
      yield* b.submit("a2", submitTurn("cv-a", "r2"));
      yield* b.submit("a-old-stop", stop("cv-a", "r0"));
      yield* b.submit("b1", submitTurn("cv-b", "r3"));
      assert.deepEqual(b.sent, []);

      yield* b.setConnected(true);
      assert.deepEqual(b.inFlight(), ["a1", "a-old-stop", "b1"]);
      yield* b.answer("a1", COMMITTED);
      assert.deepEqual(b.inFlight(), ["a-old-stop", "b1", "a1-stop", "a2"]);
    }),
  ));

test("答复丢失后标为 unconfirmed，后序继续等待；重连后以同一 ID 重发", () =>
  withBench((b) =>
    Effect.gen(function* () {
      yield* b.setConnected(true);
      const turn = yield* b.submit("a1", submitTurn("cv-a", "r1"));
      const halt = yield* b.submit("a1-stop", stop("cv-a", "r1"));
      yield* b.setConnected(false);
      yield* b.answer("a1", lost);
      assert.equal(yield* Fiber.join(turn), "queued_on_device");
      assert.equal(yield* Fiber.join(halt), "queued_on_device");
      assert.deepEqual(b.status(), { a1: "unconfirmed", "a1-stop": "queued" });
      yield* TestClock.adjust("1 minute");
      assert.deepEqual(b.sent, ["a1"]);

      yield* b.setConnected(true);
      yield* b.answer("a1", { delivery: "already_settled_tombstone", outcome: "committed" });
      yield* b.answer("a1-stop", COMMITTED);
      assert.deepEqual(b.sent, ["a1", "a1", "a1-stop"]);
      assert.deepEqual(b.status(), {});
    }),
  ));

test("网关暂时拒绝时自动重试，只拖住同会话的后序", () =>
  withBench((b) =>
    Effect.gen(function* () {
      yield* b.setConnected(true);
      yield* b.submit("a1", submitTurn("cv-a", "r1"));
      yield* b.answer("a1", new ProtocolInvariantError("BUSY", "later", true));
      const second = yield* b.submit("a2", submitTurn("cv-a", "r2"));
      assert.equal(yield* Fiber.join(second), "queued_on_device");
      yield* b.submit("b1", submitTurn("cv-b", "r3"));
      assert.deepEqual(b.sent, ["a1", "b1"]);
      yield* TestClock.adjust("500 millis");
      assert.deepEqual(b.sent, ["a1", "b1", "a1"]);
    }),
  ));

test("拒绝只交付一次：提交者在等就交给他，否则留在快照里直到清除", () =>
  withBench((b) =>
    Effect.gen(function* () {
      const refused = new ProtocolInvariantError("NO", "no", false);
      yield* b.submit("a1", submitTurn("cv-a", "r1"));
      yield* b.setConnected(true);
      yield* b.answer("a1", refused);
      assert.deepEqual(b.status(), { a1: "rejected" });
      assert.equal(b.outbox.view()[0]!.rejection!.code, "NO");
      assert.equal(yield* b.outbox.withdraw(AGENT, "a1"), true);

      const waited = yield* b.submit("a2", submitTurn("cv-a", "r2"));
      yield* b.answer("a2", refused);
      assert.equal(yield* Fiber.join(waited), "!NO");
      assert.deepEqual(b.status(), {});
    }),
  ));

test("离线超过时限的停止不再发送，并留下提示", () =>
  withBench((b) =>
    Effect.gen(function* () {
      yield* b.submit("s1", stop("cv-a", "r1"));
      b.clock.monotonic += 15 * MINUTE + 1;
      yield* b.setConnected(true);
      assert.deepEqual(b.sent, []);
      assert.equal(b.outbox.view()[0]!.rejection!.code, "MAILBOX_COMMAND_TTL_EXPIRED");
    }),
  ));

test("撤回：只有从未发出的能在本机撤回；可能已送达的只能停止，受理后由网关裁决", () =>
  withBench((b) =>
    Effect.gen(function* () {
      yield* b.submit("a1", submitTurn("cv-a", "r1"));
      assert.equal(yield* b.outbox.withdraw(AGENT, "a1"), true);

      yield* b.submit("a2", submitTurn("cv-a", "r2"));
      yield* b.setConnected(true);
      b.gateway.cancel = Effect.die("结果未知时不应询问网关");
      const refuse = Effect.map(Effect.flip(b.outbox.withdraw(AGENT, "a2")), (err) =>
        assert.equal(err.code, "OUTBOX_DELIVERY_UNKNOWN"),
      );
      yield* refuse;
      yield* b.setConnected(false);
      yield* b.answer("a2", lost);
      yield* refuse;
      assert.deepEqual(b.status(), { a2: "unconfirmed" });

      // 停止随后送达，排在重新核对的提交之后。
      yield* b.submit("a2-stop", stop("cv-a", "r2"));
      yield* b.setConnected(true);
      yield* b.answer("a2", { delivery: "accepted_by_mailbox", mailboxSeq: 1, expiresAtMs: 1, ledgerStatus: "pending" });
      assert.deepEqual(b.sent, ["a2", "a2", "a2-stop"]);
      b.gateway.cancel = Effect.succeed(true);
      assert.equal(yield* b.outbox.withdraw(AGENT, "a2"), true);
    }),
  ));

test("审批不得越过仍在本机的停止", () =>
  withBench((b) =>
    Effect.gen(function* () {
      yield* b.submit("s1", stop("cv-a", "r1"));
      const early = yield* Effect.flip(b.outbox.assertNoPredecessor(AGENT, approve("cv-a")));
      assert.equal(early.code, "MAILBOX_PREDECESSOR_PENDING");
      yield* b.outbox.assertNoPredecessor(AGENT, approve("cv-b"));
      yield* b.setConnected(true);
      yield* b.answer("s1", COMMITTED);
      yield* b.outbox.assertNoPredecessor(AGENT, approve("cv-a"));
    }),
  ));

test("Agent 等待客户端升级期间，已排队的指令不发送，解除后自动继续", () =>
  withBench((b) =>
    Effect.gen(function* () {
      yield* b.submit("a1", submitTurn("cv-a", "r1"));
      b.writable.error = new ProtocolInvariantError("CLIENT_UPGRADE_REQUIRED", "upgrade", false);
      yield* b.setConnected(true);
      assert.equal(yield* Fiber.join(yield* b.submit("a2", submitTurn("cv-a", "r2"))), "!CLIENT_UPGRADE_REQUIRED");
      yield* TestClock.adjust("1 minute");
      assert.deepEqual(b.sent, []);
      b.writable.error = null;
      yield* TestClock.adjust("30 seconds");
      assert.deepEqual(b.sent, ["a1"]);
    }),
  ));

// ---------------------------------------------------------------- 真实网关

test("真实网关：没有网络时提交、关掉 App，重新打开并联网后按顺序送达", async () => {
  const identity = await createTestIdentityProvider();
  const gw = await startLiveGatewayServer({
    clientAuthenticator: makeJwtClientAuthenticator(identity),
  });
  const dbDir = fs.mkdtempSync(path.join(os.tmpdir(), "outbox-sdk-"));
  let online = false;
  const openApp = () =>
    createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gw.httpBaseUrl,
      gatewayWsBaseUrl: gw.wsBaseUrl,
      accessToken: async () => {
        if (!online) throw new Error("offline");
        return identity.issue("acc-1");
      },
      accountId: "acc-1",
      deviceId: "dev-1",
      dbDir,
    });
  try {
    registerTestAgent(gw.kernel, { agentId: AGENT, accountId: "acc-1" });
    const before = openApp();
    const commands: [string, MailboxCommand][] = [
      ["mk", { kind: "conversation.create", conversationId: "cv", title: "cv", nowMs: 1 }],
      ["t1", submitTurn("cv", "r1")],
      ["t2", submitTurn("cv", "r2")],
    ];
    const receipts = await Promise.all(
      commands.map(([clientCommandId, command]) =>
        before.submitMailboxCommand({ agentId: AGENT, clientCommandId, command }),
      ),
    );
    assert.deepEqual(receipts.map((r) => r.delivery), Array(3).fill("queued_on_device"));
    await assert.rejects(
      before.submitMailboxCommand({ agentId: AGENT, clientCommandId: "ok", command: approve("cv") }),
      (err: ProtocolInvariantError) => err.code === "WS_TICKET_ISSUE_FAILED",
    );
    await before.close();

    online = true;
    const after = openApp();
    assert.deepEqual(after.getSnapshot().outbox.map((e) => e.clientCommandId), ["mk", "t1", "t2"]);
    await after.connect();
    await waitForCondition("发件箱清空", () => after.getSnapshot().outbox.length, (n) => n === 0, 5_000);
    const arrived = await after.listPendingMailbox(AGENT);
    assert.deepEqual(arrived.map((e) => e.clientCommandId), ["mk", "t1", "t2"]);
    await after.close();
  } finally {
    await gw.close();
    fs.rmSync(dbDir, { recursive: true, force: true });
  }
});
