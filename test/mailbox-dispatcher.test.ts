/**
 * 信箱派发路径的确定性测试：真实账本（内存 SQLite）+ 可控的 Host 端口。
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";

import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import type * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";

import { StatelessAgentGateway, type MailboxLaneSlots } from "@starlink/agent-gateway/kernel";
import {
  makeMailboxDispatcher,
  type ConsumeCommandRequest,
  type ReconcileCommandRequest,
} from "@starlink/agent-gateway/mailboxDispatcher";
import {
  GATEWAY_CONTROL_SCHEMA_SQL,
  PROTOCOL_LIMITS,
  ProtocolInvariantError,
  type CommandReceiptStatus,
  type MailboxCommand,
  type MailboxConsumeOutcome,
} from "@starlink/gateway-contracts";
import { connectTestAgent, registerTestAgent } from "@starlink/gateway-testkit";

const ACCOUNT = "acc-1";
const AGENT = "ag-1";
const LEASE_MS = 30_000;

const setupWith = (opts: { readonly laneSlots?: MailboxLaneSlots } = {}) => Effect.gen(function* () {
  // 账本与派发器共用一个随 TestClock 前进的时钟，租约到期才能被真实地重演。
  let nowMs = 1_000;
  const now = () => nowMs;
  const ledger = new StatelessAgentGateway(new DatabaseSync(":memory:"), { now, ...opts });
  registerTestAgent(ledger, { agentId: AGENT, accountId: ACCOUNT });
  let connection: ReturnType<StatelessAgentGateway["connectAgent"]> | null = null;
  const consumed: ConsumeCommandRequest[] = [];
  const reconciled: ReconcileCommandRequest[] = [];
  const host = {
    consume: (_req: ConsumeCommandRequest): Effect.Effect<MailboxConsumeOutcome, ProtocolInvariantError> =>
      Effect.succeed({ outcome: "committed" }),
    reconcile: (): Effect.Effect<CommandReceiptStatus, ProtocolInvariantError> =>
      Effect.succeed("expired_closed"),
  };
  const dispatcher = yield* makeMailboxDispatcher({
    ledger,
    leaseMs: LEASE_MS,
    now,
    hosts: {
      activeConnection: () => connection,
      consume: (_connection, request) => {
        consumed.push(request);
        return host.consume(request);
      },
      reconcile: (_connection, request) => {
        reconciled.push(request);
        return host.reconcile();
      },
    },
  });
  /** 让已就绪的后台派发全部跑完。 */
  const settle = TestClock.adjust(0);
  const connect = (eventLogId: string) => {
    connection = connectTestAgent(ledger, { agentId: AGENT, eventLogId });
    return Effect.andThen(dispatcher.dispatchReady(AGENT), settle);
  };
  return {
    ledger,
    host,
    reconciled,
    consumed,
    consumedIds: () => consumed.map((r) => r.clientCommandId),
    settle,
    advance: (ms: number) =>
      Effect.gen(function* () {
        nowMs += ms;
        yield* TestClock.adjust(`${ms} millis`);
      }),
    goOnline: Effect.suspend(() => connect("log-1")),
    goOnlineOn: (eventLogId: string) => connect(eventLogId),
    cancel: (clientCommandId: string) =>
      Effect.suspend(() => {
        ledger.cancelMailboxCommand(ACCOUNT, AGENT, clientCommandId);
        return Effect.andThen(dispatcher.dispatchReady(AGENT), settle);
      }),
    submit: (
      clientCommandId: string,
      command: MailboxCommand,
      submittedEventLogId: string | null = "log-1",
    ) =>
      dispatcher.submit({
        accountId: ACCOUNT,
        agentId: AGENT,
        clientCommandId,
        submittedEventLogId,
        command,
      }),
    statusOf: (clientCommandId: string) => {
      const out = ledger.getMailboxCommandOutcome({
        accountId: ACCOUNT,
        agentId: AGENT,
        clientCommandId,
      });
      return out.found ? out.status : out.reason;
    },
  };
});

const setup = setupWith();

/** 让指定指令的派发停住，直到测试放行。 */
const holdable = (s: Effect.Success<typeof setup>) => {
  const gates = new Map<string, Deferred.Deferred<MailboxConsumeOutcome, ProtocolInvariantError>>();
  s.host.consume = (req) => {
    const gate = gates.get(req.clientCommandId);
    return gate ? Deferred.await(gate) : Effect.succeed({ outcome: "committed" });
  };
  return {
    hold: (id: string) => void gates.set(id, Deferred.makeUnsafe()),
    release: (id: string) => {
      const gate = gates.get(id)!;
      gates.delete(id);
      return Effect.andThen(Deferred.succeed(gate, { outcome: "committed" }), s.settle);
    },
  };
};

const createConversation = (conversationId: string): MailboxCommand => ({
  kind: "conversation.create",
  conversationId,
  title: conversationId,
  nowMs: 1_000,
});
const approve = (conversationId: string): MailboxCommand => ({
  kind: "interaction.resolve",
  conversationId,
  itemId: "card",
  interactionId: "ix",
  optionId: "yes",
  deviceId: "dev-1",
  expectedItemRevision: 1,
  nowMs: 1_000,
});
const submitTurn = (conversationId: string, runId: string): MailboxCommand => ({
  kind: "turn.submit",
  conversationId,
  runId,
  userItemId: `u-${runId}`,
  assistantItemId: `a-${runId}`,
  promptText: runId,
  nowMs: 1_000,
});
const stop = (conversationId: string, runId: string): MailboxCommand => ({
  kind: "turn.interrupt",
  conversationId,
  runId,
  expectedRunAttemptId: null,
  nowMs: 1_000,
});
const run = <A, E>(effect: Effect.Effect<A, E, Scope.Scope>) =>
  Effect.runPromise(Effect.scoped(effect).pipe(Effect.provide(TestClock.layer())));

test("离线受理的指令与在线提交发往 Host 的请求形状完全一致", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup;
      const queued = yield* s.submit("c1", createConversation("cv-1"));
      assert.equal(queued.delivery, "accepted_by_mailbox");
      yield* s.goOnline;
      assert.deepEqual(yield* s.submit("c2", createConversation("cv-2")), {
        delivery: "committed",
        status: undefined,
        resolvedItem: undefined,
      });

      assert.deepEqual(s.consumedIds(), ["c1", "c2"]);
      const shape = ({ clientCommandId: _id, command: _command, ...rest }: ConsumeCommandRequest) =>
        rest;
      assert.deepEqual(shape(s.consumed[0]!), shape(s.consumed[1]!));
      assert.equal(s.statusOf("c1"), "committed");
      assert.equal(s.statusOf("c2"), "committed");
    }),
  ));

test("Host 同步拒绝：在线提交者当场得到错误且不留行，已受理的指令保留，租约到期后才再试", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup;
      yield* s.submit("offline", createConversation("cv-1"));
      s.host.consume = () => Effect.fail(new ProtocolInvariantError("NOPE", "refused", false));
      yield* s.goOnline;
      assert.equal(s.statusOf("offline"), "dispatched_unconfirmed");

      const error = yield* Effect.flip(s.submit("online", approve("cv-1")));
      assert.equal((error as ProtocolInvariantError).code, "NOPE");
      assert.equal(s.statusOf("online"), "absent");

      assert.deepEqual(s.consumedIds(), ["offline", "online"]);
      s.host.consume = () => Effect.succeed({ outcome: "committed" });
      yield* s.advance(LEASE_MS / 2);
      assert.equal(s.statusOf("offline"), "dispatched_unconfirmed");
      yield* s.advance(LEASE_MS);
      assert.equal(s.statusOf("offline"), "committed");
    }),
  ));

test("在线提交超时：先向 Host 封口再答复，结果以 Host 回执为准", async () => {
  for (const [receipt, status] of [
    ["expired_closed", "expired"],
    ["committed", "committed"],
    ["indeterminate_closed", "indeterminate"],
  ] as const) {
    await run(
      Effect.gen(function* () {
        const s = yield* setup;
        yield* s.goOnline;
        s.host.consume = () => Effect.never;
        s.host.reconcile = () => Effect.succeed(receipt);
        const pending = yield* Effect.forkChild(Effect.exit(s.submit("ap", approve("cv-1"))));
        yield* s.advance(LEASE_MS);
        const exit = yield* Fiber.join(pending);
        assert.equal(exit._tag, receipt === "committed" ? "Success" : "Failure");
        assert.equal(s.reconciled.length, 1);
        assert.equal(s.statusOf("ap"), status);
      }),
    );
  }
});

test("Host 已封口的存量指令按回执结算，不会反复重发", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup;
      yield* s.submit("c1", createConversation("cv-1"));
      s.host.consume = () =>
        Effect.fail(
          new ProtocolInvariantError("COMMAND_COMMIT_ELIGIBILITY_CLOSED", "closed", false),
        );
      yield* s.goOnline;
      yield* s.advance(LEASE_MS * 3);
      assert.equal(s.consumed.length, 1);
      assert.equal(s.statusOf("c1"), "expired");
    }),
  ));

test("T134：会话 A 的指令无人应答时，会话 B 的停止立即送达", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup;
      const h = holdable(s);
      yield* s.goOnline;
      h.hold("a");
      yield* Effect.forkChild(Effect.exit(s.submit("a", submitTurn("cv-a", "ra"))));
      yield* s.settle;
      assert.equal((yield* s.submit("stop-b", stop("cv-b", "rb"))).delivery, "committed");
      assert.equal(s.statusOf("a"), "claimed");
      yield* s.advance(LEASE_MS);
      assert.equal(s.statusOf("a"), "expired");
    }),
  ));

test("T135：停止等到目标提交结清才派发，在线、同批离线、中途换连接都成立", () =>
  run(
    Effect.gen(function* () {
      const online = yield* setup;
      const h = holdable(online);
      yield* online.goOnline;
      h.hold("run");
      yield* Effect.forkChild(Effect.exit(online.submit("run", submitTurn("cv", "r"))));
      yield* online.settle;
      // 不占住调用方：停止入箱等待，提交结清后自动派发。
      assert.equal((yield* online.submit("stop", stop("cv", "r"))).delivery, "accepted_by_mailbox");
      // 停止别的任务不受影响。
      assert.equal((yield* online.submit("other", stop("cv", "r0"))).delivery, "committed");
      assert.deepEqual(online.consumedIds(), ["run", "other"]);

      // 换连接：旧租约立即作废，先重新派发提交，再派发停止。
      yield* online.goOnline;
      assert.deepEqual(online.consumedIds(), ["run", "other", "run"]);
      yield* h.release("run");
      assert.deepEqual(online.consumedIds(), ["run", "other", "run", "stop"]);

      const offline = yield* setup;
      yield* offline.submit("run", submitTurn("cv", "r"));
      yield* offline.submit("stop", stop("cv", "r"));
      yield* offline.goOnline;
      assert.deepEqual(offline.consumedIds(), ["run", "stop"]);
    }),
  ));

test("T169：灾备恢复后才送达的提交与停止，停止以提交送达的时间线为准，不看用户的旧视图", () =>
  run(
  Effect.gen(function* () {
    for (const view of [null, "log-1"]) {
      const s = yield* setup;
      yield* s.submit("submit", submitTurn("cv", "r"), view);
      yield* s.submit("stop", stop("cv", "r"), view);
      yield* s.submit("stopOther", stop("cv", "older"), view);
      yield* s.goOnlineOn("log-2");
      const targets = Object.fromEntries(
        s.consumed.map((r) => [r.clientCommandId, r.targetEventLogId]),
      );
      assert.deepEqual(targets, { submit: null, stop: "log-2", stopOther: view });
    }
  })));

test("T136：批准不得越过更早的停止；停止可以越过更早的批准", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup;
      const h = holdable(s);
      yield* s.goOnline;
      h.hold("stop");
      yield* Effect.forkChild(Effect.exit(s.submit("stop", stop("cv", "r"))));
      yield* s.settle;
      const error = (yield* Effect.flip(s.submit("ok", approve("cv")))) as ProtocolInvariantError;
      assert.equal(error.code, "MAILBOX_PREDECESSOR_PENDING");
      assert.equal(error.retryable, true);
      assert.equal(s.statusOf("ok"), "absent");
      yield* h.release("stop");
      assert.equal((yield* s.submit("ok2", approve("cv"))).delivery, "committed");

      h.hold("ok3");
      yield* Effect.forkChild(Effect.exit(s.submit("ok3", approve("cv"))));
      yield* s.settle;
      assert.equal((yield* s.submit("stop2", stop("cv", "r"))).delivery, "committed");
    }),
  ));

test("T137：普通名额占满时，停止与审批仍立即送达；多出的任务可撤回，名额释放后按序派发", () =>
  run(
    Effect.gen(function* () {
      const max = PROTOCOL_LIMITS.MAILBOX_ORDERED_INFLIGHT_MAX;
      const s = yield* setup;
      const h = holdable(s);
      yield* s.goOnline;
      for (let i = 0; i < max; i++) {
        h.hold(`t${i}`);
        yield* Effect.forkChild(Effect.exit(s.submit(`t${i}`, submitTurn(`cv-${i}`, `r${i}`))));
      }
      yield* s.settle;
      for (const id of ["w1", "w2", "w3"]) {
        const res = yield* s.submit(id, submitTurn(`cv-${id}`, id));
        assert.equal(res.delivery, "accepted_by_mailbox");
        assert.equal(s.statusOf(id), "pending");
      }
      assert.equal((yield* s.submit("stop", stop("cv-x", "rx"))).delivery, "committed");
      assert.equal((yield* s.submit("ok", approve("cv-y"))).delivery, "committed");

      yield* s.cancel("w1");
      assert.equal(s.statusOf("w1"), "cancelled");
      h.hold("w2");
      yield* h.release("t3");
      assert.equal(s.statusOf("w2"), "claimed");
      assert.equal(s.statusOf("w3"), "pending");
    }),
  ));

test("指令结果未知时立即让出名额，不必等它的租约到期", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setupWith({ laneSlots: { ordered: 1, control: 1 } });
      yield* s.submit("stuck", submitTurn("cv-1", "r1"));
      yield* s.submit("next", submitTurn("cv-2", "r2"));
      s.host.consume = (req) =>
        req.clientCommandId === "stuck"
          ? Effect.fail(new ProtocolInvariantError("AUTHORITY_LEASE_FENCED", "not now", true))
          : Effect.succeed({ outcome: "committed" });
      yield* s.goOnline;
      assert.equal(s.statusOf("stuck"), "dispatched_unconfirmed");
      assert.equal(s.statusOf("next"), "committed");
      // 它自己仍受租约保护，不会被反复重发。
      assert.deepEqual(s.consumedIds(), ["stuck", "next"]);
    }),
  ));

test("撤回同会话的前序后，后序立即就绪", () =>
  run(
    Effect.gen(function* () {
      const s = yield* setup;
      const h = holdable(s);
      yield* s.goOnline;
      h.hold("first");
      yield* Effect.forkChild(Effect.exit(s.submit("first", submitTurn("cv", "r1"))));
      yield* s.settle;
      yield* s.submit("second", submitTurn("cv", "r2"));
      yield* s.submit("stop-second", stop("cv", "r2"));
      assert.equal(s.statusOf("stop-second"), "pending");
      yield* s.cancel("second");
      assert.equal(s.statusOf("stop-second"), "committed");
    }),
  ));

test("T138：两个网关进程共用账本时，序号唯一、同会话至多一条在途、不重复认领", () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "amg-t138-"));
  const open = () => new StatelessAgentGateway(new DatabaseSync(path.join(dir, "gw.sqlite")), { now: Date.now });
  const pods = [open(), open()];
  registerTestAgent(pods[0]!, { agentId: AGENT, accountId: ACCOUNT });
  try {
    const seqs = new Set<number>();
    for (let i = 0; i < 20; i++) {
      const res = pods[i % 2]!.enqueueMailboxCommand({
        accountId: ACCOUNT,
        agentId: AGENT,
        clientCommandId: `c${i}`,
        submittedEventLogId: null,
        command: submitTurn(`cv-${i % 3}`, `r${i}`),
      });
      assert.ok(res.delivery === "accepted_by_mailbox");
      seqs.add(res.mailboxSeq);
    }
    assert.deepEqual([...seqs], Array.from({ length: 20 }, (_, i) => i + 1));

    // 来回迁移时代次始终递增；只有最后一条连接能认领，不论旧连接所在的副本是否已得知。
    const handles = [0, 1, 0].map((i) =>
      connectTestAgent(pods[i]!, { agentId: AGENT, eventLogId: "log-1" }),
    );
    const generations = handles.map((h) => h.connectionGeneration);
    assert.deepEqual(generations, [...generations].sort((a, b) => a - b));
    assert.throws(() => pods[1]!.claimMailboxBatch(handles[1]!, LEASE_MS), {
      code: "STALE_CONNECTION_GENERATION",
    });
    const { entries } = pods[0]!.claimMailboxBatch(handles[2]!, LEASE_MS);
    assert.deepEqual(entries.map((e) => e.mailboxSeq), [1, 2, 3]);
  } finally {
    for (const pod of pods) pod.controlDb.close();
    fs.rmSync(dir, { recursive: true });
  }
});

test("T144：只有路由列、没有正文时，认领顺序与明文时一致", () => {
  const claimOrder = (opaque: boolean) => {
    const ledger = new StatelessAgentGateway(new DatabaseSync(":memory:"), { now: Date.now });
    registerTestAgent(ledger, { agentId: AGENT, accountId: ACCOUNT });
    const commands: MailboxCommand[] = [
      createConversation("cv-1"),
      submitTurn("cv-1", "r1"),
      stop("cv-1", "r1"),
      submitTurn("cv-2", "r2"),
      stop("cv-2", "r9"),
    ];
    commands.forEach((command, i) =>
      ledger.enqueueMailboxCommand({
        accountId: ACCOUNT,
        agentId: AGENT,
        clientCommandId: `c${i + 1}`,
        submittedEventLogId: null,
        command,
      }),
    );
    if (opaque) ledger.controlDb.exec(`UPDATE mailbox_commands SET command_json = '"opaque"'`);
    const handle = connectTestAgent(ledger, { agentId: AGENT, eventLogId: "log-1" });
    const rounds: number[][] = [];
    for (;;) {
      const { claim, entries } = ledger.claimMailboxBatch(handle, LEASE_MS);
      if (entries.length === 0) return rounds;
      rounds.push(entries.map((e) => e.mailboxSeq));
      for (const { mailboxSeq } of entries) {
        ledger.settleMailboxByClaim({
          agentId: AGENT,
          mailboxSeq,
          expectedClaim: claim,
          transition: { kind: "outcome", outcome: { outcome: "committed" } },
          nowMs: 0,
          strictClaimMatch: true,
        });
      }
    }
  };
  assert.deepEqual(claimOrder(false), [[1, 4, 5], [2], [3]]);
  assert.deepEqual(claimOrder(true), claimOrder(false));
});

test("旧版账本升级后，存量指令仍按“先提交、后停止”派发", () => {
  const db = new DatabaseSync(":memory:");
  // 409 版的表结构：没有 target_run_id 列、定序索引和凭证。
  db.exec(
    GATEWAY_CONTROL_SCHEMA_SQL.replace(/^\s*target_run_id.*\n/m, "")
      .replace(/CREATE INDEX[^;]*;/, "")
      .replace(/CREATE TABLE IF NOT EXISTS agent_credentials[^;]*;/, "")
      .replace("connection_generation", "allocated_gen_ceiling")
      .replace(/^\s*active_credential_id.*\n\s*display_name.*\n/m, "lease_expires_at_ms INTEGER NOT NULL DEFAULT 0\n"),
  );
  db.exec("PRAGMA user_version = 409");
  db.exec(`INSERT INTO agent_registry (agent_id, owner_account_id) VALUES ('${AGENT}', '${ACCOUNT}')`);
  const insert = db.prepare(
    `INSERT INTO mailbox_commands
     (agent_id, mailbox_seq, account_id, conversation_id, client_command_id, command_kind, command_json, command_expires_at_ms, tombstone_expires_at_ms)
     VALUES (?, ?, ?, 'cv', ?, ?, ?, 9e15, 9e15)`,
  );
  [submitTurn("cv", "r"), stop("cv", "r"), stop("cv", "r0")].forEach((command, i) =>
    insert.run(AGENT, i + 1, ACCOUNT, `c${i}`, command.kind, JSON.stringify(command)),
  );
  const ledger = new StatelessAgentGateway(db, { now: Date.now });
  const connect = () => connectTestAgent(ledger, { agentId: AGENT, eventLogId: "log-1" });
  // 旧的归属是自报的，重新配对之前不可用；配对之后存量指令仍在。
  assert.throws(() => ledger.registry.requireUsable(ACCOUNT, AGENT), { code: "CREDENTIAL_REVOKED" });
  registerTestAgent(ledger, { agentId: AGENT, accountId: ACCOUNT });
  const handle = connect();
  assert.deepEqual(
    ledger.claimMailboxBatch(handle, LEASE_MS).entries.map((e) => e.mailboxSeq),
    [1, 3],
  );
});
