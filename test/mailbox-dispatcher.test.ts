/**
 * 信箱派发路径的确定性测试：真实账本（内存 SQLite）+ 可控的 Host 端口。
 */
import assert from "node:assert/strict";
import { test } from "node:test";

import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as TestClock from "effect/testing/TestClock";

import { StatelessAgentGateway } from "@starlink/agent-gateway/kernel";
import {
  makeMailboxDispatcher,
  type ConsumeCommandRequest,
  type ReconcileCommandRequest,
} from "@starlink/agent-gateway/mailboxDispatcher";
import {
  ProtocolInvariantError,
  type CommandReceiptStatus,
  type MailboxCommand,
  type MailboxConsumeOutcome,
} from "@starlink/gateway-contracts";

const ACCOUNT = "acc-1";
const AGENT = "ag-1";
const LEASE_MS = 30_000;

function setup() {
  const ledger = new StatelessAgentGateway(undefined, { now: () => 1_000 });
  let connection: ReturnType<StatelessAgentGateway["connectAgent"]> | null = null;
  const consumed: ConsumeCommandRequest[] = [];
  const reconciled: ReconcileCommandRequest[] = [];
  const host = {
    consume: (_req: ConsumeCommandRequest): Effect.Effect<MailboxConsumeOutcome, ProtocolInvariantError> =>
      Effect.succeed({ outcome: "committed" }),
    reconcile: (): Effect.Effect<CommandReceiptStatus, ProtocolInvariantError> =>
      Effect.succeed("expired_closed"),
  };
  const dispatcher = makeMailboxDispatcher({
    ledger,
    leaseMs: LEASE_MS,
    now: () => 1_000,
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
  return {
    ledger,
    host,
    consumed,
    reconciled,
    dispatcher,
    goOnline: () => {
      connection = ledger.connectAgent({
        agentId: AGENT,
        accountId: ACCOUNT,
        eventLogId: "log-1",
        headPts: 0,
        hasPendingApprovals: false,
      });
    },
    submit: (clientCommandId: string, command: MailboxCommand) =>
      dispatcher.submit({
        accountId: ACCOUNT,
        agentId: AGENT,
        clientCommandId,
        submittedEventLogId: "log-1",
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
}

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
const run = <A, E>(effect: Effect.Effect<A, E>) =>
  Effect.runPromise(effect.pipe(Effect.provide(TestClock.layer())));

test("离线受理的指令与在线提交发往 Host 的请求形状完全一致", async () => {
  const s = setup();
  assert.equal((await run(s.submit("c1", createConversation("cv-1")))).delivery, "accepted_by_mailbox");
  s.goOnline();
  assert.deepEqual(await run(s.submit("c2", createConversation("cv-2"))), {
    delivery: "committed",
    status: undefined,
    resolvedItem: undefined,
  });

  assert.deepEqual(s.consumed.map((r) => r.clientCommandId), ["c1", "c2"]);
  const shape = ({ clientCommandId: _id, command: _command, ...rest }: ConsumeCommandRequest) => rest;
  assert.deepEqual(shape(s.consumed[0]!), shape(s.consumed[1]!));
  assert.equal(s.statusOf("c1"), "committed");
  assert.equal(s.statusOf("c2"), "committed");
});

test("Host 同步拒绝：在线提交者当场得到错误且不留行，已受理的指令保留待对账", async () => {
  const s = setup();
  await run(s.submit("offline", createConversation("cv-1")));
  s.goOnline();
  s.host.consume = () => Effect.fail(new ProtocolInvariantError("NOPE", "refused", false));
  await run(s.dispatcher.drain(AGENT));
  assert.equal(s.statusOf("offline"), "dispatched_unconfirmed");

  const error = await run(Effect.flip(s.submit("online", approve("cv-1"))));
  assert.equal(error.code, "NOPE");
  assert.equal(s.statusOf("online"), "absent");
});

test("在线提交超时：先向 Host 封口再答复，结果以 Host 回执为准", async () => {
  for (const [receipt, status] of [
    ["expired_closed", "expired"],
    ["committed", "committed"],
    ["indeterminate_closed", "indeterminate"],
  ] as const) {
    const s = setup();
    s.goOnline();
    s.host.consume = () => Effect.never;
    s.host.reconcile = () => Effect.succeed(receipt);
    await run(
      Effect.gen(function* () {
        const pending = yield* Effect.forkChild(Effect.exit(s.submit("ap", approve("cv-1"))));
        yield* TestClock.adjust(`${LEASE_MS} millis`);
        const exit = yield* Fiber.join(pending);
        assert.equal(exit._tag, receipt === "committed" ? "Success" : "Failure");
      }),
    );
    assert.equal(s.reconciled.length, 1);
    assert.equal(s.statusOf("ap"), status);
  }
});

test("Host 已封口的存量指令按回执结算，不会反复重发", async () => {
  const s = setup();
  await run(s.submit("c1", createConversation("cv-1")));
  s.goOnline();
  s.host.consume = () =>
    Effect.fail(new ProtocolInvariantError("COMMAND_COMMIT_ELIGIBILITY_CLOSED", "closed", false));
  await run(s.dispatcher.drain(AGENT));
  await run(s.dispatcher.drain(AGENT));
  assert.equal(s.consumed.length, 1);
  assert.equal(s.statusOf("c1"), "expired");
});
