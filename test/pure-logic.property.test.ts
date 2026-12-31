/** 纯逻辑的属性测试：定序、租约、限流、流控与线格式。期望值按规范直接写出，不复用被测实现。 */
import assert from "node:assert/strict";
import { test } from "node:test";

import * as fc from "fast-check";

import { SourceRateLimiter } from "@starlink/agent-gateway/sourceRateLimiter";
import { AuthorityLease } from "@starlink/agent-host-runtime";
import { ClientDatabaseRegistry, GatewayClientRuntime } from "@starlink/gateway-client-runtime";
import {
  DEFAULT_PROVIDER_CAPABILITIES,
  ProtocolInvariantError,
  compactWireConversations,
  computeCommandPayloadSha256,
  expandWireConversations,
  type ConversationSummaryView,
  type MailboxCommand,
} from "@starlink/gateway-contracts";
import { FourTierStreamMux, PodMemoryBudget } from "@starlink/tunnel-forward";

import { checkProperty } from "./support/propertyCheck.ts";

// ---------------- 客户端发件箱（规范 §7.4） ----------------

const outboxCommand: fc.Arbitrary<MailboxCommand> = fc
  .record({
    kind: fc.constantFrom("submit", "stop", "read"),
    conversationId: fc.constantFrom("cv-a", "cv-b"),
    run: fc.nat(3),
  })
  .map(({ kind, conversationId, run }) => {
    const runId = `${conversationId}-r${run}`;
    switch (kind) {
      case "submit":
        return {
          kind: "turn.submit",
          conversationId,
          runId,
          userItemId: `u-${runId}`,
          assistantItemId: `a-${runId}`,
          promptText: runId,
          nowMs: 1,
        };
      case "stop":
        return { kind: "turn.interrupt", conversationId, runId, expectedRunAttemptId: null, nowMs: 1 };
      default:
        return { kind: "conversation.markRead", conversationId, readVisibleSeq: run, nowMs: 1 };
    }
  });

test("发件箱属性：无论哪几次发送失败，每条指令恰好送达一次，且不越过它该等的指令", () =>
  checkProperty(
    fc.asyncProperty(
      fc.array(outboxCommand, { minLength: 1, maxLength: 10, size: "max" }),
      fc.array(fc.boolean(), { maxLength: 30, size: "max" }),
      async (commands, failures) => {
        const registry = new ClientDatabaseRegistry();
        const outbox = new GatewayClientRuntime({
          env: "test",
          accountId: "acc-1",
          deviceId: "dev-1",
          registry,
          monotonicClock: () => 1_000,
        });
        commands.forEach((command, i) =>
          outbox.enqueueOfflineCommand({
            agentId: "ag-1",
            clientCommandId: `c${i}`,
            command,
            enqueuedMonotonicMs: 500,
          }),
        );
        const delivered: number[] = [];
        let attempts = 0;
        for (let round = 0; round <= failures.length + 1; round++) {
          await outbox.flushPendingCommands({
            authoritativeNowMs: () => undefined,
            submit: async ({ clientCommandId }) => {
              if (failures[attempts++]) throw new ProtocolInvariantError("TEMPORARY", "retry", true);
              delivered.push(Number(clientCommandId.slice(1)));
            },
          });
        }
        registry.closeAll();

        assert.deepEqual([...delivered].sort((a, b) => a - b), commands.map((_, i) => i));
        const position = (i: number) => delivered.indexOf(i);
        commands.forEach((later, j) =>
          commands.slice(0, j).forEach((earlier, i) => {
            if (later.conversationId !== earlier.conversationId) return;
            const mustFollow =
              later.kind === "turn.interrupt"
                ? earlier.kind === "turn.submit" && earlier.runId === later.runId
                : earlier.kind !== "turn.interrupt";
            if (mustFollow) assert.ok(position(i) < position(j), `c${j} 越过了 c${i}`);
          }),
        );
      },
    ),
    200,
  ));

// ---------------- 云端认领租约（规范 §6.6） ----------------

type LeaseStep =
  | { readonly kind: "pass" | "wallJump"; readonly ms: number }
  | { readonly kind: "pong" | "abandon" }
  | { readonly kind: "confirm"; readonly pick: number };

const leaseStep: fc.Arbitrary<LeaseStep> = fc.oneof(
  { weight: 4, arbitrary: fc.record({ kind: fc.constant("pass" as const), ms: fc.nat(60) }) },
  { weight: 4, arbitrary: fc.constant({ kind: "pong" as const }) },
  { weight: 4, arbitrary: fc.record({ kind: fc.constant("confirm" as const), pick: fc.nat(20) }) },
  {
    weight: 1,
    arbitrary: fc.record({
      kind: fc.constant("wallJump" as const),
      ms: fc.integer({ min: -200, max: 200 }),
    }),
  },
  { weight: 1, arbitrary: fc.constant({ kind: "abandon" as const }) },
);

test("租约属性：只有最近一次被确认的发送仍在期内才算持有，时钟跳变只会让它提前失效", () =>
  checkProperty(
    fc.property(fc.array(leaseStep, { maxLength: 40, size: "max" }), (steps) => {
      const leaseMs = 100;
      const now = { monotonicMs: 1_000, wallMs: 5_000 };
      const lease = new AuthorityLease({ leaseMs, clock: () => ({ ...now }) });
      const sent: { readonly monotonicMs: number; readonly wallMs: number }[] = [];
      const confirmed: number[] = [];
      let abandoned = false;
      for (const step of steps) {
        switch (step.kind) {
          case "pass":
            now.monotonicMs += step.ms;
            now.wallMs += step.ms;
            break;
          case "wallJump":
            now.wallMs += step.ms;
            break;
          case "pong":
            lease.recordPong(`n${sent.length}`);
            sent.push({ ...now });
            now.monotonicMs += 1;
            now.wallMs += 1;
            break;
          case "confirm": {
            // 确认可能迟到、乱序、重复，也可能是从未发过的编号；宿主机只记得最近 16 次发送。
            lease.renewFromPong(`n${step.pick}`);
            if (step.pick < sent.length && step.pick >= sent.length - 16) confirmed.push(step.pick);
            break;
          }
          case "abandon":
            lease.abandon();
            abandoned = true;
            break;
        }
        const latest = sent[Math.max(-1, ...confirmed)];
        const age = latest && {
          monotonic: now.monotonicMs - latest.monotonicMs,
          wall: now.wallMs - latest.wallMs,
        };
        const inTerm = age !== undefined && age.monotonic < leaseMs && age.wall >= 0 && age.wall < leaseMs;
        assert.equal(lease.isHeld(), inTerm && !abandoned);
      }
    }),
    1_000,
  ));

// ---------------- 来源限流 ----------------

test("限流属性：一个窗口内不超额，来源互不影响，窗口过去必然恢复", () =>
  checkProperty(
    fc.property(
      fc.array(fc.record({ key: fc.constantFrom("a", "b"), waitMs: fc.nat(40) }), { maxLength: 60, size: "max" }),
      (requests) => {
        const limit = 3;
        const windowMs = 100;
        const limiter = new SourceRateLimiter({ limit, windowMs });
        const granted: { readonly key: string; readonly atMs: number }[] = [];
        let nowMs = 1_000_000;
        for (const { key, waitMs } of requests) {
          nowMs += waitMs;
          const recent = granted.filter((g) => g.key === key && g.atMs > nowMs - windowMs);
          const ok = limiter.tryAcquire(key, nowMs);
          if (recent.length === 0) assert.ok(ok, "窗口内没有用过名额，却被拒绝");
          if (!ok) continue;
          granted.push({ key, atMs: nowMs });
          // 固定窗口在交界处最多放行两份名额。
          assert.ok(recent.length < 2 * limit);
        }
        assert.ok(limiter.allows("a", nowMs + windowMs));
      },
    ),
    500,
  ));

// ---------------- 多路流控（规范 §7.4 VF3/VF4） ----------------

type MuxStep =
  | { readonly kind: "open" | "close" | "reset"; readonly id: number }
  | { readonly kind: "push" | "grant"; readonly id: number; readonly bytes: number }
  | { readonly kind: "drain"; readonly slices: number };

const streamId = fc.integer({ min: 1, max: 4 });
const muxStep: fc.Arbitrary<MuxStep> = fc.oneof(
  { weight: 2, arbitrary: fc.record({ kind: fc.constantFrom("open" as const), id: streamId }) },
  { weight: 1, arbitrary: fc.record({ kind: fc.constantFrom("close" as const, "reset" as const), id: streamId }) },
  {
    weight: 6,
    arbitrary: fc.record({
      kind: fc.constantFrom("push" as const, "grant" as const),
      id: streamId,
      bytes: fc.integer({ min: 0, max: 40 }),
    }),
  },
  { weight: 3, arbitrary: fc.record({ kind: fc.constant("drain" as const), slices: fc.integer({ min: 1, max: 6 }) }) },
);

test("流控属性：每条流的字节不丢、不重、不乱序，不超信用，配额与实际积压始终相等", () =>
  checkProperty(
    fc.property(fc.array(muxStep, { maxLength: 60, size: "max" }), (steps) => {
      const pod = new PodMemoryBudget(120);
      const mux = new FourTierStreamMux({
        podBudget: pod,
        maxFrameSliceBytes: 16,
        maxStreamQueuedBytes: 64,
        maxTunnelQueuedBytes: 100,
      });
      interface Model {
        queued: number[];
        credit: number;
        nextSeq: number;
      }
      const model = new Map<number, Model>();
      let nextByte = 0;
      for (const step of steps) {
        switch (step.kind) {
          case "open":
            // 网关为每次请求分配新编号，不会重复打开。
            if (model.has(step.id)) break;
            if (mux.openStreamSync({ streamId: step.id, requestId: "r", mode: "endpoint_http", nowMs: 0, initialCreditBytes: 32 }).ok) {
              model.set(step.id, { queued: [], credit: 32, nextSeq: 1 });
            }
            break;
          case "close":
          case "reset": {
            const existed = model.delete(step.id);
            const done =
              step.kind === "close"
                ? mux.closeStreamNormallySync(step.id)
                : mux.resetStreamSync(step.id, "CANCELLED");
            assert.equal(done, existed);
            break;
          }
          case "push": {
            const chunk = Uint8Array.from({ length: step.bytes }, () => nextByte++ % 251);
            if (mux.pushChunkSync(step.id, chunk, 0).ok) model.get(step.id)!.queued.push(...chunk);
            break;
          }
          case "grant":
            mux.grantDownstreamCreditSync(step.id, step.bytes, 0);
            if (model.has(step.id)) model.get(step.id)!.credit += step.bytes;
            break;
          case "drain":
            for (const slice of mux.drainScheduledSlicesSync(0, step.slices)) {
              const st = model.get(slice.streamId)!;
              assert.ok(slice.payload.byteLength > 0 && slice.payload.byteLength <= 16);
              assert.deepEqual([...slice.payload], st.queued.splice(0, slice.payload.byteLength));
              assert.equal(slice.chunkSeq, st.nextSeq++);
              st.credit -= slice.payload.byteLength;
              assert.ok(st.credit >= 0, "发送超过了下游信用");
            }
            break;
        }
        const queued = [...model.values()].reduce((sum, st) => sum + st.queued.length, 0);
        assert.equal(mux.stats.tunnelQueuedBytes, queued);
        assert.equal(pod.currentUsedBytes, queued);
      }
      mux.drainScheduledSlicesSync(0, 1_000);
      for (const id of model.keys()) mux.grantDownstreamCreditSync(id, 1_000, 0);
      mux.drainScheduledSlicesSync(0, 1_000);
      assert.equal(mux.stats.tunnelQueuedBytes, 0, "信用充足时积压必须能发完");
    }),
    1_000,
  ));

// ---------------- 线格式 ----------------

const conversation: fc.Arbitrary<ConversationSummaryView> = fc.record({
  agentId: fc.string(),
  conversationId: fc.string(),
  accountId: fc.string(),
  providerInstanceId: fc.string(),
  providerKind: fc.string(),
  nativeThreadRef: fc.string(),
  capabilities: fc
    .boolean()
    .map((supportsSubagents) => ({ ...DEFAULT_PROVIDER_CAPABILITIES, supportsSubagents })),
  folder: fc.constantFrom("primary" as const, "automation" as const, "archived" as const),
  title: fc.string(),
  pinOrder: fc.nat(3),
  muted: fc.boolean(),
  syncMode: fc.constantFrom("normal" as const, "digest_only" as const),
  deleted: fc.boolean(),
  maxConvSeq: fc.nat(),
  maxVisibleSeq: fc.nat(),
  readVisibleSeq: fc.nat(3),
  timelineRevision: fc.nat(),
  activeRunId: fc.option(fc.string()),
  activeRunAttemptId: fc.option(fc.string()),
  activeRunState: fc.constantFrom("idle" as const, "running" as const, "queued" as const),
  queuedRunCount: fc.nat(3),
  queueHeld: fc.boolean(),
  lastActivityAtMs: fc.nat(),
  lastPreviewText: fc.string(),
  updatedPts: fc.nat(),
});

test("线格式属性：会话列表压缩后经 JSON 往返，内容完全一致", () =>
  checkProperty(
    fc.property(fc.array(conversation, { maxLength: 6 }), (conversations) => {
      const wire = JSON.parse(JSON.stringify(compactWireConversations(conversations)));
      assert.deepEqual(
        expandWireConversations(wire),
        conversations.map((c) => ({ ...c })),
      );
    }),
    300,
  ));

test("指令摘要属性：与字段顺序和发送时间无关，经 JSON 往返不变，内容不同则摘要不同", () => {
  const payload = fc.dictionary(fc.string(), fc.jsonValue());
  return checkProperty(
    fc.property(payload, payload, fc.nat(), (a, b, nowMs) => {
      const digest = computeCommandPayloadSha256(a);
      const reordered = Object.fromEntries(Object.entries(a).reverse());
      assert.equal(computeCommandPayloadSha256({ ...reordered, nowMs }), digest);
      assert.equal(computeCommandPayloadSha256(JSON.parse(JSON.stringify(a))), digest);
      const strip = (v: unknown) => JSON.parse(JSON.stringify(v));
      if (!deepEqual(strip(a), strip(b))) assert.notEqual(computeCommandPayloadSha256(b), digest);
    }),
    500,
  );
});

const deepEqual = (a: unknown, b: unknown): boolean => {
  try {
    assert.deepStrictEqual(a, b);
    return true;
  } catch {
    return false;
  }
};
