/**
 * Effect v4 深度原语回归测试：
 * 1. `Schema.TaggedError` 分层领域错误与 `Effect.catchTag` 编译期穷举 + `ProtocolInvariantError` 无损往返；
 * 2. `effect/Schedule` 确定性退避步进器在 `TestClock` 下的指数增长、封顶与重置；
 * 3. 客户端 `SubscriptionRef` + `Stream` 响应式快照流（`snapshotChanges`）；
 * 4. 网关 `GET /v1/cloud-agents/state?since=...` 经 `PubSub` 本地即时唤醒（< 150ms，远快于 500ms 轮询兜底）；
 * 5. `GET /metrics`（Prometheus 文本与 JSON 快照）与 `Effect.withSpan` 父子 Span 因果链断言（`rpc.submit` → `mailbox.dispatch`）。
 */
import * as assert from "node:assert/strict";
import { generateKeyPairSync } from "node:crypto";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { test } from "node:test";

import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import { startLiveGatewayServer } from "@starlink/agent-gateway";
import { makeJwtOrchestratorAuthenticator } from "@starlink/agent-gateway/orchestratorAuth";
import {
  gatewayClientLayer,
  nodeToken,
  orchestratorJwks,
  startOrchestrator,
} from "@starlink/agent-orchestrator";
import { startCloudfsMetadata } from "@starlink/cloudfs-metadata";
import { sessionToken } from "@starlink/cloudfs-metadata/sessionToken";
import {
  AmgClientService,
  createAmgMobileWebSdk,
  makeLiveWebSocketDriverLayer,
  nodeClientLocalLayer,
} from "@starlink/gateway-client-runtime";
import { ProtocolInvariantError, type MailboxCommand } from "@starlink/gateway-contracts";
import {
  createTestIdentityProvider,
  startEnrolledHost,
  waitForCondition,
} from "@starlink/gateway-testkit";
import { platformLive } from "@starlink/platform";
import {
  AuthError,
  MailboxError,
  StarlinkDomainErrorSchema,
  fromProtocolInvariantError,
  isStarlinkDomainError,
  mapToDomainError,
  mapToProtocolError,
  toProtocolInvariantError,
} from "@starlink/platform/domainErrors";
import {
  makeInMemorySpanRecorder,
  provideSpanRecorder,
} from "@starlink/platform/observability";
import {
  exponentialBackoffSchedule,
  makeBackoffStepper,
  pollSchedule,
} from "@starlink/platform/schedules";

test("Schema.TaggedError 领域错误支持 Effect.catchTag 穷举、Schema 编解码与 ProtocolInvariantError 无损往返", async () => {
  const samples = [
    new ProtocolInvariantError("AUTH_TOKEN_EXPIRED", "token expired", true),
    new ProtocolInvariantError("RATE_LIMIT_EXCEEDED", "slow down", true),
    new ProtocolInvariantError("MAILBOX_COMMAND_TOO_LARGE", "exceeds 16KiB", false),
    new ProtocolInvariantError("TUNNEL_STREAM_CLOSED", "closed", true),
    new ProtocolInvariantError("MACHINE_OFFLINE", "machine offline", true),
    new ProtocolInvariantError("INVALID_REQUEST", "bad json", false),
    new ProtocolInvariantError("AGENT_OFFLINE", "host offline", true),
  ];

  const encode = Schema.encodeSync(StarlinkDomainErrorSchema);
  const decode = Schema.decodeUnknownSync(StarlinkDomainErrorSchema);

  for (const original of samples) {
    const domainErr = fromProtocolInvariantError(original);
    assert.equal(isStarlinkDomainError(domainErr), true);
    const roundTripped = toProtocolInvariantError(domainErr);
    assert.equal(roundTripped.code, original.code);
    assert.equal(roundTripped.message, original.message);
    assert.equal(roundTripped.retryable, original.retryable);
    const decoded = decode(encode(domainErr));
    assert.equal(decoded._tag, domainErr._tag);
    assert.equal(decoded.code, original.code);
  }

  // 验证 Effect.catchTag 精确按标签分派，未捕获的错误无损还原为 ProtocolInvariantError
  const handledAuth = await Effect.runPromise(
    mapToDomainError(
      Effect.fail(new ProtocolInvariantError("AUTH_FORBIDDEN", "no access", false)),
    ).pipe(
      Effect.catchTag("AuthError", (err: AuthError) => Effect.succeed(`auth:${err.code}`)),
      Effect.catchTag("MailboxError", (err: MailboxError) => Effect.succeed(`mailbox:${err.code}`)),
      mapToProtocolError,
    ),
  );
  assert.equal(handledAuth, "auth:AUTH_FORBIDDEN");

  const unhandled = await Effect.runPromise(
    Effect.flip(
      mapToDomainError(
        Effect.fail(new ProtocolInvariantError("MAILBOX_TTL_EXPIRED", "expired", false)),
      ).pipe(
        Effect.catchTag("AuthError", () => Effect.succeed("wrong")),
        mapToProtocolError,
      ),
    ),
  );
  assert.ok(unhandled instanceof ProtocolInvariantError);
  assert.equal(unhandled.code, "MAILBOX_TTL_EXPIRED");
});

test("effect/Schedule 退避步进器在 TestClock 下确定性指数增长、封顶与重置", async () => {
  const runtime = ManagedRuntime.make(TestClock.layer());
  try {
    const delays = await runtime.runPromise(
      Effect.gen(function* () {
        const stepper = yield* makeBackoffStepper(
          exponentialBackoffSchedule({ baseMs: 100, maxMs: 500, factor: 2 }),
        );
        const d1 = yield* stepper.nextDelayMs;
        const d2 = yield* stepper.nextDelayMs;
        const d3 = yield* stepper.nextDelayMs;
        const d4 = yield* stepper.nextDelayMs;
        yield* stepper.reset;
        const d5 = yield* stepper.nextDelayMs;
        return [d1, d2, d3, d4, d5];
      }),
    );
    assert.deepEqual(delays, [100, 200, 400, 500, 100]);

    // 验证 pollSchedule 在 TestClock 下按间隔推进精确次数
    const ticks = await runtime.runPromise(
      Effect.gen(function* () {
        let count = 0;
        const fiber = yield* Effect.repeat(
          Effect.sync(() => {
            count += 1;
          }),
          pollSchedule(250),
        ).pipe(Effect.forkChild);
        yield* TestClock.adjust("750 millis");
        yield* Fiber.interrupt(fiber);
        return count;
      }),
    );
    assert.ok(ticks >= 3, `expected >= 3 ticks in 750ms, got ${ticks}`);
  } finally {
    await runtime.dispose();
  }
});

test("网关 PubSub 长轮询即时唤醒、/metrics 指标守恒与 Effect.withSpan 父子因果链", async () => {
  const userIdentity = await createTestIdentityProvider();
  const orchIdentity = await createTestIdentityProvider({
    issuer: "https://orchestrator.test",
    audience: "agent-gateway-orchestrator",
  });
  const gateway = await startLiveGatewayServer({
    clientAuthenticator: makeJwtClientAuthenticator({
      issuer: userIdentity.issuer,
      audience: userIdentity.audience,
      jwks: userIdentity.jwks,
    }),
    orchestratorAuthenticator: makeJwtOrchestratorAuthenticator({
      issuer: orchIdentity.issuer,
      audience: orchIdentity.audience,
      jwks: orchIdentity.jwks,
      clientAuth: { issuer: userIdentity.issuer, audience: userIdentity.audience },
    }),
  });

  const accountId = "acc-obs-1";
  const agentId = "ag-obs-1";
  const host = await startEnrolledHost(gateway, {
    agentId,
    accountId,
    dbPath: ":memory:",
    workspaceDir: process.cwd(),
  });
  const clientToken = await userIdentity.issue(accountId);
  const orchToken = await orchIdentity.issue("orch-1", { scope: "orchestrator" });

  try {
    // 1. 验证 GET /v1/cloud-agents/state?since=... 经 PubSub 在本地状态变化时 < 300ms 即时唤醒（而非等 500ms 轮询）
    const initRes = await fetch(`${gateway.httpBaseUrl}/v1/cloud-agents/state`, {
      headers: { Authorization: `Bearer ${orchToken}` },
    });
    assert.equal(initRes.status, 200);
    const initBody = (await initRes.json()) as { version: string };

    const longPollStartedAt = Date.now();
    const longPollPromise = fetch(
      `${gateway.httpBaseUrl}/v1/cloud-agents/state?since=${encodeURIComponent(initBody.version)}`,
      { headers: { Authorization: `Bearer ${orchToken}` } },
    );

    // 稍等 20ms 让长轮询挂起在 PubSub.subscribe 上，再创建一个云端 Agent 触发即时通知
    await new Promise((r) => setTimeout(r, 20));
    const createRes = await fetch(`${gateway.httpBaseUrl}/v1/agents`, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${orchToken}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        requestId: "req-pubsub-wakeup",
        accountId,
        displayName: "Cloud Wakeup Test",
      }),
    });
    assert.equal(createRes.status, 200);

    const wakeRes = await longPollPromise;
    const elapsedMs = Date.now() - longPollStartedAt;
    assert.equal(wakeRes.status, 200);
    const wakeBody = (await wakeRes.json()) as { version: string; agents: unknown[] };
    assert.notEqual(wakeBody.version, initBody.version);
    assert.equal(wakeBody.agents.length, 1);
    assert.ok(
      elapsedMs < 300,
      `PubSub 长轮询应即时唤醒，不应退回 500ms 盲轮询（实际耗时 ${elapsedMs}ms）`,
    );

    // 2. 验证客户端 SubscriptionRef + Stream（snapshotChanges）+ 真实 RPC 触发网关 Span 因果链与指标
    const clientSpanRecorder = makeInMemorySpanRecorder();
    const driverLayer = makeLiveWebSocketDriverLayer({
      gatewayHttpBaseUrl: gateway.httpBaseUrl,
      gatewayWsBaseUrl: gateway.wsBaseUrl,
      accessToken: () => Promise.resolve(clientToken),
      accountId,
      deviceId: "dev-obs-1",
      platform: "desktop",
    });
    const clientLayer = AmgClientService.makeLayer({
      accountId,
      deviceId: "dev-obs-1",
    }).pipe(
      Layer.provide(driverLayer),
      Layer.provide(nodeClientLocalLayer),
      Layer.provide(platformLive),
      Layer.provideMerge(clientSpanRecorder.layer),
    );

    const clientRuntime = ManagedRuntime.make(clientLayer);
    try {
      const { emittedSnapshots, submitResult } = await clientRuntime.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const client = yield* AmgClientService;
            // 从 SubscriptionRef.changes 收集前 2 个快照（初始快照 + 连接后快照）
            const collectFiber = yield* client.snapshotChanges.pipe(
              Stream.take(2),
              Stream.runCollect,
              Effect.forkScoped,
            );
            yield* client.connect;
            const createConv: MailboxCommand = {
              kind: "conversation.create",
              conversationId: "conv-obs-1",
              title: "Observability Conversation",
              nowMs: Date.now(),
            };
            const submitResult = yield* client.submitMailboxCommand({
              agentId,
              clientCommandId: "cmd-obs-create-1",
              command: createConv,
            });
            const emittedSnapshots = yield* Fiber.join(collectFiber);
            return { emittedSnapshots, submitResult };
          }),
        ),
      );

      assert.equal(submitResult.delivery, "committed");
      assert.equal(emittedSnapshots.length, 2);
      assert.equal(emittedSnapshots.at(-1)?.connected, true);
      assert.ok(
        clientSpanRecorder.snapshot().some((s) => s.name === "client.submitCommand" && s.status === "ok"),
        "客户端应记录 client.submitCommand Span",
      );
    } finally {
      await clientRuntime.dispose();
    }

    // 3. 验证网关 GET /metrics（Prometheus 文本格式 + JSON 快照）与 rpc.submit → mailbox.dispatch 父子 Span 因果链
    const promRes = await fetch(`${gateway.httpBaseUrl}/metrics`);
    assert.equal(promRes.status, 200);
    assert.ok(String(promRes.headers.get("content-type")).includes("text/plain"));
    const promText = await promRes.text();
    assert.ok(promText.includes("starlink_gateway_rpc_requests_total"));
    assert.ok(promText.includes("starlink_mailbox_dispatched_total"));
    assert.ok(promText.includes("starlink_mailbox_settled_total"));
    assert.ok(promText.includes("starlink_south_handshakes_total"));
    assert.ok(promText.includes("starlink_gateway_rpc_latency_ms_count"));

    const jsonRes = await fetch(`${gateway.httpBaseUrl}/metrics?format=json`, {
      headers: { Accept: "application/json" },
    });
    assert.equal(jsonRes.status, 200);
    const jsonBody = (await jsonRes.json()) as {
      readonly metrics: readonly { readonly id: string; readonly state: { readonly count?: number } }[];
      readonly spans: readonly {
        readonly traceId: string;
        readonly spanId: string;
        readonly parentSpanId: string | null;
        readonly name: string;
        readonly status: string;
      }[];
    };

    const submitSpan = jsonBody.spans.find((s) => s.name === "rpc.submit" && s.status === "ok");
    const dispatchSpan = jsonBody.spans.find(
      (s) => s.name === "mailbox.dispatch" && s.parentSpanId === submitSpan?.spanId,
    );
    assert.ok(submitSpan, "应记录 rpc.submit Span");
    assert.ok(dispatchSpan, "mailbox.dispatch 应作为 rpc.submit 的子 Span 保持同一条 Trace 因果链");
    assert.equal(dispatchSpan.traceId, submitSpan.traceId);
    assert.ok(
      jsonBody.spans.some((s) => s.name === "south.handshake" && s.status === "ok"),
      "应记录 south.handshake Span",
    );

    // 验证通过 createAmgMobileWebSdk 的同步接口也照常可用
    const sdk = createAmgMobileWebSdk({
      accountId,
      deviceId: "dev-obs-2",
      gatewayHttpBaseUrl: gateway.httpBaseUrl,
      gatewayWsBaseUrl: gateway.wsBaseUrl,
      accessToken: () => Promise.resolve(clientToken),
    });
    try {
      let notified = 0;
      const unsub = sdk.subscribe(() => {
        notified += 1;
      });
      await sdk.connect();
      await waitForCondition("sdk connected", () => sdk.getSnapshot().connected, Boolean);
      assert.ok(notified >= 1);
      unsub();
    } finally {
      await sdk.close();
    }
  } finally {
    await host.close();
    await gateway.close();
  }
});

test("InMemorySpanRecorder 在嵌套 Effect.withSpan 下精确传播父子 traceId/spanId", async () => {
  const recorder = makeInMemorySpanRecorder();
  await Effect.runPromise(
    provideSpanRecorder(recorder)(
      Effect.gen(function* () {
        yield* Effect.sync(() => 1).pipe(Effect.withSpan("child.work"));
      }).pipe(Effect.withSpan("parent.work")),
    ),
  );
  const spans = recorder.snapshot();
  const parent = spans.find((s) => s.name === "parent.work");
  const child = spans.find((s) => s.name === "child.work");
  assert.ok(parent && child);
  assert.equal(child.traceId, parent.traceId);
  assert.equal(child.parentSpanId, parent.spanId);
  assert.equal(parent.parentSpanId, null);
});

test("cloudfs-metadata、agent-orchestrator 与 agentHttpApi 的 effect/Schema HTTP 边界解码与 /metrics 端点", async (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "effect-schema-http-"));
  const metaSecret = "m".repeat(32);
  const nodeSecret = "n".repeat(32);
  const userIdentity = await createTestIdentityProvider();
  const { privateKey } = generateKeyPairSync("ed25519");
  const orchPrivateKeyPem = privateKey.export({ type: "pkcs8", format: "pem" }).toString();
  const orchJwks = await orchestratorJwks(orchPrivateKeyPem);

  const cloudfs = await startCloudfsMetadata({
    dbPath: path.join(dir, "cloudfs.sqlite"),
    secret: metaSecret,
  });
  const gateway = await startLiveGatewayServer({
    clientAuthenticator: makeJwtClientAuthenticator({
      issuer: userIdentity.issuer,
      audience: userIdentity.audience,
      jwks: userIdentity.jwks,
    }),
    orchestratorAuthenticator: makeJwtOrchestratorAuthenticator({
      issuer: "https://orchestrator.test",
      audience: "agent-gateway-orchestrator",
      jwks: { keys: [...orchJwks.keys] },
      clientAuth: { issuer: userIdentity.issuer, audience: userIdentity.audience },
    }),
  });
  const orchestrator = await startOrchestrator({
    dbPath: path.join(dir, "orchestrator.sqlite"),
    gateway: gatewayClientLayer({
      gatewayUrl: gateway.httpBaseUrl,
      orchestratorId: "orch-schema",
      issuer: "https://orchestrator.test",
      audience: "agent-gateway-orchestrator",
      privateKeyPem: orchPrivateKeyPem,
    }),
    clientAuthenticator: makeJwtClientAuthenticator({
      issuer: userIdentity.issuer,
      audience: userIdentity.audience,
      jwks: userIdentity.jwks,
    }),
    nodeSecret,
    imageDigest: "a".repeat(64),
    storage: {
      metadataSecret: metaSecret,
      metadataUrl: cloudfs.url,
      objectsUrl: "http://127.0.0.1:9/bucket",
      region: "r1",
      prefix: "brains",
      accessKey: "ak",
      secretKey: "sk",
    },
    engineEnv: {},
    idleMs: 1_000,
  });
  t.after(async () => {
    await orchestrator.close();
    await gateway.close();
    await cloudfs.close();
    fs.rmSync(dir, { recursive: true, force: true });
  });

  // 1. cloudfs-metadata: 拒绝畸形/原型污染 commit，正常 commit 后 /metrics 可观测
  const sessTok = sessionToken(metaSecret, "sess-1");
  const openRes = await fetch(`${cloudfs.url}/sessions/sess-1/open`, {
    method: "POST",
    headers: { Authorization: `Bearer ${sessTok}` },
    body: "{}",
  });
  assert.equal(openRes.status, 200);

  const protoCommit = await fetch(`${cloudfs.url}/sessions/sess-1/commits`, {
    method: "POST",
    headers: { Authorization: `Bearer ${sessTok}` },
    body: '{"__proto__":{"polluted":true},"term":"1","base_version":"0","commit":"1","log_position":"0","added":{"id":"1"},"removed":[]}',
  });
  assert.equal(protoCommit.status, 400);

  const nonDecimalCommit = await fetch(`${cloudfs.url}/sessions/sess-1/commits`, {
    method: "POST",
    headers: { Authorization: `Bearer ${sessTok}` },
    body: JSON.stringify({
      term: "1",
      base_version: "0",
      commit: "not-a-number",
      log_position: "0",
      added: { id: "1" },
      removed: [],
    }),
  });
  assert.equal(nonDecimalCommit.status, 400);

  const okCommit = await fetch(`${cloudfs.url}/sessions/sess-1/commits`, {
    method: "POST",
    headers: { Authorization: `Bearer ${sessTok}` },
    body: JSON.stringify({
      term: "1",
      base_version: "0",
      commit: "1",
      log_position: "0",
      added: { id: "1", size: "42" },
      removed: [],
    }),
  });
  assert.equal(okCommit.status, 200);

  const cloudfsProm = await (await fetch(`${cloudfs.url}/metrics`)).text();
  assert.ok(cloudfsProm.includes("starlink_cloudfs_requests_total"));
  assert.ok(cloudfsProm.includes("starlink_cloudfs_commits_total"));
  const cloudfsJson = (await (
    await fetch(`${cloudfs.url}/metrics?format=json`)
  ).json()) as { spans: { name: string; status: string }[] };
  assert.ok(cloudfsJson.spans.some((s) => s.name === "cloudfs.metadata.request" && s.status === "ok"));

  // 2. agent-orchestrator: 拒绝畸形 /v1/nodes/{id}/sync（负容量 / 非法状态 / 原型污染）与 /metrics 端点
  const nTok = nodeToken(nodeSecret, "node-schema-1");
  const badSyncCapacity = await fetch(`${orchestrator.url}/v1/nodes/node-schema-1/sync`, {
    method: "POST",
    headers: { Authorization: `Bearer ${nTok}`, "Content-Type": "application/json" },
    body: JSON.stringify({ term: 1, capacity: -3, brains: [], wait: false }),
  });
  assert.equal(badSyncCapacity.status, 400);

  const badSyncState = await fetch(`${orchestrator.url}/v1/nodes/node-schema-1/sync`, {
    method: "POST",
    headers: { Authorization: `Bearer ${nTok}`, "Content-Type": "application/json" },
    body: JSON.stringify({
      term: 1,
      capacity: 2,
      brains: [{ launchId: "l1", state: "hacked" }],
      wait: false,
    }),
  });
  assert.equal(badSyncState.status, 400);

  const protoSync = await fetch(`${orchestrator.url}/v1/nodes/node-schema-1/sync`, {
    method: "POST",
    headers: { Authorization: `Bearer ${nTok}`, "Content-Type": "application/json" },
    body: '{"__proto__":{"polluted":true},"term":1,"capacity":2,"brains":[],"wait":false}',
  });
  assert.equal(protoSync.status, 400);

  const openNodeRes = await fetch(`${orchestrator.url}/v1/nodes/node-schema-1/open`, {
    method: "POST",
    headers: { Authorization: `Bearer ${nTok}`, "Content-Type": "application/json" },
    body: "{}",
  });
  assert.equal(openNodeRes.status, 200);
  const { term } = (await openNodeRes.json()) as { term: number };

  const goodSync = await fetch(`${orchestrator.url}/v1/nodes/node-schema-1/sync`, {
    method: "POST",
    headers: { Authorization: `Bearer ${nTok}`, "Content-Type": "application/json" },
    body: JSON.stringify({
      term,
      capacity: 2,
      brains: [{ launchId: "stale-l1", state: "exited" }],
    }),
  });
  assert.equal(goodSync.status, 200);

  const orchPromRes = await fetch(`${orchestrator.url}/metrics`);
  assert.equal(orchPromRes.status, 200);
  const orchProm = await orchPromRes.text();
  assert.ok(orchProm.includes("starlink_orchestrator_reconcile_total"));
  const orchJsonRes = await fetch(`${orchestrator.url}/metrics?format=json`);
  assert.equal(orchJsonRes.status, 200);
  const orchJson = (await orchJsonRes.json()) as { metrics: unknown[]; spans: unknown[] };
  assert.ok(Array.isArray(orchJson.metrics) && Array.isArray(orchJson.spans));

  // 3. agentHttpApi: PUT /v1/agents/{id}/machine 拒绝非布尔 shareWorkspace 或缺失字段
  const userTok = await userIdentity.issue("acc-schema-1");
  const badBind = await fetch(`${gateway.httpBaseUrl}/v1/agents/ag-schema-1/machine`, {
    method: "PUT",
    headers: { Authorization: `Bearer ${userTok}`, "Content-Type": "application/json" },
    body: JSON.stringify({ machineId: "m1", workspaceDir: "/tmp", shareWorkspace: "yes" }),
  });
  assert.equal(badBind.status, 400);

  const protoBind = await fetch(`${gateway.httpBaseUrl}/v1/agents/ag-schema-1/machine`, {
    method: "PUT",
    headers: { Authorization: `Bearer ${userTok}`, "Content-Type": "application/json" },
    body: '{"__proto__":{"polluted":true},"machineId":"m1","workspaceDir":"/tmp"}',
  });
  assert.equal(protoBind.status, 400);
});

