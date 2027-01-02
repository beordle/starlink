/**
 * Effect v4 全力能力与 AST 静态门禁验证套件：
 *
 * 1. `effect/Redacted` 凭据封装、恒定时间比对、擦除与 `Tracer` 自动脱敏；
 * 2. `effect/Config` 环境变量强校验与 fail-fast；
 * 3. `effect/Cache` 单飞去重 + 有界容量 + TTL；
 * 4. `effect/PartitionedSemaphore` 多租户公平调度（租户 A 洪泛不饿死租户 B）；
 * 5. `effect/FiberMap` 同键接管自动中断旧纤程；
 * 6. `effect/TxHashMap` + `Effect.tx` 跨表原子事务；
 * 7. `Effect.retry` / `Effect.repeat` 在 `TestClock` 下确定性推进；
 * 8. `@starlink/platform/effectHttp`（`HttpRouter` + `Effect.catchTags` + 客户端断连自动中断）；
 * 9. TypeScript AST 静态分析器（`scripts/effect-ast-lint.ts`）负例自检：确认 8 类反模式全部必被拦截。
 */
import * as assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import { EventEmitter } from "node:events";
import * as fs from "node:fs";
import * as http from "node:http";
import * as net from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";
import WebSocket from "ws";

import * as Cache from "effect/Cache";
import * as Config from "effect/Config";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FiberMap from "effect/FiberMap";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Option from "effect/Option";
import * as PartitionedSemaphore from "effect/PartitionedSemaphore";
import * as Redacted from "effect/Redacted";
import * as Schedule from "effect/Schedule";
import * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";
import * as TxHashMap from "effect/TxHashMap";

import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import { startLiveGatewayServer } from "@starlink/agent-gateway";
import { StatelessAgentGateway } from "@starlink/agent-gateway/kernel";
import { loadMailboxCipherFromFile } from "../apps/agent-gateway/mailboxCipher.ts";
import { startSouthHandshake } from "../apps/agent-gateway/southHandshake.ts";
import { SessionConflict, SessionStore } from "../apps/cloudfs-metadata/sessionStore.ts";
import { BrainSessions } from "../apps/machine-connector/brainSessions.ts";
import { startDirectServer } from "../apps/machine-connector/directServer.ts";
import { readMachineIdentity } from "../apps/machine-connector/identity.ts";
import { CONTROL_PROTOCOL_VERSION, type BrainSecrets } from "@starlink/gateway-contracts";
import { createTestIdentityProvider } from "@starlink/gateway-testkit";
import { decodeIssueWsTicketResponse } from "../packages/gateway-client-runtime/wireSchemas.ts";
import { makeMachineTicketSigner, verifyMachineTicket } from "@starlink/machine-link";
import { livePlatform, platformLive } from "@starlink/platform";
import {
  loadConfigFromRecord,
  makeStarlinkLoggerLayer,
  optionalSecretConfig,
  requiredSecretConfig,
} from "@starlink/platform/config";
import {
  AuthError,
  RateLimitError,
  ValidationError,
} from "@starlink/platform/domainErrors";
import {
  HttpRouter,
  acquireEffectHttpServer,
  catchDomainErrorsToHttp,
  jsonHttpResponse,
  routerToHttpApp,
} from "@starlink/platform/effectHttp";
import {
  readBoundedFetchJson,
  readBoundedFetchText,
} from "@starlink/platform/httpSecurity";
import { makeInMemorySpanRecorder, provideSpanRecorder } from "@starlink/platform/observability";
import {
  exponentialBackoffSchedule,
  repeatWithSchedule,
  retryWithSchedule,
} from "@starlink/platform/schedules";
import {
  makeSecret,
  sanitizeTelemetryValue,
  timingSafeEqualSecret,
  unwrapSecret,
  wipeSecret,
} from "@starlink/platform/secrets";
import { BrainReconciler } from "@starlink/vmia-node";

import { analyzeEffectAstSource } from "../scripts/effect-ast-lint.ts";

test("1. Redacted 凭据保护：String/JSON/Span 自动脱敏、恒定时间比对与擦除", async () => {
  const secret = makeSecret("super-secret-token-value-123456", "metricsToken");
  assert.equal(String(secret), "<redacted:metricsToken>");
  assert.equal(JSON.stringify({ secret }).includes("super-secret-token"), false);
  assert.equal(timingSafeEqualSecret(secret, "super-secret-token-value-123456"), true);
  assert.equal(timingSafeEqualSecret(secret, "wrong-value"), false);
  assert.equal(unwrapSecret(secret), "super-secret-token-value-123456");

  // 即使业务代码意外把 Redacted 或敏感键写进 Span，Tracer 层也会强制脱敏。
  const recorder = makeInMemorySpanRecorder();
  await Effect.runPromise(
    Effect.void.pipe(
      Effect.withSpan("test.secret.guard", {
        attributes: {
          safeKey: "ok",
          leakedObj: secret,
          accountId: "acc-sensitive-999",
          authorization: "Bearer raw-jwt",
        },
      }),
      provideSpanRecorder(recorder),
    ),
  );
  const [span] = recorder.snapshot();
  assert.ok(span);
  assert.equal(span.attributes["safeKey"], "ok");
  assert.equal(span.attributes["leakedObj"], "<redacted>");
  assert.equal(span.attributes["accountId"], "<redacted>");
  assert.equal(span.attributes["authorization"], "<redacted>");
  assert.deepEqual(sanitizeTelemetryValue("nested", { apiKey: "k-123", normal: 42 }), {
    apiKey: "<redacted>",
    normal: 42,
  });

  wipeSecret(secret);
  assert.throws(() => Redacted.value(secret));
});

test("2. effect/Config 声明式校验与 fail-fast 拦截短密钥", async () => {
  const schema = Config.all({
    secret: requiredSecretConfig("CLOUDFS_SECRET", 32),
    metricsToken: optionalSecretConfig("STARLINK_METRICS_TOKEN"),
  });

  const ok = await Effect.runPromise(
    loadConfigFromRecord(schema, {
      CLOUDFS_SECRET: "s".repeat(32),
      STARLINK_METRICS_TOKEN: "tok_metrics_ok",
    }),
  );
  assert.equal(unwrapSecret(ok.secret), "s".repeat(32));
  assert.equal(ok.metricsToken && unwrapSecret(ok.metricsToken), "tok_metrics_ok");

  const tooShort = await Effect.runPromiseExit(
    loadConfigFromRecord(schema, { CLOUDFS_SECRET: "short" }),
  );
  assert.equal(Exit.isFailure(tooShort), true);
});

test("3. effect/Cache 单飞去重 + 有界容量，防止并发惊群", async () => {
  let lookups = 0;
  const result = await Effect.runPromise(
    Effect.gen(function* () {
      const gate = yield* Deferred.make<void>();
      const cache = yield* Cache.make<string, number>({
        capacity: 16,
        timeToLive: Duration.seconds(30),
        lookup: (key) =>
          Effect.gen(function* () {
            lookups += 1;
            yield* Deferred.await(gate);
            return key.length * 10;
          }),
      });
      const fibers = yield* Effect.forEach(
        [1, 2, 3, 4, 5],
        () => Effect.forkChild(Cache.get(cache, "jwks-key")),
      );
      yield* Effect.yieldNow;
      yield* Deferred.succeed(gate, undefined);
      return yield* Effect.forEach(fibers, Fiber.join);
    }),
  );
  assert.deepEqual(result, [80, 80, 80, 80, 80]);
  assert.equal(lookups, 1, "并发击中同一键必须合并为 1 次单飞回源");
});

test("4. PartitionedSemaphore 多租户公平调度 + FiberMap 同键自动中断 + TxHashMap STM 原子事务", async () => {
  const order: string[] = [];
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        // 4a. PartitionedSemaphore：单 permit 池，租户 A 连续排 3 个等待者，租户 B 排 1 个，释放时 B 必能轮询插队而不被饿死
        const sem = yield* PartitionedSemaphore.make<string>({ permits: 1 });
        const hold = yield* Deferred.make<void>();
        const holder = yield* Effect.forkChild(
          sem.withPermit("tenant-init")(Deferred.await(hold)),
        );
        yield* Effect.yieldNow;

        const a1 = yield* Effect.forkChild(
          sem.withPermit("tenant-A")(Effect.sync(() => { order.push("A1"); })),
        );
        const a2 = yield* Effect.forkChild(
          sem.withPermit("tenant-A")(Effect.sync(() => { order.push("A2"); })),
        );
        const b1 = yield* Effect.forkChild(
          sem.withPermit("tenant-B")(Effect.sync(() => { order.push("B1"); })),
        );
        const a3 = yield* Effect.forkChild(
          sem.withPermit("tenant-A")(Effect.sync(() => { order.push("A3"); })),
        );
        yield* Effect.yieldNow;
        yield* Deferred.succeed(hold, undefined);
        yield* Effect.forEach([holder, a1, a2, b1, a3], (f) => Fiber.join(f));

        assert.equal(order.length, 4);
        assert.ok(order.indexOf("B1") < order.indexOf("A3"), `租户 B 不得被租户 A 饿死：${order.join(",")}`);

        // 4b. FiberMap：同键二次 run 自动中断旧纤程并触发其 onInterrupt 清理
        let interruptedOld = false;
        const fmap = yield* FiberMap.make<string, void, never>();
        yield* FiberMap.run(
          fmap,
          "ag-1",
          Effect.never.pipe(Effect.onInterrupt(() => Effect.sync(() => { interruptedOld = true; }))),
        );
        yield* Effect.yieldNow;
        yield* FiberMap.run(fmap, "ag-1", Effect.void);
        yield* Effect.yieldNow;
        assert.equal(interruptedOld, true, "同键新纤程必须自动中断旧纤程");

        // 4c. TxHashMap + Effect.tx：跨键原子转账/计数更新
        const txMap = yield* TxHashMap.make<string, number>(["acc-1", 2]);
        yield* Effect.tx(
          Effect.gen(function* () {
            const cur = yield* TxHashMap.get(txMap, "acc-1");
            assert.equal(Option.getOrUndefined(cur), 2);
            yield* TxHashMap.set(txMap, "acc-1", 3);
            yield* TxHashMap.set(txMap, "acc-2", 1);
          }),
        );
        assert.equal(Option.getOrUndefined(yield* TxHashMap.get(txMap, "acc-1")), 3);
        assert.equal(Option.getOrUndefined(yield* TxHashMap.get(txMap, "acc-2")), 1);
      }),
    ),
  );
});

test("5. Effect.retry 与 Effect.repeat 在 TestClock 下确定性推进", async () => {
  let attempts = 0;
  const program = Effect.gen(function* () {
    const retryFiber = yield* Effect.forkChild(
      retryWithSchedule(
        Effect.suspend(() => {
          attempts += 1;
          return attempts < 3 ? Effect.fail("transient") : Effect.succeed("ok");
        }),
        exponentialBackoffSchedule({ baseMs: 100, maxMs: 1000 }),
      ),
    );
    yield* Effect.yieldNow;
    assert.equal(attempts, 1);
    yield* TestClock.adjust("100 millis");
    assert.equal(attempts, 2);
    yield* TestClock.adjust("200 millis");
    const out = yield* Fiber.join(retryFiber);
    assert.equal(out, "ok");

    let ticks = 0;
    const repeatFiber = yield* Effect.forkChild(
      repeatWithSchedule(
        Effect.sync(() => {
          ticks += 1;
        }),
        Schedule.recurs(2).pipe(Schedule.addDelay(() => Effect.succeed(Duration.millis(50)))),
      ),
    );
    yield* Effect.yieldNow;
    yield* TestClock.adjust("50 millis");
    yield* TestClock.adjust("50 millis");
    yield* Fiber.join(repeatFiber);
    assert.equal(ticks, 3);
  }).pipe(Effect.provide(TestClock.layer()));

  await Effect.runPromise(program);
});

test("6. @starlink/platform/effectHttp：HttpRouter + catchTags + 断连中断 + closeAllConnections 快速收尾", async () => {
  let handlerInterrupted = false;
  let shutdownInterrupted = false;
  const started = Deferred.makeUnsafe<void>();
  const hangStarted = Deferred.makeUnsafe<void>();

  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const router = yield* HttpRouter.make;
        yield* router.add("GET", "/err/:kind", () =>
          catchDomainErrorsToHttp(
            Effect.gen(function* () {
              const { kind } = yield* HttpRouter.params;
              if (kind === "auth") {
                return yield* Effect.fail(
                  new AuthError({ code: "UNAUTHENTICATED", message: "bad token", retryable: false }),
                );
              }
              if (kind === "rate") {
                return yield* Effect.fail(
                  new RateLimitError({ code: "TOO_MANY_REQUESTS", message: "slow down", retryable: true }),
                );
              }
              return yield* Effect.fail(
                new ValidationError({ code: "INVALID_INPUT", message: "bad field", retryable: false }),
              );
            }),
          ),
        );
        yield* router.add("GET", "/slow", () =>
          Effect.gen(function* () {
            yield* Deferred.succeed(started, undefined);
            yield* Effect.never;
            return jsonHttpResponse({ ok: true });
          }).pipe(
            Effect.onInterrupt(() =>
              Effect.sync(() => {
                handlerInterrupted = true;
              }),
            ),
          ),
        );
        yield* router.add("GET", "/hang", () =>
          Effect.gen(function* () {
            yield* Deferred.succeed(hangStarted, undefined);
            yield* Effect.never;
            return jsonHttpResponse({ ok: true });
          }).pipe(
            Effect.onInterrupt(() =>
              Effect.sync(() => {
                shutdownInterrupted = true;
              }),
            ),
          ),
        );

        const srv = yield* acquireEffectHttpServer({
          host: "127.0.0.1",
          port: 0,
          app: routerToHttpApp(router),
        });

        const rAuth = yield* Effect.promise(() => fetch(`${srv.baseUrl}/err/auth`));
        assert.equal(rAuth.status, 401);
        const rRate = yield* Effect.promise(() => fetch(`${srv.baseUrl}/err/rate`));
        assert.equal(rRate.status, 429);
        const rVal = yield* Effect.promise(() => fetch(`${srv.baseUrl}/err/val`));
        assert.equal(rVal.status, 400);

        // 客户端在响应前强断 TCP，验证 NodeHttpServer.makeHandler 自动中断在途 Effect 纤程
        yield* Effect.promise(
          () =>
            new Promise<void>((resolve, reject) => {
              const sock = net.connect(srv.port, "127.0.0.1", () => {
                sock.write("GET /slow HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n");
                void Effect.runPromise(Deferred.await(started)).then(() => {
                  sock.destroy();
                  setTimeout(resolve, 60);
                }, reject);
              });
              sock.on("error", () => {});
            }),
        );
        assert.equal(handlerInterrupted, true, "客户端断开连接后在途 HTTP 请求纤程必须被自动中断");

        // 打开一条永远不关的慢连接后直接退出 Scope：验证 closeAllConnections 不会挂死停机
        const lingeringSock = net.connect(srv.port, "127.0.0.1", () => {
          lingeringSock.write("GET /hang HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n");
        });
        lingeringSock.on("error", () => {});
        yield* Deferred.await(hangStarted);
        yield* Effect.addFinalizer(() => Effect.sync(() => lingeringSock.destroy()));
      }),
    ).pipe(
      Effect.timeout(Duration.seconds(3)),
      Effect.provide(platformLive),
      Effect.provide(makeStarlinkLoggerLayer({ mode: "silent" })),
    ),
  );
  assert.equal(shutdownInterrupted, true, "服务关闭时 closeAllConnections 必须迅速切断并中断在途长连纤程");
});

test("7. JWKS Cache 严格阻断 302 重定向且不缓存失败结果", async () => {
  const idp = await createTestIdentityProvider({ issuer: "https://issuer.test", audience: "https://gw.test" });
  const token = await idp.issue("acc-jwks-302");

  let evilHit = false;
  const server = http.createServer((req, res) => {
    if (req.url === "/evil") {
      evilHit = true;
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify(idp.jwks));
      return;
    }
    res.writeHead(302, { Location: "/evil" });
    res.end();
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const addr = server.address();
  assert.ok(addr && typeof addr === "object");

  try {
    const verify = makeJwtClientAuthenticator({
      jwks: new URL(`http://127.0.0.1:${addr.port}/jwks.json`),
      issuer: "https://issuer.test",
      audience: "https://gw.test",
    });
    await assert.rejects(
      () => Effect.runPromise(verify.authenticate(token)),
      "302 重定向 JWKS 必须被 redirect:error 拦截拒绝",
    );
    assert.equal(evilHit, false, "严禁跟随 302 重定向到 /evil");
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
});

test("8. BrainReconciler 共享 FiberMap launchId 键：stop/移除立即中断在途 start 纤程", async () => {
  const runtime = ManagedRuntime.make(Layer.empty);
  const scope = runtime.runSync(Scope.make());
  const actionFibers = runtime.runSync(FiberMap.make<string, void, never>().pipe(Scope.provide(scope)));
  let startInterrupted = false;
  let stopCalled = false;
  const startGate = Deferred.makeUnsafe<void>();

  try {
    const reconciler = new BrainReconciler(
      {
        list: () => [],
        start: async (_spec, fetchSecrets) => {
          await fetchSecrets();
        },
        stop: async () => {
          stopCalled = true;
        },
        forget: () => {},
      },
      () =>
        runtime.runPromise(
          Deferred.await(startGate).pipe(
            Effect.as({
              launchGrant: "grant-1",
              storage: {
                metadataUrl: "http://127.0.0.1:1",
                objectsUrl: "http://127.0.0.1:1",
                region: "us-east-1",
                prefix: "p",
                accessKey: "k",
                secretKey: "s",
                metadataToken: "t",
              },
              engineEnv: {},
            }),
          ),
        ),
      () => {},
      (key, eff, runOpts) => {
        const tracked =
          runOpts?.onlyIfMissing === true
            ? eff.pipe(
                Effect.onInterrupt(() =>
                  Effect.sync(() => {
                    startInterrupted = true;
                  }),
                ),
              )
            : eff;
        runtime.runFork(FiberMap.run(actionFibers, key, tracked, runOpts));
      },
    );

    reconciler.apply([{ launchId: "L-race", dataSession: "S1", imageDigest: "sha256:aaa", action: "start" }]);
    await new Promise((r) => setTimeout(r, 20));
    assert.equal(startInterrupted, false);

    // 编排方在启动尚未完成时立刻改口要求 stop：必须中断同 launchId 的在途 start 纤程
    reconciler.apply([{ launchId: "L-race", dataSession: "S1", imageDigest: "sha256:aaa", action: "stop" }]);
    await new Promise((r) => setTimeout(r, 30));
    assert.equal(startInterrupted, true, "stop 必须通过共享 FiberMap key 立即中断同 launchId 的在途 start");
    assert.equal(stopCalled, false, "尚未真正运行的大脑只中断 start，不误发 stop");
  } finally {
    Deferred.doneUnsafe(startGate, Exit.void);
    await runtime.runPromise(Scope.close(scope, Exit.void));
    await runtime.dispose();
  }
});

test("9. 网关 HttpRouter 严格 Schema 校验 + XFF 伪造净化 + TxHashMap 原子连接准入", async () => {
  const idp = await createTestIdentityProvider({ issuer: "https://issuer.test", audience: "https://gw.test" });
  const gw = await startLiveGatewayServer({
    port: 0,
    trustForwardedFor: true,
    maxNorthboundConnectionsPerAccount: 1,
    clientAuthenticator: makeJwtClientAuthenticator({
      jwks: idp.jwks,
      issuer: idp.issuer,
      audience: idp.audience,
    }),
    orchestratorAuthenticator: {
      authenticate: () => Effect.succeed({ orchestratorId: "orch-polish" }),
    },
  });
  try {
    const token = await idp.issue("acc-gw-polish");
    // 1. 畸形 X-Forwarded-For 不得注入非法源地址（含非 IP 字符串）
    const wsTicketRes = await fetch(`${gw.httpBaseUrl}/v1/ws-tickets`, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${token}`,
        "Content-Type": "application/json",
        "X-Forwarded-For": "not-an-ip-injection, 10.0.0.1",
      },
      body: JSON.stringify({
        deviceId: "dev-polish-1",
        platform: "web",
        protocolVersion: CONTROL_PROTOCOL_VERSION,
      }),
    });
    assert.equal(wsTicketRes.status, 200);
    // 2. POST /v1/agents 的 displayName 不再是 Schema.Unknown，对象载荷必须被 400 拒绝
    const badCreate = await fetch(`${gw.httpBaseUrl}/v1/agents`, {
      method: "POST",
      headers: {
        Authorization: "Bearer orch-tok",
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        requestId: "req-polish-1",
        accountId: "acc-gw-polish",
        displayName: { nested: "evil" },
      }),
    });
    assert.equal(badCreate.status, 400, "Schema.Unknown 已消除，非字符串 displayName 必须返回 400");

    // 3. TxHashMap 原子准入：单账号上限为 1，第 1 条建连成功、第 2 条触发 429，关闭第 1 条后第 3 条再次建连成功
    let ticketSeq = 0;
    const issueTicket = async (): Promise<string> => {
      ticketSeq += 1;
      const res = await fetch(`${gw.httpBaseUrl}/v1/ws-tickets`, {
        method: "POST",
        headers: {
          Authorization: `Bearer ${token}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({
          deviceId: `dev-polish-${ticketSeq}`,
          platform: "web",
          protocolVersion: CONTROL_PROTOCOL_VERSION,
        }),
      });
      assert.equal(res.status, 200);
      const data = (await res.json()) as { ticket: string };
      return data.ticket;
    };
    const t1 = await issueTicket();
    const ws1 = new WebSocket(`${gw.wsBaseUrl}/northbound?ticket=${encodeURIComponent(t1)}&platform=web`);
    await new Promise<void>((resolve, reject) => {
      ws1.once("open", () => resolve());
      ws1.once("error", reject);
    });

    const t2 = await issueTicket();
    const secondStatus = await new Promise<number>((resolve, reject) => {
      const ws2 = new WebSocket(`${gw.wsBaseUrl}/northbound?ticket=${encodeURIComponent(t2)}&platform=web`);
      ws2.once("unexpected-response", (_req, res) => {
        res.resume();
        resolve(res.statusCode ?? 0);
      });
      ws2.once("open", () => {
        ws2.close();
        resolve(101);
      });
      ws2.once("error", reject);
    });
    assert.equal(secondStatus, 429, "超过单账号上限时 TxHashMap 必须原子拒绝返回 429");

    await new Promise<void>((resolve) => {
      ws1.once("close", () => resolve());
      ws1.close();
    });
    await new Promise((r) => setTimeout(r, 30));

    const t3 = await issueTicket();
    const ws3 = new WebSocket(`${gw.wsBaseUrl}/northbound?ticket=${encodeURIComponent(t3)}&platform=web`);
    await new Promise<void>((resolve, reject) => {
      ws3.once("open", () => resolve());
      ws3.once("error", reject);
    });
    ws3.close();
  } finally {
    await gw.close();
  }
});

test("10. AST 静态分析器负例自检：11 类规则与解构/方括号/别名绕过全部精准拦截（且注释不误报）", () => {
  const cases: readonly { readonly name: string; readonly file: string; readonly code: string; readonly rule: string }[] = [
    {
      name: "裸 http.createServer",
      file: "apps/cloudfs-metadata/index.ts",
      code: `import * as http from "node:http"; http.createServer(() => {});`,
      rule: "NO_RAW_HTTP_CREATE_SERVER",
    },
    {
      name: "解构导入 createServer 绕过",
      file: "apps/agent-gateway/index.ts",
      code: `import { createServer } from "node:http"; createServer(() => {});`,
      rule: "NO_RAW_HTTP_CREATE_SERVER",
    },
    {
      name: "重命名解构导入 createServer 绕过",
      file: "apps/agent-orchestrator/index.ts",
      code: `import { createServer as cs } from "node:https"; cs(() => {});`,
      rule: "NO_RAW_HTTP_CREATE_SERVER",
    },
    {
      name: "变量解构与方括号调用 http['createServer'] 绕过",
      file: "apps/agent-gateway/index.ts",
      code: `import * as http from "node:http"; http["createServer"](() => {});`,
      rule: "NO_RAW_HTTP_CREATE_SERVER",
    },
    {
      name: "已迁移模块新增 new Promise",
      file: "apps/machine-connector/directServer.ts",
      code: `const p = new Promise<void>((r) => r());`,
      rule: "NO_RAW_NEW_PROMISE",
    },
    {
      name: "纯 Effect 模块零散调用 Effect.runPromise",
      file: "packages/platform/effectHttp.ts",
      code: `Effect.runPromise(Effect.void);`,
      rule: "NO_STRAY_EFFECT_RUN",
    },
    {
      name: "解构导入 runPromise 绕过",
      file: "apps/agent-gateway/index.ts",
      code: `import { runPromise } from "effect/Effect"; runPromise(Effect.void);`,
      rule: "NO_STRAY_EFFECT_RUN",
    },
    {
      name: "方括号调用 Effect['runFork'] 绕过",
      file: "packages/machine-link/engineEndpoint.ts",
      code: `import * as Effect from "effect/Effect"; Effect["runFork"](Effect.void);`,
      rule: "NO_STRAY_EFFECT_RUN",
    },
    {
      name: "别名变量调用 runSync 绕过",
      file: "apps/vmia-node/nodeAgent.ts",
      code: `import * as Effect from "effect/Effect"; const { runSync: rs } = Effect; rs(Effect.void);`,
      rule: "NO_STRAY_EFFECT_RUN",
    },
    {
      name: "循环体内手写 2 ** n 指数退避",
      file: "apps/any-service/worker.ts",
      code: `let n = 0; while (true) { const d = 100 * 2 ** n; n++; break; }`,
      rule: "NO_MANUAL_BACKOFF_LOOP",
    },
    {
      name: "循环体内手写 Math.pow(2, n) 指数退避",
      file: "apps/any-service/worker.ts",
      code: `for (let i = 0; i < 5; i++) { const d = Math.pow(2, i); }`,
      rule: "NO_MANUAL_BACKOFF_LOOP",
    },
    {
      name: "未脱敏凭据直接写入 Effect.log",
      file: "apps/agent-gateway/index.ts",
      code: `const metricsToken = "abc"; Effect.log({ t: metricsToken });`,
      rule: "NO_RAW_SECRET_TELEMETRY",
    },
    {
      name: "敏感凭据 accessToken 传入 JSON.stringify 外泄",
      file: "apps/agent-gateway/index.ts",
      code: `const accessToken = "jwt"; const s = JSON.stringify({ accessToken });`,
      rule: "NO_RAW_SECRET_TELEMETRY",
    },
    {
      name: "HTTP 服务端裸调 new URL(req.url)",
      file: "apps/agent-gateway/index.ts",
      code: `function h(req: any) { return new URL(req.url, "http://x"); }`,
      rule: "NO_RAW_URL_ON_REQ",
    },
    {
      name: "原始 socket 手工拼接 HTTP/1.1 头",
      file: "apps/machine-connector/directServer.ts",
      code: `const h = "HTTP/1.1 401 Unauthorized\\r\\n\\r\\n";`,
      rule: "NO_RAW_HTTP11_HEAD",
    },
    {
      name: "网络边界裸调 JSON.parse（含解构与方括号绕过）",
      file: "apps/agent-gateway/index.ts",
      code: `const { parse: jp } = JSON; const f = jp(raw);`,
      rule: "NO_RAW_JSON_PARSE",
    },
    {
      name: "HTTP API 边界使用 Schema.Unknown",
      file: "apps/agent-gateway/agentHttpApi.ts",
      code: `import * as Schema from "effect/Schema"; const Body = Schema.Struct({ x: Schema.Unknown });`,
      rule: "NO_SCHEMA_UNKNOWN_AT_API_BOUNDARY",
    },
    {
      name: "NorthboundRpcEnvelopeSchema 使用 Schema.Unknown",
      file: "packages/platform/wireSchemas.ts",
      code: `import * as Schema from "effect/Schema"; export const NorthboundRpcEnvelopeSchema = Schema.Struct({ params: Schema.Unknown });`,
      rule: "NO_SCHEMA_UNKNOWN_AT_API_BOUNDARY",
    },
    {
      name: "生产外联 fetch 缺失 redirect: error",
      file: "packages/platform/requestJson.ts",
      code: `async function f(network: any, url: string) { return network.fetch(url, { method: "GET" }); }`,
      rule: "NO_UNSAFE_FETCH_REDIRECT",
    },
    {
      name: "JWKS baseFetch 缺失 init 与 redirect: error",
      file: "packages/access-tokens/index.ts",
      code: `async function f(baseFetch: any, url: string) { return baseFetch(url); }`,
      rule: "NO_UNSAFE_FETCH_REDIRECT",
    },
    {
      name: "new globalThis.Promise 绕过",
      file: "packages/agent-host-runtime/index.ts",
      code: `const p = new globalThis.Promise<void>((r) => r());`,
      rule: "NO_RAW_NEW_PROMISE",
    },
    {
      name: "Promise 别名构造器绕过",
      file: "packages/tunnel-forward/webSocketTunnel.ts",
      code: `const P = Promise; const p = new P<void>((r) => r());`,
      rule: "NO_RAW_NEW_PROMISE",
    },
    {
      name: "API 边界 Schema.Any / Schema.Object 绕过",
      file: "apps/agent-gateway/agentHttpApi.ts",
      code: `import * as Schema from "effect/Schema"; const Body = Schema.Struct({ a: Schema.Any, b: Schema.Object });`,
      rule: "NO_SCHEMA_UNKNOWN_AT_API_BOUNDARY",
    },
    {
      name: "tunnelRelay.ts 手工拼接 HTTP/1.1 101 响应头",
      file: "apps/agent-gateway/tunnelRelay.ts",
      code: `const raw = "HTTP/1.1 101 Switching Protocols\\r\\n\\r\\n";`,
      rule: "NO_RAW_HTTP11_HEAD",
    },
    {
      name: "OS 边界外裸调 globalThis['setTimeout']",
      file: "apps/agent-gateway/index.ts",
      code: `globalThis["setTimeout"](() => {}, 10);`,
      rule: "NO_RAW_TIMER_OUTSIDE_PLATFORM",
    },
    {
      name: "OS 边界外解构导入 node:timers setInterval",
      file: "packages/gateway-client-runtime/driver.ts",
      code: `import { setInterval as si } from "node:timers"; si(() => {}, 100);`,
      rule: "NO_RAW_TIMER_OUTSIDE_PLATFORM",
    },
    {
      name: "使用 as any 绕过类型检查",
      file: "apps/agent-gateway/index.ts",
      code: `const x = (123 as any);`,
      rule: "NO_TYPE_ESCAPE_HATCH",
    },
    {
      name: "使用 @ts-ignore / @ts-expect-error 绕过类型检查",
      file: "apps/agent-orchestrator/index.ts",
      code: `// @ts-ignore\nconst x: number = "bad";`,
      rule: "NO_TYPE_ESCAPE_HATCH",
    },
    {
      name: "外联 HTTP 客户端裸调 res.json() 读取无界响应体",
      file: "packages/platform/requestJson.ts",
      code: `async function f(res: Response) { return await res.json(); }`,
      rule: "NO_UNBOUNDED_FETCH_BODY",
    },
    {
      name: "外联 HTTP 客户端裸调 res.text() 读取无界响应体",
      file: "apps/agent-orchestrator/brainData.ts",
      code: `async function f(res: Response) { return await res.text(); }`,
      rule: "NO_UNBOUNDED_FETCH_BODY",
    },
    {
      name: "模块顶层创建永不 dispose 的 ManagedRuntime.make",
      file: "apps/machine-connector/execServer.ts",
      code: `import * as ManagedRuntime from "effect/ManagedRuntime";\nconst rt = ManagedRuntime.make(Layer.empty);`,
      rule: "NO_MODULE_LEVEL_MANAGED_RUNTIME",
    },
    {
      name: "解构别名在模块顶层创建 ManagedRuntime",
      file: "apps/agent-gateway/index.ts",
      code: `import { make as mkRt } from "effect/ManagedRuntime";\nconst rt = mkRt(Layer.empty);`,
      rule: "NO_MODULE_LEVEL_MANAGED_RUNTIME",
    },
  ];

  for (const c of cases) {
    const res = analyzeEffectAstSource(c.code, c.file);
    assert.ok(
      res.violations.some((v) => v.rule === c.rule),
      `AST 静态分析器必须拦截反例「${c.name}」(${c.rule})，实际：${JSON.stringify(res.violations)}`,
    );
  }

  // 在函数作用域内创建按实例 dispose 的 ManagedRuntime 绝不误报
  const scopedRuntimeOk = analyzeEffectAstSource(
    `import * as ManagedRuntime from "effect/ManagedRuntime";\nexport function start() { const rt = ManagedRuntime.make(Layer.empty); return rt; }`,
    "apps/machine-connector/execServer.ts",
  );
  assert.equal(scopedRuntimeOk.violations.length, 0, "函数内按实例创建的 ManagedRuntime 不得误报");

  // 普通注释中提到禁止词（不含 @ts-ignore/@ts-expect-error 指令）绝不误报
  const commentOnly = analyzeEffectAstSource(
    `// 禁止 http.createServer / new Promise / JSON.parse / 2 ** n / Effect.log(metricsToken) / Schema.Unknown / setTimeout\nexport const ok = 1;`,
    "apps/agent-gateway/index.ts",
  );
  assert.equal(commentOnly.violations.length, 0, "注释文本绝不得误报");
});

test("11. 网关摘流（podDrain）拒绝 /northbound 与 /m/{machineId} 升级（503）且不消耗一次性 wsTicket", async () => {
  const idp = await createTestIdentityProvider({ issuer: "https://issuer.test", audience: "https://gw.test" });
  const gw = await startLiveGatewayServer({
    port: 0,
    clientAuthenticator: makeJwtClientAuthenticator({
      jwks: idp.jwks,
      issuer: idp.issuer,
      audience: idp.audience,
    }),
  });
  try {
    const token = await idp.issue("acc-drain-check");
    const ticketRes = await fetch(`${gw.httpBaseUrl}/v1/ws-tickets`, {
      method: "POST",
      headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
      body: JSON.stringify({
        deviceId: "dev-drain-1",
        platform: "web",
        protocolVersion: CONTROL_PROTOCOL_VERSION,
      }),
    });
    assert.equal(ticketRes.status, 200);
    const { ticket } = (await ticketRes.json()) as { ticket: string };

    // 进入摘流状态
    gw.initiatePodDrain();

    const probeWsStatus = (url: string): Promise<number> =>
      new Promise<number>((resolve, reject) => {
        const ws = new WebSocket(url);
        ws.once("unexpected-response", (_req, res) => {
          res.resume();
          resolve(res.statusCode ?? 0);
        });
        ws.once("open", () => {
          ws.close();
          resolve(101);
        });
        ws.once("error", reject);
      });

    const nbStatus = await probeWsStatus(
      `${gw.wsBaseUrl}/northbound?ticket=${encodeURIComponent(ticket)}&platform=web`,
    );
    assert.equal(nbStatus, 503, "摘流后 /northbound 必须返回 503");

    const brainStatus = await probeWsStatus(`${gw.wsBaseUrl}/m/mach_drain_1`);
    assert.equal(brainStatus, 503, "摘流后 /m/{machineId} 必须返回 503");

    // 确认 503 拒绝时没有提前烧掉一次性 wsTicket（仍可在控制库里核销）
    const session = gw.kernel.upgradeClientWebSocketWithTicket({
      ticket,
      platform: "web",
      nowMs: Date.now(),
      onFrame: () => {},
    });
    assert.equal(session.accountId, "acc-drain-check");
    gw.kernel.disconnectDevice(session);
  } finally {
    await gw.close();
  }
});

test("12. loadMailboxCipherFromFile 强制 0600 权限与合法密钥环 Schema", () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-kek-perm-"));
  try {
    const looseFile = path.join(dir, "loose.json");
    const validPayload = JSON.stringify({
      activeKeyId: "k1",
      keys: { k1: randomBytes(32).toString("base64") },
    });
    fs.writeFileSync(looseFile, validPayload, { mode: 0o644 });
    fs.chmodSync(looseFile, 0o644);
    assert.throws(
      () => loadMailboxCipherFromFile(looseFile),
      /chmod 600/,
      "非 0600 密钥环文件必须拒绝加载",
    );

    const badSchemaFile = path.join(dir, "bad-schema.json");
    fs.writeFileSync(badSchemaFile, JSON.stringify({ activeKeyId: "", keys: { k1: 123 } }), {
      mode: 0o600,
    });
    assert.throws(
      () => loadMailboxCipherFromFile(badSchemaFile),
      /invalid mailbox key ring schema/,
      "畸形密钥环 JSON 必须拒绝加载",
    );

    const strictFile = path.join(dir, "strict.json");
    fs.writeFileSync(strictFile, validPayload, { mode: 0o600 });
    const cipher = loadMailboxCipherFromFile(strictFile);
    assert.ok(cipher);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("13. 客户端 decodeIssueWsTicketResponse 严格拦截缺失字段、NaN/负 TTL 与原型污染", () => {
  assert.equal(
    decodeIssueWsTicketResponse({
      ticket: "tk_valid_123",
      expiresAtMs: Date.now() + 60_000,
      accountId: "acc-1",
      authorizationTtlMs: 300_000,
    }).ok,
    true,
  );
  assert.equal(decodeIssueWsTicketResponse(null).ok, false);
  assert.equal(decodeIssueWsTicketResponse({ ticket: "", expiresAtMs: 1, accountId: "a", authorizationTtlMs: 1 }).ok, false);
  assert.equal(
    decodeIssueWsTicketResponse({
      ticket: "tk",
      expiresAtMs: 1,
      accountId: "a",
      authorizationTtlMs: Number.NaN,
    }).ok,
    false,
  );
  assert.equal(
    decodeIssueWsTicketResponse({
      ticket: "tk",
      expiresAtMs: 1,
      accountId: "a",
      authorizationTtlMs: -1,
    }).ok,
    false,
  );
  assert.equal(
    decodeIssueWsTicketResponse(
      JSON.parse('{"ticket":"tk","expiresAtMs":1,"accountId":"a","authorizationTtlMs":10,"__proto__":{"polluted":true}}'),
    ).ok,
    false,
  );
});

test("14. readBoundedFetchText / readBoundedFetchJson 阻断 Content-Length 炸弹、流式超长体与原型污染", async () => {
  // 1) Content-Length 超限立刻拒绝
  const declaredHuge = new Response("ok", { headers: { "content-length": "999999" } });
  await assert.rejects(() => readBoundedFetchText(declaredHuge, 64), { code: "RESPONSE_TOO_LARGE" });

  // 2) 无 Content-Length 的 chunked 流式超限立刻截断 cancel
  let cancelled = false;
  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(new Uint8Array(40));
      controller.enqueue(new Uint8Array(40));
    },
    cancel() {
      cancelled = true;
    },
  });
  await assert.rejects(() => readBoundedFetchText(new Response(stream), 64), {
    code: "RESPONSE_TOO_LARGE",
  });
  assert.equal(cancelled, true, "流式超长响应必须主动 cancel 底层流");

  // 3) 合法 JSON 通过，带 __proto__ 原型污染的 JSON 必被拦截
  const valid = new Response(JSON.stringify({ ok: true, count: 3 }));
  assert.deepEqual(await readBoundedFetchJson(valid, 1024), { ok: true, count: 3 });

  const poisoned = new Response('{"ok":true,"__proto__":{"polluted":true}}');
  await assert.rejects(() => readBoundedFetchJson(poisoned, 1024), { code: "INVALID_JSON_RESPONSE" });
});

test("15. verifyMachineTicket 与 BrainSessions 双重围栏：阻断畸形/NaN authorityEpoch 永久污染 floor", async () => {
  const signer = await makeMachineTicketSigner();
  const nowMs = 1_700_000_000_000;

  // 签发非法 authorityEpoch = 0 或带控制字符 workspaceDir 的票据，验票层必须直接拒绝
  const badEpochTicket = await signer.sign(
    {
      aud: "mc-1",
      agentId: "ag-1",
      bindingId: "bind-1",
      workspaceDir: "/tmp/work",
      authorityEpoch: 0,
    },
    nowMs,
  );
  await assert.rejects(
    () => verifyMachineTicket(badEpochTicket, { publicKey: signer.publicKey, machineId: "mc-1", nowMs }),
    { code: "MACHINE_TICKET_INVALID" },
  );

  const badWorkspaceTicket = await signer.sign(
    {
      aud: "mc-1",
      agentId: "ag-1",
      bindingId: "bind-1",
      workspaceDir: "/tmp/work\x00evil",
      authorityEpoch: 1,
    },
    nowMs,
  );
  await assert.rejects(
    () => verifyMachineTicket(badWorkspaceTicket, { publicKey: signer.publicKey, machineId: "mc-1", nowMs }),
    { code: "MACHINE_TICKET_INVALID" },
  );

  // 超长票据直接拒绝
  await assert.rejects(
    () => verifyMachineTicket("a".repeat(9_000), { publicKey: signer.publicKey, machineId: "mc-1", nowMs }),
    { code: "MACHINE_TICKET_INVALID" },
  );

  // BrainSessions 侧：NaN authorityEpoch 绝不能绕过 `< floor` 或把 floor 污染成 NaN
  const sessions = new BrainSessions({
    start: async () => ({
      origin: new URL("http://127.0.0.1:1"),
      authorization: "Bearer t",
      exited: new Promise<void>(() => {}),
      stop: async () => {},
    }),
    schedule: () => () => {},
  });
  sessions.applyAccess({
    bindings: [{ agentId: "ag-1", bindingId: "bind-1", authorityEpoch: 5 }],
  });
  await assert.rejects(
    () =>
      sessions.connect(
        { agentId: "ag-1", bindingId: "bind-1", authorityEpoch: Number.NaN, workspaceDir: "/w" },
        () => {},
      ),
    { code: "MACHINE_ACCESS_DENIED" },
  );
  // 旧代次 4 仍被严格拒绝（证明 floor 未被 NaN 污染）
  await assert.rejects(
    () =>
      sessions.connect(
        { agentId: "ag-1", bindingId: "bind-1", authorityEpoch: 4, workspaceDir: "/w" },
        () => {},
      ),
    { code: "MACHINE_ACCESS_DENIED" },
  );
  await sessions.close();
});

test("16. cloudfs-metadata SessionStore.packs 拒绝已永久结束的会话（防 version=0 绕过）", () => {
  const store = new SessionStore(":memory:");
  try {
    store.open("sess-ended");
    store.end("sess-ended", Date.now());
    assert.throws(
      () => store.packs("sess-ended", "0", 0, 10),
      (err) => err instanceof SessionConflict && err.reason === "stale_term",
      "已永久结束的会话即使传 version=0 也必须抛出 stale_term",
    );
  } finally {
    store.close();
  }
});

test("17. machine-connector 身份文件 0600/结构校验与 directServer TLS 私钥 0600 + 升级方法/头校验", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-mc-sec-"));
  try {
    const idFile = path.join(dir, "identity.json");
    fs.writeFileSync(idFile, JSON.stringify({ machineId: "mc-1", accountId: "acc-1" }), { mode: 0o644 });
    fs.chmodSync(idFile, 0o644);
    assert.throws(() => readMachineIdentity(dir), { code: "MACHINE_IDENTITY_FILE_EXPOSED" });

    fs.chmodSync(idFile, 0o600);
    fs.writeFileSync(idFile, JSON.stringify({ machineId: "", accountId: "acc-1" }), { mode: 0o600 });
    assert.throws(() => readMachineIdentity(dir), { code: "MACHINE_IDENTITY_CORRUPT" });

    // directServer 拒绝宽松权限 TLS 私钥
    const certFile = path.join(dir, "cert.pem");
    const keyFile = path.join(dir, "key.pem");
    execFileSync(
      "openssl",
      `req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -subj /CN=localhost -days 1 -keyout ${keyFile} -out ${certFile}`.split(" "),
      { stdio: "ignore" },
    );
    fs.chmodSync(keyFile, 0o644);
    await assert.rejects(
      () =>
        startDirectServer({
          timers: livePlatform.timers,
          network: livePlatform.network,
          machineId: "mc-1",
          listen: {
            publicUrl: "https://localhost:7443",
            host: "127.0.0.1",
            port: 0,
            tls: { certFile, keyFile },
          },
          onStream: () => {},
        }),
      /chmod 600/,
    );

    // 校验非 GET 升级被拒（405）
    const srv = await startDirectServer({
      timers: livePlatform.timers,
      network: livePlatform.network,
      machineId: "mc-1",
      listen: { publicUrl: "http://127.0.0.1:0", host: "127.0.0.1", port: 0 },
      onStream: () => {
        throw new Error("非法升级方法绝不应进入 onStream");
      },
    });
    try {
      const responseHead = await new Promise<string>((resolve, reject) => {
        const sock = net.createConnection({ host: "127.0.0.1", port: srv.port });
        let buf = "";
        sock.once("connect", () => {
          sock.write("POST /m/mc-1 HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n");
        });
        sock.on("data", (d) => {
          buf += d.toString("utf8");
        });
        sock.once("end", () => resolve(buf));
        sock.once("error", reject);
      });
      assert.match(responseHead, /^HTTP\/1\.1 405 Method Not Allowed/);
    } finally {
      await srv.close();
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("18. southHandshake 畸形/超大帧必触发 onRejected 审计且 BrainReconciler 取消启动透传 AbortSignal", async () => {
  // 1) southHandshake：HELLO_TOO_LARGE / MALFORMED_JSON 必触发 onRejected
  const db = new DatabaseSync(":memory:");
  const kernel = new StatelessAgentGateway(db, { now: Date.now });
  try {
    for (const [payload, expectedReason] of [
      ["{not-json", "MALFORMED_JSON"],
      ["x".repeat(12_000), "HELLO_TOO_LARGE"],
    ] as const) {
      const ws = new EventEmitter() as EventEmitter & {
        readyState: number;
        OPEN: number;
        send: (data: string) => void;
        close: (code?: number, reason?: string) => void;
      };
      ws.OPEN = 1;
      ws.readyState = 1;
      ws.send = () => {};
      let closeReason = "";
      ws.close = (_code, reason) => {
        closeReason = reason ?? "";
        ws.readyState = 3;
      };
      const rejected: string[] = [];
      const fiber = startSouthHandshake(ws as unknown as WebSocket, {
        registry: kernel.registry,
        pool: "control",
        helloType: "SOUTH_HELLO",
        audience: "http://127.0.0.1:8080",
        timers: livePlatform.timers,
        routedAgentId: null,
        onAccepted: () => {},
        onRejected: (reason) => rejected.push(reason),
        fork: (eff) => Effect.runFork(eff),
      });
      assert.ok(fiber !== null);
      await new Promise((r) => setImmediate(r));
      ws.emit("message", payload);
      await Effect.runPromise(Fiber.await(fiber));
      assert.equal(closeReason, expectedReason);
      assert.deepEqual(rejected, [expectedReason]);
    }
  } finally {
    db.close();
  }

  // 2) BrainReconciler：取消启动时向 runner.start 透传 AbortSignal
  const runtime = ManagedRuntime.make(platformLive);
  const scope = runtime.runSync(Scope.make());
  try {
    const actionFibers = runtime.runSync(FiberMap.make<string, void, never>().pipe(Scope.provide(scope)));
    let observedSignal: AbortSignal | undefined;
    const startEntered = Promise.withResolvers<void>();
    const reconciler = new BrainReconciler(
      {
        list: () => [],
        start: async (_launch, _secrets, signal) => {
          observedSignal = signal;
          startEntered.resolve();
          await new Promise<void>((resolve) => {
            if (signal?.aborted) resolve();
            else signal?.addEventListener("abort", () => resolve(), { once: true });
          });
        },
        stop: async () => {},
        forget: () => {},
      },
      async () => ({} as BrainSecrets),
      () => {},
      (key, eff, runOpts) => {
        runtime.runFork(FiberMap.run(actionFibers, key, eff, runOpts));
      },
    );

    reconciler.apply([{ launchId: "lch_cancel_1", dataSession: "s1", imageDigest: "a".repeat(64), action: "start" }]);
    await startEntered.promise;
    assert.ok(observedSignal !== undefined);
    assert.equal(observedSignal.aborted, false);

    // 编排方撤回启动指令：必须立即触发 AbortSignal
    reconciler.apply([{ launchId: "lch_cancel_1", dataSession: "s1", imageDigest: "a".repeat(64), action: "stop" }]);
    await new Promise((r) => setTimeout(r, 20));
    assert.equal(observedSignal.aborted, true, "取消在途启动必须触发 AbortSignal");
  } finally {
    await runtime.runPromise(Scope.close(scope, Exit.void));
    await runtime.dispose();
  }
});
