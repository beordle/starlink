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
import * as net from "node:net";
import { test } from "node:test";

import * as Cache from "effect/Cache";
import * as Config from "effect/Config";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FiberMap from "effect/FiberMap";
import * as Option from "effect/Option";
import * as PartitionedSemaphore from "effect/PartitionedSemaphore";
import * as Redacted from "effect/Redacted";
import * as Schedule from "effect/Schedule";
import * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";
import * as TxHashMap from "effect/TxHashMap";

import { platformLive } from "@starlink/platform";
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

test("6. @starlink/platform/effectHttp：HttpRouter + catchTags 穷举错误映射 + 客户端断连自动中断在途纤程", async () => {
  let handlerInterrupted = false;
  const started = Deferred.makeUnsafe<void>();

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
      }),
    ).pipe(
      Effect.provide(platformLive),
      Effect.provide(makeStarlinkLoggerLayer({ mode: "silent" })),
    ),
  );
});

test("7. AST 静态分析器负例自检：确认 8 类反模式全部被编译器 AST 精准拦截（且注释不误报）", () => {
  const cases: readonly { readonly name: string; readonly file: string; readonly code: string; readonly rule: string }[] = [
    {
      name: "裸 http.createServer",
      file: "apps/cloudfs-metadata/index.ts",
      code: `import * as http from "node:http"; http.createServer(() => {});`,
      rule: "NO_RAW_HTTP_CREATE_SERVER",
    },
    {
      name: "已迁移模块新增 new Promise",
      file: "apps/agent-orchestrator/index.ts",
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
      name: "网络边界裸调 JSON.parse",
      file: "apps/agent-gateway/index.ts",
      code: `const f = JSON.parse(raw);`,
      rule: "NO_RAW_JSON_PARSE",
    },
  ];

  for (const c of cases) {
    const res = analyzeEffectAstSource(c.code, c.file);
    assert.ok(
      res.violations.some((v) => v.rule === c.rule),
      `AST 静态分析器必须拦截反例「${c.name}」(${c.rule})，实际：${JSON.stringify(res.violations)}`,
    );
  }

  // 注释中提到禁止词绝不误报
  const commentOnly = analyzeEffectAstSource(
    `// 禁止 http.createServer / new Promise / JSON.parse / 2 ** n / Effect.log(metricsToken)\nexport const ok = 1;`,
    "apps/agent-gateway/index.ts",
  );
  assert.equal(commentOnly.violations.length, 0, "注释文本绝不得误报");
});
