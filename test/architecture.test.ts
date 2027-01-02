/**
 * 包边界门禁：依赖方向由各包的 `package.json` 声明，源码不得绕过它。
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as path from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

interface WorkspacePackage {
  readonly dir: string;
  readonly name: string;
  readonly declared: ReadonlySet<string>;
}

const readPackages = (group: "packages" | "apps"): WorkspacePackage[] =>
  fs.readdirSync(path.join(ROOT, group)).map((entry) => {
    const dir = path.join(ROOT, group, entry);
    const manifest = JSON.parse(fs.readFileSync(path.join(dir, "package.json"), "utf8")) as {
      name: string;
      dependencies?: Record<string, string>;
      devDependencies?: Record<string, string>;
    };
    return {
      dir,
      name: manifest.name,
      declared: new Set(
        Object.keys({ ...manifest.dependencies, ...manifest.devDependencies }),
      ),
    };
  });

const libraries = readPackages("packages");
const apps = readPackages("apps");

const sourceFiles = (dir: string): string[] =>
  fs
    .readdirSync(dir, { recursive: true, encoding: "utf8" })
    .filter((f) => f.endsWith(".ts") && !f.includes("node_modules"))
    .map((f) => path.join(dir, f));

const importsOf = (file: string): string[] =>
  [...fs.readFileSync(file, "utf8").matchAll(/^(?:import|export|\})[^"'\n]*?\bfrom\s+["']([^"']+)["']/gm)].map(
    (m) => m[1]!,
  );

test("每个包只导入自己声明的依赖，且不用相对路径越过包边界", () => {
  for (const pkg of [...libraries, ...apps]) {
    for (const file of sourceFiles(pkg.dir)) {
      for (const spec of importsOf(file)) {
        const where = `${path.relative(ROOT, file)} 导入 '${spec}'`;
        if (spec.startsWith(".")) {
          const target = path.resolve(path.dirname(file), spec);
          assert.ok(target.startsWith(pkg.dir + path.sep), `${where}：越过了包边界`);
        } else if (!spec.startsWith("node:")) {
          const parts = spec.split("/");
          const name = spec.startsWith("@") ? parts.slice(0, 2).join("/") : parts[0]!;
          assert.ok(pkg.declared.has(name), `${where}：未在 package.json 声明`);
        }
      }
    }
  }
});

test("库不依赖应用，契约包没有任何依赖", () => {
  const appNames = apps.map((app) => app.name);
  for (const lib of libraries) {
    for (const app of appNames) {
      assert.ok(!lib.declared.has(app), `${lib.name} 不得依赖应用 ${app}`);
    }
  }
  const contracts = libraries.find((lib) => lib.name === "@starlink/gateway-contracts");
  assert.ok(contracts);
  assert.equal(contracts.declared.size, 0);
});

/** 真正接触操作系统的地方。全 mock 的世界用替身整个换掉它们，所以里面可以直接用系统的时钟与进程。 */
const OS_BOUNDARY = [
  /^packages\/platform\//, // 唯一的实现
  /^packages\/gateway-testkit\//, // 测试用的子进程与替身
  /^apps\/simulation\//, // 以上各项的替身
  /^apps\/[^/]+\/bin\.ts$/,
  /^apps\/vmia-node\/(brainHost|cgroup|firewall)\.ts$/, // 实现 `BrainRunner`
  /^apps\/machine-connector\/execServer\.ts$/, // `executor` 的默认实现
  /^packages\/agent-host-runtime\/realAcpProvider\.ts$/, // `customProvider` 的一种
];
const DIRECT_ACCESS: readonly (readonly [RegExp, string])[] = [
  [/\bDate\.now\b|\bnew Date\(\)|\bperformance\.now\b/, "timers.now / timers.monotonic 或 Effect Clock"],
  [/\bset(Timeout|Interval)\(|timers\/promises|AbortSignal\.timeout/, "timers 或 Effect.sleep"],
  [/\.setIssuedAt\(\)|\.setExpirationTime\(["'`]/, "用 Clock 的时间签发"],
  [/\bMath\.random\b/, "platform.random"],
  [/(?<![.\w])fetch\(|(?<!network)\.listen\(/, "network"],
  [/\bnew WebSocket\((?![^;]*\bagent: network\.agent\b)/, "带上 network.agent"],
  [/node:child_process|ManagedRuntime\.make\(Layer\.empty\)/, "platform 提供的服务"],
];

test("时间、随机数、网络与子进程只经 @starlink/platform 取得", () => {
  for (const pkg of [...libraries, ...apps]) {
    for (const file of sourceFiles(pkg.dir)) {
      const name = path.relative(ROOT, file);
      if (OS_BOUNDARY.some((pattern) => pattern.test(name))) continue;
      const code = fs.readFileSync(file, "utf8").replace(/\/\*[\s\S]*?\*\/|^\s*\/\/.*$/gm, "");
      for (const [pattern, instead] of DIRECT_ACCESS) {
        assert.doesNotMatch(code, pattern, `${name} 应改用：${instead}`);
      }
    }
  }
});

/** 面向未来 QuickJS 等非 Node 宿主：契约包与客户端核心不得直接接触 Node.js 专属 API。 */
const CLIENT_NODE_ADAPTERS = new Set([
  "packages/gateway-client-runtime/node.ts",
  "packages/gateway-client-runtime/index.ts",
]);
const NON_PORTABLE_GLOBALS: readonly (readonly [RegExp, string])[] = [
  [/\bBuffer\b/, "纯 JS UTF-8 / Uint8Array（见 @starlink/gateway-contracts）"],
  [/\bprocess\b/, "宿主注入的配置或 Service"],
  [/\bText(Encoder|Decoder)\b/, "纯 JS UTF-8（QuickJS 默认不提供 TextEncoder）"],
];

test("契约包与客户端核心零 Node.js 依赖（面向 QuickJS / 原生宿主）", () => {
  const checked = libraries.filter(
    (lib) =>
      lib.name === "@starlink/gateway-contracts" || lib.name === "@starlink/gateway-client-runtime",
  );
  assert.equal(checked.length, 2);
  for (const pkg of checked) {
    for (const file of sourceFiles(pkg.dir)) {
      const name = path.relative(ROOT, file);
      if (CLIENT_NODE_ADAPTERS.has(name)) continue;
      for (const spec of importsOf(file)) {
        assert.ok(!spec.startsWith("node:"), `${name} 不得导入 Node 内置模块 '${spec}'`);
        assert.notEqual(spec, "ws", `${name} 不得直接导入 'ws'，应经 ClientWebSocket Service`);
        assert.ok(
          spec !== "@starlink/platform" && !spec.startsWith("@effect/platform-node"),
          `${name} 不得直接导入 '${spec}'，应经客户端宿主 Effect Service`,
        );
      }
      const code = fs.readFileSync(file, "utf8").replace(/\/\*[\s\S]*?\*\/|^\s*\/\/.*$/gm, "");
      for (const [pattern, instead] of NON_PORTABLE_GLOBALS) {
        assert.doesNotMatch(code, pattern, `${name} 应改用：${instead}`);
      }
    }
  }
});

/** 所有 WebSocket / 隧道 / HTTP 网络边界必须经 effect/Schema 严格解码，禁止裸 `JSON.parse(...) as Frame`。 */
const NETWORK_BOUNDARY_FILES = [
  "apps/agent-gateway/index.ts",
  "apps/agent-gateway/agentHttpApi.ts",
  "apps/agent-gateway/southHandshake.ts",
  "apps/agent-orchestrator/index.ts",
  "apps/cloudfs-metadata/index.ts",
  "apps/machine-connector/index.ts",
  "packages/agent-host-runtime/index.ts",
  "packages/agent-host-runtime/cloudHost.ts",
  "packages/gateway-client-runtime/driver.ts",
  "packages/machine-link/engineEndpoint.ts",
  "packages/tunnel-forward/webSocketTunnel.ts",
];

test("全网络边界禁止裸 JSON.parse，必须走 effect/Schema 严格解码器", () => {
  for (const rel of NETWORK_BOUNDARY_FILES) {
    const code = fs
      .readFileSync(path.join(ROOT, rel), "utf8")
      .replace(/\/\*[\s\S]*?\*\/|^\s*\/\/.*$/gm, "");
    assert.doesNotMatch(
      code,
      /\bJSON\.parse\s*\(/,
      `${rel} 不得直接调用裸 JSON.parse，应使用 @starlink/platform/wireSchemas 或 ./wireSchemas.ts 的 Schema 解码器`,
    );
  }
});

/** 已迁入 Effect 结构化并发的协议状态机：禁止回退到散落关闭标志位与手工定时器取消补丁。 */
const STRUCTURED_CONCURRENCY_FILES: readonly {
  readonly file: string;
  readonly mustContain: readonly RegExp[];
  readonly mustNotContain: readonly (readonly [RegExp, string])[];
}[] = [
  {
    file: "apps/agent-gateway/southHandshake.ts",
    mustContain: [/Effect\.scoped/, /Effect\.acquireRelease/, /Queue\.bounded/, /Effect\.timeoutOption/],
    mustNotContain: [
      [/\bcancelTimeout\b/, "用 Effect.timeoutOption 替代手工 cancelTimeout"],
      [/\brejectEarlyFrame\b/, "用 Scope 内早到帧纤程替代手工 ws.off 补丁"],
      [/\bQueue\.unbounded\b/, "握手队列必须使用有界 Queue.bounded 防止异步验签期间洪泛堆积"],
    ],
  },
  {
    file: "apps/machine-connector/index.ts",
    mustContain: [/Effect\.scoped/, /Effect\.acquireRelease/, /FiberHandle\.make/, /Queue\.unbounded/],
    mustNotContain: [
      [/\blet\s+closing\s*=/, "用 Scope.close 替代可变 closing 标志位"],
      [/\bcancel(Reconnect|Timeout|Stable)\b/, "用 Effect.sleep/timeoutOption/forkScoped 替代手工取消函数"],
    ],
  },
  {
    file: "packages/agent-host-runtime/index.ts",
    mustContain: [/Effect\.scoped/, /Effect\.acquireRelease/, /FiberHandle\.make/, /Queue\.unbounded/],
    mustNotContain: [
      [/\blet\s+stopping\s*=/, "用 Deferred shutdownSignal + Scope.close 替代可变 stopping 标志位"],
      [/\bcancelTimeout\b/, "用 Effect.timeoutOption 替代手工 cancelTimeout"],
      [/\binFlightDataDial\b/, "用 dataDialLock Semaphore 替代手工 Promise 缓存"],
    ],
  },
  {
    file: "packages/agent-host-runtime/cloudHost.ts",
    mustContain: [/Effect\.scoped/, /Effect\.acquireRelease/, /ManagedRuntime\.make/, /Deferred\.makeUnsafe/],
    mustNotContain: [
      [/\blet\s+closing\s*=/, "用 Deferred shutdownSignal + Scope.close 替代可变 closing 标志位"],
      [/\blet\s+wake\s*=/, "用 Effect.raceFirst + Deferred 替代手工 wake 回调"],
    ],
  },
  {
    file: "packages/agent-host-runtime/t3EffectAcpProvider.ts",
    mustContain: [/FiberHandle\.make/, /FiberSet\.make/, /connectionLock/],
    mustNotContain: [
      [/\bconnectInFlight\b/, "用 connectionLock Semaphore 串行化建连，禁止手工 Promise 缓存"],
    ],
  },
  {
    file: "packages/tunnel-forward/webSocketTunnel.ts",
    mustContain: [/Effect\.acquireRelease/, /releaseResources/, /detachSocketListener/],
    mustNotContain: [
      [/\bstopTicking\b/, "用集中清理表与 openWebSocketTunnelScoped (Effect.acquireRelease) 托管心跳定时器与 socket 监听器"],
    ],
  },
  {
    file: "packages/tunnel-forward/localEndpoint.ts",
    mustContain: [/Effect\.scoped/, /Effect\.acquireRelease/, /Deferred\.make/, /Effect\.raceFirst/],
    mustNotContain: [
      [/\blet\s+responded\s*=/, "用一次性 Deferred 替代可变 responded 标志位"],
    ],
  },
  {
    file: "apps/machine-connector/execServer.ts",
    mustContain: [/Effect\.scoped/, /Effect\.acquireRelease/, /Effect\.timeoutOption/],
    mustNotContain: [
      [/\bsetTimeout\s*\(/, "用 Effect.timeoutOption / Effect.sleep 替代手工 setTimeout"],
    ],
  },
  {
    file: "apps/machine-connector/directServer.ts",
    mustContain: [/Effect\.acquireRelease/, /FiberHandle\.make/, /Scope\.close/],
    mustNotContain: [
      [/\bcancelDeadline\b/, "用 FiberHandle 替代手工 cancelDeadline"],
      [/\bstopReloading\b/, "用 serverScope 内常驻纤程替代手工 stopReloading"],
    ],
  },
  {
    file: "packages/machine-link/engineEndpoint.ts",
    mustContain: [/Effect\.scoped/, /Effect\.acquireRelease/, /FiberSet\.make/, /Effect\.forkScoped/, /ManagedRuntime\.make/],
    mustNotContain: [
      [/\bcancelTimeout\b/, "用 forkScoped 结构化超时纤程替代手工 cancelTimeout"],
      [/\bnew\s+AbortController\b/, "用 Effect 结构化并发中断替代手工 AbortController"],
    ],
  },
  {
    file: "apps/agent-gateway/agentHttpApi.ts",
    mustContain: [/HttpRouter\.Route/, /readEffectJsonBody/, /Effect\.catchTags/, /Deferred\.await/, /PubSub\.subscribe/],
    mustNotContain: [
      [/\bnew\s+AbortController\b/, "用 Deferred.await(stopping) 替代手工 AbortController"],
      [/\bSchema\.Unknown\b/, "HTTP API 边界禁止 Schema.Unknown"],
      [/\basync\s+(function|\()/, "HTTP 路由处理器必须纯 Effect.gen，禁止 async 函数"],
    ],
  },
  {
    file: "apps/cloudfs-metadata/index.ts",
    mustContain: [
      /Effect\.acquireRelease/,
      /ManagedRuntime\.make/,
      /HttpRouter\.make/,
      /acquireEffectHttpServer/,
      /catchDomainErrorsToHttp/,
      /makeSecret/,
      /Scope\.close/,
    ],
    mustNotContain: [
      [/\bJSON\.parse\s*\(/, "用 safeParseJsonText + effect/Schema 替代裸 JSON.parse"],
      [/\bhttp\.createServer\s*\(/, "用 @starlink/platform/effectHttp 的 acquireEffectHttpServer 替代裸 http.createServer"],
    ],
  },
  {
    file: "apps/agent-orchestrator/index.ts",
    mustContain: [
      /HttpRouter\.make/,
      /acquireEffectHttpServer/,
      /Effect\.catchTags/,
      /retryWithSchedule/,
      /repeatWithSchedule/,
      /TxRef\.make/,
      /RcMap\.make/,
      /makeSecret/,
    ],
    mustNotContain: [
      [/\bhttp\.createServer\s*\(/, "用 @starlink/platform/effectHttp 的 acquireEffectHttpServer 替代裸 http.createServer"],
      [/\bmakeBackoffStepper\b/, "用声明式 Effect.retry (retryWithSchedule) 替代手写退避步进器"],
    ],
  },
  {
    file: "apps/agent-gateway/index.ts",
    mustContain: [
      /Effect\.scoped/,
      /Effect\.acquireRelease/,
      /FiberHandle\.make/,
      /FiberMap\.make/,
      /PartitionedSemaphore\.makeUnsafe/,
      /TxHashMap\.make/,
      /HttpRouter\.make/,
      /acquireEffectHttpServer/,
      /registerAgentHttpRoutes/,
      /serverScope/,
    ],
    mustNotContain: [
      [/\bcancelDrainCutoff\b/, "用 drainCutoffFiber (FiberHandle) 替代手工 cancelDrainCutoff"],
      [/\bstopRechecking\b/, "用 serverScope 内常驻纤程替代手工 stopRechecking"],
      [/\bstopHeartbeat\b/, "用 FiberMap 替代手工 stopHeartbeat"],
      [/\bcancelExpiry\b/, "用 expiryFiber (FiberHandle) 替代手工 cancelExpiry"],
      [/\bnew\s+AbortController\b/, "用 stoppingDeferred (Deferred) 替代手工 AbortController"],
      [/\bhttp\.createServer\s*\(/, "用 @starlink/platform/effectHttp 的 acquireEffectHttpServer 替代裸 http.createServer"],
    ],
  },
  {
    file: "apps/vmia-node/nodeAgent.ts",
    mustContain: [/FiberMap\.make/, /TxRef\.make/, /retryWithSchedule/, /makeSecret/],
    mustNotContain: [],
  },
  {
    file: "packages/tunnel-forward/outputRelay.ts",
    mustContain: [/Stream\.fromQueue/, /Stream\.takeWhile/, /Stream\.runForEach/],
    mustNotContain: [],
  },
  {
    file: "packages/access-tokens/index.ts",
    mustContain: [/Cache\.make/, /Cache\.get/, /Cache\.invalidate/, /redirect:\s*"error"/],
    mustNotContain: [
      [/\bpendingOptions\b/, "禁止共享可变闭包 pendingOptions，防止并发 JWKS 拉取跨请求串号"],
    ],
  },
];

test("已迁移状态机必须保持 Effect 结构化并发，禁止回退到手写回调标志位", () => {
  for (const rule of STRUCTURED_CONCURRENCY_FILES) {
    const code = fs
      .readFileSync(path.join(ROOT, rule.file), "utf8")
      .replace(/\/\*[\s\S]*?\*\/|^\s*\/\/.*$/gm, "");
    for (const req of rule.mustContain) {
      assert.match(code, req, `${rule.file} 缺少结构化并发原语 ${req}`);
    }
    for (const [banned, reason] of rule.mustNotContain) {
      assert.doesNotMatch(code, banned, `${rule.file} 不得回退：${reason}`);
    }
  }
});

test("HTTP 服务端边界禁止裸调 new URL(req.url)、禁止裸拼原始 HTTP/1.1 响应头，且北向 RPC 禁止 Schema.Unknown 后门", () => {
  const httpServerFiles = [
    "apps/agent-gateway/index.ts",
    "apps/agent-gateway/agentHttpApi.ts",
    "apps/agent-orchestrator/index.ts",
    "apps/cloudfs-metadata/index.ts",
  ];
  for (const rel of httpServerFiles) {
    const code = fs
      .readFileSync(path.join(ROOT, rel), "utf8")
      .replace(/\/\*[\s\S]*?\*\/|^\s*\/\/.*$/gm, "");
    assert.doesNotMatch(
      code,
      /\bnew\s+URL\s*\(\s*req\.url\b/,
      `${rel} 禁止裸调 new URL(req.url)，应统一使用 @starlink/platform/httpSecurity 的 parseRequestUrl`,
    );
  }

  const rawSocketHttpFiles = [
    "apps/agent-gateway/index.ts",
    "apps/agent-gateway/tunnelRelay.ts",
    "apps/machine-connector/directServer.ts",
    "packages/machine-link/engineEndpoint.ts",
  ];
  for (const rel of rawSocketHttpFiles) {
    const code = fs
      .readFileSync(path.join(ROOT, rel), "utf8")
      .replace(/\/\*[\s\S]*?\*\/|^\s*\/\/.*$/gm, "");
    assert.doesNotMatch(
      code,
      /["'`]HTTP\/1\.1\s+/,
      `${rel} 禁止手工拼接原始 HTTP/1.1 响应头，应统一使用 @starlink/platform/httpSecurity 的 formatRawHttpResponseHead`,
    );
  }

  const wireSchemas = fs.readFileSync(
    path.join(ROOT, "packages/platform/wireSchemas.ts"),
    "utf8",
  );
  const rpcSectionStart = wireSchemas.indexOf("export const NorthboundRpcEnvelopeSchema");
  const rpcSectionEnd = wireSchemas.indexOf("export function decodeNorthboundRpcRequest");
  assert.ok(rpcSectionStart !== -1 && rpcSectionEnd > rpcSectionStart);
  const rpcSection = wireSchemas.slice(rpcSectionStart, rpcSectionEnd);
  assert.doesNotMatch(
    rpcSection,
    /params\s*:\s*Schema\.optionalKey\(\s*Schema\.Unknown\s*\)/,
    "NorthboundRpcEnvelopeSchema 禁止放任 params: Schema.Unknown，必须按方法逐一强校验",
  );
});

test("TypeScript AST 静态分析门禁：永久禁止引入裸 http.createServer / new Promise / 手写退避 / 凭据直出遥测 / async 回退", async () => {
  const { runEffectAstLint } = await import("../scripts/effect-ast-lint.ts");
  const report = runEffectAstLint(ROOT);
  assert.ok(report.metrics.filesScanned >= 135, "应扫描全仓全部 apps/ 与 packages/ 源文件");
  assert.equal(
    report.violations.length,
    0,
    `AST 静态分析发现违规：\n${report.violations.map((v) => `  [${v.rule}] ${v.file}:${v.line} ${v.message}`).join("\n")}`,
  );
});


