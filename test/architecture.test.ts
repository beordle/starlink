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

/** 所有 WebSocket / 隧道网络边界必须经 effect/Schema 严格解码，禁止裸 `JSON.parse(...) as Frame`。 */
const NETWORK_BOUNDARY_FILES = [
  "apps/agent-gateway/index.ts",
  "apps/agent-gateway/southHandshake.ts",
  "apps/machine-connector/index.ts",
  "packages/agent-host-runtime/index.ts",
  "packages/gateway-client-runtime/driver.ts",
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
