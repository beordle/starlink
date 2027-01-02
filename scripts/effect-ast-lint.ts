#!/usr/bin/env node
/**
 * Starlink Effect v4 编译器级 TypeScript AST 静态分析门禁。
 *
 * 直接使用 `typescript` 编译器 AST（`ts.createSourceFile`）遍历全仓 `apps/` 与 `packages/`，
 * 不受注释、字符串字面量或换行排版干扰，且识别解构导入、别名赋值与方括号属性访问
 * （例如 `import { createServer } from "node:http"`、`import { runPromise } from "effect/Effect"`、
 * `Effect["runPromise"](...)`），从静态分析层永久禁止回退引入以下反模式：
 *
 * 1. `NO_RAW_HTTP_CREATE_SERVER`：核心 HTTP 服务禁止裸调 `http.createServer`，必须走 `@starlink/platform/effectHttp`；
 * 2. `NO_RAW_NEW_PROMISE`：已迁入 Effect 的模块禁止新增 `new Promise(...)`，全仓锁死棘轮上限；
 * 3. `NO_STRAY_EFFECT_RUN`：纯 Effect 平台模块与已迁服务内禁止零散调用 `Effect.runPromise/Sync/Fork`，全仓锁死棘轮上限；
 * 4. `NO_MANUAL_BACKOFF_LOOP`：全仓禁止在循环体内手写 `2 ** ...` 或 `Math.pow(2, ...)` 退避，必须用 `Schedule` + `Effect.retry`/`Effect.repeat`；
 * 5. `NO_RAW_SECRET_TELEMETRY`：全仓禁止把敏感凭据标识符直接传入日志、`withSpan`、`annotateLogs` 或 `JSON.stringify`；
 * 6. `NO_RAW_URL_ON_REQ`：HTTP 服务端禁止裸调 `new URL(req.url, ...)`，必须走 `parseRequestUrl`；
 * 7. `NO_RAW_HTTP11_HEAD`：原始 socket 服务禁止手工拼接 `"HTTP/1.1 "` 响应头，必须走 `formatRawHttpResponseHead`；
 * 8. `NO_RAW_JSON_PARSE`：全网络边界禁止裸调 `JSON.parse(...)`，必须走 `effect/Schema` 严格解码器；
 * 9. `NO_NEW_RAW_ASYNC_RATCHET`：全仓 `async` 逃逸函数/箭头数量不得突破基线棘轮上限，防止新代码回退到裸 Promise/async；
 * 10. `NO_SCHEMA_UNKNOWN_AT_API_BOUNDARY`：HTTP API 边界与北向 RPC 禁止使用 `Schema.Unknown` 后门；
 * 11. `NO_UNSAFE_FETCH_REDIRECT`：生产级外联 `fetch` 调用必须显式传 `redirect: "error"` 阻断 302 令牌泄露/SSRF；
 * 12. `NO_RAW_TIMER_OUTSIDE_PLATFORM`：OS 边界外禁止直接调用 `setTimeout`/`setInterval`（含 `globalThis` 与解构别名）；
 * 13. `NO_TYPE_ESCAPE_HATCH`：全仓禁止 `as any`、`@ts-ignore`、`@ts-expect-error` 绕过品牌类型与 `Redacted` 隔离；
 * 14. `NO_UNBOUNDED_FETCH_BODY`：生产外联 HTTP 客户端禁止裸调 `.json()`/`.text()`/`.arrayBuffer()`/`.bytes()`/`.blob()`，必须走 `readBoundedFetchJson`/`readBoundedFetchText`；
 * 15. `NO_MODULE_LEVEL_MANAGED_RUNTIME`：禁止在模块顶层创建永不 `dispose()` 的 `ManagedRuntime.make(...)`。
 *
 * 可直接运行：`npm run lint:effect`；同时也由 `test/architecture.test.ts` 在每次测试与 CI 中强制执行。
 */
import * as fs from "node:fs";
import * as path from "node:path";
import { fileURLToPath } from "node:url";
import ts from "typescript";

export type AstLintRuleId =
  | "NO_RAW_HTTP_CREATE_SERVER"
  | "NO_RAW_NEW_PROMISE"
  | "NO_STRAY_EFFECT_RUN"
  | "NO_MANUAL_BACKOFF_LOOP"
  | "NO_RAW_SECRET_TELEMETRY"
  | "NO_RAW_URL_ON_REQ"
  | "NO_RAW_HTTP11_HEAD"
  | "NO_RAW_JSON_PARSE"
  | "NO_NEW_RAW_ASYNC_RATCHET"
  | "NO_SCHEMA_UNKNOWN_AT_API_BOUNDARY"
  | "NO_UNSAFE_FETCH_REDIRECT"
  | "NO_RAW_TIMER_OUTSIDE_PLATFORM"
  | "NO_TYPE_ESCAPE_HATCH"
  | "NO_UNBOUNDED_FETCH_BODY"
  | "NO_MODULE_LEVEL_MANAGED_RUNTIME";

export interface AstLintViolation {
  readonly rule: AstLintRuleId;
  readonly file: string;
  readonly line: number;
  readonly message: string;
}

export interface AstLintMetrics {
  readonly filesScanned: number;
  readonly totalNewPromise: number;
  readonly totalEffectRun: number;
  readonly totalAsync: number;
  readonly totalHttpCreateServer: number;
}

export interface AstLintReport {
  readonly violations: readonly AstLintViolation[];
  readonly metrics: AstLintMetrics;
}

/** 禁止再裸写 `http.createServer` 的核心对外 HTTP 服务文件。 */
export const EFFECT_HTTP_SERVICE_FILES = new Set([
  "apps/agent-gateway/index.ts",
  "apps/agent-gateway/agentHttpApi.ts",
  "apps/agent-orchestrator/index.ts",
  "apps/cloudfs-metadata/index.ts",
]);

/** 零 `new Promise(...)` 容忍的已迁移 Effect 原生模块。 */
export const ZERO_NEW_PROMISE_FILES = new Set([
  "apps/agent-gateway/index.ts",
  "apps/agent-gateway/agentHttpApi.ts",
  "apps/agent-gateway/southHandshake.ts",
  "apps/agent-gateway/tunnelRelay.ts",
  "apps/agent-orchestrator/index.ts",
  "apps/cloudfs-metadata/index.ts",
  "apps/machine-connector/index.ts",
  "apps/machine-connector/directServer.ts",
  "apps/machine-connector/execServer.ts",
  "apps/vmia-node/nodeAgent.ts",
  "packages/access-tokens/index.ts",
  "packages/agent-host-runtime/index.ts",
  "packages/agent-host-runtime/cloudHost.ts",
  "packages/agent-host-runtime/realAcpProvider.ts",
  "packages/agent-host-runtime/t3EffectAcpProvider.ts",
  "packages/gateway-client-runtime/core.ts",
  "packages/gateway-client-runtime/driver.ts",
  "packages/machine-link/engineEndpoint.ts",
  "packages/platform/config.ts",
  "packages/platform/domainErrors.ts",
  "packages/platform/effectHttp.ts",
  "packages/platform/httpSecurity.ts",
  "packages/platform/observability.ts",
  "packages/platform/schedules.ts",
  "packages/platform/secrets.ts",
  "packages/tunnel-forward/localEndpoint.ts",
  "packages/tunnel-forward/outputRelay.ts",
  "packages/tunnel-forward/webSocketTunnel.ts",
]);

/** 禁止零散 `Effect.runPromise/Sync/Fork` 逃逸的纯 Effect 平台与业务模块。 */
export const ZERO_EFFECT_RUN_FILES = new Set([
  "apps/agent-gateway/index.ts",
  "apps/agent-gateway/agentHttpApi.ts",
  "apps/agent-gateway/southHandshake.ts",
  "apps/agent-gateway/tunnelRelay.ts",
  "apps/agent-orchestrator/index.ts",
  "apps/cloudfs-metadata/index.ts",
  "apps/machine-connector/index.ts",
  "apps/machine-connector/directServer.ts",
  "apps/machine-connector/execServer.ts",
  "apps/vmia-node/nodeAgent.ts",
  "packages/access-tokens/index.ts",
  "packages/agent-host-runtime/index.ts",
  "packages/agent-host-runtime/cloudHost.ts",
  "packages/agent-host-runtime/t3EffectAcpProvider.ts",
  "packages/gateway-client-runtime/core.ts",
  "packages/gateway-client-runtime/driver.ts",
  "packages/machine-link/engineEndpoint.ts",
  "packages/platform/config.ts",
  "packages/platform/domainErrors.ts",
  "packages/platform/effectHttp.ts",
  "packages/platform/httpSecurity.ts",
  "packages/platform/observability.ts",
  "packages/platform/schedules.ts",
  "packages/platform/secrets.ts",
  "packages/tunnel-forward/localEndpoint.ts",
  "packages/tunnel-forward/outputRelay.ts",
  "packages/tunnel-forward/webSocketTunnel.ts",
]);

/** 禁止裸 `JSON.parse(...)` 的全网络边界文件。 */
export const NETWORK_BOUNDARY_FILES = new Set([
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
]);

/** 禁止裸拼接原始 `HTTP/1.1 ` 响应头的原始 socket 服务文件。 */
export const RAW_SOCKET_HTTP_FILES = new Set([
  "apps/agent-gateway/index.ts",
  "apps/agent-gateway/tunnelRelay.ts",
  "apps/machine-connector/directServer.ts",
  "packages/machine-link/engineEndpoint.ts",
]);

/** 允许直接接触系统定时器的 OS 边界文件（与 `test/architecture.test.ts` 对齐）。 */
const OS_TIMER_BOUNDARY_PATTERNS: readonly RegExp[] = [
  /^packages\/platform\//,
  /^packages\/gateway-testkit\//,
  /^apps\/simulation\//,
  /^apps\/[^/]+\/bin\.ts$/,
  /^apps\/vmia-node\/(brainHost|cgroup|firewall)\.ts$/,
  /^apps\/machine-connector\/execServer\.ts$/,
  /^packages\/agent-host-runtime\/realAcpProvider\.ts$/,
];

/** 禁止在对外 HTTP API 校验中出现 `Schema.Unknown`/`Schema.Any`/`Schema.Object` 后门的文件。 */
export const API_SCHEMA_BOUNDARY_FILES = new Set([
  "apps/agent-gateway/agentHttpApi.ts",
  "apps/agent-orchestrator/index.ts",
]);

/** 生产外联 HTTP `fetch` 必须显式传入 `redirect: "error"` 且禁止无界读体的文件。 */
export const STRICT_FETCH_REDIRECT_FILES = new Set([
  "packages/access-tokens/index.ts",
  "packages/platform/requestJson.ts",
  "packages/device-identity/gatewayHttp.ts",
  "apps/agent-orchestrator/brainData.ts",
  "packages/gateway-client-runtime/node.ts",
]);

/** 全仓棘轮上限：只允许随后续重构继续下降，绝不允许回涨。 */
export const AST_RATCHET_CAPS = {
  maxNewPromise: 19,
  maxEffectRun: 11,
  maxAsync: 130,
  maxHttpCreateServer: 7,
} as const;

const RAW_SECRET_IDENTIFIERS = new Set([
  "metricsToken",
  "cloudfsSecret",
  "nodeSecret",
  "metadataSecret",
  "privateKeyPem",
  "secretAccessKey",
  "rawNodeSecret",
  "rawMetadataSecret",
  "secretRaw",
  "launchGrant",
  "password",
  "accessToken",
  "nodeToken",
  "authorization",
  "storageCredentials",
  "engineEnv",
  "clientSecret",
  "bearerToken",
  "signingKey",
  "refreshToken",
  "machineTicket",
  "rawSecret",
  "rawToken",
]);

const TELEMETRY_SINKS = new Set([
  "Effect.log",
  "Effect.logInfo",
  "Effect.logWarning",
  "Effect.logError",
  "Effect.logDebug",
  "Effect.logFatal",
  "Effect.logTrace",
  "Effect.annotateLogs",
  "Effect.annotateLogsScoped",
  "Effect.annotateCurrentSpan",
  "Effect.withSpan",
  "JSON.stringify",
  "console.log",
  "console.info",
  "console.warn",
  "console.error",
  "console.debug",
]);

const EFFECT_RUN_METHOD_RE = /^run(?:Promise|Sync|Fork|Callback)/;
const HTTP_MODULES = new Set(["node:http", "http", "node:https", "https"]);
const EFFECT_MODULES = new Set(["effect/Effect", "effect"]);
const SCHEMA_MODULES = new Set(["effect/Schema", "effect"]);
const MANAGED_RUNTIME_MODULES = new Set(["effect/ManagedRuntime", "effect"]);
const TIMER_MODULES = new Set(["node:timers", "timers", "node:timers/promises", "timers/promises"]);
const GLOBAL_CONTAINERS = new Set(["globalThis", "window", "self", "global"]);
const UNSAFE_SCHEMA_PROPS = new Set(["Unknown", "Any", "Object"]);
const RAW_TIMER_NAMES = new Set(["setTimeout", "setInterval"]);
const UNBOUNDED_FETCH_BODY_METHODS = new Set(["json", "text", "arrayBuffer", "bytes", "blob"]);

function isInsideFunctionLike(node: ts.Node): boolean {
  let cur: ts.Node | undefined = node.parent;
  while (cur) {
    if (
      ts.isFunctionDeclaration(cur) ||
      ts.isFunctionExpression(cur) ||
      ts.isArrowFunction(cur) ||
      ts.isMethodDeclaration(cur) ||
      ts.isConstructorDeclaration(cur) ||
      ts.isGetAccessorDeclaration(cur) ||
      ts.isSetAccessorDeclaration(cur)
    ) {
      return true;
    }
    cur = cur.parent;
  }
  return false;
}

function lineOf(sourceFile: ts.SourceFile, node: ts.Node): number {
  return sourceFile.getLineAndCharacterOfPosition(node.getStart(sourceFile)).line + 1;
}

function unwrapParens(expr: ts.Expression): ts.Expression {
  let cur = expr;
  while (ts.isParenthesizedExpression(cur)) cur = cur.expression;
  return cur;
}

function getStaticMemberAccess(
  expr: ts.Expression,
  sourceFile: ts.SourceFile,
): { readonly object: string; readonly property: string } | null {
  const target = unwrapParens(expr);
  if (ts.isPropertyAccessExpression(target)) {
    return { object: unwrapParens(target.expression).getText(sourceFile), property: target.name.text };
  }
  if (
    ts.isElementAccessExpression(target) &&
    (ts.isStringLiteral(target.argumentExpression) ||
      ts.isNoSubstitutionTemplateLiteral(target.argumentExpression))
  ) {
    return {
      object: unwrapParens(target.expression).getText(sourceFile),
      property: target.argumentExpression.text,
    };
  }
  return null;
}

function getCalleeName(expr: ts.Expression, sourceFile: ts.SourceFile): string {
  const target = unwrapParens(expr);
  if (ts.isIdentifier(target)) return target.text;
  const member = getStaticMemberAccess(target, sourceFile);
  if (member) return `${member.object}.${member.property}`;
  return "";
}

function isInsideLoop(node: ts.Node): boolean {
  let cur: ts.Node | undefined = node.parent;
  while (cur) {
    if (
      ts.isWhileStatement(cur) ||
      ts.isDoStatement(cur) ||
      ts.isForStatement(cur) ||
      ts.isForInStatement(cur) ||
      ts.isForOfStatement(cur)
    ) {
      return true;
    }
    cur = cur.parent;
  }
  return false;
}

function containsRawSecretIdentifier(node: ts.Node): string | null {
  let found: string | null = null;
  const walk = (n: ts.Node): void => {
    if (found !== null) return;
    // 属性键名不算值外泄（如 `{ metricsToken: "<redacted>" }` 只检查值侧）
    if (ts.isPropertyAssignment(n)) {
      walk(n.initializer);
      return;
    }
    // 明确经 Redacted / redactRecord / 公钥导出包装的值允许传递
    if (ts.isCallExpression(n)) {
      const txt = n.expression.getText();
      if (
        txt === "Redacted.make" ||
        txt === "makeSecret" ||
        txt === "makeOptionalSecret" ||
        txt === "redactRecord" ||
        txt === "orchestratorJwks"
      ) {
        return;
      }
    }
    if (ts.isIdentifier(n) && RAW_SECRET_IDENTIFIERS.has(n.text)) {
      found = n.text;
      return;
    }
    ts.forEachChild(n, walk);
  };
  walk(node);
  return found;
}

interface AliasTracker {
  readonly httpNamespaces: Set<string>;
  readonly httpCreateServerAliases: Set<string>;
  readonly effectNamespaces: Set<string>;
  readonly effectRunAliases: Set<string>;
  readonly schemaNamespaces: Set<string>;
  readonly schemaUnsafeAliases: Set<string>;
  readonly managedRuntimeNamespaces: Set<string>;
  readonly managedRuntimeMakeAliases: Set<string>;
  readonly jsonParseAliases: Set<string>;
  readonly promiseCtorAliases: Set<string>;
  readonly timerNamespaces: Set<string>;
  readonly rawTimerAliases: Set<string>;
}

function collectAliases(sourceFile: ts.SourceFile): AliasTracker {
  const tracker: AliasTracker = {
    httpNamespaces: new Set(["http", "https"]),
    httpCreateServerAliases: new Set(),
    effectNamespaces: new Set(["Effect"]),
    effectRunAliases: new Set(),
    schemaNamespaces: new Set(["Schema"]),
    schemaUnsafeAliases: new Set(),
    managedRuntimeNamespaces: new Set(["ManagedRuntime"]),
    managedRuntimeMakeAliases: new Set(),
    jsonParseAliases: new Set(),
    promiseCtorAliases: new Set(["Promise"]),
    timerNamespaces: new Set(),
    rawTimerAliases: new Set(["setTimeout", "setInterval"]),
  };

  const scan = (node: ts.Node): void => {
    if (ts.isImportDeclaration(node) && ts.isStringLiteral(node.moduleSpecifier)) {
      const spec = node.moduleSpecifier.text;
      const clause = node.importClause;
      if (clause) {
        if (clause.name) {
          if (HTTP_MODULES.has(spec)) tracker.httpNamespaces.add(clause.name.text);
          if (spec === "effect/Effect") tracker.effectNamespaces.add(clause.name.text);
          if (spec === "effect/Schema") tracker.schemaNamespaces.add(clause.name.text);
          if (spec === "effect/ManagedRuntime") tracker.managedRuntimeNamespaces.add(clause.name.text);
          if (TIMER_MODULES.has(spec)) tracker.timerNamespaces.add(clause.name.text);
        }
        const bindings = clause.namedBindings;
        if (bindings && ts.isNamespaceImport(bindings)) {
          if (HTTP_MODULES.has(spec)) tracker.httpNamespaces.add(bindings.name.text);
          if (spec === "effect/Effect") tracker.effectNamespaces.add(bindings.name.text);
          if (spec === "effect/Schema") tracker.schemaNamespaces.add(bindings.name.text);
          if (spec === "effect/ManagedRuntime") tracker.managedRuntimeNamespaces.add(bindings.name.text);
          if (TIMER_MODULES.has(spec)) tracker.timerNamespaces.add(bindings.name.text);
        } else if (bindings && ts.isNamedImports(bindings)) {
          for (const el of bindings.elements) {
            const imported = el.propertyName?.text ?? el.name.text;
            const local = el.name.text;
            if (HTTP_MODULES.has(spec) && imported === "createServer") {
              tracker.httpCreateServerAliases.add(local);
            }
            if (EFFECT_MODULES.has(spec)) {
              if (imported === "Effect") tracker.effectNamespaces.add(local);
              if (EFFECT_RUN_METHOD_RE.test(imported)) tracker.effectRunAliases.add(local);
            }
            if (SCHEMA_MODULES.has(spec)) {
              if (imported === "Schema") tracker.schemaNamespaces.add(local);
              if (UNSAFE_SCHEMA_PROPS.has(imported)) tracker.schemaUnsafeAliases.add(local);
            }
            if (MANAGED_RUNTIME_MODULES.has(spec)) {
              if (imported === "ManagedRuntime") tracker.managedRuntimeNamespaces.add(local);
              if (spec === "effect/ManagedRuntime" && imported === "make") {
                tracker.managedRuntimeMakeAliases.add(local);
              }
            }
            if (TIMER_MODULES.has(spec) && RAW_TIMER_NAMES.has(imported)) {
              tracker.rawTimerAliases.add(local);
            }
          }
        }
      }
    }

    if (ts.isVariableDeclaration(node) && node.initializer) {
      const init = unwrapParens(node.initializer);
      // 识别 `const { createServer: cs } = http` / `const { runPromise } = Effect` / `const { parse } = JSON` / `const { Promise: P } = globalThis`
      if (ts.isObjectBindingPattern(node.name) && ts.isIdentifier(init)) {
        const src = init.text;
        for (const el of node.name.elements) {
          if (!ts.isIdentifier(el.name)) continue;
          const prop =
            el.propertyName && ts.isIdentifier(el.propertyName)
              ? el.propertyName.text
              : el.propertyName && ts.isStringLiteral(el.propertyName)
                ? el.propertyName.text
                : el.name.text;
          const local = el.name.text;
          if (tracker.httpNamespaces.has(src) && prop === "createServer") {
            tracker.httpCreateServerAliases.add(local);
          }
          if (tracker.effectNamespaces.has(src) && EFFECT_RUN_METHOD_RE.test(prop)) {
            tracker.effectRunAliases.add(local);
          }
          if (tracker.schemaNamespaces.has(src) && UNSAFE_SCHEMA_PROPS.has(prop)) {
            tracker.schemaUnsafeAliases.add(local);
          }
          if (tracker.managedRuntimeNamespaces.has(src) && prop === "make") {
            tracker.managedRuntimeMakeAliases.add(local);
          }
          if (src === "JSON" && prop === "parse") {
            tracker.jsonParseAliases.add(local);
          }
          if (GLOBAL_CONTAINERS.has(src) && prop === "Promise") {
            tracker.promiseCtorAliases.add(local);
          }
          if ((GLOBAL_CONTAINERS.has(src) || tracker.timerNamespaces.has(src)) && RAW_TIMER_NAMES.has(prop)) {
            tracker.rawTimerAliases.add(local);
          }
        }
      } else if (ts.isIdentifier(node.name)) {
        const local = node.name.text;
        if (ts.isIdentifier(init)) {
          if (tracker.promiseCtorAliases.has(init.text)) tracker.promiseCtorAliases.add(local);
          if (tracker.rawTimerAliases.has(init.text)) tracker.rawTimerAliases.add(local);
          if (tracker.managedRuntimeMakeAliases.has(init.text)) {
            tracker.managedRuntimeMakeAliases.add(local);
          }
        }
        const member = getStaticMemberAccess(init, sourceFile);
        if (member) {
          if (tracker.httpNamespaces.has(member.object) && member.property === "createServer") {
            tracker.httpCreateServerAliases.add(local);
          }
          if (tracker.effectNamespaces.has(member.object) && EFFECT_RUN_METHOD_RE.test(member.property)) {
            tracker.effectRunAliases.add(local);
          }
          if (tracker.schemaNamespaces.has(member.object) && UNSAFE_SCHEMA_PROPS.has(member.property)) {
            tracker.schemaUnsafeAliases.add(local);
          }
          if (tracker.managedRuntimeNamespaces.has(member.object) && member.property === "make") {
            tracker.managedRuntimeMakeAliases.add(local);
          }
          if (member.object === "JSON" && member.property === "parse") {
            tracker.jsonParseAliases.add(local);
          }
          if (GLOBAL_CONTAINERS.has(member.object) && member.property === "Promise") {
            tracker.promiseCtorAliases.add(local);
          }
          if (
            (GLOBAL_CONTAINERS.has(member.object) || tracker.timerNamespaces.has(member.object)) &&
            RAW_TIMER_NAMES.has(member.property)
          ) {
            tracker.rawTimerAliases.add(local);
          }
        }
      }
    }

    ts.forEachChild(node, scan);
  };
  scan(sourceFile);
  return tracker;
}

function scanDirectiveCommentEscapes(
  sourceText: string,
  sourceFile: ts.SourceFile,
  normalized: string,
  violations: AstLintViolation[],
): void {
  const scanner = ts.createScanner(ts.ScriptTarget.Latest, false, ts.LanguageVariant.Standard, sourceText);
  for (;;) {
    const token = scanner.scan();
    if (token === ts.SyntaxKind.EndOfFileToken) break;
    if (
      token === ts.SyntaxKind.SingleLineCommentTrivia ||
      token === ts.SyntaxKind.MultiLineCommentTrivia
    ) {
      const text = scanner.getTokenText();
      const match = /@ts-(ignore|expect-error)\b/.exec(text);
      if (match) {
        const line = sourceFile.getLineAndCharacterOfPosition(scanner.getTokenStart()).line + 1;
        violations.push({
          rule: "NO_TYPE_ESCAPE_HATCH",
          file: normalized,
          line,
          message: `禁止使用 ${match[0]} 绕过 TypeScript 类型检查与品牌类型隔离`,
        });
      }
    }
  }
}

function hasExplicitRedirectError(initArg: ts.Expression | undefined): boolean {
  if (!initArg) return false;
  const unwrapped = unwrapParens(initArg);
  if (!ts.isObjectLiteralExpression(unwrapped)) return false;
  for (const prop of unwrapped.properties) {
    if (!ts.isPropertyAssignment(prop)) continue;
    const key = ts.isIdentifier(prop.name)
      ? prop.name.text
      : ts.isStringLiteral(prop.name)
        ? prop.name.text
        : "";
    if (key !== "redirect") continue;
    const val = unwrapParens(prop.initializer);
    if ((ts.isStringLiteral(val) || ts.isNoSubstitutionTemplateLiteral(val)) && val.text === "error") {
      return true;
    }
  }
  return false;
}

export interface FileAstScanResult {
  readonly violations: readonly AstLintViolation[];
  readonly newPromiseCount: number;
  readonly effectRunCount: number;
  readonly asyncCount: number;
  readonly httpCreateServerCount: number;
}

/** 对单个 TypeScript 源文件执行完整 AST 静态规则扫描（可直接用于单元测试负例自检）。 */
export function analyzeEffectAstSource(sourceText: string, relativePath: string): FileAstScanResult {
  const normalized = relativePath.replace(/\\/g, "/");
  const sourceFile = ts.createSourceFile(normalized, sourceText, ts.ScriptTarget.Latest, true);
  const aliases = collectAliases(sourceFile);
  const violations: AstLintViolation[] = [];
  const isOsTimerBoundary = OS_TIMER_BOUNDARY_PATTERNS.some((re) => re.test(normalized));
  let newPromiseCount = 0;
  let effectRunCount = 0;
  let asyncCount = 0;
  let httpCreateServerCount = 0;

  scanDirectiveCommentEscapes(sourceText, sourceFile, normalized, violations);

  let insideNorthboundRpcSchema = false;

  const visit = (node: ts.Node): void => {
    const prevInNorthboundRpc = insideNorthboundRpcSchema;
    if (
      normalized === "packages/platform/wireSchemas.ts" &&
      ts.isVariableDeclaration(node) &&
      ts.isIdentifier(node.name) &&
      node.name.text === "NorthboundRpcEnvelopeSchema"
    ) {
      insideNorthboundRpcSchema = true;
    }

    // 0. 禁止 `as any` / `<any>expr` 绕过品牌类型（MonotonicMs/WallClockMs）与 Redacted 隔离
    if (
      (ts.isAsExpression(node) || ts.isTypeAssertionExpression(node)) &&
      node.type.kind === ts.SyntaxKind.AnyKeyword
    ) {
      violations.push({
        rule: "NO_TYPE_ESCAPE_HATCH",
        file: normalized,
        line: lineOf(sourceFile, node),
        message: "禁止使用 `as any` 逃逸类型系统，请改用精确类型或 effect/Schema 校验",
      });
    }

    // 1. `new Promise(...)`（含 `new globalThis.Promise(...)` / 别名）与 `new URL(req.url, ...)`
    if (ts.isNewExpression(node)) {
      const ctor = unwrapParens(node.expression);
      const ctorMember = getStaticMemberAccess(ctor, sourceFile);
      const isPromiseCtor =
        (ts.isIdentifier(ctor) && aliases.promiseCtorAliases.has(ctor.text)) ||
        (ctorMember !== null &&
          GLOBAL_CONTAINERS.has(ctorMember.object) &&
          ctorMember.property === "Promise");

      if (isPromiseCtor) {
        newPromiseCount += 1;
        if (ZERO_NEW_PROMISE_FILES.has(normalized)) {
          violations.push({
            rule: "NO_RAW_NEW_PROMISE",
            file: normalized,
            line: lineOf(sourceFile, node),
            message: "禁止在已迁移 Effect 模块中手写 new Promise(...)，请改用 Effect.callback / Deferred / acquireRelease",
          });
        }
      } else if (
        ts.isIdentifier(ctor) &&
        ctor.text === "URL" &&
        EFFECT_HTTP_SERVICE_FILES.has(normalized)
      ) {
        const firstArg = node.arguments?.[0]?.getText(sourceFile) ?? "";
        if (/\breq\.url\b/.test(firstArg)) {
          violations.push({
            rule: "NO_RAW_URL_ON_REQ",
            file: normalized,
            line: lineOf(sourceFile, node),
            message: "HTTP 服务端禁止裸调 new URL(req.url, ...)，请统一使用 @starlink/platform/httpSecurity 的 parseRequestUrl",
          });
        }
      }
    }

    // 2. API 边界禁止 `Schema.Unknown` / `Schema.Any` / `Schema.Object`（含解构导入与方括号访问）
    if (API_SCHEMA_BOUNDARY_FILES.has(normalized) || insideNorthboundRpcSchema) {
      const member = ts.isExpression(node) ? getStaticMemberAccess(node, sourceFile) : null;
      const isSchemaUnsafeMember =
        member !== null &&
        aliases.schemaNamespaces.has(member.object) &&
        UNSAFE_SCHEMA_PROPS.has(member.property);
      const isSchemaUnsafeIdent =
        ts.isIdentifier(node) &&
        aliases.schemaUnsafeAliases.has(node.text) &&
        !ts.isImportSpecifier(node.parent) &&
        !ts.isBindingElement(node.parent) &&
        !ts.isVariableDeclaration(node.parent);
      if (isSchemaUnsafeMember || isSchemaUnsafeIdent) {
        violations.push({
          rule: "NO_SCHEMA_UNKNOWN_AT_API_BOUNDARY",
          file: normalized,
          line: lineOf(sourceFile, node),
          message: "API/RPC 边界禁止使用 Schema.Unknown / Schema.Any / Schema.Object 放行未校验载荷，请定义显式有界 Schema",
        });
      }
    }

    // 3. 函数调用规则（覆盖点访问、方括号访问、解构导入与别名变量）
    if (ts.isCallExpression(node)) {
      const expr = unwrapParens(node.expression);
      const callee = getCalleeName(expr, sourceFile);
      const member = getStaticMemberAccess(expr, sourceFile);

      const isHttpCreateServer =
        (member !== null &&
          aliases.httpNamespaces.has(member.object) &&
          member.property === "createServer") ||
        (ts.isIdentifier(expr) && aliases.httpCreateServerAliases.has(expr.text));

      if (isHttpCreateServer) {
        httpCreateServerCount += 1;
        if (EFFECT_HTTP_SERVICE_FILES.has(normalized)) {
          violations.push({
            rule: "NO_RAW_HTTP_CREATE_SERVER",
            file: normalized,
            line: lineOf(sourceFile, node),
            message: "核心 HTTP 服务禁止裸调 http.createServer，请使用 @starlink/platform/effectHttp 的 acquireEffectHttpServer + HttpRouter",
          });
        }
      }

      const isEffectRun =
        (member !== null &&
          aliases.effectNamespaces.has(member.object) &&
          EFFECT_RUN_METHOD_RE.test(member.property)) ||
        (ts.isIdentifier(expr) && aliases.effectRunAliases.has(expr.text));

      if (isEffectRun) {
        effectRunCount += 1;
        if (ZERO_EFFECT_RUN_FILES.has(normalized)) {
          violations.push({
            rule: "NO_STRAY_EFFECT_RUN",
            file: normalized,
            line: lineOf(sourceFile, node),
            message: `禁止在纯 Effect 模块中调用 ${callee || expr.getText(sourceFile)} 逃逸出 Effect 管线`,
          });
        }
      }

      if (!isOsTimerBoundary) {
        const isRawTimer =
          (ts.isIdentifier(expr) && aliases.rawTimerAliases.has(expr.text)) ||
          (member !== null &&
            (GLOBAL_CONTAINERS.has(member.object) || aliases.timerNamespaces.has(member.object)) &&
            RAW_TIMER_NAMES.has(member.property));
        if (isRawTimer) {
          violations.push({
            rule: "NO_RAW_TIMER_OUTSIDE_PLATFORM",
            file: normalized,
            line: lineOf(sourceFile, node),
            message: `OS 边界外禁止直接调用系统定时器 ${callee || expr.getText(sourceFile)}，请改用 @starlink/platform timers 或 Effect.sleep`,
          });
        }
      }

      const isJsonParse =
        (member !== null && member.object === "JSON" && member.property === "parse") ||
        (ts.isIdentifier(expr) && aliases.jsonParseAliases.has(expr.text));

      if (isJsonParse && NETWORK_BOUNDARY_FILES.has(normalized)) {
        violations.push({
          rule: "NO_RAW_JSON_PARSE",
          file: normalized,
          line: lineOf(sourceFile, node),
          message: "网络边界禁止裸调 JSON.parse(...)，请使用 @starlink/platform/wireSchemas 的 effect/Schema 严格解码器",
        });
      }

      if (
        STRICT_FETCH_REDIRECT_FILES.has(normalized) &&
        (callee === "baseFetch" || callee === "network.fetch" || callee === "fetch") &&
        !hasExplicitRedirectError(node.arguments[1])
      ) {
        violations.push({
          rule: "NO_UNSAFE_FETCH_REDIRECT",
          file: normalized,
          line: lineOf(sourceFile, node),
          message: `生产外联 ${callee} 必须显式指定 redirect: "error"，禁止自动跟随 3xx 重定向`,
        });
      }

      if (
        STRICT_FETCH_REDIRECT_FILES.has(normalized) &&
        member !== null &&
        UNBOUNDED_FETCH_BODY_METHODS.has(member.property) &&
        node.arguments.length === 0
      ) {
        violations.push({
          rule: "NO_UNBOUNDED_FETCH_BODY",
          file: normalized,
          line: lineOf(sourceFile, node),
          message: `生产外联 HTTP 客户端禁止裸调 .${member.property}() 读取无界响应体，请改用 @starlink/platform/httpSecurity 的 readBoundedFetchJson/readBoundedFetchText`,
        });
      }

      const isManagedRuntimeMake =
        (member !== null &&
          aliases.managedRuntimeNamespaces.has(member.object) &&
          member.property === "make") ||
        (ts.isIdentifier(expr) && aliases.managedRuntimeMakeAliases.has(expr.text));

      if (isManagedRuntimeMake && !isInsideFunctionLike(node)) {
        violations.push({
          rule: "NO_MODULE_LEVEL_MANAGED_RUNTIME",
          file: normalized,
          line: lineOf(sourceFile, node),
          message: "禁止在模块顶层创建永不 dispose() 的 ManagedRuntime.make(...)，请在实例生命周期内创建并在 close() 中释放",
        });
      }

      if (
        callee === "Math.pow" &&
        node.arguments.length >= 2 &&
        node.arguments[0]!.getText(sourceFile).trim() === "2" &&
        isInsideLoop(node)
      ) {
        violations.push({
          rule: "NO_MANUAL_BACKOFF_LOOP",
          file: normalized,
          line: lineOf(sourceFile, node),
          message: "禁止在循环体内手写 Math.pow(2, ...) 指数退避，请使用 @starlink/platform/schedules + Effect.retry",
        });
      }

      if (TELEMETRY_SINKS.has(callee)) {
        for (const arg of node.arguments) {
          const leaked = containsRawSecretIdentifier(arg);
          if (leaked !== null) {
            violations.push({
              rule: "NO_RAW_SECRET_TELEMETRY",
              file: normalized,
              line: lineOf(sourceFile, node),
              message: `禁止将未脱敏敏感凭据 '${leaked}' 直接传入 ${callee}，请使用 effect/Redacted 或先脱敏`,
            });
          }
        }
      }
    }

    // 4. 循环内 `2 ** n` 指数退避检测
    if (
      ts.isBinaryExpression(node) &&
      node.operatorToken.kind === ts.SyntaxKind.AsteriskAsteriskToken &&
      node.left.getText(sourceFile).trim() === "2" &&
      isInsideLoop(node)
    ) {
      violations.push({
        rule: "NO_MANUAL_BACKOFF_LOOP",
        file: normalized,
        line: lineOf(sourceFile, node),
        message: "禁止在循环体内手写 2 ** ... 指数退避，请使用 @starlink/platform/schedules + Effect.retry",
      });
    }

    // 5. 原始 socket 服务禁止手工拼接 `"HTTP/1.1 "` 字符串或模板字面量
    if (RAW_SOCKET_HTTP_FILES.has(normalized)) {
      if (
        (ts.isStringLiteral(node) || ts.isNoSubstitutionTemplateLiteral(node)) &&
        /^HTTP\/1\.1\s+/.test(node.text)
      ) {
        violations.push({
          rule: "NO_RAW_HTTP11_HEAD",
          file: normalized,
          line: lineOf(sourceFile, node),
          message: "禁止手工拼接原始 HTTP/1.1 响应头，请统一使用 formatRawHttpResponseHead",
        });
      } else if (ts.isTemplateHead(node) && /^HTTP\/1\.1\s+/.test(node.text)) {
        violations.push({
          rule: "NO_RAW_HTTP11_HEAD",
          file: normalized,
          line: lineOf(sourceFile, node),
          message: "禁止模板字面量拼接原始 HTTP/1.1 响应头，请统一使用 formatRawHttpResponseHead",
        });
      }
    }

    // 6. 统计全仓 async 函数/箭头/方法（用于棘轮门禁）
    if (
      (ts.isFunctionDeclaration(node) ||
        ts.isFunctionExpression(node) ||
        ts.isArrowFunction(node) ||
        ts.isMethodDeclaration(node)) &&
      node.modifiers?.some((m) => m.kind === ts.SyntaxKind.AsyncKeyword)
    ) {
      asyncCount += 1;
    }

    ts.forEachChild(node, visit);
    insideNorthboundRpcSchema = prevInNorthboundRpc;
  };

  visit(sourceFile);
  return {
    violations,
    newPromiseCount,
    effectRunCount,
    asyncCount,
    httpCreateServerCount,
  };
}

function collectWorkspaceTsFiles(rootDir: string): string[] {
  const out: string[] = [];
  const walk = (dir: string): void => {
    if (!fs.existsSync(dir)) return;
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      if (entry.name === "node_modules" || entry.name.startsWith(".")) continue;
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) walk(full);
      else if (entry.name.endsWith(".ts")) out.push(full);
    }
  };
  walk(path.join(rootDir, "apps"));
  walk(path.join(rootDir, "packages"));
  return out.sort();
}

/** 扫描整个工作区（`apps/` + `packages/`）并校验全仓零回退棘轮上限。 */
export function runEffectAstLint(rootDir: string): AstLintReport {
  const files = collectWorkspaceTsFiles(rootDir);
  const violations: AstLintViolation[] = [];
  let totalNewPromise = 0;
  let totalEffectRun = 0;
  let totalAsync = 0;
  let totalHttpCreateServer = 0;

  for (const absPath of files) {
    const rel = path.relative(rootDir, absPath).replace(/\\/g, "/");
    const res = analyzeEffectAstSource(fs.readFileSync(absPath, "utf8"), rel);
    violations.push(...res.violations);
    totalNewPromise += res.newPromiseCount;
    totalEffectRun += res.effectRunCount;
    totalAsync += res.asyncCount;
    totalHttpCreateServer += res.httpCreateServerCount;
  }

  if (totalNewPromise > AST_RATCHET_CAPS.maxNewPromise) {
    violations.push({
      rule: "NO_RAW_NEW_PROMISE",
      file: "<workspace-ratchet>",
      line: 1,
      message: `全仓 new Promise 数量 (${totalNewPromise}) 超过棘轮上限 (${AST_RATCHET_CAPS.maxNewPromise})，禁止新增手写 Promise 包装`,
    });
  }
  if (totalEffectRun > AST_RATCHET_CAPS.maxEffectRun) {
    violations.push({
      rule: "NO_STRAY_EFFECT_RUN",
      file: "<workspace-ratchet>",
      line: 1,
      message: `全仓 Effect.run* 逃逸数量 (${totalEffectRun}) 超过棘轮上限 (${AST_RATCHET_CAPS.maxEffectRun})，请在单一根 Runtime 内组合 Effect`,
    });
  }
  if (totalAsync > AST_RATCHET_CAPS.maxAsync) {
    violations.push({
      rule: "NO_NEW_RAW_ASYNC_RATCHET",
      file: "<workspace-ratchet>",
      line: 1,
      message: `全仓 async 函数数量 (${totalAsync}) 超过棘轮上限 (${AST_RATCHET_CAPS.maxAsync})，新增异步逻辑必须写为 Effect.gen`,
    });
  }
  if (totalHttpCreateServer > AST_RATCHET_CAPS.maxHttpCreateServer) {
    violations.push({
      rule: "NO_RAW_HTTP_CREATE_SERVER",
      file: "<workspace-ratchet>",
      line: 1,
      message: `全仓 http.createServer 数量 (${totalHttpCreateServer}) 超过棘轮上限 (${AST_RATCHET_CAPS.maxHttpCreateServer})，请使用 @starlink/platform/effectHttp`,
    });
  }

  return {
    violations,
    metrics: {
      filesScanned: files.length,
      totalNewPromise,
      totalEffectRun,
      totalAsync,
      totalHttpCreateServer,
    },
  };
}

const isCli =
  process.argv[1] !== undefined &&
  path.resolve(process.argv[1]) === path.resolve(fileURLToPath(import.meta.url));

if (isCli) {
  const rootDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
  const report = runEffectAstLint(rootDir);
  if (report.violations.length > 0) {
    console.error(`[effect-ast-lint] 发现 ${report.violations.length} 项违规：`);
    for (const v of report.violations) {
      console.error(`  - [${v.rule}] ${v.file}:${v.line} ${v.message}`);
    }
    process.exit(1);
  }
  console.log(
    `[effect-ast-lint] OK: 扫描 ${report.metrics.filesScanned} 个源文件，0 项违规 ` +
      `(newPromise=${report.metrics.totalNewPromise}/${AST_RATCHET_CAPS.maxNewPromise}, ` +
      `effectRun=${report.metrics.totalEffectRun}/${AST_RATCHET_CAPS.maxEffectRun}, ` +
      `async=${report.metrics.totalAsync}/${AST_RATCHET_CAPS.maxAsync}, ` +
      `httpCreateServer=${report.metrics.totalHttpCreateServer}/${AST_RATCHET_CAPS.maxHttpCreateServer})`,
  );
}
