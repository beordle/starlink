/**
 * `@starlink/gateway-client-runtime` 默认入口（Node.js 兼容）。
 *
 * 平台无关的核心在 `./core.ts`（零 `node:*` / `ws` / `@starlink/platform`），
 * Node.js 适配层在 `./node.ts`。未来嵌入 QuickJS 或原生宿主时请直接导入 `@starlink/gateway-client-runtime/core`。
 */
export * from "./core.ts";
export * from "./node.ts";
