/**
 * `packages/device-identity` — 一台设备怎样证明自己是谁（规范 §6.6）：密钥、配对与数据独占。
 * Agent 宿主机与 `machine-connector` 共用；登记之后各自保存什么由它们自己决定。
 */
export * from "./gatewayHttp.ts";
export * from "./keyStore.ts";
export * from "./pairing.ts";
export * from "./processLock.ts";
