/**
 * Node.js 宿主适配层：把 `node:sqlite`、`node:crypto`、`ws` 与 `@starlink/platform` 封装成客户端核心所需的 Effect `Layer`。
 *
 * 只有本文件接触 Node.js 专属 API；未来嵌入原生 App（如 QuickJS）时直接导入 `@starlink/gateway-client-runtime/core`，
 * 提供原生桥接的 `ClientSqlite` / `ClientHttp` / `ClientWebSocket` / `ClientRandomId` 即可，不导入本文件。
 */
import { randomUUID } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import { WebSocket } from "ws";

import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import type { AmgMobileWebSdk } from "@starlink/gateway-contracts";
import { Network, platformLive, type PlatformLayer } from "@starlink/platform";
import { readBoundedFetchJson } from "@starlink/platform/httpSecurity";

import {
  AmgClientService,
  ClientDatabaseRegistry,
  ClientHttp,
  ClientRandomId,
  ClientSqlite,
  ClientWebSocket,
  createAmgMobileWebSdkFromLayer,
  makeNorthboundDriverLayer,
  type AccessTokenProvider,
  type NorthboundTransportDriver,
  type OpenClientSqlite,
  type SqliteDatabase,
} from "./core.ts";

const MAX_CLIENT_HTTP_RESPONSE_BYTES = 256 * 1024;

export const openNodeSqlite: OpenClientSqlite = ({ dbDir, scopeName }) => {
  if (dbDir) {
    const db = new DatabaseSync(`${dbDir}/${scopeName}.sqlite`);
    // 发件箱的“已尝试”必须先于网络发送真正落盘，否则断电重启后会把发出过的指令当成可以撤回。
    db.exec("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;");
    return db as unknown as SqliteDatabase;
  }
  return new DatabaseSync(":memory:") as unknown as SqliteDatabase;
};

export const createNodeDatabaseRegistry = (dbDir?: string): ClientDatabaseRegistry =>
  new ClientDatabaseRegistry(openNodeSqlite, dbDir);

export const nodeSqliteLayer: Layer.Layer<ClientSqlite> = Layer.succeed(
  ClientSqlite,
  ClientSqlite.of({ open: openNodeSqlite }),
);

export const nodeRandomIdLayer: Layer.Layer<ClientRandomId> = Layer.succeed(
  ClientRandomId,
  ClientRandomId.of({ nextId: () => randomUUID() }),
);

/** 只含本地状态（SQLite + 随机 ID），供测试里替换 `NorthboundTransportDriver` 时组合使用。 */
export const nodeClientLocalLayer: Layer.Layer<ClientSqlite | ClientRandomId> = Layer.mergeAll(
  nodeSqliteLayer,
  nodeRandomIdLayer,
);

export const nodeClientHttpLayer: Layer.Layer<ClientHttp, never, Network> = Layer.effect(
  ClientHttp,
  Effect.map(Network, (network) =>
    ClientHttp.of({
      fetch: async (url, init) => {
        const res = await network.fetch(url, { ...init, redirect: "error" });
        return {
          ok: res.ok,
          status: res.status,
          json: () => readBoundedFetchJson(res, MAX_CLIENT_HTTP_RESPONSE_BYTES),
        };
      },
    }),
  ),
);

export const nodeClientWebSocketLayer: Layer.Layer<ClientWebSocket, never, Network> = Layer.effect(
  ClientWebSocket,
  Effect.map(Network, (network) =>
    ClientWebSocket.of({
      open: (url, handlers) => {
        const client = new WebSocket(url, { agent: network.agent });
        client.once("open", () => handlers.onOpen());
        client.on("message", (raw) => handlers.onMessage(String(raw)));
        client.on("error", (err) => handlers.onError(err));
        client.once("unexpected-response", (_req, resp) => {
          handlers.onError(new Error(`HTTP Upgrade rejected with status ${resp.statusCode}`));
        });
        client.once("close", (code, reason) =>
          handlers.onClose(code, reason ? reason.toString("utf8") : undefined),
        );
        return {
          isOpen: () => client.readyState === client.OPEN,
          send: (data) => client.send(data),
          close: (code, reason) => client.close(code, reason),
          terminate: () => client.terminate(),
        };
      },
    }),
  ),
);

export const nodeClientHostLayer: Layer.Layer<
  ClientSqlite | ClientRandomId | ClientHttp | ClientWebSocket,
  never,
  Network
> = Layer.mergeAll(
  nodeClientLocalLayer,
  nodeClientHttpLayer,
  nodeClientWebSocketLayer,
);

export function makeLiveWebSocketDriverLayer(opts: {
  readonly gatewayHttpBaseUrl: string;
  readonly gatewayWsBaseUrl: string;
  readonly accessToken: AccessTokenProvider;
  readonly accountId: string;
  readonly deviceId: string;
  readonly platform: "ios" | "android" | "web" | "desktop";
  /** 有请求在等待而整条连接持续无下行帧，达到此时长即判定连接已死。此前会先报告 `unanswered`。 */
  readonly silentRpcTimeoutMs?: number;
}): Layer.Layer<NorthboundTransportDriver, never, Network> {
  return makeNorthboundDriverLayer(opts).pipe(
    Layer.provide(Layer.mergeAll(nodeClientHttpLayer, nodeClientWebSocketLayer)),
  );
}

/**
 * Node.js 环境的 UI SDK 工厂（零 Effect 类型泄漏）。
 */
export function createAmgMobileWebSdk(opts: {
  readonly gatewayHttpBaseUrl: string;
  readonly gatewayWsBaseUrl: string;
  readonly accessToken: AccessTokenProvider;
  readonly accountId: string;
  readonly deviceId: string;
  readonly platform?: "ios" | "android" | "web" | "desktop";
  readonly dbDir?: string;
  readonly maxClockUncertaintyMs?: number;
  readonly silentRpcTimeoutMs?: number;
  readonly maxLiveStreamBytesPerRun?: number;
  readonly maxRetainedSettledStreamRuns?: number;
  /** 与外界的接触点；`platform` 一名已用来表示设备类型。 */
  readonly services?: PlatformLayer;
}): AmgMobileWebSdk {
  const driverLayer = makeLiveWebSocketDriverLayer({
    gatewayHttpBaseUrl: opts.gatewayHttpBaseUrl,
    gatewayWsBaseUrl: opts.gatewayWsBaseUrl,
    accessToken: opts.accessToken,
    accountId: opts.accountId,
    deviceId: opts.deviceId,
    platform: opts.platform ?? "ios",
    silentRpcTimeoutMs: opts.silentRpcTimeoutMs,
  });
  const fullLayer = AmgClientService.makeLayer({
    accountId: opts.accountId,
    deviceId: opts.deviceId,
    dbDir: opts.dbDir,
    maxClockUncertaintyMs: opts.maxClockUncertaintyMs,
    maxLiveStreamBytesPerRun: opts.maxLiveStreamBytesPerRun,
    maxRetainedSettledStreamRuns: opts.maxRetainedSettledStreamRuns,
  }).pipe(
    Layer.provide(driverLayer),
    Layer.provide(nodeClientLocalLayer),
    Layer.provideMerge(opts.services ?? platformLive),
  );

  return createAmgMobileWebSdkFromLayer(fullLayer);
}
