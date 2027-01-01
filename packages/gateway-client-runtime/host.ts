/**
 * 客户端核心对宿主运行时的全部依赖边界（Effect `Context.Service`）。
 *
 * 核心包（`core.ts`、`driver.ts`、`kernel.ts`、`outbox.ts`、`outboxStore.ts`、`connectionSupervisor.ts`）
 * 只通过这里的 Service 与外界交互，不直接导入 `node:*`、`ws` 或 `@starlink/platform`：
 * - Node.js 环境使用 `./node.ts` 提供的适配层；
 * - 未来嵌入原生 App（如 QuickJS）时，由宿主提供对应桥接的 `Layer` 即可；
 * - 测试里可以直接替换最薄的 `ClientWebSocket` / `ClientHttp` / `ClientSqlite` Service，让属性测试覆盖真实驱动层。
 */
import * as Context from "effect/Context";

export type SqliteParam = string | number | bigint | Uint8Array | null;

export interface SqliteStatement {
  readonly get: (...params: readonly SqliteParam[]) => unknown;
  readonly all: (...params: readonly SqliteParam[]) => unknown[];
  readonly run: (...params: readonly SqliteParam[]) => unknown;
}

/** 同步 SQLite 连接的最小契约（与 `node:sqlite` 及嵌入式 QuickJS SQLite 桥接一致）。 */
export interface SqliteDatabase {
  readonly exec: (sql: string) => void;
  readonly prepare: (sql: string) => SqliteStatement;
  readonly close: () => void;
}

export type OpenClientSqlite = (opts: {
  readonly dbDir?: string;
  readonly scopeName: string;
}) => SqliteDatabase;

export class ClientSqlite extends Context.Service<
  ClientSqlite,
  { readonly open: OpenClientSqlite }
>()("@starlink/gateway-client-runtime/ClientSqlite") {}

export interface ClientHttpResponse {
  readonly ok: boolean;
  readonly status: number;
  readonly json: () => Promise<unknown>;
}

export class ClientHttp extends Context.Service<
  ClientHttp,
  {
    readonly fetch: (
      url: string,
      init: {
        readonly method: string;
        readonly headers: Readonly<Record<string, string>>;
        readonly body?: string;
        readonly signal?: AbortSignal;
      },
    ) => Promise<ClientHttpResponse>;
  }
>()("@starlink/gateway-client-runtime/ClientHttp") {}

export interface ClientWebSocketHandle {
  readonly isOpen: () => boolean;
  readonly send: (data: string) => void;
  readonly close: (code?: number, reason?: string) => void;
  readonly terminate: () => void;
}

export interface ClientWebSocketHandlers {
  readonly onOpen: () => void;
  readonly onMessage: (data: string) => void;
  readonly onError: (err: unknown) => void;
  readonly onClose: (code?: number, reason?: string) => void;
}

export class ClientWebSocket extends Context.Service<
  ClientWebSocket,
  {
    readonly open: (url: string, handlers: ClientWebSocketHandlers) => ClientWebSocketHandle;
  }
>()("@starlink/gateway-client-runtime/ClientWebSocket") {}

/** 生成临时启动标识等随机 ID；不直接依赖 `node:crypto`。 */
export class ClientRandomId extends Context.Service<
  ClientRandomId,
  { readonly nextId: () => string }
>()("@starlink/gateway-client-runtime/ClientRandomId") {}

export type ClientHostServices = ClientSqlite | ClientHttp | ClientWebSocket | ClientRandomId;
