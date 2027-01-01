/**
 * 大脑一侧：在本机回环上给引擎提供一个 `exec-server` 地址（规范 §6.7 第 3 点）。
 *
 * 引擎每建立一条连接，这里就领一张新票据、选一条路（直连优先，其次经网关中转）连到机器，然后原样转发字节。断线后由引擎自己重连并接续会话。
 * 机器连不上时明确失败，绝不在大脑里代为执行；引擎始终接触不到票据。
 */
import { randomBytes } from "node:crypto";
import * as http from "node:http";
import * as https from "node:https";
import type { Socket } from "node:net";

import {
  CODEX_VERSION_HEADER,
  ProtocolInvariantError,
  forwardableHeaders,
  gatewayAudience,
  machineConnectPath,
  type EndpointHeaders,
  type MachineTicketGrant,
} from "@starlink/gateway-contracts";
import type { Platform } from "@starlink/platform";

/** 直连多久没有建立就改走中转；建立之后，等答复的时间与中转相同。 */
const DIRECT_CONNECT_TIMEOUT_MS = 1_000;
const RESPONSE_TIMEOUT_MS = 20_000;
const MAX_ERROR_BYTES = 4 * 1024;
/** 引擎断线后约每 100ms 重试一次；机器迟迟不在线时替它放慢，免得反复领票。 */
const RETRY_BASE_MS = 100;
const RETRY_MAX_MS = 2_000;

export type MachineRoute = "direct" | "relay";

export interface EngineEndpoint {
  /** 交给引擎的 `ws://127.0.0.1:…` 地址；路径含随机数，本机其他用户猜不到。 */
  readonly url: string;
  readonly close: () => Promise<void>;
}

export async function startEngineEndpoint(opts: {
  readonly platform: Platform;
  readonly gatewayUrl: string;
  readonly codexVersion: string;
  readonly requestTicket: () => Promise<MachineTicketGrant>;
  /** 引擎只会看到“连不上”，原因从这里报告。 */
  readonly onRefused?: (reason: { readonly code: string; readonly message: string }) => void;
  /** 首次连上，或路径与上次不同。`directFailure`：试过直连但没成的原因。 */
  readonly onConnected?: (via: {
    readonly route: MachineRoute;
    readonly directFailure?: string;
  }) => void;
}): Promise<EngineEndpoint> {
  const { timers, network } = opts.platform;
  const relay = gatewayAudience(opts.gatewayUrl);
  const path = `/${randomBytes(24).toString("base64url")}`;
  const sockets = new Set<Socket>();

  let failures = 0;
  let lastRefusal = "";
  let lastRoute: MachineRoute | null = null;

  const refuse = (engine: Socket, { status, code, message }: Unreachable): void => {
    if (engine.destroyed) return;
    failures += 1;
    // 同一原因只报告一次，直到连上为止。
    if (code !== lastRefusal) opts.onRefused?.({ code, message });
    lastRefusal = code;
    lastRoute = null;
    engine.end(`HTTP/1.1 ${status} ${code}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`);
  };

  /** 先直连，不成再走中转。两处验的是同一张票据，所以直连失败的原因不必区分：中转会给出准确的答复。 */
  const reachMachine = async (
    { ticket, machineId, directUrl }: MachineTicketGrant,
    headers: http.OutgoingHttpHeaders,
    signal: AbortSignal,
  ): Promise<Upgraded> => {
    const dialAt = (origin: string, connectTimeoutMs: number): Promise<Upgraded> =>
      dial(opts.platform, new URL(machineConnectPath(machineId), origin), {
        headers: { ...headers, authorization: `Bearer ${ticket}` },
        connectTimeoutMs,
        signal,
      });
    let directFailure: string | undefined;
    const connected = (route: MachineRoute): void => {
      failures = 0;
      lastRefusal = "";
      if (route !== lastRoute) opts.onConnected?.({ route, directFailure });
      lastRoute = route;
    };
    if (directUrl) {
      try {
        const upgraded = await dialAt(directUrl, DIRECT_CONNECT_TIMEOUT_MS);
        connected("direct");
        return upgraded;
      } catch (err) {
        signal.throwIfAborted();
        directFailure = (err as Error).message;
      }
    }
    const upgraded = await dialAt(relay, RESPONSE_TIMEOUT_MS);
    connected("relay");
    return upgraded;
  };

  const connect = async (
    req: http.IncomingMessage,
    engine: Socket,
    first: Buffer,
  ): Promise<void> => {
    const abandoned = new AbortController();
    engine.once("close", () => abandoned.abort());
    if (failures > 1) {
      const delayMs = Math.min(RETRY_MAX_MS, RETRY_BASE_MS * 2 ** Math.min(failures - 1, 10));
      await timers.sleep(delayMs, abandoned.signal);
    }
    const grant = await opts.requestTicket();
    abandoned.signal.throwIfAborted();
    const upgraded = await reachMachine(
      grant,
      {
        ...(forwardableHeaders(
          req.headers,
          (name) => name !== "host" && name !== "authorization",
        ) as http.OutgoingHttpHeaders),
        [CODEX_VERSION_HEADER]: opts.codexVersion,
      },
      abandoned.signal,
    );
    const { machine } = upgraded;
    sockets.add(machine);
    machine.once("close", () => {
      sockets.delete(machine);
      engine.destroy();
    });
    if (engine.destroyed) return void machine.destroy();
    engine.once("close", () => machine.destroy());
    const headers = Object.entries(upgraded.headers).flatMap(([name, value]) =>
      (typeof value === "string" ? [value] : value).map((item) => `${name}: ${item}\r\n`),
    );
    engine.write(
      `HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n${headers.join("")}\r\n`,
    );
    if (upgraded.first.byteLength > 0) engine.write(upgraded.first);
    if (first.byteLength > 0) machine.write(first);
    machine.pipe(engine);
    engine.pipe(machine);
  };

  const server = http.createServer((_req, res) => {
    res.writeHead(404);
    res.end();
  });
  server.on("upgrade", (req, socket, first) => {
    const engine = socket as Socket;
    engine.on("error", () => {});
    sockets.add(engine);
    engine.once("close", () => sockets.delete(engine));
    if (req.url !== path) {
      engine.end("HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n");
      return;
    }
    connect(req, engine, first).catch((err: unknown) => {
      if (err instanceof Unreachable) return refuse(engine, err);
      const code =
        err instanceof ProtocolInvariantError ? err.code : "MACHINE_TICKET_UNAVAILABLE";
      refuse(engine, new Unreachable(503, code, err instanceof Error ? err.message : String(err)));
    });
  });
  const port = await network.listen(server, { host: "127.0.0.1", port: 0 });
  return {
    url: `ws://127.0.0.1:${port}${path}`,
    close: async () => {
      const closed = new Promise<void>((resolve) => server.close(() => resolve()));
      for (const socket of sockets) socket.destroy();
      await closed;
    },
  };
}

/** 连不上机器，以及要告诉引擎的状态码。 */
class Unreachable extends Error {
  readonly status: number;
  readonly code: string;
  constructor(status: number, code: string, message: string) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

interface Upgraded {
  readonly machine: Socket;
  readonly headers: EndpointHeaders;
  /** 随答复一起到达的首批字节。 */
  readonly first: Buffer;
}

/** 请求升级为 WebSocket；没有升级成功时以 `Unreachable` 拒绝。 */
const dial = (
  { timers, network }: Platform,
  url: URL,
  opts: {
    readonly headers: http.OutgoingHttpHeaders;
    readonly connectTimeoutMs: number;
    readonly signal: AbortSignal;
  },
): Promise<Upgraded> =>
  new Promise((resolve, reject) => {
    const secure = url.protocol === "https:";
    const upstream = (secure ? https : http).request(url, {
      agent: network.agent ?? false,
      signal: opts.signal,
      headers: { ...opts.headers, connection: "Upgrade", upgrade: "websocket" },
    });
    const giveUpAfter = (ms: number) =>
      timers.after(ms, () => upstream.destroy(new Error("Timed out connecting to the machine")));
    let cancelTimeout = giveUpAfter(opts.connectTimeoutMs);
    upstream.once("socket", (socket) =>
      socket.once(secure ? "secureConnect" : "connect", () => {
        cancelTimeout();
        cancelTimeout = giveUpAfter(RESPONSE_TIMEOUT_MS);
      }),
    );
    upstream.on("error", (err) => {
      cancelTimeout();
      reject(new Unreachable(502, "MACHINE_UNREACHABLE", err.message));
    });
    upstream.once("response", (res) => {
      let body = "";
      res.setEncoding("utf8");
      res.on("error", () => {});
      res.on("data", (chunk: string) => {
        if (body.length < MAX_ERROR_BYTES) body += chunk;
      });
      res.once("close", () => {
        cancelTimeout();
        const { code = "MACHINE_REFUSED", message = `Answered ${res.statusCode}` } = parseReason(body);
        reject(new Unreachable(res.statusCode ?? 502, code, message));
      });
    });
    upstream.once("upgrade", (res, socket, first) => {
      cancelTimeout();
      const machine = socket as Socket;
      machine.on("error", () => {});
      resolve({ machine, headers: forwardableHeaders(res.headers, () => true), first });
    });
    upstream.end();
  });

function parseReason(body: string): { readonly code?: string; readonly message?: string } {
  try {
    const { code, message } = JSON.parse(body) as { code?: unknown; message?: unknown };
    // 写进状态行，只接受错误代码应有的字符。
    if (typeof code === "string" && /^[A-Z0-9_]{1,64}$/.test(code)) {
      return { code, message: typeof message === "string" ? message : undefined };
    }
  } catch {
    // 不是 JSON：只报告状态码。
  }
  return {};
}
