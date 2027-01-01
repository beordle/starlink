/**
 * 大脑一侧：在本机回环上给引擎提供一个 `exec-server` 地址（规范 §6.7 第 3 点）。
 *
 * 引擎每建立一条连接，这里就领一张新票据、连到机器，然后原样转发字节。断线后由引擎自己重连并接续会话。
 * 机器连不上时明确失败，绝不在大脑里代为执行；引擎始终接触不到票据。
 */
import { randomBytes } from "node:crypto";
import * as http from "node:http";
import * as https from "node:https";
import type { AddressInfo, Socket } from "node:net";
import { setTimeout as sleep } from "node:timers/promises";

import {
  CODEX_VERSION_HEADER,
  ProtocolInvariantError,
  forwardableHeaders,
  gatewayAudience,
  machineConnectPath,
  type MachineTicketGrant,
} from "@starlink/gateway-contracts";

const CONNECT_TIMEOUT_MS = 20_000;
const MAX_ERROR_BYTES = 4 * 1024;
/** 引擎断线后约每 100ms 重试一次；机器迟迟不在线时替它放慢，免得反复领票。 */
const RETRY_BASE_MS = 100;
const RETRY_MAX_MS = 2_000;

export interface EngineEndpoint {
  /** 交给引擎的 `ws://127.0.0.1:…` 地址；路径含随机数，本机其他用户猜不到。 */
  readonly url: string;
  readonly close: () => Promise<void>;
}

export async function startEngineEndpoint(opts: {
  readonly gatewayUrl: string;
  readonly codexVersion: string;
  readonly requestTicket: () => Promise<MachineTicketGrant>;
  /** 引擎只会看到“连不上”，原因从这里报告。 */
  readonly onRefused?: (reason: { readonly code: string; readonly message: string }) => void;
}): Promise<EngineEndpoint> {
  const gateway = new URL(gatewayAudience(opts.gatewayUrl));
  const { request } = gateway.protocol === "https:" ? https : http;
  const path = `/${randomBytes(24).toString("base64url")}`;
  const sockets = new Set<Socket>();

  let failures = 0;
  let lastRefusal = "";

  const refuse = (engine: Socket, status: number, code: string, message: string): void => {
    if (engine.destroyed) return;
    failures += 1;
    // 同一原因只报告一次，直到连上为止。
    if (code !== lastRefusal) opts.onRefused?.({ code, message });
    lastRefusal = code;
    engine.end(`HTTP/1.1 ${status} ${code}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`);
  };

  const connect = async (
    req: http.IncomingMessage,
    engine: Socket,
    first: Buffer,
  ): Promise<void> => {
    if (failures > 1) {
      await sleep(Math.min(RETRY_MAX_MS, RETRY_BASE_MS * 2 ** Math.min(failures - 1, 10)), undefined, {
        ref: false,
      });
      if (engine.destroyed) return;
    }
    const { ticket, machineId } = await opts.requestTicket();
    if (engine.destroyed) return;
    const upstream = request(new URL(machineConnectPath(machineId), gateway), {
      agent: false,
      headers: {
        ...(forwardableHeaders(
          req.headers,
          (name) => name !== "host" && name !== "authorization",
        ) as http.OutgoingHttpHeaders),
        connection: "Upgrade",
        upgrade: "websocket",
        authorization: `Bearer ${ticket}`,
        [CODEX_VERSION_HEADER]: opts.codexVersion,
      },
    });
    const timer = setTimeout(
      () => upstream.destroy(new Error("Timed out connecting to the machine")),
      CONNECT_TIMEOUT_MS,
    );
    engine.once("close", () => upstream.destroy());
    upstream.once("error", (err) => {
      clearTimeout(timer);
      refuse(engine, 502, "MACHINE_UNREACHABLE", err.message);
    });
    upstream.once("response", (res) => {
      clearTimeout(timer);
      let body = "";
      res.setEncoding("utf8");
      res.on("data", (chunk: string) => {
        if (body.length < MAX_ERROR_BYTES) body += chunk;
      });
      res.once("close", () => {
        const reason = parseReason(body);
        refuse(
          engine,
          res.statusCode ?? 502,
          reason.code ?? "MACHINE_REFUSED",
          reason.message ?? `Gateway answered ${res.statusCode}`,
        );
      });
    });
    upstream.once("upgrade", (res, machine: Socket, machineFirst: Buffer) => {
      clearTimeout(timer);
      failures = 0;
      lastRefusal = "";
      sockets.add(machine);
      const headers = Object.entries(forwardableHeaders(res.headers, () => true)).flatMap(
        ([name, value]) =>
          (Array.isArray(value) ? value : [value]).map((item) => `${name}: ${item}\r\n`),
      );
      engine.write(
        `HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n${headers.join("")}\r\n`,
      );
      if (machineFirst.byteLength > 0) engine.write(machineFirst);
      if (first.byteLength > 0) machine.write(first);
      machine.on("error", () => {});
      machine.once("close", () => {
        sockets.delete(machine);
        engine.destroy();
      });
      engine.once("close", () => machine.destroy());
      machine.pipe(engine);
      engine.pipe(machine);
    });
    upstream.end();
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
      const known = err instanceof ProtocolInvariantError;
      refuse(
        engine,
        503,
        known ? err.code : "MACHINE_TICKET_UNAVAILABLE",
        err instanceof Error ? err.message : String(err),
      );
    });
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  return {
    url: `ws://127.0.0.1:${(server.address() as AddressInfo).port}${path}`,
    close: async () => {
      const closed = new Promise<void>((resolve) => server.close(() => resolve()));
      for (const socket of sockets) socket.destroy();
      await closed;
    },
  };
}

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
