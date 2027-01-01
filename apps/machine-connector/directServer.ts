/**
 * 直连入口（规范 §6.7 第 3 点）：大脑不经网关，直接连到这台机器。
 *
 * 每条连接包装成与中转相同的流，交给同一段准入代码，因此两条路径的票据、围栏与执行进程完全一致。
 */
import * as fs from "node:fs";
import * as http from "node:http";
import * as https from "node:https";
import type { Socket } from "node:net";

import {
  ENDPOINT_STREAM_LIMITS,
  forwardableHeaders,
  machineConnectPath,
  type EndpointResponseHead,
} from "@starlink/gateway-contracts";
import type { Platform } from "@starlink/platform";
import type { LocalRequestHead } from "@starlink/tunnel-forward/localEndpoint";
import type { InboundTunnelStream } from "@starlink/tunnel-forward/transport";

export interface DirectListenOptions {
  /** 大脑使用的地址，由机器报告给网关。 */
  readonly publicUrl: string;
  readonly host: string;
  readonly port: number;
  /** 不提供时只能监听回环地址，由本机的反向代理负责 TLS。 */
  readonly tls?: { readonly certFile: string; readonly keyFile: string };
}

const MAX_CONNECTIONS = 256;
const HEADERS_TIMEOUT_MS = 10_000;
const KEEP_ALIVE_MS = 30_000;
/** 拒绝之后等对端读完原因的时间。 */
const REFUSAL_LINGER_MS = 5_000;
const CERT_RELOAD_MS = 60 * 60_000;

const isLoopback = (host: string): boolean => ["127.0.0.1", "::1", "localhost"].includes(host);

export async function startDirectServer(opts: Pick<Platform, "timers" | "network"> & {
  readonly listen: DirectListenOptions;
  readonly machineId: string;
  readonly onStream: (stream: InboundTunnelStream, head: LocalRequestHead) => void;
  readonly onNotice?: (notice: { readonly code: string; readonly message: string }) => void;
}): Promise<{ readonly port: number; readonly close: () => Promise<void> }> {
  const { timers, network } = opts;
  const { host, port, tls } = opts.listen;
  if (!tls && !isLoopback(host)) {
    throw new Error("Direct connections need --tls-cert and --tls-key unless listening on loopback");
  }
  const notFound: http.RequestListener = (_req, res) => void res.writeHead(404).end();
  const loadCertificate = (files: NonNullable<typeof tls>) => ({
    cert: fs.readFileSync(files.certFile),
    key: fs.readFileSync(files.keyFile),
  });
  const secure = tls && https.createServer(loadCertificate(tls), notFound);
  const server: http.Server | https.Server = secure ?? http.createServer(notFound);
  server.maxConnections = MAX_CONNECTIONS;
  server.headersTimeout = HEADERS_TIMEOUT_MS;

  // 证书会定期更换；为此重启会结束正在执行的命令，所以原地重新读取。
  const stopReloading =
    tls &&
    timers.every(CERT_RELOAD_MS, () => {
      try {
        secure!.setSecureContext(loadCertificate(tls));
      } catch (err) {
        opts.onNotice?.({ code: "TLS_CERTIFICATE_RELOAD_FAILED", message: String(err) });
      }
    });

  const sockets = new Set<Socket>();
  server.on("upgrade", (req: http.IncomingMessage, raw, first: Buffer) => {
    const socket = raw as Socket;
    sockets.add(socket);
    socket.on("error", () => {});
    socket.setKeepAlive(true, KEEP_ALIVE_MS);
    let cancelDeadline = timers.after(ENDPOINT_STREAM_LIMITS.MAX_LIFETIME_MS, () => socket.destroy());
    socket.once("close", () => {
      sockets.delete(socket);
      cancelDeadline();
    });
    if (req.url !== machineConnectPath(opts.machineId)) {
      socket.end("HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n", () => socket.destroy());
      return;
    }
    if (first.byteLength > 0) socket.unshift(first);
    const head: LocalRequestHead = {
      method: "GET",
      path: "/",
      headers: forwardableHeaders(req.headers, () => true),
      upgrade: true,
    };
    const respond = (answer: object): void => {
      const { status, headers } = answer as EndpointResponseHead;
      const accepted = status === 101;
      if (!accepted) {
        cancelDeadline();
        cancelDeadline = timers.after(REFUSAL_LINGER_MS, () => socket.destroy());
      }
      const lines = Object.entries(headers).flatMap(([name, value]) =>
        (typeof value === "string" ? [value] : value).map((item) => `${name}: ${item}\r\n`),
      );
      socket.write(
        `HTTP/1.1 ${status} ${http.STATUS_CODES[status] ?? ""}\r\n` +
          (accepted ? "Connection: Upgrade\r\nUpgrade: websocket\r\n" : "Connection: close\r\n") +
          `${lines.join("")}\r\n`,
      );
    };
    opts.onStream(Object.assign(socket, { head, respond }), head);
  });

  const boundPort = await network.listen(server, { host, port });
  return {
    port: boundPort,
    close: async () => {
      stopReloading?.();
      const closed = new Promise<void>((resolve) => server.close(() => resolve()));
      server.closeAllConnections();
      for (const socket of sockets) socket.destroy();
      await closed;
    },
  };
}
