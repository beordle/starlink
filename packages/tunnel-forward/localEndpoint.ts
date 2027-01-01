/**
 * 把经隧道到来的流转给本机的一个 HTTP 服务（规范 §9.6）。
 *
 * 地址只由机器主人配置。两个方向都直接对接，反压由 `pipe` 逐级传递；流一结束，本机请求随即中止。
 */
import * as http from "node:http";
import type { Socket } from "node:net";
import { finished } from "node:stream";

import {
  ProtocolInvariantError,
  forwardableHeaders,
  type EndpointRequestHead,
  type EndpointResponseHead,
} from "@starlink/gateway-contracts";
import type { Platform } from "@starlink/platform";

import type { InboundTunnelStream } from "./transport.ts";

/** 转给本机服务时用到的部分；流从哪条隧道来与此无关。 */
export type LocalRequestHead = Pick<EndpointRequestHead, "method" | "path" | "headers" | "upgrade">;
export type EndpointServer = (stream: InboundTunnelStream, head: LocalRequestHead) => void;

export function parseEndpointOrigin(raw: string): URL {
  const url = new URL(raw);
  if (url.protocol !== "http:" || url.pathname !== "/" || url.search || url.username) {
    throw new Error(`Endpoint origin must look like http://127.0.0.1:3000, got ${raw}`);
  }
  return url;
}

export const makeLocalEndpointServer = (
  origin: URL,
  network: Platform["network"],
): EndpointServer => (stream, head) => {
  const upstream = http.request(origin, {
    method: head.method,
    path: head.path,
    headers: {
      ...(head.headers as http.OutgoingHttpHeaders),
      // 不让服务答复后立即断开：它若没读完请求体，断开会使答复一起丢失。
      connection: head.upgrade ? "Upgrade" : "keep-alive",
      ...(head.upgrade ? { upgrade: "websocket" } : {}),
    },
    // 用完由本端关闭，不复用：本机建连很便宜，而复用会撞上服务恰好关闭空闲连接。
    agent: network.agent ?? false,
  });
  stream.once("close", () => upstream.destroy());

  let responded = false;
  const respond = (res: http.IncomingMessage): void => {
    responded = true;
    stream.respond({
      status: res.statusCode ?? 502,
      headers: forwardableHeaders(res.headers, () => true),
    } satisfies EndpointResponseHead);
  };
  const discardRestOfRequest = (): void => {
    stream.unpipe();
    stream.resume();
  };

  // 响应开始之后成败只看响应本身：服务可以不读完请求体就答复。
  upstream.on("error", (err) => {
    if (!responded) stream.destroy(err);
  });
  upstream.once("response", (res) => {
    respond(res);
    res.pipe(stream);
    finished(res, (err) => {
      if (err) stream.destroy(err);
      else discardRestOfRequest();
    });
  });

  if (!head.upgrade) {
    stream.pipe(upstream);
    return;
  }
  upstream.once("upgrade", (res, socket: Socket, first) => {
    respond(res);
    stream.once("close", () => socket.destroy());
    if (first.byteLength > 0) stream.write(first);
    socket.pipe(stream);
    stream.pipe(socket);
    finished(socket, { readable: true, writable: false }, (err) => {
      if (err) stream.destroy(err);
      else discardRestOfRequest();
    });
  });
  upstream.end();
};

export const endpointNotConfigured: EndpointServer = (stream) =>
  void stream.destroy(
    new ProtocolInvariantError(
      "ENDPOINT_NOT_CONFIGURED",
      "This machine does not expose an HTTP endpoint",
      false,
    ),
  );
