/**
 * 把经隧道到来的流转给本机的一个 HTTP 服务（规范 §9.6）。
 *
 * 地址只由机器主人配置。两个方向都直接对接，反压由 `pipe` 逐级传递；
 * 请求、响应与升级 socket 全部由 `Effect.scoped` + `Effect.acquireRelease` 托管，
 * 流关闭或纤程被中断时自动销毁上游请求与升级 socket，不留监听器与孤儿连接。
 */
import * as http from "node:http";
import type { Socket } from "node:net";
import { finished } from "node:stream";

import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";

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

const waitStreamClosed = (stream: InboundTunnelStream): Effect.Effect<void> =>
  Effect.callback((resume) => {
    if (stream.destroyed || stream.closed) {
      resume(Effect.void);
      return;
    }
    const onClose = (): void => resume(Effect.void);
    stream.once("close", onClose);
    return Effect.sync(() => {
      stream.off("close", onClose);
    });
  });

const waitFinished = (
  target: NodeJS.ReadableStream | NodeJS.WritableStream,
  options?: { readonly readable?: boolean; readonly writable?: boolean },
): Effect.Effect<Error | undefined> =>
  Effect.callback((resume) => {
    const cleanup = options
      ? finished(target, options, (err) => resume(Effect.succeed(err ?? undefined)))
      : finished(target, (err) => resume(Effect.succeed(err ?? undefined)));
    return Effect.sync(cleanup);
  });

/**
 * 将单条入站隧道流转发至本机 HTTP/WS 服务。
 * 可在任意挂起点被外部 `Fiber.interrupt` 安全中断：上游请求、升级 socket 与所有事件监听均由 `Effect.scoped` 自动回收。
 */
export const runLocalEndpointExchange = (
  origin: URL,
  network: Platform["network"],
  stream: InboundTunnelStream,
  head: LocalRequestHead,
): Effect.Effect<void> =>
  Effect.scoped(
    Effect.gen(function* () {
      if (
        !head ||
        typeof head !== "object" ||
        typeof head.method !== "string" ||
        !/^[A-Z!#$%&'*+\-.^_`|~]{1,32}$/.test(head.method) ||
        typeof head.path !== "string" ||
        !head.path.startsWith("/") ||
        /[\r\n\0]/.test(head.path) ||
        !head.headers ||
        typeof head.headers !== "object" ||
        Array.isArray(head.headers)
      ) {
        stream.destroy(new ProtocolInvariantError("PROTOCOL_ERROR", "Malformed request head", false));
        return;
      }

      let activeResponse: http.IncomingMessage | null = null;
      let activeUpgradeSocket: Socket | null = null;

      let rawUpstream: http.ClientRequest;
      try {
        rawUpstream = http.request(origin, {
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
      } catch (err) {
        stream.destroy(
          new ProtocolInvariantError(
            "PROTOCOL_ERROR",
            err instanceof Error ? err.message : "Invalid upstream request head",
            false,
          ),
        );
        return;
      }

      const upstream = yield* Effect.acquireRelease(
        Effect.succeed(rawUpstream),
        (req) =>
          Effect.sync(() => {
            stream.unpipe(req);
            if (activeResponse) {
              activeResponse.unpipe(stream);
              if (!activeResponse.destroyed) activeResponse.destroy();
            }
            if (activeUpgradeSocket) {
              activeUpgradeSocket.unpipe(stream);
              stream.unpipe(activeUpgradeSocket);
              if (!activeUpgradeSocket.destroyed) activeUpgradeSocket.destroy();
            }
            req.destroy();
          }),
      );

      type HeadResult =
        | { readonly kind: "response"; readonly res: http.IncomingMessage }
        | {
            readonly kind: "upgrade";
            readonly res: http.IncomingMessage;
            readonly socket: Socket;
            readonly first: Buffer;
          }
        | { readonly kind: "error"; readonly error: Error };

      const headArrived = yield* Deferred.make<HeadResult>();

      const onError = (err: Error): void => {
        // 响应开始之后成败只看响应本身：服务可以不读完请求体就答复；Deferred 只接受首次结果。
        Deferred.doneUnsafe(headArrived, Effect.succeed({ kind: "error", error: err }));
      };
      const onResponse = (res: http.IncomingMessage): void => {
        activeResponse = res;
        Deferred.doneUnsafe(headArrived, Effect.succeed({ kind: "response", res }));
      };
      const onUpgrade = (res: http.IncomingMessage, socket: Socket, first: Buffer): void => {
        activeUpgradeSocket = socket;
        socket.on("error", () => {});
        Deferred.doneUnsafe(headArrived, Effect.succeed({ kind: "upgrade", res, socket, first }));
      };

      yield* Effect.acquireRelease(
        Effect.sync(() => {
          upstream.on("error", onError);
          upstream.once("response", onResponse);
          if (head.upgrade) upstream.once("upgrade", onUpgrade);
        }),
        () =>
          Effect.sync(() => {
            upstream.off("error", onError);
            upstream.off("response", onResponse);
            upstream.off("upgrade", onUpgrade);
            // 防止销毁阶段仍有迟到错误事件未捕获。
            upstream.on("error", () => {});
          }),
      );

      const respond = (res: http.IncomingMessage): void => {
        stream.respond({
          status: res.statusCode ?? 502,
          headers: forwardableHeaders(res.headers, () => true),
        } satisfies EndpointResponseHead);
      };
      const discardRestOfRequest = (): void => {
        stream.unpipe();
        stream.resume();
      };

      if (head.upgrade) {
        upstream.end();
      } else {
        stream.pipe(upstream);
      }

      const work = Effect.gen(function* () {
        const outcome = yield* Deferred.await(headArrived);
        if (outcome.kind === "error") {
          stream.destroy(outcome.error);
          return;
        }
        if (outcome.kind === "response") {
          const { res } = outcome;
          respond(res);
          res.pipe(stream);
          const err = yield* waitFinished(res);
          if (err) stream.destroy(err);
          else discardRestOfRequest();
          return;
        }
        const { res, socket, first } = outcome;
        respond(res);
        if (first.byteLength > 0) stream.write(first);
        socket.pipe(stream);
        stream.pipe(socket);
        const err = yield* waitFinished(socket, { readable: true, writable: false });
        if (err) stream.destroy(err);
        else discardRestOfRequest();
      });

      yield* Effect.raceFirst(work, waitStreamClosed(stream));
    }),
  );

export const makeLocalEndpointServer = (
  origin: URL,
  network: Platform["network"],
  fork: (effect: Effect.Effect<void>) => Fiber.Fiber<void> | null,
): EndpointServer => (stream, head) => {
  const fiber = fork(runLocalEndpointExchange(origin, network, stream, head));
  if (!fiber) {
    stream.destroy(new ProtocolInvariantError("STREAM_INTERRUPTED", "Endpoint host is shutting down", true));
    return;
  }
  const onClose = (): void => {
    fiber.interruptUnsafe();
  };
  stream.once("close", onClose);
  fiber.addObserver(() => {
    stream.off("close", onClose);
  });
};

export const endpointNotConfigured: EndpointServer = (stream) =>
  void stream.destroy(
    new ProtocolInvariantError(
      "ENDPOINT_NOT_CONFIGURED",
      "This machine does not expose an HTTP endpoint",
      false,
    ),
  );
