/**
 * `/a/{agentId}/*`：访问 Agent 机器上的 HTTP 服务（规范 §9.6）。这里只管鉴权、路径与取得隧道，
 * 转发本身见 `tunnelRelay.ts`。
 */
import { randomUUID } from "node:crypto";
import type * as http from "node:http";

import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";

import { ENDPOINT_STREAM_PROTOCOL, ProtocolInvariantError } from "@starlink/gateway-contracts";
import { clockMonotonicMs } from "@starlink/platform";
import type { ByomSecurityGate, OnDemandForwardPool } from "@starlink/tunnel-forward";
import type { TunnelConnection } from "@starlink/tunnel-forward/transport";

import type { StatelessAgentGateway } from "./kernel.ts";
import { reportFailure, type RelayRequest, type UpgradeSocket } from "./tunnelRelay.ts";

export interface ForwardTunnel {
  readonly connId: string;
  readonly workerConnSeq: number;
  /** 宿主机声明的流协议版本；旧版本宿主机没有。 */
  readonly streamProtocol: number | undefined;
  readonly connection: TunnelConnection;
}

export interface EndpointProxyOptions {
  readonly kernel: Pick<StatelessAgentGateway, "authorizeLiveEndpointPrecheck">;
  readonly securityGate: ByomSecurityGate;
  readonly poolFor: (agentId: string) => OnDemandForwardPool<ForwardTunnel>;
  readonly isDraining: () => boolean;
  readonly relay: (request: RelayRequest) => void;
  readonly dialBudgetMs: number;
}

/** 访问令牌与主域名 Cookie 不离开网关；`expect` 已由网关自己应答。 */
const WITHHELD_REQUEST_HEADERS = new Set([
  "authorization",
  "cookie",
  "expect",
  "forwarded",
  "host",
  "x-real-ip",
]);
const forwardsToAgent = (name: string): boolean =>
  !WITHHELD_REQUEST_HEADERS.has(name) && !/^x-(starlink|forwarded)-/.test(name);

/**
 * 归一化路径是解码后的形式，白名单按它判断，因此转发的必须恰好是同一路径：
 * 重新编码，并单独处理会被当作查询串或片段起点的字符。
 */
const encodeSubpath = (normalized: string): string =>
  encodeURI(normalized).replace(/[?#]/g, encodeURIComponent);

/** 版本不一致时不能开流，但不影响宿主机的其他功能。 */
const requireStreaming = (tunnel: ForwardTunnel) =>
  tunnel.streamProtocol === ENDPOINT_STREAM_PROTOCOL
    ? Effect.succeed(tunnel)
    : Effect.fail(
        new ProtocolInvariantError(
          "ENDPOINT_PROTOCOL_MISMATCH",
          "The agent host must be upgraded to the gateway's version to serve endpoints",
          false,
        ),
      );

export function makeEndpointProxy(opts: EndpointProxyOptions) {
  const acquireTunnel = Effect.fnUntraced(function* (agentId: string) {
    const pool = opts.poolFor(agentId);
    const tunnel = yield* pool.acquireStream({ budgetMs: opts.dialBudgetMs });
    if (tunnel.connection.isOpen) return yield* requireStreaming(tunnel);
    // 刚断开、关闭事件还没到。请求尚未发出，可以换一条隧道。
    const clock = yield* Clock.Clock;
    yield* pool.invalidateBrokenTunnel(tunnel, clockMonotonicMs(clock));
    return yield* requireStreaming(yield* pool.acquireStream({ budgetMs: opts.dialBudgetMs }));
  });

  const rejectText = (res: http.ServerResponse, status: number, body: string): void => {
    res.writeHead(status, { "Content-Type": "text/plain; charset=utf-8" });
    res.end(body);
  };

  /** 鉴权已通过。 */
  return (
    req: http.IncomingMessage,
    res: http.ServerResponse,
    reqUrl: URL,
    callerAccountId: string,
    upgrade?: UpgradeSocket,
  ): void => {
    const targetHeader = req.headers["x-starlink-target-pod-ip"];
    const clientRequestedTargetAddress =
      typeof targetHeader === "string" ? targetHeader : undefined;
    const requestIdHeader = req.headers["x-request-id"];
    const requestId =
      typeof requestIdHeader === "string" && /^[A-Za-z0-9._-]{1,128}$/.test(requestIdHeader)
        ? requestIdHeader
        : `epreq_${randomUUID()}`;

    const precheck = opts.kernel.authorizeLiveEndpointPrecheck({
      path: reqUrl.pathname,
      callerAccountId,
    });
    try {
      opts.securityGate.authorizeStreamOpen({
        callerAccountId,
        // 预检未通过时只为记录并优先报告“指定内网目标”。
        tunnelOwnerAccountId: precheck.ok ? precheck.ownerAccountId : callerAccountId,
        agentId: precheck.ok ? precheck.agentId : (reqUrl.pathname.split("/")[2] ?? "unknown"),
        requestId,
        clientRequestedTargetAddress,
      });
    } catch (err) {
      return rejectText(res, 403, err instanceof ProtocolInvariantError ? err.code : "FORBIDDEN");
    }
    if (!precheck.ok) return rejectText(res, precheck.status, precheck.body);
    if (/[\x00-\x1f\x7f]/.test(reqUrl.search)) {
      return rejectText(res, 403, "ENDPOINT_PATH_TRAVERSAL_DENIED");
    }
    if (opts.isDraining()) {
      return reportFailure(
        res,
        new ProtocolInvariantError(
          "GATEWAY_DRAINING",
          "Gateway Pod is draining; retry against healthy Pod",
          true,
        ),
      );
    }

    opts.relay({
      connect: acquireTunnel(precheck.agentId),
      path: encodeSubpath(precheck.normSubpath) + reqUrl.search,
      requestId,
      forwardsHeader: forwardsToAgent,
      req,
      res,
      upgrade,
    });
  };
}
