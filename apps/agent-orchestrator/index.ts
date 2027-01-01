/**
 * 云端编排方（规范 §6.7）：决定哪台 Agent 的大脑应当运行、在哪个 vmia 节点上运行。
 *
 * 大脑是否需要运行由网关判断，编排方只读；大脑是否在运行由节点上报。编排方停机不影响运行中的大脑，
 * 也不影响消息收发，只是这段时间里没有大脑被唤醒或休眠。同一时间只能运行一个编排方进程。
 */
import * as http from "node:http";
import type { AddressInfo } from "node:net";
import { DatabaseSync } from "node:sqlite";
import { setTimeout as sleep } from "node:timers/promises";

import * as Effect from "effect/Effect";

import {
  authHttpStatus,
  authenticateBearer,
  bearerToken,
  type ClientAuthenticator,
} from "@starlink/access-tokens";
import { sessionToken } from "@starlink/cloudfs-metadata/sessionToken";
import {
  NODE_SYNC_WAIT_MS,
  ProtocolInvariantError,
  type BrainReport,
  type BrainSecrets,
  type BrainStorage,
  type CloudAgentStates,
  type NodeSyncRequest,
  type NodeSyncResponse,
} from "@starlink/gateway-contracts";

import { deleteBrainData } from "./brainData.ts";
import type { GatewayClient } from "./gatewayClient.ts";
import { LaunchStore, type BrainDemand } from "./launchStore.ts";
import { isNodeToken, nodeToken } from "./nodeToken.ts";

export { makeGatewayClient, orchestratorJwks, type GatewayClient } from "./gatewayClient.ts";
export { nodeToken } from "./nodeToken.ts";

const MAX_BODY_BYTES = 256 * 1024;
const DEFAULT_IDLE_MS = 10 * 60_000;
const DEFAULT_DATA_RETENTION_MS = 7 * 24 * 60 * 60_000;
/** 限期（空闲、失联、重试）到了也要重新计划，不能只等消息。 */
const PLAN_INTERVAL_MS = 1_000;
const GATEWAY_RETRY_MS = 2_000;
const IDENTIFIER = /^[A-Za-z0-9._-]{1,128}$/;

export interface OrchestratorOptions {
  readonly dbPath: string;
  readonly gateway: GatewayClient;
  readonly clientAuthenticator: ClientAuthenticator;
  /** 签发节点令牌，至少 32 字节。 */
  readonly nodeSecret: string;
  /** 新启动的大脑使用的镜像；运行中的不受影响，下次唤醒时才换。 */
  readonly imageDigest: string;
  readonly storage: BrainStorage & {
    /** 与 `cloudfs-metadata` 共用。 */
    readonly metadataSecret: string;
  };
  readonly engineEnv: Readonly<Record<string, string>>;
  /** 无事可做多久之后休眠。 */
  readonly idleMs?: number;
  /** 用户解绑多久之后删除大脑的数据，默认 7 天。删除后无法恢复。 */
  readonly dataRetentionMs?: number;
  readonly host?: string;
  readonly port?: number;
  readonly onNotice?: (notice: { readonly code: string; readonly message: string }) => void;
}

export interface OrchestratorHandle {
  readonly url: string;
  readonly close: () => Promise<void>;
}

const HTTP_STATUS: Readonly<Record<string, number>> = {
  NOT_FOUND: 404,
  REQUEST_BODY_TOO_LARGE: 413,
  NODE_TERM_STALE: 409,
  LAUNCH_NOT_WANTED: 409,
  GATEWAY_UNAVAILABLE: 503,
};

const refuse = (code: string, message: string, retryable = false): ProtocolInvariantError =>
  new ProtocolInvariantError(code, message, retryable);
const invalidRequest = (): ProtocolInvariantError => refuse("INVALID_REQUEST", "Request body is invalid");

async function readJsonBody(req: http.IncomingMessage): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req as AsyncIterable<Buffer>) {
    size += chunk.byteLength;
    if (size > MAX_BODY_BYTES) throw refuse("REQUEST_BODY_TOO_LARGE", "Request body too large");
    chunks.push(chunk);
  }
  try {
    const body: unknown = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    if (body && typeof body === "object") return body as Record<string, unknown>;
  } catch {
    // 统一报告为请求无效。
  }
  throw invalidRequest();
}

function parseSync({ term, capacity, brains }: Record<string, unknown>): NodeSyncRequest {
  const isBrain = (it: unknown): it is BrainReport => {
    const { launchId, state } = Object(it) as Record<string, unknown>;
    return typeof launchId === "string" && ["running", "stopping", "exited"].includes(state as string);
  };
  if (
    !Number.isSafeInteger(term) ||
    !Number.isSafeInteger(capacity) ||
    (capacity as number) < 0 ||
    !Array.isArray(brains) ||
    !brains.every(isBrain)
  ) {
    throw invalidRequest();
  }
  return { term: term as number, capacity: capacity as number, brains };
}

/** 节点是否有事要做：实际与应有不一致，而且它还没有着手处理。 */
function needsAction(request: NodeSyncRequest, { brains }: NodeSyncResponse): boolean {
  const actual = new Map(request.brains.map((brain) => [brain.launchId, brain.state]));
  const wanted = new Set(brains.map((brain) => brain.launchId));
  return (
    brains.some(({ launchId, action }) => {
      const state = actual.get(launchId);
      return state === undefined || (action === "stop" && state === "running");
    }) || [...actual].some(([launchId, state]) => !wanted.has(launchId) && state !== "stopping")
  );
}

export async function startOrchestrator(opts: OrchestratorOptions): Promise<OrchestratorHandle> {
  nodeToken(opts.nodeSecret, ""); // 密钥太短时在启动时就报错。
  sessionToken(opts.storage.metadataSecret, "");
  const idleMs = opts.idleMs ?? DEFAULT_IDLE_MS;
  const dataRetentionMs = opts.dataRetentionMs ?? DEFAULT_DATA_RETENTION_MS;
  if (!(dataRetentionMs >= 0)) throw new Error("dataRetentionMs must be a non-negative number");
  const notice = (code: string, err: unknown): void =>
    opts.onNotice?.({ code, message: err instanceof Error ? err.message : String(err) });
  const db = new DatabaseSync(opts.dbPath);
  const store = new LaunchStore(db, Date.now());
  const stopping = new AbortController();

  // ---------------------------------------------------------------- 计划

  /** 从网关读到的最近一次状态，以及当时两边时钟之差。 */
  let latest: { readonly states: CloudAgentStates; readonly clockSkewMs: number } | null = null;
  const waiting = new Set<() => void>();
  const wakeNodes = (): void => {
    for (const wake of [...waiting]) wake();
  };

  const demands = (nowMs: number): Map<string, BrainDemand> => {
    const gatewayNowMs = nowMs + (latest?.clockSkewMs ?? 0);
    return new Map(
      (latest?.states.agents ?? []).map((agent) => [
        agent.agentId,
        agent.revoked
          ? "must_stop"
          : agent.needed
            ? "must_run"
            : gatewayNowMs - agent.idleSinceMs >= idleMs
              ? "must_stop"
              : "may_run",
      ]),
    );
  };

  const plan = (): void => {
    const nowMs = Date.now();
    try {
      if (store.plan({ demands: demands(nowMs), imageDigest: opts.imageDigest, nowMs })) wakeNodes();
    } catch (err) {
      notice("PLAN_FAILED", err); // 数据库暂时不可写，下一次再算。
    }
  };

  /**
   * 删除解绑已满期限的 Agent 的数据。只依据刚从网关读到的状态；失败的留到下一次读取再试。
   * 期限用网关的时钟计算，编排方自己的时钟不准也不会提前。
   */
  const deleteExpiredData = async ({ agents, serverNowMs }: CloudAgentStates): Promise<void> => {
    for (const { agentId, revoked, unboundAtMs } of agents) {
      if (stopping.signal.aborted) return;
      if (!revoked || unboundAtMs === null || serverNowMs - unboundAtMs < dataRetentionMs) continue;
      try {
        if (!store.holdsIdleData(agentId)) continue;
        await deleteBrainData(opts.storage, agentId, stopping.signal);
        store.markDataDeleted(agentId, Date.now());
        notice("BRAIN_DATA_DELETED", agentId);
      } catch (err) {
        notice("BRAIN_DATA_DELETE_FAILED", err);
      }
    }
  };
  let deleting: Promise<void> | null = null;

  const followGateway = async (): Promise<void> => {
    while (!stopping.signal.aborted) {
      try {
        const states = await opts.gateway.states(latest?.states.version ?? null, stopping.signal);
        latest = { states, clockSkewMs: states.serverNowMs - Date.now() };
        plan();
        deleting ??= deleteExpiredData(states).finally(() => (deleting = null));
      } catch (err) {
        if (stopping.signal.aborted) return;
        notice("GATEWAY_UNAVAILABLE", err);
        await sleep(GATEWAY_RETRY_MS, undefined, { signal: stopping.signal }).catch(() => {});
      }
    }
  };

  // ---------------------------------------------------------------- 节点

  const sync = async (
    nodeId: string,
    request: NodeSyncRequest,
    abandoned: AbortSignal,
  ): Promise<NodeSyncResponse> => {
    if (store.accept(nodeId, request, Date.now())) plan();
    const deadline = AbortSignal.any([stopping.signal, abandoned, AbortSignal.timeout(NODE_SYNC_WAIT_MS)]);
    for (;;) {
      const response = { brains: store.desired(nodeId, request.term) };
      if (deadline.aborted || needsAction(request, response)) {
        if (!abandoned.aborted) store.touchNode(nodeId, Date.now());
        return response;
      }
      await new Promise<void>((resolve) => {
        const wake = (): void => {
          waiting.delete(wake);
          deadline.removeEventListener("abort", wake);
          resolve();
        };
        waiting.add(wake);
        deadline.addEventListener("abort", wake);
      });
    }
  };

  /** 同一台 Agent 的授权依次签发：网关只认最后一份，后来的启动不能被先前那次的请求覆盖。 */
  const granting = new Map<string, Promise<unknown>>();
  const secretsFor = async (nodeId: string, launchId: string): Promise<BrainSecrets> => {
    const { agentId } = store.launchRequest(nodeId, launchId);
    const previous = granting.get(agentId) ?? Promise.resolve();
    const grant = previous
      .catch(() => {})
      .then(async () => {
        const { request } = store.launchRequest(nodeId, launchId);
        const created = await opts.gateway.createLaunch(agentId, request);
        store.markGranted(nodeId, launchId);
        return created;
      });
    granting.set(agentId, grant);
    try {
      const { launchGrant } = await grant;
      const { metadataSecret, ...objectStore } = opts.storage;
      return {
        launchGrant,
        storage: { metadataToken: sessionToken(metadataSecret, agentId), ...objectStore },
        engineEnv: opts.engineEnv,
      };
    } finally {
      if (granting.get(agentId) === grant) granting.delete(agentId);
    }
  };

  // ---------------------------------------------------------------- HTTP

  const createAgent = async (req: http.IncomingMessage) => {
    const principal = await Effect.runPromise(
      authenticateBearer(opts.clientAuthenticator, req.headers.authorization),
    );
    if (!principal.scopes.has("agent.manage")) {
      throw refuse("INSUFFICIENT_SCOPE", "This token cannot manage agents");
    }
    const { requestId, displayName } = await readJsonBody(req);
    if (
      typeof requestId !== "string" ||
      !IDENTIFIER.test(requestId) ||
      (displayName !== undefined && typeof displayName !== "string")
    ) {
      throw invalidRequest();
    }
    const { accountId } = principal;
    const begun = store.beginAgent(accountId, requestId, displayName ?? null, Date.now());
    const { agentId } = await opts.gateway.createAgent({
      requestId: begun.creationId,
      accountId,
      displayName: begun.displayName ?? undefined,
    });
    store.finishAgent(begun.creationId, agentId);
    return { agentId };
  };

  const answer = async (req: http.IncomingMessage, res: http.ServerResponse): Promise<unknown> => {
    const { pathname } = new URL(req.url ?? "/", "http://orchestrator");
    const route = `${req.method} ${pathname}`;
    if (route === "POST /v1/cloud-agents") return createAgent(req);
    const at = /^POST \/v1\/nodes\/([^/]+)\/(open|sync|launches\/([^/]+)\/secrets)$/.exec(route);
    const nodeId = at?.[1] ?? "";
    if (!at || !IDENTIFIER.test(nodeId)) throw refuse("NOT_FOUND", "No such route");
    const token = bearerToken(req.headers.authorization);
    if (token === null || !isNodeToken(opts.nodeSecret, nodeId, token)) {
      throw refuse("UNAUTHENTICATED", "Node token is invalid");
    }
    if (at[2] === "open") return { term: store.openNode(nodeId, Date.now()) };
    if (at[3] !== undefined) return secretsFor(nodeId, at[3]);
    const abandoned = new AbortController();
    res.once("close", () => abandoned.abort());
    return sync(nodeId, parseSync(await readJsonBody(req)), abandoned.signal);
  };

  const server = http.createServer((req, res) => {
    const respond = (status: number, body: unknown): void => {
      if (res.destroyed) return;
      // 请求体可能没有读完，出错时不再复用连接。
      if (status >= 400) res.setHeader("Connection", "close");
      res.writeHead(status, { "Content-Type": "application/json", "Cache-Control": "no-store" });
      res.end(JSON.stringify(body));
    };
    answer(req, res).then(
      (body) => respond(200, body),
      (err: unknown) => {
        if (!(err instanceof ProtocolInvariantError)) {
          notice("REQUEST_FAILED", err);
          respond(503, { code: "ORCHESTRATOR_UNAVAILABLE", message: "Try again later", retryable: true });
          return;
        }
        const { code, message, retryable } = err;
        respond(authHttpStatus(err) ?? HTTP_STATUS[code] ?? (retryable ? 503 : 400), { code, message, retryable });
      },
    );
  });
  const host = opts.host ?? "127.0.0.1";
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(opts.port ?? 0, host, resolve);
  });
  const following = followGateway();
  const timer = setInterval(plan, PLAN_INTERVAL_MS);

  return {
    url: `http://${host}:${(server.address() as AddressInfo).port}`,
    close: async () => {
      clearInterval(timer);
      stopping.abort();
      const closed = new Promise((resolve) => server.close(resolve));
      server.closeIdleConnections();
      await Promise.all([closed, following, ...(deleting ? [deleting] : []), ...granting.values()].map((it) => it.catch(() => {})));
      db.close();
    },
  };
}
