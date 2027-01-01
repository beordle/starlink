/**
 * vmia cloudfs 的元数据服务（规范 §6.7；协议见 vmia `runtime/refactor/63-cloudfs.md` 第 8 节）。
 *
 * vmia 的协议之外另有一个请求：`DELETE /sessions/{session}` 永久结束会话，供编排方删除数据前调用。
 *
 * 大脑每次 `fsync` 都经过这里，因此它独立部署，不依赖网关或编排方。只有两种 409 会让大脑放弃会话，
 * 其余任何回答都会被当作暂时故障重试，所以本服务重启或出错不会误停大脑。
 * 只提供明文 HTTP；对外的 TLS 由前面的反向代理负责。
 */
import * as http from "node:http";

import * as Effect from "effect/Effect";

import { openPlatform, platformLive, type PlatformLayer } from "@starlink/platform";

import { SessionConflict, SessionStore, type Pack, type SessionCommit } from "./sessionStore.ts";
import { endSessionToken, isToken, sessionToken } from "./sessionToken.ts";

const MAX_BODY_BYTES = 256 * 1024;
const MAX_PACKS_PER_PAGE = 1_000;
const SESSION_NAME = /^[A-Za-z0-9._-]{1,128}$/;
const DECIMAL = /^\d{1,20}$/;

export interface CloudfsMetadataHandle {
  /** 写进 vmia `STORE/remote` 的 `metadata` 一行。 */
  readonly url: string;
  readonly close: () => Promise<void>;
}

class RequestRefused extends Error {
  readonly status: number;

  constructor(status: number, code: string) {
    super(code);
    this.status = status;
  }
}

const invalid = (): RequestRefused => new RequestRefused(400, "invalid_request");

async function readBody(req: http.IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req as AsyncIterable<Buffer>) {
    size += chunk.byteLength;
    if (size > MAX_BODY_BYTES) throw new RequestRefused(413, "too_large");
    chunks.push(chunk);
  }
  return Buffer.concat(chunks).toString("utf8");
}

const isDecimal = (value: unknown): value is string =>
  typeof value === "string" && DECIMAL.test(value);

/** 包里除编号以外的内容原样保存，不解释。 */
function parseCommit(text: string): SessionCommit {
  let body: Record<string, unknown>;
  try {
    body = Object(JSON.parse(text));
  } catch {
    throw invalid();
  }
  const { term, base_version, commit, log_position, added, removed } = body;
  const pack = Object(added) as Record<string, unknown>;
  if (
    !isDecimal(term) ||
    !isDecimal(base_version) ||
    !isDecimal(commit) ||
    !isDecimal(log_position) ||
    !isDecimal(pack["id"]) ||
    !Array.isArray(removed) ||
    !removed.every(isDecimal)
  ) {
    throw invalid();
  }
  return { term, base_version, commit, log_position, added: pack as unknown as Pack, removed };
}

const pageNumber = (raw: string | null): number => {
  if (raw === null || !/^\d{1,9}$/.test(raw)) throw invalid();
  return Number(raw);
};

export async function startCloudfsMetadata(opts: {
  readonly dbPath: string;
  /** 与令牌的签发方共用，至少 32 字节。 */
  readonly secret: string;
  readonly host?: string;
  readonly port?: number;
  readonly platform?: PlatformLayer;
}): Promise<CloudfsMetadataHandle> {
  sessionToken(opts.secret, ""); // 密钥太短时在启动时就报错。
  const { timers, network } = await Effect.runPromise(Effect.provide(openPlatform, opts.platform ?? platformLive));
  const store = new SessionStore(opts.dbPath);

  const answer = async (req: http.IncomingMessage): Promise<unknown> => {
    const url = new URL(req.url ?? "/", "http://metadata");
    const [root, session, ...action] = url.pathname.split("/").slice(1);
    if (root !== "sessions" || !session || !SESSION_NAME.test(session)) {
      throw new RequestRefused(404, "not_found");
    }
    const token = /^Bearer (.+)$/.exec(req.headers.authorization ?? "")?.[1];
    const ending = req.method === "DELETE" && action.length === 0;
    const expected = (ending ? endSessionToken : sessionToken)(opts.secret, session);
    if (!token || !isToken(expected, token)) throw new RequestRefused(401, "unauthorized");
    if (ending) return store.end(session, timers.now());
    const route = `${req.method} ${action[0]}`;
    if (route === "POST open" && action.length === 1) return store.open(session);
    if (route === "POST commits" && action.length === 1) {
      return store.commit(session, parseCommit(await readBody(req)));
    }
    if (route === "GET versions" && action.length === 3 && action[2] === "packs") {
      const count = Math.min(pageNumber(url.searchParams.get("count")), MAX_PACKS_PER_PAGE);
      const first = pageNumber(url.searchParams.get("first"));
      return { packs: store.packs(session, action[1]!, first, count) };
    }
    throw new RequestRefused(404, "not_found");
  };

  const server = http.createServer((req, res) => {
    const respond = (status: number, body: unknown): void => {
      if (res.destroyed) return;
      const text = JSON.stringify(body);
      // 正文可能没有读完，出错时不再复用连接。
      if (status >= 400 && status !== 409) res.setHeader("Connection", "close");
      res.writeHead(status, {
        "Content-Type": "application/json",
        "Content-Length": Buffer.byteLength(text),
      });
      res.end(text);
    };
    answer(req).then(
      (body) => respond(200, body),
      (err: unknown) => {
        if (err instanceof SessionConflict) respond(409, { error: err.reason });
        else if (err instanceof RequestRefused) respond(err.status, { error: err.message });
        else respond(503, { error: "unavailable" });
      },
    );
  });
  const host = opts.host ?? "127.0.0.1";
  const port = await network.listen(server, { host, port: opts.port ?? 0 });
  return {
    url: `http://${host}:${port}`,
    close: async () => {
      const closed = new Promise((resolve) => server.close(resolve));
      server.closeIdleConnections();
      await closed;
      store.close();
    },
  };
}
