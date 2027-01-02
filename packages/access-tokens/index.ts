/**
 * 验证访问令牌（规范 §6.3），网关与云端编排方共用。
 *
 * 两者都是资源服务器：只验证账号系统签发的短期访问令牌，自己不签发、不保存用户凭证。
 * 账号系统对外只需提供公钥（JWKS），因此更换登录方式不影响它们。
 */
import * as fs from "node:fs";
import * as Cache from "effect/Cache";
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import {
  createLocalJWKSet,
  createRemoteJWKSet,
  customFetch,
  errors as joseErrors,
  jwtVerify,
  type JSONWebKeySet,
  type JWTPayload,
  type JWTVerifyGetKey,
} from "jose";

import {
  CLIENT_SCOPES,
  ProtocolInvariantError,
  assertRoutingIdentifierBounds,
  type ClientPrincipal,
  type ClientScope,
} from "@starlink/gateway-contracts";
import { livePlatform } from "@starlink/platform";

export interface ClientAuthenticator {
  readonly authenticate: (
    accessToken: string,
  ) => Effect.Effect<ClientPrincipal, ProtocolInvariantError>;
}

/** 只接受非对称签名：验证方拿到公钥后不应具备签发能力。 */
const ALLOWED_ALGORITHMS = ["EdDSA", "Ed25519", "ES256", "RS256", "PS256"];
const MAX_BEARER_TOKEN_BYTES = 16 * 1024;
const DEFAULT_JWKS_TIMEOUT_MS = 5_000;
const DEFAULT_JWKS_MAX_BYTES = 256 * 1024;
const DEFAULT_JWKS_CACHE_TTL_MS = 5_000;
const DEFAULT_JWKS_CACHE_CAPACITY = 32;

/** 这些错误说明公钥取不到，而不是令牌有问题，客户端应当重试而不是要求重新登录。 */
const isKeySourceFailure = (err: unknown): boolean =>
  !(err instanceof joseErrors.JOSEError) ||
  err instanceof joseErrors.JWKSTimeout ||
  err instanceof joseErrors.JWKSInvalid ||
  err.code === "ERR_JOSE_GENERIC";

const unauthenticated = (message: string): ProtocolInvariantError =>
  new ProtocolInvariantError("UNAUTHENTICATED", message, false);

interface CachedJwksResponse {
  readonly body: Uint8Array;
  readonly status: number;
  readonly statusText: string;
  readonly headers: readonly [string, string][];
}

/** 有界读取远端 JWKS，并用 `effect/Cache` 做有界容量 + 短 TTL 单飞去重，防止密钥轮换并发惊群；独立超时与 `redirect: "error"` 阻断跨请求信号污染与 302 SSRF。 */
function makeBoundedJwksFetch(
  baseFetch: typeof fetch,
  maxBytes: number,
  timeoutMs: number,
  clock: Clock.Clock,
  cacheTtlMs = DEFAULT_JWKS_CACHE_TTL_MS,
) {
  const fetchRaw = (url: string): Effect.Effect<CachedJwksResponse, Error> =>
    Effect.tryPromise({
      try: async (signal) => {
        const res = await baseFetch(url, { redirect: "error", signal });
        const contentLengthHeader = res.headers.get("content-length");
        if (contentLengthHeader !== null) {
          const declared = Number(contentLengthHeader);
          if (Number.isFinite(declared) && declared > maxBytes) {
            await res.body?.cancel().catch(() => {});
            throw new Error(`JWKS response Content-Length (${declared}) exceeds limit (${maxBytes})`);
          }
        }
        const headers = [...res.headers.entries()];
        if (!res.body) {
          return { body: new Uint8Array(0), status: res.status, statusText: res.statusText, headers };
        }
        const reader = res.body.getReader();
        const chunks: Uint8Array[] = [];
        let total = 0;
        try {
          for (;;) {
            const { done, value } = await reader.read();
            if (done) break;
            if (!value) continue;
            total += value.byteLength;
            if (total > maxBytes) {
              await reader.cancel().catch(() => {});
              throw new Error(`JWKS response body exceeds limit (${maxBytes} bytes)`);
            }
            chunks.push(value);
          }
        } finally {
          reader.releaseLock();
        }
        const merged = new Uint8Array(total);
        let offset = 0;
        for (const chunk of chunks) {
          merged.set(chunk, offset);
          offset += chunk.byteLength;
        }
        return { body: merged, status: res.status, statusText: res.statusText, headers };
      },
      catch: (err) => (err instanceof Error ? err : new Error(String(err))),
    }).pipe(
      Effect.timeoutOption(Duration.millis(timeoutMs)),
      Effect.flatMap((opt) =>
        opt._tag === "Some"
          ? Effect.succeed(opt.value)
          : Effect.fail(new Error(`JWKS fetch timed out after ${timeoutMs}ms`)),
      ),
    );

  const jwksRuntime = ManagedRuntime.make(Layer.succeed(Clock.Clock, clock));
  const cache = jwksRuntime.runSync(
    Cache.make<string, CachedJwksResponse, Error>({
      capacity: DEFAULT_JWKS_CACHE_CAPACITY,
      timeToLive: Duration.millis(cacheTtlMs),
      lookup: (url) => fetchRaw(url),
    }),
  );

  return async (url: string, _options?: RequestInit): Promise<Response> => {
    const entry = await jwksRuntime.runPromise(
      Cache.get(cache, url).pipe(
        Effect.tapCause(() => Cache.invalidate(cache, url)),
      ),
    );
    return new Response(new Uint8Array(entry.body), {
      status: entry.status,
      statusText: entry.statusText,
      headers: [...entry.headers],
    });
  };
}

export interface JwtIssuerConfig {
  /** 内联公钥集，或签发方的 JWKS 地址。 */
  readonly jwks: JSONWebKeySet | URL;
  readonly issuer: string;
  readonly audience: string;
  /** 拉取远端 JWKS 的超时（默认 5 秒）。 */
  readonly jwksTimeoutMs?: number;
  /** 远端 JWKS 响应体上限（默认 256 KiB）。 */
  readonly jwksMaxBytes?: number;
  /** 自定义网络拉取函数（默认经 `@starlink/platform` 的 `livePlatform.network.fetch`）。 */
  readonly jwksFetch?: typeof fetch;
  /** 可选平台时钟（默认 `@starlink/platform` 的 `livePlatform.timers.clock`）。 */
  readonly clock?: Clock.Clock;
}

/** 验证签发方、受众、签名与有效期，并把失败归为“令牌无效”或“暂时取不到公钥”。 */
export function makeJwtVerifier<Principal>(
  opts: JwtIssuerConfig,
  toPrincipal: (subject: string, claims: JWTPayload) => Principal,
): (accessToken: string) => Effect.Effect<Principal, ProtocolInvariantError> {
  const timeoutDuration = opts.jwksTimeoutMs ?? DEFAULT_JWKS_TIMEOUT_MS;
  const maxBytes = opts.jwksMaxBytes ?? DEFAULT_JWKS_MAX_BYTES;
  const baseFetch = opts.jwksFetch ?? livePlatform.network.fetch;
  const jwksClock = opts.clock ?? livePlatform.timers.clock;
  const keys: JWTVerifyGetKey =
    opts.jwks instanceof URL
      ? createRemoteJWKSet(opts.jwks, {
          timeoutDuration,
          [customFetch]: makeBoundedJwksFetch(baseFetch, maxBytes, timeoutDuration, jwksClock),
        })
      : createLocalJWKSet(opts.jwks);
  return (accessToken) => {
    if (
      typeof accessToken !== "string" ||
      accessToken.length === 0 ||
      Buffer.byteLength(accessToken, "utf8") > MAX_BEARER_TOKEN_BYTES
    ) {
      return Effect.fail(unauthenticated("Access token is missing or exceeds maximum length"));
    }
    return Effect.flatMap(Clock.currentTimeMillis, (nowMs) =>
      Effect.tryPromise({
        try: async () => {
          const { payload } = await jwtVerify(accessToken, keys, {
            issuer: opts.issuer,
            audience: opts.audience,
            algorithms: ALLOWED_ALGORITHMS,
            requiredClaims: ["sub", "exp"],
            currentDate: new Date(nowMs),
          });
          if (typeof payload.sub !== "string" || payload.sub.length === 0) {
            throw unauthenticated("Access token has no subject");
          }
          return toPrincipal(payload.sub, payload);
        },
        catch: (err) => {
          if (err instanceof ProtocolInvariantError) return err;
          return isKeySourceFailure(err)
            ? new ProtocolInvariantError(
                "AUTH_KEYS_UNAVAILABLE",
                "Cannot load the keys that verify access tokens",
                true,
              )
            : unauthenticated("Access token is invalid or expired");
        },
      }),
    );
  };
}

export function makeJwtClientAuthenticator(opts: JwtIssuerConfig): ClientAuthenticator {
  return {
    authenticate: makeJwtVerifier(opts, (accountId, claims) => {
      assertRoutingIdentifierBounds("accountId", accountId);
      const granted = new Set(typeof claims["scope"] === "string" ? claims["scope"].split(" ") : []);
      const email = claims["email"];
      return {
        accountId,
        verifiedEmail:
          claims["email_verified"] === true && typeof email === "string" ? email : undefined,
        scopes: new Set<ClientScope>(CLIENT_SCOPES.filter((scope) => granted.has(scope))),
        expiresAtMs: claims.exp! * 1_000,
      };
    }),
  };
}

/** `source` 是 JWKS 文件路径，或 https 地址（本机调试可用 http）。 */
export function loadJwks(source: string): JSONWebKeySet | URL {
  if (!/^https?:\/\//.test(source)) {
    return JSON.parse(fs.readFileSync(source, "utf8")) as JSONWebKeySet;
  }
  const url = new URL(source);
  if (url.protocol !== "https:" && !["localhost", "127.0.0.1", "[::1]"].includes(url.hostname)) {
    throw new Error("JWKS URL must use https");
  }
  return url;
}

export function bearerToken(authorizationHeader: string | undefined): string | null {
  if (!authorizationHeader || authorizationHeader.length > MAX_BEARER_TOKEN_BYTES + 16) {
    return null;
  }
  const token = /^Bearer +([A-Za-z0-9._~+/=-]+)$/i.exec(authorizationHeader)?.[1] ?? null;
  if (token === null || token.length > MAX_BEARER_TOKEN_BYTES) return null;
  return token;
}

export const authenticateBearer = <Principal>(
  authenticator: {
    readonly authenticate: (token: string) => Effect.Effect<Principal, ProtocolInvariantError>;
  },
  authorizationHeader: string | undefined,
): Effect.Effect<Principal, ProtocolInvariantError> => {
  const token = bearerToken(authorizationHeader);
  return token === null
    ? Effect.fail(unauthenticated("Missing bearer access token"))
    : authenticator.authenticate(token);
};

/** 鉴权类错误对应的 HTTP 状态；其余错误由调用方自行决定。 */
export function authHttpStatus(err: ProtocolInvariantError): 401 | 403 | 503 | null {
  switch (err.code) {
    case "UNAUTHENTICATED":
    case "AUTH_EXPIRED":
      return 401;
    case "INSUFFICIENT_SCOPE":
    case "AUTH_FORBIDDEN":
      return 403;
    case "AUTH_KEYS_UNAVAILABLE":
      return 503;
    default:
      return null;
  }
}
