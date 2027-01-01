/**
 * 验证访问令牌（规范 §6.3），网关与云端编排方共用。
 *
 * 两者都是资源服务器：只验证账号系统签发的短期访问令牌，自己不签发、不保存用户凭证。
 * 账号系统对外只需提供公钥（JWKS），因此更换登录方式不影响它们。
 */
import * as fs from "node:fs";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import {
  createLocalJWKSet,
  createRemoteJWKSet,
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

export interface ClientAuthenticator {
  readonly authenticate: (
    accessToken: string,
  ) => Effect.Effect<ClientPrincipal, ProtocolInvariantError>;
}

/** 只接受非对称签名：验证方拿到公钥后不应具备签发能力。 */
const ALLOWED_ALGORITHMS = ["EdDSA", "Ed25519", "ES256", "RS256", "PS256"];

/** 这些错误说明公钥取不到，而不是令牌有问题，客户端应当重试而不是要求重新登录。 */
const isKeySourceFailure = (err: unknown): boolean =>
  !(err instanceof joseErrors.JOSEError) ||
  err instanceof joseErrors.JWKSTimeout ||
  err instanceof joseErrors.JWKSInvalid ||
  err.code === "ERR_JOSE_GENERIC";

const unauthenticated = (message: string): ProtocolInvariantError =>
  new ProtocolInvariantError("UNAUTHENTICATED", message, false);

export interface JwtIssuerConfig {
  /** 内联公钥集，或签发方的 JWKS 地址。 */
  readonly jwks: JSONWebKeySet | URL;
  readonly issuer: string;
  readonly audience: string;
}

/** 验证签发方、受众、签名与有效期，并把失败归为“令牌无效”或“暂时取不到公钥”。 */
export function makeJwtVerifier<Principal>(
  opts: JwtIssuerConfig,
  toPrincipal: (subject: string, claims: JWTPayload) => Principal,
): (accessToken: string) => Effect.Effect<Principal, ProtocolInvariantError> {
  const keys: JWTVerifyGetKey =
    opts.jwks instanceof URL ? createRemoteJWKSet(opts.jwks) : createLocalJWKSet(opts.jwks);
  return (accessToken) =>
    Effect.flatMap(Clock.currentTimeMillis, (nowMs) => Effect.tryPromise({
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
    }));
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
  return /^Bearer +([A-Za-z0-9._~+/=-]+)$/i.exec(authorizationHeader ?? "")?.[1] ?? null;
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
