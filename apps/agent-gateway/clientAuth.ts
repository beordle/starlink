/**
 * 客户端身份验证（规范 §6.3）。
 *
 * 网关是资源服务器：它只验证账号系统签发的短期访问令牌，自己不签发、不保存用户凭证。
 * 账号系统对外只需提供公钥（JWKS），因此更换登录方式不影响网关。
 */
import * as fs from "node:fs";
import * as Effect from "effect/Effect";
import {
  createLocalJWKSet,
  createRemoteJWKSet,
  errors as joseErrors,
  jwtVerify,
  type JSONWebKeySet,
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

export function makeJwtClientAuthenticator(opts: {
  /** 内联公钥集，或账号系统的 JWKS 地址。 */
  readonly jwks: JSONWebKeySet | URL;
  readonly issuer: string;
  readonly audience: string;
}): ClientAuthenticator {
  const keys: JWTVerifyGetKey =
    opts.jwks instanceof URL ? createRemoteJWKSet(opts.jwks) : createLocalJWKSet(opts.jwks);
  return {
    authenticate: (accessToken) =>
      Effect.tryPromise({
        try: async () => {
          const { payload } = await jwtVerify(accessToken, keys, {
            issuer: opts.issuer,
            audience: opts.audience,
            algorithms: ALLOWED_ALGORITHMS,
            requiredClaims: ["sub", "exp"],
          });
          const accountId = payload.sub;
          if (typeof accountId !== "string" || accountId.length === 0) {
            throw unauthenticated("Access token has no subject");
          }
          assertRoutingIdentifierBounds("accountId", accountId);
          const granted = new Set(
            typeof payload["scope"] === "string" ? payload["scope"].split(" ") : [],
          );
          const email = payload["email"];
          return {
            accountId,
            verifiedEmail:
              payload["email_verified"] === true && typeof email === "string" ? email : undefined,
            scopes: new Set<ClientScope>(CLIENT_SCOPES.filter((scope) => granted.has(scope))),
            expiresAtMs: payload.exp! * 1_000,
          };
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

export const authenticateBearer = (
  authenticator: ClientAuthenticator,
  authorizationHeader: string | undefined,
): Effect.Effect<ClientPrincipal, ProtocolInvariantError> => {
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
