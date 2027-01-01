/**
 * 测试用账号系统：持有一把私钥，签发网关能验证的短期访问令牌。
 * 与真实账号系统的边界相同（只交出公钥），所以测试走的是生产的验证路径，没有旁路。
 */
import {
  SignJWT,
  calculateJwkThumbprint,
  exportJWK,
  exportPKCS8,
  generateKeyPair,
  type JSONWebKeySet,
} from "jose";

export interface TestIdentityProvider {
  readonly issuer: string;
  readonly audience: string;
  readonly jwks: JSONWebKeySet;
  /** 扮演编排方时，交给真实的编排方程序使用。 */
  readonly privateKeyPem: string;
  /** 签发一枚令牌；缺省拥有全部权限、一小时有效。 */
  readonly issue: (
    accountId: string,
    opts?: { readonly scope?: string; readonly ttlSeconds?: number; readonly audience?: string },
  ) => Promise<string>;
}

const ALL_SCOPES = "agent.read agent.write agent.approve agent.endpoint agent.manage";

/** 也可用来扮演云端编排方，此时须给出与账号系统不同的签发方和受众。 */
export async function createTestIdentityProvider(
  opts: { readonly issuer?: string; readonly audience?: string; readonly now?: () => number } = {},
): Promise<TestIdentityProvider> {
  const { publicKey, privateKey } = await generateKeyPair("EdDSA", { extractable: true });
  const publicJwk = await exportJWK(publicKey);
  const kid = await calculateJwkThumbprint(publicJwk);
  const issuer = opts.issuer ?? "https://identity.test";
  const audience = opts.audience ?? "agent-gateway";
  return {
    issuer,
    audience,
    jwks: { keys: [{ ...publicJwk, kid, alg: "EdDSA", use: "sig" }] },
    privateKeyPem: await exportPKCS8(privateKey),
    issue: (accountId, token) => {
      const nowSeconds = Math.floor((opts.now ?? Date.now)() / 1_000);
      return new SignJWT({ scope: token?.scope ?? ALL_SCOPES })
        .setProtectedHeader({ alg: "EdDSA", kid })
        .setIssuer(issuer)
        .setAudience(token?.audience ?? audience)
        .setSubject(accountId)
        .setIssuedAt(nowSeconds)
        .setExpirationTime(nowSeconds + (token?.ttlSeconds ?? 3_600))
        .sign(privateKey);
    },
  };
}
