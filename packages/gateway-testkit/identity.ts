/**
 * 测试用账号系统：持有一把私钥，签发网关能验证的短期访问令牌。
 * 与真实账号系统的边界相同（只交出公钥），所以测试走的是生产的验证路径，没有旁路。
 */
import { SignJWT, exportJWK, generateKeyPair, type JSONWebKeySet } from "jose";

export interface TestIdentityProvider {
  readonly issuer: string;
  readonly audience: string;
  readonly jwks: JSONWebKeySet;
  /** 签发一枚令牌；缺省拥有全部权限、一小时有效。 */
  readonly issue: (
    accountId: string,
    opts?: { readonly scope?: string; readonly ttlSeconds?: number; readonly audience?: string },
  ) => Promise<string>;
}

const ALL_SCOPES = "agent.read agent.write agent.approve agent.endpoint agent.manage";

export async function createTestIdentityProvider(): Promise<TestIdentityProvider> {
  const { publicKey, privateKey } = await generateKeyPair("EdDSA");
  const kid = "test-key-1";
  const issuer = "https://identity.test";
  const audience = "agent-gateway";
  return {
    issuer,
    audience,
    jwks: { keys: [{ ...(await exportJWK(publicKey)), kid, alg: "EdDSA", use: "sig" }] },
    issue: (accountId, opts) =>
      new SignJWT({ scope: opts?.scope ?? ALL_SCOPES })
        .setProtectedHeader({ alg: "EdDSA", kid })
        .setIssuer(issuer)
        .setAudience(opts?.audience ?? audience)
        .setSubject(accountId)
        .setIssuedAt()
        .setExpirationTime(Math.floor(Date.now() / 1_000) + (opts?.ttlSeconds ?? 3_600))
        .sign(privateKey),
  };
}
