/**
 * 验证宿主机的签名（规范 §6.6）。
 *
 * 签名不含时间声明：新鲜度来自网关下发的 `nonce` 或一次性的 `enrollmentId`，
 * 所以宿主机系统时钟不准不影响结果。
 */
import {
  calculateJwkThumbprint,
  decodeProtectedHeader,
  importJWK,
  jwtVerify,
  type JWTPayload,
} from "jose";

import {
  AGENT_JWS_TYPE,
  AGENT_KEY_ALGORITHMS,
  ProtocolInvariantError,
  type AgentPublicJwk,
} from "@starlink/gateway-contracts";

type AgentJwsType = (typeof AGENT_JWS_TYPE)[keyof typeof AGENT_JWS_TYPE];

export const invalidProof = (): ProtocolInvariantError =>
  new ProtocolInvariantError("AGENT_PROOF_INVALID", "Agent signature is invalid", false);

/** 只取公钥字段，丢弃对方多带的内容（包括误传的私钥）。 */
function publicPart(jwk: unknown): AgentPublicJwk {
  const k = (jwk ?? {}) as Record<string, unknown>;
  if (k["kty"] === "OKP" && k["crv"] === "Ed25519" && typeof k["x"] === "string") {
    return { kty: "OKP", crv: "Ed25519", x: k["x"] };
  }
  if (
    k["kty"] === "EC" &&
    k["crv"] === "P-256" &&
    typeof k["x"] === "string" &&
    typeof k["y"] === "string"
  ) {
    return { kty: "EC", crv: "P-256", x: k["x"], y: k["y"] };
  }
  throw invalidProof();
}

export const credentialIdOf = (jwk: AgentPublicJwk): Promise<string> =>
  calculateJwkThumbprint(jwk, "sha256");

const MAX_AGENT_JWS_BYTES = 16 * 1024;

function requireBoundedJws(jws: unknown): string {
  if (typeof jws !== "string" || jws.length === 0 || Buffer.byteLength(jws, "utf8") > MAX_AGENT_JWS_BYTES) {
    throw invalidProof();
  }
  return jws;
}

/** `kid`，即签名者声称使用的凭证；验签前不可信。 */
export function claimedCredentialId(jws: unknown): string {
  const token = requireBoundedJws(jws);
  try {
    const { kid } = decodeProtectedHeader(token);
    if (typeof kid === "string" && kid.length > 0 && kid.length <= 128) return kid;
  } catch {
    // 统一报告为签名无效。
  }
  throw invalidProof();
}

export async function verifyAgentJws(
  jws: unknown,
  opts: { readonly type: AgentJwsType; readonly audience: string; readonly publicKey: AgentPublicJwk },
): Promise<JWTPayload> {
  const token = requireBoundedJws(jws);
  try {
    const expectedAlg = opts.publicKey.kty === "OKP" ? "EdDSA" : "ES256";
    if (!AGENT_KEY_ALGORITHMS.includes(expectedAlg)) {
      throw invalidProof();
    }
    const key = await importJWK(opts.publicKey, expectedAlg);
    const { payload } = await jwtVerify(token, key, {
      typ: opts.type,
      audience: opts.audience,
      algorithms: [expectedAlg],
    });
    return payload;
  } catch {
    throw invalidProof();
  }
}

/** 验证由头部 `jwk` 自证持有私钥的签名，用于登记和轮换新公钥。 */
export async function verifySelfSignedJws(
  jws: unknown,
  opts: { readonly type: AgentJwsType; readonly audience: string },
): Promise<{
  readonly payload: JWTPayload;
  readonly publicKeyJwk: AgentPublicJwk;
  readonly credentialId: string;
}> {
  const token = requireBoundedJws(jws);
  let publicKeyJwk: AgentPublicJwk;
  try {
    publicKeyJwk = publicPart(decodeProtectedHeader(token).jwk);
  } catch {
    throw invalidProof();
  }
  const payload = await verifyAgentJws(token, { ...opts, publicKey: publicKeyJwk });
  return { payload, publicKeyJwk, credentialId: await credentialIdOf(publicKeyJwk) };
}
