/** 节点的访问令牌：由编排方的密钥与节点编号算出，只能代表这一个节点。不过期，怀疑泄露时更换密钥。 */
import { createHmac, timingSafeEqual } from "node:crypto";

const MIN_SECRET_BYTES = 32;

export function nodeToken(secret: string, nodeId: string): string {
  if (Buffer.byteLength(secret) < MIN_SECRET_BYTES) {
    throw new Error(`The node secret must have at least ${MIN_SECRET_BYTES} bytes`);
  }
  return createHmac("sha256", secret).update(`brain-node:${nodeId}`).digest("base64url");
}

export function isNodeToken(secret: string, nodeId: string, presented: string): boolean {
  const expected = Buffer.from(nodeToken(secret, nodeId));
  const given = Buffer.from(presented);
  return given.length === expected.length && timingSafeEqual(given, expected);
}
