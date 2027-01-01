/**
 * 一个 cloudfs 会话的访问令牌（规范 §6.7 第 6 点）：由共享密钥与会话名算出，只能访问这一个会话，
 * 因此节点泄露一个大脑的令牌不会波及其他大脑。签发方与本服务各自计算，不需要保存或同步。
 *
 * 令牌不过期：旧大脑由任期拒绝，不靠令牌失效。
 */
import { createHmac, timingSafeEqual } from "node:crypto";

const MIN_SECRET_BYTES = 32;

export function sessionToken(secret: string, session: string): string {
  return sign(secret, `cloudfs-session:${session}`);
}

/** 永久结束这一个会话的令牌。只有编排方会算，从不交给节点，所以大脑或节点泄露的令牌不能结束会话。 */
export function endSessionToken(secret: string, session: string): string {
  return sign(secret, `cloudfs-end-session:${session}`);
}

function sign(secret: string, text: string): string {
  if (Buffer.byteLength(secret) < MIN_SECRET_BYTES) {
    throw new Error(`The cloudfs secret must have at least ${MIN_SECRET_BYTES} bytes`);
  }
  return createHmac("sha256", secret).update(text).digest("base64url");
}

export function isToken(expectedToken: string, presented: string): boolean {
  const expected = Buffer.from(expectedToken);
  const given = Buffer.from(presented);
  return given.length === expected.length && timingSafeEqual(given, expected);
}
