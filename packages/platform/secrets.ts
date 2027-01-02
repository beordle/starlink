/**
 * 基于 `effect/Redacted` 的凭据类型封装与遥测脱敏原语。
 *
 * 所有服务内保存的敏感令牌与密钥（`metricsToken`、`cloudfsSecret`、`nodeSecret`、
 * `accessToken`、`engineEnv` 等）统一以 `SecretString`（`Redacted.Redacted<string>`）流转：
 * - 任何意外的 `String(secret)`、`JSON.stringify`、Effect `Logger` 或 Span 属性写入均只输出 `<redacted>`；
 * - 只有显式调用 `unwrapSecret` / `timingSafeEqualSecret` 才能在最终边界读取明文；
 * - 配合 `sanitizeTelemetryValue` 在 `Tracer` 与日志层做二次兜底，杜绝敏感键意外外泄。
 */
import { timingSafeEqual } from "node:crypto";

import * as Redacted from "effect/Redacted";

export type SecretString = Redacted.Redacted<string>;

/** 将明文包装为不可打印的 `Redacted<string>`。 */
export function makeSecret(value: string, label?: string): SecretString {
  return label !== undefined ? Redacted.make(value, { label }) : Redacted.make(value);
}

/** 将可选明文包装为可选 `Redacted<string>`；空字符串视为未配置。 */
export function makeOptionalSecret(
  value: string | SecretString | undefined,
  label?: string,
): SecretString | undefined {
  if (value === undefined) return undefined;
  if (Redacted.isRedacted(value)) {
    return Redacted.value(value).length > 0 ? value : undefined;
  }
  return value.length > 0 ? makeSecret(value, label) : undefined;
}

/** 显式解封凭据明文（仅限最终鉴权/签发/外发边界调用）。 */
export function unwrapSecret(secret: SecretString | string): string {
  return Redacted.isRedacted(secret) ? Redacted.value(secret) : secret;
}

/** 以恒定时间比较 `SecretString` 与外部输入明文，避免时序侧信道。 */
export function timingSafeEqualSecret(expected: SecretString, actual: string): boolean {
  const a = Buffer.from(Redacted.value(expected), "utf8");
  const b = Buffer.from(actual, "utf8");
  if (a.byteLength !== b.byteLength) return false;
  return timingSafeEqual(a, b);
}

/** 立即抹除内存中的 `Redacted` 引用（服务关闭或密钥轮换后使用）。 */
export function wipeSecret(secret: SecretString): void {
  Redacted.wipeUnsafe(secret);
}

/** 将键值字典中的全部值包装为 `SecretString`（用于 `engineEnv` / `storageCredentials` 等）。 */
export function redactRecord(
  record: Readonly<Record<string, string>>,
  labelPrefix?: string,
): Readonly<Record<string, SecretString>> {
  const out: Record<string, SecretString> = Object.create(null);
  for (const [k, v] of Object.entries(record)) {
    out[k] = makeSecret(v, labelPrefix ? `${labelPrefix}.${k}` : k);
  }
  return out;
}

const FORBIDDEN_TELEMETRY_KEY =
  /(?:^|[._-])(?:token|secret|password|passwd|authorization|cookie|private.?key|api.?key|credential|accountid|agentid|account_id|agent_id)(?:$|[._-])/i;

/**
 * 遥测属性（Span / 结构化日志）二次脱敏守卫：
 * - 任何 `Redacted` 对象一律转为 `"<redacted>"`；
 * - 任何命中敏感键名的属性一律替换为 `"<redacted>"`；
 * - 嵌套普通对象与数组递归脱敏。
 */
export function sanitizeTelemetryValue(key: string, value: unknown, depth = 0): unknown {
  if (FORBIDDEN_TELEMETRY_KEY.test(key)) {
    return "<redacted>";
  }
  if (Redacted.isRedacted(value)) {
    return "<redacted>";
  }
  if (depth >= 4 || value === null || typeof value !== "object") {
    return value;
  }
  if (Array.isArray(value)) {
    return value.map((item) => sanitizeTelemetryValue("item", item, depth + 1));
  }
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
    out[k] = sanitizeTelemetryValue(k, v, depth + 1);
  }
  return out;
}
