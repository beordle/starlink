/**
 * 信箱正文静态信封加密（规范 §6.5）：
 * - 每条指令使用随机 256-bit DEK 以 AES-256-GCM 加密，并把 `(accountId, agentId, clientCommandId)`
 *   绑定为 AAD，防止数据库内跨账号/跨 Agent/跨指令密文调包。
 * - DEK 通过可插拔的 `MailboxKekProvider`（本地主密钥或外部 KMS）包裹，支持多版本 KEK 零停机轮换。
 * - `mailbox_commands` 的定序与路由列保持明文，不影响 §6.2 排队语义（T144）。
 */
import { createCipheriv, createDecipheriv, randomBytes } from "node:crypto";
import * as fs from "node:fs";

import { ProtocolInvariantError } from "@starlink/gateway-contracts";

const ENVELOPE_VERSION = 1 as const;
const ENVELOPE_ALG = "AES-256-GCM" as const;
const DEK_BYTES = 32;
const IV_BYTES = 12;
const TAG_BYTES = 16;

export interface MailboxEnvelopeAad {
  readonly accountId: string;
  readonly agentId: string;
  readonly clientCommandId: string;
}

export interface MailboxCipherEnvelope {
  readonly v: typeof ENVELOPE_VERSION;
  readonly alg: typeof ENVELOPE_ALG;
  readonly keyId: string;
  readonly wrappedDek: string;
  readonly iv: string;
  readonly tag: string;
  readonly ciphertext: string;
}

/** KMS 兼容的密钥加密密钥（KEK）抽象：生产环境可替换为云 KMS，本地部署可用 `AesGcmKekProvider`。 */
export interface MailboxKekProvider {
  readonly activeKeyId: string;
  wrapDataKey(dek: Buffer): { readonly keyId: string; readonly wrappedDek: string };
  unwrapDataKey(keyId: string, wrappedDek: string): Buffer;
}

export interface MailboxCipher {
  encrypt(plaintext: string, aad: MailboxEnvelopeAad): string;
  decrypt(stored: string, aad: MailboxEnvelopeAad): string;
}

const decryptError = (detail: string): ProtocolInvariantError =>
  new ProtocolInvariantError("MAILBOX_DECRYPT_FAILED", detail, false);

const serializeAad = (aad: MailboxEnvelopeAad): Buffer =>
  Buffer.from(`${aad.accountId}\u0000${aad.agentId}\u0000${aad.clientCommandId}`, "utf8");

const normalizeKeyBytes = (key: Buffer | string, keyId: string): Buffer => {
  const buf = typeof key === "string" ? Buffer.from(key, "base64") : key;
  if (buf.byteLength !== DEK_BYTES) {
    throw new ProtocolInvariantError(
      "MAILBOX_KEY_INVALID",
      `Mailbox KEK '${keyId}' must be exactly ${DEK_BYTES} bytes (got ${buf.byteLength})`,
      false,
    );
  }
  return buf;
};

/** 基于 `node:crypto` AES-256-GCM 的本地 KEK 实现，支持多版本 `keys` 密钥轮换。 */
export class AesGcmKekProvider implements MailboxKekProvider {
  readonly activeKeyId: string;
  private readonly keys = new Map<string, Buffer>();

  constructor(opts: {
    readonly activeKeyId: string;
    readonly keys: Readonly<Record<string, Buffer | string>>;
  }) {
    for (const [id, raw] of Object.entries(opts.keys)) {
      if (!id) throw new ProtocolInvariantError("MAILBOX_KEY_INVALID", "Empty keyId", false);
      this.keys.set(id, normalizeKeyBytes(raw, id));
    }
    if (!this.keys.has(opts.activeKeyId)) {
      throw new ProtocolInvariantError(
        "MAILBOX_KEY_INVALID",
        `Active mailbox keyId '${opts.activeKeyId}' not present in keyring`,
        false,
      );
    }
    this.activeKeyId = opts.activeKeyId;
  }

  wrapDataKey(dek: Buffer): { readonly keyId: string; readonly wrappedDek: string } {
    const kek = this.keys.get(this.activeKeyId)!;
    const iv = randomBytes(IV_BYTES);
    const cipher = createCipheriv("aes-256-gcm", kek, iv);
    cipher.setAAD(Buffer.from(`starlink-mailbox-dek:${this.activeKeyId}`, "utf8"));
    const enc = Buffer.concat([cipher.update(dek), cipher.final()]);
    const tag = cipher.getAuthTag();
    return {
      keyId: this.activeKeyId,
      wrappedDek: Buffer.concat([iv, tag, enc]).toString("base64"),
    };
  }

  unwrapDataKey(keyId: string, wrappedDek: string): Buffer {
    const kek = this.keys.get(keyId);
    if (!kek) {
      throw decryptError(`Unknown mailbox KEK keyId '${keyId}'`);
    }
    const packed = Buffer.from(wrappedDek, "base64");
    if (packed.byteLength !== IV_BYTES + TAG_BYTES + DEK_BYTES) {
      throw decryptError("Malformed wrapped DEK length");
    }
    const iv = packed.subarray(0, IV_BYTES);
    const tag = packed.subarray(IV_BYTES, IV_BYTES + TAG_BYTES);
    const enc = packed.subarray(IV_BYTES + TAG_BYTES);
    try {
      const decipher = createDecipheriv("aes-256-gcm", kek, iv);
      decipher.setAAD(Buffer.from(`starlink-mailbox-dek:${keyId}`, "utf8"));
      decipher.setAuthTag(tag);
      return Buffer.concat([decipher.update(enc), decipher.final()]);
    } catch {
      throw decryptError(`Failed to unwrap DEK with keyId '${keyId}'`);
    }
  }
}

const isEnvelope = (value: unknown): value is MailboxCipherEnvelope => {
  if (!value || typeof value !== "object") return false;
  const v = value as Record<string, unknown>;
  return (
    v["v"] === ENVELOPE_VERSION &&
    v["alg"] === ENVELOPE_ALG &&
    typeof v["keyId"] === "string" &&
    v["keyId"].length > 0 &&
    typeof v["wrappedDek"] === "string" &&
    typeof v["iv"] === "string" &&
    typeof v["tag"] === "string" &&
    typeof v["ciphertext"] === "string"
  );
};

export class EnvelopeMailboxCipher implements MailboxCipher {
  private readonly kek: MailboxKekProvider;
  private readonly allowPlaintextMigration: boolean;

  constructor(
    kek: MailboxKekProvider,
    opts?: {
      /** 仅用于从旧明文库滚升到静态加密的过渡期；默认严格拒绝明文行。 */
      readonly allowPlaintextMigration?: boolean;
    },
  ) {
    this.kek = kek;
    this.allowPlaintextMigration = opts?.allowPlaintextMigration ?? false;
  }

  encrypt(plaintext: string, aad: MailboxEnvelopeAad): string {
    const dek = randomBytes(DEK_BYTES);
    const iv = randomBytes(IV_BYTES);
    const { keyId, wrappedDek } = this.kek.wrapDataKey(dek);
    const cipher = createCipheriv("aes-256-gcm", dek, iv);
    cipher.setAAD(serializeAad(aad));
    const ct = Buffer.concat([cipher.update(plaintext, "utf8"), cipher.final()]);
    const tag = cipher.getAuthTag();
    const envelope: MailboxCipherEnvelope = {
      v: ENVELOPE_VERSION,
      alg: ENVELOPE_ALG,
      keyId,
      wrappedDek,
      iv: iv.toString("base64"),
      tag: tag.toString("base64"),
      ciphertext: ct.toString("base64"),
    };
    return JSON.stringify(envelope);
  }

  decrypt(stored: string, aad: MailboxEnvelopeAad): string {
    let parsed: unknown;
    try {
      parsed = JSON.parse(stored);
    } catch {
      throw decryptError("Stored mailbox payload is not valid JSON");
    }
    if (!isEnvelope(parsed)) {
      if (this.allowPlaintextMigration && parsed && typeof parsed === "object" && "kind" in parsed) {
        return stored;
      }
      throw decryptError("Stored mailbox payload is not a valid encrypted envelope");
    }
    const dek = this.kek.unwrapDataKey(parsed.keyId, parsed.wrappedDek);
    const iv = Buffer.from(parsed.iv, "base64");
    const tag = Buffer.from(parsed.tag, "base64");
    const ct = Buffer.from(parsed.ciphertext, "base64");
    if (iv.byteLength !== IV_BYTES || tag.byteLength !== TAG_BYTES) {
      throw decryptError("Malformed AES-256-GCM IV or auth tag");
    }
    try {
      const decipher = createDecipheriv("aes-256-gcm", dek, iv);
      decipher.setAAD(serializeAad(aad));
      decipher.setAuthTag(tag);
      return Buffer.concat([decipher.update(ct), decipher.final()]).toString("utf8");
    } catch {
      throw decryptError("Mailbox ciphertext authentication failed");
    }
  }
}

/** 从本地 0600 密钥环 JSON 文件加载信箱加密器：`{ "activeKeyId": "k1", "keys": { "k1": "<base64-32B>" } }`。 */
export function loadMailboxCipherFromFile(filePath: string): EnvelopeMailboxCipher {
  if ((fs.statSync(filePath).mode & 0o077) !== 0) {
    throw new Error(`${filePath} holds mailbox encryption keys and must not be accessible to other users (chmod 600)`);
  }
  const parsed = JSON.parse(fs.readFileSync(filePath, "utf8")) as unknown;
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    throw new Error(`${filePath} must contain a JSON object`);
  }
  const raw = parsed as {
    activeKeyId?: unknown;
    keys?: unknown;
    allowPlaintextMigration?: unknown;
  };
  if (
    typeof raw.activeKeyId !== "string" ||
    raw.activeKeyId.length === 0 ||
    typeof raw.keys !== "object" ||
    raw.keys === null ||
    Array.isArray(raw.keys) ||
    Object.values(raw.keys).some((v) => typeof v !== "string" || v.length === 0) ||
    (raw.allowPlaintextMigration !== undefined && typeof raw.allowPlaintextMigration !== "boolean")
  ) {
    throw new Error(`${filePath} has invalid mailbox key ring schema`);
  }
  const kek = new AesGcmKekProvider({
    activeKeyId: raw.activeKeyId,
    keys: raw.keys as Record<string, string>,
  });
  return new EnvelopeMailboxCipher(kek, {
    allowPlaintextMigration: raw.allowPlaintextMigration,
  });
}
