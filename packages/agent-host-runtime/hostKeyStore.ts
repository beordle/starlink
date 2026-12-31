/**
 * 宿主机私钥的唯一持有者（规范 §6.6）。私钥绝不写入 Host SQLite，否则会随备份与快照扩散。
 */
import { createHash } from "node:crypto";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";

import { SignJWT, calculateJwkThumbprint, exportJWK, generateKeyPair, importJWK, type JWK } from "jose";

import {
  ProtocolInvariantError,
  type AGENT_JWS_TYPE,
  type AgentPublicJwk,
} from "@starlink/gateway-contracts";

export interface HostKey {
  readonly credentialId: string;
  readonly publicJwk: AgentPublicJwk;
  readonly privateJwk: JWK;
  readonly createdAtMs: number;
}

/** 已发起但尚未完成的登记；进程中断后凭它继续，不必让用户重新批准。 */
export interface PendingEnrollment {
  readonly key: HostKey;
  readonly enrollmentId: string;
  readonly userCode: string;
  readonly audience: string;
  readonly pollIntervalMs: number;
  readonly expiresAtMs: number;
  readonly needsDisasterRecovery: boolean;
}

export interface HostKeys {
  readonly active: HostKey | null;
  /** 已持久化、尚未得到网关确认的新密钥。 */
  readonly pendingRotation: HostKey | null;
  readonly pendingEnrollment: PendingEnrollment | null;
  /** 云端托管：正在兑换的启动授权（只存哈希）及其密钥。 */
  readonly pendingLaunch: { readonly key: HostKey; readonly grantHash: string } | null;
  /** 云端托管：`active` 由哪份启动授权换来。 */
  readonly redeemedGrantHash: string | null;
}

export interface HostKeyStore {
  readonly load: () => HostKeys;
  /** 合并写入；返回时必须已经落盘。 */
  readonly update: (patch: Partial<HostKeys>) => void;
}

export const NO_KEYS: HostKeys = {
  active: null,
  pendingRotation: null,
  pendingEnrollment: null,
  pendingLaunch: null,
  redeemedGrantHash: null,
};

export async function generateHostKey(nowMs: number): Promise<HostKey> {
  const { publicKey, privateKey } = await generateKeyPair("EdDSA", { extractable: true });
  const { x } = await exportJWK(publicKey);
  const publicJwk: AgentPublicJwk = { kty: "OKP", crv: "Ed25519", x: x! };
  return {
    credentialId: await calculateJwkThumbprint(publicJwk, "sha256"),
    publicJwk,
    privateJwk: await exportJWK(privateKey),
    createdAtMs: nowMs,
  };
}

/** `identifyBy`：已登记的密钥用 `kid` 指明凭证，尚未登记的密钥附上公钥本身。 */
export async function signWithHostKey<Claims extends { readonly aud: string }>(
  key: HostKey,
  type: (typeof AGENT_JWS_TYPE)[keyof typeof AGENT_JWS_TYPE],
  identifyBy: "kid" | "jwk",
  claims: Claims,
): Promise<string> {
  return new SignJWT({ ...claims })
    .setProtectedHeader({
      alg: "EdDSA",
      typ: type,
      ...(identifyBy === "kid" ? { kid: key.credentialId } : { jwk: key.publicJwk }),
    })
    .sign(await importJWK(key.privateJwk, "EdDSA"));
}

/** 按数据库路径区分，放在数据目录之外：只复制数据库的人得不到密钥。 */
export function defaultKeyFilePath(dbPath: string): string {
  const stateHome = process.env["XDG_STATE_HOME"] || path.join(os.homedir(), ".local", "state");
  const name = createHash("sha256").update(path.resolve(dbPath)).digest("hex").slice(0, 32);
  return path.join(stateHome, "starlink", "host-keys", `${name}.json`);
}

export function makeFileHostKeyStore(filePath: string): HostKeyStore {
  const load = (): HostKeys => {
    let text: string;
    try {
      if (process.platform !== "win32" && (fs.statSync(filePath).mode & 0o077) !== 0) {
        throw new ProtocolInvariantError(
          "HOST_KEY_FILE_EXPOSED",
          `${filePath} must be readable only by its owner (chmod 600)`,
          false,
        );
      }
      text = fs.readFileSync(filePath, "utf8");
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === "ENOENT") return NO_KEYS;
      throw err;
    }
    return { ...NO_KEYS, ...(JSON.parse(text) as Partial<HostKeys>) };
  };

  return {
    load,
    update: (patch) => {
      const next = JSON.stringify({ ...load(), ...patch });
      const dir = path.dirname(filePath);
      fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
      const tmp = `${filePath}.${process.pid}.tmp`;
      fs.rmSync(tmp, { force: true });
      const fd = fs.openSync(tmp, "wx", 0o600);
      try {
        fs.writeFileSync(fd, next);
        fs.fsyncSync(fd);
      } finally {
        fs.closeSync(fd);
      }
      fs.renameSync(tmp, filePath);
      if (process.platform !== "win32") {
        const dirFd = fs.openSync(dir, "r");
        try {
          fs.fsyncSync(dirFd);
        } finally {
          fs.closeSync(dirFd);
        }
      }
    },
  };
}
