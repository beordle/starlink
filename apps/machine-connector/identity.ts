/** 这台机器的身份与密钥都保存在一个目录里，只有所有者可读（规范 §6.6、§6.7）。 */
import { randomBytes } from "node:crypto";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";

import {
  makeFileHostKeyStore,
  pairWithGateway,
  type HostKeyStore,
  type PairingOptions,
} from "@starlink/device-identity";
import { ProtocolInvariantError } from "@starlink/gateway-contracts";

export interface MachineIdentity {
  readonly machineId: string;
  readonly accountId: string;
}

export const defaultStateDir = (): string =>
  path.join(
    process.env["XDG_STATE_HOME"] || path.join(os.homedir(), ".local", "state"),
    "starlink",
    "machine",
  );

export const machineKeyStore = (stateDir: string): HostKeyStore =>
  makeFileHostKeyStore(path.join(stateDir, "key.json"));

const identityFile = (stateDir: string): string => path.join(stateDir, "identity.json");

export function readMachineIdentity(stateDir: string): MachineIdentity | null {
  const file = identityFile(stateDir);
  let text: string;
  try {
    if (process.platform !== "win32" && (fs.statSync(file).mode & 0o077) !== 0) {
      throw new ProtocolInvariantError(
        "MACHINE_IDENTITY_FILE_EXPOSED",
        `${file} must be readable only by its owner (chmod 600)`,
        false,
      );
    }
    text = fs.readFileSync(file, "utf8");
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === "ENOENT") return null;
    throw err;
  }
  const parsed = JSON.parse(text) as unknown;
  if (
    !parsed ||
    typeof parsed !== "object" ||
    Array.isArray(parsed) ||
    typeof (parsed as Record<string, unknown>)["machineId"] !== "string" ||
    ((parsed as Record<string, unknown>)["machineId"] as string).length === 0 ||
    typeof (parsed as Record<string, unknown>)["accountId"] !== "string" ||
    ((parsed as Record<string, unknown>)["accountId"] as string).length === 0
  ) {
    throw new ProtocolInvariantError(
      "MACHINE_IDENTITY_CORRUPT",
      `${file} is not a valid machine identity record`,
      false,
    );
  }
  return {
    machineId: (parsed as Record<string, string>)["machineId"]!,
    accountId: (parsed as Record<string, string>)["accountId"]!,
  };
}

export function requireMachineIdentity(stateDir: string): MachineIdentity {
  const identity = readMachineIdentity(stateDir);
  if (identity) return identity;
  throw new ProtocolInvariantError(
    "MACHINE_NOT_ENROLLED",
    "This machine is not paired with an account; run the enroll command first",
    false,
  );
}

/** 可重复运行；已经登记过时沿用原来的 `machineId`，绑定关系因此保留。 */
export async function enrollMachine(
  opts: Omit<PairingOptions, "keyStore"> & { readonly stateDir: string },
): Promise<MachineIdentity> {
  const { stateDir } = opts;
  fs.mkdirSync(stateDir, { recursive: true, mode: 0o700 });
  const existing = readMachineIdentity(stateDir);
  const { agentId: machineId, accountId } = await pairWithGateway({
    ...opts,
    keyStore: machineKeyStore(stateDir),
    kind: "machine",
    existingId: existing?.machineId,
    ownerAccountId: existing?.accountId,
    saveIdentity: (enrolled) => {
      const identity: MachineIdentity = {
        machineId: enrolled.agentId,
        accountId: enrolled.accountId,
      };
      const file = identityFile(stateDir);
      const tmp = `${file}.${process.pid}.${randomBytes(4).toString("hex")}.tmp`;
      const fd = fs.openSync(tmp, "wx", 0o600);
      try {
        fs.writeFileSync(fd, JSON.stringify(identity), "utf8");
        fs.fsyncSync(fd);
      } catch (err) {
        fs.closeSync(fd);
        fs.rmSync(tmp, { force: true });
        throw err;
      }
      fs.closeSync(fd);
      fs.renameSync(tmp, file);
    },
  });
  return { machineId, accountId };
}
