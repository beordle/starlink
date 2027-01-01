/** 这台机器的身份与密钥都保存在一个目录里，只有所有者可读（规范 §6.6、§6.7）。 */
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
  try {
    return JSON.parse(fs.readFileSync(identityFile(stateDir), "utf8")) as MachineIdentity;
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === "ENOENT") return null;
    throw err;
  }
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
      fs.writeFileSync(`${file}.tmp`, JSON.stringify(identity), { mode: 0o600, flush: true });
      fs.renameSync(`${file}.tmp`, file);
    },
  });
  return { machineId, accountId };
}
