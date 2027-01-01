import { execFile } from "node:child_process";
import { promisify } from "node:util";

import { ProtocolInvariantError } from "@starlink/gateway-contracts";

/** `codex --version` 的结果，例如 `codex-cli 0.180.0`。两端逐字比较。 */
export async function readCodexVersion(codexPath: string): Promise<string> {
  try {
    const { stdout } = await promisify(execFile)(codexPath, ["--version"], { timeout: 15_000 });
    const version = stdout.trim();
    if (version) return version;
  } catch (err) {
    throw new ProtocolInvariantError(
      "CODEX_NOT_AVAILABLE",
      `Cannot run ${codexPath}: ${err instanceof Error ? err.message : String(err)}`,
      false,
    );
  }
  throw new ProtocolInvariantError("CODEX_NOT_AVAILABLE", `${codexPath} reports no version`, false);
}
