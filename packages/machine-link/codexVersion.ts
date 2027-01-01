import * as Effect from "effect/Effect";
import * as ChildProcess from "effect/process/ChildProcess";
import { ChildProcessSpawner } from "effect/process/ChildProcessSpawner";

import { ProtocolInvariantError } from "@starlink/gateway-contracts";

const unavailable = (message: string): ProtocolInvariantError =>
  new ProtocolInvariantError("CODEX_NOT_AVAILABLE", message, false);

/** `codex --version` 的结果，例如 `codex-cli 0.180.0`。两端逐字比较。 */
export const readCodexVersion = (
  codexPath: string,
): Effect.Effect<string, ProtocolInvariantError, ChildProcessSpawner> =>
  Effect.gen(function* () {
    const spawner = yield* ChildProcessSpawner;
    const stdout = yield* spawner.string(ChildProcess.make(codexPath, ["--version"])).pipe(
      Effect.timeout("15 seconds"),
      Effect.mapError((err) => unavailable(`Cannot run ${codexPath}: ${err.message}`)),
    );
    const version = stdout.trim();
    return version || (yield* Effect.fail(unavailable(`${codexPath} reports no version`)));
  });
