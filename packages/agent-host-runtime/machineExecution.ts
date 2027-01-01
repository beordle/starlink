/**
 * 大脑模式：引擎的命令与文件操作都发往绑定的机器，本机不执行（规范 §6.7）。
 *
 * 只有能把执行全部交给远端的引擎才能用，目前是 Codex。机器连不上时工具调用失败，不会改在本机执行。
 */
import * as Effect from "effect/Effect";
import type { ChildProcessSpawner } from "effect/process/ChildProcessSpawner";

import { ProtocolInvariantError, type MachineTicketGrant } from "@starlink/gateway-contracts";
import { readCodexVersion, startEngineEndpoint } from "@starlink/machine-link";
import type { Platform } from "@starlink/platform";

/** 引擎在哪里执行，以及由此决定的启动方式。 */
export interface RemoteExecution {
  readonly env: Readonly<Record<string, string>>;
  /** 机器上的工作目录。每次开始任务时查询，因为用户可能改绑。 */
  readonly resolveWorkspace: () => Promise<string>;
  /** 引擎不支持远端执行时抛出，否则它会悄悄在本机执行。 */
  readonly assertEngine: (engineName: string | undefined) => void;
}

export const startMachineExecution = Effect.fnUntraced(function* (opts: {
  readonly platform: Platform;
  readonly gatewayUrl: string;
  readonly codexPath: string;
  readonly requestTicket: () => Promise<MachineTicketGrant>;
  readonly onNotice?: (notice: { readonly code: string; readonly message: string }) => void;
}): Effect.fn.Return<
  { readonly execution: RemoteExecution; readonly close: () => Promise<void> },
  ProtocolInvariantError,
  ChildProcessSpawner
> {
  const codexVersion = yield* readCodexVersion(opts.codexPath);
  const endpoint = yield* Effect.promise(() => startEngineEndpoint({
    platform: opts.platform,
    gatewayUrl: opts.gatewayUrl,
    codexVersion,
    requestTicket: opts.requestTicket,
    onRefused: opts.onNotice,
    onConnected: ({ route, directFailure }) =>
      opts.onNotice?.({
        code: "MACHINE_CONNECTED",
        message:
          route === "direct"
            ? "Connected to the machine directly"
            : `Connected to the machine through the gateway${directFailure ? `; direct connection failed: ${directFailure}` : ""}`,
      }),
  }));
  return {
    execution: {
      env: { CODEX_EXEC_SERVER_URL: endpoint.url, CODEX_PATH: opts.codexPath },
      resolveWorkspace: async () => (await opts.requestTicket()).workspaceDir,
      assertEngine: (engineName) => {
        if (engineName !== undefined && /(^|\/)codex-acp$/.test(engineName)) return;
        throw new ProtocolInvariantError(
          "ENGINE_CANNOT_EXECUTE_REMOTELY",
          `Engine "${engineName ?? "unknown"}" cannot run its tools on another machine; use codex-acp`,
          false,
        );
      },
    },
    close: endpoint.close,
  };
});
