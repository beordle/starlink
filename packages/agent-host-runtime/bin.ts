/**
 * Standalone OS Process #2 Entrypoint: `packages/agent-host-runtime/bin.ts`
 *
 * Usage:
 *   node packages/agent-host-runtime/bin.ts \
 *     --agent-id ag-mac-1 --account-id acc-1 \
 *     --db /path/to/host.sqlite \
 *     --gateway-ws ws://127.0.0.1:PORT \
 *     --workspace /path/to/workdir \
 *     [--golden /path/to/golden.ndjson]
 */
import { startAgentHostDaemon } from "./index.ts";

function getArg(flag: string, fallback = ""): string {
  const idx = process.argv.indexOf(flag);
  return idx !== -1 && process.argv[idx + 1] ? process.argv[idx + 1]! : fallback;
}

const agentId = getArg("--agent-id", "ag-1");
const accountId = getArg("--account-id", "acc-1");
const dbPath = getArg("--db", ":memory:");
const gatewayWsBaseUrl = getArg("--gateway-ws");
const workspaceDir = getArg("--workspace");
const goldenTranscriptPath = getArg("--golden") || undefined;
const acpCommand = getArg("--acp-cmd") || undefined;
const acpArgsJson = getArg("--acp-args-json") || undefined;
const acpArgs = acpArgsJson ? (JSON.parse(acpArgsJson) as string[]) : undefined;

if (!gatewayWsBaseUrl || !workspaceDir) {
  throw new Error("Missing required --gateway-ws or --workspace");
}

const daemon = await startAgentHostDaemon({
  agentId,
  accountId,
  dbPath,
  gatewayWsBaseUrl,
  workspaceDir,
  acpCommand,
  acpArgs,
  goldenTranscriptPath,
});

process.stdout.write(
  `HOST_READY ${JSON.stringify({
    pid: process.pid,
    agentId,
    eventLogId: daemon.kernel.syncMeta.eventLogId,
    headPts: daemon.kernel.syncMeta.lastPts,
  })}\n`,
);

// Support an optional stdin test command `FLOOD_DATA <convId> <runId> <chunks> <bytes>\n` for dual-WSS HoL test!
process.stdin.setEncoding("utf8");
process.stdin.on("data", (line: string) => {
  for (const part of line.split("\n")) {
    const trimmed = part.trim();
    if (trimmed.startsWith("FLOOD_DATA ")) {
      const [, convId, runId, countStr, bytesStr] = trimmed.split(" ");
      daemon.emitBulkDataStreamForTest({
        conversationId: convId!,
        runId: runId!,
        chunkCount: Number(countStr ?? 16),
        chunkBytes: Number(bytesStr ?? 32_768),
      });
      process.stdout.write(`FLOOD_SENT ${convId} ${runId}\n`);
    }
  }
});

const shutdown = async () => {
  await daemon.close();
  process.exit(0);
};
process.once("SIGTERM", () => void shutdown());
process.once("SIGINT", () => void shutdown());
