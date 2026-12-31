/**
 * Standalone OS Process #2 Entrypoint: `packages/agent-host-runtime/bin.ts`
 *
 * 首次使用先配对（在 App 中批准，再在本机确认账号）：
 *   node packages/agent-host-runtime/bin.ts enroll \
 *     --gateway https://gateway.example --db /path/to/host.sqlite \
 *     [--name "My Mac"] [--expect-account <accountId>] [--key-file /path/to/key.json] \
 *     [--poll-interval-ms 5000]
 *
 * 之后启动守护进程：
 *   node packages/agent-host-runtime/bin.ts \
 *     --gateway https://gateway.example --db /path/to/host.sqlite \
 *     --workspace /path/to/workdir [--key-file /path/to/key.json] \
 *     [--golden /path/to/golden.ndjson]
 */
import { createInterface } from "node:readline/promises";

import {
  defaultKeyFilePath,
  enrollHost,
  makeFileHostKeyStore,
  startAgentHostDaemon,
} from "./index.ts";

function getArg(flag: string, fallback = ""): string {
  const idx = process.argv.indexOf(flag);
  return idx !== -1 && process.argv[idx + 1] ? process.argv[idx + 1]! : fallback;
}

function requireArg(flag: string): string {
  const value = getArg(flag);
  if (!value) throw new Error(`Missing required ${flag}`);
  return value;
}

const gatewayUrl = requireArg("--gateway");
const dbPath = requireArg("--db");
const keyStore = makeFileHostKeyStore(getArg("--key-file") || defaultKeyFilePath(dbPath));

if (process.argv[2] === "enroll") {
  const enrolled = await enrollHost({
    gatewayUrl,
    dbPath,
    keyStore,
    displayName: getArg("--name") || undefined,
    expectAccountId: getArg("--expect-account") || undefined,
    confirmAccount: process.stdin.isTTY ? confirmOnTerminal : undefined,
    pollIntervalMs: Number(getArg("--poll-interval-ms")) || undefined,
    onPrompt: (prompt) => {
      const code = prompt.userCode.replace(/^(.)(.{4})/, "$1-$2-");
      process.stderr.write(
        `在 App 的“添加机器”中输入配对码：${code}\n` +
          `批准前请核对密钥指纹：${prompt.keyFingerprint}\n` +
          (prompt.replacesExistingAgent ? "批准后将取代这台 Agent 现有的机器。\n" : ""),
      );
      process.stdout.write(`ENROLL_PENDING ${JSON.stringify(prompt)}\n`);
    },
  });
  process.stdout.write(`ENROLLED ${JSON.stringify(enrolled)}\n`);
  process.exit(0);
}

async function confirmOnTerminal(accountLabel: string): Promise<boolean> {
  const terminal = createInterface({ input: process.stdin, output: process.stderr });
  try {
    const answer = await terminal.question(
      `账号 ${accountLabel} 已批准。它将能够在这台电脑上执行命令。确认是你的账号？输入 yes 继续：`,
    );
    return answer.trim().toLowerCase() === "yes";
  } finally {
    terminal.close();
  }
}

const acpArgsJson = getArg("--acp-args-json");
const daemon = await startAgentHostDaemon({
  dbPath,
  gatewayUrl,
  keyStore,
  workspaceDir: requireArg("--workspace"),
  acpCommand: getArg("--acp-cmd") || undefined,
  acpArgs: acpArgsJson ? (JSON.parse(acpArgsJson) as string[]) : undefined,
  goldenTranscriptPath: getArg("--golden") || undefined,
  onNotice: ({ code, message }) => process.stderr.write(`HOST_NOTICE ${code}: ${message}\n`),
});

process.stdout.write(
  `HOST_READY ${JSON.stringify({
    pid: process.pid,
    agentId: daemon.agentId,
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
