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
 *     [--endpoint-origin http://127.0.0.1:3000] [--golden /path/to/golden.ndjson]
 * `--endpoint-origin` 是经网关 `/a/{agentId}/*` 访问的本机 HTTP 服务；不提供则不开放。
 *
 * 只运行大脑、命令在另一台机器上执行（规范 §6.7，只支持 Codex）：加上
 *     --exec-on machine [--codex /path/to/codex] [--acp-cmd /path/to/codex-acp]
 * 用哪台机器、哪个目录由用户在 App 中绑定；`--workspace` 此时只存放本机状态。
 *
 * 云端实例不配对，由编排方把一次性启动授权写入文件；文件与密钥都须放在 tmpfs：
 *   node packages/agent-host-runtime/bin.ts \
 *     --gateway https://gateway.example --db /data/host.sqlite --workspace /data/work \
 *     --launch-grant-file /run/starlink/grant --key-file /run/starlink/key.json
 * 做内存快照前先发送 SIGUSR2，等到输出 HOST_SNAPSHOT_READY 再拍摄，拍摄之后才签发新授权。
 */
import { readFile } from "node:fs/promises";
import { createInterface } from "node:readline/promises";

import {
  defaultKeyFilePath,
  enrollHost,
  makeFileHostKeyStore,
  runCloudHost,
  startAgentHostDaemon,
  type AgentHostDaemonHandle,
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

/** 写错时必须报错：当成缺省值会让命令在本机执行。 */
function executesOnMachine(): boolean {
  const target = process.argv.includes("--exec-on") ? requireArg("--exec-on") : "local";
  if (target !== "local" && target !== "machine") {
    throw new Error(`--exec-on must be "local" or "machine", got "${target}"`);
  }
  return target === "machine";
}

const acpArgsJson = getArg("--acp-args-json");
const daemonOptions = {
  dbPath,
  gatewayUrl,
  keyStore,
  workspaceDir: requireArg("--workspace"),
  acpCommand: getArg("--acp-cmd") || undefined,
  acpArgs: acpArgsJson ? (JSON.parse(acpArgsJson) as string[]) : undefined,
  executeOnMachine: executesOnMachine() ? { codexPath: getArg("--codex", "codex") } : undefined,
  endpointOrigin: getArg("--endpoint-origin") || undefined,
  goldenTranscriptPath: getArg("--golden") || undefined,
  onNotice: ({ code, message }: { readonly code: string; readonly message: string }) =>
    void process.stderr.write(`HOST_NOTICE ${code}: ${message}\n`),
};

const reportReady = (daemon: AgentHostDaemonHandle): void => {
  process.stdout.write(
    `HOST_READY ${JSON.stringify({
      pid: process.pid,
      agentId: daemon.agentId,
      eventLogId: daemon.kernel.syncMeta.eventLogId,
      headPts: daemon.kernel.syncMeta.lastPts,
    })}\n`,
  );
};

const launchGrantFile = getArg("--launch-grant-file");
let currentDaemon: () => AgentHostDaemonHandle | null;
let drain: () => Promise<void>;
let close: () => Promise<void>;
if (launchGrantFile) {
  // 默认位置在主目录，会进入磁盘快照，因此云端必须明确指定 tmpfs 上的路径。
  requireArg("--key-file");
  const cloud = runCloudHost({
    ...daemonOptions,
    onReady: reportReady,
    readLaunchGrant: async () => {
      try {
        return (await readFile(launchGrantFile, "utf8")).trim() || null;
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code === "ENOENT") return null;
        throw err;
      }
    },
  });
  process.on("SIGUSR2", () => {
    cloud.prepareForSnapshot().then(
      () => process.stdout.write("HOST_SNAPSHOT_READY\n"),
      (err: unknown) => process.stderr.write(`HOST_SNAPSHOT_FAILED ${String(err)}\n`),
    );
  });
  currentDaemon = cloud.current;
  drain = cloud.drain;
  // 节点只发 SIGTERM，所以先排空；不能等太久，限期由节点掌握（规范 §6.7 第 6 点）。
  close = async () => {
    if (cloud.current()) await cloud.drain().catch(() => {});
    await cloud.close();
  };
} else {
  const daemon = await startAgentHostDaemon(daemonOptions);
  reportReady(daemon);
  currentDaemon = () => daemon;
  drain = daemon.drain;
  close = daemon.close;
}

// 升级前先排空：输出 HOST_DRAINED 之后再结束这个进程，正在执行的任务就不会被打断。
process.on("SIGUSR1", () => {
  drain().then(
    () => process.stdout.write("HOST_DRAINED\n"),
    (err: unknown) => process.stderr.write(`HOST_DRAIN_FAILED ${String(err)}\n`),
  );
});

// Support an optional stdin test command `FLOOD_DATA <convId> <runId> <chunks> <bytes>\n` for dual-WSS HoL test!
process.stdin.setEncoding("utf8");
process.stdin.on("data", (line: string) => {
  for (const part of line.split("\n")) {
    const trimmed = part.trim();
    if (trimmed.startsWith("FLOOD_DATA ")) {
      const [, convId, runId, countStr, bytesStr] = trimmed.split(" ");
      currentDaemon()?.emitBulkDataStreamForTest({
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
  await close();
  process.exit(0);
};
process.once("SIGTERM", () => void shutdown());
process.once("SIGINT", () => void shutdown());
