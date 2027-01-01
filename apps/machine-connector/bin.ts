/**
 * 让这台机器可以被大脑使用（规范 §6.7）。首次使用先配对（在 App 中批准，再在本机确认账号）：
 *   node apps/machine-connector/bin.ts enroll --gateway https://gateway.example \
 *     [--name "Build box"] [--expect-account <accountId>] [--state-dir DIR]
 *
 * 之后保持运行：
 *   node apps/machine-connector/bin.ts --gateway https://gateway.example [--codex /path/to/codex]
 *
 * 大脑能直接连到这台机器时，可以不经网关（连不上会自动改走网关）：
 *   --direct-url https://box.example:7443 --direct-listen 0.0.0.0:7443 --tls-cert FILE --tls-key FILE
 * 由本机的反向代理负责 TLS 时，只监听回环地址，不需要证书。
 *
 * 被分配到这台机器的 Agent 能以当前系统用户的身份执行任何命令；需要限制时用单独的系统用户运行。
 * Codex 的版本须与大脑一侧相同。
 */
import { createInterface } from "node:readline/promises";

import type { DirectListenOptions } from "./directServer.ts";
import { defaultStateDir, enrollMachine, startMachineConnector } from "./index.ts";

function getArg(flag: string): string | undefined {
  const idx = process.argv.indexOf(flag);
  return idx === -1 ? undefined : process.argv[idx + 1] || undefined;
}

const gatewayUrl = getArg("--gateway");
if (!gatewayUrl) throw new Error("Missing required --gateway");
const stateDir = getArg("--state-dir") ?? defaultStateDir();

async function confirmOnTerminal(accountLabel: string): Promise<boolean> {
  const terminal = createInterface({ input: process.stdin, output: process.stderr });
  try {
    const answer = await terminal.question(
      `账号 ${accountLabel} 已批准。它的 Agent 将能够以当前用户的身份在这台机器上执行任何命令。确认是你的账号？输入 yes 继续：`,
    );
    return answer.trim().toLowerCase() === "yes";
  } finally {
    terminal.close();
  }
}

function directOptions(): DirectListenOptions | undefined {
  const names = ["--direct-url", "--direct-listen", "--tls-cert", "--tls-key"];
  if (!names.some((name) => process.argv.includes(name))) return undefined;
  const [publicUrl, listen, certFile, keyFile] = names.map(getArg);
  const at = /^(?:\[(.+)\]|([^:]+)):(\d+)$/.exec(listen ?? "");
  if (!publicUrl || !at) {
    throw new Error("Direct connections need --direct-url and --direct-listen HOST:PORT");
  }
  if (!certFile !== !keyFile) throw new Error("--tls-cert and --tls-key must be given together");
  return {
    publicUrl,
    host: (at[1] ?? at[2])!,
    port: Number(at[3]),
    tls: certFile && keyFile ? { certFile, keyFile } : undefined,
  };
}

if (process.argv[2] === "enroll") {
  const identity = await enrollMachine({
    gatewayUrl,
    stateDir,
    displayName: getArg("--name"),
    expectAccountId: getArg("--expect-account"),
    confirmAccount: process.stdin.isTTY ? confirmOnTerminal : undefined,
    pollIntervalMs: Number(getArg("--poll-interval-ms")) || undefined,
    onPrompt: (prompt) => {
      const code = prompt.userCode.replace(/^(.)(.{4})/, "$1-$2-");
      process.stderr.write(
        `在 App 的“添加机器”中输入配对码：${code}\n批准前请核对密钥指纹：${prompt.keyFingerprint}\n`,
      );
      process.stdout.write(`ENROLL_PENDING ${JSON.stringify(prompt)}\n`);
    },
  });
  process.stdout.write(`ENROLLED ${JSON.stringify(identity)}\n`);
} else {
  const connector = await startMachineConnector({
    gatewayUrl,
    stateDir,
    codexPath: getArg("--codex"),
    direct: directOptions(),
    onNotice: ({ code, message }) =>
      void process.stderr.write(`MACHINE_NOTICE ${code}: ${message}\n`),
  });
  process.stdout.write(`MACHINE_READY ${JSON.stringify({ machineId: connector.machineId })}\n`);
  const shutdown = async (): Promise<void> => {
    await connector.close();
    process.exit(0);
  };
  process.once("SIGTERM", () => void shutdown());
  process.once("SIGINT", () => void shutdown());
}
