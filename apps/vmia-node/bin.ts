/**
 * vmia 节点（规范 §6.7）。须以 root 在 Linux 上运行，需要 cgroup v2、`nft` 与 `setpriv`：
 *   node apps/vmia-node/bin.ts --config node.json
 *
 * 配置各项见 `NodeConfig`；其中有访问令牌，文件权限须为 0600。
 * 结束这个程序不影响运行中的大脑，再次启动后继续管理它们。用 systemd 运行时须设 `KillMode=process`，
 * 并把 `cgroupRoot` 放在服务自己的 cgroup 之外。
 */
import * as fs from "node:fs";

import { BrainHost, startNodeAgent, type BrainHostOptions } from "./index.ts";

interface NodeConfig extends BrainHostOptions {
  readonly orchestratorUrl: string;
  readonly nodeId: string;
  /** `agent-orchestrator node-token` 的输出。 */
  readonly nodeToken: string;
  /** 最多同时运行多少个大脑；每个执行过任务的约占 315 MB 内存。 */
  readonly capacity: number;
}

const configAt = process.argv.indexOf("--config");
const configFile = configAt === -1 ? undefined : process.argv[configAt + 1];
if (!configFile) throw new Error("Missing required --config");
if ((fs.statSync(configFile).mode & 0o077) !== 0) {
  throw new Error(`${configFile} holds secrets and must not be accessible to other users (chmod 600)`);
}
const config = JSON.parse(fs.readFileSync(configFile, "utf8")) as NodeConfig;
if (!(config.capacity > 0 && config.capacity <= config.uidCount)) {
  throw new Error("capacity must be between 1 and uidCount");
}

const agent = startNodeAgent({
  ...config,
  runner: await BrainHost.open(config),
  onNotice: ({ code, message }) => void process.stderr.write(`NODE_NOTICE ${code}: ${message}\n`),
});
process.stdout.write(`NODE_READY ${JSON.stringify({ nodeId: config.nodeId })}\n`);
const shutdown = (): void => void agent.close().then(() => process.exit(0));
process.once("SIGTERM", shutdown);
process.once("SIGINT", shutdown);
