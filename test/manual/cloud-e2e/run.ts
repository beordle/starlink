/**
 * 在真实的 vmia 与 Codex 上跑完整链路；只有模型、对象存储和账号系统是假的。见同目录 README.md。
 *   node --no-warnings test/manual/cloud-e2e/run.ts wake|memory|delete
 */
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import * as fs from "node:fs";
import * as net from "node:net";
import * as path from "node:path";
import * as tls from "node:tls";

import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import { startLiveGatewayServer } from "@starlink/agent-gateway";
import { makeJwtOrchestratorAuthenticator } from "@starlink/agent-gateway/orchestratorAuth";
import { createAmgMobileWebSdk } from "@starlink/gateway-client-runtime";
import { createTestIdentityProvider } from "@starlink/gateway-testkit";
import { enrollMachine, startMachineConnector } from "@starlink/machine-connector";
import { makeMachineTicketSigner } from "@starlink/machine-link";

import { startModel, type ModelRequest } from "./model.ts";

const REPO = path.resolve(import.meta.dirname, "../../..");
const WORK = process.env["E2E_WORK"] ?? "/tmp/starlink-e2e";
const VMIA_REPO = process.env["VMIA_REPO"];
const SCENARIOS = ["wake", "memory", "delete"] as const;
const scenario = SCENARIOS.find((name) => name === process.argv[2]);
if (!VMIA_REPO || !scenario) throw new Error(`Usage: VMIA_REPO=... run.ts ${SCENARIOS.join("|")}`);

const GATEWAY_URL = "https://10.0.2.2:18443";
const MODEL_PORT = 18081;
const METADATA_PORT = 18082;
const ORCHESTRATOR_URL = "http://127.0.0.1:18083";
const METADATA_SECRET = "k".repeat(32);
const ACCOUNT = "acc-1";
// 与 vmia 仓库 tests/linux/cloudfs_servers.py 中写死的凭据一致，它会核对签名。
const OBJECT_STORE = { region: "test-1", accessKey: "AKTEST", secretKey: "secret/of+tests", sessionToken: "session-token" };

const state = path.join(WORK, "state");
const secrets = "/dev/shm/starlink-e2e";
const cgroups = path.join(WORK, "cgroup/node-1");
for (const dir of [state, secrets]) fs.rmSync(dir, { recursive: true, force: true });
fs.mkdirSync(path.join(state, "objects"), { recursive: true, mode: 0o755 });
const digest = fs.readFileSync(path.join(WORK, "digest"), "utf8").trim();
const codexPath = fs.realpathSync(path.join(WORK, "images", digest, "usr/local/bin/codex-native"));

const startedAt = Date.now();
const say = (...args: unknown[]): void =>
  console.log(((Date.now() - startedAt) / 1000).toFixed(1).padStart(6), ...args);
const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));
const until = async (what: string, ready: () => boolean, ms = 60_000): Promise<void> => {
  for (const end = Date.now() + ms; !ready(); await sleep(30)) {
    if (Date.now() > end) throw new Error(`timed out waiting for: ${what}`);
  }
};

const children: ChildProcess[] = [];
const startChild = (command: string, args: readonly string[], env = {}): ChildProcess => {
  const child = spawn(command, args, { stdio: ["ignore", "inherit", "inherit"], env: { ...process.env, ...env } });
  children.push(child);
  return child;
};
const startApp = (app: string, args: readonly string[], env = {}): ChildProcess =>
  startChild("node", ["--no-warnings", path.join(REPO, "apps", app, "bin.ts"), ...args], env);
const writeConfig = (name: string, config: object): string => {
  const file = path.join(state, `${name}.json`);
  fs.writeFileSync(file, JSON.stringify(config), { mode: 0o600 });
  return file;
};

// ---- 网关：在本进程里运行，前面加 TLS ----
const users = await createTestIdentityProvider();
const cloud = await createTestIdentityProvider({
  issuer: "https://orchestrator.test",
  audience: "agent-gateway-launch",
});
const gateway = await startLiveGatewayServer({
  publicUrl: GATEWAY_URL,
  clientAuthenticator: makeJwtClientAuthenticator(users),
  orchestratorAuthenticator: makeJwtOrchestratorAuthenticator({ ...cloud, clientAuth: users }),
  machineTicketSigner: await makeMachineTicketSigner(),
});
const gatewayPort = Number(new URL(gateway.httpBaseUrl).port);
tls
  .createServer(
    { key: fs.readFileSync(path.join(WORK, "gateway.key")), cert: fs.readFileSync(path.join(WORK, "gateway.pem")) },
    (socket) => {
      const upstream = net.connect(gatewayPort, "127.0.0.1");
      socket.pipe(upstream).pipe(socket);
      socket.on("error", () => upstream.destroy());
      upstream.on("error", () => socket.destroy());
    },
  )
  .listen(18443, "127.0.0.1");
const accessToken = (): Promise<string> => users.issue(ACCOUNT);
const post = async (url: string, method: string, body?: object): Promise<Record<string, unknown>> => {
  const res = await fetch(url, {
    method,
    headers: { Authorization: `Bearer ${await accessToken()}` },
    ...(body && { body: JSON.stringify(body) }),
  });
  const reply = (await res.json()) as Record<string, unknown>;
  if (!res.ok) throw new Error(`${method} ${url}: ${res.status} ${JSON.stringify(reply)}`);
  return reply;
};

// ---- 假模型与模拟的对象存储 ----
const modelLog = path.join(state, "model.jsonl");
fs.writeFileSync(modelLog, "");
await startModel(MODEL_PORT, modelLog);
const objects = path.join(state, "objects");
startChild("python3", [path.join(VMIA_REPO, "tests/linux/cloudfs_servers.py"), objects]);
await until("object store", () => fs.existsSync(path.join(objects, "port")));
fs.writeFileSync(path.join(objects, "elsewhere"), ""); // 元数据由我们的服务提供，不用它自带的
const objectsHost = `127.0.0.1:${fs.readFileSync(path.join(objects, "port"), "utf8").trim()}`;

// ---- 云端控制面：元数据服务、编排方、节点程序，都是独立进程 ----
startApp("cloudfs-metadata", ["--db", path.join(state, "metadata.sqlite"), "--port", String(METADATA_PORT)], {
  CLOUDFS_SECRET: METADATA_SECRET,
});
fs.writeFileSync(path.join(state, "orchestrator.pem"), cloud.privateKeyPem, { mode: 0o600 });
fs.writeFileSync(path.join(state, "users.jwks"), JSON.stringify(users.jwks));
const orchestratorConfig = writeConfig("orchestrator", {
  gateway: {
    url: GATEWAY_URL,
    orchestratorId: "cloud",
    issuer: cloud.issuer,
    audience: cloud.audience,
    privateKeyFile: path.join(state, "orchestrator.pem"),
  },
  clientAuth: { jwks: path.join(state, "users.jwks"), issuer: users.issuer, audience: users.audience },
  dbPath: path.join(state, "orchestrator.sqlite"),
  nodeSecret: "n".repeat(32),
  imageDigest: digest,
  storage: {
    metadataUrl: `http://127.0.0.1:${METADATA_PORT}`,
    metadataSecret: METADATA_SECRET,
    objectsUrl: `http://${objectsHost}/bucket`,
    prefix: "brains",
    ...OBJECT_STORE,
  },
  // 量内存时不休眠；删数据时缩短期限。
  idleMs: scenario === "memory" ? 3_600_000 : 3_000,
  ...(scenario === "delete" && { dataRetentionMs: 6_000 }),
  port: Number(new URL(ORCHESTRATOR_URL).port),
  engineEnv: {
    NODE_EXTRA_CA_CERTS: "/etc/e2e-ca.crt",
    FAKE_KEY: "sk-fake",
    CODEX_CONFIG: JSON.stringify({
      model: "gpt-5",
      model_provider: "fake",
      model_providers: {
        fake: { name: "fake", base_url: `http://10.0.2.2:${MODEL_PORT}/v1`, env_key: "FAKE_KEY", wire_api: "responses" },
      },
    }),
  },
});
startApp("agent-orchestrator", ["--config", orchestratorConfig]);
const nodeToken = execFileSync(
  "node",
  ["--no-warnings", path.join(REPO, "apps/agent-orchestrator/bin.ts"), "node-token", "node-1", "--config", orchestratorConfig],
  { encoding: "utf8" },
).trim();
const nodeDir = path.join(state, "node-1");
const nodeConfig = writeConfig("node", {
  orchestratorUrl: ORCHESTRATOR_URL,
  nodeId: "node-1",
  nodeToken,
  capacity: 4,
  vmiaPath: path.join(WORK, "vmia/vmia"),
  gatewayUrl: GATEWAY_URL,
  imagesDir: path.join(WORK, "images"),
  workDir: nodeDir,
  secretsDir: path.join(secrets, "node-1"),
  cgroupRoot: cgroups,
  uidBase: 210_000,
  uidCount: 8,
  allowedInternalEndpoints: ["127.0.0.1:18443", `127.0.0.1:${MODEL_PORT}`, `127.0.0.1:${METADATA_PORT}`, objectsHost],
  localDataLimit: "1G",
});
let node = startApp("vmia-node", ["--config", nodeConfig]);

// ---- 机器与手机 ----
const { machineId } = await enrollMachine({
  gatewayUrl: GATEWAY_URL,
  stateDir: path.join(state, "machine"),
  displayName: "machine",
  expectAccountId: ACCOUNT,
  pollIntervalMs: 50,
  onPrompt: ({ userCode }) =>
    void post(`${gateway.httpBaseUrl}/v1/agent-enrollments/by-code/${userCode}/approve`, "POST"),
});
await startMachineConnector({
  gatewayUrl: GATEWAY_URL,
  stateDir: path.join(state, "machine"),
  codexPath,
  onNotice: ({ code, message }) => say("machine:", code, message),
});
const phone = createAmgMobileWebSdk({
  gatewayHttpBaseUrl: gateway.httpBaseUrl,
  gatewayWsBaseUrl: gateway.wsBaseUrl,
  accessToken,
  accountId: ACCOUNT,
  deviceId: "phone",
  dbDir: state,
});
await phone.connect();

// ---- 场景共用的动作 ----
const createAgent = async (name: string): Promise<string> => {
  let agentId = "";
  for (let tries = 0; !agentId; tries++) {
    try {
      agentId = String((await post(`${ORCHESTRATOR_URL}/v1/cloud-agents`, "POST", { requestId: name })).agentId);
    } catch (err) {
      if (tries === 40) throw err;
      await sleep(250); // 编排方还在启动
    }
  }
  const workspaceDir = path.join(state, `work-${name}`);
  fs.mkdirSync(workspaceDir);
  await post(`${gateway.httpBaseUrl}/v1/agents/${agentId}/machine`, "PUT", { machineId, workspaceDir });
  return agentId;
};
let turns = 0;
const openConversation = (agentId: string): Promise<unknown> =>
  phone.submitMailboxCommand({
    agentId,
    clientCommandId: `create-${agentId}`,
    command: { kind: "conversation.create", conversationId: `cv-${agentId}`, title: "e2e", nowMs: Date.now() },
  });
const ask = (agentId: string, command: string): Promise<unknown> => {
  const id = ++turns;
  return phone.submitMailboxCommand({
    agentId,
    clientCommandId: `turn-${id}`,
    command: {
      kind: "turn.submit",
      conversationId: `cv-${agentId}`,
      runId: `run-${id}`,
      userItemId: `user-${id}`,
      assistantItemId: `assistant-${id}`,
      promptText: command,
      nowMs: Date.now(),
    },
  });
};
/** 主会话的请求。codex-acp 另用一个小模型给会话起标题，要排除。 */
const mainRequests = (): ModelRequest[] =>
  fs.readFileSync(modelLog, "utf8").split("\n").filter(Boolean)
    .map((line) => JSON.parse(line) as ModelRequest)
    .filter((request) => request.model === "gpt-5");
const outputSeen = (text: string): boolean =>
  mainRequests().some((request) => JSON.stringify(request.input.at(-1)?.output ?? "").includes(text));
const brains = (): string[] =>
  fs.existsSync(cgroups)
    ? fs.readdirSync(cgroups, { withFileTypes: true }).filter((e) => e.isDirectory()).map((e) => path.join(cgroups, e.name))
    : [];

const scenarios: Record<(typeof SCENARIOS)[number], () => Promise<void>> = {
  /** 发消息 → 唤醒 → 在机器上执行 → 休眠；清空节点本机数据后再唤醒，仍记得之前的内容。 */
  async wake() {
    const agentId = await createAgent("one");
    if (brains().length) throw new Error("brain started before it was needed");
    for (const [command, expected] of [["echo first-$((1+1))", "first-2"], ["echo second-$((2+2))", "second-4"]] as const) {
      const at = Date.now();
      if (expected === "first-2") await openConversation(agentId);
      await ask(agentId, command);
      await until(expected, () => outputSeen(expected), 100_000);
      say(`${expected} on the machine after ${Date.now() - at} ms`);
      await until("brain asleep", () => brains().length === 0);
      say(`asleep after ${Date.now() - at} ms`);
      if (expected === "second-4") break;
      node.kill("SIGKILL");
      await sleep(500);
      fs.rmSync(nodeDir, { recursive: true });
      node = startApp("vmia-node", ["--config", nodeConfig]);
    }
    if (!JSON.stringify(mainRequests().at(-1)!.input).includes("first-2")) throw new Error("context was lost");
    say("the second turn still had the first one in its context");
  },

  /** 逐个增加同时运行的大脑，量全部 PSS。 */
  async memory() {
    const measure = (label: string): void => {
      const procs = path.join(state, "procs");
      fs.writeFileSync(procs, brains().map((dir) => fs.readFileSync(path.join(dir, "cgroup.procs"), "utf8")).join(""));
      say(label, execFileSync("python3", [path.join(import.meta.dirname, "pss.py"), procs], { encoding: "utf8" }).trim());
    };
    for (let n = 1; n <= 3; n++) {
      const agentId = await createAgent(`brain-${n}`);
      await openConversation(agentId);
      await until("brain", () => brains().length === n);
      await sleep(4_500);
      measure(`${n} brain(s), the last one without an engine:`);
      await ask(agentId, `echo b${n}-$((${n}+10))`);
      await until("output", () => outputSeen(`b${n}-${n + 10}`));
      await sleep(1_000);
      measure(`${n} brain(s), all have run a turn:`);
    }
  },

  /** 解绑满期限后数据被删除，名字相近的另一个会话不受影响。 */
  async delete() {
    const agentId = await createAgent("one");
    await openConversation(agentId);
    await ask(agentId, "echo first-$((1+1))");
    await until("first-2", () => outputSeen("first-2"), 100_000);
    const stored = (): string[] => fs.readdirSync(path.join(objects, "objects"));
    const mine = (): number => stored().filter((name) => name.startsWith(`brains%${agentId}%`)).length;
    const neighbour = `brains%${agentId}0%0000000000000001`;
    fs.writeFileSync(path.join(objects, "objects", neighbour), "neighbour");
    say("objects before unbinding:", mine());
    await post(`${gateway.httpBaseUrl}/v1/agents/${agentId}`, "DELETE");
    await until("brain gone", () => brains().length === 0);
    if (mine() === 0) throw new Error("data was deleted before the retention period ended");
    await until("data deleted", () => mine() === 0);
    if (!stored().includes(neighbour)) throw new Error("another session's object was deleted");
    say("deleted; left in the bucket:", stored());
  },
};

try {
  await scenarios[scenario]();
  say("PASS", scenario);
} catch (err) {
  say("FAILED", err);
  for (const entry of fs.existsSync(nodeDir) ? fs.readdirSync(nodeDir) : []) {
    const log = path.join(nodeDir, entry, "log");
    if (fs.existsSync(log)) say(log, fs.readFileSync(log, "utf8").slice(-3_000));
  }
  process.exitCode = 1;
} finally {
  for (const child of children) child.kill("SIGKILL");
  await sleep(300);
  for (const dir of brains()) {
    fs.writeFileSync(path.join(dir, "cgroup.kill"), "1");
    await sleep(300);
    fs.rmdirSync(dir);
  }
  fs.rmSync(secrets, { recursive: true, force: true });
}
process.exit();
