/**
 * 全 mock 的世界：整套系统原样运行在一个进程里，不需要任何账号、服务器或模型。
 *
 * 网关、编排方、元数据服务、节点程序、宿主机、机器端与客户端 SDK 都是生产代码，经同一组服务接口与
 * 外界相连（`@starlink/platform`）。替换的只有：时钟、网络、引擎（Codex）、vmia、对象存储、账号系统。
 *
 * `seed` 决定网络延迟与重试的错开；密钥与编号仍是真随机，因此重放同一种子得到相同的故障时序，
 * 但不保证逐字节相同。
 */
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";

import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Random from "effect/Random";

import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import { startLiveGatewayServer } from "@starlink/agent-gateway";
import { makeJwtOrchestratorAuthenticator } from "@starlink/agent-gateway/orchestratorAuth";
import { gatewayClientLayer, nodeToken, startOrchestrator } from "@starlink/agent-orchestrator";
import { startCloudfsMetadata } from "@starlink/cloudfs-metadata";
import { createAmgMobileWebSdk } from "@starlink/gateway-client-runtime";
import type { MachineBindingView } from "@starlink/gateway-contracts";
import { createTestIdentityProvider } from "@starlink/gateway-testkit/identity";
import { makeFakeObjectStore } from "@starlink/gateway-testkit/objectStore";
import { enrollMachine, startMachineConnector } from "@starlink/machine-connector";
import { makeMachineTicketSigner } from "@starlink/machine-link";
import { Network, Timers, openPlatform, type PlatformLayer } from "@starlink/platform";
import { startNodeAgent } from "@starlink/vmia-node";

import { ENGINE_VERSION, engineSpawnerLayer, startSimulatedExecServer, type Execution } from "./engine.ts";
import { runApp } from "./app.ts";
import { makeFaultInjector } from "./faults.ts";
import { SimulatedNetwork } from "./network.ts";
import { SimulatedProcess } from "./process.ts";
import { VirtualTime } from "./virtualTime.ts";
import { SimulatedVmia } from "./vmia.ts";

export type { Execution } from "./engine.ts";
export type { Fault } from "./faults.ts";
export { SimulationStuck } from "./virtualTime.ts";

const START_MS = Date.UTC(2026, 0, 1);
const ACCOUNT = "acc-1";
const SECRET = "s".repeat(32);
const PORTS = { gateway: 8_001, orchestrator: 8_002, metadata: 8_003, objects: 8_004 };
const urlOf = (name: keyof typeof PORTS): string => `http://127.0.0.1:${PORTS[name]}`;

/** mulberry32。 */
const seededRandom = (seed: number) => (): number => {
  seed = (seed + 0x6d2b79f5) | 0;
  let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
  t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
  return ((t ^ (t >>> 14)) >>> 0) / 2 ** 32;
};

export interface SimulationOptions {
  readonly seed?: number;
  readonly nodes?: readonly string[];
  /** 单程延迟的范围，毫秒。 */
  readonly latencyMs?: readonly [number, number];
  /** 见 `OrchestratorOptions`。虚拟时间里十分钟约需一秒，7 天的默认期限太久。 */
  readonly idleMs?: number;
  readonly dataRetentionMs?: number;
  readonly onNotice?: (notice: { readonly from: string; readonly code: string; readonly message: string }) => void;
}

export interface TaskRef {
  readonly agentId: string;
  readonly conversationId: string;
  readonly runId: string;
}

export type Simulation = Awaited<ReturnType<typeof startSimulation>>;

export async function startSimulation(opts: SimulationOptions = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-simulation-"));
  const time = await VirtualTime.start(START_MS);
  const random = seededRandom(opts.seed ?? 1);
  const [minLatency, maxLatency] = opts.latencyMs ?? [1, 40];
  const timers = new Timers(time.clock);
  const network = new SimulatedNetwork(timers, () =>
    Math.round(minLatency + random() * (maxLatency - minLatency)),
  );

  /** `name` 这个进程所见的外界。 */
  const platformOf = (name: string): PlatformLayer => {
    const view = network.endpoint(name);
    return Layer.mergeAll(
      NodeServices.layer,
      engineSpawnerLayer(view, timers),
      Layer.succeed(Network, view),
      Layer.succeed(Clock.Clock, time.clockFor(name)),
      Layer.succeed(Random.Random, {
        nextDoubleUnsafe: random,
        nextIntUnsafe: () => Math.floor(random() * Number.MAX_SAFE_INTEGER),
      }),
    );
  };
  const noticesOf = (from: string) => (notice: { readonly code: string; readonly message: string }) =>
    opts.onNotice?.({ from, ...notice });
  const processes = new Map<string, SimulatedProcess<{ close: () => Promise<void> }>>();
  const addProcess = <T extends { readonly close: () => Promise<void> }>(
    name: string,
    start: (dataDir: string) => Promise<T>,
  ): SimulatedProcess<T> => {
    const added = new SimulatedProcess<T>({ name, network, dir: path.join(dir, name), start });
    processes.set(name, added);
    return added;
  };

  // ---------------------------------------------------------------- 外部账号与服务

  const now = (): number => time.nowMs;
  const users = await createTestIdentityProvider({ now });
  const orchestrators = await createTestIdentityProvider({
    issuer: "https://orchestrator.test",
    audience: "agent-gateway-launch",
    now,
  });
  const objects = makeFakeObjectStore();
  await network.endpoint("objects").listen(objects.server, { host: "127.0.0.1", port: PORTS.objects });
  const ticketSigner = await makeMachineTicketSigner();

  // ---------------------------------------------------------------- 云端

  const clientAuthenticator = makeJwtClientAuthenticator(users);
  const gateway = addProcess("gateway", (dataDir) =>
    startLiveGatewayServer({
      dbPath: path.join(dataDir, "gateway.sqlite"),
      port: PORTS.gateway,
      publicUrl: urlOf("gateway"),
      clientAuthenticator,
      orchestratorAuthenticator: makeJwtOrchestratorAuthenticator({ ...orchestrators, clientAuth: users }),
      machineTicketSigner: ticketSigner,
      platform: platformOf("gateway"),
    }),
  );
  const metadata = addProcess("metadata", (dataDir) =>
    startCloudfsMetadata({
      dbPath: path.join(dataDir, "metadata.sqlite"),
      secret: SECRET,
      port: PORTS.metadata,
      platform: platformOf("metadata"),
    }),
  );
  const orchestrator = addProcess("orchestrator", (dataDir) =>
    startOrchestrator({
      dbPath: path.join(dataDir, "orchestrator.sqlite"),
      port: PORTS.orchestrator,
      gateway: gatewayClientLayer({ gatewayUrl: urlOf("gateway"), orchestratorId: "cloud", ...orchestrators }),
      clientAuthenticator,
      nodeSecret: SECRET,
      imageDigest: "a".repeat(64),
      storage: {
        metadataSecret: SECRET,
        metadataUrl: urlOf("metadata"),
        objectsUrl: `${urlOf("objects")}/bucket`,
        region: "r1",
        prefix: "brains",
        accessKey: "ak",
        secretKey: "sk",
      },
      engineEnv: {},
      idleMs: opts.idleMs,
      dataRetentionMs: opts.dataRetentionMs,
      platform: platformOf("orchestrator"),
      onNotice: noticesOf("orchestrator"),
    }),
  );
  const vmia = new SimulatedVmia({
    dir: path.join(dir, "brains"),
    gatewayUrl: urlOf("gateway"),
    network,
    timers,
    platformOf,
    objects: objects.keys,
    onNotice: (from, notice) => noticesOf(from)(notice),
  });
  const nodes = (opts.nodes ?? ["node-1"]).map((name) =>
    addProcess(name, async () =>
      startNodeAgent({
        runner: vmia.node(name),
        orchestratorUrl: urlOf("orchestrator"),
        nodeId: name,
        nodeToken: nodeToken(SECRET, name),
        capacity: 4,
        platform: platformOf(name),
        onNotice: noticesOf(name),
      }),
    ),
  );

  // ---------------------------------------------------------------- 用户一侧

  const executions: Execution[] = [];
  const call = async (method: string, origin: string, route: string, body?: object) => {
    const res = await network.endpoint("console").fetch(`${origin}${route}`, {
      method,
      headers: { Authorization: `Bearer ${await users.issue(ACCOUNT)}` },
      ...(body && { body: JSON.stringify(body) }),
    });
    const answer = (await res.json()) as Record<string, unknown>;
    if (!res.ok) throw new Error(`${method} ${route}: ${res.status} ${JSON.stringify(answer)}`);
    return answer;
  };

  const addMachine = async (name: string) => {
    const stateDir = path.join(dir, name, "identity");
    const platform = platformOf(name);
    const { machineId } = await time.finish(
      `${name} 配对`,
      enrollMachine({
        gatewayUrl: urlOf("gateway"),
        stateDir,
        displayName: name,
        expectAccountId: ACCOUNT,
        platform: Effect.runSync(Effect.provide(openPlatform, platform)),
        onPrompt: ({ userCode }) =>
          void call("POST", urlOf("gateway"), `/v1/agent-enrollments/by-code/${userCode}/approve`),
      }),
    );
    const machine = addProcess(name, () =>
      startMachineConnector({
        gatewayUrl: urlOf("gateway"),
        stateDir,
        platform,
        onNotice: noticesOf(name),
        executor: {
          version: ENGINE_VERSION,
          start: (brain) =>
            startSimulatedExecServer({
              machine: name,
              brain,
              network: network.endpoint(name),
              timers,
              onExecution: (execution) => void executions.push(execution),
            }),
        },
      }),
    );
    await machine.start();
    await time.until(`${name} 上线`, () => machine.current?.isConnected());
    return { process: machine, machineId };
  };

  const agents: string[] = [];
  const phone = addProcess("phone", async (dataDir) => {
    const sdk = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: urlOf("gateway"),
      gatewayWsBaseUrl: urlOf("gateway").replace("http", "ws"),
      accessToken: () => users.issue(ACCOUNT),
      accountId: ACCOUNT,
      deviceId: "phone",
      dbDir: dataDir,
      services: platformOf("phone"),
    });
    runApp(sdk, agents);
    return sdk;
  });

  let requests = 0;
  const createAgent = async (displayName = "云端"): Promise<string> => {
    const requestId = `request-${++requests}`;
    const created = await time.finish(
      "创建 Agent",
      call("POST", urlOf("orchestrator"), "/v1/cloud-agents", { requestId, displayName }),
    );
    const agentId = String(created["agentId"]);
    agents.push(agentId);
    return agentId;
  };
  const bind = async (agentId: string, machineId: string): Promise<MachineBindingView> =>
    (await time.finish(
      "绑定机器",
      call("PUT", urlOf("gateway"), `/v1/agents/${agentId}/machine`, { machineId, workspaceDir: `/work/${agentId}` }),
    ))["binding"] as MachineBindingView;
  const removeAgent = async (agentId: string): Promise<void> =>
    void (await time.finish("解绑 Agent", call("DELETE", urlOf("gateway"), `/v1/agents/${agentId}`)));

  /** 交给手机的发件箱就返回；没有网络时由它自己稍后发送。 */
  const submit = (agentId: string, command: string, conversationId = `cv-${requests + 1}`): TaskRef => {
    const runId = `run-${++requests}`;
    const sdk = phone.current!;
    const send = (clientCommandId: string, body: Parameters<typeof sdk.submitMailboxCommand>[0]["command"]) =>
      void sdk.submitMailboxCommand({ agentId, clientCommandId, command: body }).catch((err: unknown) =>
        noticesOf("phone")({ code: "SUBMIT_FAILED", message: String(err) }),
      );
    if (conversationId === `cv-${requests}`) {
      send(`create-${runId}`, { kind: "conversation.create", conversationId, title: command, nowMs: time.nowMs });
    }
    send(`submit-${runId}`, {
      kind: "turn.submit",
      conversationId,
      runId,
      userItemId: `user-${runId}`,
      assistantItemId: `assistant-${runId}`,
      promptText: command,
      nowMs: time.nowMs,
    });
    return { agentId, conversationId, runId };
  };
  /** 在手机端提交停止指令；可与断网、NTP 跳变或并发任务交错。 */
  const stop = (task: TaskRef): void => {
    const sdk = phone.current;
    if (!sdk) return;
    void sdk
      .submitMailboxCommand({
        agentId: task.agentId,
        clientCommandId: `stop-${task.runId}-${++requests}`,
        command: {
          kind: "turn.interrupt",
          conversationId: task.conversationId,
          runId: task.runId,
          expectedRunAttemptId: null,
          nowMs: time.nowMs,
        },
      })
      .catch((err: unknown) =>
        noticesOf("phone")({ code: "STOP_FAILED", message: String(err) }),
      );
  };

  /** 手机上看到的回复；还没有就是 `undefined`。 */
  const replyOnPhone = ({ agentId, conversationId, runId }: TaskRef) =>
    phone.current?.getTimelineItems(agentId, conversationId).find(({ itemId }) => itemId === `assistant-${runId}`)
      ?.payload;

  const inject = makeFaultInjector({ time, timers, network, processes, nodes, vmia });

  for (const process of [metadata, gateway, orchestrator, ...nodes, phone]) await process.start();

  return {
    time,
    network,
    gateway,
    metadata,
    orchestrator,
    nodes,
    phone,
    vmia,
    /** 机器上真正发生过的事，按开始的先后。 */
    executions: executions as readonly Execution[],
    /** 对象存储里的全部对象。 */
    objects: objects.keys as ReadonlySet<string>,
    addMachine,
    createAgent,
    bind,
    removeAgent,
    submit,
    stop,
    replyOnPhone,
    inject,
    close: async (): Promise<void> => {
      const closing = (async () => {
        for (const process of [...processes.values()].reverse()) await process.stop();
        await vmia.close();
      })();
      await time.finish("全部关闭", closing);
      objects.server.close();
      network.close();
      await time.settle();
      await time.stop();
      fs.rmSync(dir, { recursive: true, force: true });
    },
  };
}
