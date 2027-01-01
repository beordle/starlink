/**
 * 规范 §6.7 第 1–5 点：大脑经网关或直接操作另一台机器，以及何时需要大脑运行
 * （T176–T179、T181、T184–T191 中不依赖 vmia 与编排方的部分）。
 *
 * 网关、宿主机、机器都走真实的 HTTP / WebSocket、签名与子进程；只有 Codex 用替身 `fakeCodex.ts`，
 * 它把提示词当作命令发往执行端，所以任务的输出就是命令的输出。
 */
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import * as fs from "node:fs";
import * as net from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { test, type TestContext } from "node:test";
import { fileURLToPath } from "node:url";

import { startLiveGatewayServer } from "@starlink/agent-gateway";
import { makeJwtClientAuthenticator } from "@starlink/agent-gateway/clientAuth";
import { makeJwtOrchestratorAuthenticator } from "@starlink/agent-gateway/orchestratorAuth";
import {
  generateHostKey,
  runCloudHost,
  signWithHostKey,
  type AgentHostDaemonHandle,
} from "@starlink/agent-host-runtime";
import { createAmgMobileWebSdk } from "@starlink/gateway-client-runtime";
import {
  MACHINE_TICKET_TTL_MS,
  WAKE_REQUEST_MS,
  type CloudAgentStates,
  type MachineBindingView,
} from "@starlink/gateway-contracts";
import {
  createTestIdentityProvider,
  isPidAlive,
  makeMemoryHostKeyStore,
  openSouthConnection,
  startEnrolledHost,
  waitForCondition,
} from "@starlink/gateway-testkit";
import { enrollMachine, machineKeyStore, startMachineConnector } from "@starlink/machine-connector";
import { makeMachineTicketSigner, startEngineEndpoint } from "@starlink/machine-link";
import { WebSocket } from "ws";

const ACCOUNT = "acc-1";
const CODEX = fileURLToPath(new URL("../packages/gateway-testkit/fakeCodex.ts", import.meta.url));
const VERSION = "codex-cli 0.0.0-fake";

type Closable = { readonly close: () => Promise<void> };

const setUp = async (t: TestContext) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-machines-"));
  const users = await createTestIdentityProvider();
  const signer = await makeMachineTicketSigner();
  const orchestrators = await createTestIdentityProvider({
    issuer: "https://orchestrator.test",
    audience: "agent-gateway-launch",
  });
  const gateway = await startLiveGatewayServer({
    clientAuthenticator: makeJwtClientAuthenticator(users),
    orchestratorAuthenticator: makeJwtOrchestratorAuthenticator({ ...orchestrators, clientAuth: users }),
    machineTicketSigner: signer,
    credentialRecheckMs: 50,
  });
  const running = new Set<Closable>();
  const track = <T extends Closable>(it: T): T => (running.add(it), it);
  const close = async (it: Closable) => {
    if (running.delete(it)) await it.close();
  };
  t.after(async () => {
    for (const it of [...running].reverse()) await close(it);
    await gateway.close();
    fs.rmSync(dir, { recursive: true, force: true });
  });

  const api = async (method: string, route: string, body?: object, accountId = ACCOUNT) => {
    const res = await fetch(`${gateway.httpBaseUrl}${route}`, {
      method,
      headers: { Authorization: `Bearer ${await users.issue(accountId)}` },
      ...(body && { body: JSON.stringify(body) }),
    });
    return { status: res.status, body: (await res.json()) as Record<string, any> };
  };

  /** 走真实的配对流程。 */
  const enroll = (name: string, accountId = ACCOUNT) =>
    enrollMachine({
      gatewayUrl: gateway.httpBaseUrl,
      stateDir: path.join(dir, name),
      displayName: name,
      expectAccountId: accountId,
      pollIntervalMs: 10,
      onPrompt: ({ userCode }) =>
        void api("POST", `/v1/agent-enrollments/by-code/${userCode}/approve`, undefined, accountId),
    });
  const notices: string[] = [];
  /** 大脑最近一次报告的连接路径。 */
  const routes: string[] = [];
  const startMachine = async (
    name: string,
    opts: Partial<Parameters<typeof startMachineConnector>[0]> = {},
  ) => {
    const machine = track(
      await startMachineConnector({
        gatewayUrl: gateway.httpBaseUrl,
        stateDir: path.join(dir, name),
        codexPath: CODEX,
        reconnectDelayMs: 20,
        onNotice: ({ code }) => notices.push(code),
        ...opts,
      }),
    );
    await waitForCondition("machine online", machine.isConnected, Boolean);
    return machine;
  };
  const startBrain = async (agentId: string, acpEnv: Record<string, string> = {}) =>
    track(
      await startEnrolledHost(gateway, {
        agentId,
        accountId: ACCOUNT,
        dbPath: path.join(dir, `${agentId}.sqlite`),
        workspaceDir: path.join(dir, `${agentId}-state`),
        reconnectDelayMs: 20,
        executeOnMachine: { codexPath: CODEX },
        acpCommand: CODEX,
        acpArgs: ["acp"],
        acpEnv,
        onNotice: ({ code, message }) => {
          notices.push(code);
          if (code === "MACHINE_CONNECTED") routes.push(message);
        },
      }),
    );
  const bind = async (
    agentId: string,
    machineId: string,
    workspace: string,
    extra: object = {},
  ): Promise<{ status: number; code?: string; binding?: MachineBindingView }> => {
    const { status, body } = await api("PUT", `/v1/agents/${agentId}/machine`, {
      machineId,
      workspaceDir: path.join(dir, workspace),
      ...extra,
    });
    return { status, ...body };
  };

  const orchestrate = async (
    method: string,
    route: string,
    body?: object,
    orchestratorId = "cloud",
  ): Promise<any> => {
    const res = await fetch(`${gateway.httpBaseUrl}${route}`, {
      method,
      headers: { Authorization: `Bearer ${await orchestrators.issue(orchestratorId)}` },
      ...(body && { body: JSON.stringify(body) }),
    });
    assert.equal(res.status, 200, `${method} ${route}`);
    return res.json();
  };
  let launches = 0;
  /** 编排方启动一次大脑；数据留在同一个文件里，每次都是新的密钥。 */
  const wakeBrain = async (agentId: string) => {
    const { launchGrant } = await orchestrate("POST", `/v1/agents/${agentId}/launches`, {
      launchId: `l-${++launches}`,
      previousInstance: "terminated",
      dataOrigin: "same_volume",
    });
    const host = track(
      runCloudHost({
        gatewayUrl: gateway.httpBaseUrl,
        dbPath: path.join(dir, `${agentId}.sqlite`),
        workspaceDir: path.join(dir, `${agentId}-state`),
        keyStore: makeMemoryHostKeyStore(),
        readLaunchGrant: async () => launchGrant,
        reconnectDelayMs: 20,
        retryIntervalMs: 20,
        executeOnMachine: { codexPath: CODEX },
        acpCommand: CODEX,
        acpArgs: ["acp"],
      }),
    );
    await waitForCondition("brain online", host.current, Boolean);
    return host;
  };

  /** 每台设备有自己的本地副本。 */
  const openApp = async (deviceId: string) => {
    const dbDir = path.join(dir, `app-${deviceId}`);
    fs.mkdirSync(dbDir);
    const app = track(
      createAmgMobileWebSdk({
        gatewayHttpBaseUrl: gateway.httpBaseUrl,
        gatewayWsBaseUrl: gateway.wsBaseUrl,
        accessToken: () => users.issue(ACCOUNT),
        accountId: ACCOUNT,
        deviceId,
        dbDir,
      }),
    );
    await app.connect();
    return app;
  };
  const phone = await openApp("phone");
  let tasks = 0;
  const conversations = new Set<string>();
  /** 提交一个任务，内容就是要执行的命令；不指定会话则新建一个。 */
  const submit = async (agentId: string, command: string, conversation?: string) => {
    const id = `r${++tasks}`;
    const conversationId = conversation ?? `cv-${id}`;
    const nowMs = Date.now();
    if (!conversations.has(conversationId)) {
      conversations.add(conversationId);
      await phone.submitMailboxCommand({
        agentId,
        clientCommandId: `create-${id}`,
        command: { kind: "conversation.create", conversationId, title: "t", nowMs },
      });
    }
    await phone.submitMailboxCommand({
      agentId,
      clientCommandId: `submit-${id}`,
      command: {
        kind: "turn.submit",
        conversationId,
        runId: id,
        userItemId: `u-${id}`,
        assistantItemId: `a-${id}`,
        promptText: command,
        nowMs,
      },
    });
    return { id, conversationId, commandId: `submit-${id}` };
  };
  /** 等任务结束，返回回复。 */
  const replyOf = async (
    brain: AgentHostDaemonHandle,
    { id, conversationId }: { readonly id: string; readonly conversationId: string },
  ): Promise<string> => {
    await waitForCondition(
      `task ${id}`,
      // 还在信箱里的任务，大脑并不知道。
      () => brain.kernel.db.prepare("SELECT 1 FROM runs WHERE run_id = ?").get(id) && brain.kernel.getRunStatus(id),
      (status) => status === "completed" || status === "failed",
    );
    const { items } = brain.kernel.getTimelineRange({
      conversationId,
      fromSeq: 1,
      toSeq: 100,
    }) as unknown as { items: { itemId: string }[] };
    return JSON.stringify(items.find((item) => item.itemId === `a-${id}`));
  };
  const run = async (
    brain: AgentHostDaemonHandle,
    command: string,
    conversation?: string,
  ): Promise<string> => replyOf(brain, await submit(brain.agentId, command, conversation));
  return {
    dir, users, signer, gateway, api, enroll, startMachine, startBrain, bind, run, close, track, notices, routes,
    orchestrate, wakeBrain, openApp, phone, submit, replyOf,
  };
};

/** 机器直连端口前面的一段“网络”，可以随时切断。 */
const openNetwork = async () => {
  const sockets = new Set<net.Socket>();
  let target = 0;
  const server = net.createServer((inbound) => {
    const outbound = net.connect(target, "127.0.0.1");
    for (const [from, to] of [[inbound, outbound], [outbound, inbound]] as const) {
      sockets.add(from);
      from.on("error", () => {});
      from.once("close", () => (sockets.delete(from), to.destroy()));
      from.pipe(to);
    }
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return {
    port: (server.address() as net.AddressInfo).port,
    leadTo: (port: number | null) => void (target = port!),
    close: async () => {
      const closed = new Promise((resolve) => server.close(resolve));
      for (const socket of sockets) socket.destroy();
      await closed;
    },
  };
};

const pidFrom = (file: string): Promise<number> =>
  waitForCondition(
    file,
    () => (fs.existsSync(file) ? Number(fs.readFileSync(file, "utf8")) : 0),
    (pid) => pid > 0,
  );
const isGone = (pid: number) => waitForCondition(`${pid} gone`, () => isPidAlive(pid), (a) => !a);

test("T184：两个大脑同时使用一台机器：命令在机器上执行，互不影响；大脑里什么也不执行", async (t) => {
  const { dir, enroll, startMachine, startBrain, bind, run, close, api } = await setUp(t);
  const { machineId } = await enroll("box");
  const machine = await startMachine("box");
  const [a, b] = [await startBrain("ag-a"), await startBrain("ag-b")];
  assert.equal((await bind("ag-a", machineId, "work-a")).status, 200);
  assert.equal((await bind("ag-b", machineId, "work-b")).status, 200);

  // 各自等到对方写下文件才结束，因此只有真正同时执行才能完成。
  const meet = (mine: string, other: string) =>
    `touch ../${mine}; while [ ! -e ../${other} ]; do sleep 0.05; done; pwd; echo "from ${mine} $STARLINK_EXEC_OWNER"`;
  const [outA, outB] = await Promise.all([run(a, meet("a", "b")), run(b, meet("b", "a"))]);
  assert.match(outA, new RegExp(`work-a.*from a ${machineId}/`));
  assert.match(outB, new RegExp(`work-b.*from b ${machineId}/`));
  assert.equal(machine.sessions.running().size, 2);

  const { body } = await api("GET", "/v1/machines");
  assert.deepEqual(
    body["machines"].map((m: any) => [m.machineId, m.displayName, m.bindings.length]),
    [[machineId, "box", 2]],
  );

  await close(a);
  assert.match(await run(b, "echo still here"), /still here/);
  assert.equal(fs.existsSync(path.join(dir, "ag-b-state", "b")), false);
});

test("T185：同一目录默认只给一台 Agent；明确同意后才共用", async (t) => {
  const { enroll, startBrain, bind, api } = await setUp(t);
  const { machineId } = await enroll("box");
  const foreign = await enroll("foreign", "acc-2");
  await startBrain("ag-a");
  await startBrain("ag-b");
  assert.equal((await bind("ag-a", machineId, "work")).status, 200);
  for (const spelling of ["work", "work/", "x/../work"]) {
    assert.equal((await bind("ag-b", machineId, spelling)).code, "WORKSPACE_IN_USE");
  }
  assert.equal((await bind("ag-b", machineId, "work", { shareWorkspace: true })).status, 200);

  assert.equal((await bind("ag-a", foreign.machineId, "work")).status, 403);
  assert.equal((await bind("ag-a", "ag-b", "work")).code, "MACHINE_NOT_FOUND");
  assert.equal((await bind(machineId, machineId, "work")).code, "AGENT_NOT_FOUND");
  const relative = await api("PUT", "/v1/agents/ag-a/machine", { machineId, workspaceDir: "work" });
  assert.equal(relative.body["code"], "WORKSPACE_INVALID");
});

test("T187：没有绑定、机器离线或引擎不支持时明确失败，命令不在大脑里执行；机器回来后照常使用", async (t) => {
  const { dir, enroll, startMachine, startBrain, bind, run, close, notices, gateway } = await setUp(t);
  const { machineId } = await enroll("box");
  const brain = await startBrain("ag-a");
  const marker = path.join(dir, "executed");
  const attempt = () => run(brain, `echo $STARLINK_EXEC_OWNER > ${marker}; echo done`);

  assert.match(await attempt(), /No machine is assigned/);
  await bind("ag-a", machineId, "work");
  // 网关以为机器在线（例如持有连接的副本刚刚崩溃），任务因此照常派发。
  gateway.kernel.machinePresence.keepOnline([{ machineId, connectionGeneration: 0 }], Date.now());
  assert.match(await attempt(), /REMOTE_UNAVAILABLE/);
  assert.ok(notices.includes("MACHINE_OFFLINE"));
  assert.equal(fs.existsSync(marker), false);

  const machine = await startMachine("box");
  assert.match(await attempt(), /done/);
  assert.match(fs.readFileSync(marker, "utf8"), new RegExp(machineId));
  await close(machine);
  fs.rmSync(marker);

  await startMachine("box");
  const local = await startBrain("ag-local", { FAKE_ENGINE_NAME: "opencode" });
  await bind("ag-local", machineId, "work-2");
  assert.match(await run(local, `touch ${marker}`), /cannot run its tools on another machine/);
  assert.equal(fs.existsSync(marker), false);
});

test("改绑工作目录后，已有会话从下一次任务起在新目录执行", async (t) => {
  const { enroll, startMachine, startBrain, bind, run } = await setUp(t);
  const { machineId } = await enroll("box");
  await startMachine("box");
  const brain = await startBrain("ag-a");
  await bind("ag-a", machineId, "before");
  assert.match(await run(brain, "pwd", "cv"), /\/before/);
  await bind("ag-a", machineId, "after");
  assert.match(await run(brain, "pwd", "cv"), /\/after/);
});

test("T188/T191：过期、给别的机器、绑定已删除、签名不对的票据都被拒绝；Codex 版本须相同", async (t) => {
  const { enroll, startMachine, startBrain, bind, gateway, signer, api } = await setUp(t);
  const { machineId } = await enroll("box");
  await startMachine("box");
  await startBrain("ag-a");
  await bind("ag-a", machineId, "work");

  const { bindingId, workspaceDir } = gateway.kernel.machineBindings.forAgent("ag-a")!;
  const authorityEpoch = gateway.kernel.registry.find("ag-a")!.authorityEpoch;
  const claims = { aud: machineId, agentId: "ag-a", bindingId, workspaceDir, authorityEpoch };
  /** 以给定票据连接，返回被拒绝的原因；成功则为空。 */
  const knock = async (ticket: string, codexVersion = VERSION): Promise<string | null> => {
    let refusal: string | null = null;
    const endpoint = await startEngineEndpoint({
      gatewayUrl: gateway.httpBaseUrl,
      codexVersion,
      requestTicket: async () => ({ ticket, machineId, workspaceDir }),
      onRefused: ({ code }) => (refusal = code),
    });
    await new Promise<void>((resolve) => {
      const ws = new WebSocket(endpoint.url);
      ws.on("open", () => ws.close());
      ws.on("error", () => {});
      ws.on("close", () => resolve());
    });
    await endpoint.close();
    return refusal;
  };
  const now = Date.now();
  const valid = await signer.sign(claims, now);
  assert.equal(await knock(valid), null);
  assert.equal(await knock(valid, "codex-cli 9.9.9"), "MACHINE_PROTOCOL_MISMATCH");
  const refusals: [string, string][] = [
    [await signer.sign(claims, now - MACHINE_TICKET_TTL_MS - 1_000), "MACHINE_TICKET_INVALID"],
    [await signer.sign({ ...claims, aud: "mc-other" }, now), "MACHINE_TICKET_INVALID"],
    [await (await makeMachineTicketSigner()).sign(claims, now), "MACHINE_TICKET_INVALID"],
    ["", "MACHINE_TICKET_INVALID"],
    [await signer.sign({ ...claims, bindingId: "mb_other" }, now), "MACHINE_ACCESS_DENIED"],
    [
      await signer.sign({ ...claims, authorityEpoch: authorityEpoch - 1 }, now),
      "MACHINE_ACCESS_DENIED",
    ],
  ];
  for (const [ticket, code] of refusals) assert.equal(await knock(ticket), code);

  await api("DELETE", "/v1/agents/ag-a/machine");
  assert.equal(await knock(valid), "MACHINE_ACCESS_DENIED");
});

test("T181/T189：解绑、换大脑或解绑机器时，执行进程与它启动的命令立即结束，包括脱离进程组的后台命令", async (t) => {
  const { dir, enroll, startMachine, startBrain, bind, run, close, api } = await setUp(t);
  const { machineId } = await enroll("box");
  const machine = await startMachine("box");
  let brain = await startBrain("ag-a");
  /** 前台命令一直不结束；`setsid` 的后台命令不在它的进程组里。 */
  const hang = async (name: string) => {
    const files = [`${name}-fg`, `${name}-bg`].map((f) => path.join(dir, f));
    void run(
      brain,
      `setsid sh -c 'echo $$ > ${files[1]}; exec sleep 300' & echo $$ > ${files[0]}; exec sleep 300`,
    ).catch(() => {});
    return Promise.all(files.map(pidFrom));
  };

  await bind("ag-a", machineId, "work");
  const unbound = await hang("unbound");
  await api("DELETE", "/v1/agents/ag-a/machine");
  await Promise.all(unbound.map(isGone));

  await bind("ag-a", machineId, "work");
  const replaced = await hang("replaced");
  await close(brain);
  assert.ok(replaced.every(isPidAlive), "大脑只是断开时，命令应当继续运行");
  brain = await startBrain("ag-a");
  await Promise.all(replaced.map(isGone));
  assert.match(await run(brain, "echo new brain"), /new brain/);

  const revoked = await hang("revoked");
  assert.equal((await api("DELETE", `/v1/agents/${machineId}`)).status, 200);
  await Promise.all(revoked.map(isGone));
  await waitForCondition("rejected", machine.isCredentialRejected, Boolean);
  assert.deepEqual((await api("GET", "/v1/agents/ag-a/machine")).body, { binding: null });
});

test("T190：大脑很久没有回来时，机器结束它的执行进程，不影响其他大脑", async (t) => {
  const { enroll, startMachine, startBrain, bind, run, close } = await setUp(t);
  const { machineId } = await enroll("box");
  const machine = await startMachine("box", { abandonedAfterMs: 300 });
  const [a, b] = [await startBrain("ag-a"), await startBrain("ag-b")];
  await bind("ag-a", machineId, "work-a");
  await bind("ag-b", machineId, "work-b");
  const busy = run(b, "sleep 1.5; echo finished");
  await run(a, "true");
  await close(a);
  await waitForCondition("a ended", () => machine.sessions.running().has("ag-a"), (has) => !has);
  assert.ok(machine.sessions.running().has("ag-b"));
  assert.match(await busy, /finished/);
});

test("配对的类型不能混用：机器不能当作 Agent 连接，Agent 的身份也不能登记成机器", async (t) => {
  const { dir, gateway, enroll, startBrain, api } = await setUp(t);
  const { machineId } = await enroll("box");
  assert.match(machineId, /^mc_/);
  assert.deepEqual(await enroll("box"), { machineId, accountId: ACCOUNT });

  const south = await openSouthConnection(gateway, "control");
  const key = machineKeyStore(path.join(dir, "box")).load().active!;
  south.send({ type: "SOUTH_HELLO", proof: await south.sign(key, { agentId: machineId }) });
  assert.equal((await south.closed).reason, "AGENT_PROOF_INVALID");

  await startBrain("ag-a");
  const claims = { aud: gateway.httpBaseUrl, kind: "machine", agentId: "ag-a", displayName: "x", platform: "x" };
  const res = await fetch(`${gateway.httpBaseUrl}/v1/agent-enrollments`, {
    method: "POST",
    body: JSON.stringify({
      request: await signWithHostKey(await generateHostKey(0), "starlink-enroll+jwt", "jwk", claims),
    }),
  });
  const { userCode } = (await res.json()) as { userCode: string };
  const approval = await api("POST", `/v1/agent-enrollments/by-code/${userCode}/approve`);
  assert.equal(approval.body["code"], "AGENT_HOST_MODE_MISMATCH");
});

test("T186：能直连时不经网关；命令执行中直连断开则改走中转，命令只执行一次且输出完整", async (t) => {
  const { dir, enroll, startMachine, startBrain, bind, run, close, track, routes } = await setUp(t);
  const { machineId } = await enroll("box");
  const network = track(await openNetwork());
  const machine = await startMachine("box", {
    direct: { publicUrl: `http://127.0.0.1:${network.port}`, host: "127.0.0.1", port: 0 },
  });
  network.leadTo(machine.directPort);
  const brain = await startBrain("ag-a");
  await bind("ag-a", machineId, "work");
  const started = path.join(dir, "started");
  const result = run(brain, `echo $$ >> ${started}; sleep 1; echo complete`);
  await pidFrom(started);
  assert.deepEqual(routes, ["Connected to the machine directly"]);

  await close(network);
  assert.match(await result, /complete/);
  assert.equal(fs.readFileSync(started, "utf8").trim().split("\n").length, 1);
  assert.match(routes.at(-1)!, /through the gateway; direct connection failed: .*ECONNREFUSED/);
});

test("T188/T189：直连同样由机器验票；解绑立即切断直连", async (t) => {
  const { enroll, startMachine, startBrain, bind, gateway, signer, api } = await setUp(t);
  const { machineId } = await enroll("box");
  const machine = await startMachine("box", {
    direct: { publicUrl: "http://127.0.0.1:1", host: "127.0.0.1", port: 0 },
  });
  await startBrain("ag-a");
  await bind("ag-a", machineId, "work");
  const { bindingId, workspaceDir } = gateway.kernel.machineBindings.forAgent("ag-a")!;
  const authorityEpoch = gateway.kernel.registry.find("ag-a")!.authorityEpoch;
  const claims = { aud: machineId, agentId: "ag-a", bindingId, workspaceDir, authorityEpoch };
  const knock = (ticket: string, version = VERSION, id = machineId) => {
    const ws = new WebSocket(`ws://127.0.0.1:${machine.directPort}/m/${id}`, {
      headers: { authorization: `Bearer ${ticket}`, "x-starlink-codex-version": version },
    });
    const status = new Promise<number>((resolve) => {
      ws.on("open", () => resolve(101));
      ws.on("unexpected-response", (_req, res) => (resolve(res.statusCode!), ws.terminate()));
      ws.on("error", () => {});
    });
    return { ws, status };
  };
  const now = Date.now();
  const valid = await signer.sign(claims, now);
  assert.equal(await knock("").status, 401);
  assert.equal(await knock(await (await makeMachineTicketSigner()).sign(claims, now)).status, 401);
  assert.equal(
    await knock(await signer.sign({ ...claims, authorityEpoch: authorityEpoch - 1 }, now)).status,
    403,
  );
  assert.equal(await knock(valid, "codex-cli 9.9.9").status, 409);
  assert.equal(await knock(valid, VERSION, "mc_other").status, 404);

  const { ws, status } = knock(valid);
  assert.equal(await status, 101);
  const closed = new Promise((resolve) => ws.on("close", resolve));
  await api("DELETE", "/v1/agents/ag-a/machine");
  await closed;
  assert.equal(await knock(valid).status, 403);
});

test("直连地址的证书不受信任时不送出票据，改走中转；明文入口只能监听回环地址", async (t) => {
  const { dir, enroll, startMachine, startBrain, bind, run, track, routes } = await setUp(t);
  const { machineId } = await enroll("box");
  const listen = { host: "0.0.0.0", port: 0 };
  await assert.rejects(
    startMachine("box", { direct: { publicUrl: "https://box.example", ...listen } }),
    /--tls-cert/,
  );
  await assert.rejects(
    startMachine("box", { direct: { publicUrl: "http://box.example", ...listen } }),
    { code: "MACHINE_DIRECT_URL_INVALID" },
  );

  const [certFile, keyFile] = ["cert.pem", "key.pem"].map((name) => path.join(dir, name));
  execFileSync(
    "openssl",
    `req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -subj /CN=localhost -addext subjectAltName=DNS:localhost -days 1 -keyout ${keyFile} -out ${certFile}`.split(" "),
    { stdio: "ignore" },
  );
  const network = track(await openNetwork());
  const machine = await startMachine("box", {
    direct: {
      publicUrl: `https://localhost:${network.port}`,
      host: "127.0.0.1",
      port: 0,
      tls: { certFile: certFile!, keyFile: keyFile! },
    },
  });
  network.leadTo(machine.directPort);
  const brain = await startBrain("ag-a");
  await bind("ag-a", machineId, "work");
  assert.match(await run(brain, "echo hello"), /hello/);
  assert.match(routes.at(-1)!, /through the gateway; direct connection failed: .*self-signed/);
});

test("直连地址没有反应时，约 1 秒后改走中转", async (t) => {
  const { enroll, startMachine, startBrain, bind, run, routes } = await setUp(t);
  const { machineId } = await enroll("box");
  const held: net.Socket[] = [];
  const silent = net.createServer((socket) => void held.push(socket.on("error", () => {})));
  await new Promise<void>((resolve) => silent.listen(0, "127.0.0.1", resolve));
  t.after(() => {
    for (const socket of held) socket.destroy();
    silent.close();
  });
  const publicUrl = `https://localhost:${(silent.address() as net.AddressInfo).port}`;
  await startMachine("box", { direct: { publicUrl, host: "127.0.0.1", port: 0 } });
  const brain = await startBrain("ag-a");
  await bind("ag-a", machineId, "work");
  assert.match(await run(brain, "echo hello"), /hello/);
  assert.match(routes.at(-1)!, /through the gateway; direct connection failed: Timed out/);
});

const AGENT_ACCOUNT = { accountId: ACCOUNT, displayName: "云端" };

test("T176/T177/T178：大脑只在有事可做时才需要运行：机器离线时任务留在信箱，上线后唤醒并执行", async (t) => {
  const s = await setUp(t);
  const { agentId } = await s.orchestrate("POST", "/v1/agents", { requestId: "r1", ...AGENT_ACCOUNT });
  const { machineId } = await s.enroll("box");
  await s.bind(agentId, machineId, "work");
  const states = (since = ""): Promise<CloudAgentStates> =>
    s.orchestrate("GET", `/v1/cloud-agents/state?since=${since}`);
  const settled = (needed: boolean) =>
    waitForCondition(`needed=${needed}`, () => s.gateway.kernel.cloudAgents.list("cloud", Date.now()), ({ agents }) => agents[0]!.needed === needed);

  const fresh = await states();
  assert.deepEqual(fresh.agents.map((a) => [a.agentId, a.revoked, a.needed]), [[agentId, false, false]]);
  assert.deepEqual((await s.orchestrate("GET", "/v1/cloud-agents/state", undefined, "other")).agents, []);

  // 新建会话不需要机器，因此先唤醒一次；任务仍在等机器。
  const waiting = states(fresh.version);
  const task = await s.submit(agentId, "echo ran on $STARLINK_EXEC_OWNER");
  assert.equal((await waiting).agents[0]!.needed, true);
  const first = await s.wakeBrain(agentId);
  await settled(false);
  const pending = () =>
    s.gateway.kernel.listMailboxEntries(ACCOUNT, agentId).map((e) => [e.clientCommandId, e.status]);
  assert.deepEqual(pending(), [[task.commandId, "pending"]]);
  await s.close(first);
  const asleep = await states();
  assert.equal(asleep.agents[0]!.needed, false);
  const withdrawn = await s.submit(agentId, "echo never", task.conversationId);
  assert.ok(s.gateway.kernel.cancelMailboxCommand(ACCOUNT, agentId, withdrawn.commandId));
  assert.equal((await states()).version, asleep.version);

  // 机器上线，编排方随即得知，唤醒后任务自动开始。
  const noticed = states(asleep.version);
  await s.startMachine("box");
  assert.equal((await noticed).agents[0]!.needed, true);
  const second = await s.wakeBrain(agentId);
  assert.match(await s.replyOf(second.current()!, task), new RegExp(`ran on ${machineId}`));
  const { agents } = await settled(false);
  assert.ok(agents[0]!.idleSinceMs > asleep.agents[0]!.idleSinceMs);

  // 大脑在任务执行中停掉：仍然需要它，接着启动即可收尾。
  const pidFile = path.join(s.dir, "pid");
  await s.submit(agentId, `echo $$ > ${pidFile}; sleep 30`);
  await pidFrom(pidFile);
  await s.close(second);
  assert.equal((await states()).agents[0]!.needed, true);
  await s.wakeBrain(agentId);
  await settled(false);

  s.gateway.revokeAgent(ACCOUNT, agentId);
  const revoked = (await states()).agents[0]!;
  assert.deepEqual([revoked.revoked, revoked.needed], [true, false]);
});

test("读取休眠大脑里的内容会唤醒它；已经看过全部内容的客户端与未读标记不会", async (t) => {
  const s = await setUp(t);
  const { agentId } = await s.orchestrate("POST", "/v1/agents", { requestId: "r1", ...AGENT_ACCOUNT });
  const state = () => s.gateway.kernel.cloudAgents.list("cloud", Date.now()).agents[0]!;
  const offline = { code: "AGENT_OFFLINE" };
  // 从未运行过的大脑里什么也没有。
  await assert.rejects(s.phone.syncAgent(agentId), offline);
  assert.equal(state().needed, false);

  const { machineId } = await s.enroll("box");
  await s.startMachine("box");
  await s.bind(agentId, machineId, "work");
  const brain = await s.wakeBrain(agentId);
  const task = await s.submit(agentId, "echo hi");
  await s.replyOf(brain.current()!, task);
  await waitForCondition("idle", state, ({ needed }) => !needed);
  await s.phone.syncAgent(agentId);
  await s.close(brain);

  await assert.rejects(s.phone.syncAgent(agentId), offline);
  await s.phone.submitMailboxCommand({
    agentId,
    clientCommandId: "read",
    command: {
      kind: "conversation.markRead",
      conversationId: task.conversationId,
      readVisibleSeq: 1,
      nowMs: Date.now(),
    },
  });
  assert.equal(state().needed, false);

  const tablet = await s.openApp("tablet");
  await assert.rejects(tablet.syncAgent(agentId), offline);
  const woken = state();
  assert.equal(woken.needed, true);
  assert.ok(woken.idleSinceMs > Date.now());
  assert.ok(woken.idleSinceMs <= Date.now() + WAKE_REQUEST_MS);
  // 唤醒之后，平板不必再做什么就能追平，攒下的未读标记也一并送达。
  await s.wakeBrain(agentId);
  await waitForCondition("tablet caught up", () => JSON.stringify(tablet.getSnapshot()), (v) => v.includes(task.conversationId));
  await waitForCondition("read delivered", () => s.gateway.kernel.getPendingMailboxCount(agentId), (n) => n === 0);
});
