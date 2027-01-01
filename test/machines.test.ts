/**
 * 规范 §6.7 第 1–4 点：大脑经网关操作另一台机器（T181、T184、T185、T187–T191 中不依赖 vmia 与直连的部分）。
 *
 * 网关、宿主机、机器都走真实的 HTTP / WebSocket、签名与子进程；只有 Codex 用替身 `fakeCodex.ts`，
 * 它把提示词当作命令发往执行端，所以任务的输出就是命令的输出。
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { test, type TestContext } from "node:test";
import { fileURLToPath } from "node:url";

import { startLiveGatewayServer } from "@starlink/agent-gateway";
import { makeJwtClientAuthenticator } from "@starlink/agent-gateway/clientAuth";
import {
  generateHostKey,
  signWithHostKey,
  type AgentHostDaemonHandle,
} from "@starlink/agent-host-runtime";
import { createAmgMobileWebSdk } from "@starlink/gateway-client-runtime";
import { MACHINE_TICKET_TTL_MS, type MachineBindingView } from "@starlink/gateway-contracts";
import {
  createTestIdentityProvider,
  isPidAlive,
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
  const gateway = await startLiveGatewayServer({
    clientAuthenticator: makeJwtClientAuthenticator(users),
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
        onNotice: ({ code }) => notices.push(code),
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

  const phone = track(
    createAmgMobileWebSdk({
      gatewayHttpBaseUrl: gateway.httpBaseUrl,
      gatewayWsBaseUrl: gateway.wsBaseUrl,
      accessToken: () => users.issue(ACCOUNT),
      accountId: ACCOUNT,
      deviceId: "phone",
      dbDir: dir,
    }),
  );
  await phone.connect();
  let tasks = 0;
  /** 让大脑执行一条命令，返回回复正文。 */
  const conversations = new Set<string>();
  /** 让大脑执行一条命令并返回回复；不指定会话则新建一个。 */
  const run = async (
    brain: AgentHostDaemonHandle,
    command: string,
    conversation?: string,
  ): Promise<string> => {
    const id = `r${++tasks}`;
    const conversationId = conversation ?? `cv-${id}`;
    const { agentId } = brain;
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
    await waitForCondition(
      `task ${id}`,
      () => brain.kernel.getRunStatus(id),
      (status) => status === "completed" || status === "failed",
    );
    const { items } = brain.kernel.getTimelineRange({
      conversationId,
      fromSeq: 1,
      toSeq: 100,
    }) as unknown as { items: { itemId: string }[] };
    return JSON.stringify(items.find((item) => item.itemId === `a-${id}`));
  };
  return {
    dir, users, signer, gateway, api, enroll, startMachine, startBrain, bind, run, close, notices,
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
  const { dir, enroll, startMachine, startBrain, bind, run, close, notices } = await setUp(t);
  const { machineId } = await enroll("box");
  const brain = await startBrain("ag-a");
  const marker = path.join(dir, "executed");
  const attempt = () => run(brain, `echo $STARLINK_EXEC_OWNER > ${marker}; echo done`);

  assert.match(await attempt(), /No machine is assigned/);
  await bind("ag-a", machineId, "work");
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
