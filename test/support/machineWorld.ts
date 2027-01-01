/**
 * 网关、机器、大脑与 App 的公共布置，供 §6.7 的测试使用。
 * 都走真实的 HTTP / WebSocket、签名与子进程；只有 Codex 用替身 `fakeCodex.ts`，
 * 它把提示词当作命令发往执行端，所以任务的输出就是命令的输出。
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import type { TestContext } from "node:test";
import { fileURLToPath } from "node:url";

import { startLiveGatewayServer } from "@starlink/agent-gateway";
import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import { makeJwtOrchestratorAuthenticator } from "@starlink/agent-gateway/orchestratorAuth";
import { runCloudHost, type AgentHostDaemonHandle } from "@starlink/agent-host-runtime";
import { createAmgMobileWebSdk } from "@starlink/gateway-client-runtime";
import type { MachineBindingView } from "@starlink/gateway-contracts";
import {
  createTestIdentityProvider,
  makeMemoryHostKeyStore,
  startEnrolledHost,
  waitForCondition,
} from "@starlink/gateway-testkit";
import { enrollMachine, startMachineConnector } from "@starlink/machine-connector";
import { makeMachineTicketSigner } from "@starlink/machine-link";

export const ACCOUNT = "acc-1";
export const CODEX = fileURLToPath(new URL("../../packages/gateway-testkit/fakeCodex.ts", import.meta.url));
export const VERSION = "codex-cli 0.0.0-fake";

export type Closable = { readonly close: () => Promise<void> };

export const setUp = async (t: TestContext) => {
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
    dir, users, orchestrators, signer, gateway, api, enroll, startMachine, startBrain, bind, run, close, track, notices, routes,
    orchestrate, wakeBrain, openApp, phone, submit, replyOf,
  };
};
