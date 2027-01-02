/**
 * F.7a — 真实多 OS 进程双网关 Pod 滚动升级（`SIGUSR1` 摘流切换）与 `SIGKILL` 强杀恢复 E2E：
 *
 * 拉起完全独立的 OS 子进程：
 * - Gateway Pod 1 与 Gateway Pod 2（两个独立 `node apps/agent-gateway/bin.ts` 进程，共享同一真实 SQLite WAL 与同一机器票据密钥）
 * - 真实宿主机子进程（`node packages/agent-host-runtime/bin.ts` + `t3code` 的 `acp-mock-peer.ts`）
 * - 真实机器连接器子进程（`node apps/machine-connector/bin.ts`）
 * - 客户端 A（连 Pod 1）与客户端 B（连 Pod 2）
 *
 * 验证：
 * 1. 跨 Pod SQLite WAL 路由：客户端 B 向 Pod 2 提交任务，连在 Pod 1 的真实宿主机子进程接力执行并完成；
 * 2. 真实 `SIGUSR1` 优雅摘流 + 滚动切换：LB 切到 Pod 2，向 Pod 1 发送 `SIGUSR1`，Pod 1 打印 `GATEWAY_DRAINING` 并按时限切断连接，
 *    宿主机与机器连接器子进程自动重连到 Pod 2，新任务在 Pod 2 端到端完成；
 * 3. 真实 `SIGKILL` 崩溃与 SQLite WAL 恢复：强杀 Pod 2，校验 SQLite `PRAGMA integrity_check === "ok"`，
 *    拉起 Pod 3 接管同一控制库，宿主机与客户端自动恢复并完成新任务。
 */
import * as assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { generateKeyPairSync } from "node:crypto";
import * as fs from "node:fs";
import * as net from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

import { createAmgMobileWebSdk } from "@starlink/gateway-client-runtime";
import {
  createTestIdentityProvider,
  enrollAgentHostOsProcess,
  isPidAlive,
  spawnAgentHostOsProcess,
  waitForCondition,
} from "@starlink/gateway-testkit";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT_DIR = path.resolve(__dirname, "..");
const GATEWAY_BIN = path.resolve(ROOT_DIR, "apps/agent-gateway/bin.ts");
const HOST_BIN = path.resolve(ROOT_DIR, "packages/agent-host-runtime/bin.ts");
const MACHINE_BIN = path.resolve(ROOT_DIR, "apps/machine-connector/bin.ts");
const T3_MOCK_PEER = path.resolve(ROOT_DIR, "packages/gateway-testkit/t3StatefulAcpPeer.ts");

interface ManagedGatewayProc {
  readonly child: ChildProcess;
  readonly pid: number;
  readonly port: number;
  readonly httpBaseUrl: string;
  readonly wsBaseUrl: string;
  readonly stdoutLines: string[];
  readonly stderrLines: string[];
  readonly killHard: () => Promise<void>;
  readonly close: () => Promise<void>;
}

/** 可动态切换后端端口的最小 TCP 反向代理（模拟单入口 Service/Ingress）。 */
async function startTcpSwitchProxy(initialTargetPort: number) {
  let targetPort = initialTargetPort;
  const activeSockets = new Set<net.Socket>();
  const server = net.createServer((client) => {
    activeSockets.add(client);
    const upstream = net.connect(targetPort, "127.0.0.1");
    activeSockets.add(upstream);
    client.pipe(upstream);
    upstream.pipe(client);
    const cleanup = () => {
      activeSockets.delete(client);
      activeSockets.delete(upstream);
      if (!client.destroyed) client.destroy();
      if (!upstream.destroyed) upstream.destroy();
    };
    client.on("error", cleanup);
    upstream.on("error", cleanup);
    client.on("close", cleanup);
    upstream.on("close", cleanup);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
  const { port } = server.address() as net.AddressInfo;
  return {
    port,
    httpBaseUrl: `http://127.0.0.1:${port}`,
    wsBaseUrl: `ws://127.0.0.1:${port}`,
    setTargetPort: (nextPort: number) => {
      targetPort = nextPort;
    },
    close: async () => {
      for (const s of activeSockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

function waitExit(child: ChildProcess, timeoutMs = 5_000): Promise<void> {
  if (child.exitCode !== null || child.signalCode !== null) return Promise.resolve();
  return new Promise((resolve) => {
    const timer = setTimeout(() => {
      try {
        child.kill("SIGKILL");
      } catch {
        // already dead
      }
      resolve();
    }, timeoutMs);
    child.once("exit", () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

async function spawnCustomGatewayPod(opts: {
  readonly gatewayId: string;
  readonly dbPath: string;
  readonly jwksFile: string;
  readonly issuer: string;
  readonly audience: string;
  readonly ticketKeyFile: string;
  readonly publicUrl: string;
  readonly recheckMs: number;
  readonly drainCutoffMs: number;
}): Promise<ManagedGatewayProc> {
  const child = spawn(
    process.execPath,
    [
      "--no-warnings",
      GATEWAY_BIN,
      "--db",
      opts.dbPath,
      "--port",
      "0",
      "--gateway-id",
      opts.gatewayId,
      "--public-url",
      opts.publicUrl,
      "--auth-jwks",
      opts.jwksFile,
      "--auth-issuer",
      opts.issuer,
      "--auth-audience",
      opts.audience,
      "--machine-ticket-key",
      opts.ticketKeyFile,
      "--recheck-ms",
      String(opts.recheckMs),
      "--drain-cutoff-ms",
      String(opts.drainCutoffMs),
    ],
    { stdio: ["ignore", "pipe", "pipe"] },
  );

  const stdoutLines: string[] = [];
  const stderrLines: string[] = [];
  let readyBuf = "";
  const ready = new Promise<{ pid: number; port: number; httpBaseUrl: string; wsBaseUrl: string }>(
    (resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error(`${opts.gatewayId} 启动超时: ${stderrLines.join("\n")}`)),
        15_000,
      );
      child.stdout.setEncoding("utf8").on("data", (chunk: string) => {
        readyBuf += chunk;
        for (const line of readyBuf.split("\n")) {
          const trimmed = line.trim();
          if (trimmed) stdoutLines.push(trimmed);
          if (trimmed.startsWith("GATEWAY_READY ")) {
            clearTimeout(timer);
            resolve(JSON.parse(trimmed.slice("GATEWAY_READY ".length)));
          }
        }
        readyBuf = readyBuf.slice(readyBuf.lastIndexOf("\n") + 1);
      });
      child.stderr.setEncoding("utf8").on("data", (chunk: string) => {
        stderrLines.push(chunk.trim());
      });
      child.once("exit", (code, sig) => {
        clearTimeout(timer);
        reject(new Error(`${opts.gatewayId} 提前退出 (${code ?? sig}): ${stderrLines.join("\n")}`));
      });
    },
  );

  const info = await ready;
  return {
    child,
    pid: info.pid,
    port: info.port,
    httpBaseUrl: info.httpBaseUrl,
    wsBaseUrl: info.wsBaseUrl,
    stdoutLines,
    stderrLines,
    killHard: async () => {
      if (child.exitCode === null && child.signalCode === null) {
        child.kill("SIGKILL");
      }
      await waitExit(child);
    },
    close: async () => {
      if (child.exitCode === null && child.signalCode === null) {
        child.kill("SIGTERM");
      }
      await waitExit(child);
    },
  };
}

async function enrollAndSpawnMachineProcess(opts: {
  readonly gatewayUrl: string;
  readonly stateDir: string;
  readonly accountId: string;
  readonly token: string;
  readonly codexPath: string;
}): Promise<{ readonly machineId: string; readonly child: ChildProcess; readonly close: () => Promise<void> }> {
  // 1. 配对机器（独立子进程）
  const enroll = spawn(
    process.execPath,
    [
      "--no-warnings",
      MACHINE_BIN,
      "enroll",
      "--gateway",
      opts.gatewayUrl,
      "--state-dir",
      opts.stateDir,
      "--name",
      "e2e-machine",
      "--expect-account",
      opts.accountId,
      "--poll-interval-ms",
      "50",
    ],
    { stdio: ["ignore", "pipe", "pipe"] },
  );

  const enrolled = await new Promise<{ machineId: string }>((resolve, reject) => {
    let buf = "";
    let stderr = "";
    let approved = false;
    const timer = setTimeout(() => reject(new Error(`机器配对超时: ${stderr}`)), 15_000);
    enroll.stdout.setEncoding("utf8").on("data", (chunk: string) => {
      buf += chunk;
      const lines = buf.split("\n");
      buf = lines.pop() ?? "";
      for (const line of lines) {
        const trimmed = line.trim();
        if (trimmed.startsWith("ENROLL_PENDING ") && !approved) {
          approved = true;
          const prompt = JSON.parse(trimmed.slice("ENROLL_PENDING ".length)) as { userCode: string };
          void fetch(`${opts.gatewayUrl}/v1/agent-enrollments/by-code/${prompt.userCode}/approve`, {
            method: "POST",
            headers: { Authorization: `Bearer ${opts.token}` },
          });
        } else if (trimmed.startsWith("ENROLLED ")) {
          clearTimeout(timer);
          resolve(JSON.parse(trimmed.slice("ENROLLED ".length)));
        }
      }
    });
    enroll.stderr.setEncoding("utf8").on("data", (c: string) => void (stderr += c));
    enroll.once("exit", (code, sig) => {
      if (code !== 0) {
        clearTimeout(timer);
        reject(new Error(`机器配对进程退出 (${code ?? sig}): ${stderr}`));
      }
    });
  });
  await waitExit(enroll);

  // 2. 启动常驻机器连接器子进程
  const child = spawn(
    process.execPath,
    [
      "--no-warnings",
      MACHINE_BIN,
      "--gateway",
      opts.gatewayUrl,
      "--state-dir",
      opts.stateDir,
      "--codex",
      opts.codexPath,
    ],
    { stdio: ["ignore", "pipe", "pipe"] },
  );
  await new Promise<void>((resolve, reject) => {
    let buf = "";
    let stderr = "";
    const timer = setTimeout(() => reject(new Error(`机器连接器启动超时: ${stderr}`)), 15_000);
    child.stdout.setEncoding("utf8").on("data", (chunk: string) => {
      buf += chunk;
      if (buf.includes("MACHINE_READY ")) {
        clearTimeout(timer);
        resolve();
      }
    });
    child.stderr.setEncoding("utf8").on("data", (c: string) => void (stderr += c));
    child.once("exit", (code, sig) => {
      clearTimeout(timer);
      reject(new Error(`机器连接器提前退出 (${code ?? sig}): ${stderr}`));
    });
  });

  return {
    machineId: enrolled.machineId,
    child,
    close: async () => {
      if (child.exitCode === null && child.signalCode === null) child.kill("SIGTERM");
      await waitExit(child);
    },
  };
}

test("F.7a：真实多 OS 进程双 Pod 共享 SQLite WAL、SIGUSR1 滚动摘流切换与 SIGKILL 崩溃恢复 E2E", async () => {
  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-multiproc-e2e-"));
  const sharedDbPath = path.join(tmpRoot, "shared-gateway.sqlite");
  const jwksFile = path.join(tmpRoot, "jwks.json");
  const ticketKeyFile = path.join(tmpRoot, "machine-ticket-key.json");
  const hostDbPath = path.join(tmpRoot, "host.sqlite");
  const machineStateDir = path.join(tmpRoot, "machine-state");
  const accountId = "acc-multiproc";

  const identity = await createTestIdentityProvider();
  fs.writeFileSync(jwksFile, JSON.stringify(identity.jwks), "utf8");
  const ticketPrivateJwk = generateKeyPairSync("ed25519").privateKey.export({ format: "jwk" });
  fs.writeFileSync(ticketKeyFile, JSON.stringify(ticketPrivateJwk), { encoding: "utf8", mode: 0o600 });

  const lb = await startTcpSwitchProxy(1);
  let pod1: ManagedGatewayProc | null = null;
  let pod2: ManagedGatewayProc | null = null;
  let pod3: ManagedGatewayProc | null = null;
  let hostProc: Awaited<ReturnType<typeof spawnAgentHostOsProcess>> | null = null;
  let machineProc: Awaited<ReturnType<typeof enrollAndSpawnMachineProcess>> | null = null;
  const sdks: Array<ReturnType<typeof createAmgMobileWebSdk>> = [];

  try {
    // 启动 2 个独立网关 OS 进程，共享同一 SQLite WAL 与同一票据密钥
    pod1 = await spawnCustomGatewayPod({
      gatewayId: "gw-pod-1",
      dbPath: sharedDbPath,
      jwksFile,
      issuer: identity.issuer,
      audience: identity.audience,
      ticketKeyFile,
      publicUrl: lb.httpBaseUrl,
      recheckMs: 80,
      drainCutoffMs: 700,
    });
    pod2 = await spawnCustomGatewayPod({
      gatewayId: "gw-pod-2",
      dbPath: sharedDbPath,
      jwksFile,
      issuer: identity.issuer,
      audience: identity.audience,
      ticketKeyFile,
      publicUrl: lb.httpBaseUrl,
      recheckMs: 80,
      drainCutoffMs: 700,
    });
    assert.notEqual(pod1.pid, pod2.pid, "双 Pod 必须是两个独立的 OS 进程");
    lb.setTargetPort(pod1.port);

    // 配对并拉起真实宿主机 OS 进程与真实机器连接器 OS 进程（经 LB 连入 Pod 1）
    const agentId = await enrollAgentHostOsProcess({
      hostBinPath: HOST_BIN,
      dbPath: hostDbPath,
      gatewayUrl: lb.httpBaseUrl,
      accountId,
      identity,
    });
    hostProc = await spawnAgentHostOsProcess({
      hostBinPath: HOST_BIN,
      dbPath: hostDbPath,
      gatewayUrl: lb.httpBaseUrl,
      workspaceDir: tmpRoot,
      acpCommand: process.execPath,
      acpArgs: ["--no-warnings", T3_MOCK_PEER],
    });
    const fakeCodex = path.join(tmpRoot, "fake-codex.sh");
    fs.writeFileSync(fakeCodex, "#!/bin/sh\necho 'codex-cli 0.99.0'\n", { mode: 0o755 });
    machineProc = await enrollAndSpawnMachineProcess({
      gatewayUrl: lb.httpBaseUrl,
      stateDir: machineStateDir,
      accountId,
      token: await identity.issue(accountId),
      codexPath: fakeCodex,
    });
    assert.ok(isPidAlive(hostProc.pid), "宿主机子进程必须存活");
    assert.ok(isPidAlive(machineProc.child.pid!), "机器连接器子进程必须存活");

    // 客户端 A 连 Pod 1，客户端 B 连 Pod 2
    const clientA = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: pod1.httpBaseUrl,
      gatewayWsBaseUrl: pod1.wsBaseUrl,
      accessToken: () => identity.issue(accountId),
      accountId,
      deviceId: "client-pod1",
      platform: "ios",
    });
    const clientB = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: pod2.httpBaseUrl,
      gatewayWsBaseUrl: pod2.wsBaseUrl,
      accessToken: () => identity.issue(accountId),
      accountId,
      deviceId: "client-pod2",
      platform: "web",
    });
    sdks.push(clientA, clientB);
    await Promise.all([clientA.connect(), clientB.connect()]);

    // ---- 阶段 1：跨 Pod SQLite WAL 接力（客户端 B 写 Pod 2，宿主机连在 Pod 1 执行）----
    await clientB.submitMailboxCommand({
      agentId,
      clientCommandId: "mp-create-1",
      command: {
        kind: "conversation.create",
        conversationId: "cv-mp-1",
        title: "Cross-Pod WAL",
        providerInstanceId: "inst_acp_local",
        nativeThreadRef: "th-mp-1",
        nowMs: Date.now(),
      },
    });
    await clientB.submitMailboxCommand({
      agentId,
      clientCommandId: "mp-turn-1",
      command: {
        kind: "turn.submit",
        conversationId: "cv-mp-1",
        runId: "run-mp-1",
        userItemId: "u-mp-1",
        assistantItemId: "a-mp-1",
        promptText: "[NO_APPROVAL] hello across pods",
        nowMs: Date.now(),
      },
    });
    await waitForCondition(
      "阶段 1：跨 Pod 写入经 WAL 由 Pod 1 派发给真实宿主机并完成",
      () =>
        clientA
          .getTimelineItems(agentId, "cv-mp-1")
          .find((item) => item.itemId === "a-mp-1")?.payload,
      (payload) => payload?.kind === "assistant_message" && payload.status === "completed",
      10_000,
    );

    // ---- 阶段 2：真实 SIGUSR1 优雅摘流 + 滚动切换至 Pod 2 ----
    lb.setTargetPort(pod2.port);
    pod1.child.kill("SIGUSR1");

    await waitForCondition(
      "阶段 2：Pod 1 响应 SIGUSR1 并进入 GATEWAY_DRAINING",
      () => pod1!.stdoutLines.some((l) => l.startsWith("GATEWAY_DRAINING ")),
      (ok) => ok,
      5_000,
    );

    // 验证摘流中的 Pod 1 健康探针以 503 摘除流量
    const drainRes = await fetch(`${pod1.httpBaseUrl}/healthz`);
    assert.equal(drainRes.status, 503, "摘流中的 Pod 1 /healthz 必须返回 503");
    const drainBody = (await drainRes.json()) as { ok: boolean; draining: boolean };
    assert.equal(drainBody.draining, true);

    // 700ms 摘流截止线到达后 Pod 1 切断宿主机与机器连接器；两者经 LB 自动重连到 Pod 2！
    await clientB.submitMailboxCommand({
      agentId,
      clientCommandId: "mp-turn-2",
      command: {
        kind: "turn.submit",
        conversationId: "cv-mp-1",
        runId: "run-mp-2",
        userItemId: "u-mp-2",
        assistantItemId: "a-mp-2",
        promptText: "[NO_APPROVAL] hello after SIGUSR1 rolling failover",
        nowMs: Date.now(),
      },
    });
    await waitForCondition(
      "阶段 2：宿主机迁移到 Pod 2 后完成第二轮任务",
      async () => {
        await clientB.syncAgent(agentId).catch(() => {});
        await clientB.loadTimelineRange(agentId, "cv-mp-1", 1, 50).catch(() => {});
        return clientB
          .getTimelineItems(agentId, "cv-mp-1")
          .find((item) => item.itemId === "a-mp-2")?.payload;
      },
      (payload) => payload?.kind === "assistant_message" && payload.status === "completed",
      15_000,
    );
    await pod1.close();
    pod1 = null;

    // ---- 阶段 3：真实 SIGKILL 强杀 Pod 2 + SQLite WAL 完整性检验 + Pod 3 接管 ----
    const killedPid = pod2.pid;
    await pod2.killHard();
    assert.equal(isPidAlive(killedPid), false, "Pod 2 进程被 SIGKILL 后必须已退出");
    pod2 = null;

    // 校验共享 SQLite WAL 在 SIGKILL 后零损坏
    const checkDb = new DatabaseSync(sharedDbPath);
    const integrity = checkDb.prepare("PRAGMA integrity_check").get() as { integrity_check: string };
    checkDb.close();
    assert.equal(integrity.integrity_check, "ok", "SIGKILL 后共享 SQLite 控制库必须完整无损");

    // 拉起 Pod 3 接管同一控制库，切 LB 到 Pod 3
    pod3 = await spawnCustomGatewayPod({
      gatewayId: "gw-pod-3",
      dbPath: sharedDbPath,
      jwksFile,
      issuer: identity.issuer,
      audience: identity.audience,
      ticketKeyFile,
      publicUrl: lb.httpBaseUrl,
      recheckMs: 80,
      drainCutoffMs: 700,
    });
    lb.setTargetPort(pod3.port);

    const clientC = createAmgMobileWebSdk({
      gatewayHttpBaseUrl: pod3.httpBaseUrl,
      gatewayWsBaseUrl: pod3.wsBaseUrl,
      accessToken: () => identity.issue(accountId),
      accountId,
      deviceId: "client-pod3",
      platform: "desktop",
    });
    sdks.push(clientC);
    await clientC.connect();

    await clientC.submitMailboxCommand({
      agentId,
      clientCommandId: "mp-turn-3",
      command: {
        kind: "turn.submit",
        conversationId: "cv-mp-1",
        runId: "run-mp-3",
        userItemId: "u-mp-3",
        assistantItemId: "a-mp-3",
        promptText: "[NO_APPROVAL] [POST_SIGKILL_RECOVERY] hello after SIGKILL recovery",
        nowMs: Date.now(),
      },
    });
    await waitForCondition(
      "阶段 3：SIGKILL 恢复后宿主机重连 Pod 3 并完成第三轮任务",
      async () => {
        await clientC.syncAgent(agentId).catch(() => {});
        await clientC.loadTimelineRange(agentId, "cv-mp-1", 1, 50).catch(() => {});
        return clientC
          .getTimelineItems(agentId, "cv-mp-1")
          .find((item) => item.itemId === "a-mp-3")?.payload;
      },
      (payload) => payload?.kind === "assistant_message" && payload.status === "completed",
      15_000,
    );
  } finally {
    for (const sdk of sdks) await sdk.close().catch(() => {});
    if (machineProc) await machineProc.close().catch(() => {});
    if (hostProc) await hostProc.stopGracefully().catch(() => {});
    if (pod1) await pod1.close().catch(() => {});
    if (pod2) await pod2.close().catch(() => {});
    if (pod3) await pod3.close().catch(() => {});
    await lb.close().catch(() => {});
    fs.rmSync(tmpRoot, { recursive: true, force: true });
  }
});
