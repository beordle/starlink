/**
 * 单机准生产级 7 进程真集群全链路灾难演练（Chaos GameDay）与 Linux `/proc` 长程 Soak 资源审计：
 *
 * 在 `test/support/singleMachineCluster.ts` 搭建的全 7 真实 OS 进程 + 2× QuickJS WASM 客户端 +
 * 本地 L7 负载 + HTTP JWKS + HTTP S3 + 字节级 `TcpChaosProxy` 靶场上，零进程内服务端替身跑通 4 大场景：
 *
 * - 场景 A：QuickJS 离线入队 → 冷重启 WASM 沙箱（从磁盘 SQLite 恢复）→ 自动唤醒大脑 → TLS 直连机器 →
 *   执行中途切断直连 TLS 端口热切网关中转 → 命令精确一次执行且双 QuickJS 客户端收敛；
 * - 场景 B：任务完成落盘快照 + 审批挂起期间并发灾难演练（Pod 1 `SIGUSR1` 摘流 + 大脑 `SIGKILL` +
 *   编排方 `SIGKILL` 重启 + 手机 TCP 半开黑洞）→ L7 切至 Pod 2、新编排方调度新大脑从真实 `cloudfs-metadata`
 *   + HTTP S3 恢复快照（任期递增 fencing）、零重复执行、全磁盘 SQLite `integrity_check === ok`、双 QuickJS 一致；
 * - 场景 C：§9.6 反向隧道 `/a/{agentId}/*` 大载荷（32 KiB SHA-256 校验）+ SSE + WebSocket + 32 kbps
 *   弱网限速并发压测，同时断言控制面 RPC 不被慢流阻塞，并断言 `/metrics` 指标守恒与 `Effect.withSpan` 父子因果链；
 * - 场景 D：单机多轮混沌 Soak 审计（1 字节拆包 / TCP RST / 延迟抖动 / 半开黑洞 / QuickJS 冷重启 / 大脑强杀），
 *   连续采样真实 Linux `/proc/<pid>/fd`、`VmRSS` 与进程树，断言 0 僵尸、fd 无泄漏、RSS 有界、清理后 0 孤儿进程。
 */
import * as assert from "node:assert/strict";
import { createHash } from "node:crypto";
import * as fs from "node:fs";
import * as http from "node:http";
import type { AddressInfo } from "node:net";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";
import { WebSocket, WebSocketServer } from "ws";

import { isPidAlive, waitForCondition } from "@starlink/gateway-testkit";
import { startTcpChaosProxy } from "@starlink/gateway-testkit/tcpChaosProxy";
import {
  startSingleMachineCluster,
  type QuickJsClientHandle,
  type SingleMachineCluster,
} from "./support/singleMachineCluster.ts";

/** 同步并等待指定 QuickJS 客户端在时间线上看到匹配文本的 assistant_message。 */
async function waitAssistantOutput(
  client: QuickJsClientHandle,
  agentId: string,
  convId: string,
  needle: string,
  timeoutMs = 30_000,
): Promise<void> {
  await waitForCondition(
    `${client.name} saw '${needle}'`,
    async () => {
      await client.syncAgent(agentId).catch(() => {});
      await client.loadTimelineRange(agentId, convId, 1, 200).catch(() => {});
      const items = client.getTimelineItems(agentId, convId);
      return items.some(
        (it) =>
          it.payload?.kind === "assistant_message" &&
          it.payload?.status === "completed" &&
          JSON.stringify(it).includes(needle),
      );
    },
    Boolean,
    timeoutMs,
    250,
  );
}

/** 校验全部追踪 PID 退出（0 孤儿/残留进程）。 */
async function assertZeroLeakedPids(
  pids: readonly { readonly label: string; readonly pid: number }[],
): Promise<void> {
  await waitForCondition(
    "all tracked OS processes exited",
    () => pids.every(({ pid }) => !isPidAlive(pid)),
    Boolean,
    6_000,
    50,
  );
  for (const { label, pid } of pids) {
    assert.equal(isPidAlive(pid), false, `清理后不应残留进程 ${label} (pid=${pid})`);
  }
}

test("场景 A：QuickJS 离线冷重启 → 自动唤醒 → TLS 直连 → 半路断直连热切中转 → 精确一次执行与双端收敛", async () => {
  const cluster = await startSingleMachineCluster({ idleMs: 60_000 });
  const trackedPids: { label: string; pid: number }[] = [];

  try {
    const { agentId } = await cluster.createCloudAgent("req-scn-a", "GameDay Scenario A");
    await cluster.bindMachine(agentId);
    const convId = "conv-scn-a";

    // 1. 手机端离线，在 QuickJS 内提交建会话与首条指令，确认落盘到本机离线发件箱（queued_on_device）
    cluster.phone.setOffline(true);
    const r1 = await cluster.phone.submitMailboxCommand({
      agentId,
      clientCommandId: "cmd-a-create",
      command: {
        kind: "conversation.create",
        conversationId: convId,
        title: "Scenario A Cold Restart",
        nowMs: Date.now(),
      },
    });
    const r2 = await cluster.phone.submitMailboxCommand({
      agentId,
      clientCommandId: "cmd-a-turn1",
      command: {
        kind: "turn.submit",
        conversationId: convId,
        runId: "run-a-1",
        userItemId: "u-a-1",
        assistantItemId: "a-a-1",
        promptText: "printf 'COLD_OK_%s' 42",
        nowMs: Date.now(),
      },
    });
    assert.equal(r1.delivery, "queued_on_device");
    assert.equal(r2.delivery, "queued_on_device");
    assert.equal(cluster.phone.getSnapshot().outbox.length, 2);

    // 2. 彻底销毁并冷重启手机 QuickJS WASM 沙箱（从同一磁盘 SQLite 目录恢复发件箱）
    await cluster.phone.coldRestart();
    assert.equal(cluster.phone.envCheck.hasBuffer, false);
    assert.equal(cluster.phone.envCheck.hasProcess, false);
    assert.equal(cluster.phone.getSnapshot().outbox.length, 2);

    // 3. 恢复网络，双 QuickJS 客户端连上 L7；发件箱自动排空并唤醒大脑走 TLS 直连执行
    cluster.phone.setOffline(false);
    await cluster.phone.connect();
    await cluster.tablet.connect();

    await waitAssistantOutput(cluster.phone, agentId, convId, "COLD_OK_42");
    await waitAssistantOutput(cluster.tablet, agentId, convId, "COLD_OK_42");

    // 确认走过真实本地 CA TLS 直连端口
    assert.ok(cluster.directProxy.stats().acceptedConnections >= 1, "首次执行应经 directProxy TLS 直连");
    assert.ok(
      cluster.nodes.some((n) =>
        n.events.some(
          (e) =>
            e.tag === "BRAIN_NOTICE" &&
            e.code === "MACHINE_CONNECTED" &&
            (e.message ?? "").includes("directly"),
        ),
      ),
      "应记录 MACHINE_CONNECTED directly 通知",
    );

    // 4. 提交一条耗时 1.2s 的幂等计数命令，执行中途强行切断直连 TLS 端口（cutAll + rejectNew），验证无缝热切中转且精确执行一次
    const onceLog = path.join(cluster.workspaceDir, "once.log");
    const cmdText = `sh -c 'echo RUN >> "${onceLog}"; sleep 1.2; printf "FALLBACK_%s" "$(wc -l < "${onceLog}" | tr -d " ")"'`;
    await cluster.phone.submitMailboxCommand({
      agentId,
      clientCommandId: "cmd-a-turn2-fallback",
      command: {
        kind: "turn.submit",
        conversationId: convId,
        runId: "run-a-2",
        userItemId: "u-a-2",
        assistantItemId: "a-a-2",
        promptText: cmdText,
        nowMs: Date.now(),
      },
    });

    // 等命令已在机器上启动（once.log 出现）再切断直连端口
    await waitForCondition("once.log created on machine", () => fs.existsSync(onceLog), Boolean, 15_000, 40);
    cluster.directProxy.cutAll({ rejectNew: true });

    // 验证命令只执行了一次且经中转回传完整结果
    await waitAssistantOutput(cluster.phone, agentId, convId, "FALLBACK_1", 30_000);
    await waitAssistantOutput(cluster.tablet, agentId, convId, "FALLBACK_1", 15_000);

    const lines = fs.readFileSync(onceLog, "utf8").trim().split("\n").filter(Boolean);
    assert.equal(lines.length, 1, `半路断直连热切中转时命令必须精确执行一次，实际 ${lines.length} 次`);
    assert.ok(
      cluster.nodes.some((n) =>
        n.events.some(
          (e) =>
            e.tag === "BRAIN_NOTICE" &&
            e.code === "MACHINE_CONNECTED" &&
            (e.message ?? "").includes("through the gateway"),
        ),
      ),
      "直连被切断后大脑应记录切换到网关中转路径",
    );

    trackedPids.push(...cluster.allTrackedPids());
  } finally {
    await cluster.close();
  }
  await assertZeroLeakedPids(trackedPids);
});

test("场景 B：审批挂起期间并发灾难演练（Pod1 摘流 + 大脑 SIGKILL + 编排方重启 + 客户端黑洞）→ 快照恢复、零重复、全库完整", async () => {
  const cluster = await startSingleMachineCluster({ idleMs: 60_000, drainCutoffMs: 900 });
  const trackedPids: { label: string; pid: number }[] = [];

  try {
    const { agentId } = await cluster.createCloudAgent("req-scn-b", "GameDay Scenario B");
    await cluster.bindMachine(agentId);
    const convId = "conv-scn-b";

    await cluster.phone.connect();
    await cluster.tablet.connect();

    // 1. 先完成一轮任务并等待真实 cloudfs-metadata + HTTP S3 快照落盘
    await cluster.phone.submitMailboxCommand({
      agentId,
      clientCommandId: "cmd-b-create",
      command: {
        kind: "conversation.create",
        conversationId: convId,
        title: "Scenario B Disaster",
        nowMs: Date.now(),
      },
    });
    await cluster.phone.submitMailboxCommand({
      agentId,
      clientCommandId: "cmd-b-turn1",
      command: {
        kind: "turn.submit",
        conversationId: convId,
        runId: "run-b-1",
        userItemId: "u-b-1",
        assistantItemId: "a-b-1",
        promptText: "printf 'BEFORE_DISASTER_%s' 1",
        nowMs: Date.now(),
      },
    });
    await waitAssistantOutput(cluster.phone, agentId, convId, "BEFORE_DISASTER_1");
    await waitAssistantOutput(cluster.tablet, agentId, convId, "BEFORE_DISASTER_1");

    // 等待包含 turn 1 历史数据的快照写入 cloudfs-metadata + S3
    const snapBefore = cluster.nodes
      .flatMap((n) => n.events)
      .filter((e) => e.tag === "BRAIN_SNAPSHOT").length;
    await waitForCondition(
      "snapshot persisted after turn 1",
      () =>
        cluster.nodes.flatMap((n) => n.events).filter((e) => e.tag === "BRAIN_SNAPSHOT").length >
          snapBefore || cluster.s3.objects.size >= 1,
      Boolean,
      8_000,
      100,
    );
    // 多留 350ms 确保最新提交写入 S3
    await new Promise((r) => setTimeout(r, 350));

    const snapBeforeTurn2 = cluster.nodes
      .flatMap((n) => n.events)
      .filter((e) => e.tag === "BRAIN_SNAPSHOT").length;

    // 2. 发起需要在线审批的 turn 2，等审批卡到达手机 QuickJS
    const apprLog = path.join(cluster.workspaceDir, "appr.log");
    await cluster.phone.submitMailboxCommand({
      agentId,
      clientCommandId: "cmd-b-turn2-approve",
      command: {
        kind: "turn.submit",
        conversationId: convId,
        runId: "run-b-2",
        userItemId: "u-b-2",
        assistantItemId: "a-b-2",
        promptText: `[APPROVE] sh -c 'echo APPR >> "${apprLog}"; printf "APPR_DONE"'`,
        nowMs: Date.now(),
      },
    });

    await waitForCondition(
      "pending approval card visible on phone",
      async () => {
        await cluster.phone.syncAgent(agentId).catch(() => {});
        await cluster.phone.loadTimelineRange(agentId, convId, 1, 200).catch(() => {});
        return cluster.phone
          .getTimelineItems(agentId, convId)
          .some((it) => it.payload?.kind === "approval_request" || it.payload?.kind === "interaction_card");
      },
      Boolean,
      15_000,
      200,
    );

    // 确保含待审批 turn 2 的状态已落盘到 cloudfs-metadata + S3，再注入并发灾难，保证恢复必进入 unknown + queueHeld
    await waitForCondition(
      "snapshot containing pending approval turn 2 committed",
      () =>
        cluster.nodes.flatMap((n) => n.events).filter((e) => e.tag === "BRAIN_SNAPSHOT").length >
        snapBeforeTurn2,
      Boolean,
      8_000,
      100,
    );
    await new Promise((r) => setTimeout(r, 150));

    // 3. 并发灾难注入：手机 TCP 半开黑洞 + Pod1 SIGUSR1 摘流 + 大脑 SIGKILL + 编排方 SIGKILL 原地重启
    const oldBrains = cluster.allTrackedPids().filter((p) => p.label.startsWith("brain:"));
    assert.ok(oldBrains.length >= 1, "应至少有一个运行中的真实大脑 OS 进程");
    trackedPids.push(...oldBrains);

    cluster.phone.proxy.setBlackhole({ upstream: true, downstream: true });
    cluster.pods[0]!.drain();
    const killedBrainPids = cluster.killAllActiveBrainsHard();
    assert.ok(killedBrainPids.length >= 1, "应强杀至少一个真实大脑进程");

    const newOrchPid = await cluster.killAndRespawnOrchestrator();
    assert.ok(newOrchPid > 0, "编排方强杀后应成功重启");

    // 确认 Pod 1 /healthz 返回 503，且 L7 自动摘除 Pod 1 仅保留 Pod 2
    await waitForCondition(
      "Pod 1 healthz 503 and L7 failover to Pod 2",
      async () => {
        await cluster.l7.refreshHealth();
        const res = await fetch(`${cluster.pods[0]!.httpBaseUrl}/healthz`);
        return res.status === 503 && cluster.l7.healthyBackendIds().join(",") === "gw-pod-2";
      },
      Boolean,
      10_000,
      100,
    );

    // 4. 解除手机 TCP 黑洞并发送 RST 触发 QuickJS 立即重连到 Pod 2
    cluster.phone.proxy.resetFaults();
    cluster.phone.proxy.rstAll();

    // 等新大脑被重启后的编排方拉起，并从真实 cloudfs-metadata + S3 恢复历史快照（term >= 2）
    await waitForCondition(
      "new brain restored from cloudfs-metadata + S3",
      () =>
        cluster.nodes.some((n) =>
          n.events.some((e) => e.tag === "BRAIN_RESTORED" && Number(e.term ?? "0") >= 2),
        ),
      Boolean,
      25_000,
      200,
    );

    // 5. 验证被打断的待审批任务绝未被静默自动执行（appr.log 不存在），且恢复后明确标为 unknown 并挂起队列（queueHeld === true）
    assert.equal(fs.existsSync(apprLog), false, "崩溃前尚未批准的命令恢复后绝不可被静默重跑");

    // 6. 在灾难恢复后的 Pod 2 + 新大脑上发起 turn 3，确认系统保持 queueHeld === true，待用户经 QuickJS 显式 resumeHeldQueue 后执行并双端收敛
    await waitForCondition("phone reconnected to Pod 2", () => cluster.phone.getSnapshot().connected, Boolean, 15_000, 100);
    await waitForCondition("tablet reconnected to Pod 2", () => cluster.tablet.getSnapshot().connected, Boolean, 15_000, 100);

    await cluster.phone.submitMailboxCommand({
      agentId,
      clientCommandId: "cmd-b-turn3-after",
      command: {
        kind: "turn.submit",
        conversationId: convId,
        runId: "run-b-3",
        userItemId: "u-b-3",
        assistantItemId: "a-b-3",
        promptText: "printf 'AFTER_DISASTER_%s' 99",
        nowMs: Date.now(),
      },
    });

    await waitForCondition(
      "run-b-2 marked unknown and queue held on phone",
      async () => {
        await cluster.phone.syncAgent(agentId).catch(() => {});
        await cluster.phone.loadTimelineRange(agentId, convId, 1, 200).catch(() => {});
        const snap = cluster.phone.getSnapshot();
        const conv = snap.conversations.find((c) => c.conversationId === convId);
        const items = cluster.phone.getTimelineItems(agentId, convId);
        const unknownRun = items.find(
          (it) => it.payload?.kind === "assistant_message" && it.runId === "run-b-2" && it.payload?.status === "unknown",
        );
        return Boolean(unknownRun && conv?.queueHeld === true);
      },
      Boolean,
      25_000,
      200,
    );

    // 用户通过 QuickJS 核对恢复范围并显式解除 queueHeld（recovery.resumeQueue）
    const expectedRecovery = await cluster.phone.callAsync("fetchRecoveryScope", [agentId, convId]);
    await cluster.phone.callAsync("resumeHeldQueue", [
      {
        agentId,
        conversationId: convId,
        commandId: "cmd-b-resume-queue",
        expectedRecovery,
      },
    ]);

    await waitAssistantOutput(cluster.phone, agentId, convId, "AFTER_DISASTER_99", 25_000);
    await waitAssistantOutput(cluster.tablet, agentId, convId, "AFTER_DISASTER_99", 15_000);
    assert.equal(fs.existsSync(apprLog), false, "解除队列暂停后旧的 unknown 审批任务仍绝不可重跑");

    // 确认灾难前的历史消息也依然完整存在于两台 QuickJS 端
    for (const client of [cluster.phone, cluster.tablet]) {
      const items = client.getTimelineItems(agentId, convId);
      assert.ok(
        items.some((it) => JSON.stringify(it).includes("BEFORE_DISASTER_1")),
        `${client.name} 应保留灾前历史 BEFORE_DISASTER_1`,
      );
      assert.ok(
        items.some((it) => JSON.stringify(it).includes("AFTER_DISASTER_99")),
        `${client.name} 应包含灾后新结果 AFTER_DISASTER_99`,
      );
    }

    // 校验全部 5+ 个磁盘 SQLite 数据库完整性
    const integrity = cluster.checkAllSqliteIntegrity();
    for (const [dbName, status] of Object.entries(integrity)) {
      assert.equal(status, "ok", `灾难后 ${dbName} PRAGMA integrity_check 失败: ${status}`);
    }

    trackedPids.push(...cluster.allTrackedPids());
  } finally {
    await cluster.close();
  }
  await assertZeroLeakedPids(trackedPids);
});

test("场景 C：§9.6 反向隧道大载荷 + SSE + WS + 32 kbps 弱网并发压测 + /metrics 与 Effect.withSpan 因果链断言", async () => {
  // 1. 启动本地真实后端（32 KiB 二进制载荷 + SSE + WS 回显）
  const largePayload = Buffer.alloc(32 * 1024);
  for (let i = 0; i < largePayload.length; i++) largePayload[i] = (i * 31 + 17) & 0xff;
  const expectedSha256 = createHash("sha256").update(largePayload).digest("hex");

  const backendServer = http.createServer((req, res) => {
    if (req.url === "/large") {
      res.writeHead(200, {
        "Content-Type": "application/octet-stream",
        "Content-Length": String(largePayload.byteLength),
      });
      res.end(largePayload);
      return;
    }
    if (req.url === "/sse") {
      res.writeHead(200, {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
      });
      let i = 1;
      const timer = setInterval(() => {
        res.write(`data: sse-ev-${i}\n\n`);
        i += 1;
        if (i > 5) {
          clearInterval(timer);
          res.end();
        }
      }, 30);
      req.on("close", () => clearInterval(timer));
      return;
    }
    res.writeHead(404).end();
  });
  const backendWss = new WebSocketServer({ noServer: true });
  backendWss.on("connection", (ws) => {
    ws.on("message", (msg) => ws.send(`echo:${String(msg)}`));
  });
  backendServer.on("upgrade", (req, socket, head) => {
    if (req.url === "/ws") {
      backendWss.handleUpgrade(req, socket, head, (ws) => backendWss.emit("connection", ws, req));
    } else {
      socket.destroy();
    }
  });
  await new Promise<void>((resolve) => backendServer.listen(0, "127.0.0.1", () => resolve()));
  const backendPort = (backendServer.address() as AddressInfo).port;
  const endpointOrigin = `http://127.0.0.1:${backendPort}`;

  const cluster = await startSingleMachineCluster({ idleMs: 60_000, endpointOrigin });
  const slowTunnelProxy = await startTcpChaosProxy({ targetPort: cluster.l7.port });
  const trackedPids: { label: string; pid: number }[] = [];

  try {
    const { agentId } = await cluster.createCloudAgent("req-scn-c", "GameDay Scenario C");
    await cluster.bindMachine(agentId);

    // 开放该 Agent 的 `/a/{agentId}/*` 端点白名单
    const gwDb = new DatabaseSync(cluster.gatewayDbPath);
    try {
      gwDb.exec("PRAGMA busy_timeout = 5000;");
      gwDb
        .prepare("UPDATE agent_registry SET endpoint_allowlist_json = ? WHERE agent_id = ?")
        .run(JSON.stringify(["chat", "endpoint:/"]), agentId);
    } finally {
      gwDb.close();
    }

    await cluster.phone.connect();
    const convId = "conv-scn-c";
    await cluster.phone.submitMailboxCommand({
      agentId,
      clientCommandId: "cmd-c-create",
      command: {
        kind: "conversation.create",
        conversationId: convId,
        title: "Scenario C Reverse Tunnel",
        nowMs: Date.now(),
      },
    });
    await cluster.phone.submitMailboxCommand({
      agentId,
      clientCommandId: "cmd-c-wake",
      command: {
        kind: "turn.submit",
        conversationId: convId,
        runId: "run-c-wake",
        userItemId: "u-c-wake",
        assistantItemId: "a-c-wake",
        promptText: "printf 'WAKE_%s' READY",
        nowMs: Date.now(),
      },
    });
    await waitAssistantOutput(cluster.phone, agentId, convId, "WAKE_READY");

    // 2. 给反向隧道入口挂上 32 kbps（4096 B/s）弱网限速，并发跑大载荷 + SSE + WS + 控制面 RPC
    // 用 16 KiB/s 或 8 KiB/s？这里真实设 8192 B/s (64 kbps) 或 4096 B/s (32 kbps)：
    // 32 KiB / 4096 B/s = ~8 秒，正好给控制面并发 RPC 留出充裕重叠窗口！
    slowTunnelProxy.setBandwidthBytesPerSec(4096);

    const authHeaders = { Authorization: `Bearer ${cluster.userToken}` };
    const largeStart = Date.now();
    const largePromise = fetch(`${slowTunnelProxy.httpBaseUrl}/a/${agentId}/large`, {
      headers: authHeaders,
    }).then(async (res) => {
      assert.equal(res.status, 200);
      const buf = Buffer.from(await res.arrayBuffer());
      return {
        elapsedMs: Date.now() - largeStart,
        bytes: buf.byteLength,
        sha256: createHash("sha256").update(buf).digest("hex"),
      };
    });

    const ssePromise = fetch(`${cluster.l7.httpBaseUrl}/a/${agentId}/sse`, {
      headers: authHeaders,
    }).then(async (res) => {
      assert.equal(res.status, 200);
      return await res.text();
    });

    const wsPromise = new Promise<string>((resolve, reject) => {
      const ws = new WebSocket(`${cluster.l7.wsBaseUrl}/a/${agentId}/ws`, {
        headers: authHeaders,
      });
      const t = setTimeout(() => {
        ws.terminate();
        reject(new Error("reverse tunnel WS timeout"));
      }, 10_000);
      ws.once("open", () => ws.send("ping-tunnel-ws"));
      ws.once("message", (data) => {
        clearTimeout(t);
        ws.close();
        resolve(String(data));
      });
      ws.once("error", (err) => {
        clearTimeout(t);
        reject(err);
      });
    });

    // 在 32 kbps 慢流下载正在进行的同时，经控制面提交新任务，断言控制面完全不被慢隧道阻塞
    await new Promise((r) => setTimeout(r, 300));
    const ctrlStart = Date.now();
    await cluster.phone.submitMailboxCommand({
      agentId,
      clientCommandId: "cmd-c-ctrl-under-load",
      command: {
        kind: "turn.submit",
        conversationId: convId,
        runId: "run-c-ctrl",
        userItemId: "u-c-ctrl",
        assistantItemId: "a-c-ctrl",
        promptText: "printf 'CTRL_FAST_%s' OK",
        nowMs: Date.now(),
      },
    });
    await waitAssistantOutput(cluster.phone, agentId, convId, "CTRL_FAST_OK", 10_000);
    const ctrlElapsedMs = Date.now() - ctrlStart;

    const [largeRes, sseText, wsEcho] = await Promise.all([largePromise, ssePromise, wsPromise]);
    assert.equal(largeRes.bytes, largePayload.byteLength);
    assert.equal(largeRes.sha256, expectedSha256, "32 kbps 弱网反向隧道大载荷 SHA-256 必须逐字节一致");
    assert.ok(largeRes.elapsedMs >= 3_500, `32 kbps 限速下载 32 KiB 应真实限速（实际 ${largeRes.elapsedMs}ms）`);
    assert.ok(ctrlElapsedMs < largeRes.elapsedMs, "控制面 RPC 必须在慢隧道完成前先响应，证明零队头阻塞");
    for (let i = 1; i <= 5; i++) {
      assert.ok(sseText.includes(`data: sse-ev-${i}`), `SSE 应完整收到事件 ${i}`);
    }
    assert.equal(wsEcho, "echo:ping-tunnel-ws");

    // 3. 断言网关、cloudfs-metadata 与编排方 /metrics 指标守恒及 Effect.withSpan 父子因果链（并验证反代后 /metrics 必须凭令牌访问）
    const unauthMetrics = await fetch(`${cluster.pods[0]!.httpBaseUrl}/metrics`);
    assert.equal(unauthMetrics.status, 401, "启用 --trust-forwarded-for 的网关 Pod 未带 metricsToken 访问 /metrics 必须返回 401");
    const metricsHeaders = { Authorization: `Bearer ${cluster.metricsToken}` };
    const pod1MetricsProm = await (
      await fetch(`${cluster.pods[0]!.httpBaseUrl}/metrics`, { headers: metricsHeaders })
    ).text();
    assert.ok(pod1MetricsProm.includes("starlink_gateway_rpc_requests_total"));
    assert.ok(pod1MetricsProm.includes("starlink_mailbox_dispatched_total"));
    assert.ok(pod1MetricsProm.includes("starlink_mailbox_settled_total"));

    const pod1MetricsJson = (await (
      await fetch(`${cluster.pods[0]!.httpBaseUrl}/metrics?format=json`, { headers: metricsHeaders })
    ).json()) as {
      spans: { traceId: string; spanId: string; parentSpanId: string | null; name: string; status: string }[];
    };
    const linkedDispatch = pod1MetricsJson.spans.find(
      (d) =>
        d.name === "mailbox.dispatch" &&
        pod1MetricsJson.spans.some(
          (p) =>
            p.name === "rpc.submit" &&
            p.status === "ok" &&
            p.spanId === d.parentSpanId &&
            p.traceId === d.traceId,
        ),
    );
    assert.ok(linkedDispatch, "真实网关进程应保持 rpc.submit → mailbox.dispatch 父子 Span 因果链");

    const cloudfsProm = await (await fetch(`${cluster.cloudfsUrl}/metrics`)).text();
    assert.ok(cloudfsProm.includes("starlink_cloudfs_requests_total"));
    const orchProm = await (await fetch(`${cluster.orchestratorUrl}/metrics`)).text();
    assert.ok(orchProm.includes("starlink_orchestrator_reconcile_total"));

    trackedPids.push(...cluster.allTrackedPids());
  } finally {
    await slowTunnelProxy.close();
    await cluster.close();
    backendWss.close();
    await new Promise<void>((resolve) => backendServer.close(() => resolve()));
  }
  await assertZeroLeakedPids(trackedPids);
});

test("场景 D：单机多轮混沌 Soak 资源审计（Linux /proc/<pid>/fd、VmRSS 水位与进程树零泄漏）", async () => {
  const cluster = await startSingleMachineCluster({ idleMs: 60_000 });
  const allSeenPids = new Map<number, string>();
  const recordPids = (c: SingleMachineCluster) => {
    for (const p of c.allTrackedPids()) allSeenPids.set(p.pid, p.label);
  };

  try {
    const { agentId } = await cluster.createCloudAgent("req-scn-d", "GameDay Soak Audit");
    await cluster.bindMachine(agentId);
    const convId = "conv-scn-d-soak";

    await cluster.phone.connect();
    await cluster.tablet.connect();

    // 预热 1 轮，让全部常驻进程进入稳态后再记录基线 fd 与 VmRSS
    await cluster.phone.submitMailboxCommand({
      agentId,
      clientCommandId: "cmd-soak-create",
      command: {
        kind: "conversation.create",
        conversationId: convId,
        title: "Soak Audit",
        nowMs: Date.now(),
      },
    });
    await cluster.phone.submitMailboxCommand({
      agentId,
      clientCommandId: "cmd-soak-warmup",
      command: {
        kind: "turn.submit",
        conversationId: convId,
        runId: "run-soak-0",
        userItemId: "u-soak-0",
        assistantItemId: "a-soak-0",
        promptText: "printf 'SOAK_%s' 0",
        nowMs: Date.now(),
      },
    });
    await waitAssistantOutput(cluster.phone, agentId, convId, "SOAK_0");
    await waitAssistantOutput(cluster.tablet, agentId, convId, "SOAK_0");
    recordPids(cluster);

    const steadyLabels = new Set([
      "gw-pod-1",
      "gw-pod-2",
      "cloudfs-metadata",
      "agent-orchestrator",
      "node-1",
      "node-2",
      "machine-connector",
    ]);
    const baseline = new Map(
      cluster
        .sampleLinuxProcessAudit()
        .filter((s) => steadyLabels.has(s.label))
        .map((s) => [s.label, s]),
    );
    assert.equal(baseline.size, steadyLabels.size, "全部 7 个常驻核心 OS 进程应被采样");

    const runSoakTurn = async (round: number) => {
      const marker = `SOAK_R${round}_OK`;
      await waitForCondition(
        `phone connected before round ${round}`,
        () => cluster.phone.getSnapshot().connected,
        Boolean,
        15_000,
        100,
      );
      await cluster.phone.submitMailboxCommand({
        agentId,
        clientCommandId: `cmd-soak-${round}`,
        command: {
          kind: "turn.submit",
          conversationId: convId,
          runId: `run-soak-${round}`,
          userItemId: `u-soak-${round}`,
          assistantItemId: `a-soak-${round}`,
          promptText: `printf 'SOAK_R%s_OK' ${round}`,
          nowMs: Date.now(),
        },
      });
      await waitAssistantOutput(cluster.phone, agentId, convId, marker, 25_000);
      await waitAssistantOutput(cluster.tablet, agentId, convId, marker, 15_000);
      recordPids(cluster);
    };

    // 轮次 1：1 字节 TCP 拆包
    cluster.phone.proxy.setFragmentBytes(1);
    await runSoakTurn(1);
    cluster.phone.proxy.resetFaults();

    // 轮次 2：TCP RST 强断重连
    cluster.phone.proxy.rstAll();
    await runSoakTurn(2);

    // 轮次 3：延迟抖动 + 平板侧 RST
    cluster.phone.proxy.setDelay({ delayMs: 20, jitterMs: 15 });
    cluster.tablet.proxy.rstAll();
    await runSoakTurn(3);
    cluster.phone.proxy.resetFaults();

    // 轮次 4：250ms 下行半开黑洞 + RST 恢复
    cluster.phone.proxy.setBlackhole({ downstream: true });
    await new Promise((r) => setTimeout(r, 250));
    cluster.phone.proxy.resetFaults();
    cluster.phone.proxy.rstAll();
    await runSoakTurn(4);

    // 轮次 5：手机 QuickJS WASM 冷重启
    await cluster.phone.coldRestart();
    await cluster.phone.connect();
    await runSoakTurn(5);

    // 等第 5 轮完成后的最新状态同步进 cloudfs-metadata + S3，再强杀大脑验证无在途任务时的平滑恢复
    const snapCountBeforeKill = cluster.nodes
      .flatMap((n) => n.events)
      .filter((e) => e.tag === "BRAIN_SNAPSHOT").length;
    await waitForCondition(
      "snapshot after round 5 committed",
      () =>
        cluster.nodes.flatMap((n) => n.events).filter((e) => e.tag === "BRAIN_SNAPSHOT").length >
        snapCountBeforeKill,
      Boolean,
      5_000,
      100,
    ).catch(() => {});
    await new Promise((r) => setTimeout(r, 350));

    // 轮次 6：SIGKILL 杀当前大脑，经 cloudfs-metadata + S3 恢复后继续执行
    cluster.killAllActiveBrainsHard();
    await runSoakTurn(6);

    // 稍作静默让关闭中的短连接完成回收
    await new Promise((r) => setTimeout(r, 300));

    // Linux /proc 资源审计：0 僵尸、fd 无泄漏、RSS 无失控漂移
    const finalAudit = cluster.sampleLinuxProcessAudit();
    for (const sample of finalAudit) {
      assert.equal(sample.alive, true, `Soak 结束后 ${sample.label} 应保持存活`);
      assert.equal(sample.isZombie, false, `Soak 结束后 ${sample.label} 不得为僵尸进程`);
      const base = baseline.get(sample.label);
      if (process.platform === "linux" && base && base.fdCount !== null && sample.fdCount !== null) {
        const fdDelta = sample.fdCount - base.fdCount;
        assert.ok(
          fdDelta <= 16,
          `${sample.label} 疑似文件描述符泄漏: baseline=${base.fdCount}, final=${sample.fdCount} (delta=${fdDelta})`,
        );
      }
      if (process.platform === "linux" && base && base.rssKb !== null && sample.rssKb !== null) {
        const maxAllowedRssKb = Math.round(base.rssKb * 2.5 + 80_000);
        assert.ok(
          sample.rssKb <= maxAllowedRssKb,
          `${sample.label} 疑似内存泄漏: baseline=${base.rssKb}KB, final=${sample.rssKb}KB, limit=${maxAllowedRssKb}KB`,
        );
      }
    }

    const integrity = cluster.checkAllSqliteIntegrity();
    for (const [dbName, status] of Object.entries(integrity)) {
      assert.equal(status, "ok", `Soak 结束后 ${dbName} PRAGMA integrity_check 失败: ${status}`);
    }
  } finally {
    await cluster.close();
  }

  // 断言全过程出现过的全部 OS PID（含全部历史大脑）清理后 0 残留
  await assertZeroLeakedPids([...allSeenPids].map(([pid, label]) => ({ pid, label })));
});
