/**
 * 单机 TCP 字节级混沌代理（`TcpChaosProxy`）单元测试 + 7 进程单机集群拉起/端到端执行/零泄漏清理冒烟测试。
 */
import * as assert from "node:assert/strict";
import * as net from "node:net";
import { test } from "node:test";

import { isPidAlive, waitForCondition } from "@starlink/gateway-testkit";
import { startTcpChaosProxy } from "@starlink/gateway-testkit/tcpChaosProxy";
import { startSingleMachineCluster } from "./support/singleMachineCluster.ts";

/** 启动一个最小 TCP 回显服务端，用于隔离验证字节级代理行为。 */
async function startEchoServer() {
  const sockets = new Set<net.Socket>();
  const server = net.createServer((s) => {
    sockets.add(s);
    s.on("data", (d) => s.write(d));
    const drop = () => sockets.delete(s);
    s.on("close", drop);
    s.on("error", drop);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
  const { port } = server.address() as net.AddressInfo;
  return {
    port,
    close: async () => {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

function readExactBytes(socket: net.Socket, expectedBytes: number, timeoutMs = 5_000): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let total = 0;
    const timer = setTimeout(() => {
      cleanup();
      reject(new Error(`readExactBytes timeout: got ${total}/${expectedBytes}`));
    }, timeoutMs);
    const onData = (d: Buffer) => {
      chunks.push(d);
      total += d.byteLength;
      if (total >= expectedBytes) {
        cleanup();
        resolve(Buffer.concat(chunks).subarray(0, expectedBytes));
      }
    };
    const onErr = (err: Error) => {
      cleanup();
      reject(err);
    };
    const onClose = () => {
      cleanup();
      reject(new Error(`socket closed early after ${total}/${expectedBytes} bytes`));
    };
    const cleanup = () => {
      clearTimeout(timer);
      socket.off("data", onData);
      socket.off("error", onErr);
      socket.off("close", onClose);
    };
    socket.on("data", onData);
    socket.once("error", onErr);
    socket.once("close", onClose);
  });
}

test("TcpChaosProxy 支持 RST、半开黑洞、1 字节拆包、32 kbps 限速、延迟抖动与切断拒连", async (t) => {
  const echo = await startEchoServer();
  const proxy = await startTcpChaosProxy({ targetPort: echo.port });
  t.after(async () => {
    await proxy.close();
    await echo.close();
  });

  // 1. 正常转发 + 统计
  const c1 = net.connect(proxy.port, "127.0.0.1");
  await new Promise<void>((r) => c1.once("connect", r));
  const payload1 = Buffer.from("hello-tcp-chaos-proxy");
  const echo1 = readExactBytes(c1, payload1.byteLength);
  c1.write(payload1);
  assert.deepEqual(await echo1, payload1);
  assert.ok(proxy.stats().bytesUpstream >= payload1.byteLength);
  assert.ok(proxy.stats().bytesDownstream >= payload1.byteLength);

  // 2. rstAll() 注入真实内核 TCP RST
  const resetPromise = new Promise<string>((resolve) => {
    c1.once("error", (err: NodeJS.ErrnoException) => resolve(err.code ?? err.message));
    c1.once("close", () => resolve("CLOSED"));
  });
  assert.equal(proxy.rstAll(), 1);
  const resetCode = await resetPromise;
  assert.ok(
    resetCode === "ECONNRESET" || resetCode === "CLOSED",
    `expected TCP reset/close, got ${resetCode}`,
  );
  assert.ok(proxy.stats().rstsInjected >= 1);

  // 3. 半开黑洞（静默吞包，不关连接）
  const c2 = net.connect(proxy.port, "127.0.0.1");
  await new Promise<void>((r) => c2.once("connect", r));
  proxy.setBlackhole({ upstream: true });
  let c2Closed = false;
  let c2Received = 0;
  c2.on("close", () => (c2Closed = true));
  c2.on("data", (d) => (c2Received += d.byteLength));
  c2.write(Buffer.from("into-the-blackhole"));
  await new Promise((r) => setTimeout(r, 120));
  assert.equal(c2Closed, false, "黑洞期间不应主动关闭 TCP 连接");
  assert.equal(c2Received, 0, "黑洞期间上游数据不应回显");
  assert.ok(proxy.stats().droppedBlackholeBytes >= "into-the-blackhole".length);
  c2.destroy();
  proxy.resetFaults();

  // 4. 1 字节拆包（保证字节序与数据完整）
  proxy.setFragmentBytes(1);
  const c3 = net.connect(proxy.port, "127.0.0.1");
  await new Promise<void>((r) => c3.once("connect", r));
  const payload3 = Buffer.from("0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ");
  const echo3 = readExactBytes(c3, payload3.byteLength);
  c3.write(payload3);
  assert.deepEqual(await echo3, payload3);
  c3.destroy();
  proxy.resetFaults();

  // 5. 32 kbps（4096 B/s）弱网限速反压
  proxy.setBandwidthBytesPerSec(4096);
  const c4 = net.connect(proxy.port, "127.0.0.1");
  await new Promise<void>((r) => c4.once("connect", r));
  const payload4 = Buffer.alloc(2048, 0x61);
  const t0 = Date.now();
  const echo4 = readExactBytes(c4, payload4.byteLength, 5_000);
  c4.write(payload4);
  assert.deepEqual(await echo4, payload4);
  const elapsed4 = Date.now() - t0;
  assert.ok(
    elapsed4 >= 350,
    `4096 B/s 限速发送 2048 字节应至少耗时 >=350ms（实际 ${elapsed4}ms）`,
  );
  c4.destroy();
  proxy.resetFaults();

  // 6. 保序延迟 + 抖动
  proxy.setDelay({ delayMs: 60, jitterMs: 15 });
  const c5 = net.connect(proxy.port, "127.0.0.1");
  await new Promise<void>((r) => c5.once("connect", r));
  const t5 = Date.now();
  const payload5 = Buffer.from("delayed-frame-order-check");
  const echo5 = readExactBytes(c5, payload5.byteLength);
  c5.write(payload5);
  assert.deepEqual(await echo5, payload5);
  assert.ok(Date.now() - t5 >= 100, "往返延迟应至少覆盖单向 60ms × 2");
  c5.destroy();
  proxy.resetFaults();
  await waitForCondition("previous connections closed", () => proxy.stats().activeConnections === 0, Boolean);

  // 7. cutAll({ rejectNew: true }) 切断现存并拒绝新建连接
  const c6 = net.connect(proxy.port, "127.0.0.1");
  c6.on("error", () => {});
  await new Promise<void>((r) => c6.once("connect", r));
  await waitForCondition("c6 tracked", () => proxy.stats().activeConnections === 1, Boolean);
  const c6Closed = new Promise<void>((resolve) => c6.once("close", resolve));
  assert.equal(proxy.cutAll({ rejectNew: true }), 1);
  await c6Closed;
  const rejected = await new Promise<boolean>((resolve) => {
    const c7 = net.connect(proxy.port, "127.0.0.1");
    c7.once("error", () => resolve(true));
    c7.once("close", () => resolve(true));
    setTimeout(() => {
      c7.destroy();
      resolve(false);
    }, 500);
  });
  assert.equal(rejected, true, "rejectNew=true 时新连接应立即被拒绝/复位");
  c6.destroy();
  proxy.resetFaults();
});

test("7 进程单机集群拉起、QuickJS 双端经 L7 + 真实大脑 + TLS 直连机器端执行任务、/proc 审计与零残留清理", async () => {
  const cluster = await startSingleMachineCluster({ idleMs: 60_000 });
  let trackedPids: { readonly label: string; readonly pid: number }[] = [];

  try {
    // 1. 断言双 QuickJS WASM 沙箱彻底零 Node 全局
    for (const client of [cluster.phone, cluster.tablet]) {
      assert.equal(client.envCheck.hasBuffer, false);
      assert.equal(client.envCheck.hasProcess, false);
      assert.equal(client.envCheck.hasTextEncoder, false);
      assert.equal(client.envCheck.hasTextDecoder, false);
    }

    // 2. 断言 L7 看到双网关 Pod 健康，且 /metrics 可达
    assert.deepEqual(cluster.l7.healthyBackendIds().sort(), ["gw-pod-1", "gw-pod-2"]);
    const cloudfsMetrics = await fetch(`${cluster.cloudfsUrl}/metrics`);
    assert.equal(cloudfsMetrics.status, 200);
    const orchMetrics = await fetch(`${cluster.orchestratorUrl}/metrics`);
    assert.equal(orchMetrics.status, 200);

    // 3. 通过真实编排方创建云端 Agent 并绑定真实机器连接器
    const { agentId } = await cluster.createCloudAgent("req-smoke-agent-1", "Smoke Cloud Agent");
    await cluster.bindMachine(agentId);

    // 4. 双 QuickJS 客户端经各自 TcpChaosProxy + L7 建连，手机提交真实命令触发编排方唤醒大脑
    await cluster.phone.connect();
    await cluster.tablet.connect();
    await waitForCondition("phone connected", () => cluster.phone.getSnapshot().connected, Boolean);
    await waitForCondition("tablet connected", () => cluster.tablet.getSnapshot().connected, Boolean);

    const convId = "conv-7proc-smoke";
    await cluster.phone.submitMailboxCommand({
      agentId,
      clientCommandId: "cmd-smoke-create",
      command: {
        kind: "conversation.create",
        conversationId: convId,
        title: "7-Process Smoke",
        nowMs: Date.now(),
      },
    });
    await cluster.phone.submitMailboxCommand({
      agentId,
      clientCommandId: "cmd-smoke-turn",
      command: {
        kind: "turn.submit",
        conversationId: convId,
        runId: "run-smoke-1",
        userItemId: "item-u-smoke-1",
        assistantItemId: "item-a-smoke-1",
        promptText: "printf 'RESULT_%s' 7PROC_OK",
        nowMs: Date.now(),
      },
    });

    // 5. 等待真实大脑 OS 子进程被某节点拉起、走 TLS 直连到机器执行命令、双 QuickJS 客户端均收敛到真实执行输出
    try {
      await waitForCondition(
        "phone received RESULT_7PROC_OK",
        async () => {
          await cluster.phone.syncAgent(agentId).catch(() => {});
          await cluster.phone.loadTimelineRange(agentId, convId, 1, 50).catch(() => {});
          const items = cluster.phone.getTimelineItems(agentId, convId);
          return items.some(
            (it) =>
              it.payload?.kind === "assistant_message" &&
              JSON.stringify(it).includes("RESULT_7PROC_OK"),
          );
        },
        Boolean,
        30_000,
        250,
      );
    } catch (err) {
      const diag = {
        items: cluster.phone.getTimelineItems(agentId, convId),
        pending: await cluster.phone.listPendingMailbox(agentId).catch(() => []),
        phoneSnap: cluster.phone.getSnapshot(),
        nodes: cluster.nodes.map((n) => ({ id: n.nodeId, events: n.events })),
        directStats: cluster.directProxy.stats(),
        podErrs: cluster.pods.map((p) => ({ id: p.id, stderr: p.stderrLines.slice(-5) })),
      };
      throw new Error(`${String(err)}\nDIAG=${JSON.stringify(diag)}`);
    }

    await waitForCondition(
      "tablet converged on RESULT_7PROC_OK",
      async () => {
        await cluster.tablet.syncAgent(agentId).catch(() => {});
        await cluster.tablet.loadTimelineRange(agentId, convId, 1, 50).catch(() => {});
        const items = cluster.tablet.getTimelineItems(agentId, convId);
        return items.some(
          (it) => it.payload?.kind === "assistant_message" && JSON.stringify(it).includes("RESULT_7PROC_OK"),
        );
      },
      Boolean,
      15_000,
      250,
    );

    // 6. 验证大脑确实经本地自签名 CA 的 TLS 直连路径（directProxy）连接了机器
    const allNodeEvents = cluster.nodes.flatMap((n) => n.events);
    assert.ok(
      allNodeEvents.some(
        (e) =>
          e.tag === "BRAIN_NOTICE" &&
          e.code === "MACHINE_CONNECTED" &&
          (e.message ?? "").includes("directly"),
      ),
      `期望大脑经本地 CA TLS 直连机器，实际事件: ${JSON.stringify(allNodeEvents.filter((e) => e.tag === "BRAIN_NOTICE"))}`,
    );
    assert.ok(cluster.directProxy.stats().acceptedConnections >= 1, "directProxy 应收到真实 TLS 直连流量");

    // 7. 等待至少一次真实 cloudfs-metadata + HTTP S3 快照落盘
    await waitForCondition(
      "cloudfs snapshot committed",
      () => cluster.s3.objects.size > 0 && cluster.nodes.some((n) => n.events.some((e) => e.tag === "BRAIN_SNAPSHOT")),
      Boolean,
      10_000,
      100,
    );

    // 8. 验证 Linux /proc 采样（全员存活、无僵尸进程、有效 fd 与 VmRSS）及全部 SQLite 完整性
    const audit = cluster.sampleLinuxProcessAudit();
    assert.ok(audit.length >= 8, `至少应追踪 8 个真实 OS 进程（含大脑），实际 ${audit.length}`);
    for (const sample of audit) {
      assert.equal(sample.alive, true, `${sample.label} (pid=${sample.pid}) 应存活`);
      assert.equal(sample.isZombie, false, `${sample.label} 不应为僵尸进程`);
      if (process.platform === "linux") {
        assert.ok((sample.fdCount ?? 0) > 0, `${sample.label} fdCount 应 > 0`);
        assert.ok((sample.rssKb ?? 0) > 0, `${sample.label} rssKb 应 > 0`);
      }
    }

    const integrity = cluster.checkAllSqliteIntegrity();
    assert.ok(Object.keys(integrity).length >= 5, `应校验至少 5 个真实磁盘 SQLite 库，实际 ${JSON.stringify(integrity)}`);
    for (const [dbLabel, status] of Object.entries(integrity)) {
      assert.equal(status, "ok", `${dbLabel} PRAGMA integrity_check 失败: ${status}`);
    }

    trackedPids = cluster.allTrackedPids();
  } finally {
    await cluster.close();
  }

  // 9. 关闭后断言全部追踪的真实 OS 进程零残留
  await waitForCondition(
    "all tracked OS processes exited",
    () => trackedPids.every(({ pid }) => !isPidAlive(pid)),
    Boolean,
    5_000,
    50,
  );
  for (const { label, pid } of trackedPids) {
    assert.equal(isPidAlive(pid), false, `清理后进程 ${label} (pid=${pid}) 不应残留`);
  }
});
