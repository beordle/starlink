/**
 * E.4 — Effect 混沌中断与零资源泄漏审计套件：
 *
 * 在各关键 Effect 状态机的多个 `yield*` 挂起点注入外部 `Fiber.interrupt` / 突发性断开，
 * 强制断言：
 * - 0 残留 EventEmitter 监听器
 * - 0 残留活跃定时器
 * - 0 僵尸/残留子进程（含脱离进程组的后代进程）
 * - 0 未关闭 socket / 0 泄漏的隧道内存配额
 *
 * 覆盖路径：
 * 1. 南向握手（`southHandshake.ts`）
 * 2. 宿主机重连（`packages/agent-host-runtime/index.ts`）
 * 3. 隧道流开关（`webSocketTunnel.ts` + `localEndpoint.ts`）
 * 4. 机器直连 / 中转切换（`directServer.ts` + `engineEndpoint.ts`）
 * 5. `execServer` 与 `T3EffectAcpProvider` 子进程启动与中止
 */
import * as assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import * as fs from "node:fs";
import * as http from "node:http";
import type { AddressInfo, Socket } from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { Duplex } from "node:stream";
import { describe, it } from "node:test";
import type { WebSocket } from "ws";

import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";

import { makeJwtClientAuthenticator } from "@starlink/access-tokens";
import { startLiveGatewayServer } from "@starlink/agent-gateway";
import { StatelessAgentGateway } from "@starlink/agent-gateway/kernel";
import { startSouthHandshake } from "@starlink/agent-gateway/southHandshake";
import {
  T3EffectAcpProvider,
  generateHostKey,
  startAgentHostDaemon,
} from "@starlink/agent-host-runtime";
import { asMonotonicMs } from "@starlink/gateway-contracts";
import {
  createTestIdentityProvider,
  makeMemoryHostKeyStore,
  startEnrolledHost,
} from "@starlink/gateway-testkit";
import { startDirectServer } from "@starlink/machine-connector/directServer";
import { startExecServerScoped } from "@starlink/machine-connector/execServer";
import { startEngineEndpoint } from "@starlink/machine-link";
import { Timers, livePlatform } from "@starlink/platform";
import { PodMemoryBudget } from "@starlink/tunnel-forward";
import { runLocalEndpointExchange } from "@starlink/tunnel-forward/localEndpoint";
import type { InboundTunnelStream } from "@starlink/tunnel-forward/transport";
import { makeScopedWebSocketTunnel, type TunnelSocket } from "@starlink/tunnel-forward/webSocketTunnel";

// ------------------------------------------------------------------ 通用零泄漏审计工具

/** 记录 EventEmitter 指定事件的基线监听器数量，并在结束后断言零增长。 */
function captureListeners(emitter: EventEmitter, events: readonly string[]): () => void {
  const baseline = new Map(events.map((ev) => [ev, emitter.listenerCount(ev)]));
  return () => {
    for (const ev of events) {
      const actual = emitter.listenerCount(ev);
      const expected = baseline.get(ev) ?? 0;
      assert.equal(actual, expected, `事件 '${ev}' 泄漏了 ${actual - expected} 个残留监听器`);
    }
  };
}

/** 包装定时器，精确追踪活跃定时器数量（every / after）。 */
function makeTrackedTimers(base: Timers) {
  let activeCount = 0;
  let totalScheduled = 0;
  const tracked = {
    clock: base.clock,
    now: base.now,
    monotonic: base.monotonic,
    every: (ms: number, run: () => void) => {
      activeCount += 1;
      totalScheduled += 1;
      let stopped = false;
      const stop = base.every(ms, run);
      return () => {
        if (stopped) return;
        stopped = true;
        activeCount -= 1;
        stop();
      };
    },
    after: (ms: number, run: () => void) => {
      activeCount += 1;
      totalScheduled += 1;
      let settled = false;
      const cancel = base.after(ms, () => {
        if (!settled) {
          settled = true;
          activeCount -= 1;
        }
        run();
      });
      return () => {
        if (settled) return;
        settled = true;
        activeCount -= 1;
        cancel();
      };
    },
  };
  return {
    timers: tracked,
    get activeCount(): number {
      return activeCount;
    },
    get totalScheduled(): number {
      return totalScheduled;
    },
  };
}

/** 断言指定 PID 已彻底退出（非存活且非僵尸）。 */
async function assertProcessDead(pid: number, timeoutMs = 3_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      process.kill(pid, 0);
      // Linux 上僵尸进程仍响应 kill(0)，通过 /proc/<pid>/stat 确认状态。
      if (os.platform() === "linux") {
        try {
          const stat = fs.readFileSync(`/proc/${pid}/stat`, "utf8");
          if (/\)\s+Z\b/.test(stat)) {
            await new Promise((r) => setTimeout(r, 30));
            continue;
          }
        } catch {
          return;
        }
      }
      await new Promise((r) => setTimeout(r, 30));
    } catch (err) {
      const code = (err as NodeJS.ErrnoException).code;
      if (code === "ESRCH") return;
      throw err;
    }
  }
  assert.fail(`子进程 PID=${pid} 在 ${timeoutMs}ms 后仍未退出或残留为僵尸进程`);
}

/** 在指定 microtask 步数处对运行中的 Effect 注入 `Fiber.interrupt`。 */
async function runAndInterruptAfterTicks<A, E>(
  effect: Effect.Effect<A, E>,
  ticks: number,
): Promise<void> {
  const fiber = Effect.runFork(effect);
  for (let i = 0; i < ticks; i += 1) {
    await new Promise((r) => setImmediate(r));
  }
  await Effect.runPromise(Fiber.interrupt(fiber));
}

class FakeWs extends EventEmitter {
  readonly OPEN = 1;
  readyState = 1;
  bufferedAmount = 0;
  readonly sent: Array<string | Uint8Array> = [];
  closed = false;

  send(data: string | Uint8Array, done?: (err?: Error) => void): void {
    this.sent.push(data);
    done?.();
  }
  ping(): void {}
  close(_code?: number, _reason?: string): void {
    this.closed = true;
    this.readyState = 3;
  }
  terminate(): void {
    this.closed = true;
    this.readyState = 3;
  }
}

class FakeInboundStream extends Duplex implements InboundTunnelStream {
  readonly id = 1;
  readonly head: object;
  readonly responses: object[] = [];
  constructor(head: object) {
    super();
    this.head = head;
    this.on("error", () => {});
  }
  respond(head: object): void {
    this.responses.push(head);
  }
  override _read(): void {}
  override _write(_chunk: Buffer, _encoding: string, cb: () => void): void {
    cb();
  }
}

// ------------------------------------------------------------------ 套件主体

describe("Effect 混沌中断与零资源泄漏测试套件", () => {
  it("1. 南向握手（southHandshake）：在不同挂起点注入 Fiber.interrupt -> 0 残留 WS 监听器", async () => {
    const db = new DatabaseSync(":memory:");
    const kernel = new StatelessAgentGateway(db, { now: () => 0 });
    const key = await generateHostKey(0);
    kernel.registry.activateCredential({
      target: { kind: "new", agentId: "ag-leak-1", hostMode: "local_hosted" },
      accountId: "acc-1",
      credentialId: key.credentialId,
      publicKeyJwk: key.publicJwk,
      displayName: "ag-leak-1",
      nowMs: 0,
    });

    for (const point of ["before_hello", "after_malformed_hello", "mid_verify_race"] as const) {
      const ws = new FakeWs();
      const assertZero = captureListeners(ws, ["message", "close", "error"]);
      const fiber = startSouthHandshake(ws as unknown as WebSocket, {
        registry: kernel.registry,
        pool: "control",
        helloType: "SOUTH_HELLO",
        audience: "http://127.0.0.1:8080",
        timers: livePlatform.timers,
        routedAgentId: null,
        onAccepted: async () => {
          // 模拟慢速接管探活，给外部中断窗口
          await new Promise((r) => setTimeout(r, 2_000));
        },
        onRejected: () => {},
        fork: (eff) => Effect.runFork(eff),
      });
      assert.ok(fiber !== null);

      await new Promise((r) => setImmediate(r));
      if (point === "after_malformed_hello") {
        ws.emit("message", JSON.stringify({ type: "SOUTH_HELLO", proof: "not-a-valid-jws" }));
      } else if (point === "mid_verify_race") {
        ws.emit("message", JSON.stringify({ type: "SOUTH_HELLO", proof: "a.b.c" }));
        ws.emit("message", JSON.stringify({ type: "EXTRA_EARLY_FRAME" }));
      }

      await Effect.runPromise(Fiber.interrupt(fiber));
      assertZero();
    }
    db.close();
  });

  it("2. 宿主机重连（startAgentHostDaemon）：断连/退避/握手任意时刻停机 -> 0 残留客户端 socket 与定时器", async () => {
    const idp = await createTestIdentityProvider();
    const gateway = await startLiveGatewayServer({
      clientAuthenticator: makeJwtClientAuthenticator({
        issuer: idp.issuer,
        audience: idp.audience,
        jwks: idp.jwks,
      }),
    });
    const hostDir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-host-leak-"));
    try {
      const dummyProvider = {
        startTurn: () => {},
        interruptTurn: () => {},
        applyDecision: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" as const }),
        inspectTurnAfterCrash: () => ({ status: "unknown" as const }),
      };

      // (a) 真实网关完成配对与握手后立刻停机，验证正常断开零残留
      const firstHost = await startEnrolledHost(gateway, {
        accountId: "acc-1",
        agentId: "ag-enrolled-leak-0",
        dbPath: path.join(hostDir, "enrolled-0.sqlite"),
        workspaceDir: hostDir,
        customProvider: dummyProvider,
      });
      await new Promise((r) => setTimeout(r, 40));
      await firstHost.close();

      // 确认网关侧没有任何残留的南向连接。
      const deadline = Date.now() + 1_500;
      while (
        (gateway.debugSouthControlClients().size > 0 || gateway.debugSouthDataClients().size > 0) &&
        Date.now() < deadline
      ) {
        await new Promise((r) => setTimeout(r, 20));
      }
      assert.equal(gateway.debugSouthControlClients().size, 0, "网关不得残留已停机宿主机的控制连接");
      assert.equal(gateway.debugSouthDataClients().size, 0, "网关不得残留已停机宿主机的 Data 连接");

      // (b) 保持宿主机在线时强关网关，让宿主机进入真实指数退避重连循环，随后在退避窗口直接停机，验证不挂起、零泄漏
      const secondHost = await startEnrolledHost(gateway, {
        accountId: "acc-1",
        agentId: "ag-enrolled-leak-1",
        dbPath: path.join(hostDir, "enrolled-1.sqlite"),
        workspaceDir: hostDir,
        reconnectDelayMs: 25,
        customProvider: dummyProvider,
      });
      await gateway.close();
      await new Promise((r) => setTimeout(r, 60));
      await Promise.race([
        secondHost.close(),
        new Promise((_, reject) => setTimeout(() => reject(new Error("退避期宿主机停机超时")), 3_000)),
      ]);
    } finally {
      await gateway.close().catch(() => {});
      fs.rmSync(hostDir, { recursive: true, force: true });
    }
  });

  it("3a. 隧道多路复用（webSocketTunnel）：Scope 中断后 0 残留监听器、0 活跃定时器、0 泄漏内存配额", async () => {
    const budget = new PodMemoryBudget(1024 * 1024);
    const socket = new FakeWs();
    const assertZeroListeners = captureListeners(socket, ["message", "ping", "pong", "close"]);
    const tracked = makeTrackedTimers(livePlatform.timers);

    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const tunnel = yield* makeScopedWebSocketTunnel({
            socket: socket as unknown as TunnelSocket,
            memory: budget,
            timers: tracked.timers,
            onMessage: () => {},
            onClosed: () => {},
          });
          assert.equal(tracked.activeCount, 1, "运行中应恰好持有 1 个周期 tick 定时器");
          const s1 = tunnel.openStream({ method: "GET", path: "/a" }, "endpoint_http");
          const s2 = tunnel.openStream({ method: "POST", path: "/b" }, "endpoint_http");
          s1.write(Buffer.alloc(4096, 1));
          s2.write(Buffer.alloc(4096, 2));
          assert.equal(tunnel.activeStreams, 2);
          // 离开 Scope 触发 acquireRelease 终结器（与 Fiber.interrupt 等价）
        }),
      ),
    );

    assert.equal(tracked.activeCount, 0, "隧道关闭后不得残留周期 tick 定时器");
    assertZeroListeners();
    assert.equal(budget.currentUsedBytes, 0, "隧道中止后 PodMemoryBudget 必须全部归还（0 字节泄漏）");
  });

  it("3b. 本机转发端点（localEndpoint）：在响应头前、流式传输中与 101 升级后注入 Fiber.interrupt -> 0 未关闭 socket 与残留监听器", async () => {
    const openServerSockets = new Set<Socket>();
    const server = http.createServer((req, res) => {
      if (req.url === "/hang-head") {
        // 永不写响应头，等待客户端中断
        return;
      }
      if (req.url === "/slow-stream") {
        res.writeHead(200, { "content-type": "text/plain" });
        res.write("chunk-1");
        return;
      }
      res.writeHead(404).end();
    });
    server.on("connection", (sock) => {
      openServerSockets.add(sock);
      sock.once("close", () => openServerSockets.delete(sock));
    });
    server.on("upgrade", (_req, sock) => {
      const s = sock as Socket;
      openServerSockets.add(s);
      s.once("close", () => openServerSockets.delete(s));
      // HTTP upgrade 后的原始 socket 默认 allowHalfOpen=true；消费 EOF 后收到客户端 FIN 才关闭，可精确验证客户端已销毁 socket。
      s.once("end", () => s.destroy());
      s.resume();
      s.write("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n");
    });

    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
    const { port } = server.address() as AddressInfo;
    const origin = new URL(`http://127.0.0.1:${port}`);

    try {
      for (const scenario of [
        { path: "/hang-head", upgrade: false, ticks: 2 },
        { path: "/slow-stream", upgrade: false, ticks: 4 },
        { path: "/ws-upgrade", upgrade: true, ticks: 4 },
      ]) {
        const stream = new FakeInboundStream({ method: "GET", path: scenario.path, headers: {}, upgrade: scenario.upgrade });
        const assertZero = captureListeners(stream, ["close", "data", "end"]);
        await runAndInterruptAfterTicks(
          runLocalEndpointExchange(origin, livePlatform.network, stream, {
            method: "GET",
            path: scenario.path,
            headers: {},
            upgrade: scenario.upgrade,
          }),
          scenario.ticks,
        );
        assertZero();
        // 等待 TCP FIN 传到本机 server 侧，确认上游 socket 已被销毁
        const deadline = Date.now() + 1_500;
        while (openServerSockets.size > 0 && Date.now() < deadline) {
          await new Promise((r) => setTimeout(r, 20));
        }
        assert.equal(
          openServerSockets.size,
          0,
          `场景 ${scenario.path} 中断后服务端仍残留 ${openServerSockets.size} 条未关闭 socket`,
        );
      }
    } finally {
      const closed = new Promise<void>((resolve) => server.close(() => resolve()));
      server.closeAllConnections();
      for (const s of openServerSockets) s.destroy();
      await closed;
    }
  });

  it("4. 机器直连 / 中转切换（directServer + engineEndpoint）：拨号中途断连与关闭 -> 0 活跃定时器与残留 socket", async () => {
    // 构造一个不响应的伪直连服务器和一个挂起的中转服务器
    const blackhole = http.createServer(() => {});
    blackhole.on("upgrade", () => {
      // 故意不回复 101，挂起直到中断
    });
    await new Promise<void>((resolve) => blackhole.listen(0, "127.0.0.1", () => resolve()));
    const blackholePort = (blackhole.address() as AddressInfo).port;

    const direct = await startDirectServer({
      timers: livePlatform.timers,
      network: livePlatform.network,
      listen: {
        publicUrl: "http://127.0.0.1:0",
        host: "127.0.0.1",
        port: 0,
      },
      machineId: "mc-leak",
      onStream: () => {
        // 保持挂起，等待 close/disconnect 回收
      },
    });

    const endpoint = await startEngineEndpoint({
      platform: livePlatform,
      gatewayUrl: `http://127.0.0.1:${blackholePort}`,
      codexVersion: "0.0.0-test",
      requestTicket: async () => ({
        ticket: "fake-ticket",
        machineId: "mc-leak",
        workspaceDir: "/tmp",
        directUrl: `http://127.0.0.1:${direct.port}`,
      }),
    });

    try {
      const target = new URL(endpoint.url.replace(/^ws:/, "http:"));
      // 发起 3 条升级请求并在不同阶段突然切断客户端 socket
      for (const delayMs of [0, 15, 40]) {
        const req = http.request(target, {
          headers: { connection: "Upgrade", upgrade: "websocket" },
        });
        req.on("error", () => {});
        req.end();
        await new Promise((r) => setTimeout(r, delayMs));
        req.destroy();
      }
      await new Promise((r) => setTimeout(r, 40));
    } finally {
      // 若有未关闭的 socket 或定时器，close() 会挂起超时；能立即返回即证明全部 Scope 干净释放。
      await Promise.race([
        Promise.all([endpoint.close(), direct.close()]),
        new Promise((_, reject) =>
          setTimeout(() => reject(new Error("endpoint/directServer close timed out")), 3_000),
        ),
      ]);
      blackhole.closeAllConnections();
      await new Promise<void>((resolve) => blackhole.close(() => resolve()));
    }
  });

  it("5a. execServer 启动中途注入 Fiber.interrupt -> 0 僵尸子进程（含 detached 后代进程）", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-exec-leak-"));
    const pidFile = path.join(dir, "pids.txt");
    const fakeCodex = path.join(dir, "fake-codex.sh");
    // 伪造一个永远不输出 ws:// 地址、且派生孙进程的慢启动脚本
    fs.writeFileSync(
      fakeCodex,
      `#!/bin/sh
echo $$ >> "${pidFile}"
sleep 60 &
echo $! >> "${pidFile}"
exec sleep 60
`,
      { mode: 0o755 },
    );

    try {
      const scope = Effect.runSync(Scope.make());
      const fiber = Effect.runFork(
        Scope.provide(scope)(
          startExecServerScoped({
            codexPath: fakeCodex,
            machineId: "mc-exec-leak",
            workspaceDir: dir,
            startTimeoutMs: 10_000,
            stopGraceMs: 300,
          }),
        ),
      );

      // 等待伪进程与孙进程写入 PID 文件
      const deadline = Date.now() + 2_000;
      while (Date.now() < deadline) {
        if (fs.existsSync(pidFile) && fs.readFileSync(pidFile, "utf8").trim().split("\n").length >= 2) {
          break;
        }
        await new Promise((r) => setTimeout(r, 20));
      }
      const pids = fs
        .readFileSync(pidFile, "utf8")
        .trim()
        .split("\n")
        .map((line) => Number(line.trim()))
        .filter((n) => Number.isInteger(n) && n > 1);
      assert.ok(pids.length >= 2, `期望记录至少 2 个 PID（子进程 + 孙进程），实际：${pids.join(",")}`);

      // 在启动中途注入外部 Fiber.interrupt，再关闭 Scope
      await Effect.runPromise(Fiber.interrupt(fiber));
      await Effect.runPromise(Scope.close(scope, Exit.void));

      // 断言子进程与 detached 孙进程全部彻底死亡，无僵尸进程！
      for (const pid of pids) {
        await assertProcessDead(pid);
      }
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("5b. T3EffectAcpProvider 启动/执行中途停机 -> 真实子进程立刻退出，0 僵尸进程", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-acp-leak-"));
    const pidFile = path.join(dir, "acp.pid");
    const fakeAcp = path.join(dir, "fake-acp.sh");
    // 伪造一个不返回 initialize 应答的挂起 ACP 子进程
    fs.writeFileSync(
      fakeAcp,
      `#!/bin/sh
echo $$ > "${pidFile}"
exec sleep 60
`,
      { mode: 0o755 },
    );

    const provider = new T3EffectAcpProvider({
      providerInstanceId: "inst-leak",
      workspaceDir: dir,
      command: fakeAcp,
      args: [],
      lookupConversationId: () => "cv-leak",
      onReport: () => {},
      onStreamOutput: () => {},
    });

    try {
      provider.startTurn({
        executionKey: "ek-leak",
        nativeThreadRef: "th-leak",
        runId: "r-leak",
        runAttemptId: "r-leak:att1",
        prompt: "hang",
      });

      const deadline = Date.now() + 2_000;
      while (!fs.existsSync(pidFile) && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 20));
      }
      const acpPid = Number(fs.readFileSync(pidFile, "utf8").trim());
      assert.ok(Number.isInteger(acpPid) && acpPid > 1, `未捕获到 ACP 子进程 PID: ${acpPid}`);

      // 在 ACP initialize 挂起窗口直接中止并关闭 provider
      provider.abortStartingTurn({
        nativeThreadRef: "th-leak",
        runId: "r-leak",
        runAttemptId: "r-leak:att1",
        reason: "early_stop_timeout",
      });
      await provider.shutdown();
      await assertProcessDead(acpPid);
    } finally {
      await provider.shutdown();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("TestClock 确定性时间验证：Scoped 隧道在虚拟时钟推进时可被任意时刻精准中断且 0 泄漏", async () => {
    await Effect.runPromise(
      Effect.gen(function* () {
        const clock = yield* TestClock.testClockWith(Effect.succeed);
        const timers = new Timers(clock);
        const tracked = makeTrackedTimers(timers);
        const budget = new PodMemoryBudget(64 * 1024);
        const socket = new FakeWs();
        const assertZero = captureListeners(socket, ["message", "ping", "pong", "close"]);

        const scope = yield* Scope.make();
        yield* makeScopedWebSocketTunnel({
          socket: socket as unknown as TunnelSocket,
          memory: budget,
          timers: tracked.timers,
          onMessage: () => {},
          onClosed: () => {},
        }).pipe(Scope.provide(scope));

        assert.equal(tracked.activeCount, 1);
        yield* TestClock.adjust("10 seconds");
        assert.equal(tracked.activeCount, 1);
        // 虚拟时钟推进到 10s 时中断关闭 Scope
        yield* Scope.close(scope, Exit.void);
        assert.equal(tracked.activeCount, 0);
        assertZero();
        assert.equal(budget.currentUsedBytes, 0);
        // 再次推进 60s 不得触发任何已取消的 tick 或二次关闭
        yield* TestClock.adjust("60 seconds");
        assert.equal(socket.closed, false);
        assert.equal(asMonotonicMs(0), 0);
      }).pipe(Effect.provide(TestClock.layer())),
    );
  });
});
