/**
 * 规范 §6.7 第 6 点中由节点负责的部分：大脑的启动、认出与确认退出（T182、T183 中节点的部分，T192）。
 *
 * cgroup、系统用户与防火墙都是真的，所以须以 root 在 Linux 上运行：`sudo npm run test:linux`。
 * 只有 vmia 用一段 shell 脚本代替；真实 vmia 的完整链路另行手工验证。
 */
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { once } from "node:events";
import * as fs from "node:fs";
import * as net from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { test, type TestContext } from "node:test";
import { promisify } from "node:util";

import type { BrainSecrets } from "@starlink/gateway-contracts";
import { waitForCondition } from "@starlink/gateway-testkit";
import { BrainHost, type BrainHostOptions } from "@starlink/vmia-node";

const UID_BASE = 310_000;
const IMAGE = "a".repeat(64);
const SECRETS: BrainSecrets = {
  launchGrant: "grant-secret",
  storage: { metadataToken: "metadata-secret", accessKey: "ak", secretKey: "storage-secret" },
  engineEnv: { ENGINE_KEY: "engine-secret" },
};

const openNode = async (t: TestContext, vmiaScript: string, extra: Partial<BrainHostOptions> = {}) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "vmia-node-"));
  const secretsDir = fs.mkdtempSync("/dev/shm/vmia-node-");
  const cgroup2 = /^\S+ (\S+) cgroup2 /m.exec(fs.readFileSync("/proc/mounts", "utf8"))?.[1];
  assert.ok(cgroup2, "cgroup v2 is not mounted");
  const cgroupRoot = path.join(cgroup2, path.basename(dir));
  for (const it of [dir, secretsDir]) fs.chmodSync(it, 0o755);
  fs.mkdirSync(path.join(dir, "images", IMAGE), { recursive: true });
  const vmiaPath = path.join(dir, "vmia");
  fs.writeFileSync(vmiaPath, `#!/bin/sh\n${vmiaScript}\n`, { mode: 0o755 });
  const open = () =>
    BrainHost.open({
      vmiaPath,
      gatewayUrl: "https://gateway.test",
      imagesDir: path.join(dir, "images"),
      workDir: path.join(dir, "work"),
      secretsDir,
      cgroupRoot,
      uidBase: UID_BASE,
      uidCount: 2,
      allowedInternalEndpoints: [],
      storage: {
        metadataUrl: "https://metadata.test",
        objectsUrl: "https://objects.test/brains",
        region: "r1",
        prefix: "brains",
      },
      localDataLimit: "1G",
      stopGraceMs: 300,
      ...extra,
    });
  const node = await open();
  t.after(async () => {
    for (const { launchId } of node.list()) {
      await node.stop(launchId);
      node.forget(launchId);
    }
    fs.rmdirSync(cgroupRoot);
    fs.rmSync(dir, { recursive: true });
    fs.rmSync(secretsDir, { recursive: true });
    await promisify(execFile)("nft", ["delete table inet starlink_brains"]);
  });
  return {
    node,
    open,
    secretsDir,
    workDir: path.join(dir, "work"),
    start: (launchId: string, secrets = async () => SECRETS) =>
      node.start({ launchId, dataSession: "ag-1", imageDigest: IMAGE }, secrets),
    logHas: (launchId: string, text: string) =>
      waitForCondition(text, () => fs.readFileSync(node.logFile(launchId), "utf8"), (log) => log.includes(text)),
  };
};

test("启动的大脑不随节点程序重启而结束；停止时先请它自行退出，确认没有进程后才算退出", async (t) => {
  const s = await openNode(
    t,
    `trap 'echo bye; exit 0' TERM
     echo "uid $(id -u) key $ENGINE_KEY args $*"
     while :; do sleep 0.05; done`,
  );
  await s.start("l-1");
  const log = await s.logHas("l-1", "args");
  assert.match(log, new RegExp(`uid ${UID_BASE} key engine-secret args run --root \\S+/${IMAGE}:ro `));
  assert.match(log, /-e ENGINE_KEY .*\/brain --gateway https:\/\/gateway\.test/);
  const args = log.slice(log.indexOf("args"));
  for (const secret of ["engine-secret", "grant-secret", "metadata-secret", "storage-secret"]) {
    assert.ok(!args.includes(secret), `${secret} is visible to other users of the node`);
  }

  const restarted = await s.open();
  assert.deepEqual(restarted.list(), [{ launchId: "l-1", state: "running" }]);
  assert.throws(() => restarted.forget("l-1"), /still running/);
  await restarted.stop("l-1");
  await s.logHas("l-1", "bye");
  assert.deepEqual(s.node.list(), [{ launchId: "l-1", state: "exited" }]);
  assert.deepEqual(fs.readdirSync(s.secretsDir), []);
  await assert.rejects(s.start("l-1"), /EEXIST/);

  restarted.forget("l-1");
  assert.deepEqual([s.node.list(), fs.readdirSync(s.workDir)], [[], []]);
});

test("不肯退出的、已脱离会话的进程，到期后一并强制结束", async (t) => {
  const s = await openNode(
    t,
    `trap '' TERM
     setsid sh -c 'trap "" TERM; while :; do sleep 0.05; done' &
     echo ready
     while :; do sleep 0.05; done`,
  );
  await s.start("l-1");
  await s.logHas("l-1", "ready");
  await s.node.stop("l-1");
  assert.deepEqual(s.node.list(), [{ launchId: "l-1", state: "exited" }]);
});

test("准备期间算运行中；取不到授权就成为已退出，而且不能用同一编号再启动", async (t) => {
  const s = await openNode(t, "sleep 60");
  const refused = s.start("l-1", async () => {
    assert.deepEqual(s.node.list(), [{ launchId: "l-1", state: "running" }]);
    throw new Error("no grant");
  });
  await assert.rejects(refused, /no grant/);
  assert.deepEqual(s.node.list(), [{ launchId: "l-1", state: "exited" }]);
  await assert.rejects(s.start("l-1"), /EEXIST/);

  // 上一次的数据还在磁盘上，它的系统用户不能给别的大脑。
  await s.start("l-2");
  assert.equal(fs.statSync(path.join(s.workDir, "l-2")).uid, UID_BASE + 1);
  await assert.rejects(s.start("l-3"), /No free uid/);
});

test("T192：大脑访问不了节点回环地址，明确允许的除外；其他用户不受影响", async (t) => {
  const listen = async () => {
    const server = net.createServer((socket) => socket.end());
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    t.after(() => server.close());
    return (server.address() as net.AddressInfo).port;
  };
  const [closed, open] = [await listen(), await listen()];
  const connect = (port: number) =>
    `timeout 2 bash -c 'exec 3<>/dev/tcp/127.0.0.1/${port}' 2>/dev/null && echo "${port} yes" || echo "${port} no"`;
  const s = await openNode(t, [connect(closed), connect(open), "echo done"].join("\n"), {
    allowedInternalEndpoints: [`127.0.0.1:${open}`],
  });
  await s.start("l-1");
  const log = await s.logHas("l-1", "done");
  assert.match(log, new RegExp(`${closed} no\\n${open} yes`));
  const { stdout } = await promisify(execFile)("sh", ["-c", connect(closed)]);
  assert.equal(stdout, `${closed} yes\n`);

  // 内核替已关闭的端口回的 RST 不属于任何用户，不能被当成大脑的流量拦下，否则只能等到超时。
  const gone = net.createServer();
  await new Promise<void>((resolve) => gone.listen(0, "127.0.0.1", resolve));
  const { port } = gone.address() as net.AddressInfo;
  await new Promise((resolve) => gone.close(resolve));
  const attempt = net.connect({ port, host: "127.0.0.1", signal: AbortSignal.timeout(900) });
  const [error] = (await once(attempt, "error")) as [NodeJS.ErrnoException];
  assert.equal(error.code, "ECONNREFUSED");
});
