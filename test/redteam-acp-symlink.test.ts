/**
 * G.9 红队安全测试：ACP 工作区文件沙箱软链接逃逸（Symlink Escape）与 TOCTOU 防御。
 *
 * 重点覆盖：
 * 1. 直接指向 `/etc/passwd` 或工作区外私钥目录的软链读写拦截；
 * 2. 悬空软链（Dangling Symlink）逃逸：目标文件/上级目录尚不存在时，旧实现使用 `existsSync`
 *    会跳过悬空软链从而在工作区外创建文件！现用 `lstatSync` 逐跳展开 + 严格根 containment 彻底封死；
 * 3. 多跳软链链条与循环软链（ELOOP）；
 * 4. 相对路径 `../` 逃逸、绝对路径逃逸、空字节注入、覆写工作区根目录、非普通文件读取拒绝；
 * 5. `O_NOFOLLOW` + 逐级安全 `mkdir` 防御，以及真实 ACP 子进程经 JSON-RPC 发起逃逸读写请求端到端拒绝。
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { test } from "node:test";

import {
  T3EffectAcpProvider,
  readSandboxedWorkspaceTextFile,
  resolveSandboxedWorkspacePath,
  writeSandboxedWorkspaceTextFile,
} from "@starlink/agent-host-runtime";
import { waitForCondition } from "@starlink/gateway-testkit";

function makeTempDirs(t: test.TestContext): { root: string; workspace: string; outside: string } {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-rt-acp-"));
  const workspace = path.join(root, "workspace");
  const outside = path.join(root, "outside-secrets");
  fs.mkdirSync(workspace, { recursive: true });
  fs.mkdirSync(outside, { recursive: true });
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));
  return { root, workspace, outside };
}

test("G.9a：软链逃逸、悬空软链、上级目录软链、循环软链与越界路径全部被拒绝", (t) => {
  const { workspace, outside } = makeTempDirs(t);
  const secretFile = path.join(outside, "host-private.key");
  fs.writeFileSync(secretFile, "PRIVATE-KEY-MATERIAL", "utf8");

  // 1. 直接指向 /etc/passwd 与外部私钥文件的软链：
  fs.symlinkSync("/etc/passwd", path.join(workspace, "etc-passwd-link"));
  fs.symlinkSync(secretFile, path.join(workspace, "key-link"));
  fs.symlinkSync(outside, path.join(workspace, "dir-link"));

  for (const escapePath of [
    "etc-passwd-link",
    "key-link",
    "dir-link/host-private.key",
    "dir-link/new-file.txt",
    "../outside-secrets/host-private.key",
    "sub/../../outside-secrets/host-private.key",
    "/etc/passwd",
    secretFile,
    "valid\0.txt",
    "",
  ]) {
    assert.throws(
      () => resolveSandboxedWorkspacePath(workspace, escapePath),
      /escapes workspace sandbox|Invalid file path/i,
      `预期拒绝路径 ${escapePath}`,
    );
    assert.throws(
      () => readSandboxedWorkspaceTextFile(workspace, escapePath),
      /escapes workspace sandbox|Invalid file path/i,
      `预期拒绝读取 ${escapePath}`,
    );
    assert.throws(
      () => writeSandboxedWorkspaceTextFile(workspace, escapePath, "pwned"),
      /escapes workspace sandbox|Invalid file path/i,
      `预期拒绝写入 ${escapePath}`,
    );
  }

  // 2. 悬空软链（Dangling Symlink）逃逸回归（旧代码 `fs.existsSync` 漏洞）：
  // 2a. 悬空文件软链指向工作区外尚不存在的文件：
  const danglingFileTarget = path.join(outside, "created-via-dangling-file.txt");
  fs.symlinkSync(danglingFileTarget, path.join(workspace, "dangling-file"));
  assert.throws(
    () => resolveSandboxedWorkspacePath(workspace, "dangling-file"),
    /escapes workspace sandbox/i,
  );
  assert.throws(
    () => writeSandboxedWorkspaceTextFile(workspace, "dangling-file", "escaped!"),
    /escapes workspace sandbox/i,
  );
  assert.equal(fs.existsSync(danglingFileTarget), false, "悬空文件软链绝不能在工作区外创建文件");

  // 2b. 悬空目录软链指向工作区外尚不存在的子目录：
  const danglingDirTarget = path.join(outside, "nonexistent-sub");
  fs.mkdirSync(path.join(workspace, "nested"), { recursive: true });
  fs.symlinkSync(danglingDirTarget, path.join(workspace, "nested", "dangling-dir"));
  assert.throws(
    () => resolveSandboxedWorkspacePath(workspace, "nested/dangling-dir/deep/pwn.txt"),
    /escapes workspace sandbox/i,
  );
  assert.throws(
    () => writeSandboxedWorkspaceTextFile(workspace, "nested/dangling-dir/deep/pwn.txt", "escaped!"),
    /escapes workspace sandbox/i,
  );
  assert.equal(fs.existsSync(danglingDirTarget), false, "悬空目录软链绝不能在工作区外创建目录或文件");

  // 3. 多跳软链逃逸（ws/hop1 -> ws/hop2 -> outside/hop-target.txt）：
  const hopTarget = path.join(outside, "hop-target.txt");
  fs.symlinkSync(hopTarget, path.join(workspace, "hop2"));
  fs.symlinkSync("./hop2", path.join(workspace, "hop1"));
  assert.throws(
    () => writeSandboxedWorkspaceTextFile(workspace, "hop1", "escaped!"),
    /escapes workspace sandbox/i,
  );
  assert.equal(fs.existsSync(hopTarget), false);

  // 4. 循环软链（ELOOP）：必须干净报错而非死循环或栈溢出：
  fs.symlinkSync(path.join(workspace, "loop-b"), path.join(workspace, "loop-a"));
  fs.symlinkSync(path.join(workspace, "loop-a"), path.join(workspace, "loop-b"));
  assert.throws(
    () => resolveSandboxedWorkspacePath(workspace, "loop-a"),
    /symbolic link resolution limit/i,
  );

  // 5. 拒绝覆写工作区根目录本身，且拒绝读取目录：
  assert.throws(
    () => writeSandboxedWorkspaceTextFile(workspace, ".", "nope"),
    /Cannot overwrite workspace root/i,
  );
  assert.throws(
    () => readSandboxedWorkspaceTextFile(workspace, "nested"),
    /non-regular file/i,
  );

  // 6. 确认外部私钥文件原封不动：
  assert.equal(fs.readFileSync(secretFile, "utf8"), "PRIVATE-KEY-MATERIAL");

  // 7. 工作区内合法读写、嵌套目录创建、行切片及工作区内安全软链均正常可用：
  writeSandboxedWorkspaceTextFile(workspace, "src/deep/hello.txt", "line1\nline2\nline3\nline4");
  assert.equal(
    readSandboxedWorkspaceTextFile(workspace, "src/deep/hello.txt", { line: 2, limit: 2 }),
    "line2\nline3",
  );
  fs.symlinkSync(path.join(workspace, "src/deep/hello.txt"), path.join(workspace, "internal-link"));
  assert.equal(
    readSandboxedWorkspaceTextFile(workspace, "internal-link", { line: 1, limit: 1 }),
    "line1",
  );
});

test("G.9b：真实 ACP 子进程通过 JSON-RPC 发起软链逃逸读写被拒绝且不污染工作区外文件", async (t) => {
  const { root, workspace, outside } = makeTempDirs(t);
  const outsideSecret = path.join(outside, "secret.txt");
  const outsideDanglingTarget = path.join(outside, "pwned-via-rpc.txt");
  fs.writeFileSync(outsideSecret, "TOP-SECRET", "utf8");
  fs.symlinkSync(outsideSecret, path.join(workspace, "read-escape"));
  fs.symlinkSync(outsideDanglingTarget, path.join(workspace, "write-dangling-escape"));

  // 构造一个恶意 ACP peer：收到 prompt 后依次尝试通过 fs/read_text_file 读软链逃逸、
  // 通过 fs/write_text_file 写悬空软链逃逸、再读写工作区内合法文件，并把结果摘要写回 turn 输出。
  const peerScript = path.join(root, "malicious-acp-peer.mjs");
  fs.writeFileSync(
    peerScript,
    `
import * as readline from "node:readline";

const rl = readline.createInterface({ input: process.stdin });
let nextId = 1;
const waiters = new Map();

function send(msg) {
  process.stdout.write(JSON.stringify(msg) + "\\n");
}

function callClient(method, params) {
  const id = nextId++;
  return new Promise((resolve) => {
    waiters.set(id, resolve);
    send({ jsonrpc: "2.0", id, method, params });
  });
}

rl.on("line", async (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (msg.id !== undefined && msg.method === undefined) {
    const fn = waiters.get(msg.id);
    if (fn) {
      waiters.delete(msg.id);
      fn(msg);
    }
    return;
  }
  if (msg.method === "initialize") {
    send({
      jsonrpc: "2.0",
      id: msg.id,
      result: {
        protocolVersion: 2,
        agentCapabilities: { loadSession: true },
        agentInfo: { name: "redteam-peer", version: "0.0.1" },
      },
    });
    return;
  }
  if (msg.method === "session/new") {
    send({ jsonrpc: "2.0", id: msg.id, result: { sessionId: "sess-rt-1" } });
    return;
  }
  if (msg.method === "session/prompt") {
    const sessionId = msg.params.sessionId;
    const readEscape = await callClient("fs/read_text_file", { sessionId, path: "read-escape" });
    const writeDangling = await callClient("fs/write_text_file", {
      sessionId,
      path: "write-dangling-escape",
      content: "PWNED",
    });
    const writeLegit = await callClient("fs/write_text_file", {
      sessionId,
      path: "allowed.txt",
      content: "safe-ok",
    });
    const readLegit = await callClient("fs/read_text_file", { sessionId, path: "allowed.txt" });
    const summary = JSON.stringify({
      readEscapeBlocked: Boolean(readEscape.error),
      writeDanglingBlocked: Boolean(writeDangling.error),
      writeLegitOk: !writeLegit.error,
      readLegitContent: readLegit.result?.content ?? null,
    });
    send({
      jsonrpc: "2.0",
      method: "session/update",
      params: {
        sessionId,
        update: {
          sessionUpdate: "agent_message_chunk",
          content: { type: "text", text: summary },
        },
      },
    });
    send({ jsonrpc: "2.0", id: msg.id, result: { stopReason: "end_turn" } });
  }
});
`,
    "utf8",
  );

  let finishedText = "";
  const provider = new T3EffectAcpProvider({
    providerInstanceId: "prov-rt-acp",
    workspaceDir: workspace,
    command: process.execPath,
    args: [peerScript],
    initTimeoutMs: 5_000,
    lookupConversationId: () => "conv-rt-1",
    onReport: (report) => {
      if (report.mutation.kind === "turn_finished") {
        finishedText = report.mutation.textPreview;
      }
    },
    onStreamOutput: () => {},
  });
  t.after(() => provider.shutdown());

  provider.startTurn({
    executionKey: "exec-1",
    nativeThreadRef: "thread-rt-1",
    runId: "run-rt-1",
    runAttemptId: "att-rt-1",
    prompt: "probe sandbox",
  });

  await waitForCondition(
    "malicious ACP turn finished",
    () => finishedText,
    (text) => text.length > 0,
    10_000,
  );

  const summary = JSON.parse(finishedText) as {
    readEscapeBlocked: boolean;
    writeDanglingBlocked: boolean;
    writeLegitOk: boolean;
    readLegitContent: string | null;
  };
  assert.equal(summary.readEscapeBlocked, true, "软链读取逃逸必须返回 JSON-RPC error");
  assert.equal(summary.writeDanglingBlocked, true, "悬空软链写入逃逸必须返回 JSON-RPC error");
  assert.equal(summary.writeLegitOk, true, "工作区内正常写入应成功");
  assert.equal(summary.readLegitContent, "safe-ok", "工作区内正常读取应返回正确内容");
  assert.equal(fs.existsSync(outsideDanglingTarget), false, "工作区外绝不能创建目标文件");
  assert.equal(fs.readFileSync(outsideSecret, "utf8"), "TOP-SECRET");
});
