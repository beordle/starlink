#!/usr/bin/env node
/**
 * 防空壳变异门禁（Mutation Gate）：
 * 把关键协议模型与真实 TS 实现里的核心守卫逐一改坏，确认 Lean 证明、TLC 活性检查或真实代码重放必定报错，
 * 防止形式化验证与精化测试随演进退化成“永远通过的空壳”。
 *
 * 所有变异都在临时副本里执行，绝不污染工作区。
 * 用法：
 *   node scripts/check-mutations.mjs            # 默认运行快速 TLC 变异 + 真实 TS 代码精化变异
 *   node scripts/check-mutations.mjs --all      # 运行全部（含全部任意规模 Lean 证明变异）
 *   node scripts/check-mutations.mjs --code     # 仅运行真实 TS 代码精化变异
 *   node scripts/check-mutations.mjs --filter tunnel
 */
import { execFileSync } from "node:child_process";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const args = process.argv.slice(2);
const runAll = args.includes("--all") || args.includes("--lean");
const onlyCode = args.includes("--code");
const filterIdx = args.indexOf("--filter");
const filterText = filterIdx >= 0 ? (args[filterIdx + 1] ?? "") : "";

const QUINT_BIN = path.join(ROOT, "node_modules", ".bin", "quint");
if (!onlyCode && !fs.existsSync(QUINT_BIN)) {
  console.error(`找不到本地 quint 可执行文件：${QUINT_BIN}`);
  process.exit(1);
}

/**
 * @typedef {{
 *   readonly id: string;
 *   readonly description: string;
 *   readonly tier: "fast" | "code" | "lean";
 *   readonly file: string;
 *   readonly find: string;
 *   readonly replace: string;
 *   readonly expectedPattern: RegExp;
 *   readonly run: (ctx: { readonly tmpRoot: string; readonly tmpSpecs: string }) => {
 *     readonly bin: string;
 *     readonly argv: readonly string[];
 *     readonly cwd: string;
 *     readonly env?: NodeJS.ProcessEnv;
 *   };
 * }} MutationCase
 */

/** @param {(dir: string) => readonly string[]} argv */
const quintCmd = (argv) => (/** @type {{ tmpRoot: string; tmpSpecs: string }} */ ctx) => ({
  bin: QUINT_BIN,
  argv: argv(ctx.tmpSpecs),
  cwd: ctx.tmpRoot,
});

/** @param {readonly string[]} testFiles */
const nodeTestCmd = (testFiles) => (/** @type {{ tmpRoot: string }} */ ctx) => ({
  bin: process.execPath,
  argv: ["--no-warnings", "--test", ...testFiles.map((f) => path.join(ctx.tmpRoot, f))],
  cwd: ctx.tmpRoot,
  env: {
    ...process.env,
    // 代码变异只需较少量轨迹即可击中核心守卫，保持 PR CI 在分钟级完成。
    QUINT_TRACES: process.env.MUTATION_QUINT_TRACES ?? "150",
  },
});

/** @type {readonly MutationCase[]} */
const MUTATIONS = [
  // ------------------------------------------------------------------ 1. 快速规格变异（TLC）
  {
    id: "tunnel-s6-detached-res",
    description: "tunnel.qnt: 去掉 upgraded 守卫，允许 101 分离后向 res 写 HTTP 错误（复现 S6）",
    tier: "fast",
    file: "specs/tunnel.qnt",
    find: 'if (st.phase == "upgraded")',
    replace: "if (false)",
    expectedPattern: /violation|Invariant .* is violated/i,
    run: quintCmd((dir) => ["verify", path.join(dir, "tunnel.qnt"), "--backend", "tlc", "--init", "initExhaustive"]),
  },
  {
    id: "tunnel-idle-cuts-active",
    description: "tunnel.qnt: 允许有活跃流时仍武装 idleArmed，破坏 idleNeverCutsActiveStream",
    tier: "fast",
    file: "specs/tunnel.qnt",
    find: 'else if (s.tunnel == "ready" and activeStreamsOn(s, s.tunnelId) == Set())',
    replace: 'else if (s.tunnel == "ready")',
    expectedPattern: /violation|Invariant .* is violated/i,
    run: quintCmd((dir) => ["verify", path.join(dir, "tunnel.qnt"), "--backend", "tlc", "--init", "initExhaustive"]),
  },
  {
    id: "machines-floor-bypass",
    description: "machines.qnt: 去掉 floor 代次检查允许旧大脑重入",
    tier: "fast",
    file: "specs/machines.qnt",
    find: "t.epoch >= m.floor",
    replace: "true",
    expectedPattern: /violation|Invariant .* is violated/i,
    run: quintCmd((dir) => ["verify", path.join(dir, "machines.qnt"), "--backend", "tlc", "--init", "initExhaustive"]),
  },
  {
    id: "client-withdraw-attempted",
    description: "client.qnt: 去掉 attempted 检查允许已发出指令在本机撤回",
    tier: "fast",
    file: "specs/client.qnt",
    find: 'row.status == "queued" and not(row.attempted)',
    replace: 'row.status == "queued"',
    expectedPattern: /violation|Invariant .* is violated/i,
    run: quintCmd((dir) => ["verify", path.join(dir, "client.qnt"), "--backend", "tlc", "--init", "initExhaustive"]),
  },
  {
    id: "upgrade-draining-liveness",
    description: "upgrade.qnt: 禁止 ExitDrained 执行，验证 TLC 活性检查必捕获永久卡在 draining",
    tier: "fast",
    file: "specs/upgrade.qnt",
    find: 's.processes.get(p) == "draining",\n      not(isTurnInProgress(s)),',
    replace: 's.processes.get(p) == "draining",\n      false,',
    expectedPattern: /Temporal properties were violated|violation/i,
    run: quintCmd((dir) => [
      "verify",
      path.join(dir, "upgrade.qnt"),
      "--backend",
      "tlc",
      "--init",
      "initExhaustive",
      "--temporal",
      "drainingEventuallyExits",
    ]),
  },
  {
    id: "identity-expected-account",
    description: "identity.qnt: 去掉无人值守 expectedAccount 核对，确认 TLC 捕获未授权激活",
    tier: "fast",
    file: "specs/identity.qnt",
    find: "e.expectedAccount == 0 or e.approvedBy == e.expectedAccount,",
    replace: "true,",
    expectedPattern: /violation|Invariant .* is violated/i,
    run: quintCmd((dir) => ["verify", path.join(dir, "identity.qnt"), "--backend", "tlc", "--init", "initExhaustive"]),
  },
  {
    id: "cells-reconfirm-withdraw",
    description: "cells.qnt: 允许撤回带 reconfirm 标记的行，确认 TLC 捕获 withdrawnStaysWithdrawn 违规",
    tier: "fast",
    file: "specs/cells.qnt",
    find: 'row.status == "pending" and not(row.reconfirm)',
    replace: 'row.status == "pending"',
    expectedPattern: /violation|Invariant .* is violated/i,
    run: quintCmd((dir) => ["verify", path.join(dir, "cells.qnt"), "--backend", "tlc", "--init", "initExhaustive"]),
  },
  {
    id: "e2e-composition-unbound-exec",
    description: "e2e_composition.qnt: 去掉未绑定机器拒绝守卫，确认 TLC 捕获 e2eNoExecutionWhenUnbound",
    tier: "fast",
    file: "specs/e2e_composition.qnt",
    find: "} else if (not(s.machineBound)) {",
    replace: "} else if (false) {",
    expectedPattern: /violation|Invariant .* is violated/i,
    run: quintCmd((dir) => [
      "verify",
      path.join(dir, "e2e_composition.qnt"),
      "--backend",
      "tlc",
      "--init",
      "initExhaustive",
    ]),
  },

  // ------------------------------------------------------------------ 2. 真实 TS 代码精化变异（test:model 必挂）
  {
    id: "code-mailbox-ttl-guard",
    description: "mailboxDispatcher.ts: 去掉网关侧 TTL 过期标记，确认 test/model/mailbox.test.ts 必报错",
    tier: "code",
    file: "apps/agent-gateway/mailboxDispatcher.ts",
    find: "ttlExpiredAtGateway: offlineAllowed && entry.commandExpiresAtMs < dispatchNowMs,",
    replace: "ttlExpiredAtGateway: false,",
    expectedPattern: /AssertionError|not ok|Mismatch|diff|failed/i,
    run: nodeTestCmd(["test/model/mailbox.test.ts"]),
  },
  {
    id: "code-outbox-withdraw-attempted",
    description: "outbox.ts: 去掉已发出指令的本地撤回拦截守卫，确认 test/model/client.test.ts 必报错",
    tier: "code",
    file: "packages/gateway-client-runtime/outbox.ts",
    find: "if (entry.attempted && entry.rejection === null) {",
    replace: "if (false && entry.attempted && entry.rejection === null) {",
    expectedPattern: /AssertionError|not ok|Mismatch|diff|failed/i,
    run: nodeTestCmd(["test/model/client.test.ts"]),
  },
  {
    id: "code-tunnel-s6-detached-res",
    description: "tunnelRelay.ts: 去掉 101 upgraded 守卫，确认 test/model/tunnel.test.ts 必拦截 S6 回归",
    tier: "code",
    file: "apps/agent-gateway/tunnelRelay.ts",
    find: "if (upgraded) {",
    replace: "if (false && upgraded) {",
    expectedPattern: /AssertionError|not ok|Mismatch|diff|failed/i,
    run: nodeTestCmd(["test/model/tunnel.test.ts"]),
  },
  {
    id: "code-tunnel-reap-reuse-guard",
    description: "tunnel-forward/index.ts: 去掉 reap 中 idleUntilMs === null 检查，确认新流复用时不会被误回收",
    tier: "code",
    file: "packages/tunnel-forward/index.ts",
    find: "if (this.ready !== tunnel || tunnel.idleUntilMs === null) {",
    replace: "if (this.ready !== tunnel) {",
    expectedPattern: /AssertionError|not ok|Mismatch|diff|failed/i,
    run: nodeTestCmd(["test/tunnel-forward.test.ts"]),
  },
  {
    id: "code-recovery-branched-dr",
    description: "host kernel/mailbox.ts: 去掉跨 DR 时间线降级守卫，确认 recovery 重放与分支回归测试必报错",
    tier: "code",
    file: "packages/agent-host-runtime/kernel/mailbox.ts",
    find: "existing.receipt_status === \"expired_closed\" && hasLogGenerationGap",
    replace: "false",
    expectedPattern: /AssertionError|not ok|Mismatch|diff|failed/i,
    run: nodeTestCmd(["test/recovery-branched-dr.test.ts", "test/model/recovery.test.ts"]),
  },
  {
    id: "code-machines-floor-bypass",
    description: "brainSessions.ts: 去掉 authorityEpoch >= floor 代次围栏，确认 test/model/machines.test.ts 必报错",
    tier: "code",
    file: "apps/machine-connector/brainSessions.ts",
    find: "if (brain.authorityEpoch < permission.floor) {",
    replace: "if (false && brain.authorityEpoch < permission.floor) {",
    expectedPattern: /AssertionError|not ok|Mismatch|diff|failed/i,
    run: nodeTestCmd(["test/model/machines.test.ts"]),
  },
  {
    id: "code-identity-supersede-old-key",
    description: "agentRegistry.ts: 换新密钥时不把旧密钥标为 superseded，确认 test/model/identity.test.ts 必报错",
    tier: "code",
    file: "apps/agent-gateway/agentRegistry.ts",
    find: 'if (previous !== null) this.endCredential(previous, "superseded", nowMs);',
    replace: 'if (false && previous !== null) this.endCredential(previous, "superseded", nowMs);',
    expectedPattern: /AssertionError|not ok|Mismatch|diff|failed/i,
    run: nodeTestCmd(["test/model/identity.test.ts"]),
  },
  {
    id: "code-deletion-clear-packs",
    description: "sessionStore.ts: 永久结束会话时不清空 packs 清单，确认 test/model/deletion.test.ts 必报错",
    tier: "code",
    file: "apps/cloudfs-metadata/sessionStore.ts",
    find: 'this.db.prepare("DELETE FROM packs WHERE session = ?").run(session);',
    replace: '// mutated: skip clearing packs on session end',
    expectedPattern: /AssertionError|not ok|Mismatch|diff|failed/i,
    run: nodeTestCmd(["test/model/deletion.test.ts"]),
  },
  {
    id: "code-e2e-network-dr-guard",
    description:
      "host kernel/mailbox.ts: 去掉 turn.submit 跨 DR eventLogId 降级守卫，确认真实 HTTP/WSS 网络栈精化重放必拦截",
    tier: "code",
    file: "packages/agent-host-runtime/kernel/mailbox.ts",
    find: "input.submittedEventLogId !== null && input.submittedEventLogId !== currentLogId;",
    replace: "false;",
    expectedPattern: /AssertionError|not ok|Mismatch|diff|failed/i,
    run: nodeTestCmd(["test/model/e2e-network-refinement.test.ts"]),
  },

  // ------------------------------------------------------------------ 3. 任意规模 Lean/Veil 证明变异（夜间 --all）
  {
    id: "tunnel-lean-s6",
    description: "tunnel.lean: 破坏 101 守卫确认任意规模 Lean 证明必报错",
    tier: "lean",
    file: "specs/tunnel.qnt",
    find: 'if (st.phase == "upgraded")',
    replace: "if (false)",
    expectedPattern: /is not proved|are not proved/i,
    run: quintCmd((dir) => [
      "verify",
      path.join(dir, "tunnel.qnt"),
      "--main",
      "tunnelProtocol",
      "--backend",
      "veil",
      "--proofs",
      path.join(dir, "proofs", "tunnel.lean"),
    ]),
  },
  {
    id: "machines-lean-floor",
    description: "machines.lean: 去掉 floor 检查确认任意规模 Lean 证明必报错",
    tier: "lean",
    file: "specs/machines.qnt",
    find: "t.epoch >= m.floor",
    replace: "true",
    expectedPattern: /is not proved|are not proved/i,
    run: quintCmd((dir) => [
      "verify",
      path.join(dir, "machines.qnt"),
      "--main",
      "machinesProtocol",
      "--backend",
      "veil",
      "--proofs",
      path.join(dir, "proofs", "machines.lean"),
    ]),
  },
  {
    id: "launch-lean-propagation",
    description: "launch.lean: 去掉 PROPAGATION 检查确认任意规模 Lean 证明必报错",
    tier: "lean",
    file: "specs/launch.qnt",
    find: "instance.checked < PROPAGATION",
    replace: "true",
    expectedPattern: /is not proved|are not proved/i,
    run: quintCmd((dir) => [
      "verify",
      path.join(dir, "launch.qnt"),
      "--main",
      "launchProtocol",
      "--backend",
      "veil",
      "--proofs",
      path.join(dir, "proofs", "launch.lean"),
    ]),
  },
  {
    id: "client-lean-withdraw",
    description: "client.lean: 去掉 attempted 检查确认任意规模 Lean 证明必报错",
    tier: "lean",
    file: "specs/client.qnt",
    find: 'row.status == "queued" and not(row.attempted)',
    replace: 'row.status == "queued"',
    expectedPattern: /is not proved|are not proved/i,
    run: quintCmd((dir) => [
      "verify",
      path.join(dir, "client.qnt"),
      "--main",
      "clientProtocol",
      "--backend",
      "veil",
      "--proofs",
      path.join(dir, "proofs", "client.lean"),
    ]),
  },
  {
    id: "recovery-lean-branched-dr",
    description: "recovery.lean: 去掉跨 DR 时间线降级检查确认任意规模 Lean 证明必报错",
    tier: "lean",
    file: "specs/recovery.qnt",
    find: 'if (s.rows.get(c).dispatched == host.log) "expired" else "indeterminate"',
    replace: '"expired"',
    expectedPattern: /is not proved|are not proved/i,
    run: quintCmd((dir) => [
      "verify",
      path.join(dir, "recovery.qnt"),
      "--main",
      "recoveryProtocol",
      "--backend",
      "veil",
      "--proofs",
      path.join(dir, "proofs", "recovery.lean"),
    ]),
  },
  {
    id: "upgrade-lean-exit-draining",
    description: "upgrade.lean: 去掉 ExitDrained 活跃任务守卫确认任意规模 Lean 证明必报错",
    tier: "lean",
    file: "specs/upgrade.qnt",
    find: "not(isTurnInProgress(s)),",
    replace: "true,",
    expectedPattern: /is not proved|are not proved/i,
    run: quintCmd((dir) => [
      "verify",
      path.join(dir, "upgrade.qnt"),
      "--main",
      "upgradeProtocol",
      "--backend",
      "veil",
      "--proofs",
      path.join(dir, "proofs", "upgrade.lean"),
    ]),
  },
  {
    id: "wake-lean-report-before-reply",
    description: "wake.lean: 去掉 HostHandles 应答前的忙闲上报确认任意规模 Lean 证明必报错",
    tier: "lean",
    file: "specs/wake.qnt",
    find: "val reported = report(done)",
    replace: "val reported = done",
    expectedPattern: /is not proved|are not proved/i,
    run: quintCmd((dir) => [
      "verify",
      path.join(dir, "wake.qnt"),
      "--main",
      "wakeProtocol",
      "--backend",
      "veil",
      "--proofs",
      path.join(dir, "proofs", "wake.lean"),
    ]),
  },
  {
    id: "orchestrator-lean-grant-fence",
    description: "orchestrator.lean: 去掉前代可能仍在运行检查确认任意规模 Lean 证明必报错",
    tier: "lean",
    file: "specs/orchestrator.qnt",
    find: "val mayRun = previousMayRun(s, l)",
    replace: "val mayRun = false",
    expectedPattern: /is not proved|are not proved/i,
    run: quintCmd((dir) => [
      "verify",
      path.join(dir, "orchestrator.qnt"),
      "--main",
      "orchestratorProtocol",
      "--backend",
      "veil",
      "--proofs",
      path.join(dir, "proofs", "orchestrator.lean"),
    ]),
  },
  {
    id: "mailbox-lean-serial-promote",
    description: "mailbox.lean: 去掉同会话阻塞检查允许并发晋升确认任意规模 Lean 证明必报错",
    tier: "lean",
    file: "specs/mailbox.qnt",
    find: "if (isBlocked(s, conv) or queued.length() == 0) s else spawn(s, queued.head())",
    replace: "if (queued.length() == 0) s else spawn(s, queued.head())",
    expectedPattern: /is not proved|are not proved/i,
    run: quintCmd((dir) => [
      "verify",
      path.join(dir, "mailbox.qnt"),
      "--main",
      "mailboxProtocol",
      "--backend",
      "veil",
      "--proofs",
      path.join(dir, "proofs", "mailbox.lean"),
    ]),
  },
  {
    id: "identity-lean-expected-account",
    description: "identity.lean: 去掉无人值守 expectedAccount 检查确认任意规模 Lean 证明必报错",
    tier: "lean",
    file: "specs/identity.qnt",
    find: "e.expectedAccount == 0 or e.approvedBy == e.expectedAccount,",
    replace: "true,",
    expectedPattern: /is not proved|are not proved/i,
    run: quintCmd((dir) => [
      "verify",
      path.join(dir, "identity.qnt"),
      "--main",
      "identityProtocol",
      "--backend",
      "veil",
      "--proofs",
      path.join(dir, "proofs", "identity.lean"),
    ]),
  },
  {
    id: "cells-lean-reconfirm-withdraw",
    description: "cells.lean: 允许撤回带 reconfirm 标记的行确认任意规模 Lean 证明必报错",
    tier: "lean",
    file: "specs/cells.qnt",
    find: 'row.status == "pending" and not(row.reconfirm)',
    replace: 'row.status == "pending"',
    expectedPattern: /is not proved|are not proved/i,
    run: quintCmd((dir) => [
      "verify",
      path.join(dir, "cells.qnt"),
      "--main",
      "cellsProtocol",
      "--backend",
      "veil",
      "--proofs",
      path.join(dir, "proofs", "cells.lean"),
    ]),
  },
  {
    id: "e2e-composition-lean-unbound",
    description: "e2e_composition.lean: 去掉未绑定机器检查确认任意规模 Lean 证明必报错",
    tier: "lean",
    file: "specs/e2e_composition.qnt",
    find: "} else if (not(s.machineBound)) {",
    replace: "} else if (false) {",
    expectedPattern: /is not proved|are not proved/i,
    run: quintCmd((dir) => [
      "verify",
      path.join(dir, "e2e_composition.qnt"),
      "--main",
      "e2eCompositionProtocol",
      "--backend",
      "veil",
      "--proofs",
      path.join(dir, "proofs", "e2e_composition.lean"),
    ]),
  },
];

const selected = MUTATIONS.filter((item) => {
  if (onlyCode && item.tier !== "code") return false;
  if (!runAll && item.tier === "lean") return false;
  if (filterText && !item.id.includes(filterText) && !item.description.includes(filterText)) return false;
  return true;
});

if (selected.length === 0) {
  console.error("没有匹配到任何变异用例");
  process.exit(1);
}

/**
 * 为代码变异构造隔离工作区副本：
 * - 第三方依赖直接符号链接到源仓库 `node_modules/*`（零拷贝）；
 * - `@starlink/*` 工作区包改为指向临时副本内的 `packages/*` 与 `apps/*`，确保改动真实生效且绝不污染原仓库。
 * @param {string} tmpRoot
 */
function stageCodeWorkspace(tmpRoot) {
  for (const dir of ["packages", "apps", "test"]) {
    fs.cpSync(path.join(ROOT, dir), path.join(tmpRoot, dir), { recursive: true });
  }
  for (const file of ["package.json", "tsconfig.json"]) {
    if (fs.existsSync(path.join(ROOT, file))) {
      fs.copyFileSync(path.join(ROOT, file), path.join(tmpRoot, file));
    }
  }
  const srcNm = path.join(ROOT, "node_modules");
  const dstNm = path.join(tmpRoot, "node_modules");
  fs.mkdirSync(dstNm, { recursive: true });
  for (const entry of fs.readdirSync(srcNm)) {
    if (entry === "@starlink") continue;
    fs.symlinkSync(path.join(srcNm, entry), path.join(dstNm, entry));
  }
  const srcStarlink = path.join(srcNm, "@starlink");
  const dstStarlink = path.join(dstNm, "@starlink");
  fs.mkdirSync(dstStarlink, { recursive: true });
  for (const pkg of fs.readdirSync(srcStarlink)) {
    const linkTarget = fs.readlinkSync(path.join(srcStarlink, pkg));
    fs.symlinkSync(linkTarget, path.join(dstStarlink, pkg));
  }
}

const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-mutations-"));
const tmpSpecs = path.join(tmpRoot, "specs");
fs.cpSync(path.join(ROOT, "specs"), tmpSpecs, { recursive: true });

const needsCodeWorkspace = selected.some((item) => item.tier === "code");
if (needsCodeWorkspace) {
  stageCodeWorkspace(tmpRoot);
}

let passed = 0;
try {
  for (const item of selected) {
    const targetPath = path.join(tmpRoot, item.file);
    const original = fs.readFileSync(targetPath, "utf8");
    if (!original.includes(item.find)) {
      throw new Error(`变异定位失败 [${item.id}]: 在 ${item.file} 中找不到片段 ${JSON.stringify(item.find)}`);
    }
    const mutated = original.replace(item.find, item.replace);
    fs.writeFileSync(targetPath, mutated, "utf8");
    const started = Date.now();
    try {
      const cmd = item.run({ tmpRoot, tmpSpecs });
      let output = "";
      let rejected = false;
      try {
        execFileSync(cmd.bin, [...cmd.argv], {
          cwd: cmd.cwd,
          env: cmd.env ?? process.env,
          encoding: "utf8",
          stdio: ["ignore", "pipe", "pipe"],
        });
      } catch (err) {
        rejected = true;
        const e = /** @type {{ stdout?: string; stderr?: string; message?: string }} */ (err);
        output = `${e.stdout ?? ""}\n${e.stderr ?? ""}\n${e.message ?? ""}`;
      }
      if (!rejected) {
        throw new Error(`防空壳检查失败 [${item.id}]: 守卫被破坏后验证竟然通过了！(${item.description})`);
      }
      if (!item.expectedPattern.test(output)) {
        throw new Error(
          `防空壳检查异常 [${item.id}]: 进程虽退出非零，但并非预期的协议违规/证明失败（防止命令缺失或语法错误误报）：\n${output.slice(0, 1000)}`,
        );
      }
      passed += 1;
      console.log(`✓ [${item.id}] 变异被真实拦截 (${Date.now() - started}ms) — ${item.description}`);
    } finally {
      fs.writeFileSync(targetPath, original, "utf8");
    }
  }
  console.log(`\n全部 ${passed}/${selected.length} 项变异均触发了真实的协议违规/证明失败，验证非空壳。`);
} finally {
  fs.rmSync(tmpRoot, { recursive: true, force: true });
}
