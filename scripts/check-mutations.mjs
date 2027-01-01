#!/usr/bin/env node
/**
 * 防空壳变异门禁（Mutation Gate）：
 * 把关键协议模型与真实实现里的核心守卫逐一改坏，确认 Lean 证明、TLC 活性检查或真实代码重放必定报错，
 * 防止形式化验证与测试随演进退化成“永远通过的空壳”。
 *
 * 所有变异都在临时副本里执行，绝不污染工作区。
 * 用法：
 *   node scripts/check-mutations.mjs            # 默认运行快速 TLC + 1 个 Lean 抽样
 *   node scripts/check-mutations.mjs --all      # 运行全部（含全部 Lean 证明变异）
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
const filterIdx = args.indexOf("--filter");
const filterText = filterIdx >= 0 ? (args[filterIdx + 1] ?? "") : "";

const QUINT_BIN = path.join(ROOT, "node_modules", ".bin", "quint");
if (!fs.existsSync(QUINT_BIN)) {
  console.error(`找不到本地 quint 可执行文件：${QUINT_BIN}`);
  process.exit(1);
}

/**
 * @typedef {{
 *   readonly id: string;
 *   readonly description: string;
 *   readonly tier: "fast" | "lean";
 *   readonly file: string;
 *   readonly find: string;
 *   readonly replace: string;
 *   readonly expectedPattern: RegExp;
 *   readonly command: (tmpSpecsDir: string) => readonly string[];
 * }} MutationCase
 */

/** @type {readonly MutationCase[]} */
const MUTATIONS = [
  {
    id: "tunnel-s6-detached-res",
    description: "tunnel.qnt: 去掉 upgraded 守卫，允许 101 分离后向 res 写 HTTP 错误（复现 S6）",
    tier: "fast",
    file: "tunnel.qnt",
    find: 'if (st.phase == "upgraded")',
    replace: "if (false)",
    expectedPattern: /violation|Invariant .* is violated/i,
    command: (dir) => ["verify", path.join(dir, "tunnel.qnt"), "--backend", "tlc", "--init", "initExhaustive"],
  },
  {
    id: "tunnel-idle-cuts-active",
    description: "tunnel.qnt: 允许有活跃流时仍武装 idleArmed，破坏 idleNeverCutsActiveStream",
    tier: "fast",
    file: "tunnel.qnt",
    find: 'else if (s.tunnel == "ready" and activeStreamsOn(s, s.tunnelId) == Set())',
    replace: 'else if (s.tunnel == "ready")',
    expectedPattern: /violation|Invariant .* is violated/i,
    command: (dir) => ["verify", path.join(dir, "tunnel.qnt"), "--backend", "tlc", "--init", "initExhaustive"],
  },
  {
    id: "machines-floor-bypass",
    description: "machines.qnt: 去掉 floor 代次检查允许旧大脑重入",
    tier: "fast",
    file: "machines.qnt",
    find: "t.epoch >= m.floor",
    replace: "true",
    expectedPattern: /violation|Invariant .* is violated/i,
    command: (dir) => ["verify", path.join(dir, "machines.qnt"), "--backend", "tlc", "--init", "initExhaustive"],
  },
  {
    id: "client-withdraw-attempted",
    description: "client.qnt: 去掉 attempted 检查允许已发出指令在本机撤回",
    tier: "fast",
    file: "client.qnt",
    find: 'row.status == "queued" and not(row.attempted)',
    replace: 'row.status == "queued"',
    expectedPattern: /violation|Invariant .* is violated/i,
    command: (dir) => ["verify", path.join(dir, "client.qnt"), "--backend", "tlc", "--init", "initExhaustive"],
  },
  {
    id: "upgrade-draining-liveness",
    description: "upgrade.qnt: 禁止 ExitDrained 执行，验证 TLC 活性检查必捕获永久卡在 draining",
    tier: "fast",
    file: "upgrade.qnt",
    find: 's.processes.get(p) == "draining",\n      not(isTurnInProgress(s)),',
    replace: 's.processes.get(p) == "draining",\n      false,',
    expectedPattern: /Temporal properties were violated|violation/i,
    command: (dir) => [
      "verify",
      path.join(dir, "upgrade.qnt"),
      "--backend",
      "tlc",
      "--init",
      "initExhaustive",
      "--temporal",
      "drainingEventuallyExits",
    ],
  },
  {
    id: "tunnel-lean-s6",
    description: "tunnel.lean: 破坏 101 守卫确认任意规模 Lean 证明必报错",
    tier: "lean",
    file: "tunnel.qnt",
    find: 'if (st.phase == "upgraded")',
    replace: "if (false)",
    expectedPattern: /is not proved|are not proved/i,
    command: (dir) => [
      "verify",
      path.join(dir, "tunnel.qnt"),
      "--main",
      "tunnelProtocol",
      "--backend",
      "veil",
      "--proofs",
      path.join(dir, "proofs", "tunnel.lean"),
    ],
  },
  {
    id: "machines-lean-floor",
    description: "machines.lean: 去掉 floor 检查确认任意规模 Lean 证明必报错",
    tier: "lean",
    file: "machines.qnt",
    find: "t.epoch >= m.floor",
    replace: "true",
    expectedPattern: /is not proved|are not proved/i,
    command: (dir) => [
      "verify",
      path.join(dir, "machines.qnt"),
      "--main",
      "machinesProtocol",
      "--backend",
      "veil",
      "--proofs",
      path.join(dir, "proofs", "machines.lean"),
    ],
  },
  {
    id: "launch-lean-propagation",
    description: "launch.lean: 去掉 PROPAGATION 检查确认任意规模 Lean 证明必报错",
    tier: "lean",
    file: "launch.qnt",
    find: "instance.checked < PROPAGATION",
    replace: "true",
    expectedPattern: /is not proved|are not proved/i,
    command: (dir) => [
      "verify",
      path.join(dir, "launch.qnt"),
      "--main",
      "launchProtocol",
      "--backend",
      "veil",
      "--proofs",
      path.join(dir, "proofs", "launch.lean"),
    ],
  },
  {
    id: "client-lean-withdraw",
    description: "client.lean: 去掉 attempted 检查确认任意规模 Lean 证明必报错",
    tier: "lean",
    file: "client.qnt",
    find: 'row.status == "queued" and not(row.attempted)',
    replace: 'row.status == "queued"',
    expectedPattern: /is not proved|are not proved/i,
    command: (dir) => [
      "verify",
      path.join(dir, "client.qnt"),
      "--main",
      "clientProtocol",
      "--backend",
      "veil",
      "--proofs",
      path.join(dir, "proofs", "client.lean"),
    ],
  },
];

const selected = MUTATIONS.filter((item) => {
  if (!runAll && item.tier === "lean") return false;
  if (filterText && !item.id.includes(filterText) && !item.description.includes(filterText)) return false;
  return true;
});

if (selected.length === 0) {
  console.error("没有匹配到任何变异用例");
  process.exit(1);
}

const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-mutations-"));
const tmpSpecs = path.join(tmpRoot, "specs");
fs.cpSync(path.join(ROOT, "specs"), tmpSpecs, { recursive: true });

let passed = 0;
try {
  for (const item of selected) {
    const targetPath = path.join(tmpSpecs, item.file);
    const original = fs.readFileSync(targetPath, "utf8");
    if (!original.includes(item.find)) {
      throw new Error(`变异定位失败 [${item.id}]: 在 ${item.file} 中找不到片段 ${JSON.stringify(item.find)}`);
    }
    const mutated = original.replace(item.find, item.replace);
    fs.writeFileSync(targetPath, mutated, "utf8");
    const started = Date.now();
    try {
      const cmdArgs = item.command(tmpSpecs);
      let output = "";
      let rejected = false;
      try {
        execFileSync(QUINT_BIN, [...cmdArgs], {
          cwd: tmpRoot,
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
