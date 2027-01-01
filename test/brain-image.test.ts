/**
 * 大脑镜像里的宿主机是打包后的单个文件（规范 §6.7）：确认打包没有漏掉或弄坏启动时要加载的代码。
 */
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { test } from "node:test";

test("打包后的宿主机离开仓库也能加载，并走到读取本机身份这一步", (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "brain-image-"));
  t.after(() => fs.rmSync(dir, { recursive: true }));
  const bundle = path.join(dir, "host.mjs");
  const built = spawnSync(
    "npm",
    ["run", "--silent", "-w", "@starlink/vmia-node", "bundle:host", "--", bundle],
    { cwd: path.resolve(import.meta.dirname, ".."), encoding: "utf8" },
  );
  assert.equal(built.status, 0, built.stderr);

  const args = ["--gateway", "http://127.0.0.1:1", "--db", path.join(dir, "host.sqlite"), "--workspace", dir];
  const run = (entry: string) =>
    spawnSync(process.execPath, ["--no-warnings", entry, ...args], { cwd: dir, encoding: "utf8" });
  const bundled = run(bundle);
  assert.notEqual(bundled.status, 0);
  assert.match(bundled.stderr, /HOST_NOT_ENROLLED|not enrolled/i);
});
