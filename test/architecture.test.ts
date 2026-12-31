/**
 * 包边界门禁：依赖方向由各包的 `package.json` 声明，源码不得绕过它。
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as path from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

interface WorkspacePackage {
  readonly dir: string;
  readonly name: string;
  readonly declared: ReadonlySet<string>;
}

const readPackages = (group: "packages" | "apps"): WorkspacePackage[] =>
  fs.readdirSync(path.join(ROOT, group)).map((entry) => {
    const dir = path.join(ROOT, group, entry);
    const manifest = JSON.parse(fs.readFileSync(path.join(dir, "package.json"), "utf8")) as {
      name: string;
      dependencies?: Record<string, string>;
      devDependencies?: Record<string, string>;
    };
    return {
      dir,
      name: manifest.name,
      declared: new Set(
        Object.keys({ ...manifest.dependencies, ...manifest.devDependencies }),
      ),
    };
  });

const libraries = readPackages("packages");
const apps = readPackages("apps");

const sourceFiles = (dir: string): string[] =>
  fs
    .readdirSync(dir, { recursive: true, encoding: "utf8" })
    .filter((f) => f.endsWith(".ts") && !f.includes("node_modules"))
    .map((f) => path.join(dir, f));

const importsOf = (file: string): string[] =>
  [...fs.readFileSync(file, "utf8").matchAll(/^(?:import|export|\})[^"'\n]*?\bfrom\s+["']([^"']+)["']/gm)].map(
    (m) => m[1]!,
  );

test("每个包只导入自己声明的依赖，且不用相对路径越过包边界", () => {
  for (const pkg of [...libraries, ...apps]) {
    for (const file of sourceFiles(pkg.dir)) {
      for (const spec of importsOf(file)) {
        const where = `${path.relative(ROOT, file)} 导入 '${spec}'`;
        if (spec.startsWith(".")) {
          const target = path.resolve(path.dirname(file), spec);
          assert.ok(target.startsWith(pkg.dir + path.sep), `${where}：越过了包边界`);
        } else if (!spec.startsWith("node:")) {
          const parts = spec.split("/");
          const name = spec.startsWith("@") ? parts.slice(0, 2).join("/") : parts[0]!;
          assert.ok(pkg.declared.has(name), `${where}：未在 package.json 声明`);
        }
      }
    }
  }
});

test("库不依赖应用，契约包没有任何依赖", () => {
  const appNames = apps.map((app) => app.name);
  for (const lib of libraries) {
    for (const app of appNames) {
      assert.ok(!lib.declared.has(app), `${lib.name} 不得依赖应用 ${app}`);
    }
  }
  const contracts = libraries.find((lib) => lib.name === "@starlink/gateway-contracts");
  assert.ok(contracts);
  assert.equal(contracts.declared.size, 0);
});
