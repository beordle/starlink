/**
 * fast-check 的统一入口。
 *
 * 默认使用固定种子：同一份代码在本地和 CI 得到同样的结果，合并门禁不会随机变红。
 * 探索新的交错由定时任务负责（`.github/workflows/property-explore.yml`），它设 `FC_SEED=random` 并放大次数。
 * 失败信息里有 `seed` 与 `path`，用 `FC_SEED=<seed> FC_PATH=<path>` 加 `--test-name-pattern` 即可单独重放。
 */
import * as fc from "fast-check";

const DEFAULT_SEED = 20261231;

const intFromEnv = (name: string): number | undefined => {
  const raw = process.env[name];
  if (raw === undefined || raw === "") return undefined;
  const value = Number(raw);
  if (!Number.isInteger(value)) throw new Error(`${name} 必须是整数，实际为 '${raw}'`);
  return value;
};

const seedFromEnv = (): { readonly seed?: number } =>
  process.env.FC_SEED === "random" ? {} : { seed: intFromEnv("FC_SEED") ?? DEFAULT_SEED };

/** `numRuns` 是门禁下的次数；`FC_RUNS_FACTOR` 按倍数放大，保留各属性之间的比例。 */
export const checkProperty = <Ts>(property: fc.Property<Ts>, numRuns: number): Promise<void> =>
  fc.assert(property, {
    numRuns: numRuns * (intFromEnv("FC_RUNS_FACTOR") ?? 1),
    // 把断言信息直接写进报告：Node 的测试报告器不展开 `cause`。
    noDefaultPlugins: true,
    plugins: [fc.defaultReporter({ includeErrorInReport: true })],
    ...seedFromEnv(),
    ...(process.env.FC_PATH ? { path: process.env.FC_PATH, endOnFailure: true } : {}),
  });
