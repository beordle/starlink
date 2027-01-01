/**
 * 全 mock 整链路（规范 §11.6）：生产代码原样运行，虚拟时间，随机故障。
 *
 * 任何时刻都须成立：一条命令至多执行一次；一台 Agent 至多有一个大脑能产生副作用，机器上也至多有
 * 一个执行进程；没有解绑的 Agent 的数据不会被删除，解绑的不会提前删除。
 * 故障恢复之后：每个任务都在手机上有结局，没有故障碰到的任务都执行成功。
 */
import { test } from "node:test";

import * as fc from "fast-check";

import { checkProperty } from "./support/propertyCheck.ts";
import { runScenario, scenario } from "./support/simulationScenario.ts";

test("随机断线、分区、崩溃与断电之后，任务都有结局，命令至多执行一次", async () => {
  await checkProperty(fc.asyncProperty(scenario, (it) => runScenario(it)), 10);
});
