#!/usr/bin/env -S node --no-warnings
/**
 * 不需要任何账号或服务器，走一遍整套系统并讲出经过：`npm run mock -- [--seed 7]`。
 * 其中第二个任务执行时，大脑所在的节点断电。
 */
import { parseArgs } from "node:util";

import { startSimulation, type TaskRef } from "./index.ts";

const { values } = parseArgs({ options: { seed: { type: "string", default: "1" } } });
const MINUTE = 60_000;

let elapsed = (): number => 0;
const say = (text: string): void => {
  const seconds = Math.floor(elapsed() / 1_000);
  const clock = [seconds / 60, seconds % 60].map((n) => String(Math.floor(n)).padStart(2, "0")).join(":");
  process.stdout.write(`${clock}  ${text}\n`);
};

let lastNotice = "";
const world = await startSimulation({
  seed: Number(values.seed),
  nodes: ["node-1", "node-2"],
  idleMs: 2 * MINUTE,
  dataRetentionMs: 20 * MINUTE,
  onNotice: ({ from, code }) => {
    const notice = `    ${from.slice(0, 14)}：${code}`;
    if (notice !== lastNotice) say(notice); // 反复重试的只说一次。
    lastNotice = notice;
  },
});
const { time } = world;
const startedAtMs = time.nowMs;
elapsed = () => time.nowMs - startedAtMs;
const reply = (task: TaskRef) =>
  time.until("手机看到结果", () => {
    const payload = world.replyOnPhone(task);
    if (payload?.kind !== "assistant_message" || ["queued", "starting", "running"].includes(payload.status)) return null;
    return `${payload.status}「${payload.textPreview}」`;
  });
const asleep = () => time.until("大脑休眠", () => world.vmia.running().length === 0);

const { machineId } = await world.addMachine("laptop");
say("电脑配对并上线");
const agent = await world.createAgent();
await world.bind(agent, machineId);
say("新建云端 Agent，绑定这台电脑；大脑还没有运行");

const first = world.submit(agent, "2000 第一个任务的输出");
say(`手机看到：${await reply(first)}`);
await asleep();
say("空闲两分钟，大脑休眠");

const second = world.submit(agent, "60000 第二个任务的输出");
await time.until("第二个任务开始执行", () => world.executions.length === 2);
const { node } = world.vmia.running()[0]!;
say(`第二个任务在电脑上执行，此时 ${node} 断电`);
void world.inject({ kind: "power_off", node, forMs: 5 * MINUTE });
say(`手机看到：${await reply(second)}；命令在电脑上执行过 ${world.executions.length - 1} 次，没有自动重跑`);

const third = world.submit(agent, "1000 第三个任务的输出");
say(`手机看到：${await reply(third)}`);
await world.removeAgent(agent);
say("解绑 Agent");
await time.until("数据删除", () => world.objects.size === 0, 30 * MINUTE);
say("期限已满，大脑的数据全部删除");
await world.close();
