/**
 * 用 `specs/orchestrator.qnt` 生成操作序列，在真实的启动表与节点同步逻辑上重放。
 * cgroup 与大脑用内存里的替身；消息何时送达、谁在何时重启由模型决定。
 */
import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";

import { LaunchStore } from "@starlink/agent-orchestrator/launchStore";
import type { BrainReport, DesiredBrain } from "@starlink/gateway-contracts";
import { BrainReconciler, type BrainRunner } from "@starlink/vmia-node";

import { mapValues, replayModel } from "./support.ts";

const AGENT = "ag";
const NODES = ["n1", "n2"];
const LAUNCHES = [1, 2, 3, 4, 5, 6];
const DAY_MS = 24 * 60 * 60_000;

interface SpecState {
  readonly known: boolean;
  readonly launches: ReadonlyMap<
    bigint,
    { readonly state: string; readonly node: string; readonly proof: string; readonly grant: string }
  >;
  readonly nodes: ReadonlyMap<
    string,
    { readonly cgroups: ReadonlyMap<bigint, string>; readonly gone: ReadonlySet<bigint> }
  >;
}

const viewOfSpec = (s: SpecState) => ({
  launches: mapValues([...s.launches].map(([id, launch]) => [String(id), launch] as const), (it) => ({ ...it })),
  nodes: mapValues(s.nodes, ({ cgroups, gone }) => ({
    cgroups: mapValues([...cgroups].map(([id, cgroup]) => [String(id), cgroup] as const), (it) => it),
    gone: [...gone].map(String).sort(),
  })),
});

type Cgroup = "starting" | "granted" | "up" | "empty";

/** 一个节点：真实的同步逻辑，替身的 cgroup。 */
class Node {
  readonly cgroups = new Map<string, Cgroup>();
  term = 0;
  report: Report | null = null;
  stray: Report | null = null;
  desired: readonly DesiredBrain[] | null = null;
  reconciler = this.freshReconciler();

  private freshReconciler(): BrainReconciler {
    const runner: BrainRunner = {
      list: () =>
        [...this.cgroups].map(([launchId, cgroup]) => ({
          launchId,
          state: cgroup === "empty" ? "exited" : "running",
        })),
      start: async ({ launchId }) => {
        assert.ok(!this.cgroups.has(launchId), "同一次启动不能运行两遍");
        this.cgroups.set(launchId, "starting");
      },
      stop: async (launchId) => {
        if (this.cgroups.get(launchId) !== "up") throw new Error("still starting");
        this.cgroups.set(launchId, "empty");
      },
      forget: (launchId) => {
        assert.equal(this.cgroups.get(launchId), "empty");
        this.cgroups.delete(launchId);
      },
    };
    return new BrainReconciler(runner, async () => assert.fail("授权由模型的 Grant 步骤获取"), () => {});
  }

  giveUpWaiting(): void {
    this.stray = this.report ?? this.stray;
    this.report = null;
    this.desired = null;
  }

  restart(): void {
    this.giveUpWaiting();
    this.reconciler = this.freshReconciler();
  }
}

interface Report {
  readonly term: number;
  readonly capacity: number;
  readonly brains: readonly BrainReport[];
}

class World {
  private readonly db = new DatabaseSync(":memory:");
  private nowMs = DAY_MS;
  private launches = 0;
  private known = false;
  private needed = false;
  /** 每次启动拿到授权时，对旧实例的声明。 */
  private readonly grants = new Map<string, string>();
  private readonly lost = new Set<string>();
  private readonly store = new LaunchStore(this.db, 0, () => String(++this.launches));
  private readonly nodes = new Map(NODES.map((id) => [id, new Node()]));

  constructor() {
    for (const id of NODES) this.store.openNode(id, this.nowMs);
  }

  needChanges(): void {
    this.needed = !this.needed;
  }

  readGateway(): void {
    this.known = this.needed;
  }

  /** 联系得上的节点一直在同步；过去足够久，不受重试间隔影响。 */
  private letTimePass(): void {
    this.nowMs += DAY_MS;
    for (const id of NODES) if (!this.lost.has(id)) this.store.touchNode(id, this.nowMs);
  }

  plan(nodeId: string): void {
    this.letTimePass();
    // 由模型选节点：只有它有空位。
    this.db.prepare("UPDATE nodes SET capacity = (node_id = ?)").run(nodeId);
    // 模型里的编号用完之后不再启动。
    const demand = this.known ? (this.launches < LAUNCHES.length ? "must_run" : "may_run") : "must_stop";
    this.planWith(new Map([[AGENT, demand]]));
  }

  private planWith(demands: Map<string, "must_run" | "may_run" | "must_stop">): void {
    this.store.plan({ demands, imageDigest: "image", nowMs: this.nowMs });
  }

  declareLost(nodeId: string): void {
    this.lost.add(nodeId);
    this.letTimePass();
    this.planWith(new Map());
  }

  open(nodeId: string): void {
    const node = this.nodes.get(nodeId)!;
    node.term = this.store.openNode(nodeId, this.nowMs);
    const { stray } = node;
    if (stray) assert.throws(() => this.store.accept(nodeId, stray, this.nowMs), { code: "NODE_TERM_STALE" });
    node.stray = null;
  }

  sendReport(nodeId: string): void {
    const node = this.nodes.get(nodeId)!;
    node.giveUpWaiting();
    node.report = { term: node.term, capacity: 1, brains: node.reconciler.observe() };
  }

  private accept(nodeId: string, report: Report): void {
    this.store.accept(nodeId, report, this.nowMs);
    this.lost.delete(nodeId);
  }

  answer(nodeId: string): void {
    const node = this.nodes.get(nodeId)!;
    this.accept(nodeId, node.report!);
    node.desired = this.store.desired(nodeId, node.report!.term);
    node.report = null;
  }

  answerStray(nodeId: string): void {
    const node = this.nodes.get(nodeId)!;
    this.accept(nodeId, node.stray!);
    node.stray = null;
  }

  applyDesired(nodeId: string): void {
    const node = this.nodes.get(nodeId)!;
    node.reconciler.apply(node.desired!);
    node.desired = null;
  }

  grant(nodeId: string, launchId: string): void {
    const { cgroups } = this.nodes.get(nodeId)!;
    try {
      const { request } = this.store.launchRequest(nodeId, launchId);
      this.store.markGranted(nodeId, launchId);
      this.grants.set(launchId, request.previousInstance);
      cgroups.set(launchId, "granted");
    } catch (err) {
      assert.equal((err as { code?: string }).code, "LAUNCH_NOT_WANTED");
      cgroups.set(launchId, "empty");
    }
  }

  setCgroup(nodeId: string, launchId: string, cgroup: Cgroup): void {
    this.nodes.get(nodeId)!.cgroups.set(launchId, cgroup);
  }

  nodeRestarts(nodeId: string): void {
    const node = this.nodes.get(nodeId)!;
    node.restart();
    for (const [id, cgroup] of node.cgroups) {
      if (cgroup === "starting" || cgroup === "granted") node.cgroups.set(id, "empty");
    }
  }

  machineReboots(nodeId: string): void {
    const node = this.nodes.get(nodeId)!;
    node.restart();
    node.cgroups.clear();
  }

  view() {
    const rows = new Map(
      (
        this.db.prepare("SELECT launch_id, state, node_id, end_proof FROM launches").all() as {
          launch_id: string;
          state: string;
          node_id: string;
          end_proof: string | null;
        }[]
      ).map((row) => [row.launch_id, row]),
    );
    const ids = LAUNCHES.map(String);
    return {
      launches: mapValues(ids.map((id) => [id, rows.get(id)] as const), (row, id) => ({
        state: row?.state ?? "none",
        node: row?.node_id ?? "",
        proof: row?.end_proof ?? "",
        grant: this.grants.get(id) ?? "",
      })),
      nodes: mapValues(this.nodes, (node) => ({
        cgroups: mapValues(ids.map((id) => [id, node.cgroups.get(id)] as const), (it) => it ?? "absent"),
        gone: node.reconciler
          .observe()
          .filter(({ launchId, state }) => state === "exited" && !node.cgroups.has(launchId))
          .map(({ launchId }) => launchId)
          .sort(),
      })),
    };
  }

  /** 让停止大脑的异步部分做完。 */
  settle(): Promise<void> {
    return new Promise((resolve) => setImmediate(resolve));
  }

  close(): void {
    this.db.close();
  }
}

test("编排：按模型的操作序列重放，启动表与各节点的大脑与模型一致", { timeout: 300_000 }, (t) =>
  replayModel<World, SpecState>(t, {
    spec: "orchestrator.qnt",
    boot: () => new World(),
    viewOfSpec,
    actions: {
      NeedChanges: { picks: [], run: (w) => w.needChanges() },
      ReadGateway: { picks: [], run: (w) => w.readGateway() },
      Plan: { picks: ["n"], run: (w, { n }) => w.plan(n) },
      DeclareLost: { picks: ["n"], run: (w, { n }) => w.declareLost(n) },
      Open: { picks: ["n"], run: (w, { n }) => w.open(n) },
      SendReport: { picks: ["n"], run: (w, { n }) => w.sendReport(n) },
      Answer: { picks: ["n"], run: (w, { n }) => w.answer(n) },
      AnswerStray: { picks: ["n"], run: (w, { n }) => w.answerStray(n) },
      ApplyDesired: { picks: ["n"], run: (w, { n }) => w.applyDesired(n) },
      Grant: { picks: ["n", "l"], run: (w, { n, l }) => w.grant(n, String(l)) },
      BrainStarts: { picks: ["n", "l"], run: (w, { n, l }) => w.setCgroup(n, String(l), "up") },
      BrainExits: { picks: ["n", "l"], run: (w, { n, l }) => w.setCgroup(n, String(l), "empty") },
      NodeRestarts: { picks: ["n"], run: (w, { n }) => w.nodeRestarts(n) },
      MachineReboots: { picks: ["n"], run: (w, { n }) => w.machineReboots(n) },
    },
  }),
);
