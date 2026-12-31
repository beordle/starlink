/**
 * 用 `specs/upgrade.qnt` 生成操作序列，重放到真实的数据锁、宿主机内核与协议版本检查上。
 *
 * 新旧两个版本运行的是同一份代码；差别只有声明的协议版本，以及旧版本看到的数据结构版本比自己新。
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";

import { AgentHostRuntime, lockHostData } from "@starlink/agent-host-runtime";
import {
  AGENT_HOST_SCHEMA_VERSION,
  ProtocolInvariantError,
  assertSupportedProtocol,
} from "@starlink/gateway-contracts";

import { mapValues, replayModel, stopTurn, submitTurn } from "./support.ts";

const ACCOUNT = "acc-1";
const CONVERSATION: Record<string, string> = { r1: "cv1", r2: "cv1", r3: "cv2" };
const RUNS = Object.keys(CONVERSATION);
const PROTOCOL: Record<string, number> = { old: 1, new: 2 };

interface SpecState {
  readonly processes: ReadonlyMap<string, string>;
  readonly runs: ReadonlyMap<string, { readonly status: string; readonly starts: bigint }>;
}

const viewOfSpec = ({ processes, runs }: SpecState) => ({
  using: [...processes].filter(([, mode]) => mode !== "off").map(([name]) => name),
  runs: mapValues(runs, ({ status, starts }) => `${status}*${starts}`),
});

const STATUS: Record<string, string> = { pending_dispatch: "pending", cancelling: "stopping" };

interface Process {
  readonly name: string;
  readonly db: DatabaseSync;
  readonly kernel: AgentHostRuntime;
  readonly unlock: () => void;
  draining: boolean;
}

class World {
  private readonly dir = fs.mkdtempSync(path.join(os.tmpdir(), "starlink-upgrade-"));
  private readonly dbPath = path.join(this.dir, "host.sqlite");
  /** 只用来查看状态，不是宿主机。 */
  private readonly observer: DatabaseSync;
  private readonly starts: string[] = [];
  private process: Process | null = null;
  private migrated = false;
  private gatewayVersion: number;
  private nextId = 0;

  constructor(gatewayVersion: number) {
    this.gatewayVersion = gatewayVersion;
    this.observer = new DatabaseSync(this.dbPath);
    this.observer.exec("PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF;");
    this.start("old");
    for (const conversationId of new Set(Object.values(CONVERSATION))) {
      this.process!.kernel.createConversation({ ...this.command(), conversationId, title: conversationId });
    }
  }

  private command() {
    return { principalId: ACCOUNT, commandId: `c-${this.nextId++}`, nowMs: 1_000 };
  }

  private open(name: string): Process {
    const unlock = lockHostData(this.dbPath);
    const db = new DatabaseSync(this.dbPath);
    try {
      const isTooOld = this.migrated && name === "old";
      if (isTooOld) db.exec(`PRAGMA user_version = ${AGENT_HOST_SCHEMA_VERSION + 1}`);
      const kernel = new AgentHostRuntime({
        agentId: "agent-1",
        accountId: ACCOUNT,
        db,
        eventLogId: "log-1",
        provider: {
          startTurn: ({ runId }) => void this.starts.push(runId),
          interruptTurn: () => {},
          applyDecision: () => {},
          abortStartingTurn: () => ({ outcome: "terminated" }),
          inspectTurnAfterCrash: () => ({ status: "unknown" }),
        },
      });
      kernel.recoverAfterProcessLoss(1_000);
      return { name, db, kernel, unlock, draining: false };
    } catch (err) {
      db.exec(`PRAGMA user_version = ${AGENT_HOST_SCHEMA_VERSION}`);
      db.close();
      unlock();
      throw err;
    }
  }

  start(name: string): void {
    const refusal = this.process
      ? "HOST_DATA_IN_USE"
      : this.migrated && name === "old"
        ? "HOST_SCHEMA_NEWER"
        : null;
    if (refusal) {
      assert.throws(() => this.open(name), { code: refusal });
      return;
    }
    this.process = this.open(name);
    this.migrated ||= name === "new";
  }

  /** 指令只有在宿主机连得上网关时才会送达。 */
  private online(): AgentHostRuntime {
    assertSupportedProtocol(PROTOCOL[this.process!.name], {
      min: Math.max(1, this.gatewayVersion - 1),
      max: this.gatewayVersion,
    });
    return this.process!.kernel;
  }

  submit(runId: string): void {
    this.online().submitTurn({
      ...submitTurn(CONVERSATION[runId]!, runId),
      ...this.command(),
    } as Parameters<AgentHostRuntime["submitTurn"]>[0]);
  }

  stop(runId: string): void {
    this.online().interruptTurn({
      ...stopTurn(CONVERSATION[runId]!, runId),
      ...this.command(),
    } as Parameters<AgentHostRuntime["interruptTurn"]>[0]);
    // 停止照常交给引擎，排空时也一样。
    this.process!.kernel.stepEffectWorker("control", 1_000, { startTurns: false });
  }

  /** 工作循环一次取一个；模型挑中的任务要等它前面的都取走，因此直接让其余会话的任务稍后再取。 */
  startTurn(runId: string): void {
    const others = this.observer
      .prepare(
        `UPDATE effect_outbox SET status = 'held' WHERE status = 'queued' AND run_attempt_id NOT IN
           (SELECT latest_attempt_id FROM runs WHERE run_id = ?) RETURNING effect_id`,
      )
      .all(runId) as { effect_id: number }[];
    const { kernel, draining } = this.process!;
    const effect = kernel.stepEffectWorker(undefined, 1_000, { startTurns: !draining });
    assert.equal(effect?.runId, runId);
    for (const { effect_id } of others) {
      this.observer.prepare("UPDATE effect_outbox SET status = 'queued' WHERE effect_id = ?").run(effect_id);
    }
    this.report(runId, { kind: "turn_started" });
  }

  drainingWorkerIdles(): void {
    assert.ok(this.process!.draining);
    assert.equal(this.process!.kernel.stepEffectWorker(undefined, 1_000, { startTurns: false }), null);
  }

  turnFinished(runId: string): void {
    const isStopping = this.row(runId)?.status === "cancelling";
    this.report(runId, {
      kind: "turn_finished",
      outcome: isStopping ? "interrupted" : "completed",
      textPreview: "",
    });
  }

  private report(
    runId: string,
    mutation: Parameters<AgentHostRuntime["reportFromProviderIfRunCurrent"]>[0]["mutation"],
  ): void {
    const { applied } = this.process!.kernel.reportFromProviderIfRunCurrent({
      reportId: `report-${this.nextId++}`,
      conversationId: CONVERSATION[runId]!,
      runId,
      runAttemptId: this.row(runId)!.attempt_id!,
      mutation,
      nowMs: 1_000,
    });
    assert.ok(applied);
  }

  drain(): void {
    this.process!.draining = true;
  }

  exitDrained(): void {
    assert.equal(this.process!.kernel.hasTurnInProgress(), false);
    this.crash();
  }

  crash(): void {
    this.process!.db.close();
    this.process!.unlock();
    this.process = null;
  }

  upgradeGateway(): void {
    this.gatewayVersion += 1;
  }

  private row(runId: string) {
    return this.observer
      .prepare(
        `SELECT r.queue_state, a.attempt_id, a.status FROM runs r
         LEFT JOIN run_attempts a ON a.attempt_id = r.latest_attempt_id WHERE r.run_id = ?`,
      )
      .get(runId) as
      | { queue_state: string; attempt_id: string | null; status: string | null }
      | undefined;
  }

  view() {
    return {
      using: this.process ? [this.process.name] : [],
      runs: mapValues(RUNS.map((id) => [id, this.row(id)] as const), (row, id) => {
        const status = !row
          ? "none"
          : row.queue_state === "cancelled_in_queue"
            ? "interrupted"
            : row.queue_state === "delegated"
              ? (STATUS[row.status!] ?? row.status!)
              : row.queue_state;
        return `${status}*${this.starts.filter((started) => started === id).length}`;
      }),
    };
  }

  close(): void {
    if (this.process) this.crash();
    this.observer.close();
    fs.rmSync(this.dir, { recursive: true, force: true });
  }
}

test("升级：模型的操作序列在真实的数据锁、宿主机内核与版本检查上逐步得到相同的状态", (t) =>
  replayModel<World, SpecState>(t, {
    spec: "upgrade.qnt",
    initPick: "gatewayVersion",
    boot: (gatewayVersion) => new World(Number(gatewayVersion)),
    viewOfSpec,
    actions: {
      Submit: { picks: ["r"], run: (w, { r }) => w.submit(r) },
      Stop: { picks: ["r"], run: (w, { r }) => w.stop(r) },
      StartTurn: { picks: ["p", "r"], run: (w, { r }) => w.startTurn(r) },
      DrainingWorkerIdles: { picks: [], run: (w) => w.drainingWorkerIdles() },
      TurnFinished: { picks: ["r"], run: (w, { r }) => w.turnFinished(r) },
      Drain: { picks: ["p"], run: (w) => w.drain() },
      ExitDrained: { picks: ["p"], run: (w) => w.exitDrained() },
      Crash: { picks: ["p"], run: (w) => w.crash() },
      Start: { picks: ["p"], run: (w, { p }) => w.start(p) },
      UpgradeGateway: { picks: [], run: (w) => w.upgradeGateway() },
    },
  }));
