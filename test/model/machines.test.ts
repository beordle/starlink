/**
 * 用 `specs/machines.qnt` 生成操作序列，重放到真实的绑定表、票据签发条件与机器的准入规则上。
 * 执行进程用替身，只核对它是否在运行；真实进程与连接见 `test/machines.test.ts`。
 */
import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";

import { StatelessAgentGateway } from "@starlink/agent-gateway/kernel";
import { generateHostKey } from "@starlink/agent-host-runtime";
import { ProtocolInvariantError } from "@starlink/gateway-contracts";
import {
  BrainSessions,
  type Brain,
  type BrainConnection,
} from "@starlink/machine-connector/brainSessions";

import { replayModel } from "./support.ts";

const ACCOUNT = "acc-1";
const AGENT = "ag-1";
const MACHINE = "mc-1";
/** 模型中的 MAX_CONNECTIONS。 */
const MAX_CONNECTIONS = 2;

interface SpecState {
  readonly binding: bigint;
  readonly epoch: bigint;
  readonly machine: {
    readonly process: { readonly binding: bigint; readonly epoch: bigint; readonly connections: bigint };
  };
}

class World {
  private readonly gateway = new StatelessAgentGateway(new DatabaseSync(":memory:"), { now: Date.now });
  private readonly bindingIds: string[] = [];
  private brains = 0;
  private baseEpoch = 0;
  private epoch = 0;
  private machine = this.bootMachine();
  /** 正在运行的执行进程；同一台 Agent 至多一个。 */
  private running = 0;

  private constructor() {}

  static async boot(): Promise<World> {
    const world = new World();
    for (const [agentId, hostMode] of [
      [AGENT, "local_hosted"],
      [MACHINE, "machine"],
    ] as const) {
      const key = await generateHostKey(0);
      world.gateway.registry.activateCredential({
        target: { kind: "new", agentId, hostMode },
        accountId: ACCOUNT,
        credentialId: key.credentialId,
        publicKeyJwk: key.publicJwk,
        displayName: agentId,
        nowMs: 0,
      });
    }
    world.startBrain();
    world.baseEpoch = world.epoch - 1;
    return world;
  }

  private bootMachine() {
    const abandon = new Set<() => void>();
    const sessions = new BrainSessions({
      start: async () => {
        this.running += 1;
        assert.equal(this.running, 1, "旧的执行进程结束之前启动了新的");
        return {
          origin: new URL("http://127.0.0.1:1"),
          authorization: "",
          exited: new Promise(() => {}),
          stop: async () => {
            await null;
            this.running -= 1;
          },
        };
      },
      schedule: (_ms, run) => {
        abandon.add(run);
        return () => abandon.delete(run);
      },
    });
    return { sessions, abandon, connections: [] as BrainConnection[] };
  }

  startBrain(): void {
    this.brains += 1;
    const credentialId = this.gateway.registry.find(AGENT)!.activeCredentialId!;
    this.epoch = this.gateway.registry.openConnection({
      credentialId,
      workerBootId: `boot-${this.brains}`,
    }).authorityEpoch;
  }

  bind(): void {
    const { bindingId } = this.gateway.machineBindings.bind(
      ACCOUNT,
      AGENT,
      { machineId: MACHINE, workspaceDir: `/work/${this.bindingIds.length}` },
      0,
    );
    this.bindingIds.push(bindingId);
  }

  unbind(): void {
    this.gateway.machineBindings.unbind(ACCOUNT, AGENT);
  }

  async connect(ticket: { readonly binding: bigint; readonly epoch: bigint }): Promise<void> {
    const brain: Brain = {
      agentId: AGENT,
      bindingId: this.bindingIds[Number(ticket.binding) - 1]!,
      authorityEpoch: this.baseEpoch + Number(ticket.epoch),
      workspaceDir: "/work",
    };
    const { sessions, connections } = this.machine;
    let connection: BrainConnection;
    try {
      connection = await sessions.connect(brain, () => {
        const at = connections.indexOf(connection);
        if (at >= 0) connections.splice(at, 1);
      });
    } catch (err) {
      assert.equal((err as ProtocolInvariantError).code, "MACHINE_ACCESS_DENIED");
      return;
    }
    if (connections.length < MAX_CONNECTIONS) connections.push(connection);
    else connection.release();
  }

  loseConnection(): void {
    this.machine.connections.pop()!.release();
  }

  endAbandoned(): void {
    const [run] = this.machine.abandon;
    assert.ok(run, "没有安排结束无人使用的执行进程");
    this.machine.abandon.clear();
    run();
  }

  syncMachine(): void {
    this.machine.sessions.applyAccess(this.gateway.machineBindings.accessFor(MACHINE));
  }

  async restartMachine(): Promise<void> {
    await this.machine.sessions.close();
    assert.equal(this.running, 0);
    this.machine = this.bootMachine();
  }

  view() {
    const session = this.machine.sessions.running().get(AGENT);
    const binding = this.gateway.machineBindings.forAgent(AGENT)?.bindingId;
    return {
      binding: binding === undefined ? 0 : this.bindingIds.indexOf(binding) + 1,
      epoch: this.epoch - this.baseEpoch,
      process: session
        ? {
            binding: this.bindingIds.indexOf(session.brain.bindingId) + 1,
            epoch: session.brain.authorityEpoch - this.baseEpoch,
            connections: session.connections,
          }
        : { binding: 0, epoch: 0, connections: 0 },
    };
  }

  close(): void {
    this.gateway.controlDb.close();
  }
}

test("机器准入：按模型的操作序列重放，执行进程与模型一致", { timeout: 300_000 }, (t) =>
  replayModel<World, SpecState>(t, {
    spec: "machines.qnt",
    boot: () => World.boot(),
    actions: {
      Bind: { picks: [], run: (w) => w.bind() },
      Unbind: { picks: [], run: (w) => w.unbind() },
      StartBrain: { picks: [], run: (w) => w.startBrain() },
      // 票据本身没有状态；签名与有效期由端到端测试覆盖。
      IssueTicket: { picks: [], run: () => {} },
      ExpireTickets: { picks: [], run: () => {} },
      Connect: { picks: ["ticket"], run: (w, { ticket }) => w.connect(ticket) },
      LoseConnection: { picks: [], run: (w) => w.loseConnection() },
      EndAbandoned: { picks: [], run: (w) => w.endAbandoned() },
      SyncMachine: { picks: [], run: (w) => w.syncMachine() },
      RestartMachine: { picks: [], run: (w) => w.restartMachine() },
    },
    viewOfSpec: ({ binding, epoch, machine: { process } }) => ({
      binding: Number(binding),
      epoch: Number(epoch),
      process: {
        binding: Number(process.binding),
        epoch: Number(process.epoch),
        connections: Number(process.connections),
      },
    }),
  }),
);
