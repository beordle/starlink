/**
 * 用 `specs/wake.qnt` 生成操作序列，在真实的网关账本、派发器、云端状态表与宿主机内核上重放，
 * 逐步比对“大脑此刻是否必须运行”。南向连接由两个队列代替，消息按发送顺序到达。
 */
import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";

import * as ManagedRuntime from "effect/ManagedRuntime";
import * as TestClock from "effect/testing/TestClock";

import { AgentHostRuntime, HostStateReporter, generateHostKey } from "@starlink/agent-host-runtime";
import type { MailboxCommand } from "@starlink/gateway-contracts";
import { connectTestAgent } from "@starlink/gateway-testkit";

import { GatewayPod, mapValues, receiptsOf, replayModel, submitTurn } from "./support.ts";

const ACCOUNT = "acc-1";
const AGENT = "ag";
const MACHINE = "mc";
const ORCHESTRATOR = "orch";
const NOW_MS = 1_000;

const COMMANDS: Record<string, MailboxCommand> = {
  submit1: submitTurn("cv-submit1", "submit1"),
  submit2: submitTurn("cv-submit2", "submit2"),
  create1: { kind: "conversation.create", conversationId: "cv-create1", title: "新会话", nowMs: 0 },
  read1: {
    kind: "conversation.markRead",
    conversationId: "cv-read1",
    readVisibleSeq: 0,
    nowMs: 0,
  },
};

interface SpecState {
  readonly rows: ReadonlyMap<string, string>;
  readonly hostBusy: boolean;
  readonly machineOnline: boolean;
  readonly connected: boolean;
  readonly work: ReadonlySet<string>;
  readonly receipts: ReadonlySet<string>;
}

function viewOfSpec(s: SpecState) {
  const wakes = ([id, status]: readonly [string, string]): boolean =>
    id !== "read1" &&
    ["pending", "claimed", "unconfirmed"].includes(status) &&
    !(status === "pending" && id.startsWith("submit") && !s.machineOnline);
  return {
    rows: mapValues(s.rows, (status) => status),
    needed: s.hostBusy || [...s.rows].some(wakes),
    connected: s.connected,
    hasWork: s.work.size > 0,
    receipts: mapValues(s.rows, (_, id) => s.receipts.has(id)),
  };
}

class World {
  private readonly controlDb = new DatabaseSync(":memory:");
  private readonly hostDb = new DatabaseSync(":memory:");
  private readonly runtime = ManagedRuntime.make(TestClock.layer());
  private pod!: GatewayPod;
  private kernel!: AgentHostRuntime;
  private reporter!: HostStateReporter;
  private isUp = false;
  /** 宿主机已发出、网关还没收到的消息。 */
  private messages: (() => void)[] = [];
  private machineGeneration = 0;

  static async boot(): Promise<World> {
    const world = new World();
    world.pod = await GatewayPod.boot(world.controlDb, world.runtime, () => {});
    const { registry, cloudAgents, machineBindings } = world.pod.ledger;
    cloudAgents.create(
      { agentId: AGENT, accountId: ACCOUNT, displayName: AGENT, orchestratorId: ORCHESTRATOR },
      0,
    );
    const { launchGrant } = registry.createLaunch(
      AGENT,
      { launchId: "l1", previousInstance: "terminated", dataOrigin: "same_volume" },
      0,
    );
    const key = await generateHostKey(0);
    registry.redeemLaunch({
      launchGrant,
      credentialId: key.credentialId,
      publicKeyJwk: key.publicJwk,
      nowMs: 0,
    });
    const machineKey = await generateHostKey(0);
    registry.activateCredential({
      target: { kind: "new", agentId: MACHINE, hostMode: "machine" },
      accountId: ACCOUNT,
      credentialId: machineKey.credentialId,
      publicKeyJwk: machineKey.publicJwk,
      displayName: MACHINE,
      nowMs: 0,
    });
    machineBindings.bind(ACCOUNT, AGENT, { machineId: MACHINE, workspaceDir: "/w" }, 0);
    world.startHost();
    for (const conversationId of ["cv-submit1", "cv-submit2", "cv-read1"]) {
      world.kernel.createConversation({
        principalId: ACCOUNT,
        commandId: `setup-${conversationId}`,
        conversationId,
        title: conversationId,
        nowMs: 0,
      });
    }
    world.isUp = false;
    return world;
  }

  private startHost(): void {
    this.kernel = new AgentHostRuntime({
      agentId: AGENT,
      accountId: ACCOUNT,
      db: this.hostDb,
      eventLogId: "log-1",
      provider: {
        startTurn: () => {},
        interruptTurn: () => {},
        applyDecision: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    this.kernel.recoverAfterProcessLoss(NOW_MS);
    this.reporter = new HostStateReporter(this.kernel);
    this.isUp = true;
  }

  private report(): void {
    const frame = this.reporter.next();
    const { handle } = this.pod.sessions.get(AGENT)!;
    // 没有新内容时宿主机什么也不发；仍占一个位置，使步数与模型一致。
    this.messages.push(() => {
      if (frame) this.pod.ledger.cloudAgents.recordHostState(handle, frame, NOW_MS);
    });
  }

  async submit(commandId: string): Promise<void> {
    await this.pod.submit({
      accountId: ACCOUNT,
      agentId: AGENT,
      clientCommandId: commandId,
      submittedEventLogId: "log-1",
      command: COMMANDS[commandId]!,
    });
  }

  cancel(commandId: string): void {
    assert.ok(this.pod.ledger.cancelMailboxCommand(ACCOUNT, AGENT, commandId));
  }

  machineOnline(): Promise<void> {
    this.machineGeneration += 1;
    this.pod.ledger.machinePresence.keepOnline(
      [{ machineId: MACHINE, connectionGeneration: this.machineGeneration }],
      NOW_MS,
    );
    return this.pod.dispatchReady(AGENT);
  }

  machineOffline(): void {
    this.pod.ledger.machinePresence.markOffline({
      machineId: MACHINE,
      connectionGeneration: this.machineGeneration,
    });
  }

  async connect(): Promise<void> {
    if (!this.isUp) this.startHost();
    const { ledger } = this.pod;
    const credentialId = ledger.registry.find(AGENT)!.activeCredentialId!;
    const handle = connectTestAgent(ledger, { agentId: AGENT, eventLogId: "log-1", credentialId });
    await this.pod.openSession(AGENT, { handle, credentialId });
    this.reporter.reset();
    this.report();
  }

  loseConnection(): void {
    this.messages = [];
    this.pod.closeSession(AGENT);
  }

  stop(): void {
    this.loseConnection();
    this.isUp = false;
  }

  hostHandles(commandId: string): void {
    const request = this.pod.inFlight.get(commandId)!;
    request.reply = request.handle(this.kernel);
    this.report();
    this.messages.push(() => this.pod.receiveReply(commandId));
  }

  /** 以停止来结束任务：对忙闲而言与正常做完相同。 */
  finish(runId: string): void {
    this.kernel.interruptTurn({
      principalId: ACCOUNT,
      commandId: `finish-${runId}`,
      conversationId: `cv-${runId}`,
      runId,
      nowMs: NOW_MS,
    });
    if (this.pod.sessions.has(AGENT)) this.report();
  }

  gatewayReceives(): void {
    this.messages.shift()!();
  }

  async settle(): Promise<void> {
    await this.runtime.runPromise(TestClock.adjust(0));
  }

  view() {
    const rows = this.controlDb
      .prepare("SELECT client_command_id AS id, status FROM mailbox_commands")
      .all() as { id: string; status: string }[];
    const statusOf = new Map(rows.map((r) => [r.id, r.status]));
    const ids = Object.keys(COMMANDS);
    return {
      rows: mapValues(
        ids.map((id) => [id, statusOf.get(id) ?? "absent"] as const),
        (status) => (status === "dispatched_unconfirmed" ? "unconfirmed" : status),
      ),
      needed: this.pod.ledger.cloudAgents.list(ORCHESTRATOR, NOW_MS).agents[0]!.needed,
      connected: this.pod.sessions.has(AGENT),
      hasWork: this.kernel.hasUnfinishedWork(),
      receipts: mapValues(
        Object.entries(receiptsOf(this.hostDb, ACCOUNT, ids)),
        (receipt) => receipt === "committed",
      ),
    };
  }

  async close(): Promise<void> {
    await this.pod.crash();
    await this.runtime.dispose();
    this.controlDb.close();
    this.hostDb.close();
  }
}

test("唤醒判断：按模型的操作序列重放，是否需要大脑与模型一致", { timeout: 300_000 }, (t) =>
  replayModel<World, SpecState>(t, {
    spec: "wake.qnt",
    boot: () => World.boot(),
    viewOfSpec,
    actions: {
      Submit: { picks: ["c"], run: (w, { c }) => w.submit(c) },
      Cancel: { picks: ["c"], run: (w, { c }) => w.cancel(c) },
      MachineOnline: { picks: [], run: (w) => w.machineOnline() },
      MachineOffline: { picks: [], run: (w) => w.machineOffline() },
      Connect: { picks: [], run: (w) => w.connect() },
      Stop: { picks: [], run: (w) => w.stop() },
      LoseConnection: { picks: [], run: (w) => w.loseConnection() },
      HostHandles: { picks: ["c"], run: (w, { c }) => w.hostHandles(c) },
      Finish: { picks: ["c"], run: (w, { c }) => w.finish(c) },
      GatewayReceives: { picks: [], run: (w) => w.gatewayReceives() },
    },
  }),
);
