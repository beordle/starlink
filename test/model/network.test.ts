/**
 * 用 `specs/network.qnt` 生成操作序列，在共用一个控制面数据库的两个真实网关副本、多台真实宿主机内核上重放。
 *
 * 副本内的账本、派发器、登记表与宿主机都是真实实现；WebSocket 会话由 `GatewayPod` 代替。
 */
import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";

import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as TestClock from "effect/testing/TestClock";

import { AgentHostRuntime, generateHostKey, type HostKey } from "@starlink/agent-host-runtime";
import { ProtocolInvariantError, type MailboxCommand } from "@starlink/gateway-contracts";
import { connectTestAgent } from "@starlink/gateway-testkit";

import {
  GatewayPod,
  describeCalls,
  mapValues,
  receiptsOf,
  replayModel,
  stopTurn,
  submitTurn,
  type HostRequest,
} from "./support.ts";

const ACCOUNT = "acc-1";
const CONVERSATION = "cv";
const PODS = ["p1", "p2"] as const;
/** 作废的凭证被拒绝时可能给出的原因。 */
const REFUSED_CREDENTIAL = new Set(["CREDENTIAL_REVOKED", "CREDENTIAL_SUPERSEDED"]);

const COMMANDS: Record<string, MailboxCommand> = {
  submit1: submitTurn(CONVERSATION, "r1"),
  stop1: stopTurn(CONVERSATION, "r1"),
  submit2: submitTurn(CONVERSATION, "r2"),
  stop2: stopTurn(CONVERSATION, "r2"),
  submit3: submitTurn(CONVERSATION, "r3"),
};

interface SpecState {
  readonly registry: ReadonlyMap<string, { readonly credential: bigint; readonly generation: bigint }>;
  readonly rows: ReadonlyMap<
    string,
    { readonly status: string; readonly claimedBy: bigint; readonly body: boolean }
  >;
  readonly sessions: ReadonlyMap<readonly [string, string], { readonly generation: bigint }>;
  readonly calls: ReadonlyMap<readonly [string, string], { readonly op: string; readonly reply: string }>;
  readonly hosts: ReadonlyMap<string, { readonly pod: string }>;
  readonly receipts: ReadonlyMap<string, string>;
}

interface SpecScenario {
  readonly commands: ReadonlyMap<string, { readonly agent: string }>;
  readonly agents: ReadonlySet<string>;
}

const describeRow = (status: string, claimedBy: number, body: boolean): string =>
  `${status}${status === "claimed" ? `#${claimedBy}` : ""}${body ? "+body" : ""}`;

function viewOfSpec(s: SpecState) {
  const onPod = <A>(entries: ReadonlyMap<readonly [string, string], A>, pod: string) =>
    [...entries].filter(([[p]]) => p === pod).map(([[, key], value]) => [key, value] as const);
  return {
    agents: mapValues(s.registry, ({ credential, generation }) => ({
      credential: Number(credential),
      generation: Number(generation),
    })),
    connectedTo: mapValues(s.hosts, ({ pod }) => pod),
    rows: mapValues(s.rows, (row) => describeRow(row.status, Number(row.claimedBy), row.body)),
    receipts: mapValues(s.receipts, (receipt) => receipt),
    pods: mapValues(PODS.map((pod) => [pod, pod] as const), (pod) => ({
      sessions: mapValues(
        onPod(s.sessions, pod).filter(([, session]) => session.generation > 0n),
        (session) => Number(session.generation),
      ),
      calls: mapValues(
        onPod(s.calls, pod).filter(([, call]) => call.op !== "none"),
        ({ op, reply }) => `${op}:${reply === "" ? "sent" : reply === "lost" ? "lost" : "handled"}`,
      ),
    })),
  };
}

/** 一台 Agent：真实的内核与数据库，以及它当前连着哪个副本。 */
class Host {
  readonly db = new DatabaseSync(":memory:");
  readonly keys: HostKey[] = [];
  kernel!: AgentHostRuntime;
  pod = "";
  generation = 0;
  boot = 0;
  readonly agentId: string;

  constructor(agentId: string) {
    this.agentId = agentId;
    this.start();
    this.kernel.createConversation({
      principalId: ACCOUNT,
      commandId: "setup",
      conversationId: CONVERSATION,
      title: CONVERSATION,
      nowMs: 0,
    });
  }

  start(): void {
    this.boot += 1;
    this.kernel = new AgentHostRuntime({
      agentId: this.agentId,
      accountId: ACCOUNT,
      db: this.db,
      eventLogId: "log-1",
      provider: {
        startTurn: () => {},
        interruptTurn: () => {},
        applyDecision: () => {},
        abortStartingTurn: () => ({ outcome: "terminated" }),
        inspectTurnAfterCrash: () => ({ status: "unknown" }),
      },
    });
    this.kernel.recoverAfterProcessLoss(1_000);
  }
}

class World {
  private readonly db = new DatabaseSync(":memory:");
  private readonly runtime = ManagedRuntime.make(TestClock.layer());
  private readonly pods = new Map<string, GatewayPod>();
  private readonly hosts: ReadonlyMap<string, Host>;
  private readonly agentOf: ReadonlyMap<string, string>;
  /** 首次登记也会推进代次；模型从零开始数。 */
  private readonly baseGeneration = new Map<string, number>();
  private late: HostRequest[] = [];

  private constructor(scenario: SpecScenario) {
    this.agentOf = new Map([...scenario.commands].map(([id, { agent }]) => [id, agent]));
    this.hosts = new Map([...scenario.agents].map((agentId) => [agentId, new Host(agentId)]));
  }

  static async boot(scenario: SpecScenario): Promise<World> {
    const world = new World(scenario);
    for (const pod of PODS) await world.bootPod(pod);
    for (const agentId of world.hosts.keys()) {
      await world.activate("p1", agentId, "new");
      world.baseGeneration.set(agentId, world.registration(agentId).generation);
    }
    return world;
  }

  private async bootPod(name: string): Promise<void> {
    this.pods.set(
      name,
      await GatewayPod.boot(this.db, this.runtime, (request) => this.late.push(request)),
    );
  }

  private async activate(pod: string, agentId: string, kind: "new" | "existing"): Promise<void> {
    const key = await generateHostKey(0);
    this.pods.get(pod)!.ledger.registry.activateCredential({
      target: kind === "new" ? { kind, agentId, hostMode: "local_hosted" } : { kind, agentId },
      accountId: ACCOUNT,
      credentialId: key.credentialId,
      publicKeyJwk: key.publicJwk,
      displayName: agentId,
      nowMs: 0,
    });
    this.hosts.get(agentId)!.keys.push(key);
  }

  private hostOf(commandId: string): Host {
    return this.hosts.get(this.agentOf.get(commandId)!)!;
  }

  submit(pod: string, commandId: string, accountId = ACCOUNT) {
    return this.pods.get(pod)!.submit({
      accountId,
      agentId: this.agentOf.get(commandId)!,
      clientCommandId: commandId,
      submittedEventLogId: "log-1",
      command: COMMANDS[commandId]!,
    });
  }

  async intrude(pod: string, commandId: string): Promise<void> {
    const exit = await this.submit(pod, commandId, "acc-2");
    assert.ok(exit?._tag === "Failure");
    const err = Cause.squash(exit.cause);
    assert.ok(err instanceof ProtocolInvariantError && err.code === "AUTH_FORBIDDEN");
  }

  cancel(pod: string, commandId: string): Promise<void> {
    const agentId = this.agentOf.get(commandId)!;
    const { ledger } = this.pods.get(pod)!;
    assert.ok(ledger.cancelMailboxCommand(ACCOUNT, agentId, commandId));
    return this.pods.get(pod)!.dispatchReady(agentId);
  }

  connect(agentId: string, name: string): Promise<void> {
    const host = this.hosts.get(agentId)!;
    const pod = this.pods.get(name)!;
    const { credentialId } = host.keys.at(-1)!;
    const handle = connectTestAgent(pod.ledger, {
      agentId,
      eventLogId: "log-1",
      credentialId,
      workerBootId: `boot-${host.boot}`,
    });
    host.pod = name;
    host.generation = handle.connectionGeneration;
    return pod.openSession(agentId, { handle, credentialId });
  }

  connectWithEnded(agentId: string, name: string, presented: number): void {
    const { credentialId } = this.hosts.get(agentId)!.keys[presented - 1]!;
    const { ledger } = this.pods.get(name)!;
    assert.throws(
      () => connectTestAgent(ledger, { agentId, eventLogId: "log-1", credentialId }),
      (err: unknown) => err instanceof ProtocolInvariantError && REFUSED_CREDENTIAL.has(err.code),
    );
  }

  /** 副本关闭了一条连接；宿主机若正连在这里，随之掉线。 */
  private noticeClosedByPods(): void {
    for (const host of this.hosts.values()) {
      const session = this.pods.get(host.pod)?.sessions.get(host.agentId);
      if (session?.handle.connectionGeneration !== host.generation) host.pod = "";
    }
  }

  hostLosesConnection(agentId: string): void {
    this.hosts.get(agentId)!.pod = "";
  }

  podNoticesClose(pod: string, agentId: string): void {
    this.pods.get(pod)!.closeSession(agentId);
  }

  recheck(name: string): void {
    const pod = this.pods.get(name)!;
    const isServing = pod.ledger.isSchemaCurrent();
    for (const [agentId, { handle }] of [...pod.sessions]) {
      if (!isServing || !pod.ledger.registry.isCurrentConnection(handle)) pod.closeSession(agentId);
    }
  }

  /** 让这个副本成为旧版本：控制库的结构已比它认识的更新。 */
  supersede(name: string): void {
    const { ledger } = this.pods.get(name)!;
    Reflect.set(Reflect.get(ledger, "store") as object, "schemaVersion", 0);
  }

  async submitToSuperseded(pod: string, commandId: string): Promise<void> {
    const exit = await this.submit(pod, commandId);
    assert.ok(exit?._tag === "Failure");
    const err = Cause.squash(exit.cause);
    assert.ok(err instanceof ProtocolInvariantError);
    // 已解绑的 Agent 在写入之前就被拒绝。
    assert.ok(["GATEWAY_SUPERSEDED", "AUTH_FORBIDDEN", "AGENT_NOT_REGISTERED"].includes(err.code), err.code);
  }

  async podCrash(name: string): Promise<void> {
    await this.pods.get(name)!.crash();
    await this.bootPod(name);
  }

  hostCrash(agentId: string): void {
    const host = this.hosts.get(agentId)!;
    host.pod = "";
    this.late = this.late.filter((r) => r.agentId !== agentId);
    for (const pod of this.pods.values()) {
      for (const request of pod.inFlight.values()) {
        if (request.agentId === agentId) request.reply ??= "lost";
      }
    }
    host.start();
  }

  hostHandles(name: string, commandId: string): void {
    const pod = this.pods.get(name)!;
    const host = this.hostOf(commandId);
    const request = pod.inFlight.get(commandId)!;
    const reply = request.handle(host.kernel);
    const isSameConnection =
      host.pod === name &&
      pod.sessions.get(host.agentId)?.handle.connectionGeneration === host.generation;
    request.reply = isSameConnection ? reply : "lost";
  }

  hostHandlesLate(m: { readonly cmd: string; readonly op: string }): void {
    const matches = (r: HostRequest) => r.commandId === m.cmd && r.op === m.op;
    const arrived = this.late.filter(matches);
    assert.ok(arrived.length > 0, `没有迟到的请求 ${JSON.stringify(m)}`);
    this.late = this.late.filter((r) => !matches(r));
    for (const request of arrived) request.handle(this.hostOf(m.cmd).kernel);
  }

  gatewayReceives(pod: string, commandId: string): void {
    this.pods.get(pod)!.receiveReply(commandId);
  }

  revoke(pod: string, agentId: string): void {
    this.pods.get(pod)!.ledger.revokeAgentCredential(ACCOUNT, agentId);
  }

  pair(pod: string, agentId: string): Promise<void> {
    return this.activate(pod, agentId, "existing");
  }

  /** 模型不再跟踪已有回执的迟到请求，理由是它们不改变任何状态；这里真的送达一次来证明。 */
  async settle(): Promise<void> {
    await this.runtime.runPromise(TestClock.adjust(0).pipe(Effect.asVoid));
    this.noticeClosedByPods();
    const hasReceipt = (r: HostRequest) => this.receipts()[r.commandId] !== "none";
    const settled = this.late.filter(hasReceipt);
    this.late = this.late.filter((r) => !hasReceipt(r));
    for (const request of settled) request.handle(this.hostOf(request.commandId).kernel);
  }

  private registration(agentId: string): { credential: number; generation: number } {
    const row = this.db
      .prepare(
        `SELECT active_credential_id AS credential, connection_generation AS generation
         FROM agent_registry WHERE agent_id = ?`,
      )
      .get(agentId) as { credential: string | null; generation: number };
    const { keys } = this.hosts.get(agentId)!;
    return {
      credential: keys.findIndex((k) => k.credentialId === row.credential) + 1,
      generation: row.generation - (this.baseGeneration.get(agentId) ?? 0),
    };
  }

  private receipts(): Record<string, string> {
    return Object.assign(
      {},
      ...[...this.hosts.values()].map((host) =>
        receiptsOf(
          host.db,
          ACCOUNT,
          [...this.agentOf].filter(([, agent]) => agent === host.agentId).map(([id]) => id),
        ),
      ),
    ) as Record<string, string>;
  }

  view() {
    const rows = this.db.prepare("SELECT * FROM mailbox_commands").all() as Record<string, unknown>[];
    const byId = new Map(rows.map((r) => [String(r["client_command_id"]), r]));
    return {
      agents: mapValues(this.hosts, (_, agentId) => this.registration(agentId)),
      connectedTo: mapValues(this.hosts, ({ pod }) => pod),
      rows: mapValues(this.agentOf, (agentId, id) => {
        const row = byId.get(id);
        if (!row) return "absent";
        const status = String(row["status"]);
        return describeRow(
          status === "dispatched_unconfirmed" ? "unconfirmed" : status,
          Number(row["claim_conn_gen"]) - this.baseGeneration.get(agentId)!,
          row["command_json"] !== null,
        );
      }),
      receipts: mapValues(Object.entries(this.receipts()), (receipt) => receipt),
      pods: mapValues(this.pods, (pod) => ({
        sessions: mapValues(
          pod.sessions,
          ({ handle }, agentId) => handle.connectionGeneration - this.baseGeneration.get(agentId)!,
        ),
        calls: describeCalls(pod.inFlight),
      })),
    };
  }

  async close(): Promise<void> {
    for (const pod of this.pods.values()) await pod.crash();
    await this.runtime.dispose();
    this.db.close();
    for (const host of this.hosts.values()) host.db.close();
  }
}

test("多客户端 × 多副本 × 多 Agent：模型的操作序列在真实实现上逐步得到相同的状态", (t) =>
  replayModel<World, SpecState>(t, {
    spec: "network.qnt",
    boot: World.boot,
    viewOfSpec,
    actions: {
      Submit: { picks: ["pod", "c"], run: async (w, { pod, c }) => void (await w.submit(pod, c)) },
      Resubmit: { picks: ["pod", "c"], run: async (w, { pod, c }) => void (await w.submit(pod, c)) },
      Intrude: { picks: ["pod", "c"], run: (w, { pod, c }) => w.intrude(pod, c) },
      SubmitToSuperseded: {
        picks: ["pod", "c"],
        run: (w, { pod, c }) => w.submitToSuperseded(pod, c),
      },
      Upgrade: { picks: ["pod"], run: (w, { pod }) => w.supersede(pod) },
      Cancel: { picks: ["pod", "c"], run: (w, { pod, c }) => w.cancel(pod, c) },
      Connect: { picks: ["agent", "pod"], run: (w, { agent, pod }) => w.connect(agent, pod) },
      ConnectWithEnded: {
        picks: ["agent", "pod", "presented"],
        run: (w, { agent, pod, presented }) => w.connectWithEnded(agent, pod, Number(presented)),
      },
      HostLosesConnection: { picks: ["agent"], run: (w, { agent }) => w.hostLosesConnection(agent) },
      PodNoticesClose: {
        picks: ["pod", "agent"],
        run: (w, { pod, agent }) => w.podNoticesClose(pod, agent),
      },
      Recheck: { picks: ["pod"], run: (w, { pod }) => w.recheck(pod) },
      PodCrash: { picks: ["pod"], run: (w, { pod }) => w.podCrash(pod) },
      HostCrash: { picks: ["agent"], run: (w, { agent }) => w.hostCrash(agent) },
      HostHandles: { picks: ["pod", "c"], run: (w, { pod, c }) => w.hostHandles(pod, c) },
      HostHandlesLate: { picks: ["m"], run: (w, { m }) => w.hostHandlesLate(m) },
      GatewayReceives: { picks: ["pod", "c"], run: (w, { pod, c }) => w.gatewayReceives(pod, c) },
      Revoke: { picks: ["pod", "agent"], run: (w, { pod, agent }) => w.revoke(pod, agent) },
      Pair: { picks: ["pod", "agent"], run: (w, { pod, agent }) => w.pair(pod, agent) },
    },
  }));
