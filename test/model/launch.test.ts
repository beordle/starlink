/**
 * 用 `specs/launch.qnt` 生成操作序列，重放到真实的登记表（两个副本共用一个数据库）与宿主机的写者租约上。
 *
 * 登记、授权、兑换、连接许可与租约计时都是真实实现；探测与复核的收发由 `Instance` 代替，
 * 它们在 `test/cloud-launch.test.ts` 里另有真实连接的测试。
 */
import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";

import { StatelessAgentGateway } from "@starlink/agent-gateway/kernel";
import { AuthorityLease, generateHostKey, type HostKey } from "@starlink/agent-host-runtime";
import {
  AUTHORITY_LEASE_MS,
  CREDENTIAL_PROPAGATION_MS,
  ProtocolInvariantError,
  asMonotonicMs,
  asWallClockMs,
} from "@starlink/gateway-contracts";

import { mapValues, replayModel } from "./support.ts";

type AgentRegistry = StatelessAgentGateway["registry"];

const ACCOUNT = "acc-1";
const AGENT = "cloud-1";
const TICK_MS = CREDENTIAL_PROPAGATION_MS / 2;
/** 模型中的 LEASE。 */
const LEASE_TICKS = AUTHORITY_LEASE_MS / TICK_MS;

interface SpecState {
  readonly credential: bigint;
  readonly revoked: boolean;
  readonly launch: {
    readonly id: bigint;
    readonly wait: bigint;
    readonly needsRecovery: boolean;
    readonly redeemedBy: string;
  };
  readonly instances: ReadonlyMap<
    string,
    { readonly status: string; readonly online: boolean; readonly lease: bigint }
  >;
}

/** 云端的一个实例，以及网关侧为它的连接保存的状态。 */
class Instance {
  status = "none";
  grant = 0;
  key: HostKey | null = null;
  online = false;
  private checkedAt = 0;
  private lastPongNonce: string | undefined;
  private ping: { readonly nonce: string; readonly acked: string | undefined } | null = null;
  private pings = 0;
  private readonly now: () => number;
  readonly lease: AuthorityLease;

  constructor(now: () => number) {
    this.now = now;
    this.lease = new AuthorityLease({
      clock: () => ({ monotonicMs: asMonotonicMs(now()), wallMs: asWallClockMs(now()) }),
    });
  }

  welcome(): void {
    this.online = true;
    this.checkedAt = this.now();
    this.lastPongNonce = undefined;
    this.lease.renewFrom(this.lease.now());
  }

  disconnect(): void {
    this.online = false;
    this.ping = null;
  }

  /** 网关关闭连接并说明凭证已失效。 */
  reject(): void {
    this.disconnect();
    this.status = "ended";
    this.lease.abandon();
  }

  rechecked(): void {
    this.checkedAt = this.now();
  }

  podPings(): void {
    const isFresh = this.now() - this.checkedAt < CREDENTIAL_PROPAGATION_MS;
    this.pings += 1;
    this.ping = { nonce: String(this.pings), acked: isFresh ? this.lastPongNonce : undefined };
  }

  hostPongs(): void {
    const { nonce, acked } = this.ping!;
    if (acked !== undefined) this.lease.renewFromPong(acked);
    this.lease.recordPong(nonce);
    this.lastPongNonce = nonce;
    this.ping = null;
  }

  terminate(): void {
    this.disconnect();
    this.status = "dead";
    this.lease.abandon();
  }
}

class World {
  private readonly db = new DatabaseSync(":memory:");
  private nowMs = 0;
  /** 所有实例都连在 `near`；从 `far` 发起的变更要等 `near` 复核才会发现。 */
  private readonly near: AgentRegistry;
  private readonly far: StatelessAgentGateway;
  private readonly instances: ReadonlyMap<string, Instance>;
  private readonly grants: string[] = [];
  private launchId = 0;

  constructor(instanceIds: readonly string[]) {
    this.near = new StatelessAgentGateway(this.db, { now: Date.now }).registry;
    this.far = new StatelessAgentGateway(this.db, { now: Date.now });
    this.near.setOnCredentialEnded(({ credentialId }) => this.dropSession(credentialId));
    this.far.cloudAgents.create(
      { agentId: AGENT, accountId: ACCOUNT, displayName: AGENT, orchestratorId: "o" },
      0,
    );
    this.instances = new Map(instanceIds.map((id) => [id, new Instance(() => this.nowMs)]));
  }

  private dropSession(credentialId: string): void {
    for (const instance of this.instances.values()) {
      if (instance.online && instance.key?.credentialId === credentialId) instance.reject();
    }
  }

  private registry(noticed: boolean): AgentRegistry {
    return noticed ? this.near : this.far.registry;
  }

  private launch(registry: AgentRegistry, previousMayRun: boolean, restored: boolean): void {
    const { launchGrant } = registry.createLaunch(
      AGENT,
      {
        launchId: `launch-${this.launchId}`,
        previousInstance: previousMayRun ? "unknown" : "terminated",
        dataOrigin: restored ? "restored_backup" : "same_volume",
      },
      this.nowMs,
    );
    this.grants.push(launchGrant);
  }

  createLaunch(previousMayRun: boolean, restored: boolean, noticed: boolean): void {
    this.launchId += 1;
    this.launch(this.registry(noticed), previousMayRun, restored);
  }

  /** 重试原样重发上一次的请求，这里取最容易出错的一种：旧实例去向不明。 */
  retryLaunch(): void {
    this.launch(this.far.registry, true, false);
  }

  async start(id: string): Promise<void> {
    const instance = this.instances.get(id)!;
    instance.status = "booted";
    instance.grant = this.grants.length;
    instance.key = await generateHostKey(this.nowMs);
  }

  redeem(id: string): void {
    const instance = this.instances.get(id)!;
    const { credentialId, publicJwk } = instance.key!;
    const accepted = this.accepts(() =>
      this.far.registry.redeemLaunch({
        launchGrant: this.grants[instance.grant - 1]!,
        credentialId,
        publicKeyJwk: publicJwk,
        nowMs: this.nowMs,
      }),
    );
    if (accepted) instance.status = "active";
  }

  connect(id: string): void {
    const instance = this.instances.get(id)!;
    const { credentialId } = instance.key!;
    if (this.accepts(() => this.near.openConnection({ credentialId, workerBootId: id }))) {
      instance.welcome();
    } else {
      instance.reject();
    }
  }

  recheck(id: string): void {
    const instance = this.instances.get(id)!;
    if (this.accepts(() => this.near.requireActiveCredential(instance.key!.credentialId))) {
      instance.rechecked();
    } else {
      instance.reject();
    }
  }

  loseConnection = (id: string): void => this.instances.get(id)!.disconnect();
  podPings = (id: string): void => this.instances.get(id)!.podPings();
  hostPongs = (id: string): void => this.instances.get(id)!.hostPongs();
  terminate = (id: string): void => this.instances.get(id)!.terminate();

  revoke(noticed: boolean): void {
    const registry = this.registry(noticed);
    this.db.exec("BEGIN IMMEDIATE");
    const notify = registry.revokeInTx(AGENT, this.nowMs);
    this.db.exec("COMMIT");
    notify();
  }

  tick(): void {
    this.nowMs += TICK_MS;
  }

  private accepts(attempt: () => unknown): boolean {
    try {
      attempt();
      return true;
    } catch (err) {
      if (err instanceof ProtocolInvariantError) return false;
      throw err;
    }
  }

  view() {
    const agent = this.near.find(AGENT)!;
    const launch = this.db
      .prepare(
        `SELECT redeemable_at_ms AS at, needs_disaster_recovery AS recovery, redeemed_credential_id AS redeemed
         FROM agent_launches`,
      )
      .get() as { at: number; recovery: number; redeemed: string | null } | undefined;
    const holderOf = (credentialId: string | null) =>
      [...this.instances].find(([, { key }]) => key !== null && key.credentialId === credentialId);
    return {
      credential: holderOf(agent.activeCredentialId)?.[1].grant ?? 0,
      revoked: agent.revoked,
      launch: launch && {
        wait: Math.max(0, launch.at - this.nowMs) / TICK_MS,
        needsRecovery: launch.recovery === 1,
        redeemedBy: holderOf(launch.redeemed)?.[0] ?? "",
      },
      instances: mapValues(this.instances, ({ status, online, lease }) => ({
        status,
        online,
        mayClaim: lease.isHeld(),
      })),
    };
  }

  close(): void {
    this.db.close();
  }
}

/** 解绑会删掉启动记录，此后模型保留的那一份不再有意义。 */
const viewOfSpec = ({ credential, revoked, launch, instances }: SpecState) => ({
  credential: Number(credential),
  revoked,
  launch:
    launch.id === 0n || revoked
      ? undefined
      : {
          wait: Number(launch.wait),
          needsRecovery: launch.needsRecovery,
          redeemedBy: launch.redeemedBy,
        },
  instances: mapValues(instances, ({ status, online, lease }) => ({
    status,
    online,
    mayClaim: status === "active" && Number(lease) < LEASE_TICKS,
  })),
});

const onInstance = (run: (world: World, id: string) => void | Promise<void>) => ({
  picks: ["i"],
  run: (world: World, { i }: { i: string }) => run(world, i),
});

test("云端启动授权与写者租约：模型的操作序列在真实实现上逐步得到相同的状态", (t) =>
  replayModel<World, SpecState>(t, {
    spec: "launch.qnt",
    boot: () => new World(["i1", "i2", "i3", "i4"]),
    viewOfSpec,
    actions: {
      CreateLaunch: {
        picks: ["previousMayRun", "restored", "noticed"],
        run: (w, { previousMayRun, restored, noticed }) =>
          w.createLaunch(previousMayRun, restored, noticed),
      },
      RetryLaunch: { picks: [], run: (w) => w.retryLaunch() },
      Boot: onInstance((w, i) => w.start(i)),
      Redeem: onInstance((w, i) => w.redeem(i)),
      Connect: onInstance((w, i) => w.connect(i)),
      LoseConnection: onInstance((w, i) => w.loseConnection(i)),
      Recheck: onInstance((w, i) => w.recheck(i)),
      PodPings: onInstance((w, i) => w.podPings(i)),
      HostPongs: onInstance((w, i) => w.hostPongs(i)),
      Terminate: onInstance((w, i) => w.terminate(i)),
      Revoke: { picks: ["noticed"], run: (w, { noticed }) => w.revoke(noticed) },
      Tick: { picks: [], run: (w) => w.tick() },
    },
  }));
