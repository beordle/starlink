/**
 * 用 `specs/identity.qnt` 生成配对、激活、90 天密钥轮换与解绑吊销传播序列，
 * 重放到真实的 `EnrollmentService` + `AgentRegistry`（真实 SQLite 控制库）上。
 */
import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";

import { EnrollmentService } from "@starlink/agent-gateway/agentEnrollment";
import { StatelessAgentGateway } from "@starlink/agent-gateway/kernel";
import { generateHostKey } from "@starlink/agent-host-runtime";
import { ProtocolInvariantError, asMonotonicMs } from "@starlink/gateway-contracts";

import { mapValues, replayModel } from "./support.ts";

type GeneratedHostKey = Awaited<ReturnType<typeof generateHostKey>>;

const ACCOUNTS = [1, 2] as const;
const KEYS = [1, 2, 3] as const;
const MAX_PROPAGATION = 2;

const accountIdOf = (n: number): string => `acc-${n}`;
const accountNumOf = (id: string): number => Number(id.replace(/^acc-/, ""));

interface SpecEnrollment {
  readonly status: string;
  readonly approvedBy: bigint;
  readonly expectedAccount: bigint;
  readonly replaces: boolean;
}

interface SpecConn {
  readonly key: bigint;
  readonly propagationLeft: bigint;
}

interface SpecState {
  readonly enrollments: ReadonlyMap<bigint, SpecEnrollment>;
  readonly keyStatus: ReadonlyMap<bigint, string>;
  readonly agentEnrolled: boolean;
  readonly agentOwner: bigint;
  readonly agentRevoked: boolean;
  readonly activeKey: bigint;
  readonly connections: ReadonlySet<SpecConn>;
}

interface TrackedEnrollment {
  readonly enrollmentId: string;
  readonly userCode: string;
  readonly expectedAccount: number;
  readonly replaces: boolean;
  approvedBy: number;
}

interface TrackedConn {
  key: number;
  propagationLeft: number;
}

let cachedKeysPromise: Promise<ReadonlyMap<number, GeneratedHostKey>> | null = null;
const getKeys = (): Promise<ReadonlyMap<number, GeneratedHostKey>> => {
  cachedKeysPromise ??= Promise.all(
    KEYS.map(async (k) => [k, await generateHostKey(0)] as const),
  ).then((entries) => new Map(entries));
  return cachedKeysPromise;
};

const sortConns = (conns: readonly { readonly key: number; readonly propagationLeft: number }[]) =>
  [...conns].sort((a, b) => a.key - b.key || a.propagationLeft - b.propagationLeft);

class World {
  private readonly db = new DatabaseSync(":memory:");
  private readonly gateway: StatelessAgentGateway;
  private readonly enrollmentService: EnrollmentService;
  private readonly keys: ReadonlyMap<number, GeneratedHostKey>;
  private readonly keyNumByCredId = new Map<string, number>();
  private readonly enrollments = new Map<number, TrackedEnrollment>();
  private readonly connections: TrackedConn[] = [];
  private nowMs = 10_000;
  private bootSeq = 0;
  private agentId: string | null = null;
  private readonly endedEvents: { readonly credentialId: string; readonly rotatedTo?: string }[] = [];

  private constructor(keys: ReadonlyMap<number, GeneratedHostKey>) {
    this.keys = keys;
    for (const [k, key] of keys) this.keyNumByCredId.set(key.credentialId, k);
    this.gateway = new StatelessAgentGateway(this.db, { now: () => this.nowMs });
    this.gateway.registry.setOnCredentialEnded((event) => {
      this.endedEvents.push({ credentialId: event.credentialId, rotatedTo: event.rotatedTo });
    });
    this.enrollmentService = new EnrollmentService({
      registry: this.gateway.registry,
      now: () => this.nowMs,
      monotonic: () => asMonotonicMs(this.nowMs),
    });
  }

  static async boot(): Promise<World> {
    return new World(await getKeys());
  }

  createEnrollment(k: number, replaces: boolean, expected: number): void {
    const key = this.keys.get(k)!;
    const created = this.enrollmentService.create({
      credentialId: key.credentialId,
      publicKeyJwk: key.publicJwk,
      kind: "agent",
      agentId: replaces ? (this.agentId ?? undefined) : undefined,
      displayName: `host-${k}`,
      platform: "linux",
      sourceAddress: "127.0.0.1",
    });
    this.enrollments.set(k, {
      enrollmentId: created.enrollmentId,
      userCode: created.userCode,
      expectedAccount: expected,
      replaces,
      approvedBy: 0,
    });
  }

  approveEnrollment(k: number, account: number): void {
    const tracked = this.enrollments.get(k)!;
    this.enrollmentService.approve(
      {
        accountId: accountIdOf(account),
        verifiedEmail: `user${account}@example.com`,
        scopes: new Set(["agent.manage"]),
        expiresAtMs: this.nowMs + 3_600_000,
      },
      tracked.userCode,
    );
    tracked.approvedBy = account;
  }

  confirmEnrollment(k: number): void {
    const tracked = this.enrollments.get(k)!;
    const expectedAccountId =
      tracked.expectedAccount === 0 ? undefined : accountIdOf(tracked.expectedAccount);
    const result = this.enrollmentService.confirm(tracked.enrollmentId, expectedAccountId);
    assert.equal(result.firstTime, true);
    if (this.agentId === null) {
      this.agentId = result.agentId;
    } else {
      assert.equal(result.agentId, this.agentId);
    }
  }

  confirmIdempotent(k: number): void {
    const tracked = this.enrollments.get(k)!;
    const expectedAccountId =
      tracked.expectedAccount === 0 ? undefined : accountIdOf(tracked.expectedAccount);
    const result = this.enrollmentService.confirm(tracked.enrollmentId, expectedAccountId);
    assert.equal(result.firstTime, false);
    assert.equal(result.agentId, this.agentId);
    assert.equal(result.credentialId, this.keys.get(k)!.credentialId);
  }

  connectSouth(k: number): void {
    const key = this.keys.get(k)!;
    this.bootSeq += 1;
    const grant = this.gateway.registry.openConnection({
      credentialId: key.credentialId,
      workerBootId: `boot-${this.bootSeq}`,
    });
    assert.equal(grant.agentId, this.agentId);
    this.connections.push({ key: k, propagationLeft: MAX_PROPAGATION });
  }

  rotateKey(conn: { readonly key: bigint; readonly propagationLeft: bigint }, newKey: number): void {
    const oldKey = Number(conn.key);
    const prop = Number(conn.propagationLeft);
    const idx = this.connections.findIndex((c) => c.key === oldKey && c.propagationLeft === prop);
    assert.ok(idx >= 0, "找不到待轮换的南向连接");
    const currentCred = this.keys.get(oldKey)!.credentialId;
    const next = this.keys.get(newKey)!;
    this.endedEvents.length = 0;
    this.gateway.registry.rotateCredential({
      agentId: this.agentId!,
      currentCredentialId: currentCred,
      nextCredentialId: next.credentialId,
      nextPublicKeyJwk: next.publicJwk,
      nowMs: this.nowMs,
    });
    const lastEnded = this.endedEvents.at(-1);
    assert.equal(lastEnded?.credentialId, currentCred);
    assert.equal(lastEnded?.rotatedTo, next.credentialId);
    this.connections.splice(idx, 1);
    if (!this.connections.some((c) => c.key === newKey && c.propagationLeft === MAX_PROPAGATION)) {
      this.connections.push({ key: newKey, propagationLeft: MAX_PROPAGATION });
    }
  }

  revokeAgent(): void {
    const agent = this.gateway.registry.find(this.agentId!)!;
    this.gateway.revokeAgentCredential(agent.accountId, this.agentId!);
  }

  private isStaleInRegistry(keyNum: number): boolean {
    const credId = this.keys.get(keyNum)!.credentialId;
    try {
      this.gateway.registry.requireActiveCredential(credId);
      return false;
    } catch (err) {
      assert.ok(err instanceof ProtocolInvariantError);
      assert.ok(err.code === "CREDENTIAL_REVOKED" || err.code === "CREDENTIAL_SUPERSEDED");
      return true;
    }
  }

  recheckConnection(conn: { readonly key: bigint; readonly propagationLeft: bigint }): void {
    const k = Number(conn.key);
    const prop = Number(conn.propagationLeft);
    assert.equal(this.isStaleInRegistry(k), true, "真实控制库应判定该连接凭证已失效");
    const idx = this.connections.findIndex((c) => c.key === k && c.propagationLeft === prop);
    assert.ok(idx >= 0);
    this.connections.splice(idx, 1);
  }

  tickPropagation(): void {
    const next = new Map<string, TrackedConn>();
    for (const c of this.connections) {
      if (this.isStaleInRegistry(c.key)) {
        if (c.propagationLeft > 1) {
          const updated = { key: c.key, propagationLeft: c.propagationLeft - 1 };
          next.set(`${updated.key}:${updated.propagationLeft}`, updated);
        }
      } else {
        next.set(`${c.key}:${c.propagationLeft}`, c);
      }
    }
    this.connections.length = 0;
    this.connections.push(...next.values());
  }

  view() {
    const agent = this.agentId ? this.gateway.registry.find(this.agentId) : null;
    const credRows = this.db
      .prepare("SELECT credential_id, end_reason FROM agent_credentials")
      .all() as { credential_id: string; end_reason: string | null }[];
    const credEndReason = new Map(credRows.map((r) => [r.credential_id, r.end_reason]));

    const enrollments = Object.fromEntries(
      KEYS.map((k) => {
        const tracked = this.enrollments.get(k);
        if (!tracked) {
          return [String(k), { status: "none", approvedBy: 0, expectedAccount: 0, replaces: false }];
        }
        const realStatus = this.enrollmentService.status(tracked.enrollmentId);
        if (realStatus.status === "activated") {
          assert.equal(accountNumOf(realStatus.accountId), tracked.approvedBy);
        }
        return [
          String(k),
          {
            status: realStatus.status,
            approvedBy: tracked.approvedBy,
            expectedAccount: tracked.expectedAccount,
            replaces: tracked.replaces,
          },
        ];
      }),
    );

    const keyStatus = Object.fromEntries(
      KEYS.map((k) => {
        const credId = this.keys.get(k)!.credentialId;
        if (credEndReason.has(credId)) {
          const reason = credEndReason.get(credId);
          if (reason === null) {
            assert.equal(agent?.activeCredentialId, credId);
            return [String(k), "active"];
          }
          return [String(k), reason];
        }
        if (this.enrollments.has(k)) return [String(k), "enrolling"];
        return [String(k), "unused"];
      }),
    );

    const activeKey = agent?.activeCredentialId
      ? (this.keyNumByCredId.get(agent.activeCredentialId) ?? 0)
      : 0;

    return {
      enrollments,
      keyStatus,
      agentEnrolled: agent !== null,
      agentOwner: agent ? accountNumOf(agent.accountId) : 0,
      agentRevoked: agent ? agent.revoked : false,
      activeKey,
      connections: sortConns(this.connections),
    };
  }

  close(): void {
    this.db.close();
  }
}

test("宿主机配对、90 天密钥轮换与解绑吊销传播：按模型重放到真实控制库完全一致", { timeout: 300_000 }, (t) =>
  replayModel<World, SpecState>(t, {
    spec: "identity.qnt",
    boot: () => World.boot(),
    actions: {
      CreateEnrollment: {
        picks: ["k", "replaces", "expected"],
        run: (w, { k, replaces, expected }) => w.createEnrollment(Number(k), Boolean(replaces), Number(expected)),
      },
      ApproveEnrollment: {
        picks: ["k", "account"],
        run: (w, { k, account }) => w.approveEnrollment(Number(k), Number(account)),
      },
      ConfirmEnrollment: {
        picks: ["k"],
        run: (w, { k }) => w.confirmEnrollment(Number(k)),
      },
      ConfirmIdempotent: {
        picks: ["k"],
        run: (w, { k }) => w.confirmIdempotent(Number(k)),
      },
      ConnectSouth: {
        picks: ["k"],
        run: (w, { k }) => w.connectSouth(Number(k)),
      },
      RotateKey: {
        picks: ["conn", "newKey"],
        run: (w, { conn, newKey }) => w.rotateKey(conn, Number(newKey)),
      },
      RevokeAgent: {
        picks: [],
        run: (w) => w.revokeAgent(),
      },
      RecheckConnection: {
        picks: ["conn"],
        run: (w, { conn }) => w.recheckConnection(conn),
      },
      TickPropagation: {
        picks: [],
        run: (w) => w.tickPropagation(),
      },
    },
    viewOfSpec: (s) => ({
      enrollments: mapValues(
        [...s.enrollments.entries()].map(([k, v]) => [String(k), v] as const),
        (e) => ({
          status: e.status,
          approvedBy: Number(e.approvedBy),
          expectedAccount: Number(e.expectedAccount),
          replaces: e.replaces,
        }),
      ),
      keyStatus: mapValues(
        [...s.keyStatus.entries()].map(([k, v]) => [String(k), v] as const),
        (st) => st,
      ),
      agentEnrolled: s.agentEnrolled,
      agentOwner: Number(s.agentOwner),
      agentRevoked: s.agentRevoked,
      activeKey: Number(s.activeKey),
      connections: sortConns(
        [...s.connections].map((c) => ({
          key: Number(c.key),
          propagationLeft: Number(c.propagationLeft),
        })),
      ),
    }),
  }),
);
