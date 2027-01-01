/**
 * 用 `specs/deletion.qnt` 生成解绑、保留期到期、失联大脑并发上传/提交与分步删除序列，
 * 重放到真实的 `StatelessAgentGateway` + `startCloudfsMetadata` + `makeFakeObjectStore` + `brainDataLayer` 上。
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import type { AddressInfo } from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";

import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { StatelessAgentGateway } from "@starlink/agent-gateway/kernel";
import { BrainData, brainDataLayer } from "@starlink/agent-orchestrator/brainData";
import { startCloudfsMetadata } from "@starlink/cloudfs-metadata";
import { sessionToken } from "@starlink/cloudfs-metadata/sessionToken";
import { makeFakeObjectStore } from "@starlink/gateway-testkit/objectStore";
import { platformLive } from "@starlink/platform";

import { replayModel } from "./support.ts";

const SECRET = "m".repeat(32);
const ACCOUNT = "acc-del";
const ORCHESTRATOR = "orch-del";
const BRAIN_DATA_RETENTION_MS = 7 * 24 * 60 * 60_000;

const packIdOf = (o: number): string => String(o);
const objectKeyOf = (session: string, o: number): string => `brains/${session}/${packIdOf(o)}`;

interface SpecState {
  readonly revoked: boolean;
  readonly unbound: boolean;
  readonly expired: boolean;
  readonly known: { readonly revoked: boolean; readonly due: boolean };
  readonly recorded: boolean;
  readonly brain: string;
  readonly ended: boolean;
  readonly committed: ReadonlySet<bigint>;
  readonly objects: ReadonlySet<bigint>;
}

interface SharedCluster {
  readonly metadataUrl: string;
  readonly objectsUrl: string;
  readonly metaDb: DatabaseSync;
  readonly objects: Set<string>;
  readonly faults: { answer: ((request: string) => { status: number; body: string } | null) | null };
  readonly erase: (session: string) => Promise<void>;
  readonly close: () => Promise<void>;
}

async function startSharedCluster(): Promise<SharedCluster> {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "deletion-model-"));
  const dbPath = path.join(dir, "meta.sqlite");
  const metadata = await startCloudfsMetadata({ dbPath, secret: SECRET });
  const metaDb = new DatabaseSync(dbPath);
  const { server, keys: objects, faults } = makeFakeObjectStore();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const objectsUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}/bucket`;
  const brainLayer = brainDataLayer({
    metadataSecret: SECRET,
    metadataUrl: metadata.url,
    objectsUrl,
    region: "r1",
    prefix: "brains",
    accessKey: "ak",
    secretKey: "sk",
  }).pipe(Layer.provide(platformLive));

  const erase = (session: string): Promise<void> =>
    BrainData.use((bd) => bd.erase(session)).pipe(Effect.provide(brainLayer), Effect.runPromise);

  return {
    metadataUrl: metadata.url,
    objectsUrl,
    metaDb,
    objects,
    faults,
    erase,
    close: async () => {
      metaDb.close();
      server.close();
      await metadata.close();
      fs.rmSync(dir, { recursive: true, force: true });
    },
  };
}

class World {
  private readonly gatewayDb = new DatabaseSync(":memory:");
  private readonly gateway: StatelessAgentGateway;
  private readonly cluster: SharedCluster;
  private readonly session: string;
  private nowMs = 1_000;
  private known = { revoked: false, due: false };
  private recorded = false;
  private brain: "none" | "live" | "stray" = "none";
  private term: string | null = null;
  private version = 0;
  private commitSeq = 0;

  constructor(cluster: SharedCluster, session: string) {
    this.cluster = cluster;
    this.session = session;
    this.gateway = new StatelessAgentGateway(this.gatewayDb, { now: () => this.nowMs });
    this.gateway.cloudAgents.create(
      { agentId: session, accountId: ACCOUNT, displayName: "cloud", orchestratorId: ORCHESTRATOR },
      this.nowMs,
    );
  }

  private agentState() {
    const found = this.gateway.cloudAgents
      .list(ORCHESTRATOR, this.nowMs)
      .agents.find((a) => a.agentId === this.session);
    assert.ok(found, `网关中找不到云端 Agent ${this.session}`);
    return found;
  }

  userUnbinds(): void {
    this.gateway.revokeAgentCredential(ACCOUNT, this.session);
  }

  revokedByOperator(): void {
    this.gatewayDb
      .prepare("UPDATE agent_registry SET revoked = 1 WHERE agent_id = ?")
      .run(this.session);
  }

  gatewayRestored(): void {
    this.gatewayDb
      .prepare("UPDATE agent_registry SET revoked = 0 WHERE agent_id = ?")
      .run(this.session);
    this.gatewayDb
      .prepare("UPDATE cloud_agents SET unbound_at_ms = NULL WHERE agent_id = ?")
      .run(this.session);
    this.nowMs = 1_000;
  }

  retentionPasses(): void {
    const { unboundAtMs } = this.agentState();
    assert.ok(unboundAtMs !== null, "未解绑不应进入保留期到期");
    this.nowMs = Math.max(this.nowMs, unboundAtMs + BRAIN_DATA_RETENTION_MS);
  }

  readGateway(): void {
    const agent = this.agentState();
    const due =
      agent.revoked &&
      agent.unboundAtMs !== null &&
      this.nowMs - agent.unboundAtMs >= BRAIN_DATA_RETENTION_MS;
    this.known = { revoked: agent.revoked, due };
  }

  async brainStarts(): Promise<void> {
    const res = await fetch(`${this.cluster.metadataUrl}/sessions/${this.session}/open`, {
      method: "POST",
      headers: { Authorization: `Bearer ${sessionToken(SECRET, this.session)}` },
      body: "{}",
    });
    assert.equal(res.status, 200);
    const body = (await res.json()) as { term: string; version: string };
    this.term = body.term;
    this.version = Number(body.version);
    this.brain = "live";
  }

  brainStops(): void {
    this.brain = "none";
    this.term = null;
  }

  nodeLost(): void {
    this.brain = "stray";
  }

  upload(o: number): void {
    this.cluster.objects.add(objectKeyOf(this.session, o));
  }

  async commit(o: number): Promise<void> {
    assert.ok(this.term !== null);
    const id = packIdOf(o);
    const alreadyExists = Boolean(
      this.cluster.metaDb
        .prepare("SELECT 1 FROM packs WHERE session = ? AND pack_id = ?")
        .get(this.session, id),
    );
    this.commitSeq += 1;
    const res = await fetch(`${this.cluster.metadataUrl}/sessions/${this.session}/commits`, {
      method: "POST",
      headers: { Authorization: `Bearer ${sessionToken(SECRET, this.session)}` },
      body: JSON.stringify({
        term: this.term,
        base_version: String(this.version),
        commit: String(this.commitSeq),
        log_position: "0",
        added: { id },
        removed: alreadyExists ? [id] : [],
      }),
    });
    assert.equal(res.status, 200);
    const body = (await res.json()) as { version: string };
    this.version = Number(body.version);
  }

  /**
   * 调用真实 `BrainData.erase` 执行第一步（永久结束元数据会话），并在列举对象前注入 503 中断，
   * 以精确对齐模型里“结束会话后、逐个删对象前可任意交错失联大脑”的状态转移。
   */
  async endSession(): Promise<void> {
    this.cluster.faults.answer = () => ({ status: 503, body: "" });
    try {
      await assert.rejects(this.cluster.erase(this.session), /answered 503/);
    } finally {
      this.cluster.faults.answer = null;
    }
  }

  /**
   * 调用真实 `BrainData.erase`，通过对象存储故障注入只放行目标对象 `o` 的 `DELETE`，
   * 验证真实签名删除逻辑只删指定对象、不误删同会话其余对象或其他会话对象。
   */
  async deleteObject(o: number): Promise<void> {
    const targetKey = objectKeyOf(this.session, o);
    if (!this.cluster.objects.has(targetKey)) {
      // 目标对象已不存在时，验证只做结束会话 + 列出后受控中断，不误删其他对象。
      this.cluster.faults.answer = (req) => (req.startsWith("DELETE ") ? { status: 503, body: "" } : null);
      try {
        await this.cluster.erase(this.session).catch(() => {});
      } finally {
        this.cluster.faults.answer = null;
      }
      return;
    }
    this.cluster.faults.answer = (req) => {
      if (req.startsWith("GET ")) {
        return {
          status: 200,
          body: `<ListBucketResult><Key>${targetKey}</Key></ListBucketResult>`,
        };
      }
      if (req === `DELETE ${targetKey}`) return null;
      return { status: 503, body: "" };
    };
    let deletedOnce = false;
    const prev = this.cluster.faults.answer;
    this.cluster.faults.answer = (req) => {
      if (req.startsWith("GET ")) {
        if (deletedOnce) return { status: 200, body: "<ListBucketResult></ListBucketResult>" };
        deletedOnce = true;
        return prev(req);
      }
      return prev(req);
    };
    try {
      await this.cluster.erase(this.session);
    } finally {
      this.cluster.faults.answer = null;
    }
  }

  /** 完整无故障重跑真实 `BrainData.erase` 确认幂等收口并落账完成。 */
  async record(): Promise<void> {
    await this.cluster.erase(this.session);
    const reopen = await fetch(`${this.cluster.metadataUrl}/sessions/${this.session}/open`, {
      method: "POST",
      headers: { Authorization: `Bearer ${sessionToken(SECRET, this.session)}` },
      body: "{}",
    });
    assert.equal(reopen.status, 409, "已结束的会话绝不能被再次打开");
    this.recorded = true;
  }

  view() {
    const agent = this.agentState();
    const ended = Boolean(
      this.cluster.metaDb
        .prepare("SELECT 1 FROM ended_sessions WHERE session = ?")
        .get(this.session),
    );
    const committedRows = this.cluster.metaDb
      .prepare("SELECT pack_id FROM packs WHERE session = ?")
      .all(this.session) as { pack_id: string }[];
    const committed = committedRows.map((r) => Number(r.pack_id)).sort((a, b) => a - b);
    const prefix = `brains/${this.session}/`;
    const objects = [...this.cluster.objects]
      .filter((key) => key.startsWith(prefix))
      .map((key) => Number(key.slice(prefix.length)))
      .sort((a, b) => a - b);
    return {
      revoked: agent.revoked,
      unbound: agent.unboundAtMs !== null,
      expired:
        agent.unboundAtMs !== null && this.nowMs - agent.unboundAtMs >= BRAIN_DATA_RETENTION_MS,
      known: this.known,
      recorded: this.recorded,
      brain: this.brain,
      ended,
      committed,
      objects,
    };
  }

  close(): void {
    this.gatewayDb.close();
  }
}

test("大脑数据永久删除：按模型重放到真实网关、cloudfs-metadata 与对象存储完全一致", { timeout: 300_000 }, async (t) => {
  const cluster = await startSharedCluster();
  t.after(() => cluster.close());
  let traceSeq = 0;
  await replayModel<World, SpecState>(t, {
    spec: "deletion.qnt",
    boot: () => new World(cluster, `ag-del-${++traceSeq}`),
    actions: {
      UserUnbinds: { picks: [], run: (w) => w.userUnbinds() },
      RevokedByOperator: { picks: [], run: (w) => w.revokedByOperator() },
      GatewayRestored: { picks: [], run: (w) => w.gatewayRestored() },
      RetentionPasses: { picks: [], run: (w) => w.retentionPasses() },
      ReadGateway: { picks: [], run: (w) => w.readGateway() },
      BrainStarts: { picks: [], run: (w) => w.brainStarts() },
      BrainStops: { picks: [], run: (w) => w.brainStops() },
      NodeLost: { picks: [], run: (w) => w.nodeLost() },
      Upload: { picks: ["o"], run: (w, { o }) => w.upload(Number(o)) },
      Commit: { picks: ["o"], run: (w, { o }) => w.commit(Number(o)) },
      EndSession: { picks: [], run: (w) => w.endSession() },
      DeleteObject: { picks: ["o"], run: (w, { o }) => w.deleteObject(Number(o)) },
      Record: { picks: [], run: (w) => w.record() },
    },
    viewOfSpec: (s) => ({
      revoked: s.revoked,
      unbound: s.unbound,
      expired: s.expired,
      known: s.known,
      recorded: s.recorded,
      brain: s.brain,
      ended: s.ended,
      committed: [...s.committed].map(Number).sort((a, b) => a - b),
      objects: [...s.objects].map(Number).sort((a, b) => a - b),
    }),
  });
});
