/**
 * 进程内测试用的已登记宿主机。登记直接写入网关的登记表（省去配对界面），
 * 但密钥、签名与握手都是生产路径，没有跳过鉴权的旁路。
 */
import { createHash, generateKeyPairSync } from "node:crypto";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { WebSocket } from "ws";

import {
  NO_KEYS,
  prepareHostDatabase,
  signWithHostKey,
  startAgentHostDaemon,
  writeHostIdentity,
  type AgentHostDaemonHandle,
  type HostKey,
  type HostKeys,
  type HostKeyStore,
} from "@starlink/agent-host-runtime";
import {
  AGENT_JWS_TYPE,
  gatewayAudience,
  type AgentPublicJwk,
  type SouthProofClaims,
} from "@starlink/gateway-contracts";

/** 网关登记表中测试用到的部分；测试工具不依赖网关应用。 */
interface TestRegistry {
  find(agentId: string): { readonly activeCredentialId: string | null } | null;
  activateCredential(input: {
    readonly target:
      | { readonly kind: "new"; readonly agentId: string; readonly hostMode: "local_hosted" }
      | { readonly kind: "existing"; readonly agentId: string };
    readonly accountId: string;
    readonly credentialId: string;
    readonly publicKeyJwk: AgentPublicJwk;
    readonly displayName: string;
    readonly nowMs: number;
  }): unknown;
}

interface TestLedger<Handle> {
  readonly registry: Pick<TestRegistry, "find"> & {
    openConnection(input: { readonly credentialId: string; readonly workerBootId: string }): {
      readonly agentId: string;
      readonly accountId: string;
      readonly connectionGeneration: number;
    };
  };
  connectAgent(input: {
    agentId: string;
    accountId: string;
    connectionGeneration: number;
    eventLogId: string;
    headPts: number;
    hasPendingApprovals: boolean;
  }): Handle;
}

interface TestGateway {
  readonly httpBaseUrl: string;
  readonly wsBaseUrl: string;
  readonly kernel: { readonly registry: TestRegistry };
}

const issuedKeys = new Map<string, HostKey>();

function generateTestKey(): HostKey {
  const { privateKey } = generateKeyPairSync("ed25519");
  const privateJwk = privateKey.export({ format: "jwk" });
  const publicJwk: AgentPublicJwk = { kty: "OKP", crv: "Ed25519", x: privateJwk.x! };
  return {
    // RFC 7638：成员按字典序排列。
    credentialId: createHash("sha256")
      .update(JSON.stringify({ crv: publicJwk.crv, kty: publicJwk.kty, x: publicJwk.x }))
      .digest("base64url"),
    publicJwk,
    privateJwk: { ...publicJwk, d: privateJwk.d! },
    createdAtMs: Date.now(),
  };
}

/** 不经过 WebSocket，以当前凭证为已登记的 Agent 建立一条南向连接。 */
export function connectTestAgent<Handle>(
  ledger: TestLedger<Handle>,
  input: {
    readonly agentId: string;
    readonly eventLogId: string;
    readonly workerBootId?: string;
    readonly credentialId?: string;
  },
): Handle {
  const credentialId =
    input.credentialId ?? ledger.registry.find(input.agentId)?.activeCredentialId ?? "none";
  const { agentId, accountId, connectionGeneration } = ledger.registry.openConnection({
    credentialId,
    workerBootId: input.workerBootId ?? "boot-1",
  });
  return ledger.connectAgent({
    agentId,
    accountId,
    connectionGeneration,
    eventLogId: input.eventLogId,
    headPts: 0,
    hasPendingApprovals: false,
  });
}

/** 以指定的 `agentId` 登记；已由本工具登记过时返回同一把密钥。 */
export function registerTestAgent(
  kernel: TestGateway["kernel"],
  input: { readonly agentId: string; readonly accountId: string },
): HostKey {
  const existing = kernel.registry.find(input.agentId);
  const known = existing?.activeCredentialId && issuedKeys.get(existing.activeCredentialId);
  if (known) return known;
  const key = generateTestKey();
  kernel.registry.activateCredential({
    target: existing
      ? { kind: "existing", agentId: input.agentId }
      : { kind: "new", agentId: input.agentId, hostMode: "local_hosted" },
    accountId: input.accountId,
    credentialId: key.credentialId,
    publicKeyJwk: key.publicJwk,
    displayName: input.agentId,
    nowMs: Date.now(),
  });
  issuedKeys.set(key.credentialId, key);
  return key;
}

export function makeMemoryHostKeyStore(active: HostKey | null = null): HostKeyStore {
  let keys: HostKeys = { ...NO_KEYS, active };
  return {
    load: () => keys,
    update: (patch) => {
      keys = { ...keys, ...patch };
    },
  };
}

type DaemonOptions = Parameters<typeof startAgentHostDaemon>[0];

/** 登记并启动宿主机。`:memory:` 表示全新的临时数据库。 */
export async function startEnrolledHost(
  gateway: TestGateway,
  opts: Omit<DaemonOptions, "gatewayUrl"> & {
    readonly agentId: string;
    readonly accountId: string;
  },
): Promise<AgentHostDaemonHandle> {
  const { agentId, accountId, ...daemonOpts } = opts;
  const key = registerTestAgent(gateway.kernel, { agentId, accountId });
  const dbPath =
    opts.dbPath === ":memory:"
      ? path.join(fs.mkdtempSync(path.join(os.tmpdir(), "starlink-host-")), "host.sqlite")
      : opts.dbPath;
  const db = new DatabaseSync(dbPath);
  prepareHostDatabase(db);
  writeHostIdentity(db, { agentId, accountId, hostMode: "local_hosted", needsDisasterRecovery: false });
  db.close();
  return startAgentHostDaemon({
    keyStore: makeMemoryHostKeyStore(key),
    ...daemonOpts,
    dbPath,
    gatewayUrl: gateway.httpBaseUrl,
  });
}

export interface SouthConnection {
  readonly ws: WebSocket;
  readonly nonce: string;
  readonly frames: { readonly type: string; readonly [field: string]: unknown }[];
  readonly closed: Promise<{ readonly code: number; readonly reason: string }>;
  readonly send: (frame: object) => void;
}

/** 手工操作的南向连接，用于伪造和重放。返回时网关已出题，尚未应答。 */
export async function openSouthConnection(
  gateway: Pick<TestGateway, "wsBaseUrl" | "httpBaseUrl">,
  pool: "control" | "data",
  routedAgentId?: string,
): Promise<SouthConnection & {
  readonly sign: (key: HostKey, claims: Partial<SouthProofClaims> & { agentId: string }) => Promise<string>;
}> {
  const query = routedAgentId === undefined ? "" : `?agentId=${encodeURIComponent(routedAgentId)}`;
  const ws = new WebSocket(`${gateway.wsBaseUrl}/southbound/${pool}${query}`);
  const frames: SouthConnection["frames"] = [];
  const closed = new Promise<{ code: number; reason: string }>((resolve) =>
    ws.once("close", (code, reason) => resolve({ code, reason: String(reason) })),
  );
  const nonce = await new Promise<string>((resolve, reject) => {
    ws.once("error", reject);
    ws.on("message", (raw) => {
      const frame = JSON.parse(String(raw)) as SouthConnection["frames"][number];
      frames.push(frame);
      if (frame.type === "SOUTH_CHALLENGE") resolve(String(frame["nonce"]));
    });
  });
  ws.on("error", () => {});
  return {
    ws,
    nonce,
    frames,
    closed,
    send: (frame) => ws.send(JSON.stringify(frame)),
    sign: (key, claims) =>
      signWithHostKey(key, AGENT_JWS_TYPE.southProof, "kid", {
        aud: gatewayAudience(gateway.httpBaseUrl),
        pool: pool === "control" ? "control" : "forward",
        nonce,
        workerBootId: "wboot_test",
        ...claims,
      }),
  };
}
