/**
 * 单机真实多进程集群的节点守护进程（OS Process #5 / #6）：
 *
 * 运行真实的 `@starlink/vmia-node` `startNodeAgent`，其 `BrainRunner` 实现为：
 * 1. 按 `BrainSecrets.storage` 与真实 `cloudfs-metadata/bin.ts`（HTTP `open` / `packs` / `commits`）
 *    及本地 HTTP S3 对象存储同步 `host.sqlite` 快照（完整覆盖任期 fencing `409 stale_term`）；
 * 2. 拉起真实的 `packages/agent-host-runtime/bin.ts` 独立 OS 子进程作为大脑（`--exec-on machine`）；
 * 3. 在 stdout 输出结构化事件（`NODE_WORKER_READY` / `BRAIN_SPAWNED` / `BRAIN_READY` / `BRAIN_NOTICE`
 *    / `BRAIN_SNAPSHOT` / `BRAIN_EXITED`），供集群测试精确追踪每个大脑真实 PID、直连/中转路径与 `/proc` 审计。
 */
import { spawn, type ChildProcess } from "node:child_process";
import { createHash } from "node:crypto";
import * as fs from "node:fs";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";

import type { BrainSecrets } from "@starlink/gateway-contracts";
import { startNodeAgent, type BrainRunner } from "@starlink/vmia-node";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT_DIR = path.resolve(__dirname, "../..");
const HOST_BIN = path.resolve(ROOT_DIR, "packages/agent-host-runtime/bin.ts");

function getArg(flag: string, fallback = ""): string {
  const idx = process.argv.indexOf(flag);
  return idx !== -1 && process.argv[idx + 1] ? process.argv[idx + 1]! : fallback;
}

function requireArg(flag: string): string {
  const value = getArg(flag);
  if (!value) throw new Error(`Missing required ${flag}`);
  return value;
}

const nodeId = requireArg("--node-id");
const orchestratorUrl = requireArg("--orchestrator");
const nodeToken = requireArg("--node-token");
const stateDir = requireArg("--state-dir");
const gatewayUrl = requireArg("--gateway");
const codexPath = requireArg("--codex");
const capacity = Number(getArg("--capacity", "4"));
const endpointOrigin = getArg("--endpoint-origin", "");
const extraCaCert = getArg("--extra-ca-cert", "");
const snapshotIntervalMs = Number(getArg("--snapshot-interval-ms", "250"));

fs.mkdirSync(stateDir, { recursive: true });

function emit(tag: string, payload: Record<string, unknown>): void {
  process.stdout.write(`${tag} ${JSON.stringify({ nodeId, ...payload })}\n`);
}

interface CloudfsSessionState {
  readonly dataSession: string;
  readonly storage: BrainSecrets["storage"];
  term: string;
  version: bigint;
  nextPackId: bigint;
  lastPackId: string | null;
  lastDigest: string | null;
  fenced: boolean;
}

async function openAndRestoreSession(
  dataSession: string,
  storage: BrainSecrets["storage"],
  targetDbPath: string,
): Promise<CloudfsSessionState> {
  const authHeader = { Authorization: `Bearer ${storage.metadataToken}` };
  const openRes = await fetch(`${storage.metadataUrl}/sessions/${dataSession}/open`, {
    method: "POST",
    headers: authHeader,
    body: "{}",
  });
  if (!openRes.ok) {
    throw new Error(`cloudfs open failed (${openRes.status}): ${await openRes.text()}`);
  }
  const opened = (await openRes.json()) as {
    term: string;
    version: string;
    pack_count: number;
  };
  let version = BigInt(opened.version);
  let lastPackId: string | null = null;
  let lastDigest: string | null = null;
  let nextPackId = version + 1n;

  if (version > 0n && opened.pack_count > 0) {
    const packsRes = await fetch(
      `${storage.metadataUrl}/sessions/${dataSession}/versions/${opened.version}/packs?first=0&count=1000`,
      { headers: authHeader },
    );
    if (packsRes.ok) {
      const body = (await packsRes.json()) as {
        packs: { id: string; key?: string; digest?: string }[];
      };
      const latest = body.packs.at(-1);
      if (latest) {
        lastPackId = latest.id;
        lastDigest = latest.digest ?? null;
        nextPackId = BigInt(latest.id) + 1n;
        const objectKey =
          latest.key ?? `${storage.prefix}/${dataSession}/${BigInt(latest.id).toString(16).padStart(16, "0")}`;
        const objRes = await fetch(`${storage.objectsUrl}/${objectKey}`);
        if (objRes.ok) {
          const bytes = Buffer.from(await objRes.arrayBuffer());
          fs.writeFileSync(targetDbPath, bytes);
          emit("BRAIN_RESTORED", {
            dataSession,
            term: opened.term,
            version: opened.version,
            bytes: bytes.byteLength,
            packId: latest.id,
          });
        }
      }
    }
  }

  return {
    dataSession,
    storage,
    term: opened.term,
    version,
    nextPackId,
    lastPackId,
    lastDigest,
    fenced: false,
  };
}

async function flushSnapshot(
  session: CloudfsSessionState,
  dbPath: string,
  launchDir: string,
): Promise<void> {
  if (session.fenced || !fs.existsSync(dbPath)) return;
  const snapFile = path.join(launchDir, `snap-${Date.now()}-${Math.random().toString(16).slice(2)}.sqlite`);
  try {
    const db = new DatabaseSync(dbPath);
    try {
      db.exec("PRAGMA busy_timeout = 500;");
      db.exec(`VACUUM INTO '${snapFile.replace(/'/g, "''")}';`);
    } finally {
      db.close();
    }
    const bytes = fs.readFileSync(snapFile);
    const digest = createHash("sha256").update(bytes).digest("hex");
    if (digest === session.lastDigest) return;

    const packId = session.nextPackId;
    const hexId = packId.toString(16).padStart(16, "0");
    const objectKey = `${session.storage.prefix}/${session.dataSession}/${hexId}`;

    const putRes = await fetch(`${session.storage.objectsUrl}/${objectKey}`, {
      method: "PUT",
      headers: { "Content-Type": "application/octet-stream" },
      body: bytes,
    });
    if (!putRes.ok) return;

    const commitRes = await fetch(
      `${session.storage.metadataUrl}/sessions/${session.dataSession}/commits`,
      {
        method: "POST",
        headers: {
          Authorization: `Bearer ${session.storage.metadataToken}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({
          term: session.term,
          base_version: session.version.toString(),
          commit: packId.toString(),
          log_position: String(bytes.byteLength),
          added: {
            id: packId.toString(),
            key: objectKey,
            size: String(bytes.byteLength),
            digest,
          },
          removed: session.lastPackId ? [session.lastPackId] : [],
        }),
      },
    );
    if (commitRes.status === 409) {
      session.fenced = true;
      emit("BRAIN_SNAPSHOT_FENCED", {
        dataSession: session.dataSession,
        term: session.term,
      });
      return;
    }
    if (!commitRes.ok) return;
    const committed = (await commitRes.json()) as { version: string };
    session.version = BigInt(committed.version);
    session.lastPackId = packId.toString();
    session.lastDigest = digest;
    session.nextPackId = packId + 1n;
    emit("BRAIN_SNAPSHOT", {
      dataSession: session.dataSession,
      term: session.term,
      version: committed.version,
      bytes: bytes.byteLength,
    });
  } catch {
    // 并发写库或临时网络抖动时下次节拍再同步
  } finally {
    try {
      fs.rmSync(snapFile, { force: true });
    } catch {
      // ignore
    }
  }
}

interface RunningBrain {
  readonly launchId: string;
  readonly dataSession: string;
  readonly launchDir: string;
  readonly dbPath: string;
  child: ChildProcess | null;
  session: CloudfsSessionState | null;
  snapshotTimer: ReturnType<typeof setInterval> | null;
  snapshotInFlight: boolean;
  exited: boolean;
}

const brains = new Map<string, RunningBrain>();

function waitChildExit(child: ChildProcess, timeoutMs = 2_500): Promise<void> {
  if (child.exitCode !== null || child.signalCode !== null) return Promise.resolve();
  return new Promise((resolve) => {
    const t = setTimeout(() => {
      try {
        child.kill("SIGKILL");
      } catch {
        // already dead
      }
      resolve();
    }, timeoutMs);
    child.once("exit", () => {
      clearTimeout(t);
      resolve();
    });
  });
}

const runner: BrainRunner = {
  list: () =>
    [...brains.values()].map((b) => ({
      launchId: b.launchId,
      state: b.exited ? ("exited" as const) : ("running" as const),
    })),

  start: async ({ launchId, dataSession }, fetchSecrets) => {
    const launchDir = path.join(stateDir, launchId);
    const workspaceDir = path.join(launchDir, "workspace");
    const dbPath = path.join(launchDir, "host.sqlite");
    const grantFile = path.join(launchDir, "grant");
    const keyFile = path.join(launchDir, "key.json");
    fs.mkdirSync(workspaceDir, { recursive: true });

    const entry: RunningBrain = {
      launchId,
      dataSession,
      launchDir,
      dbPath,
      child: null,
      session: null,
      snapshotTimer: null,
      snapshotInFlight: false,
      exited: false,
    };
    brains.set(launchId, entry);

    try {
      const secrets = await fetchSecrets();
      entry.session = await openAndRestoreSession(dataSession, secrets.storage, dbPath);
      fs.writeFileSync(grantFile, secrets.launchGrant, { mode: 0o600 });

      const args = [
        "--no-warnings",
        HOST_BIN,
        "--gateway",
        gatewayUrl,
        "--db",
        dbPath,
        "--workspace",
        workspaceDir,
        "--launch-grant-file",
        grantFile,
        "--key-file",
        keyFile,
        "--exec-on",
        "machine",
        "--codex",
        codexPath,
        "--acp-cmd",
        codexPath,
        "--acp-args-json",
        JSON.stringify(["acp"]),
      ];
      if (endpointOrigin) {
        args.push("--endpoint-origin", endpointOrigin);
      }

      const env: NodeJS.ProcessEnv = {
        ...process.env,
        ...secrets.engineEnv,
      };
      if (extraCaCert) {
        env["NODE_EXTRA_CA_CERTS"] = extraCaCert;
      }

      const child = spawn(process.execPath, args, {
        stdio: ["ignore", "pipe", "pipe"],
        env,
      });
      entry.child = child;
      emit("BRAIN_SPAWNED", {
        launchId,
        dataSession,
        pid: child.pid ?? 0,
        dbPath,
      });

      let outBuf = "";
      const startSnapshotLoop = (): void => {
        if (entry.exited || entry.snapshotTimer) return;
        entry.snapshotTimer = setInterval(() => {
          if (entry.exited || entry.snapshotInFlight || !entry.session) return;
          entry.snapshotInFlight = true;
          void flushSnapshot(entry.session, entry.dbPath, entry.launchDir).finally(() => {
            entry.snapshotInFlight = false;
          });
        }, snapshotIntervalMs);
      };
      child.stdout.setEncoding("utf8").on("data", (chunk: string) => {
        outBuf += chunk;
        const lines = outBuf.split("\n");
        outBuf = lines.pop() ?? "";
        for (const raw of lines) {
          const line = raw.trim();
          if (line.startsWith("HOST_READY ")) {
            try {
              const info = JSON.parse(line.slice("HOST_READY ".length)) as Record<string, unknown>;
              emit("BRAIN_READY", { launchId, dataSession, ...info });
            } catch {
              // ignore
            }
            startSnapshotLoop();
          }
        }
      });

      let errBuf = "";
      child.stderr.setEncoding("utf8").on("data", (chunk: string) => {
        errBuf += chunk;
        const lines = errBuf.split("\n");
        errBuf = lines.pop() ?? "";
        for (const raw of lines) {
          const line = raw.trim();
          if (line.startsWith("HOST_NOTICE ")) {
            const rest = line.slice("HOST_NOTICE ".length);
            const sep = rest.indexOf(": ");
            const code = sep === -1 ? rest : rest.slice(0, sep);
            const message = sep === -1 ? "" : rest.slice(sep + 2);
            emit("BRAIN_NOTICE", { launchId, dataSession, code, message });
          } else if (line) {
            process.stderr.write(`[${nodeId}/${launchId}] ${line}\n`);
          }
        }
      });

      child.once("exit", (code, signal) => {
        entry.exited = true;
        if (entry.snapshotTimer) {
          clearInterval(entry.snapshotTimer);
          entry.snapshotTimer = null;
        }
        emit("BRAIN_EXITED", {
          launchId,
          dataSession,
          pid: child.pid ?? 0,
          code,
          signal,
        });
      });
    } catch (err) {
      entry.exited = true;
      if (entry.snapshotTimer) {
        clearInterval(entry.snapshotTimer);
        entry.snapshotTimer = null;
      }
      throw err;
    }
  },

  stop: async (launchId) => {
    const entry = brains.get(launchId);
    if (!entry) return;
    if (entry.snapshotTimer) {
      clearInterval(entry.snapshotTimer);
      entry.snapshotTimer = null;
    }
    if (entry.child && entry.child.exitCode === null && entry.child.signalCode === null) {
      try {
        entry.child.kill("SIGTERM");
      } catch {
        // already dead
      }
      await waitChildExit(entry.child, 2_500);
    }
    entry.exited = true;
    if (entry.session) {
      await flushSnapshot(entry.session, entry.dbPath, entry.launchDir);
    }
  },

  forget: (launchId) => {
    const entry = brains.get(launchId);
    if (entry?.snapshotTimer) {
      clearInterval(entry.snapshotTimer);
      entry.snapshotTimer = null;
    }
    brains.delete(launchId);
  },
};

const agent = startNodeAgent({
  runner,
  orchestratorUrl,
  nodeId,
  nodeToken,
  capacity,
  onNotice: ({ code, message }) => emit("NODE_NOTICE", { code, message }),
});

emit("NODE_WORKER_READY", { pid: process.pid, capacity });

const shutdown = async (): Promise<void> => {
  await agent.close();
  for (const launchId of [...brains.keys()]) {
    await runner.stop(launchId).catch(() => {});
  }
  process.exit(0);
};

process.once("SIGTERM", () => void shutdown());
process.once("SIGINT", () => void shutdown());
