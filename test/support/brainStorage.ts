/** 大脑数据的存放处：真实的元数据服务，加上内存里的对象存储（只实现用到的 S3 请求，每页 2 个）。 */
import * as http from "node:http";
import type { AddressInfo } from "node:net";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import type { TestContext } from "node:test";

import { startCloudfsMetadata } from "@starlink/cloudfs-metadata";
import { sessionToken } from "@starlink/cloudfs-metadata/sessionToken";

const SECRET = "m".repeat(32);
const PAGE = 2;

export async function openBrainStorage(t: TestContext) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "brain-storage-"));
  const metadata = await startCloudfsMetadata({ dbPath: path.join(dir, "db.sqlite"), secret: SECRET });
  const objects = new Set<string>();
  const requests: string[] = [];
  /** 返回正文就代替正常应答。 */
  const faults: { answer: ((request: string) => { status: number; body: string } | null) | null } = { answer: null };
  const server = http.createServer((req, res) => {
    const url = new URL(req.url!, "http://s3");
    const request = `${req.method} ${url.pathname.slice("/bucket/".length)}`;
    requests.push(request);
    const fault = faults.answer?.(request);
    if (fault) return res.writeHead(fault.status).end(fault.body);
    if (!req.headers.authorization?.startsWith("AWS4-HMAC-SHA256 Credential=ak/")) {
      return res.writeHead(403).end();
    }
    if (req.method === "DELETE") {
      objects.delete(request.slice("DELETE ".length));
      return res.writeHead(204).end();
    }
    const keys = [...objects].filter((key) => key.startsWith(url.searchParams.get("prefix")!)).sort();
    const contents = keys.slice(0, PAGE).map((key) => `<Contents><Key>${key}</Key></Contents>`);
    res.end(`<?xml version="1.0"?><ListBucketResult xmlns="x">${contents.join("")}</ListBucketResult>`);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(async () => {
    server.close();
    await metadata.close();
    fs.rmSync(dir, { recursive: true });
  });

  const call = async (session: string, method: string, route: string, body?: object) => {
    const res = await fetch(`${metadata.url}/sessions/${session}${route}`, {
      method,
      headers: { Authorization: `Bearer ${sessionToken(SECRET, session)}` },
      ...(body && { body: JSON.stringify(body) }),
    });
    return { status: res.status, body: (await res.json()) as any };
  };
  const commit = (session: string, term: string, version: number, id: number) =>
    call(session, "POST", "/commits", {
      term,
      base_version: String(version),
      commit: String(id),
      log_position: "0",
      added: { id: String(id) },
      removed: [],
    });
  return {
    options: {
      metadataSecret: SECRET,
      metadataUrl: metadata.url,
      objectsUrl: `http://127.0.0.1:${(server.address() as AddressInfo).port}/bucket`,
      region: "r1",
      prefix: "brains",
      accessKey: "ak",
      secretKey: "sk",
    },
    objects,
    requests,
    faults,
    call,
    commit,
    objectsOf: (session: string) => [...objects].filter((key) => key.startsWith(`brains/${session}/`)),
    open: async (session: string) => (await call(session, "POST", "/open", {})).status,
    /** 像大脑那样写入 `count` 个版本，返回任期。 */
    write: async (session: string, count: number): Promise<string> => {
      const { term } = (await call(session, "POST", "/open", {})).body as { term: string };
      for (let id = 1; id <= count; id++) {
        objects.add(`brains/${session}/${id.toString(16).padStart(16, "0")}`);
        await commit(session, term, id - 1, id);
      }
      return term;
    },
  };
}
