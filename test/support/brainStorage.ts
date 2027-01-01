/** 大脑数据的存放处：真实的元数据服务，加上内存里的对象存储。 */
import type { AddressInfo } from "node:net";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import type { TestContext } from "node:test";

import { startCloudfsMetadata } from "@starlink/cloudfs-metadata";
import { sessionToken } from "@starlink/cloudfs-metadata/sessionToken";
import { makeFakeObjectStore } from "@starlink/gateway-testkit/objectStore";

const SECRET = "m".repeat(32);

export async function openBrainStorage(t: TestContext) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "brain-storage-"));
  const metadata = await startCloudfsMetadata({ dbPath: path.join(dir, "db.sqlite"), secret: SECRET });
  const { server, keys: objects, requests, faults } = makeFakeObjectStore();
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
