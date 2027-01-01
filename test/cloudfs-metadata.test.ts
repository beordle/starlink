/**
 * cloudfs 元数据服务（规范 §6.7 第 6 点）：谁能写、提交只生效一次、返回即已落盘。
 * 与真实 vmia 的配合另行手工验证；协议以 vmia 的 `tests/linux/cloudfs_servers.py` 为参考。
 */
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { test, type TestContext } from "node:test";

import { startCloudfsMetadata } from "@starlink/cloudfs-metadata";
import { sessionToken } from "@starlink/cloudfs-metadata/sessionToken";

const SECRET = "s".repeat(32);

const setUp = async (t: TestContext) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "cloudfs-metadata-"));
  const start = () => startCloudfsMetadata({ dbPath: path.join(dir, "db.sqlite"), secret: SECRET });
  let service = await start();
  t.after(async () => {
    await service.close();
    fs.rmSync(dir, { recursive: true, force: true });
  });
  const call = async (method: string, route: string, body?: unknown, token = sessionToken(SECRET, "ag")) => {
    const res = await fetch(`${service.url}/sessions/${route}`, {
      method,
      headers: { Authorization: `Bearer ${token}` },
      ...(body !== undefined && { body: JSON.stringify(body) }),
    });
    return { status: res.status, body: (await res.json()) as any };
  };
  const pack = (id: string) => ({ id, size: "18446744073709551615", flags: "1", blocks: "2", digest: "ab" });
  return {
    call,
    pack,
    open: async () => (await call("POST", "ag/open", {})).body,
    commit: (term: string, base: string, id: string, removed: string[] = []) =>
      call("POST", "ag/commits", {
        term,
        base_version: base,
        commit: `9${id}`,
        log_position: "18446744073709551615",
        added: pack(id),
        removed,
      }),
    packs: (version: string, query = "first=0&count=64") =>
      call("GET", `ag/versions/${version}/packs?${query}`),
    restart: async () => {
      await service.close();
      service = await start();
    },
  };
};

test("接管之后旧写者不能再提交；它在接管前成功、只是丢了应答的那次仍得到成功", async (t) => {
  const s = await setUp(t);
  const first = await s.open();
  assert.deepEqual(first, {
    term: "1",
    version: "0",
    committed_term: "0",
    log_position: "0",
    pack_count: 0,
  });
  assert.deepEqual(await s.commit("1", "0", "1"), { status: 200, body: { version: "1" } });
  const second = await s.open();
  assert.deepEqual([second.term, second.version, second.pack_count], ["2", "1", 1]);

  assert.deepEqual(await s.commit("1", "0", "1"), { status: 200, body: { version: "1" } });
  assert.deepEqual(await s.commit("1", "1", "2"), { status: 409, body: { error: "stale_term" } });
  assert.deepEqual(await s.commit("2", "0", "2"), { status: 409, body: { error: "stale_version" } });
  assert.deepEqual(await s.commit("2", "1", "2"), { status: 200, body: { version: "2" } });
});

test("提交后重启，清单、顺序与 64 位整数原样保留；只能读当前版本", async (t) => {
  const s = await setUp(t);
  await s.open();
  await s.commit("1", "0", "1");
  await s.commit("1", "1", "2");
  await s.commit("1", "2", "3", ["1"]);
  await s.restart();
  assert.deepEqual((await s.packs("3")).body, { packs: [s.pack("2"), s.pack("3")] });
  assert.deepEqual((await s.packs("3", "first=1&count=1")).body, { packs: [s.pack("3")] });
  assert.equal((await s.packs("2")).body.error, "stale_version");
  const reopened = await s.open();
  assert.deepEqual(
    [reopened.term, reopened.committed_term, reopened.log_position],
    ["2", "1", "18446744073709551615"],
  );
});

test("令牌只对一个会话有效；无效请求不会被误认为会话已被接管", async (t) => {
  const s = await setUp(t);
  assert.equal((await s.call("POST", "other/open", {})).status, 401);
  assert.equal((await s.call("POST", "ag/open", {}, "x")).status, 401);
  assert.equal((await s.call("POST", "ag/commits", { term: 1 })).status, 400);
  assert.equal((await s.call("POST", "ag/commits", "x".repeat(300_000))).status, 413);
  assert.equal((await s.packs("0", "first=-1&count=1")).status, 400);
  assert.equal((await s.call("GET", "ag/nothing")).status, 404);
  assert.equal((await s.open()).term, "1");
  await assert.rejects(startCloudfsMetadata({ dbPath: ":memory:", secret: "short" }), /32 bytes/);
});
