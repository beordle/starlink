/**
 * 删除一台云端 Agent 的全部数据（规范 §6.7 第 7 点，模型 `specs/deletion.qnt`）。不可恢复。
 *
 * 何时可以删由调用方判断。顺序不能颠倒：先让元数据服务永久结束会话，此后任何大脑（包括失联节点上
 * 还活着的）都不能再打开或提交，再删对象。中途失败时整个重做即可。
 */
import { AwsClient } from "aws4fetch";

import { endSessionToken } from "@starlink/cloudfs-metadata/sessionToken";
import type { BrainStorage } from "@starlink/gateway-contracts";

const REQUEST_TIMEOUT_MS = 30_000;
/** 空正文的 SHA-256；部分兼容 S3 的服务不接受不签正文。 */
const EMPTY_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const PLAIN_NAME = /^[A-Za-z0-9_-][A-Za-z0-9._-]*$/;

export async function deleteBrainData(
  { metadataSecret, ...storage }: BrainStorage & { readonly metadataSecret: string },
  session: string,
  stopping: AbortSignal,
): Promise<void> {
  const signal = (): AbortSignal => AbortSignal.any([stopping, AbortSignal.timeout(REQUEST_TIMEOUT_MS)]);
  const { metadataUrl, objectsUrl, region, accessKey, secretKey, sessionToken } = storage;
  // 对象名的范围只由这两个名字决定，任何一个不寻常都可能圈进别人的数据。
  if (!PLAIN_NAME.test(session) || !storage.prefix.split("/").every((part) => PLAIN_NAME.test(part))) {
    throw new Error(`Refusing to delete objects of "${storage.prefix}/${session}"`);
  }
  const ended = await fetch(`${metadataUrl}/sessions/${session}`, {
    method: "DELETE",
    headers: { Authorization: `Bearer ${endSessionToken(metadataSecret, session)}` },
    redirect: "error",
    signal: signal(),
  });
  if (!ended.ok) throw new Error(`Metadata service answered ${ended.status}`);

  const client = new AwsClient({
    accessKeyId: accessKey,
    secretAccessKey: secretKey,
    sessionToken,
    region,
    service: "s3",
    retries: 0,
  });
  const call = async (method: string, url: string): Promise<string> => {
    const res = await client.fetch(url, {
      method,
      headers: { "X-Amz-Content-Sha256": EMPTY_SHA256 },
      redirect: "error",
      signal: signal(),
    });
    const text = await res.text();
    if (!res.ok) throw new Error(`Object storage answered ${res.status} to ${method}: ${text.slice(0, 200)}`);
    return text;
  };

  const directory = `${storage.prefix}/${session}/`;
  const list = async (): Promise<string[]> => {
    // 参数按名字排序：有的服务不重新排序就核对签名。
    const xml = await call("GET", `${objectsUrl}/?marker=&prefix=${encodeURIComponent(directory)}`);
    // 列举失败不能当作“已经没有了”。
    if (!/<ListBucketResult[\s>]/.test(xml)) throw new Error("Object storage did not return a listing");
    return [...xml.matchAll(/<Key>([^<]*)<\/Key>/g)].map((match) => match[1]!);
  };
  // 每次列出开头的一页，删到列不出为止。
  for (let keys = await list(); keys.length > 0; keys = await list()) {
    const foreign = keys.find(
      (key) => !key.startsWith(directory) || !PLAIN_NAME.test(key.slice(directory.length)),
    );
    if (foreign !== undefined) throw new Error(`Refusing to delete unexpected object "${foreign}"`);
    for (const key of keys) await call("DELETE", `${objectsUrl}/${key}`);
  }
}
