/**
 * 删除一台云端 Agent 的全部数据（规范 §6.7 第 7 点，模型 `specs/deletion.qnt`）。不可恢复。
 *
 * 何时可以删由调用方判断。顺序不能颠倒：先让元数据服务永久结束会话，此后任何大脑（包括失联节点上
 * 还活着的）都不能再打开或提交，再删对象。中途失败时整个重做即可。
 */
import { AwsClient } from "aws4fetch";
import * as Context from "effect/Context";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { endSessionToken } from "@starlink/cloudfs-metadata/sessionToken";
import type { BrainStorage } from "@starlink/gateway-contracts";
import { Network } from "@starlink/platform";
import { readBoundedFetchText } from "@starlink/platform/httpSecurity";

const REQUEST_TIMEOUT_MS = 30_000;
const MAX_OBJECT_STORAGE_RESPONSE_BYTES = 4 * 1024 * 1024;
/** 空正文的 SHA-256；部分兼容 S3 的服务不接受不签正文。 */
const EMPTY_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const PLAIN_NAME = /^[A-Za-z0-9_-][A-Za-z0-9._-]*$/;

export class BrainDataError extends Data.TaggedError("BrainDataError")<{ readonly message: string }> {}

export class BrainData extends Context.Service<
  BrainData,
  { readonly erase: (session: string) => Effect.Effect<void, BrainDataError> }
>()("@starlink/agent-orchestrator/BrainData") {}

const fail = (message: string): Effect.Effect<never, BrainDataError> =>
  Effect.fail(new BrainDataError({ message }));

export const brainDataLayer = ({
  metadataSecret,
  ...storage
}: BrainStorage & { readonly metadataSecret: string }): Layer.Layer<BrainData, never, Network> =>
  Layer.effect(
    BrainData,
    Effect.map(Network, (network) => {
      const { metadataUrl, objectsUrl, region, accessKey, secretKey, sessionToken } = storage;
      const signer = new AwsClient({
        accessKeyId: accessKey,
        secretAccessKey: secretKey,
        sessionToken,
        region,
        service: "s3",
      });
      const request = (send: (signal: AbortSignal) => Promise<Response>) =>
        Effect.tryPromise(async (signal) => {
          const res = await send(signal);
          return {
            ok: res.ok,
            status: res.status,
            text: await readBoundedFetchText(res, MAX_OBJECT_STORAGE_RESPONSE_BYTES),
          };
        }).pipe(
          Effect.timeout(REQUEST_TIMEOUT_MS),
          Effect.catch((err) => fail(String(err.cause ?? err.message))),
        );

      const callObjects = (method: string, url: string) =>
        Effect.gen(function* () {
          const { ok, status, text } = yield* request(async (signal) => {
            const signed = await signer.sign(url, { method, headers: { "X-Amz-Content-Sha256": EMPTY_SHA256 } });
            return network.fetch(signed.url, { method, headers: signed.headers, redirect: "error", signal });
          });
          if (!ok) return yield* fail(`Object storage answered ${status} to ${method}: ${text.slice(0, 200)}`);
          return text;
        });

      const listObjects = (directory: string) =>
        Effect.gen(function* () {
          // 参数按名字排序：有的服务不重新排序就核对签名。
          const xml = yield* callObjects(
            "GET",
            `${objectsUrl}/?marker=&prefix=${encodeURIComponent(directory)}`,
          );
          // 列举失败不能当作“已经没有了”。
          if (!/<ListBucketResult[\s>]/.test(xml)) return yield* fail("Object storage did not return a listing");
          const keys = [...xml.matchAll(/<Key>([^<]*)<\/Key>/g)].map((match) => match[1]!);
          const foreign = keys.find(
            (key) => !key.startsWith(directory) || !PLAIN_NAME.test(key.slice(directory.length)),
          );
          if (foreign !== undefined) return yield* fail(`Refusing to delete unexpected object "${foreign}"`);
          return keys;
        });

      const erase = (session: string) =>
        Effect.gen(function* () {
          // 对象名的范围只由这两个名字决定，任何一个不寻常都可能圈进别人的数据。
          if (!PLAIN_NAME.test(session) || !storage.prefix.split("/").every((part) => PLAIN_NAME.test(part))) {
            return yield* fail(`Refusing to delete objects of "${storage.prefix}/${session}"`);
          }
          const ended = yield* request((signal) =>
            network.fetch(`${metadataUrl}/sessions/${session}`, {
              method: "DELETE",
              headers: { Authorization: `Bearer ${endSessionToken(metadataSecret, session)}` },
              redirect: "error",
              signal,
            }),
          );
          if (!ended.ok) return yield* fail(`Metadata service answered ${ended.status}`);

          // 每次列出开头的一页，删到列不出为止。
          const directory = `${storage.prefix}/${session}/`;
          for (let keys = yield* listObjects(directory); keys.length > 0; keys = yield* listObjects(directory)) {
            for (const key of keys) yield* callObjects("DELETE", `${objectsUrl}/${key}`);
          }
        });
      return { erase };
    }),
  );
