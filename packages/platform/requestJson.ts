import * as Effect from "effect/Effect";

import { ProtocolInvariantError } from "@starlink/gateway-contracts";

import { readBoundedFetchJson } from "./httpSecurity.ts";
import { Network } from "./index.ts";

const DEFAULT_MAX_RESPONSE_BYTES = 4 * 1024 * 1024;

/**
 * 调用本系统的一个 JSON 接口。对方明确拒绝时带回它的错误码；连不上、超时或应答不是合法受限 JSON 时为可重试的 `UNREACHABLE`。
 * 中断这个 Effect 就放弃请求。
 */
export const requestJson = <T>(
  url: string | URL,
  init: {
    readonly method: string;
    readonly token: string;
    readonly body?: object;
    readonly timeoutMs: number;
    readonly maxResponseBytes?: number;
  },
): Effect.Effect<T, ProtocolInvariantError, Network> =>
  Effect.gen(function* () {
    const network = yield* Network;
    const maxResponseBytes = init.maxResponseBytes ?? DEFAULT_MAX_RESPONSE_BYTES;
    const { ok, status, json } = yield* Effect.tryPromise({
      try: async (signal) => {
        const res = await network.fetch(url, {
          method: init.method,
          headers: { Authorization: `Bearer ${init.token}`, "Content-Type": "application/json" },
          redirect: "error",
          signal,
          ...(init.body && { body: JSON.stringify(init.body) }),
        });
        return { ok: res.ok, status: res.status, json: await readBoundedFetchJson(res, maxResponseBytes) };
      },
      catch: (err) => err,
    }).pipe(
      Effect.timeout(init.timeoutMs),
      Effect.mapError(
        (err) =>
          new ProtocolInvariantError("UNREACHABLE", err instanceof Error ? err.message : String(err), true),
      ),
    );
    if (ok) return json as T;
    const { code, message, retryable } = Object(json) as Partial<ProtocolInvariantError>;
    return yield* Effect.fail(
      new ProtocolInvariantError(
        code ?? `HTTP_${status}`,
        message ?? "Request refused",
        retryable ?? status >= 500,
      ),
    );
  });
