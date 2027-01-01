/** 编排方调用网关（规范 §6.6 第 4 点、§6.7 第 5 点）：自己签发短期令牌，网关只有公钥。 */
import { SignJWT, calculateJwkThumbprint, exportJWK, importPKCS8, type JWK } from "jose";
import { createPublicKey } from "node:crypto";

import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import type {
  CloudAgentStates,
  LaunchCreated,
  LaunchRequest,
  ProtocolInvariantError,
} from "@starlink/gateway-contracts";
import { Network } from "@starlink/platform";
import { requestJson } from "@starlink/platform/requestJson";

const TOKEN_TTL_SECONDS = 300;
const REQUEST_TIMEOUT_MS = 15_000;
/** 比网关最长的等待（25 秒）更久。 */
const LONG_POLL_TIMEOUT_MS = 40_000;

export class GatewayClient extends Context.Service<
  GatewayClient,
  {
    /** 状态与 `since` 不同，或等待期满时返回。 */
    readonly states: (since: string | null) => Effect.Effect<CloudAgentStates, ProtocolInvariantError>;
    readonly createAgent: (input: {
      readonly requestId: string;
      readonly accountId: string;
      readonly displayName?: string;
    }) => Effect.Effect<{ readonly agentId: string }, ProtocolInvariantError>;
    readonly createLaunch: (
      agentId: string,
      request: LaunchRequest,
    ) => Effect.Effect<LaunchCreated, ProtocolInvariantError>;
  }
>()("@starlink/agent-orchestrator/GatewayClient") {}

/** Ed25519 私钥（PKCS#8 PEM）对应的公钥集，交给网关的 `--orchestrator-jwks`。 */
export async function orchestratorJwks(privateKeyPem: string): Promise<{ readonly keys: readonly JWK[] }> {
  const jwk = await exportJWK(createPublicKey(privateKeyPem));
  return { keys: [{ ...jwk, kid: await calculateJwkThumbprint(jwk), alg: "EdDSA", use: "sig" }] };
}

/** 私钥无效时在启动时就报错。 */
export const gatewayClientLayer = (opts: {
  readonly gatewayUrl: string;
  readonly orchestratorId: string;
  readonly issuer: string;
  readonly audience: string;
  readonly privateKeyPem: string;
}): Layer.Layer<GatewayClient, never, Network> =>
  Layer.effect(
    GatewayClient,
    Effect.gen(function* () {
      const network = yield* Network;
      const key = yield* Effect.promise(() => importPKCS8(opts.privateKeyPem, "EdDSA"));
      const { kid } = (yield* Effect.promise(() => orchestratorJwks(opts.privateKeyPem))).keys[0]!;
      const call = <T>(method: string, route: string, timeoutMs: number, body?: object) =>
        Effect.gen(function* () {
          const nowSeconds = Math.floor((yield* Clock.currentTimeMillis) / 1_000);
          const token = yield* Effect.promise(() =>
            new SignJWT()
              .setProtectedHeader({ alg: "EdDSA", kid })
              .setIssuer(opts.issuer)
              .setAudience(opts.audience)
              .setSubject(opts.orchestratorId)
              .setIssuedAt(nowSeconds)
              .setExpirationTime(nowSeconds + TOKEN_TTL_SECONDS)
              .sign(key),
          );
          return yield* requestJson<T>(new URL(route, opts.gatewayUrl), { method, token, body, timeoutMs });
        }).pipe(Effect.provideService(Network, network));
      return {
        states: (since) =>
          call(
            "GET",
            `/v1/cloud-agents/state${since === null ? "" : `?since=${encodeURIComponent(since)}`}`,
            LONG_POLL_TIMEOUT_MS,
          ),
        createAgent: (input) => call("POST", "/v1/agents", REQUEST_TIMEOUT_MS, input),
        createLaunch: (agentId, request) =>
          call("POST", `/v1/agents/${encodeURIComponent(agentId)}/launches`, REQUEST_TIMEOUT_MS, request),
      };
    }),
  );
