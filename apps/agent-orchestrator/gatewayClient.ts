/** 编排方调用网关（规范 §6.6 第 4 点、§6.7 第 5 点）：自己签发短期令牌，网关只有公钥。 */
import { SignJWT, calculateJwkThumbprint, exportJWK, importPKCS8, type JWK } from "jose";
import { createPublicKey } from "node:crypto";

import {
  ProtocolInvariantError,
  type CloudAgentStates,
  type LaunchCreated,
  type LaunchRequest,
} from "@starlink/gateway-contracts";

const TOKEN_TTL_SECONDS = 300;
const REQUEST_TIMEOUT_MS = 15_000;
/** 比网关最长的等待（25 秒）更久。 */
const LONG_POLL_TIMEOUT_MS = 40_000;

export interface GatewayClient {
  readonly states: (since: string | null, signal: AbortSignal) => Promise<CloudAgentStates>;
  readonly createAgent: (input: {
    readonly requestId: string;
    readonly accountId: string;
    readonly displayName?: string;
  }) => Promise<{ readonly agentId: string }>;
  readonly createLaunch: (agentId: string, request: LaunchRequest) => Promise<LaunchCreated>;
}

/** Ed25519 私钥（PKCS#8 PEM）对应的公钥集，交给网关的 `--orchestrator-jwks`。 */
export async function orchestratorJwks(privateKeyPem: string): Promise<{ readonly keys: readonly JWK[] }> {
  const jwk = await exportJWK(createPublicKey(privateKeyPem));
  return { keys: [{ ...jwk, kid: await calculateJwkThumbprint(jwk), alg: "EdDSA", use: "sig" }] };
}

export async function makeGatewayClient(opts: {
  readonly gatewayUrl: string;
  readonly orchestratorId: string;
  readonly issuer: string;
  readonly audience: string;
  readonly privateKeyPem: string;
}): Promise<GatewayClient> {
  const key = await importPKCS8(opts.privateKeyPem, "EdDSA");
  const { kid } = (await orchestratorJwks(opts.privateKeyPem)).keys[0]!;
  const call = async <T>(method: string, route: string, signal: AbortSignal, body?: object): Promise<T> => {
    const token = await new SignJWT()
      .setProtectedHeader({ alg: "EdDSA", kid })
      .setIssuer(opts.issuer)
      .setAudience(opts.audience)
      .setSubject(opts.orchestratorId)
      .setIssuedAt()
      .setExpirationTime(`${TOKEN_TTL_SECONDS}s`)
      .sign(key);
    const res = await fetch(new URL(route, opts.gatewayUrl), {
      method,
      headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
      redirect: "error",
      signal,
      ...(body && { body: JSON.stringify(body) }),
    });
    const json = (await res.json()) as T & Partial<ProtocolInvariantError>;
    if (res.ok) return json;
    throw new ProtocolInvariantError(
      json.code ?? `HTTP_${res.status}`,
      json.message ?? "Gateway rejected the request",
      json.retryable ?? res.status >= 500,
    );
  };
  const soon = (): AbortSignal => AbortSignal.timeout(REQUEST_TIMEOUT_MS);
  return {
    states: (since, signal) =>
      call(
        "GET",
        `/v1/cloud-agents/state${since === null ? "" : `?since=${encodeURIComponent(since)}`}`,
        AbortSignal.any([signal, AbortSignal.timeout(LONG_POLL_TIMEOUT_MS)]),
      ),
    createAgent: (input) => call("POST", "/v1/agents", soon(), input),
    createLaunch: (agentId, request) =>
      call("POST", `/v1/agents/${encodeURIComponent(agentId)}/launches`, soon(), request),
  };
}
