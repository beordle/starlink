/**
 * 云端编排方的服务身份（规范 §6.6 第 4 点）。
 *
 * 与用户令牌用同样的方式验证，但签发方与受众必须独立：用户令牌不能启动 Agent，
 * 编排方令牌也不能代表任何用户。
 */
import type * as Effect from "effect/Effect";

import { type ProtocolInvariantError } from "@starlink/gateway-contracts";

import { makeJwtVerifier, type JwtIssuerConfig } from "@starlink/access-tokens";

export interface OrchestratorPrincipal {
  readonly orchestratorId: string;
}

export interface OrchestratorAuthenticator {
  readonly authenticate: (
    accessToken: string,
  ) => Effect.Effect<OrchestratorPrincipal, ProtocolInvariantError>;
}

export function makeJwtOrchestratorAuthenticator(
  opts: JwtIssuerConfig & {
    /** 账号系统的配置，仅用于确认两者没有混用。 */
    readonly clientAuth: Pick<JwtIssuerConfig, "issuer" | "audience">;
  },
): OrchestratorAuthenticator {
  if (opts.issuer === opts.clientAuth.issuer || opts.audience === opts.clientAuth.audience) {
    throw new Error("Orchestrator tokens must use a different issuer and audience from user tokens");
  }
  return { authenticate: makeJwtVerifier(opts, (orchestratorId) => ({ orchestratorId })) };
}
