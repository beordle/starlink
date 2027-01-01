/** 机器票据：网关签发，网关与机器用同一段代码验证（规范 §6.7 第 3 点）。 */
import { SignJWT, exportJWK, generateKeyPair, importJWK, jwtVerify, type JWK } from "jose";

import {
  MACHINE_TICKET_JWS_TYPE,
  MACHINE_TICKET_TTL_MS,
  ProtocolInvariantError,
  type AgentPublicJwk,
  type MachineTicketClaims,
} from "@starlink/gateway-contracts";

export interface MachineTicketSigner {
  readonly publicKey: AgentPublicJwk;
  readonly sign: (
    claims: Omit<MachineTicketClaims, "exp">,
    nowMs: number,
  ) => Promise<string>;
}

/** `privateJwk` 是 Ed25519 私钥；不提供则现场生成，只适合单副本网关。 */
export async function makeMachineTicketSigner(privateJwk?: JWK): Promise<MachineTicketSigner> {
  const jwk =
    privateJwk ??
    (await exportJWK((await generateKeyPair("EdDSA", { extractable: true })).privateKey));
  if (jwk.kty !== "OKP" || jwk.crv !== "Ed25519" || !jwk.x || !jwk.d) {
    throw new Error("Machine ticket key must be a private Ed25519 JWK");
  }
  const key = await importJWK(jwk, "EdDSA");
  return {
    publicKey: { kty: "OKP", crv: "Ed25519", x: jwk.x },
    sign: (claims, nowMs) =>
      new SignJWT({ ...claims })
        .setProtectedHeader({ alg: "EdDSA", typ: MACHINE_TICKET_JWS_TYPE })
        .setExpirationTime(new Date(nowMs + MACHINE_TICKET_TTL_MS))
        .sign(key),
  };
}

export async function verifyMachineTicket(
  ticket: string,
  opts: { readonly publicKey: AgentPublicJwk; readonly machineId: string; readonly nowMs: number },
): Promise<MachineTicketClaims> {
  try {
    const { payload } = await jwtVerify(ticket, await importJWK(opts.publicKey, "EdDSA"), {
      typ: MACHINE_TICKET_JWS_TYPE,
      audience: opts.machineId,
      algorithms: ["EdDSA"],
      requiredClaims: ["exp", "agentId", "bindingId", "workspaceDir", "authorityEpoch"],
      currentDate: new Date(opts.nowMs),
    });
    return payload as unknown as MachineTicketClaims;
  } catch {
    throw new ProtocolInvariantError(
      "MACHINE_TICKET_INVALID",
      "Machine ticket is invalid, expired or meant for another machine",
      true,
    );
  }
}

/** 从 `Authorization: Bearer` 取出票据；没有时返回空串，由验票统一拒绝。 */
export const bearerTicket = (authorization: unknown): string =>
  /^Bearer (\S+)$/i.exec(typeof authorization === "string" ? authorization : "")?.[1] ?? "";
