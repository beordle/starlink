/**
 * 南向握手（规范 §6.6 第 5 点）：网关出题，宿主机签名。Control 与 Data 连接共用。
 *
 * 通过之前不写库、不登记路由、不分配连接代次；通过之后身份属于连接，后续帧不再自报。
 */
import { randomBytes } from "node:crypto";
import type { WebSocket } from "ws";

import {
  AGENT_JWS_TYPE,
  ProtocolInvariantError,
  WS_CLOSE_AGENT_ALREADY_RUNNING,
  WS_CLOSE_CREDENTIAL_REJECTED,
  WS_CLOSE_TRY_AGAIN_LATER,
  assertRoutingIdentifierBounds,
  isCredentialRejection,
  type SouthboundChallengeFrame,
  type SouthProofClaims,
} from "@starlink/gateway-contracts";

import type { Timers } from "@starlink/platform";
import { decodeSouthHelloEnvelope } from "@starlink/platform/wireSchemas";
import type { AgentRegistry } from "./agentRegistry.ts";
import { claimedCredentialId, invalidProof, verifyAgentJws } from "./agentSignatures.ts";

const HANDSHAKE_TIMEOUT_MS = 10_000;
const MAX_HELLO_BYTES = 8 * 1024;

export interface SouthIdentity {
  readonly agentId: string;
  readonly accountId: string;
  readonly credentialId: string;
  readonly workerBootId: string;
}

/** 关闭码决定宿主机是否放弃重连，因此控制面故障绝不能落入“凭证无效”。 */
export function closeSouthSocket(ws: WebSocket, err: unknown): string {
  if (!(err instanceof ProtocolInvariantError)) {
    ws.close(WS_CLOSE_TRY_AGAIN_LATER, "CONTROL_PLANE_UNAVAILABLE");
    return "CONTROL_PLANE_UNAVAILABLE";
  }
  const code = isCredentialRejection(err.code)
    ? WS_CLOSE_CREDENTIAL_REJECTED
    : err.code === "AGENT_ALREADY_RUNNING"
      ? WS_CLOSE_AGENT_ALREADY_RUNNING
      : err.retryable
        ? WS_CLOSE_TRY_AGAIN_LATER
        : 1008;
  ws.close(code, err.code);
  return err.code;
}

export async function verifySouthProof(input: {
  readonly registry: AgentRegistry;
  readonly proof: unknown;
  readonly pool: SouthProofClaims["pool"];
  readonly nonce: string;
  readonly audience: string;
}): Promise<SouthIdentity> {
  const credentialId = claimedCredentialId(input.proof);
  const { agent, publicKeyJwk } = input.registry.requireActiveCredential(credentialId);
  const claims = await verifyAgentJws(input.proof, {
    type: AGENT_JWS_TYPE.southProof,
    audience: input.audience,
    publicKey: publicKeyJwk,
  });
  const workerBootId = claims["workerBootId"];
  if (
    claims["nonce"] !== input.nonce ||
    claims["pool"] !== input.pool ||
    claims["agentId"] !== agent.agentId ||
    (input.pool === "machine") !== (agent.hostMode === "machine") ||
    typeof workerBootId !== "string"
  ) {
    throw invalidProof();
  }
  assertRoutingIdentifierBounds("workerBootId", workerBootId);
  return { agentId: agent.agentId, accountId: agent.accountId, credentialId, workerBootId };
}

export function startSouthHandshake<Hello extends { readonly type: string; readonly proof: string }>(
  ws: WebSocket,
  opts: {
    readonly registry: AgentRegistry;
    readonly pool: SouthProofClaims["pool"];
    readonly helloType: Hello["type"];
    readonly audience: string;
    readonly timers: Timers;
    /** 边缘层选路用的提示；不作为身份依据，但必须与签名一致。 */
    readonly routedAgentId: string | null;
    readonly onAccepted: (identity: SouthIdentity, hello: Hello, nonce: string) => Promise<void> | void;
    readonly onRejected: (reason: string) => void;
  },
): void {
  const nonce = randomBytes(32).toString("base64url");
  const reject = (err: unknown): void => opts.onRejected(closeSouthSocket(ws, err));
  const cancelTimeout = opts.timers.after(HANDSHAKE_TIMEOUT_MS, () => {
    ws.close(1008, "HANDSHAKE_TIMEOUT");
    opts.onRejected("HANDSHAKE_TIMEOUT");
  });
  ws.once("close", cancelTimeout);

  ws.once("message", (raw) => {
    cancelTimeout();
    const decoded = decodeSouthHelloEnvelope(String(raw), MAX_HELLO_BYTES);
    if (!decoded.ok) {
      if (decoded.code === "FRAME_TOO_LARGE") {
        ws.close(1009, "HELLO_TOO_LARGE");
      } else if (decoded.code === "MALFORMED_JSON") {
        ws.close(1007, "MALFORMED_JSON");
      } else {
        reject(invalidProof());
      }
      return;
    }
    const hello = decoded.value as unknown as Hello;
    // 通过之前不接受任何其他帧。
    const rejectEarlyFrame = (): void => ws.close(1008, "HANDSHAKE_INCOMPLETE");
    ws.on("message", rejectEarlyFrame);
    void (async () => {
      try {
        if (hello.type !== opts.helloType) throw invalidProof();
        const identity = await verifySouthProof({ ...opts, proof: hello.proof, nonce });
        if (opts.routedAgentId !== null && opts.routedAgentId !== identity.agentId) {
          throw invalidProof();
        }
        if (ws.readyState !== ws.OPEN) return;
        // 握手校验已通过，进入 onAccepted 之前即解除拦截，避免对端收到 WELCOME 后立刻发来的业务帧被误判。
        ws.off("message", rejectEarlyFrame);
        await opts.onAccepted(identity, hello, nonce);
      } catch (err) {
        reject(err);
      } finally {
        ws.off("message", rejectEarlyFrame);
      }
    })();
  });

  ws.send(JSON.stringify({ type: "SOUTH_CHALLENGE", nonce } satisfies SouthboundChallengeFrame));
}
