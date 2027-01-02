/**
 * 南向握手（规范 §6.6 第 5 点）：网关出题，宿主机签名。Control 与 Data 连接共用。
 *
 * 通过之前不写库、不登记路由、不分配连接代次；通过之后身份属于连接，后续帧不再自报。
 */
import { randomBytes } from "node:crypto";
import type { WebSocket } from "ws";

import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";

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

type HandshakeSocketEvent =
  | { readonly kind: "message"; readonly raw: string }
  | { readonly kind: "closed" };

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

export interface SouthHandshakeOptions<Hello extends { readonly type: string; readonly proof: string }> {
  readonly registry: AgentRegistry;
  readonly pool: SouthProofClaims["pool"];
  readonly helloType: Hello["type"];
  readonly audience: string;
  readonly timers: Timers;
  readonly timeoutMs?: number;
  /** 边缘层选路用的提示；不作为身份依据，但必须与签名一致。 */
  readonly routedAgentId: string | null;
  readonly onAccepted: (identity: SouthIdentity, hello: Hello, nonce: string) => Promise<void> | void;
  readonly onRejected: (reason: string) => void;
  readonly onSettled?: () => void;
}

const MAX_HANDSHAKE_QUEUE_EVENTS = 8;

/**
 * 构造纯 Effect 南向握手程序：调用方通过自身 `ManagedRuntime` + `FiberSet` / `Scope` 托管，
 * 服务关闭时自动中断在途握手并摘除全部 WS 监听器。
 */
export function makeSouthHandshakeEffect<Hello extends { readonly type: string; readonly proof: string }>(
  ws: WebSocket,
  opts: SouthHandshakeOptions<Hello>,
): Effect.Effect<void, never> {
  const nonce = randomBytes(32).toString("base64url");
  const timeoutMs = opts.timeoutMs ?? HANDSHAKE_TIMEOUT_MS;
  const reject = (err: unknown): void => opts.onRejected(closeSouthSocket(ws, err));

  // 握手阶段在独立 Scope 内运行：离开 Scope 时自动摘除全部 WS 监听器并中止早到帧守卫，
  // 因此进入 onAccepted 后从结构上不可能残留握手拦截器（根治 S1）。
  const handshakePhase = Effect.scoped(
    Effect.gen(function* () {
      const events = yield* Queue.bounded<HandshakeSocketEvent>(MAX_HANDSHAKE_QUEUE_EVENTS);
      yield* Effect.acquireRelease(
        Effect.sync(() => {
          const onMessage = (raw: unknown): void => {
            if (!Queue.offerUnsafe(events, { kind: "message", raw: String(raw) })) {
              ws.close(1008, "HANDSHAKE_INCOMPLETE");
              opts.onRejected("HANDSHAKE_INCOMPLETE");
            }
          };
          const onClose = (): void => {
            Queue.offerUnsafe(events, { kind: "closed" });
          };
          ws.on("message", onMessage);
          ws.once("close", onClose);
          return { onMessage, onClose };
        }),
        ({ onMessage, onClose }) =>
          Effect.sync(() => {
            ws.off("message", onMessage);
            ws.off("close", onClose);
          }),
      );

      yield* Effect.sync(() => {
        ws.send(JSON.stringify({ type: "SOUTH_CHALLENGE", nonce } satisfies SouthboundChallengeFrame));
      });

      const firstEvent = yield* Queue.take(events).pipe(
        Effect.timeoutOption(`${timeoutMs} millis`),
      );
      if (firstEvent._tag === "None") {
        ws.close(1008, "HANDSHAKE_TIMEOUT");
        opts.onRejected("HANDSHAKE_TIMEOUT");
        return null;
      }
      if (firstEvent.value.kind === "closed") {
        return null;
      }

      const decoded = decodeSouthHelloEnvelope(firstEvent.value.raw, MAX_HELLO_BYTES);
      if (!decoded.ok) {
        if (decoded.code === "FRAME_TOO_LARGE") {
          ws.close(1009, "HELLO_TOO_LARGE");
          opts.onRejected("HELLO_TOO_LARGE");
        } else if (decoded.code === "MALFORMED_JSON") {
          ws.close(1007, "MALFORMED_JSON");
          opts.onRejected("MALFORMED_JSON");
        } else {
          reject(invalidProof());
        }
        return null;
      }
      const hello = decoded.value as unknown as Hello;

      // 通过之前不接受任何其他帧：随 Scope 结束自动中断。
      yield* Effect.forkScoped(
        Effect.gen(function* () {
          const next = yield* Queue.take(events);
          if (next.kind === "message") {
            ws.close(1008, "HANDSHAKE_INCOMPLETE");
            opts.onRejected("HANDSHAKE_INCOMPLETE");
          }
        }),
      );

      if (hello.type !== opts.helloType) {
        return yield* Effect.fail(invalidProof());
      }
      const identity = yield* Effect.tryPromise({
        try: () => verifySouthProof({ ...opts, proof: hello.proof, nonce }),
        catch: (err) => err,
      });
      if (opts.routedAgentId !== null && opts.routedAgentId !== identity.agentId) {
        return yield* Effect.fail(invalidProof());
      }
      const buffered = yield* Queue.clear(events);
      if (buffered.some((ev) => ev.kind === "message")) {
        ws.close(1008, "HANDSHAKE_INCOMPLETE");
        opts.onRejected("HANDSHAKE_INCOMPLETE");
        return null;
      }
      return { identity, hello };
    }),
  );

  return Effect.gen(function* () {
    const verified = yield* handshakePhase;
    if (!verified || ws.readyState !== ws.OPEN) return;
    yield* Effect.tryPromise({
      try: () => Promise.resolve(opts.onAccepted(verified.identity, verified.hello, nonce)),
      catch: (err) => err,
    });
  }).pipe(
    Effect.catch((err) => Effect.sync(() => reject(err))),
    Effect.ensuring(Effect.sync(() => opts.onSettled?.())),
    Effect.provideService(Clock.Clock, opts.timers.clock),
  );
}

export function startSouthHandshake<Hello extends { readonly type: string; readonly proof: string }>(
  ws: WebSocket,
  opts: SouthHandshakeOptions<Hello> & {
    readonly fork: (effect: Effect.Effect<void, never>) => Fiber.Fiber<void, never> | null;
  },
): Fiber.Fiber<void, never> | null {
  const fiber = opts.fork(makeSouthHandshakeEffect(ws, opts));
  if (fiber === null) {
    ws.close(WS_CLOSE_TRY_AGAIN_LATER, "GATEWAY_DRAINING");
    opts.onRejected("GATEWAY_DRAINING");
    opts.onSettled?.();
  }
  return fiber;
}
