/**
 * `apps/machine-connector` — 让这台机器可以被大脑使用（规范 §6.7）。
 *
 * 向网关保持一条主动拨出的连接，因此不需要公网地址；也可以另开直连入口。两处到来的每条流都是一个大脑的执行连接：
 * 在本机验票，再接到这台 Agent 自己的 `exec-server`。这里不保存会话，也不理解执行协议。
 */
import * as path from "node:path";
import { randomUUID } from "node:crypto";
import { WebSocket } from "ws";

import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FiberHandle from "effect/FiberHandle";
import * as FiberSet from "effect/FiberSet";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Queue from "effect/Queue";
import * as Scope from "effect/Scope";

import { lockHostData, signWithHostKey, type HostKeyStore } from "@starlink/device-identity";
import {
  AGENT_JWS_TYPE,
  CODEX_VERSION_HEADER,
  CONTROL_PROTOCOL_VERSION,
  ENDPOINT_STREAM_PROTOCOL,
  ProtocolInvariantError,
  WS_CLOSE_CREDENTIAL_REJECTED,
  gatewayAudience,
  machineDirectOrigin,
  type AgentPublicJwk,
  type GatewayToMachineFrame,
  type MachineToGatewayFrame,
  type SouthProofClaims,
} from "@starlink/gateway-contracts";
import { openPlatform, platformLive, type PlatformLayer } from "@starlink/platform";
import { jitteredReconnectSchedule, makeBackoffStepper } from "@starlink/platform/schedules";
import { decodeGatewayToMachineFrame } from "@starlink/platform/wireSchemas";
import { bearerTicket, readCodexVersion, verifyMachineTicket } from "@starlink/machine-link";
import { makeLocalEndpointServer, type LocalRequestHead } from "@starlink/tunnel-forward/localEndpoint";
import type { InboundTunnelStream } from "@starlink/tunnel-forward/transport";
import { makeWebSocketTunnel } from "@starlink/tunnel-forward/webSocketTunnel";

import { BrainSessions, type Brain, type ExecProcess } from "./brainSessions.ts";
import { startDirectServer, type DirectListenOptions } from "./directServer.ts";
import { killLeftovers, startExecServer } from "./execServer.ts";
import { machineKeyStore, requireMachineIdentity } from "./identity.ts";

export {
  defaultStateDir,
  enrollMachine,
  machineKeyStore,
  readMachineIdentity,
  type MachineIdentity,
} from "./identity.ts";

const HANDSHAKE_TIMEOUT_MS = 15_000;
const MAX_FRAME_BYTES = 256 * 1024;
/** 高于网关自己的上限，使网关刚归还的名额不会因本机稍晚释放而被拒。 */
const MAX_BRAIN_STREAMS = 128;
const MAX_RECONNECT_DELAY_MS = 30_000;
/** 连接保持这么久才算恢复，否则继续加长重连间隔。 */
const STABLE_AFTER_MS = 60_000;

const STATUS_BY_CODE: Readonly<Record<string, number>> = {
  MACHINE_TICKET_INVALID: 401,
  MACHINE_ACCESS_DENIED: 403,
  MACHINE_PROTOCOL_MISMATCH: 409,
};

type ConnectorSocketEvent =
  | { readonly kind: "message"; readonly data: unknown; readonly isBinary: boolean }
  | { readonly kind: "closed"; readonly code: number; readonly reason: string };

type SessionOutcome =
  | { readonly kind: "closed"; readonly code: number; readonly reason: string }
  | { readonly kind: "timeout" }
  | { readonly kind: "handshake_failed" };

export interface MachineConnectorHandle {
  readonly machineId: string;
  readonly isConnected: () => boolean;
  /** 凭证被网关判定无效：已结束全部执行进程且不再重连，需要重新配对。 */
  readonly isCredentialRejected: () => boolean;
  readonly sessions: BrainSessions;
  /** 直连入口实际监听的端口。 */
  readonly directPort: number | null;
  readonly close: () => Promise<void>;
}

export async function startMachineConnector(opts: {
  readonly gatewayUrl: string;
  readonly stateDir: string;
  readonly keyStore?: HostKeyStore;
  readonly codexPath?: string;
  /** 提供后大脑可以不经网关直接连入。 */
  readonly direct?: DirectListenOptions;
  readonly abandonedAfterMs?: number;
  readonly reconnectDelayMs?: number;
  readonly onNotice?: (notice: { readonly code: string; readonly message: string }) => void;
  readonly platform?: PlatformLayer;
  /** 仅供测试替换执行进程，此时不需要 Codex。 */
  readonly executor?: {
    readonly version: string;
    readonly start: (brain: Brain) => Promise<ExecProcess>;
  };
}): Promise<MachineConnectorHandle> {
  const platform = opts.platform ?? platformLive;
  const runtime = ManagedRuntime.make(platform);
  const { timers, network } = await runtime.runPromise(openPlatform);
  const { machineId } = requireMachineIdentity(opts.stateDir);
  const keyStore = opts.keyStore ?? machineKeyStore(opts.stateDir);
  const directUrl = opts.direct && machineDirectOrigin(opts.direct.publicUrl);
  const codexPath = opts.codexPath ?? "codex";
  const executor = opts.executor ?? {
    version: await runtime.runPromise(readCodexVersion(codexPath)),
    start: ({ workspaceDir }: Brain) => startExecServer({ codexPath, machineId, workspaceDir }),
  };
  const unlock = lockHostData(path.join(opts.stateDir, "connector"));
  killLeftovers(machineId);

  const audience = gatewayAudience(opts.gatewayUrl);
  const workerBootId = `mboot_${randomUUID()}`;
  const sessions = new BrainSessions({
    start: executor.start,
    abandonedAfterMs: opts.abandonedAfterMs,
    schedule: timers.after,
  });
  let ticketKey: AgentPublicJwk | null = null;
  /** 网关时钟减去本机单调时钟。 */
  let gatewayClockOffsetMs = 0;
  let isOnline = false;
  let credentialRejected = false;
  const reconnectBackoff = await runtime.runPromise(
    makeBackoffStepper(
      jitteredReconnectSchedule({
        baseMs: opts.reconnectDelayMs ?? 500,
        maxMs: MAX_RECONNECT_DELAY_MS,
      }),
    ),
  );

  const lifecycleScope = Scope.makeUnsafe();
  const endpointFibers = await runtime.runPromise(
    FiberSet.make<void, never>().pipe(Scope.provide(lifecycleScope)),
  );
  let closingConnector = false;
  const forkEndpoint = (eff: Effect.Effect<void>) =>
    closingConnector ? null : runtime.runSync(FiberSet.run(endpointFibers, eff));

  const admit = async (stream: InboundTunnelStream, head: LocalRequestHead): Promise<void> => {
    if (!ticketKey) throw new Error("Not connected");
    const brain = await verifyMachineTicket(bearerTicket(head.headers["authorization"]), {
      publicKey: ticketKey,
      machineId,
      nowMs: timers.monotonic() + gatewayClockOffsetMs,
    });
    const peerVersion = String(head.headers[CODEX_VERSION_HEADER] ?? "unknown");
    if (peerVersion !== executor.version) {
      throw new ProtocolInvariantError(
        "MACHINE_PROTOCOL_MISMATCH",
        `The agent runs "${peerVersion}" but this machine runs "${executor.version}"; install the same Codex version`,
        false,
      );
    }
    const { process, release } = await sessions.connect(brain, (reason) => stream.destroy(reason));
    if (stream.destroyed) return release();
    stream.once("close", release);
    const { [CODEX_VERSION_HEADER]: _, ...headers } = head.headers;
    makeLocalEndpointServer(process.origin, network, forkEndpoint)(stream, {
      ...head,
      path: "/",
      headers: { ...headers, authorization: process.authorization },
    });
  };

  /** 以 HTTP 应答说明原因，大脑一侧据此提示用户。 */
  const refuse = (stream: InboundTunnelStream, err: unknown): void => {
    if (stream.destroyed) return;
    const { code, message, retryable } =
      err instanceof ProtocolInvariantError
        ? err
        : new ProtocolInvariantError("EXECUTOR_START_FAILED", String(err), true);
    if (code !== "MACHINE_TICKET_INVALID") opts.onNotice?.({ code, message });
    stream.respond({
      status: STATUS_BY_CODE[code] ?? 502,
      headers: { "content-type": "application/json" },
    });
    stream.end(JSON.stringify({ code, message, retryable }));
    stream.resume();
  };

  const serve = (stream: InboundTunnelStream, head: LocalRequestHead): void =>
    void admit(stream, head).catch((err) => refuse(stream, err));

  const onTunnelMessage = (ws: WebSocket, text: string): void => {
    const decoded = decodeGatewayToMachineFrame(text);
    if (!decoded.ok) {
      ws.close(decoded.code === "FRAME_TOO_LARGE" ? 1009 : 1007, decoded.code);
      return;
    }
    if (decoded.value.type === "MACHINE_ACCESS") sessions.applyAccess(decoded.value.access);
  };

  const answerChallenge = async (ws: WebSocket, nonce: string): Promise<void> => {
    const key = keyStore.load().active;
    if (!key) throw new Error("Machine key is missing");
    const proof = await signWithHostKey(key, AGENT_JWS_TYPE.southProof, "kid", {
      aud: audience,
      pool: "machine",
      nonce,
      agentId: machineId,
      workerBootId,
    } satisfies SouthProofClaims);
    if (ws.readyState !== ws.OPEN) return;
    ws.send(
      JSON.stringify({
        type: "MACHINE_HELLO",
        proof,
        protocolVersion: CONTROL_PROTOCOL_VERSION,
        streamProtocol: ENDPOINT_STREAM_PROTOCOL,
        directUrl,
      } satisfies MachineToGatewayFrame),
    );
  };

  /** 单次连接的完整结构化生命周期：acquireRelease 绑定 socket 与监听器，单写者 Queue 顺序消费握手事件。 */
  const runSingleSession = (): Effect.Effect<SessionOutcome> =>
    Effect.scoped(
      Effect.gen(function* () {
        const events = yield* Queue.unbounded<ConnectorSocketEvent>();
        const closedDeferred = yield* Deferred.make<{ readonly code: number; readonly reason: string }>();

        const conn = yield* Effect.acquireRelease(
          Effect.sync(() => {
            const ws = new WebSocket(
              `${audience.replace(/^http/, "ws")}/southbound/machine?machineId=${encodeURIComponent(machineId)}`,
              { agent: network.agent, maxPayload: MAX_FRAME_BYTES },
            );
            const onMessage = (data: unknown, isBinary: boolean): void => {
              Queue.offerUnsafe(events, { kind: "message", data, isBinary });
            };
            const onClose = (code: number, reason: Buffer): void => {
              const info = { code, reason: String(reason) };
              Queue.offerUnsafe(events, { kind: "closed", ...info });
              Deferred.doneUnsafe(closedDeferred, Exit.succeed(info));
            };
            const onError = (): void => {};
            ws.on("message", onMessage);
            ws.on("error", onError);
            ws.once("close", onClose);
            return { ws, onMessage, onClose, onError };
          }),
          ({ ws, onMessage, onClose, onError }) =>
            Effect.callback<void>((resume) => {
              isOnline = false;
              ws.off("message", onMessage);
              if (ws.readyState === ws.CLOSED) {
                ws.off("error", onError);
                ws.off("close", onClose);
                resume(Effect.void);
                return;
              }
              ws.once("close", () => {
                ws.off("error", onError);
                resume(Effect.void);
              });
              ws.terminate();
            }),
        );

        const handshakeLoop = Effect.gen(function* () {
          while (true) {
            const ev = yield* Queue.take(events);
            if (ev.kind === "closed") {
              return { kind: "closed", code: ev.code, reason: ev.reason } as const;
            }
            if (ev.isBinary) {
              conn.ws.close(1007, "INVALID_FRAME");
              const closeInfo = yield* Deferred.await(closedDeferred);
              return { kind: "closed", ...closeInfo } as const;
            }
            const decoded = decodeGatewayToMachineFrame(String(ev.data));
            if (!decoded.ok) {
              conn.ws.close(decoded.code === "FRAME_TOO_LARGE" ? 1009 : 1007, decoded.code);
              const closeInfo = yield* Deferred.await(closedDeferred);
              return { kind: "closed", ...closeInfo } as const;
            }
            const frame = decoded.value;
            if (frame.type === "SOUTH_CHALLENGE") {
              const sent = yield* Effect.exit(
                Effect.tryPromise({
                  try: () => answerChallenge(conn.ws, frame.nonce),
                  catch: (err) => err,
                }),
              );
              if (sent._tag === "Failure") {
                return { kind: "handshake_failed" } as const;
              }
              continue;
            }
            if (frame.type === "MACHINE_WELCOME") {
              return { kind: "welcomed", frame } as const;
            }
          }
        });

        const handshakeResult = yield* handshakeLoop.pipe(
          Effect.timeoutOption(`${HANDSHAKE_TIMEOUT_MS} millis`),
        );
        if (handshakeResult._tag === "None") {
          return { kind: "timeout" } as const;
        }
        if (handshakeResult.value.kind !== "welcomed") {
          return handshakeResult.value;
        }

        const welcome = handshakeResult.value.frame;
        const bufferedAfterWelcome = yield* Effect.sync(() => {
          conn.ws.off("message", conn.onMessage);
          ticketKey = welcome.ticketKey;
          gatewayClockOffsetMs = welcome.serverNowMs - timers.monotonic();
          sessions.applyAccess(welcome.access);
          isOnline = true;
          makeWebSocketTunnel({
            socket: conn.ws,
            timers,
            maxStreams: MAX_BRAIN_STREAMS,
            onMessage: (text) => onTunnelMessage(conn.ws, text),
            onStream: (stream) => serve(stream, stream.head as LocalRequestHead),
            onClosed: () => {},
          });
        }).pipe(Effect.andThen(Queue.clear(events)));
        for (const ev of bufferedAfterWelcome) {
          if (ev.kind === "message") conn.ws.emit("message", ev.data, ev.isBinary);
        }

        // 稳定期计时归属当前会话 Scope：连接一断即自动中断，不留悬空定时器。
        yield* Effect.forkScoped(
          Effect.sleep(`${STABLE_AFTER_MS} millis`).pipe(Effect.andThen(reconnectBackoff.reset)),
        );

        const closeInfo = yield* Deferred.await(closedDeferred);
        return { kind: "closed", ...closeInfo } as const;
      }),
    );

  const supervisorLoop: Effect.Effect<void> = Effect.gen(function* () {
    while (true) {
      const outcome = yield* runSingleSession();
      isOnline = false;
      if (outcome.kind === "closed" && outcome.code === WS_CLOSE_CREDENTIAL_REJECTED) {
        credentialRejected = true;
        sessions.applyAccess({ bindings: [] });
        opts.onNotice?.({
          code: outcome.reason,
          message: "Gateway no longer accepts this machine; pair it again to continue",
        });
        return;
      }
      const delayMs = yield* reconnectBackoff.nextDelayMs;
      yield* Effect.sleep(`${delayMs} millis`);
    }
  });

  const direct = opts.direct
    ? await startDirectServer({
        listen: opts.direct,
        timers,
        network,
        machineId,
        onStream: serve,
        onNotice: opts.onNotice,
      }).catch(async (err: unknown) => {
        await runtime.dispose();
        unlock();
        throw err;
      })
    : null;

  const supervisorHandle = await runtime.runPromise(
    FiberHandle.make<void, never>().pipe(Scope.provide(lifecycleScope)),
  );
  await runtime.runPromise(FiberHandle.run(supervisorHandle, supervisorLoop));

  return {
    machineId,
    directPort: direct?.port ?? null,
    isConnected: () => isOnline,
    isCredentialRejected: () => credentialRejected,
    sessions,
    close: async () => {
      closingConnector = true;
      await runtime.runPromise(Scope.close(lifecycleScope, Exit.void));
      await sessions.close();
      await direct?.close();
      await runtime.dispose();
      unlock();
    },
  };
}
