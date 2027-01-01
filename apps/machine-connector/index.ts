/**
 * `apps/machine-connector` — 让这台机器可以被大脑使用（规范 §6.7）。
 *
 * 向网关保持一条主动拨出的连接，因此不需要公网地址；也可以另开直连入口。两处到来的每条流都是一个大脑的执行连接：
 * 在本机验票，再接到这台 Agent 自己的 `exec-server`。这里不保存会话，也不理解执行协议。
 */
import * as path from "node:path";
import { randomUUID } from "node:crypto";
import { WebSocket } from "ws";

import * as Effect from "effect/Effect";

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
  const { timers, network, random } = await Effect.runPromise(Effect.provide(openPlatform, platform));
  const { machineId } = requireMachineIdentity(opts.stateDir);
  const keyStore = opts.keyStore ?? machineKeyStore(opts.stateDir);
  const directUrl = opts.direct && machineDirectOrigin(opts.direct.publicUrl);
  const codexPath = opts.codexPath ?? "codex";
  const executor = opts.executor ?? {
    version: await Effect.runPromise(Effect.provide(readCodexVersion(codexPath), platform)),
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
  let current: WebSocket | null = null;
  let isOnline = false;
  let closing = false;
  let credentialRejected = false;
  let failures = 0;
  let cancelReconnect = (): void => {};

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
    makeLocalEndpointServer(process.origin, network)(stream, {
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

  const onMessage = (ws: WebSocket, text: string): void => {
    const decoded = decodeGatewayToMachineFrame(text);
    if (!decoded.ok) {
      ws.close(decoded.code === "FRAME_TOO_LARGE" ? 1009 : 1007, decoded.code);
      return;
    }
    if (decoded.value.type === "MACHINE_ACCESS") sessions.applyAccess(decoded.value.access);
  };

  const scheduleReconnect = (): void => {
    const base = Math.min(MAX_RECONNECT_DELAY_MS, (opts.reconnectDelayMs ?? 500) * 2 ** failures);
    failures = Math.min(failures + 1, 16);
    cancelReconnect = timers.after(base * (0.5 + random() / 2), connect);
  };

  const connect = (): void => {
    if (closing) return;
    const ws = new WebSocket(
      `${audience.replace(/^http/, "ws")}/southbound/machine?machineId=${encodeURIComponent(machineId)}`,
      { agent: network.agent, maxPayload: MAX_FRAME_BYTES },
    );
    current = ws;
    const cancelTimeout = timers.after(HANDSHAKE_TIMEOUT_MS, () => ws.terminate());
    let cancelStable = (): void => {};

    const answer = async (nonce: string): Promise<void> => {
      const key = keyStore.load().active;
      if (!key) throw new Error("Machine key is missing");
      const proof = await signWithHostKey(key, AGENT_JWS_TYPE.southProof, "kid", {
        aud: audience,
        pool: "machine",
        nonce,
        agentId: machineId,
        workerBootId,
      } satisfies SouthProofClaims);
      if (closing || ws.readyState !== ws.OPEN) return;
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

    const onHandshake = (raw: unknown): void => {
      if (closing) {
        ws.terminate();
        return;
      }
      const decoded = decodeGatewayToMachineFrame(String(raw));
      if (!decoded.ok) {
        ws.close(decoded.code === "FRAME_TOO_LARGE" ? 1009 : 1007, decoded.code);
        return;
      }
      const frame = decoded.value;
      if (frame.type === "SOUTH_CHALLENGE") {
        answer(frame.nonce).catch(() => ws.terminate());
        return;
      }
      if (frame.type !== "MACHINE_WELCOME") return;
      cancelTimeout();
      ws.off("message", onHandshake);
      ticketKey = frame.ticketKey;
      gatewayClockOffsetMs = frame.serverNowMs - timers.monotonic();
      sessions.applyAccess(frame.access);
      isOnline = true;
      cancelStable = timers.after(STABLE_AFTER_MS, () => (failures = 0));
      makeWebSocketTunnel({
        socket: ws,
        timers,
        maxStreams: MAX_BRAIN_STREAMS,
        onMessage: (text) => onMessage(ws, text),
        onStream: (stream) => serve(stream, stream.head as LocalRequestHead),
        onClosed: () => {},
      });
    };
    ws.on("message", onHandshake);
    ws.on("error", () => {});
    ws.once("close", (code, reason) => {
      cancelTimeout();
      cancelStable();
      if (current !== ws) return;
      isOnline = false;
      if (code === WS_CLOSE_CREDENTIAL_REJECTED) {
        credentialRejected = true;
        sessions.applyAccess({ bindings: [] });
        opts.onNotice?.({
          code: String(reason),
          message: "Gateway no longer accepts this machine; pair it again to continue",
        });
        return;
      }
      if (!closing) scheduleReconnect();
    });
  };
  const direct = opts.direct
    ? await startDirectServer({
        listen: opts.direct,
        timers,
        network,
        machineId,
        onStream: serve,
        onNotice: opts.onNotice,
      }).catch((err: unknown) => {
        unlock();
        throw err;
      })
    : null;
  connect();

  return {
    machineId,
    directPort: direct?.port ?? null,
    isConnected: () => isOnline,
    isCredentialRejected: () => credentialRejected,
    sessions,
    close: async () => {
      closing = true;
      cancelReconnect();
      const ws = current;
      if (ws && ws.readyState !== ws.CLOSED) {
        const closed = new Promise((resolve) => ws.once("close", resolve));
        ws.terminate();
        await closed;
      }
      await sessions.close();
      await direct?.close();
      unlock();
    },
  };
}
