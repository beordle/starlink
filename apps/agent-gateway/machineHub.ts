/**
 * 机器到网关的连接，以及大脑经网关到机器的中转（规范 §6.7 第 3 点）。
 *
 * 每台机器只有一条常驻连接：握手之后就是一条隧道，短消息用来告知绑定状态，流用来中转执行流量。
 * 谁能进入由机器自己判断；网关先验一次票据，只是为了不替无关的人占用机器的名额。
 */
import * as Effect from "effect/Effect";
import type { WebSocket } from "ws";

import {
  ENDPOINT_STREAM_PROTOCOL,
  ProtocolInvariantError,
  assertSupportedProtocol,
  machineDirectOrigin,
  type GatewayToMachineFrame,
  type MachineAccess,
  type MachineTicketGrant,
  type MachineToGatewayFrame,
} from "@starlink/gateway-contracts";
import { bearerTicket, verifyMachineTicket, type MachineTicketSigner } from "@starlink/machine-link";
import type { PodMemoryBudget } from "@starlink/tunnel-forward";
import type { TunnelConnection } from "@starlink/tunnel-forward/transport";
import type { Timers } from "@starlink/platform";
import { makeWebSocketTunnel } from "@starlink/tunnel-forward/webSocketTunnel";

import type { AgentRegistry, CredentialEnded } from "./agentRegistry.ts";
import type { MachineBindings } from "./machineBindings.ts";
import type { MachinePresence } from "./machinePresence.ts";
import { closeSouthSocket, type SouthIdentity } from "./southHandshake.ts";

export type MachineHello = MachineToGatewayFrame;

interface MachineSession {
  readonly machineId: string;
  readonly credentialId: string;
  readonly connectionGeneration: number;
  readonly ws: WebSocket;
  readonly tunnel: TunnelConnection;
  readonly directUrl?: string;
  /** 最近一次告知机器的状态，用来避免重复发送。 */
  sentAccess: string;
}

const interrupted = (code: string, message: string): ProtocolInvariantError =>
  new ProtocolInvariantError(code, message, true);

export class MachineHub {
  private readonly registry: AgentRegistry;
  private readonly bindings: MachineBindings;
  private readonly presence: MachinePresence;
  private readonly onAgentUnblocked: (agentId: string) => void;
  private readonly signer: MachineTicketSigner;
  private readonly memory: PodMemoryBudget;
  private readonly timers: Timers;
  private readonly allowLoopbackDirect: () => boolean;
  private readonly sessions = new Map<string, MachineSession>();

  constructor(deps: {
    readonly registry: AgentRegistry;
    readonly bindings: MachineBindings;
    readonly presence: MachinePresence;
    /** 机器上线或绑定有变化：这台 Agent 留在信箱里的任务可能可以派发了。 */
    readonly onAgentUnblocked: (agentId: string) => void;
    readonly signer: MachineTicketSigner;
    readonly memory: PodMemoryBudget;
    readonly timers: Timers;
    /** 仅当网关本身运行在本机回环调试地址时才允许直连指向回环。 */
    readonly allowLoopbackDirect?: () => boolean;
  }) {
    this.registry = deps.registry;
    this.bindings = deps.bindings;
    this.presence = deps.presence;
    this.onAgentUnblocked = deps.onAgentUnblocked;
    this.signer = deps.signer;
    this.memory = deps.memory;
    this.timers = deps.timers;
    this.allowLoopbackDirect = deps.allowLoopbackDirect ?? (() => true);
    this.bindings.setOnChanged(({ agentId, machineId }) => {
      this.syncAccess(machineId);
      this.onAgentUnblocked(agentId);
    });
  }

  accept(ws: WebSocket, identity: SouthIdentity, hello: MachineHello): void {
    assertSupportedProtocol(hello.protocolVersion);
    if (hello.streamProtocol !== ENDPOINT_STREAM_PROTOCOL) {
      throw interrupted("ENDPOINT_PROTOCOL_MISMATCH", "Machine and gateway must be upgraded together");
    }
    const directUrl =
      hello.directUrl === undefined
        ? undefined
        : machineDirectOrigin(hello.directUrl, { allowLoopback: this.allowLoopbackDirect() });
    const machineId = identity.agentId;
    const { connectionGeneration } = this.registry.openConnection(identity);
    this.presence.keepOnline([{ machineId, connectionGeneration, directUrl }], this.timers.now());
    const previous = this.sessions.get(machineId);
    const access = this.bindings.accessFor(machineId);
    const send = (frame: GatewayToMachineFrame): void => ws.send(JSON.stringify(frame));
    send({
      type: "MACHINE_WELCOME",
      ticketKey: this.signer.publicKey,
      serverNowMs: this.timers.now(),
      access,
    });
    const session: MachineSession = {
      machineId,
      credentialId: identity.credentialId,
      connectionGeneration,
      ws,
      tunnel: makeWebSocketTunnel({
        socket: ws,
        memory: this.memory,
        timers: this.timers,
        onMessage: () => {},
        onClosed: () => {
          if (this.sessions.get(machineId) === session) this.forget(session);
        },
      }),
      directUrl,
      sentAccess: JSON.stringify(access),
    };
    this.sessions.set(machineId, session);
    if (previous) {
      this.drop(previous, interrupted("AGENT_ALREADY_RUNNING", "Machine connected again"));
    }
    for (const { agentId } of access.bindings) this.onAgentUnblocked(agentId);
  }

  /** 为一台 Agent 当前的大脑签发票据。`connection` 是它提出请求的那条 Control 连接。 */
  async issueTicket(connection: {
    readonly agentId: string;
    readonly connectionGeneration: number;
    readonly authorityEpoch: number;
  }): Promise<MachineTicketGrant> {
    if (!this.registry.isCurrentConnection(connection)) {
      throw interrupted("STALE_CONNECTION_GENERATION", "This agent is now connected elsewhere");
    }
    const binding = this.bindings.forAgent(connection.agentId);
    if (!binding) {
      throw new ProtocolInvariantError(
        "MACHINE_NOT_BOUND",
        "No machine is assigned to this agent; choose one in the app",
        false,
      );
    }
    const { machineId, bindingId, workspaceDir } = binding;
    const nowMs = this.timers.now();
    const ticket = await this.signer.sign(
      {
        aud: machineId,
        agentId: connection.agentId,
        bindingId,
        workspaceDir,
        authorityEpoch: connection.authorityEpoch,
      },
      nowMs,
    );
    const directUrl =
      this.sessions.get(machineId)?.directUrl ?? this.presence.directUrlOf(machineId, nowMs);
    return { ticket, machineId, workspaceDir, directUrl };
  }

  authenticateBrain(authorization: string | undefined, machineId: string): Promise<unknown> {
    return verifyMachineTicket(bearerTicket(authorization), {
      publicKey: this.signer.publicKey,
      machineId,
      nowMs: this.timers.now(),
    });
  }

  readonly connectionTo = (
    machineId: string,
  ): Effect.Effect<TunnelConnection, ProtocolInvariantError> =>
    Effect.suspend(() => {
      const tunnel = this.sessions.get(machineId)?.tunnel;
      return tunnel?.isOpen
        ? Effect.succeed(tunnel)
        : Effect.fail(interrupted("MACHINE_OFFLINE", "The machine is not connected"));
    });

  onCredentialEnded({ agentId, credentialId, reason }: CredentialEnded): void {
    const session = this.sessions.get(agentId);
    if (session?.credentialId !== credentialId) return;
    this.drop(session, new ProtocolInvariantError(reason, "Machine credential is no longer valid", false));
  }

  /** 凭证、连接与绑定都可能在别的副本上变化。控制面不可用时抛出，由调用方下次再查。 */
  recheck(): void {
    for (const session of [...this.sessions.values()]) {
      try {
        this.registry.requireActiveCredential(session.credentialId);
      } catch (err) {
        if (!(err instanceof ProtocolInvariantError)) throw err;
        this.drop(session, err);
        continue;
      }
      if (this.registry.isCurrentConnection({ ...session, agentId: session.machineId })) {
        this.syncAccess(session.machineId);
      } else {
        this.drop(session, interrupted("STALE_CONNECTION_GENERATION", "Machine connected elsewhere"));
      }
    }
    this.presence.keepOnline([...this.sessions.values()], this.timers.now());
  }

  /** 让出全部连接。执行进程留在机器上，大脑重新连上之后接着用。 */
  dropAll(err: ProtocolInvariantError): void {
    for (const session of [...this.sessions.values()]) this.drop(session, err);
  }

  private syncAccess(machineId: string): void {
    const session = this.sessions.get(machineId);
    if (!session) return;
    const access = this.bindings.accessFor(machineId);
    const next = JSON.stringify(access);
    if (next === session.sentAccess) return;
    session.sentAccess = next;
    session.tunnel.sendMessage(
      JSON.stringify({ type: "MACHINE_ACCESS", access } satisfies GatewayToMachineFrame),
    );
  }

  private drop(session: MachineSession, err: ProtocolInvariantError): void {
    if (this.sessions.get(session.machineId) === session) this.forget(session);
    session.tunnel.abort(err);
    closeSouthSocket(session.ws, err);
  }

  private forget(session: MachineSession): void {
    this.sessions.delete(session.machineId);
    try {
      this.presence.markOffline(session);
    } catch {
      // 控制面不可用，或本副本已被取代：不再续期，记录自行过期。
    }
  }
}
