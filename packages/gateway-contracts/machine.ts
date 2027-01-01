/**
 * 大脑与机器（规范 §6.7）：机器连接、绑定与机器票据的契约。
 *
 * 命令与文件操作使用 Codex 的 `exec-server` 协议，在这里只是一条不透明的 WebSocket。
 */
import { gatewayAudience, type AgentPublicJwk } from "./agentAuth.ts";
import { ProtocolInvariantError } from "./contracts.ts";
import type { SouthboundChallengeFrame, WireErrorPayload } from "./index.ts";

export const MACHINE_TICKET_JWS_TYPE = "starlink-machine-ticket+jwt";
/** 只用来建立连接；连接建立之后由绑定状态决定去留。 */
export const MACHINE_TICKET_TTL_MS = 5 * 60_000;
/** 大脑多久没有回来，机器就结束它的执行进程。 */
export const MACHINE_ABANDONED_AFTER_MS = 10 * 60_000;
export const MAX_BINDINGS_PER_MACHINE = 64;

/** `exec-server` 是实验性协议，两端必须使用同一版本的 Codex。 */
export const CODEX_VERSION_HEADER = "x-starlink-codex-version";

export const machineConnectPath = (machineId: string): string =>
  `/m/${encodeURIComponent(machineId)}`;

/** 机器报告的直连地址，规范成 origin。与网关地址一样，除本机回环外必须使用 TLS。 */
export function machineDirectOrigin(raw: string): string {
  try {
    const { pathname, search, username } = new URL(raw);
    if (pathname === "/" && !search && !username) return gatewayAudience(raw);
  } catch {
    // 统一在下面说明。
  }
  throw new ProtocolInvariantError(
    "MACHINE_DIRECT_URL_INVALID",
    "Direct URL must look like https://box.example:7443",
    false,
  );
}

/** 网关签名；机器只需网关公钥即可验证，因此直连与中转使用同一种票据。 */
export interface MachineTicketClaims {
  /** `machineId`。 */
  readonly aud: string;
  readonly agentId: string;
  readonly bindingId: string;
  readonly workspaceDir: string;
  /** 领票的大脑是第几代；机器拒绝比见过的更小的。 */
  readonly authorityEpoch: number;
  readonly exp: number;
}

export interface MachineTicketGrant {
  readonly ticket: string;
  readonly machineId: string;
  /** 机器上的绝对路径。 */
  readonly workspaceDir: string;
  /** 可以直连时提供；连不上就走中转。 */
  readonly directUrl?: string;
}

/** 机器据此决定放行谁。总是整份发送，丢失或重启后重发即可。 */
export interface MachineAccess {
  readonly bindings: readonly {
    readonly bindingId: string;
    readonly agentId: string;
    readonly authorityEpoch: number;
  }[];
}

export type MachineToGatewayFrame = {
  readonly type: "MACHINE_HELLO";
  readonly proof: string;
  readonly protocolVersion: number;
  readonly streamProtocol: number;
  /** 只在这条连接存续期间有效，网关不落库。 */
  readonly directUrl?: string;
};

export type GatewayToMachineFrame =
  | SouthboundChallengeFrame
  | {
      readonly type: "MACHINE_WELCOME";
      /** 验证票据的公钥。 */
      readonly ticketKey: AgentPublicJwk;
      /** 票据有效期以网关时钟为准，机器的系统时钟不准不影响结果。 */
      readonly serverNowMs: number;
      readonly access: MachineAccess;
    }
  | { readonly type: "MACHINE_ACCESS"; readonly access: MachineAccess };

// ---------------- 大脑经 Control 连接领票 ----------------

export interface MachineTicketRequestFrame {
  readonly type: "SOUTH_MACHINE_TICKET_REQ";
  readonly requestId: string;
}

export type MachineTicketResponseFrame = {
  readonly type: "SOUTH_MACHINE_TICKET_RES";
  readonly requestId: string;
} & (
  | { readonly ok: true; readonly grant: MachineTicketGrant }
  | { readonly ok: false; readonly error: WireErrorPayload }
);

// ---------------- App 管理绑定 ----------------

export interface BindMachineRequest {
  readonly machineId: string;
  readonly workspaceDir: string;
  /** 明确同意与其他 Agent 共用这个目录；系统不裁决文件冲突。 */
  readonly shareWorkspace?: boolean;
}

export interface MachineBindingView {
  readonly agentId: string;
  readonly machineId: string;
  readonly workspaceDir: string;
}

export interface MachineView {
  readonly machineId: string;
  readonly displayName: string | null;
  readonly bindings: readonly MachineBindingView[];
}
