/**
 * 大脑与机器（规范 §6.7）：机器连接、绑定与机器票据的契约。
 *
 * 命令与文件操作使用 Codex 的 `exec-server` 协议，在这里只是一条不透明的 WebSocket。
 */
import { gatewayAudience, isLoopbackHostname, type AgentPublicJwk } from "./agentAuth.ts";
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

const METADATA_HOSTNAMES = new Set([
  "metadata",
  "metadata.google.internal",
  "metadata.goog",
  "metadata.azure.com",
  "instance-data",
  "instance-data.ec2.internal",
]);

/**
 * 判断裸 IP（支持 IPv4 与带或不带方括号的 IPv6）是否属于回环、私网、云元数据或保留网段。
 * 最严默认：`allowPrivate = false`，同时封禁 RFC 1918 私网、CGNAT、IPv6 ULA 与多播/保留段；
 * 供 `machineDirectOrigin` 静态校验与 `engineEndpoint` DNS 解析落地校验共用，根治 DNS 重绑定 SSRF。
 */
export function isBlockedDirectIp(
  rawIp: string,
  opts?: { readonly allowLoopback?: boolean; readonly allowPrivate?: boolean },
): boolean {
  const allowLoopback = opts?.allowLoopback ?? false;
  const allowPrivate = opts?.allowPrivate ?? false;
  const lower = rawIp.trim().toLowerCase();
  const bare = lower.startsWith("[") && lower.endsWith("]") ? lower.slice(1, -1) : lower;

  // IPv4
  const v4 = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(bare);
  if (v4) {
    const [a, b, c, d] = [Number(v4[1]), Number(v4[2]), Number(v4[3]), Number(v4[4])];
    if (a > 255 || b > 255 || c > 255 || d > 255) return true;
    // 127.0.0.1 仅在显式允许回环时放行；其他 127.0.0.0/8 一律封禁
    if (a === 127) return !(allowLoopback && b === 0 && c === 0 && d === 1);
    // 0.0.0.0/8（未指定）、169.254.0.0/16（云元数据 / 链路本地）、224.0.0.0/3（组播及保留）
    if (a === 0 || (a === 169 && b === 254) || a >= 224) return true;
    // RFC 1918 私网、CGNAT 100.64.0.0/10、IETF 协议保留 192.0.0.0/24、基准测试 198.18.0.0/15
    if (
      !allowPrivate &&
      (a === 10 ||
        (a === 172 && b >= 16 && b <= 31) ||
        (a === 192 && b === 168) ||
        (a === 100 && b >= 64 && b <= 127) ||
        (a === 192 && b === 0 && c === 0) ||
        (a === 198 && (b === 18 || b === 19)))
    ) {
      return true;
    }
    return false;
  }

  // IPv6
  if (bare.includes(":")) {
    // 去掉或拒绝 zone index（如 fe80::1%eth0 / fe80::1%25eth0）
    if (bare.includes("%")) return true;
    // 回环 `::1`
    if (bare === "::1" || bare === "0:0:0:0:0:0:0:1") return !allowLoopback;
    // 未指定 `::` / `0:0:...`
    if (/^[0:]+$/.test(bare)) return true;
    // IPv4 映射（::ffff:...）、IPv4 翻译（::ffff:0:...）、IPv4 兼容（::a.b.c.d / ::xxxx:yyyy）、
    // NAT64（64:ff9b::/96、64:ff9b:1::/48）、6to4（2002::/16）、Discard（100::/64）、文档段（2001:db8::/32）
    if (
      bare.includes(":ffff:") ||
      bare.startsWith("::ffff:") ||
      bare.startsWith("64:ff9b:") ||
      bare.startsWith("2002:") ||
      bare.startsWith("100::") ||
      bare.startsWith("2001:db8:") ||
      /^::[0-9a-f]{1,4}:[0-9a-f]{1,4}$/.test(bare) ||
      /^::\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}$/.test(bare)
    ) {
      return true;
    }
    // 链路本地 `fe80::/10`、多播 `ff00::/8`、AWS IPv6 IMDS `fd00:ec2::254`
    if (/^fe[89ab][0-9a-f]:/.test(bare) || bare.startsWith("ff") || bare === "fd00:ec2::254") {
      return true;
    }
    // IPv6 ULA 私网 `fc00::/7`（fc00..fdff）
    if (!allowPrivate && /^f[cd][0-9a-f]{2}:/.test(bare)) {
      return true;
    }
    return false;
  }

  return false;
}

/** 判断主机名是否落入云元数据、私网、链路本地、未指定地址或 IPv4 映射 IPv6 等 SSRF 高危目标。 */
function isBlockedDirectHost(
  rawHostname: string,
  allowLoopback: boolean,
  allowPrivate: boolean,
): boolean {
  const host = rawHostname.toLowerCase();
  const bare = host.endsWith(".") ? host.slice(0, -1) : host;

  if (METADATA_HOSTNAMES.has(bare) || bare.endsWith(".metadata.google.internal")) {
    return true;
  }

  // 禁止 `localhost.` 尾点绕过；在非回环环境下禁止一切回环主机。
  if (bare === "localhost" || host === "127.0.0.1" || host === "[::1]") {
    return host !== bare || !allowLoopback;
  }

  // IPv4 或 IPv6 字面量统一复用 `isBlockedDirectIp`
  if (
    /^(\d{1,3}\.){3}\d{1,3}$/.test(host) ||
    (host.startsWith("[") && host.endsWith("]"))
  ) {
    return isBlockedDirectIp(host, { allowLoopback, allowPrivate });
  }

  return false;
}

/** 机器报告的直连地址，规范成 origin。除本机回环外必须使用 TLS，且最严默认禁止元数据、私网与保留地址。 */
export function machineDirectOrigin(
  raw: string,
  opts?: { readonly allowLoopback?: boolean; readonly allowPrivate?: boolean },
): string {
  const allowLoopback = opts?.allowLoopback ?? true;
  const allowPrivate = opts?.allowPrivate ?? false;
  try {
    const url = new URL(raw);
    if (
      url.pathname === "/" &&
      !url.search &&
      !url.hash &&
      !url.username &&
      !url.password &&
      !isBlockedDirectHost(url.hostname, allowLoopback, allowPrivate)
    ) {
      if (!allowLoopback && isLoopbackHostname(url.hostname)) {
        throw new Error("loopback blocked");
      }
      return gatewayAudience(raw);
    }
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
