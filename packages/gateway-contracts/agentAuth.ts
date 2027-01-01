/**
 * 宿主机登记与南向鉴权契约（规范 §6.6）。
 *
 * 一台 Agent 的身份是一对密钥：私钥只在宿主机上，网关只保存公钥，账号只从登记记录得出。
 * 这里只定义两端共用的消息与常量；签名由宿主机完成，验证由网关完成。
 */
import { ProtocolInvariantError } from "./contracts.ts";

export type SouthboundPoolKind = "control" | "forward";

/** 登记的是什么：带会话的 Agent，还是供大脑执行命令的机器（规范 §6.7）。两者共用同一张登记表。 */
export type EnrollmentKind = "agent" | "machine";

/** 公钥的 JWK。私钥字段绝不能出现在这个类型的值里。 */
export type AgentPublicJwk =
  | { readonly kty: "OKP"; readonly crv: "Ed25519"; readonly x: string }
  | { readonly kty: "EC"; readonly crv: "P-256"; readonly x: string; readonly y: string };

export const AGENT_KEY_ALGORITHMS = ["EdDSA", "ES256"] as const;

/** 每种签名各有自己的 `typ`，一种用途的签名不能挪作他用。 */
export const AGENT_JWS_TYPE = {
  southProof: "starlink-south-proof+jwt",
  rotation: "starlink-rotation+jwt",
  enrollmentRequest: "starlink-enroll+jwt",
  enrollmentConfirm: "starlink-enroll-confirm+jwt",
  launchRedeem: "starlink-launch-redeem+jwt",
} as const;

/** 对一条南向连接的 `nonce` 的签名内容。头部 `kid` 为 `credentialId`。 */
export interface SouthProofClaims {
  readonly aud: string;
  readonly pool: SouthboundPoolKind | "machine";
  readonly nonce: string;
  /** 登记编号；`pool` 为 `machine` 时是 `machineId`。 */
  readonly agentId: string;
  readonly workerBootId: string;
}

/** 用新私钥签名、在已鉴权的 Control 连接上发送。头部 `jwk` 为新公钥。 */
export interface RotationProofClaims {
  readonly aud: string;
  readonly nonce: string;
  readonly agentId: string;
}

// ---------------- 本机配对 ----------------

/** 头部 `jwk` 为待登记的公钥；`agentId` 只在本机已经登记过时出现。 */
export interface EnrollmentRequestClaims {
  readonly aud: string;
  /** 缺省为 `agent`。 */
  readonly kind?: EnrollmentKind;
  readonly agentId?: string;
  readonly displayName: string;
  readonly platform: string;
}

export interface EnrollmentCreated {
  readonly enrollmentId: string;
  readonly userCode: string;
  readonly expiresInMs: number;
  readonly pollIntervalMs: number;
}

/** App 在批准前看到的内容。 */
export interface EnrollmentReview {
  readonly kind: EnrollmentKind;
  readonly displayName: string;
  readonly platform: string;
  readonly sourceAddress: string;
  readonly keyFingerprint: string;
  /** 非空时，批准会取代这台 Agent 现有的机器。 */
  readonly replaces: { readonly agentId: string; readonly displayName: string | null } | null;
}

export type EnrollmentStatus =
  | { readonly status: "pending" }
  | { readonly status: "approved"; readonly accountLabel: string }
  | ({ readonly status: "activated" } & EnrolledAgent);

export interface EnrollmentConfirmClaims {
  readonly aud: string;
  readonly enrollmentId: string;
  /** 无人值守时事先指定的账号；与批准者不符时网关拒绝激活。 */
  readonly expectedAccountId?: string;
}

export interface EnrolledAgent {
  /** 登记编号；登记的是机器时即 `machineId`。 */
  readonly agentId: string;
  readonly accountId: string;
  readonly credentialId: string;
}

export const ENROLLMENT_TTL_MS = 10 * 60_000;
export const ENROLLMENT_POLL_INTERVAL_MS = 5_000;

/** 供人在两块屏幕之间比对的短码。 */
export const keyFingerprint = (credentialId: string): string =>
  credentialId.replace(/[^A-Za-z0-9]/g, "").slice(0, 8).toUpperCase().replace(/(.{4})(?=.)/, "$1-");

// ---------------- 云端托管：一次性启动授权 ----------------

/** 编排方为账号创建一台云端 Agent。同一编排方以相同 `requestId` 重试得到同一台。 */
export interface CreateCloudAgentRequest {
  readonly requestId: string;
  readonly accountId: string;
  readonly displayName: string;
}

/** 每次启动、唤醒、迁移或从快照恢复之前，由编排方声明。 */
export interface LaunchRequest {
  readonly launchId: string;
  /** 只有确知此前所有实例都已停止时才能写 `terminated`。 */
  readonly previousInstance: "terminated" | "unknown";
  readonly dataOrigin: "same_volume" | "restored_backup";
}

export interface LaunchCreated {
  /** 一次性秘密，须经不进入快照的通道交给新实例。 */
  readonly launchGrant: string;
  readonly redeemableInMs: number;
  readonly expiresInMs: number;
}

/** 以新私钥签名，头部 `jwk` 为新公钥。 */
export interface LaunchRedeemClaims {
  readonly aud: string;
  readonly launchGrant: string;
}

export interface LaunchRedeemed extends EnrolledAgent {
  readonly needsDisasterRecovery: boolean;
}

export const LAUNCH_GRANT_TTL_MS = 10 * 60_000;

/** 凭证失效后，仍可能有网关进程在这段时间内为旧连接续租。 */
export const CREDENTIAL_PROPAGATION_MS = 30_000;
/** 云端宿主机只在租约有效期内认领新的外部副作用。 */
export const AUTHORITY_LEASE_MS = 60_000;

// ---------------- 南向关闭码 ----------------

/** 凭证无效：重连无用，宿主机应停止重连和认领副作用。 */
export const WS_CLOSE_CREDENTIAL_REJECTED = 4403;
/** 另一个进程正用同一凭证在线：可退避重试，但需要提示用户。 */
export const WS_CLOSE_AGENT_ALREADY_RUNNING = 4409;
/** 网关暂时无法判断凭证是否有效，绝不能据此认为凭证无效。 */
export const WS_CLOSE_TRY_AGAIN_LATER = 1013;

export const CREDENTIAL_REJECTIONS = [
  "CREDENTIAL_UNKNOWN",
  "CREDENTIAL_SUPERSEDED",
  "CREDENTIAL_REVOKED",
] as const;

export type CredentialRejection = (typeof CREDENTIAL_REJECTIONS)[number];

export const isCredentialRejection = (code: string): code is CredentialRejection =>
  (CREDENTIAL_REJECTIONS as readonly string[]).includes(code);

const CANONICAL_LOOPBACK_HOSTS = new Set(["localhost", "127.0.0.1", "[::1]"]);

export function isLoopbackHostname(hostname: string): boolean {
  return CANONICAL_LOOPBACK_HOSTS.has(hostname.toLowerCase());
}

export function isLoopbackOrigin(origin: string): boolean {
  try {
    return isLoopbackHostname(new URL(origin).hostname);
  } catch {
    return false;
  }
}

/**
 * 网关对外地址的规范写法，作为签名的 `aud`。HTTP 与 WebSocket 共用同一个值；
 * 除本机调试外必须使用 TLS，否则中间人可以转发握手。
 */
export function gatewayAudience(gatewayUrl: string): string {
  const url = new URL(gatewayUrl);
  const secure = url.protocol === "https:" || url.protocol === "wss:";
  const loopback = isLoopbackHostname(url.hostname);
  if (!secure && !(loopback && ["http:", "ws:"].includes(url.protocol))) {
    throw new ProtocolInvariantError("GATEWAY_URL_INSECURE", "Gateway URL must use TLS", false);
  }
  return `${secure ? "https" : "http"}://${url.host}`;
}
