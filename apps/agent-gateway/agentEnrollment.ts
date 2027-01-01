/**
 * 本机托管的配对流程（规范 §6.6 第 3 点）。
 *
 * 待批准的登记不属于任何账号，只存在内存中（生产环境对应受理它的 Cell 的 Redis）；
 * 丢失后用户重新配对即可。只有宿主机最后确认时才写入控制面数据库。
 */
import { randomBytes, randomInt } from "node:crypto";

import {
  ENROLLMENT_POLL_INTERVAL_MS,
  ENROLLMENT_TTL_MS,
  ProtocolInvariantError,
  asMonotonicMs,
  assertRoutingIdentifierBounds,
  keyFingerprint,
  type AgentPublicJwk,
  type ClientPrincipal,
  type EnrolledAgent,
  type EnrollmentCreated,
  type EnrollmentKind,
  type EnrollmentReview,
  type EnrollmentStatus,
  type MonotonicMs,
} from "@starlink/gateway-contracts";

import { newRegisteredId, type AgentRegistry } from "./agentRegistry.ts";
import { SourceRateLimiter } from "./sourceRateLimiter.ts";

/** RFC 8628 §6.1 建议的字符集：没有元音，也没有易混淆的字符。 */
const USER_CODE_ALPHABET = "BCDFGHJKLMNPQRSTVWXZ";
const USER_CODE_RANDOM_LENGTH = 8;
const MAX_WRONG_CODES_PER_ACCOUNT = 5;
const MAX_ENROLLMENTS_PER_SOURCE = 20;
const DEFAULT_MAX_PENDING_ENROLLMENTS = 4_096;
const MAX_LABEL_LENGTH = 100;

const HOST_MODE = { agent: "local_hosted", machine: "machine" } as const;

interface Enrollment {
  readonly enrollmentId: string;
  readonly userCode: string;
  readonly credentialId: string;
  readonly publicKeyJwk: AgentPublicJwk;
  readonly kind: EnrollmentKind;
  readonly existingAgentId: string | null;
  readonly displayName: string;
  readonly platform: string;
  readonly sourceAddress: string;
  readonly expiresAtMonoMs: number;
  approvedBy: { readonly accountId: string; readonly label: string } | null;
  activated: EnrolledAgent | null;
}

const enrollmentError = (code: string, message: string, retryable = false): ProtocolInvariantError =>
  new ProtocolInvariantError(code, message, retryable);

const notFound = (): ProtocolInvariantError =>
  enrollmentError("ENROLLMENT_NOT_FOUND", "Enrollment does not exist or has expired");

const mask = (text: string): string =>
  text.length <= 4 ? "***" : `${text.slice(0, 2)}***${text.slice(-2)}`;

/** 只使用账号系统核实过的内容，用户自填的昵称可以被用来冒充他人。 */
function accountLabel(principal: ClientPrincipal): string {
  if (principal.verifiedEmail === undefined) return mask(principal.accountId);
  const at = principal.verifiedEmail.lastIndexOf("@");
  return `${mask(principal.verifiedEmail.slice(0, at))}${principal.verifiedEmail.slice(at)}`;
}

/** 显示给人看的文本：去掉控制字符与双向排版字符，防止伪装终端或 App 的界面。 */
export const displayText = (value: unknown, fallback: string): string =>
  (typeof value === "string" ? value.replace(/[\p{C}\p{Zl}\p{Zp}]/gu, "").trim() : "").slice(
    0,
    MAX_LABEL_LENGTH,
  ) || fallback;

export class EnrollmentService {
  private readonly registry: AgentRegistry;
  private readonly cellRoutingChar: string;
  private readonly now: () => number;
  private readonly monotonic: () => MonotonicMs;
  private readonly maxPendingEnrollments: number;
  private readonly byId = new Map<string, Enrollment>();
  private readonly byCode = new Map<string, Enrollment>();
  private readonly creations = new SourceRateLimiter({
    limit: MAX_ENROLLMENTS_PER_SOURCE,
    windowMs: ENROLLMENT_TTL_MS,
  });
  private readonly wrongCodes = new SourceRateLimiter({
    limit: MAX_WRONG_CODES_PER_ACCOUNT,
    windowMs: ENROLLMENT_TTL_MS,
  });

  constructor(opts: {
    readonly registry: AgentRegistry;
    /** 边缘层据此把批准请求转回受理登记的 Cell。 */
    readonly cellRoutingChar?: string;
    readonly now: () => number;
    readonly monotonic?: () => MonotonicMs;
    readonly maxPendingEnrollments?: number;
  }) {
    this.registry = opts.registry;
    this.cellRoutingChar = opts.cellRoutingChar ?? "B";
    this.now = opts.now;
    this.monotonic = opts.monotonic ?? (() => asMonotonicMs(opts.now()));
    this.maxPendingEnrollments = opts.maxPendingEnrollments ?? DEFAULT_MAX_PENDING_ENROLLMENTS;
  }

  pendingCount(): number {
    this.sweep(this.monotonic());
    return this.byId.size;
  }

  /** 调用方须已验证请求由该公钥对应的私钥签名。 */
  create(input: {
    readonly credentialId: string;
    readonly publicKeyJwk: AgentPublicJwk;
    readonly kind?: EnrollmentKind;
    readonly agentId?: string;
    readonly displayName: unknown;
    readonly platform: unknown;
    readonly sourceAddress: string;
  }): EnrollmentCreated {
    const monoMs = this.monotonic();
    this.sweep(monoMs);
    if (!this.creations.tryAcquire(input.sourceAddress, monoMs)) {
      throw enrollmentError("TOO_MANY_REQUESTS", "Too many enrollments from this address", true);
    }
    if (this.byId.size >= this.maxPendingEnrollments) {
      throw enrollmentError("TOO_MANY_REQUESTS", "Pending enrollment table is full", true);
    }
    if (input.agentId !== undefined) assertRoutingIdentifierBounds("agentId", input.agentId);
    let userCode: string;
    do {
      userCode = this.cellRoutingChar;
      for (let i = 0; i < USER_CODE_RANDOM_LENGTH; i++) {
        userCode += USER_CODE_ALPHABET[randomInt(USER_CODE_ALPHABET.length)]!;
      }
    } while (this.byCode.has(userCode));
    const enrollment: Enrollment = {
      enrollmentId: `enr_${randomBytes(16).toString("hex")}`,
      userCode,
      credentialId: input.credentialId,
      publicKeyJwk: input.publicKeyJwk,
      kind: input.kind ?? "agent",
      existingAgentId: input.agentId ?? null,
      displayName: displayText(input.displayName, "未命名设备"),
      platform: displayText(input.platform, "unknown"),
      sourceAddress: input.sourceAddress,
      expiresAtMonoMs: monoMs + ENROLLMENT_TTL_MS,
      approvedBy: null,
      activated: null,
    };
    this.byId.set(enrollment.enrollmentId, enrollment);
    this.byCode.set(userCode, enrollment);
    return {
      enrollmentId: enrollment.enrollmentId,
      userCode,
      expiresInMs: ENROLLMENT_TTL_MS,
      pollIntervalMs: ENROLLMENT_POLL_INTERVAL_MS,
    };
  }

  review(principal: ClientPrincipal, userCode: string): EnrollmentReview {
    const e = this.requireByCode(principal, userCode);
    const existing =
      e.existingAgentId === null
        ? null
        : this.registry.requireOwnedForEnrollment(principal.accountId, e.existingAgentId, HOST_MODE[e.kind]);
    return {
      kind: e.kind,
      displayName: e.displayName,
      platform: e.platform,
      sourceAddress: e.sourceAddress,
      keyFingerprint: keyFingerprint(e.credentialId),
      replaces: existing && { agentId: existing.agentId, displayName: existing.displayName },
    };
  }

  /** 批准只记录意愿；宿主机确认账号之前不会激活任何凭证。 */
  approve(principal: ClientPrincipal, userCode: string): void {
    const e = this.requireByCode(principal, userCode);
    if (e.existingAgentId !== null) {
      this.registry.requireOwnedForEnrollment(principal.accountId, e.existingAgentId, HOST_MODE[e.kind]);
    }
    e.approvedBy ??= { accountId: principal.accountId, label: accountLabel(principal) };
  }

  /** 凭 128 位随机的 `enrollmentId` 查询。 */
  status(enrollmentId: string): EnrollmentStatus {
    const e = this.requireById(enrollmentId);
    if (e.activated) return { status: "activated", ...e.activated };
    return e.approvedBy
      ? { status: "approved", accountLabel: e.approvedBy.label }
      : { status: "pending" };
  }

  /** 用于验证确认请求的公钥。 */
  publicKeyOf(enrollmentId: string): AgentPublicJwk {
    return this.requireById(enrollmentId).publicKeyJwk;
  }

  /** 宿主机确认账号后激活凭证。调用方须已验证签名。重复确认返回首次结果。 */
  confirm(enrollmentId: string, expectedAccountId: string | undefined): EnrolledAgent & {
    readonly displayName: string;
    readonly firstTime: boolean;
  } {
    const e = this.requireById(enrollmentId);
    if (e.activated) return { ...e.activated, displayName: e.displayName, firstTime: false };
    if (!e.approvedBy) {
      throw enrollmentError("ENROLLMENT_NOT_APPROVED", "Enrollment has not been approved yet", true);
    }
    const { accountId } = e.approvedBy;
    if (expectedAccountId !== undefined && expectedAccountId !== accountId) {
      throw enrollmentError("ENROLLMENT_ACCOUNT_MISMATCH", "Approved by an unexpected account");
    }
    const hostMode = HOST_MODE[e.kind];
    const { agentId } = this.registry.activateCredential({
      target:
        e.existingAgentId === null
          ? { kind: "new", agentId: newRegisteredId(hostMode), hostMode }
          : { kind: "existing", agentId: e.existingAgentId, hostMode },
      accountId,
      credentialId: e.credentialId,
      publicKeyJwk: e.publicKeyJwk,
      displayName: e.displayName,
      nowMs: this.now(),
    });
    e.activated = { agentId, accountId, credentialId: e.credentialId };
    return { ...e.activated, displayName: e.displayName, firstTime: true };
  }

  private requireById(enrollmentId: string): Enrollment {
    const e = this.byId.get(enrollmentId);
    if (!e || this.monotonic() >= e.expiresAtMonoMs) throw notFound();
    return e;
  }

  /** 已被别的账号批准的码与不存在的码给出同样的回答，并计入输错次数。 */
  private requireByCode(principal: ClientPrincipal, userCode: string): Enrollment {
    const monoMs = this.monotonic();
    const { accountId } = principal;
    if (!this.wrongCodes.allows(accountId, monoMs)) {
      throw enrollmentError("TOO_MANY_REQUESTS", "Too many wrong pairing codes", true);
    }
    const e = this.byCode.get(userCode.toUpperCase().replace(/[^A-Z]/g, ""));
    if (
      !e ||
      monoMs >= e.expiresAtMonoMs ||
      e.activated !== null ||
      (e.approvedBy !== null && e.approvedBy.accountId !== accountId)
    ) {
      this.wrongCodes.record(accountId, monoMs);
      throw notFound();
    }
    return e;
  }

  private sweep(monoMs: number): void {
    for (const e of this.byId.values()) {
      if (monoMs < e.expiresAtMonoMs) break; // 按创建顺序排列，有效期相同。
      this.byId.delete(e.enrollmentId);
      this.byCode.delete(e.userCode);
    }
  }
}
