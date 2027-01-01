/**
 * 配对的设备一侧（规范 §6.6 第 3 点）：生成密钥、请用户在 App 批准，
 * 再在本机确认批准者的账号，之后才激活。
 */
import * as os from "node:os";

import {
  AGENT_JWS_TYPE,
  ProtocolInvariantError,
  gatewayAudience,
  keyFingerprint,
  type EnrolledAgent,
  type EnrollmentConfirmClaims,
  type EnrollmentCreated,
  type EnrollmentKind,
  type EnrollmentRequestClaims,
  type EnrollmentStatus,
} from "@starlink/gateway-contracts";

import { livePlatform, type Platform } from "@starlink/platform";

import { gatewayRequest } from "./gatewayHttp.ts";
import {
  generateHostKey,
  signWithHostKey,
  type HostKeyStore,
  type PendingEnrollment,
} from "./keyStore.ts";

export interface EnrollmentPrompt {
  readonly userCode: string;
  readonly keyFingerprint: string;
  readonly replacesExistingAgent: boolean;
  readonly expiresAtMs: number;
}

export interface PairingOptions {
  readonly gatewayUrl: string;
  readonly keyStore: HostKeyStore;
  readonly displayName?: string;
  /** 无人值守时事先指定账号；不提供时必须由 `confirmAccount` 当面确认。 */
  readonly expectAccountId?: string;
  readonly confirmAccount?: (accountLabel: string) => Promise<boolean>;
  readonly onPrompt: (prompt: EnrollmentPrompt) => void;
  readonly pollIntervalMs?: number;
  readonly platform?: Platform;
}

/** 可重复调用：未完成的登记会接着进行。 */
export async function pairWithGateway(
  opts: PairingOptions & {
    readonly kind: EnrollmentKind;
    /** 本机已经登记过时的编号；批准后沿用它，只更换密钥。 */
    readonly existingId?: string;
    /** 本机已有数据所属的账号；批准者不是它时网关拒绝激活。 */
    readonly ownerAccountId?: string;
    readonly needsDisasterRecovery?: () => boolean;
    /** 保存身份。之后才切换密钥，因此中途崩溃时重新运行即可补完。 */
    readonly saveIdentity: (enrolled: EnrolledAgent, pending: PendingEnrollment) => void;
  },
): Promise<EnrolledAgent> {
  const { keyStore, confirmAccount, platform = livePlatform } = opts;
  const { timers } = platform;
  if (opts.expectAccountId === undefined && !confirmAccount) {
    throw new ProtocolInvariantError(
      "ACCOUNT_CONFIRMATION_REQUIRED",
      "Provide confirmAccount or expectAccountId",
      false,
    );
  }
  const audience = gatewayAudience(opts.gatewayUrl);
  const base = `${audience}/v1/agent-enrollments`;
  const owner = opts.ownerAccountId;
  if (owner !== undefined && opts.expectAccountId !== undefined && owner !== opts.expectAccountId) {
    throw new ProtocolInvariantError(
      "AGENT_OWNED_BY_OTHER_ACCOUNT",
      "This machine's data belongs to another account",
      false,
    );
  }
  const expectedAccountId = opts.expectAccountId ?? owner;

  const begin = async (): Promise<PendingEnrollment> => {
    const nowMs = timers.now();
    const key = await generateHostKey(nowMs);
    const claims: EnrollmentRequestClaims = {
      aud: audience,
      kind: opts.kind,
      agentId: opts.existingId,
      displayName: opts.displayName ?? os.hostname(),
      platform: `${os.type()} ${os.release()}`,
    };
    const created = await gatewayRequest<EnrollmentCreated>(platform, base, {
      request: await signWithHostKey(key, AGENT_JWS_TYPE.enrollmentRequest, "jwk", claims),
    });
    const pending: PendingEnrollment = {
      key,
      enrollmentId: created.enrollmentId,
      userCode: created.userCode,
      audience,
      pollIntervalMs: created.pollIntervalMs,
      expiresAtMs: nowMs + created.expiresInMs,
      needsDisasterRecovery: opts.needsDisasterRecovery?.() ?? false,
    };
    keyStore.update({ pendingEnrollment: pending });
    return pending;
  };

  const status = (p: PendingEnrollment): Promise<EnrollmentStatus> =>
    gatewayRequest<EnrollmentStatus>(platform, `${base}/${p.enrollmentId}`);

  const resume = async (): Promise<PendingEnrollment | null> => {
    const saved = keyStore.load().pendingEnrollment;
    if (!saved || saved.audience !== audience || timers.now() >= saved.expiresAtMs) return null;
    try {
      await status(saved);
      return saved;
    } catch (err) {
      if (err instanceof ProtocolInvariantError && err.code === "ENROLLMENT_NOT_FOUND") return null;
      throw err;
    }
  };

  const pending = (await resume()) ?? (await begin());
  const abandon = (code: string, message: string): never => {
    keyStore.update({ pendingEnrollment: null });
    throw new ProtocolInvariantError(code, message, false);
  };
  opts.onPrompt({
    userCode: pending.userCode,
    keyFingerprint: keyFingerprint(pending.key.credentialId),
    replacesExistingAgent: opts.existingId !== undefined,
    expiresAtMs: pending.expiresAtMs,
  });

  let confirmed = false;
  let enrolled: EnrolledAgent | null = null;
  while (enrolled === null) {
    try {
      const current = await status(pending);
      if (current.status === "activated") {
        enrolled = current;
        break;
      }
      if (current.status === "approved") {
        confirmed ||=
          opts.expectAccountId !== undefined || (await confirmAccount!(current.accountLabel));
        if (!confirmed) abandon("ENROLLMENT_DECLINED", "Account was not confirmed on this machine");
        const claims: EnrollmentConfirmClaims = {
          aud: audience,
          enrollmentId: pending.enrollmentId,
          expectedAccountId,
        };
        enrolled = await gatewayRequest<EnrolledAgent>(platform, `${base}/${pending.enrollmentId}/confirm`, {
          request: await signWithHostKey(pending.key, AGENT_JWS_TYPE.enrollmentConfirm, "kid", claims),
        });
        break;
      }
    } catch (err) {
      if (!(err instanceof ProtocolInvariantError) || !err.retryable) {
        keyStore.update({ pendingEnrollment: null });
        throw err;
      }
    }
    if (timers.now() >= pending.expiresAtMs) {
      abandon("ENROLLMENT_EXPIRED", "Pairing was not completed in time");
    }
    await timers.sleep(opts.pollIntervalMs ?? pending.pollIntervalMs);
  }

  // 先写身份再切换密钥：中间崩溃时 pendingEnrollment 仍在，重新运行即可补完。
  opts.saveIdentity(enrolled, pending);
  keyStore.update({ active: pending.key, pendingRotation: null, pendingEnrollment: null });
  return {
    agentId: enrolled.agentId,
    accountId: enrolled.accountId,
    credentialId: enrolled.credentialId,
  };
}
