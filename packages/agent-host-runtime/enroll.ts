/**
 * 本机配对的宿主机一侧（规范 §6.6 第 3 点）：生成密钥、请用户在 App 批准、
 * 再在本机确认批准者的账号，之后才激活。
 */
import * as os from "node:os";
import { DatabaseSync } from "node:sqlite";

import {
  AGENT_JWS_TYPE,
  ProtocolInvariantError,
  gatewayAudience,
  keyFingerprint,
  type EnrolledAgent,
  type EnrollmentConfirmClaims,
  type EnrollmentCreated,
  type EnrollmentRequestClaims,
  type EnrollmentStatus,
} from "@starlink/gateway-contracts";

import {
  hasLocalData,
  localDataOwner,
  prepareHostDatabase,
  readHostIdentity,
  writeHostIdentity,
} from "./hostIdentity.ts";
import {
  generateHostKey,
  signWithHostKey,
  type HostKeyStore,
  type PendingEnrollment,
} from "./hostKeyStore.ts";

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

async function request<T>(url: string, body?: { readonly request: string }): Promise<T> {
  let res: Response;
  let json: unknown;
  try {
    res = await fetch(url, {
      ...(body && {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      }),
      redirect: "error",
      signal: AbortSignal.timeout(15_000),
    });
    json = await res.json();
  } catch (err) {
    throw new ProtocolInvariantError(
      "GATEWAY_UNREACHABLE",
      `Cannot reach gateway: ${err instanceof Error ? err.message : String(err)}`,
      true,
    );
  }
  if (res.ok) return json as T;
  const { code, message, retryable } = (json ?? {}) as Partial<ProtocolInvariantError>;
  throw new ProtocolInvariantError(
    code ?? `HTTP_${res.status}`,
    message ?? "Gateway rejected the request",
    retryable ?? res.status >= 500,
  );
}

export interface EnrollmentPrompt {
  readonly userCode: string;
  readonly keyFingerprint: string;
  readonly replacesExistingAgent: boolean;
  readonly expiresAtMs: number;
}

/** 返回后本机即可启动守护进程。可重复调用：未完成的登记会接着进行。 */
export async function enrollHost(opts: {
  readonly gatewayUrl: string;
  readonly dbPath: string;
  readonly keyStore: HostKeyStore;
  readonly displayName?: string;
  /** 无人值守时事先指定账号；不提供时必须由 `confirmAccount` 当面确认。 */
  readonly expectAccountId?: string;
  readonly confirmAccount?: (accountLabel: string) => Promise<boolean>;
  readonly onPrompt: (prompt: EnrollmentPrompt) => void;
  readonly pollIntervalMs?: number;
}): Promise<EnrolledAgent> {
  const { keyStore, confirmAccount } = opts;
  if (opts.expectAccountId === undefined && !confirmAccount) {
    throw new ProtocolInvariantError(
      "ACCOUNT_CONFIRMATION_REQUIRED",
      "Provide confirmAccount or expectAccountId",
      false,
    );
  }
  const audience = gatewayAudience(opts.gatewayUrl);
  const base = `${audience}/v1/agent-enrollments`;
  const db = new DatabaseSync(opts.dbPath);
  try {
    prepareHostDatabase(db);
    const owner = localDataOwner(db);
    if (owner !== null && opts.expectAccountId !== undefined && owner !== opts.expectAccountId) {
      throw new ProtocolInvariantError(
        "AGENT_OWNED_BY_OTHER_ACCOUNT",
        "This machine's data belongs to another account",
        false,
      );
    }
    const expectedAccountId = opts.expectAccountId ?? owner ?? undefined;
    const existingAgentId = readHostIdentity(db)?.agentId;

    const begin = async (): Promise<PendingEnrollment> => {
      const nowMs = Date.now();
      const keys = keyStore.load();
      const key = await generateHostKey(nowMs);
      const claims: EnrollmentRequestClaims = {
        aud: audience,
        agentId: existingAgentId,
        displayName: opts.displayName ?? os.hostname(),
        platform: `${os.type()} ${os.release()}`,
      };
      const created = await request<EnrollmentCreated>(base, {
        request: await signWithHostKey(key, AGENT_JWS_TYPE.enrollmentRequest, "jwk", claims),
      });
      const pending: PendingEnrollment = {
        key,
        enrollmentId: created.enrollmentId,
        userCode: created.userCode,
        audience,
        pollIntervalMs: created.pollIntervalMs,
        expiresAtMs: nowMs + created.expiresInMs,
        // 有数据却没有密钥，说明数据来自别处或旧备份，无法证明是最新的。
        needsDisasterRecovery: keys.active === null && hasLocalData(db),
      };
      keyStore.update({ pendingEnrollment: pending });
      return pending;
    };

    const status = (p: PendingEnrollment): Promise<EnrollmentStatus> =>
      request<EnrollmentStatus>(`${base}/${p.enrollmentId}`);

    const resume = async (): Promise<PendingEnrollment | null> => {
      const saved = keyStore.load().pendingEnrollment;
      if (!saved || saved.audience !== audience || Date.now() >= saved.expiresAtMs) return null;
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
      replacesExistingAgent: existingAgentId !== undefined,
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
          enrolled = await request<EnrolledAgent>(`${base}/${pending.enrollmentId}/confirm`, {
            request: await signWithHostKey(
              pending.key,
              AGENT_JWS_TYPE.enrollmentConfirm,
              "kid",
              claims,
            ),
          });
          break;
        }
      } catch (err) {
        if (!(err instanceof ProtocolInvariantError) || !err.retryable) {
          keyStore.update({ pendingEnrollment: null });
          throw err;
        }
      }
      if (Date.now() >= pending.expiresAtMs) {
        abandon("ENROLLMENT_EXPIRED", "Pairing was not completed in time");
      }
      await sleep(opts.pollIntervalMs ?? pending.pollIntervalMs);
    }

    // 先写身份再切换密钥：中间崩溃时 pendingEnrollment 仍在，重新运行即可补完。
    writeHostIdentity(db, {
      agentId: enrolled.agentId,
      accountId: enrolled.accountId,
      needsDisasterRecovery: pending.needsDisasterRecovery,
    });
    keyStore.update({ active: pending.key, pendingRotation: null, pendingEnrollment: null });
    return {
      agentId: enrolled.agentId,
      accountId: enrolled.accountId,
      credentialId: enrolled.credentialId,
    };
  } finally {
    db.close();
  }
}
