/**
 * 登记与管理 Agent 的 HTTP 接口（规范 §6.6）。
 * 宿主机一侧的请求以待登记的私钥签名，App 一侧的请求使用带 `agent.manage` 的用户令牌。
 */
import type * as http from "node:http";

import {
  AGENT_JWS_TYPE,
  ProtocolInvariantError,
  type ClientPrincipal,
  type ClientScope,
} from "@starlink/gateway-contracts";

import type { EnrollmentService } from "./agentEnrollment.ts";
import { invalidProof, verifyAgentJws, verifySelfSignedJws } from "./agentSignatures.ts";

const MAX_BODY_BYTES = 8 * 1024;

const HTTP_STATUS: Readonly<Record<string, number>> = {
  AGENT_PROOF_INVALID: 401,
  AUTH_FORBIDDEN: 403,
  AGENT_NOT_FOUND: 404,
  ENROLLMENT_NOT_FOUND: 404,
  AGENT_OWNED_BY_OTHER_ACCOUNT: 409,
  ENROLLMENT_ACCOUNT_MISMATCH: 409,
  ENROLLMENT_NOT_APPROVED: 409,
  CREDENTIAL_SUPERSEDED: 409,
  CREDENTIAL_REVOKED: 409,
  REQUEST_BODY_TOO_LARGE: 413,
  TOO_MANY_REQUESTS: 429,
};

async function readSignedBody(req: http.IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req as AsyncIterable<Buffer>) {
    size += chunk.byteLength;
    if (size > MAX_BODY_BYTES) {
      throw new ProtocolInvariantError("REQUEST_BODY_TOO_LARGE", "Request body too large", false);
    }
    chunks.push(chunk);
  }
  try {
    const { request } = JSON.parse(Buffer.concat(chunks).toString("utf8")) as { request: unknown };
    if (typeof request === "string") return request;
  } catch {
    // 统一报告为签名无效。
  }
  throw invalidProof();
}

const respond = (res: http.ServerResponse, status: number, body: unknown): void => {
  res.writeHead(status, { "Content-Type": "application/json", "Cache-Control": "no-store" });
  res.end(JSON.stringify(body));
};

export function makeAgentHttpApi(deps: {
  readonly enrollments: EnrollmentService;
  readonly audience: () => string;
  readonly sourceAddress: (req: http.IncomingMessage) => string;
  readonly withPrincipal: (
    req: http.IncomingMessage,
    res: http.ServerResponse,
    required: ClientScope,
    handle: (principal: ClientPrincipal) => void,
  ) => void;
  readonly unbindAgent: (accountId: string, agentId: string) => void;
  readonly onEnrolled: (event: {
    readonly accountId: string;
    readonly agentId: string;
    readonly credentialId: string;
    readonly displayName: string;
  }) => void;
  readonly audit: (line: string) => void;
}): (req: http.IncomingMessage, res: http.ServerResponse, path: string) => boolean {
  const { enrollments, audit } = deps;

  const run = (res: http.ServerResponse, operation: string, work: () => unknown): void => {
    void (async () => work())().then(
      (body) => respond(res, 200, body ?? {}),
      (err: unknown) => {
        const known = err instanceof ProtocolInvariantError;
        const code = known ? err.code : "CONTROL_PLANE_UNAVAILABLE";
        audit(`REJECT ${operation} reason=${code}`);
        if (res.headersSent) return;
        // 请求体可能没有读完，不再复用这条连接。
        res.setHeader("Connection", "close");
        respond(res, known ? (HTTP_STATUS[code] ?? 400) : 503, {
          code,
          message: known ? err.message : "Control plane is unavailable",
          retryable: known ? err.retryable : true,
        });
      },
    );
  };

  const create = async (req: http.IncomingMessage) => {
    const signed = await verifySelfSignedJws(await readSignedBody(req), {
      type: AGENT_JWS_TYPE.enrollmentRequest,
      audience: deps.audience(),
    });
    const { agentId, displayName, platform } = signed.payload;
    if (agentId !== undefined && typeof agentId !== "string") throw invalidProof();
    const created = enrollments.create({
      credentialId: signed.credentialId,
      publicKeyJwk: signed.publicKeyJwk,
      agentId,
      displayName,
      platform,
      sourceAddress: deps.sourceAddress(req),
    });
    audit(`ACCEPT enrollment_create credential=${signed.credentialId}`);
    return created;
  };

  const confirm = async (req: http.IncomingMessage, enrollmentId: string) => {
    const claims = await verifyAgentJws(await readSignedBody(req), {
      type: AGENT_JWS_TYPE.enrollmentConfirm,
      audience: deps.audience(),
      publicKey: enrollments.publicKeyOf(enrollmentId),
    });
    const expected = claims["expectedAccountId"];
    if (
      claims["enrollmentId"] !== enrollmentId ||
      (expected !== undefined && typeof expected !== "string")
    ) {
      throw invalidProof();
    }
    const { firstTime, displayName, ...enrolled } = enrollments.confirm(enrollmentId, expected);
    if (firstTime) {
      audit(`ACCEPT activate agent=${enrolled.agentId} credential=${enrolled.credentialId}`);
      deps.onEnrolled({ ...enrolled, displayName });
    }
    return enrolled;
  };

  return (req, res, path) => {
    const parts = path.split("/").slice(1).map(safeDecode);
    if (parts[0] !== "v1") return false;
    const route = `${req.method} ${parts[1]}`;

    if (route === "POST agent-enrollments" && parts.length === 2) {
      run(res, "enrollment_create", () => create(req));
      return true;
    }
    if (parts[1] === "agent-enrollments" && parts[2] === "by-code" && parts[3]) {
      const userCode = parts[3];
      if (req.method === "GET" && parts.length === 4) {
        deps.withPrincipal(req, res, "agent.manage", (principal) =>
          run(res, "enrollment_review", () => enrollments.review(principal, userCode)),
        );
        return true;
      }
      if (req.method === "POST" && parts[4] === "approve" && parts.length === 5) {
        deps.withPrincipal(req, res, "agent.manage", (principal) =>
          run(res, "enrollment_approve", () => {
            enrollments.approve(principal, userCode);
            audit(`ACCEPT enrollment_approve account=${principal.accountId}`);
          }),
        );
        return true;
      }
      return false;
    }
    if (parts[1] === "agent-enrollments" && parts[2]) {
      const enrollmentId = parts[2];
      if (req.method === "GET" && parts.length === 3) {
        run(res, "enrollment_status", () => enrollments.status(enrollmentId));
        return true;
      }
      if (req.method === "POST" && parts[3] === "confirm" && parts.length === 4) {
        run(res, "enrollment_confirm", () => confirm(req, enrollmentId));
        return true;
      }
    }
    if (route === "DELETE agents" && parts[2] && parts.length === 3) {
      const agentId = parts[2];
      deps.withPrincipal(req, res, "agent.manage", (principal) =>
        run(res, "unbind", () => {
          deps.unbindAgent(principal.accountId, agentId);
          audit(`ACCEPT unbind agent=${agentId} account=${principal.accountId}`);
        }),
      );
      return true;
    }
    return false;
  };
}

function safeDecode(part: string): string {
  try {
    return decodeURIComponent(part);
  } catch {
    return "";
  }
}
