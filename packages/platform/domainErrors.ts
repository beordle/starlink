/**
 * 基于 `effect/Schema.TaggedError` 的分层领域错误通道。
 *
 * 内部 Effect 管线通过 `Effect.catchTag("AuthError" | "MailboxError" | ...)` 在编译期穷举错误分支；
 * 在网络/RPC 边界则与零依赖的 `@starlink/gateway-contracts` `ProtocolInvariantError` 双向无损互转，
 * 既保持线协议 100% 向后兼容，又不破坏契约包的零依赖约束。
 */
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import { ProtocolInvariantError } from "@starlink/gateway-contracts";

const domainErrorFields = {
  code: Schema.String,
  message: Schema.String,
  retryable: Schema.Boolean,
} as const;

export class AuthError extends Schema.TaggedError<AuthError>()("AuthError", domainErrorFields) {}

export class RateLimitError extends Schema.TaggedError<RateLimitError>()(
  "RateLimitError",
  domainErrorFields,
) {}

export class MailboxError extends Schema.TaggedError<MailboxError>()(
  "MailboxError",
  domainErrorFields,
) {}

export class TunnelError extends Schema.TaggedError<TunnelError>()(
  "TunnelError",
  domainErrorFields,
) {}

export class MachineError extends Schema.TaggedError<MachineError>()(
  "MachineError",
  domainErrorFields,
) {}

export class ValidationError extends Schema.TaggedError<ValidationError>()(
  "ValidationError",
  domainErrorFields,
) {}

export class ControlPlaneError extends Schema.TaggedError<ControlPlaneError>()(
  "ControlPlaneError",
  domainErrorFields,
) {}

export type StarlinkDomainError =
  | AuthError
  | RateLimitError
  | MailboxError
  | TunnelError
  | MachineError
  | ValidationError
  | ControlPlaneError;

export const StarlinkDomainErrorSchema = Schema.Union([
  AuthError,
  RateLimitError,
  MailboxError,
  TunnelError,
  MachineError,
  ValidationError,
  ControlPlaneError,
]);

export function classifyDomainErrorTag(code: string): StarlinkDomainError["_tag"] {
  if (
    code.startsWith("AUTH_") ||
    code.startsWith("CREDENTIAL_") ||
    code.startsWith("WS_TICKET_") ||
    code === "INVALID_PROOF" ||
    code === "SCOPE_FORBIDDEN" ||
    code === "PERMISSION_DENIED"
  ) {
    return "AuthError";
  }
  if (
    code.includes("RATE_LIMIT") ||
    code.startsWith("TOO_MANY_") ||
    code.includes("HANDSHAKE_CAP") ||
    code.includes("CAPACITY_")
  ) {
    return "RateLimitError";
  }
  if (
    code.startsWith("MAILBOX_") ||
    code.startsWith("COMMAND_") ||
    code.startsWith("APPROVAL_") ||
    code.startsWith("OFFLINE_COMMAND_") ||
    code.startsWith("CONVERSATION_") ||
    code.startsWith("RUN_")
  ) {
    return "MailboxError";
  }
  if (
    code.startsWith("TUNNEL_") ||
    code.startsWith("ENDPOINT_") ||
    code.startsWith("STREAM_") ||
    code.startsWith("NORTHBOUND_") ||
    code.startsWith("DATA_") ||
    code.startsWith("FRAME_")
  ) {
    return "TunnelError";
  }
  if (
    code.startsWith("MACHINE_") ||
    code.startsWith("WORKSPACE_") ||
    code.startsWith("EXEC_") ||
    code.startsWith("DIRECT_")
  ) {
    return "MachineError";
  }
  if (
    code.startsWith("INVALID_") ||
    code.startsWith("MALFORMED_") ||
    code.startsWith("PAYLOAD_") ||
    code.startsWith("REQUEST_BODY_") ||
    code.startsWith("PROTOCOL_")
  ) {
    return "ValidationError";
  }
  return "ControlPlaneError";
}

export function fromProtocolInvariantError(err: ProtocolInvariantError): StarlinkDomainError {
  const fields = {
    code: err.code,
    message: err.message,
    retryable: err.retryable,
  };
  switch (classifyDomainErrorTag(err.code)) {
    case "AuthError":
      return new AuthError(fields);
    case "RateLimitError":
      return new RateLimitError(fields);
    case "MailboxError":
      return new MailboxError(fields);
    case "TunnelError":
      return new TunnelError(fields);
    case "MachineError":
      return new MachineError(fields);
    case "ValidationError":
      return new ValidationError(fields);
    case "ControlPlaneError":
      return new ControlPlaneError(fields);
  }
}

export function toProtocolInvariantError(err: StarlinkDomainError): ProtocolInvariantError {
  return new ProtocolInvariantError(err.code, err.message, err.retryable);
}

export const isStarlinkDomainError = (err: unknown): err is StarlinkDomainError =>
  err instanceof AuthError ||
  err instanceof RateLimitError ||
  err instanceof MailboxError ||
  err instanceof TunnelError ||
  err instanceof MachineError ||
  err instanceof ValidationError ||
  err instanceof ControlPlaneError;

export const mapToDomainError = <A, R>(
  effect: Effect.Effect<A, ProtocolInvariantError, R>,
): Effect.Effect<A, StarlinkDomainError, R> => Effect.mapError(effect, fromProtocolInvariantError);

export const mapToProtocolError = <A, R>(
  effect: Effect.Effect<A, StarlinkDomainError, R>,
): Effect.Effect<A, ProtocolInvariantError, R> => Effect.mapError(effect, toProtocolInvariantError);
