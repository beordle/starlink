/** 宿主机调用网关 HTTP 接口：区分“网关明确拒绝”与“暂时连不上”。 */
import { ProtocolInvariantError } from "@starlink/gateway-contracts";

export async function gatewayRequest<T>(
  url: string,
  body?: { readonly request: string },
): Promise<T> {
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
