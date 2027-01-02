/** 宿主机调用网关 HTTP 接口：区分“网关明确拒绝”与“暂时连不上”。 */
import { ProtocolInvariantError } from "@starlink/gateway-contracts";
import type { Platform } from "@starlink/platform";
import { readBoundedFetchJson } from "@starlink/platform/httpSecurity";

const REQUEST_TIMEOUT_MS = 15_000;
const MAX_GATEWAY_RESPONSE_BYTES = 256 * 1024;

export async function gatewayRequest<T>(
  { network, timers }: Platform,
  url: string,
  body?: { readonly request: string },
): Promise<T> {
  let res: Response;
  let json: unknown;
  try {
    [res, json] = await timers.within(REQUEST_TIMEOUT_MS, async (signal) => {
      const answered = await network.fetch(url, {
        ...(body && {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body),
        }),
        redirect: "error",
        signal,
      });
      return [answered, await readBoundedFetchJson(answered, MAX_GATEWAY_RESPONSE_BYTES)] as const;
    });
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
