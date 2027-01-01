/**
 * 控制协议的版本约束（规范 §5.5）。适用于客户端领票与宿主机 Control 握手。
 *
 * 升级顺序固定为“先网关，后宿主机与客户端”，网关只需同时支持当前版本与上一个版本。
 * 数据隧道的流格式另有自己的版本。
 */
import { ProtocolInvariantError } from "./contracts.ts";

/**
 * 2：宿主机可以经 Control 连接领取机器票据（§6.7）。
 * 3：移除跨引擎接力预约，ExpectedRecoveryScope 收敛为四字段（继续兼容 v2 空 handoffReservations）。
 */
export const CONTROL_PROTOCOL_VERSION = 3;
export const MIN_CONTROL_PROTOCOL_VERSION = 2;

/** 不带版本号的对端早于这条约束，按版本 1 处理。 */
export function assertSupportedProtocol(
  declared: unknown,
  supported: { readonly min: number; readonly max: number } = {
    min: MIN_CONTROL_PROTOCOL_VERSION,
    max: CONTROL_PROTOCOL_VERSION,
  },
): void {
  const version = declared ?? 1;
  if (!Number.isSafeInteger(version) || (version as number) < 1) {
    throw new ProtocolInvariantError("PROTOCOL_VERSION_INVALID", "Invalid protocolVersion", false);
  }
  if ((version as number) < supported.min) {
    throw new ProtocolInvariantError(
      "PROTOCOL_VERSION_TOO_OLD",
      `Protocol ${version} is no longer supported (minimum ${supported.min}); upgrade required`,
      false,
    );
  }
  if ((version as number) > supported.max) {
    // 对端先于网关升级，或连到了尚未升级的副本：稍后重试即可。
    throw new ProtocolInvariantError(
      "PROTOCOL_VERSION_TOO_NEW",
      `Protocol ${version} is newer than this gateway (maximum ${supported.max})`,
      true,
    );
  }
}
