/** 本机托管的 Agent 配对（规范 §6.6 第 3 点）：身份写入 Host SQLite，跟随数据。 */
import { DatabaseSync } from "node:sqlite";

import { pairWithGateway, type PairingOptions } from "@starlink/device-identity";
import type { EnrolledAgent } from "@starlink/gateway-contracts";

import {
  hasLocalData,
  localDataOwner,
  prepareHostDatabase,
  readHostIdentity,
  writeHostIdentity,
} from "./hostIdentity.ts";

/** 返回后本机即可启动守护进程。可重复调用：未完成的登记会接着进行。 */
export async function enrollHost(
  opts: PairingOptions & { readonly dbPath: string },
): Promise<EnrolledAgent> {
  const db = new DatabaseSync(opts.dbPath);
  try {
    prepareHostDatabase(db);
    return await pairWithGateway({
      ...opts,
      kind: "agent",
      existingId: readHostIdentity(db)?.agentId,
      ownerAccountId: localDataOwner(db) ?? undefined,
      // 有数据却没有密钥，说明数据来自别处或旧备份，无法证明是最新的。
      needsDisasterRecovery: () => opts.keyStore.load().active === null && hasLocalData(db),
      saveIdentity: ({ agentId, accountId }, { needsDisasterRecovery }) =>
        writeHostIdentity(db, { agentId, accountId, hostMode: "local_hosted", needsDisasterRecovery }),
    });
  } finally {
    db.close();
  }
}
