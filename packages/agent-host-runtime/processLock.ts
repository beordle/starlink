/**
 * 一份宿主机数据同一时刻只由一个进程使用（规范 §5.5）。
 *
 * 新版本若在旧进程退出前启动，它的崩溃恢复会把旧进程正在执行的任务当成事故，两个进程还会各自认领副作用。
 * 锁由操作系统随进程一起释放，进程被强杀也不会遗留。
 */
import { DatabaseSync } from "node:sqlite";

import { ProtocolInvariantError } from "@starlink/gateway-contracts";

const SQLITE_BUSY = 5;

/** 占用数据目录，返回释放函数。已被占用时抛出 `HOST_DATA_IN_USE`。 */
export function lockHostData(dbPath: string): () => void {
  if (dbPath === ":memory:") return () => {};
  const lock = new DatabaseSync(`${dbPath}.lock`);
  try {
    lock.exec("BEGIN EXCLUSIVE");
  } catch (err) {
    lock.close();
    if ((err as { errcode?: number }).errcode !== SQLITE_BUSY) throw err;
    throw new ProtocolInvariantError(
      "HOST_DATA_IN_USE",
      `Another agent host process is still using ${dbPath}`,
      true,
    );
  }
  return () => lock.close();
}
