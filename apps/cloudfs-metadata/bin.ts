/**
 * 启动 cloudfs 元数据服务（规范 §6.7）：
 *   CLOUDFS_SECRET=... node apps/cloudfs-metadata/bin.ts --db /var/lib/cloudfs/metadata.sqlite \
 *     [--host 127.0.0.1] [--port 7600]
 *
 * 数据库是全部大脑数据的目录，丢失后对象存储里的内容无法还原，须单独备份。
 */
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";

import {
  loadConfigFromEnv,
  optionalSecretConfig,
  requiredSecretConfig,
} from "@starlink/platform/config";

import { startCloudfsMetadata } from "./index.ts";

function getArg(flag: string): string | undefined {
  const idx = process.argv.indexOf(flag);
  return idx === -1 ? undefined : process.argv[idx + 1] || undefined;
}

const dbPath = getArg("--db");
if (!dbPath) throw new Error("Missing required --db");

const envConfig = Effect.runSync(
  loadConfigFromEnv(
    Config.all({
      secret: requiredSecretConfig("CLOUDFS_SECRET", 32),
      metricsToken: optionalSecretConfig("STARLINK_METRICS_TOKEN"),
    }),
  ),
);

const service = await startCloudfsMetadata({
  dbPath,
  secret: envConfig.secret,
  metricsToken: getArg("--metrics-token") ?? envConfig.metricsToken,
  host: getArg("--host"),
  port: Number(getArg("--port") ?? 7600),
});
process.stdout.write(`CLOUDFS_METADATA_READY ${JSON.stringify({ url: service.url })}\n`);
const shutdown = (): void => void service.close().then(() => process.exit(0));
process.once("SIGTERM", shutdown);
process.once("SIGINT", shutdown);
