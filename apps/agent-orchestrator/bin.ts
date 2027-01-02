/**
 * 云端编排方（规范 §6.7）。配置写在一个 JSON 文件里，其中有密钥，权限须为 0600：
 *   node apps/agent-orchestrator/bin.ts --config orchestrator.json
 *   node apps/agent-orchestrator/bin.ts jwks --config orchestrator.json > orchestrator-jwks.json
 *   node apps/agent-orchestrator/bin.ts node-token NODE_ID --config orchestrator.json
 *
 * `jwks` 输出的公钥交给网关的 `--orchestrator-jwks`；`node-token` 输出某个节点的访问令牌。
 * 配置各项见 `OrchestratorConfig`。只提供明文 HTTP，对外的 TLS 由前面的反向代理负责。
 */
import * as fs from "node:fs";

import * as Effect from "effect/Effect";

import { loadJwks, makeJwtClientAuthenticator } from "@starlink/access-tokens";
import { loadConfigFromEnv, optionalSecretConfig } from "@starlink/platform/config";
import { makeSecret, unwrapSecret } from "@starlink/platform/secrets";

import {
  gatewayClientLayer,
  nodeToken,
  orchestratorJwks,
  startOrchestrator,
  type OrchestratorOptions,
} from "./index.ts";

interface OrchestratorConfig
  extends Omit<OrchestratorOptions, "gateway" | "clientAuthenticator" | "onNotice"> {
  /** 与网关的 `--orchestrator-issuer`、`--orchestrator-audience` 一致。 */
  readonly gateway: {
    readonly url: string;
    readonly orchestratorId: string;
    readonly issuer: string;
    readonly audience: string;
    /** Ed25519 私钥：`openssl genpkey -algorithm ed25519 -out orchestrator.pem`。 */
    readonly privateKeyFile: string;
  };
  /** 账号系统，与网关的 `--auth-*` 相同。 */
  readonly clientAuth: { readonly jwks: string; readonly issuer: string; readonly audience: string };
}

const configAt = process.argv.indexOf("--config");
const configFile = configAt === -1 ? undefined : process.argv[configAt + 1];
if (!configFile) throw new Error("Missing required --config");
if ((fs.statSync(configFile).mode & 0o077) !== 0) {
  throw new Error(`${configFile} holds secrets and must not be accessible to other users (chmod 600)`);
}
const { gateway, clientAuth, ...options } = JSON.parse(
  fs.readFileSync(configFile, "utf8"),
) as OrchestratorConfig;
if ((fs.statSync(gateway.privateKeyFile).mode & 0o077) !== 0) {
  throw new Error(
    `${gateway.privateKeyFile} holds private key and must not be accessible to other users (chmod 600)`,
  );
}
const privateKeyPem = makeSecret(fs.readFileSync(gateway.privateKeyFile, "utf8"), "orchestratorPrivateKey");
const envMetricsToken = Effect.runSync(loadConfigFromEnv(optionalSecretConfig("STARLINK_METRICS_TOKEN")));

if (process.argv[2] === "jwks") {
  process.stdout.write(`${JSON.stringify(await orchestratorJwks(unwrapSecret(privateKeyPem)))}\n`);
} else if (process.argv[2] === "node-token") {
  process.stdout.write(`${nodeToken(unwrapSecret(options.nodeSecret), process.argv[3] ?? "")}\n`);
} else {
  const orchestrator = await startOrchestrator({
    ...options,
    nodeSecret: makeSecret(unwrapSecret(options.nodeSecret), "nodeSecret"),
    metricsToken: options.metricsToken ?? envMetricsToken,
    gateway: gatewayClientLayer({
      ...gateway,
      gatewayUrl: gateway.url,
      privateKeyPem: unwrapSecret(privateKeyPem),
    }),
    clientAuthenticator: makeJwtClientAuthenticator({ ...clientAuth, jwks: loadJwks(clientAuth.jwks) }),
    onNotice: ({ code, message }) =>
      void process.stderr.write(`ORCHESTRATOR_NOTICE ${code}: ${message}\n`),
  });
  process.stdout.write(`ORCHESTRATOR_READY ${JSON.stringify({ url: orchestrator.url })}\n`);
  const shutdown = (): void => void orchestrator.close().then(() => process.exit(0));
  process.once("SIGTERM", shutdown);
  process.once("SIGINT", shutdown);
}
