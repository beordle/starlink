/**
 * Standalone OS Process #1 Entrypoint: `apps/agent-gateway/bin.ts`
 *
 * Usage:
 *   node apps/agent-gateway/bin.ts --db /path/to/gateway.sqlite --port 0 \
 *     --auth-jwks <file | https URL> --auth-issuer <iss> --auth-audience <aud>
 *     --public-url https://gateway.example [--trust-forwarded-for]
 * `--public-url` 是宿主机与客户端使用的地址，宿主机的签名以它为受众；缺省只适合本机调试。
 *     [--orchestrator-jwks <file | https URL> --orchestrator-issuer <iss> --orchestrator-audience <aud>]
 * `--orchestrator-*` 描述云端编排方，签发方与受众须和账号系统不同；不提供时没有云端启动接口。
 *     [--machine-ticket-key <Ed25519 私钥 JWK 文件>]
 * 签发机器票据（规范 §6.7）的密钥；多副本必须相同，不提供时每次启动现场生成，只适合单副本。
 * 三个 `--auth-*` 参数描述签发访问令牌的账号系统，缺一不可：没有它们网关不会启动。
 * Prints `GATEWAY_READY {"port":...,"httpBaseUrl":...,"wsBaseUrl":...}` on stdout when listening.
 */
import { readFileSync, statSync } from "node:fs";

import * as Effect from "effect/Effect";

import { makeMachineTicketSigner } from "@starlink/machine-link";

import { loadJwks, makeJwtClientAuthenticator } from "@starlink/access-tokens";
import { loadConfigFromEnv, optionalSecretConfig } from "@starlink/platform/config";
import { makeOptionalSecret } from "@starlink/platform/secrets";
import { startLiveGatewayServer } from "./index.ts";
import { loadMailboxCipherFromFile } from "./mailboxCipher.ts";
import { makeJwtOrchestratorAuthenticator } from "./orchestratorAuth.ts";

function getArg(flag: string, fallback: string): string {
  const idx = process.argv.indexOf(flag);
  return idx !== -1 && process.argv[idx + 1] ? process.argv[idx + 1]! : fallback;
}

function requireArg(flag: string): string {
  const value = getArg(flag, "");
  if (!value) {
    throw new Error(`Missing required ${flag}`);
  }
  return value;
}

const dbPath = getArg("--db", ":memory:");
const port = Number(getArg("--port", "0"));

const clientAuth = {
  jwks: loadJwks(requireArg("--auth-jwks")),
  issuer: requireArg("--auth-issuer"),
  audience: requireArg("--auth-audience"),
};
const machineTicketKey = getArg("--machine-ticket-key", "");
const mailboxKeyFile = getArg("--mailbox-key-file", "");
const orchestratorJwks = getArg("--orchestrator-jwks", "");
const recheckMsRaw = getArg("--recheck-ms", "");
const drainCutoffMsRaw = getArg("--drain-cutoff-ms", "");
const drainCutoffMs = drainCutoffMsRaw ? Number(drainCutoffMsRaw) : undefined;
const envMetricsToken = Effect.runSync(
  loadConfigFromEnv(optionalSecretConfig("STARLINK_METRICS_TOKEN")),
);

const server = await startLiveGatewayServer({
  dbPath,
  port,
  gatewayId: getArg("--gateway-id", "") || undefined,
  publicUrl: getArg("--public-url", "") || undefined,
  trustForwardedFor: process.argv.includes("--trust-forwarded-for"),
  metricsToken: makeOptionalSecret(getArg("--metrics-token", "") || envMetricsToken, "metricsToken"),
  credentialRecheckMs: recheckMsRaw ? Number(recheckMsRaw) : undefined,
  drainTimings:
    drainCutoffMs !== undefined
      ? {
          batchSignalWindowMs: Math.min(5_000, Math.max(50, Math.floor(drainCutoffMs / 2))),
          hardStreamCutoffOffsetMs: drainCutoffMs,
          totalGraceBudgetMs: drainCutoffMs + 5_000,
        }
      : undefined,
  machineTicketSigner: machineTicketKey
    ? await (() => {
        if ((statSync(machineTicketKey).mode & 0o077) !== 0) {
          throw new Error(
            `${machineTicketKey} holds private machine ticket key and must not be accessible to other users (chmod 600)`,
          );
        }
        return makeMachineTicketSigner(JSON.parse(readFileSync(machineTicketKey, "utf8")));
      })()
    : undefined,
  mailboxCipher: mailboxKeyFile ? loadMailboxCipherFromFile(mailboxKeyFile) : undefined,
  clientAuthenticator: makeJwtClientAuthenticator(clientAuth),
  orchestratorAuthenticator: orchestratorJwks
    ? makeJwtOrchestratorAuthenticator({
        jwks: loadJwks(orchestratorJwks),
        issuer: requireArg("--orchestrator-issuer"),
        audience: requireArg("--orchestrator-audience"),
        clientAuth,
      })
    : undefined,
});
process.stdout.write(
  `GATEWAY_READY ${JSON.stringify({
    pid: process.pid,
    gatewayId: server.gatewayId,
    port: server.port,
    httpBaseUrl: server.httpBaseUrl,
    wsBaseUrl: server.wsBaseUrl,
  })}\n`,
);

process.on("SIGUSR1", () => {
  const res = server.initiatePodDrain();
  process.stdout.write(
    `GATEWAY_DRAINING ${JSON.stringify({
      pid: process.pid,
      gatewayId: server.gatewayId,
      newlyEntered: res.newlyEntered,
      drainFrames: res.drainFrames.length,
    })}\n`,
  );
});

const shutdown = async () => {
  await server.close();
  process.exit(0);
};
process.once("SIGTERM", () => void shutdown());
process.once("SIGINT", () => void shutdown());
