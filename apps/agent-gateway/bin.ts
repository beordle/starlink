/**
 * Standalone OS Process #1 Entrypoint: `apps/agent-gateway/bin.ts`
 *
 * Usage:
 *   node apps/agent-gateway/bin.ts --db /path/to/gateway.sqlite --port 0
 * Prints `GATEWAY_READY {"port":...,"httpBaseUrl":...,"wsBaseUrl":...}` on stdout when listening.
 */
import { startLiveGatewayServer } from "./index.ts";

function getArg(flag: string, fallback: string): string {
  const idx = process.argv.indexOf(flag);
  return idx !== -1 && process.argv[idx + 1] ? process.argv[idx + 1]! : fallback;
}

const dbPath = getArg("--db", ":memory:");
const port = Number(getArg("--port", "0"));

const server = await startLiveGatewayServer({ dbPath, port });
process.stdout.write(
  `GATEWAY_READY ${JSON.stringify({
    pid: process.pid,
    port: server.port,
    httpBaseUrl: server.httpBaseUrl,
    wsBaseUrl: server.wsBaseUrl,
  })}\n`,
);

const shutdown = async () => {
  await server.close();
  process.exit(0);
};
process.once("SIGTERM", () => void shutdown());
process.once("SIGINT", () => void shutdown());
