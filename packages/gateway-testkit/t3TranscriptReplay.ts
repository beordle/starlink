/**
 * `t3TranscriptReplay.ts` — Uses `t3code`'s exact `makeInMemoryStdio()` + `AcpClient.make(stdio)`
 * (`packages/effect-acp`) to replay `t3code`'s own NDJSON ACP transcript fixtures
 * (`fixtures/t3code/acp_elicitation.ndjson`) in pure `Effect` memory streams (0 child processes, 0 HTTP stubs)!
 */
import * as fs from "node:fs";

import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";

import * as AcpClient from "effect-acp/client";
import { makeInMemoryStdio } from "../effect-acp/src/_internal/stdio.ts";

interface T3ReplayRecord {
  readonly type: "transcript_start" | "expect_outbound" | "emit_inbound" | "runtime_exit";
  readonly label?: string;
  readonly frame?: {
    readonly kind: "request" | "response" | "notification";
    readonly method: string;
    readonly params?: Record<string, unknown>;
    readonly result?: Record<string, unknown>;
  };
}

export const replayT3AcpTranscriptInMemory = (opts: {
  readonly transcriptPath: string;
  readonly workspaceDir: string;
}) =>
  Effect.gen(function* () {
    const rawLines = fs
      .readFileSync(opts.transcriptPath, "utf8")
      .split(/\r?\n/u)
      .map((l) => l.trim())
      .filter(Boolean)
      .map((l) => JSON.parse(l) as T3ReplayRecord);

    const { stdio, input, output } = yield* makeInMemoryStdio();
    const encoder = new TextEncoder();
    const pushInboundJsonLine = (obj: unknown) =>
      Queue.offer(input, encoder.encode(`${JSON.stringify(obj)}\n`));

    let nextInboundReqId = 500;
    const matchedLabels: string[] = [];

    const driverFiber = yield* Effect.gen(function* () {
      let outboundRemainder = "";
      const takeOutboundLine = Effect.gen(function* () {
        while (true) {
          const nl = outboundRemainder.indexOf("\n");
          if (nl !== -1) {
            const line = outboundRemainder.slice(0, nl).trim();
            outboundRemainder = outboundRemainder.slice(nl + 1);
            if (line.length > 0) return line;
          }
          const chunk = yield* Queue.take(output);
          outboundRemainder += chunk;
        }
      });

      let lastObservedClientReqId: number | string = 1;
      for (const rec of rawLines) {
        if (rec.type === "transcript_start" || rec.type === "runtime_exit") {
          continue;
        }
        if (rec.type === "expect_outbound" && rec.frame) {
          const outboundLine = yield* takeOutboundLine;
          const parsed = JSON.parse(outboundLine) as { id?: number | string; method?: string };
          if (rec.frame.kind === "request" && parsed.id !== undefined) {
            lastObservedClientReqId = parsed.id;
          }
          matchedLabels.push(rec.label ?? rec.frame.method);
          continue;
        }
        if (rec.type === "emit_inbound" && rec.frame) {
          if (rec.frame.kind === "response") {
            yield* pushInboundJsonLine({
              jsonrpc: "2.0",
              id: lastObservedClientReqId,
              result: rec.frame.result ?? {},
            });
          } else if (rec.frame.kind === "notification") {
            yield* pushInboundJsonLine({
              jsonrpc: "2.0",
              method: rec.frame.method,
              params: rec.frame.params ?? {},
            });
          } else if (rec.frame.kind === "request") {
            yield* pushInboundJsonLine({
              jsonrpc: "2.0",
              id: nextInboundReqId++,
              method: rec.frame.method,
              params: rec.frame.params ?? {},
            });
          }
        }
      }
    }).pipe(Effect.forkChild);

    const chunksObserved: string[] = [];
    const elicitationsObserved: string[] = [];

    const acp = yield* AcpClient.make(stdio);
    yield* acp.handleSessionUpdate((n) =>
      Effect.sync(() => {
        if (
          n.update.sessionUpdate === "agent_message_chunk" &&
          n.update.content.type === "text"
        ) {
          chunksObserved.push(n.update.content.text);
        }
      }),
    );
    yield* acp.handleElicitation((req) =>
      Effect.sync(() => {
        elicitationsObserved.push(req.message);
        return {
          action: "accept" as const,
          content: {
            schema_vs_ui_flexibility: "Strict schemas (Recommended)",
          },
        };
      }),
    );

    const init = yield* acp.agent.initialize({
      protocolVersion: 2,
      clientCapabilities: {
        elicitation: { form: {} },
      },
      clientInfo: { name: "amg-t3-replay", version: "0.1.0" },
    });
    const sess = yield* acp.agent.createSession({
      cwd: opts.workspaceDir,
      mcpServers: [],
    });
    const promptRes = yield* acp.agent.prompt({
      sessionId: sess.sessionId,
      prompt: [{ type: "text", text: "replay fixture prompt" }],
    });
    yield* Fiber.join(driverFiber);

    return {
      summary: `${init.agentInfo?.name ?? "acp"}:${promptRes.stopReason}`,
      matchedLabels,
      elicitationsObserved,
      chunksObserved,
    };
  });
