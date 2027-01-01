/**
 * 假模型：实现 Codex 用到的 Responses 接口。把用户的最后一句话当作命令，让引擎执行它，
 * 再把命令的输出作为回答。收到的请求逐行写进 `log`，供场景检查上下文与执行结果。
 */
import * as fs from "node:fs";
import * as http from "node:http";

export interface ModelRequest {
  readonly model: string;
  readonly input: readonly {
    readonly type: string;
    readonly role?: string;
    readonly output?: unknown;
    readonly content?: readonly { readonly text?: string }[];
  }[];
}

const answer = (request: ModelRequest, id: string): object => {
  const last = request.input.at(-1)!;
  if (last.type === "function_call_output" || last.type === "custom_tool_call_output") {
    const text = typeof last.output === "string" ? last.output : JSON.stringify(last.output);
    return { type: "message", role: "assistant", id: `m${id}`, content: [{ type: "output_text", text }] };
  }
  const user = request.input.filter((item) => item.type === "message" && item.role === "user").at(-1);
  const cmd = (user?.content ?? []).map((part) => part.text ?? "").join("");
  return {
    type: "function_call",
    id: `f${id}`,
    call_id: `c${id}`,
    name: "exec_command",
    arguments: JSON.stringify({ cmd, yield_time_ms: 20_000 }),
  };
};

export function startModel(port: number, log: string): Promise<http.Server> {
  let count = 0;
  const server = http.createServer((req, res) => {
    let body = "";
    req.on("data", (chunk) => (body += chunk));
    req.on("end", () => {
      if (!req.url?.endsWith("/responses")) return void res.writeHead(404).end("{}");
      const request = JSON.parse(body) as ModelRequest;
      fs.appendFileSync(log, `${JSON.stringify(request)}\n`);
      const id = `resp_${++count}`;
      const item = answer(request, id);
      const emit = (type: string, data: object): void =>
        void res.write(`event: ${type}\ndata: ${JSON.stringify({ type, ...data })}\n\n`);
      res.writeHead(200, { "content-type": "text/event-stream" });
      emit("response.created", { response: { id } });
      emit("response.output_item.added", { output_index: 0, item });
      emit("response.output_item.done", { output_index: 0, item });
      emit("response.completed", {
        response: { id, usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 } },
      });
      res.end();
    });
  });
  return new Promise((resolve) => server.listen(port, "127.0.0.1", () => resolve(server)));
}
