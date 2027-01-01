/** 内存里的对象存储，只实现编排方删除数据时用到的 S3 请求，每页 2 个。 */
import * as http from "node:http";

const PAGE = 2;

export interface FakeObjectStore {
  /** 尚未监听；地址为 `{origin}/bucket`，访问密钥编号为 `ak`。 */
  readonly server: http.Server;
  readonly keys: Set<string>;
  readonly requests: string[];
  /** 返回正文就代替正常应答。 */
  readonly faults: { answer: ((request: string) => { status: number; body: string } | null) | null };
}

export function makeFakeObjectStore(): FakeObjectStore {
  const keys = new Set<string>();
  const requests: string[] = [];
  const faults: FakeObjectStore["faults"] = { answer: null };
  const server = http.createServer((req, res) => {
    const url = new URL(req.url!, "http://s3");
    const request = `${req.method} ${url.pathname.slice("/bucket/".length)}`;
    requests.push(request);
    const fault = faults.answer?.(request);
    if (fault) return res.writeHead(fault.status).end(fault.body);
    if (!req.headers.authorization?.startsWith("AWS4-HMAC-SHA256 Credential=ak/")) {
      return res.writeHead(403).end();
    }
    if (req.method === "DELETE") {
      keys.delete(request.slice("DELETE ".length));
      return res.writeHead(204).end();
    }
    const found = [...keys].filter((key) => key.startsWith(url.searchParams.get("prefix")!)).sort();
    const contents = found.slice(0, PAGE).map((key) => `<Contents><Key>${key}</Key></Contents>`);
    res.end(`<?xml version="1.0"?><ListBucketResult xmlns="x">${contents.join("")}</ListBucketResult>`);
  });
  return { server, keys, requests, faults };
}
