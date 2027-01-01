/**
 * 内存网络：HTTP 与 WebSocket 的实现照旧，只是字节不经过操作系统。
 *
 * 每个参与者从自己的名字看出去（`endpoint`），所以可以单独延迟、隔开两方，或让一方突然消失。
 * 唯一不受虚拟时间控制的是 `ws` 自己等待关闭握手的时限；虚拟时间里它永远不会到期。
 * 与 TCP 一样：同一条连接上字节有序；隔开期间既不丢也不到，恢复后继续；只有断开才会丢。
 */
import * as http from "node:http";
import { Duplex } from "node:stream";

import type { Network, Timers } from "@starlink/platform";

const FIRST_PORT = 20_000;
/** 一条连接最多积压多少未送达的数据，超过后写入方要等。 */
const IN_FLIGHT_BYTES = 256 * 1024;

const reset = (): Error => Object.assign(new Error("Connection reset by peer"), { code: "ECONNRESET" });
const refused = (port: number): Error =>
  Object.assign(new Error(`Connection refused: 127.0.0.1:${port}`), { code: "ECONNREFUSED" });

/** 送到对方时要做的事。 */
type Delivery = (peer: SimulatedSocket) => void;

/** 连接的一端。`http` 与 `ws` 会调用 `net.Socket` 的几个方法，这里它们没有作用。 */
class SimulatedSocket extends Duplex {
  peer!: SimulatedSocket;
  readonly remoteAddress = "127.0.0.1";
  private readonly link: Link;
  /** 已经发出、还没有到对方的，按顺序。 */
  private readonly inFlight: Delivery[] = [];
  private delivering = false;

  constructor(link: Link) {
    super({ writableHighWaterMark: IN_FLIGHT_BYTES });
    this.link = link;
    link.sockets.add(this);
  }

  setNoDelay(): this {
    return this;
  }
  setKeepAlive(): this {
    return this;
  }
  setTimeout(): this {
    return this;
  }
  ref(): this {
    return this;
  }
  unref(): this {
    return this;
  }
  destroySoon(): void {
    if (this.writableFinished) this.destroy();
    else this.end(() => this.destroy());
  }

  override _read(): void {}

  override _write(chunk: Buffer, _encoding: string, done: () => void): void {
    const copy = Buffer.from(chunk);
    this.send(
      (peer) => {
        if (!peer.destroyed) peer.push(copy);
        done();
      },
      () => done(),
    );
  }

  override _final(done: () => void): void {
    this.send(
      (peer) => void (peer.destroyed || peer.push(null)),
      () => {},
    );
    done();
  }

  override _destroy(err: Error | null, done: (err: Error | null) => void): void {
    this.link.sockets.delete(this);
    // 正常关闭时，已经发出的先到，对方才知道连接断了；异常断开时丢弃它们。
    if (err) this.inFlight.length = 0;
    this.send(
      (peer) => void (peer.destroyed || peer.destroy(peer.readableEnded ? undefined : reset())),
      () => {},
    );
    done(err);
  }

  private send(delivery: Delivery, onDrop: () => void): void {
    this.inFlight.push(delivery);
    this.inFlightDrops.push(onDrop);
    if (!this.delivering) this.deliverNext();
  }

  private readonly inFlightDrops: (() => void)[] = [];

  private deliverNext(): void {
    this.delivering = this.inFlight.length > 0;
    if (!this.delivering) return;
    this.link.after(
      () => {
        // 同一时刻到达的一起交付。
        this.inFlightDrops.splice(0);
        for (const deliver of this.inFlight.splice(0)) deliver(this.peer);
        this.deliverNext();
      },
      this,
      () => {
        this.inFlight.splice(0);
        for (const drop of this.inFlightDrops.splice(0)) drop();
        this.delivering = false;
      },
    );
  }
}

/** 两个参与者之间的路。 */
class Link {
  readonly sockets = new Set<SimulatedSocket>();
  latencyMs: () => number;
  /** 可能同时有几个原因。 */
  private blocks = 0;
  private blackholes = 0;
  private held: (() => void)[] = [];
  private readonly taintedSockets = new Set<SimulatedSocket>();
  private readonly timers: Timers;

  constructor(timers: Timers, latencyMs: () => number) {
    this.timers = timers;
    this.latencyMs = latencyMs;
  }

  /** 一段路程之后执行；被隔开时等到恢复；处于黑洞期则静默丢包制造半开连接。 */
  after(run: () => void, socket?: SimulatedSocket, onDrop?: () => void): void {
    this.timers.after(this.latencyMs(), () => {
      if (this.blackholes > 0) {
        if (socket) {
          this.taintedSockets.add(socket);
          if (socket.peer) this.taintedSockets.add(socket.peer);
        }
        onDrop?.();
        return;
      }
      if (this.blocks > 0) this.held.push(run);
      else run();
    });
  }

  block(): void {
    this.blocks += 1;
  }

  heal(): void {
    this.blocks -= 1;
    if (this.blocks > 0) return;
    for (const run of this.held.splice(0)) run();
  }

  blackhole(): void {
    this.blackholes += 1;
  }

  unblackhole(): void {
    this.blackholes -= 1;
    if (this.blackholes > 0) return;
    for (const socket of [...this.taintedSockets]) {
      if (!socket.destroyed) socket.destroy(reset());
    }
    this.taintedSockets.clear();
  }

  cut(): void {
    for (const socket of [...this.sockets]) socket.destroy(reset());
  }
}

interface Listener {
  readonly owner: string;
  readonly server: http.Server;
}

export class SimulatedNetwork {
  private readonly listeners = new Map<number, Listener>();
  private readonly links = new Map<string, Link>();
  private readonly gone = new Set<string>();
  private readonly timers: Timers;
  private readonly latencyMs: () => number;
  private nextPort = FIRST_PORT;

  constructor(timers: Timers, latencyMs: () => number) {
    this.timers = timers;
    this.latencyMs = latencyMs;
  }

  /** `name` 所见的网络。 */
  endpoint(name: string): Network["Service"] {
    const agent = new http.Agent({ keepAlive: false, maxSockets: Infinity });
    agent.createConnection = (options) => this.dial(name, Number((options as { port?: unknown }).port));
    return {
      listen: async (server, { port: wanted }) => {
        const port = wanted === 0 ? this.nextPort++ : wanted;
        if (this.listeners.has(port)) throw new Error(`Port ${port} is already in use`);
        this.listeners.set(port, { owner: name, server });
        server.once("close", () => this.listeners.delete(port));
        return port;
      },
      agent,
      fetch: (input, init) => fetchThrough(agent, input, init),
    };
  }

  /** 两方之间不通，连接还在。返回恢复的函数。 */
  partition(a: string, b: string): () => void {
    const link = this.linkOf(a, b);
    link.block();
    return () => link.heal();
  }

  /** 两方之间进入静默黑洞（半开 TCP）：发出的数据与 FIN/RST 全部静默丢弃，迫使心跳/看门狗判活。 */
  blackhole(a: string, b: string): () => void {
    const link = this.linkOf(a, b);
    link.blackhole();
    return () => link.unblackhole();
  }

  /** 断开两方之间现有的全部连接，随时可以重连。 */
  cut(a: string, b: string): void {
    this.linkOf(a, b).cut();
  }

  /** 进程突然消失：对方看到连接重置，它自己什么也发不出去，也不再能监听或拨号，直到 `revive`。 */
  kill(name: string): void {
    this.gone.add(name);
    for (const [port, { owner }] of this.listeners) if (owner === name) this.listeners.delete(port);
    for (const [key, link] of this.links) if (key.split("|").includes(name)) link.cut();
  }

  /** 世界结束：丢弃所有连接。`ws` 等待关闭握手的 30 秒用的是系统时钟，不丢弃会拖住进程退出。 */
  close(): void {
    for (const link of this.links.values()) link.cut();
  }

  /** 同名的新进程启动之前调用；旧进程的代码此时必须已经全部结束。 */
  revive(name: string): void {
    this.gone.delete(name);
  }

  private linkOf(a: string, b: string): Link {
    const key = [a, b].sort().join("|");
    let link = this.links.get(key);
    if (!link) this.links.set(key, (link = new Link(this.timers, a === b ? () => 0 : this.latencyMs)));
    return link;
  }

  private dial(from: string, port: number): Duplex {
    const listener = this.listeners.get(port);
    const link = this.linkOf(from, listener?.owner ?? "nobody");
    const near = new SimulatedSocket(link);
    near.peer = new SimulatedSocket(link);
    near.peer.peer = near;
    // 服务端接手之前断开，没有人会知道；接手之后不再兜底，漏接错误会像真实运行时一样使进程崩溃。
    const ignore = (): void => {};
    near.peer.on("error", ignore);
    if (!listener || this.gone.has(from)) {
      link.after(() => near.destroy(refused(port)), near);
      return near;
    }
    link.after(() => {
      if (near.destroyed || near.peer.destroyed) return;
      // 路上的工夫，对方可能已经不在了。
      if (this.listeners.get(port) !== listener) return near.destroy(refused(port));
      listener.server.emit("connection", near.peer);
      near.peer.off("error", ignore);
    }, near);
    return near;
  }
}

/** 用给定的 `http.Agent` 实现 `fetch` 中用到的部分：不跟随重定向，正文为文本。 */
const fetchThrough = async (
  agent: http.Agent,
  input: string | URL | Request,
  init: RequestInit = {},
): Promise<Response> => {
  const { body, signal, method = "GET", headers } = init;
  if (body !== undefined && body !== null && typeof body !== "string") throw new TypeError("Only text bodies");
  signal?.throwIfAborted();
  return new Promise((resolve, reject) => {
    const req = http.request(
      input instanceof Request ? input.url : input,
      {
        method,
        agent,
        headers: {
          ...Object.fromEntries(new Headers(headers)),
          ...(body && { "content-length": String(Buffer.byteLength(body)) }),
        },
      },
      async (res) => {
        try {
          const chunks: Buffer[] = [];
          for await (const chunk of res as AsyncIterable<Buffer>) chunks.push(chunk);
          const status = res.statusCode!;
          if (status >= 300 && status < 400) throw new TypeError("Unexpected redirect");
          resolve(
            new Response(status === 204 ? null : Buffer.concat(chunks), {
              status,
              headers: { "content-type": res.headers["content-type"] ?? "text/plain" },
            }),
          );
        } catch (err) {
          reject(err);
        } finally {
          signal?.removeEventListener("abort", abort);
        }
      },
    );
    const abort = (): void => void req.destroy(signal!.reason as Error);
    signal?.addEventListener("abort", abort, { once: true });
    req.on("error", (err) => {
      signal?.removeEventListener("abort", abort);
      reject(signal?.aborted ? signal.reason : err);
    });
    req.end(body ?? undefined);
  });
};
