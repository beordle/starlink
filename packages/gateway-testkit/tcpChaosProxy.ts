/**
 * 单机字节级真实 TCP 混沌代理（单机版 Toxiproxy）：
 *
 * 在真实 OS 进程之间插入透明 TCP 转发层，支持动态注入以下真实网络故障：
 * - `rstAll()`：对所有活跃连接发送内核级 TCP `RST`（`socket.resetAndDestroy()`）；
 * - `setBlackhole(...)`：静默吞包而不关闭 TCP（模拟真实半开黑洞 / NAT 静默超时）；
 * - `setFragmentBytes(n)`：将写入按 `n` 字节逐片拆包（如 1 字节拆包，配合 `TCP_NODELAY`）；
 * - `setBandwidthBytesPerSec(bps)`：带真实 TCP 反压（`pause`/`resume`）的令牌桶弱网限速（如 4096 B/s = 32 kbps）；
 * - `setDelay({ delayMs, jitterMs })`：保序延迟与抖动注入；
 * - `cutAll({ rejectNew })`：立即切断当前全部连接并可拒绝后续新建连接（用于中途切断 TLS 直连验证热切中转）。
 */
import * as net from "node:net";

export interface TcpBlackholeOptions {
  readonly upstream?: boolean;
  readonly downstream?: boolean;
}

export interface TcpDelayOptions {
  readonly delayMs: number;
  readonly jitterMs?: number;
}

export interface TcpChaosStats {
  readonly acceptedConnections: number;
  readonly activeConnections: number;
  readonly bytesUpstream: number;
  readonly bytesDownstream: number;
  readonly droppedBlackholeBytes: number;
  readonly rstsInjected: number;
}

export interface TcpChaosProxy {
  readonly host: string;
  readonly port: number;
  readonly httpBaseUrl: string;
  readonly wsBaseUrl: string;
  readonly httpsBaseUrl: string;
  readonly wssBaseUrl: string;
  setTarget(target: { readonly host?: string; readonly port: number }): void;
  setBlackhole(opts: TcpBlackholeOptions | null): void;
  setFragmentBytes(bytes: number | null): void;
  setBandwidthBytesPerSec(bytesPerSec: number | null): void;
  setDelay(opts: TcpDelayOptions | null): void;
  setRejectNew(rejectNew: boolean): void;
  rstAll(): number;
  cutAll(opts?: { readonly rejectNew?: boolean }): number;
  resetFaults(): void;
  stats(): TcpChaosStats;
  close(): Promise<void>;
}

interface ConnectionPair {
  readonly client: net.Socket;
  readonly upstream: net.Socket;
  readonly timers: Set<ReturnType<typeof setTimeout>>;
  closed: boolean;
}

export async function startTcpChaosProxy(opts: {
  readonly targetHost?: string;
  readonly targetPort: number;
  readonly listenHost?: string;
  readonly listenPort?: number;
}): Promise<TcpChaosProxy> {
  const listenHost = opts.listenHost ?? "127.0.0.1";
  let targetHost = opts.targetHost ?? "127.0.0.1";
  let targetPort = opts.targetPort;

  let blackholeUpstream = false;
  let blackholeDownstream = false;
  let fragmentBytes: number | null = null;
  let bandwidthBytesPerSec: number | null = null;
  let delayConfig: TcpDelayOptions | null = null;
  let rejectNew = false;

  let acceptedConnections = 0;
  let bytesUpstream = 0;
  let bytesDownstream = 0;
  let droppedBlackholeBytes = 0;
  let rstsInjected = 0;

  const pairs = new Set<ConnectionPair>();
  let closed = false;

  const scheduleTimer = (
    pair: ConnectionPair,
    delayMs: number,
    fn: () => void,
  ): void => {
    const t = setTimeout(() => {
      pair.timers.delete(t);
      if (!pair.closed && !closed) fn();
    }, Math.max(0, delayMs));
    pair.timers.add(t);
  };

  const cleanupPair = (pair: ConnectionPair, reset = false): void => {
    if (pair.closed) return;
    pair.closed = true;
    pairs.delete(pair);
    for (const t of pair.timers) clearTimeout(t);
    pair.timers.clear();
    const tear = (s: net.Socket): void => {
      if (s.destroyed) return;
      if (reset && typeof s.resetAndDestroy === "function") {
        s.resetAndDestroy();
      } else {
        s.destroy();
      }
    };
    tear(pair.client);
    tear(pair.upstream);
  };

  const attachPipe = (
    pair: ConnectionPair,
    src: net.Socket,
    dst: net.Socket,
    direction: "upstream" | "downstream",
  ): { readonly pendingCount: () => number } => {
    // 严格 FIFO 队列保证即使在延迟/拆包/限速下也不破坏 TCP 字节序，同时通过 src.pause/resume 传递反压。
    const queue: Buffer[] = [];
    let draining = false;
    let srcEnded = false;

    const isBlackholed = (): boolean =>
      direction === "upstream" ? blackholeUpstream : blackholeDownstream;

    const countBytes = (n: number): void => {
      if (direction === "upstream") bytesUpstream += n;
      else bytesDownstream += n;
    };

    const flushNext = (): void => {
      if (pair.closed || closed || dst.destroyed) {
        draining = false;
        return;
      }
      const next = queue.shift();
      if (!next) {
        draining = false;
        if (srcEnded && !isBlackholed() && !dst.writableEnded) {
          dst.end();
        } else if (!src.destroyed) {
          src.resume();
        }
        return;
      }

      if (isBlackholed()) {
        droppedBlackholeBytes += next.byteLength;
        // 黑洞期间丢弃字节且保持连接悬空
        flushNext();
        return;
      }

      const bps = bandwidthBytesPerSec;
      const frag = fragmentBytes;
      // 计算本次发出的切片大小：受 fragmentBytes 或限速步长约束
      let sliceSize = next.byteLength;
      if (frag !== null && frag > 0 && sliceSize > frag) {
        sliceSize = frag;
      }
      if (bps !== null && bps > 0) {
        // 以 ~25ms 为节拍切片，保证限速平滑且不会单次写出大块数据
        const maxPerTick = Math.max(64, Math.floor(bps / 40));
        if (sliceSize > maxPerTick) sliceSize = maxPerTick;
      }

      const chunk = sliceSize < next.byteLength ? next.subarray(0, sliceSize) : next;
      if (sliceSize < next.byteLength) {
        queue.unshift(next.subarray(sliceSize));
      }

      const delayCfg = delayConfig;
      const extraDelay =
        delayCfg && delayCfg.delayMs >= 0
          ? delayCfg.delayMs +
            (delayCfg.jitterMs && delayCfg.jitterMs > 0
              ? Math.floor(Math.random() * (delayCfg.jitterMs + 1))
              : 0)
          : 0;

      const writeChunk = (): void => {
        if (pair.closed || closed || dst.destroyed) {
          draining = false;
          return;
        }
        if (isBlackholed()) {
          droppedBlackholeBytes += chunk.byteLength;
          flushNext();
          return;
        }
        countBytes(chunk.byteLength);
        const canContinue = dst.write(chunk);
        const paceMs =
          bps !== null && bps > 0 ? Math.max(1, Math.ceil((chunk.byteLength * 1000) / bps)) : 0;

        const proceed = (): void => {
          if (paceMs > 0) {
            scheduleTimer(pair, paceMs, flushNext);
          } else if (frag !== null && frag > 0 && queue.length > 0) {
            // 让出事件循环确保小分片真正作为独立 TCP 段写出
            setImmediate(() => {
              if (!pair.closed && !closed) flushNext();
            });
          } else {
            flushNext();
          }
        };

        if (canContinue) {
          proceed();
        } else {
          dst.once("drain", proceed);
        }
      };

      if (extraDelay > 0) {
        scheduleTimer(pair, extraDelay, writeChunk);
      } else {
        writeChunk();
      }
    };

    src.on("data", (data: Buffer) => {
      if (pair.closed || closed) return;
      if (isBlackholed()) {
        droppedBlackholeBytes += data.byteLength;
        return;
      }
      queue.push(data);
      if (queue.length >= 4 || bandwidthBytesPerSec !== null || fragmentBytes !== null) {
        src.pause();
      }
      if (!draining) {
        draining = true;
        flushNext();
      }
    });

    src.on("end", () => {
      srcEnded = true;
      if (!draining && !isBlackholed() && !dst.destroyed && !dst.writableEnded) {
        dst.end();
      }
    });
    const pendingCount = (): number => queue.length + (draining ? 1 : 0);
    return { pendingCount };
  };

  const server = net.createServer((client) => {
    if (closed || rejectNew) {
      if (typeof client.resetAndDestroy === "function") {
        client.resetAndDestroy();
        rstsInjected += 1;
      } else {
        client.destroy();
      }
      return;
    }

    acceptedConnections += 1;
    client.setNoDelay(true);
    const upstream = net.connect({ host: targetHost, port: targetPort });
    upstream.setNoDelay(true);

    const pair: ConnectionPair = {
      client,
      upstream,
      timers: new Set(),
      closed: false,
    };
    pairs.add(pair);

    const upPipe = attachPipe(pair, client, upstream, "upstream");
    const downPipe = attachPipe(pair, upstream, client, "downstream");

    const onClientTear = (): void => cleanupPair(pair);
    const onUpstreamTear = (): void => {
      // 上游正常发完响应并关闭时，若下行限速/拆包队列尚有未排空字节，留给 downPipe 写完并自行 client.end()
      if (downPipe.pendingCount() === 0) cleanupPair(pair);
    };
    const onUpstreamError = (): void => cleanupPair(pair);
    client.on("error", onClientTear);
    client.on("close", onClientTear);
    upstream.on("error", onUpstreamError);
    upstream.on("close", onUpstreamTear);
    void upPipe;
  });

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(opts.listenPort ?? 0, listenHost, () => {
      server.off("error", reject);
      resolve();
    });
  });

  const addr = server.address() as net.AddressInfo;
  const host = addr.address === "::" || addr.address === "0.0.0.0" ? "127.0.0.1" : addr.address;
  const port = addr.port;

  return {
    host,
    port,
    httpBaseUrl: `http://${host}:${port}`,
    wsBaseUrl: `ws://${host}:${port}`,
    httpsBaseUrl: `https://${host}:${port}`,
    wssBaseUrl: `wss://${host}:${port}`,
    setTarget(next) {
      if (next.host !== undefined) targetHost = next.host;
      targetPort = next.port;
    },
    setBlackhole(bh) {
      blackholeUpstream = bh?.upstream ?? false;
      blackholeDownstream = bh?.downstream ?? false;
    },
    setFragmentBytes(bytes) {
      fragmentBytes = bytes !== null && bytes > 0 ? Math.floor(bytes) : null;
    },
    setBandwidthBytesPerSec(bps) {
      bandwidthBytesPerSec = bps !== null && bps > 0 ? bps : null;
    },
    setDelay(delay) {
      delayConfig = delay;
    },
    setRejectNew(next) {
      rejectNew = next;
    },
    rstAll() {
      const snapshot = [...pairs];
      for (const pair of snapshot) {
        cleanupPair(pair, true);
        rstsInjected += 1;
      }
      return snapshot.length;
    },
    cutAll(cutOpts) {
      if (cutOpts?.rejectNew !== undefined) rejectNew = cutOpts.rejectNew;
      const snapshot = [...pairs];
      for (const pair of snapshot) {
        cleanupPair(pair, true);
        rstsInjected += 1;
      }
      return snapshot.length;
    },
    resetFaults() {
      blackholeUpstream = false;
      blackholeDownstream = false;
      fragmentBytes = null;
      bandwidthBytesPerSec = null;
      delayConfig = null;
      rejectNew = false;
    },
    stats() {
      return {
        acceptedConnections,
        activeConnections: pairs.size,
        bytesUpstream,
        bytesDownstream,
        droppedBlackholeBytes,
        rstsInjected,
      };
    },
    async close() {
      if (closed) return;
      closed = true;
      for (const pair of [...pairs]) cleanupPair(pair, false);
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}
