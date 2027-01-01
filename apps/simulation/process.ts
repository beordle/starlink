/** 一个可以崩溃和重启的进程，连同它的磁盘。 */
import * as fs from "node:fs";
import * as path from "node:path";

import type { SimulatedNetwork } from "./network.ts";

/**
 * 崩溃时磁盘停在那一刻，其后旧进程写的都不算数，所以新进程用的是副本。
 * 数据库都开着 `synchronous`，已提交的内容一定在文件里。
 */
export class Disk {
  private readonly base: string;
  private generation = 0;

  constructor(base: string) {
    this.base = base;
    fs.mkdirSync(this.dir, { recursive: true });
  }

  get dir(): string {
    return path.join(this.base, `disk-${this.generation}`);
  }

  freeze(): void {
    const from = this.dir;
    this.generation += 1;
    fs.cpSync(from, this.dir, { recursive: true });
  }
}

interface Running {
  readonly close: () => Promise<void>;
}

export class SimulatedProcess<T extends Running> {
  readonly name: string;
  private readonly network: SimulatedNetwork;
  private readonly disk: Disk;
  private readonly launch: (dataDir: string) => Promise<T>;
  /** 已经崩溃、代码还没有全部结束的旧进程。 */
  private ending: Promise<void> = Promise.resolve();
  current: T | null = null;

  constructor(opts: {
    readonly name: string;
    readonly network: SimulatedNetwork;
    readonly dir: string;
    readonly start: (dataDir: string) => Promise<T>;
  }) {
    this.name = opts.name;
    this.network = opts.network;
    this.disk = new Disk(opts.dir);
    this.launch = opts.start;
  }

  async start(): Promise<void> {
    await this.ending;
    this.network.revive(this.name);
    this.current = await this.launch(this.disk.dir);
  }

  /** 正常退出。 */
  async stop(): Promise<void> {
    const { current } = this;
    this.current = null;
    await this.ending;
    await current?.close();
  }

  /** 像断电一样立即消失。 */
  crash(): void {
    const { current } = this;
    if (!current) return;
    this.current = null;
    this.network.kill(this.name);
    this.disk.freeze();
    this.ending = current.close().catch(() => {});
  }
}
