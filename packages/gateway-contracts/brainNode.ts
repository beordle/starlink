/**
 * 编排方与 vmia 节点之间的接口（规范 §6.7 第 6 点，模型 `specs/orchestrator.qnt`）。
 *
 * 节点上报全部实际，取回全部应有，然后照办；两边都不发“启动”“停止”这样的事件，
 * 所以请求丢失、重复或任意一方重启之后，再同步一次就重新对齐。
 */

/** 节点程序每次运行先登记。此前那次运行发出、尚未送达的上报，从此以旧任期被拒绝。 */
export interface NodeOpened {
  readonly term: number;
}

export interface BrainReport {
  readonly launchId: string;
  /** `exited`：这次启动的进程确已全部退出，而且不会再有。 */
  readonly state: "running" | "stopping" | "exited";
}

export interface NodeSyncRequest {
  readonly term: number;
  /** 最多同时运行多少个大脑。 */
  readonly capacity: number;
  readonly brains: readonly BrainReport[];
}

export interface DesiredBrain {
  readonly launchId: string;
  /**
   * `start`：还没有见过它运行，本机没有就启动。
   * `keep`：曾经运行过，本机没有说明整台机器重启了，上报 `exited`，不能再启动。
   */
  readonly action: "start" | "keep" | "stop";
  /** 大脑数据所在的 cloudfs 会话；同一台 Agent 始终相同。 */
  readonly dataSession: string;
  readonly imageDigest: string;
}

/** 总是该节点的全部应有启动。没有事要节点做时，最多等 `NODE_SYNC_WAIT_MS` 才返回。 */
export interface NodeSyncResponse {
  readonly brains: readonly DesiredBrain[];
}

/** 大脑数据存在哪里。只在编排方配置，写入与删除因此不会指向不同的地方。 */
export interface BrainStorage {
  /** `cloudfs-metadata` 的地址。 */
  readonly metadataUrl: string;
  /** 桶的地址：`https://BUCKET.HOST` 或 `https://HOST/BUCKET`。 */
  readonly objectsUrl: string;
  readonly region: string;
  /** 大脑数据的对象名前缀，首尾没有 `/`。 */
  readonly prefix: string;
  readonly accessKey: string;
  readonly secretKey: string;
  readonly sessionToken?: string;
}

/** 启动一个大脑所需的秘密，只在内存中传递和保存。 */
export interface BrainSecrets {
  /** 网关签发的一次性启动授权（§6.6 第 4 点）。 */
  readonly launchGrant: string;
  readonly storage: BrainStorage & { readonly metadataToken: string };
  /** 模型凭据，以环境变量交给引擎。 */
  readonly engineEnv: Readonly<Record<string, string>>;
}

export const NODE_SYNC_WAIT_MS = 20_000;
/** 节点这么久没有同步，就认定失联，在别处启动它的大脑。 */
export const NODE_LOST_AFTER_MS = 60_000;
