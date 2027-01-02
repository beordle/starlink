/**
 * 机器上每台 Agent 的执行进程，以及谁能使用它（规范 §6.7 第 3、4 点，模型见 `specs/machines.qnt`）。
 *
 * - 只放行网关告知过的绑定，且代次不小于见过的最大值；
 * - 新一代大脑到来时，先结束旧的执行进程，再启动新的；
 * - 绑定消失或代次落后时立即结束；大脑断开后保留一段时间，供它回来接续。
 */
import {
  MACHINE_ABANDONED_AFTER_MS,
  ProtocolInvariantError,
  type MachineAccess,
  type MachineTicketClaims,
} from "@starlink/gateway-contracts";

export type Brain = Pick<
  MachineTicketClaims,
  "agentId" | "bindingId" | "authorityEpoch" | "workspaceDir"
>;

export interface ExecProcess {
  readonly origin: URL;
  readonly authorization: string;
  /** 进程自行退出时兑现。 */
  readonly exited: Promise<void>;
  /** 返回时它启动的命令也已结束。 */
  readonly stop: () => Promise<void>;
}

export interface BrainConnection {
  readonly process: ExecProcess;
  /** 连接结束时调用一次。 */
  readonly release: () => void;
}

interface Session {
  readonly brain: Brain;
  /** 启动本身的结果；结束时据此找到要停的进程。 */
  readonly started: Promise<ExecProcess>;
  /** 同上，但会话一结束就以原因拒绝，不让连接白等。 */
  readonly ready: Promise<ExecProcess>;
  readonly fail: (reason: ProtocolInvariantError) => void;
  readonly connections: Set<(reason: ProtocolInvariantError) => void>;
  /** 正在等大脑回来时非空；调用即取消。 */
  cancelAbandon: (() => void) | null;
}

interface Permission {
  readonly bindingId: string;
  /** 见过的最大代次。 */
  floor: number;
}

/** 到时执行一次，返回取消函数。 */
export type Schedule = (delayMs: number, run: () => void) => () => void;

const denied = (message: string): ProtocolInvariantError =>
  new ProtocolInvariantError("MACHINE_ACCESS_DENIED", message, true);

export class BrainSessions {
  private readonly start: (brain: Brain) => Promise<ExecProcess>;
  private readonly abandonedAfterMs: number;
  private readonly schedule: Schedule;
  private readonly permissions = new Map<string, Permission>();
  private readonly sessions = new Map<string, Session>();
  /** 正在结束的旧进程；同一 Agent 的新进程要等它结束。 */
  private readonly stopping = new Map<string, Promise<void>>();

  constructor(opts: {
    readonly start: (brain: Brain) => Promise<ExecProcess>;
    readonly abandonedAfterMs?: number;
    readonly schedule: Schedule;
  }) {
    this.start = opts.start;
    this.abandonedAfterMs = opts.abandonedAfterMs ?? MACHINE_ABANDONED_AFTER_MS;
    this.schedule = opts.schedule;
  }

  /** 网关给出的完整状态：不在其中的绑定一律作废。 */
  applyAccess(access: MachineAccess): void {
    const previous = new Map(this.permissions);
    this.permissions.clear();
    for (const { agentId, bindingId, authorityEpoch } of access.bindings) {
      if (!Number.isSafeInteger(authorityEpoch) || authorityEpoch < 0) continue;
      const floor = Math.max(previous.get(agentId)?.floor ?? 0, authorityEpoch);
      this.permissions.set(agentId, { bindingId, floor });
    }
    for (const agentId of [...this.sessions.keys()]) this.endIfStale(agentId);
  }

  /** `onEnded`：执行进程结束，调用方须断开这条连接。 */
  async connect(
    brain: Brain,
    onEnded: (reason: ProtocolInvariantError) => void,
  ): Promise<BrainConnection> {
    const { agentId } = brain;
    if (!Number.isSafeInteger(brain.authorityEpoch) || brain.authorityEpoch < 1) {
      throw denied("Invalid authorityEpoch");
    }
    const permission = this.permissions.get(agentId);
    if (permission?.bindingId !== brain.bindingId) {
      throw denied("This agent is not assigned to this machine");
    }
    if (brain.authorityEpoch < permission.floor) {
      throw denied("A newer instance of this agent has taken over");
    }
    permission.floor = brain.authorityEpoch;
    this.endIfStale(agentId);

    const session = this.sessions.get(agentId) ?? this.open(brain);
    session.connections.add(onEnded);
    session.cancelAbandon?.();
    session.cancelAbandon = null;
    const release = (): void => {
      if (session.connections.delete(onEnded) && session.connections.size === 0) {
        session.cancelAbandon = this.schedule(this.abandonedAfterMs, () =>
          this.end(session, denied("The agent did not come back")),
        );
      }
    };
    return { process: await session.ready, release };
  }

  /** 当前的执行进程，按 Agent。 */
  running(): ReadonlyMap<string, { readonly brain: Brain; readonly connections: number }> {
    return new Map(
      [...this.sessions].map(([agentId, { brain, connections }]) => [
        agentId,
        { brain, connections: connections.size },
      ]),
    );
  }

  /** 结束全部执行进程。 */
  async close(): Promise<void> {
    this.applyAccess({ bindings: [] });
    await Promise.all(this.stopping.values());
  }

  private open(brain: Brain): Session {
    const { agentId } = brain;
    const ended = Promise.withResolvers<never>();
    const started = (this.stopping.get(agentId) ?? Promise.resolve()).then(() => {
      if (this.sessions.get(agentId) !== session) throw denied("Superseded while waiting");
      return this.start(brain);
    });
    const session: Session = {
      brain,
      started,
      ready: Promise.race([started, ended.promise]),
      fail: ended.reject,
      connections: new Set(),
      cancelAbandon: null,
    };
    session.ready.catch(() => {});
    this.sessions.set(agentId, session);
    started
      .then(({ exited }) => exited)
      .then(
        () => this.end(session, denied("The executor has exited")),
        (err: unknown) =>
          this.end(
            session,
            err instanceof ProtocolInvariantError
              ? err
              : new ProtocolInvariantError("EXECUTOR_START_FAILED", String(err), true),
          ),
      );
    return session;
  }

  private endIfStale(agentId: string): void {
    const session = this.sessions.get(agentId);
    if (!session) return;
    const permission = this.permissions.get(agentId);
    if (permission?.bindingId !== session.brain.bindingId) {
      this.end(session, denied("This agent is no longer assigned to this machine"));
    } else if (session.brain.authorityEpoch < permission.floor) {
      this.end(session, denied("A newer instance of this agent has taken over"));
    }
  }

  private end(session: Session, reason: ProtocolInvariantError): void {
    const { agentId } = session.brain;
    if (this.sessions.get(agentId) !== session) return;
    this.sessions.delete(agentId);
    session.cancelAbandon?.();
    session.fail(reason);
    for (const onEnded of session.connections) onEnded(reason);
    session.connections.clear();
    // 启动失败的没有进程可结束。
    const stopped = session.started.then(
      (process) => process.stop(),
      () => {},
    );
    this.stopping.set(agentId, stopped);
    void stopped.finally(() => {
      if (this.stopping.get(agentId) === stopped) this.stopping.delete(agentId);
    });
  }
}
