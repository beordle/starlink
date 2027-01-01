// -*- mode: Bluespec; -*-
/// 跨层端到端组合协议模型：把客户端离线发件箱（client）、网关信箱与重启（mailbox/network）、
/// 灾备日志代次切换（recovery）、按需唤醒/休眠（wake/orchestrator）与执行机器绑定/解绑（machines）
/// 拼进同一个状态机，验证层间接缝上的端到端安全性与活性。
module e2eCompositionProtocol {
  const COMMANDS: Set[str]
  const MAX_DR: int
  const MAX_EPOCHS: int
  const MAX_RESTARTS: int

  type OutboxEntry = {
    // "none" | "queued" | "sent" | "accepted" | "withdrawn" | "done"
    status: str,
    attempted: bool,
  }

  type MailboxRow = {
    // "absent" | "pending" | "dispatched" | "committed" | "cancelled" | "closed"
    status: str,
    submittedLog: int,
  }

  type InFlightReq = {
    cmd: str,
    epoch: int,
    logId: int,
  }

  type State = {
    // 客户端层
    outbox: str -> OutboxEntry,
    clientKnownLog: int,
    // 网关层（持久化 SQLite 信箱 + 易失在途派发）
    mailbox: str -> MailboxRow,
    inFlight: Set[InFlightReq],
    restarts: int,
    // 编排与宿主机层
    hostOnline: bool,
    brainEpoch: int,
    hostLog: int,
    // 宿主机本地回执："none" | "committed" | "indeterminate" | "failed_unbound"
    receipts: str -> str,
    // 执行机器绑定层
    machineBound: bool,
    // 仅用于陈述端到端性质的历史记录
    runs: str -> int,
    execBoundOk: Set[str],
  }

  pure val EMPTY_OUTBOX: OutboxEntry = { status: "none", attempted: false }
  pure val ABSENT_ROW: MailboxRow = { status: "absent", submittedLog: 0 }

  pure def isTerminalRow(status: str): bool =
    Set("committed", "cancelled", "closed").contains(status)

  pure def isActiveRow(status: str): bool =
    Set("pending", "dispatched").contains(status)

  /// 是否需要大脑仅由信箱未终态记录推导，从不独立存储（规范 §6.7）。
  pure def brainNeeded(st: State): bool =
    COMMANDS.exists(c => isActiveRow(st.mailbox.get(c).status))

  pure def hasInFlightFor(st: State, c: str): bool =
    st.inFlight.exists(m => m.cmd == c)

  var s: State

  action init = all {
    MAX_DR >= 1,
    MAX_EPOCHS >= 1,
    MAX_RESTARTS >= 0,
    s' = {
      outbox: COMMANDS.mapBy(_ => EMPTY_OUTBOX),
      clientKnownLog: 1,
      mailbox: COMMANDS.mapBy(_ => ABSENT_ROW),
      inFlight: Set(),
      restarts: 0,
      hostOnline: false,
      brainEpoch: 0,
      hostLog: 1,
      receipts: COMMANDS.mapBy(_ => "none"),
      machineBound: true,
      runs: COMMANDS.mapBy(_ => 0),
      execBoundOk: Set(),
    },
  }

  action initExhaustive = init

  // ---------------------------------------------------------------- 客户端发件箱层

  action ClientQueue = {
    nondet c = COMMANDS.oneOf()
    all {
      s.outbox.get(c).status == "none",
      s' = { ...s, outbox: s.outbox.set(c, { status: "queued", attempted: false }) },
    }
  }

  action ClientWithdrawLocal = {
    nondet c = COMMANDS.oneOf()
    val row = s.outbox.get(c)
    all {
      row.status == "queued",
      not(row.attempted),
      s' = { ...s, outbox: s.outbox.set(c, { status: "withdrawn", attempted: false }) },
    }
  }

  action ClientSendSubmit = {
    nondet c = COMMANDS.oneOf()
    nondet answered = Set(true, false).oneOf()
    val ob = s.outbox.get(c)
    val mb = s.mailbox.get(c)
    all {
      ob.status == "queued" or ob.status == "sent",
      val nextMailbox =
        if (mb.status == "absent")
          s.mailbox.set(c, { status: "pending", submittedLog: s.clientKnownLog })
        else s.mailbox
      s' = {
        ...s,
        outbox: s.outbox.set(c, { status: if (answered) "accepted" else "sent", attempted: true }),
        mailbox: nextMailbox,
      },
    }
  }

  action ClientSyncLog = all {
    s.clientKnownLog < s.hostLog,
    s' = { ...s, clientKnownLog: s.hostLog },
  }

  action ClientWithdrawGateway = {
    nondet c = COMMANDS.oneOf()
    all {
      s.mailbox.get(c).status == "pending",
      s' = { ...s, mailbox: s.mailbox.set(c, { ...s.mailbox.get(c), status: "cancelled" }) },
    }
  }

  action ClientLearnDone = {
    nondet c = COMMANDS.oneOf()
    val ob = s.outbox.get(c)
    all {
      Set("sent", "accepted").contains(ob.status),
      isTerminalRow(s.mailbox.get(c).status),
      s' = { ...s, outbox: s.outbox.set(c, { ...ob, status: "done" }) },
    }
  }

  // ---------------------------------------------------------------- 网关、编排与宿主机层

  action OrchestratorWake = all {
    brainNeeded(s),
    not(s.hostOnline),
    s.brainEpoch < MAX_EPOCHS,
    s' = { ...s, hostOnline: true, brainEpoch: s.brainEpoch + 1 },
  }

  action OrchestratorSleep = all {
    not(brainNeeded(s)),
    s.hostOnline,
    s.brainEpoch < MAX_EPOCHS,
    s' = { ...s, hostOnline: false, inFlight: Set() },
  }

  /// 网关进程重启：SQLite 信箱完好无损，但内存里尚未应答的派发请求丢失。
  action GatewayRestart = all {
    s.restarts < MAX_RESTARTS,
    s' = { ...s, inFlight: Set(), restarts: s.restarts + 1 },
  }

  /// 宿主机停机后从备份恢复进入新的灾备事件日志时间线（eventLogId 递增）。
  action HostDrRestore = all {
    not(s.hostOnline),
    s.hostLog < MAX_DR,
    s' = { ...s, hostLog: s.hostLog + 1 },
  }

  action MachineBind = all {
    not(s.machineBound),
    s' = { ...s, machineBound: true },
  }

  action MachineUnbind = all {
    s.machineBound,
    s' = { ...s, machineBound: false },
  }

  action GatewayDispatch = {
    nondet c = COMMANDS.oneOf()
    val mb = s.mailbox.get(c)
    val req = { cmd: c, epoch: s.brainEpoch, logId: mb.submittedLog }
    all {
      s.hostOnline,
      mb.status == "pending",
      s' = {
        ...s,
        mailbox: s.mailbox.set(c, { ...mb, status: "dispatched" }),
        inFlight: s.inFlight.union(Set(req)),
      },
    }
  }

  action HostConsume = {
    nondet m = s.inFlight.oneOf()
    val taken = { ...s, inFlight: s.inFlight.exclude(Set(m)) }
    val existing = s.receipts.get(m.cmd)
    val mb = s.mailbox.get(m.cmd)
    all {
      s.hostOnline,
      if (m.epoch < s.brainEpoch) {
        s' = taken
      } else if (existing != "none") {
        val settled = if (existing == "committed") "committed" else "closed"
        s' = {
          ...taken,
          mailbox: if (isActiveRow(mb.status)) s.mailbox.set(m.cmd, { ...mb, status: settled }) else s.mailbox,
        }
      } else if (m.logId != s.hostLog) {
        s' = {
          ...taken,
          receipts: s.receipts.set(m.cmd, "indeterminate"),
          mailbox: if (isActiveRow(mb.status)) s.mailbox.set(m.cmd, { ...mb, status: "closed" }) else s.mailbox,
        }
      } else if (not(s.machineBound)) {
        s' = {
          ...taken,
          receipts: s.receipts.set(m.cmd, "failed_unbound"),
          mailbox: if (isActiveRow(mb.status)) s.mailbox.set(m.cmd, { ...mb, status: "closed" }) else s.mailbox,
        }
      } else {
        s' = {
          ...taken,
          receipts: s.receipts.set(m.cmd, "committed"),
          runs: s.runs.setBy(m.cmd, n => n + 1),
          execBoundOk: if (s.machineBound) s.execBoundOk.union(Set(m.cmd)) else s.execBoundOk,
          mailbox: if (isActiveRow(mb.status)) s.mailbox.set(m.cmd, { ...mb, status: "committed" }) else s.mailbox,
        }
      },
    }
  }

  /// 网关重启后 `dispatched` 项不再有在途请求：向在线宿主机核对回执或封口为 indeterminate，防止永久卡死。
  action HostReconcileStale = {
    nondet c = COMMANDS.oneOf()
    val mb = s.mailbox.get(c)
    val existing = s.receipts.get(c)
    all {
      s.hostOnline,
      mb.status == "dispatched",
      not(hasInFlightFor(s, c)),
      if (existing == "committed") {
        s' = { ...s, mailbox: s.mailbox.set(c, { ...mb, status: "committed" }) }
      } else if (existing != "none") {
        s' = { ...s, mailbox: s.mailbox.set(c, { ...mb, status: "closed" }) }
      } else {
        s' = {
          ...s,
          receipts: s.receipts.set(c, "indeterminate"),
          mailbox: s.mailbox.set(c, { ...mb, status: "closed" }),
        }
      },
    }
  }

  action step = any {
    ClientQueue,
    ClientWithdrawLocal,
    ClientSendSubmit,
    ClientSyncLog,
    ClientWithdrawGateway,
    ClientLearnDone,
    OrchestratorWake,
    OrchestratorSleep,
    GatewayRestart,
    HostDrRestore,
    MachineBind,
    MachineUnbind,
    GatewayDispatch,
    HostConsume,
    HostReconcileStale,
  }

  action progress = any {
    ClientQueue,
    ClientSendSubmit,
    ClientSyncLog,
    OrchestratorWake,
    GatewayDispatch,
    HostConsume,
    HostReconcileStale,
    ClientLearnDone,
  }

  action walk = any { step, progress, progress }

  // ---------------------------------------------------------------- 跨层端到端安全不变量

  /// 跨离线重试、网关重启、灾备恢复、唤醒休眠与机器解绑/改绑，任意指令至多执行一次。
  invariant e2eRunsAtMostOnce = COMMANDS.forall(c => s.runs.get(c) <= 1)

  /// 无论本地离线撤回还是网关侧撤回，已撤回的指令绝不会执行。
  invariant e2eWithdrawnNeverRuns = COMMANDS.forall(c =>
    (s.outbox.get(c).status == "withdrawn" or s.mailbox.get(c).status == "cancelled") implies s.runs.get(c) == 0
  )

  /// 任何真实执行都必然发生在执行机器处于已绑定状态时，未绑定绝不执行。
  invariant e2eNoExecutionWhenUnbound = COMMANDS.forall(c =>
    s.runs.get(c) > 0 implies s.execBoundOk.contains(c)
  )

  /// 网关信箱记为 committed 时，宿主机必持有 committed 回执且真实执行过恰好一次。
  invariant e2eCommittedMatchesReceipt = COMMANDS.forall(c =>
    s.mailbox.get(c).status == "committed" implies (s.receipts.get(c) == "committed" and s.runs.get(c) == 1)
  )

  /// 跨灾备时间线降级封口（indeterminate）的指令绝不会被静默执行。
  invariant e2eDrStaleNeverExecutes = COMMANDS.forall(c =>
    s.receipts.get(c) == "indeterminate" implies s.runs.get(c) == 0
  )

  // ---------------------------------------------------------------- 跨层端到端活性性质（TLC）

  /// 在按需唤醒、派发、消费与重启后核对的弱公平调度下，进入网关信箱的活跃任务终将全部收敛到终态。
  temporal e2eWorkEventuallySettles =
    (OrchestratorWake.weakFair(s) and GatewayDispatch.weakFair(s) and
     HostConsume.weakFair(s) and HostReconcileStale.weakFair(s)) implies
      (brainNeeded(s) leadsTo not(brainNeeded(s)))
}

module e2e_composition {
  import e2eCompositionProtocol(
    COMMANDS = Set("c1", "c2"),
    MAX_DR = 2,
    MAX_EPOCHS = 2,
    MAX_RESTARTS = 1
  ).*
}

module e2eCompositionLiveness {
  import e2eCompositionProtocol(
    COMMANDS = Set("c1"),
    MAX_DR = 2,
    MAX_EPOCHS = 2,
    MAX_RESTARTS = 1
  ).*
}
