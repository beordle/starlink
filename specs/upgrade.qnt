// -*- mode: Bluespec; -*-
/// 升级：换下宿主机进程，以及宿主机与网关的协议版本并存（规范 §5.5）。
///
/// 宿主机是任务的唯一事实来源，升级就是在同一份本地数据上用新进程接替旧进程。Launcher 先让旧进程排空，
/// 再结束它、启动新的；操作者也可能弄错顺序，或者进程中途崩溃。模型检查的是：排空过的升级不打断任何任务，
/// 任何顺序都不会让两个进程同时使用这份数据，也不会让任务重复执行。
///
/// 本机与平台托管的宿主机规则相同；平台托管换实例时的密钥与租约见 launch.qnt。网关副本的滚动升级见
/// network.qnt，回滚到旧备份见 recovery.qnt，指令的送达见 mailbox.qnt。未建模：审批、引擎切换。
module upgradeProtocol {
  /// 证明对任何取值成立；重放与穷举的规模见文件末尾。
  const CONVERSATION: str -> str
  const CRASHES: int
  const RESTARTS: int

  // ---------------------------------------------------------------- 类型

  /// status: "none" | "queued" | "pending" | "running" | "stopping" | "completed" | "interrupted" | "unknown"
  type Run = { conversation: str, status: str, starts: int }

  type State = {
    // 进程："off" | "serving" | "draining"
    processes: str -> str,
    // 本地数据的结构版本；新版本第一次打开时迁移，旧版本从此打不开。
    dataVersion: int,
    gatewayVersion: int,
    runs: str -> Run,
    runOrder: List[str],
    // 剩余次数
    crashes: int,
    restarts: int,
    // 只用于陈述性质的历史
    crashed: bool,
    startedWhileDraining: bool,
  }

  /// 每个版本的程序各有一个协议版本与数据版本，编号相同。
  pure val VERSION = Map("old" -> 1, "new" -> 2)

  // ---------------------------------------------------------------- 规则

  pure def isActive(task: Run): bool = Set("running", "stopping").contains(task.status)
  pure def isTurnInProgress(s: State): bool = s.runs.keys().exists(r => isActive(s.runs.get(r)))

  /// 正在使用本地数据的进程。
  pure def inUseBy(s: State): Set[str] = s.processes.keys().filter(p => s.processes.get(p) != "off")

  /// 网关同时支持自己的版本与上一个版本，不支持比自己新的：所以必须先升级网关。
  pure def canConnect(s: State, p: str): bool =
    VERSION.get(p) <= s.gatewayVersion and VERSION.get(p) >= s.gatewayVersion - 1

  pure def isOnline(s: State): bool = inUseBy(s).exists(p => canConnect(s, p))

  /// 会话空出来后，按提交顺序让下一个任务就绪。结果不明的任务挡住后面的，等用户处理。
  pure def promote(s: State, conversation: str): State = {
    val mine = s.runOrder.select(r => s.runs.get(r).conversation == conversation)
    val isBusy = mine.select(r =>
      isActive(s.runs.get(r)) or Set("pending", "unknown").contains(s.runs.get(r).status)).length() > 0
    val waiting = mine.select(r => s.runs.get(r).status == "queued")
    if (isBusy or waiting.length() == 0) s
    else { ...s, runs: s.runs.setBy(waiting.head(), task => { ...task, status: "pending" }) }
  }

  pure def setStatus(s: State, r: str, status: str): State =
    promote({ ...s, runs: s.runs.setBy(r, task => { ...task, status: status }) }, s.runs.get(r).conversation)

  // ---------------------------------------------------------------- 动作

  var s: State

  pure def initialState(gatewayVersion: int, crashes: int, restarts: int): State = {
    processes: Map("old" -> "serving", "new" -> "off"),
    dataVersion: 1,
    gatewayVersion: gatewayVersion,
    runs: CONVERSATION.keys().mapBy(r =>
      { conversation: CONVERSATION.get(r), status: "none", starts: 0 }),
    runOrder: [],
    crashes: crashes,
    restarts: restarts,
    crashed: false,
    startedWhileDraining: false,
  }

  action init = {
    nondet gatewayVersion = Set(1, 2).oneOf()
    s' = initialState(gatewayVersion, CRASHES, RESTARTS)
  }

  /// 排空期间照常收指令：新任务留在本地队列里。
  action Submit = {
    nondet r = s.runs.keys().oneOf()
    all {
      isOnline(s),
      s.runs.get(r).status == "none",
      s' = setStatus({ ...s, runOrder: s.runOrder.append(r) }, r, "queued"),
    }
  }

  /// 排空期间照常响应停止。
  action Stop = {
    nondet r = s.runs.keys().oneOf()
    val status = s.runs.get(r).status
    all {
      isOnline(s),
      Set("queued", "pending", "running").contains(status),
      s' = setStatus(s, r, if (status == "running") "stopping" else "interrupted"),
    }
  }

  /// 宿主机循环：把一个就绪的任务交给引擎。不依赖是否连着网关。
  action StartTurn = {
    nondet p = s.processes.keys().oneOf()
    nondet r = s.runs.keys().oneOf()
    all {
      s.processes.get(p) == "serving",
      s.runs.get(r).status == "pending",
      s' = { ...s,
        runs: s.runs.setBy(r, task => { ...task, status: "running", starts: task.starts + 1 }),
        startedWhileDraining: s.startedWhileDraining or s.processes.get(p) == "draining" },
    }
  }

  /// 排空中的宿主机循环：就绪的任务留在原处。
  action DrainingWorkerIdles = all { inUseBy(s).exists(p => s.processes.get(p) == "draining"), s' = s }

  action TurnFinished = {
    nondet r = s.runs.keys().oneOf()
    val status = s.runs.get(r).status
    all {
      inUseBy(s) != Set(),
      isActive(s.runs.get(r)),
      s' = setStatus(s, r, if (status == "stopping") "interrupted" else "completed"),
    }
  }

  /// Launcher 请当前进程排空。
  action Drain = {
    nondet p = s.processes.keys().oneOf()
    all {
      s.processes.get(p) == "serving",
      s.restarts > 0,
      s' = { ...s, processes: s.processes.set(p, "draining") },
    }
  }

  /// 进程报告已排空，Launcher 随即结束它。
  action ExitDrained = {
    nondet p = s.processes.keys().oneOf()
    all {
      s.processes.get(p) == "draining",
      not(isTurnInProgress(s)),
      s' = { ...s, processes: s.processes.set(p, "off"), restarts: s.restarts - 1 },
    }
  }

  /// 进程崩溃，或没有排空就被结束。
  action Crash = {
    nondet p = s.processes.keys().oneOf()
    all {
      s.crashes > 0,
      s.processes.get(p) != "off",
      s' = { ...s, processes: s.processes.set(p, "off"), crashes: s.crashes - 1, crashed: true },
    }
  }

  /// 启动一个版本。数据正被别的进程使用、或已被更新的版本迁移过时，它自行退出，什么也不改。
  /// 上一个进程留下的在途任务无法确认结果，记为 unknown，不自动重跑。
  action Start = {
    nondet p = s.processes.keys().oneOf()
    all {
      s.processes.get(p) == "off",
      s' = if (inUseBy(s) != Set() or VERSION.get(p) < s.dataVersion) s
           else { ...s,
             processes: s.processes.set(p, "serving"),
             dataVersion: VERSION.get(p),
             runs: s.runs.keys().mapBy(r => {
               val task = s.runs.get(r)
               if (isActive(task)) { ...task, status: "unknown" } else task
             }) },
    }
  }

  action UpgradeGateway = all { s.gatewayVersion < 2, s' = { ...s, gatewayVersion: s.gatewayVersion + 1 } }

  action step = any {
    Submit, Stop, StartTurn, DrainingWorkerIdles, TurnFinished, Drain, ExitDrained, Crash, Start,
    UpgradeGateway,
  }

  action walk = any { step, step, Submit, StartTurn, TurnFinished, Start }

  // ---------------------------------------------------------------- 性质

  /// 只要没有崩溃或强行结束，升级就不会让任何任务变成“结果不明”。
  invariant upgradeInterruptsNothing =
    s.runs.keys().exists(r => s.runs.get(r).status == "unknown") implies s.crashed

  /// 换多少次进程，一个任务也只交给引擎一次。
  invariant startsAtMostOnce = s.runs.keys().forall(r => s.runs.get(r).starts <= 1)

  invariant dataHasOneUser = inUseBy(s).size() <= 1

  invariant drainStartsNothing = not(s.startedWhileDraining)

  /// 先升级网关，则新旧宿主机都始终连得上。
  invariant upgradedGatewayServesBoth =
    s.gatewayVersion == 2 implies s.processes.keys().forall(p => canConnect(s, p))

  /// 没有任务在执行、也没有结果不明的任务挡着时，排队的任务总有一个就绪：换进程不会让队列停住。
  invariant queueKeepsMoving = s.runs.keys().forall(r =>
    s.runs.get(r).status == "queued" implies s.runs.keys().exists(other => and {
      s.runs.get(other).conversation == s.runs.get(r).conversation,
      Set("pending", "running", "stopping", "unknown").contains(s.runs.get(other).status),
    }))

  // ---------------------------------------------------------------- 活性性质（TLC）

  /// 只要在途任务最终结束且排空进程最终退出，任何进程都不会永久卡在 draining 状态。
  temporal drainingEventuallyExits =
    (TurnFinished.weakFair(s) and ExitDrained.weakFair(s)) implies
      (inUseBy(s).exists(p => s.processes.get(p) == "draining")
        leadsTo not(inUseBy(s).exists(p => s.processes.get(p) == "draining")))
}

module upgrade {
  /// 同一会话的任务依次执行；两个会话互不等待。
  import upgradeProtocol(
    CONVERSATION = Map("r1" -> "cv1", "r2" -> "cv1", "r3" -> "cv2"),
    CRASHES = 1,
    RESTARTS = 2
  ).*

  action initExhaustive = init
}
