// -*- mode: Bluespec; -*-
/// 引擎切换：一个任务因额度用尽或登录失效而失败，且还没动过手时，位置先替它留着，等用户换个引擎接着做
/// （规范 §5.2 第 2 条）。
///
/// 多个客户端看着同一个会话，手里的画面各有新旧：有人点接力，有人点停止，有人点继续队列，还可能谁都不点。
/// 模型检查的是这些操作以任意顺序到达宿主机时，同一会话不会并行执行，放弃过的任务也不会复活。
///
/// 指令怎样送到宿主机由 mailbox.qnt 描述。未建模：审批、灾备恢复（见 recovery.qnt）。
module handoff {
  // ---------------------------------------------------------------- 类型

  /// status: "none" | "queued" | "pending" | "running" | "stopping" | "awaiting"（等人接力）
  ///       | "completed" | "interrupted" | "failed" | "unknown"
  type Run = {
    status: str,
    // 第几次尝试，0 表示还没有。
    attempt: int,
    // 这次尝试绑定的引擎，创建后不再改变。
    engine: str,
    sideEffect: bool,
    // 预约编号：每次预约、释放或新建尝试都递增，旧画面上的接力因此失效。
    generation: int,
    expired: bool,
    // 事故已由用户确认过，不再阻塞队列。
    resolved: bool,
  }

  /// 客户端画面上的一个任务。
  type Seen = { attempt: int, generation: int, isAwaiting: bool, isBlocking: bool }

  type State = {
    runs: str -> Run,
    runOrder: List[str],
    // 新任务默认用哪个引擎。
    engine: str,
    // 客户端画面；打开之后不会自己更新。
    screens: str -> (str -> Seen),
    // 剩余次数
    failures: int,
    crashes: int,
    // 只用于陈述性质的历史
    starts: Set[(str, int, str)],
    duplicateStarts: bool,
    decisions: str -> int,
    // 用户停止、放弃或逾期无人接力的任务。
    givenUp: Set[str],
    revived: Set[str],
    // 可能已有副作用，却被接力重做的任务。
    redone: Set[str],
    // 接力生效时，用户看到的却是另一次尝试。
    misapplied: bool,
  }

  pure val ENGINES = Set("e1", "e2")
  pure val NO_RUN: Run = {
    status: "none", attempt: 0, engine: "", sideEffect: false, generation: 0, expired: false, resolved: false,
  }
  pure val UNSEEN: Seen = { attempt: 0, generation: 0, isAwaiting: false, isBlocking: false }

  // ---------------------------------------------------------------- 队列

  pure def isActive(task: Run): bool = Set("pending", "running", "stopping", "awaiting").contains(task.status)

  /// 结果不明，或动过手之后失败：用户看过之前，后面的都不启动。
  pure def isBlocking(task: Run): bool =
    not(task.resolved) and (task.status == "unknown" or (task.status == "failed" and task.sideEffect))

  pure def spawn(s: State, r: str, engine: str): State = {
    val task = s.runs.get(r)
    { ...s,
      runs: s.runs.set(r, { ...NO_RUN,
        status: "pending", attempt: task.attempt + 1, engine: engine, generation: task.generation + 1 }),
      revived: if (s.givenUp.contains(r)) s.revived.union(Set(r)) else s.revived }
  }

  pure def promote(s: State): State = {
    val queued = s.runOrder.select(r => s.runs.get(r).status == "queued")
    if (queued.length() == 0
        or s.runs.keys().exists(r => isActive(s.runs.get(r)) or isBlocking(s.runs.get(r)))) s
    else spawn(s, queued.head(), s.engine)
  }

  pure def finish(s: State, r: str, status: str): State =
    promote({ ...s, runs: s.runs.setBy(r, task => { ...task, status: status }) })

  /// 放弃接力：释放位置，任务落回失败。
  pure def release(s: State, r: str): State =
    { ...s,
      runs: s.runs.setBy(r, task =>
        { ...task, status: "failed", generation: task.generation + 1, expired: false }),
      givenUp: s.givenUp.union(Set(r)) }

  // ---------------------------------------------------------------- 动作

  var s: State

  pure def initialState(runs: Set[str], failures: int, crashes: int): State = {
    runs: runs.mapBy(_ => NO_RUN),
    runOrder: [],
    engine: "e1",
    screens: Set("phone", "web").mapBy(_ => runs.mapBy(_ => UNSEEN)),
    failures: failures,
    crashes: crashes,
    starts: Set(),
    duplicateStarts: false,
    decisions: runs.mapBy(_ => 0),
    givenUp: Set(),
    revived: Set(),
    redone: Set(),
    misapplied: false,
  }

  action init = s' = initialState(Set("r1", "r2", "r3"), 6, 2)

  action initExhaustive = s' = initialState(Set("r1", "r2"), 2, 1)

  action Submit = {
    nondet r = s.runs.keys().oneOf()
    all {
      s.runs.get(r).status == "none",
      s' = promote({ ...s,
        runs: s.runs.set(r, { ...NO_RUN, status: "queued" }),
        runOrder: s.runOrder.append(r) }),
    }
  }

  action Work = {
    nondet r = s.runs.keys().oneOf()
    val task = s.runs.get(r)
    val start = (r, task.attempt, task.engine)
    all {
      task.status == "pending",
      s' = { ...s,
        runs: s.runs.set(r, { ...task, status: "running" }),
        starts: s.starts.union(Set(start)),
        duplicateStarts: s.duplicateStarts or s.starts.exists(e => e._1 == r and e._2 == task.attempt) },
    }
  }

  action UseTool = {
    nondet r = s.runs.keys().oneOf()
    val task = s.runs.get(r)
    all {
      task.status == "running",
      not(task.sideEffect),
      s' = { ...s, runs: s.runs.set(r, { ...task, sideEffect: true }) },
    }
  }

  action TurnFinished = {
    nondet r = s.runs.keys().oneOf()
    nondet outcome = Set("completed", "interrupted").oneOf()
    all { Set("running", "stopping").contains(s.runs.get(r).status), s' = finish(s, r, outcome) }
  }

  /// 引擎报告额度用尽。没动过手、也没人要求停止，才预约接力。
  action QuotaExhausted = {
    nondet r = s.runs.keys().oneOf()
    val task = s.runs.get(r)
    val spent = { ...s, failures: s.failures - 1 }
    all {
      s.failures > 0,
      Set("running", "stopping").contains(task.status),
      s' = if (task.status == "running" and not(task.sideEffect))
             { ...spent, runs: s.runs.set(r, { ...task, status: "awaiting", generation: task.generation + 1 }) }
           else finish(spent, r, "failed"),
    }
  }

  /// 已被取代的尝试迟迟才报告结果：不影响现在这一次。
  action OldAttemptReports = {
    nondet r = s.runs.keys().oneOf()
    all { s.runs.get(r).attempt > 1, s' = s }
  }

  /// 宿主机崩溃重启：执行中的结果不明；预约与从未启动的任务都还在。
  action HostCrash = {
    val lost = s.runOrder.select(r => Set("running", "stopping").contains(s.runs.get(r).status))
    all {
      s.crashes > 0,
      s' = lost.foldl({ ...s, crashes: s.crashes - 1 }, (acc, r) => finish(acc, r, "unknown")),
    }
  }

  // ---------------------------------------------------------------- 动作：客户端

  action Look = {
    nondet client = s.screens.keys().oneOf()
    val screen = s.runs.keys().mapBy(r => {
      val task = s.runs.get(r)
      { attempt: task.attempt, generation: task.generation,
        isAwaiting: task.status == "awaiting", isBlocking: isBlocking(task) }
    })
    all { s.screens.get(client) != screen, s' = { ...s, screens: s.screens.set(client, screen) } }
  }

  pure def decide(s: State, r: str): State = { ...s, decisions: s.decisions.setBy(r, n => n + 1) }

  /// 换引擎接力。画面上的预约必须就是现在这一个，而且没有逾期。
  action Handoff = {
    nondet client = s.screens.keys().oneOf()
    nondet r = s.runs.keys().oneOf()
    nondet engine = ENGINES.oneOf()
    val seen = s.screens.get(client).get(r)
    val task = s.runs.get(r)
    all {
      seen.isAwaiting,
      s' = if (task.status == "awaiting" and not(task.expired)
               and task.attempt == seen.attempt and task.generation == seen.generation)
             { ...spawn(decide(s, r), r, engine),
               engine: engine,
               redone: if (task.sideEffect) s.redone.union(Set(r)) else s.redone,
               misapplied: s.misapplied or task.attempt != seen.attempt }
           else s,
    }
  }

  /// 停止画面上看到的那次尝试；它已被取代时不生效。画面上还没有尝试时，只对首次尝试有效。
  action Stop = {
    nondet client = s.screens.keys().oneOf()
    nondet r = s.runs.keys().oneOf()
    val seen = s.screens.get(client).get(r).attempt
    val task = s.runs.get(r)
    val matches = if (seen == 0) task.attempt <= 1 else task.attempt == seen
    val stopped = { ...s, givenUp: s.givenUp.union(Set(r)) }
    all {
      task.status != "none",
      s' = if (not(matches)) s
           else if (task.status == "awaiting") promote(release(s, r))
           else if (Set("queued", "pending").contains(task.status)) finish(stopped, r, "interrupted")
           else if (task.status == "running")
             { ...stopped, runs: s.runs.set(r, { ...task, status: "stopping" }) }
           else s,
    }
  }

  pure def scopeOf(screen: str -> Seen): Set[(str, int, int)] =
    screen.keys().filter(r => screen.get(r).isAwaiting or screen.get(r).isBlocking)
      .map(r => (r, screen.get(r).attempt, if (screen.get(r).isAwaiting) screen.get(r).generation else 0))

  pure def currentScope(s: State): Set[(str, int, int)] =
    s.runs.keys().filter(r => s.runs.get(r).status == "awaiting" or isBlocking(s.runs.get(r)))
      .map(r => (r, s.runs.get(r).attempt, if (s.runs.get(r).status == "awaiting") s.runs.get(r).generation else 0))

  /// 不接力也不重试，直接继续后面的。只对画面上看到的那些事有效。
  action Resume = {
    nondet client = s.screens.keys().oneOf()
    val scope = scopeOf(s.screens.get(client))
    all {
      scope != Set(),
      s' = if (scope != currentScope(s)) s
           else promote(s.runOrder.foldl(s, (acc, r) => {
             val task = s.runs.get(r)
             if (task.status == "awaiting") release(acc, r)
             else if (isBlocking(task)) { ...acc, runs: acc.runs.set(r, { ...task, resolved: true }) }
             else acc
           })),
    }
  }

  /// 用户看过“结果不明”之后，要求在原引擎上重试。
  action Retry = {
    nondet client = s.screens.keys().oneOf()
    nondet r = s.runs.keys().oneOf()
    val seen = s.screens.get(client).get(r)
    val task = s.runs.get(r)
    all {
      seen.isBlocking,
      task.attempt < 3,
      s' = if (task.status == "unknown" and not(task.resolved) and task.attempt == seen.attempt
               and s.runs.keys().forall(other => other == r or not(isActive(s.runs.get(other)))))
             spawn({ ...decide(s, r), givenUp: s.givenUp.exclude(Set(r)) }, r, task.engine)
           else s,
    }
  }

  // ---------------------------------------------------------------- 动作：时间

  /// 30 分钟过去。从此刻起不能再接力，但位置要等宿主机清理才释放。
  action ReservationExpires = {
    nondet r = s.runs.keys().oneOf()
    all {
      s.runs.get(r).status == "awaiting" and not(s.runs.get(r).expired),
      s' = { ...s, runs: s.runs.setBy(r, task => { ...task, expired: true }) },
    }
  }

  val overdue = s.runOrder.select(r => s.runs.get(r).status == "awaiting" and s.runs.get(r).expired)

  action ReleaseExpired = all {
    overdue.length() > 0,
    s' = promote(overdue.foldl(s, (acc, r) => release(acc, r))),
  }

  action step = any {
    Submit, Work, UseTool, TurnFinished, QuotaExhausted, OldAttemptReports, HostCrash,
    Look, Handoff, Stop, Resume, Retry, ReservationExpires, ReleaseExpired,
  }

  /// 随机重放用：让任务多走到等待接力这一步。可到达的状态与 step 相同。
  action walk = any { step, step, Submit, Work, QuotaExhausted, Look, Handoff }

  // ---------------------------------------------------------------- 性质

  /// 同一会话至多一个任务在执行或占着位置；有待确认的事故时，不会有任务开始执行。
  invariant conversationIsSerial = s.runs.keys().filter(r => isActive(s.runs.get(r))).size() <= 1

  invariant incidentHoldsQueue =
    s.runs.keys().exists(r => isBlocking(s.runs.get(r)))
      implies s.runs.keys().forall(r => not(isActive(s.runs.get(r))))

  /// 用户停止、放弃或逾期无人接力之后，迟到的接力不能让任务复活。看过“结果不明”再明确要求重试的不算。
  invariant givenUpStaysDown = s.revived == Set()

  /// 接力只作用于用户看到的那次失败，而且从不重做可能已有副作用的任务。
  invariant handoffIsSafe = s.redone == Set() and not(s.misapplied)

  /// 两个客户端同时点接力，只有一个生效；每次尝试只在它绑定的引擎上启动一次。
  invariant attemptsAreDecided = and {
    s.runs.keys().forall(r => s.runs.get(r).attempt <= 1 + s.decisions.get(r)),
    not(s.duplicateStarts),
  }

  /// 有排队的任务，就一定有什么东西占着位置：不会空转。
  invariant queueNeverStalls = or {
    s.runs.keys().forall(r => s.runs.get(r).status != "queued"),
    s.runs.keys().exists(r => isActive(s.runs.get(r)) or isBlocking(s.runs.get(r))),
  }
}
