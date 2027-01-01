// -*- mode: Bluespec; -*-
/// 编排方与节点怎样启停一台云端 Agent 的大脑（规范 §6.7 第 6 点）。
///
/// 编排方只记每次启动的状态，节点只看自己的 cgroup；两边以“上报全部实际、取回全部应有”对齐，
/// 消息可以丢失、重复、晚到，任意一方可以随时重启。模型检查两件事：
/// 声明“旧实例已终止”时必须属实（launch.qnt 以此为前提），以及停下来时大脑的有无与需要相符。
///
/// 未建模：多台 Agent 之间的容量竞争；各种限期的长短（失联可以在任意时刻被认定）。
module orchestratorProtocol {
  /// 证明对任何取值成立；重放与穷举的规模见文件末尾。
  const NODES: Set[str]
  const LAUNCHES: int
  const FLIPS: int
  const FAULTS: int

  // ---------------------------------------------------------------- 类型

  /// state: "none" | "assigned" | "running" | "stopping" | "ended"；proof: "" | "exited" | "node_lost"
  /// grant: 拿到授权时对旧实例的声明，"" | "terminated" | "unknown"
  type Launch = { state: str, node: str, proof: str, grant: str }

  /// 节点的一次上报。gone：应有列表里有、本机却没有也不该再启动的。
  type Report = { running: Set[int], exited: Set[int] }

  /// 编排方给节点的应有列表。
  type Desired = { start: Set[int], keep: Set[int], stop: Set[int] }

  type Node = {
    // 每次启动的 cgroup。"absent" | "starting"（在取授权）| "granted"（即将启动）| "up" | "empty"
    cgroups: int -> str,
    gone: Set[int],
    // 节点程序每次运行先向编排方登记，此前那次运行的上报从此不再采信。
    opened: bool,
    report: Set[Report],
    // 节点已放弃等待、仍可能送达的上报；应答无人接收。
    stray: Set[Report],
    desired: Set[Desired],
  }

  type State = {
    needed: bool,
    // 编排方最近一次从网关读到的 needed。
    known: bool,
    launches: int -> Launch,
    // 下一次启动的编号。编号依次使用，用完就不再启动。
    next: int,
    lost: Set[str],
    nodes: str -> Node,
    // 已声明过“可能仍在运行”、网关会等它们租约到期的启动。只用于陈述性质。
    waitedFor: Set[int],
    falselyTerminated: bool,
    flips: int,
    faults: int,
  }

  pure val NO_LAUNCH: Launch = { state: "none", node: "", proof: "", grant: "" }
  pure val OCCUPIED = Set("starting", "granted", "up")
  pure val LIVE = Set("assigned", "running", "stopping")

  // ---------------------------------------------------------------- 编排方的规则

  pure def liveLaunches(s: State): Set[int] =
    s.launches.keys().filter(l => LIVE.contains(s.launches.get(l).state))

  pure def end(launch: Launch, proof: str): Launch = { ...launch, state: "ended", proof: proof }

  /// 该停的停下；没有在运行的而又需要，就在一个联系得上的节点上启动。
  pure def plan(s: State, node: str): State = {
    val live = liveLaunches(s)
    if (not(s.known))
      { ...s, launches: s.launches.keys().mapBy(l =>
          if (live.contains(l)) { ...s.launches.get(l), state: "stopping" } else s.launches.get(l)) }
    else if (live == Set() and s.launches.keys().contains(s.next) and not(s.lost.contains(node)))
      { ...s,
        next: s.next + 1,
        launches: s.launches.set(s.next, { ...NO_LAUNCH, state: "assigned", node: node }) }
    else s
  }

  /// 状态只进不退，所以迟到和重复的上报无害。只采信归这个节点的启动。
  pure def accept(s: State, node: str, report: Report): State = { ...s,
    lost: s.lost.exclude(Set(node)),
    launches: s.launches.keys().mapBy(l => {
      val launch = s.launches.get(l)
      if (launch.node != node) launch
      else if (report.exited.contains(l) and LIVE.contains(launch.state)) end(launch, "exited")
      else if (report.running.contains(l) and launch.state == "assigned") { ...launch, state: "running" }
      else launch
    }) }

  pure def desiredOf(s: State, node: str): Desired = {
    pure def inState(state: str): Set[int] =
      s.launches.keys().filter(l => s.launches.get(l).node == node and s.launches.get(l).state == state)
    { start: inState("assigned"), keep: inState("running"), stop: inState("stopping") }
  }

  /// 只看上一次拿到授权的启动：没有授权的从来没有运行过；更早的，网关在那次授权时已经等过。
  pure def previousMayRun(s: State, l: int): bool = {
    val granted = s.launches.keys().filter(other => other < l and s.launches.get(other).grant != "")
    granted.exists(last => and {
      granted.forall(other => other <= last),
      s.launches.get(last).proof == "node_lost",
    })
  }

  // ---------------------------------------------------------------- 动作

  var s: State

  pure def initialState(launches: int, flips: int, faults: int): State = {
    needed: false,
    known: false,
    launches: 1.to(launches).mapBy(_ => NO_LAUNCH),
    next: 1,
    lost: Set(),
    nodes: NODES.mapBy(_ => {
      cgroups: 1.to(launches).mapBy(_ => "absent"),
      gone: Set(), opened: false, report: Set(), stray: Set(), desired: Set(),
    }),
    waitedFor: Set(),
    falselyTerminated: false,
    flips: flips,
    faults: faults,
  }

  action init = all {
    NODES != Set(),
    s' = initialState(LAUNCHES, FLIPS, FAULTS),
  }

  action NeedChanges = all {
    s.flips > 0,
    s' = { ...s, needed: not(s.needed), flips: s.flips - 1 },
  }

  action ReadGateway = s' = { ...s, known: s.needed }

  action Plan = {
    nondet n = s.nodes.keys().oneOf()
    s' = plan(s, n)
  }

  /// 一段时间没有上报。节点上的大脑可能还在运行。
  action DeclareLost = {
    nondet n = s.nodes.keys().oneOf()
    all {
      s.faults > 0,
      not(s.lost.contains(n)),
      s' = { ...s,
        faults: s.faults - 1,
        lost: s.lost.union(Set(n)),
        launches: s.launches.keys().mapBy(l => {
          val launch = s.launches.get(l)
          if (launch.node == n and LIVE.contains(launch.state)) end(launch, "node_lost") else launch
        }) },
    }
  }

  pure def observed(node: Node): Report = {
    running: node.cgroups.keys().filter(l => OCCUPIED.contains(node.cgroups.get(l))),
    exited: node.gone.union(node.cgroups.keys().filter(l => node.cgroups.get(l) == "empty")),
  }

  /// 同一时刻只有一次同步；超时后重发，旧的应答不再接收。
  pure def sendReport(s: State, n: str): State =
    { ...s, nodes: s.nodes.setBy(n, node => { ...node,
      report: Set(observed(node)),
      stray: if (node.report != Set()) node.report else node.stray,
      desired: Set() }) }

  action Open = {
    nondet n = s.nodes.keys().oneOf()
    all {
      not(s.nodes.get(n).opened),
      s' = { ...s, nodes: s.nodes.setBy(n, node => { ...node, opened: true, stray: Set() }) },
    }
  }

  action SendReport = {
    nondet n = s.nodes.keys().oneOf()
    all { s.nodes.get(n).opened, s' = sendReport(s, n) }
  }

  pure def answer(s: State, n: str, report: Report): State = {
    val accepted = accept(s, n, report)
    { ...accepted, nodes: accepted.nodes.setBy(n, node =>
      { ...node, report: Set(), desired: Set(desiredOf(accepted, n)) }) }
  }

  action Answer = {
    nondet n = s.nodes.keys().oneOf()
    nondet report = s.nodes.get(n).report.oneOf()
    s' = answer(s, n, report)
  }

  action AnswerStray = {
    nondet n = s.nodes.keys().oneOf()
    nondet report = s.nodes.get(n).stray.oneOf()
    val accepted = accept(s, n, report)
    s' = { ...accepted, nodes: accepted.nodes.setBy(n, node => { ...node, stray: Set() }) }
  }

  /// 节点照应有列表办：新的启动，该停的停；不在列表里的先停下，没有进程了再删掉。停止要确认进程都没了，这里当作一步。
  pure def apply(node: Node, desired: Desired): Node = {
    val listed = desired.start.union(desired.keep).union(desired.stop)
    { ...node,
      desired: Set(),
      gone: desired.keep.union(desired.stop).filter(l => node.cgroups.get(l) == "absent"),
      cgroups: node.cgroups.keys().mapBy(l => {
        val cgroup = node.cgroups.get(l)
        if (not(listed.contains(l)))
          (if (cgroup == "up") "empty" else if (cgroup == "empty") "absent" else cgroup)
        else if (desired.start.contains(l) and cgroup == "absent") "starting"
        else if (desired.stop.contains(l) and cgroup == "up") "empty"
        else cgroup
      }) }
  }

  action ApplyDesired = {
    nondet n = s.nodes.keys().oneOf()
    nondet desired = s.nodes.get(n).desired.oneOf()
    s' = { ...s, nodes: s.nodes.setBy(n, node => apply(node, desired)) }
  }

  pure def isAliveSomewhere(s: State, l: int): bool =
    s.nodes.keys().exists(n => Set("granted", "up").contains(s.nodes.get(n).cgroups.get(l)))

  /// 节点准备好目录后取授权。编排方只给仍应运行的启动；被拒绝或失败的成为 empty。
  pure def grant(s: State, n: str, l: int): State = {
    val launch = s.launches.get(l)
    val granted = launch.node == n and Set("assigned", "running").contains(launch.state)
    val moved = { ...s, nodes: s.nodes.setBy(n, node =>
      { ...node, cgroups: node.cgroups.set(l, if (granted) "granted" else "empty") }) }
    if (not(granted)) moved
    else {
      val others = s.launches.keys().filter(other => other != l)
      val mayRun = previousMayRun(s, l)
      { ...moved,
        launches: s.launches.set(l, { ...launch, grant: if (mayRun) "unknown" else "terminated" }),
        waitedFor: if (mayRun) s.waitedFor.union(others.filter(other => other < l)) else s.waitedFor,
        falselyTerminated: s.falselyTerminated or (not(mayRun) and
          others.exists(other => isAliveSomewhere(s, other) and not(s.waitedFor.contains(other)))) }
    }
  }

  action Grant = {
    nondet n = s.nodes.keys().oneOf()
    nondet l = s.launches.keys().oneOf()
    all {
      s.nodes.get(n).cgroups.get(l) == "starting",
      s' = grant(s, n, l),
    }
  }

  action BrainStarts = {
    nondet n = s.nodes.keys().oneOf()
    nondet l = s.launches.keys().oneOf()
    all {
      s.nodes.get(n).cgroups.get(l) == "granted",
      s' = { ...s, nodes: s.nodes.setBy(n, node => { ...node, cgroups: node.cgroups.set(l, "up") }) },
    }
  }

  /// 大脑自己退出，或启动失败。
  action BrainExits = {
    nondet n = s.nodes.keys().oneOf()
    nondet l = s.launches.keys().oneOf()
    all {
      s.faults > 0,
      OCCUPIED.contains(s.nodes.get(n).cgroups.get(l)),
      s' = { ...s, faults: s.faults - 1, nodes: s.nodes.setBy(n, node =>
        { ...node, cgroups: node.cgroups.set(l, "empty") }) },
    }
  }

  pure def forgetful(node: Node): Node =
    { ...node, gone: Set(), opened: false, stray: if (node.report != Set()) node.report else node.stray, report: Set(), desired: Set() }

  /// 节点程序重启：大脑继续运行，正准备的那次作废。
  action NodeRestarts = {
    nondet n = s.nodes.keys().oneOf()
    all {
      s.faults > 0,
      s' = { ...s, faults: s.faults - 1, nodes: s.nodes.setBy(n, node => { ...forgetful(node),
        cgroups: node.cgroups.keys().mapBy(l =>
          if (Set("starting", "granted").contains(node.cgroups.get(l))) "empty" else node.cgroups.get(l)) }) },
    }
  }

  /// 整台机器重启：cgroup 与大脑都没有了。
  action MachineReboots = {
    nondet n = s.nodes.keys().oneOf()
    all {
      s.faults > 0,
      s' = { ...s, faults: s.faults - 1, nodes: s.nodes.setBy(n, node => { ...forgetful(node),
        cgroups: node.cgroups.keys().mapBy(_ => "absent") }) },
    }
  }

  action progress = any { ReadGateway, Plan, Open, SendReport, Answer, ApplyDesired, Grant, BrainStarts }

  action step = any {
    progress, NeedChanges, AnswerStray, DeclareLost, BrainExits, NodeRestarts, MachineReboots,
  }

  /// 随机重放用：让故障之间有足够的正常步骤。
  action walk = any { step, progress, progress }

  // ---------------------------------------------------------------- 性质

  /// 声明“旧实例已终止”时，除了网关已等过的，没有别的实例还活着。
  invariant terminatedIsTrue = not(s.falselyTerminated)

  /// 部分唯一索引。
  invariant atMostOneLiveLaunch = liveLaunches(s).size() <= 1

  /// 记为 exited 的启动确已没有进程，也不会再有。
  invariant exitedIsTrue = s.launches.keys().forall(l =>
    s.launches.get(l).proof == "exited" implies not(isAliveSomewhere(s, l)))

  /// 一个节点同步完整一轮之后的样子。
  pure def synced(s: State, n: str): State = {
    val answered = answer(sendReport(s, n), n, observed(s.nodes.get(n)))
    { ...answered, nodes: answered.nodes.setBy(n, node => apply(node, desiredOf(answered, n))) }
  }

  /// 再怎样同步、计划也不会有变化时，大脑的有无与需要相符；用完了编号的情形除外。
  invariant settlesAsNeeded = {
    val settled = and {
      s.known == s.needed,
      s.nodes.keys().forall(n => and {
        plan(s, n) == s,
        synced(s, n).launches == s.launches,
        synced(s, n).nodes.get(n).cgroups == s.nodes.get(n).cgroups,
        synced(s, n).nodes.get(n).gone == s.nodes.get(n).gone,
        s.nodes.get(n).opened,
        s.nodes.get(n).cgroups.keys().forall(l =>
          not(Set("starting", "granted").contains(s.nodes.get(n).cgroups.get(l)))),
      }),
      s.lost == Set(),
      s.launches.keys().exists(l => s.launches.get(l).state == "none"),
    }
    val up = s.launches.keys().filter(l => isAliveSomewhere(s, l)).size()
    settled implies up == (if (s.needed) 1 else 0)
  }

  // ---------------------------------------------------------------- 活性性质（TLC）

  /// 在编排方与节点正常推进同步、计划、授权与启停下，故障与需求变化停止后，运行中的大脑数量最终必与 needed 一致。
  temporal orchestratorEventuallySettles =
    (ReadGateway.weakFair(s) and Plan.weakFair(s) and Open.weakFair(s) and SendReport.weakFair(s)
      and Answer.weakFair(s) and ApplyDesired.weakFair(s) and Grant.weakFair(s) and BrainStarts.weakFair(s)) implies
      eventually(and {
        s.known == s.needed,
        s.launches.keys().filter(l => isAliveSomewhere(s, l)).size() == (if (s.needed) 1 else 0),
      })
}

module orchestrator {
  import orchestratorProtocol(NODES = Set("n1", "n2"), LAUNCHES = 6, FLIPS = 6, FAULTS = 6).*

  action initExhaustive = s' = initialState(4, 2, 2)

  /// 活性检查用（TLC 时序检验聚焦 2 次启动 + 1 次需求变化 + 1 次故障）。
  action initLiveness = s' = initialState(2, 1, 1)
}
