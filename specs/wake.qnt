// -*- mode: Bluespec; -*-
/// 云端大脑何时必须运行（规范 §6.7 第 5 点）。
///
/// 大脑停机之后，网关只凭控制库判断要不要再启动它：信箱里有没有现在能派发的指令，以及宿主机最后一次
/// 报告的忙闲。模型检查的是这两样合起来既不漏（大脑里还有活却没人叫醒它），也不赖（没事了却睡不下去）。
///
/// 每条指令各在一个会话里，互不等待；定序与名额见 mailbox.qnt，连接迁移见 network.qnt。
/// 未建模：空闲多久才休眠、用户读取历史时的临时唤醒，这两项只与时间有关。用户在恢复页继续队列时大脑恰好
/// 崩溃，也不在这里：那次请求会明确失败，由用户重试。
module wakeProtocol {
  /// 证明对任何取值成立；重放与穷举的规模见文件末尾。
  const SUBMITS: Set[str]
  const CREATES: Set[str]
  const READS: Set[str]
  const STOPS: int
  const LOSSES: int
  const FLIPS: int

  // ---------------------------------------------------------------- 类型

  /// 宿主机发给网关的消息。kind: "state" | "reply"。
  type Message = { kind: str, cmd: str, busy: bool }

  type State = {
    // 配置：submit 类要在机器上执行；create 只改本地数据；其余（如 read）不单独唤醒大脑。
    submits: Set[str],
    creates: Set[str],
    // 控制库。status: "absent" | "pending" | "claimed" | "unconfirmed" | "committed" | "cancelled"
    rows: str -> str,
    hostBusy: bool,
    machineOnline: bool,
    // 大脑。work 是本地数据里还没做完的任务，停机后仍在。
    up: bool,
    connected: bool,
    work: Set[str],
    receipts: Set[str],
    // 当前连接上的在途消息；宿主机到网关按发送顺序到达。
    requests: Set[str],
    messages: List[Message],
    // 剩余次数，用来限制规模。
    stops: int,
    losses: int,
    flips: int,
  }

  // ---------------------------------------------------------------- 网关的规则

  pure def isOpen(status: str): bool = Set("pending", "claimed", "unconfirmed").contains(status)

  /// 机器离线时，还没发出过的任务留在信箱。发出过的结果未知，必须找大脑对账，与机器无关。
  pure def isHeld(s: State, c: str): bool =
    s.rows.get(c) == "pending" and s.submits.contains(c) and not(s.machineOnline)

  pure def isReady(s: State, c: str): bool = isOpen(s.rows.get(c)) and not(isHeld(s, c))

  pure def wakesBrain(s: State, c: str): bool = s.submits.contains(c) or s.creates.contains(c)

  pure def needed(s: State): bool = s.hostBusy or s.rows.keys().exists(c => wakesBrain(s, c) and isReady(s, c))

  pure def dispatch(s: State): State =
    if (not(s.connected)) s
    else {
      val claimed = s.rows.keys().filter(c => isReady(s, c) and s.rows.get(c) != "claimed")
      { ...s,
        rows: s.rows.keys().mapBy(c => if (claimed.contains(c)) "claimed" else s.rows.get(c)),
        requests: s.requests.union(claimed) }
    }

  /// 连接没了，路上的消息全部丢失，在途指令结果未知。忙闲保留最后一次报告的值。
  pure def disconnect(s: State): State = { ...s,
    connected: false,
    requests: Set(),
    messages: List(),
    rows: s.rows.keys().mapBy(c => if (s.rows.get(c) == "claimed") "unconfirmed" else s.rows.get(c)) }

  // ---------------------------------------------------------------- 大脑的规则

  pure def report(s: State): State =
    { ...s, messages: s.messages.append({ kind: "state", cmd: "", busy: s.work != Set() }) }

  // ---------------------------------------------------------------- 动作

  var s: State

  pure def initialState(stops: int, losses: int, flips: int): State = {
    submits: SUBMITS,
    creates: CREATES,
    rows: SUBMITS.union(CREATES).union(READS).mapBy(_ => "absent"),
    hostBusy: false,
    machineOnline: false,
    up: false,
    connected: false,
    work: Set(),
    receipts: Set(),
    requests: Set(),
    messages: List(),
    stops: stops,
    losses: losses,
    flips: flips,
  }

  action init = {
    nondet scenario = Set("default").oneOf()
    s' = initialState(STOPS, LOSSES, FLIPS)
  }

  action Submit = {
    nondet c = s.rows.keys().oneOf()
    all {
      s.rows.get(c) == "absent",
      s' = dispatch({ ...s, rows: s.rows.set(c, "pending") }),
    }
  }

  action Cancel = {
    nondet c = s.rows.keys().oneOf()
    all {
      s.rows.get(c) == "pending",
      s' = { ...s, rows: s.rows.set(c, "cancelled") },
    }
  }

  action MachineOnline = all {
    not(s.machineOnline),
    s' = dispatch({ ...s, machineOnline: true }),
  }

  action MachineOffline = all {
    s.machineOnline,
    s.flips > 0,
    s' = { ...s, machineOnline: false, flips: s.flips - 1 },
  }

  /// 编排方只在需要时启动大脑；已在运行的大脑断线后自己重连。连上之后先报告忙闲。
  action Connect = all {
    not(s.connected),
    s.up or needed(s),
    s' = dispatch(report({ ...s, up: true, connected: true })),
  }

  /// 大脑停了：可能是编排方让它休眠，也可能是节点宕机。本地数据都在。
  action Stop = all {
    s.up,
    s.stops > 0,
    s' = { ...disconnect(s), up: false, stops: s.stops - 1 },
  }

  action LoseConnection = all {
    s.connected,
    s.losses > 0,
    s' = { ...disconnect(s), losses: s.losses - 1 },
  }

  /// 先报告忙闲，再应答：网关看到“已提交”时，忙闲已经是新的。
  action HostHandles = {
    nondet c = s.rows.keys().oneOf()
    val done = { ...s,
      requests: s.requests.exclude(Set(c)),
      receipts: s.receipts.union(Set(c)),
      work: if (s.submits.contains(c) and not(s.receipts.contains(c))) s.work.union(Set(c)) else s.work }
    val reported = report(done)
    all {
      s.requests.contains(c),
      s' = { ...reported, messages: reported.messages.append({ kind: "reply", cmd: c, busy: false }) },
    }
  }

  /// 任务做完。断线期间也会做完，重连时再报告。
  action Finish = {
    nondet c = s.submits.oneOf()
    val done = { ...s, work: s.work.exclude(Set(c)) }
    all {
      s.up,
      s.work.contains(c),
      s' = if (s.connected) report(done) else done,
    }
  }

  action GatewayReceives = all {
    s.messages.length() > 0,
    val message = s.messages.head()
    val rest = { ...s, messages: s.messages.tail() }
    s' = if (message.kind == "state") { ...rest, hostBusy: message.busy }
         else { ...rest, rows: rest.rows.set(message.cmd, "committed") },
  }

  action step = any {
    Submit, Cancel, MachineOnline, MachineOffline, Connect, Stop, LoseConnection, HostHandles, Finish,
    GatewayReceives,
  }

  action progress = any { Connect, HostHandles, GatewayReceives }

  /// 随机重放用：故障只占一部分，否则序列走不深。
  action walk = any { step, progress, progress }

  // ---------------------------------------------------------------- 性质

  /// 大脑里还有没做完的任务，就一定需要它运行，不论它何时停机、消息丢在哪里。
  invariant workKeepsBrainNeeded = s.work != Set() implies needed(s)

  /// 大脑连着、该说的都说完了、也没有能派发的指令：它可以休眠，不会卡在“忙”。
  invariant quietBrainMaySleep = and {
    s.connected,
    s.requests == Set(),
    s.messages.length() == 0,
    s.work == Set(),
  } implies not(needed(s))

  /// 连着的大脑不会漏掉能派发的指令。
  invariant readyIsDispatched =
    s.connected implies s.rows.keys().forall(c => isReady(s, c) implies s.rows.get(c) == "claimed")

  /// 结清过的指令确实被大脑收下了。
  invariant committedIsTrue = s.rows.keys().forall(c => s.rows.get(c) == "committed" implies s.receipts.contains(c))

  // ---------------------------------------------------------------- 活性性质（TLC）

  /// 只要机器保持在线，且大脑按需重连、处理指令、完成任务、网关接收回执，所有需唤醒的排队指令与在途任务最终都会结清，大脑回到可休眠状态。
  temporal workEventuallySettles =
    (Connect.weakFair(s) and HostHandles.weakFair(s) and Finish.weakFair(s) and GatewayReceives.weakFair(s)) implies
      (always(s.machineOnline) implies eventually(and {
        s.work == Set(),
        s.rows.keys().forall(c => wakesBrain(s, c) implies not(isOpen(s.rows.get(c)))),
        not(needed(s)),
      }))
}

module wake {
  import wakeProtocol(
    SUBMITS = Set("submit1", "submit2"),
    CREATES = Set("create1"),
    READS = Set("read1"),
    STOPS = 6,
    LOSSES = 4,
    FLIPS = 8
  ).*

  action initExhaustive = s' = initialState(2, 1, 3)
}
