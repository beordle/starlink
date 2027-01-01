// -*- mode: Bluespec; -*-
/// 信箱、停止与崩溃恢复协议（规范 §5.2–5.3、§6.2）。
///
/// 三个参与者各占一段：网关账本与派发器、网络、Agent 宿主机。每个动作都是实现里可以独立发生的一件事，
/// 动作结束时网关已把能立即做的派发都做完，因此可以逐步与真实实现比对（test/model/mailbox.test.ts）。
///
/// 时间只保留协议关心的先后：租约长 LEASE_TICKS 拍，一次调用在租约到期的前一拍超时。
/// `specs/proofs/mailbox.lean` 证明下列安全性质对任意多的指令、会话、名额和步数成立，并另外证明停止最终必有结果。
/// 灾备恢复见 recovery.qnt，多副本与吊销见 network.qnt，换进程见 upgrade.qnt。
module mailboxProtocol {
  /// 有哪些指令、会话与名额。证明对任何取值成立；重放与穷举用到的几组见文件末尾。
  const SCENARIOS: Set[Scenario]

  // ---------------------------------------------------------------- 类型

  /// kind: "create" | "submit" | "stop" | "approve"。create 没有目标任务，task 为 ""。
  type Command = { kind: str, conv: str, task: str }

  type Scenario = {
    commands: str -> Command,
    // 一开始就存在的会话；其余会话要靠 create 建立。
    convs: Set[str],
    orderedSlots: int,
    controlSlots: int,
    // 每个任务最多执行几次，超过 1 次的都来自用户重试。0 表示引擎不动，只看信箱。
    attempts: int,
  }

  /// status: "absent"（从未登记，或在线提交被当场拒绝）| "pending" | "claimed" | "unconfirmed"
  ///       | "committed" | "expired" | "rejected" | "cancelled"
  type Row = {
    status: str,
    // 当前连接持有的租约还剩几拍。旧连接的租约立即作废，因此断开即归零。
    lease: int,
    // 在网关等到超过自身时限；仍要交给宿主机封口并留下提示。
    overdue: bool,
  }

  /// 网关正在等待的一次调用。op: "none" | "consume" | "reconcile"。
  type Call = {
    op: str,
    // 提交者仍在等应答，还没有向用户承诺“已受理”。
    waiting: bool,
    // 宿主机已处理、尚未送达网关的应答；"" 表示请求还没被处理。
    reply: str,
  }

  /// 网关不再等待、但仍可能送达宿主机的请求。
  type LateRequest = { cmd: str, op: str, overdue: bool }

  /// status: "none" | "queued" | "pending" | "starting" | "running" | "waiting" | "cancelling"
  ///       | "completed" | "interrupted" | "unknown"
  /// card: "none" | "open" | "accepted" | "sent" | "void"
  type Run = { conv: str, status: str, attempt: int, starts: int, turnStarted: bool, card: str }

  /// kind: "start" | "interrupt" | "respond"
  type Effect = { kind: str, task: str }

  type State = {
    scenario: Scenario,
    // 网关
    online: bool,
    mailbox: List[str],
    rows: str -> Row,
    calls: str -> Call,
    // 网络
    late: Set[LateRequest],
    // 宿主机
    convs: Set[str],
    // "none" | "committed" | "closed"
    receipts: str -> str,
    runs: str -> Run,
    runOrder: List[str],
    effects: List[Effect],
    // 只用于陈述性质的历史
    // 停止已生效的任务；只计提交先于停止的情形。
    stopped: Set[str],
    // 停止生效之后，首次执行仍然启动、或批准仍然发出的任务。
    actedAfterStop: Set[str],
  }

  pure val LEASE_TICKS = 3

  pure val NO_ROW: Row = { status: "absent", lease: 0, overdue: false }
  pure val NO_CALL: Call = { op: "none", waiting: false, reply: "" }
  pure val NO_RUN: Run = { conv: "", status: "none", attempt: 0, starts: 0, turnStarted: false, card: "none" }

  // ---------------------------------------------------------------- 网关：定序与名额

  pure def commandOf(s: State, c: str): Command = s.scenario.commands.get(c)
  pure def offlineAllowed(command: Command): bool = Set("create", "submit", "stop").contains(command.kind)
  pure def isOrdered(command: Command): bool = Set("create", "submit").contains(command.kind)
  pure def isUnsettled(row: Row): bool = Set("pending", "claimed", "unconfirmed").contains(row.status)

  /// 与 gateway-contracts/mailboxOrdering.ts 的 mustWaitFor 对应。
  pure def mustWaitFor(later: Command, earlier: Command): bool =
    if (later.kind == "stop") earlier.kind == "submit" and earlier.task == later.task
    else if (later.kind == "approve") earlier.kind == "stop"
    else isOrdered(earlier)

  pure def isBefore(s: State, a: str, b: str): bool =
    s.mailbox.indices().exists(i =>
      s.mailbox[i] == a and s.mailbox.indices().exists(j => j > i and s.mailbox[j] == b))

  pure def isReady(s: State, c: str): bool =
    not(s.rows.keys().exists(p => and {
      isUnsettled(s.rows.get(p)),
      commandOf(s, p).conv == commandOf(s, c).conv,
      mustWaitFor(commandOf(s, c), commandOf(s, p)),
      isBefore(s, p, c),
    }))

  pure def inFlight(s: State, ordered: bool): int =
    s.rows.keys().filter(c => and {
      s.rows.get(c).status == "claimed",
      s.rows.get(c).lease > 0,
      isOrdered(commandOf(s, c)) == ordered,
    }).size()

  pure def hasSlot(s: State, c: str): bool =
    if (isOrdered(commandOf(s, c))) inFlight(s, true) < s.scenario.orderedSlots
    else inFlight(s, false) < s.scenario.controlSlots

  // ---------------------------------------------------------------- 网关：派发与结算

  /// 发出一次调用，并给该行一份完整的租约。审批不留正文，重新认领后只能对账。
  pure def call(s: State, c: str, op: str, waiting: bool): State = {
    val row = s.rows.get(c)
    { ...s,
      rows: s.rows.set(c, { ...row, status: "claimed", lease: LEASE_TICKS }),
      calls: s.calls.set(c, { op: op, waiting: waiting, reply: "" }) }
  }

  pure def dispatchReady(s: State): State =
    if (not(s.online)) s
    else s.mailbox.foldl(s, (acc, c) => {
      val row = s.rows.get(c)
      if (isUnsettled(row) and row.lease == 0 and isReady(s, c) and hasSlot(acc, c))
        call(acc, c, if (offlineAllowed(commandOf(s, c))) "consume" else "reconcile", false)
      else acc
    })

  pure def settle(s: State, c: str, status: str): State =
    dispatchReady({ ...s,
      rows: s.rows.set(c, { ...NO_ROW, status: status }),
      calls: s.calls.set(c, NO_CALL) })

  /// 当场拒绝：尚未承诺受理，不留任何痕迹。
  pure def forget(s: State, c: str): State =
    dispatchReady({ ...s,
      mailbox: s.mailbox.select(x => x != c),
      rows: s.rows.set(c, NO_ROW),
      calls: s.calls.set(c, NO_CALL) })

  /// 不再等待这次调用。还没被处理的请求可能在任意久之后到达；
  /// 已有回执的指令除外，再次到达也不改变任何状态。
  pure def abandon(s: State, c: str): State = {
    val waited = s.calls.get(c)
    { ...s,
      calls: s.calls.set(c, NO_CALL),
      late: if (waited.op != "none" and waited.reply == "" and s.receipts.get(c) == "none")
              s.late.union(Set({ cmd: c, op: waited.op, overdue: s.rows.get(c).overdue }))
            else s.late }
  }

  pure def callsInOrder(s: State): List[str] = s.mailbox.select(c => s.calls.get(c).op != "none")

  pure def markUnconfirmed(s: State, c: str): State =
    { ...s, rows: s.rows.setBy(c, row => { ...row, status: "unconfirmed" }) }

  pure def goOffline(s: State): State =
    { ...s, online: false, rows: s.rows.keys().mapBy(c => { ...s.rows.get(c), lease: 0 }) }

  pure def loseConnection(s: State): State =
    goOffline(callsInOrder(s).foldl(s, (acc, c) => markUnconfirmed(abandon(acc, c), c)))

  pure def connect(s: State): State = dispatchReady({ ...loseConnection(s), online: true })

  pure def submit(s: State, c: str): State = {
    val registered = { ...s, mailbox: s.mailbox.append(c) }
    val pending = { ...registered, rows: s.rows.set(c, { ...NO_ROW, status: "pending" }) }
    if (s.online and isReady(registered, c) and hasSlot(registered, c)) call(registered, c, "consume", true)
    else if (offlineAllowed(commandOf(s, c))) pending
    else s
  }

  pure def receiveReply(s: State, c: str): State = {
    val done = s.calls.get(c)
    if (done.reply == "committed") settle(s, c, "committed")
    else if (done.reply == "expired") settle(s, c, "expired")
    else if (done.reply == "orphan")
      if (offlineAllowed(commandOf(s, c))) settle(s, c, "rejected") else forget(s, c)
    else if (done.reply == "closed") call(s, c, "reconcile", done.waiting)
    else forget(s, c)
  }

  /// 一拍过去。提交者在等的调用超时后立即对账，其余的留到租约到期再试。
  pure def tick(s: State): State = {
    val aged = { ...s,
      rows: s.rows.keys().mapBy(c => {
        val row = s.rows.get(c)
        { ...row, lease: if (row.lease > 0) row.lease - 1 else 0 }
      }) }
    val expired = callsInOrder(aged).select(c => aged.rows.get(c).lease == 1)
    dispatchReady(expired.foldl(aged, (acc, c) => {
      val waited = aged.calls.get(c)
      if (waited.waiting and waited.op == "consume") call(abandon(acc, c), c, "reconcile", true)
      else markUnconfirmed(abandon(acc, c), c)
    }))
  }

  // ---------------------------------------------------------------- 宿主机：任务与副作用

  pure def convOf(s: State, r: str): str = s.runs.get(r).conv

  pure def isActive(task: Run): bool =
    Set("pending", "starting", "running", "waiting", "cancelling").contains(task.status)

  pure def runsIn(s: State, conv: str): List[str] = s.runOrder.select(r => convOf(s, r) == conv)

  pure def isBlocked(s: State, conv: str): bool =
    s.runs.keys().exists(r => convOf(s, r) == conv and
      (isActive(s.runs.get(r)) or s.runs.get(r).status == "unknown"))

  pure def spawn(s: State, r: str): State =
    { ...s,
      runs: s.runs.setBy(r, task => { ...task, status: "pending", attempt: task.attempt + 1, turnStarted: false, card: "none" }),
      effects: s.effects.append({ kind: "start", task: r }) }

  pure def promote(s: State, conv: str): State = {
    val queued = runsIn(s, conv).select(r => s.runs.get(r).status == "queued")
    if (isBlocked(s, conv) or queued.length() == 0) s else spawn(s, queued.head())
  }

  /// 任务进入终态：撤掉尚未派发的副作用，未生效的审批卡作废，然后提升同会话的下一个。
  pure def finish(s: State, r: str, status: str): State = {
    val task = s.runs.get(r)
    promote({ ...s,
      runs: s.runs.set(r, { ...task, status: status, turnStarted: false,
        card: if (Set("open", "accepted").contains(task.card)) "void" else task.card }),
      effects: s.effects.select(e => e.task != r) }, convOf(s, r))
  }

  pure def startTurn(s: State, r: str): State = {
    val task = s.runs.get(r)
    { ...s,
      runs: s.runs.set(r, { ...task, status: "starting", starts: task.starts + 1 }),
      actedAfterStop: if (s.stopped.contains(r) and task.attempt == 1) s.actedAfterStop.union(Set(r))
                      else s.actedAfterStop }
  }

  pure def sendDecision(s: State, r: str): State =
    { ...s,
      runs: s.runs.setBy(r, task => { ...task, card: "sent" }),
      actedAfterStop: if (s.stopped.contains(r)) s.actedAfterStop.union(Set(r)) else s.actedAfterStop }

  /// 停止与审批先于启动派发。
  pure def nextEffect(s: State): Effect = {
    val control = s.effects.select(e => e.kind != "start")
    if (control.length() > 0) control.head() else s.effects.head()
  }

  pure def work(s: State): State = {
    val e = nextEffect(s)
    val taken = { ...s, effects: s.effects.select(x => x != e) }
    if (e.kind == "start") startTurn(taken, e.task)
    else if (e.kind == "respond") sendDecision(taken, e.task)
    else taken
  }

  /// 进程崩溃并重启：已交给引擎的任务结果不明，一律 unknown；从未派发的启动仍可安全执行。
  pure def restartHost(s: State): State = {
    val lost = s.runOrder.select(r => isActive(s.runs.get(r)) and s.runs.get(r).status != "pending")
    val down = loseConnection(s)
    lost.foldl({ ...down, late: Set() }, (acc, r) => finish(acc, r, "unknown"))
  }

  // ---------------------------------------------------------------- 宿主机：处理指令

  pure def record(s: State, c: str, receipt: str): State =
    { ...s, receipts: s.receipts.set(c, receipt), late: s.late.filter(m => m.cmd != c) }

  pure def commit(s: State, c: str): State = record(s, c, "committed")

  /// 封口：没有提交过的指令从此不能再提交。
  pure def close(s: State, c: str): State =
    if (s.receipts.get(c) == "none") record(s, c, "closed") else s

  /// 停止一个任务。会话里没有它、已结束或已重试时不改动它，只留下时间线提示，回执照样是“已提交”（§6.2 第 5 条）。
  pure def stopRun(s: State, conv: str, r: str): State = {
    val task = s.runs.get(r)
    if (task.conv != conv or not(isActive(task) or task.status == "queued") or task.attempt > 1) s
    else if (Set("queued", "pending").contains(task.status)) finish(s, r, "interrupted")
    else {
      val interrupt = { kind: "interrupt", task: r }
      val rest = s.effects.select(e => e != { kind: "respond", task: r })
      { ...s,
        runs: s.runs.set(r, { ...task, status: "cancelling",
          card: if (Set("open", "accepted").contains(task.card)) "void" else task.card }),
        // 引擎还没报告开始时先记下停止意图，等 turn_started 再发中断。
        effects: if (not(task.turnStarted) or rest.select(e => e == interrupt).length() > 0) rest
                 else rest.append(interrupt) }
    }
  }

  pure def stopCovers(s: State, c: str): bool = {
    val stop = commandOf(s, c)
    or {
      s.runs.get(stop.task).status != "none" and convOf(s, stop.task) == stop.conv,
      s.rows.keys().exists(p =>
        commandOf(s, p) == { ...stop, kind: "submit" } and isBefore(s, p, c)),
    }
  }

  type Handled = { state: State, reply: str }

  pure def handleConsume(s: State, c: str, overdue: bool): Handled = {
    val command = commandOf(s, c)
    val hasConv = s.convs.contains(command.conv)
    if (s.receipts.get(c) == "committed") { state: s, reply: "committed" }
    else if (overdue)
      { state: close(s, c), reply: if (hasConv or command.kind == "create") "expired" else "orphan" }
    // 拒绝也要封口：否则会话随后建立时，迟到的同一请求会让已答复“拒绝”的指令重新执行。
    else if (command.kind != "create" and not(hasConv)) { state: close(s, c), reply: "orphan" }
    else if (s.receipts.get(c) == "closed") { state: s, reply: "closed" }
    else if (command.kind == "create")
      { state: commit({ ...s, convs: s.convs.union(Set(command.conv)) }, c), reply: "committed" }
    else if (command.kind == "submit") {
      val r = command.task
      val queued = { ...s,
        runs: s.runs.set(r, { ...NO_RUN, conv: command.conv, status: "queued" }),
        runOrder: s.runOrder.append(r) }
      // 任务编号已被别的提交用过：只留下时间线提示，原来的任务不受影响。
      { state: commit(if (s.runs.get(r).status == "none") promote(queued, command.conv) else s, c),
        reply: "committed" }
    }
    else if (command.kind == "stop") {
      val stopped = stopRun(s, command.conv, command.task)
      { state: commit({ ...stopped,
          stopped: if (stopCovers(s, c)) s.stopped.union(Set(command.task)) else s.stopped }, c),
        reply: "committed" }
    }
    else if (s.runs.get(command.task).card == "open" and convOf(s, command.task) == command.conv)
      { state: commit({ ...s,
          runs: s.runs.setBy(command.task, task => { ...task, card: "accepted" }),
          effects: s.effects.append({ kind: "respond", task: command.task }) }, c),
        reply: "committed" }
    else { state: s, reply: "refused" }
  }

  pure def handleReconcile(s: State, c: str): Handled =
    if (s.receipts.get(c) == "committed") { state: s, reply: "committed" }
    else { state: close(s, c), reply: "expired" }

  pure def handle(s: State, c: str, op: str, overdue: bool): Handled =
    if (op == "consume") handleConsume(s, c, overdue) else handleReconcile(s, c)

  // ---------------------------------------------------------------- 动作

  var s: State

  pure def initialState(chosen: Scenario): State = {
    val ids = chosen.commands.keys()
    {
      scenario: chosen,
      online: false,
      mailbox: [],
      rows: ids.mapBy(_ => NO_ROW),
      calls: ids.mapBy(_ => NO_CALL),
      late: Set(),
      convs: chosen.convs,
      receipts: ids.mapBy(_ => "none"),
      runs: ids.map(c => chosen.commands.get(c).task).exclude(Set("")).mapBy(_ => NO_RUN),
      runOrder: [],
      effects: [],
      stopped: Set(),
      actedAfterStop: Set(),
    }
  }

  action init = {
    nondet scenario = SCENARIOS.oneOf()
    all {
      scenario.orderedSlots >= 0,
      scenario.controlSlots >= 0,
      s' = initialState(scenario),
    }
  }

  action Submit = {
    nondet c = s.rows.keys().oneOf()
    all { s.rows.get(c).status == "absent", s' = submit(s, c) }
  }

  /// 客户端没等到答复，联网后以同一 ID 重发（规范 §7.4）。无论隔了多久、那一条已走到哪一步，
  /// 重发都不改变任何事；当场拒绝而没有留下记录的，等同于新的提交。
  action Resend = {
    nondet c = s.rows.keys().oneOf()
    all { s.rows.get(c).status != "absent", s' = s }
  }

  /// 撤回只对从未派发的指令有效。
  action Cancel = {
    nondet c = s.rows.keys().oneOf()
    all { s.rows.get(c).status == "pending", s' = settle(s, c, "cancelled") }
  }

  /// 宿主机（重新）连上网关；旧连接若还在，立即被取代。
  action Connect = s' = connect(s)

  action Disconnect = all { s.online, s' = loseConnection(s) }

  /// 网关进程崩溃：账本里的租约原样留下，没有人善后。
  action GatewayCrash = {
    val left = goOffline(callsInOrder(s).foldl(s, (acc, c) => abandon(acc, c)))
    all { s.online, s' = left }
  }

  /// 宿主机长时间离线：停止的时限先到（15 分钟），其余指令的时限更长（7 天）。
  action StayOffline = {
    nondet everything = Set(true, false).oneOf()
    all {
      not(s.online),
      s' = { ...s, rows: s.rows.keys().mapBy(c => {
        val row = s.rows.get(c)
        val kind = commandOf(s, c).kind
        { ...row,
          overdue: row.overdue or (isUnsettled(row) and (kind == "stop" or (everything and kind != "approve"))) }
      }) },
    }
  }

  action HostHandles = {
    nondet c = s.calls.keys().oneOf()
    val waited = s.calls.get(c)
    val done = handle(s, c, waited.op, s.rows.get(c).overdue)
    all {
      waited.op != "none",
      waited.reply == "",
      s' = { ...done.state, calls: done.state.calls.set(c, { ...waited, reply: done.reply }) },
    }
  }

  /// 网关早已放弃的请求终于到达；应答没有人接收。
  action HostHandlesLate = {
    nondet m = s.late.oneOf()
    val done = handle(s, m.cmd, m.op, m.overdue)
    s' = { ...done.state, late: done.state.late.exclude(Set(m)) }
  }

  action GatewayReceives = {
    nondet c = s.calls.keys().oneOf()
    all { s.calls.get(c).reply != "", s' = receiveReply(s, c) }
  }

  action Tick = all { s.rows.keys().exists(c => s.rows.get(c).lease > 0), s' = tick(s) }

  val hasWork = s.effects.length() > 0 and s.scenario.attempts > 0

  action Work = all { hasWork, s' = work(s) }

  /// 副作用已登记为“开始派发”时崩溃；引擎可能收到了，也可能没有。
  action CrashWhileWorking = {
    nondet reached = Set(true, false).oneOf()
    val before = work(s)
    val r = nextEffect(s).task
    all {
      hasWork,
      nextEffect(s).kind == "start",
      s' = restartHost(if (reached) before
                       else { ...before, runs: before.runs.setBy(r, task => { ...task, starts: task.starts - 1 }) }),
    }
  }

  action HostCrash = s' = restartHost(s)

  action TurnStarted = {
    nondet r = s.runs.keys().oneOf()
    val task = s.runs.get(r)
    all {
      Set("starting", "cancelling").contains(task.status) and not(task.turnStarted),
      s' = { ...s,
        runs: s.runs.set(r, { ...task, turnStarted: true,
          status: if (task.status == "starting") "running" else task.status }),
        effects: if (task.status == "cancelling") s.effects.append({ kind: "interrupt", task: r }) else s.effects },
    }
  }

  action AskApproval = {
    nondet r = s.runs.keys().oneOf()
    val task = s.runs.get(r)
    all {
      task.status == "running" and task.card == "none" and task.attempt == 1,
      s.rows.keys().exists(c => commandOf(s, c) == { kind: "approve", conv: convOf(s, r), task: r }),
      s' = { ...s, runs: s.runs.set(r, { ...task, status: "waiting", card: "open" }) },
    }
  }

  action TurnFinished = {
    nondet r = s.runs.keys().oneOf()
    nondet outcome = Set("completed", "interrupted").oneOf()
    all {
      s.runs.get(r).turnStarted and isActive(s.runs.get(r)),
      s' = finish(s, r, outcome),
    }
  }

  /// 引擎迟迟不报告开始，停止等不下去：强制终止，只有确认终止才算已停止。
  action EarlyStopTimeout = {
    nondet outcome = Set("interrupted", "unknown").oneOf()
    val stuck = s.runOrder.select(r => s.runs.get(r).status == "cancelling" and not(s.runs.get(r).turnStarted))
    all { stuck.length() > 0, s' = stuck.foldl(s, (acc, r) => finish(acc, r, outcome)) }
  }

  /// 用户看过 unknown 之后明确要求重试。
  action Retry = {
    nondet r = s.runs.keys().oneOf()
    all {
      s.runs.get(r).status == "unknown" and s.runs.get(r).attempt < s.scenario.attempts,
      s' = spawn(s, r),
    }
  }

  action step = any {
    Submit, Resend, Cancel, Connect, Disconnect, GatewayCrash, StayOffline,
    HostHandles, HostHandlesLate, GatewayReceives, Tick,
    Work, CrashWhileWorking, HostCrash,
    TurnStarted, AskApproval, TurnFinished, EarlyStopTimeout, Retry,
  }

  /// 不必有故障也会发生的动作。
  action progress = any {
    Submit, HostHandles, GatewayReceives, Work, TurnStarted, AskApproval, TurnFinished,
    EarlyStopTimeout, Retry, Tick, all { not(s.online), Connect },
  }

  /// 随机重放用：多数时候照常推进，故障只占一小部分，否则序列走不深。可到达的状态与 step 相同。
  action walk = any { step, progress, progress, progress, progress, progress, progress }

  // ---------------------------------------------------------------- 性质

  /// 没有用户明确重试，一个任务最多启动一次；崩溃、重连、超时、重发都不例外。
  invariant startsAtMostOncePerAttempt = s.runs.keys().forall(r => s.runs.get(r).starts <= s.runs.get(r).attempt)

  /// 先提交后停止：停止生效后，任务不再启动，批准也不再发出。
  /// 前提是任务编号只用于一次提交；编号由客户端随机生成，重复使用时说不清停止针对哪一次。
  invariant stopIsFinal = s.actedAfterStop.forall(r =>
    s.rows.keys().filter(c => commandOf(s, c).kind == "submit" and commandOf(s, c).task == r).size() > 1)

  /// 账本的终态与宿主机的事实一致，而且一直一致：说“没执行”的，迟到的请求也不能让它执行。
  invariant settledOutcomeIsTrue = s.rows.keys().forall(c => and {
    s.rows.get(c).status == "committed" implies s.receipts.get(c) == "committed",
    Set("expired", "rejected", "cancelled").contains(s.rows.get(c).status)
      implies s.receipts.get(c) != "committed",
  })

  /// 在途的指令没有未结清的前序，各车道不超过自己的名额。
  invariant dispatchRespectsOrder = and {
    s.calls.keys().forall(c => s.calls.get(c).op != "none" implies isReady(s, c)),
    inFlight(s, true) <= s.scenario.orderedSlots,
    inFlight(s, false) <= s.scenario.controlSlots,
  }

  /// 在线时，就绪的指令只会因为本车道自己的名额用完而等待：停止与审批不受普通指令拖累。
  invariant readyIsDispatched = s.online implies s.rows.keys().forall(c => or {
    not(isUnsettled(s.rows.get(c))),
    s.rows.get(c).lease > 0,
    not(isReady(s, c)),
    if (isOrdered(commandOf(s, c))) inFlight(s, true) == s.scenario.orderedSlots
    else inFlight(s, false) == s.scenario.controlSlots,
  })

  /// 每个会话同一时刻至多一个任务在执行；有结果不明的任务时，后面的都不启动。
  invariant conversationIsSerial = s.convs.forall(conv => {
    val here = s.runs.keys().filter(r => convOf(s, r) == conv)
    val active = here.filter(r => isActive(s.runs.get(r)))
    active.size() <= 1 and
      (here.exists(r => s.runs.get(r).status == "unknown") implies active == Set())
  })

  // ---------------------------------------------------------------- 活性性质（TLC）

  /// 只要宿主机处理请求与网关接收应答保持弱公平（网络与租约恢复稳定、不再持续超时重传），在途调用最终必全部清空。
  temporal inFlightEventuallyClears =
    (HostHandles.weakFair(s) and GatewayReceives.weakFair(s)) implies
      (s.calls.keys().exists(c => s.calls.get(c).op != "none") leadsTo
        s.calls.keys().forall(c => s.calls.get(c).op == "none"))
}

module mailbox {
  // ---------------------------------------------------------------- 场景

  pure def cmd(kind: str, conv: str, task: str): { kind: str, conv: str, task: str } = { kind: kind, conv: conv, task: task }

  /// 每个场景针对一组容易互相影响的指令；除 busy 外，规模以能够穷举为限。
  pure val NAMED = Map(
    // 先提交后停止、先停止后批准、早停、崩溃后的 unknown
    "stopOne" -> {
      commands: Map(
        "submit1" -> cmd("submit", "cv1", "r1"),
        "stop1" -> cmd("stop", "cv1", "r1"),
        "approve1" -> cmd("approve", "cv1", "r1")
      ),
      convs: Set("cv1"), orderedSlots: 1, controlSlots: 1, attempts: 2,
    },
    // 同会话排队：停止排队中的任务、停掉前一个后提升下一个
    "stopQueued" -> {
      commands: Map(
        "submit1" -> cmd("submit", "cv1", "r1"),
        "submit2" -> cmd("submit", "cv1", "r2"),
        "stop2" -> cmd("stop", "cv1", "r2")
      ),
      convs: Set("cv1"), orderedSlots: 2, controlSlots: 1, attempts: 1,
    },
    // 会话还不存在：拒绝之后不得再被执行
    "orphan" -> {
      commands: Map(
        "submit1" -> cmd("submit", "cv1", "r1"),
        "create1" -> cmd("create", "cv1", ""),
        "stop1" -> cmd("stop", "cv1", "r1")
      ),
      convs: Set(), orderedSlots: 1, controlSlots: 1, attempts: 1,
    },
    // 跨会话争用名额：普通名额占满时停止仍能发出
    "lanes" -> {
      commands: Map(
        "submit1" -> cmd("submit", "cv1", "r1"),
        "submit2" -> cmd("submit", "cv2", "r2"),
        "stop1" -> cmd("stop", "cv1", "r1")
      ),
      convs: Set("cv1", "cv2"), orderedSlots: 1, controlSlots: 1, attempts: 0,
    },
    // 两次提交误用同一个任务编号，还落在不同的会话
    "reused" -> {
      commands: Map(
        "submit1" -> cmd("submit", "cv1", "r1"),
        "submit2" -> cmd("submit", "cv2", "r1"),
        "stop1" -> cmd("stop", "cv1", "r1")
      ),
      convs: Set("cv1", "cv2"), orderedSlots: 1, controlSlots: 1, attempts: 1,
    },
    // 以上全部混在一起；状态太多，只用于随机模拟和重放
    "busy" -> {
      commands: Map(
        "create1" -> cmd("create", "cv1", ""),
        "submit1" -> cmd("submit", "cv1", "r1"),
        "submit2" -> cmd("submit", "cv2", "r2"),
        "submit3" -> cmd("submit", "cv2", "r3"),
        "stop1" -> cmd("stop", "cv1", "r1"),
        "stop2" -> cmd("stop", "cv2", "r2"),
        "stop3" -> cmd("stop", "cv2", "r3"),
        "approve2" -> cmd("approve", "cv2", "r2")
      ),
      convs: Set("cv2"), orderedSlots: 1, controlSlots: 1, attempts: 2,
    }
  )

  import mailboxProtocol(SCENARIOS = NAMED.keys().map(name => NAMED.get(name))).*

  /// 穷举检查用：除 busy 外的全部场景。
  action initExhaustive = {
    nondet scenario = NAMED.keys().exclude(Set("busy")).map(name => NAMED.get(name)).oneOf()
    s' = initialState(scenario)
  }

  /// 活性检查用（TLC 时序检验聚焦提交 + 停止单会话双车道场景）。
  action initLiveness = s' = initialState({
    commands: Map(
      "submit1" -> cmd("submit", "cv1", "r1"),
      "stop1" -> cmd("stop", "cv1", "r1")
    ),
    convs: Set("cv1"), orderedSlots: 1, controlSlots: 1, attempts: 1,
  })

  /// 活性步进：网络与宿主机恢复响应后（不含无限次断链重连与持续租约超时），所有正常推进与撤回均可发生。
  action stepLiveness = any {
    Submit, Cancel, HostHandles, HostHandlesLate, GatewayReceives,
    Work, TurnStarted, AskApproval, TurnFinished, EarlyStopTimeout, Retry,
    all { not(s.online), Connect },
  }
}
