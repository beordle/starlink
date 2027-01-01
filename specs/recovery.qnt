// -*- mode: Bluespec; -*-
/// 灾备恢复：宿主机从旧备份恢复之后，多个客户端手里的旧视图、网关里的旧指令与恢复出的旧任务如何收场
/// （规范 §5.3 第 2 条、§6.2）。
///
/// 恢复会换一个新的 eventLogId（模型里记作从 1 开始的编号，0 表示客户端还没同步过）。备份之后发生过的事，
/// 恢复出的宿主机一概不知，因此凡是“可能已经执行过”的任务，都要等用户确认才继续。
///
/// 旧宿主机不会与新的同时执行，这一点由 launch.qnt 描述；单一时间线内的超时、名额与崩溃由 mailbox.qnt 描述。
/// 未建模：审批、指令超出时限、恢复队列的分批解冻。
module recoveryProtocol {
  /// 证明对任何场景集合成立；重放与穷举的规模见文件末尾。
  const SCENARIOS: Set[Scenario]

  // ---------------------------------------------------------------- 类型

  /// kind: "create" | "submit" | "stop"。所有指令都属于同一个会话；create 的 task 为 ""。
  type Command = { kind: str, task: str, client: str }

  type Scenario = {
    commands: str -> Command,
    // 会话是否一开始就存在。
    hasConversation: bool,
    // 最多恢复、重新连接、确认继续几次，用来限制规模。
    restores: int,
    connects: int,
    confirmations: int,
  }

  /// status: "absent" | "pending" | "claimed" | "unconfirmed"
  ///       | "committed" | "expired" | "indeterminate" | "rejected" | "cancelled"
  type Row = {
    status: str,
    // 提交时客户端看到的时间线。
    view: int,
    // 首次派发时宿主机所在的时间线，此后不再改变；0 表示从未派发。
    dispatched: int,
  }

  /// op: "none" | "consume" | "reconcile"。reply 为 "" 表示还没被处理。
  type Call = { op: str, reply: str }

  type LateRequest = { cmd: str, op: str }

  /// 宿主机数据库，也就是备份的内容。
  /// receipts: "none" | "committed" | "closed" | "indeterminate"
  /// runs: "none" | "queued" | "pending" | "running" | "stopping" | "completed" | "interrupted"
  ///     | "heldQueued"（恢复时冻结，确认后重新排队）| "heldAttempt"（恢复时冻结，可能执行过，确认后不再执行）
  ///     | "dropped"（已确认不再执行）
  type Host = {
    log: int,
    hasConversation: bool,
    receipts: str -> str,
    runs: str -> str,
    runOrder: List[str],
  }

  /// 客户端渲染出的“待确认”范围。log 为 0 表示没有打开确认界面。
  type Scope = { log: int, held: Set[str] }

  type State = {
    scenario: Scenario,
    online: bool,
    mailbox: List[str],
    rows: str -> Row,
    calls: str -> Call,
    late: Set[LateRequest],
    host: Host,
    logs: int,
    backups: List[Host],
    views: str -> int,
    scopes: str -> Scope,
    // 剩余次数
    connects: int,
    confirmations: int,
    // 只用于陈述性质的历史，恢复备份不会让它倒退
    starts: str -> int,
    confirms: str -> int,
    // 曾在任何一条时间线上执行过的指令。
    performed: Set[str],
    // 停止已处理，任务却仍会执行。
    defied: Set[str],
  }

  pure val NO_ROW: Row = { status: "absent", view: 0, dispatched: 0 }
  pure val NO_CALL: Call = { op: "none", reply: "" }
  pure val NO_SCOPE: Scope = { log: 0, held: Set() }

  // ---------------------------------------------------------------- 网关

  pure def commandOf(s: State, c: str): Command = s.scenario.commands.get(c)
  pure def isUnsettled(row: Row): bool = Set("pending", "claimed", "unconfirmed").contains(row.status)

  pure def isBefore(s: State, a: str, b: str): bool =
    s.mailbox.indices().exists(i =>
      s.mailbox[i] == a and s.mailbox.indices().exists(j => j > i and s.mailbox[j] == b))

  /// 定序规则见 mailbox.qnt；这里只有一个会话。
  pure def mustWaitFor(later: Command, earlier: Command): bool =
    if (later.kind == "stop") earlier.kind == "submit" and earlier.task == later.task
    else earlier.kind != "stop"

  pure def isReady(s: State, c: str): bool =
    not(s.rows.keys().exists(p => and {
      isUnsettled(s.rows.get(p)),
      mustWaitFor(commandOf(s, c), commandOf(s, p)),
      isBefore(s, p, c),
    }))

  pure def call(s: State, c: str, op: str): State = {
    val row = s.rows.get(c)
    { ...s,
      rows: s.rows.set(c, { ...row, status: "claimed",
        dispatched: if (row.dispatched == 0) s.host.log else row.dispatched }),
      calls: s.calls.set(c, { op: op, reply: "" }) }
  }

  /// fresh: 刚建立的连接会重新派发结果未知的指令；同一连接上要等租约到期，这里不建模。
  pure def dispatchReady(s: State, fresh: bool): State =
    if (not(s.online)) s
    else s.mailbox.foldl(s, (acc, c) => {
      val status = s.rows.get(c).status
      if ((status == "pending" or (fresh and status == "unconfirmed")) and isReady(s, c))
        call(acc, c, "consume")
      else acc
    })

  pure def settle(s: State, c: str, status: str): State =
    dispatchReady({ ...s,
      rows: s.rows.setBy(c, row => { ...row, status: status }),
      calls: s.calls.set(c, NO_CALL) }, false)

  pure def submit(s: State, c: str): State = {
    val registered = { ...s,
      mailbox: s.mailbox.append(c),
      rows: s.rows.set(c, { status: "pending", view: s.views.get(commandOf(s, c).client), dispatched: 0 }) }
    if (s.online and isReady(registered, c)) call(registered, c, "consume") else registered
  }

  pure def loseConnection(s: State): State = {
    val waiting = s.calls.keys().filter(c => s.calls.get(c).op != "none")
    { ...s,
      online: false,
      rows: s.rows.keys().mapBy(c =>
        if (waiting.contains(c)) { ...s.rows.get(c), status: "unconfirmed" } else s.rows.get(c)),
      calls: s.calls.keys().mapBy(_ => NO_CALL),
      late: s.late.union(waiting
        .filter(c => s.calls.get(c).reply == "" and s.host.receipts.get(c) == "none")
        .map(c => { cmd: c, op: s.calls.get(c).op })) }
  }

  // ---------------------------------------------------------------- 宿主机：任务

  pure def isActive(status: str): bool = Set("pending", "running", "stopping").contains(status)
  pure def isHeld(status: str): bool = Set("heldQueued", "heldAttempt").contains(status)

  pure def heldRuns(host: Host): Set[str] = host.runs.keys().filter(r => isHeld(host.runs.get(r)))

  /// 有待确认的任务时，后面的一律不启动。
  pure def promote(host: Host): Host = {
    val queued = host.runOrder.select(r => host.runs.get(r) == "queued")
    if (heldRuns(host) != Set() or queued.length() == 0
        or host.runs.keys().exists(r => isActive(host.runs.get(r)))) host
    else { ...host, runs: host.runs.set(queued.head(), "pending") }
  }

  pure def finish(host: Host, r: str, status: str): Host =
    promote({ ...host, runs: host.runs.set(r, status) })

  /// 从备份引导：换一条时间线，未完成的任务全部冻结。
  pure def bootstrap(backup: Host, log: int): Host =
    { ...backup,
      log: log,
      runs: backup.runs.keys().mapBy(r => {
        val status = backup.runs.get(r)
        if (isActive(status)) "heldAttempt" else if (status == "queued") "heldQueued" else status
      }) }

  // ---------------------------------------------------------------- 宿主机：处理指令

  type Handled = { host: Host, reply: str }

  pure def record(host: Host, c: str, receipt: str): Host =
    if (host.receipts.get(c) == "none") { ...host, receipts: host.receipts.set(c, receipt) } else host

  /// 封口。只有在当前时间线上首次派发的指令，才能断言“没有执行过”。
  pure def close(host: Host, c: str, row: Row): Host =
    record(host, c, if (row.dispatched == host.log) "closed" else "indeterminate")

  /// 停止针对用户看到的那个任务。时间线换过之后，同名任务未必是同一个。
  pure def stopRun(host: Host, r: str, view: int): Host = {
    val status = host.runs.get(r)
    if (view != host.log and (view > 0 or host.log > 1)) host
    else if (Set("queued", "pending", "heldQueued", "heldAttempt", "dropped").contains(status))
      finish(host, r, "interrupted")
    else if (status == "running") { ...host, runs: host.runs.set(r, "stopping") }
    else host
  }

  /// 停止针对的时间线。以用户的视图为准；但客户端可能从未同步过，提交也可能在恢复之后才首次送达，
  /// 因此信箱里排在它之前的那次提交若是首次派发到当前时间线，要停的就是当前这个任务。
  pure def stopView(s: State, c: str): int = {
    val targetsCurrent = s.rows.keys().exists(p => and {
      commandOf(s, p).kind == "submit",
      commandOf(s, p).task == commandOf(s, c).task,
      s.rows.get(p).dispatched == s.host.log,
      isBefore(s, p, c),
    })
    if (targetsCurrent) s.host.log else s.rows.get(c).view
  }

  pure def handleConsume(s: State, c: str): Handled = {
    val host = s.host
    val row = s.rows.get(c)
    val command = commandOf(s, c)
    val receipt = host.receipts.get(c)
    val mayHaveRun = row.dispatched != host.log
    if (receipt == "committed") { host: host, reply: "committed" }
    else if ((command.kind == "create" or not(host.hasConversation)) and mayHaveRun)
      { host: close(host, c, row), reply: "indeterminate" }
    else if (command.kind != "create" and not(host.hasConversation))
      { host: close(host, c, row), reply: if (receipt == "indeterminate") "indeterminate" else "rejected" }
    else if (receipt != "none") { host: host, reply: "closed" }
    else {
      val done = record(host, c, "committed")
      {
        host:
          if (command.kind == "create") { ...done, hasConversation: true }
          else if (command.kind == "stop") stopRun(done, command.task, stopView(s, c))
          else {
            // 旧视图上的提交，或曾向旧时间线派发过的提交：先冻结，等用户确认。
            val isStale = mayHaveRun or (row.view > 0 and row.view != host.log)
            promote({ ...done,
              runs: done.runs.set(command.task, if (isStale) "heldQueued" else "queued"),
              runOrder: done.runOrder.append(command.task) })
          },
        reply: "committed",
      }
    }
  }

  pure def handleReconcile(s: State, c: str): Handled = {
    val host = close(s.host, c, s.rows.get(c))
    val receipt = host.receipts.get(c)
    val reply =
      if (receipt == "closed")
        if (s.rows.get(c).dispatched == host.log) "expired" else "indeterminate"
      else receipt
    { host: host, reply: reply }
  }

  /// 停止之前，同一个信箱里已有对这个任务的提交。
  pure def coversSubmit(s: State, c: str): bool =
    commandOf(s, c).kind == "stop" and s.rows.keys().exists(p =>
      commandOf(s, p).kind == "submit" and commandOf(s, p).task == commandOf(s, c).task and isBefore(s, p, c))

  /// 宿主机处理一次请求，不论网关是否还在等。
  pure def handle(s: State, c: str, op: str): { state: State, reply: str } = {
    val done = if (op == "consume") handleConsume(s, c) else handleReconcile(s, c)
    val r = commandOf(s, c).task
    val performedNow = s.host.receipts.get(c) == "none" and done.host.receipts.get(c) == "committed"
    {
      state: { ...s,
        host: done.host,
        late: if (done.host.receipts.get(c) == "none") s.late else s.late.filter(m => m.cmd != c),
        performed: if (performedNow) s.performed.union(Set(c)) else s.performed,
        defied: if (performedNow and coversSubmit(s, c)
                    and (s.confirms.get(r) == 0 or s.rows.get(c).view == s.host.log)
                    and Set("queued", "pending", "running").contains(done.host.runs.get(r)))
                  s.defied.union(Set(r))
                else s.defied },
      reply: done.reply,
    }
  }

  // ---------------------------------------------------------------- 动作

  var s: State

  pure def initialState(chosen: Scenario): State = {
    val ids = chosen.commands.keys()
    val tasks = ids.map(c => chosen.commands.get(c).task).exclude(Set(""))
    val clients = Set("phone", "web")
    {
      scenario: chosen,
      online: false,
      mailbox: [],
      rows: ids.mapBy(_ => NO_ROW),
      calls: ids.mapBy(_ => NO_CALL),
      late: Set(),
      host: {
        log: 1,
        hasConversation: chosen.hasConversation,
        receipts: ids.mapBy(_ => "none"),
        runs: tasks.mapBy(_ => "none"),
        runOrder: [],
      },
      logs: 1,
      backups: [],
      views: clients.mapBy(_ => 0),
      scopes: clients.mapBy(_ => NO_SCOPE),
      connects: chosen.connects,
      confirmations: chosen.confirmations,
      starts: tasks.mapBy(_ => 0),
      confirms: tasks.mapBy(_ => 0),
      performed: Set(),
      defied: Set(),
    }
  }

  action init = {
    nondet scenario = SCENARIOS.oneOf()
    all {
      // 每个任务编号在场景里至多对应一条 submit 指令，且指令客户端有效
      scenario.commands.keys().forall(p =>
        scenario.commands.keys().forall(q =>
          (scenario.commands.get(p).kind == "submit" and scenario.commands.get(q).kind == "submit"
            and scenario.commands.get(p).task == scenario.commands.get(q).task) implies p == q)),
      scenario.commands.keys().forall(c => and {
        Set("create", "submit", "stop").contains(scenario.commands.get(c).kind),
        scenario.commands.get(c).kind == "submit" implies scenario.commands.get(c).task != "",
        Set("phone", "web").contains(scenario.commands.get(c).client),
      }),
      s' = initialState(scenario),
    }
  }

  action Submit = {
    nondet c = s.rows.keys().oneOf()
    all { s.rows.get(c).status == "absent", s' = submit(s, c) }
  }

  action Cancel = {
    nondet c = s.rows.keys().oneOf()
    all { s.rows.get(c).status == "pending", s' = settle(s, c, "cancelled") }
  }

  action Connect = all {
    s.connects > 0,
    s' = dispatchReady({ ...loseConnection(s), online: true, connects: s.connects - 1 }, true),
  }

  action Disconnect = all { s.online, s' = loseConnection(s) }

  /// 客户端同步到宿主机当前的时间线。
  action Sync = {
    nondet client = s.views.keys().oneOf()
    all { s.online, s.views.get(client) != s.host.log, s' = { ...s, views: s.views.set(client, s.host.log) } }
  }

  action HostHandles = {
    nondet c = s.calls.keys().oneOf()
    val waited = s.calls.get(c)
    val done = handle(s, c, waited.op)
    all {
      waited.op != "none",
      waited.reply == "",
      s' = { ...done.state, calls: s.calls.set(c, { ...waited, reply: done.reply }) },
    }
  }

  action HostHandlesLate = {
    nondet m = s.late.oneOf()
    val done = handle(s, m.cmd, m.op).state
    s' = { ...done, late: done.late.exclude(Set(m)) }
  }

  action GatewayReceives = {
    nondet c = s.calls.keys().oneOf()
    val reply = s.calls.get(c).reply
    all {
      reply != "",
      s' = if (reply == "closed") call(s, c, "reconcile") else settle(s, c, reply),
    }
  }

  /// 异步备份：此后发生的事都不在里面。
  action Backup = all {
    s.backups.select(b => b == s.host).length() == 0,
    s.backups.length() < s.scenario.restores,
    s' = { ...s, backups: s.backups.append(s.host) },
  }

  /// 宿主机连同数据一起损毁，从任意一份备份恢复。发给旧进程的请求随它消失。
  action Restore = {
    nondet i = s.backups.indices().oneOf()
    all {
      s.logs <= s.scenario.restores,
      s' = { ...loseConnection(s), late: Set(), logs: s.logs + 1, host: bootstrap(s.backups[i], s.logs + 1) },
    }
  }

  /// 引擎开始执行一个任务。
  action Work = {
    nondet r = s.host.runs.keys().oneOf()
    all {
      s.host.runs.get(r) == "pending",
      s' = { ...s,
        host: { ...s.host, runs: s.host.runs.set(r, "running") },
        starts: s.starts.setBy(r, n => n + 1) },
    }
  }

  action TurnFinished = {
    nondet r = s.host.runs.keys().oneOf()
    nondet outcome = Set("completed", "interrupted").oneOf()
    all {
      Set("running", "stopping").contains(s.host.runs.get(r)),
      s' = { ...s, host: finish(s.host, r, outcome) },
    }
  }

  /// 客户端打开确认界面，看到的内容从此固定。
  action Look = {
    nondet client = s.scopes.keys().oneOf()
    val scope = { log: s.host.log, held: heldRuns(s.host) }
    all {
      s.online,
      s.confirmations > 0,
      scope.held != Set(),
      s.scopes.get(client) != scope,
      s' = { ...s, scopes: s.scopes.set(client, scope) },
    }
  }

  /// 确认继续。只对用户看到的那些任务有效：期间有任何变化，都要重新看过再确认。
  action Confirm = {
    nondet client = s.scopes.keys().oneOf()
    val scope = s.scopes.get(client)
    val left = { ...s, scopes: s.scopes.set(client, NO_SCOPE), confirmations: s.confirmations - 1 }
    all {
      s.online,
      s.confirmations > 0,
      scope.log > 0,
      s' = if (scope != { log: s.host.log, held: heldRuns(s.host) }) left
           else { ...left,
             host: promote({ ...s.host, runs: s.host.runs.keys().mapBy(r => {
               val status = s.host.runs.get(r)
               if (status == "heldQueued") "queued" else if (status == "heldAttempt") "dropped" else status
             }) }),
             confirms: s.confirms.keys().mapBy(r =>
               s.confirms.get(r) + (if (s.host.runs.get(r) == "heldQueued") 1 else 0)) },
    }
  }

  action step = any {
    Submit, Cancel, Connect, Disconnect, Sync, HostHandles, HostHandlesLate, GatewayReceives,
    Backup, Restore, Work, TurnFinished, Look, Confirm,
  }

  /// 不必有故障也会发生的动作。
  action progress = any {
    Submit, Sync, HostHandles, GatewayReceives, Work, TurnFinished, Look, Confirm,
    all { not(s.online), Connect },
  }

  /// 随机重放用：多数时候照常推进，否则序列走不深。可到达的状态与 step 相同。
  action walk = any { step, progress, progress }

  // ---------------------------------------------------------------- 性质

  /// 恢复备份不会让任务自动重跑：每多执行一次，都对应用户的一次确认。
  invariant rerunsOnlyWhenConfirmed = s.starts.keys().forall(r => s.starts.get(r) <= 1 + s.confirms.get(r))

  /// 说“没执行”的，在任何一条时间线上都没有执行过；说不准的，一律答复结果不明。
  invariant settledOutcomeIsTrue = s.rows.keys().forall(c => and {
    s.rows.get(c).status == "committed" implies s.performed.contains(c),
    Set("expired", "rejected", "cancelled").contains(s.rows.get(c).status) implies not(s.performed.contains(c)),
  })

  /// 先提交后停止：恢复备份之后也一样，停止处理完，任务就不会再执行。唯一的例外是有人确认过继续，
  /// 而停止来自更早的视图：它针对的是确认之前的那个任务。
  invariant stopIsNotDefied = s.defied == Set()

  /// 有待确认的任务时，不会有新任务被提升。
  invariant heldQueueWaits = {
    val waiting = s.host.runs.keys().exists(r => s.host.runs.get(r) == "queued")
    waiting implies (heldRuns(s.host) != Set() or s.host.runs.keys().exists(r => isActive(s.host.runs.get(r))))
  }

  // ---------------------------------------------------------------- 活性性质（TLC）

  /// 只要宿主机处理请求、网关接收应答、引擎执行并结束任务保持弱公平，在途调用与活跃任务最终都会清空，不会永久卡死。
  temporal inFlightEventuallyClears =
    (HostHandles.weakFair(s) and GatewayReceives.weakFair(s) and Work.weakFair(s) and TurnFinished.weakFair(s)) implies
      and {
        s.calls.keys().exists(c => s.calls.get(c).op != "none") leadsTo
          s.calls.keys().forall(c => s.calls.get(c).op == "none"),
        s.host.runs.keys().exists(r => isActive(s.host.runs.get(r))) leadsTo
          s.host.runs.keys().forall(r => not(isActive(s.host.runs.get(r)))),
      }
}

module recovery {
  pure val NAMED = Map(
    // 一个客户端提交后停止
    "stop" -> {
      commands: Map(
        "submit1" -> { kind: "submit", task: "r1", client: "phone" },
        "stop1" -> { kind: "stop", task: "r1", client: "phone" }
      ),
      hasConversation: true, restores: 1, connects: 3, confirmations: 1,
    },
    // 两个客户端各提交一个任务，恢复后都可能去确认
    "queue" -> {
      commands: Map(
        "submit1" -> { kind: "submit", task: "r1", client: "phone" },
        "submit2" -> { kind: "submit", task: "r2", client: "web" }
      ),
      hasConversation: true, restores: 1, connects: 2, confirmations: 2,
    },
    // 备份里还没有这个会话
    "newConversation" -> {
      commands: Map(
        "create1" -> { kind: "create", task: "", client: "phone" },
        "submit1" -> { kind: "submit", task: "r1", client: "phone" }
      ),
      hasConversation: false, restores: 1, connects: 3, confirmations: 1,
    },
    // 以上全部混在一起；状态太多，只用于随机模拟和重放
    "busy" -> {
      commands: Map(
        "create1" -> { kind: "create", task: "", client: "phone" },
        "submit1" -> { kind: "submit", task: "r1", client: "phone" },
        "stop1" -> { kind: "stop", task: "r1", client: "phone" },
        "submit2" -> { kind: "submit", task: "r2", client: "web" },
        "stop2" -> { kind: "stop", task: "r2", client: "phone" },
        "submit3" -> { kind: "submit", task: "r3", client: "web" }
      ),
      hasConversation: false, restores: 3, connects: 10, confirmations: 4,
    }
  )

  import recoveryProtocol(SCENARIOS = NAMED.keys().map(name => NAMED.get(name))).*

  /// 穷举检查用：除 busy 外的全部场景。
  action initExhaustive = {
    nondet scenario = NAMED.keys().exclude(Set("busy")).map(name => NAMED.get(name)).oneOf()
    s' = initialState(scenario)
  }

  /// 活性检查用（TLC 时序检验聚焦单场景提交+停止+灾备恢复）。
  action initLiveness = s' = initialState({
    commands: Map(
      "submit1" -> { kind: "submit", task: "r1", client: "phone" },
      "stop1" -> { kind: "stop", task: "r1", client: "phone" }
    ),
    hasConversation: true, restores: 1, connects: 2, confirmations: 1,
  })
}
