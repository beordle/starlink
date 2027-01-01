// -*- mode: Bluespec; -*-
/// 治理网络：多个客户端经多个网关副本，操作多台反向连接的 Agent（规范 §4.1、§6.2、§6.3 第 2 条、§6.6）。
///
/// 副本之间只共享控制面数据库。每个副本各自记着“哪条连接归我”，这份记忆可能已经过期：Agent 已经连到
/// 别的副本，或凭证已在别的副本上被吊销。模型检查的就是副本凭过期记忆行事时会不会出错。
///
/// 滚动升级也在这里：新版本迁移控制库之后，旧副本仍在运行、仍握着连接，但不得再写入（规范 §5.5）。
///
/// `specs/proofs/network.lean` 证明其中的安全性质对任意多的副本、Agent、指令和步数成立。
///
/// 单个副本内部的超时、名额、审批与任务执行由 mailbox.qnt 描述；启动授权与租约时长由 launch.qnt 描述。
/// 未建模：副本间直接转发（代码未实现）、密钥轮换、Forward 隧道。
module networkProtocol {
  /// 证明对任何取值成立；重放与穷举用到的几组见文件末尾。
  const PODS: Set[str]
  const SCENARIOS: Set[Scenario]

  // ---------------------------------------------------------------- 类型

  /// waitsFor: 若登记在前，就必须先结清的指令（定序规则本身见 mailbox.qnt）。
  type Command = { agent: str, waitsFor: Set[str] }

  type Scenario = {
    commands: str -> Command,
    agents: Set[str],
    // 各台 Agent 合计最多连接、吊销或重新配对、崩溃几次，用来限制规模。
    connects: int,
    credentialChanges: int,
    crashes: int,
    upgrades: int,
  }

  /// 控制面里的一台 Agent。credential 是当前有效的凭证编号，0 表示没有。
  type Registration = { credential: int, issued: int, generation: int }

  /// status: "absent" | "pending" | "claimed" | "unconfirmed" | "committed" | "expired" | "cancelled"
  type Row = {
    status: str,
    // 认领它的连接代次；0 表示从未认领。
    claimedBy: int,
    // 正文是否还在；没有正文只能对账。
    body: bool,
  }

  /// 副本记忆中的一条连接。generation 为 0 表示没有。
  type Session = { generation: int, credential: int }

  /// 某个副本正在等待的一次调用。op: "none" | "consume" | "reconcile"。
  type Call = { op: str, generation: int, reply: str }

  type LateRequest = { cmd: str, op: str }

  /// pod 为 "" 表示未连接。credential 是宿主机手里的密钥。
  type Host = { pod: str, generation: int, credential: int }

  type State = {
    scenario: Scenario,
    // 控制面数据库，所有副本共享
    registry: str -> Registration,
    mailbox: List[str],
    rows: str -> Row,
    // 副本各自的内存：(副本, Agent) 与 (副本, 指令)
    sessions: (str, str) -> Session,
    calls: (str, str) -> Call,
    // 网络
    late: Set[LateRequest],
    // 宿主机
    hosts: str -> Host,
    receipts: str -> str,
    // 剩余次数
    connects: int,
    credentialChanges: int,
    crashes: int,
    upgrades: int,
    // 更新的版本已迁移控制库，这些副本再也写不进去
    superseded: Set[str],
    // 只用于陈述性质的历史
    executions: str -> int,
    userCancelled: Set[str],
    everRevoked: Set[str],
    // 每台 Agent 已经作废的凭证：被吊销的，和被新凭证取代的。
    ended: str -> Set[int],
    // 凭着已作废的凭证连上来过的 Agent。
    trespassed: Set[str],
    // 曾被发往已被取代的连接、或已失效凭证的指令。
    misdirected: Set[str],
    // 被取代之后仍写入了控制库的副本。
    intruded: Set[str],
  }

  pure val NO_ROW: Row = { status: "absent", claimedBy: 0, body: false }
  pure val NO_SESSION: Session = { generation: 0, credential: 0 }
  pure val NO_CALL: Call = { op: "none", generation: 0, reply: "" }

  // ---------------------------------------------------------------- 控制面

  pure def agentOf(s: State, c: str): str = s.scenario.commands.get(c).agent
  pure def isUnsettled(row: Row): bool = Set("pending", "claimed", "unconfirmed").contains(row.status)

  pure def mayWrite(s: State, pod: str): bool = not(s.superseded.contains(pod))

  pure def write(s: State, pod: str): State =
    if (mayWrite(s, pod)) s else { ...s, intruded: s.intruded.union(Set(pod)) }

  /// 唯一的判据在数据库里：代次是最新的，凭证也没有更换过。副本的记忆只能用来省一次查询。
  pure def isCurrent(s: State, agent: str, generation: int): bool =
    generation > 0 and s.registry.get(agent).generation == generation

  pure def isBefore(s: State, a: str, b: str): bool =
    s.mailbox.indices().exists(i =>
      s.mailbox[i] == a and s.mailbox.indices().exists(j => j > i and s.mailbox[j] == b))

  pure def isReady(s: State, c: str): bool =
    s.scenario.commands.get(c).waitsFor.forall(p => not(isUnsettled(s.rows.get(p)) and isBefore(s, p, c)))

  // ---------------------------------------------------------------- 副本

  /// 经某个副本的连接发出一次调用，同时认领该行。
  pure def call(s: State, pod: str, c: str): State = {
    val agent = agentOf(s, c)
    val session = s.sessions.get((pod, agent))
    val row = s.rows.get(c)
    { ...write(s, pod),
      rows: s.rows.set(c, { ...row, status: "claimed", claimedBy: session.generation }),
      calls: s.calls.set((pod, c),
        { op: if (row.body) "consume" else "reconcile", generation: session.generation, reply: "" }),
      misdirected:
        if (s.hosts.get(agent).generation > session.generation
            or s.registry.get(agent).credential != session.credential)
          s.misdirected.union(Set(c))
        else s.misdirected }
  }

  /// 认领并派发该 Agent 的就绪指令。不再是当前连接时什么也不做。
  pure def dispatchReady(s: State, pod: str, agent: str): State = {
    val generation = s.sessions.get((pod, agent)).generation
    if (not(isCurrent(s, agent, generation))) s
    else s.mailbox.foldl(s, (acc, c) => {
      val row = s.rows.get(c)
      if (agentOf(s, c) == agent and isUnsettled(row) and isReady(s, c)
          and (row.status != "claimed" or row.claimedBy < generation))
        call(acc, pod, c)
      else acc
    })
  }

  /// 副本不再等待这次调用。请求若还没被处理，可能在任意久之后送达同一个宿主机进程。
  pure def abandon(s: State, pod: str, c: str): State = {
    val waited = s.calls.get((pod, c))
    { ...s,
      calls: s.calls.set((pod, c), NO_CALL),
      late: if (waited.op != "none" and waited.reply == "" and s.receipts.get(c) == "none")
              s.late.union(Set({ cmd: c, op: waited.op }))
            else s.late }
  }

  pure def callsOn(s: State, pod: str, agent: str): List[str] =
    s.mailbox.select(c => agentOf(s, c) == agent and s.calls.get((pod, c)).op != "none")

  /// 副本得知连接已断：在途指令结果未知。认领已归别的连接、或副本已被取代时不动那一行。
  pure def closeSession(s: State, pod: str, agent: str): State = {
    val left = callsOn(s, pod, agent).foldl(s, (acc, c) => {
      val waited = s.calls.get((pod, c))
      val row = s.rows.get(c)
      val dropped = abandon(acc, pod, c)
      if (mayWrite(s, pod) and row.status == "claimed" and row.claimedBy == waited.generation)
        { ...dropped, rows: dropped.rows.set(c, { ...row, status: "unconfirmed" }) }
      else dropped
    })
    { ...left, sessions: left.sessions.set((pod, agent), NO_SESSION) }
  }

  /// 登记新连接。同一副本上的旧连接当场作废；别的副本要等套接字关闭或下一次复核才知道。
  pure def connect(s: State, agent: str, pod: str): State = {
    val closed = closeSession(s, pod, agent)
    val registration = s.registry.get(agent)
    val generation = registration.generation + 1
    val presented = s.hosts.get(agent).credential
    dispatchReady({ ...closed,
      registry: s.registry.set(agent, { ...registration, generation: generation }),
      sessions: closed.sessions.set((pod, agent),
        { generation: generation, credential: presented }),
      hosts: s.hosts.set(agent, { ...s.hosts.get(agent), pod: pod, generation: generation }),
      trespassed: if (s.ended.get(agent).contains(presented)) s.trespassed.union(Set(agent)) else s.trespassed,
      connects: s.connects - 1 }, pod, agent)
  }

  pure def submit(s: State, pod: str, c: str): State = {
    val agent = agentOf(s, c)
    val registered = { ...s, mailbox: s.mailbox.append(c),
      rows: s.rows.set(c, { status: "pending", claimedBy: 0, body: true }) }
    if (isCurrent(s, agent, s.sessions.get((pod, agent)).generation) and isReady(registered, c))
      call(registered, pod, c)
    else registered
  }

  pure def settle(s: State, pod: str, c: str, status: str): State = {
    val waited = s.calls.get((pod, c))
    val row = s.rows.get(c)
    val answered = { ...s, calls: s.calls.set((pod, c), NO_CALL) }
    // 认领已归别的连接时，迟来的结果不作数。
    val settled =
      if (row.status == "claimed" and row.claimedBy == waited.generation)
        { ...write(answered, pod), rows: s.rows.set(c, { ...NO_ROW, status: status }) }
      else answered
    dispatchReady(settled, pod, agentOf(s, c))
  }

  /// 更换或撤销凭证：同时作废当前连接，因此别的副本立即失去认领资格，不必等它自己发现。
  pure def endCredential(s: State, agent: str, credential: int): State = {
    val registration = s.registry.get(agent)
    { ...s,
      registry: s.registry.set(agent, {
        credential: credential,
        issued: if (credential > 0) credential else registration.issued,
        generation: registration.generation + 1 }),
      ended: if (registration.credential == 0) s.ended
             else s.ended.setBy(agent, old => old.union(Set(registration.credential))),
      credentialChanges: s.credentialChanges - 1 }
  }

  /// 从未派发的指令撤回；已派发的只清除正文，保留“可能已执行”的事实。
  pure def revoke(s: State, pod: str, agent: str): State = {
    val ended = endCredential(s, agent, 0)
    val scrubbed = { ...ended,
      rows: s.rows.keys().mapBy(c => {
        val row = s.rows.get(c)
        if (agentOf(s, c) != agent or not(isUnsettled(row))) row
        else if (row.status == "pending") { ...NO_ROW, status: "cancelled" }
        else { ...row, status: "unconfirmed", body: false }
      }),
      everRevoked: s.everRevoked.union(Set(agent)) }
    dropCredential(scrubbed, pod, agent, s.registry.get(agent).credential)
  }

  /// 副本得知某把凭证失效，断开仍在使用它的连接；别的副本要等自己复核。
  pure def dropCredential(s: State, pod: str, agent: str, credential: int): State =
    if (s.sessions.get((pod, agent)).credential == credential) disconnect(s, pod, agent) else s

  /// 副本主动断开它持有的连接；宿主机若正连在这里，随之掉线。
  pure def disconnect(s: State, pod: str, agent: str): State = {
    val host = s.hosts.get(agent)
    val session = s.sessions.get((pod, agent))
    val closed = closeSession(s, pod, agent)
    if (session.generation > 0 and host.pod == pod and host.generation == session.generation)
      { ...closed, hosts: s.hosts.set(agent, { ...host, pod: "" }) }
    else closed
  }

  // ---------------------------------------------------------------- 宿主机

  type Handled = { state: State, reply: str }

  pure def record(s: State, c: str, receipt: str): State =
    { ...s, receipts: s.receipts.set(c, receipt), late: s.late.filter(m => m.cmd != c) }

  pure def handle(s: State, c: str, op: str): Handled =
    if (s.receipts.get(c) == "committed") { state: s, reply: "committed" }
    else if (op == "reconcile") { state: record(s, c, "closed"), reply: "expired" }
    else if (s.receipts.get(c) == "closed") { state: s, reply: "closed" }
    else {
      state: { ...record(s, c, "committed"), executions: s.executions.setBy(c, n => n + 1) },
      reply: "committed",
    }

  // ---------------------------------------------------------------- 动作

  var s: State

  pure def initialState(chosen: Scenario): State = {
    val ids = chosen.commands.keys()
    {
      scenario: chosen,
      registry: chosen.agents.mapBy(_ => { credential: 1, issued: 1, generation: 0 }),
      mailbox: [],
      rows: ids.mapBy(_ => NO_ROW),
      sessions: tuples(PODS, chosen.agents).mapBy(_ => NO_SESSION),
      calls: tuples(PODS, ids).mapBy(_ => NO_CALL),
      late: Set(),
      hosts: chosen.agents.mapBy(_ => { pod: "", generation: 0, credential: 1 }),
      receipts: ids.mapBy(_ => "none"),
      connects: chosen.connects,
      credentialChanges: chosen.credentialChanges,
      crashes: chosen.crashes,
      upgrades: chosen.upgrades,
      superseded: Set(),
      executions: ids.mapBy(_ => 0),
      userCancelled: Set(),
      everRevoked: Set(),
      ended: chosen.agents.mapBy(_ => Set()),
      trespassed: Set(),
      misdirected: Set(),
      intruded: Set(),
    }
  }

  action init = {
    nondet scenario = SCENARIOS.oneOf()
    s' = initialState(scenario)
  }

  /// 客户端连着哪个副本，就从哪个副本提交。同一条指令换副本重发由重放覆盖，不改变状态。
  action Submit = {
    nondet pod = PODS.oneOf()
    nondet c = s.rows.keys().oneOf()
    all {
      mayWrite(s, pod),
      s.registry.get(agentOf(s, c)).credential > 0,
      s.rows.get(c).status == "absent",
      s' = submit(s, pod, c),
    }
  }

  /// 应答丢失后，客户端换到任意副本以同一编号重发：只取回既有结果。
  action Resubmit = {
    nondet pod = PODS.oneOf()
    nondet c = s.rows.keys().oneOf()
    all {
      mayWrite(s, pod),
      s.registry.get(agentOf(s, c)).credential > 0,
      s.rows.get(c).status != "absent",
      s' = s,
    }
  }

  /// 别的账号的客户端碰不到这台 Agent。
  action Intrude = {
    nondet pod = PODS.oneOf()
    nondet c = s.rows.keys().oneOf()
    all { mayWrite(s, pod), s.rows.get(c).status == "absent", s' = s }
  }

  /// 客户端还连着已被取代的副本：提交被拒绝，换到新副本重试即可。
  action SubmitToSuperseded = {
    nondet pod = s.superseded.oneOf()
    nondet c = s.rows.keys().oneOf()
    all { s.rows.get(c).status == "absent", s' = s }
  }

  action Cancel = {
    nondet pod = PODS.oneOf()
    nondet c = s.rows.keys().oneOf()
    all {
      mayWrite(s, pod),
      s.rows.get(c).status == "pending",
      s' = dispatchReady({ ...s,
        rows: s.rows.set(c, { ...NO_ROW, status: "cancelled" }),
        userCancelled: s.userCancelled.union(Set(c)) }, pod, agentOf(s, c)),
    }
  }

  /// 宿主机（重新）连接，可以落到任何副本。它只认最新的连接，旧连接上已收到的请求仍会处理。
  action Connect = {
    nondet agent = s.hosts.keys().oneOf()
    nondet pod = PODS.oneOf()
    all {
      mayWrite(s, pod),
      s.connects > 0,
      s.registry.get(agent).credential > 0,
      s.hosts.get(agent).credential == s.registry.get(agent).credential,
      s' = connect(s, agent, pod),
    }
  }

  /// 有人拿着已作废的凭证来连接，不论是旧的宿主机还是泄露出去的副本：被拒绝，什么都不改变。
  action ConnectWithEnded = {
    nondet agent = s.hosts.keys().oneOf()
    nondet pod = PODS.oneOf()
    nondet presented = s.ended.get(agent).oneOf()
    all { mayWrite(s, pod), s' = s }
  }

  /// 宿主机一侧先断开，副本还不知道。
  action HostLosesConnection = {
    nondet agent = s.hosts.keys().oneOf()
    all {
      s.hosts.get(agent).pod != "",
      s' = { ...s, hosts: s.hosts.setBy(agent, host => { ...host, pod: "" }) },
    }
  }

  /// 副本终于发现一条连接已经断开。
  action PodNoticesClose = {
    nondet pod = PODS.oneOf()
    nondet agent = s.hosts.keys().oneOf()
    val session = s.sessions.get((pod, agent))
    val host = s.hosts.get(agent)
    all {
      session.generation > 0,
      not(host.pod == pod and host.generation == session.generation),
      s' = closeSession(s, pod, agent),
    }
  }

  /// 周期复核：断开凭证已失效、或已被别的副本取代的连接；自己已被更新的版本取代时让出全部连接。
  action Recheck = {
    nondet pod = PODS.oneOf()
    val stale = s.hosts.keys().filter(agent => {
      val generation = s.sessions.get((pod, agent)).generation
      generation > 0 and (not(mayWrite(s, pod)) or not(isCurrent(s, agent, generation)))
    })
    all { stale != Set(), s' = stale.fold(s, (acc, agent) => disconnect(acc, pod, agent)) }
  }

  /// 新版本在某个副本上启动并迁移了控制库；另一个副本从此写不进去，在途的调用却还没有结束。
  action Upgrade = {
    nondet pod = PODS.oneOf()
    all {
      s.upgrades > 0,
      s' = { ...s, superseded: s.superseded.union(Set(pod)), upgrades: s.upgrades - 1 },
    }
  }

  /// 副本进程崩溃：没有人善后，账本原样留下。被取代的副本崩溃后不会再启动，与断开全部连接相同，不另建模。
  action PodCrash = {
    nondet pod = PODS.oneOf()
    val left = s.mailbox.foldl(s, (acc, c) => abandon(acc, pod, c))
    all {
      mayWrite(s, pod),
      s.crashes > 0,
      s.hosts.keys().exists(agent => s.sessions.get((pod, agent)).generation > 0),
      s' = { ...left,
        sessions: s.sessions.keys().mapBy(at => if (at._1 == pod) NO_SESSION else s.sessions.get(at)),
        hosts: s.hosts.keys().mapBy(agent => {
          val host = s.hosts.get(agent)
          if (host.pod == pod) { ...host, pod: "" } else host
        }),
        crashes: s.crashes - 1 },
    }
  }

  /// 宿主机进程重启：发给旧进程的请求不会再到达。
  action HostCrash = {
    nondet agent = s.hosts.keys().oneOf()
    all {
      s.crashes > 0,
      s' = { ...s,
        hosts: s.hosts.setBy(agent, host => { ...host, pod: "" }),
        late: s.late.filter(m => agentOf(s, m.cmd) != agent),
        calls: s.calls.keys().mapBy(at => {
          val waited = s.calls.get(at)
          if (agentOf(s, at._2) == agent and waited.op != "none" and waited.reply == "")
            { ...waited, reply: "lost" }
          else waited
        }),
        crashes: s.crashes - 1 },
    }
  }

  /// 应答只回到请求来自的连接；宿主机已不在这条连接上时，应答丢失。
  action HostHandles = {
    nondet pod = PODS.oneOf()
    nondet c = s.rows.keys().oneOf()
    val waited = s.calls.get((pod, c))
    val host = s.hosts.get(agentOf(s, c))
    val done = handle(s, c, waited.op)
    all {
      waited.op != "none",
      waited.reply == "",
      s' = { ...done.state, calls: done.state.calls.set((pod, c), { ...waited,
        reply: if (host.pod == pod and host.generation == waited.generation) done.reply else "lost" }) },
    }
  }

  action HostHandlesLate = {
    nondet m = s.late.oneOf()
    val done = handle(s, m.cmd, m.op)
    s' = { ...done.state, late: done.state.late.exclude(Set(m)) }
  }

  action GatewayReceives = {
    nondet pod = PODS.oneOf()
    nondet c = s.rows.keys().oneOf()
    val waited = s.calls.get((pod, c))
    all {
      Set("committed", "expired", "closed").contains(waited.reply),
      s' = if (not(mayWrite(s, pod))) { ...s, calls: s.calls.set((pod, c), NO_CALL) }
           else if (waited.reply != "closed") settle(s, pod, c, waited.reply)
           // 对账之前先续租；认领已归别人时放弃。
           else if (s.rows.get(c).status == "claimed" and s.rows.get(c).claimedBy == waited.generation)
             { ...s, calls: s.calls.set((pod, c), { ...waited, op: "reconcile", reply: "" }) }
           else dispatchReady({ ...s, calls: s.calls.set((pod, c), NO_CALL) }, pod, agentOf(s, c)),
    }
  }

  /// 任一客户端经任一副本解绑 Agent。
  action Revoke = {
    nondet pod = PODS.oneOf()
    nondet agent = s.hosts.keys().oneOf()
    all {
      mayWrite(s, pod),
      s.credentialChanges > 0,
      s.registry.get(agent).credential > 0,
      s' = revoke(s, pod, agent),
    }
  }

  /// 所有者重新配对，宿主机换用新密钥。吊销后或直接取代旧密钥都可以。
  action Pair = {
    nondet pod = PODS.oneOf()
    nondet agent = s.hosts.keys().oneOf()
    val renewed = s.registry.get(agent).issued + 1
    val paired = endCredential(s, agent, renewed)
    all {
      mayWrite(s, pod),
      s.credentialChanges > 0,
      s.hosts.get(agent).pod == "",
      s' = dropCredential({ ...paired,
        hosts: s.hosts.setBy(agent, host => { ...host, credential: renewed }) },
        pod, agent, s.registry.get(agent).credential),
    }
  }

  action step = any {
    Submit, Cancel, Connect, HostLosesConnection, PodNoticesClose, Recheck, PodCrash, HostCrash, Upgrade,
    HostHandles, HostHandlesLate, GatewayReceives, Revoke, Pair,
  }

  action progress = any { Submit, Resubmit, HostHandles, GatewayReceives, Connect, ConnectWithEnded, Intrude, SubmitToSuperseded }

  /// 随机重放用：故障只占一部分，否则序列走不深。
  action walk = any { step, step, progress, progress, progress }

  // ---------------------------------------------------------------- 性质

  /// 无论经哪个副本、重发几次、Agent 迁移几次，一条指令最多执行一次。
  invariant executesAtMostOnce = s.executions.keys().forall(c => s.executions.get(c) <= 1)

  /// 账本的终态与宿主机的事实一致，而且一直一致。
  invariant settledOutcomeIsTrue = s.rows.keys().forall(c => and {
    s.rows.get(c).status == "committed" implies s.receipts.get(c) == "committed",
    Set("expired", "cancelled").contains(s.rows.get(c).status) implies s.receipts.get(c) != "committed",
  })

  /// 被取代的连接、已失效的凭证，从那一刻起不再领到任何指令，不论它在哪个副本上。
  invariant onlyCurrentConnectionClaims = s.misdirected == Set()

  /// 凭证一旦作废就不会再有效；此后没有人能凭它连上来，凭它建立的连接也都不再是当前连接。
  invariant endedCredentialIsShutOut = s.registry.keys().forall(agent => and {
    not(s.ended.get(agent).contains(s.registry.get(agent).credential)),
    not(s.trespassed.contains(agent)),
    PODS.forall(pod => {
      val session = s.sessions.get((pod, agent))
      isCurrent(s, agent, session.generation) implies not(s.ended.get(agent).contains(session.credential))
    }),
  })

  /// 宿主机认定的连接就是控制面认定的连接，而且那个副本确实在为它服务；凭证更换除外。
  invariant liveConnectionIsServed = s.hosts.keys().forall(agent => {
    val host = s.hosts.get(agent)
    (host.pod != "" and host.credential == s.registry.get(agent).credential) implies and {
      isCurrent(s, agent, host.generation),
      s.sessions.get((host.pod, agent)).generation == host.generation,
    }
  })

  /// 吊销一台 Agent 只影响它自己：别的指令只会因为用户撤回而取消。
  invariant revocationIsContained = s.rows.keys().forall(c =>
    s.rows.get(c).status == "cancelled" implies
      s.userCancelled.contains(c) or s.everRevoked.contains(agentOf(s, c)))

  /// 控制库迁移之后，旧版本的副本不再写入任何内容。
  invariant supersededNeverWrites = s.intruded == Set()

  /// 同一条指令任一时刻只归一条连接：别的副本上可能还有它的旧调用，但已不能结算。
  invariant claimIsExclusive = s.rows.keys().forall(c =>
    PODS.filter(pod => and {
      s.calls.get((pod, c)).op != "none",
      s.rows.get(c).status == "claimed",
      s.calls.get((pod, c)).generation == s.rows.get(c).claimedBy,
    }).size() <= 1)

  // ---------------------------------------------------------------- 活性性质（TLC）

  /// 只要宿主机处理请求、网关接收应答、断链感知与周期复核保持弱公平，在途调用最终必全部清空，不会永久卡死。
  temporal inFlightEventuallyClears =
    (HostHandles.weakFair(s) and GatewayReceives.weakFair(s) and
      PodNoticesClose.weakFair(s) and Recheck.weakFair(s)) implies
      (s.calls.keys().exists(at => s.calls.get(at).op != "none") leadsTo
        s.calls.keys().forall(at => s.calls.get(at).op == "none"))
}

module network {
  // ---------------------------------------------------------------- 场景

  pure val NAMED = Map(
    // 一台 Agent 在两个副本间来回迁移，两个客户端各在一个副本上操作
    "roaming" -> {
      commands: Map(
        "submit1" -> { agent: "a1", waitsFor: Set() },
        "stop1" -> { agent: "a1", waitsFor: Set("submit1") }
      ),
      agents: Set("a1"), connects: 4, credentialChanges: 0, crashes: 1, upgrades: 0,
    },
    // 从一个副本吊销，连接却在另一个副本上；随后重新配对
    "revoked" -> {
      commands: Map(
        "submit1" -> { agent: "a1", waitsFor: Set("submit3") },
        "submit3" -> { agent: "a1", waitsFor: Set("submit1") }
      ),
      agents: Set("a1"), connects: 3, credentialChanges: 2, crashes: 0, upgrades: 0,
    },
    // 吊销或迁移一台 Agent，不影响另一台
    "neighbours" -> {
      commands: Map(
        "submit1" -> { agent: "a1", waitsFor: Set() },
        "submit2" -> { agent: "a2", waitsFor: Set() }
      ),
      agents: Set("a1", "a2"), connects: 3, credentialChanges: 1, crashes: 0, upgrades: 0,
    },
    // 滚动升级：一个副本先换成新版本并迁移控制库，另一个还没退出
    "upgrade" -> {
      commands: Map(
        "submit1" -> { agent: "a1", waitsFor: Set() },
        "stop1" -> { agent: "a1", waitsFor: Set("submit1") }
      ),
      agents: Set("a1"), connects: 3, credentialChanges: 0, crashes: 0, upgrades: 1,
    },
    // 以上全部混在一起；状态太多，只用于随机模拟和重放
    "busy" -> {
      commands: Map(
        "submit1" -> { agent: "a1", waitsFor: Set("submit3") },
        "stop1" -> { agent: "a1", waitsFor: Set("submit1") },
        "submit2" -> { agent: "a2", waitsFor: Set() },
        "stop2" -> { agent: "a2", waitsFor: Set("submit2") },
        "submit3" -> { agent: "a1", waitsFor: Set("submit1") }
      ),
      agents: Set("a1", "a2"), connects: 12, credentialChanges: 4, crashes: 3, upgrades: 1,
    }
  )

  import networkProtocol(PODS = Set("p1", "p2"), SCENARIOS = NAMED.keys().map(name => NAMED.get(name))).*

  /// 穷举检查用：除 busy 外的全部场景。
  action initExhaustive = {
    nondet scenario = NAMED.keys().exclude(Set("busy")).map(name => NAMED.get(name)).oneOf()
    s' = initialState(scenario)
  }

  /// 活性检查用（TLC 时序检验开销远高于安全性，聚焦跨副本迁移 + 崩溃 + 升级单场景）。
  action initLiveness = s' = initialState({
    commands: Map(
      "submit1" -> { agent: "a1", waitsFor: Set() },
      "stop1" -> { agent: "a1", waitsFor: Set("submit1") }
    ),
    agents: Set("a1"), connects: 2, credentialChanges: 1, crashes: 1, upgrades: 1,
  })
}
