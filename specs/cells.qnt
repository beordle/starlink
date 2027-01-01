// -*- mode: Bluespec; -*-
/// 信箱归属与 Cell 切换（规范 §6.4）：多个客户端提交和撤回，信箱在两个 Cell 之间易主。
///
/// 这部分代码尚未实现，因此模型只检查规范本身，没有重放测试。实现时应先让代码通过对本模型的重放。
///
/// 无损切换后两个 Cell 用的是同一份数据，旧 Cell 因代次过期无法再写。有损切换时，新 Cell 用的是一份落后的
/// 副本，而旧 Cell 可能还活着：它能继续受理、撤回，也能继续派发给还没见过新代次的宿主机。
///
/// 只保留“提交”一种指令，互不排队；定序、停止与超时见 mailbox.qnt。未建模：指令超出时限、切换回原 Cell。
module cellsProtocol {
  // ---------------------------------------------------------------- 参数与类型

  /// 每条指令归属哪个客户端。证明对任意指令与客户端集合成立，穷举只用文件末尾那一组。
  const COMMANDS: str -> str
  pure val CLIENTS: Set[str] = COMMANDS.keys().map(c => COMMANDS.get(c))

  /// status: "absent" | "pending" | "unconfirmed"（可能已派发）| "committed" | "cancelled"
  type Row = {
    status: str,
    // 可能已在别处派发或撤回过，宿主机收到后先交给用户确认。
    reconfirm: bool,
  }

  /// 一个 Cell 能看到的信箱。epoch 为 0 表示它还没有接管过。
  type Mailbox = { epoch: int, writable: bool, rows: str -> Row }

  /// 客户端本地副本。status: "none" | "sent"（没等到答复）| "accepted" | "done"
  /// epoch: 首次发出时所见的信箱代次，核对过之后更新。
  type Copy = { status: str, epoch: int }

  type Client = { cell: str, seen: int, copies: str -> Copy }

  type Request = { cell: str, epoch: int, cmd: str, reconfirm: bool }

  type State = {
    owner: str,
    cells: str -> Mailbox,
    // 跨地域异步副本，落后于 a。
    replica: str -> Row,
    clients: str -> Client,
    // 宿主机
    hostCell: str,
    hostEpoch: int,
    requests: Set[Request],
    receipts: Set[str],
    held: Set[str],
    // 只用于陈述性质的历史
    runs: str -> int,
    confirmed: Set[str],
    // 已答复用户“撤回成功”的指令。
    withdrawn: Set[str],
  }

  pure val ABSENT: Row = { status: "absent", reconfirm: false }

  // ---------------------------------------------------------------- 规则

  pure def isUnsettled(row: Row): bool = Set("pending", "unconfirmed").contains(row.status)
  pure def rowOf(s: State, cell: str, c: str): Row = s.cells.get(cell).rows.get(c)

  pure def setRow(s: State, cell: str, c: str, row: Row): State =
    { ...s, cells: s.cells.setBy(cell, mailbox => { ...mailbox, rows: mailbox.rows.set(c, row) }) }

  pure def setCopy(s: State, client: str, c: str, copy: Copy): State =
    { ...s, clients: s.clients.setBy(client, it => { ...it, copies: it.copies.set(c, copy) }) }

  /// 只有从未派发过的指令才能直接撤回。带待确认标记的行，可能早已在别的 Cell 派发，不能算“从未派发”。
  pure def canWithdraw(row: Row): bool = row.status == "pending" and not(row.reconfirm)

  // ---------------------------------------------------------------- 动作：客户端

  var s: State

  action init = {
    val empty = COMMANDS.keys().mapBy(_ => ABSENT)
    s' = {
      owner: "a",
      cells: Map(
        "a" -> { epoch: 1, writable: true, rows: empty },
        "b" -> { epoch: 0, writable: false, rows: empty }
      ),
      replica: empty,
      clients: CLIENTS.mapBy(_ => { cell: "", seen: 0, copies: COMMANDS.keys().mapBy(_ => { status: "none", epoch: 0 }) }),
      hostCell: "",
      hostEpoch: 0,
      requests: Set(),
      receipts: Set(),
      held: Set(),
      runs: COMMANDS.keys().mapBy(_ => 0),
      confirmed: Set(),
      withdrawn: Set(),
    }
  }

  action initExhaustive = init

  /// 旧地域的路由会被撤下，但总有晚知道的边缘节点。客户端见过更大的代次后，不再接受更小的。
  action ClientConnects = {
    nondet client = CLIENTS.oneOf()
    nondet cell = s.cells.keys().oneOf()
    val epoch = s.cells.get(cell).epoch
    all {
      epoch > 0 and epoch >= s.clients.get(client).seen,
      s.clients.get(client).cell != cell,
      s' = { ...s, clients: s.clients.setBy(client, it => { ...it, cell: cell, seen: epoch }) },
    }
  }

  action ClientDisconnects = {
    nondet client = CLIENTS.oneOf()
    all {
      s.clients.get(client).cell != "",
      s' = { ...s, clients: s.clients.setBy(client, it => { ...it, cell: "" }) },
    }
  }

  /// 首次提交，或没等到答复时在同一代次内以同一 ID 重发。
  action Submit = {
    nondet c = COMMANDS.keys().oneOf()
    nondet answered = Set(true, false).oneOf()
    val client = s.clients.get(COMMANDS.get(c))
    val copy = client.copies.get(c)
    all {
      client.cell != "",
      s.cells.get(client.cell).writable,
      copy.status == "none" or (copy.status == "sent" and copy.epoch == client.seen),
      val stored = if (rowOf(s, client.cell, c).status == "absent")
                     setRow(s, client.cell, c, { ...ABSENT, status: "pending" }) else s
      s' = setCopy(stored, COMMANDS.get(c), c,
        { status: if (answered) "accepted" else "sent", epoch: client.seen }),
    }
  }

  /// 本地副本的代次小于已见过的最大值：先按原 ID 查询，查无记录才补投，并要求用户确认。
  /// 没等到答复的也一样：旧 Cell 可能受理过它，另一台设备还可能已在那里撤回。
  action Reconcile = {
    nondet c = COMMANDS.keys().oneOf()
    val client = s.clients.get(COMMANDS.get(c))
    val copy = client.copies.get(c)
    all {
      client.cell != "",
      s.cells.get(client.cell).writable,
      Set("sent", "accepted").contains(copy.status) and copy.epoch < client.seen,
      val stored = if (rowOf(s, client.cell, c).status == "absent")
                     setRow(s, client.cell, c, { status: "pending", reconfirm: true }) else s
      s' = setCopy(stored, COMMANDS.get(c), c, { status: "accepted", epoch: client.seen }),
    }
  }

  /// 指令进入终态，本地副本才能删除。
  action LearnOutcome = {
    nondet c = COMMANDS.keys().oneOf()
    val client = s.clients.get(COMMANDS.get(c))
    all {
      client.cell != "",
      client.copies.get(c).status == "accepted",
      client.copies.get(c).epoch == client.seen,
      Set("committed", "cancelled").contains(rowOf(s, client.cell, c).status),
      s' = setCopy(s, COMMANDS.get(c), c, { status: "done", epoch: client.seen }),
    }
  }

  /// 任何一台设备都可以撤回列表里的指令。
  action Withdraw = {
    nondet client = CLIENTS.oneOf()
    nondet c = COMMANDS.keys().oneOf()
    val cell = s.clients.get(client).cell
    all {
      cell != "",
      s.cells.get(cell).writable,
      canWithdraw(rowOf(s, cell, c)),
      s' = { ...setRow(s, cell, c, { ...ABSENT, status: "cancelled" }), withdrawn: s.withdrawn.union(Set(c)) },
    }
  }

  // ---------------------------------------------------------------- 动作：派发与宿主机

  /// 宿主机记住见过的最大代次，拒绝更小代次的连接。
  action HostConnects = {
    nondet cell = s.cells.keys().oneOf()
    val epoch = s.cells.get(cell).epoch
    all {
      epoch > 0 and epoch >= s.hostEpoch,
      s.cells.get(cell).writable,
      s.hostCell != cell,
      s' = { ...s, hostCell: cell, hostEpoch: epoch },
    }
  }

  action Dispatch = {
    nondet cell = s.cells.keys().oneOf()
    nondet c = COMMANDS.keys().oneOf()
    val mailbox = s.cells.get(cell)
    val row = rowOf(s, cell, c)
    val request = { cell: cell, epoch: mailbox.epoch, cmd: c, reconfirm: row.reconfirm }
    all {
      s.hostCell == cell,
      mailbox.writable,
      isUnsettled(row),
      not(s.requests.contains(request)),
      s' = { ...setRow(s, cell, c, { ...row, status: "unconfirmed" }), requests: s.requests.union(Set(request)) },
    }
  }

  /// 请求可能晚到。已有回执的不再执行；代次更小的直接丢弃。应答可能丢失，旧 Cell 也可能已无权记录结果。
  action HostHandles = {
    nondet m = s.requests.oneOf()
    nondet answered = Set(true, false).oneOf()
    val taken = { ...s, requests: s.requests.exclude(Set(m)) }
    val isNew = not(s.receipts.contains(m.cmd))
    val done =
      if (m.epoch < s.hostEpoch) taken
      else { ...taken,
        receipts: s.receipts.union(Set(m.cmd)),
        held: if (isNew and m.reconfirm) s.held.union(Set(m.cmd)) else s.held,
        runs: if (isNew and not(m.reconfirm)) s.runs.setBy(m.cmd, n => n + 1) else s.runs }
    s' = if (answered and m.epoch >= s.hostEpoch and s.cells.get(m.cell).writable
             and isUnsettled(rowOf(s, m.cell, m.cmd)))
           setRow(done, m.cell, m.cmd, { ...ABSENT, status: "committed" })
         else done
  }

  action UserConfirms = {
    nondet c = s.held.oneOf()
    s' = { ...s,
      held: s.held.exclude(Set(c)),
      confirmed: s.confirmed.union(Set(c)),
      runs: s.runs.setBy(c, n => n + 1) }
  }

  // ---------------------------------------------------------------- 动作：切换

  action Replicate = all {
    s.owner == "a",
    s.replica != s.cells.get("a").rows,
    s' = { ...s, replica: s.cells.get("a").rows },
  }

  pure def takeOver(s: State, rows: str -> Row): State =
    { ...s, owner: "b", cells: s.cells.set("b", { epoch: 2, writable: true, rows: rows }) }

  /// 计划内迁移，或同地域故障：新 Cell 接着用同一份数据，旧 Cell 从此写不进去。
  action LosslessSwitch = all {
    s.owner == "a",
    val fenced = { ...s, cells: s.cells.setBy("a", mailbox => { ...mailbox, writable: false }) }
    s' = takeOver(fenced, s.cells.get("a").rows),
  }

  /// 整个地域不可用：用落后的副本接管，未完成的一律待确认。旧 Cell 可能还在运行。
  action LossySwitch = all {
    s.owner == "a",
    s' = takeOver(s, s.replica.keys().mapBy(c => {
      val row = s.replica.get(c)
      if (isUnsettled(row)) { ...row, reconfirm: true } else row
    })),
  }

  /// 旧地域恢复后只读加入，把新信箱里没有的未完成指令补进来。
  action ImportOldMailbox = {
    val old = s.cells.get("a")
    val merged = old.rows.keys().mapBy(c =>
      if (rowOf(s, "b", c).status == "absent" and isUnsettled(old.rows.get(c)))
        { status: "pending", reconfirm: true }
      else rowOf(s, "b", c))
    all {
      s.owner == "b",
      old.writable,
      s' = { ...s, cells: s.cells
        .set("a", { ...old, writable: false })
        .setBy("b", mailbox => { ...mailbox, rows: merged }) },
    }
  }

  action step = any {
    ClientConnects, ClientDisconnects, Submit, Reconcile, LearnOutcome, Withdraw,
    HostConnects, Dispatch, HostHandles, UserConfirms,
    Replicate, LosslessSwitch, LossySwitch, ImportOldMailbox,
  }

  action walk = step

  // ---------------------------------------------------------------- 性质

  /// 双 Cell 同时存活、重复派发、补投与导入，都不会让任务执行两次。
  invariant runsAtMostOnce = COMMANDS.keys().forall(c => s.runs.get(c) <= 1)

  /// 答复过“撤回成功”的指令不会自己执行；从别处恢复出来的，要用户再次确认。
  invariant withdrawnStaysWithdrawn = s.withdrawn.forall(c => s.runs.get(c) > 0 implies s.confirmed.contains(c))

  /// 答复过“已受理”的指令不会丢：现任信箱里有它，或者客户端的本地副本足以发现需要核对。
  invariant acceptedIsNotLost = COMMANDS.keys().forall(c => {
    val copy = s.clients.get(COMMANDS.get(c)).copies.get(c)
    copy.status == "accepted" implies or {
      rowOf(s, s.owner, c).status != "absent",
      copy.epoch < s.cells.get(s.owner).epoch,
    }
  })

  /// 现任信箱的终态与宿主机的事实一致。
  invariant settledOutcomeIsTrue = COMMANDS.keys().forall(c => and {
    rowOf(s, s.owner, c).status == "committed" implies s.receipts.contains(c),
    // 撤回之后才被旧 Cell 恢复出来的，只会停在待确认。
    rowOf(s, s.owner, c).status == "cancelled" implies s.runs.get(c) == 0 or s.confirmed.contains(c),
  })

  // ---------------------------------------------------------------- 活性性质（TLC）

  /// 切流到新 Cell 后旧 Cell 终将只读封口，且所有进入待确认集合的指令在用户确认下终将清零。
  temporal switchAndHeldEventuallySettle =
    (ImportOldMailbox.weakFair(s) and UserConfirms.weakFair(s)) implies and {
      (s.owner == "b" and s.cells.get("a").writable) leadsTo not(s.cells.get("a").writable),
      (s.held != Set()) leadsTo (s.held == Set()),
    }
}

module cells {
  import cellsProtocol(COMMANDS = Map("c1" -> "phone", "c2" -> "web")).*
}

/// 活性检查专用单指令实例：保留完整的无损/有损切换与旧信箱封口、待确认指令清零路径，状态空间小、TLC 活性数秒收敛。
module cellsLiveness {
  import cellsProtocol(COMMANDS = Map("c1" -> "phone")).*
}
