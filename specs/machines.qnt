// -*- mode: Bluespec; -*-
/// 大脑操作机器的准入规则（规范 §6.7 第 3 点）。
///
/// 网关决定“哪台 Agent 可以用这台机器、当前是第几代大脑”，机器据此放行。两者之间只传状态：
/// 网关把当前绑定与代次整份发给机器，丢了或重启了就再发一次；大脑则持票据自证是哪一代。
///
/// 只建模一台机器与一台 Agent：不同 Agent 的执行进程互不相干。票据的有效期不以时间表示，任何时刻都可能过期。
/// 直连与中转共用这些规则，因此不区分路径。
/// 未建模：工作目录是否独占（一次事务内的检查）、票据签名、字节转发。
module machinesProtocol {
  /// 证明对任何取值成立；重放与穷举的规模见文件末尾。
  const MAX_BINDINGS: int
  const MAX_EPOCHS: int

  // ---------------------------------------------------------------- 类型

  type Ticket = { binding: int, epoch: int }

  /// 为一代大脑启动的执行进程。binding 为 0 表示没有。
  type Process = { binding: int, epoch: int, connections: int }

  type Machine = {
    // 网关最近一次告知的绑定，0 表示没有或尚未告知。
    allowed: int,
    // 见过的最大代次，更小的一律拒绝。
    floor: int,
    process: Process,
  }

  type State = {
    maxBindings: int,
    maxEpochs: int,
    // 网关一侧：当前绑定（0 表示没有）、已用过的绑定编号、当前代次。
    binding: int,
    bindings: int,
    epoch: int,
    tickets: Set[Ticket],
    machine: Machine,
    // 只用于陈述性质的历史：机器放行过的最大代次。
    newestAdmitted: int,
  }

  pure val NO_PROCESS: Process = { binding: 0, epoch: 0, connections: 0 }
  pure val FRESH_MACHINE: Machine = { allowed: 0, floor: 0, process: NO_PROCESS }
  pure val MAX_CONNECTIONS = 2

  // ---------------------------------------------------------------- 机器的规则

  pure def max(a: int, b: int): int = if (a > b) a else b

  /// 执行进程不再属于当前绑定或当前代次时结束它，连接随之断开。
  pure def endStale(m: Machine): Machine =
    if (m.process.binding != m.allowed or m.process.epoch < m.floor) { ...m, process: NO_PROCESS } else m

  /// 收到网关的完整状态。
  pure def applyState(m: Machine, binding: int, epoch: int): Machine =
    endStale({ ...m, allowed: binding, floor: if (binding == 0) 0 else max(m.floor, epoch) })

  pure def admits(m: Machine, t: Ticket): bool = m.allowed > 0 and t.binding == m.allowed and t.epoch >= m.floor

  /// 放行：先结束旧一代的执行进程，再接入。
  pure def admit(m: Machine, t: Ticket): Machine = {
    val fenced = endStale({ ...m, floor: t.epoch })
    val connections = fenced.process.connections
    { ...fenced, process: {
      binding: t.binding,
      epoch: t.epoch,
      connections: if (connections < MAX_CONNECTIONS) connections + 1 else connections,
    } }
  }

  // ---------------------------------------------------------------- 动作

  var s: State

  pure def initialState(maxBindings: int, maxEpochs: int): State = {
    maxBindings: maxBindings,
    maxEpochs: maxEpochs,
    binding: 0,
    bindings: 0,
    epoch: 1,
    tickets: Set(),
    machine: FRESH_MACHINE,
    newestAdmitted: 0,
  }

  action init = s' = initialState(MAX_BINDINGS, MAX_EPOCHS)

  /// 绑定，或换一个工作目录：旧绑定同时作废。
  action Bind = all {
    s.bindings < s.maxBindings,
    s' = { ...s, bindings: s.bindings + 1, binding: s.bindings + 1 },
  }

  action Unbind = all {
    s.binding > 0,
    s' = { ...s, binding: 0 },
  }

  /// 大脑换了进程。旧大脑可能仍在运行，但它的 Control 连接已不是当前连接，领不到新票据。
  action StartBrain = all {
    s.epoch < s.maxEpochs,
    s' = { ...s, epoch: s.epoch + 1 },
  }

  action IssueTicket = all {
    s.binding > 0,
    s' = { ...s, tickets: s.tickets.union(Set({ binding: s.binding, epoch: s.epoch })) },
  }

  action ExpireTickets = all {
    s.tickets != Set(),
    s' = { ...s, tickets: Set() },
  }

  /// 任何持有未过期票据的大脑，包括失联的旧大脑，都可能来连接；同一张票可以用多次。
  action Connect = {
    nondet ticket = s.tickets.oneOf()
    all {
      s.tickets != Set(),
      s' = if (admits(s.machine, ticket))
        { ...s,
          machine: admit(s.machine, ticket),
          newestAdmitted: max(s.newestAdmitted, ticket.epoch) }
        else s,
    }
  }

  action LoseConnection = all {
    s.machine.process.connections > 0,
    s' = { ...s, machine: { ...s.machine, process: { ...s.machine.process, connections: s.machine.process.connections - 1 } } },
  }

  /// 大脑很久没有回来。
  action EndAbandoned = all {
    s.machine.process.binding > 0,
    s.machine.process.connections == 0,
    s' = { ...s, machine: { ...s.machine, process: NO_PROCESS } },
  }

  /// 机器连上网关，或网关发现状态有变化。机器离线时不会发生。
  action SyncMachine = s' = { ...s, machine: applyState(s.machine, s.binding, s.epoch) }

  action RestartMachine = s' = { ...s, machine: FRESH_MACHINE }

  action step = any {
    Bind, Unbind, StartBrain, IssueTicket, ExpireTickets, Connect, LoseConnection, EndAbandoned,
    SyncMachine, RestartMachine,
  }

  action progress = any { IssueTicket, Connect, SyncMachine }

  /// 随机重放用：让“没有连接时结束执行进程”也常被走到。
  action walk = any { step, progress, progress, LoseConnection, EndAbandoned }

  // ---------------------------------------------------------------- 性质

  /// 新一代大脑一旦接入，旧的就再也不能操作机器，机器重启之后也一样。
  invariant olderBrainNeverReturns =
    s.machine.process.binding > 0 implies s.machine.process.epoch >= s.newestAdmitted

  /// 机器得知绑定变化之后，不再有属于旧绑定的执行进程。
  invariant processMatchesKnownBinding =
    s.machine.process.binding > 0 implies s.machine.process.binding == s.machine.allowed

  /// 机器从不放行网关没有告知过的绑定，因此未与网关对齐时谁也进不来。
  invariant connectionsNeedProcess =
    s.machine.process.connections > 0 implies s.machine.process.binding > 0

  invariant floorCoversProcess = s.machine.process.epoch <= s.machine.floor

  // ---------------------------------------------------------------- 活性性质（TLC）

  /// 只要机器最终与网关同步，一旦网关持续处于未绑定状态，机器上的执行进程最终必被清理。
  temporal unbindEventuallyClearsProcess =
    SyncMachine.weakFair(s) implies
      (always(s.binding == 0) implies eventually(s.machine.process.binding == 0))
}

module machines {
  import machinesProtocol(MAX_BINDINGS = 5, MAX_EPOCHS = 6).*

  action initExhaustive = s' = initialState(3, 4)
}
