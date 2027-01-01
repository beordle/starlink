// -*- mode: Bluespec; -*-
/// 解绑满期限后怎样删除一台云端 Agent 的数据（规范 §6.7 第 7 点）。
///
/// 删除不可恢复，所以只认“用户解绑的时间”，它与“凭证失效”（revoked）分开记：后者也可能由升级或运维造成。
/// 删除分三步，每步都可以重做：元数据服务永久结束会话，删除对象，编排方记下已完成。
/// 失联节点上的大脑可能一直活着，随时上传或提交。
///
/// 没有重放测试；真实的各步与失败重试见 test/brain-data.test.ts。
module deletionProtocol {
  /// 对象编号可能的取值，以及最多出几次故障。证明对任何取值成立，穷举只用文件末尾那一组。
  const OBJECTS: Set[int]
  const FAULTS: int

  type State = {
    // 网关
    revoked: bool,
    unbound: bool,
    expired: bool,
    // 编排方：最近一次从网关读到的
    known: { revoked: bool, due: bool },
    recorded: bool,
    // 大脑："none" | "live" | "stray"（编排方已认定失联，其实还在运行）
    brain: str,
    // 元数据服务：会话已永久结束，以及当前版本由哪些对象组成
    ended: bool,
    committed: Set[int],
    objects: Set[int],
    // 只用于陈述性质：用户确实解绑过，而且满了期限
    consented: bool,
    faults: int,
  }

  var s: State

  action init = s' = {
    revoked: false, unbound: false, expired: false,
    known: { revoked: false, due: false }, recorded: false,
    brain: "none", ended: false, committed: Set(), objects: Set(), consented: false, faults: FAULTS,
  }
  action initExhaustive = init

  action UserUnbinds = s' = { ...s, revoked: true, unbound: true }

  /// 升级或运维把凭证全部作废，用户并没有要求删除。
  action RevokedByOperator = all {
    s.faults > 0,
    s' = { ...s, revoked: true, faults: s.faults - 1 },
  }

  /// 网关从解绑之前的备份恢复。
  action GatewayRestored = all {
    s.faults > 0,
    s' = { ...s, revoked: false, unbound: false, expired: false, faults: s.faults - 1 },
  }

  action RetentionPasses = all {
    s.unbound,
    s' = { ...s, expired: true, consented: true },
  }

  action ReadGateway =
    s' = { ...s, known: { revoked: s.revoked, due: s.revoked and s.unbound and s.expired } }

  /// 启动须由网关授权，而且能打开会话。
  action BrainStarts = all {
    s.brain == "none", not(s.known.revoked), not(s.revoked), not(s.ended),
    s' = { ...s, brain: "live" },
  }

  action BrainStops = all { s.brain != "none", s' = { ...s, brain: "none" } }

  action NodeLost = all {
    s.faults > 0, s.brain == "live",
    s' = { ...s, brain: "stray", faults: s.faults - 1 },
  }

  action Upload = {
    nondet o = OBJECTS.oneOf()
    all { s.brain != "none", s' = { ...s, objects: s.objects.union(Set(o)) } }
  }

  action Commit = {
    nondet o = OBJECTS.oneOf()
    all {
      s.brain != "none", s.objects.contains(o), not(s.ended),
      s' = { ...s, committed: s.committed.union(Set(o)) },
    }
  }

  /// 编排方只在读到到期、并且自己没有未结束的启动时才动手。
  action EndSession = all {
    s.known.due, s.brain != "live", not(s.recorded),
    s' = { ...s, ended: true, committed: Set() },
  }

  /// 每次重试都从结束会话开始，所以走到这一步时会话必已结束。一次删一个，随时可能中断。
  action DeleteObject = {
    nondet o = OBJECTS.oneOf()
    all { s.ended, not(s.recorded), s' = { ...s, objects: s.objects.exclude(Set(o)) } }
  }

  action Record = all { s.ended, s.objects == Set(), s' = { ...s, recorded: true } }

  action step = any {
    UserUnbinds, RevokedByOperator, GatewayRestored, RetentionPasses, ReadGateway, BrainStarts, BrainStops,
    NodeLost, Upload, Commit, EndSession, DeleteObject, Record,
  }

  action progress = any {
    UserUnbinds, RetentionPasses, ReadGateway, BrainStarts, Upload, Commit, EndSession, DeleteObject, Record,
  }

  action walk = any { step, progress, progress }

  // ---------------------------------------------------------------- 性质

  /// 用户没有解绑，或没满期限，数据一定还在。
  invariant deletedOnlyWithConsent = s.ended implies s.consented

  /// 会话还能打开时，它的版本引用的对象一个都不少。
  invariant openSessionIsWhole = not(s.ended) implies s.committed.subseteq(s.objects)

  /// 结束的会话不会再有新版本，所以对象删掉之后没有东西引用它们。
  invariant endedStaysEnded = s.ended implies s.committed == Set()

  // ---------------------------------------------------------------- 活性性质（TLC）

  /// 会话一旦永久结束，只要失联大脑最终停止且删除/归档持续推进，删除流程必将收敛到已记录完成。
  temporal endedEventuallyRecords =
    (BrainStops.weakFair(s) and DeleteObject.weakFair(s) and Record.weakFair(s)) implies
      (s.ended leadsTo s.recorded)
}

module deletion {
  import deletionProtocol(OBJECTS = Set(1, 2), FAULTS = 3).*
}
