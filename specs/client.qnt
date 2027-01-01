// -*- mode: Bluespec; -*-
/// 客户端本地发件箱与审批冻结协议（规范 §7.4、B4、B11）。
///
/// 建模客户端本地 SQLite（`local_pending_commands` 与 `local_approval_commands`）、App 重启、
/// 断线丢答复、迟到请求与宿主机审批卡换代之间的交互：
/// - `t1`（`turn.submit`）与 `s1`（针对 `t1` 的 `turn.interrupt`）走本地发件箱；
/// - `a1`（`interaction.resolve`）不入发件箱，首次送达前落盘冻结，重试前必查网关结果，
///   且不得越过仍在本机的前序、也不得把旧代次的审批提交到换代后的新卡。
///
/// 每个会触发发件箱重算的动作结束时都执行 `pump`，与真实 `outbox.ts` 保持同步，
/// 因此可在真实 `AmgClientService` 上逐步重放并比对状态（`test/model/client.test.ts`）。
module clientProtocol {
  /// 证明对任何取值成立；重放与穷举的规模见文件末尾。
  const RESTARTS: int
  const LOSSES: int
  const TTL_ADVANCES: int

  // ---------------------------------------------------------------- 类型

  /// 本地发件箱中的一条记录。status: "absent" | "queued" | "rejected"
  type OutboxRow = {
    status: str,
    attempted: bool,
    enqueuedTick: int,
    seq: int,
  }

  /// 本地审批冻结记录（对应 `local_approval_commands`）。
  /// status: "none" | "submitting" | "committed" | "rejected_pre_commit"
  type ApprovalRow = {
    status: str,
    originEpoch: int,
  }

  type State = {
    // 客户端本地持久化状态（重启保留）
    outbox: str -> OutboxRow,
    nextSeq: int,
    approval: ApprovalRow,
    // 客户端运行期状态（重启清零）
    boot: int,
    // 逻辑大时钟：每次 AdvancePastStopTtl 递增，表示已经超过 15 分钟停止有效期（但未超 7 天任务有效期）。
    clockTick: int,
    connected: bool,
    inFlight: Set[str],
    // 网络中滞留的请求（断线后仍可能迟到网关）
    stragglers: Set[str],
    // 网关与宿主机视角：status: "absent" | "pending" | "committed" | "cancelled"
    gwLedger: str -> str,
    gwOrder: List[str],
    cardEpoch: int,
    appliedEpoch: int,
    approvalExecs: int,
    // 在本机从未发出即被撤回的集合（用于断言它们绝不会出现在网关）
    withdrawnLocally: Set[str],
    // 入队 s1 时 t1 已在排队（用于验证 s1 绝不在网关上越过 t1）
    t1PrecededS1: bool,
    // 规模限制
    restartsLeft: int,
    lossesLeft: int,
    ttlAdvancesLeft: int,
  }

  pure val OUTBOX_CMDS = Set("t1", "s1")
  pure val ALL_CMDS = Set("t1", "s1", "a1")

  // ---------------------------------------------------------------- 规则

  /// `s1`（turn.interrupt）若排在 `t1`（turn.submit）之后，必须等 `t1` 离开本机发件箱；
  /// 反向（先 `s1` 后 `t1`）两者互不阻挡（按 `mailboxPredecessors` 规则：submit 不等 interrupt）。
  pure def hasOutboxPredecessor(s: State, c: str): bool =
    if (c == "s1") {
      val t = s.outbox.get("t1")
      val me = s.outbox.get("s1")
      t.status == "queued" and t.seq < me.seq
    } else false

  /// 审批 `a1` 不得越过同会话仍在本机发件箱中的 `t1` 或 `s1`。
  pure def approvalBlockedByOutbox(s: State): bool =
    OUTBOX_CMDS.exists(c => s.outbox.get(c).status == "queued")

  /// `s1` 是短效停止（15 分钟）：重启后若仍在 15 分钟内依然有效；仅超过 15 分钟且从未发出过时，
  /// 本地直接判定过期；发出过的仍须带着超限耗时问网关。
  pure def isLocallyExpiredStop(s: State, c: str): bool = {
    val row = s.outbox.get(c)
    c == "s1" and row.status == "queued" and row.enqueuedTick != s.clockTick and not(row.attempted)
  }

  pure def expireLocal(s: State): State =
    { ...s,
      outbox: OUTBOX_CMDS.mapBy(c =>
        val row = s.outbox.get(c)
        if (isLocallyExpiredStop(s, c)) { ...row, status: "rejected" } else row
      ) }

  /// 对应 `outbox.ts` 的 `pump()`：先淘汰本地已过期的未发出停止，再发出所有无前序阻塞的排队指令。
  pure def pump(s: State): State = {
    val afterExpire = expireLocal(s)
    if (not(afterExpire.connected)) afterExpire
    else {
      val ready = OUTBOX_CMDS.filter(c =>
        val row = afterExpire.outbox.get(c)
        row.status == "queued" and not(afterExpire.inFlight.contains(c)) and not(hasOutboxPredecessor(afterExpire, c))
      )
      { ...afterExpire,
        outbox: OUTBOX_CMDS.mapBy(c =>
          val row = afterExpire.outbox.get(c)
          if (ready.contains(c)) { ...row, attempted: true } else row
        ),
        inFlight: afterExpire.inFlight.union(ready) }
    }
  }

  pure def gwRegister(s: State, c: str): State =
    if (s.gwLedger.get(c) != "absent") s
    else {
      // t1 留作 pending（可在网关撤回），s1 直接 committed。
      val nextStatus = if (c == "t1") "pending" else "committed"
      { ...s,
        gwLedger: s.gwLedger.set(c, nextStatus),
        gwOrder: s.gwOrder.append(c) }
    }

  pure def removeOutbox(s: State, c: str): State =
    { ...s,
      outbox: s.outbox.set(c, { status: "absent", attempted: false, enqueuedTick: 0, seq: 0 }),
      inFlight: s.inFlight.exclude(Set(c)) }

  pure def indexIn(xs: List[str], target: str): int =
    xs.indices().fold(999, (acc, i) => if (acc == 999 and xs[i] == target) i else acc)

  // ---------------------------------------------------------------- 初始状态与动作

  var s: State

  pure def initialState(restarts: int, losses: int, ttlAdvances: int): State = {
    outbox: OUTBOX_CMDS.mapBy(_ => { status: "absent", attempted: false, enqueuedTick: 0, seq: 0 }),
    nextSeq: 1,
    approval: { status: "none", originEpoch: 0 },
    boot: 1,
    clockTick: 1,
    connected: true,
    inFlight: Set(),
    stragglers: Set(),
    gwLedger: ALL_CMDS.mapBy(_ => "absent"),
    gwOrder: List(),
    cardEpoch: 1,
    appliedEpoch: 0,
    approvalExecs: 0,
    withdrawnLocally: Set(),
    t1PrecededS1: false,
    restartsLeft: restarts,
    lossesLeft: losses,
    ttlAdvancesLeft: ttlAdvances,
  }

  action init = s' = initialState(RESTARTS, LOSSES, TTL_ADVANCES)

  /// 客户端把允许离线的指令落盘到发件箱，并立即触发一次 pump。
  action EnqueueOutbox = {
    nondet c = OUTBOX_CMDS.oneOf()
    val row = s.outbox.get(c)
    all {
      row.status == "absent",
      not(s.withdrawnLocally.contains(c)),
      s.gwLedger.get(c) == "absent",
      not(s.stragglers.contains(c)),
      val queued = { ...s,
        outbox: s.outbox.set(c, { status: "queued", attempted: false, enqueuedTick: s.clockTick, seq: s.nextSeq }),
        nextSeq: s.nextSeq + 1,
        t1PrecededS1: s.t1PrecededS1 or (c == "s1" and s.outbox.get("t1").status == "queued") }
      s' = pump(queued),
    }
  }

  /// 网关受理在途发件箱指令并返回应答：客户端移除该条目并立即 pump 放行后序。
  action GatewayAccept = {
    nondet c = OUTBOX_CMDS.oneOf()
    all {
      s.inFlight.contains(c),
      val registered = gwRegister(s, c)
      s' = pump(removeOutbox(registered, c)),
    }
  }

  /// 断线/丢答复：在途请求全部进入滞留集合，客户端保持 attempted=true。
  action LoseConnection = all {
    s.connected,
    s.lossesLeft > 0,
    s' = { ...s,
      connected: false,
      inFlight: Set(),
      stragglers: s.stragglers.union(s.inFlight),
      lossesLeft: s.lossesLeft - 1 },
  }

  /// 之前断线滞留的请求迟到网关，按幂等去重登记。
  action StragglerArrives = {
    nondet c = OUTBOX_CMDS.oneOf()
    all {
      s.stragglers.contains(c),
      val registered = gwRegister(s, c)
      s' = { ...registered, stragglers: registered.stragglers.exclude(Set(c)) },
    }
  }

  /// 撤回指令：
  /// - 在本机且从未发出：本机直接删除并记入 `withdrawnLocally`，随后 pump 放行后序；
  /// - 在本机且已被拒绝：清除提示；
  /// - 已在网关且仍为 pending：网关撤回为 cancelled。
  /// （在本机且 `attempted == true` 时禁止撤回，由重放测试断言 `OUTBOX_DELIVERY_UNKNOWN`。）
  action Withdraw = {
    nondet c = OUTBOX_CMDS.oneOf()
    val row = s.outbox.get(c)
    if (row.status == "queued" and not(row.attempted)) {
      s' = pump({ ...removeOutbox(s, c), withdrawnLocally: s.withdrawnLocally.union(Set(c)) })
    } else if (row.status == "rejected") {
      s' = pump(removeOutbox(s, c))
    } else all {
      row.status == "absent",
      s.connected,
      s.gwLedger.get(c) == "pending",
      s' = { ...s, gwLedger: s.gwLedger.set(c, "cancelled") },
    }
  }

  /// 联网审批：绑定在 epoch 1 的审批卡。
  /// outcome: "commit"（提交并收到回执）| "ack_lost"（提交成功但回执丢失）| "drop_before"（送达前断线）
  action ApproveAttempt = {
    nondet outcome = Set("commit", "ack_lost", "drop_before").oneOf()
    all {
      s.connected,
      not(approvalBlockedByOutbox(s)),
      s.approval.status != "committed",
      s.approval.status != "rejected_pre_commit",
      if (s.approval.status == "submitting" and s.gwLedger.get("a1") == "committed") {
        // 重试先查 mailbox.getOutcome，发现已提交则直接本地收口，不再重复执行。
        all {
          outcome == "commit",
          s' = { ...s, approval: { ...s.approval, status: "committed" } },
        }
      } else if (s.cardEpoch != 1) {
        // 卡片已换代到 epoch 2：不论首次还是重试，绝不提交到新卡！
        all {
          outcome == "commit",
          s' = s,
        }
      } else {
        // cardEpoch == 1 且网关尚未提交：首次冻结为 submitting 后发送，或重试重发。
        val frozen = { status: "submitting", originEpoch: 1 }
        if (outcome == "drop_before") all {
          s.lossesLeft > 0,
          s' = { ...s,
            approval: frozen,
            connected: false,
            inFlight: Set(),
            stragglers: s.stragglers.union(s.inFlight),
            lossesLeft: s.lossesLeft - 1 },
        } else if (outcome == "ack_lost") all {
          s.lossesLeft > 0,
          s' = { ...s,
            approval: frozen,
            gwLedger: s.gwLedger.set("a1", "committed"),
            gwOrder: s.gwOrder.append("a1"),
            appliedEpoch: s.cardEpoch,
            approvalExecs: s.approvalExecs + 1,
            connected: false,
            inFlight: Set(),
            stragglers: s.stragglers.union(s.inFlight),
            lossesLeft: s.lossesLeft - 1 },
        } else {
          s' = { ...s,
            approval: { status: "committed", originEpoch: 1 },
            gwLedger: s.gwLedger.set("a1", "committed"),
            gwOrder: s.gwOrder.append("a1"),
            appliedEpoch: s.cardEpoch,
            approvalExecs: s.approvalExecs + 1 }
        }
      },
    }
  }

  /// 宿主机审批卡换代（1 -> 2）。
  action RotateCard = all {
    s.cardEpoch == 1,
    s.gwLedger.get("a1") != "committed",
    s' = { ...s, cardEpoch: 2 },
  }

  /// 重新连上网关并立即触发 pump。
  action Reconnect = all {
    not(s.connected),
    s' = pump({ ...s, connected: true }),
  }

  /// 客户端重启：换新 boot，丢弃内存中的 inFlight，保留磁盘上的 outbox 与 approval。
  /// 未超 15 分钟有效期的停止在重启后依然有效。
  action Restart = all {
    s.restartsLeft > 0,
    s' = { ...s,
      boot: s.boot + 1,
      connected: false,
      inFlight: Set(),
      stragglers: s.stragglers.union(s.inFlight),
      restartsLeft: s.restartsLeft - 1 },
  }

  /// 时间流逝超过 15 分钟（仅离线时推进，避免同时干扰重试定时器）：此前入队且未发出的停止过期。
  action AdvancePastStopTtl = all {
    not(s.connected),
    s.ttlAdvancesLeft > 0,
    s' = { ...s,
      clockTick: s.clockTick + 1,
      ttlAdvancesLeft: s.ttlAdvancesLeft - 1 },
  }

  action step = any {
    EnqueueOutbox,
    GatewayAccept,
    LoseConnection,
    StragglerArrives,
    Withdraw,
    ApproveAttempt,
    RotateCard,
    Reconnect,
    Restart,
    AdvancePastStopTtl,
  }

  action progress = any { GatewayAccept, Reconnect, ApproveAttempt }

  action walk = any { step, progress, progress }

  // ---------------------------------------------------------------- 安全不变量

  /// 在本机撤回的指令（从未发出）绝不会出现在网关账本中。
  invariant withdrawnNeverReachesGateway =
    OUTBOX_CMDS.forall(c => s.withdrawnLocally.contains(c) implies s.gwLedger.get(c) == "absent")

  /// 只要请求已经滞留或到达网关，若仍在本地发件箱里，则必记为 attempted=true（重启不丢失）。
  invariant attemptedNeverForgotten =
    OUTBOX_CMDS.forall(c =>
      ((s.stragglers.contains(c) or s.gwLedger.get(c) != "absent") and s.outbox.get(c).status != "absent")
        implies s.outbox.get(c).attempted
    )

  /// 若 s1 在 t1 排队之后入队且 t1 未在本机撤回，s1 绝不能比 t1 先登记在网关。
  invariant stopNeverOvertakesTarget =
    (s.t1PrecededS1 and not(s.withdrawnLocally.contains("t1")) and s.gwLedger.get("s1") != "absent")
      implies (s.gwLedger.get("t1") != "absent" and indexIn(s.gwOrder, "t1") < indexIn(s.gwOrder, "s1"))

  /// t1 仍在本地发件箱排队且序号早于 s1 时，s1 绝不会先到达网关。
  invariant stopWaitsForQueuedTarget =
    (s.outbox.get("t1").status == "queued" and s.outbox.get("s1").status == "queued" and
      s.outbox.get("t1").seq < s.outbox.get("s1").seq)
      implies s.gwLedger.get("s1") == "absent"

  /// 审批至多执行一次。
  invariant approvalAtMostOnce = s.approvalExecs <= 1

  /// 绑在 epoch 1 的审批绝不会误提交到换代后的 epoch 2。
  invariant approvalNeverHitsWrongEpoch = s.appliedEpoch == 0 or s.appliedEpoch == 1

  /// 客户端记为已提交的审批，在网关上必定已提交。
  invariant approvalCommittedIsTrue =
    s.approval.status == "committed" implies s.gwLedger.get("a1") == "committed"

  // ---------------------------------------------------------------- 活性性质（TLC）

  /// 只要断线后最终会重连、网关持续受理在途请求，所有在本地发件箱排队的指令最终都会离开队列（受理、过期或撤回），不会活锁或永久卡在发件箱。
  temporal outboxEventuallyDrains =
    (Reconnect.weakFair(s) and GatewayAccept.weakFair(s))
      implies eventually(OUTBOX_CMDS.forall(c => s.outbox.get(c).status != "queued"))
}

module client {
  import clientProtocol(RESTARTS = 3, LOSSES = 4, TTL_ADVANCES = 2).*

  action initExhaustive = s' = initialState(1, 1, 1)
}
