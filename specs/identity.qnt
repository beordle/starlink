// -*- mode: Bluespec; -*-
/// 宿主机身份、配对激活、90 天密钥轮换与解绑吊销传播（规范 §6.6）。
///
/// 覆盖生产实现 `apps/agent-gateway/agentEnrollment.ts` 与 `apps/agent-gateway/agentRegistry.ts`：
/// - 配对须经过 登记(create) -> 用户批准(approve) -> 宿主机核对账号后确认(confirm) 才能激活；
/// - 同一 Agent 任意时刻至多一把 `active` 公钥，换机/轮换自动令旧密钥进入 `superseded`；
/// - 轮换（90 天周期）可在已鉴权的南向连接上原地切换密钥不断线；
/// - 解绑后 Agent 立即 `revoked`，跨 Pod 残余连接在传播窗口或周期复核内必然断开。
module identityProtocol {
  const ACCOUNTS: Set[int]
  const KEYS: Set[int]
  const MAX_PROPAGATION: int

  type Enrollment = {
    // "none" | "pending" | "approved" | "activated"
    status: str,
    approvedBy: int,
    // 0 表示交互式确认；> 0 表示无人值守时预先指定的期望账号。
    expectedAccount: int,
    replaces: bool,
  }

  type Conn = {
    key: int,
    propagationLeft: int,
  }

  type State = {
    enrollments: int -> Enrollment,
    // "unused" | "enrolling" | "active" | "superseded" | "revoked"
    keyStatus: int -> str,
    agentEnrolled: bool,
    agentOwner: int,
    agentRevoked: bool,
    activeKey: int,
    connections: Set[Conn],
  }

  pure val NO_ENROLLMENT: Enrollment = {
    status: "none",
    approvedBy: 0,
    expectedAccount: 0,
    replaces: false,
  }

  pure def isConnStale(st: State, c: Conn): bool =
    st.agentRevoked or st.keyStatus.get(c.key) != "active"

  pure def hasStaleConnection(st: State): bool =
    st.connections.exists(c => isConnStale(st, c))

  var s: State

  action init = all {
    s' = {
      enrollments: KEYS.mapBy(_ => NO_ENROLLMENT),
      keyStatus: KEYS.mapBy(_ => "unused"),
      agentEnrolled: false,
      agentOwner: 0,
      agentRevoked: false,
      activeKey: 0,
      connections: Set(),
    },
  }

  action initExhaustive = init

  /// 宿主机用新私钥签名发起配对请求（新注册或替换已有 Agent）。
  action CreateEnrollment = {
    nondet k = KEYS.oneOf()
    nondet replaces = Set(false, true).oneOf()
    nondet expected = ACCOUNTS.union(Set(0)).oneOf()
    all {
      k != 0,
      s.keyStatus.get(k) == "unused",
      replaces implies (s.agentEnrolled and not(s.agentRevoked)),
      s' = {
        ...s,
        keyStatus: s.keyStatus.set(k, "enrolling"),
        enrollments: s.enrollments.set(k, {
          status: "pending",
          approvedBy: 0,
          expectedAccount: expected,
          replaces: replaces,
        }),
      },
    }
  }

  /// App 用户核对指纹后批准配对码；已被批准的登记不会被其他账号覆盖。
  action ApproveEnrollment = {
    nondet k = KEYS.oneOf()
    nondet account = ACCOUNTS.oneOf()
    val e = s.enrollments.get(k)
    all {
      k != 0,
      account != 0,
      e.status == "pending",
      e.replaces implies (s.agentEnrolled and not(s.agentRevoked) and s.agentOwner == account),
      s' = {
        ...s,
        enrollments: s.enrollments.set(k, { ...e, status: "approved", approvedBy: account }),
      },
    }
  }

  /// 宿主机确认账号后激活凭证；无人值守模式下批准者与期望账号不符则绝不激活。
  action ConfirmEnrollment = {
    nondet k = KEYS.oneOf()
    val e = s.enrollments.get(k)
    val oldKey = s.activeKey
    all {
      k != 0,
      e.status == "approved",
      s.keyStatus.get(k) == "enrolling",
      e.expectedAccount == 0 or e.approvedBy == e.expectedAccount,
      if (e.replaces) (s.agentEnrolled and not(s.agentRevoked) and s.agentOwner == e.approvedBy)
      else not(s.agentEnrolled),
      val demoted =
        if (oldKey != 0) s.keyStatus.set(oldKey, "superseded")
        else s.keyStatus
      s' = {
        ...s,
        agentEnrolled: true,
        agentOwner: if (e.replaces) s.agentOwner else e.approvedBy,
        activeKey: k,
        keyStatus: demoted.set(k, "active"),
        enrollments: s.enrollments.set(k, { ...e, status: "activated" }),
      },
    }
  }

  /// 确认应答丢失后重试返回首次结果（幂等）。
  action ConfirmIdempotent = {
    nondet k = KEYS.oneOf()
    all {
      s.enrollments.get(k).status == "activated",
      s' = s,
    }
  }

  /// 南向签名握手：只接受未解绑且处于 `active` 状态的当前凭证。
  action ConnectSouth = {
    nondet k = KEYS.oneOf()
    val conn = { key: k, propagationLeft: MAX_PROPAGATION }
    all {
      MAX_PROPAGATION >= 1,
      k != 0,
      s.agentEnrolled,
      not(s.agentRevoked),
      s.activeKey == k,
      s.keyStatus.get(k) == "active",
      not(s.connections.contains(conn)),
      s' = { ...s, connections: s.connections.union(Set(conn)) },
    }
  }

  /// 90 天密钥轮换：已鉴权的在线连接原地切换为新密钥，旧密钥立即进入 `superseded`。
  action RotateKey = {
    nondet conn = s.connections.oneOf()
    nondet newKey = KEYS.oneOf()
    val oldKey = conn.key
    val migrated = { key: newKey, propagationLeft: MAX_PROPAGATION }
    all {
      MAX_PROPAGATION >= 1,
      newKey != 0,
      s.agentEnrolled,
      not(s.agentRevoked),
      oldKey == s.activeKey,
      s.keyStatus.get(oldKey) == "active",
      s.keyStatus.get(newKey) == "unused",
      s' = {
        ...s,
        activeKey: newKey,
        keyStatus: s.keyStatus.set(oldKey, "superseded").set(newKey, "active"),
        connections: s.connections.exclude(Set(conn)).union(Set(migrated)),
      },
    }
  }

  /// 用户解绑 Agent：永久吊销 Agent 与当前有效密钥。
  action RevokeAgent = all {
    s.agentEnrolled,
    not(s.agentRevoked),
    val nextKeys =
      if (s.activeKey != 0) s.keyStatus.set(s.activeKey, "revoked")
      else s.keyStatus
    s' = {
      ...s,
      agentRevoked: true,
      activeKey: 0,
      keyStatus: nextKeys,
    },
  }

  /// 网关副本周期复核凭证：断开持有失效或被取代凭证的连接。
  action RecheckConnection = {
    nondet conn = s.connections.oneOf()
    all {
      isConnStale(s, conn),
      s' = { ...s, connections: s.connections.exclude(Set(conn)) },
    }
  }

  /// 传播窗口推进：所有失效连接剩余宽限减 1，到期必断。
  action TickPropagation = all {
    hasStaleConnection(s),
    s' = {
      ...s,
      connections: s.connections
        .filter(c => not(isConnStale(s, c)) or c.propagationLeft > 1)
        .map(c => if (isConnStale(s, c)) { ...c, propagationLeft: c.propagationLeft - 1 } else c),
    },
  }

  action step = any {
    CreateEnrollment,
    ApproveEnrollment,
    ConfirmEnrollment,
    ConfirmIdempotent,
    ConnectSouth,
    RotateKey,
    RevokeAgent,
    RecheckConnection,
    TickPropagation,
  }

  action progress = any {
    CreateEnrollment,
    ApproveEnrollment,
    ConfirmEnrollment,
    ConnectSouth,
    RotateKey,
    RevokeAgent,
    RecheckConnection,
    TickPropagation,
  }

  action walk = any { step, progress, progress }

  // ---------------------------------------------------------------- 安全不变量

  /// 未经批准、或批准账号与无人值守期望账号不符的登记绝不能被激活，且已激活登记的批准者必是归属账号。
  invariant noUnapprovedActivation = KEYS.forall(k => {
    val e = s.enrollments.get(k)
    e.status == "activated" implies and {
      ACCOUNTS.contains(e.approvedBy),
      e.expectedAccount == 0 or e.approvedBy == e.expectedAccount,
      s.agentEnrolled,
      e.approvedBy == s.agentOwner,
    }
  })

  /// 任意时刻至多一把密钥为 `active`，且该密钥必等于 `activeKey`。
  invariant atMostOneActiveKey = KEYS.forall(k =>
    s.keyStatus.get(k) == "active" implies and {
      s.agentEnrolled,
      not(s.agentRevoked),
      k == s.activeKey,
      ACCOUNTS.contains(s.agentOwner),
    }
  )

  /// 解绑吊销后不存在任何 `active` 密钥。
  invariant revokedHasNoActiveKey = s.agentRevoked implies and {
    s.activeKey == 0,
    KEYS.forall(k => s.keyStatus.get(k) != "active"),
  }

  /// 所有存活连接均持有合法密钥且传播倒计时严格正值（到期即断开，绝不永久滞留）。
  invariant connectionsBounded = s.connections.forall(c => and {
    KEYS.contains(c.key),
    c.propagationLeft >= 1,
    c.propagationLeft <= MAX_PROPAGATION,
    s.keyStatus.get(c.key) != "unused",
    s.keyStatus.get(c.key) != "enrolling",
  })

  // ---------------------------------------------------------------- 活性性质（TLC）

  /// 凭证被吊销或轮换取代后，在复核与传播时钟推进下，所有陈旧连接最终必被全部切断。
  temporal staleConnectionsEventuallyDrop =
    (RecheckConnection.weakFair(s) and TickPropagation.weakFair(s)) implies
      (hasStaleConnection(s) leadsTo not(hasStaleConnection(s)))
}

module identity {
  import identityProtocol(
    ACCOUNTS = Set(1, 2),
    KEYS = Set(1, 2, 3),
    MAX_PROPAGATION = 2
  ).*
}
