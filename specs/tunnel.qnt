// -*- mode: Bluespec; -*-
/// 按需隧道池与流转发生命周期（`OnDemandForwardPool` + `tunnelRelay.ts`，规范 §9.6）。
///
/// 覆盖的核心竞态：
/// - 多个请求共享单次按需拨号（single-flight dial），所有等待者中途离开时放弃拨号；
/// - HTTP 101 升级后调用 `res.detachSocket(socket)`：后续若触发 `maxLifetimeMs`、隧道断开或解绑关闭，
///   必须销毁原始 `socket`，绝不能再往已分离的 `res` 写入 HTTP 错误响应（根治 S6）；
/// - 闲置回收（`reap`）只在无在途流且无等待者时武装与执行，绝不切断活跃流；
/// - 解绑 / 停机（`pool.shutdown()`）必须立即终止所有等待者、普通流与已升级的 WebSocket 连接。
module tunnelProtocol {
  const STREAMS: Set[str]
  const MAX_TUNNELS: int

  // ---------------------------------------------------------------- 类型

  /// phase: "idle" | "waiting" | "open_http" | "upgraded" | "closed"
  type StreamState = {
    phase: str,
    isUpgrade: bool,
    tunnelId: int,
    detached: bool,
    socketDestroyed: bool,
  }

  /// tunnel: "none" | "dialing" | "ready"
  type State = {
    poolClosed: bool,
    tunnel: str,
    tunnelId: int,
    idleArmed: bool,
    dialsStarted: int,
    streams: str -> StreamState,
    // 只用于陈述安全性质的历史标志
    wroteDetachedRes: bool,
    idleCutActiveStream: bool,
  }

  pure val IDLE_STREAM: StreamState = {
    phase: "idle",
    isUpgrade: false,
    tunnelId: 0,
    detached: false,
    socketDestroyed: false,
  }

  // ---------------------------------------------------------------- 规则

  pure def isLivePhase(phase: str): bool = Set("open_http", "upgraded").contains(phase)
  pure def isOccupiedPhase(phase: str): bool = Set("waiting", "open_http", "upgraded").contains(phase)

  pure def activeStreamsOn(s: State, tid: int): Set[str] =
    s.streams.keys().filter(r =>
      isLivePhase(s.streams.get(r).phase) and s.streams.get(r).tunnelId == tid
    )

  pure def waitingStreams(s: State): Set[str] =
    s.streams.keys().filter(r => s.streams.get(r).phase == "waiting")

  /// 对应 `OnDemandForwardPool.settleUnused`：
  /// 最后一个使用者离开后，放弃进行中的拨号，或为已就绪隧道武装闲置回收。
  pure def settleUnused(s: State): State =
    if (waitingStreams(s) != Set()) s
    else if (s.tunnel == "dialing") { ...s, tunnel: "none", idleArmed: false }
    else if (s.tunnel == "ready" and activeStreamsOn(s, s.tunnelId) == Set())
      { ...s, idleArmed: true }
    else s

  /// 对应 `tunnelRelay.ts` 的 `catchCause` 失败路径：
  /// 已升级（`phase == "upgraded"`）时只销毁原始 `socket`，绝不调用 `reportFailure(res, ...)`。
  pure def closeStreamWithError(st: StreamState): { stream: StreamState, wroteDetached: bool } =
    if (st.phase == "upgraded") {
      stream: { ...st, phase: "closed", tunnelId: 0, socketDestroyed: true },
      wroteDetached: false,
    } else {
      stream: { ...st, phase: "closed", tunnelId: 0 },
      wroteDetached: st.detached,
    }

  pure def closeStreamSilently(st: StreamState): StreamState =
    { ...st,
      phase: "closed",
      tunnelId: 0,
      socketDestroyed: if (st.detached) true else st.socketDestroyed }

  // ---------------------------------------------------------------- 初始状态与动作

  var s: State

  pure def initialState(streamIds: Set[str]): State = {
    poolClosed: false,
    tunnel: "none",
    tunnelId: 0,
    idleArmed: false,
    dialsStarted: 0,
    streams: streamIds.mapBy(_ => IDLE_STREAM),
    wroteDetachedRes: false,
    idleCutActiveStream: false,
  }

  action init = s' = initialState(STREAMS)

  /// 新请求到达网关：有就绪隧道则直接租用并取消闲置计时，否则共享单次按需拨号。
  action RequestStart = {
    nondet r = s.streams.keys().oneOf()
    nondet isUpgrade = Set(true, false).oneOf()
    val st = s.streams.get(r)
    all {
      not(s.poolClosed),
      st.phase == "idle",
      if (s.tunnel == "ready") {
        s' = { ...s,
          idleArmed: false,
          streams: s.streams.set(r, {
            phase: "open_http",
            isUpgrade: isUpgrade,
            tunnelId: s.tunnelId,
            detached: false,
            socketDestroyed: false,
          }) }
      } else if (s.tunnel == "dialing") {
        s' = { ...s,
          streams: s.streams.set(r, {
            phase: "waiting",
            isUpgrade: isUpgrade,
            tunnelId: 0,
            detached: false,
            socketDestroyed: false,
          }) }
      } else all {
        s.dialsStarted < MAX_TUNNELS,
        s' = { ...s,
          tunnel: "dialing",
          tunnelId: s.tunnelId + 1,
          idleArmed: false,
          dialsStarted: s.dialsStarted + 1,
          streams: s.streams.set(r, {
            phase: "waiting",
            isUpgrade: isUpgrade,
            tunnelId: 0,
            detached: false,
            socketDestroyed: false,
          }) },
      },
    }
  }

  /// 按需拨号成功：所有等待中的请求立即租用该隧道。
  action DialSucceed = all {
    not(s.poolClosed),
    s.tunnel == "dialing",
    val nextStreams = s.streams.keys().mapBy(r => {
      val st = s.streams.get(r)
      if (st.phase == "waiting") { ...st, phase: "open_http", tunnelId: s.tunnelId } else st
    })
    s' = settleUnused({ ...s, tunnel: "ready", idleArmed: false, streams: nextStreams }),
  }

  /// 按需拨号失败：唤醒并关闭所有等待中的请求（此时尚未 101 分离，正常写 HTTP 错误）。
  action DialFail = all {
    s.tunnel == "dialing",
    val wroteBad = s.streams.keys().exists(r =>
      s.streams.get(r).phase == "waiting" and closeStreamWithError(s.streams.get(r)).wroteDetached
    )
    val nextStreams = s.streams.keys().mapBy(r => {
      val st = s.streams.get(r)
      if (st.phase == "waiting") closeStreamWithError(st).stream else st
    })
    s' = { ...s,
      tunnel: "none",
      idleArmed: false,
      streams: nextStreams,
      wroteDetachedRes: s.wroteDetachedRes or wroteBad },
  }

  /// 对端返回 HTTP 101：分离 `res` 与原始 `socket` 并切换为 WebSocket 透传。
  action Upgrade101 = {
    nondet r = s.streams.keys().oneOf()
    val st = s.streams.get(r)
    all {
      st.phase == "open_http",
      st.isUpgrade,
      s' = { ...s,
        streams: s.streams.set(r, { ...st, phase: "upgraded", detached: true }) },
    }
  }

  /// 流正常结束（HTTP 响应写完或双向 WS 正常关闭）。
  action StreamComplete = {
    nondet r = s.streams.keys().oneOf()
    val st = s.streams.get(r)
    all {
      isLivePhase(st.phase),
      s' = settleUnused({ ...s, streams: s.streams.set(r, closeStreamSilently(st)) }),
    }
  }

  /// 流达到 `maxLifetimeMs` 上限：走 `tunnelRelay` 的失败收口逻辑。
  action StreamMaxLifetime = {
    nondet r = s.streams.keys().oneOf()
    val st = s.streams.get(r)
    val closed = closeStreamWithError(st)
    all {
      isLivePhase(st.phase),
      s' = settleUnused({ ...s,
        streams: s.streams.set(r, closed.stream),
        wroteDetachedRes: s.wroteDetachedRes or closed.wroteDetached }),
    }
  }

  /// 调用方提前断开（`caller.once("close", () => fiber.interruptUnsafe())`）。
  action CallerDisconnect = {
    nondet r = s.streams.keys().oneOf()
    val st = s.streams.get(r)
    all {
      isOccupiedPhase(st.phase),
      s' = settleUnused({ ...s, streams: s.streams.set(r, closeStreamSilently(st)) }),
    }
  }

  /// 闲置回收协程到期：关闭空闲隧道。
  action IdleReap = all {
    s.tunnel == "ready",
    s.idleArmed,
    s' = { ...s,
      tunnel: "none",
      idleArmed: false,
      idleCutActiveStream: s.idleCutActiveStream or (activeStreamsOn(s, s.tunnelId) != Set()) },
  }

  /// 底层隧道意外断开（`invalidateBrokenTunnel`）：该隧道上所有活跃流按失败路径收口。
  action TunnelBroken = all {
    s.tunnel == "ready",
    val wroteBad = s.streams.keys().exists(r =>
      isLivePhase(s.streams.get(r).phase) and closeStreamWithError(s.streams.get(r)).wroteDetached
    )
    val nextStreams = s.streams.keys().mapBy(r => {
      val st = s.streams.get(r)
      if (isLivePhase(st.phase)) closeStreamWithError(st).stream else st
    })
    s' = { ...s,
      tunnel: "none",
      idleArmed: false,
      streams: nextStreams,
      wroteDetachedRes: s.wroteDetachedRes or wroteBad },
  }

  /// Agent 解绑、凭证吊销或网关停机（`pool.shutdown()`）：立即切断全部等待者与活跃流。
  action UnbindOrShutdown = all {
    not(s.poolClosed),
    val wroteBad = s.streams.keys().exists(r =>
      isOccupiedPhase(s.streams.get(r).phase) and closeStreamWithError(s.streams.get(r)).wroteDetached
    )
    val nextStreams = s.streams.keys().mapBy(r => {
      val st = s.streams.get(r)
      if (isOccupiedPhase(st.phase)) closeStreamWithError(st).stream else st
    })
    s' = { ...s,
      poolClosed: true,
      tunnel: "none",
      idleArmed: false,
      streams: nextStreams,
      wroteDetachedRes: s.wroteDetachedRes or wroteBad },
  }

  action step = any {
    RequestStart,
    DialSucceed,
    DialFail,
    Upgrade101,
    StreamComplete,
    StreamMaxLifetime,
    CallerDisconnect,
    IdleReap,
    TunnelBroken,
    UnbindOrShutdown,
  }

  action progress = any {
    RequestStart,
    DialSucceed,
    Upgrade101,
    StreamComplete,
    StreamMaxLifetime,
    IdleReap,
  }

  action walk = any { step, progress, progress }

  // ---------------------------------------------------------------- 安全不变量

  /// 101 分离 socket 之后，任何超时/断线/解绑路径都绝不会再向已分离的 HTTP `res` 写入错误响应（S6）。
  invariant neverWritesDetachedRes = not(s.wroteDetachedRes)

  /// 闲置回收绝不切断任何活跃流，且只在隧道就绪、无活跃流、无等待者时才处于武装状态。
  invariant idleNeverCutsActiveStream = and {
    not(s.idleCutActiveStream),
    s.idleArmed implies (s.tunnel == "ready" and activeStreamsOn(s, s.tunnelId) == Set() and waitingStreams(s) == Set()),
  }

  /// 解绑或停机后，池中不再持有隧道，所有请求（等待中、HTTP、已升级 WS）均已关闭。
  invariant teardownClosesAllStreams =
    s.poolClosed implies (s.tunnel == "none" and s.streams.keys().forall(r => not(isOccupiedPhase(s.streams.get(r).phase))))

  /// 任何经历过 101 分离的流在关闭后，其原始 socket 必已被销毁/关闭，绝不泄漏孤儿连接。
  invariant detachedClosedDestroysSocket =
    s.streams.keys().forall(r =>
      (s.streams.get(r).detached and s.streams.get(r).phase == "closed") implies s.streams.get(r).socketDestroyed
    )

  /// 所有活跃流（HTTP 与已升级 WS）都必须属于当前处于就绪状态的同一代隧道。
  invariant activeStreamsMatchReadyTunnel =
    s.streams.keys().forall(r =>
      isLivePhase(s.streams.get(r).phase) implies (s.tunnel == "ready" and s.streams.get(r).tunnelId == s.tunnelId)
    )

  // ---------------------------------------------------------------- 活性性质（TLC）

  /// 只要拨号最终有结果、活跃流最终结束、闲置计时器最终触发，所有已占用流名额与底层隧道最终都会完全释放，不会泄漏。
  temporal closedStreamsEventuallyReleaseTunnel =
    (DialSucceed.weakFair(s) and StreamComplete.weakFair(s) and IdleReap.weakFair(s)) implies
      eventually(s.tunnel == "none" and s.streams.keys().forall(r => not(isOccupiedPhase(s.streams.get(r).phase))))
}

module tunnel {
  import tunnelProtocol(STREAMS = Set("r1", "r2", "r3"), MAX_TUNNELS = 4).*

  action initExhaustive = s' = initialState(Set("r1", "r2", "r3"))
}
