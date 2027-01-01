// -*- mode: Bluespec; -*-
/// 云端实例的启动授权与写者租约（规范 §6.6 第 4 点）。
///
/// 网关停不掉失联的旧实例，只能拒绝它连接。能否避免两个实例同时执行任务，取决于两段时间：
/// 网关只为最近复核过凭证的连接续租，旧实例的租约到期后自行停手；新授权要等这两段时间都过去才能兑换。
///
/// 一拍为 15 秒，两段时间分别是 2 拍与 4 拍（规范的 30 秒与 60 秒）。时刻一律记作“距今几拍”，超过 OLD 的不再区分。编排方声明“旧实例已终止”时必须属实，模型以此为前提。
/// 未建模：内存快照前的挂起准备、实例内进程重启、系统时钟跳变。
module launchProtocol {
  /// 证明对任何取值成立；重放与穷举的规模见文件末尾。
  const INSTANCES: Set[str]
  const MAX_GRANTS: int

  // ---------------------------------------------------------------- 类型

  /// status: "none" | "booted"（拿到授权，尚未兑换）| "active" | "ended"（得知凭证失效，停止认领）| "dead"
  type Instance = {
    status: str,
    // 启动时拿到的授权，也是它兑换后所用凭证的编号。
    grant: int,
    online: bool,
    // 副本最近一次确认该凭证有效，距今几拍。
    checked: int,
    // 副本最近收到的应答，是宿主机几拍之前发出的。
    pong: int,
    // 在途的探测所确认的应答，是几拍之前发出的；NO_PING 表示没有在途探测。
    ping: int,
    // 租约从几拍之前起算。
    lease: int,
  }

  /// 最近一次启动。只有它的授权有效。
  type Launch = { id: int, grant: int, wait: int, needsRecovery: bool, redeemedBy: str }

  type State = {
    maxGrants: int,
    // 当前有效凭证所属的授权编号，0 表示没有。
    credential: int,
    revoked: bool,
    launch: Launch,
    grants: int,
    instances: str -> Instance,
    // 只用于陈述性质的历史：磁盘数据来自旧备份，还没有实例按灾备方式启动过。
    volumeIsStale: bool,
    startedOnStaleVolume: bool,
  }

  pure val PROPAGATION = 2
  pure val LEASE = 4

  /// 久到不影响任何判断；“从未发生”也归入此类。
  pure val OLD = PROPAGATION + LEASE
  pure val NO_PING = -1

  pure val NO_INSTANCE: Instance = {
    status: "none", grant: 0, online: false, checked: OLD, pong: OLD, ping: NO_PING, lease: OLD,
  }

  // ---------------------------------------------------------------- 规则

  /// 宿主机是否可以认领新的外部副作用。
  pure def mayClaim(s: State, i: str): bool = {
    val instance = s.instances.get(i)
    instance.status == "active" and instance.lease < LEASE
  }

  pure def isAlive(instance: Instance): bool = Set("booted", "active", "ended").contains(instance.status)

  /// 副本断开一条连接，并告知原因；宿主机收到后不再认领。
  pure def reject(instance: Instance): Instance =
    { ...instance, status: "ended", online: false, ping: NO_PING }

  /// 签发一份授权。旧凭证立即失效；上一份授权从未兑换时，它剩余的等待与灾备标记继续有效。
  pure def createLaunch(s: State, isRetry: bool, previousMayRun: bool, restored: bool): State = {
    val last = s.launch
    val inherits = last.id > 0 and last.redeemedBy == ""
    val wait = if (previousMayRun and not(isRetry)) PROPAGATION + LEASE else 0
    { ...s,
      grants: s.grants + 1,
      credential: 0,
      launch: {
        id: if (isRetry) last.id else last.id + 1,
        grant: s.grants + 1,
        wait: if (inherits and last.wait > wait) last.wait else wait,
        needsRecovery: restored or (inherits and last.needsRecovery),
        redeemedBy: "",
      },
      volumeIsStale: s.volumeIsStale or restored }
  }

  // ---------------------------------------------------------------- 动作

  var s: State

  pure def initialState(instances: Set[str], maxGrants: int): State = {
    maxGrants: maxGrants,
    credential: 0,
    revoked: false,
    launch: { id: 0, grant: 0, wait: 0, needsRecovery: false, redeemedBy: "" },
    grants: 0,
    instances: instances.exclude(Set("")).mapBy(_ => NO_INSTANCE),
    volumeIsStale: false,
    startedOnStaleVolume: false,
  }

  action init = s' = initialState(INSTANCES, MAX_GRANTS)

  /// 同一副本上的旧连接当场断开；在别的副本上时，要等那个副本复核。
  pure def endCredential(before: State, after: State, noticed: bool): State =
    if (not(noticed)) after
    else { ...after,
      instances: after.instances.keys().mapBy(i => {
        val instance = after.instances.get(i)
        if (instance.online and instance.grant == before.credential) reject(instance) else instance
      }) }

  /// 编排方启动下一个实例。只有确认其他实例都已终止，才能声明 terminated。
  action CreateLaunch = {
    nondet previousMayRun = Set(true, false).oneOf()
    nondet restored = Set(true, false).oneOf()
    nondet noticed = Set(true, false).oneOf()
    all {
      s.grants < s.maxGrants,
      not(s.revoked),
      previousMayRun or s.instances.keys().forall(i => not(isAlive(s.instances.get(i)))),
      s' = endCredential(s, createLaunch(s, false, previousMayRun, restored), noticed),
    }
  }

  /// 应答丢失后以同一 launchId 重试：换发授权，等待时间不变。
  action RetryLaunch = all {
    s.grants < s.maxGrants,
    not(s.revoked),
    s.launch.id > 0,
    s.launch.redeemedBy == "",
    s' = createLaunch(s, true, false, false),
  }

  /// 一个新实例带着当前授权启动；同一快照可能启动出多个。
  action Boot = {
    nondet i = s.instances.keys().oneOf()
    all {
      s.instances.get(i).status == "none",
      s.launch.id > 0,
      s' = { ...s, instances: s.instances.set(i, { ...NO_INSTANCE, status: "booted", grant: s.launch.grant }) },
    }
  }

  pure def canRedeem(s: State, i: str): bool = and {
    not(s.revoked),
    s.instances.get(i).grant == s.launch.grant,
    s.launch.redeemedBy == "",
    s.launch.wait == 0,
  }

  /// 兑换授权。被拒绝时什么也不变，由实例决定是否重试。
  action Redeem = {
    nondet i = s.instances.keys().oneOf()
    all {
      s.instances.get(i).status == "booted",
      s' = if (canRedeem(s, i))
        { ...s,
          credential: s.launch.grant,
          launch: { ...s.launch, redeemedBy: i },
          instances: s.instances.setBy(i, instance => { ...instance, status: "active" }),
          volumeIsStale: s.volumeIsStale and not(s.launch.needsRecovery),
          startedOnStaleVolume: s.startedOnStaleVolume or (s.volumeIsStale and not(s.launch.needsRecovery)) }
        else s,
    }
  }

  /// 连接时网关核对凭证。首个租约从宿主机发出握手起算。
  action Connect = {
    nondet i = s.instances.keys().oneOf()
    val instance = s.instances.get(i)
    all {
      instance.status == "active",
      not(instance.online),
      s' = { ...s, instances: s.instances.set(i,
        if (s.credential == instance.grant)
          { ...instance, online: true, checked: 0, pong: OLD, ping: NO_PING, lease: 0 }
        else reject(instance)) },
    }
  }

  action LoseConnection = {
    nondet i = s.instances.keys().oneOf()
    all {
      s.instances.get(i).online,
      s' = { ...s, instances: s.instances.setBy(i, instance => { ...instance, online: false, ping: NO_PING }) },
    }
  }

  /// 副本复核凭证。控制面不可用时复核不会发生，于是停止续租。
  action Recheck = {
    nondet i = s.instances.keys().oneOf()
    val instance = s.instances.get(i)
    all {
      instance.online,
      s' = { ...s, instances: s.instances.set(i,
        if (s.credential == instance.grant) { ...instance, checked: 0 } else reject(instance)) },
    }
  }

  /// 副本发出探测，凭证最近复核过才确认上一次应答。
  action PodPings = {
    nondet i = s.instances.keys().oneOf()
    val instance = s.instances.get(i)
    all {
      instance.online,
      instance.ping == NO_PING,
      s' = { ...s, instances: s.instances.set(i, { ...instance,
        ping: if (instance.checked < PROPAGATION) instance.pong else OLD }) },
    }
  }

  /// 探测可能晚到；租约只从被确认的那次应答发出的时刻起算。
  action HostPongs = {
    nondet i = s.instances.keys().oneOf()
    val instance = s.instances.get(i)
    all {
      instance.online,
      instance.ping != NO_PING,
      s' = { ...s, instances: s.instances.set(i, { ...instance,
        ping: NO_PING,
        pong: 0,
        lease: if (instance.ping < instance.lease) instance.ping else instance.lease }) },
    }
  }

  action Terminate = {
    nondet i = s.instances.keys().oneOf()
    all {
      isAlive(s.instances.get(i)),
      s' = { ...s, instances: s.instances.setBy(i, instance => { ...NO_INSTANCE, status: "dead" }) },
    }
  }

  /// 解绑：授权一并作废，云端 Agent 从此不能再启动。
  action Revoke = {
    nondet noticed = Set(true, false).oneOf()
    all {
      not(s.revoked),
      s' = endCredential(s, { ...s, revoked: true, credential: 0 }, noticed),
    }
  }

  pure def older(age: int): int = if (age >= 0 and age < OLD) age + 1 else age

  action Tick = s' = { ...s,
    launch: { ...s.launch, wait: if (s.launch.wait > 0) s.launch.wait - 1 else 0 },
    instances: s.instances.keys().mapBy(i => {
      val instance = s.instances.get(i)
      { ...instance,
        checked: older(instance.checked),
        pong: older(instance.pong),
        ping: older(instance.ping),
        lease: older(instance.lease) }
    }) }

  action step = any {
    CreateLaunch, RetryLaunch, Boot, Redeem, Connect, LoseConnection, Recheck, PodPings, HostPongs,
    Terminate, Revoke, Tick,
  }

  action progress = any { Boot, Redeem, Connect, Recheck, PodPings, HostPongs, Tick }

  /// 随机重放用：解绑之后无事可做，因此让它少发生。
  action walk = any { step, progress, progress, progress }

  // ---------------------------------------------------------------- 性质

  /// 任一时刻至多一个实例可以认领新的副作用，哪怕旧实例失联却仍在运行。
  invariant atMostOneInstanceClaims = s.instances.keys().filter(i => mayClaim(s, i)).size() <= 1

  /// 磁盘来自旧备份时，第一个真正跑起来的实例必须按灾备方式启动，不论中间有几次没有兑换的授权。
  invariant staleVolumeIsRecovered = not(s.startedOnStaleVolume)

  /// 解绑或换代之后，旧凭证最多再续租一个传播上界；到期后只有当前凭证的实例还能认领。
  invariant endedInstanceStopsInTime = s.instances.keys().forall(i => {
    val instance = s.instances.get(i)
    mayClaim(s, i) implies instance.checked < OLD
  })

  // ---------------------------------------------------------------- 活性性质（TLC）

  /// 只要时钟持续推进，一旦解绑，所有实例最终都无法再认领副作用，且从此永久停止。
  temporal revokedEventuallyStopsClaiming =
    Tick.weakFair(s) implies (s.revoked leadsTo always(s.instances.keys().forall(i => not(mayClaim(s, i)))))
}

module launch {
  import launchProtocol(INSTANCES = Set("i1", "i2", "i3", "i4"), MAX_GRANTS = 6).*

  /// 穷举检查用：旧实例、新实例各一个，外加一次没有兑换的授权。
  action initExhaustive = s' = initialState(Set("i1", "i2"), 3)

  /// 活性检查用：两实例与两次授权（全量 3 次授权的安全穷举仍走 initExhaustive）。
  action initLiveness = s' = initialState(Set("i1", "i2"), 2)
}
