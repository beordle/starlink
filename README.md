# `@starlink/workspace` — AMG `v6.0` (SSOT 领域内核 + `Starlink-Forward` 多集群反向隧道织网 + `t3code` 原生 `effect-acp` 真多进程参考实现)

本工作区将 **AMG `v6.0` 领域与同步协议内核**、**`Starlink-Forward` 多集群反向隧道与四级流控织网** 以及 **`t3code` 原生 `packages/effect-acp`（`Effect v4` 双向 ACP v1/v2 引擎）** 完整合体为可直接运行验证的七包参考实现，并附带合并后的终版总规范 `docs/agent-messaging-gateway-unified-spec-v6.0.md`。

## 七包架构

1. **`packages/gateway-contracts`**：纯 TypeScript 领域、线帧与多集群四元组/流复用契约（**零 `effect` / `ws` 依赖红线**，`test/architecture.test.ts` 守护：各包只能导入自己声明的依赖）。
2. **`packages/tunnel-forward`**：`Starlink-Forward` 反向隧道核心库（`Effect v4` 控制面 + **零 Fiber 分配同步 `Uint8Array` 热路径**）：
   - `OnDemandForwardPool`（100 并发冷请求单飞合并为 1 次拨号、部分/全取消隔离、`60s ± 20%` 空闲自动释放回 `0` 连接）；
   - `TunnelBackoffController` & `LayeredGatewayAdmissionGate`（`W >= N / R` 机群首波散列、`>= 60s + >= 2 Pongs` 稳定度重置、`Retry-After` 下限、`429` 租户 / `503` 池双层令牌桶）；
   - `FourTierStreamMux` & `PodMemoryBudget`（`16KiB` 切片、`3:1` 交互优先轮转、读得慢则反压到对端、停滞 `120s` 才单流重置、`2MiB` 隧道 / `512MiB` Pod `80% -> 65%×30s` 批流削峰、断链**零自动重放** `OUTCOME_UNKNOWN / STREAM_INTERRUPTED`）；
   - `transport.ts`（与 WebSocket 无关的隧道传输接口：流、短消息、断线事件）与它的首个实现 `webSocketTunnel.ts`（二进制帧、双向额度、心跳）；
   - `MultiClusterDirectory` & `WorkerActiveConnectionFence`（`(clusterId, gatewayId, bootId, connId)` 四元组路由、心跳 **`0` Redis 写**、CAS 注销、Redis 主从回滚 `A -> B -> A` 免疫与路由自愈）；
   - `BidirectionalHeartbeatMonitor`（`20s ± 10%` 双向探测，2 次丢 `Pong` 掐断半开连接）、`PodDrainStateMachine`（K8s `105s` 四阶段幂等摘流）、`ByomSecurityGate`（跨租户与内网 Pod IP SSRF 拦截、零敏感载荷脱敏审计）。
3. **`packages/effect-acp`**：直接引入 `t3code` 的纯 `Effect v4` ACP v1.21 + v2 alpha.3 双向协议引擎与官方测试桩 `test/fixtures/acp-mock-peer.ts`。
4. **`apps/agent-gateway`**：云端轻网关进程（`bin.ts`），集成 `POST /v1/ws-tickets`（须带访问令牌）、`WS /northbound`、`/v1/agent-enrollments`（宿主机配对）、`WS /southbound/control`（双向 `SOUTH_PING/PONG` + `SOUTH_PUB_ACK` + `ENSURE_FORWARD_TUNNEL`）、`WS /southbound/data`（按需 `Forward` 池）与 **`ALL /a/{agentId}/*` 实时 HTTP Endpoint 反向代理**（`endpointProxy.ts`：前置鉴权/防 SSRF/禁 HTML `406`，请求与响应边收边转，支持大文件、SSE 与 WebSocket 升级）。
5. **`packages/agent-host-runtime`**：Agent 宿主守护进程（`bin.ts`），`1 + 0` 稳态南向连接（常驻 `Control` + 按需单飞 `Data`，何时空闲关闭由网关决定）、`--endpoint-origin` 指定的本机 HTTP 服务转发、`deferPublicationAck`（凭网关 `SOUTH_PUB_ACK` 推进 `published_pts` 与 `push_outbox`，免疫 TCP 半开黑洞）、14 表 SQLite WAL `EventSink` 与 `T3EffectAcpProvider`（含 `fs.realpathSync` 工作区沙箱）。
6. **`packages/gateway-client-runtime`**：客户端 唯一持有连接的 Supervisor（`connectionSupervisor.ts`，断线退避重连、后台 `30s` 停止重连、`150ms` 亮屏竞速）、本地发件箱（`outbox.ts`，指令先落盘再按会话顺序发送）、`1s` 静默探活、Schema `410` `RowStore`、跨离线空洞分页与 UTF-8 流缓冲环。
7. **`packages/gateway-testkit`**：跨进程启动器、`t3StatefulAcpPeer.ts`（支持 `session/cancel` 与 `session/resume`）与 `t3TranscriptReplay.ts`。

此外，“大脑操作另一台机器”（规范 §6.7）由三个包实现：

- **`apps/machine-connector`**：在每台机器上运行，验证来访的大脑，并为每个大脑单独启动一个 `codex exec-server`。
- **`packages/machine-link`**：大脑一侧的本机入口，负责领票并连到机器。
- **`packages/device-identity`**：宿主机与机器共用的密钥文件、配对与进程锁。

**`apps/cloudfs-metadata`** 保存云端大脑的数据目录：哪个实例能写、当前版本由哪些数据包组成。数据包本身在对象存储里。它的数据库丢失后，大脑数据无法还原，须单独备份。

**`apps/vmia-node`** 在一台 Linux 服务器上启动和停止大脑，是唯一调用 vmia 的地方。每个大脑有自己的 cgroup 和系统用户，只能访问公网和明确允许的内部地址。需要 root、cgroup v2、`nft` 和 `setpriv`。每个执行过任务的大脑约占 315 MB 内存，没有执行过的约 105 MB。大脑镜像这样构建（需要 docker），输出镜像摘要：

```bash
sudo sh apps/vmia-node/image/build.sh /var/lib/starlink/images
```

## 客户端鉴权

网关只验证账号系统签发的短期 JWT 访问令牌，不签发、不保存用户凭证。启动时必须指明账号系统，否则拒绝启动：

```bash
node apps/agent-gateway/bin.ts --db gateway.sqlite --port 8080 \
  --auth-jwks https://identity.example/jwks.json --auth-issuer https://identity.example --auth-audience agent-gateway
```

令牌的 `sub` 是账号，`scope` 是以空格分隔的权限：`agent.read`（读取与推送）、`agent.write`（提交、撤回、停止）、`agent.approve`（回应审批）、`agent.endpoint`（访问 `/a/{agentId}/*`）、`agent.manage`（批准配对、解绑 Agent）。每个 RPC 需要哪个权限见 `packages/gateway-contracts/clientAuth.ts`。

SDK 通过 `accessToken: () => Promise<string>` 向应用索取令牌，拨号时使用，并在到期前于连接内续期。

## 离线提交（规范 §7.4）

`submitMailboxCommand` 先把指令存进本机发件箱，再发送。没有网络时它返回 `queued_on_device`，联网后 SDK 自动按会话顺序送出，应用不需要重试。

- 创建 SDK 时必须传 `dbDir`，排队的指令才能在 App 重启后保留；不传则只存在内存里。
- 启动后调用一次 `connect()`，上次没送出的指令随连接一起发送。
- 界面从快照的 `outbox` 显示仍在本机的指令：`queued`、`sending`、`unconfirmed`（可能已送达，联网后核对）、`rejected`（不会再发送，附原因）。
- `cancelPendingMailbox` 撤回指令，也用来清除 `rejected` 的记录。`queued` 的离线也能撤回，保证不执行；`sending` 和 `unconfirmed` 的不能撤回（`OUTBOX_DELIVERY_UNKNOWN`），界面应只提供“停止”，即提交 `turn.interrupt`。
- 审批必须联网，不会排队。停止的有效期是 15 分钟，App 重启后作废。

## 宿主机登记与鉴权（规范 §6.6）

每台 Agent 用一对密钥证明身份：私钥只在宿主机上，网关只保存公钥。首次使用先配对：

```bash
node packages/agent-host-runtime/bin.ts enroll --gateway https://gateway.example --db host.sqlite
```

终端显示配对码与密钥指纹；在 App 中核对指纹并批准后，还要在这台电脑上确认批准者的账号，之后才会激活。无人值守时以 `--expect-account <accountId>` 事先指定账号。完成后启动：

```bash
node packages/agent-host-runtime/bin.ts --gateway https://gateway.example --db host.sqlite --workspace ~/work
```

- 网关以 `--public-url` 指明自己的对外地址，须与宿主机的 `--gateway` 一致，否则签名不被接受；除本机调试外必须是 https。
- 私钥保存在 `~/.local/state/starlink/host-keys/`（仅所有者可读），可用 `--key-file` 改变位置。不要把它放进数据库备份。
- 每次南向连接都要对网关给出的随机数签名，没有关闭鉴权的开关。密钥每 90 天自动轮换。
- 解绑：`DELETE /v1/agents/{agentId}`。升级到本版本后，已有机器都要重新配对，因为原来的归属是自报的。机器会登记为新的 Agent：本机会话保留，未完成的任务等用户确认；原 Agent 信箱里尚未派发的指令不会转移。

### 云端托管：一次性启动授权

云端实例由编排方授权，不走配对。网关以 `--orchestrator-jwks`、`--orchestrator-issuer`、`--orchestrator-audience` 指明编排方，签发方与受众须和账号系统不同；不配置则没有这组接口。

1. 编排方创建 Agent：`POST /v1/agents`（`requestId`、`accountId`、`displayName`）。
2. 每次启动、唤醒、迁移或恢复之前：`POST /v1/agents/{agentId}/launches`（`launchId`、`previousInstance`、`dataOrigin`）。旧实例的密钥立即失效。只有确知旧实例已停止才能写 `terminated`，否则写 `unknown`，新实例会等 90 秒再接入，以免任务跑两遍。
3. 把返回的 `launchGrant` 写入新实例的 tmpfs，并启动宿主机：

```bash
node packages/agent-host-runtime/bin.ts --gateway https://gateway.example --db /data/host.sqlite --workspace /data/work \
  --launch-grant-file /run/starlink/grant --key-file /run/starlink/key.json
```

做内存快照之前先向宿主机发送 `SIGUSR2`，等它输出 `HOST_SNAPSHOT_READY` 再拍摄，拍摄之后才签发下一份授权。

### 让 Agent 在另一台机器上执行（规范 §6.7）

宿主机只负责对话与决策（大脑），命令和文件操作发往另一台机器。目前只支持 Codex，大脑与机器须安装**同一版本**的 Codex。

1. 在机器上配对并运行，批准方式与宿主机相同：

```bash
node apps/machine-connector/bin.ts enroll --gateway https://gateway.example
node apps/machine-connector/bin.ts --gateway https://gateway.example --codex /path/to/codex
```

2. 大脑以 `--exec-on machine` 启动：

```bash
node packages/agent-host-runtime/bin.ts --gateway https://gateway.example --db host.sqlite --workspace ~/brain \
  --exec-on machine --acp-cmd codex-acp --codex /path/to/codex
```

3. 用带 `agent.manage` 权限的令牌绑定：`PUT /v1/agents/{agentId}/machine`（`machineId`、机器上的绝对路径 `workspaceDir`）。`GET /v1/machines` 列出机器，`DELETE /v1/agents/{agentId}/machine` 解除绑定，`DELETE /v1/agents/{machineId}` 解绑整台机器。

- **绑定等于允许这个 Agent 以运行 `machine-connector` 的系统用户身份执行任何命令**，工作目录不是安全边界。
- 一台机器可供多个 Agent 使用；同一目录默认只给一个，要共用须传 `shareWorkspace: true`，文件冲突由使用者自行处理。
- 机器连不上时工具调用会失败，命令不会改在大脑里执行。
- 网关有多个副本时，须以 `--machine-ticket-key` 共用同一把票据密钥。
- 大脑能直接访问到机器时，可以在机器上开启直连，执行流量就不经过网关；连不上会自动改走网关，规则和权限不变：

```bash
node apps/machine-connector/bin.ts --gateway https://gateway.example --codex /path/to/codex \
  --direct-url https://box.example:7443 --direct-listen 0.0.0.0:7443 --tls-cert cert.pem --tls-key key.pem
```

  证书须被大脑所在的系统信任。由反向代理（例如 Tailscale、Caddy）负责 TLS 时，只监听 `127.0.0.1`，不需要证书参数。大脑的日志以 `MACHINE_CONNECTED` 说明走的是哪条路。
- 机器在 Linux 以外的系统上运行时，用 `setsid` 脱离的后台命令在解绑后可能残留。

### 自动启停云端大脑

**`apps/agent-orchestrator`** 决定哪台 Agent 的大脑应当运行、在哪个节点上运行：有消息时唤醒，空闲 10 分钟后休眠。它只读取网关的判断，节点主动连到它，所以节点不需要公网地址。

1. 生成密钥，按 `apps/agent-orchestrator/bin.ts` 中的 `OrchestratorConfig` 写好配置（权限 0600），把公钥交给网关的 `--orchestrator-jwks`，再启动：

```bash
openssl genpkey -algorithm ed25519 -out orchestrator.pem
node apps/agent-orchestrator/bin.ts jwks --config orchestrator.json > orchestrator-jwks.json
node apps/agent-orchestrator/bin.ts --config orchestrator.json
```

2. 在每台节点上放好镜像，按 `apps/vmia-node/bin.ts` 中的 `NodeConfig` 写好配置。访问令牌由编排方生成：

```bash
node apps/agent-orchestrator/bin.ts node-token node-1 --config orchestrator.json
sudo node apps/vmia-node/bin.ts --config node.json
```

3. 用带 `agent.manage` 权限的令牌创建 Agent：编排方的 `POST /v1/cloud-agents`（`requestId`、`displayName`），再照上一节绑定机器。

- 模型凭据写在编排方配置的 `engineEnv` 里，以环境变量交给 Codex，目前所有大脑共用一份。
- 只能运行一个编排方进程；它停机时，运行中的大脑和消息收发不受影响。
- 解绑 Agent 后大脑立即停止；它的数据再保留 7 天（`dataRetentionMs`），然后从对象存储删除，无法恢复。

### 开放本机的 HTTP 服务

宿主机以 `--endpoint-origin http://127.0.0.1:3000` 启动后，持 `agent.endpoint` 权限的令牌即可经 `https://<网关>/a/{agentId}/...` 访问这个服务，路径还须在该 Agent 的白名单内。大文件、SSE、上传和 WebSocket 都是边收边转，没有总大小上限；单条流最长 1 小时（规范 §9.6）。主域名不返回 HTML，因此还不能直接用浏览器打开 Agent 上的网页。网关与宿主机须一起升级：版本不一致时这一功能返回 `ENDPOINT_PROTOCOL_MISMATCH`，其他功能不受影响。

## 升级

顺序固定为先网关，后宿主机与 App；网关支持当前与上一个协议版本（规范 §5.5）。

- **网关**：直接滚动升级。新副本迁移控制库后，旧副本自动停止写入、摘除就绪并断开连接，由对端重连到新副本。
- **宿主机**：先发送 `SIGUSR1`，等它输出 `HOST_DRAINED` 再结束进程、启动新版本，正在执行的任务就不会被打断；等待审批的任务也要先处理完。直接结束进程时，在途任务会标为“结果不明”，由用户决定是否重试。云端托管在排空之后再发 `SIGUSR2`。
- 同一份数据只能有一个宿主机进程，旧进程没退出时新进程会以 `HOST_DATA_IN_USE` 退出。
- 回滚宿主机程序不能沿用新版本的数据库；用升级前的备份回滚，须按灾备恢复处理。

## 一键运行全量验收

需要 Node.js `>= 22.19`。仓库是 npm workspaces：每个包在自己的 `package.json` 声明运行时依赖，根目录只放工具链与跨包测试的依赖。

```bash
npm ci
npm run mock          # 全 mock 演示：不需要账号、服务器或模型，几秒走完唤醒、执行、节点断电、换节点、删数据
npm run typecheck     # TypeScript 5.9.3 --strict --noUncheckedIndexedAccess (0 errors)
npm test              # S0-2..S0-4 真三进程 E2E (3/3) + VF1..VF10 Starlink-Forward 故障注入与实时代理 (10/10) + 隧道池 (2/2) + 包边界与平台接口 (3/3) + 连接 Supervisor (13/13) + 信箱派发与定序 (14/14) + 宿主机信箱与到期 (4/4) + 升级 (4/4) + 客户端发件箱 (16/16) + 客户端鉴权 (7/7) + 宿主机登记与鉴权 (16/16) + 云端启动授权 (12/12) + Endpoint 流式转发 (13/13) + 隧道传输固定场景 (4/4) + 属性测试 (10/10) + 大脑与机器 (14/14) + 唤醒判断 (7/7) + cloudfs 元数据 (3/3) + 编排 (4/4) + 数据删除 (4/4) + 镜像打包 (1/1) + 全 mock 整链路 (4/4，另有随机故障 1 项) -> 169/169 PASS
sudo env "PATH=$PATH" npm run test:linux   # 节点程序：真实的 cgroup、系统用户与防火墙，vmia 用替身 (4/4)
npm run test:probes   # B1..B32 四轮分布式/多租户安全/ACP沙箱/半开连接对抗探针 -> 32/32 OK（`-- --shard=1/3` 分片，`-- B11` 单跑）
npm run test:model    # 用 specs/ 的模型生成操作序列，在真实账本、派发器与宿主机内核上重放并逐步比对
npm run verify:model  # 逐个模型穷举检查协议性质，约 4 分钟，需要 Java 17
npm run verify:proofs # 用 Lean 检查 specs/proofs/ 里的证明，约 4 分钟；首次要构建 Lean 的依赖，约一刻钟、5 GB
```

`test:model` 失败时会输出种子和完整的动作序列，用 `QUINT_SEED=0x…` 重现；`QUINT_TRACES` 调整序列条数。模型是协议的可执行版本，各自的范围见规范 §6.2 第 6 条，改动协议规则时先改它。`verify:model` 只说明小规模场景里没有反例；`verify:proofs` 证明的性质对任意规模、任意多步都成立，目前有数据删除、编排、信箱与网络四个模型。改了这四个模型的规则，证明会随之失效，须一并改好。首次运行会从 GitHub 下载 Quint 的模拟器与模型检查器。`test:model` 的各个文件并行运行，因此先单独运行一次模拟器，让下载只发生一次。

### 全 mock 世界

`apps/simulation` 让整套生产代码在一个进程里运行，外界全部换成替身：虚拟时间、内存网络、假的 Codex、vmia 与对象存储（规范 §11.6）。

- `npm run mock -- --seed 7`：换一组网络延迟，走一遍演示。
- `test/simulation.test.ts` 是固定场景；`test/simulation.property.test.ts` 随机安排任务与故障（崩溃、断电、断网），检查命令不重复执行、数据不误删、任务都有结局。
- 新增会访问外界的代码时，时间、随机数、网络与子进程一律从 `@starlink/platform` 取得，否则架构测试会失败。

### 属性测试

`test/*.property.test.ts` 用 [fast-check](https://fast-check.dev) 生成输入，并决定异步事件的先后（`test/support/interleaving.ts`），时间由 `TestClock` 推进。

- 合并门禁用固定种子，结果稳定；`property-explore.yml` 每晚用随机种子多跑 50 倍，寻找新的交错。
- 失败信息会给出收缩后的最短步骤，以及 `seed` 与 `path`。重放：

```bash
FC_SEED=<seed> FC_PATH=<path> node --test --test-name-pattern="supervisor 属性" test/connection-supervisor.property.test.ts
FC_SEED=random FC_RUNS_FACTOR=50 npm run test:properties   # 本地探索
```

找到的问题修复后，应把最短步骤写成固定场景的回归测试。
