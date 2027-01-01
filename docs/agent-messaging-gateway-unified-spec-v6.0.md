# Starlink 大规模 Agent 消息网关与多集群反向隧道织网（AMG + Starlink-Forward）：统一架构、领域建模、流控与同步协议终版规范

- **文档版本**：v6.4（在 v6.3 之上增加**云端编排**（§6.7）：大脑在 vmia 里运行，命令在另外的机器上执行；已实现“大脑经网关或直接操作另一台机器”与“何时需要大脑运行”的判断，见 §6.7 第 9 点。v6.3 在 v6.2 之上把 **Agent Endpoint 改为真正的流式转发**，并抽出与 WebSocket 无关的传输接口（§9.6）；慢消费者由“5 秒重置”改为反压到 Agent（§9.4）；空闲关闭只由网关负责（§9.2）。v6.2 在 v6.1 之上增加**宿主机登记与南向鉴权**（§6.6），以 Host 密钥签名取代 HMAC 拨号票据。v6.1 在 v6.0 之上修订三处设计：**按会话定序的信箱与停止/审批快车道**（§6.2）、**信箱归属与 Cell 切换**（§6.4）、**不做端到端加密及其明文边界**（§6.5）。代码已落实 §6.2 的定序与快车道，以及 §6.6 的宿主机登记与南向鉴权；§6.4 与信箱正文静态加密（§6.5）尚未落实，契约与 Schema 差异见 §6.1 末尾，验收项状态见 §12.1）
- **v6.0 基线说明**：**AMG 领域内核 + `Starlink-Forward` 多集群反向隧道织网 + `Effect v4` 真多进程异步运行时终版合体规范**：在 `v5.3` 纯 SSOT 领域与同步协议闭环基线［`T01–T133` 133/133 全绿 + `224/224` 历史对抗探针全绿］之上，完整合入 **`Starlink-Forward` 大规模反向隧道与流复用工程设计**［`1` 条常驻 `Control/Notify` + `0..1` 条按需单飞合并 `Data/Forward`（空闲 `60s ± 20%` 自动回收回 `0`）、`N/R` 机群重连抖动窗口与 `>= 60s + >= 2 Pongs` 稳定度重置规则、`429` 租户 / `503` 池双层准入令牌桶、零 Fiber 分配同步 `Uint8Array` 四级流控（`16KiB` 切片 · `64KiB / 5s SLOW_CONSUMER` 单流熔断 · `2MiB` 单隧道 · `512MiB` 单 Pod `80% -> 65%×30s` 批流削峰）与断链**零自动重放**（`OUTCOME_UNKNOWN / STREAM_INTERRUPTED`）、多集群 K8s `Home Cell + Edge` 拓扑与 `(clusterId, gatewayId, bootId, connId)` 四元组路由目录（心跳 `0` Redis 写 + `Lua` CAS 注销 + Redis 主从回滚 `A -> B -> A` 免疫的 Worker 单串行点 `WorkerActiveConnectionFence`）、双向 `20s ± 10%` `SOUTH_PING/PONG` 半开黑洞检测 + **`SOUTH_PUB_ACK(ackedPts, ackedPushIds)` 发布确认水位保护**、K8s `105s` 四阶段幂等优雅摘流状态机 `PodDrainStateMachine`、以及 BYOM `HMAC-SHA256` 一次性 `challengeNonce` 拨号票据与零敏感载荷脱敏审计门禁 `ByomSecurityGate`］，并在 **`@starlink/workspace` 七包 `Effect v4`（`effect@4.2.3`）+ `t3code` 原生 `effect-acp` 真多进程参考实现**中全部落地跑绿：**`S0-1..S0-4` 真三进程 + `SIGKILL` E2E `4/4` 全绿**、**`VF1–VF10` `Starlink-Forward` 故障注入与实时 HTTP Endpoint 反向代理 E2E `10/10` 全绿**、**`B1–B32` 四轮分布式/多租户安全/ACP 沙箱对抗探针 `32/32` 全绿**、TypeScript 5.9.3 `--strict` 零错误
- **设计模式**：Greenfield（从零设计，彻底替代基于云主机运维通道 WebSocket/PTY 直连本机端口与虚拟 HTTP 代理的传统链路，统一云端托管 VM/容器与 BYOM 自有 Mac/内网机接入）
- **目标读者**：架构评审专家、独立评审 Agent（如 Claude / Codex）、移动端/网关/多集群基础设施/Agent 运行时研发工程师
- **技术栈与控制面/数据面分层铁律**：
  - **控制面与状态机（Control Plane）**：全栈 **TypeScript + `Effect v4` 核心运行时**（`Clock / TestClock`、`Deferred`、`Semaphore`、`Fiber`、`Scope`、`Layer`，网关基于 Node.js / Bun + `uWebSockets.js`），传输层（WebSocket / WebTransport / HTTP/2 Connect / 集群内 gRPC）严格封装在可替换 `Effect Layer` 之下，领域内核 `100%` 传输无关；
  - **字节流热路径（`Forward` Data Plane）**：严格采用 **零 Fiber 分配的同步 `Uint8Array` 热路径**（`FourTierStreamMux.pushChunkSync / drainScheduledSlicesSync`，单 `chunk` 禁止创建 `Effect.gen` / `Promise` 或做二次 JSON 编解码，杜绝大吞吐下 V8/JSC GC 抖动；且因 `Control` 与无状态 `Forward` 协议彻底解耦，未来千万级并发下可无感将纯字节转发池替换为 Rust/Go 而不触碰任何业务状态机）；
  - **存储与协调层**：**区域/单元内传统 Redis**（仅在连接建立/断开与 `Gateway` 进程续租时写，**Worker 心跳 `0` Redis 写**；明确不绑定 Cloudflare Durable Objects，确保多区域 K8s 集群（EKS / GKE / 自建 K8s）原生落地）+ **控制面 SQL（单机 SQLite WAL / 生产 PG·MySQL）** + **Agent 端本地 SQLite WAL** + **客户端 `expo-sqlite` / IndexedDB**。

---

## 目录

1. [背景、核心设计取舍与产品能力边界](#1-背景核心设计取舍与产品能力边界)
2. [源码级参考溯源与取舍台账（Provenance & Trade-off Ledger，含 `Starlink-Forward` 合体对照）](#2-源码级参考溯源与取舍台账provenance--trade-off-ledger)
3. [总体系统拓扑、多集群 K8s `Home Cell` 架构、SSOT 归属与七包工程结构](#3-总体系统拓扑ssot-单一真源归属与五包工程结构)
4. [领域建模、五类权威代次、`CommandPolicy` 与 Wire 压缩（`packages/gateway-contracts`）](#4-领域建模五类权威代次commandpolicy-与-wire-压缩packagesgateway-contracts)
5. [Agent 端权威运行时：`EventSink`、`RunAttempt`、`EffectOutbox`、`SOUTH_PUB_ACK` 与三层引擎适配（`packages/agent-host-runtime`）](#5-agent-端权威运行时eventsinkrunattempteffectoutbox-与三层引擎适配packagesagent-host-runtime)
6. [云端轻网关：`Durable Command Mailbox`、一次性票据、宿主机登记、削峰与路由（`apps/agent-gateway`）](#6-云端轻网关durable-command-mailbox一次性票据宿主机登记削峰与路由appsagent-gateway)
7. [客户端运行时：物理分库 `RowStore`、显式空洞与 150ms 亮屏竞速重连（`packages/gateway-client-runtime`）](#7-客户端运行时物理分库-rowstore显式空洞与-150ms-亮屏竞速重连packagesgateway-client-runtime)
8. [端到端差分同步、64KiB 帧预算、旁路输出与系统通知（含 iOS 灵动岛聚合）](#8-端到端差分同步64kib-帧预算旁路输出与系统通知含-ios-灵动岛聚合)
9. [`Starlink-Forward` 多集群反向隧道织网：`1+0` 按需建连、`N/R` 机群防雪崩、四级流控、Redis 回滚免疫、`105s` 优雅摘流与 BYOM 安全规范](#9-南向控制数据双通道反向连接与-agent-endpoint-安全规范)
10. [关键分布式陷阱与防御机制速查表（供 Reviewer 重点挑刺，#1–#35）](#10-关键分布式陷阱与防御机制速查表供-reviewer-重点挑刺)
11. [基于 `Effect v4` 的传输无关 `Layer` 架构、JS 控制面/数据面性能纪律与五层全自动化测试基座](#11-基于-effect-ts-的可替换-layer-架构与五层全自动化测试基座学习-t3code-工程精髓)
12. [全量协议一致性与故障注入验收矩阵（`T01–T195` + `S0-1..S0-4` + `VF1–VF10` + `B1–B32`）与收敛研发优先级](#12-协议一致性验收矩阵t01t193与收敛研发优先级)

---

## 1. 背景、核心设计取舍与产品能力边界

### 1.1 要解决的核心问题
Starlink 需要一套面向移动端 App（主消费端）及 Web / Desktop 的**大规模 1v1 多 Agent 消息与控制基础设施**（一期明确不做多人/多 Bot 群聊，每个会话归属 `1 accountId × 1 agentId`，同一用户的多台终端共享该账号视图）。

被替代的传统方案通过云厂商运维通道（Cloud Ops Tunnel / SSH-PTY Proxy）建立到云主机本地端口的虚拟通道，存在六大根本瓶颈：
1. **死绑特定云厂商托管 VM**：个人电脑（Mac/PC）、公司内网开发机、第三方云/本地容器无法接入，且受云 API QPS 配额制约；
2. **哑管道无离线投递**：机器休眠或进电梯弱网闪断即失败；iOS App 切后台数秒即冻结网络，无法实现“手机发完任务立即锁屏离开”；
3. **无后台锁屏通知闭环**：手机断连后，耗时任务完成或卡在危险操作审批时无法通过 APNs / FCM 精准唤醒用户；
4. **多 Agent 建链爆炸**：用户名下有 10~20 个 Agent 时，无法维持 20 条独立隧道实时监听未读与状态；
5. **代理大流量队头阻塞**：大体积输出或文件传输与聊天控制包混跑，弱网上行下点“停止/审批”严重卡死；
6. **无端到端幂等与万级列表支撑**：弱网重试易触发工具副作用二次执行；旧 Expo 端整树 `JSON.stringify` 单行写 SQLite 在长历史下严重掉帧。

### 1.2 核心架构路线：无聊天历史库轻网关 + `Durable Command Mailbox` + Agent 本地唯一权威
在架构权衡中，我们排除了两种极端：
- **排除“重网关中心库模型”**（网关用 MySQL 存全量会话与聊天历史）：虽然离线漫游最省事，但会让网关背上沉重的数据库写入锁竞争，且导致“云端消息库”与“Agent 本机原生引擎历史”产生复杂的双真源冲突。
- **排除“纯无状态穿透模型”**（如 T3 Connect 仅做隧道直连，云端零指令暂存）：一旦用户的个人 Mac 合盖离线（或云实例休眠），手机发完消息切后台就丢失，且手机端需为每台机器建独立 WebSocket。

**本方案定型的折中架构**：
1. **Agent 端（`agent-host-runtime`）是会话目录、消息顺序（`convSeq` / `pts`）、执行状态与原生引擎绑定的唯一写入权威**（单机 SQLite `EventSink`）。
2. **云端网关（`apps/agent-gateway`）绝不存储永久聊天历史大表**，仅持久化极轻的控制面数据：**Agent 注册与租约表**、**信箱归属表**（§6.4）+ **消费即焚的可靠离线命令信箱（`Durable Command Mailbox`）**（暂存尚未被离线 Agent 领取的客户端指令信封，Agent 上线领走落盘后立即物理删除正文，仅保留 30 天极轻幂等墓碑）。
3. **协议前向预留**：因每个 Agent 产出的已是标准单向 `(eventLogId, pts)` 提交批次流，未来若特定商业版需要“关机个人电脑跨全新设备只读漫游历史”，仅需在云端挂载一个只读订阅消费者（`Cloud Read-Only Replica`），无需改动网关核心与同步协议。

### 1.3 两种部署模式的诚实产品承诺矩阵

| 用户场景 | 模式 1：`Local-Hosted Agent`（个人合盖 Mac / 公司内网机） | 模式 2：`Cloud-Managed Agent`（Starlink 云端常驻或 Scale-to-Zero 休眠实例） |
| --- | --- | --- |
| **数据与大附件存储边界** | **会话历史数据库与 `>4KiB` 附件权威存储保留在用户自有设备**（本地 SQLite WAL + 本地 Blob 目录）；跨端消息经网关实时转发，离线待投递文本指令在云端信箱限时保存（消费或撤回即删正文），云端不建永久聊天历史库。**当前协议下网关能看到经过它的命令与消息明文**，未投递正文在信箱中最长保留 7 天；不提供端到端加密，保护措施与对外说法见 §6.5 | 实例挂载持久云块存储 SQLite WAL + 云端 S3/R2 `BlobRef`（可选开启 Litestream 异步灾备） |
| **Agent 离线时：常用手机查历史** | ✅ **秒开**手机本地 `expo-sqlite` 已缓存的会话列表与看过的消息正文 | ✅ 已缓存秒开；点击未缓存旧会话时网关**自动触发唤醒休眠实例**并在数秒内拉回完整历史 |
| **Agent 离线时：换全新手机首次登录** | ⚠️ 离线 Mac 显示“设备离线（上线后同步历史）”，**首版明确不承诺关机本机在全新无缓存设备上的历史漫游** | ✅ 网关自动唤醒休眠云实例并下发热窗 Top 50 与历史消息 |
| **Agent 离线 24h：手机发纯文本任务后立即锁屏/杀后台/卸载 App** | ✅ **可靠受理 + 多端可见可撤回**：指令持久化入云端 `Durable Command Mailbox`，Web/平板打开实时可见排队气泡并可撤回，Mac 24h 后开盖自动领走执行 | ✅ **可靠受理 + 自动唤醒**：指令入 `Durable Command Mailbox` 并立即触发休眠云实例开机领单执行 |
| **Agent 离线期间：手机发送带图片/大文件（`>16KiB`）消息** | ⚠️ **物理边界明确**：本地附件不上传云存储，离线 `Mailbox` 拒绝未上传本地附件（`OFFLINE_LOCAL_ATTACHMENT_UNSUPPORTED`），带本地附件草稿留存当前手机待两端同时在线直传 | ✅ **完全支持**：附件先直传云端 S3/R2 生成 `BlobRef(cloud-object)`，再携轻量引用入 `Durable Command Mailbox` |
| **单个 K8s 集群或可用区故障时，已受理的离线指令** | ✅ **不丢失**：信箱在返回“已受理”前已同步写入另一可用区，备 Cell 接管同一份信箱继续投递（§6.4） | ✅ 同左 |
| **整个地域不可用时，已受理的离线指令** | ⚠️ **可靠受理的明确例外**：跨地域复制是异步的，最近一小段时间内受理的指令可能不在备地域。原设备仍保留副本时自动补投；**若 App 已卸载，则无法找回**。备地域中恢复出的任务到达 Agent 后先等用户确认，不自动执行（§6.4） | ⚠️ 同左 |

---

## 2. 源码级参考溯源与取舍台账（Provenance & Trade-off Ledger）

> [!IMPORTANT]
> 本规范中的每一项核心机制均直接溯源并交叉核对过以下开源/内部工程源码，同时显式剔除了它们在移动多 Agent 弱网场景下的已知短板。

### 2.1 `pingdotgg/t3code`（`orchestration-v2`、`client-runtime`、`infra/relay`、`testkit/story`）
- **核对过的源码模块与本方案吸收项**：
  1. **单事务 `EventSink` 与分车道副作用信箱**（`docs/internals/01_architecture.md`、`apps/server/src/orchestration-v2/{EventSink.ts,EffectOutbox.ts,CommandReceiptStore.ts,ProviderRuntimeRecoveryService.ts}`、`persistence/OrchestrationEventStore.ts`）：
     - 采纳 `Orchestrator（纯函数零 I/O）→ 单数据库事务提交（events + 物化 projections + command_receipts + effect_outbox）→ 提交后按序 publishCommitted`；
     - 采纳 `(eventLogId, sequence)` 复合游标（防备份恢复序号重用）、`writeIfRunCurrent(runAttemptId)` 执行代次校验、`unlessNativeThreadOwned` 原生会话唯一归属校验；
     - 采纳 `PROCESS_BOUND_EFFECT_TYPES`（进程崩溃退役不盲目重放）与 `REPLAY_SAFE_EFFECT_TYPES` 二分法，以及 `EFFECT_LANES = ["control", "turns", "housekeeping"]` 控制快车道抢占与 `queueHeld` 异常冻结队列；
     - 采纳 `CommandOutputHub.ts`（实时终端输出彻底绕开 `EventStore`，单订阅者未消费增量超 `16KiB` 自动翻转为尾部覆盖帧 `replace`）。
  2. **多引擎能力声明、`Early Stop` 门控与崩溃次数熔断**（`docs/internals/03_providers.md`、`07_server-updates.md`、`packages/provider-core/src/server/ProviderAdapter.ts`）：
     - 采纳 `ProviderCapabilities` 声明式能力降级（严禁在编排层和 UI 硬编码 `providerKind` 分支，第三方 Agent 优先走标准 ACP 协议）；
     - 采纳 **`Early Stop` 中断门控**（收到引擎 `turn-started` 信号前暂存取消意图，防止在 Prompt 注册窗口期发原生中断卡死 CLI 会话）、**单 Run 连续崩溃恢复上限（3 次）** 与 **Launcher 父子进程快照试跑回滚自升级**。
  3. **移动端 150ms 亮屏竞速重连（Race Replacement）**（`docs/internals/09_connection-runtime.md`、`packages/client-runtime/src/connection/supervisor.ts` L70–L102）：
     - 采纳 App 从后台切回前台时“旧连接发探针满 `150ms` 未回即并行建新连接竞速、谁先应答留谁”以及“发请求后 `1s` 内整条连接无任何下行帧即刻探活”的移动端防假死机制。
  4. **一次性 WS 升级票据、慢库自动削峰与移动锁屏通知/灵动岛**（`docs/internals/04_environment-auth.md` L35–L39、`infra/relay/src/agentActivity/{AgentActivityPublisher.ts,agentActivityAlerts.ts,LiveActivities.ts,publishShedding.ts}`）：
     - 采纳 **短期一次性 `wsTicket` 升级**（WebSocket URL 零长效 Token）与逐 RPC Scope 鉴权；
     - 采纳 **`publishShedder` 慢库自适应削峰**（连续 3 次非核心状态写 >3s 即削峰 30s，每 30s 放 1 个探测请求自动恢复）；
     - 采纳 **2 分钟终态通知新鲜度窗口**（防陈旧完成态重放半夜震醒手机）、多 Agent 通知标题聚合与 **iOS 灵动岛（Live Activities）聚合态接口**。
  5. **纯 JSON 下的零二进制成本压缩**（`packages/contracts/src/{orchestrationV2ShellWire.ts,orchestrationV2IdTable.ts}`）：
     - 采纳编译期类型对齐的默认值/派生字段剥离策略与顶层 `ids: string[]` 重复 ID 字典化驻留（省 45%~60% 带宽且保持纯 JSON 可调试性）。
  6. **零 `sleep` 确定性单步仿真测试**（`docs/internals/15_testing.md`、`apps/server/testkit/story/{Story.ts,Runner.ts}`）：
     - 采纳内存 SQLite + 关闭后台守护线程单步驱动 `EffectWorker` 的测试基座（固化为 `packages/gateway-testkit`）。
- **相对 T3 Connect 的架构增强**：T3 Connect 要求手机为每台机器分别直连独立 Cloudflare Tunnel 且无聊天指令离线信箱；我们改为**北向单连接多路汇聚 20+ Agent + 云端 `Durable Command Mailbox`**。

### 2.2 大规模移动 IM 轻邮局增量同步模型（SyncKey / `STATE_SYNCWAIT` 范式）
- **吸收的经典移动 IM 同步范式**：中心接入层零聊天历史存储、单调序列号段持久化预分配、字节预算增量拉取、`STATE_SYNCWAIT` 单飞 0-RTT 直推阀门与在线焦点态解耦推送。
- **采纳与演进**：
  - 采纳中心网关不存永久聊天记录的“轻邮局”哲学、`maxBytes = 64KiB` 字节预算增量同步、号段上限先落持久库再内存分配（用于 `connectionGeneration` 零回退）、`STATE_SYNCWAIT` 单飞 0-RTT `NOTIFY_DATA` 直推阀门、`FRM_FIN` 换代/吊销毫秒级强关连接、`MOD_VOLAT_ATTR` 易失心跳；
  - **关键修正**：增加 `(eventLogId, ackedPts === prevPts)` 硬校验，并**将传输层 `SYNC_ACK` 与高优系统 Push 撤销解耦**（杜绝后台挂着的 Web 标签页自动回 ACK 吞掉手机锁屏审批通知）。

### 2.3 Telegram `Postbox / TDLib`、`getpaseo/paseo` 与渐进式副本涂屏模型
- **采纳与演进**：
  - 采用清晰的执行所有权租约边界与 `painted → syncing → live` 三阶段渐进涂屏相位；
  - 采用 Paseo / Telegram `Postbox` 风格的**行级 SQLite `RowStore` + 复合全序 B-Tree 索引 + 一等公民显式空洞表（`ChatListHole` / `TimelineHole`）+ `TDLib` `TooLongSnapshot` 热窗重置**替代传统移动端整树 JSON 单行写盘；
  - 通过 **单条目 `4KiB` 内联硬上限 + 单事务 `32KiB` 上限 + 单响应帧 `64KiB` 含信封硬上限** 彻底根治长历史重连时大包炸断中继的死循环。

### 2.4 `Starlink-Forward` 大规模多集群反向隧道与流复用织网双向合体
`Starlink-Forward` 专注解决十万级 Worker（云托管 VM + 自有机器 BYOM）反向隧道连接池、机群雪崩控制、字节流多路复用与 K8s 滚动发布工程问题，同时在文档中明确声明**“把持久幂等执行、结果查询与 Epoch 提交留给上层业务协议”**——这与 `AMG` 的领域层形成 **100% 严丝合缝的上下层拼图**：
- **从 `Starlink-Forward` 完整吸收并已在 `packages/tunnel-forward` 落地跑绿的五大生产机制**：
  1. **`1` 常驻 `Control/Notify` + `0..1` 按需单飞合并 `Data/Forward`（`OnDemandForwardPool`，`VF1`）**：99% 静默在线机器仅维持 **1 条** 极轻 `Control` 连接（省去闲置机器双倍 FD 与心跳开销）；当活跃 `Run` 启动流式输出或外部请求命中 `/a/{agentId}/*` 时，通过 `ENSURE_FORWARD_TUNNEL` 单飞合并拨号（100 个并发冷请求仅触发 **1 次** `Forward` 握手，部分调用方取消不误杀共享拨号，全部取消不留空转连接），活跃流归零后按 **`60s ± 20%`** 抖动空闲自动释放且**不计入退避失败次数**；
  2. **`N/R` 机群首波重连散列、`60s + 2 Pongs` 稳定度重置与双层令牌桶准入（`TunnelBackoffController` + `LayeredGatewayAdmissionGate`，`VF2`）**：拒绝“握手成功即清零 `failures`”的经典闪断风暴陷阱，要求连续 `READY >= 60s` 且收到 `>= 2` 次合法 `Pong` 才清零退避计数；`50,000` 台断连机器按 `W >= N / R` 独立种子均匀铺开，配合服务端 `Retry-After`（秒数或 HTTP-date，不受客户端本地 `cap` 截断）与 `429`（单租户桶）/ `503`（连接池握手前+注册后双桶）；
  3. **零 Fiber 分配四级流控与断链零自动重放（`FourTierStreamMux` + `PodMemoryBudget`，`VF3 / VF4`）**：`16KiB` 帧切片 + 交互流 `3:1` 加权字节轮转（大文件批流不饿死终端交互）+ 单流积压有上限，读得慢就反压到对端，停滞满 `120s` 才独立 `RST(SLOW_CONSUMER)` + 单隧道 `2MiB` + 单 Pod `512MiB`（`80%` 停止新批流，`<= 65%` 持续 `30s` 恢复）；物理隧道中途断开对已发上线的 `OPEN` **自动重放次数恒为 `0`**，确定性返回 `OUTCOME_UNKNOWN / STREAM_INTERRUPTED`，交由 `AMG` `getMailboxCommandOutcome / command_receipts` 幂等裁决；
  4. **多集群 `(clusterId, gatewayId, bootId, connId)` 四元组目录、心跳 `0` Redis 写与 Redis 回滚免疫（`MultiClusterDirectory` + `WorkerActiveConnectionFence`，`VF5 / VF6`）**：网关按进程续租 `(gatewayId, bootId)`（`SIGKILL` 重启换新 `bootId` 即刻使旧路由失效），Worker `20s ± 10%` 双向心跳完全在网关内存闭环（**`0` 次 Redis 写**），断连走 `(gatewayId, bootId, connId)` 条件 CAS 注销；Worker 本地通过单串行点先切 `activeConnSeq` 再发注册，即使 Redis 主从切换把路由从 `B` 回滚到仍存活的旧连接 `A`（`A -> B -> A`），`A` 仍 `100%` 拒绝新 `OPEN(STALE_ROUTE)` 并触发 `B` 自愈覆盖路由；
  5. **K8s `105s` 四阶段幂等摘流、BYOM 签名握手与开流门禁（`PodDrainStateMachine` + `ByomSecurityGate`，`VF7 / VF8 / VF9`）**：`preStop` 与 `SIGTERM` 共享同一幂等 `DRAINING` 截止线（`0s` 摘除 `readiness` 拒新升级/新 `OPEN` → `0~30s` 按活跃连接分批下发 `(earliestRedialAtMs, spreadMs, hardCloseAtMs)` → `30~75s` 排空存量流 → `75~90s` 对残余流发 `DRAIN_DEADLINE` 并 CAS 注销，留足 `15~30s` 安全裕量早于 `105s` `SIGKILL`）；BYOM 拨号须以 Host 私钥签名网关下发的一次性 `nonce`（§6.6），`ByomSecurityGate` 拦截跨租户 `OPEN` 与客户端指定内网 Pod IP（防 SSRF），且审计日志零密钥/零票据/零命令与终端载荷泄露。

---

## 3. 总体系统拓扑、SSOT 单一真源归属与五包工程结构

### 3.1 全局拓扑图

```mermaid
flowchart TB
    subgraph Clients["多端客户端 (共享同一 accountId)"]
        App["移动端 App (主消费端)\ngateway-client-runtime\n物理分库 amg_{env}_{accountId}.db\n150ms 亮屏竞速重连 + Live Activities"]
        Web["Web / Desktop\ngateway-client-runtime\nIndexedDB / SQLite RowStore"]
        Caller["受控外部调用方 (API / MCP / Webhook)\n访问 https://<gw>/a/{agentId}/*"]
    end

    subgraph CloudGW["云端轻网关集群 (apps/agent-gateway · 纯 TS + 传统 Redis · 零聊天历史库)"]
        TicketAuth["HTTP 票据端 (POST /v1/ws-tickets)\n10s 一次性 wsTicket + 逐 RPC Scope 鉴权"]
        North["北向多 Agent 汇聚层 (/ws/client)\n按 agentId 独立维护 STATE_SYNCWAIT + Wire 压缩"]
        EndpointGW["Agent Endpoint 网关 (/a/{agentId}/*)\nendpoint_allowlist 白名单 + 禁 HTML 防同源 XSS + 边收边转、按额度流控"]
        Redis[("传统 Redis\n在线路由 + connectionGeneration\nheadPts 心跳水位 + 设备焦点态 + 一次性 Ticket")]
        Mailbox[("单表 mailbox_commands\n(原子 claimed 领取/撤回 + 消费置 command_json=NULL 留 30d 幂等键)")]
        LeaseSvc["AgentRegistry & AuthorityLease\n(号段高水位持久化 + 跨实例单写者租约)"]
        South["南向双通道反向接入层\nControl WSS (/ws/agent) + Data WSS (/ws/agent-tunnel)"]
        PushBroker["系统通知与灵动岛协调器 (含 publishShedder)\n2min 新鲜度 + 多 Agent 聚合 → FCM / APNs / ActivityKit"]
    end

    subgraph EdgeAgents["Agent 运行端 (云端 VM / 休眠容器 / 公司内网机 / 个人合盖 MacBook)"]
        subgraph HostRuntime["packages/agent-host-runtime (唯一执行与发号权威)"]
            Launcher["Stable Launcher 父进程\n(WAL 快照试跑升级 · 失败排他锁自动回滚)"]
            Orch["Orchestrator + 单事务 SQLite EventSink (<=32KiB/tx)\n+ EffectOutbox (reconciling 对账 + Early Stop 门控 + control/turns 车道)\n+ CommandOutputHub (UTF-8 字节预算实时旁路)"]
            LocalDB[("持久磁盘 SQLite WAL\n(+ 本地 Blob 目录 / 可选 Litestream 异步灾备)")]
            Adapter["ProviderAdapter (Capabilities 声明式降级)\nFirstPartyACP / Hermes / Codex / 标准 ACP"]
        end
        CloudBlob[("云对象存储 S3 / R2\n仅 Cloud-Managed 模式存放 >4KiB BlobRef")]
    end

    App ==>|"0. 换取 10s 一次性 wsTicket"| TicketAuth
    App <==>|"1. 单条北向 WSS (汇聚 20+ Agent)"| North
    Web <==>|"1. 北向 WSS"| North
    Caller ==>|"2. HTTPS / WSS API & Blob 流"| EndpointGW

    TicketAuth <--> Redis
    North <--> Redis
    North <--> Mailbox
    South <--> Redis
    South <--> Mailbox
    South <--> LeaseSvc
    EndpointGW <--> Redis
    North --> PushBroker

    Launcher --> Orch
    HostRuntime ==>|"3a. Control WSS (常驻: 领 Mailbox / 同步 / 审批 / 心跳带 headPts)"| South
    HostRuntime -.->|"3b. Data WSS (按需: Endpoint 二进制/API 隧道)"| South
    Orch <--> LocalDB
    Orch <--> Adapter
    HostRuntime -.->|"4. Cloud 模式大载荷"| CloudBlob
```

### 3.2 核心领域模型与 SSOT（单一事实真源）归属表

核心建模铁律（六条 SSOT、终态单调性与操作资格不变量）：
1. **唯一权威来源**：每一个领域事实在全系统内只有一个唯一权威真源（SSOT），其余层只能引用、投影或消费它，严禁双处独立维护同一状态机；
2. **投递权与提交资格分治、逐条发送前派发证据 CAS、三代次职责解耦与终态不可逆（Per-Entry Pre-Send Dispatch Evidence, Three-Epoch Separation & Three-Valued Historical Evidence，`T72, T78, T81, T85, T90, T107, T110, T116`）**：**严格区分三类日志代次事实——`submitted_event_log_id` 表达用户操作时所见历史，`dispatched_event_log_id` 表达命令真正交给传输层首次派发时的 Host 历史证据（`claimMailboxBatch` 批量认领仅分配租约不预盖戳，逐条发送前由 `beginClaimedMailboxEntryDispatch` 凭活跃租约 CAS 写入 `COALESCE` 永久保留，避免队首断连牵连未发送队尾），`expectedHostEventLogId` 仅校验当前单次投递尝试是否撞上领取与接收之间的瞬时换代**；灾备恢复后重连排空旧 `dispatched_unconfirmed` 持久指令时，未超期的 `turn.submit` 自动生成 `<= 4,096B` 预览气泡与风险提示挂入 `needs_user_confirmation_in_queue`（`0` 次重复启动且不阻塞后序指令），已超期或无会话项写入 `indeterminate_closed` 结算为 `indeterminate`；
3. **统一渲染期冻结授权模型（审批 `RenderedApprovalTarget` + 队列恢复 `ExpectedRecoveryScope`）、全文核对与旧库事务迁移（Unified Render-Time Frozen Authorization, Canonical Full-Prompt Audit & Versioned Schema Migration，`T66, T89, T91, T93, T95–T98, T101, T102, T104–T106, T108, T109, T113–T115, T117`）**：**所有用户确认类操作均必须在界面渲染展示时冻结目标身份——审批点击由 `bindRenderedApprovalTarget` 冻结单卡身份（换代后及旧库升级游标 `epoch_rotation_seen = 1` 强制要求令牌）；整队灾备恢复由 `bindRenderedRecoveryScope` 冻结 `ExpectedRecoveryScope(log, ids, blockingAttemptIds, handoffReservations, scopeDigest)`（纳入命令 `payloadSha256`，写事务内核验不匹配即回滚抛 `RESUME_SCOPE_CHANGED`，并支持 `inspectRunFullPrompt` 逐字核对超 `4KiB` 截断提问全文及 `queue_recovery_operations` `<= 24KiB` 带屏障可恢复分批解冻）**；客户端 SQLite 首读前执行 `PRAGMA user_version = 409` 原地事务迁移，无损保留 `local_approval_commands` 与 `local_pending_commands`；
4. **显式权限决策语义与宿主分配请求身份（`PermissionDecision` & Scoped RPC Binding，`T67, T71, T80`）**：**严禁按 `optionId` 字符串猜测放行或拒绝，严禁直接使用外部 `params.interactionId` 充当回包关联键**！协议适配层独立分配绑定 `(providerInstanceId, connectionEpoch, sessionId, typedRpcId)` 的宿主请求标识（保留 JSON-RPC `number | string` 原始 ID 类型），并将原生语义映射为 `'grant' | 'deny' | 'unknown'`；仅可验证的 `'deny'` 免除审批副作用风险；
5. **持久停止意图、实例级不可伪造启动标识与全路径同集时间证据（Ephemeral Boot Continuity & Identical Candidate Evidence Set，`T73, T79, T82, T83, T86, T87, T92, T94, T99, T100, T103, T111, T112`）**：**客户端省略 `bootId` 时禁止从 `deviceId` 派生固定常量，每次实例化分配唯一临时启动标识（无法证明单调时钟连续时一律按跨启动处理：立即淘汰短效 `runAttempt` 停止指令，长效草稿回到可比较墙钟/服务端时间证据）；显式传入与省略 `gatewayReceivedAtMs` 仅替换服务端当前时刻样本，严格在完全相同的候选证据集合上执行 `Math.max` 与 `maxClockUncertaintyMs` 跨界暂停判断；预约代次 `expectedHandoffGeneration` 强制与 `targetAttemptId` 成对绑定**；
6. **规范化语义摘要全覆盖 + 四字段穷举门禁的可执行状态转移表（Universal Canonical Digest & 4-Field Guarded Transition Table，`T68, T77, T84, T88`）**：**`EventSink` 强制所有用户主体命令校验规范化 `payloadSha256`；`MAILBOX_SETTLEMENT_TRANSITIONS` 通过 `resolveMailboxTransitionRule` 直接驱动网关运行时，并由 `T88` 对每条规则的 `fromStatuses`、`pathGuard`、`to`、`commandJsonRule` 四字段及非法来源/错误策略拒绝码执行穷举矩阵校验（放宽任意来源或路径条件均即刻红灯拦截）**。

```mermaid
flowchart LR
    CP["CommandPolicy\n(编译期指令策略真源)"] --> MB["Gateway Mailbox\n(网关时钟过期 + remainingBudgetMs)"]
    MB --> R["Run\n(用户逻辑执行意图与排队序)"]
    Conv["Conversation\n(会话下一轮默认引擎路由)"] -.->|"创建 Attempt 时快照固化"| A["RunAttempt (核心不可变绑定)\nproviderInstanceId · nativeThreadRef · executionKey\n独占单次执行状态机"]
    R --> A
    A --> I["Interaction\n(用户交互/审批决定记录)"]
    A --> E["EffectOutbox\n(外部派发权唯一裁决真源)"]
    I --> E
    E --> Norm["ProviderAdapter 归一化层\n(隔离 ACP v1 / v2 / 原生协议差异)"]
    Norm --> Native["原生 Provider 实例\n(外部副作用真实发生地)"]
    A --> Sink["EventSink (pts_batches)\n(对外派生 deriveRunStatus 投影)"]
```

| 领域事实（Fact） | 唯一权威真源（SSOT） | 硬性边界契约 |
| --- | --- | --- |
| **指令允许做什么、能否离线、有效期多长** | **`COMMAND_POLICIES`（`gateway-contracts`）** | 纯数据编译期 `satisfies Record<CommandKind, CommandPolicy>` 注册表；客户端本地无网队列（按本机单调时钟）、网关 `Mailbox` 与 Agent 复核共用同一策略表，废除独立的客户端固定 7 天重发常量 |
| **离线指令状态、当前认领租约与 30d 幂等记录** | **Cloud Gateway 单表 `mailbox_commands`（经唯一 `settleMailboxByClaim` CAS 结算）** | **单表生命周期合一 + 终态不可逆**：所有在线直投、离线结算、迟到异常与凭据吊销共用唯一状态转移入口，核对 `(claim_id, claim_conn_gen, claim_authority_epoch)` 且终态（`committed / cancelled / expired / rejected`）只进不退；吊销仅将从未交付的 `pending` 置 `cancelled`，已派发项清空正文保留 `dispatched_unconfirmed`（`T72`） |
| **指令之间谁必须先于谁** | **纯函数 `mailboxPredecessors`（§6.2 第 3 条），输入只有信箱行的路由列** | 定序域是 `(agentId, conversationId)`，不是整台 Agent；客户端发件箱、网关信箱共用同一规则，Host 只裁决到达时的业务有效性，不另建一套排队规则 |
| **某账号的信箱此刻由哪个 Cell 写入** | **控制面 SQL `mailbox_ownership(mailbox_epoch, owner_cell_id)`** | 信箱属于账号，不属于集群；Cell 只是持有当前写入权的执行者。切换必须先推进 `mailbox_epoch`，旧 Cell 随即失去写入与派发资格（§6.4） |
| **账号鉴权、一次性 `wsTicket`、`connectionGeneration`、`AgentAuthorityLease`、`endpoint_allowlist`** | **Cloud Gateway `agent_registry`** | 连接切换不改会话身份；凭据吊销毫秒级下发 `FRM_FIN` 强断双通道连接；网关只管隧道路径白名单 `endpoint_allowlist_json`，与 Agent 本地引擎能力矩阵物理正交 |
| **Agent 属于哪个账号、哪把密钥有效** | **控制面 `agent_registry(owner_account_id, active_credential_id)`** | 只能由登记流程写入，连接与指令提交不得顺带建行；私钥只在 Host 的 `HostKeyStore` 中，不进 SQLite（§6.6） |
| **云端 Agent 的大脑此刻是否需要运行** | **网关按信箱、`machine_presence`、`cloud_agents` 推导（§6.7）** | 编排方只据此启动或休眠，不另存“应当运行” |
| **哪台 Agent 可以使用哪台机器** | **网关 `machine_bindings`（§6.7）** | 由用户授权；机器凭网关签名的票据验证，直连与中转相同 |
| **云端 Agent 的哪次启动在哪个 vmia 节点上** | **编排方 `launches`（§6.7）** | 每台 Agent 至多一条未结束的启动；只有节点确认进程全部退出才算已停止 |
| **本机已注册引擎实例的驱动类型与能力声明** | **`provider_instances(provider_instance_id, provider_kind, capabilities_json)`** | 按实例归一化存储，避免同一实例下数千条会话冗余拷贝且不一致的 `capabilities_json` |
| **会话“下一轮新执行”默认发往哪个引擎与会话** | **`conversations(default_provider_instance_id, default_native_thread_ref)`** | 可在跨引擎接力或对话回滚重开 session 时原子换绑，**绝不用于反查历史执行的归属** |
| **会话后续排队是否因异常事故暂停（`queueHeld`）** | **纯因果推导 `isConversationQueueHeld(convId)`** | **`conversations` 表无 `queue_held` 列**！`isConversationQueueHeld` 与 `resumeConversationQueue` 共用**同一条阻塞事故 SQL 谓词**（`incident_resolved_at_ms IS NULL AND (status IN ('unknown','needs_user_confirmation') OR (status='failed' AND (failure_reason='CRASH_LOOP_ABORTED' OR side_effect_may_have_started=1)))`）；无活跃事故时调用恢复为严格空操作，绝不提前豁免未来崩溃（`T48`） |
| **用户想执行什么任务、排队序与跨引擎接力预约** | **`runs(run_id, ordinal, queue_state, latest_attempt_id, handoff_generation, handoff_reserved_attempt_id, handoff_expires_at_ms)`** | **无 `status` 列**，双 SQL `CHECK` 约束；无副作用配额/鉴权失败写入显式 `HandoffReservation`，显式停止、超时或放弃即刻清空预约并推进 `handoff_generation`，物理拦截停止后迟到接力（`T48, T73`） |
| **某次执行尝试到底由谁执行、当前处于什么执行态** | **`run_attempts(attempt_id, ...)`** | `(provider_instance_id, provider_kind, native_thread_ref, execution_key)` 创建后**严格不可变**；仅新建会话未显式指定实例时允许选默认实例，**已绑定 `Attempt` 的派发与崩溃对账必须精确匹配 `provider_instance_id`**，冷启动目标实例未就绪时保持待发/待对账挂起，严禁回退调用默认实例（`T47`） |
| **交互/审批卡全局身份、选项成员与冻结决策语义** | **`interactions(interaction_uid, interaction_id, attempt_id, selected_option_id, selected_decision_effect, ...)`** | Host 分配自增主键 `interaction_uid` 并以 `UNIQUE(attempt_id, interaction_id)` 隔离不同连接/会话复用的原生 RPC ID（`T74`）；点击时校验选项成员并冻结 `'grant' \| 'deny' \| 'unknown'`（`T71`），卡片展示态由纯函数 `deriveInteractionCardState` 唯一派生 |
| **启动 / 审批回复 / 中断是否已取得外部派发权** | **`effect_outbox(effect_id, effect_key, run_attempt_id, status, claimed_at_ms)`** | **严格分离“派发前撤销”与“派发后结果未知”**：仅从 `'queued'`（`claimed_at_ms IS NULL`）原子撤销才置 `'cancelled_before_dispatch'`（投影为 `'cancelled'`）；一旦 Worker 认领置 `'started'`（写入不可变 `claimed_at_ms`），崩溃后只能置 `'retired'`（投影为 **`'decision_uncertain'`** 保留批准事实提示待核对，严禁伪报已取消或自动重发，`T46`） |
| **原生协议帧（如 ACP v1 vs v2 Preview）如何解释为生命周期** | **`ProviderAdapter` / `AcpLifecycleNormalizer`** | 协议版本差异止步于 Adapter 内部，只向 `EventSink` 上报统一的 `NormalizedProviderEvent`，严禁原生协议细节泄漏进业务状态机 |
| **外部工具修改/副作用是否真实发生** | **原生 Provider 进程/日志** | 本地 SSOT 保证决策一致，不虚构外部副作用 Exactly-Once；引擎无法证明终态时落 `unknown`（自动使 `isConversationQueueHeld` 推导为 `true`） |
| **用户可见同步历史与客户端本地索引缓存** | **Agent `EventSink` → Client `RowStore`** | 客户端 `local_conversations / local_timeline_items` **仅写入唯一真源列 `row_json`**，所有排序与过滤索引列均采用 SQLite `GENERATED ALWAYS AS (json_extract(...)) VIRTUAL` 自动派生，物理根除列与 JSON 漂移 |

### 3.3 六模块工程目录结构（`Effect-TS` `Layer` 化 + `gateway-testkit` / `provider-testing` 为一等公民）
```text
packages/
├── gateway-contracts/        # 零 I/O 纯 TS + Effect Schema 契约: commands / events / mailbox / sync / tunnel / wire-compaction
├── agent-host-runtime/       # Agent 权威 Effect 内核: EventSink / EffectOutboxWorker / Recovery / ProviderRegistry / SqlLayers
├── provider-acp/             # Tier 1 标准 ACP + Tier 2 Flavor 扩展: AcpTransport / AcpV1Session / AcpV2Session / Normalizer
├── provider-testing/         # 引擎实录回放基座: NDJSON ReplayTranscript / ProviderReplayGate / writeFakeCli 跨平台假进程
├── gateway-client-runtime/   # 跨端共享 Effect 内核: RaceSupervisor (150ms 竞速) / RowStore / IntervalHoleSet / Outbox (先落盘后发送)
├── access-tokens/            # 验证账号系统的访问令牌，网关与编排方共用（§6.3）
├── device-identity/          # 宿主机与机器共用: 密钥文件、配对、进程锁（§6.6）
├── machine-link/             # 大脑与机器之间的拨号、选路与验票（§6.7）
└── gateway-testkit/          # 全系统确定性测试基座: TestClock Story DSL / Deferred Calls & Quiescence / Sql & Wire Tracer / oxlint 规则

apps/
├── agent-orchestrator/       # 云端编排（§6.7）: 决定哪台 Agent 的大脑在哪个节点上运行
├── vmia-node/                # 每个 vmia 节点一个（§6.7）: 唯一调用 vmia 的一方；`image/` 是大脑镜像
├── machine-connector/        # 每台机器一个（§6.7）: 验证大脑并执行命令
├── cloudfs-metadata/         # vmia cloudfs 的元数据服务（§6.7）
└── agent-gateway/            # 无聊天库轻网关 (Effect Layer 装配): WsTicketAuth / RegistryLease / Mailbox / NorthEdge / SouthEdge / Endpoint / Push
```

---

## 4. 领域建模、五类权威代次、`CommandPolicy` 与 Wire 压缩（`packages/gateway-contracts`）

### 4.1 五类正交权威代次（严禁使用设备本地时钟充当代次）

| 代次 / 标识 | 签发者与持久化机制 | 解决的一致性问题 |
| --- | --- | --- |
| **`authorityEpoch: number`**（`AgentAuthorityLease`） | 控制面 `agent_registry` 持久化签发单写者租约 `{ agentId, authorityEpoch, holderInstanceId, expiresAtMs }` | **防跨实例克隆脑裂（`T13`）**：云端实例迁移时，同一时刻仅持有有效最高 `authorityEpoch` 的唯一实例可认领副作用、写共享存储与连网关。更换密钥（轮换除外）或 Host 进程重启时递增，同一进程断线重连时不变（§6.6） |
| **`connectionGeneration: number`** | 每次连接在控制面 SQL 的事务内 `connection_generation + 1` 签发；更换或撤销凭证时同样加一 | **防闪断旧连接串包与 Redis 重启回退（`T06`）**：旧连接被换代后即刻收 `FRM_FIN` 强关且无法再领取任务；Redis 内存全丢也不会发生代次回退。多个副本共用一个控制面：每个认领与结算事务都核对代次是数据库里最新的，副本不得只凭内存认定连接仍归自己（`T170`） |
| **`runAttemptId: string`** | Agent 本地 `EventSink` 为每次 Run 执行尝试签发 | **防旧执行尝试篡改状态（`T06`）**：Provider 回报必须经 `writeIfRunCurrent(runId, runAttemptId)` 核验，连接重连不误杀本机合法运行中的任务 |
| **`eventLogId: string`** | Agent 本地 `EventSink` 在建库或从异步灾备快照恢复时旋转生成 UUID | **防历史回退串读与灾备回滚双跑（`T12`、`T27`）**：与 `pts` 组成不可分割的 `(agentId, eventLogId, pts)` 游标，旋转时强制客户端清理该 Agent 旧时间线与空洞 |
| **`mailboxEpoch: number`**（v6.1） | 控制面 `mailbox_ownership` 在切换信箱归属时递增；Host 持久化见过的最大值 | **防 Cell 切换后双 Cell 同时派发（`T139`）**：连接新旧按 `(mailboxEpoch, connectionGeneration)` 字典序比较，Host 拒绝更小的 `mailboxEpoch`；即使备地域的 `allocated_gen_ceiling` 落后，也不会让旧连接重新占优 |

### 4.2 协议预算常量（统一采用 UTF-8 字节）与核心契约（由 `contracts.ts` 自动同步生成）

<!-- GENERATED:CORE_CONTRACTS_TS:START -->
```typescript
export const PROTOCOL_LIMITS = {
  MAX_INLINE_PAYLOAD_BYTES: 4 * 1024,
  MAX_CONVERSATION_TITLE_BYTES: 16 * 1024,
  MAX_ROUTING_ID_BYTES: 512,
  MAX_RUN_ID_BYTES: 3900,
  MAX_COMPACT_ATTEMPT_RUN_ID_BYTES: 128,
  MAX_SUMMARY_NATIVE_THREAD_REF_BYTES: 256,
  MAX_PTS_BATCH_BYTES: 32 * 1024,
  MAX_DIFF_BATCH_BYTES: 64 * 1024,
  ENVELOPE_RESERVE_BYTES: 1024,
  RECOVERY_CHUNK_MAX_BYTES: 24 * 1024,
  RECOVERY_FINAL_TX_CARD_RESERVE_BYTES: 16 * 1024,
  MAX_NOTIFY_DATA_BYTES: 16 * 1024,
  HOT_WINDOW_TOP_CONVERSATIONS: 50,
  COMMAND_OUTPUT_MAX_APPEND_BYTES: 16 * 1024,
  MAILBOX_MAX_COMMAND_BYTES: 16 * 1024,
  /** 每台 Agent 同时在途的 `ordered` 指令上限（初值，待压测校准）。 */
  MAILBOX_ORDERED_INFLIGHT_MAX: 8,
  /** `control` 指令的专用名额，`ordered` 不得占用（初值，待压测校准）。 */
  MAILBOX_CONTROL_INFLIGHT_RESERVED: 4,
  MAILBOX_REJECTED_TTL_MS: 48 * 3600_000,
  COMMAND_RECEIPT_RETENTION_MS: 30 * 24 * 3600_000,
  WS_TICKET_TTL_MS: 10_000,
  RESUME_REPLACEMENT_AFTER_MS: 150,
  UNANSWERED_REQUEST_PROBE_MS: 1_000,
  EARLY_STOP_GRACE_MS: 3_000,
  ACP_CANCEL_SETTLE_TIMEOUT_MS: 15_000,
  ACP_STARTUP_HANDSHAKE_TIMEOUT_MS: 90_000,
  MAX_CRASH_RECOVERIES_PER_RUN: 3,
  MAX_RECONCILIATION_ATTEMPTS_PER_RUN: 3,
  HANDOFF_RESERVATION_TTL_MS: 30 * 60_000,
  TERMINAL_PUSH_FRESHNESS_MS: 2 * 60_000,
  PUBLISH_SHED_SLOW_MS: 3_000,
  PUBLISH_SHED_CONSECUTIVE_SLOW: 3,
  PUBLISH_SHED_WINDOW_MS: 30_000,
  TUNNEL_FRAME_CHUNK_BYTES: 64 * 1024,
} as const;

/**
 * v3.4 SSOT #1: Single compile-time CommandPolicy registry shared by Client local outbox,
 * Cloud Gateway `mailbox_commands`, and Agent Host `EventSink` (`satisfies Record<CommandKind, CommandPolicy>`).
 */
export type CommandKind =
  | "turn.submit"
  | "turn.interrupt"
  | "interaction.resolve"
  | "conversation.create"
  | "conversation.markRead"
  | "conversation.updateMeta"
  | "conversation.resumeQueue"
  | "conversation.switchProvider";

export type CommandPolicy =
  | {
      readonly lane: "ordered" | "control";
      readonly offlineAllowed: true;
      readonly ttlMs: number;
      readonly scope: "conversation" | "runAttempt";
    }
  | {
      /** `ordered` 在会话内按提交顺序执行；`control`（停止、审批）使用专用名额，可以越过无关指令。 */
      readonly lane: "ordered" | "control";
      readonly offlineAllowed: false;
      readonly scope: "conversation" | "interaction";
    };

export const COMMAND_POLICIES = {
  "turn.submit": {
    lane: "ordered",
    offlineAllowed: true,
    ttlMs: 7 * 24 * 3600_000,
    scope: "conversation",
  },
  "turn.interrupt": {
    lane: "control",
    offlineAllowed: true,
    ttlMs: 15 * 60_000, // 15-minute short TTL prevents day-old offline Stop from ambushing woken tasks (T44)
    scope: "runAttempt",
  },
  "conversation.create": {
    lane: "ordered",
    offlineAllowed: true,
    ttlMs: 7 * 24 * 3600_000,
    scope: "conversation",
  },
  "conversation.markRead": {
    lane: "ordered",
    offlineAllowed: true,
    ttlMs: 7 * 24 * 3600_000,
    scope: "conversation",
  },
  "conversation.updateMeta": {
    lane: "ordered",
    offlineAllowed: true,
    ttlMs: 7 * 24 * 3600_000,
    scope: "conversation",
  },
  "interaction.resolve": {
    lane: "control",
    offlineAllowed: false,
    scope: "interaction",
  },
  "conversation.resumeQueue": {
    lane: "ordered",
    offlineAllowed: false,
    scope: "conversation",
  },
  "conversation.switchProvider": {
    lane: "ordered",
    offlineAllowed: false,
    scope: "conversation",
  },
} as const satisfies Record<CommandKind, CommandPolicy>;

export function getMaxOfflineCommandTtlMs(): number {
  let maxTtl = 0;
  for (const policy of Object.values(COMMAND_POLICIES)) {
    if (policy.offlineAllowed && policy.ttlMs > maxTtl) {
      maxTtl = policy.ttlMs;
    }
  }
  return maxTtl;
}

/**
 * v4.4 Unified 3-Layer Execution Budget (`Probes B & C`, `T86`, `T92`, `T94`):
 * Single pure calculator shared by Client Outbox, Gateway Ingress, and Host Execution.
 * Exact equality semantics across ALL three layers: `elapsedMs <= policy.ttlMs` is valid (at `elapsedMs === policy.ttlMs`,
 * `remainingBudgetMs === 0`, valid iff `0ms` further elapses); `elapsedMs > policy.ttlMs` (`isExpired === true`) is expired.
 */
export function computeCommandExecutionBudget(
  policy: CommandPolicy,
  gatewayNowMs: number,
  clientElapsedMs?: number,
): {
  readonly hasFiniteTtl: boolean;
  readonly isExpired: boolean;
  readonly remainingBudgetMs: number | undefined;
  readonly commandExpiresAtMs: number;
} {
  if (!policy.offlineAllowed) {
    return {
      hasFiniteTtl: false,
      isExpired: false,
      remainingBudgetMs: undefined,
      commandExpiresAtMs: gatewayNowMs,
    };
  }
  const normalizedElapsedMs = Math.max(0, clientElapsedMs ?? 0);
  const isExpired = normalizedElapsedMs > policy.ttlMs;
  const remainingBudgetMs = isExpired ? 0 : policy.ttlMs - normalizedElapsedMs;
  return {
    hasFiniteTtl: true,
    isExpired,
    remainingBudgetMs,
    commandExpiresAtMs: gatewayNowMs + (policy.ttlMs - Math.min(policy.ttlMs, normalizedElapsedMs)),
  };
}

/**
 * Shared Host-side post-dispatch budget expiry predicate (`v4.5`):
 * Pairs with `computeCommandExecutionBudget` under the exact same strict inequality (`elapsed > remainingBudgetMs`),
 * so `elapsed === remainingBudgetMs` remains valid at zero excess delay while `elapsed > remainingBudgetMs` expires.
 */
export function isRemainingExecutionBudgetExpired(
  remainingBudgetMs: number | undefined,
  elapsedSinceDispatchMs: number,
): boolean {
  return (
    remainingBudgetMs !== undefined &&
    Math.max(0, elapsedSinceDispatchMs) > remainingBudgetMs
  );
}

export interface ProviderCapabilities {
  readonly supportsActiveSteering: boolean;
  readonly supportsSteeringByInterruptRestart: boolean;
  readonly appCanCheckpointFilesystem: boolean;
  readonly providerCanRollbackConversation: boolean;
  readonly supportsProviderSwitchingViaHandoff: boolean;
  readonly supportsNativeInspectionAfterCrash: boolean;
  readonly approvalCallbacksAreLiveOnly: boolean;
  readonly supportedApprovalModes: readonly ("supervised" | "auto-edit" | "full-access")[];
  readonly supportsSubagents: boolean;
}

export const DEFAULT_PROVIDER_CAPABILITIES: ProviderCapabilities = {
  supportsActiveSteering: false,
  supportsSteeringByInterruptRestart: true,
  appCanCheckpointFilesystem: true,
  providerCanRollbackConversation: false,
  supportsProviderSwitchingViaHandoff: true,
  supportsNativeInspectionAfterCrash: false,
  approvalCallbacksAreLiveOnly: true,
  supportedApprovalModes: ["supervised", "full-access"],
  supportsSubagents: false,
};

export type ConversationFolder = "primary" | "automation" | "archived";
export type ConversationSyncMode = "normal" | "digest_only";

/**
 * v3.4 SSOT #2: `AttemptStatus` is the ONLY authoritative execution state machine (stored solely on `run_attempts.status`).
 * `runs.queue_state` tracks queue intent BEFORE/BETWEEN attempts; public `RunStatus` is purely derived via `deriveRunStatus`.
 */
export type AttemptStatus =
  | "pending_dispatch"
  | "starting"
  | "running"
  | "waiting_interaction"
  | "cancelling"
  | "completed"
  | "interrupted"
  | "failed"
  | "unknown"
  | "needs_user_confirmation";

export type RunQueueState =
  | "queued"
  | "delegated"
  | "awaiting_handoff"
  | "cancelled_in_queue"
  | "needs_user_confirmation_in_queue";

export type RunStatus =
  | "queued"
  | "awaiting_handoff"
  | Exclude<AttemptStatus, "pending_dispatch">;

export function deriveRunStatus(
  queueState: RunQueueState,
  latestAttemptStatus: AttemptStatus | null,
): RunStatus {
  switch (queueState) {
    case "queued":
      return "queued";
    case "cancelled_in_queue":
      return "interrupted";
    case "needs_user_confirmation_in_queue":
      return "needs_user_confirmation";
    case "awaiting_handoff":
      return "awaiting_handoff";
    case "delegated":
      if (!latestAttemptStatus) {
        throw new ProtocolInvariantError(
          "INVARIANT_DELEGATED_RUN_MISSING_ATTEMPT",
          "Run with queue_state='delegated' must reference an existing RunAttempt",
        );
      }
      return latestAttemptStatus === "pending_dispatch" ? "queued" : latestAttemptStatus;
  }
}

export type InteractionCardState =
  | "pending"
  | "decision_accepted"
  | "decision_uncertain"
  | "decision_superseded"
  | "decision_applied"
  | "expired"
  | "cancelled";

/**
 * v3.9 SSOT #4 (`PermissionDecision` & `PermissionOptionEffect`):
 * Protocol adapters normalize native permission option hints (e.g. ACP `allow_once / allow_always / reject_once / reject_always`)
 * into `"grant" | "deny" | "unknown"`. AgentHost freezes the chosen option's effect on `interactions` at decision time
 * and NEVER guesses semantics from `optionId` strings. Only a verified `"deny"` proves zero approval side-effect risk.
 */
export type PermissionOptionEffect = "grant" | "deny" | "unknown";

export interface InteractionOption {
  readonly id: string;
  readonly label: string;
  readonly effect?: PermissionOptionEffect;
}

/**
 * v4.7 Render-Time Approval Target Binding (`Probe C`):
 * Immutable read-only target token bound when an approval card is rendered in UI and verified BEFORE freezing a new `commandId`.
 */
export interface RenderedApprovalTarget {
  readonly eventLogId: string;
  readonly itemId: string;
  readonly interactionId: string;
  readonly expectedItemRevision: number;
}

export function normalizeAcpPermissionKind(kind: unknown): PermissionOptionEffect {
  if (kind === "allow_once" || kind === "allow_always") return "grant";
  if (kind === "reject_once" || kind === "reject_always") return "deny";
  return "unknown";
}

export function doesDecisionImplySideEffectRisk(
  effect: PermissionOptionEffect | null | undefined,
): boolean {
  return effect !== "deny";
}

/**
 * v3.9 SSOT #5 (`HandoffReservation`):
 * Explicit head-of-line handoff reservation owned by `runs` (`queue_state = 'awaiting_handoff'`).
 * Invalidated atomically upon explicit Stop (`interruptTurn`), TTL expiry, queue resume, disaster recovery, or consumption.
 */
export interface HandoffReservation {
  readonly runId: string;
  readonly attemptId: string;
  readonly handoffGeneration: number;
  readonly expiresAtMs: number;
}

export type OutboxEffectStatus =
  | "queued"
  | "started"
  | "reconciling"
  | "completed"
  | "cancelled_before_dispatch"
  | "retired";

/**
 * v3.6 Fact-Preserving SSOT (`deriveInteractionCardState`):
 * - `cancelled_before_dispatch` is ONLY reachable from `queued` (`claimed_at_ms IS NULL`), proving 0 dispatches occurred.
 * - `retired` after acquiring dispatch (`started | reconciling -> retired`) projects `"decision_uncertain"` while the owning
 *   attempt incident is unresolved, and transitions cleanly to `"decision_superseded"` once the user resolves/retries the incident (`T55`).
 */
export function deriveInteractionCardState(input: {
  selectedOptionId: string | null;
  providerAppliedAtMs: number | null;
  cancelledAtMs?: number | null;
  attemptIncidentResolvedAtMs?: number | null;
  respondEffectStatus: OutboxEffectStatus | null;
  attemptStatus: AttemptStatus;
}): InteractionCardState {
  if (input.providerAppliedAtMs !== null) {
    return "decision_applied";
  }
  if (input.selectedOptionId !== null) {
    if (input.respondEffectStatus === "cancelled_before_dispatch") {
      return "cancelled";
    }
    if (input.respondEffectStatus === "retired") {
      if (
        input.attemptIncidentResolvedAtMs !== null &&
        input.attemptIncidentResolvedAtMs !== undefined
      ) {
        return "decision_superseded";
      }
      return "decision_uncertain";
    }
    return "decision_accepted";
  }
  // User has NOT selected an option:
  if (
    (input.cancelledAtMs !== null && input.cancelledAtMs !== undefined) ||
    input.attemptStatus === "cancelling" ||
    input.attemptStatus === "interrupted" ||
    input.attemptStatus === "completed" ||
    input.attemptStatus === "failed" ||
    input.attemptStatus === "unknown" ||
    input.attemptStatus === "needs_user_confirmation"
  ) {
    return "cancelled";
  }
  return "pending";
}

export interface AgentAuthorityLease {
  readonly agentId: string;
  readonly authorityEpoch: number;
  readonly holderInstanceId: string;
  readonly expiresAtMs: number;
}

export interface BlobRef {
  readonly blobId: string;
  readonly sha256: string;
  readonly mime: string;
  readonly sizeBytes: number;
  readonly storageScope: "agent-local" | "cloud-object";
}

export type TimelineItemPayload =
  | {
      readonly kind: "user_message";
      readonly textPreview: string;
      readonly fullTextBlob?: BlobRef;
    }
  | {
      readonly kind: "assistant_message";
      readonly runId: string;
      readonly attemptId?: string | null;
      readonly status: RunStatus;
      readonly textPreview: string;
      readonly fullTextBlob?: BlobRef;
      readonly errorCode?: string;
    }
  | {
      readonly kind: "tool_call_group";
      readonly runId: string;
      readonly attemptId?: string;
      readonly stepsInline: readonly {
        readonly callId: string;
        readonly toolName: string;
        readonly status: "running" | "succeeded" | "failed";
        readonly summary: string;
        readonly outputBlob?: BlobRef;
      }[];
      readonly stepsOverflowBlob?: BlobRef;
    }
  | {
      readonly kind: "interaction_card";
      readonly runId: string;
      readonly attemptId?: string;
      readonly interactionId: string;
      readonly interactionKind: "approval" | "question";
      readonly promptPreview: string;
      readonly detailBlob?: BlobRef;
      readonly options: readonly InteractionOption[];
      readonly state: InteractionCardState;
      readonly resolution?: {
        readonly optionId: string;
        readonly decidedByDeviceId: string;
        readonly decidedAtMs: number;
      };
    }
  | {
      readonly kind: "command_rejected_notice";
      readonly sourceCommandId: string;
      readonly commandKind: string;
      readonly rejectCode: string;
      readonly reasonText: string;
    }
  | {
      readonly kind: "unknown_item";
      readonly originalKind: string;
      readonly rawPayloadJson: string;
    };

export interface ConversationSummaryView {
  readonly agentId: string;
  readonly conversationId: string;
  readonly accountId: string;
  readonly providerInstanceId: string;
  readonly providerKind: string;
  readonly nativeThreadRef: string;
  readonly capabilities: ProviderCapabilities;
  readonly folder: ConversationFolder;
  readonly title: string;
  readonly pinOrder: number;
  readonly muted: boolean;
  readonly syncMode: ConversationSyncMode;
  readonly deleted: boolean;
  readonly maxConvSeq: number;
  readonly maxVisibleSeq: number;
  readonly readVisibleSeq: number;
  readonly timelineRevision: number;
  readonly activeRunId: string | null;
  readonly activeRunAttemptId?: string | null;
  readonly activeRunState: RunStatus | "idle";
  readonly queuedRunCount: number;
  readonly queueHeld: boolean;
  readonly lastActivityAtMs: number;
  readonly lastPreviewText: string;
  readonly updatedPts: number;
}

export interface TimelineItemView {
  readonly agentId: string;
  readonly conversationId: string;
  readonly convSeq: number;
  readonly itemId: string;
  readonly runId: string | null;
  readonly runAttemptId?: string | null;
  readonly countsAsUnread: boolean;
  readonly visibleSeq: number | null;
  readonly itemRevision: number;
  readonly createdAtMs: number;
  readonly updatedAtMs: number;
  readonly payload: TimelineItemPayload;
}

/**
 * v5.0 Complete Render-Time Queue Recovery Authorization Scope (`ExpectedRecoveryScope`):
 * Frozen when the user inspects a held conversation queue before clicking Resume.
 * Public Client & Gateway entrypoints require ALL five fields (`log`, `ids`, `blockingAttemptIds`,
 * `handoffReservations`, `scopeDigest`) so omitted categories can NEVER silently authorize newly
 * arrived blocking incidents or handoff reservations (`v4.9` Probe A).
 */
export interface HandoffRecoveryTarget {
  readonly runId: string;
  readonly attemptId: string;
  readonly handoffGeneration: number;
}

export interface ExpectedRecoveryScope {
  readonly log: string;
  readonly ids: readonly string[];
  readonly blockingAttemptIds: readonly string[];
  readonly handoffReservations: readonly HandoffRecoveryTarget[];
  readonly scopeDigest: string;
}

export interface LegacyPartialRecoveryScope {
  readonly log: string;
  readonly ids: readonly string[];
  readonly blockingAttemptIds?: readonly string[];
  readonly handoffReservations?: readonly HandoffRecoveryTarget[];
  readonly scopeDigest?: string;
}

export interface RunPromptDetailView {
  readonly agentId: string;
  readonly eventLogId: string;
  readonly conversationId: string;
  readonly runId: string;
  readonly ordinal: number;
  readonly status: RunStatus;
  readonly promptText: string;
  readonly promptSha256: string;
  readonly promptByteLength: number;
  readonly isPreviewTruncated: boolean;
}

export interface EventCompatibility {
  readonly minReaderVersion: number;
  readonly critical: boolean;
}

export interface MailboxClaim {
  readonly claimId: string;
  readonly connectionGeneration: number;
  readonly authorityEpoch: number;
  readonly leaseExpiresAtMs: number;
}
```
<!-- GENERATED:CORE_CONTRACTS_TS:END -->

### 4.3 可协商纯 JSON 帧压缩：默认值省略 + 顶层 `ids` 字典驻留（`acceptWireCompaction: 1`）
为在不引入二进制调试黑盒的前提下将弱网 JSON 载荷压缩 45%~60%，北向握手协商 `acceptWireCompaction: 1` 后启用两步无损变换（对齐 `t3code` `orchestrationV2ShellWire.ts` 与 `orchestrationV2IdTable.ts`）：
1. **编译期默认值剥离**：`ConversationSummaryView` 中等于默认值的字段（`pinOrder: 0, muted: false, syncMode: "normal", deleted: false, activeRunId: null, activeRunState: "idle", queuedRunCount: 0, queueHeld: false`）在发包时直接省略，解码时按静态 Policy 表无损补齐；
2. **重复 ID 字符串驻留（`IdTable`）**：将快照/增量帧内所有 `id / *Id` 字段（如重复出现数十次的 `accountId`、`agentId`、`conversationId`、`runId`）提取至帧顶层 `ids: string[]` 数组，记录内部替换为整数下标 `0..K`（`T35`）。

---

## 5. Agent 端权威运行时：`EventSink`、`RunAttempt`、`EffectOutbox` 与三层引擎适配（`packages/agent-host-runtime`）

### 5.1 Agent 本地 SQLite 权威 Schema（由 `schema.ts` 自动同步生成，`T77` 门禁校验）

<!-- GENERATED:AGENT_HOST_SCHEMA_SQL:START -->
```sql
CREATE TABLE IF NOT EXISTS sync_state (
  singleton_id               INTEGER PRIMARY KEY CHECK (singleton_id = 1),
  event_log_id               TEXT NOT NULL,
  log_rotation_count         INTEGER NOT NULL DEFAULT 0,
  min_fenced_authority_epoch INTEGER NOT NULL DEFAULT 0,
  disaster_recovery_hold     INTEGER NOT NULL DEFAULT 0,
  receipt_history_floor_ms   INTEGER NOT NULL DEFAULT 0,
  last_pts                   INTEGER NOT NULL,
  min_retained_pts           INTEGER NOT NULL,
  published_pts              INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS host_identity (
  singleton_id           INTEGER PRIMARY KEY CHECK (singleton_id = 1),
  agent_id               TEXT NOT NULL,
  account_id             TEXT NOT NULL,
  needs_disaster_recovery INTEGER NOT NULL DEFAULT 0,
  host_mode              TEXT NOT NULL DEFAULT 'local_hosted'
);

CREATE TABLE IF NOT EXISTS provider_instances (
  provider_instance_id TEXT PRIMARY KEY,
  provider_kind        TEXT NOT NULL,
  capabilities_json    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS conversations (
  conversation_id              TEXT PRIMARY KEY,
  account_id                   TEXT NOT NULL,
  default_provider_instance_id TEXT NOT NULL,
  default_native_thread_ref    TEXT NOT NULL,
  folder                       TEXT NOT NULL DEFAULT 'primary',
  title                        TEXT NOT NULL,
  pin_order                    INTEGER NOT NULL DEFAULT 0,
  muted                        INTEGER NOT NULL DEFAULT 0,
  sync_mode                    TEXT NOT NULL DEFAULT 'normal',
  deleted                      INTEGER NOT NULL DEFAULT 0,
  max_conv_seq                 INTEGER NOT NULL DEFAULT 0,
  max_visible_seq              INTEGER NOT NULL DEFAULT 0,
  read_visible_seq             INTEGER NOT NULL DEFAULT 0,
  timeline_revision            INTEGER NOT NULL DEFAULT 0,
  last_activity_at_ms          INTEGER NOT NULL,
  last_preview_text            TEXT NOT NULL DEFAULT '',
  updated_pts                  INTEGER NOT NULL,
  UNIQUE (default_provider_instance_id, default_native_thread_ref),
  FOREIGN KEY (default_provider_instance_id) REFERENCES provider_instances(provider_instance_id)
);

CREATE INDEX IF NOT EXISTS idx_conv_hot_window
  ON conversations (deleted, folder, pin_order DESC, last_activity_at_ms DESC, conversation_id DESC);

CREATE TABLE IF NOT EXISTS runs (
  run_id                       TEXT PRIMARY KEY,
  conversation_id              TEXT NOT NULL,
  ordinal                      INTEGER NOT NULL,
  queue_state                  TEXT NOT NULL,
  latest_attempt_id            TEXT,
  handoff_generation           INTEGER NOT NULL DEFAULT 0,
  handoff_reserved_attempt_id  TEXT,
  handoff_expires_at_ms        INTEGER,
  crash_recovery_count         INTEGER NOT NULL DEFAULT 0,
  held_incident_resolved_at_ms INTEGER,
  prompt_text                  TEXT NOT NULL,
  assistant_item_id            TEXT NOT NULL,
  created_at_ms                INTEGER NOT NULL,
  UNIQUE (conversation_id, ordinal),
  CHECK (
    (queue_state IN ('queued', 'cancelled_in_queue', 'needs_user_confirmation_in_queue') AND latest_attempt_id IS NULL)
    OR (queue_state IN ('delegated', 'awaiting_handoff') AND latest_attempt_id IS NOT NULL)
  ),
  CHECK (
    (queue_state = 'awaiting_handoff' AND handoff_reserved_attempt_id IS NOT NULL AND handoff_reserved_attempt_id = latest_attempt_id AND handoff_expires_at_ms IS NOT NULL)
    OR (queue_state != 'awaiting_handoff' AND handoff_reserved_attempt_id IS NULL AND handoff_expires_at_ms IS NULL)
  )
);

CREATE INDEX IF NOT EXISTS idx_runs_conv_open
  ON runs (conversation_id, queue_state, ordinal);

CREATE TABLE IF NOT EXISTS run_attempts (
  attempt_id                   TEXT PRIMARY KEY,
  run_id                       TEXT NOT NULL,
  attempt_no                   INTEGER NOT NULL,
  provider_instance_id         TEXT NOT NULL,
  provider_kind                TEXT NOT NULL,
  native_thread_ref            TEXT NOT NULL,
  execution_key                TEXT NOT NULL UNIQUE,
  status                       TEXT NOT NULL,
  failure_reason               TEXT,
  side_effect_may_have_started INTEGER NOT NULL DEFAULT 0,
  provider_turn_started        INTEGER NOT NULL DEFAULT 0,
  stop_requested_at_ms         INTEGER,
  pending_interrupt            INTEGER NOT NULL DEFAULT 0,
  pending_interrupt_at_ms      INTEGER,
  reconciling_marked           INTEGER NOT NULL DEFAULT 0,
  reconciliation_attempt_count INTEGER NOT NULL DEFAULT 0,
  incident_resolved_at_ms      INTEGER,
  created_at_ms                INTEGER NOT NULL,
  settled_at_ms                INTEGER,
  UNIQUE (run_id, attempt_no),
  FOREIGN KEY (run_id) REFERENCES runs(run_id)
);

CREATE TABLE IF NOT EXISTS interactions (
  interaction_uid           INTEGER PRIMARY KEY AUTOINCREMENT,
  interaction_id            TEXT NOT NULL,
  provider_connection_epoch INTEGER,
  attempt_id                TEXT NOT NULL,
  item_id                   TEXT NOT NULL,
  interaction_kind          TEXT NOT NULL,
  prompt_preview            TEXT NOT NULL,
  options_json              TEXT NOT NULL,
  selected_option_id        TEXT,
  selected_decision_effect  TEXT,
  selected_item_revision    INTEGER,
  decided_by_device_id      TEXT,
  decided_at_ms             INTEGER,
  respond_effect_id         INTEGER,
  provider_applied_at_ms    INTEGER,
  cancelled_at_ms           INTEGER,
  UNIQUE (attempt_id, interaction_id),
  UNIQUE (attempt_id, item_id),
  FOREIGN KEY (attempt_id) REFERENCES run_attempts(attempt_id)
);

CREATE TABLE IF NOT EXISTS timeline_items (
  conversation_id  TEXT NOT NULL,
  conv_seq         INTEGER NOT NULL,
  item_id          TEXT NOT NULL,
  run_id           TEXT,
  run_attempt_id   TEXT,
  counts_as_unread INTEGER NOT NULL DEFAULT 0,
  visible_seq      INTEGER,
  item_revision    INTEGER NOT NULL DEFAULT 1,
  created_at_ms    INTEGER NOT NULL,
  updated_at_ms    INTEGER NOT NULL,
  payload_json     TEXT NOT NULL,
  PRIMARY KEY (conversation_id, conv_seq),
  UNIQUE (conversation_id, item_id)
);

CREATE TABLE IF NOT EXISTS pts_batches (
  pts         INTEGER PRIMARY KEY,
  events_json TEXT NOT NULL,
  byte_size   INTEGER NOT NULL CHECK (byte_size <= 32768)
);

CREATE TABLE IF NOT EXISTS command_receipts (
  principal_id   TEXT NOT NULL,
  command_id     TEXT NOT NULL,
  event_log_id   TEXT NOT NULL DEFAULT '',
  payload_sha256 TEXT NOT NULL DEFAULT '',
  receipt_status TEXT NOT NULL DEFAULT 'committed',
  response_json  TEXT NOT NULL,
  created_at_ms  INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (principal_id, command_id),
  CHECK (receipt_status IN ('committed', 'expired_closed', 'indeterminate_closed'))
);

CREATE TABLE IF NOT EXISTS effect_outbox (
  effect_id      INTEGER PRIMARY KEY AUTOINCREMENT,
  effect_key     TEXT NOT NULL UNIQUE,
  run_attempt_id TEXT NOT NULL,
  lane           TEXT NOT NULL,
  policy         TEXT NOT NULL,
  effect_type    TEXT NOT NULL,
  payload_json   TEXT NOT NULL,
  status         TEXT NOT NULL,
  claimed_at_ms  INTEGER,
  FOREIGN KEY (run_attempt_id) REFERENCES run_attempts(attempt_id),
  CHECK (
    (status = 'cancelled_before_dispatch' AND claimed_at_ms IS NULL)
    OR status != 'cancelled_before_dispatch'
  )
);

CREATE TABLE IF NOT EXISTS push_outbox (
  push_id               TEXT PRIMARY KEY,
  pts                   INTEGER NOT NULL,
  conversation_id       TEXT NOT NULL,
  target_interaction_id TEXT,
  priority              TEXT NOT NULL,
  expires_at_ms         INTEGER NOT NULL,
  signal_json           TEXT NOT NULL,
  dispatched            INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS queue_recovery_operations (
  command_id        TEXT PRIMARY KEY,
  principal_id      TEXT NOT NULL,
  conversation_id   TEXT NOT NULL,
  event_log_id      TEXT NOT NULL,
  payload_sha256    TEXT NOT NULL,
  target_run_ids    TEXT NOT NULL,
  next_chunk_index  INTEGER NOT NULL DEFAULT 1,
  status            TEXT NOT NULL CHECK (status IN ('draining', 'completed', 'aborted_by_dr')),
  created_at_ms     INTEGER NOT NULL,
  completed_at_ms   INTEGER
);

CREATE INDEX IF NOT EXISTS idx_queue_recovery_conv_status
  ON queue_recovery_operations (conversation_id, status);
```
<!-- GENERATED:AGENT_HOST_SCHEMA_SQL:END -->

### 5.2 单事务 `EventSink`、审批/取消派发权 SSOT 裁决、跨引擎接力与 `Early Stop`
1. **单写者提交序分配 `pts` 与 `deriveRunStatus` 唯一推导（`T01`、`T15`）**：
   - 在 `BEGIN IMMEDIATE` 事务内原子检查 `command_receipts`、递增 `last_pts + 1`、更新物化表、校验整批 `byteSize <= 32KiB` 写入 `pts_batches`、写入 `effect_outbox / push_outbox`，`COMMIT` 后按序发布；
   - `runs` 与 `run_attempts` 严禁双写执行态：`queue_state = 'queued'` 映射为 `"queued"`，`queue_state = 'cancelled_in_queue'` 映射为 `"interrupted"`，`queue_state = 'needs_user_confirmation_in_queue'` 映射为 `"needs_user_confirmation"`，`queue_state = 'awaiting_handoff'` 映射为 `"awaiting_handoff"`；`queue_state = 'delegated'` 时，若 `latestAttempt.status === 'pending_dispatch'` 则对外投影为 `"queued"`，其余状态均严格等于 `latestAttempt.status`。
2. **串行单槽位准入、精确实例匹配、`awaiting_handoff` 占槽与副作用前置冻结（`T16`、`T36`、`T45`、`T47`、`T48`）**：
   - 会话空闲且 `isConversationQueueHeld(convId) === false` 时，创建 `run_attempts(attempt_no = 1, status = 'pending_dispatch')`（对外经 `deriveRunStatus` 投影为 `"queued"`）、置 `runs.queue_state = 'delegated'` 并写入启动指令 `provider.turn.start`。`EffectWorker` 领取成功的事务原子写入 `effect_outbox(status = 'started', claimed_at_ms)` 并将会话尝试跃迁为 `run_attempts.status = 'starting'`（启动窗口崩溃可由恢复器完整接管，`T36`）；
   - **严格 `providerInstanceId` 身份匹配（`T47`）**：仅新建会话且未指定实例时允许使用默认实例。已绑定的 `RunAttempt` 无论是冷启动派发还是崩溃后对账，**必须精确匹配已注册就绪的 `provider_instance_id`**；目标实例尚未注册就绪时保留 `pending_dispatch` 或待对账状态挂起，**严禁回退交给默认实例跨账号执行或对账**；
   - **取消尚未生成 Attempt 的排队 `Run B`（含离线取消，`T16`、`T51`）**：会话忙或冻结时入队的 `Run` 不预造幽灵 `runAttemptId`（返回 `runAttemptId: null`，`runs.latest_attempt_id IS NULL`）；在线或离线 `turn.interrupt(expectedRunAttemptId: null)` 精确匹配排队中的 `Run` 并置 `queue_state = 'cancelled_in_queue'`（对外推导为 `interrupted`），不触碰活跃 `Run A`；
   - **串行单槽位调度、无副作用 `awaiting_handoff` 占槽与双释放出口、有副作用前置冻结（`T45`、`T48`、`T54`）**：
     - 当 `Attempt 1` 因 `usage_limit / auth_required` 失败且 `side_effect_may_have_started = 0`（且实例支持 `supportsProviderSwitchingViaHandoff`）时，在失败事务内直接置 `runs.queue_state = 'awaiting_handoff'` **保留串行头位占槽**（防止后序排队任务 `S` 抢先提升导致接力时同会话出现两个并发 `starting` Attempt）；普通提升、跨引擎接力与未知重试共用同一单活跃槽位准入检查 `hasOtherActiveOrReservedSlot`；若用户不换引擎直接点“继续队列”（`resumeConversationQueue`）或超过 `HANDOFF_RESERVATION_TTL_MS = 30min` 未接力，自动释放 `awaiting_handoff` 落回 `failed` 并立即提升后序 `S`（`T54`）；
     - 一旦 `side_effect_may_have_started = 1` 后发生任何失败或落入 `unknown`，**阻塞条件先于队列提升生效**：`isConversationQueueHeld` 立即推导为 `true` 冻结后序任务 `S` 且禁止自动接力；
     - `isConversationQueueHeld` 与 `resumeConversationQueue` 共用唯一阻塞事故谓词，恢复操作仅标记当前已存在且未解决的阻塞事故记录（支持指定 `targetAttemptId`），无活跃事故（且无 `awaiting_handoff` 待释放）时为严格空操作，**绝不能提前豁免未来发生的崩溃事故**。
3. **审批、取消、派发后崩溃与归档收口：`EffectOutbox` 事实不灭失裁决（`T42`、`T46`、`T55`）**：
   - 只有从 `status = 'queued'`（`claimed_at_ms IS NULL`）原子撤销才能置为 **`'cancelled_before_dispatch'`**，证明 0 次外部派发：
     - **停止先赢**：`interruptTurn` 事务内执行 `UPDATE effect_outbox SET status = 'cancelled_before_dispatch' WHERE run_attempt_id = ? AND effect_type = 'provider.interaction.respond' AND status = 'queued'`，命中的交互卡投影为 `'cancelled'`，并将 `cancelledInteractionIds` 传给 ACP 适配器先回 `{ outcome: { outcome: "cancelled" } }` 再发 `session/cancel`；
     - **派发先赢且正常在线**：Worker 已将 `respond` 置为 `'started'`（写 `claimed_at_ms`）或 `'completed'`，此后点停止不改该 Effect，`deriveInteractionCardState` 保留 `'decision_accepted / decision_applied'`；
     - **派发后、确认前崩溃与事故结案归档（`T46`、`T55`）**：Worker 已取得派发权（`status = 'started', claimed_at_ms IS NOT NULL`）并调了 `applyDecision`，但在确认前崩溃；恢复事务只能将其置为 **`'retired'`**（绝不可置为 `'cancelled_before_dispatch'`！），在所属 Attempt 事故未解决期间投影为 **`'decision_uncertain'`**；一旦用户核实工作区并执行 `retryUnknownRun`（开启 `Attempt N+1`）或 `resumeConversationQueue`（标记旧 Attempt `incident_resolved_at_ms`），卡片自动归档收敛为 **`'decision_superseded'`**（全程保留 `resolution` 历史审计事实，`T55`）。
4. **`Early Stop` 门控与真实强杀确认契约（`T31`、`T37`）**：
   - 当 `RunAttempt` 处于 `starting`（`provider_turn_started === 0`）窗口期收到 `turn.interrupt`：暂存 `pending_interrupt = 1`，待归一化 `turn_started` 到达即刻补发 `control` 车道中断；
   - **3 秒 `EARLY_STOP_GRACE_MS` 计时器严格仅在 `pending_interrupt = 1`（已收到停止请求）时启动**（正常冷启动由 `90s` 握手超时保护，绝不误杀）。超时后必须调用 `provider.abortStartingTurn`：仅确认 `"terminated"` 才置 `interrupted`；返回 `"unknown"` 必须置 `unknown`（`isConversationQueueHeld` 自动推导为 `true` 冻结后续队列）。

### 5.3 可重入崩溃恢复、双计数器崩溃熔断与灾备快照恢复隔离
1. **按 `RunAttempt` 原生绑定可重入恢复与双熔断器（`T04`、`T11`、`T30`、`T32`、`T36`、`T40`、`T41`、`T45`）**：
   - 正常进程重启时扫描 `effect_outbox WHERE policy = 'process_bound' AND status IN ('started', 'reconciling')` 及 `run_attempts WHERE status IN ('starting', 'running', 'waiting_interaction', 'cancelling')`，**按每条 `run_attempts` 自身固化的 `provider_instance_id` 路由到对应引擎实例对账**；
   - **第 1 步（双计数器分离）**：先置 `'reconciling'`；区分跨 Attempt 执行崩溃（`runs.crash_recovery_count`，满 3 次置 `failed(CRASH_LOOP_ABORTED)`，`T32`）与同一次 Attempt 内恢复核对自身连续崩溃（每次调用 `inspectTurnAfterCrash` 前先持久化 `run_attempts.reconciliation_attempt_count + 1`，满 3 次不再调 `inspectTurnAfterCrash`，直接置 `unknown(RECONCILIATION_LOOP_ABORTED)` 并自动推导 `queueHeld = true`，`T41`）；
   - **第 2 步（全生命周期通用 `<= 24KiB` UTF-8 字节动态拆批，`T40`、`T58`）**：按单批序列化事件总字节 `<= 24KiB`（`RECOVERY_CHUNK_MAX_BYTES`）动态拆分重投影所有状态发生跃迁的交互卡（不仅覆盖崩溃恢复中的 `'cancelled'` 与 `'decision_uncertain'` 卡片，同时统一复用于在线 **`interruptTurn`**、**`turn_finished`**、**`retryUnknownRun` / `resumeConversationQueue`（`'decision_superseded'`）** 及 **灾备恢复引导 `bootstrapFromAsyncDisasterBackup`**），且同一 `attempt_id` 存在多条 `started` 副作用时仅对账 1 次即短路退役剩余行，彻底消灭任何多卡片场景冲破 `32KiB` 的死锁；
   - **第 3 步（收尾防倒退守卫，`T62`）**：在**单个原子 `EventSink` 事务**内同时提交 `run_attempts` 终态；引擎收尾期迟到的 `interaction_applied` 仅校验已批准且未取消的卡片，若当前 Attempt 已处于 `'cancelling'` 或尚有其余未决审批卡，**绝不将状态倒退覆写回 `'running'`**（且若前次中断 Effect 已完结后用户再次点停止，自动分配新控制 Effect 键再次下发中断）。
2. **异步灾备快照恢复（`RPO > 0`）全量冻结、全文核对、渲染期冻结 `ExpectedRecoveryScope` 与 `<= 24KiB` 带屏障分批解冻（`T12`、`T27`、`T63`、`T113`–`T115`）**：
   - 灾备恢复引导事务原子执行：① 旋转全新 `eventLogId`；② 置 `disaster_recovery_hold = 1` 并中止所有跨代遗留 `queue_recovery_operations(status = 'draining' → 'aborted_by_dr')`；③ **将快照内全部旧代次未终态 `process_bound` Effects（含 `queued | started | reconciling`）一律置为 `'retired'`**；④ 将全部旧未终态 `runs / run_attempts`（含 `awaiting_handoff`）置为 `needs_user_confirmation` 并**同步重投影所有未决审批卡**；
   - **原始提问真源与 `<= 4,096B` 内联预览投影分离（`T113`）**：`runs.prompt_text` 完整无损保存 `<= 16KiB` 信箱命令提问全文（供引擎真实执行与灾备确认前 `getRunPromptDetail / inspectRunFullPrompt` 逐字核对 SHA-256 及末尾参数差异），而普通提交与灾备挂起写入 `timeline_items` 的 `user_message` 统一计入 JSON 转义与省略号 UTF-8 字节开销按 Unicode 码点截取至 `<= 4,096B` 并附带 `fullTextBlob(agent-local, sha256, sizeBytes)`，彻底消除 `4,097B~16KiB` 合法信箱消息因内联超限反复阻塞重连；
   - **五字段必填恢复范围契约、基于 SQLite `SAVEPOINT` 的精确拆批、最小原子事件联合字节预算、无碰撞 `attemptId / interactionId` 编码与全入口标识门禁（`T114`、`T115`、`T118`、`T119`、`T124`、`T125`、`T127`、`T129`、`T131`、`T133`）**：公共客户端/网关恢复入口在类型与运行时强制要求完整五字段 `ExpectedRecoveryScope(log, ids, blockingAttemptIds, handoffReservations, scopeDigest)` 并核验 `scopeDigest` 自洽性（缺任一字段抛 `RESUME_SCOPE_REQUIRED`；低层直调兼容路径对未提供类别亦按 `[]` 零授权比较）。展示读取与写事务核验共用单一有序查询 `readConversationRecoveryTargetsInternal`；校验通过后固化 `queue_recovery_operations(status = 'draining', next_chunk_index)`，首批与续批共用 `packExactFrozenRecoveryChunkInternal`。为保证**单条最小不可拆分事件叠加会话摘要**在极端标识下亦绝不越界或死锁，协议在网关在线/离线入口、Host 全部命令与 Provider 回报入口、以及客户端本地离线发件箱入队处**早于 `ensureAgentRegistered` 与任何写库操作**实施确定性字节上限与入箱前置校验（`MAX_ROUTING_ID_BYTES = 512B`、`MAX_RUN_ID_BYTES = 3,900B`、`MAX_MAILBOX_COMMAND_BYTES = 16KiB`，被拒请求零写入残留；`runId` 采用三段互斥无碰撞 `deriveBoundedAttemptId`；`AcpLifecycleNormalizer` 对 `> 256B` 的组合权限关联键自动切换为 `acp_perm_h_<64hex>_e<epoch>_k<seq>~` 有界单射键，Host 缺省 `interactionId` 对超长 `agentId` 自动回退至 `ix_h_<64hex>:<pts>~`，确保任意合法长标识生成的审批卡均 `<= 512B` 可被网关与客户端闭环批准；跨不同 `commandId` 重复提交已存在 `runId / itemId` 时在信箱消费层转为时间线拒绝通知，绝不队头阻塞后续合法消息）；Host SQLite 无损保存原始 `conversations.default_native_thread_ref / title`（供 `ProviderAdapter` 原样执行），线上摘要对 `> 256B` 的 `nativeThreadRef` 映射为 `75B` `ref:sha256:<64-hex>` 句柄，并在单条原子事件组超预算时由 `fitEventsConvSummariesToByteBudget` 按剩余 UTF-8 字节二分裁剪展示字段。
   - **客户端写事务读代次复核、全文复算、Schema `410` 零推断来源迁移与三端单调 `user_version` 防回写守卫（`T120`、`T121`、`T122`、`T126`、`T128`）**：客户端 `revalidateTimelineRange`、`paginateOlderUnifiedChatList` 与 `syncWithAgent -> applyDifference / applyDeltaBatches` 均在 `BEGIN IMMEDIATE` 写事务内重新读取持久游标（核对 `requestedLog !== null && current === requestedLog === replyLog`，未知 `compatibility.critical = true` 顶层事件亦必须在该写事务游标核验通过后才允许提交 `upgrade_required = 1`，迟到旧代次关键事件仅报 `STALE_EVENT_LOG_RELOAD_REQUIRED` 绝不污染新代次升级标记）；Client 副本库版本号升至 `410`（Host / Gateway 保持 `409`），凡从 `< 410` 升级的库一律不从当前游标推断回填旧行来源，而是保留草稿/游标并将存量行重置为 `(synced_event_log_id = '', stale = 1, synced_revision = 0)`，同时安装 `BEFORE INSERT / BEFORE UPDATE` 双向触发器 `CLIENT_ROW_SOURCE_REQUIRED` 阻止任何在途旧句柄写入无来源有效行；三端 SQLite 初始化在事务首句读取 `PRAGMA user_version`，高于自身支持版本时立即回滚报错（`CLIENT_SCHEMA_NEWER / HOST_SCHEMA_NEWER / GATEWAY_SCHEMA_NEWER`）。
3. **Launcher 自升级（Launcher 本身收敛至 P2 独立专项设计）**：升级快照前必须先排空并停写旧进程（禁止在旧进程继续接单产生外部副作用的情况下回滚旧 SQLite 快照），排空见 §5.5。
4. **幂等回执 GC 寿命公式（`T24`）**：
   $$\text{TTL}(\texttt{command\_receipts}) \ge 2 \times \max_{k \in \text{OfflineAllowed}}\text{COMMAND\_POLICIES}[k].\text{ttlMs}$$
   默认 `30 天 >= 2 × 7 天`（客户端本地无网队列同样由 `COMMAND_POLICIES[k].ttlMs` 单调时钟约束，不再存在第二套独立重发 TTL），终态 `effect_outbox / push_outbox` 保留 7 天后异步 `LIMIT 500` 分批清理。

### 5.4 标准 ACP CLI 通用基座 + 三层可扩展 Provider 架构（吸取 `t3code` `provider-acp / provider-core` 精髓）

为避免每接入一种 Agent（FirstPartyACP、Hermes、Claude Code、Codex、Gemini/Antigravity、OpenCode、Pi 或用户自建 Agent）就重写一套状态机与移动端协议，引擎接入层采用 **“标准 ACP 优先 + 三层渐进扩展”** 架构：

```mermaid
flowchart TB
    Orch["AgentHost Orchestrator & EventSink\n(只读 ProviderCapabilities · 绝不判断 providerKind 名字)"]
    Port["统一 ProviderAdapter 契约接口\n(startTurn / interruptTurn / abortStartingTurn / applyDecision / inspectTurnAfterCrash)"]

    subgraph Tier1["Tier 1：严格标准 ACP 通用基座 (@starlink/provider-acp · P0 首选)"]
        AcpTransport["共享 AcpTransport (stdio NDJSON · OS 进程组 (pid,pgid,startTime) · fs/* · terminal/* · mcpOverAcpBridge)"]
        AcpSessions["版本专属会话层：AcpV1Session (v1) ｜ AcpV2Session (v2 Preview)\n(按 initialize 协商出的 protocolVersion 严格隔离生命周期信号)"]
        AcpNorm["AcpLifecycleNormalizer → 输出协议无关的统一 ProviderEvent"]
        Registry["外部生态零代码即插即用：ACP Registry (SHA-256) + 本地命令 (shell: false)"]
        AcpTransport --> AcpSessions --> AcpNorm
        AcpTransport --> Registry
    end

    subgraph Tier2["Tier 2：一方受控 ACP Flavor 扩展层 (AcpFlavorHooks)"]
        Flavor["复用 Tier 1 全部传输与进程树管理，仅挂载 _meta['x-starlink/*'] 扩展钩子\n• x-starlink/turn-journal：崩溃后按 executionKey 只读对账 (升级 crashInspect=true)\n• x-starlink/subagent-tree：子 Agent 拓扑与独立状态流\n• 适用：Starlink 一方 CLI (如 FirstPartyACP)"]
    end

    subgraph Tier3["Tier 3：非 ACP 原生协议适配器 (直接实现 ProviderAdapter)"]
        Native["仅用于非 stdio ACP 的常驻守护进程或需深度原生特性的引擎\n• Hermes HTTP/WS Daemon 适配器\n• 原生支持会话分叉 (fork) / 无中断热插话 (activeSteer) / 原生历史截断的专有协议"]
    end

    Orch --> Port
    Port ==> Tier1
    Tier1 -.->|"组合扩展 (不复制传输层)"| Tier2
    Port -.->|"同构事件流按需接入"| Tier3
```

#### 1. 三条核心分层纪律
1. **Tier 1 零私有特判铁律**：通用 `@starlink/provider-acp` 严格遵循官方 ACP 规范，**严禁在通用适配器内塞入任何 `if (agentId === 'xxx')` 的厂商补丁或私有 RPC**。某个第三方 ACP CLI 缺少能力时，通过 `ProviderCapabilities` 诚实关闭对应能力位交由编排层优雅降级。
2. **按实例（`providerInstanceId`）隔离而非按驱动名路由**：同一机器可并存多个同驱动实例（如工作账号与个人账号的两个 Claude ACP 实例、不同 Profile 的两个 FirstPartyACP 实例），各自拥有独立凭据、目录与子进程池；启动子进程时默认执行**环境净室剥离（Ambient Env Scrubbing）**，不泄漏宿主机未授权的环境变量，且用户上传附件一律暂存在项目目录树**外部**（严禁拷入工作区绕过引擎沙箱审批）。
3. **健康检查绝对被动（Passive Health Checks）**：后台在线探测与模型列表刷新绝不调用会拉起 MCP Server、执行 Hook 或触发浏览器登录的 `openSession`。

#### 2. `AcpLifecycleNormalizer`：严格隔离 ACP v1 与 ACP v2 Preview 生命周期差异（`T43`）
ACP v1 与 ACP v2 Preview 的帧生命周期语义存在根本差异，**严禁在编排层混用 v1 完成条件判断 v2 会话**。`@starlink/provider-acp` 共享底层 `stdio` 与进程树管理，但按每条连接 `initialize` 协商出的 `protocolVersion` 分派至 `AcpV1Session` 或 `AcpV2Session`，经 `AcpLifecycleNormalizer` 归一化为统一的领域事件：

<!-- GENERATED:ACP_NORMALIZED_EVENTS_TS:START -->
```typescript
export type AcpSessionLifecycleState = "idle" | "running" | "requires_action" | "unknown";

export type AcpV2ReplayCursor =
  | string
  | {
      readonly type: string;
      readonly [key: string]: unknown;
    };

export type NormalizedProviderEvent =
  | { readonly type: "session_authenticated"; readonly methodUsed: "authenticate" | "auth/login" }
  | {
      readonly type: "session_state_synchronized";
      readonly sessionId: string;
      readonly state: AcpSessionLifecycleState;
    }
  | {
      readonly type: "session_restored";
      readonly sessionId: string;
      readonly droppedReplayUpdates: number;
      readonly synchronizedState?: AcpSessionLifecycleState;
    }
  | {
      readonly type: "session_restore_failed";
      readonly sessionId: string;
      readonly code: number;
      readonly message: string;
    }
  | { readonly type: "prompt_accepted"; readonly messageId: string }
  | { readonly type: "turn_started" }
  | { readonly type: "output_delta"; readonly text: string }
  | {
      readonly type: "interaction_requested";
      readonly interactionId: string;
      readonly externalInteractionId?: string;
      readonly rpcRequestId: string | number;
      readonly sessionId: string;
      readonly connectionEpoch: number;
      readonly promptPreview: string;
      readonly options: readonly InteractionOption[];
    }
  | { readonly type: "turn_completed"; readonly textPreview: string }
  | { readonly type: "turn_cancelled" }
  | {
      readonly type: "turn_failed";
      readonly failureReason: "usage_limit" | "auth_required" | "general";
      readonly message: string;
    };
```
<!-- GENERATED:ACP_NORMALIZED_EVENTS_TS:END -->

| 生命周期阶段 | `AcpV1Session`（ACP v1 规范） | `AcpV2Session`（ACP v2 Preview 规范） | 归一化输出与防误杀契约 |
| --- | --- | --- | --- |
| **登录鉴权** | `authenticate` | `auth/login`（支持 `auth/logout`） | 统一映射为实例级鉴权状态与移动端 OAuth/设备码登录卡 |
| **会话恢复与防重放** | `session/load`（强制全量重放历史 `session/update`）→ 开启 `SessionLoadGate` 丢弃握手期历史重放帧；**若 `session/load` 返回 JSON-RPC `error`，立即复位 `restoreInFlightId = null` 并发出 `session_restore_failed`（`T64`）** | `session/resume`：**完整保留官方四态 `idle \| running \| requires_action \| unknown`**（严禁将 `requires_action` 与 `unknown` 折叠为 `idle`！`T70` / Probe F），产出 `session_state_synchronized` 并在失败时复位重放门 | **四态无损同步，恢复异常零死锁，跨 `sessionId` 串流严格过滤** |
| **提交轮次与启动确认** | `session/prompt` 阻塞整轮直至结束；收到首条非重放 `session/update` 或反向工具/权限请求时发 `turn_started` | **严格分离插入确认（`promptAccepted`）与前台活动证据（`foregroundActivityObserved`）**：`{ messageId }` 仅置 `promptAccepted = true`；此后若收到**无前台活动且无显式 `stopReason/lastStopReason` 的重复 `state_update: idle` 快照，一律忽略绝不误发 `turn_completed`**（`T70` / Probe F） | 彻底隔离“入队回执 + 重复空闲快照”与“真实前台执行完结” |
| **正常结束与取消收口** | 若有未决 `request_permission` 先回 `{ outcome: { outcome: "cancelled" } }` 再发 `session/cancel`；以原 `session/prompt` 返回 `stopReason: "end_turn" \| "cancelled"` 为准 | 发 `session/cancel` 后，从 `state_update`（兼容 `stopReason / lastStopReason`）识别回到 `idle` 并**同步清空 `activePromptRpcId = null`**（前置 `promptAcceptedOrStarted` 栅栏防残余 `idle`；清空 `activePromptRpcId` 防紧随其后的 `-32800 Request cancelled` 错误响应重复触发第二条 `turn_failed` 终态事件！`T53`、`T64`） | **单轮次严格至多产出 1 条终态事件**，杜绝双终态状态机污染 |

#### 3. 将“本地 IDE 协议（ACP）”接入“持久多端移动网关（AMG）”的其余五大阻抗弥合契约

| 序号 | 标准 ACP 的原生局限 / 陷阱 | AMG 宿主运行时（`@starlink/provider-acp`）的弥合机制 |
| --- | --- | --- |
| **1** | **无跨崩溃 `turnId` 查询**：标准 ACP `sessionId` 强、但 `turnId / requestId` 弱且无崩溃后对账 RPC | **分级对账 + OS 进程组收割**：宿主机按 `attempt_id` 持久化子进程 `(pid, pgid, startTime)` 三元组（防 PID 复用误杀，`Z` 僵尸态视为已死）。崩溃重启后先收割残留进程组：Tier 1 标准 ACP 诚实置 `unknown`（自动推导 `queueHeld = true`）；Tier 2 一方 CLI 协商 `_meta["x-starlink/turn-journal"]` 后按 `executionKey` 精准恢复终态 |
| **2** | **`session/cancel` 是无回执通知**：劣质第三方 CLI 可能忽略取消信号卡死不退 | **按需 `Early Stop` + 进程树级 `abortStartingTurn`**：仅在 `pending_interrupt = 1` 时启动 `3s` 启动中止计时（运行中取消则启动 `15s` 收口计时）；超时未收到对应版本取消终态信号时，按进程组 `SIGTERM → SIGKILL` 强杀并核验 `(pgid, startTime)` 清空后才返回 `terminated`（无法证明子孙进程清空则返回 `unknown` 冻结队列） |
| **3** | **Agent 反向调宿主 `terminal/*` 与 `fs/*`**：高频终端流会写爆同步库，恶意的第三方 Registry Agent 可能越界读写 | **`CommandOutputHub` 旁路 + `clientPolicy` 沙箱**：`terminal/*` 实时输出直通内存 `CommandOutputHub`（`16KiB` UTF-8 预算），`EventSink` 仅落 `<=4KiB` `tool_call_group` 状态摘要与 `outputBlob`；调用写文件/命令执行前即置 `side_effect_may_have_started = 1`；`fs/*` 强制 Canonical 软链解析（兼容 macOS `/tmp → /private/tmp`）并校验 `cwd + extraRoots` 白名单 |
| **4** | **不支持热插话（Steer）与原生对话回滚（Rollback）**：ACP 无法运行中改 Prompt，也无法截断 Agent 侧上下文 | **`ProviderCapabilities` 编排层无感降级**：① **插话**：标准 ACP 声明 `supportsSteeringByInterruptRestart: true`，编排层自动“中断当前轮 → 合并新消息重开下一轮”；② **回滚**：宿主恢复 Git 文件后解绑旧 `sessionId`，下一轮自动 `session/new` 注入保留的对话上下文；③ **跨引擎接力**：`side_effect_may_have_started = 0` 且遇 `usage_limit` 时，保留旧 `RunAttempt` 审计记录并在同一 `Run` 下新建 `Attempt 2` 切引擎续跑 |
| **5** | **无头服务器无法弹本地浏览器登录 & 宿主工具注入** | **移动端远程 OAuth/设备码中继 + `mcpOverAcpBridge`**：解析 `initialize.authMethods` 与 `stderr`（预留 `32KiB` 缓冲容纳超长 OAuth URL）转为手机端登录交互卡；通过带 `generation` 隔离的 `mcpOverAcpBridge` 向 ACP Agent 注入宿主 MCP 工具，点 Stop 时 `stopCalls` 立即掐断在途 MCP 请求 |

#### 4. 统一适配器一致性测试门禁（`@starlink/provider-testing`）
无论 Tier 1（通用 ACP v1 与 v2 各自独立录制真实会话转录！）、Tier 2（Extended ACP Flavor）还是 Tier 3（Hermes 原生），**缺少真实录制转录（`ReplayTranscript`）的协议版本严禁声明通过准入**，必测跨引擎高频踩坑项：
- **ACP v1 / v2 双层准入（单元测试 + 真实 CLI 实录门禁）**：仿真套件中的 `T43 / T50` 为合成协议帧的 `AcpLifecycleNormalizer` 状态机一致性单元测试；**在 `@starlink/provider-acp` 接入正式仓库宣称生产准入前，必须补充真实 ACP CLI 录制的 v1 与 v2 NDJSON 转录回放验收（当前标记为 Stage-1 工程接入待验证项）**；
- **延迟配置宣告与 `"Default"` 哨兵剥离**：等待 `session/new` 吐出可用配置后再应用，绝不把 `"Default"` 字符串当作模型 ID 发给引擎；
- **异常退出全量收口（Terminal Settlement）**：完成、取消、`usage_limit` 与子进程异常退出四条路径，均必须将所有打开的工具调用、子 Agent 与未决权限请求收口至终态。

### 5.5 升级：换进程与版本并存（`T171–T174`）
升级采用约束换取简单：不支持任意版本混跑，违反约束的一方被明确拒绝，而不是出错。

1. **先网关，后宿主机与客户端**：客户端领取 `wsTicket` 与宿主机 `SOUTH_HELLO` 都携带 `protocolVersion`，网关只支持当前版本与上一个版本。更旧的返回 `PROTOCOL_VERSION_TOO_OLD`，须升级；更新的返回可重试的 `PROTOCOL_VERSION_TOO_NEW`，等网关升级后自然接上。不带版本号的对端按版本 1 处理。Endpoint 流格式另有自己的 `streamProtocol`（§9）。
2. **控制库同一时刻只有一个结构版本可写**：滚动升级时，新副本先迁移控制库；旧副本的每个写事务都核对 `user_version`，不符即回滚并返回可重试的 `GATEWAY_SUPERSEDED`，随后摘除就绪并断开全部连接。因此迁移不必兼容旧代码，代价是切换时所有连接各重连一次。旧副本已发出、来不及记录结果的指令，由新副本按既有规则与 Host 对账。
3. **宿主机先排空，再换进程**：排空期间不启动新任务，照常收指令、停止与审批；正在执行的任务全部结束后报告完成。新任务留在 Agent 本地队列，由接替的进程启动。等待审批的任务也算正在执行，因此排空没有时限；未排空就结束进程时，在途任务按崩溃处理，记为 `unknown`，不自动重跑。本机与平台托管相同，后者在排空之后再做挂起准备（§6.6）。
4. **一份 Host 数据同一时刻只由一个进程使用**：启动时占用与数据库同目录的锁，占不到即以 `HOST_DATA_IN_USE` 退出，在兑换启动授权之前就检查。锁由操作系统随进程释放。
5. **不得让旧版本打开新数据**：回滚程序而保留新数据库时，旧版本以 `HOST_SCHEMA_NEWER` 拒绝启动。回滚到升级前的数据库快照，必须按灾备恢复换代（§5.3 第 2 条）。
6. **客户端升级后自动解锁**：`upgrade_required` 闭锁时记录拦下它的事件名；新版本认识该事件时，打开本地库即解除闭锁，从原游标继续读，仍有不认识的关键事件则再次锁定。

---

## 6. 云端轻网关：`Durable Command Mailbox`、一次性票据、宿主机登记、削峰与路由（`apps/agent-gateway`）

### 6.1 网关极简控制面持久化 Schema（零聊天历史表 · 由 `schema.ts` 自动同步生成）

<!-- GENERATED:GATEWAY_CONTROL_SCHEMA_SQL:START -->
```sql
CREATE TABLE IF NOT EXISTS agent_registry (
  agent_id                TEXT PRIMARY KEY,
  owner_account_id        TEXT NOT NULL,
  host_mode               TEXT NOT NULL DEFAULT 'local_hosted',
  revoked                 INTEGER NOT NULL DEFAULT 0,
  endpoint_allowlist_json TEXT NOT NULL DEFAULT '["chat"]',
  connection_generation   INTEGER NOT NULL DEFAULT 0,
  authority_epoch         INTEGER NOT NULL DEFAULT 0,
  lease_holder_id         TEXT,
  active_credential_id    TEXT,
  display_name            TEXT
);

CREATE TABLE IF NOT EXISTS agent_credentials (
  credential_id  TEXT PRIMARY KEY,
  agent_id       TEXT NOT NULL,
  public_key_jwk TEXT NOT NULL,
  origin         TEXT NOT NULL CHECK (origin IN ('pairing', 'rotation', 'launch')),
  created_at_ms  INTEGER NOT NULL,
  ended_at_ms    INTEGER,
  end_reason     TEXT CHECK (end_reason IN ('superseded', 'revoked')),
  CHECK ((ended_at_ms IS NULL) = (end_reason IS NULL))
);

CREATE TABLE IF NOT EXISTS agent_launches (
  agent_id                TEXT PRIMARY KEY,
  launch_id               TEXT NOT NULL,
  grant_sha256            TEXT NOT NULL UNIQUE,
  redeemable_at_ms        INTEGER NOT NULL,
  expires_at_ms           INTEGER NOT NULL,
  needs_disaster_recovery INTEGER NOT NULL,
  redeemed_credential_id  TEXT
);

CREATE TABLE IF NOT EXISTS machine_bindings (
  agent_id      TEXT PRIMARY KEY,
  machine_id    TEXT NOT NULL,
  binding_id    TEXT NOT NULL UNIQUE,
  workspace_dir TEXT NOT NULL,
  created_at_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_machine_bindings_machine ON machine_bindings (machine_id);

CREATE TABLE IF NOT EXISTS machine_presence (
  machine_id            TEXT PRIMARY KEY,
  connection_generation INTEGER NOT NULL,
  online_until_ms       INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS cloud_agents (
  agent_id                TEXT PRIMARY KEY,
  orchestrator_id         TEXT NOT NULL,
  host_busy               INTEGER NOT NULL DEFAULT 0,
  host_event_log_id       TEXT,
  host_head_pts           INTEGER NOT NULL DEFAULT 0,
  idle_since_ms           INTEGER NOT NULL,
  wake_requested_until_ms INTEGER NOT NULL DEFAULT 0,
  unbound_at_ms           INTEGER
);
CREATE INDEX IF NOT EXISTS idx_cloud_agents_orchestrator ON cloud_agents (orchestrator_id);

CREATE TABLE IF NOT EXISTS mailbox_commands (
  agent_id                TEXT NOT NULL,
  mailbox_seq             INTEGER NOT NULL,
  account_id              TEXT NOT NULL,
  conversation_id         TEXT NOT NULL DEFAULT '',
  client_command_id       TEXT NOT NULL,
  command_kind            TEXT NOT NULL,
  target_run_id           TEXT,
  payload_sha256          TEXT NOT NULL DEFAULT '',
  submitted_event_log_id  TEXT,
  dispatched_event_log_id TEXT,
  command_json            TEXT,
  status                  TEXT NOT NULL DEFAULT 'pending',
  claim_id                TEXT,
  claim_conn_gen          INTEGER,
  claim_authority_epoch   INTEGER,
  claim_expires_at_ms     INTEGER,
  reject_code             TEXT,
  reject_message          TEXT,
  created_at_ms           INTEGER NOT NULL DEFAULT 0,
  command_expires_at_ms   INTEGER NOT NULL,
  tombstone_expires_at_ms INTEGER NOT NULL,
  PRIMARY KEY (agent_id, mailbox_seq),
  UNIQUE (agent_id, client_command_id),
  CHECK (
    (status IN ('pending', 'rejected') AND command_json IS NOT NULL)
    OR (status IN ('claimed', 'dispatched_unconfirmed'))
    OR (status IN ('committed', 'cancelled', 'expired', 'indeterminate') AND command_json IS NULL)
  )
);

CREATE INDEX IF NOT EXISTS idx_mailbox_commands_ordering
  ON mailbox_commands (agent_id, conversation_id, status, mailbox_seq);
```
<!-- GENERATED:GATEWAY_CONTROL_SCHEMA_SQL:END -->

#### v6.1 / v6.2 契约与 Schema 差异清单（规范已定，代码尚未落实的部分）
会话定序与快车道（§6.2）、宿主机登记与南向鉴权（§6.6）已经落实，本清单只列剩余的契约与 Schema 差异：信箱归属与 Cell 切换（§6.4）。

本文中 `GENERATED` 区块取自源码，反映当前代码，不手工改写。落地时应先改 `contracts.ts` / `schema.ts` 并按三端各自的 `user_version` 做事务迁移，再按源码更新这些区块并删去对应条目；全部落实后删除本清单。

| 位置 | 变更 | 用途 |
| --- | --- | --- |
| `mailbox_commands` | 增加 `requires_reconfirmation INTEGER NOT NULL DEFAULT 0` | 有损切换后的待确认标记 |
| `mailbox_ownership`（新表） | `account_id` 主键、`mailbox_epoch`、`owner_cell_id`、`last_promotion ('initial' \| 'planned' \| 'lossless' \| 'lossy')` | §6.4 |
| Host `sync_state` | 增加 `min_fenced_mailbox_epoch INTEGER NOT NULL DEFAULT 0` | 拒绝旧 Cell |
| `SOUTH_WELCOME`、北向握手响应、`command.submit` 应答 | 携带 `mailboxEpoch` | Host 围栏；客户端发现归属切换 |
| `host.consumeMailboxCommand` | 携带 `requiresReconfirmation` | 有损切换后不自动执行 |
| 客户端 `local_pending_commands` | `status` 增加 `accepted`；增加 `accepted_mailbox_epoch INTEGER`；记录保留到指令进入终态 | §6.4 补投 |

已有的 `agent_registry` 行都来自自报身份，没有凭证，升级后须重新登记，不做自动迁移。

### 6.2 单表 `mailbox_commands` 完整状态机与端到端 `COMMAND_POLICIES` 时钟契约（`T14`、`T20`、`T21`、`T25`、`T26`、`T38`、`T39`、`T44`、`T49`）
1. **`COMMAND_POLICIES` 单一真源准入、可注入网关权威时钟与端到端 `clientElapsedMs` 预算封顶（`T44`、`T49`）**：
   - 入箱前统一查 `policy = COMMAND_POLICIES[command.kind]`：`policy.offlineAllowed === false`（如高风险审批 `interaction.resolve`、`conversation.resumeQueue`、`conversation.switchProvider`）一律硬拒绝 `OFFLINE_COMMAND_KIND_FORBIDDEN`；
   - **任何缺省路径均严禁回退使用客户端 `command.nowMs`（`T49`）**：网关由服务端注入可信单调/墙钟时钟源 `gatewayClock.now()` 计算 `rxNowMs`；
   - **端到端总寿命封顶（防“客户端离线 14m + 网关离线 14m = 28m > 15m”，`T49`）**：客户端冲刷本地离线队列时上报本机单调时钟已耗时长 `clientElapsedMs`；网关执行保守夹逼 `clampedElapsed = clamp(clientElapsedMs ?? 0, 0, policy.ttlMs)`（客户端上报值**只能缩短、绝不能延长**网关预算上限！）并计算 `command_expires_at_ms = rxNowMs + (policy.ttlMs - clampedElapsed)`。客户端进程冷重启（`bootId` 变化导致单调已耗时长不可证）时，客户端直接本地丢弃短效 `runAttempt` 级离线 `turn.interrupt` 指令。
2. **全入口先登记 `claimed` 租约后派发、派发代次锚定三值历史证据（`committed / expired_closed / indeterminate_closed`）、实际派发扣时与可执行状态转移表（`T26`、`T60`、`T66`、`T68`、`T78`、`T81`、`T84`、`T85`、`T86`、`T88`–`T92`）**：
   - **全客户端写入口合一 + 实际派发时刻扣减排队耗时（`T66, T78, T81, T86, T89, T92`）**：包括客户端 `clickApprovalOnClient` 在内的所有写操作统一经 `submitMailboxCommand` 入账（`routeToActiveAgent` 仅限只读拉取）。网关保留原始 `command_expires_at_ms`，在前序依赖结清、真正派发给 Host 的时刻重新扣减排队等待时间并下发 `remainingBudgetMs`，再由 Host 本机单调时钟继续计时；且仅已结算终态墓碑允许在 `>30d` 且新请求通过准入后回收，未结算记录永不因超期重复请求被删（`T91`）；
   - **网关持久化 `dispatched_event_log_id` 与三值历史证据完整性（`T85, T90`）**：网关在首次向在线 Host 派发或被 `claimMailboxBatch` 认领时持久化该连接真实的 `dispatched_event_log_id`（与客户端提交的 `submitted_event_log_id` 分列保存）。对账未查到回执时，始终先写入关闭记录阻止迟到提交，但仅在 `dispatched_event_log_id !== null && dispatched_event_log_id === currentEventLogId` 且 `commandCreatedAtMs >= receipt_history_floor_ms` 时返回 `expired_closed`（`expired`）；即使客户端传 `submittedEventLogId = null` 且灾备恢复机时钟重合（`0ms`）或偏慢（`-1000ms`），仍确定性返回 `indeterminate_closed`（`indeterminate`）；
   - **停止以目标提交送达的时间线为准（`T169`）**：灾备换代后，客户端可能还拿着旧画面，或从未同步过。同一信箱里的目标提交若首次派发就落在当前时间线上，停止必然指向它，网关随停止下发 `targetEventLogId`，Host 据此执行；否则仍以客户端提交时的画面为准，旧画面上的停止不得误停换代后的同名任务；
   - **全链路单一规范化 `payload_sha256`（`T68, T84`）**：全部用户命令强制校验同一规范化语义摘要，同 `commandId` 篡改任意目标参数必抛 `COMMAND_ID_PAYLOAD_MISMATCH`；
   - **直接驱动运行时的 `mailbox_commands` 可执行状态转移表（由 `contracts.ts` `MAILBOX_SETTLEMENT_TRANSITIONS` + `resolveMailboxTransitionRule` 约束运行时并自动同步生成，竖线已转义）**：

<!-- GENERATED:MAILBOX_SETTLEMENT_TABLE_MD:START -->
| 规则 ID (`ruleId`) | 原状态 (`fromStatuses`) | 策略守卫 (`pathGuard`) | 触发事件 (`trigger`) | 目标状态 (`to`) | `command_json` 约束 | 唯一裁决真源 (`authority`) |
| --- | --- | --- | --- | --- | --- | --- |
| `enqueue_offline_pending` | `(new_offline)` | `offline_allowed` | submitMailboxCommand (Agent offline) | `pending` | `not_null` | Gateway clock & COMMAND_POLICIES |
| `enqueue_online_blocked` | `(new_online)` | `offline_allowed` | submitMailboxCommand (Agent online, predecessors unsettled or lane slots exhausted) | `pending` | `not_null` | Gateway mailboxPredecessors + lane slots |
| `preregister_online_claimed` | `(new_online)` | `any_policy` | submitMailboxCommand pre-dispatch (bound to claimId + connGen + authorityEpoch) | `claimed` | `policy_dependent` | Gateway active route lease (offlineAllowed=false stores command_json=NULL) |
| `claim_open_batch` | `pending \| dispatched_unconfirmed \| claimed` | `any_policy` | claimMailboxBatch (connGen superseded or lease expired; lease-only claim) | `claimed` | `preserve` | Gateway two-phase lease claim (preserves prior dispatched_event_log_id; first-dispatch epoch stamped per-entry pre-send) |
| `demote_transport_unconfirmed` | `claimed \| dispatched_unconfirmed` | `any_policy` | RPC transport / reconciliation failure before Host proof | `dispatched_unconfirmed` | `policy_dependent` | settleMailboxByClaim CAS (non-cancellable until Host receipt check) |
| `cancel_pending_by_user_or_revoke` | `pending` | `offline_allowed` | cancelMailboxCommand OR revokeAgentCredential on never-delivered row | `cancelled` | `null` | Gateway CAS (ONLY never-delivered pending rows may become cancelled) |
| `scrub_dispatched_on_revoke` | `claimed \| dispatched_unconfirmed` | `any_policy` | revokeAgentCredential on already-dispatched row | `dispatched_unconfirmed` | `null` | Gateway revocation scrub (purges body, preserves unverified delivery fact) |
| `settle_committed` | `claimed \| dispatched_unconfirmed` | `any_policy` | Host EventSink commit ACK OR Host reconcileOrCloseCommandEligibility -> committed | `committed` | `null` | Host command_receipts(receipt_status='committed') + settleMailboxByClaim CAS |
| `settle_expired_proven_unexecuted` | `claimed \| dispatched_unconfirmed` | `any_policy` | Host TTL expiry notice OR Host reconcileOrCloseCommandEligibility -> expired_closed | `expired` | `null` | Host complete history + command_receipts(receipt_status='expired_closed') + settleMailboxByClaim CAS |
| `settle_indeterminate_history_gap` | `claimed \| dispatched_unconfirmed` | `any_policy` | Host reconcileOrCloseCommandEligibility -> indeterminate_closed (DR log rotation or GC floor gap) | `indeterminate` | `null` | Host sync_state(event_log_id, receipt_history_floor_ms) + command_receipts(receipt_status='indeterminate_closed') |
| `settle_rejected_orphan_durable` | `claimed \| dispatched_unconfirmed` | `offline_allowed` | Host reports target conversation deleted (rejected_orphan, offlineAllowed=true, online or offline) | `rejected` | `not_null` | Host conversation check + settleMailboxByClaim CAS (48h visible notice) |
| `abort_online_synchronous_rejection` | `claimed \| dispatched_unconfirmed` | `any_policy` | Online synchronous ProtocolInvariantError OR online-only (offlineAllowed=false) rejected_orphan | `(deleted)` | `deleted` | settleMailboxByClaim CAS (zero persisted approval body on disk) |
| `converge_indeterminate_with_commit_proof` | `indeterminate` | `any_policy` | Verified Host command_receipts(receipt_status='committed') proof presented later | `committed` | `null` | Host verified commit receipt proof + Gateway CAS |
<!-- GENERATED:MAILBOX_SETTLEMENT_TABLE_MD:END -->
3. **原子 `claimed` 领取、按会话定序、停止/审批快车道与跨端 `cancel` 互斥（`T25`、`T38`、`T44`、`T56`、`T60`、`T134–T138`）**：
   - **为什么不按整台 Agent 排队**：v6.0 要求同一 Agent 的全部指令严格头位 FIFO。这样一来，会话 A 的一条指令迟迟得不到应答时，会话 B 的“停止”也要等它的租约和对账全部超时，违背 §1.1 第 5 条。各会话在 Host 上是独立的串行槽位，跨会话的先后没有业务含义，因此定序域收窄为 `(agentId, conversationId)`；
   - **依赖规则（唯一真源 `mailboxPredecessors`）**：指令 `X` 只等待**同一会话内 `mailbox_seq` 更小、尚未进入终态**（`pending / claimed / dispatched_unconfirmed`），且符合下表的指令。没有这样的前序即为“就绪”，可以立即派发：

     | 指令 `X` | 必须等待的前序 | 可以越过的前序 | 理由 |
     | --- | --- | --- | --- |
     | `ordered` 车道：`turn.submit`、`conversation.*` | 同会话所有更早的 `ordered` 指令 | `control` 指令 | 保持同会话的提交顺序；停止与审批以 `runId` / 冻结卡片定位目标，不影响后续任务的语义 |
     | `turn.interrupt(runId = R)` | 仅 `turn.submit(runId = R)` | 其余全部，包括更早的审批 | 保留“先提交、后停止”：停止不会先于它要停的任务到达；而该提交自身又会等待更早的 `conversation.create` |
     | `interaction.resolve` | 同会话更早的 `turn.interrupt` | 其余全部 | “先停止、后批准”时，批准不得抢先放行；反向的“先批准、后停止”允许停止先到，Host 按 `T42` 的“停止先赢”作废该卡 |

     依赖只指向更小的 `mailbox_seq`，因此不会成环；判断只使用 `conversation_id`、`command_kind`、`target_run_id`、`status` 这些路由列，不解析正文，因此定序时无需解密信箱正文（§6.5）；
   - **并发窗口与预留名额**：`ordered` 车道每台 Agent 最多 `MAILBOX_ORDERED_INFLIGHT_MAX` 条在途，且每个会话至多 1 条；`control` 车道另有 `MAILBOX_CONTROL_INFLIGHT_RESERVED` 条**专用**名额，`ordered` 不得占用。即使所有 `ordered` 名额都被卡住，停止与审批仍能立即发出。就绪指令多于名额时，各车道内按 `mailbox_seq` 选取；
   - **只认领就绪指令**：`claimMailboxBatch` 在一个写事务内计算就绪集并认领名额以内的行，未就绪的行保持 `pending`、不分配租约。每次结算、超时、断连或租约到期后重新计算：结果未知的指令立即让出名额，自己则等到租约到期再对账。认领和 `mailbox_seq` 分配必须在事务内互斥，Pod 内存中的锁只能作为优化，不能作为正确性依据；
   - **旧死连接即时接管（`T60`）**：Agent 以更高 `(mailboxEpoch, connectionGeneration)`（或更高 `authorityEpoch`）重连时，**无需干等 30s 租约超时**，立即接管旧连接尚未结算的 `claimed` 指令；接管后同样按上表定序，同会话的前序先对账、后序再派发；
   - **在线提交走同一条路径**：在线提交先登记信箱行，就绪则直接派发；未就绪且 `offlineAllowed = true` 时以 `pending` 入箱并返回 `accepted_by_mailbox`，不占住调用方。`offlineAllowed = false` 的指令（审批、恢复队列、切换引擎）未就绪时不入箱、不留正文，返回可重试的 `MAILBOX_PREDECESSOR_PENDING`，由用户当面重试；
   - **Host 侧要求**：Host 必须能同时接收多条 `consumeMailboxCommand`，并逐条独立应答，不得等待前一条应答后才读取下一条。落盘仍由单写者 `EventSink` 串行提交并分配 `pts`，因此跨会话到达顺序变化不影响客户端看到的全局顺序；
   - **停止的等待上界**：目标提交已结清或本就不在信箱中时，停止的排队等待为 `0`。目标提交已派发但未结清时，停止只等这一条，最坏等到它的租约（`30s`）与对账结束。目标提交**从未派发**（仍为 `pending`，例如同会话前一条卡住）时，客户端应直接用 `mailbox.cancel` 撤回它，立即生效且不经过 Host；撤回返回 `MAILBOX_ALREADY_CLAIMED`，或提交仍在本机而结果未知（`OUTBOX_DELIVERY_UNKNOWN`，§7.4）时，改发停止。Host 完全失联时任何规则都无法送达停止，界面应显示“停止等待送达”，不得显示为已停止；
   - **相对剩余预算与服务端授时隔离（`T44`、`T60`）**：网关随每条指令下发 `claimNowMs` 与相对值 `remainingBudgetMs`，Agent `EventSink` 与 `Early Stop` 3s 计时器一律采用受控服务端/本机单调时钟，**彻底免疫客户端 `+1h` 伪造 `command.nowMs` 时钟偏移**；
   - **同批离线“提交即撤/停”与首轮提升兼容（`T56`、`T62`）**：停止会等待同批的目标提交先结清；`ConversationSummaryView` 显式暴露 `activeRunAttemptId`；离线信箱支持 `conversation.create / markRead / updateMeta` 全套策略准入指令，且 `turn.interrupt(expectedRunAttemptId: null)` 同时兼容尚未分配 Attempt 的排队项与同批刚唤醒/刚提升的首轮 `attempt_no = 1` 未完结项；
   - **迟到旧 `claimId` 严格隔离（`T38`）**：`settleClaimedMailboxEntry` 原子校验 `WHERE status = 'claimed' AND claim_id = ?`（`changes !== 1` 即抛 `STALE_MAILBOX_CLAIM`）。
4. **超期指令同样严格走两阶段 `claim → Agent 落盘回执 → Gateway 置 NULL`（`T39`、`T44`、`T52`）**：对 `command_expires_at_ms < gatewayClaimNowMs` 的超期指令，网关在 `claimBatch` 中同样分配 `claimId` 租约下发并标记 `ttlExpiredAtGateway: true`，**绝不在网关事务内跨网查 Agent 或提前抹掉 `command_json = NULL`**；Agent 本地先查 `command_receipts`（若此前曾执行成功仅丢 ACK 则回 `committed`，否则在本地 `EventSink` 落盘 `MAILBOX_COMMAND_TTL_EXPIRED` 提示后回 `expired`），网关收到合法 `claimId` 结算 ACK 后才原子置 `command_json = NULL`——即使中途断网重连也绝不丢失过期提示。
5. **拒绝绝不静默吞单（`T20`）**：Agent 消费已领指令若遇到业务拒绝（如 `expectedRunAttemptId` 已切换或已结束，或目标任务已被撤回、过期而从未到达），目标会话仍存在则在本地 `EventSink` 追加 `command_rejected_notice` 未读提示项后置 `status = 'committed', command_json = NULL`；目标会话不存在或已删则先写入关闭回执，再置信箱行 `status = 'rejected'`（保留 48h 推回客户端标红提示）。先封口是因为会话可能随后才建立，此时旧连接上迟到的同一请求不得再执行。

6. **可执行模型**：协议规则由 `specs/` 下的 Quint 模型描述，改动规则时先改模型。CI 做三件事：`npm run verify:model` 在小规模场景里穷举所有交错，检查下列性质；`npm run verify:proofs` 检查其中一部分性质的证明；`npm run test:model` 把模型生成的操作序列重放到真实实现上，逐步比对状态。

   | 模型 | 范围 | 主要性质 | 重放 |
   | --- | --- | --- | --- |
   | `mailbox.qnt` | 单副本内的认领、租约、定序、名额、停止与审批、崩溃恢复 | 每次尝试至多启动一次；停止最终生效，生效后不再启动、不再放行审批；账本终态与 Host 事实一致 | 是 |
   | `network.qnt` | 多客户端 × 多网关副本 × 多 Agent：迁移、吊销、重新配对、网关滚动升级 | 一条指令至多执行一次；只有当前连接能领到指令；作废的凭证连不进来；吊销只影响被吊销的 Agent；被取代的副本不再写入 | 是 |
   | `launch.qnt` | 云端实例的启动授权与写者租约（§6.6） | 两个实例不会同时认领副作用；旧备份必按灾备方式启动 | 是 |
   | `recovery.qnt` | 灾备恢复换代（§5.3） | 旧时间线的任务不自动重跑；先提交后停止在换代后仍成立 | 是 |
   | `handoff.qnt` | 引擎接力（§5.2），多个客户端各持新旧画面 | 同一会话不并行；放弃过的任务不复活；动过手的任务不接力 | 是（换引擎目前只有内核接口，没有客户端入口） |
   | `upgrade.qnt` | 宿主机换进程与协议版本并存（§5.5） | 排空过的升级不打断任务；一份数据只有一个使用者 | 是 |
   | `machines.qnt` | 大脑、机器与网关之间的绑定、票据与代次（§6.7） | 旧大脑不能再操作机器；解绑后机器上不留执行进程 | 是 |
   | `wake.qnt` | 云端大脑何时必须运行（§6.7 第 5 点） | 大脑里还有任务时必不会被当作空闲；没有事情时不会卡在“忙” | 是 |
   | `orchestrator.qnt` | 编排方与节点怎样启停大脑（§6.7 第 6 点） | 声明“旧实例已终止”时必属实；每台 Agent 至多一条未结束的启动；安定下来时大脑的有无与需要相符 | 是 |
   | `deletion.qnt` | 解绑满期限后删除大脑数据（§6.7 第 7 点） | 用户没有解绑或没满期限，数据必定还在；会话还能打开时，它引用的对象一个不少 | 否（各步由 `test/brain-data.test.ts` 检查） |
   | `client.qnt` | 客户端本地发件箱、跨重启过期与审批冻结（§7.4、B4、B11） | 本机撤回的指令不到达网关；滞留/已送达的指令重启后不丢 `attempted`；停止不越过目标提交；审批至多执行一次且不误批换代新卡 | 是 |
   | `cells.qnt` | Cell 切换与补投（§6.4） | 不重复执行；撤回过的任务不复活 | 否（代码未实现） |

   **证明与穷举的区别。** 穷举只说明那几组规模里没有反例。下列性质另有 Lean 证明（`specs/proofs/`），对任意多个节点、启动、对象、故障和步数都成立，且只依赖 Lean 自带的三条标准公理：
   - `deletion.qnt` 的全部性质；
   - `orchestrator.qnt` 的“声明旧实例已终止时必属实”“至多一条未结束的启动”“记为已退出的启动确已没有进程，也不会再有”。“安定下来时与需要相符”仍只有穷举；
   - `network.qnt` 的全部性质，包括：一条指令不论经哪个副本、重发几次、Agent 迁移几次，至多执行一次；凭证一旦作废（吊销或被新凭证取代），就不能再凭它连上来，凭它建立的旧连接也从那一刻起领不到指令；
   - `mailbox.qnt` 的“每次尝试至多启动一次”“停止生效后不再启动、不再放行审批”“账本终态与 Host 事实一致”。“停止生效”这一条以任务编号只用于一次提交为前提：编号由客户端随机生成，重复使用时说不清停止针对哪一次。其余关于名额与同会话串行的性质仍只有穷举。

   **停止必定生效。** 上面都是“坏事不会发生”，网络再差、进程随时崩溃也成立；“停止最终生效”则必须对网络有所要求，否则机器永远不上线就是反例。前提（证明里的 `Calm`）是：从某个时刻起，Host 一直连着网关，网关发出的请求都在放弃等待之前得到应答，时钟在走，每条车道至少有一个名额。在此前提下已证明，对任意规模：
   - 每条没结清的指令最终都会结清，不论前面排着多少条；
   - 此时提交的停止，只要会话存在，最终必为 `committed`（除非用户自己撤回），而且从那以后，它针对的任务不再处于排队、启动、执行或等待审批，用户此后明确要求的重试不算（同样以任务编号只用于一次提交为前提）。之前提交、但尚未逾期也没有开始对账的停止同样如此。

   **没有证明、也不能由此推出的：**
   - 引擎收到中断后真的停下来。协议只保证中断意图不丢、不被后来的启动或审批越过；停不下来时由 `Early Stop` 与进程树终止兜底，不能确认就记 `unknown`；
   - 网络一直不安定时停止何时送达，以及具体要多少秒。停止逾期或已转入对账时，可能如实地以 `expired` 告终；
   - 吊销之前已经发出的请求仍可能执行；被吊销的旧连接立即领不到新指令，但别的副本要等到下一次复核（每 20 秒）才断开它；
   - 密码学、密钥保管与回执保留期限：模型把它们当作正确的前提。

   证明的对象就是同一份模型，不另写一份；模型与代码是否一致仍由重放检查，证明不覆盖这一点。其余模型只有穷举。

   客户端以同一 ID 重发（§7.4）在模型里是任何时候都可能发生、且不改变任何状态的动作；发件箱自身的断网、撤回与重启由 `test/client-outbox.property.test.ts` 随机交错覆盖。

### 6.3 一次性 `wsTicket` 握手、逐 RPC 权限、实时吊销与慢库削峰（`T24`、`T33`、`T34`）
1. **10 秒一次性 `wsTicket`（URL 零长效凭证，`T33`）**：客户端先通过 HTTPS `POST /v1/ws-tickets`（校验 Bearer/DPoP）在 Redis 生成 `amg:wsticket:{nonce}`（TTL `10s`，绑定 `accountId, deviceId, scopes`），随后连接 `wss://<gw>/ws/client?ticket={nonce}`；网关在 HTTP Upgrade 时执行原子 `GETDEL` 一次性核销，重放或过期票据直接 `401` 拒绝；连接建立后每个 RPC 独立核验 `scopes`，支持连接内 `AUTH_REFRESH` 无感续期。
2. **解绑/吊销毫秒级强断与单写者租约同步失效（`T24`、`T61`）**：写者租约只发给当前有效凭证的持有者（`acquireLease`，§6.6），`issuePreviewTicket` 强制校验 `owner_account_id` 归属与 `revoked = 0`（严防跨账号夺取租约或窃取预览票据）；吊销 `agentId` 时原子置 `revoked = 1, active_credential_id = NULL, lease_holder_id = NULL`（运行中实例的凭证与租约同时失效），清空待领 `Mailbox` 并广播 `FRM_FIN(CREDENTIAL_REVOKED)` 强断双通道连接与隧道子流。
3. **心跳 `headPts` 自愈（`T18`）与 `publishShedder` 自适应削峰（`T34`）**：
   - Agent 每 `25s` 心跳上报 `{ eventLogId, headPts }`，网关对比在线订阅端 `ackedPts < headPts` 自动补发 `NOTIFY_HINT`（治愈“网关回完发布 ACK 后、转发前崩溃”盲区）；
   - 非核心活动状态落库连续 **3 次耗时 `>= 3s`** 时，`publishShedder` 自动开启 **30s 削峰保护**（每 30s 放行 1 个探测写请求，成功后立即解除削峰），确保数据库抖动期核心指令与消息转发零阻塞。

### 6.4 信箱归属与 Cell 切换：已受理的指令去哪里（v6.1，`T139–T143`）
**原则：信箱属于账号，不属于某个集群。** 备 Cell 不启用一份新的空信箱，而是接管同一份信箱的写入权。否则旧 Cell 已经答复“已受理”的指令会滞留，用户又可能已经锁屏或卸载 App，§1.3 的承诺就不成立。

1. **“已受理”的含义**：控制面 SQL（`agent_registry`、`mailbox_commands`、`mailbox_ownership`）独立于 K8s 集群部署，并在同一地域内跨可用区同步复制。网关只有在本地与至少一个其他可用区都已持久化后，才能返回 `accepted_by_mailbox`；撤回与结算同理。同步副本不可用时宁可返回可重试错误，也不得悄悄降级为异步写入。Redis 只存路由与 `wsTicket`，切换时可全部丢弃并重建。
2. **写入权与围栏**：
   - 每个账号在 `mailbox_ownership` 中只有一个 `owner_cell_id`。网关的每个信箱写事务都要核对自己持有当前 `mailbox_epoch`，不匹配即回滚并关闭该账号的南北向连接；
   - 归属切换在一个事务中写入 `mailbox_epoch + 1` 与新的 `owner_cell_id`。Host 从 `SOUTH_WELCOME` 得到 `mailboxEpoch` 并持久化最大值，此后拒绝更小代次的连接及其在途指令，所以失联但仍存活的旧 Cell 无法继续派发；
   - 有损切换时，旧地域的数据库可能仍可在本地写入，单靠归属表无法阻止它答复“已受理”。因此切换前必须先从边缘层撤下旧地域的路由，并尽可能停掉其写入；旧地域恢复后只能以只读身份加入，将其未终态指令按 `clientCommandId` 去重后导入现任信箱，其中 `turn.submit` 一律标记待确认，完成前不得丢弃旧库。
3. **三种切换**：

   | 场景 | 信箱处理 | 用户看到的结果 |
   | --- | --- | --- |
   | **计划内迁移** | 旧 Cell 停止受理新写入 → 等在途租约结算或到期 → 确认副本追平 → 推进 `mailbox_epoch` → 新 Cell 开始受理 | 短暂重连，零丢失 |
   | **同地域集群或可用区故障（无损）** | 提升已同步的 SQL 副本，推进 `mailbox_epoch`。`pending` 继续等待派发；`claimed / dispatched_unconfirmed` 沿用既有的接管与 Host 对账流程，不盲目重发 | 指令继续投递，零丢失 |
   | **整个地域不可用（有损，RPO > 0）** | 使用跨地域异步副本。推进 `mailbox_epoch` 的同一事务内，将所有恢复出的未终态 `turn.submit` 置 `requires_reconfirmation = 1` | 恢复出的任务等用户确认；未复制到的指令按第 4 条补投 |

   无法证明副本已追平时，一律按有损处理。
4. **有损切换的补投**：客户端收到 `accepted_by_mailbox` 后不删除本地副本，只标记 `accepted` 并记录 `mailboxEpoch`，直到指令进入终态。客户端在**首次发出时**就记录 `mailboxEpoch`，并拒绝比已见最大值更小的连接。判断依据是状态而不是事件：凡记录的 `mailboxEpoch` 小于已见最大值，不论是 `accepted` 还是已发出却没等到应答，都先用原 `clientCommandId` 查询结果；仅当信箱查无记录且未超出原 TTL 时，才以**同一个 `clientCommandId`** 补投，已耗时照常扣减。补投的 `turn.submit` 同样置 `requires_reconfirmation = 1`，因为它可能曾在另一台设备上被撤回，而撤回记录没有复制过来。已在旧 Cell 执行过的指令会命中 Host 的 `command_receipts`，直接返回 `committed`，不会再次执行。
5. **待确认指令的处理**：带 `requires_reconfirmation` 的行可能已在旧 Cell 派发过，网关不得凭 `pending` 状态直接撤回，撤回与到期都须经 Host 对账封口。Host 先查 `command_receipts`；没有回执且 `requiresReconfirmation = true` 时，将 `turn.submit` 落为已有的 `needs_user_confirmation_in_queue`，不启动引擎，也不阻塞其他会话。`turn.interrupt` 仍按 TTL 与 `runAttemptId` 校验后执行；元数据指令按幂等规则执行。
6. **吊销不能因切换而失效**：凭据吊销与解绑的频率低、后果重，必须在跨地域副本也持久化后才返回成功。有损切换后，`authority_epoch` 取本地值与 Host 上报的 `min_fenced_authority_epoch` 中的较大者再加一，避免租约代次回退。
7. **明确不承诺的情况**：地域级灾难中，若指令尚未跨地域复制，且原设备已卸载 App 或丢失本地数据，则指令无法找回，系统也无法知道它存在过。若产品要求消除这一例外，就必须把“已受理”改为跨地域同步写入，代价是每次离线提交增加一次跨地域往返，且任一地域故障都会影响受理。

**未采用的方案**：① 备 Cell 启用新的空信箱（v6.0 写法）：已受理指令滞留；② 只靠客户端重发：无法覆盖“提交后卸载 App”；③ 双 Cell 同时可写再合并：撤回与领取会各自成功，破坏终态不可逆。

### 6.5 不做端到端加密：明文边界与保护措施
**决定（2026-12-31）**：不做端到端加密。TLS 在边缘终结，网关能读取经过它的命令正文、同步内容、终端输出和推送摘要；未投递的 `command_json` 在信箱中最长保留 7 天。两种部署模式相同。

**必须做到的保护**：
- **传输加密**：所有南北向连接与跨集群链路使用 TLS；
- **信箱正文静态加密**：`command_json` 以 KMS 管理的信封密钥加密后写入，数据库文件、副本与备份中都不得出现明文正文。§6.2 定序所需的路由列保持明文，网关仅在派发时解密正文（`T144`）；
- **最小化访问**：只有网关服务身份可以解密。人工解密须逐次授权并留审计记录；日志与审计遵守 §9.5，不含正文；
- **用完即删**：指令进入终态后立即清除正文，仅保留幂等墓碑。

**静态加密防不住什么**：它只保护数据库泄露的情形，运营方与被攻破的网关仍能读取正文。`payload_sha256` 仍以明文摘要保存，数据库泄露后，短文本（如审批选项）可能被猜出。

**对外说法**：不得宣称“端到端加密”或“运营方无法看到内容”。本机托管的准确说法是“聊天历史保存在你的设备上，内容经由我们的网关转发，网关可以读取”。

**未采用的方案**：① 首版全面端到端加密：配对、换机、恢复码与密钥轮换都要首版完成；② 先留密文信封、以后再启用：须提前改动协议与幂等摘要。**接受的代价**：以后若要补做端到端加密，信箱、推送、幂等摘要与老客户端都要迁移，应作为一次协议大版本升级处理。

### 6.6 宿主机登记与南向鉴权（v6.2，`T145–T158`）
**要解决的问题**：v6.0 中 Host 在 `SOUTH_HELLO` 里自报 `accountId` 与 `agentId`，网关首次见到某个 `agentId` 就登记给自报的账号；拨号票据虽已实现，但默认不强制，也没有说明 Host 凭什么领取。结果是能连到网关的人可以冒充 Agent。

**原则**：
- **一台 Agent 的身份是一对密钥。** 私钥在 Host 上生成，不离开 Host；网关只保存公钥，因此网关数据库泄露后也无法冒充 Agent；
- **账号只从登记记录得出。** Host 不再上报 `accountId`，网关由凭证查到 Agent，再由 Agent 查到账号；
- **同一时刻一台 Agent 只有一把有效密钥。** 两种部署模式只在“谁有权批准绑定密钥”上不同，绑定之后的连接、轮换与吊销完全相同。

#### 1. 归属
| 事实 | 唯一所有者 | 说明 |
| --- | --- | --- |
| Agent 属于哪个账号 | `agent_registry.owner_account_id` | 只在登记时写入一次，之后不可更改。换账号须清空 Host 数据目录，登记为新 Agent |
| 哪把密钥有效 | `agent_registry.active_credential_id` | 单一指针天然保证至多一把；`agent_credentials` 只追加历史与失效原因，不另存“是否有效” |
| 私钥 | Host 的 `HostKeyStore` | **绝不写入 Host SQLite**，否则会随备份、Litestream 与磁盘快照扩散 |
| 本机是哪台 Agent（`agentId`） | Host SQLite | 由网关生成（128 位随机数），登记成功后写入。身份跟随数据，Host 启动参数不再接受 `agentId` 与 `accountId` |
| 哪个云端实例应当运行某台 Agent | 云端编排方（§6.7） | 网关只执行编排方的决定，不自行推断 |

`credentialId` 取公钥的 JWK 指纹（RFC 7638，SHA-256）。签名算法接受 `EdDSA`（Ed25519，默认）与 `ES256`（便于使用硬件密钥）。

#### 2. 唯一的绑定操作 `activateCredential`
所有登记途径最终都调用这一个控制面事务：核对账号归属 → 写入 `agent_credentials` → 将 `active_credential_id` 指向新密钥（旧密钥随即失效）→ 清空租约 → 提交后断开旧密钥的全部连接。除轮换外，同时递增 `authority_epoch`。
- 对同一公钥重复调用返回首次结果，因此应答丢失后可以安全重试；已失效的公钥不能重新激活；
- **`agent_registry` 的行只能由登记流程创建。** 南向连接、租约申请、客户端提交指令都不得顺带建行，未知 `agentId` 返回 `AGENT_NOT_FOUND`。否则任何已登录用户都能抢先占用一个 `agentId`。

#### 3. 本机托管：配对
用户在电脑上运行 `starlink-host enroll`，用手机 App 扫码批准。流程参照 RFC 8628（设备授权），但不下发令牌，只绑定公钥：

```mermaid
sequenceDiagram
    participant H as Host（用户电脑）
    participant G as 网关
    participant A as App（已登录）
    H->>H: 生成密钥对，私钥存入 HostKeyStore
    H->>G: POST /v1/agent-enrollments（公钥、机器名、已有 agentId；用私钥签名）
    G-->>H: enrollmentId、userCode、二维码地址（10 分钟有效）
    H->>H: 显示二维码、userCode 与密钥指纹短码
    A->>G: 按 userCode 查看（需 agent.manage）
    G-->>A: 机器名、系统、来源地区、指纹短码
    A->>G: 批准
    H->>G: 每 5 秒查询结果
    G-->>H: 已批准，附批准账号的脱敏名称
    H->>H: 用户在电脑上确认该账号
    H->>G: 确认（用私钥签名）
    G->>G: activateCredential
    G-->>H: agentId、credentialId
```

- **两端都要确认，各防一种攻击**：App 端确认指纹，防止用户被诱导批准攻击者的机器；电脑端确认账号，防止看到 `userCode` 的人抢先批准，把这台电脑接到他自己的账号下，从而能在上面执行命令。后者更严重，因此电脑端确认不可跳过；无人值守时须以 `--expect-account <accountId>` 事先指定账号，不匹配即失败；
- `userCode` 为 1 位 Cell 路由字符加 8 位随机字符（取自 RFC 8628 建议的 20 个辅音字母，约 34.5 位熵），只能被批准一次。每个账号 10 分钟内最多输错 5 次，来源 IP 另行限流；
- 待批准的登记尚不属于任何账号，因此只存在受理它的 Cell 的 Redis 中，边缘层按路由字符转发；确认后由该 Cell 调用账号所属 Cell 的 `activateCredential`。Redis 丢失时用户重新配对即可；
- 激活成功后，向该账号的全部设备推送“新机器已接入”。

**重新配对**：

| Host 上的情况 | 处理 |
| --- | --- |
| 没有数据库 | 登记为新 Agent |
| 有数据库，有密钥（例如被解绑后重新接入） | 生成新密钥，恢复原 Agent；App 明示“将取代现有机器” |
| 有数据库，没有密钥（换机、从备份恢复） | 同上，且 Host 无法证明本地数据是最新的，因此按 §5.3 灾备恢复引导启动：轮换 `eventLogId`，未完成任务等用户确认 |
| 数据库属于其他账号 | 拒绝，返回 `AGENT_OWNED_BY_OTHER_ACCOUNT` |

#### 4. 云端托管：一次性启动授权
云端实例没有人在旁边批准，由编排方授权。编排方以服务身份调用网关：访问令牌的验证方式与北向相同（JWT/JWKS），但使用**独立的签发方与受众**，且只能操作 `host_mode = 'cloud_managed'` 的 Agent。未配置编排方时，这组接口不启用。

0. **创建**：编排方以 `POST /v1/agents`（`requestId`、`accountId`、`displayName`）为账号创建 `cloud_managed` 的 Agent，此时还没有凭证。`agentId` 由编排方身份与 `requestId` 派生，因此重试得到同一台；同一 `requestId` 换账号则拒绝。云端 Agent 不能走本机配对，解绑后也不能再启动，须另行创建；
1. **每次启动、唤醒、迁移或从快照恢复，编排方都先调用** `POST /v1/agents/{agentId}/launches`，声明 `launchId`、`previousInstance`（`terminated` 或 `unknown`）与 `dataOrigin`（`same_volume` 或 `restored_backup`）；
2. 网关在一个事务中**立即使旧密钥失效**、递增 `authority_epoch`、断开旧连接，并返回一次性 `launchGrant`（256 位随机数，10 分钟有效）。网关只保存其哈希；同一 Agent 只有最近一次授权有效；
3. 编排方通过不进入快照的通道（实例元数据服务等）把 `launchGrant` 交给新实例。实例在内存中生成新密钥，以 `POST /v1/agent-launches/redeem` 兑换，网关执行 `activateCredential`。同一公钥重复兑换返回相同结果，不同公钥兑换已用过的授权则被拒绝。编排方以同一 `launchId` 重试时换发授权，原授权作废，等待时间不重新计算；已兑换的 `launchId` 不能再用。**上一次授权从未兑换时，它剩余的等待时间与灾备标记由下一次授权继承**，因为那次启动没有发生，更早的实例仍可能在运行；
4. `dataOrigin = 'restored_backup'` 时，Host 按 §5.3 灾备恢复引导启动。

| 场景 | 为什么安全 |
| --- | --- |
| **休眠后唤醒** | 每次唤醒都是一次新启动，使用新密钥，休眠前的密钥已失效 |
| **迁移** | 先使旧实例失效，再让新实例接入，中间短暂离线；指令在信箱中等待 |
| **从磁盘快照恢复，或同一快照启动多个实例** | 密钥不在磁盘上，只有拿到最新 `launchGrant` 的实例能接入 |
| **从内存快照恢复** | 内存会连同密钥和进程标识一起复制。因此做内存快照前，编排方必须先让 Host 进入挂起准备：停止认领副作用、放弃租约、清除内存与 tmpfs 中的密钥。恢复后的进程只能重新领取授权，并据此重建守护进程；编排方须在快照拍摄之后才签发新授权。不支持对未做准备的 Host 做内存快照 |
| **实例内仅 Host 进程崩溃** | 密钥保存在实例的 tmpfs 中，重启后继续使用；tmpfs 也丢失时，由编排方重新启动 |

**旧实例失联但仍在运行时**，网关无法远程停掉它，只能拒绝它连接。因此：
- `cloud_managed` 的 Host 只在租约有效期内认领新的外部副作用。租约 `60s`，由 `SOUTH_PING` 续期，不写 SQL 或 Redis。`SOUTH_PING` 以 `ackedPongNonce` 带上网关最近收到的 `SOUTH_PONG` 的 `nonce`，Host 以自己发出那次 `SOUTH_PONG` 的时刻起算，因此网络延迟只会缩短租约。首个租约从发出 `SOUTH_HELLO` 起算（网关收到后才核对凭证），无须等待两轮心跳。单调时钟与系统时钟都须在期内，因为虚拟机挂起时单调时钟可能不走。租约过期后停止认领，已在运行的任务照常落盘；
- 网关只为 `30s` 内复核过凭证的连接续租（见第 6 点的传播上界）。Pod 连不上控制面时停止续租，云端 Agent 随之暂停新任务；这是防止双跑的代价；
- `previousInstance = 'unknown'` 时，新授权在 `90s`（传播上界 `30s` + 租约 `60s`）后才能兑换，期间返回可重试的 `PREVIOUS_LEASE_ACTIVE`，`terminated` 时立即可兑换。编排方对 `terminated` 的真实性负责；
- `local_hosted` 不受此限制：Mac 断网后仍应继续执行本机任务，它也没有编排方会启动第二个实例。

#### 5. 连接握手：网关出题，Host 签名
Control 与 Data 两条连接使用同一套握手，**取代 v6.0 的 HMAC 拨号票据**：

1. WebSocket 建立后，网关先发 `SOUTH_CHALLENGE { nonce }`（256 位随机数，只存在这条连接的内存中）；
2. Host 在 `SOUTH_HELLO` / `DATA_HELLO` 中带上 `proof`：以当前私钥签名的 JWS，头部 `typ = "starlink-south-proof+jwt"`、`kid = credentialId`，正文为 `{ aud, pool, nonce, agentId, workerBootId }`。`aud` 是 Host 配置中的网关地址，`pool` 为 `control` 或 `forward`；
3. 网关核对签名、`aud`、`pool` 与 `nonce`，再确认该凭证正是 `active_credential_id`、Agent 未解绑；Data 连接还要求 `workerBootId` 等于当前租约持有者。全部通过后才分配连接代次、登记路由并应答；
4. `SOUTH_WELCOME` 携带 `authorityEpoch`，Host 将其最大值持久化到 `min_fenced_authority_epoch`，拒绝更小的代次。

- 签名只对这条连接的 `nonce` 有效，截获后无法重放；`aud` 使其他站点骗到的签名对真网关无效。校验不依赖 Host 的系统时钟，也不需要跨 Pod 共享防重放集合或 HMAC 密钥，Data 连接落到任何 Pod 都能独立校验；
- **身份属于连接**：握手之后的帧不再携带 `agentId` 与 `accountId`，网关一律使用握手得到的身份；
- 连接地址中的 `?agentId=` 仅供边缘层选择 Cell，不作为身份依据，与 `proof` 不一致时拒绝；
- 未通过握手的连接：`10s` 内必须完成，首帧不超过 `8KiB`，不登记路由、不写库；升级请求按来源 IP 限流，单租户限流（§9.3）在握手通过后计入；
- **没有关闭鉴权的开关**。测试与本地开发由 `gateway-testkit` 生成密钥并走同一流程。

**同一把密钥出现在两台机器上**（例如整盘克隆）：凭证相同而 `workerBootId` 不同的新连接到来时，网关先向旧连接发一次 `SOUTH_PING`。`2s` 内没有应答，视为旧进程已退出，由新连接接管并递增 `authority_epoch`；有应答则说明两个进程同时在运行，保留旧连接，以 `AGENT_ALREADY_RUNNING` 拒绝新连接，并提示用户重新配对其中一台。`workerBootId` 相同则是普通断线重连，直接接管，`authority_epoch` 不变。

#### 6. 轮换、解绑与断开
- **轮换**：Host 先把新私钥持久化为“待生效”，再在已鉴权的 Control 连接上发送新公钥，并用新私钥对本连接的 `nonce` 签名。成功后切换；中途崩溃则重启后先用新密钥连接，返回 `CREDENTIAL_UNKNOWN` 时改用旧密钥。`local_hosted` 默认每 90 天轮换一次；`cloud_managed` 每次启动都换新密钥，无需轮换；
- **解绑**（`DELETE /v1/agents/{agentId}`，需 `agent.manage`）：置 `revoked = 1` 并清空 `active_credential_id`，其余沿用 §6.3 第 2 条。只有所有者重新配对才能解除 `revoked`，其他代码路径不得将其清零；
- **传播上界**：失效事件在 Cell 内广播并立即断开连接。广播可能丢失，因此每个 Pod 每 `30s` 批量复核在线连接的 `active_credential_id`，最迟 `30s` 断开；
- **Host 如何应对断开**：

| 关闭码 | 原因 | Host 的动作 |
| --- | --- | --- |
| `4403` | `CREDENTIAL_SUPERSEDED`、`CREDENTIAL_REVOKED`、`CREDENTIAL_UNKNOWN` | 停止重连与认领副作用，保留本地数据。云端实例检查是否有新的 `launchGrant`；本机提示用户重新配对。轮换中的 `CREDENTIAL_UNKNOWN` 按上文先试旧密钥 |
| `4409` | `AGENT_ALREADY_RUNNING` | 退避重试，并在本机提示 |
| 其他 | 网络、限流、控制面不可用等 | 按 §9.3 退避重试。**不得把控制面故障报告为凭证无效**，否则一次数据库故障会让全部机器要求重新配对 |

- **Cell 切换**：配对、轮换与解绑和吊销一样，须在跨地域副本持久化后才返回成功（§6.4 第 6 条）。云端启动频繁，不等待跨地域副本，否则任一地域故障都会使实例无法唤醒；代价是有损切换后 `cloud_managed` 的凭证一律失效，由编排方重新启动实例。

#### 7. 与客户端权限的衔接
北向权限在 `agent.read / agent.write / agent.approve / agent.endpoint` 之外增加 **`agent.manage`**：查看与批准配对、解绑 Agent。它单独成项，因为批准配对决定哪台机器能收到用户的指令。Host 凭证只能用于南向握手，不能换取 `wsTicket` 或访问 `/a/{agentId}/*`；用户令牌也不能用于南向连接。

审计记录登记、批准、激活、轮换、解绑与每次拒绝的原因，只含 `agentId`、`credentialId` 与来源，不含 `userCode`、`launchGrant`、签名与 `nonce`。

#### 8. 防不住什么
- 攻击者已在用户电脑上取得同一系统用户的权限时，可以直接使用密钥。硬件密钥只能防止密钥被带走；
- 密钥文件被复制且原机器离线时，攻击者可以接入，直到用户重新配对或解绑。原机器上线后会收到 `4409` 或 `4403` 并提示用户；
- 编排方被攻破即等于全部云端 Agent 被攻破，但不影响本机托管的 Agent。

**未采用的方案**：① 继续使用 HMAC 拨号票据：仍需另一种凭证去领票，还要在 Pod 间共享密钥与防重放集合，首次连接还多一次往返；② 长期 Bearer 令牌：网关侧存有可冒用的秘密，且会随日志与备份泄露；③ mTLS：TLS 在边缘终结，证书身份须由边缘转述给网关，信任面更大，还要运营一套 CA；④ 在 App 生成长配对码再粘贴到电脑：手机上看到的码难以输入电脑，且无法核对机器身份；⑤ 云端实例跨启动保留同一密钥：密钥会进入快照，无法区分克隆。

### 6.7 云端编排：vmia 里的大脑与外面的机器（v6.4，`T176–T195`）
**要解决的问题**：§6.6 规定了云端实例怎样取得身份，但没有说实例由谁启停，也没有说命令在哪里执行。本节把一台云端 Agent 拆成两部分：

- **大脑**：宿主机（会话、排队、审批、同步）加引擎（模型循环与引擎自己的会话记录），运行在 vmia 里。没有任务就休眠；
- **机器**：真正执行命令、读写文件的地方，可以是用户的电脑，也可以是云端机器。代码仓库只在机器上。

一台机器可以同时被多个大脑使用；大脑可以直连机器，也可以经网关中转。

**原则**：
- **大脑里不执行模型生成的命令。** 机器连不上时明确失败，绝不改在大脑里执行；
- **直连与中转使用同一套协议和同一种凭据**，区别只在字节走哪条路，引擎不知道走的是哪条；
- **vmia 保持通用**，不认识 starlink，也不认识机器；
- **传状态，不传事件**：编排各方只交换“现在是什么样、应当是什么样”，丢失、重复或重启之后重新对齐即可。

本机托管（§6.6 第 3 点）不变：大脑与机器在同一台电脑上，引擎直接在本地执行。

#### 1. 组成与归属
```text
App ──▶ 网关 ◀── 控制 ── 大脑（vmia）── 直连 ───────────▶ 机器（machine-connector ─▶ exec-server）
          ▲ ◀── 中转 ──────┘                                │
          └────────────── 控制 + 中转隧道（机器主动拨出）◀──┘
编排：agent-orchestrator ◀─长轮询─ vmia-node（每个 vmia 节点一个）─▶ vmia ─▶ cloudfs-metadata、对象存储
```

| 组件 | 职责 |
| --- | --- |
| `packages/machine-link` | 大脑与机器两端共用：拨号、选路、验票。大脑一侧在本机回环上给引擎提供一个 `exec-server` 地址 |
| `apps/machine-connector` | 每台机器一个。保持到网关的连接，验证来访的大脑，为每个大脑单独启动一个执行进程 |
| `apps/agent-orchestrator` | 决定哪台 Agent 的大脑应当运行、在哪个 vmia 节点上运行；是网关启动接口（§6.6 第 4 点）的唯一调用方 |
| `apps/vmia-node` | 每个 vmia 节点一个。唯一调用 vmia 的一方，只主动向外连接 |
| `apps/cloudfs-metadata` | 实现 vmia 定义的 cloudfs 元数据协议。每次 `fsync` 都经过它，因此独立部署：编排方停机不影响运行中的大脑 |

| 事实 | 唯一所有者 | 说明 |
| --- | --- | --- |
| Agent、机器各属于哪个账号，哪把密钥有效 | 网关登记表 | 机器沿用 §6.6 的密钥与配对流程，只是登记类型为 `machine` |
| 哪台 Agent 可以用哪台机器、工作目录在哪 | 网关 `machine_bindings` | 一台 Agent 至多绑定一台机器，一台机器至多 64 台 Agent。由用户授权（`agent.manage`），大脑与机器都不能自行添加 |
| 会话、任务、审批 | 大脑里的宿主机 | 与现在相同；机器不保存会话 |
| 文件内容、进程是否还在运行 | 机器 | 大脑不缓存，也不推测 |
| 大脑现在是否需要运行 | 网关，由第 4 点推导 | 编排方不另存“应当运行” |
| 哪个节点运行哪次启动 | 编排方 `launches` | 部分唯一索引保证每台 Agent 至多一条未结束的启动 |
| 大脑数据的当前版本、谁能写 | `cloudfs-metadata`（任期与版本） | 旧大脑在下一次提交时被拒绝并结束 |

#### 2. 大脑与机器之间的协议
**直接采用 Codex 的 `exec-server` 协议**（WebSocket 上的 JSON-RPC：启动进程、读写输出、文件操作、断线后接续会话），不另行设计。宿主机仍以 ACP 驱动引擎，引擎的命令与文件操作则发往 `exec-server`，因此宿主机的会话、审批与同步都不用改。

不用 ACP 自带的 `fs/*` 与 `terminal/*`：ACP v2 已提议删除它们，引擎支持也不普遍。

- **引擎范围**：首版大脑只支持 Codex（用户 2026-12-31 决定），经 `codex-acp` 驱动，其他引擎的任务一律以 `ENGINE_CANNOT_EXECUTE_REMOTELY` 失败。其他引擎须先有等价的远端执行能力，否则只能用于本机托管；
- **版本**：该协议仍标为实验性，因此大脑镜像与 `machine-connector` 固定使用同一版本的 Codex，握手时比对，不一致返回 `MACHINE_PROTOCOL_MISMATCH`，不做多版本兼容；
- **大脑里的其他执行入口一律关闭**：引擎的本地环境、本地 MCP 进程与钩子都不启用；需要的放到机器上运行。大脑镜像以系统级的 `/etc/codex/requirements.toml` 关闭它们，用户配置和代码仓库里的配置都不能覆盖。在 vmia 以外以 `--exec-on machine` 运行宿主机时没有这份约束，只保证命令与文件操作发往机器。

#### 3. 连接、鉴权与围栏
1. **凭据**：大脑经已鉴权的 Control 连接向网关领取**机器票据**。它是网关签名的 JWT，写明 `agentId`、`machineId`、`bindingId`、工作目录、`authorityEpoch`，`5 分钟`内有效，只用于建立连接。网关签发前核对绑定关系与双方未解绑；
2. **验票在机器上进行**，只需网关公钥。直连与中转因此安全性相同，中转者不能替大脑作主。多个网关副本须以 `--machine-ticket-key` 共用一把签名密钥，缺省时各自现场生成，只适合单副本；
3. **中转**：机器没有公网地址也能用，因为隧道由机器主动拨出。大脑连接网关的 `/m/{machineId}`，网关在隧道上开一条流（§9.6 的传输接口）并原样转发字节。所说的 hub 就是网关的这一转发部分，以后可以单独部署，协议不变；
4. **直连**（可选，由机器主人开启）：机器握手时报告自己的 `https://` 地址，网关随票据转告大脑，不落库。大脑每次连接都先试直连，`1 秒`内没有建立、证书不可信或被拒绝时就走中转，并向用户说明原因。除回环外必须使用 TLS，证书校验通过之后才送出票据；证书文件每小时重新读取，更换证书不必重启。直连期间机器与网关断开不影响已有连接。控制连接始终经过网关，直连的只有执行流量；已经走中转的连接不会中途切换，下次重连时再试直连；
5. **引擎拿不到票据**：引擎只连本机回环上的 `machine-link`，由它领票、选路和重连；
6. **一台 Agent 只有一个大脑能操作机器**：每次启动 `authorityEpoch` 都会增加（§6.6）。机器记住每台 Agent 见过的最大值，拒绝更小的；见到更大的，先结束该 Agent 旧的执行进程，再接受新连接。失联的旧大脑因此无法继续操作这台机器；
7. **断线**：短暂断线由 `exec-server` 的会话接续处理，命令继续运行，输出不丢。大脑 `10 分钟`没有回来，机器结束它的执行进程。结束时连同脱离进程组的后台命令一起清理，后者靠扫描 `/proc`，因此只在 Linux 上有效；
8. **解绑与改绑**：网关把该机器**完整的**绑定列表（含 `bindingId` 与 `authorityEpoch`）推给机器，变化时立即推送，另每 `20 秒`复核一次；机器据此切断并结束不再允许的进程。改绑工作目录后，已有会话从下一次任务起在新目录执行，会话记录保留。机器此时若连不上网关，已有的直连最长还能维持 `1 小时`（单条连接的上限）。

#### 4. 多个大脑共用一台机器
- 每个大脑有自己的执行进程，可以单独结束，互不影响连接；
- **默认一个工作目录只绑定一台 Agent**，由网关在写入绑定的事务内检查；同一仓库建议各用一个 `git worktree`。用户可以明确选择共用目录；
- 共用目录时，系统**不裁决文件冲突**：命令可以改动任何文件，加锁只会给人虚假的安全感。这与几个人同时登录一台电脑相同；
- **绑定一台机器，等于允许该 Agent 以机器上那个系统用户的身份执行任何命令。** 工作目录只是起点，不是边界。绑定时须向用户说明；需要限制时，用单独的系统用户运行 `machine-connector`。云端机器同一时间只属于一个账号。

#### 5. 何时唤醒、何时休眠大脑
网关为编排方提供 `GET /v1/cloud-agents/state?since={version}`（编排方身份，只含它创建的 Agent）。**总是返回全量**：`version` 是内容摘要，与 `since` 不同就立即返回，相同则最多等 `25s`；网关重启或换副本都不影响它。每行是 `agentId`、`revoked`、`unboundAtMs`、`needed`、`idleSinceMs`，另附网关时钟 `serverNowMs`。等待期间网关每 `500ms` 重算一次，因为状态可能由别的副本写入。

`needed` 为真的条件是以下任意一条：
1. **信箱里有值得处理的指令。** 绑定了机器的 Agent，其 `turn.submit` 要等机器在线才派发，在此之前留在信箱，可撤回，沿用 7 天期限；同会话排在它后面的指令随之等待。于是合盖的电脑开盖后任务自动开始，等待期间大脑不必运行。有三点例外：
   - 已经发出过、结果未知的任务不再等机器，只有大脑能回答它是否执行过；
   - 过期的任务也不再等，大脑收下后只记一条过期提示；
   - 只有未读标记（`conversation.markRead`）时不唤醒，等下次顺便处理；
2. **用户正在等大脑里的内容**（`cloud_agents.wake_requested_until_ms`）：读取历史、翻旧会话、查看任务详情或处理恢复时，保持 `60s`，每 `30s` 至多写一次。休眠时这次读取仍返回 `AGENT_OFFLINE`，大脑上线后客户端自动重新同步，历史页由 App 再请求一次。打开 App 时的例行同步只在大脑里确有该客户端没见过的内容时才唤醒，依据是大脑最后一次报告的 `eventLogId` 与 `headPts`；
3. **大脑还有活要干**（`cloud_agents.host_busy`）：有执行中、等待审批或排队中的任务。因故暂停、要等用户确认的队列不算。

**机器是否在线**记在 `machine_presence`：持有连接的副本写入并每 `20s` 续期，`60s` 无人续期即视为离线，副本崩溃后因此不会一直“在线”。记录过期之前派发的任务可能遇到机器不可用，按第 2 点明确失败。

**`host_busy` 只由宿主机报告写入**（`SOUTH_HOST_STATE`，只采信当前连接）：每次连上之后，以及忙闲或空闲时的数据位置有变化时发送，并且**先于引起变化的那条指令的应答**。两者走同一条连接、按序处理，所以网关把指令记为已提交时，忙闲已经是新的，中间没有空档；网关记不下报告时断开连接，让宿主机重连后再报。连接断开时**保留原值**，所以节点在任务执行中宕机，或指令在休眠过程中到达，`needed` 都仍为真，大脑会重新启动。这些规则由 `specs/wake.qnt` 检查。

**已知缺口**：用户在恢复页继续队列时，大脑恰好在落盘之后、报告之前崩溃，且 `60s` 内没有重启，那些任务要到下次唤醒才继续。用户此时会看到请求失败，重试即可。

**休眠**：`needed` 为假且空闲满 `10 分钟`（可配置）后，编排方结束该次启动：节点发 `SIGTERM`，宿主机先排空（§5.5）再退出，cloudfs 提交完成后进程结束。休眠就是停机，唤醒就是在任意节点上重新启动，首版不用内存快照。

**任务执行中机器掉线**：引擎从工具调用得到失败或“仍在运行”，由模型决定下一步；已发出的命令结果未知时不自动重发。

**接受的代价**：等待审批时大脑不休眠；Agent 在机器上启动的后台进程，在大脑休眠或重启后被结束。

#### 6. 一次启动
`launches.state` 只能沿 `assigned → running → stopping → ended` 前进，可以跳过中间状态。`ended` 必须注明 `end_proof`：`exited`（节点确认 cgroup 已空）或 `node_lost`（联系不上节点）。

1. 编排方选定节点，插入一条 `assigned`；`launchId` 同时用作网关的 `launchId`；
2. 节点以长轮询上报本机全部启动，取得**完整的**应有列表，据此启动或停止。没有事要做时编排方最多等 `20s` 才应答；本机情况一变，节点就放弃等待、重新上报。节点程序每次运行先登记，取得新的任期，此前发出的上报从此被拒绝。节点重启后凭 cgroup 与应有列表接管原来的实例；已经运行过、本机却没有的启动（整台机器重启了）报为 `exited`，不再启动；
3. 节点准备好目录后才索取授权。编排方此时调用网关的 `launches`：上一次**拿到过授权**的启动以 `node_lost` 结束时声明 `unknown`（多等 `90s`），否则声明 `terminated`；没有拿到授权的启动从未运行，不必考虑。授权不落库，丢失时以同一 `launchId` 换发；拿到授权时这次启动若已不该运行，授权不交给节点；
4. 随授权一起交给节点的还有大脑数据的存放位置与凭据，它们只在编排方配置，写入与删除因此不会指向不同的地方。节点在独立的 cgroup 中运行 `vmia run`：根文件系统是按摘要固定的只读镜像；`/data` 是 cloudfs，只存宿主机数据库与引擎的会话记录；`/run/starlink` 是本次专用的 tmpfs，存放授权、宿主机密钥与模型凭据，停止后删除。

- **节点不另存状态**：一次启动对应一个 cgroup，里面有进程就是 `running`，没有就是 `exited`。cgroup 在编排方记下 `exited` 之后才删除，所以同一 `launchId` 不会启动两遍；准备途中失败也成为 `exited`，由编排方换新的 `launchId`。每个大脑的系统用户号就是它工作目录的属主，目录删除之前不会分给别的大脑；
- **数据不倒退**：宿主机数据库使用 `synchronous = FULL`，cloudfs 的 `fsync` 在对象与元数据都提交后才返回，所以宿主机告诉外界的事都已在云端。`dataOrigin` 因此一律为 `same_volume`，只有人工恢复旧版本时才写 `restored_backup`。云端宿主机不得降低同步级别；
- **元数据服务的凭据**：每个会话一个令牌，由共享密钥对会话名求 HMAC 得出，服务不存任何令牌。令牌只决定能访问哪个会话，不区分新旧大脑，新旧由任期判断，因此不需要过期或轮换；怀疑泄露时更换共享密钥；
- **只有会话确实被接管时才返回 `409`**：vmia 把 `stale_term`、`stale_version` 当作“应当结束”，其他任何回答都会重试，所以元数据服务出错或重启时，大脑只会等待，不会被误停；
- **节点失联**：`60s` 没有同步就记为 `node_lost`，在别处启动。旧大脑即使仍在运行，也会被网关（旧密钥）、机器（旧 `authorityEpoch`）和 cloudfs（旧任期）分别拒绝；
- **启动不成功**：大脑启动后 `60s` 内自己退出，视为没有启动成功，连续发生时从 `2s` 起逐次加倍等待，最长 `5 分钟`；
- **编排方停机**：运行中的大脑与消息收发都不受影响，只是没有大脑被唤醒或休眠。它重新启动后先给各节点 `60s`，不会因自己停机而认定节点失联。同一时间只能运行一个编排方进程；
- **停不下来的实例**：不能把 `vmia stop` 的返回值当作已停止。节点先等 `60s`，再以 `cgroup.kill` 强制结束，确认 cgroup 为空后才上报 `exited`；
- **多账号共用 vmia 节点**：vmia 不是安全沙箱，但大脑只运行我们打包的程序，不执行模型生成的命令，因此允许不同账号的大脑在同一节点上。每个大脑使用独立的系统用户，并以防火墙（nftables，按用户号匹配，启动任何大脑之前生效）禁止访问节点回环、内网与云厂商元数据地址；域名服务器、元数据服务等确在内网的，逐个地址列为例外。这个前提一旦打破（例如允许在大脑里运行用户的 MCP 程序），就必须改为一个节点一个账号。

#### 7. 创建与删除
- **创建**：App 以用户令牌（`agent.manage`）调用编排方 `POST /v1/cloud-agents`。请求带 `requestId`。编排方先落库，再以该行编号为 `requestId` 调用网关 `POST /v1/agents`，重试得到同一台。创建后等到有需要时才启动；
- **机器**：用户的电脑与云端机器都以 `machine-connector enroll` 配对登记。首版云端机器由人工准备，不自动创建；
- **解绑**：App 在网关解绑 Agent（`DELETE /v1/agents/{agentId}`），编排方从状态里看到 `revoked` 后结束大脑，机器结束它的执行进程。机器上的文件不动；
- **删除数据**：解绑满 `7 天`（编排方的 `dataRetentionMs`）后，编排方删除大脑的数据，**不可恢复**。规则由 `specs/deletion.qnt` 检查：
  1. **只认用户解绑的时间**。网关在用户解绑时另记 `cloud_agents.unbound_at_ms`，它不随 `revoked` 一起变：凭证也会因升级或运维而作废（旧库升级就曾把全部 Agent 置为 `revoked`），那不是用户要求删除。期限用网关的时钟计算；
  2. **还须同时满足**：状态刚从网关读到、`revoked` 为真、这台 Agent 是本编排方创建的、没有未结束的启动。状态里缺少某台 Agent 不算解绑；
  3. **先结束会话，再删对象**。元数据服务永久结束会话（`DELETE /sessions/{session}`），这个名字从此不能再打开或提交，失联节点上还活着的大脑也不例外；然后列举并删除 `{prefix}/{agentId}/` 下的对象，遇到不属于它的对象名就停下报错；最后由编排方记下已完成。任何一步失败，下次读取状态时从头重做；
  4. 结束会话的令牌与大脑的会话令牌不同，只有编排方能算出，节点或大脑泄露的令牌不能结束会话。对象存储的凭据目前仍由节点与编排方共用，它本身有权删除对象。

  网关从解绑之前的备份恢复时，尚未到期的删除随之取消，用户须重新解绑。桶若开启了多版本，旧版本要靠桶自己的生命周期规则清理；失联超过期限的大脑若在删除之后又上传，会留下少量无人引用的对象。

#### 8. 实测依据（2026-12-31）
单台 4 核 Linux x86-64，vmia `52eae85`，Codex 0.180.0 与假模型，元数据与对象存储用 vmia 测试自带的模拟服务，都在本机，每种只测一次。只用于判断方案是否可行，不是性能承诺。

| 项目 | 结果 |
| --- | --- |
| 两个 vmia 里的 Codex 同时使用一个 `exec-server` | 两条命令都在机器上执行，时间重叠，输出各归各的 |
| 命令执行中断开 `1.5s` | 自动接续，命令只执行一次，输出完整 |
| 命令执行中一直断开 | 命令在机器上照常执行完，引擎得到“仍在运行” |
| 机器连不上 | 工具调用报 `Selected environment remote is unavailable`，命令没有在大脑里执行 |
| 经 ACP 适配器（`codex-acp` 2.18.0）驱动 | 命令在机器上执行，工具调用与输出正常上报，整轮正常结束 |
| 第 1 步的完整链路（宿主机、网关、`machine-connector`、真实 Codex，2027-01-01） | 两个大脑同时执行；执行中切断机器到网关的连接，命令只执行一次且输出完整；大脑在机器离线时重启，机器回来后原会话继续；改绑目录后原会话在新目录执行 |
| 机器离线时提交任务 | 任务不会立即失败：Codex 自行重试约 `26–60s` 后，工具调用才报告不可用。第 3 步改为机器在线才派发，避免了大多数这种等待 |
| 宿主机在 vmia 里首次启动到 `HOST_READY` | `6.9s`，cloudfs 提交约 60 次，多数来自逐条建表（第 3 步已合并为一个事务，尚未在 vmia 里重测） |
| 休眠；换一个空目录（模拟换节点）唤醒 | `0.3s`；`2.0s`，身份与 `eventLogId` 不变。都不含引擎 |
| vmia 自带的 cloudfs 测试改用本仓库的元数据服务（`servers`、`moved`、`apart` 三组，对象存储仍是模拟服务，2027-01-01） | 全部通过：应答丢失、强制结束后换机器接续、服务中断后恢复、旧写者被拒 |
| 第 4 步的完整链路（真实 vmia、大脑镜像、真实 Codex，2027-01-01） | 首次启动到 `HOST_READY` `4.0s`；命令在机器上执行；停止约 `1.5s`；在另一个节点目录唤醒 `3.1s`，原会话继续并记得之前的内容 |
| 第 5 步的完整链路（编排方、节点程序、真实 vmia 与 Codex、假模型，2027-01-01） | 给休眠的 Agent 发消息，约 `10s` 后命令已在机器上执行完、模型已收到输出；空闲期满后自动休眠；清空节点本机数据后再发消息，约 `7s` 完成，仍记得之前的内容 |
| 解绑后删除数据（真实 vmia 写入，严格核对签名的模拟对象存储，期限改为 `6s`，2027-01-01） | 大脑停止后，它的 `64` 个对象全部删除；名字只多一位的相邻会话没有动 |
| 大脑仍在运行时，在另一节点以 `unknown` 启动 | 旧大脑被网关与 cloudfs 拒绝并自行结束；新大脑须等旧租约到期（约 `90s`） |
| 对象存储不可用时停止 | 进程不退出，到限期后强制结束，此后才算 `exited` |
| 空闲大脑占用内存（未启动引擎，2027-01-01） | 第一个约 `160MB`，之后每多一个约 `105MB` |
| 执行过一次任务之后（引擎已启动，2027-01-01） | 第一个约 `500MB`，之后每多一个约 `315MB`（1、2、3 个共 `495`、`812`、`1127MB`）。单个大脑里宿主机约 `131MB`、codex-acp `106MB`、Codex `260MB`。宿主机打包前约 `218MB` |

内存都是 PSS。vmia 的每个客体进程对应两个共用地址空间的宿主机进程，各自的 PSS 完全相同，只能算一次。

**要先处理的问题**：
- 对象存储拒绝访问（例如凭据写错）时，大脑停在启动途中不断重试，不退出也不报告，只能从节点上该次启动的日志看到原因；
- codex-acp 会为每个新会话另起一个临时会话生成标题，固定用小模型 `gpt-5.6-luna`，没有开关。starlink 不用这个标题，只是多一次模型调用；自配的模型服务没有这个模型时，它会自行放弃；
- 内存决定一个节点能放多少大脑：按上表，16GB 的节点约能同时运行四十个执行过任务的大脑（只按内存推算，未实测这么多）。还能降低的有：任务结束后退出引擎进程（每个约省 `200MB`）、让 vmia 的翻译结果在实例之间共享；
- 每次数据库提交都往返一次云端并阻塞宿主机的事件循环，上线前须在真实对象存储上测延迟；
- vmia：标准输入输出是 Unix socket 时（Node.js `child_process` 的默认方式），客体里的 Node.js 收发不到数据。节点改用文件；
- vmia：存储连不上时，`vmia stop` 返回成功、`vmia ps` 不再列出，但进程仍在。

#### 9. 落地顺序
每步先改模型，再改代码；`specs/machines.qnt`（票据、代次、解绑）、`specs/wake.qnt`（唤醒判断）与 `specs/orchestrator.qnt`（启停大脑）均已有。
1. **机器**（已实现）：`machine-link`、`machine-connector`、机器登记、绑定与票据，只走中转。宿主机以 `--exec-on machine` 启动即为大脑，不依赖 vmia。机器的密钥暂不自动轮换；
2. **直连**（已实现）：加入直连选路，协议不变；
3. **唤醒判断**（已实现）：`host_busy`、`wake_requested_until_ms`、机器在线条件与 `GET /v1/cloud-agents/state`，合并建表；
4. **大脑进 vmia**：`cloudfs-metadata`、`vmia-node` 与大脑镜像（已实现）；
5. **编排方**（已实现）：打通“给休眠的 Agent 发消息 → 唤醒 → 在机器上执行 → 再休眠”。

**未采用的方案**：① 把执行环境也放进 vmia（本节的初稿）：大脑因工作区变重，也用不了用户自己的电脑；② 自行设计执行协议：须为每个引擎改写工具；③ 直连与中转各用一套鉴权：两份规则迟早不一致；④ 在机器上运行完整宿主机，云端只转发：电脑一离线，会话也不可用；⑤ 由编排方保存“应当运行”：与信箱、宿主机状态形成两份真相；⑥ 推送唤醒事件：丢一次就可能永远不唤醒。

---

## 7. 客户端运行时：物理分库 `RowStore`、显式空洞与 150ms 亮屏竞速重连（`packages/gateway-client-runtime`）

### 7.1 按账号物理分库的 `GENERATED VIRTUAL` 单真源 `RowStore` Schema（`amg_{env}_{accountId}.db`，由 `schema.ts` 自动同步生成，`T10, T77`）
客户端按 `(env, accountId)` 物理隔离数据库文件，单条北向连接按 `agentId` 独立维护同步游标（`T17`）。为根除客户端双写关系列与 `row_json` 导致的缓存列漂移，**业务写入只写 `row_json`**，所有排序/过滤列均由 SQLite `GENERATED ALWAYS AS (json_extract(row_json, ...)) VIRTUAL` 自动派生并建立复合 B-Tree 索引（`VIRTUAL` 列兼容 `ALTER TABLE ADD COLUMN` 平滑升级）：

<!-- GENERATED:CLIENT_REPLICA_SCHEMA_SQL:START -->
```sql
CREATE TABLE IF NOT EXISTS local_agent_cursors (
  agent_id             TEXT PRIMARY KEY,
  event_log_id         TEXT NOT NULL,
  last_pts             INTEGER NOT NULL,
  epoch_rotation_seen  INTEGER NOT NULL DEFAULT 0,
  epoch_observed_at_ms INTEGER NOT NULL DEFAULT 0,
  agent_online         INTEGER NOT NULL DEFAULT 1,
  upgrade_required     INTEGER NOT NULL DEFAULT 0,
  upgrade_blocked_by   TEXT
);

CREATE TABLE IF NOT EXISTS local_conversations (
  agent_id                 TEXT NOT NULL,
  conversation_id          TEXT NOT NULL,
  row_json                 TEXT NOT NULL,
  cached_timeline_revision INTEGER NOT NULL DEFAULT 0,
  timeline_stale           INTEGER NOT NULL DEFAULT 0,
  synced_event_log_id      TEXT NOT NULL DEFAULT '',
  folder                   TEXT GENERATED ALWAYS AS (json_extract(row_json, '$.folder')) VIRTUAL,
  pin_order                INTEGER GENERATED ALWAYS AS (json_extract(row_json, '$.pinOrder')) VIRTUAL,
  last_activity_at_ms      INTEGER GENERATED ALWAYS AS (json_extract(row_json, '$.lastActivityAtMs')) VIRTUAL,
  max_conv_seq             INTEGER GENERATED ALWAYS AS (json_extract(row_json, '$.maxConvSeq')) VIRTUAL,
  timeline_revision        INTEGER GENERATED ALWAYS AS (json_extract(row_json, '$.timelineRevision')) VIRTUAL,
  PRIMARY KEY (agent_id, conversation_id)
);

CREATE INDEX IF NOT EXISTS idx_unified_chat_list
  ON local_conversations (folder, pin_order DESC, last_activity_at_ms DESC, agent_id DESC, conversation_id DESC);

CREATE TABLE IF NOT EXISTS local_chat_list_holes (
  agent_id              TEXT NOT NULL,
  folder                TEXT NOT NULL,
  upper_pin_order       INTEGER NOT NULL,
  upper_activity_at_ms  INTEGER NOT NULL,
  upper_conversation_id TEXT NOT NULL,
  PRIMARY KEY (agent_id, folder)
);

CREATE TABLE IF NOT EXISTS local_timeline_items (
  agent_id            TEXT NOT NULL,
  conversation_id     TEXT NOT NULL,
  conv_seq            INTEGER NOT NULL,
  row_json            TEXT NOT NULL,
  stale               INTEGER NOT NULL DEFAULT 0,
  synced_revision     INTEGER NOT NULL DEFAULT 0,
  synced_event_log_id TEXT NOT NULL DEFAULT '',
  item_id             TEXT GENERATED ALWAYS AS (json_extract(row_json, '$.itemId')) VIRTUAL,
  item_revision       INTEGER GENERATED ALWAYS AS (json_extract(row_json, '$.itemRevision')) VIRTUAL,
  PRIMARY KEY (agent_id, conversation_id, conv_seq)
);

CREATE INDEX IF NOT EXISTS idx_local_items_conv_synced
  ON local_timeline_items (agent_id, conversation_id, synced_revision, stale);

CREATE TRIGGER IF NOT EXISTS require_source_insert_local_timeline_items
  BEFORE INSERT ON local_timeline_items
  WHEN NEW.synced_event_log_id = ''
  BEGIN
    SELECT RAISE(ABORT, 'CLIENT_ROW_SOURCE_REQUIRED');
  END;

CREATE TRIGGER IF NOT EXISTS require_source_update_local_timeline_items
  BEFORE UPDATE ON local_timeline_items
  WHEN NEW.synced_event_log_id = '' AND NEW.stale = 0
  BEGIN
    SELECT RAISE(ABORT, 'CLIENT_ROW_SOURCE_REQUIRED');
  END;

CREATE TRIGGER IF NOT EXISTS require_source_insert_local_conversations
  BEFORE INSERT ON local_conversations
  WHEN NEW.synced_event_log_id = ''
  BEGIN
    SELECT RAISE(ABORT, 'CLIENT_ROW_SOURCE_REQUIRED');
  END;

CREATE TRIGGER IF NOT EXISTS require_source_update_local_conversations
  BEFORE UPDATE ON local_conversations
  WHEN NEW.synced_event_log_id = '' AND NEW.timeline_stale = 0
  BEGIN
    SELECT RAISE(ABORT, 'CLIENT_ROW_SOURCE_REQUIRED');
  END;

CREATE TABLE IF NOT EXISTS local_timeline_holes (
  agent_id        TEXT NOT NULL,
  conversation_id TEXT NOT NULL,
  from_seq        INTEGER NOT NULL,
  to_seq          INTEGER NOT NULL,
  PRIMARY KEY (agent_id, conversation_id, from_seq)
);

CREATE TABLE IF NOT EXISTS local_pending_commands (
  seq                      INTEGER PRIMARY KEY AUTOINCREMENT,
  account_id               TEXT NOT NULL,
  agent_id                 TEXT NOT NULL,
  client_command_id        TEXT UNIQUE NOT NULL,
  conversation_id          TEXT NOT NULL,
  command_kind             TEXT NOT NULL,
  origin_event_log_id      TEXT,
  enqueued_boot_id         TEXT NOT NULL DEFAULT '',
  enqueued_monotonic_ms    REAL,
  enqueued_wall_clock_ms   INTEGER NOT NULL DEFAULT 0,
  enqueued_server_clock_ms INTEGER,
  payload_json             TEXT NOT NULL,
  -- 'queued' | 'rejected'
  status                   TEXT NOT NULL,
  -- 至少发出过一次，网关可能已经受理
  attempted                INTEGER NOT NULL DEFAULT 0,
  reject_code              TEXT,
  reject_message           TEXT
);

CREATE TABLE IF NOT EXISTS local_approval_commands (
  account_id          TEXT NOT NULL,
  agent_id            TEXT NOT NULL,
  client_command_id   TEXT NOT NULL,
  conversation_id     TEXT NOT NULL,
  conv_seq            INTEGER NOT NULL,
  item_id             TEXT NOT NULL,
  interaction_id      TEXT NOT NULL,
  expected_revision   INTEGER NOT NULL,
  option_id           TEXT NOT NULL,
  origin_device_id    TEXT NOT NULL,
  origin_event_log_id TEXT NOT NULL,
  payload_sha256      TEXT NOT NULL,
  local_status        TEXT NOT NULL DEFAULT 'submitting',
  reject_code         TEXT,
  PRIMARY KEY (account_id, agent_id, client_command_id),
  CHECK (local_status IN ('submitting', 'committed', 'rejected_pre_commit'))
);
```
<!-- GENERATED:CLIENT_REPLICA_SCHEMA_SQL:END -->

### 7.2 缓存正确性三分离、分级前向兼容与跳过离线空洞分页
1. **缺行（区间集合代数 `TimelineHole`）≠ 陈旧（`timelineRevision / itemRevision`）≠ 可操作（交互门控，`T02`、`T59`）**：
   - **精确空洞区间集合代数（Interval-Set Algebra，`T59`）**：`local_timeline_holes` 严禁依赖基于 `PRIMARY KEY (from_seq)` 的裸 `INSERT OR REPLACE`（防止插入 `[2..4]` 误截断覆盖原有 `[2..10]` 空洞导致 `[7..10]` 丢失！），一切新增空洞统一走相交/相邻区间并集 `mergeHoleInterval`，落盘单条消息统一走区间挖孔分裂 `punchHoleAtSeq`；冷启动 `TooLongSnapshot` 对空缓存会话（`maxConvSeq > 0`）必须建立初始 `[1..maxConvSeq]` 空洞，同时按 `primary / automation / archived` 多目录完整保留首屏热窗与各自 `ChatListHole`；
   - **逐行 `(synced_event_log_id, synced_revision)` 可信证据推导、分页回载行级陈旧联动、Schema `410` 一次性来源失效迁移与双向触发器封口（`T59`、`T122`、`T123`、`T126`、`T132`）**：`local_timeline_items` 与 `local_conversations` 每行持久化写入该行时的权威 `synced_event_log_id` 及 `synced_revision`（附 `(agent_id, conversation_id, synced_revision, stale)` 复合索引与 `BEFORE INSERT / BEFORE UPDATE` 双向来源触发器 `CLIENT_ROW_SOURCE_REQUIRED`）；从 `< 410` 旧库升级时绝不从当前游标推断旧行来源，统一将旧行重置为 `(synced_event_log_id = '', stale = 1, synced_revision = 0)` 仅作陈旧展示，待范围重读建立真实来源后才开放交互；局部视口 `revalidateTimelineRange` 无条件将范围外版本落后行置 `stale = 1`，`paginateOlderUnifiedChatList` 在分页载入曾被挤出首屏热窗或曾深链局部读取的会话时同步将 `synced_revision < conv.timelineRevision` 的已缓存行标为 `stale = 1` 并按是否存在陈旧/跨代缓存行推导 `timeline_stale`，后续同代 `TooLongSnapshot`（保留 `synced_event_log_id = ''` 的陈旧迁移行而不误删）与连续 `delta` 增量均严禁仅凭会话级版本抹除陈旧态；`bindRenderedApprovalTarget` 与 `clickApprovalOnClient`（含首次点击与断线重试）共用 `isRowProvenCurrentForApproval` 逐行硬核验 `stale === 0 && synced_event_log_id !== '' && synced_event_log_id === expectedEventLogId && synced_revision >= conv.timeline_revision`；
   - **渲染期目标令牌强制校验、不可擦除意图、设备身份摘要一致与详情容错查询（`T95`–`T97`、`T101`、`T104`–`T106`、`T108`、`T109`）**：按钮渲染时由 `bindRenderedApprovalTarget` 绑定只读 `RenderedApprovalTarget`，一旦观察过时间线换代（`epoch_rotation_seen = 1`），首次点击强制要求提供该令牌（`APPROVAL_RENDERED_TARGET_REQUIRED`），彻底拦截同毫秒换代、未注入墙钟与执行期重取 `nowMs` 下的迟到旧回调；`local_approval_commands` 冻结 `origin_device_id` 阻止跨设备身份重投；账本确认 `committed` 后详情拉取失败降级返回 `{ status: "committed", card: null }`；
   - **实例级唯一临时 `bootId` 与显式/隐式同集时间证据（`T49`、`T62`、`T93`、`T94`、`T99`、`T100`、`T103`、`T111`、`T112`）**：未显式传入 `bootId` 的客户端实例默认生成唯一临时启动标识，绝不跨实例假定单调时钟连续；显式传入 `gatewayReceivedAtMs` 仅替换当前服务端时刻样本，与省略传参共享完全一致的 `[客户端墙钟差, 服务端锚点差, 网关时钟差]` 候选证据集与 `maxClockUncertaintyMs` 跨界暂停门禁。
2. **分级前向兼容、同代全入口升级闭锁与跨代旋转解锁（`T22`、`T29`、`T128`、`T130`）**：未知 `TimelineItemPayload.kind` 无损包装为 `unknown_item(rawPayloadJson)` 正常落盘推进游标；未知顶层 `eventKind` 若 `compatibility.critical === true`（权限/删除类安全事件），**必须在 `BEGIN IMMEDIATE` 写事务核验请求游标与当前 `eventLogId` 一致后**才锁定 `upgrade_required = 1` 并停止推进该 Agent 游标（迟到旧代次响应仅报 `STALE_EVENT_LOG_RELOAD_REQUIRED`，绝不跨代污染升级标记）。一旦某代 `eventLogId` 锁定 `upgrade_required = 1`，该代下的**同代 `TooLongSnapshot`（如服务端裁剪旧日志后）、`applyNotifyData`、`revalidateTimelineRange`、列表分页、全文详情及全部审批/恢复交互均一致抛 `CLIENT_UPGRADE_REQUIRED_CRITICAL_EVENT` 失败闭锁**，绝不允许越过未读关键安全事件继续读写；仅当客户端升级支持该事件，或服务端回滚/灾备旋转至全新的 `eventLogId`（`epochRotated === true`）时才重置 `upgrade_required = 0`。
3. **跳过离线空洞非阻塞分页（`T23`）**：下滑统一会话列表触达空洞水位时，仅对 `agent_online === 1` 的 Agent 并发 `loadOlder`，离线 Agent 的 `ChatListHole` 直接跳过不阻塞滚动，并向 UI 返回离线待同步提示。

### 7.3 iOS / 移动端 150ms 亮屏竞速重连（Race Replacement Supervisor，`T35`）
针对移动 OS 后台挂起杀死 Socket 却不触发 `onclose` 的通病，单连接重试 Supervisor 实施三项铁律：
1. **自动重连与后台省电止损**：
   - 首次请求之后，Supervisor 负责保持连接：意外断开立即发布 `disconnected`，随后自动重拨。间隔在 `0` 与指数上限之间均匀取值，上限从 `500ms` 翻倍到 `15s`；连接保持满 `60s` 才重新从最短间隔算起。拨号得到不可重试的错误（例如需要重新登录）即停止，等下一次请求或回到前台再恢复；
   - App 切后台无待发任务满 `30s` 后主动停止重连退避循环。待发任务指正在等待连接的请求，从最后一个得到结果时起算。回到前台立即恢复。发件箱里已保存的指令不算正在等待的请求，回到前台后再发送。前后台焦点切换直接绑定原生 `AppState` 同步发送（SDK 的 `enterBackground()` / `resumeForeground()`），不挂在易被冻结的 JS 定时器后。
2. **亮屏 150ms 竞速建链**：App 切回前台瞬间向现存 Socket 发送探针 `PING`；若 **`150ms` 内未收到 `PONG`**，**不关闭现存连接**，直接在旁并行拨号建立新替换连接（Replacement WSS）：
   - 若旧连接先返回 `PONG` → 立即销毁拨号中的新连接，保留现有流与 `STATE_SYNCWAIT` 零开销续跑；
   - 若新连接先完成握手 → 原子切换连接租约、强关僵尸旧连接并执行增量追平。
3. **1 秒无下行帧快速探活**：任何请求发出后若整条连接在 `1,000ms` 内未收到任何下行帧，立即触发探活检查，不等常规心跳周期。探活沿用第 2 条的 `PING` 与 `150ms` 竞速：有应答说明只是请求处理得慢，保留连接；无应答则并行拨号替换。持续 `5s` 没有任何下行帧（包括探活的 `PONG`）即判定连接已死，直接断开并进入重连。

### 7.4 本地发件箱的定序与保留（v6.1）
1. **先落盘，再发送**：所有允许离线的指令（`offlineAllowed = true`）在提交时同步写入 `local_pending_commands`，在线与离线走同一条路径，由发件箱唯一发送；得到网关的持久受理或终态答复后才删除。审批等 `offlineAllowed = false` 的指令不写入本地，只在联网时直接发送；同会话仍有应先于它的指令留在本机时（例如“先停止、后批准”的停止），返回可重试的 `MAILBOX_PREDECESSOR_PENDING`；
2. **与网关同一套依赖规则**：发送时使用 §6.2 的 `mailboxPredecessors`，不另设整台 Agent 的 FIFO。有依赖的后序，要等前序得到网关的持久受理或终态答复后才发送；这样即使中途换连接，停止也不会先于它的目标提交取得 `mailbox_seq`。无依赖的指令不互相等待；
3. **由连接状态驱动，不另设重连**：提交时若没有连接，向 Supervisor 请求一次；请求失败即答复提交者“已保存在本机”，此后何时重连由 §7.3 决定，后台省电规则不因发件箱非空而改变。连上后立即发送全部可发送的指令；网关可重试的拒绝按 `500ms` 到 `30s` 退避重试，只拖住同会话依赖它的后序；
4. **答复丢失即结果未知**：发出之前先记下“已尝试”。没有得到答复的指令显示为 `unconfirmed`，联网后以同一 `clientCommandId` 重发，由网关去重并给出真实结果，不会重复执行。发出过的指令即使已超过时限，也不由本地宣布过期，而是带着超限的 `clientElapsedMs` 再问一次；
5. **不静默丢弃**：从未发出就过期的指令（含重启后作废的停止），以及提交者已不在等待时被网关拒绝的指令，保留为 `rejected` 并附原因，直到用户清除或重新提交；
6. **只撤回做得到的**：能否撤回取决于指令此刻在哪里，SDK 不承诺做不到的撤回：
   - **从未发出**（`queued`）：在本机直接撤回，离线也立即生效，保证不执行；
   - **发出过、结果未知**（`sending` / `unconfirmed`）：可能已送达，不能撤回，返回 `OUTBOX_DELIVERY_UNKNOWN`；用户只能停止（`turn.interrupt`）。网关查无记录也不能证明它不会执行，因为旧连接上的请求可能迟到。界面显示“可能已送达”，联网后按第 4 条核对；
   - **网关已受理**（已离开发件箱）：由 `mailbox.cancel` 原子裁决，尚未派发的仍可撤回，墓碑会拦住迟到的重复请求；
   - **已被拒绝**（`rejected`）：只清除提示。重新提交同一 ID 时，保留它发出过的事实。

   “已尝试”必须在发出之前真正落盘（SQLite `synchronous = FULL`），App 重启或设备断电后仍据此判断；没有这项记录的旧库，升级时一律按发出过处理；
7. **时钟证据不足时只暂停受影响的会话**：某条 `ordered` 指令的年龄无法判断时，保留它并暂停同会话依赖它的后序，不阻断其他会话。其他会话的指令各自按 §7.2 的时间证据判断；
8. **受理后仍保留副本（尚未实现，随 §6.4 落地）**：指令到达终态后才清除本地正文，用于 §6.4 的有损切换补投；仍受原 TTL 约束，并随账号库物理隔离。

---

## 8. 端到端差分同步、64KiB 帧预算、旁路输出与系统通知（含 iOS 灵动岛聚合）

### 8.1 `sync.getDifference`（含 `TooLongSnapshot`）`O(1)` 查询与 `64KiB` 硬上限契约（`T07`、`T15`、`T28`、`T57`、`T69`）
- **`TooLongSnapshot` 固定 4 条 SQL 批量聚合与 `<= 64KiB` 压缩帧裁剪（Probes D & G / `T69`）**：冷启动或断代快照通过 3 目录 `UNION ALL` CTE 一次性批量聚合会话、`provider_instances`、非终态 `runs/run_attempts` 与 `queueHeld` 集合（无论库中有 1、10、150 还是 50,000 条会话，恒为 **固定 `4` 条 SQL**，彻底根除逐会话 `N+1` 查询）；序列化前对经 `IdTable` 压缩后的完整快照信封执行 `<= 65,536B` 硬预算校验，超限时按 `archived → automation → primary` 优先级裁剪尾部并自动生成各目录精确续拉 `chatListHoles` 游标；
- **增量 `delta` 窗口内折叠与循环裁剪（`T57`）**：仅在当前实际保留的 `selected` 窗口内部按 **`(conversationId, eventKind, targetId)`** 折叠，并用 `while (selected.length > 1 && utf8ByteLength(response) > 65,536)` 循环弹出重算，`toPts = selected.at(-1).pts` 精确单调不回退。

### 8.2 三层流分离（高频输出零 `EventSink` 污染，`T09`）
1. **持久状态流（`pts` 轴）**：仅写结构化状态跃迁与摘要（`<= 4KiB`/条，`<= 32KiB`/事务）。
2. **模型吐字临时流（`STREAM_DELTA`）**：`40ms` 合并经 Control WSS 直推客户端内存 `StreamOverlay`，全丢亦不影响终态 `item_upsert` 完整性。
3. **终端长输出按需流（`CommandOutputHub`）**：仅当用户展开某运行中工具卡片时按需订阅，单订阅者未消费 UTF-8 字节超 `16KiB` 自动切换为 `500ms` 尾部快照覆盖（`mode: "replace"`）。

### 8.3 `STATE_SYNCWAIT` 直推阀门、2 分钟新鲜度推送与 iOS 灵动岛聚合（`T08`、`T35`）
1. **`NOTIFY_DATA` 六道直推阀门**：`syncWait === true` 且 `eventLogId` 匹配且 **`ackedPts === prevPts`** 且 `150s` 内活跃且 `byteSize <= 16KiB` 且节点未过载时 0-RTT 直推并上锁，客户端落盘回 `SYNC_ACK` 解锁；否则发轻量 `NOTIFY_HINT`。
2. **系统 Push 与 `SYNC_ACK` 解耦 + 2 分钟新鲜度 + 灵动岛（ActivityKit）**：
   - 后台 Web/桌面的 `SYNC_ACK` **绝不撤销**移动设备的高优审批（`high_approval`）与报错（`high_failure`）锁屏推送；仅当某设备**处于前台且焦点正是该会话**时才抑制提醒；
   - **2 分钟终态新鲜度（`TERMINAL_PUSH_FRESHNESS_MS = 120s`，`T64`）**：网关严格使用自身权威时钟 `gatewayClock.now() - signal.eventUpdatedAtMs` 计算通知年龄（严禁回退使用事件自身时间戳），离线机器重连补发的超过 2 分钟的旧 `normal_completion` 事件仅静默刷新角标，**绝不响铃震动骚扰用户**；
   - **多 Agent 聚合文案动态增减与 iOS 灵动岛（`T35`、`T64`）**：网关按每个在线 Agent 实时 `hasPendingApprovals()` 同步维护待审批 Agent 集合（审批解决、完成、断连或吊销时立即移出集合，杜绝历史计数残留），并发待审批 `>1` 台时自动聚合通知标题，并驱动 iOS `ActivityKit` 灵动岛实时进度卡片。
   - **推送正文的可见性**：`PushSignal.summary` 对网关与推送服务商（APNs/FCM）是明文，与 §6.5 的决定一致。

---

## 9. `Starlink-Forward` 多集群反向隧道织网：`1+0` 按需建连、`N/R` 机群防雪崩、四级流控、Redis 回滚免疫、`105s` 优雅摘流与 BYOM 安全规范

### 9.1 多集群 K8s `Home Cell + Stateless Edge` 部署拓扑（零跨集群广播风暴）
为在多地域与跨洲际（EKS / GKE / K8s 多区域）多 K8s 集群线性水平扩容，系统拒绝“所有集群共享一个全局 Redis 或跨集群全网广播查询 Agent 在哪”的反模式，采用 **按 `accountId` 确定性归属的 `Home Cell` 架构**：
1. **无状态全球边缘接入层（`Edge Anycast / L7 Ingress`）**：就近终结 TLS，按 `accountId`（或 URL 中的 `agentId` 路由表缓存）将北向 `/northbound`、`/a/{agentId}/*` 与南向 `/southbound/{control,data}` 路由至该租户的归属单元 **`Home Cell`（K8s Cluster `cell-{region}-{shard}`）**。
2. **`Home Cell` 单元内闭环自治**：
   - 每个 Cell 拥有自己独立的无状态 `agent-gateway` Deployment（任意水平伸缩 Pod 数）、Cell 本地高可用 Redis（存四元组路由目录 + `wsTicket` `GETDEL`，可随 Cell 丢弃重建）。控制面 SQL（`agent_registry` + `mailbox_commands` + `mailbox_ownership`）**不随 K8s 集群生灭**：由同地域的主备 Cell 共用，跨可用区同步复制，任一时刻只有归属 Cell 可写（§6.4）；
   - 当客户端连在 `Cell-1` 的 `Gateway-Pod-1`、而目标 Agent 的反向隧道连在同 Cell 的 `Gateway-Pod-7` 时，`Pod-1` 通过 `MultiClusterDirectory` 查得四元组 `(clusterId, gatewayId="pod-7", bootId, connId)` 与 `internalEndpoint`，走同集群内网直连转发（1 跳 Pod-to-Pod RPC/Stream，零跨洋绕行，零 Pub/Sub 全集群泛洪）。
3. **跨集群容灾切换（Cell Failover）**：集群或可用区故障时，备 Cell 先推进 `mailbox_epoch` 取得**原信箱**的写入权，再开始受理连接，已受理的指令继续投递；整个地域不可用时按 §6.4 的有损切换处理。边缘层据 `mailbox_ownership` 更新账号归属，Agent 凭 `N/R` 退避自动重连至备 Cell（不自动复制其他机器的本地聊天库，完全契合 Agent 本地权威 SSOT）。

### 9.2 `1 + 0` 常驻控制 / 按需数据双池架构与单飞合并（`OnDemandForwardPool`，`T09 / VF1 / VF10`）
1. **稳态 `1 + 0` 连接模型**：
   - **`Control / Notify WSS`（`/southbound/control`，常驻 `1` 条）**：承载 `Mailbox` 领取、增量同步 RPC、审批与中断、`SOUTH_COMMITTED_BATCH` / `SOUTH_PUSH_SIGNALS` + **`SOUTH_PUB_ACK(ackedPts, ackedPushIds)`**、双向 `20s ± 10%` `SOUTH_PING/PONG` 以及 `ENSURE_FORWARD_TUNNEL` 唤醒信令；
   - **`Data / Forward WSS`（`/southbound/data`，静默期 `0` 条，按需拉起）**：专职承载 `Agent Endpoint` HTTP/API/MCP/文件流多路复用子流（§9.6）与高频终端旁路流（`DATA_OUTPUT_CHUNK`）。静默在线机器占 `0` 条 `Forward` 连接；当 `EffectWorker` 启动活跃 `Run` 或网关收到 `/a/{agentId}/*` 请求时按需单飞拉起，所有活跃流结束且静默满 **`60s ± 20%`**（`[48s, 72s]`）后自动优雅关闭回 `0` 条（正常空闲关闭绝不计入退避失败计数）。**空闲关闭只由网关决定**：只有网关知道是否正要开流，若 Host 也自行计时关闭，就会与网关开流相撞而返回 `502`。Host 主动拨出的连接同样登记进 `OnDemandForwardPool` 计时；Host 仅在收到 `FWD_DRAIN` 且存量流全部结束后主动关闭。
2. **单飞拨号合并与取消隔离（`VF1`）**：
   - 同一 `agentId` 冷态下并发到达 100 个请求时，`OnDemandForwardPool` 通过 `Effect` `Semaphore(1) + Deferred` 合并为 **唯一 `1` 次** `ENSURE_FORWARD_TUNNEL` 拨号；
   - 单个等待者超时取消仅递减 `pendingWaiters`，只要仍有其他等待者或活跃流，共享拨号继续完成；仅当**全部**等待者均已取消且 `activeStreams === 0` 时，才中断在途拨号（或即刻释放刚建好的空连接），绝不留下无人消费的幽灵连接。

### 9.3 机群重连防雪崩、`60s + 2 Pongs` 稳定度重置与双层令牌桶准入（`VF2`）
1. **首波机群散列窗口 `W >= N / R`**：当某网关池断连 `N` 台 Worker、池可持续建连速率为 `R / s` 时，首波重连抖动窗口不低于 `N / R`（如 `50,000` 台断连、`R = 1,000/s` → `50s` 均匀散列窗口），每台机器使用混入 `workerBootId + agentId` 的独立种子 PRNG（严防克隆虚拟机伪随机同种子共振）。
2. **退避重置铁律（严禁“连上即清零”）**：仅当连接连续保持 `READY >= 60s` **且** 累计收到 `>= 2` 次 nonce 匹配的合法 `Pong` 时，才将 `failures` 清零为 `0`；若升级成功后 `1~59s` 内闪断，必须递增 `failures` 指数退避。
3. **服务端 `Retry-After` 硬下限与双层准入**：支持解析秒数或 HTTP-date 格式 `Retry-After` 及 `DRAIN(earliestRedialAtMs, spreadMs)`，客户端本地 `capMs` **绝不截断**服务端下发的退避下限；网关侧按 **单租户桶（超限返 `429`）+ 池级握手前/注册后双桶（超限返 `503 + Retry-After`）** 分级保护，噪声租户重连绝不挤占其他租户配额。

### 9.4 零 Fiber 分配四级流控、反压与断链零自动重放（`VF3 / VF4`）
1. **四级硬内存配额与加权字节轮转（`FourTierStreamMux` + `PodMemoryBudget`）**：
   - **切片层**：流数据按 **`<= 16 KiB`** 切片交织发送，`interactive / endpoint_http` 流与 `batch` 文件流按 **`3 : 1` 量子加权轮转**，大文件下载绝不饿死终端交互或控制信令；
   - **单流层**：每个方向各有 `256 KiB` 接收额度和 `<= 32 KiB` 待发积压。接收方把数据**真正交给下游之后**才归还额度；额度用完，发送方停止读取自己的来源，于是慢客户端会一路反压到 Agent 上的服务，数据不在网关堆积；
   - **读得慢不是错误**：只要仍有进展就一直保持。单流额度用尽且持续 **`120s`** 毫无进展时，才仅对该流发 `RESET(SLOW_CONSUMER)`（没有积压的空闲流，例如安静的 SSE，永不因此重置）。原先的 `5s` 会切断暂停播放的视频和切到后台的手机；
   - **单隧道层（`<= 64` 并发流，待发合计 `<= 2 MiB`，恰好容纳每条流各自排满，因此停滞的流不会挤占其他流）** 与 **单 Pod 层（`<= 512 MiB`）**：Pod 配额在**开流时**按单流上限（`256 + 32 KiB`）一次预留、关流时归还，因此已打开的流不会中途因 Pod 内存不足失败；预留不到即以可重试的 `503` 拒绝新流。预留达 **`80%`** 立即锁存拒绝新 `batch` 流（优先保交互流），回落至 **`<= 65%` 并持续稳定 `30s`** 后解除锁存（迟滞防抖）。
2. **断链零自动重放与 `SOUTH_PUB_ACK` 半开黑洞保护（`VF4 / VF7 / VF10`）**：
   - 物理隧道在 `OPEN` 已发出后断开时，网关代理层**自动重放次数恒为 `0`**：未收到响应头返 `OUTCOME_UNKNOWN(retryable=false)`；响应头已转给调用方的，状态码无法再改，直接切断该连接，调用方据此得知响应不完整（`STREAM_INTERRUPTED`）；
   - `AgentHostDaemon` 开启 `deferPublicationAck: true`：**`sync_state.published_pts` 与 `push_outbox.dispatched` 仅在收到网关返回的 `SOUTH_PUB_ACK(ackedPts, ackedPushIds)` 后才推进落盘**；若遇 NAT 静默丢包导致 TCP 半开黑洞（`ws.send` 写入死内核缓冲区但对端未收），双向 `20s ± 10%` `SOUTH_PING/PONG` 在连续 **2 次** 未收到匹配 nonce 的 `Pong`（约 `40s`）后主动掐断半开连接，重连握手 `SOUTH_WELCOME` 后自动重刷未获 `SOUTH_PUB_ACK` 的 `pts` 批次与高优审批系统 Push，实现**半开黑洞下零丢消息、零漏锁屏通知**。

### 9.5 Redis 主从回滚免疫（`A -> B -> A`）、K8s `105s` 优雅摘流与 BYOM 安全门禁（`VF5 / VF6 / VF8 / VF9`）
1. **四元组路由与 Redis 回滚自愈（`VF5 / VF6`）**：
   - 路由键保存完整 `(clusterId, gatewayId, bootId, connId, workerBootId, workerConnSeq)`；网关进程以 `30s` TTL 独立续租 `(gatewayId, bootId)`（崩溃重启换新 `bootId` 即刻淘汰旧路由），Worker 心跳 **`0` 次 Redis 写**；
   - Worker 本地由 `WorkerActiveConnectionFence` 单串行点管理活跃连接：切换至新连接 `B(seq=2)` 后，即便 Redis 主从故障切换将目录回滚至仍未关闭的旧连接 `A(seq=1)`，Worker 对落到 `A` 上的新 `OPEN` **100% 拒绝返回 `STALE_ROUTE(activeWorkerConnSeq=2)`** 并立即触发 `B` 重新注册自愈路由，旧连接 `A` 仅排空存量流后退出。
2. **K8s `terminationGracePeriodSeconds: 105` 四阶段幂等摘流（`PodDrainStateMachine`，`VF8`）**：
   - `preStop` 与 `SIGTERM` 共用幂等 `initiateDrain(nowMs)`（重复触发绝不重置截止时间）：**`0s`** `/healthz` 立即返 `503` 摘除 LB `readiness` 并拒绝一切新 WS 升级与新 `OPEN`；**`0~30s`** 按活跃连接分批下发 `SOUTH_DRAIN / FWD_DRAIN(earliestRedialAtMs, spreadMs, hardCloseAtMs)`（`0` 活跃流空闲连接即刻释放）；**`30~75s`** 仅服务存量流；**`75~90s`** 对未完结残余流显式发 `DRAIN_DEADLINE`、关闭全部 Socket 并执行 CAS 注销，留足 **`15~30s`** 安全余量早于 K8s `105s` `SIGKILL`。
3. **南向身份与 `Agent Endpoint` 安全红线（`T19 / B8 / B17 / B25 / VF9`）**：
   - **南向身份（v6.2 起见 §6.6）**：Control 与 Data 连接都由 Host 用登记过的私钥签名网关下发的一次性 `nonce`，账号由登记记录得出。v6.0 的 `HMAC-SHA256` 拨号票据已删除；
   - **开流门禁（`ByomSecurityGate`）**：**严禁客户端请求头/参数指定内网 Pod IP 或任意拨号目标**（`ARBITRARY_TARGET_FORBIDDEN` 防 SSRF），**严禁跨租户复用同一 Worker 隧道开流**（`AUTH_FORBIDDEN`），安全审计日志强制剥离一切密钥、原始票据、命令正文、终端输入输出与文件块；
   - **一期 `Agent Endpoint`（`/a/{agentId}/{subpath}`）禁 HTML 防同源 XSS + 未鉴权前置拦截**：未授权/越权/SSRF 请求在唤醒按需 `Forward` 隧道**之前**即 `403` 拦截（攻击者无法借无效请求唤醒闲置机器）；POSIX 路径归一化拦截 `..`，上游返回 `text/html` 或 `application/xhtml+xml` 一律拦截返 `406 HTML_REQUIRES_PREVIEW_ORIGIN` 并强制 `Content-Security-Policy: sandbox; default-src 'none'`、`X-Content-Type-Options: nosniff`、`X-Frame-Options: DENY`；Host 侧 ACP `fs/read_text_file` 与 `fs/write_text_file` 强制 `fs.realpathSync` 工作区沙箱校验（`B25`）。

### 9.6 `Agent Endpoint` 流式转发与传输接口（v6.3，`T159–T168`）

**转发对象**：Host 以 `--endpoint-origin` 指定本机的一个 HTTP 服务，`/a/{agentId}/{subpath}` 的请求都转给它；地址只由机器主人配置，调用方无法指定。未配置时返回 `404`。

1. **边收边转，任何一段都不攒完整正文**：请求体与响应体都不设总大小上限，内存只受 §9.4 的额度约束。响应头一到就转给调用方，SSE 因此能立即建立。
2. **时限**：拨号 `5s`；请求体发完后等待响应头 `60s`；之后不限总时长，只受 `120s` 停滞规则约束。请求在开始时鉴权一次，因此**单条流最长 `1h`**，到期切断，调用方带新令牌重连。解绑或吊销 Agent 仍然立即切断全部流。
3. **取消**：任何一端离开（调用方断开、服务报错、隧道断开、凭证吊销）都立即结束这条流，并通知另一端停止读取和计算；其他流不受影响。
4. **WebSocket 升级**：`Upgrade: websocket` 经同一条流转发，`101` 之后两个方向都是原始字节，网关不解析帧。其他协议的升级一律拒绝。
5. **请求头**：逐跳头、`Authorization`、`Cookie`、`X-Forwarded-*` 与 `X-Starlink-*` 不转给 Agent，访问令牌不离开网关。响应中的 `Set-Cookie`、`Clear-Site-Data`、`Strict-Transport-Security`、`Service-Worker-Allowed`、`Alt-Svc` 会影响所有 Agent 共用的主域名，一律去掉。§9.5 的禁 HTML 与安全响应头不变，在转出响应头之前判定。
6. **尚不支持**：浏览器直接打开 Agent 上的网页。主域名禁止返回 HTML，浏览器也无法给 WebSocket 附带 `Authorization`；两者都要等独立预览域名（`*.starlink-preview.net`）接入实时网关。

**传输接口（`packages/tunnel-forward/transport.ts`）**：上层只依赖 `TunnelConnection`，它提供三样东西：可靠有序、各自独立流控、可单独取消的双向流；按序送达的短消息；连接断开事件。每条流的两个方向都先送一个头，再送字节。帧格式、额度记账、心跳都是具体传输的内部细节，不得出现在接口里。

- **WebSocket（当前唯一实现）**：短消息走文本帧（JSON），流走二进制帧：`类型(1) | 流编号(4，大端) | 内容`，类型为 `OPEN / ACCEPT / DATA / CREDIT / FIN / RESET`。正文不再经过 Base64 与 JSON。两端每 `20s` 互发 `Ping`，`45s` 没有收到任何数据即断开。超出额度或违反帧顺序的对端会被断开整条连接。
- **QUIC（将来）**：流、流控、取消和保活都由 QUIC 自带，实现只需把头写在流的开头，上层不改。WebSocket 须一直保留，因为部分网络会封锁 UDP。

**版本约束**：`DATA_HELLO` 与 `DATA_WELCOME` 携带 `streamProtocol`，两端一致才能开流，不做多版本兼容；不一致时开流返回 `ENDPOINT_PROTOCOL_MISMATCH`，提示升级宿主机，实时输出与 Control 连接不受影响。

---

## 10. 关键分布式陷阱与防御机制速查表（供 Reviewer 重点挑刺）

| # | 典型分布式 / 移动端致命陷阱 | 本规范的协议级防御不变量 | 对应测试 |
| --- | --- | --- | --- |
| 1 | 事务外预领 `pts` 导致先领号慢事务被客户端游标永久跳过 | 废除外部预领号，`EventSink` 在单机 SQLite `BEGIN IMMEDIATE` 内提交期顺序赋号 | `T01` |
| 2 | 审批卡在另一端原地更新（`maxConvSeq` 未变），裁剪日志后重连仍可误点旧审批 | 引入 `timelineRevision` + `itemRevision` + `stale` 只读门控，重刷可见窗口前禁点审批 | `T02` |
| 3 | 工具已执行外部副作用，进程崩溃或恢复中途**二次崩溃**留下永久 `running` 或重复执行 | `queued → started → reconciling → retired`；终态与 `retired` 同事务提交；满 3 次崩溃自动熔断 | `T04, T11, T32` |
| 4 | 异步灾备快照摄取于 `Effect = queued` 时，此后工具已执行但磁盘损毁，恢复后二次执行 | 灾备恢复引导旋转 `eventLogId` 并**强制退役快照内全部旧代次 `queued \| started \| reconciling` 副作用** | `T12, T27` |
| 5 | 云端两个容器从同一份 SQLite 快照启动，同时认为同一 `runAttemptId` 合法 | 控制面 `AgentAuthorityLease(authorityEpoch)` 单写者租约隔离（Stage 4 延伸至存储条件写边界） | `T13` |
| 6 | 用户在 Web 点撤回离线指令的同一毫秒，Agent 上线把该指令领走执行了 | `Mailbox` 引入原子 `claimed` 租约态，`cancel` 仅对 `pending` 生效，已领返 `MAILBOX_ALREADY_CLAIMED` | `T25` |
| 7 | 离线指令被撤回并清理正文后，原手机因丢 ACK 自动重试导致已撤回指令“诈尸复活” | 单表 `mailbox_commands` 原子 `SET status='cancelled', command_json=NULL`，保留 30 天轻量墓碑行拦截一切迟到重发 | `T26` |
| 8 | 两个 `32KiB` 批次拼上外层 JSON 信封变成 `65.5KiB` 击穿 `64KiB` 帧上限；大恢复事务超 `32KiB` 死锁 | 预留信封预算并按最终完整 JSON 帧字节硬校验 `<= 64KiB`；恢复取消大量审批卡时自动按 `<= 24KiB` 拆批 | `T15, T28, T30` |
| 9 | 任务刚发给引擎尚未吐出 `turn-started` 时用户秒点取消，原生 CLI 忽略信号导致会话卡死 | `Early Stop` 门控暂存 `pending_interrupt`，待 `turn-started` 到达即刻中断或 3s 超时强杀回收 | `T31` |
| 10 | iOS 锁屏唤醒后僵尸 Socket 不抛 `close`，干等心跳超时导致亮屏假死数秒 | 亮屏探针 `150ms` 未回即并行建新连接竞速（Race Replacement），谁先应答留谁 | `T35` |
| 11 | 点审批通过后秒点停止泄漏许可；或**批准已派发给引擎后崩溃重启，恢复清理把卡片谎报为“已取消”** | `effect_outbox` 区分 `cancelled_before_dispatch`（仅从 `queued` 撤销 → `cancelled`）与取得派发权后的 `retired`（`claimed_at_ms` 非空 → `decision_uncertain` 保留批准事实且禁自动重发） | `T42, T46` |
| 12 | 跨引擎接力迟到事件串扰；**重建 Host 冷启动未注册实例 A 时被默认实例越权接管**；**接力与后续排队并发双 `starting`** | `run_attempts` 不可变绑定 + 严格 `providerInstanceId` 就绪匹配（禁回退默认实例）；无副作用配额失败入 `awaiting_handoff` 占槽，有副作用失败先冻结队列再禁提升 | `T45, T47, T48` |
| 13 | 正常运行时误调恢复队列提前豁免未来崩溃；客户端离线 14m + 网关 14m 突破 15m 停止上限 | 冻结与恢复共用同一事故谓词，无事故空操作；网关可信时钟 + `clientElapsedMs` 单向扣减封顶端到端 15m | `T48, T49` |
| 14 | 在线执行成功但丢 ACK 后 Mac 合盖，手机重试落入离线信箱变幽灵待办；`<30s` 闪断重连跳过旧 `claimed` 先跑新指令导致 FIFO 倒置 | 在线快路径同步写 `mailbox_commands(status='committed', command_json=NULL, payload_sha256)` 墓碑；高 `connectionGeneration` 重连即时接管旧死连接租约，同会话前序结清后才派发后序 | `T60` |
| 15 | 离线同批连发 `submit + interrupt(null)` 因首条刚唤醒分配 `att1` 导致停止被拒；收尾期 `interaction_applied` 把 `cancelling` 抹回 `running` | `expectedRunAttemptId: null` 兼容首轮自动生成的未完结 `attempt_no = 1`；`interaction_applied` 严守 `cancelling` 与多未决卡不倒退 | `T56, T62` |
| 16 | 单 Run 累积 14 张合法 `~3.2KiB` 审批卡时点“停止”或 `turn_finished` 触发 `32KiB` 死锁；150 个小批次包装头累加突破 `64KiB` | 全生命周期统一复用 `<= 24KiB` 字节预算动态拆批重投影卡片；`getDifference` 窗口内折叠 + `while (> 65,536B)` 循环裁剪 | `T57, T58` |
| 17 | 客户端冷启动 `TooLong` 空缓存漏建空洞，或拉取中间段 `[6..7]` 时 `INSERT OR REPLACE` 截断抹掉尾部空洞 `[8..10]` | `local_timeline_holes` 采用精确区间并集/挖孔分裂代数（Interval-Set Algebra），支持三目录热窗快照与整窗折叠防误标 `stale` | `T59` |
| 18 | ACP `session/load` 报错永久卡死重放门吞没实时流；ACP v2 取消时 `state_update: idle` 与 `-32800` 发出双终态事件 | 恢复报错即复位 `restoreInFlightId` 发 `session_restore_failed`；v2 `idle` 结算同步清空 `activePromptRpcId` 保证单轮至多 1 条终态 | `T64` |
| 19 | 审批丢 ACK 后客户端先刷新时间线再以同 ID 重试，因卡片已非 `pending` 丢失结算状态或跨代复用局部 ID 返回新任务待批卡 | `local_approval_commands` + `getMailboxCommandOutcome` 将首次点击校验与凭 `commandId` 只读查结果拆离，始终对照首次冻结 `origin_event_log_id` | `T97` |
| 20 | 灾备换代后经网关传 `submittedEventLogId=null` 越代误批、离线停止跨代误停同名 `runId`、省略时钟参数或重启墙钟回拨复活 10 天旧草稿 | 换代后（`log_rotation_count > 0`）禁空代次审批与停止；`interruptTurn` 事务内核验 `expectedEventLogId`；默认采样单调时钟且墙钟回拨绝不截断为 `0` | `T98–T100, T102` |
| 21 | 断网或超 30 天保留期导致网关查无记录时客户端删掉本地绑定，同 ID 重试误批同一 `convSeq` 上全新任务的审批卡；重启后手机慢 1 分钟复活已过期草稿 | `local_approval_commands` 不可擦除改绑，区分未确认送达 / 预提交拒绝 / 保留期超期；跨重启取客户端与网关时间证据 `Math.max`；读查询零写副作用且离线可回 `committed` | `T101, T103, T104` |
| 22 | 旧界面首次点击回调延迟到灾备刷新后才进 SDK 误批新任务；重启改 `deviceId` 重投造成本地与网关摘要冲突；在线换代无心跳导致派发代次滞后；详情超时遮蔽 `committed` | `bindRenderedApprovalTarget` 渲染期绑定目标 + 换代后强制要求令牌；冻结 `origin_device_id` 禁跨设备身份重投；在线换代即时同步路由代次；详情失败降级保真 `committed` | `T105–T109` |
| 23 | 灾备前已派发持久命令因 `dispatched_event_log_id` 属旧代次在重连时抛错卡死整队；缺省 `bootId` 假定跨实例单调连续；显式传参跳过设备快钟候选改变淘汰决策 | 解耦首次派发历史证据 `dispatched_event_log_id` 与当拍 `expectedHostEventLogId`（转待确认气泡或 `indeterminate` 正常推进队列）；缺省生成唯一临时 `bootId`；显式与隐式传参共享同一候选集 | `T110–T112` |
| 24 | `4,097B~16KiB` 合法信箱长提问写时间线抛 `INLINE_PAYLOAD_TOO_LARGE` 永久阻塞后续队列；`128+` 条待确认任务整批恢复超 `32KiB` 失败；迟到恢复确认误启动灾备前已跑过的替换/追加任务；批量认领预写派发代次污染未发送队尾；复用 `v4.7` 旧客户端库缺列报错 | `runs.prompt_text` 全文与 `<=4,096B` `user_message` 预览分离并配 `inspectRunFullPrompt` 全文核对；`ExpectedRecoveryScope` 冻结恢复范围 + `queue_recovery_operations` `<=24KiB` 带屏障可重入分批解冻；`beginClaimedMailboxEntryDispatch` 逐条发送前 CAS 写派发证据；首读前 `user_version=409` 事务迁移并保守置旧游标 `epoch_rotation_seen=1` | `T113–T117` |
| 25 | 只传 `{ log, ids }` 最小恢复范围误释放后发 `awaiting_handoff` 预约；`11KiB` 长会话标题击穿固定摘要预留使分批恢复持续报错；全文查询未本地复算正文哈希漏检末尾单字符变化或跨代拼接；旧客户端打开 `user_version=410` 新库将其回写降级为 `409` | `ExpectedRecoveryScope` 五字段必填且缺省类别按 `[]` 零授权核验；全拆批路径采用 SQLite `SAVEPOINT` + 队首提升后 `JSON.stringify(finalEvents)` 精确字节回退（配 `16KiB` 标题上限）；全读路径校验身份/代次并本地复算 UTF-8 长度与 SHA-256；三端 SQLite 前置拦截 `user_version > 409` 回滚保原标记 | `T118–T121` |
| 26 | 100 个并发冷请求同时打向静默 Agent 引发 100 条 `Data WSS` 建链风暴；或闲置 10 万台机器常驻双连接耗尽网关内存 | `1+0` 稳态模型 + `OnDemandForwardPool` 单飞 `Deferred` 合并为 **1 次** `Forward` 握手（部分取消不杀拨号，全取消即刻释放），流归零后 `60s ± 20%` 空闲自动关闭且不记退避失败 | `VF1, VF10` |
| 27 | 网关节点故障断开 `50,000` 台机器引发 `t=0` 同步重连雪崩；或“握手成功即清零 `failures`”导致升级后 `1s` 闪断无限高频重锤网关 | `W >= N / R` 首波独立种子均匀散列 + 连续 `READY >= 60s` 且 `>= 2` 次合法 `Pong` 才重置退避计数 + `Retry-After` 下限不截断 + `429` 租户 / `503` 池双层令牌桶 | `VF2` |
| 28 | 单个慢速终端/HTTP 调用方不读数据拖垮同隧道其他交互流与网关 Pod 内存；或隧道中途断链代理层盲目自动重放导致副作用执行两次 | 同步零 Fiber 分配 `FourTierStreamMux`（`16KiB` 切片、`3:1` 交互优先轮转、读得慢则反压到对端、停滞 `120s` 才单流重置、`2MiB` 隧道 / `512MiB` Pod `80%->65%×30s` 削峰）；断链**零自动重放**返 `OUTCOME_UNKNOWN / STREAM_INTERRUPTED` | `VF3, VF4` |
| 29 | 网关 `SIGKILL` 崩溃未来得及清路由表；百万心跳打爆 Redis 写入；或 Redis 主从切换把路由从 `B` 回滚到仍存活的旧连接 `A`（`A -> B -> A` 双活脑裂） | `(clusterId, gatewayId, bootId, connId)` 四元组 + 网关进程独立 `(gatewayId, bootId)` 租约（心跳 **`0` 次 Redis 写**）；Worker `WorkerActiveConnectionFence` 单串行点拒收 `A` 上 `100%` 新 `OPEN(STALE_ROUTE)` 并触发 `B` 自愈覆盖路由 | `VF5, VF6` |
| 30 | NAT 静默丢包导致 `Control WSS` 半开黑洞，Host `ws.send` 写入死内核缓冲区即提前推进 `published_pts` 与 `push_outbox.dispatched=1` 永久吞掉手机锁屏审批通知 | `SOUTH_WELCOME` 后才挂载监听器 + `deferPublicationAck: true`（仅收到网关 `SOUTH_PUB_ACK` 才推进水位）+ 双向 `20s ± 10%` `SOUTH_PING/PONG` 满 2 次丢 `Pong` 强断半开连接并自动重连补发 | `B32, VF7, VF10` |
| 31 | K8s 滚动升级时 `preStop` 与 `SIGTERM` 重复重置截止时间，或瞬间踢断所有长连接引发重连尖峰与在途流大面积报错 | `105s` 四阶段幂等 `PodDrainStateMachine`（`0s` 摘除 `readiness` 拒新流 → `0~30s` 分批 `DRAIN` 抖动迁移 → `30~75s` 排空存量流 → `75~90s` `DRAIN_DEADLINE` 收尾早于 `105s` `SIGKILL`） | `VF8` |
| 32 | 恶意租户在共享或伪造南向连接上注入跨账号 `SOUTH_COMMITTED_BATCH / PushSignal / DATA_OUTPUT_CHUNK`、重放握手签名、传内网 Pod IP 探测 SSRF、或借 ACP `fs/*` 软链逃逸工作区 | 南向全帧会话身份硬绑定（`1008 AUTH_FORBIDDEN`）+ Host 密钥签名握手（§6.6）与 `ByomSecurityGate` 内网目标拦截（零敏感日志）+ ACP `fs.realpathSync` 沙箱与 `maxPayload` 防爆帧 | `B8, B17, B24, B25, VF9, VF10` |
| 33 | 某会话的一条指令迟迟无应答，按整台 Agent 排队使其他会话的“停止”一起等待；或为提速让停止无条件插队，结果停止先于目标提交到达而失效 | 定序域收窄到会话；停止只等待自己的目标 `turn.submit`，并使用专用在途名额；审批不得越过更早的停止 | `T134–T138` |
| 34 | 网关已答复“已受理”后集群故障，备 Cell 用空信箱接管，指令滞留；旧 Cell 恢复后又重复派发；有损恢复让已撤回的任务复活 | 信箱属于账号并跨可用区同步持久化后才答复受理；`mailbox_epoch` 围栏旧 Cell；有损恢复出的任务一律待用户确认，客户端凭原 `clientCommandId` 补投 | `T139–T143` |
| 35 | Host 自报账号即可冒充 Agent；云端实例从快照克隆后带着同一把密钥同时接入；攻击者看到配对码后抢先批准，把用户的电脑接到自己账号下 | 账号只由登记记录得出，每条连接都要签名一次性 `nonce`；密钥不进磁盘与快照，每次启动换新密钥并使旧密钥失效；配对须在 App 与电脑两端分别确认 | `T145–T158` |

---

## 11. 基于 `Effect-TS` 的可替换 `Layer` 架构与五层全自动化测试基座（学习 `t3code` 工程精髓）

在 `v3.0–v3.6` 的演进中，一个极其深刻的工程教训是：**只要代码允许缺省调 `Date.now()`、允许写测试专用后门字段（如 `pushDispatchNowMs`）、或用同步回调 Mock 替代真实挂起边界，即便 55 项传统单测全绿，时间推进、并发交错、恢复循环与 SQL/字节膨胀漏洞依然会在跨层组合时漏网。**

为此，AMG 整个系统（`apps/agent-gateway`、`packages/agent-host-runtime`、`packages/provider-acp`、`packages/gateway-client-runtime`）从第一行正式代码起，全面采纳 **`t3code` 经实战检验的 `Effect-TS` 确定性依赖注入与五层全自动化测试架构**：**不维护“玩具仿真器”与“生产代码”两套逻辑——生产业务内核本身就是 100% 零 `sleep`、可单步确定性驱动的测试对象。**

### 11.1 核心运行时设计：`Effect` `Context.Tag` 边界与 `LiveLayer` / `TestLayer` 无缝切换

> 本节是目标架构，图表中的名称多数没有照搬；已经落实的部分以 §11.6 为准。

全系统严禁业务代码直接引用全局 `Date.now()`、`setTimeout`、裸 `node:sqlite` 单例、裸 Redis 连接或裸 `child_process.spawn`。所有外部非确定性边界均定义为 `Effect` `ServiceMap.Service`（`Context.Tag`），通过 `Layer` 组合装配：

```mermaid
flowchart TB
    subgraph Core["100% 共享的纯 Effect 生产业务内核 (零 Date.now · 零硬编码 I/O)"]
        GWCore["Gateway Core Effects\n(Mailbox · Lease · Fanout · Push · Tunnel)"]
        HostCore["AgentHost Core Effects\n(EventSink · EffectOutboxWorker · CrashReconciler)"]
        AcpCore["ACP & Provider Effects\n(AcpV1/V2Session · Normalizer · ProcessTreeSupervisor)"]
        ClientCore["Client Runtime Effects\n(RaceSupervisor · RowStore · IntervalHoles · Outbox)"]
    end

    subgraph ProdLayers["生产装配层 (Live Layers)"]
        L1["Clock.live + Random.live"]
        L2["PgOrMysqlControlSqlLive + IoredisCoordinationLive"]
        L3["SqliteWalPersistenceLive (@effect/sql-sqlite-bun|node)"]
        L4["UWebSocketsNorthSouthLive"]
        L5["PosixChildProcessSpawnerLive (pgid + startTime)"]
        L6["ExpoSqliteRowStoreLive / IndexedDbLive"]
    end

    subgraph TestLayers["确定性全自动测试装配层 (provideDeterministicTestRuntime)"]
        T1["TestClock.layer() + Random.withSeed(0x1234_5678)"]
        T2["InMemorySqliteLayer + FaultInjectableSqlWrapper (failWrites)"]
        T3["runEffectWorker: false (按需 worker.runOnce() 精确单步派发)"]
        T4["DeferredStubProvider + QuiescenceTracker (未断言调用即失败)"]
        T5["RecordedNdjsonReplayTransport + ProviderReplayGate"]
        T6["Effect.Tracer (SQL 语句计数器 + Wire 64KiB/32KiB 字节审计器)"]
    end

    Core ==> ProdLayers
    Core ==> TestLayers
```

| 子系统 | `Effect` `Context.Tag` 服务契约 | 生产 `LiveLayer` 实现 | 自动化测试 `DeterministicLayer` 实现 |
| --- | --- | --- | --- |
| **全局基础设施** | `Clock` / `Random` / `Tracer` | OS 单调时钟与系统熵源、OTLP Span 导出器 | **`TestClock`**（`TestClock.adjust("8 days")` 耗时 `0ms`）、固定种子 `0x1234_5678`、SQL/Wire 预算审计 `Tracer` |
| **Cloud Gateway** | `ControlSql` · `RedisCoordination` · `SouthboundRegistry` · `SystemPushAdapter` | MySQL/PG 连接池、传统 Redis（`GETDEL` / PubSub）、`uWebSockets.js`、APNs/FCM | 内存 SQLite + 双连接竞争驱动、可控丢帧/断连内存通道、推送断言收集器 |
| **Agent Host** | `AgentSql` · `EventSink` · `EffectOutboxWorker` · `ProviderAdapterRegistry` · `BlobStore` | 本地 SQLite WAL、后台常驻双车道 Fiber、真实三层适配器池 | 内存/临时文件 SQLite + **`failWrites("SQLITE_FULL")`** 写故障包装器、**`runEffectWorker: false` 手动单步 `runOnce(lane)`** |
| **Provider / ACP** | `ChildProcessSpawner` · `AcpFrameTransport` · `ProcessTreeInspector` | `child_process.spawn(shell: false, detached: true)` + `ps` `(pid,pgid,startTime)` 核验 | 录制 NDJSON `ReplayTranscript` + `ProviderReplayGate`；或 `writeFakeCli` 真实临时脚本子进程 |
| **Client Runtime** | `ClientRowStoreSql` · `NorthboundSocketFactory` · `AppLifecycleSource` · `MonotonicBootClock` | `expo-sqlite` / IndexedDB、原生 WebSocket、`AppState` | 多设备隔离内存 SQLite、可控 RTT/僵尸半开 Socket（精确驱动 `150ms` 亮屏竞速）、可控 `bootId` 重启模拟 |

### 11.2 `Deferred` 挂起式 `Calls` + `Quiescence` 静默审计器（分布式多节点 `Story` DSL）

直接汲取 `t3code` `apps/server/testkit/story/{Story.ts, Runner.ts, Calls.ts}` 的最精妙设计：**彻底废除“调一下同步 Mock 数组、事后抽查 length”的粗糙写法**。在 `packages/gateway-testkit` 中，每一次对外部 Provider 或跨网隧道的调用都会创建一个挂起的 **`Effect.Deferred`** 并登记进 **`QuiescenceTracker`**：

```typescript
// 生产代码完全不感知测试，照常调用 ProviderAdapter 返回的 Effect；
// 在 Story TestLayer 中，该调用在 Deferred 上精确挂起，允许测试在“已派发、未返回”的任意微秒插入并发取消、断网或进程崩溃！
it.effect("T42/T46: 审批派发挂起期间并发点取消或进程崩溃", () =>
  Story.distributed("approve-race-and-crash", function* (s) {
    yield* s.connectAgent("agt-mac");
    yield* s.mobile.submitTurn({ conversationId: "cv-1", runId: "r-1", prompt: "Deploy prod" });

    // 1. 单步推进 turns 车道，精确断言并放行 startTurn：
    const startCall = yield* s.expectParkedCall("provider.startTurn", { runId: "r-1" });
    yield* startCall.succeed();
    yield* s.provider.emit({ runId: "r-1", kind: "interaction_requested", interactionId: "ix-1" });

    // 2. 手机点击批准 → 单步推进 control 车道使 applyDecision 取得派发权并挂起在 Deferred 上（尚未写回 completed！）：
    yield* s.mobile.resolveInteraction({ interactionId: "ix-1", optionId: "allow" });
    const decisionCall = yield* s.expectParkedCall("provider.applyDecision", { interactionId: "ix-1" });

    // 3. 在 Deferred 未决瞬间直接模拟宿主机掉电重启，零 sleep 复现 T46 最苛刻竞态窗口！
    yield* s.crashAndRebootAgentHost();
    const inspectCall = yield* s.expectParkedCall("provider.inspectTurnAfterCrash", { runId: "r-1" });
    yield* inspectCall.succeed({ status: "unknown" });

    // 4. Story 结束时自动运行 Quiescence 静默审计：
    //    若有哪怕 1 个未被 expectParkedCall 断言过的外部调用、残留未决 Fiber 或 >32KiB 的 pts_batch，自动打印步骤 Diff 并判定失败！
    //    （注：本轮 v3.7 开发中，正是该 Quiescence 审计器在 T58 首次运行时自动抓出了“单 Attempt 含 14 条 started 副作用时重复调用 inspectTurnAfterCrash”的真实隐患！）
  }),
);
```

### 11.3 `@starlink/provider-testing`：真实 CLI 实录 `ReplayTranscript`、`ProviderReplayGate` 与 `writeFakeCli`

针对 LLM CLI 慢、贵、非确定性且协议细节极易漂移的痛点，建立两级零 LLM 确定性引擎测试机制：
1. **实录 NDJSON 转录回放 + 中途门控（`ProviderReplayGate`）**：
   - 将真实运行 `ACP v1 CLI`、`ACP v2 Preview CLI`、`FirstPartyACP`、`Claude Code`、`Codex`、`Hermes` 产生的双向 `stdio` NDJSON 帧脱敏保存为 `fixtures/*.ndjson`（每帧可打语义标签，如 `"label": "before_permission"`、`"label": "before_cancel_idle"`）；
   - 测试通过 `gate.pauseBeforeLabel("before_cancel_idle")` 在回放流精确位置刹停，注入用户 `interruptTurn`、`TestClock.adjust("3 seconds")` 或宿主机崩溃恢复，再 `gate.releaseGate(...)` 验证状态机收敛，毫秒级跑完上百种跨协议时序组合（`T64`）。
2. **`writeFakeCli` 跨平台真实子进程与进程树收割验证（`it.live` 集成层）**：
   - 自动在临时目录生成跨平台可执行脚本（POSIX `#!/bin/sh` + JSON 侧车配置，严守 `shell: false`），在真实 OS 子进程中按指令模拟“忽略 `SIGTERM` 的孤儿孙进程”、“分段半包 NDJSON 粘包”、“32KiB 超长 `stderr` OAuth URL”与“非零退出码”，实测验证 `(pid, pgid, startTime)` 进程组 `SIGTERM → SIGKILL` 收割绝无孤儿进程泄漏。

### 11.4 `Effect.Tracer` SQL 语句计数器与 Wire 字节预算 CI 硬门禁

借鉴 `t3code` `SqlStatementCounter.integration.ts` 与 `WireTransferBenchmarkLayers.integration.ts`，在 `Effect` 运行时注入自定义 `Tracer.make`，自动拦截包括后台 Fiber 在内的每一个 `sqlite`、`redis` 与 `ws.frame` Span，在 CI 中设立硬性退化门禁（突破即红灯阻断合并）：

| 关键路径操作 | SQL 语句硬上限（防 `N+1` 退化） | 网络帧 UTF-8 字节硬上限 |
| --- | --- | --- |
| `EventSink` 单次 `submitTurn`（含幂等、赋号、双消息、Outbox） | `<= 45` 条 SQLite 语句（`O(1)`，与历史长度无关，`T65`） | 单笔 `pts_batches.byte_size <= 32,768B` |
| `TooLongSnapshot` 冷启动拉取（500+ 会话库、单会话含百轮已完成历史 Run） | **恒定 `4` 条 SQLite 语句**，且 SQL 层直接过滤终态 Run（返回行数恒为 `O(活跃轮数)`，与历史完成轮数无关，`T69, T76`） | `IdTable` 压缩后整包严格 **`<= 65,536B`**（超长标题自动裁剪并生成续拉 `chatListHoles`，`T35, T69`） |
| `sync.getDifference` 任意多批次增量分页（含 200 小批极端分布） | 单次 `LIMIT 200` 范围扫描 | 含完整外层 JSON 信封严格 **`<= 65,536B`**（`T28, T57`） |
| 客户端首屏统一会话列表冷启动渲染（汇聚 20 台 Agent） | 单条 `idx_unified_chat_list` `VIRTUAL` B-Tree 索引查询 | `0` 网络 RTT（纯本地 `RowStore` 直出） |

### 11.5 五层全自动化测试金字塔、编译期零 Flake 静态 Lint 铁律与 `scenarios:prove`

1. **五层自动化测试金字塔**：
   - **L1 · 纯函数契约与代数属性测试（`gateway-contracts`）**：`deriveRunStatus`、`deriveInteractionCardState`、`IntervalHoleSet` 区间并集/挖孔交换律、`IdTable` 无损压缩往返；
   - **L2 · 分布式确定性 `Story` 套件（`stories/*.story.ts`，主力层）**：单扁平目录承载全部领域规格与 `[#issue]` 回归（`T01–T65` 全量运行 `< 1s`），基于 `TestClock` + `Deferred` `Calls` + `Quiescence` + `failWrites`；
   - **L3 · 真实实录回放与 `writeFakeCli` 进程测试（`replays/*.replay.test.ts`）**：覆盖 ACP v1 / v2 / FirstPartyACP / Hermes 实录 NDJSON 与真实 OS 进程树信号收割；
   - **L4 · `Effect.Tracer` SQL 计数、Wire 预算与真实 `tc/netem` 弱网套件（`benchmarks/*.integration.ts`）**：守护查询复杂度、帧大小与双通道 `256 kbit/s` 队头隔离 P99 延迟；
   - **L5 · `scenarios:prove` Base-vs-Head 真全栈 E2E 证明**：挂载零成本确定性 `Replay (dev)` 引擎，驱动真实网关进程 + SQLite Host + Playwright Web / 池化 iOS Simulator；修复 Bug 时自动化执行 **Base 分支必复现失败 + Head 分支必通过** 的双态证明。
2. **四条编译期零 Flake 静态 Lint 铁律（自定义 `oxlint` 规则，已在 `T65` 落地源码扫描器验证）**：
   - **`no-wall-clock-in-tests`**：测试代码严禁出现 `Date.now()` / `performance.now()`，一律走 `TestClock`；
   - **`no-real-time-wait-in-tests`**：严禁 `setTimeout` / `setInterval` / 真实 `sleep`，时间流逝一律走 `TestClock.adjust(...)`；
   - **`no-polling-loop-in-tests`**：严禁 `while` 轮询等待异步状态，一律走 `Deferred` / `Latch` / `PubSub` 事件确定性汇合；
   - **`no-unreasoned-skip-or-custom-timeout`**：禁止无故障单号的 `.skip` 与掩盖死锁的自定义长超时。

### 11.6 已实现：平台接口与全 mock 世界

**唯一的外部接触点是 `@starlink/platform`**：时钟与随机数用 Effect 自带的 `Clock`、`Random`，网络是 `Network`（监听、拨号用的 `http.Agent`、`fetch`），子进程是 Effect 的 `ChildProcessSpawner`。各程序最外层的启动函数接收一个 `PlatformLayer`，缺省为真实系统，里面的代码只从它取得这些能力。`test/architecture.test.ts` 禁止绕过，例外只有实现这些接口的文件。编排方对网关与大脑数据的访问另有两个服务：`GatewayClient`、`BrainData`。

**`@starlink/simulation` 用替身换掉外界，业务代码一行不换**：

| 真实的 | 替身 |
| --- | --- |
| 系统时钟 | 虚拟时间：整个进程无事可做时才跳到下一个定时器 |
| TCP | 内存连接：有序、有延迟，可隔开、可断开；HTTP 与 WebSocket 仍是原来的实现 |
| Codex（引擎与 `exec-server`） | 进程内的 ACP 引擎与执行端，命令写作 `<耗时毫秒> <输出>` |
| vmia | 在进程内运行生产的宿主机代码；数据按会话保存，崩溃时磁盘停在那一刻 |
| 对象存储、账号系统 | 内存里的 S3 子集、测试密钥签发的真实 JWT |

可以注入的故障：任一进程崩溃后重启，大脑崩溃，节点断电或断网，任意两方之间隔开或断开。SQLite、签名与加密仍是真的，因此编号和密钥每次不同：同一种子重现故障的时机与网络延迟，不保证逐字节相同。

**每个时刻都检查**：一条命令至多执行一次；一台 Agent 至多有一个大脑能产生副作用；没有解绑或没满期限的数据一个对象也不少。**故障恢复之后**：每个任务都在手机上有结局，新任务照常完成。

它与模型各管一段：`specs/` 说明规则本身正确（其中一部分有证明），重放说明单个部件照规则实现，全 mock 世界检查各部件合在一起、遇到故障时仍然如此。最后一项是随机抽查，不是证明。替身自身的保真度由用真实子进程、真实 vmia 的测试负责。

---

## 12. 协议一致性验收矩阵（T01–T197）与收敛研发优先级

### 12.1 T01–T129 协议一致性验收矩阵（`T01–T129` 共 129 项已在 `node:sqlite` + `storyHarness` 确定性测试基座实测 `129/129` 全绿，同时通过 `v5.1` `21/21` 探针、`v5.0` `20/20` 探针、`v4.9` 探针［客户端 Schema 升至 `410` 后，按 `410/411` 版本预期适配为 `18/18` 全绿，未改旧 `409` 版本断言直接复跑为 `15/17`］、`v4.8` `18/18` 主套件 + `7/7` 恢复授权探针、`v4.7` `20/20` 探针及 `v3.9–v4.6` 历史探针套件适配后 `120/120` 全绿［合计 `223/223` 外部独立检查全绿；历史脚本运行条件显式说明：① `v3.9–v4.7` 应用随包归档的 `amg-sim/legacy-probe-adaptation-v4.8.diff`（及 `v4.1` 起 `retryUnknownRun` 的 `expectedAttemptId` 参数）为 `140/140`；② `amg-v4.8-resume-scope.mjs` 传入 `--trial` 携带冻结范围时为 `7/7`；③ `amg-v4.9-ssot-probes.mjs` Probe D 编写于客户端 `user_version = 409` 时期，`v5.2` 为隔离旧客户端将 `CLIENT_REPLICA_SCHEMA_VERSION` 升至 `410`（Host/Gateway 仍为 `409`）］与 TypeScript 5.9.3 `--strict --noUncheckedIndexedAccess` 零错误门禁；三端 SQLite Schema、核心 TS 契约与 §6.2 可执行状态转移表均由源码生成并经 `T77 / T88` 四字段反向篡改校验）

> **v6.1 / v6.2 状态**：上述“全绿”结论针对 v6.0 规则。`T60`、`T92`、`T94`、`T100`、`T103`、`T116` 已按会话定序改写，但 `T01–T133` 套件不在本仓库，尚未按新规则重跑。`T134–T138`、`T144`（`test/mailbox-dispatcher.test.ts`）与 `T145–T151`、`T155–T158`（`test/agent-auth.test.ts`）以及 `T152–T154`（`test/cloud-launch.test.ts`，含 `T150`、`T158` 涉及云端启动授权的部分）已实现并通过；`T169–T175`（`test/host-mailbox.test.ts`、`test/mailbox-dispatcher.test.ts`、`test/model/network.test.ts`、`test/upgrade.test.ts`）已实现并通过；`T181`、`T184–T191`（`test/machines.test.ts`）已实现并通过，`T181` 只含机器一侧；`T176–T179`（`test/machines.test.ts`、`test/wake-rules.test.ts`、`test/model/wake.test.ts`）已实现网关与宿主机一侧并通过，编排方一侧随第 5 步补齐；`T186` 的自动化测试使用 Codex 替身，真实 Codex 只手工验证过中转断线；`T139–T143`（§6.4）与 `T176–T195` 的其余各项（§6.7）**尚未实现**。

| 编号 | 故障注入 / 对抗场景 | 必达通过条件 |
| --- | --- | --- |
| **T01** | 同 Agent 多会话交错提交，客户端中途增量拉取 | 提交序赋号，绝不返回跨过未提交事务的游标 |
| **T02** | 审批卡在 Web 原地更新（`maxConvSeq` 不变），裁剪日志后手机重连 | `timelineRevision` 标记 `stale = 1` 拦截旧审批点击，重刷后一致 |
| **T03** | 命令落盘后丢失 ACK，客户端重复投递相同 `commandId` | 命中 `command_receipts` 与 `execution_key`，引擎仅启动 1 次 |
| **T04** | 工具已产生副作用，终态落盘前进程崩溃 | 可核对则补齐结果，不可核对则转 `unknown` 且零自动重放 |
| **T05** | SQLite `COMMIT` 后、广播与发 Push 前进程退出且无后续新消息 | 重连凭 `published_pts < last_pts` 与 `push_outbox` 自动补齐通知 |
| **T06** | 弱网换代连接接管 + Redis 内存全丢重启 | `agent_registry.connection_generation` 保证 `connectionGeneration` 零回退；`writeIfRunCurrent` 核对 `runAttemptId` |
| **T07** | 两会话使用相同 `itemId` 混合更新并单页折叠拉取 | `(conversationId, eventKind, targetId)` 三维折叠与逐条回放 100% 等价，未读仅计 1 次 |
| **T08** | 后台 Web 秒回 `SYNC_ACK`，手机锁屏，出现高优审批 | `SYNC_ACK` 不误消手机锁屏审批 Push；前台聚焦该会话时正常抑制 |
| **T09** | `256 kbit/s` 上行满载传 `64KiB` 数据块时触发中断与多字节中文高频输出 | 双通道消除单 Socket 队头积压，`control` 车道抢占，`CommandOutputHub` 按 UTF-8 字节超 `16KiB` 转尾部替换 |
| **T10** | 账号 A 留缓存与无网待发队列，同机切账号 B 后恢复网络 | 物理分库隔离生效，B 零串读、零串发 A 的指令 |
| **T11** | `Effect` 恢复（`reconciling`）中途再次进程崩溃 | 二次重启继续命中 `reconciling` 并在单事务内原子收敛终态与 `retired` |
| **T12** | 外部副作用已发生，从异步旧快照恢复后 `Mailbox` 重投旧代次指令 | 识别 `submittedEventLogId` 不匹配且无回执，转 `needs_user_confirmation` 零静默重跑 |
| **T13** | 两个云实例从同一份 SQLite 快照启动竞争执行 | `AgentAuthorityLease` 隔离旧实例，仅合法最高代次实例可认领副作用 |
| **T14** | Agent 离线 24h，手机发任务后立即卸载/杀掉 App，24h 后 Agent 上线 | `Durable Command Mailbox` 可靠投递执行并删除信箱正文 |
| **T15** | 提交 `> 32KiB` 单事务，或拉取 `> 64KiB` 多批次增量 | `> 32KiB` 单事务提交期硬拒绝；分页响应严格 `<= 64KiB` 且整窗单事务推进游标 |
| **T16** | `Run A` 运行中取消尚无 Effect 行的排队 `Run B`，随后 `A` 崩溃转 `unknown` | `B` 直接置 `interrupted` 不干扰 `A`；`A` 转 `unknown` 自动使 `queueHeld` 推导为 `true` 冻结 `Run C` |
| **T17** | 单条手机 WSS 连接同时汇聚同步 20 个 Agent（其中第 7 台代次旋转） | 20 个 Agent 游标与流控锁完全正交、零串扰 |
| **T18** | 网关回完 Agent 发布 ACK 后、转发给客户端前崩溃且无新消息 | 网关凭 Agent 心跳 `headPts` 自动发现 `ackedPts < headPts` 并补发 `NOTIFY_HINT` 自愈 |
| **T19** | Agent 尝试经 `/a/{agentId}/mcp` 返回 `text/html` 注入同源脚本 | 网关拦截返回 `406 HTML_REQUIRES_PREVIEW_ORIGIN` 并强制 `CSP: sandbox` + `nosniff` |
| **T20** | 手机发离线指令后在 Web 查看/撤回；离线审批被拒与离线指令目标会话已删 | 多端可见可撤回；高风险审批禁离线入箱；过期中断落 `command_rejected_notice`，删会话留 48h `rejected` 提示 |
| **T21** | `Local-Hosted` 离线发未上传本地附件 vs `Cloud-Managed` 离线发 S3/R2 `BlobRef` | 前者明确拒绝 `OFFLINE_LOCAL_ATTACHMENT_UNSUPPORTED`，后者正常受理 |
| **T22** | 新版 Agent 下发老版本 App 不认识的新卡片 `Payload.kind` | 无损包装为 `unknown_item(rawPayloadJson)` 落盘并推进 `pts`，不阻塞同步 |
| **T23** | 多 Agent 统一列表中某台个人电脑离线且留有 `ChatListHole`，下滑分页 | 非阻塞跳过离线空洞，正常加载在线 Agent 的更早历史会话 |
| **T24** | 校验 `command_receipts` GC 周期公式，并在活跃传输期吊销 Agent 凭据 | 拒绝 `< 2 × Mailbox TTL` 的不安全 GC；吊销瞬间 `FRM_FIN` 强断双通道连接、重置子流并清空信箱 |
| **T25** | `Mailbox` Agent 原子领取（`claimBatch`）与用户撤回（`cancel`）并发竞争 | 领取先赢则撤回返 `MAILBOX_ALREADY_CLAIMED`；撤回先赢则 Agent 领不到该指令 |
| **T26** | 指令在 Web 被撤回清空正文后，原手机因丢 ACK 自动重发同一 `clientCommandId` | 命中单表 `mailbox_commands(status='cancelled', command_json=NULL)` 墓碑，返回 `already_settled_tombstone` 绝不复活 |
| **T27** | 从快照摄取时 `Effect = queued` 的异步灾备备份恢复（实际损毁前已执行过） | 灾备恢复引导强制退役旧代次 `queued` 副作用并置 `needs_user_confirmation`，零二次执行 |
| **T28** | 连续两个恰好 `32,768B` 的事件批次在 `64KiB` 预算下连续拉取 | 计入外层 JSON 信封开销后自动分两页，每页最终序列化字节严格 `<= 65,536B` |
| **T29** | 老客户端收到未知且 `compatibility.critical = true` 的权限/删除顶层事件 | 拒绝静默跳过，停止推进该 Agent 游标并锁定 `upgrade_required = 1` |
| **T30** | 崩溃恢复需同时取消单 Run 下 35 张大体积未决审批卡（总事件 `> 40KiB`） | 自动按 `<= 24KiB` 拆多笔 `pts` 事务取消卡片并最终收敛，不触发 `32KiB` 恢复死锁 |
| **T31** | **任务刚启动尚未收到原生 `turn-started` 时立即点取消（`Early Stop` 陷阱）** | 暂存 `pending_interrupt`，待 `turn-started` 到达即刻触发原生中断（或超时强杀回收），不丢取消不卡会话 |
| **T32** | **坏上下文导致同一 Run 连续 3 次在执行期引发进程崩溃** | 第 3 次恢复触发 `MAX_CRASH_RECOVERIES_PER_RUN` 熔断为 `failed(CRASH_LOOP_ABORTED)` 并冻结队列 |
| **T33** | **使用 10 秒一次性 `wsTicket` 升级北向连接，随后尝试重放同一 Ticket 或超期使用** | 首次 `GETDEL` 升级成功，重放或超期立即 `401` 拒绝，URL 零长效 JWT 暴露 |
| **T34** | **网关非核心活动状态写连续 3 次慢查询（`>= 3s`），随后存储恢复正常** | `publishShedder` 自动开启 30s 削峰保护核心通道，30s 后放行单次探测写成功后自动恢复 |
| **T35** | **亮屏 `150ms` 僵尸连接竞速替换 + 超过 `2min` 陈旧完成通知静默防骚扰 + `IdTable` JSON 压缩** | 僵尸旧连接满 `150ms` 被并行新连接无缝接管；`>2min` 旧完成态不响铃；`IdTable` + 默认值省略无损往返且体积缩减 `> 40%` |
| **T36** | **`provider.startTurn()` 已返回但 `turn_started` 尚未到达前进程崩溃重启** | Worker 领取事务原子跃迁 `queued → starting`，恢复器必扫 `starting` 对账收敛，绝不永久卡在 `queued` |
| **T37** | **`Early Stop` 3s 超时，且 `provider.abortStartingTurn` 无法证明后台子进程已终止** | 真实调用 `abortStartingTurn`；返回 `unknown` 时必须置 `unknown`（自动推导 `queueHeld = true`），严禁伪报 `interrupted` |
| **T38** | **双 SQLite 物理连接并发领取/撤回 + 过期 `Claim A` 迟到 ACK 撞上活跃 `Claim B`** | 双连接原子互斥；旧 `claimId` 校验 `changes !== 1` 抛 `STALE_MAILBOX_CLAIM` 回滚，绝不污染 `Claim B` 回执 |
| **T39** | **指令第 1 天被 `claimed` 后断连未回 ACK，第 8 天（超 7d 业务 TTL）Agent 重新上线** | 核对无本地回执后标 `expired` 并落 `MAILBOX_COMMAND_TTL_EXPIRED` 通知，新增 Run 数为 `0`，绝不跨期重跑 |
| **T40** | **35 张单条达 `~3,165B`（逼近 `4,096B` 上限）的未决审批卡触发崩溃恢复** | 按最终 UTF-8 序列化字节 `<= 24KiB` 动态拆批取消，每笔 `pts_batches` 严格 `<= 32,768B` 一次恢复收敛 |
| **T41** | **恢复期 `inspectTurnAfterCrash` 每次调用均连续抛异常崩溃** | `reconciliation_attempt_count` 每次对账前先落盘递增，满 3 次自动熔断对账并收敛为 `unknown` + `retired` |
| **T42** | **审批通过后在 `control` 队列派发前秒点取消（停止先赢） vs 派发后点取消（派发先赢）** | 停止先赢时 `respond` Effect 被原子退役、批准调用数为 `0`（ACP 回 `outcome: cancelled`）；派发先赢时不重复发送且卡片诚实保留 `decision_accepted` 绝不伪报已撤回 |
| **T43** | **合成协议帧下的 ACP v1 与 ACP v2 Preview `AcpLifecycleNormalizer` 状态机单元测试** | `SessionLoadGate` 丢弃历史重放帧；v2 返回 `{ messageId }` 不提前完成 Run；v2 凭 `state_update` 正常完成/取消（真实 CLI 转录回放见 Stage-1 准入门禁） |
| **T44** | **离线提交 `turn.interrupt`（15min TTL）在到期前、到期瞬间、24h 后及客户端/Mac 时钟快慢偏差 ±1h 下重连** | 严格以网关时钟裁决 TTL 并以 `remainingBudgetMs` + 单调时钟复核；超 15min 过期中断绝不更改 Run，落 `MAILBOX_COMMAND_TTL_EXPIRED` 回执 |
| **T45** | **同驱动实例 A、B 使用相同 `nativeThreadRef`，`Attempt 1(A)` 因 `usage_limit` 接力至 `Attempt 2(B)` 后注入 A 的迟到事件并崩溃重启** | `run_attempts` 不可变绑定隔离生效：A 的迟到事件绝不污染 B，重启对账精准路由至 `Attempt 2` 所属实例 B（而 `Attempt 1` 历史行仍不可变指向 A）；若前序 Attempt 已进入工具副作用阶段（`side_effect_may_have_started = 1`）则拒绝自动接力 |
| **T46** | **审批派发 `applyDecision` 已送达引擎后、写回 `completed` 前崩溃重启（Probe 01）** | `effect_outbox` 保留 `claimed_at_ms` 置 `retired`（非 `cancelled_before_dispatch`），卡片投影 `decision_uncertain` 并保留 `resolution`，严禁伪报 `cancelled` 或自动重发批准 |
| **T47** | **任务已绑定实例 A，重建冷启动 Host 且实例 A 尚未注册时触发派发与崩溃对账（Probes 02 & 03）** | 默认实例始终 `0` 次调用；任务保持 `pending_dispatch` 或待对账挂起，待实例 A 注册就绪后由 A 唯一执行/对账 1 次 |
| **T48** | **配额失败接力与后序排队竞争、有副作用失败后排队提升、健康运行期提前调恢复队列后崩溃（Probes 04–06）** | 无副作用配额失败入 `awaiting_handoff` 占槽防双 `starting`；有副作用失败先冻结队列再阻止后序启动；无事故时恢复为空操作，后续崩溃正常冻结 |
| **T49** | **缺省网关接收时间遇 +1h 伪造客户端时钟、手机离线 14m + 网关离线 14m 累计超 15m、手机重启丢单调基准（Probes 07 & 08）** | 网关缺省路径仍仅认服务端时钟；`clientElapsedMs` 单向扣减保证端到端 `<= 15min`；客户端重启后自动淘汰年龄不可证的本地停止指令 |
| **T50** | **ACP v2 `session/resume` 应答前收到实时 `state_update: running` 快照，以及 `session/prompt` 返回 `{ messageId }`（Probe 09）** | 恢复期实时 `state_update` 同步为 `session_state_synchronized` 不被当历史丢弃（初始 `idle` 亦不误发完成）；`{ messageId }` 仅发 `prompt_accepted` 不提前发 `turn_started` |
| **T51** | **会话忙时入队的 `Run 2` 在尚未生成 `RunAttempt` 期间收到离线 `turn.interrupt`** | `submitTurn` 排队态返回 `runAttemptId: null`（零幽灵 ID），离线 `expectedRunAttemptId: null` 精确取消排队项且不干扰运行中 `Run 1` |
| **T52** | **超期信箱指令在 `claimBatch` 领取瞬间断网丢包，以及第 1 天已落盘丢 ACK 至第 8 天超期重连** | 两阶段结算：网关在收到 Agent 结算 ACK 前保留 `command_json`（零跨网同步查库），重连后未执行项必落 `MAILBOX_COMMAND_TTL_EXPIRED`，已执行项凭本地回执收敛为 `committed` |
| **T53** | **ACP v2 刚发出 `session/prompt`、尚未收到 `{ messageId }` 或 `running` 前到达上一轮残余 `state_update: idle`** | `promptAcceptedOrStarted` 前置栅栏直接忽略残余 `idle`，绝不将新轮次提前误判为 `turn_completed` |
| **T54** | **`Run R` 无副作用配额失败进入 `awaiting_handoff` 占槽后，用户不换引擎直接点“继续队列”或静置超 30 分钟** | `resumeConversationQueue` 与 `HANDOFF_RESERVATION_TTL_MS` 均可释放 `awaiting_handoff` 落回 `failed` 并立即提升后序 `Run S`，零饥饿 |
| **T55** | **崩溃产生 `decision_uncertain` 审批卡后，用户核实工作区并执行 `retryUnknownRun`（或 `resumeConversationQueue`）** | 旧 Attempt 的 `decision_uncertain` 卡片自动收敛归档为 `decision_superseded`，同时永久保留 `resolution` 历史审计事实 |
| **T56** | **离线信箱同批连发 `turn.submit` + `turn.interrupt(null)`，以及排队 `Run 2` 在重连前本地提升为 `att1` 后收到离线取消** | 已取消离线任务 `0` 次启动直落 `interrupted`；多端通过 `activeRunAttemptId` 即刻可见首轮 Attempt |
| **T57** | **首批次被后序完全覆盖折叠 + 连续 150 个小批次在 `64KiB` 预算下分页拉取** | 循环裁剪保证每页完整 JSON 严格 `<= 65,536B`，`toPts` 单调精确不回退且无尾部越界去重撕裂 |
| **T58** | **单 Run 含 14 张 `~3.15KiB` 大审批卡时在线调 `interruptTurn`、`turn_finished`、14 条已派发崩溃恢复及 `retryUnknownRun`** | 全路径按 `<= 24KiB` 自动分块重投影，单笔 `pts_batches` 严格 `<= 32,768B`，同 Attempt 多副作用恢复仅对账 1 次 |
| **T59** | **客户端冷启动三目录 `TooLongSnapshot` → 局部拉取 `[1..3]` → 乱序拉取中间段 `[6..7]` + 跨批折叠审批卡同步** | `archived/automation` 完整保留；区间代数精准分裂 `[4..5]` 与 `[8..10]` 空洞零截断；跨批折叠最新卡绝不误标 `stale` |
| **T60** | **在线提交丢 ACK 后断网重发、同 ID 篡改载荷、`<30s` 闪断重连并发新指令，以及 `+1h` 偏移客户端时钟点停止** | 在线墓碑拦截幽灵复活；篡改载荷抛 `COMMAND_ID_PAYLOAD_MISMATCH`；`<30s` 即时接管旧连接，同一会话内保序 `STEP 1 → STEP 2`；`Early Stop` 3s 不受客户端时钟污染 |
| **T61** | **攻击者跨账号申请 `AgentAuthorityLease` / 预览票据、已吊销凭据继续写库、以及 `/a/{id}/mcp/../../admin` 路径穿越** | 跨账号一律 `AUTH_FORBIDDEN`；吊销即刻使租约失效；POSIX 路径归一化与段边界匹配拦截穿越与前缀绕过 |
| **T62** | **离线 `conversation.create/updateMeta`、收尾期迟到 `interaction_applied` 撞上 `cancelling`、二次点停止、及客户端重启冲刷 10 天旧草稿** | 离线目录指令正常落盘；`cancelling` 绝不被抹回 `running` 且二次停止正常派发；重启后 10 天超期草稿本地淘汰 |
| **T63** | **含未决审批卡与排队项的异步灾备快照恢复（`RPO > 0`），以及灾备后消费旧代次信箱指令并执行取消/恢复** | 灾备引导同步重投影未决卡至 `cancelled`、保留用户提问气泡，`needs_user_confirmation` 支持显式取消或恢复续跑 |
| **T64** | **ACP `session/load` 报错、内联 NDJSON 转录经 `ReplayGate` 中途注入取消 + `-32800` 错误（真实 CLI 实录见 Stage-1 门禁）、及 `TestClock` 10m 离线推送** | 恢复报错即解锁重放门；v2 取消仅产出单条 `turn_cancelled`；无测试后门下 10m 旧完成通知自动静音且审批聚合计数精准回收 |
| **T65** | **`t3code` 风格 `Effect` 自动化测试基座自检：`Quiescence` 未断言调用捕获、`SqlStatementTracer` `O(1)` 预算 + `SQLITE_FULL` 回滚、静态反 Flake 扫描** | 未检查 Provider 调用必触发 `Quiescence` 失败；`submitTurn <= 45` 条 SQL 且写故障原子回滚；源码零 `Date.now` / `setTimeout` 违规 |
| **T66** | **在线提交在 Host 提交后回 ACK 前崩溃断线，客户端离线重试后点撤回；以及在线审批丢 ACK（Probe A）** | 先登记 `dispatched_unconfirmed` 拒绝伪撤回（`cancelled = false`），重连凭回执收敛 `open = 0`；审批指令 `command_json = NULL` 零离线重放 |
| **T67** | **批准已派发给 Provider 但未收到 `interaction_applied` 前报 `usage_limit` 尝试接力 vs 拒绝选项后接力（Probe E）** | 放行类批准取得派发权即锁 `side_effect_may_have_started = 1` 冻结队列并拒接力；`deny` 拒绝项允许安全自动接力 |
| **T68** | **带 `expectedRunAttemptId` 的离线停止在提交后丢 ACK 重连重投，以及停止主事务写回执失败（Probes B & C）** | 规范化摘要一致使原样重投 `open = 0` 收敛（篡改目标仍拒）；主事务失败时审批 `respond` Effect 原子回滚至 `queued` 零半撤销 |
| **T69** | **1~210 条含 ~130 汉字长标题的三目录会话执行冷启动 `TooLongSnapshot` 并分页续拉（Probes D & G）** | `SqlStatementTracer` 恒为固定 `4` 条 SQL（`O(1)`）；压缩快照严格 `<= 65,536B` 且三目录 `ChatListHole` 无损续拉找回全部 210 条会话 |
| **T70** | **ACP v2 `session/resume` 收到 `requires_action / unknown` 快照，以及 `{ messageId }` 后收到无活动证据的重复 `idle` 快照（Probe F）** | 完整保留官方四态不误折叠为 `idle`；重复裸 `idle` 绝不误发 `turn_completed`，待真实前台活动结束才完结 |
| **T71** | **ACP 选项 ID 为 `'no'` 但 `kind='allow_once'`、ID 为 `'reject-once'` 且 `kind='reject_once'`、选择列表外无效项、及调换确认与配额报错顺序（Probes A1–A4）** | `PermissionDecision` 零字符串猜测：`'no'+allow_once` 冻结队列禁接力，`'reject-once'+reject_once` 在任意确认/失败顺序下均允许安全接力，列表外选项报 `INVALID_INTERACTION_OPTION` 且 `0` 次派发 |
| **T72** | **新连接对账结算为 `committed` 后旧连接迟到报传输异常/成功/孤儿拒绝，以及落盘丢 ACK 后执行凭据吊销（Probes C & D）** | `MailboxSettlement` 单一 CAS 入口保证终态 `committed` 绝不回退（`open = 0`）；凭据吊销仅将 `pending` 置 `cancelled`，已派发项擦除正文保留 `dispatched_unconfirmed` |
| **T73** | **任务进入 `awaiting_handoff` 后构造接力请求暂缓发送，用户先点显式停止释放槽位，随后迟到的接力请求到达（Probe E）** | 显式停止即刻吊销 `HandoffReservation` 并推进 `handoff_generation`；迟到接力抛 `HANDOFF_RESERVATION_INVALIDATED`，新增 Attempt 与新启动均为 `0` |
| **T74** | **两条独立 ACP 连接/会话各自使用相同 JSON-RPC `id = 1` 发起权限请求，以及子进程重启旋转 `connectionEpoch`（Probe B）** | `(providerInstanceId, connectionEpoch, sessionId, rpcId)` 作用域与 Host `UNIQUE(attempt_id, interaction_id)` 保证零主键冲突；连接换代后旧 RPC 绑定即刻失效 |
| **T75** | **ACP v2 恢复与队列插入后重复收到携带上一轮 `stopReason: 'end_turn'` 的 `state_update: idle` 快照，以及结构化 `replayFrom` 游标对象（Probe F）** | 未观察到本轮前台活动或显式 `acceptedMessageId` 归属前绝不误发 `turn_completed`；支持结构化 `replayFrom` 游标对象 |
| **T76** | **单会话累积 1 → 10 → 150 轮已完成历史 Run 后重复执行冷启动 `TooLongSnapshot`（Probe G）** | SQL 固定 `4` 条，且 SQL 层直接过滤终态 Run 使 `.all()` 返回总行数恒定为 `1`（严格 `O(1)`，不随历史轮数线性增长） |
| **T77** | **可执行规格防分叉门禁：`syncSpec.ts --check` 字节比对 + 直接抽取本文档 §5.1 / §6.1 / §7.1 SQL 在空 SQLite 中建库并跑通「建会话 → 首轮 → 审批 → 配额失败 → 接力」（Probe A）** | 文档 SQL 与 `schema.ts` 的列、主键、`UNIQUE` 与 `CHECK` 约束 100% 一致，零 `no such column` 分叉 |
| **T78** | **在线提交批准后、Host 落盘回执前并发插入同一连接心跳；以及 Host 提交前断网重连（Probe B）** | 在途租约期内绝不因暂缺回执提前误标 `expired`（最终 `committed`）；确证断连且零回执时在网关写事务外对账并经 `settleMailboxByClaim` 置 `expired`（`0` 次派发） |
| **T79** | **执行中先点停止再报 `usage_limit`、未携带或携带旧代次预约重放接力、及直接入口 vs 信箱入口对旧 Attempt 停止（Probes C, D & G）** | `stop_requested_at_ms` 阻止停止后授予接力预约；缺省绑定抛 `HANDOFF_RESERVATION_BINDING_REQUIRED`；两入口共用 `interruptTurn` 事务内目标核验保持新 Attempt `running` |
| **T80** | **两代连接复用相同外部 `params.interactionId`，以及同一连接并存数字 `1` 与字符串 `"1"` JSON-RPC ID（Probes E & F）** | 宿主独立分配关联键隔离外部 ID，连接换代后无条件拒绝旧卡片回包；严格保留 JSON-RPC `number` vs `string` 原始 `id` 类型 |
| **T81** | **在线提交审批停滞在 `withEventSinkTx` 入口前，分别经历 `1ms / 30,000ms` 心跳、`30,001ms` 租约超期心跳与 `1ms` 断连重连后恢复执行（`v4.0` Probe A）** | `<=30,000ms` 正常 `committed`（派发 `1` 次）；`30,001ms` 超期或 `1ms` 重连先在 Host 原子写入 `receipt_status='expired_closed'` 再置 `expired`，旧请求恢复命中封口终止（`0` 次派发，零状态矛盾） |
| **T82** | **双端同时观察到 `r:att1 = unknown` 各发重试，首个请求拉起 `r:att2` 且 `r:att2` 再次崩溃入 `unknown` 后，针对第一次故障的迟到重试到达（`v4.0` Probe B）** | `retryUnknownRun` 强制校验 `expectedAttemptId`：迟到旧请求因 `r:att1` 已归档被 `RETRY_TARGET_INVALIDATED` 拦截，绝不跨代启动 `r:att3`（总启动恒为 `2`） |
| **T83** | **`r:att1` 配额失败后接力至 `r:att2` 且 `r:att2` 再次进入 `awaiting_handoff`，此时针对 `r:att1` 的迟到定向 `resumeConversationQueue` 到达（`v4.0` Probe C）** | 定向恢复严格限定在 `targetAttemptId` 作用域，抛 `RESUME_TARGET_INVALIDATED`，绝不误释放 `r:att2` 的接力预约或提前启动排队任务 |
| **T84** | **`handoffRunToProvider` 使用同一 `commandId` 原样重放 vs 将接力目标从引擎 `B` 篡改为引擎 `C` 重发（`v4.0` Probe D）** | 全用户命令强制校验规范化 `payloadSha256`：原样重放幂等返回同一 `runAttemptId`，篡改目标引擎/会话立即抛 `COMMAND_ID_PAYLOAD_MISMATCH` |
| **T85** | **批准已执行但回传网关 ACK 丢失后，分别经历 `30d`、`30d + 1ms`（开/关 GC）、`10s` 批准后灾备快照与 `10s` 批准前旧灾备快照恢复并重复重连（`v4.1` Probe A）** | 有回执恒结算 `committed`；跨过 `receipt_history_floor_ms` GC 截止点或批准前旧快照恢复均写 `indeterminate_closed` 并结算为 `indeterminate`（绝不误标 `expired`，重复重连稳定不漂移，支持后续凭可验证 `'committed'` 回执收敛） |
| **T86** | **客户端已耗 `899,999ms`（仅剩 `1ms` 预算）的 `turn.interrupt` 在在线直投与离线信箱两条路径分别经历 `1ms` 刚好到期与 `2ms` 超限延迟（`v4.1` Probe B）** | 双路径共用 `computeCommandExecutionBudget` 与 Host 单调时钟扣减：`1ms` 正常提交取消，`2ms` 双路径一致判 `expired`（`0` 次停止调用） |
| **T87** | **`Run R` 第 2 代预约超时后 `Run S` 启动亦进入自身第 2 代预约，此时迟到的无目标整队 `expectedHandoffGeneration = 2` 恢复请求到达（`v4.1` Probe C）** | `expectedHandoffGeneration` 强制要求与 `targetAttemptId` 成对绑定，单独传代次立即抛 `RESUME_RESERVATION_TARGET_REQUIRED`，完整保留 `s:att1` 预约 |
| **T88** | **同一孤儿 `conversation.markRead` 走在线/离线双入口、在线专用审批孤儿拒绝、以及全 13 条规则的四字段（`fromStatuses / pathGuard / to / commandJsonRule`）与非法来源/错误策略拒绝码穷举（`v4.1` Probe D & `v4.2` `--rules`）** | `resolveMailboxTransitionRule` 直接驱动运行时：双路径孤儿拒绝落 `rejected(body=1)`，在线审批 `0` 正文落盘；单独篡改目标状态、放宽 `pathGuard` 或向 `fromStatuses` 混入 `committed` 均必触发测试失败 |
| **T89** | **客户端 `clickApprovalOnClient` vs 直接 `submitMailboxCommand` 在正常返回与 Host 提交后丢失 ACK 重连四组组合下的网关账本一致性（`v4.2` Probe D）** | 四组一致：Host 执行时网关均登记 `claimed(body=0)`，丢 ACK 转 `dispatched_unconfirmed` 并在重连后凭回执收敛为 `committed`，Provider 恒执行 `1` 次 |
| **T90** | **在线批准提交时传入 `submittedEventLogId = null`，丢 ACK 后从批准前快照恢复且恢复机时钟偏移为 `+1ms`、`0ms` 与 `-1000ms`（`v4.2` Probe A）** | 网关持久化实际派发的 `dispatched_event_log_id`；恢复换代后不依赖恢复机墙钟快慢，四组全部写入 `indeterminate_closed` 并结算为 `indeterminate`，绝不误判 `expired` |
| **T91** | **批准已提交但丢 ACK 保持 `dispatched_unconfirmed`，离线满 `30d + 1ms`（Host 回执仍在）后重连前收到重复请求（`v4.2` Probe B）** | 未结算记录严格免疫墓碑过期清理（`beforeReconnect = 'dispatched_unconfirmed'`），Agent 重连后精确对账收敛为 `committed` |
| **T92** | **仅剩 `1ms` 预算的 `turn.interrupt` 在批量离线领取与在线提交两条路径下，等待其目标 `turn.submit` 结清 `1ms` vs `2ms`（`v4.2` Probe C）** | 网关在实际派发时刻从 `command_expires_at_ms` 扣除排队等待时间：前序耗时 `1ms` 正常提交取消，前序耗时 `2ms` 双路径一致判 `expired`（`0` 次停止调用） |
| **T93** | **手机在旧代次离线创建草稿，服务端灾备恢复切换代次后分别按“先冲刷”与“先同步再冲刷”两种顺序执行（`v4.3` Probe A）** | 入队即冻结 `origin_event_log_id`：两种顺序下网关收到的均为旧代次，任务均进入 `needs_user_confirmation`（`startTurn = 0`） |
| **T94** | **手机本地队列中的目标 `turn.submit` 耗时 `1ms` vs `2ms` 后冲刷剩 `1ms` 的停止请求，以及手机重启后省略显式时间戳冲刷 `1d` vs `10d` 旧草稿（`v4.3` Probes B & C）** | 客户端逐条重采样时钟并与网关/Host 共享 `elapsed > ttlMs` 边界（`1ms` 执行、`2ms` 本地淘汰）；重启后 `10d` 旧草稿无论是否显式传参均 `expiredLocally = 1`（`startTurn = 0`） |
| **T95** | **灾备换代后同一位置生成新审批卡（含复用相同 `itemId/interactionId/itemRevision/optionId`），未同步旧手机首次点击或重试已提交旧审批（`v4.3` Probe D）** | Host `resolveInteraction` 校验 `expectedEventLogId` 拒批跨代新任务（`0` 次新批准）；已提交重试核对卡片身份抛 `APPROVAL_COMMITTED_TARGET_ROTATED`，绝不误返回新 `pending` 卡 |
| **T96** | **手机点击批准丢 ACK 后，分别在对账前（`dispatched_unconfirmed`）、原机重连后（`committed`）与旧快照灾备后（`indeterminate`）以同 ID 重试（`v4.3` Probe E）** | 客户端精准返回 `APPROVAL_RECONCILIATION_PENDING`、`decision_accepted` 与 `APPROVAL_OUTCOME_INDETERMINATE`，Provider 全程恒执行 `1` 次 |
| **T97** | **灾备换代复用全部局部卡片标识后“先同步刷新再重试旧审批 ID”，以及丢 ACK 后在对账前 / 重连后 / 灾备后“先同步重刷时间线再以同 ID 重试”（`v4.4` Probes A & F）** | 首次点击与凭 `commandId` 查询结果分离：跨代同步后重试旧 ID 报 `APPROVAL_COMMITTED_TARGET_ROTATED`（绝不返回新 `pending` 卡）；刷新后重试仍精准还原三种结算确定度 |
| **T98** | **灾备换代后经网关提交 `submittedEventLogId = old / null / new` 的同标识审批，以及离线停止指令在换代后遭遇同名 `runId` 与 `attemptId` 复用（`v4.4` Probes B & C）** | 换代后 `null` 代次抛 `APPROVAL_VIEW_EPOCH_REQUIRED`（`0` 次误批）；`interruptTurn` 事务内核验 `expectedEventLogId` 使同名新任务保持 `running`（`0` 次误停） |
| **T99** | **客户端已注入时钟下，显式传参与省略时间参数分别执行等待 `900,000ms / 900,001ms` 的停止冲刷及开机 `8d` 后新草稿入队冲刷（`v4.4` Probe D）** | 显式与省略参数结果 100% 一致：`900,000ms` 停止 1 次、`900,001ms` 本地过期（`0` 次停止）、开机 `8d` 新草稿正常启动 1 次 |
| **T100** | **离线 `10d` 后手机重启且设备墙钟回拨至入队前 `1s`（有可比网关权威时钟 vs 无可比权威时钟，`v4.4` Probe E）** | 绝不将负差值截断为 `0`：有可比网关时钟时淘汰 `10d` 旧草稿（`0` 次启动）；无可比权威时钟时保留该草稿并暂停同会话依赖它的后序（`0` 次越序启动） |
| **T101** | **首次点击批准分别遇提交后 `30d + 1ms` 墓碑超期、网关离线拒绝及 `LINK_DOWN` 提交+查询双中断，灾备后同一 `convSeq` 出现全新任务不同 ID 审批卡并以原 ID vs 新 ID 操作（`v4.5` Probe A）** | 原 `commandId` 本地绑定永不擦除或改绑，新任务收到 `0` 次误批（仅查看新卡后用新 ID 才批准 1 次）；目标未变时的瞬断重连仍可按原冻结目标恢复 |
| **T102** | **对比 `bootstrapFromAsyncDisasterBackup` 与 `exportSnapshotDb({ rotateEventLogIdTo })` 两条换代路径下的空代次审批，以及换代后传 `submittedEventLogId = null` 停止同名 `runId` 新任务（`v4.5` Probes B & C）** | 单一原子换代入口使两条路径均推进 `log_rotation_count = 1` 并拒批空代次；换代后空代次停止落 `INTERRUPT_VIEW_EPOCH_REQUIRED`（`0` 次误停，新任务保持 `running`） |
| **T103** | **服务端已过 `7d + 1ms` 后手机重启，设备墙钟分别偏差 `0`、慢 `60s`、回拨 `8d`，以及入队快 `60s`（有/无服务端锚点 × 显式/隐式 `gatewayReceivedAtMs`，`v4.5` Probe D & `v4.6` Probe A）** | 显式与省略时间共用同一年龄与不确定性判断：有锚点两路均淘汰（`startTurn = 0`），无锚点且误差跨越截止点时两路均保留该命令并阻断同会话依赖它的后序，其他会话不受影响 |
| **T104** | **在 Host 在线、Host 离线、超过 30d 保留期三态下调用 `queryApprovalCommandResult`，并查询从未注册的 `agentId`（`v4.5` Probe E）** | 纯只读零写副作用（`local_approval_commands` 原绑定不变，`agent_registry` 行数保持 `0`）；Host 离线时仍稳定返回 `{ status: 'committed', card: null }` |
| **T105** | **用户对旧任务卡片产生的首次点击回调延迟到灾备恢复并刷新客户端缓存后才进入 SDK（携带渲染期 `RenderedApprovalTarget` 含 `0ms` 同刻替换 vs 未带令牌迟到回调，`v4.6` Probe C）** | 首次入库前核对渲染期目标与换代因果时间戳：迟到旧点击被 `APPROVAL_RENDERED_TARGET_MISMATCH` 拦截且本地不建错误绑定（新任务批准次数为 `0`），真实新点击正常批准 `1` 次 |
| **T106** | **首次审批提交在抵达网关前断线，复用同一账号本地库重建客户端时保持相同 `deviceId` vs 更换 `deviceId` 后重投与查询（`v4.6` Probe B）** | `local_approval_commands` 冻结 `origin_device_id`：同设备重投摘要一致且查询返回 `decision_accepted`；更换 `deviceId` 时阻止旧 ID 自动重投（`APPROVAL_DEVICE_IDENTITY_CHANGED`，`0` 次误批，零摘要分叉） |
| **T107** | **在线 Host 调用 `rotateEventLogId` 后分别在“无心跳 / 收到心跳 / 重连”三种状态下派发审批，并测试正常提交与提交前断线对账（`v4.6` Probes D & D2）** | 在线换代即时更新南向路由代次且 Host 入口复核，`dispatched_event_log_id` 恒等于实际派发代次；提交前断线在有无心跳下均精确对账为 `expired`（`0` 次执行） |
| **T108** | **审批已提交落账后，在 Host 在线、离线、恢复至无该会话空实例、以及 `getTimelineRange` 抛 `DETAIL_TIMEOUT` 四种故障下调用 `queryApprovalCommandResult`（`v4.6` Probe E）** | 账本身份与摘要核验通过后，详情超时或离线均降级返回 `{ status: 'committed', card: null }`，换代无会话报 `APPROVAL_COMMITTED_TARGET_ROTATED`，绝不遮蔽已提交事实 |
| **T109** | **换代后首次点击审批在同毫秒（`0ms`）、未注入墙钟、调用执行期重取 `nowMs` 三种苛刻条件下分别省略 vs 携带 `renderedTarget`（`v4.7` Probe A 全 7 组）** | 换代后省略令牌一律抛 `APPROVAL_RENDERED_TARGET_REQUIRED`（旧令牌抛 `MISMATCH`），本地零建档、新任务 `0` 次误批；仅刷新后绑定新令牌的真实新点击批准 `1` 次 |
| **T110** | **持久 `turn.submit` 在灾备前首次派发遇传输中断（未落盘 / 已启动无回执 / 已含回执 / 超 8d 过期），断线追入第二条指令后在新代次连续重连两次（`v4.7` Probe B 全 5 组）** | 解耦 `dispatched_event_log_id` 与 `expectedHostEventLogId`：两次重连均正常收敛不卡 `claimed`、`0` 次重复启动；未超期保留提问与待确认气泡，超期分别落 `indeterminate` 与 `expired` |
| **T111** | **跨重启设备墙钟快 `90s`（最大误差 `120s`），在无入队锚点（真剩 `150s`）与有入队锚点（真剩 `30s`）下对比省略 vs 显式传入相同 `gatewayReceivedAtMs`（`v4.7` Probe C）** | 显式与隐式时间评估完全相同的候选证据集合，两路决策 100% 一致（无锚点跨界暂停 `expiredLocally = 0`，有锚点保守淘汰 `expiredLocally = 1`，`startTurn = 0`） |
| **T112** | **同一设备省略 `bootId` 重建客户端（单调读数 `500ms → 600ms`），分别冲刷已过 `7d + 1ms` 的长效草稿与已过 `20min` 的短效停止指令（`v4.7` Probes D & D2）** | 省略 `bootId` 分配唯一临时启动标识，按跨启动处理：`7d + 1ms` 草稿与 `20min` 停止指令均本地淘汰（`expiredLocally = 1`，`0` 次启动、`0` 次误停） |
| **T113** | **离线信箱连续提交 `4,096B / 4,097B / 6,000B / 18,000B` 序列化 `user_message` 及短消息并在原机/灾备机重连两次；以及两条仅在 `>5KiB` 尾部参数不同的待确认任务核对全文（`v4.8` Probe A）** | `<=16KiB` 合法命令预览严格压入 `<=4,096B` 并附 `fullTextBlob(sha256)`，`runs.prompt_text` 全文逐字无损、后续消息零阻塞；客户端经 `inspectRunFullPrompt` 核对尾部差异取消高危项后仅安全项启动 |
| **T114** | **`256` 条灾备待确认任务触发整队恢复，中途崩溃停在第 1 批、插入新在线任务与新待确认任务，随后分别经同 `commandId` 重试与 `recoverAfterProcessLoss` 续排并由手机重新同步（`v4.8` Probe B）** | 全程单笔 `pts_batches <= 24KiB`；未完结前保持 `draining` 调度屏障（`0` 次提前启动）；新待确认任务不继承旧确认；收敛后严格按 `ordinal` 启动队首 `draft-0` 且手机缓存 100% 收敛 |
| **T115** | **用户看到待确认任务 `A` 点击恢复，首次送达前分别发生不变、未确认、已结算同 ID 重试、追加 `B`、取消 `A` 换入灾备前已启动过的 `B`、日志换代及刷新重确认（`v4.8-followup` 7 组）** | 客户端/网关强制 `ExpectedRecoveryScope`（缺省抛 `RESUME_SCOPE_REQUIRED`）：追加/替换/换代均在写事务内无副作用抛 `RESUME_SCOPE_CHANGED`，`B` 绝不二次启动；已结算重试幂等不放行 `B`，刷新重确认正常启动 `B` |
| **T116** | **离线队列含先发的 `first` 与因在途名额已满而尚未认领的 `last(conversation.create)`，首次重连在 `first` 调用处传输中断，随后分别在原日志、断线后入队换代、断线前入队换代三种条件下重连（`v4.8` Probe C）** | `claimMailboxBatch` 只认领就绪且在名额内的指令并仅分配租约，`beginClaimedMailboxEntryDispatch` 逐条发送前 CAS 写首次派发代次：未触达的 `last` 保持 `dispatched_event_log_id = NULL`，灾备换代后正常提交建会话而非误判 `indeterminate` |
| **T117** | **使用缺少 `epoch_rotation_seen` 列的 `v4.7` 客户端 SQLite 库（预置旧游标与未发离线草稿）升级打开 `v4.9` 客户端，执行换代同步与无令牌/带令牌审批点击（`v4.8` Probe D）** | 首读前 `user_version = 409` 事务迁移无损保留离线草稿与审批账本；旧游标保守置 `epoch_rotation_seen = 1`（拦截无令牌裸点，放行 `bindRenderedApprovalTarget` 有效点击），换代同步正常收敛 |
| **T118** | **存在待确认任务 `hold` 时用户获取恢复范围，送达前活跃任务 `r` 因配额失败新增 `awaiting_handoff` 预约，分别以缺省、旧完整范围、仅含 `{ log, ids }` 最小对象（经客户端与低层直调双路径）、伪造摘要与刷新后完整范围提交恢复（`v4.9` Probe A + 举一反三）** | 公共入口要求五字段完整范围（缺字段抛 `RESUME_SCOPE_REQUIRED`），旧范围、低层最小范围与伪造摘要均抛 `RESUME_SCOPE_CHANGED` 保持 `r = awaiting_handoff` 且 `s` 零启动；仅刷新后完整确认释放 `r` 并启动 `s` |
| **T119** | **`128` 条任务在 `10B / 1,800B / 3,000B / 11,000B / 16,384B` 标题下整队恢复、`160` 条任务首批后扩标题至 `11,000B` 经同 ID 重试/进程恢复续排、超 `16KiB` 标题写入及 `11,000B` 标题叠加 `14` 张 `~3.1KiB` 审批卡中断（`v4.9` Probes B & B2 + 举一反三）** | SQLite `SAVEPOINT` 试写与队首提升后最终 JSON UTF-8 字节实测保证每笔恢复与多卡重投影批次严格 `<= 24,576B` 且一次续排收敛；`>16KiB` 标题确定性报 `CONVERSATION_TITLE_TOO_LARGE` |
| **T120** | **`inspectRunFullPrompt` 遭遇仅改末尾单字符（摘要未变）、篡改 `runId / eventLogId / byteLength / digest`、未截断短消息正文篡改，以及 Host 换代后未同步直调 `revalidateTimelineRange`（`v4.9` Probe C + 举一反三）** | 客户端核对目标身份/代次并在本地按正文重算 UTF-8 长度与 SHA-256，全部篡改均报 `PROMPT_DETAIL_TARGET_MISMATCH / PROMPT_BLOB_DIGEST_MISMATCH`；换代未同步读区间报 `STALE_EVENT_LOG_RELOAD_REQUIRED` 防跨代缓存拼接 |
| **T121** | **Client（`410`）、Host（`409`）、Gateway（`409`）三端 SQLite 库分别预置 `PRAGMA user_version = 0 / 409 / 410 / 411` 后由当前版本运行时打开（`v4.9` Probe D & `v5.1` 升级隔离）** | Client 在 `0 / 409 / 410` 正常打开并升至 `410`、在 `411` 报 `CLIENT_SCHEMA_NEWER` 保 `411`；Host/Gateway 在 `0 / 409` 保 `409`、在 `> 409` 报 `HOST_SCHEMA_NEWER / GATEWAY_SCHEMA_NEWER` 不降级 |
| **T122** | **旧代次 `revalidateTimelineRange`（含跨代同序号复用完全相同的 `itemId / interactionId / itemRevision / optionId`）、旧会话分页 `paginateOlderUnifiedChatList` 与 `applyDifference` 响应在客户端完成新一代灾备同步后才迟到返回，以及无本地游标首次越级读区间（`v5.0` Probes C / C2 / C3 + 举一反三）** | `BEGIN IMMEDIATE` 写事务内复核游标与分页空洞元组并结合行级 `synced_event_log_id`：迟到旧响应与未初始化游标读全部报 `STALE_EVENT_LOG_RELOAD_REQUIRED` 原子回滚，界面保持显示新任务 `B` 且 `0` 次跨代误批、已删旧会话零复活 |
| **T123** | **客户端缓存版本 `5`（第 3 条为 `pending` 审批卡），Host 取消任务升至版本 `6` 后客户端仅局部刷新第 1 条（`revalidateTimelineRange(1,1)`），随后分别经历日志裁剪 `TooLongSnapshot` 同代快照与正常 `delta` 同步并尝试绑定第 3 条审批卡（`v5.0` Probe B + 举一反三）** | 局部刷新无条件将范围外版本落后行置 `stale = 1`；后续同代快照与增量均按逐行 `(synced_event_log_id, synced_revision)` 核验而不凭会话级版本抹除陈旧态，第 3 条卡绑定恒被拒绝 |
| **T124** | **单条待确认任务在 `16,000B` 标题叠加 `32B..12,000B` `nativeThreadRef` 与 `1B..3,900B` `runId` 下执行恢复、同 ID 重试及后续完整生命周期（`startTurn → turn_started → turn_finished`，`v5.0` Probes A & A2 + 举一反三）** | Host SQLite 原样保存 `16,000B` 标题与 `12,000B` `nativeThreadRef` 并原样传给 `ProviderAdapter`；线上摘要有界句柄与剩余字节二分裁剪使恢复批次恒 `<= 24,576B`、全周期事务恒 `<= 32,768B`，全部一次收敛 |
| **T125** | **向 Gateway `submitMailboxCommand` 与 Host `createConversation / submitTurn` 注入超出 `MAX_ROUTING_ID_BYTES (512B)` 或 `MAX_RUN_ID_BYTES (3,900B)` 的超大路由标识（举一反三入口门禁）** | 网关与 Host 入口在落库前一致拒绝并返回非重试 `IDENTIFIER_TOO_LARGE`，确保最小不可拆分事件骨骼恒受控 |
| **T126** | **已被旧版（`v5.0` 或早期 `409` 回填版）写入跨代错位卡片 `A` 的客户端 SQLite 库升级打开 `v5.2`（`user_version = 410`），分别测试直接点击/绑定、范围重刷后点击、旧版客户端重开 `410` 库、以及已打开旧句柄跨升级写入无来源行或篡改 `stale = 0`（`v5.1` Probe A 全 8 组 + `UPDATE` 触发器举一反三）** | 升级保留草稿与游标并将旧行置为 `(synced_event_log_id = '', stale = 1)`；未重刷前本地报 `STALE_CACHE_REVALIDATION_REQUIRED`（任务 `B` 收到 `0` 次误批），重刷后正常显批 `B`；旧客户端重开 `410` 库报 `CLIENT_SCHEMA_NEWER`，在途旧句柄 `INSERT / UPDATE` 无来源有效行均被 SQLite 触发器以 `CLIENT_ROW_SOURCE_REQUIRED` 拦截 |
| **T127** | **将 `129B` 长 `runId` 派生的 `attemptId` 前缀（及历史 `v5.1` `att_<32hex>` 前缀）作为另一条短 `runId` 正向/反向交叉离线提交，以及不同 `clientCommandId` 离线重复提交相同 `runId` 后紧跟正常消息 `tail`（`v5.1` Probe D + 举一反三）** | 三段互斥编码（`:att<N>` vs `:raw<N>` vs `at_<64hex>:att<N>~`）零 `execution_key` 冲突，正反向交叉均一次重连全部入库；恶意/异常跨命令重用 `runId` 转为时间线 `DUPLICATE_RUN_ID` 拒绝通知，后续 `tail` 消息正常落盘零阻塞 |
| **T128** | **旧代次含 `compatibility.critical = true` 未知顶层事件的 `getDifference` 响应在客户端已完成新代次灾备同步后迟到返回，对比当前代次真实收到未知关键事件（`v5.1` Probe B）** | 当前代次真实关键事件在写事务内核验通过后锁定 `upgrade_required = 1` 并停驻游标；迟到旧代次关键事件在写锁内先被 `STALE_EVENT_LOG_RELOAD_REQUIRED` 拒绝，新代次 `upgrade_required` 恒为 `false` 且后续同步正常 |
| **T129** | **首次出现的未注册 `agentId` 向网关发起超长 `runId (3,901B)`、超长 `agentId (513B)`、超 `16KiB` 载荷、离线禁用 `interaction.resolve`、离线本地附件及超期 TTL 请求（`v5.1` Probe C + 全入口举一反三）** | 全部异常请求返回对应确定性错误码，且 `agent_registry` 与 `mailbox_commands` 行数全程保持 `0`（零数据库写入残留） |
| **T130** | **客户端在代次 `L1` 因未知 `critical` 安全事件锁定 `upgrade_required = 1` 后，Host 裁剪日志触发同代 `TooLongSnapshot`、或客户端尝试 `revalidateTimelineRange / applyNotifyData / inspectRunFullPrompt / clickApprovalOnClient`；随后 Host 灾备旋转至全新干净代次 `L2`（自建探针 `S1`）** | 同代 `L1` 下快照、区间读、实时推送、全文详情与旧令牌审批点击全部被 `CLIENT_UPGRADE_REQUIRED_CRITICAL_EVENT` 拦截（游标不推进、`0` 次批准派发）；旋转至新代次 `L2` 后自动重置 `upgrade_required = 0` 并恢复正常同步 |
| **T131** | **合法最大 `512B` `agentId / providerInstanceId` 与 `256B / 6,000B` `nativeThreadRef(sessionId)` 下，经 `AcpLifecycleNormalizer` 产出权限请求（及省略 `interactionId` 走 Host 回退）并由客户端同步、绑定令牌与点击批准（自建探针 `S2`）** | `AcpLifecycleNormalizer` 有界单射键与 Host 回退键均严格 `<= 512B`，端到端同步、令牌绑定、网关审批与 `replyPermissionSelected` 100% 成功闭环（零 `IDENTIFIER_TOO_LARGE` 死锁） |
| **T132** | **会话缓存审批卡后被新会话挤出 Top-1 热窗（或未入热窗前先深链局部读取），Host 取消审批卡并裁剪日志后客户端同步 Top-1 再调用 `paginateOlderUnifiedChatList` 分页加载该旧会话（自建探针 `S3`）** | 分页写库自动联动 `local_timeline_items` 将版本落后行置 `stale = 1` 并推导 `local_conversations.timeline_stale = 1`，未重刷前绑定旧审批卡确定性报 `STALE_CACHE_REVALIDATION_REQUIRED` |
| **T133** | **向 Host/Gateway 在线直调 RPC（`handoffRunToProvider`、`reportFromProviderIfRunCurrent`、`markConversationRead`、`updateConversationMeta`、`interruptTurn`、`resumeConversationQueue`、`resolveInteraction`、`retryUnknownRun`、网关详情/恢复范围读取）与客户端 `enqueueOfflineTurnSubmit` 注入 `> 512B` 标识或 `> 16KiB` 载荷（自建探针 `S4`）** | 全入口一致返回 `IDENTIFIER_TOO_LARGE / MAILBOX_COMMAND_TOO_LARGE`，且 `provider_instances`、`local_pending_commands` 与时间线保持零脏写残留 |
| **T134** | **会话 A 的一条指令已派发但 Host 一直不应答（连接仍活跃），用户停止会话 B 中正在运行的任务** | B 的停止不等待 A 的租约或对账，提交后立即派发；A 最终照常对账收敛 |
| **T135** | **`turn.submit(R)` 尚在途时提交 `turn.interrupt(R)`；另测二者同批离线提交、客户端中途更换连接** | 停止始终在 `R` 的提交结清后才派发，`R` 最终为 `interrupted`；不出现“停止找不到任务、任务随后照常启动” |
| **T136** | **同一会话分别按“批准 → 停止”和“停止 → 批准”提交，且前一条的应答被阻塞** | 前者停止可先到，卡片作废；后者批准不得先于停止派发，返回 `MAILBOX_PREDECESSOR_PENDING` 或在停止结清后被拒；停止先提交时批准派发数恒为 `0` |
| **T137** | **`MAILBOX_ORDERED_INFLIGHT_MAX` 个会话的指令全部无应答，再提交停止与审批，并向第 `N+1` 个会话提交任务** | 停止与审批使用专用名额立即派发；新任务保持 `pending` 且可撤回，名额释放后按 `mailbox_seq` 派发 |
| **T138** | **两个网关 Pod 并发受理同一会话的指令，并并发触发认领** | `mailbox_seq` 唯一且单调；同会话至多 1 条 `ordered` 在途；无重复认领 |
| **T139** | **主 Cell 失联但进程仍存活，备 Cell 接管后，旧 Cell 继续尝试写信箱和派发** | 旧 Cell 的写事务因 `mailbox_epoch` 不匹配回滚；Host 拒绝其连接与在途指令；同一任务至多启动 1 次 |
| **T140** | **手机离线提交任务得到“已受理”后立即卸载 App，随后主 Cell 所在可用区故障** | 备 Cell 接管同一信箱，Agent 上线后领到该任务并执行 1 次 |
| **T141** | **同步副本不可用时提交离线任务** | 不返回 `accepted_by_mailbox`，返回可重试错误；不静默降级 |
| **T142** | **地域级有损切换：指令已在旧地域执行、已被另一设备撤回、尚未复制到备地域三种情况，原设备在线并触发补投** | 已执行者凭 Host 回执返回 `committed` 且零重跑；其余两种均进入待确认，用户确认前启动数为 `0`；同一 `clientCommandId` 不产生重复任务 |
| **T143** | **吊销凭据返回成功后立即发生地域级有损切换** | 备地域仍拒绝该凭据；`authority_epoch` 不低于 Host 已见过的最大值 |
| **T144** | **仅提供路由列、把正文替换为不透明字节后运行 `mailboxPredecessors` 与信箱状态机** | 定序、过期、撤回与切换结果和明文时完全一致，证明信箱正文静态加密后（§6.5），这些操作都无需解密 |
| **T145** | **直连网关并自报他人的 `accountId` / `agentId`，或使用未登记的密钥** | 握手前不分配连接代次、不登记路由、不写库；以 `4403` 关闭 |
| **T146** | **截获一次合法 `proof` 后，在另一条连接、另一个 `pool` 或另一个 `aud` 下使用** | 全部拒绝 |
| **T147** | **Host 系统时钟快或慢 24 小时；Data 连接落到与 Control 不同的 Pod** | 握手均成功，结果不依赖 Host 时钟或 Pod 间共享状态 |
| **T148** | **已登录用户向不存在的 `agentId` 提交指令，或申请其租约** | 返回 `AGENT_NOT_FOUND`，`agent_registry` 零新增行 |
| **T149** | **攻击者抢先用自己的账号批准他人电脑上的 `userCode`** | 电脑端显示攻击者的账号；用户不确认，或与 `--expect-account` 不符时，不激活凭证，该电脑收到 `0` 条指令 |
| **T150** | **配对确认、启动授权兑换与轮换分别在网关提交后丢失应答，随后重试或重启** | 结果与首次相同，至多一把有效密钥，Host 不会失去接入能力 |
| **T151** | **本机有数据库但无密钥时重新配对；数据库属于其他账号时配对** | 前者恢复原 `agentId` 并轮换 `eventLogId`，未完成任务待确认；后者返回 `AGENT_OWNED_BY_OTHER_ACCOUNT` |
| **T152** | **从同一磁盘快照启动两个云端实例，只有一个拿到最新 `launchGrant`；另测两者持同一授权** | 只有一个能接入；另一个被拒绝，启动任务数为 `0` |
| **T153** | **做过挂起准备的 Host 从内存快照恢复，恢复前编排方已签发新启动授权** | 恢复后的进程没有可用密钥与租约，兑换新授权后才能认领副作用 |
| **T154** | **旧云端实例与网关断开但仍在运行，编排方以 `previousInstance = 'unknown'` 启动新实例** | 旧实例最迟 `90s` 停止认领副作用，新实例在此之后才能兑换；即使失效广播丢失、`SOUTH_PING` 延迟到达，两者认领窗口也不重叠 |
| **T155** | **两台机器持同一密钥先后接入，旧进程分别处于存活与已退出两种状态** | 存活时新连接收到 `AGENT_ALREADY_RUNNING` 且旧连接不受影响；已退出时新连接接管且 `authority_epoch` 递增 |
| **T156** | **解绑 Agent 或更换密钥时，Cell 内失效广播丢失** | 持旧凭证的连接最迟 `30s` 断开；Host 收到 `4403` 后不再重连，本地数据保留 |
| **T157** | **控制面数据库不可用时 Host 重连** | 以可重试错误关闭，Host 退避重试，不清除密钥、不要求重新配对 |
| **T158** | **缺少 `agent.manage` 的用户令牌批准配对；用户令牌调用启动接口；编排方令牌操作 `local_hosted` Agent；Host 凭证换取 `wsTicket`** | 全部拒绝，且无状态变化 |
| **T159** | **响应体远大于全部缓冲，调用方读到一半停下** | Agent 上的服务随之停止产出，网关占用不超过单流额度；恢复读取后逐字节完整 |
| **T160** | **SSE 服务先发响应头，隔一段时间才发第一条事件** | 调用方立即收到响应头，每条事件到达即转出 |
| **T161** | **上传远大于额度的请求体，服务边读边处理** | 全程流式送达，不再有 `2 MiB` 上限 |
| **T162** | **调用方在下载中途断开** | Agent 上的请求随即中止，流与配额归还，隧道继续服务其他流 |
| **T163** | **响应头送出前 / 送出后隧道断开** | 分别返回 `OUTCOME_UNKNOWN` 与切断响应，均不重放 |
| **T164** | **一条流完全不读，其他流同时传输** | 其他流全部完成；停滞满 `120s` 仅该流被重置 |
| **T165** | **经隧道升级 WebSocket，双向收发后关闭** | 消息完整，任一端关闭后另一端随即关闭 |
| **T166** | **Agent 上的服务返回 `Set-Cookie`；调用方携带 `Authorization` 与 `Cookie`** | 均不越过网关 |
| **T167** | **Host 主动拨出的 Data 连接长期闲置** | 由网关关闭，不计入退避；关闭前到达的请求不受影响 |
| **T168** | **两端 `streamProtocol` 不一致** | 开流返回 `ENDPOINT_PROTOCOL_MISMATCH`，实时输出照常 |
| **T169** | **灾备恢复后，提交与停止才先后送达，停止所带画面为旧代次或空** | 提交执行、停止生效；没有依据的停止照旧拒绝 |
| **T170** | **Agent 在两个网关副本间迁移，或在一个副本上被吊销而连接在另一个副本上** | 旧副本从提交那一刻起不再认领或结算；其他 Agent 不受影响 |
| **T171** | **新版本网关迁移控制库时，旧副本仍持有连接与在途指令** | 旧副本写入一律 `GATEWAY_SUPERSEDED`，`/healthz` 转 `503` 并断开连接；在途指令由新副本对账，不重复执行 |
| **T172** | **有任务在执行时请求排空，期间又收到新任务；旧进程未退出就启动新进程** | 新任务只入队；执行中的任务结束后才报告排空；第二个进程以 `HOST_DATA_IN_USE` 退出；接替的进程启动排队任务 |
| **T173** | **宿主机或客户端的协议版本低于上一版本，或高于网关** | 分别为不可重试的 `PROTOCOL_VERSION_TOO_OLD` 与可重试的 `PROTOCOL_VERSION_TOO_NEW` |
| **T174** | **客户端因未知关键事件锁定后，升级到认识该事件的版本** | 重新打开即解锁并从原游标续读；仍不认识则保持锁定 |
| **T175** | **接力预约满 30 分钟无人处理，宿主机一直在线** | 自动放弃预约，后面排队的任务随即启动 |
| **T176** | **大脑休眠时收到指令，绑定的机器在线** | 大脑启动并执行一次；期间编排方重启也不漏 |
| **T177** | **绑定的机器离线时提交任务，之后机器上线** | 上线前任务留在信箱、可撤回，大脑不启动；上线后自动开始 |
| **T178** | **休眠过程中到达新指令（仍在信箱，或已进本地队列）** | 停止后立即再次启动，指令不滞留、不重复 |
| **T179** | **宿主机先报告空闲，随后收下新指令** | 指令记为已提交时 `host_busy` 已经为 1，不会被较早的空闲报告覆盖 |
| **T180** | **任务执行中 vmia 节点断电** | 在别处以 `unknown` 启动，`90s` 后接入；在途任务按 §5.3 对账，已告知外界的状态不倒退 |
| **T181** | **失联的旧大脑仍在运行，新大脑已接入** | 旧大脑被网关、机器与 cloudfs 分别拒绝；机器先结束旧执行进程，再接受新连接 |
| **T182** | **停止大脑时对象存储不可用** | 进程退出前不上报 `exited`；超时强制结束后再上报 |
| **T183** | **节点守护进程或编排方在启动各步骤之间重启；或同时为同一 Agent 建立两次启动** | 接管原有实例，至多一条未结束的启动；授权丢失时以同一 `launchId` 换发 |
| **T184** | **多个大脑同时在一台机器上执行命令，其中一个断开或被解绑** | 其余不受影响；各自的输出不串 |
| **T185** | **把已被占用的工作目录绑定给另一台 Agent** | 默认拒绝；用户明确选择共用后允许 |
| **T186** | **命令执行中短暂断线，或在直连与中转之间切换** | 命令只执行一次，输出完整 |
| **T187** | **机器连不上时引擎调用工具** | 明确失败，命令不在大脑里执行 |
| **T188** | **票据过期、机器不符、账号不符、绑定已删除或签名错误** | 直连与中转都由机器拒绝；中转者改写票据无效 |
| **T189** | **解绑 Agent 与机器时连接正在使用** | 机器在线时立即切断并结束进程；连不上网关时直连最长 1 小时后断开 |
| **T190** | **大脑消失满 10 分钟** | 机器结束它的执行进程，不影响其他大脑 |
| **T191** | **大脑与机器的 Codex 版本不同** | 返回 `MACHINE_PROTOCOL_MISMATCH`，不尝试兼容 |
| **T192** | **大脑访问节点回环、内网或云厂商元数据地址** | 全部被拒绝 |
| **T193** | **云端 Agent 被解绑** | 大脑与机器上的执行进程都结束，不再启动；大脑数据保留 7 天，机器上的文件不动 |
| **T194** | **解绑满 7 天** | 该 Agent 的会话被永久结束，对象存储里它的对象全部删除；其他 Agent（包括名字以它开头的）不受影响 |
| **T195** | **凭证作废但用户没有解绑；没满期限；不是本编排方创建的；删除途中存储出错** | 前三种都不删；出错后下次重试，直到删完 |

| **T196** | **节点断网，消息正在发往上面的大脑，新大脑在别的节点上启动** | 消息留在信箱，由新大脑执行，不丢也不重复。连接因任何原因结束时，在途指令都按结果未知处理 |
| **T197** | **手机断线期间，第一次使用的 Agent 做完任务并休眠** | 手机每次连上都重新同步它用过的全部 Agent，必要时唤醒大脑，最终看到结果 |

### 12.2 `Effect v4` 真多进程 + `Starlink-Forward` 故障注入与异步对抗实测矩阵（`@starlink/workspace` 实测全绿）

除 `T01–T133` 领域内核协议一致性套件外，`@starlink/workspace`（7 个包：`gateway-contracts`、`effect-acp`、`tunnel-forward`、`agent-gateway`、`agent-host-runtime`、`gateway-client-runtime`、`gateway-testkit`）已通过以下三套真异步、真多进程、真 `t3code effect-acp` 与 `Starlink-Forward` 故障注入验收：

#### A. `S0-1..S0-4` 真三进程 + `t3code effect-acp` + `kill -9` 纵向闭环套件（`test/stage0-e2e.test.ts`，`4/4 PASS`）
| 编号 | 实测验收内容 | 结果 |
| --- | --- | --- |
| **S0-1** | 架构边界静态门禁：`@starlink/gateway-contracts` 零 `effect` 与零 `ws` 运行时依赖 | ✅ PASS |
| **S0-2** | 独立网关进程 + 独立 Host 进程 + 原封未改的 `t3code` 官方 `acp-mock-peer.ts`（`AcpAgent.layerStdio` ACP v2）端到端会话与回合闭环 | ✅ PASS |
| **S0-3** | 真三进程完整纵向钢线：一次性 `wsTicket` 防重放 → 离线 `Durable Mailbox` 多端可见与撤回防复活 → Host 上线领单 → `effect-acp` 工具审批落盘真实文件 → `512KiB` `Data WSS` 洪峰下 `Control WSS` RPC `<250ms` 零队头阻塞 → 审批中途 `kill -9 (SIGKILL)` 强杀进程 → 重启 `recoverAfterProcessLoss` + ACP `session/resume` 跨端 100% 一致收敛 | ✅ PASS |
| **S0-4** | `Effect TestClock` 驱动客户端 `150ms` 亮屏僵尸连接竞速替换（`< 30ms` 跑完虚拟时间）+ `t3code` `acp_elicitation.ndjson` `makeInMemoryStdio` 内存回放 | ✅ PASS |

#### B. `VF1–VF10` `Starlink-Forward` 上线前故障注入与实时反向代理套件（`test/tunnel-forward.test.ts`，`10/10 PASS`）
| 编号 | `Starlink-Forward` 故障注入 / 实时 E2E 场景 | 必达通过结果 |
| --- | --- | --- |
| **VF1** | `100` 个并发冷 `Attach` 请求（`40` 个中途超时取消、`60` 个等待完成）及全取消与空闲回收（`TestClock`） | 单飞合并为 **`1` 次** `Forward` 拨号，`60` 个未取消请求全部成功；全取消 `0` 残留空连接；流归零后 `60s ± 20%` 自动关闭且 `failures === 0` |
| **VF2** | `50,000` 台断连机器 `N/R` 重连风暴（`R = 1,000/s`）、`<60s` 闪断重置陷阱与 `429/503` 令牌桶 | `50s` 窗口内每秒桶峰值 `<= 1,150/s`（零 `t=0` 同步尖峰）；仅 `>=60s + >=2 Pongs` 清零退避；噪声租户 `429` 不影响安静租户 |
| **VF3** | 单慢速终端消费者（`0` 额度卡满 `64KiB`，停滞时限设为 `5s`）与健康交互流同跑 | 健康流按 `16KiB` 切片零阻塞持续排空；停滞期满仅慢流收到 `SLOW_CONSUMER` 重置并全额释放配额 |
| **VF4** | 任务进行中 `Forward` 物理隧道突然断开（未获 `OPEN_OK` vs 已传输 `16KiB`） | 代理层**自动重放次数 `= 0`**，分别显式返回 `OUTCOME_UNKNOWN` 与 `STREAM_INTERRUPTED` 并释放全部 Pod 配额 |
| **VF5** | 网关进程 `SIGKILL` 崩溃未注销路由，同 `gatewayId` 重启获得新 `bootId` | 旧 `(gatewayId, oldBootId)` 进程租约失效，`resolveRoute` 立即拒绝陈旧四元组路由，零黑洞误投 |
| **VF6** | `1,000` 次心跳写压测 + Redis 主从故障切换导致路由从 `B` 回滚到仍存活的旧连接 `A`（`A -> B -> A`） | `1,000` 次心跳 **`0` 次 Redis 写**；`WorkerActiveConnectionFence` 拒收 `A` 上 `100%` 新 `OPEN(STALE_ROUTE)` 并自动修复目录回 `B` |
| **VF7** | NAT 静默丢包形成 TCP 半开连接（夹杂错误 nonce 伪造 `Pong`） | 错误 nonce 被拒；`20s ± 10%` 双向探测连续 `2` 次丢 `Pong`（`~40s`）判定 `dead_half_open` 主动断连 |
| **VF8** | K8s 滚动升级 `105s` `PodDrainStateMachine`（`preStop` + `SIGTERM` 双触发、新流请求、`45s` 短流与 `>75s` 长流） | 双触发严格幂等不重置截止时间；`0s` 摘除 `readiness` 并 `100%` 拒新升级/新 `OPEN`；`45s` 流正常完结，`75s` 残余流发 `DRAIN_DEADLINE` |
| **VF9** | 跨租户 `OPEN`、客户端指定内网 Pod IP，以及审计日志扫描 | 全数以精确错误码拦截；`sanitizedAuditLogs` 记录完整允许/拒绝元数据且含 **`0` 处** 密钥、票据、命令、终端或文件载荷 |
| **VF10** | **真实 HTTP + WebSocket 全链路 E2E**：`1+0` 稳态 → 越权/SSRF 前置拦截 → `20` 并发 `40KiB` POST `/a/{id}/api/echo` → `text/html` 拦截 → 空闲自动关 `Data WSS` → `Control WSS` 半开黑洞下 `SOUTH_PUB_ACK` 系统 Push 自愈 | 闲置 `0` `Data WSS`；被拒请求 `0` 次唤醒；`20` 并发冷请求仅触发 **`1` 次** `Data WSS` 握手并全返 `200`；HTML 返 `406`；空闲自动关回 `0`；半开黑洞探测重连后 `publishedPts` 与高优审批 Push `100%` 补齐收敛 |

#### C. `B1–B32` 四轮分布式、多租户安全与 ACP 沙箱对抗探针（`test/stage0-adversarial-probes.mjs --check`，`32/32 OK`）
覆盖多会话 ACP `sessionId` 并发隔离（`B1, B6`）、`150ms` 竞速重连与同 `deviceId` 多标签页实时推送不误删（`B2, B7, B19`）、跨租户南向 `SOUTH_HELLO / SOUTH_COMMITTED_BATCH / SOUTH_PUSH_SIGNALS / DATA_OUTPUT_CHUNK` 伪造强断（`B3, B8, B17`）、在线租约超期 Host 封口对账与离线排空锁超时释放（`B9, B21`）、实时吊销强断双通道与在途流（`B10`）、客户端预提交拒绝墓碑与跨代重验及并发 `syncAgent` 串行化（`B11, B12, B20, B27, B28`）、ACP 子进程崩溃自拉起 / `initialize` 挂死超时收割 / `Early Stop` 强杀连带清理 / 失效 `sessionId` 自动重建 / `v2 idle` 配额接力 / `fs.realpathSync` 路径穿越沙箱（`B5, B13, B14, B22, B23, B25, B26`）、空库唯一 `eventLogId` 防擦盘失明（`B16`）、Host 断网自动退避重连与 `SOUTH_WELCOME` 门控 `push_outbox` 不丢通知（`B18, B32`）、`wsTicket` 128-bit CSPRNG 熵与 `16KiB / 128KiB / 256KiB` 防爆帧（`B15, B24, B31`）、离线空洞跳过分页与客户端流缓冲 UTF-8 尾部环 + 已完结 LRU 回收（`B29, B30`）。

### 12.3 JS / TypeScript + `Effect v4` 网关工程边界与收敛研发优先级
- **为什么网关控制面用 `TypeScript + Effect v4` 而 `Forward` 热路径用同步 `Uint8Array`**：
  1. 网关最容易出 P0 事故的是复杂有状态协调（`Durable Mailbox` 两阶段租约结算、在线超期封口对账、`105s` 四阶段摘流、单飞拨号取消竞争、半开连接探测），用 `Effect v4` + `TestClock` 能把 `60s / 105s / 8d` 的分布式竞态在毫秒级单测里 `100%` 确定性穷举证明；
  2. 而 `Forward` 字节流转发不改业务状态，在 `packages/tunnel-forward` 中严格遵守 **“每条流生命周期用 `Effect`，每个 `16KiB` 数据块走零 Fiber 分配的同步 `Uint8Array` 切片与加权轮转”**，单核即可跑满数 Gbps 网络吞吐且无 Fiber/Promise GC 压力；同时因 `Control` 与无状态 `Forward` 协议在 Wire 层彻底解耦，未来若单集群突破千万级长连接，可独立将纯无状态 `Forward` 转发池替换为 Rust/Go 二进制而无需修改任何客户端、Host 或领域协议。
- **收敛分期实施路线（可立即迁入主仓进入 Stage-1 生产工程落地）**：
  - **P0（已具备完整可执行参考实现，直接迁入正式包接 MySQL/PG + Redis + `uWebSockets.js`）**：`gateway-contracts` + `tunnel-forward`（`1+0` 按需单飞、`N/R` 退避、四级流控、四元组目录、`SOUTH_PUB_ACK`、`105s` 摘流、`ByomSecurityGate`）+ `agent-host-runtime`（14 表 SQLite WAL `EventSink` + `T3EffectAcpProvider` 通用标准 ACP v1/v2 引擎适配）+ `gateway-client-runtime`（Schema `410` `RowStore` + `150ms` 竞速重连）+ `gateway-testkit`（`S0-1..S0-4` + `VF1–VF10` + `B1–B32`）；
    - **P0 增补（v6.1）**：先落地 §6.2 的会话定序与停止/审批快车道（`T134–T138`、`T144`），并让客户端、网关共用同一个 `mailboxPredecessors`；信箱正文静态加密与解密权限收敛（§6.5）；
    - **P0 增补（v6.2）**：落地 §6.6。先做密钥握手与本机配对（`T145–T151`、`T155–T158`），再做云端启动授权（`T152–T154`）。在此之前，网关的南向端口不得暴露到公网；
    - **P0 增补（v6.4）**：按 §6.7 第 9 点的顺序落地云端编排（`T176–T195`）；
  - **P1（多集群 K8s 与真机弱网验收）**：先落地 §6.4 的信箱归属与切换（`T139–T143`），再开放多集群部署；国内/国际 K8s `Home Cell + Edge` 部署、`tc/netem` 真实丢包限速压测、APNs/FCM 真机锁屏审批推送闭环；
  - **P2（带宽与体验进阶）**：Wire `IdTable` 压缩开启、iOS `ActivityKit` 灵动岛聚合、`Stable Launcher` 自升级独立守护；
  - **P3（远期商业化扩展）**：跨实例共享块存储条件写自动迁移、`Cloud Read-Only Replica` 只读历史漫游副本。
