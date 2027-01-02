# 设计决定与理由

只记已经定下的事和为什么。细节与精确规则在[设计规范](agent-messaging-gateway-unified-spec-v6.0.md)，还没定的在 [ROADMAP](../ROADMAP.md)。

标“所有者”的由项目所有者亲自决定，要改先问；标“实现”的是实现过程中定的，所有者知情而没有反对，有更好的理由可以改。

## 产品

| 决定 | 谁定 | 理由 |
| --- | --- | --- |
| 做“个人云端 Agent 与设备托管”，不做编码 Agent 聚合 | 所有者 | 核心是让自己的 Agent 随时可用、随时能管，不是比较或切换引擎 |
| 不做引擎切换 | 所有者 | 由上一条推出 |
| 云端编排自研，相当于给 vmia 写控制面 | 所有者 | 运行环境用自己的 vmia，不再比较第三方平台 |
| 不做端到端加密 | 所有者 | 配对、换机、恢复和密钥轮换的代价太大。代价是网关能读到内容，必须如实说明（§6.5） |
| 云端大脑首版只支持 Codex | 所有者 | 各引擎对“在别处执行命令”的支持不同，只有 Codex 有现成的 `exec-server` |

## 架构

**以 Agent 本地的 SQLite 为准，网关不存聊天历史。** 网关只暂存还没送达的指令。两边都存历史就会有两份真相。（原始设计）

**vmia 只放大脑，机器是手脚。**（所有者）大脑是会话、决策和引擎；机器是执行命令、读写文件的地方，可以是用户的电脑，也可以是云端机器。两者多对多：一台机器可以接多个大脑，能直连就直连，否则经网关中转。最初的设计把执行环境也放进 vmia，那是误解，已推翻，不要改回去。

**休眠就是停机。**（实现）唤醒就是在任意节点上重新启动，不用内存快照。这样换节点、升级、故障恢复都是同一条路径。

**传状态，不传事件。**（实现）编排各方只交换“现在怎样、应当怎样”，丢了、重了、重启了都能重新对齐。“大脑是否需要运行”由网关现场推导，不另外存一份。

**执行协议直接用 Codex 的 `exec-server`。**（实现）自己设计就要为每个引擎改写工具。ACP 自带的 `fs/*`、`terminal/*` 已被 ACP v2 提议删除，不用。

**机器自己验票。**（实现）直连与中转用同一种票据、同一段准入代码，中转者不能替大脑作主。

**不同账号的大脑可以共用一个节点。**（实现）前提是大脑里只运行我们打包的程序，不执行模型生成的命令。vmia 不是安全沙箱；一旦允许大脑运行用户的 MCP 程序之类，就必须改成一个节点一个账号。

## 指令与执行

**结果不明就记 `unknown`，绝不自动重跑。** 重跑可能把有副作用的命令执行两遍。这是整个系统最重要的一条，许多看似多余的规则都来自它。

**按会话排队，停止与审批有专用名额。**（实现）否则一个卡住的会话会挡住另一个会话的停止。

**只有从没发出过的指令能撤回。**（所有者）发出过、结果未知的只能停止。不为此改网关协议，也不给用户做不到的承诺。

**审批必须联网，不排队。** 审批针对用户当时看到的那一张卡，晚到的批准可能批错东西。

**断网时点的“停止”在 App 重启后仍有效，但仍受 15 分钟有效期约束。**（所有者）重启不再令未发出的停止作废，防止原任务联网后照常执行；仍按墙钟/服务端时间证据核验 15 分钟上限，超时或无法自证未超时则停止或交网关裁决。

**不做引擎切换，并已删除 `handoff` 协议、模型与表列。**（所有者）配额耗尽（`usage_limit` / `auth_required`）时任务直接以 `failed` 结束，不占槽、不阻塞后续排队任务；Host SQLite 通过 `411 → 412` 事务迁移安全移除遗留列，控制协议升至版本 3 并继续兼容版本 2。

## 身份

**每台 Agent 一对密钥，网关只存公钥，签名握手。**（所有者认可设计）没有关闭鉴权的开关。云端大脑每次启动都换新密钥，旧的立即失效，所以从快照克隆出来的实例接不进来。

**无法确认旧大脑已停止时，新的多等 90 秒。**（同上）宁可慢，不让同一任务跑两遍。

**账号与令牌由外部系统负责。**（实现）网关只验证 JWT。四种权限的名称和 JWT 格式是实现时定的，规范没有写。

## 数据删除

**只有用户亲自解绑满 7 天才删。**（实现）凭证会因升级或运维作废，所以 `revoked` 不能当依据，另记 `unbound_at_ms`。先永久结束会话，再删对象。删除不可恢复，改这里之前先改 `specs/deletion.qnt`。

## 工程

**用约束换简单。**（所有者）需要复杂机制才能支持的场景，改用约束排除，但约束要写进规范并由代码强制。例如：先升级网关再升级其他；网关只支持当前与上一个协议版本；只能运行一个编排方。

**Quint 写规则，Lean 证明规则，重放检查代码。**（所有者选定工具）选 Quint 而不是 P：能直接对接 TypeScript，也能转成 Lean。

**全部外部依赖可替换。**（所有者）时间、随机数、网络、子进程只从 `@starlink/platform` 取得，所以生产代码能原样跑在全 mock 世界里。

**客户端 App 采用原生实现、不接 Expo，核心面向 QuickJS 嵌入。**（所有者）`@starlink/gateway-contracts` 与 `@starlink/gateway-client-runtime/core` 零 `node:*`、`ws`、`Buffer` 与 `TextEncoder` 依赖，所有宿主能力通过 Effect `Context.Service`（`ClientSqlite`、`ClientHttp`、`ClientWebSocket`、`ClientRandomId`）注入，由 `test/architecture.test.ts` 锁死，并在真实 QuickJS WASM 引擎（`quickjs-emscripten`）里跑通完整 E2E（`test/quickjs-client-e2e.test.ts`）；仓库内目前只维护 Node.js 适配层（`node.ts`）。

**工程防御全部锁进类型系统、运行期 Schema、Effect v4 深度原语、14/14 形式化精化门禁、单机 7 进程真集群混沌演练与红队回归。**（实现）包括：① 单调时钟（`MonotonicMs`）与墙钟（`WallClockMs`）类型级隔离，编译期拦截超时/租约/判活混用墙钟；② 所有 WS/隧道/HTTP 网络边界统一走 `effect/Schema` 严格解码（含大小、嵌套深度与原型污染拦截）、`effect/Arbitrary` 往返/半合法变异 Fuzz，并由 `test/architecture.test.ts` 禁止裸 `JSON.parse`；③ 12 个核心并发状态机统一收口为 Effect `ManagedRuntime` + `Scope` + `acquireRelease` + `FiberHandle`/`FiberSet` + `Deferred` + 单写者 `Queue`，配套 `Schema.TaggedError` 分层领域错误（`Effect.catchTag`）、`effect/Schedule` 退避/轮询、`PubSub`/`SubscriptionRef`/`Stream` 响应式扇出、`effect/Metric` + `Effect.withSpan`（各服务暴露 `GET /metrics`），并配有任意挂起点 `Fiber.interrupt` 零泄漏审计（`test/effect-interruption-leak.test.ts`）；④ 实时输出全链路经 `BoundedOutputRelay` 实施高水位反压与尾部合并；⑤ **全部 14 份协议模型（14/14）**达到任意规模 Lean 证明 + TLC 弱公平活性检查（含多 Cell `cells.qnt`、身份配对/轮换 `identity.qnt` 与跨层端到端组合 `e2e_composition.qnt`）+ 100% 动作覆盖率重放断言（含 `test/model/e2e-network-refinement.test.ts` 直跑真实 HTTP/WSS + SQLite WAL 网络栈与 `test/model/deletion.test.ts`）+ 含真实 TS 代码变异的防空壳门禁；⑥ 控制库 417 版将 `ws_tickets` 与 `machine_presence.direct_url` 共享落盘并统一配置 `PRAGMA busy_timeout = 5000`，支持无状态 L7 多 Pod 轮询与跨 Pod TLS 直连；`mailbox_commands.command_json` 支持 §6.5 KMS 兼容 AES-256-GCM 信封加密与 AAD 绑定，网关摘流满 75 秒自动强制切断；⑦ 单机准生产级 7 进程真集群（`test/support/singleMachineCluster.ts`）配合字节级 `TcpChaosProxy`（`RST`/黑洞/1 字节拆包/32 kbps 限速/切断拒连）与双 `quickjs-emscripten` WASM 客户端跑通 4 大 Chaos GameDay 与 Linux `/proc/<pid>/fd`、`VmRSS` 零泄漏 Soak 审计（`test/single-machine-chaos-gameday-e2e.test.ts`）；⑧ 安全红队防御固化为回归测试（反向隧道路径规范化/响应头上限/SVG·XML 主域 XSS/Hop-by-hop 剥离、机器直连 `directUrl` SSRF 与 302 零跟随、ACP `lstatSync` 悬空软链 + `O_NOFOLLOW` TOCTOU 沙箱、JWKS 有界拉取 + 未认证慢握手上限 + 配对表上限 + 多租户隔离）。

**全服务端 HTTP/WS/root 边界按最严默认收口，并以架构测试防回退。**（所有者拍板）① 全服务 URL 解析与有界读体统一走 `@starlink/platform/httpSecurity`（`parseRequestUrl` + `readBoundedBody` 10s 超时 + `formatRawHttpResponseHead` CRLF 校验），架构测试禁止裸 `new URL(req.url)`、裸拼 `"HTTP/1.1 "` 响应头与 `NorthboundRpcEnvelopeSchema` 中的 `Schema.Unknown` 后门；② `GET /metrics` 默认仅接受本机直连回环且拒绝任何代理转发头（开启 `--trust-forwarded-for` 时未配 `--metrics-token` 一律返回 `403`），Span 默认脱敏不输出 `accountId`/`agentId`；③ 机器直连默认封禁全部私网/保留段并在拨号阶段经 `makeSafeDirectLookup` 逐 IP 二次校验阻断 DNS 重绑定；④ `vmia-node` 强制校验 `LAUNCH_ID`、禁止配置换行/控制字符、按白名单过滤 `engineEnv` 并以 `0400` 归属文件在 `setpriv` 降权后才加载，避免 root `/bin/sh` 继承与 `/proc/*/cmdline` 泄露；⑤ 网关北向按连接绑定 `Scope`/`FiberSet`/`Semaphore(32)`（断线即中断在途 RPC）、消除跨租户离线 Agent 侧信道、全量收口单账号 WS/票据/配额/轮换上限与 `SOUTH_CREDENTIAL_ROTATE` 单次 nonce 刷新。

**Effect v4.2.3 全力贯通，并以编译器级 TypeScript AST 静态分析永久禁回退。**（所有者拍板）① 三大核心 HTTP 服务（网关全量 REST 路由含 `/v1/ws-tickets` 与 `agentHttpApi.ts` 14 条路由、编排方、`cloudfs-metadata`）全部迁至 `@starlink/platform/effectHttp`（`effect/http` `HttpRouter` + `NodeHttpServer.makeHandler` + `Effect.catchTags` 穷举错误映射 + 客户端断连自动中断 + `closeAllConnections` 停机），网关原始拦截仅保留 `/a/*` 流式反向隧道；② 全链路启用高阶并发与安全原语：`effect/Redacted`（`@starlink/platform/secrets`，`Tracer` 自动脱敏 + `Scope` 退出擦除）、`effect/Config` + 结构化 `Logger`（`@starlink/platform/config`）、`effect/Cache`（JWKS 有界单飞缓存，独立 `timeoutOption` + `redirect: "error"` + 平台 `Clock`）、`effect/PartitionedSemaphore`（网关多租户公平 RPC 调度）、`effect/FiberMap`（按 Agent/Launch 共享键托管纤程，`stop` 自动中断在途 `start` 并透传 `AbortSignal`）、`effect/TxRef`/`TxHashMap`（STM 跨表原子事务与网关北向单账号原子准入）、`Effect.retry`/`Effect.repeat`（声明式退避与轮询）、`effect/Stream`（拉模型输出反压）；③ 密钥与身份文件（信箱密钥环、机器票据私钥、编排方私钥、直连 TLS 私钥、机器身份文件）统一强制 `0600` 权限校验与 `O_EXCL` 原子写；全仓外联 HTTP 客户端统一经 `readBoundedFetchText`/`readBoundedFetchJson` 强制响应字节上限与原型污染过滤；机器票据与 `BrainSessions` 双重校验 `authorityEpoch` 杜绝 `NaN` 击穿代次围栏；`vmia-node` 强制启动超时与失败立即擦除 tmpfs 凭据；`cloudfs-metadata` 拒绝已结束会话的 `version=0` 读取；网关摘流统一 503 拒绝 `/northbound`、`/m/*`、`/a/*` 与 `/southbound/*`（不提前消耗一次性 `wsTicket`）；④ `scripts/effect-ast-lint.ts`（`npm run lint:effect`、CI 独立门禁及 `test/architecture.test.ts`）基于 `typescript` 编译器 AST 覆盖 **15 类规则**（含解构/别名/方括号/`globalThis.Promise` 绕过封堵、`JSON.stringify` 凭据外泄、`Schema.Unknown`/`Any`/`Object` API 后门、生产外联 `fetch` 强制 `redirect: "error"` 与有界读体、禁止模块顶层永不释放的 `ManagedRuntime.make`、OS 边界外系统定时器禁令与 `as any`/`@ts-ignore`/`@ts-expect-error` 类型逃逸禁令），并将全仓棘轮基线收紧至 `newPromise=19`、`effectRun=11`、`async=130`、`httpCreateServer=7`。

**QUIC 以后再说，WebSocket 一直保留。** Node.js 的 QUIC 还不稳定，而且有些网络封 UDP。传输接口已经抽好。
