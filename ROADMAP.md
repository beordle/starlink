# 路线图

更新于 2027-01-02，对应 `main` 最新 Effect v4 全力架构升级与 TypeScript AST 静态门禁（PR 55）。做完一项就改这里；为什么这样设计写在 [docs/decisions.md](docs/decisions.md)，不写在这里。

## 现在到哪了

协议、网关、宿主机、机器端、云端编排的代码都已写完并合并，在全 mock 世界与**单机准生产级 7 进程真集群 + 双 QuickJS WASM + 字节级 TCP 混沌代理 + Linux `/proc` Soak 审计**里均已跑通整条链路，已完成全仓 10 大类安全审计漏洞最严默认收口，并将三大对外 HTTP 服务（网关、编排方、`cloudfs-metadata`）与核心并发/凭据/配置/重试/缓存/流反压链路全面升级为 Effect v4.2.3 全力形态（`effect/http`、`Redacted`、`Config`、`Logger`、`Cache`、`PartitionedSemaphore`、`FiberMap`、`TxRef`/`TxHashMap`、`Effect.retry`/`repeat`、`Stream`、`Effect.catchTags`），以编译器级 TypeScript AST 静态分析门禁（`npm run lint:effect` + CI + `test/architecture.test.ts`）永久禁止回退引入反模式。**从没有部署到真实远程基础设施过**：真实公网服务器、云对象存储、模型账号和手机原生 App 都没有接过。

| 部分 | 状态 | 验证到什么程度 |
| --- | --- | --- |
| 信箱、会话排队、停止、审批、崩溃恢复、升级、唤醒、跨层端到端组合 | 已实现 | **全部 14 份模型（14/14）**均已完成任意规模 Lean/Veil 证明与 TLC 弱公平活性检查（含跨层端到端组合 `specs/e2e_composition.qnt`）；模型序列在真实代码上重放（含 `e2e-network-refinement.test.ts` 直跑真实 HTTP/WSS + 磁盘 SQLite WAL）并断言 100% 动作覆盖，配有真实 TS 代码变异门禁；另有多 Pod 双活 DST 与单机 7 进程真集群 Chaos GameDay + `/proc` Soak 审计 |
| 宿主机/机器配对、密钥轮换、握手、吊销、认证与抗 DoS 边界 | 已实现 | `specs/identity.qnt`（配对→批准→确认、90 天双密钥重叠轮换、吊销与传播窗口）任意规模 Lean 证明 + TLC 活性 + 真实代码重放（`test/model/identity.test.ts`）；另有红队安全测试覆盖 JWT 算法混淆 / JWKS 响应炸弹与超时 / 未认证慢握手并发上限 / 配对码暴力枚举与配对表容量上限 / 恶意宿主机 `pts` 伪造与输出洪泛租户隔离 / 10 大类全仓安全审计回归（`test/redteam-audit-hardening.test.ts`）；App 里的配对界面没有做 |
| 客户端 SDK：离线发件箱、断线重连、同步、审批 | 已实现，核心已零 Node 依赖（仅含 Node 适配，不接 Expo，面向 QuickJS） | `specs/client.qnt` 7 条安全不变量 Lean 任意规模证明 + TLC 活性 + 真实代码重放；支持 `SubscriptionRef` + `Stream`（`snapshotChanges`）与 `effect/Schedule` 退避；已在真实 QuickJS WASM 引擎（`quickjs-emscripten`，零 Node 全局 + 磁盘 SQLite）跑通离线入队、断网撤回、冷重启（`coldRestart`）、重连同步、在线审批与双端并发灾难恢复 E2E；尚未嵌入真实原生移动 App |
| 大脑操作另一台机器，经网关中转 | 已实现 | `specs/machines.qnt` Lean 任意规模证明与 TLC 活性、真实代码重放、单机 7 进程真集群 E2E（含半路断直连热切中转精确一次执行）；真实 Codex 加假模型手工跑通；自动测试用 Codex 替身 |
| 同上，直连 | 已实现 | 单机 7 进程真集群已用本地自签名 CA + TLS 直连 + `TcpChaosProxy` 中途切断回退实测过（Codex 替身）；`machine_presence.direct_url` 已跨 Pod 共享；已补齐 `directUrl` 私网/保留段封禁、拨号阶段 DNS 重绑定二次校验（`makeSafeDirectLookup`）与 302 零跟随红队测试 |
| 大脑在 vmia 里按需启停、换节点、解绑删数据 | 已实现 | `specs/launch.qnt` / `orchestrator.qnt` / `deletion.qnt` / `wake.qnt` / `upgrade.qnt` / `recovery.qnt` 全部 Lean 任意规模证明与 TLC 活性；`test/model/deletion.test.ts` 直跑真实 `brainData.ts` + `cloudfs-metadata`；`vmia-node` 已按最严默认封死 `LAUNCH_ID` 路径穿越、配置换行注入与降权后 `0400` 环境文件加载；单机 7 进程集群实测真 OS 大脑强杀后经真实 `cloudfs-metadata` + HTTP S3 恢复快照；真实 vmia 与 Codex、假模型、模拟对象存储手工跑通（2027-01-01），方法见 [test/manual/cloud-e2e](test/manual/cloud-e2e/README.md) |
| 隧道流式转发（大文件、SSE、WebSocket）与 ACP 工作区沙箱 | 已实现 | `specs/tunnel.qnt` Lean 任意规模证明、TLC 活性与真实代码重放 + Effect 混沌中断零泄漏审计 + 单机 7 进程集群 32 kbps 弱网下大载荷/SSE/WS 与控制面并发无阻塞实测 + 红队测试（路径穿越/双重编码/反斜杠/CRLF/Hop-by-hop/超大响应头/SVG·XML·`+xml`·`multipart/x-mixed-replace` 主域 XSS/Slowloris，以及 ACP 悬空软链与 `O_NOFOLLOW` TOCTOU 沙箱）；浏览器还不能直接打开 Agent 上的网页 |
| 监控指标与链路追踪（Effect `Metric` + `withSpan`） | 已实现（单机 `/metrics` 端点） | 网关、编排方、元数据服务均已提供 `GET /metrics`（Prometheus 文本与 `?format=json` Span 快照），默认强制本机回环隔离或 Bearer `--metrics-token` 鉴权并脱敏 Span 中 `accountId`/`agentId`，并在单机 7 进程 E2E 中断言指标计数与 `rpc.submit` → `mailbox.dispatch` 父子 Span 因果链；生产环境的 Prometheus / OTel 采集与告警规则待部署时配置 |
| 系统推送（APNs / FCM） | **只有判断逻辑** | 网关算出该推给谁后只存进内存数组，没有登记推送设备的接口，也没有发送 |
| 多 Cell 切换（规范 §6.4） | 只有规范、模型与证明 | 代码尚未接入生产路由；`specs/cells.qnt` 已完成任意规模 Lean 证明（`specs/proofs/cells.lean`）与 TLC 弱公平活性检查（`cellsLiveness`） |

## 等项目所有者提供

- **一台有 root 的 Linux 服务器**（cgroup v2、`nft`、`setpriv`），跑网关、编排方、元数据服务和第一个节点。
- **一个兼容 S3 的存储桶**，存大脑数据。
- **模型账号**，付费方式见下一节。
- **账号系统**：网关只验证 JWT，不签发。需要一个能签发令牌、提供 JWKS 的服务。
- **App 仓库**：配对、绑定机器、发件箱状态等界面都在那边。
- **一个独立域名**，用于在浏览器里预览 Agent 上的网页；不能与主域名同站。

密钥直接写进服务器上权限为 0600 的配置文件，不要进仓库或聊天。

## 等项目所有者决定

在得到答复之前，不要当作已定。

1. **云端大脑的模型用哪种账号付费。** 统一一个 API key（现在按这个做，写在编排方的 `engineEnv` 里，所有大脑共用），或登录 ChatGPT 订阅。后者要另做登录流程，并在休眠、换节点后保住登录状态。建议先用 API key。

> 已决定并落实（见 [docs/decisions.md](docs/decisions.md)）：删除全部引擎切换（`handoff`）代码与模型；断网时点的“停止”在 App 重启后仍有效（仍受 15 分钟有效期约束）。

## 接下来做什么

按建议的先后排列。前三项不需要等任何人。

### 可以直接开工

1. ~~**让客户端 SDK 能在非 Node 宿主里运行。**~~ **核心解耦已完成**（不接 Expo，面向原生 App + QuickJS）：`@starlink/gateway-contracts` 与 `@starlink/gateway-client-runtime/core` 已零 `node:*` / `ws` / `Buffer` / `TextEncoder` 依赖，所有宿主能力（`ClientSqlite`、`ClientHttp`、`ClientWebSocket`、`ClientRandomId`）经 Effect `Context.Service` 注入，并由 `test/architecture.test.ts` 锁死；Node.js 适配集中在 `node.ts`。原生 App 侧按 `host.ts` 接上 QuickJS 宿主桥接即可。
2. ~~**信箱正文静态加密（规范 §6.5）。**~~ **已实现**（`apps/agent-gateway/mailboxCipher.ts`）：提供 KMS 兼容信封加密接口（`MailboxKekProvider` / `EnvelopeMailboxCipher`）与内置多版本 AES-256-GCM 密钥环（支持 `k1 -> k2` 零停机轮换、`--mailbox-key-file` 加载与 `(accountId, agentId, clientCommandId)` AAD 绑定），落盘密文不透明且不影响路由列排队（`T144`）。
3. **部署用的文件。** 仓库里除了大脑镜像，没有别的服务的镜像、systemd 单元、反向代理示例和数据库备份脚本。需要：网关、编排方、元数据服务、节点程序各一份，以及三个 SQLite 库的备份与恢复步骤。元数据库丢失后大脑数据无法还原，备份它最要紧。
4. **监控与告警接入。** 网关、编排方与元数据服务已通过 Effect `Metric` + `Tracer`（`Effect.withSpan`）暴露 `GET /metrics`（Prometheus 文本与 JSON Span 快照）；上线前还需补接生产侧 Prometheus 抓取、外部告警规则（节点失联、大脑连续启动失败、信箱积压、对象存储拒绝访问）与 OTel Collector 导出。

### 有了服务器、存储桶和模型账号之后

5. **首次部署试用。** 步骤见 README 的“自动启停云端大脑”。必须实测而目前不知道的：
   - 真实对象存储的延迟。宿主机每次提交数据库都要往返一次云端，并阻塞事件循环；
   - 用真实 Codex 跑直连；
   - 一个节点实际能同时跑多少大脑。16 GB 约四十个只是按内存推算，实测过三个。
6. **真机弱网测试**：丢包、限速、切换网络、App 被系统挂起。

### 有了 App 仓库之后

7. **App 接入**，接口都已有：
   - 配对：按配对码查询、核对指纹、批准；机器列表、绑定与解绑。绑定时必须说明“这等于允许 Agent 以那台电脑的用户身份执行任何命令”；
   - 创建 SDK 时传 `dbDir`，启动后调一次 `connect()`；进后台调 `enterBackground()`，回前台调 `resumeForeground()`；
   - 显示快照里的 `outbox`。`sending` 与 `unconfirmed` 只给“停止”，不给“撤回”；
   - 第一次同步只有会话摘要，时间线要调 `loadTimelineRange`。`apps/simulation/app.ts` 是一份最小示例。
8. **系统推送**：登记推送设备的接口、持久化、APNs 与 FCM 的发送和重试。判断“该不该推、合并成几条”的规则已有，在 `apps/agent-gateway/kernel.ts` 的 `evaluateAndDispatchPush`。

### 有了预览域名之后

9. **用浏览器打开 Agent 上的网页。** 主域名禁止返回 HTML，预览须用独立域名。`apps/agent-gateway/kernel.ts` 里只有解析域名的纯函数，没有接进网关。浏览器的 WebSocket 不能带 `Authorization`，需要另设一次性会话。

### 规模变大之后

10. **多个网关副本。** 控制库是 SQLite，多副本只能共用同一份文件，也就是同一台主机。要跨主机须换成 PostgreSQL 一类的数据库，写入都已集中在 `ControlStore`，但 SQL 与事务语义要重新核对。另外：待批准的配对只在单个进程内存里；指令落到没有连接的副本时，要等持有连接的副本周期复核（约 20 秒）才派发。
11. **多 Cell 与灾备切换（规范 §6.4）。** 先改 `specs/cells.qnt` 再写代码，差异清单在规范 §6.1 末尾。
12. **编排方高可用。** 现在只能运行一个进程。它停机时运行中的大脑不受影响，但休眠的不会被唤醒。
13. **QUIC / WebTransport。** 传输接口已抽出（`packages/tunnel-forward/transport.ts`），加一个实现即可，WebSocket 要保留作后备。等 Node.js 的 QUIC 稳定再做。

## 已知的小缺口

没有排期，动到相关代码时顺手处理。

- 一个 Agent 同时只能绑定一台机器；大脑只支持 Codex。
- 机器（`machine-connector`）的密钥不自动轮换；宿主机的会。
- 私钥只存成 0600 文件，没有接系统钥匙串；配对没有二维码。
- 机器不在 Linux 上时，用 `setsid` 脱离的后台命令在解绑后可能残留。
- `resolveRoute`、`LayeredGatewayAdmissionGate` 只有测试在用：它们属于多集群设计，还没有接入。
- 访问令牌没有绑定设备密钥（DPoP）。
- 节点与编排方共用对象存储的凭据，它本身有权删除对象。
- 每个大脑还能再省内存：任务结束后退出引擎进程约省 200 MB。
- 规范的验收表里，`T01–T133` 的原始测试套件不在本仓库，也没有按会话排队的新规则重跑过。

## 不做

除非项目所有者改变主意，不要再提议：

- **端到端加密**。网关能读到内容，对外也不能说“我们看不到”。
- **引擎切换**，或把产品做成聚合各种编码 Agent 的工具。
- **第三方 Agent 运行平台**。编排自研，运行环境用 vmia。
- **Temporal 一类会自动重试的工作流引擎**。我们的规则是结果不明就不重跑，与它相反。
- **在大脑里执行命令**。代码与命令只在机器上。
