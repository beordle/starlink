# 踩坑记录

读代码看不出来、踩过才知道的事。版本：Codex 0.180.0，codex-acp 2.18.0，vmia `52eae85`，Quint 0.35.1。升级这些依赖后要重新核对。

## Codex 与 codex-acp

- 给引擎设 `CODEX_EXEC_SERVER_URL=ws://…` 就会在远端执行；连不上会报错，不会退回本地。`CODEX_PATH` 指定 Codex 程序。
- `exec-server --exit-on-stdin-close` 必须配 `--remote`，不能用它来随父进程退出。
- 对 `exec-server` 发 `SIGTERM` 只结束命令的进程组，`setsid` 出去的会残留；发 `SIGKILL` 则全部残留。现在靠环境变量 `STARLINK_EXEC_OWNER` 扫 `/proc` 清理。
- codex-acp 对已载入的会话忽略新的工作目录，改绑目录必须先 `session/close` 再载入。
- 机器离线时，Codex 自己要重试约 26 至 60 秒才报告不可用，会话不会丢。所以网关等机器在线才派发任务。
- codex-acp 给每个新会话另起一个临时会话生成标题，固定用小模型 `gpt-5.6-luna`，没有开关。用假模型测试时要按 `model` 过滤掉它。
- 本地 MCP、钩子和插件由镜像里的 `/etc/codex/requirements.toml` 关闭。不用镜像、直接以 `--exec-on machine` 运行时没有这层约束。

## vmia

- 客体里的 `127.0.0.1` 是它自己，访问节点回环要用 `10.0.2.2`。`/etc/hosts` 与 `/etc/resolv.conf` 由 vmia 提供，镜像里的不生效。
- Node.js `spawn` 的管道其实是 Unix socket，客体里的 Node.js 收发不到数据，`nft -f -` 也读不了。改用文件或参数。
- 存储连不上时，`vmia stop` 返回成功，`vmia ps` 也不再列出，但进程还在。只有 cgroup 里没有进程才算停了。
- 每个客体进程对应两个共用地址空间的宿主机进程。量内存时直接相加会多算一倍，须用 `kcmp(KCMP_VM)` 去重。
- 镜像在节点上只是一个目录，绝对路径的符号链接会指到节点自己的文件；Dockerfile 最后一步把它们改成相对的。
- 编译：`pip install ziglang==0.15.2`，再 `ZIG=<包里的 zig> sh runtime/tools/build_linux.sh OUT`。
- 节点程序用 systemd 运行时须设 `KillMode=process`，否则重启它会杀掉全部大脑。

## Effect 与测试

- `forkChild` 出来的 fiber 随发起者结束而中断。多个请求共用的后台工作要 `forkIn` 到所有者的 scope；隧道池有两个缺陷都是这么来的。
- `TestClock.adjust` 只等由它唤醒的 fiber。断线等同步触发的事件之后，要先让出几轮再前进时间，否则会越过还没登记的定时器。见 `test/connection-supervisor.test.ts` 的 `advance`。
- `fc.scheduler()` 必须作为属性的顶层参数。包进 `record` 或 `tuple` 后，收缩会丢掉同组的其他字段。
- fast-check 的数组默认很短，步骤类输入要写 `size: "max"`，否则测试看似通过，其实很弱。
- 罕见的迟到事件靠随机几乎走不到，要把它扣住，由单独的步骤放行。见 `test/client-outbox.property.test.ts` 的 `deliverStragglers`。
- 模拟半开连接要冻结具体的那条连接（`blackholeSouthControlSocketForAgentForTest`），不要按时间解除。
- 测反压要看线上的帧，或把额度设小。Node.js 的流自带 16 KiB 缓冲，数据量小时永远不会触发。
- **新测试要故意弄坏代码，确认它会失败。** 验证回归测试时用 git 里真实的旧代码，不要手写近似的旧行为。
- 客户端属性测试不要总是整体替换 `NorthboundTransportDriver`，否则会绕过 `driver.ts` 里的看门狗、续期与 `ws.send` 清理；应切在最薄的 `ClientWebSocket` / `ClientHttp` Service 上。看门狗判活必须用单调递增的帧计数，不能比较墙钟时间戳（NTP 回拨或同毫秒收帧会误杀健康连接）。
- 子进程被杀或崩溃时，stdout 管道 EOF（`AcpTransportError` / `AcpInputStreamEndedError`）可能早于内核收割 `handle.exitCode` 到达；`T3EffectAcpProvider` 若只在 `exitCode` 回调里清理连接，下一轮 Turn 就会复用死连接并超时/失败（探针 B5 偶发超时的根因）。
- 编排方计算网关时差与空闲倒计时必须用单调时钟（`timers.monotonic()`）而不是墙钟（`timers.now()`），否则 NTP 墙钟前跳会把健康大脑误判为超期停机；同理，编排方 `LaunchStore` 的节点判活（`last_seen_ms`）与重试退避也必须用单调时钟，否则 NTP 前跳会一口气把全部健康节点标为 `node_lost`（由 B.4 全链路 DST 首次运行直接捕获）。
- 用 Effect `Queue` 接管 WebSocket 握手再交接给 `makeWebSocketTunnel` 时，紧随 `DATA_WELCOME` / `MACHINE_WELCOME` 同批到达的二进制流帧可能已被握手监听器先收入 `Queue`；交接后必须先 `Queue.clear` 并把残留事件原样 `ws.emit("message", data, isBinary)` 重放给新监听器，否则首条流会静默挂死。
- `ws.terminate()` 中止尚处于 `CONNECTING` 状态的连接时会同步触发 `"error"` 事件（`WebSocket was closed before the connection was established`）；`acquireRelease` 清理函数绝不能在调用 `ws.terminate()` 之前就 `ws.off("error")`，必须保留空兜底直到 `"close"` 触发。
- `test/machines.test.ts` 关闭云端大脑前若 `s.phone` 尚未完成后台 `syncAgent`，在途的 `sync.getDifference` 撞上刚下线的 `AGENT_OFFLINE` + `hasNewerThan` 会合法触发 `requestWake`；测试里断言 `needed === false` 前须先 `await s.phone.syncAgent(agentId)`。
- `Effect.tryPromise((signal) => ...)` 只要回调形参长度 `>= 1`，Effect v4 就会在运行期构造 `new AbortController()`；真实 QuickJS 宿主没有 Web `AbortController`，因此在零 Node 核心代码（如 `packages/gateway-client-runtime/driver.ts`）中必须按 `typeof AbortController === "function"` 条件使用，避免在 QuickJS 里抛出 `ReferenceError`（由 `test/quickjs-client-e2e.test.ts` 首次捕获）。
- Node.js `httpServer.on("upgrade", (req, socket, head) => ...)` 会摘除服务器自带的默认 socket 错误监听器；在网关摘流拒绝或并发半开关闭时，对端复位连接会触发未捕获 `ECONNRESET` 直接崩溃网关进程（由多 Pod DST 首次捕获）。`upgrade` 入口第一行必须先挂 `socket.on("error", () => {})`。
- `packages/tunnel-forward/localEndpoint.ts` 在 `upgrade`/`response` 回调与内部 `work` 纤程唤醒之间若触发外部 `Fiber.interrupt`，已脱离的 socket 可能遗漏销毁；须由外层 `acquireRelease` 统一跟踪并销毁 `activeUpgradeSocket` 与 `activeResponse`（由 `test/effect-interruption-leak.test.ts` 首次捕获）。
- 仓库 `.npmrc` 禁用了原生 postinstall 脚本（如原生 `esbuild` 二进制）；测试/工具链打包请使用纯 WASM 零安装脚本的 `esbuild-wasm` 与 `quickjs-emscripten`。

## 全 mock 世界

- 租约类的错误靠随机故障很难碰到，要写固定场景，例如节点先与编排方失联，约 70 秒后旧大脑再断网。
- 虚拟时间靠 `async_hooks` 判断“无事可做”。新增会用线程池的异步操作时，要确认它被计入。
- `ws` 关闭握手的 30 秒用的是系统时钟，不受虚拟时间控制。
- 编号与密钥仍是真随机，同一种子不保证逐字节相同。
- 虚拟十分钟约需真实一秒，所以场景里把休眠设为 2 分钟、数据保留设为 20 分钟。

## Quint 与 Lean

- `run` 和 `next` 不能作变量名；TLC 的 `or` 不短路；`foldl` 要传 lambda；带参数的 action 不能作 `verify` 的 `init`。
- TLC 活性（temporal）公式中不允许在 `eventually` / `always` 内对含状态变量的子表达式做 `exists` / `forall` 动作级量词展开；需按有限常量集合（如 `AGENTS.forall(...)`）写顶层无状态遍历，或拆成显式状态谓词。
- 为 `specs/recovery.qnt` 补齐 Lean 证明时发现真实分叉多灾备缺陷：两个旧快照分支各自触发 DR 后，若仅按单调游标判断会放行分叉恢复；已在 `packages/agent-host-runtime/kernel/mailbox.ts` 根治并固化 `test/recovery-branched-dr.test.ts`。
- 代码侧精化变异（`scripts/check-mutations.mjs` 的 `tier: "code"`）必须在临时目录中把 `node_modules/@starlink/*` 符号链接重建指向临时副本，否则 Node 会解析回源仓库代码导致假阴性；接入该门禁时直接暴露并补齐了 `test/tunnel-forward.test.ts` 中 `OnDemandForwardPool.reap` 空闲复用竞态的测试盲区。
- 状态数很容易爆炸：`mailbox` 的 `lanes` 场景保持 3 条指令，时间用“距今几拍、过久不区分”表示。
- 新增不变量后要故意改坏模型，确认能报出反例。随机重放可能走不到罕见情形，修缺陷时另补单元测试。
- 要证明的模型须写成带参数的模块，再为穷举实例化一个固定规模。
- 证明里 `grind` 的分裂次数有上限：先清掉无关假设，多给引理。大证明拆成几个文件调试，重编前删掉旧的 `.olean`，否则上游的失败会被掩盖。证完也要弄坏模型，确认证明会失败。
- 网络受限的环境里可能下载不了 Quint 的 Rust 模拟器。本地可临时把测试里的 `backend` 改成 `"typescript"` 并设 `QUINT_TRACES=100`，不要提交。
- 访问不了 `release.lean-lang.org` 时，从 GitHub 的发布页下载 Lean，解压到 `~/.quint/veil/elan/toolchains/leanprover--lean4---v4.35.0`。
- `@firfi/quint-connect` 是个人维护的库，锁定精确版本，只放在 `devDependencies`。

## 隧道转发与安全边界

- 数据连接的空闲关闭只归网关的 `OnDemandForwardPool`。曾经两端各自计时，关闭与开流相撞就返回 502，不要在宿主机再加计时器。
- 帧格式或头的含义变化时递增 `ENDPOINT_STREAM_PROTOCOL`，两端必须一致。
- 每条流按 288 KiB 预留内存，单个网关约容 1,800 条并发流；每条隧道 64 条。
- ACP 工作区文件沙箱检查绝不能用 `fs.existsSync` 向上找最近存在的祖先：`existsSync` 会跟随软链并对**悬空软链**（目标尚不存在）返回 `false`，导致写入时直接沿悬空软链在工作区外创建文件！必须用 `fs.lstatSync` 逐跳识别并展开符号链接，再配合逐级安全 `mkdir` 与 `O_NOFOLLOW` 打开文件（见 `packages/agent-host-runtime/t3EffectAcpProvider.ts` 与 `test/redteam-acp-symlink.test.ts`）。
- 网关 `forwardableHeaders` 过滤 `Connection` 点名的逐跳头时必须对键名做大小写无关遍历（宿主机 JSON 响应头可能发大写 `Connection`），且 `parseResponseHead` 必须同时限制响应头条数（128）与总字节（16 KiB）并在主域拒绝 `image/svg+xml` / `text/xml` / `application/xml`。
- 机器直连 `machineDirectOrigin` 除检查 `pathname`/`search`/`username` 外，还必须拒绝 `password`/`hash`、云元数据（`169.254.0.0/16`、`fd00:ec2::254`、`metadata.google.internal`）、IPv4 映射 IPv6（`::ffff:...`）、未指定地址（`0.0.0.0`、`[::]`）并在非回环网关上禁止回环；大脑侧 `engineEndpoint.ts` 拨号前须二次校验且绝不跟随 HTTP 3xx 跳转。

## 单机 7 进程真集群与多 Pod SQLite WAL 踩坑（PR 50–53）

- **无状态 L7 轮询与单 Pod 内存态**：单机 7 进程双网关 Pod 经 L7 负载均衡实测直接暴露了两处单 Pod 内存态假设：① 一次性北向票据曾存在单 Pod 内存 `redisWsTickets`，经无状态 L7 轮询 `POST /v1/ws-tickets` 与 `WS /northbound` 会跨 Pod 返回 401；② `machine_presence` 未落盘 `direct_url`，机器连 Pod 1、大脑连 Pod 2 时拿不到直连地址。两者现均已随控制库 `416 → 417` 迁移入共享 SQLite（`ws_tickets` 表与 `machine_presence.direct_url` 列）。
- **多 OS 进程共享 SQLite WAL 必须设 `PRAGMA busy_timeout`**：多网关 Pod 或宿主机与外部快照进程（`VACUUM INTO`）同时执行 `BEGIN IMMEDIATE` 时，Node `DatabaseSync` 默认 `busy_timeout = 0`，会立刻抛 `SQLITE_BUSY` 导致误报 `503 CONTROL_PLANE_UNAVAILABLE`；现已在 `StatelessAgentGateway` 与 `startAgentHostDaemon` 统一设 `PRAGMA busy_timeout = 5000;`。
- **宿主机启动异常绝不可泄漏文件锁**：`startAgentHostDaemon` 在取得 `lockHostData` 后执行 `PRAGMA journal_mode = WAL` 或 `new AgentHostRuntime` 抛错若未释放 `unlockData()`，云端 `runCloudHost` 重试会永远撞上本进程自己残留的锁（`HOST_DATA_IN_USE`）；现已在初始化全路径加 `try/catch` 统一释放 `db`、`runtime`、`machineExecution` 与 `unlockData()`。
- **Effect v4.2.3 实战差异**：`Schema.TaggedError<Self>()("Tag", fields)` 为 v4 写法（非 `TaggedErrorClass`）；`Schedule.modifyDelay(({ duration }) => ...)` 接收单对象参数；`Stream.runCollect` 直接返回数组（非 `Chunk`）；`Effect.withSpan` 包裹对象字面量返回值时会拓宽联合字面量类型，需加 `satisfies` 保留收窄。

## 安全审计盲区与实战踩坑（最严默认收口）

- **Node.js `httpServer` 裸调 `new URL(req.url, ...)` 会未捕获崩溃**：畸形 `req.url`（如 `http://[::1` 或控制字符）在 `request` / `upgrade` 回调里会同步抛 `ERR_INVALID_URL`；所有服务端入口必须走 `@starlink/platform/httpSecurity` 的 `parseRequestUrl`，并由 `test/architecture.test.ts` 禁止裸写。
- **`effect/Schema` 里的 `Schema.Unknown` 等于在强类型边界开了后门**：`NorthboundRpcEnvelopeSchema` 早期将 `params` 标为 `Schema.Unknown`，导致任意非法字段类型与超大 `limit`/`maxBytes` 穿透进业务层；收口为按 13 个方法逐一建模的 `Schema.Union` 后，`FolderSchema` 字面量必须与 `ConversationFolder`（`"primary" | "automation" | "archived"`）完全一致。
- **`execServer.ts` 摘除 `stdout`/`stderr` 监听后若不排空会 64 KiB 管道死锁**：读取完首行 `origin` 后仅调用 `child.stdout.off("data", ...)` 会让流退回暂停态，子进程持续写日志满 64 KiB 内核缓冲区后永久阻塞；必须紧接 `child.stdout.resume()` 与 `child.stderr.resume()`。
- **`vmia-node` 绝不能把 `engineEnv` 传给 root `/bin/sh` 或 `setpriv`**：通过 `spawn("/bin/sh", ..., { env: { ...process.env, ...engineEnv } })` 会把外部可控变量交给 root 进程（`LD_PRELOAD`/`BASH_ENV` 提权风险）；必须过滤危险变量名、校验无控制字符，写入目标 uid 只读（`0400`）文件并在 `setpriv` 降权后于子进程内加载。
- **Effect v4.2.3 高阶 API 差异补充**：`Config` 构造器为 PascalCase（`Config.Redacted`、`Config.LogLevel`、`Config.Port`），`ConfigProvider.fromEnvRecord` 接收环境变量字典；`Effect.tapErrorCause` 已更名为 `Effect.tapCause`；`Schedule.addDelay` 返回 `Effect<Duration.Input>`；`NodeHttpServer.makeHandler(app, { scope })` 可直接挂载到 `@starlink/platform` `Network.listen` 的 `http.Server`，从而在不破坏全 mock 仿真的前提下获得完整 `effect/http` `HttpRouter` 与客户端断连自动中断。
- **AST 静态分析门禁**：新增代码不得绕过 `npm run lint:effect`（`scripts/effect-ast-lint.ts`），若未来继续清除存量 `new Promise` / `Effect.run*` / `async`，请同步下调 `AST_RATCHET_CAPS` 锁紧基线。
- **Node `ws.terminate()` / `server.closeAllConnections()` 的 `close` 事件会在下一 tick 才派发**：服务 `close()` 若紧接着调用 `await runtime.dispose()`，迟到的 `ws.on("close")` / `socket.once("close")` 回调再次调用 `runtime.runSync/runFork/runPromise` 会抛出未捕获 `ManagedRuntime disposed`；必须在 `close()` 入口先置 `closingServer = true`，让迟到的连接关闭回调直接跳过已销毁运行时。
- **`effect/Cache` lookup 禁止通过外层可变闭包传每请求参数**：`Cache.get` 单飞去重期间，外层共享变量（如 `pendingOptions`）会被并发请求互相覆盖且引入跨请求 `AbortSignal` 污染；须将请求级超时收口为 `Effect.timeoutOption` + 独立 `signal` 并固定 `redirect: "error"`。

