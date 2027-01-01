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

## 全 mock 世界

- 租约类的错误靠随机故障很难碰到，要写固定场景，例如节点先与编排方失联，约 70 秒后旧大脑再断网。
- 虚拟时间靠 `async_hooks` 判断“无事可做”。新增会用线程池的异步操作时，要确认它被计入。
- `ws` 关闭握手的 30 秒用的是系统时钟，不受虚拟时间控制。
- 编号与密钥仍是真随机，同一种子不保证逐字节相同。
- 虚拟十分钟约需真实一秒，所以场景里把休眠设为 2 分钟、数据保留设为 20 分钟。

## Quint 与 Lean

- `run` 和 `next` 不能作变量名；TLC 的 `or` 不短路；`foldl` 要传 lambda；带参数的 action 不能作 `verify` 的 `init`。
- 状态数很容易爆炸：`mailbox` 的 `lanes` 场景保持 3 条指令，时间用“距今几拍、过久不区分”表示。
- 新增不变量后要故意改坏模型，确认能报出反例。随机重放可能走不到罕见情形，修缺陷时另补单元测试。
- 要证明的模型须写成带参数的模块，再为穷举实例化一个固定规模。
- 证明里 `grind` 的分裂次数有上限：先清掉无关假设，多给引理。大证明拆成几个文件调试，重编前删掉旧的 `.olean`，否则上游的失败会被掩盖。证完也要弄坏模型，确认证明会失败。
- 网络受限的环境里可能下载不了 Quint 的 Rust 模拟器。本地可临时把测试里的 `backend` 改成 `"typescript"` 并设 `QUINT_TRACES=100`，不要提交。
- 访问不了 `release.lean-lang.org` 时，从 GitHub 的发布页下载 Lean，解压到 `~/.quint/veil/elan/toolchains/leanprover--lean4---v4.35.0`。
- `@firfi/quint-connect` 是个人维护的库，锁定精确版本，只放在 `devDependencies`。

## 隧道转发

- 数据连接的空闲关闭只归网关的 `OnDemandForwardPool`。曾经两端各自计时，关闭与开流相撞就返回 502，不要在宿主机再加计时器。
- 帧格式或头的含义变化时递增 `ENDPOINT_STREAM_PROTOCOL`，两端必须一致。
- 每条流按 288 KiB 预留内存，单个网关约容 1,800 条并发流；每条隧道 64 条。
