# starlink

starlink 是一套**个人云端 Agent 与设备托管**系统：用手机或网页，随时指挥、查看和停止自己的 Agent，不管它运行在家里的电脑上，还是在云端。

它要解决的问题：

- **电脑合盖、手机没信号时也能下任务。** 指令先存着，连上后自动送达，按会话顺序执行，不会执行两遍。
- **电脑不需要公网地址。** 电脑主动连到网关，手机也只连网关。
- **云端 Agent 不用时不占资源。** 有消息才唤醒，空闲就休眠，换一台服务器也记得之前的内容。
- **出了意外时说实话。** 进程崩溃、断网导致结果不明，就如实标为“未知”交给人决定，不自动重跑。

它不是聚合各种编码 Agent 的工具，不做引擎切换，也不做端到端加密：聊天历史存在 Agent 一侧，但内容经过网关时网关能读到。

**现状（2027-01-01）：代码已写完，还没有部署过。** 整条链路能在全 mock 世界、真实多进程双 Pod 与真实 QuickJS WASM 运行时里跑通，云端部分也用真实的 vmia 与 Codex 加假模型手工跑过；真实的云存储、模型账号和手机原生 App 都没有接过。完整清单见 [ROADMAP.md](ROADMAP.md)。

| 文档 | 内容 |
| --- | --- |
| [ROADMAP.md](ROADMAP.md) | 做完了什么、接下来做什么、哪些在等决定 |
| [AGENTS.md](AGENTS.md) | 接手开发先读：合作方式、改代码的规矩、命令 |
| [docs/decisions.md](docs/decisions.md) | 已定的设计与理由 |
| [docs/field-notes.md](docs/field-notes.md) | Codex、vmia、Effect、Quint 的坑 |
| [设计规范](docs/agent-messaging-gateway-unified-spec-v6.0.md) | 精确的协议规则与验收项，按章节查 |

想先看它动起来，不需要账号、服务器或模型（Node.js `>= 22.19`）：

```bash
npm ci && npm run mock
```

## 它怎样工作

```text
手机 / 网页 ──▶ 网关 ◀──── 本机 Agent：宿主机 + 引擎，在你的电脑上，命令就在本机执行
                 ▲
                 ├──────── 云端大脑：宿主机 + Codex，在 vmia 里 ──直连──▶ 机器
                 │                                                         │
                 └──────── 不能直连时经网关中转 ◀───────────────────────────┘

编排方 ──▶ 节点程序 ──▶ vmia（启停大脑）      大脑的数据：元数据服务 + 对象存储
```

- **宿主机**：守在引擎旁边的常驻程序，会话、排队、审批和历史都以它的本地 SQLite 为准。
- **网关**：只转发，并暂存还没送达的指令。不保存聊天历史。
- **大脑与机器**：云端 Agent 拆成两部分。大脑负责对话和决策，在 vmia 里运行，没事就休眠；机器负责执行命令和读写文件，是你的电脑或另一台服务器。一台机器可以接多个大脑，一个大脑目前只能绑定一台机器。
- **编排方**：给 vmia 写的控制面。网关判断哪个大脑需要运行，编排方决定放在哪个节点。

发一条消息给休眠中的云端 Agent，会依次发生：手机把指令存进本机发件箱并发给网关；网关记入信箱，判断大脑需要运行；编排方选节点，节点启动大脑；大脑连上网关领走指令，让 Codex 思考，命令发到绑定的机器上执行；结果同步回手机；空闲 10 分钟后大脑休眠。

## 代码结构

| 可以独立运行的程序 | 作用 |
| --- | --- |
| `apps/agent-gateway` | 网关：鉴权、信箱、配对、机器绑定、中转、唤醒判断 |
| `packages/agent-host-runtime` | 宿主机，也就是大脑里的那个程序。`kernel.ts` 是会话与任务的核心 |
| `apps/machine-connector` | 在每台机器上运行，验证来访的大脑，为每个大脑单独启动一个 `codex exec-server` |
| `apps/agent-orchestrator` | 编排方：决定哪个大脑在哪个节点上运行，到期删除数据 |
| `apps/vmia-node` | 节点程序：在一台 Linux 服务器上启停大脑，唯一调用 vmia 的地方；也放着大脑镜像 |
| `apps/cloudfs-metadata` | 大脑数据目录的元数据：谁能写、当前版本由哪些数据包组成。**它的库丢失后大脑数据无法还原，须单独备份** |
| `apps/simulation` | 全 mock 世界，`npm run mock` |

| 库 | 作用 |
| --- | --- |
| `packages/gateway-contracts` | 各方共用的类型、线上格式、表结构与排队规则。没有任何依赖 |
| `packages/gateway-client-runtime` | 客户端 SDK：连接、发件箱、同步、本地缓存 |
| `packages/tunnel-forward` | 反向隧道：按需建连、流控、与 WebSocket 无关的传输接口。其中多集群路由只有测试在用 |
| `packages/machine-link` | 大脑一侧：领票、选路、连到机器 |
| `packages/device-identity` | 宿主机与机器共用的密钥文件、配对、进程锁 |
| `packages/access-tokens` | 验证 JWT 访问令牌，网关与编排方共用 |
| `packages/platform` | 时间、随机数、网络、子进程的唯一入口，可整个换成替身 |
| `packages/effect-acp` | 引擎协议 ACP 的实现，来自 t3code |
| `packages/gateway-testkit` | 测试用的启动器与替身 |

`specs/` 是协议的可执行模型与证明，`test/` 是测试。依赖方向由各包的 `package.json` 声明，`test/architecture.test.ts` 检查。

节点需要 root、cgroup v2、`nft` 和 `setpriv`。每个大脑有自己的 cgroup 和系统用户，只能访问公网和明确允许的内部地址；执行过任务的约占 315 MB 内存，没有执行过的约 105 MB。大脑镜像这样构建（需要 docker），输出镜像摘要：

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
- 审批必须联网，不会排队。停止的有效期是 15 分钟，App 重启后仍在有效期内保持有效。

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

2. 启动元数据服务，它保存大脑数据的目录。密钥与编排方配置里的 `storage.metadataSecret` 相同，地址写进 `storage.metadataUrl`，数据库须单独备份：

```bash
CLOUDFS_SECRET=... node apps/cloudfs-metadata/bin.ts --db /var/lib/cloudfs/metadata.sqlite
```

3. 在每台节点上放好镜像，按 `apps/vmia-node/bin.ts` 中的 `NodeConfig` 写好配置。访问令牌由编排方生成：

```bash
node apps/agent-orchestrator/bin.ts node-token node-1 --config orchestrator.json
sudo node apps/vmia-node/bin.ts --config node.json
```

4. 用带 `agent.manage` 权限的令牌创建 Agent：编排方的 `POST /v1/cloud-agents`（`requestId`、`displayName`），再照上一节绑定机器。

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
npm test              # 全量单测、属性测试、多 Pod / 多端 DST、Effect v4 原语与混沌中断零泄漏审计、Schema↔Arbitrary Fuzz、真双 Pod 多进程 E2E、真 QuickJS WASM E2E、单机 7 进程全栈 Chaos GameDay + Linux /proc Soak 审计与 G.8–G.10 红队安全回归
sudo env "PATH=$PATH" npm run test:linux   # 节点程序：真实的 cgroup、系统用户与防火墙，vmia 用替身 (4/4)
npm run test:probes   # B1..B32 四轮分布式/多租户安全/ACP沙箱/半开连接对抗探针 -> 32/32 OK（`-- --shard=1/3` 分片，`-- B11` 单跑）
npm run test:model    # 用 specs/ 的模型生成操作序列，在真实账本、派发器、宿主机内核、隧道池、删除流水线、身份配对及真实 HTTP/WSS + SQLite WAL 端到端网络栈上重放并逐步比对（含 100% 动作覆盖率断言）
npm run test:mutations # 防空壳变异门禁：在临时副本中破坏协议模型与真实 TS 实现的关键守卫，确认 TLC/test:model/Lean 必报错（加 -- --all 含全部 14 个模型的 Lean 变异，每晚定时全量运行）
npm run verify:model  # 逐个模型穷举检查协议性质（全部 14 个模型），约 4–12 分钟，需要 Java 17
npm run verify:liveness # 用 TLC 检查全部 14 个模型的弱公平活性（eventually / leadsTo），证明不会活锁或永久卡在队列/排空/隧道占用/切流/跨层流程
npm run verify:proofs # 用 Lean 检查 specs/proofs/ 里的任意规模证明（全部 14/14 模型，含多 Cell 切流、身份配对/密钥轮换与跨层端到端组合模型）；首次要构建 Lean 的依赖，约一刻钟、5 GB
```

`test:model` 失败时会输出种子和完整的动作序列，用 `QUINT_SEED=0x…` 重现；`QUINT_TRACES` 调整序列条数。模型是协议的可执行版本，各自的范围见规范 §6.2 第 6 条，改动协议规则时先改它。`verify:model` 与 `verify:liveness` 只说明小规模场景里没有反例；`verify:proofs` 证明的性质对任意规模、任意多步都成立，已覆盖全部 14 份模型（数据删除、编排、信箱、网络、机器绑定、云端启动授权、客户端离线发件箱、按需隧道转发、崩溃恢复、滚动升级、云端唤醒、多 Cell 切流、身份配对与 90 天双密钥轮换、跨层端到端组合）。改了模型规则，证明会随之失效，须一并改好。首次运行会从 GitHub 下载 Quint 的模拟器与模型检查器。`test:model` 的各个文件并行运行，因此先单独运行一次模拟器，让下载只发生一次。

### 全 mock 世界

`apps/simulation` 让整套生产代码在一个进程里运行，外界全部换成替身：虚拟时间、内存网络、假的 Codex、vmia 与对象存储（规范 §11.6）。

- `npm run mock -- --seed 7`：换一组网络延迟，走一遍演示。
- `test/simulation.test.ts` 是固定场景；`test/simulation.property.test.ts`、`test/dst-full-stack.property.test.ts` 与 `test/dst-multi-pod-clients.property.test.ts` 在同一确定性虚拟世界内随机安排多网关 Pod、多客户端并发任务与故障（崩溃、摘流、断电、断网、半开黑洞、NTP 墙钟跳变），检查命令不重复执行、无跨端状态分叉、数据不误删、任务都有结局。
- 新增会访问外界的代码时，时间（单调时钟 `MonotonicMs` 与墙钟 `WallClockMs` 编译期隔离）、随机数、网络与子进程一律从 `@starlink/platform` 取得，否则架构测试会失败。
- 网关可通过 `--mailbox-key-file` 启用信箱正文静态信封加密（规范 §6.5），见 `apps/agent-gateway/mailboxCipher.ts`。

### 属性测试

`test/*.property.test.ts` 用 [fast-check](https://fast-check.dev) 生成输入，并决定异步事件的先后（`test/support/interleaving.ts`），时间由 `TestClock` 推进。

- 合并门禁用固定种子，结果稳定；`property-explore.yml` 每晚用随机种子多跑 50 倍，寻找新的交错。
- 失败信息会给出收缩后的最短步骤，以及 `seed` 与 `path`。重放：

```bash
FC_SEED=<seed> FC_PATH=<path> node --test --test-name-pattern="supervisor 属性" test/connection-supervisor.property.test.ts
FC_SEED=random FC_RUNS_FACTOR=50 npm run test:properties   # 本地探索
```

找到的问题修复后，应把最短步骤写成固定场景的回归测试。
