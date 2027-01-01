# 给接手的 Agent

starlink 让人用手机或网页管理自己的 Agent：它们可以在自己的电脑上，也可以在云端。先读 [README](README.md) 了解它是什么，再读 [ROADMAP](ROADMAP.md) 看下一步做什么。

| 想知道 | 看哪里 |
| --- | --- |
| 做完了什么、缺什么、等谁 | [ROADMAP.md](ROADMAP.md) |
| 为什么这样设计，哪些不能随便改 | [docs/decisions.md](docs/decisions.md) |
| 前人踩过的坑 | [docs/field-notes.md](docs/field-notes.md)，碰 Codex、vmia、Quint 或并发测试前先看 |
| 精确的协议规则 | [设计规范](docs/agent-messaging-gateway-unified-spec-v6.0.md)，按章节查，不必通读 |
| 协议规则的可执行版本 | `specs/*.qnt`，各自的范围见规范 §6.2 第 6 条 |
| 整套系统怎样串起来 | 运行 `npm run mock`，再读 `apps/simulation/index.ts` |

规范里的历史描述与代码不一致时，以代码为准，并顺手改正规范。

## 与项目所有者合作

- 用简体中文交流。文档、注释和提交说明也用中文。
- 自主推进。CI 通过后直接合并，不用请所有者审 PR。只在需要拿主意、花钱、部署或不可撤销时才问。
- 看重长期演进与清晰的所有权，不要临时绕过。发现根因在别处就去改那里。
- 场景需要复杂机制才能支持时，优先用约束排除，并在代码里强制。
- 测试过什么、没测过什么要如实说，尤其分清“穷举过小场景”“证明了”“在真实环境里跑过”。

## 改代码的规矩

1. **改协议规则**：先改 `specs/` 里的模型，再改规范，最后改代码。已有证明的模型（`mailbox`、`network`、`orchestrator`、`deletion`）要一并修好证明。
2. **时间、随机数、网络、子进程**只从 `@starlink/platform` 取得。编号与密钥用 `node:crypto`。架构测试会拦下绕过的代码。
3. **每份事实只有一个写入者。** 网关写控制库必须经 `ControlStore`；`local_pending_commands` 只由 `outboxStore.ts` 读写；北向连接只归 `connectionSupervisor.ts`；是否需要大脑只推导、不存储。
4. **改表结构**：改 `packages/gateway-contracts/schema.ts`，递增对应的 `user_version` 并写事务迁移，再同步规范里的 `GENERATED` 区块。
5. **改控制协议**要递增 `CONTROL_PROTOCOL_VERSION`，并继续支持上一个版本。
6. **修缺陷**要补固定场景的回归测试，并用旧代码确认它会失败。
7. 结果不明时记 `unknown`，不自动重跑。任何“顺手重试一下”都要先想清楚会不会执行两遍。

## 常用命令

```bash
npm ci
npm run typecheck
npm test                                  # 全部测试
node --no-warnings --test test/machines.test.ts   # 只跑一个文件
npm run mock                              # 全 mock 演示，几秒
npm run test:probes -- --shard=1/3        # 对抗探针，可分片
npm run test:model                        # 模型在真实代码上重放
npm run verify:model                      # 穷举，约 4 分钟，需要 Java 17
npm run verify:proofs                     # Lean 证明，首次约一刻钟、5 GB
sudo env "PATH=$PATH" npm run test:linux  # 节点程序，需要 root
```

CI 会跑以上全部。本地通常只需跑改到的测试文件和类型检查。每晚另有一次随机种子的探索（`property-explore.yml`），失败日志里的 `seed` 与 `path` 可以重放，方法见 README 的“属性测试”。

自动测试里的 vmia、模型和对象存储都是替身。改了 `apps/vmia-node`、大脑镜像或 `apps/cloudfs-metadata` 之后，应在真实 vmia 上手工验证一次，方法见 [test/manual/cloud-e2e](test/manual/cloud-e2e/README.md)。

## 收尾

做完一项，更新 ROADMAP；定了重要的事，写进 `docs/decisions.md`；踩了坑，写进 `docs/field-notes.md`。下一个接手的人只有这个仓库。
