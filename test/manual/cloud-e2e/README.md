# 真实 vmia 上的手工验证

自动测试里的 vmia 与 Codex 都是替身。这里用**真实的 vmia 与 Codex** 走完整链路，改了 `apps/vmia-node`、大脑镜像、`apps/cloudfs-metadata`，或者升级了 vmia、Codex 之后，应跑一次。

仍是假的：模型（把用户的话当命令执行）、对象存储（vmia 测试自带，会核对签名）、账号系统。所以它**不能**说明真实云存储的延迟，也不能说明真实模型的表现。

需要一台 x86-64 Linux、root、cgroup v2、docker、`nft`、`setpriv`、`openssl`、Python 3，以及 [vmia](https://github.com/beordle/vmia) 的工作副本。编译 vmia 要用 zig：`pip install ziglang==0.15.2`，再以 `ZIG` 指明其中的 `zig`。

```bash
export VMIA_REPO=/path/to/vmia ZIG=/path/to/zig
sh test/manual/cloud-e2e/setup.sh          # 首次几分钟；改了宿主机代码后要重跑，重新打包镜像
export NODE_EXTRA_CA_CERTS=/tmp/starlink-e2e/ca.pem
node --no-warnings test/manual/cloud-e2e/run.ts wake
node --no-warnings test/manual/cloud-e2e/run.ts memory
node --no-warnings test/manual/cloud-e2e/run.ts delete
sh test/manual/cloud-e2e/teardown.sh       # 删除防火墙规则与挂载
```

三个场景一次只能跑一个，每个不到一分钟，最后一行是 `PASS` 或 `FAILED`。失败时会输出大脑的日志。工作目录默认是 `/tmp/starlink-e2e`，用 `E2E_WORK` 改变。

| 场景 | 检查什么 | 2027-01-01 的结果（4 核，vmia `5b7d06c`，Codex 0.180.0） |
| --- | --- | --- |
| `wake` | 发消息后唤醒大脑、在机器上执行、空闲后休眠；清空节点本机数据后再唤醒，上下文仍在 | 首次 8.1 秒执行完，再次唤醒 3.9 秒 |
| `memory` | 依次运行 1、2、3 个大脑的内存 | 执行过任务后共 490、811、1126 MB |
| `delete` | 解绑满期限后数据全部删除，相邻会话的对象不动 | 58 个对象全部删除 |

需要代理才能访问外网时，`setup.sh` 的参数会原样传给 `docker build`，可以用 `--network host`、`--build-arg HTTPS_PROXY=…` 和 `--build-context` 换基础镜像。
