# 大脑镜像（规范 §6.7）：宿主机加 Codex，没有编译工具，也不含代码仓库。
# 在仓库根目录构建，导出成以摘要命名的目录，见 build.sh。

# 宿主机打包成一个只含用到的代码的文件：大脑常驻内存的大半是加载的模块，打包后每个少占约一半。
FROM node:22-bookworm-slim AS host
WORKDIR /src
COPY package.json package-lock.json ./
COPY packages packages
COPY apps apps
RUN npm ci --ignore-scripts --no-fund --no-audit \
  --workspace @starlink/agent-host-runtime --workspace @starlink/vmia-node
RUN npm run -w @starlink/vmia-node bundle:host -- /host.mjs

FROM node:22-bookworm-slim

# slim 镜像没有根证书，而 Codex 需要它们访问模型服务。
COPY --from=node:22-bookworm /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt

# Codex 须与 machine-connector 所在机器的版本相同（§6.7 第 2 点）。
RUN npm install --global --no-fund --no-audit @openai/codex@0.180.0 @agentclientprotocol/codex-acp@2.18.0 \
  && ln -sr "$(find /usr/local/lib/node_modules/@openai/codex -path '*/bin/codex' -type f -size +1M)" /usr/local/bin/codex-native \
  && npm cache clean --force

COPY --from=host /host.mjs /app/host.mjs

COPY apps/vmia-node/image/requirements.toml /etc/codex/requirements.toml
COPY --chmod=755 apps/vmia-node/image/brain /brain
RUN mkdir -p /data /run/starlink

# 镜像在节点上只是一个目录，绝对路径的符号链接会指到节点自己的文件，一律改成相对的。
RUN find / -xdev -type l -lname '/*' -print | while read -r link; do ln -sfnr "$(readlink "$link")" "$link"; done
