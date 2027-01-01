#!/bin/sh
# 准备手工端到端验证的环境，见同目录 README.md。须以 root 在 Linux 上运行：
#   VMIA_REPO=/path/to/vmia sh test/manual/cloud-e2e/setup.sh [docker build 的其他参数]
# 可以重复运行；镜像内容变了（例如改过宿主机代码）就要重跑。
set -eu
: "${VMIA_REPO:?须指向 beordle/vmia 的工作副本}"
work=${E2E_WORK:-/tmp/starlink-e2e}
repo=$(cd "$(dirname "$0")/../../.." && pwd)
mkdir -p "$work/images" "$work/cgroup"
cd "$work"

# 宿主机程序只允许对回环地址用明文，所以网关前面要有 TLS。大脑里看到的节点是 10.0.2.2。
if [ ! -e gateway.pem ]; then
  openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.pem -days 365 -subj '/CN=starlink e2e CA'
  openssl req -newkey rsa:2048 -nodes -keyout gateway.key -out gateway.csr -subj '/CN=gateway'
  echo 'subjectAltName=IP:10.0.2.2' > san
  openssl x509 -req -in gateway.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 365 -extfile san -out gateway.pem
fi

mountpoint -q cgroup || mount -t cgroup2 none cgroup

# 节点上的程序用同一个地址访问网关。
nft 'table ip e2e {}'
nft 'delete table ip e2e'
nft 'table ip e2e { chain out { type nat hook output priority -100; ip daddr 10.0.2.2 dnat to 127.0.0.1; }; }'

[ -x vmia/vmia ] || sh "$VMIA_REPO/runtime/tools/build_linux.sh" "$work/vmia"

sh "$repo/apps/vmia-node/image/build.sh" "$work/images" "$@" | tail -1 > digest
image=$work/images/$(cat digest)
cp ca.pem "$image/etc/e2e-ca.crt"
grep -qF "$(sed -n 2p ca.pem)" "$image/etc/ssl/certs/ca-certificates.crt" ||
  cat ca.pem >> "$image/etc/ssl/certs/ca-certificates.crt"
echo "ready: $image"
