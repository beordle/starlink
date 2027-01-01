#!/bin/sh
# 构建大脑镜像并放进节点的镜像目录，输出它的摘要：
#   sh apps/vmia-node/image/build.sh /var/lib/starlink/images [docker build 的其他参数]
# 须在 Linux 上以 root 运行，文件属主才能保留。需要 docker。
set -eu
images=$1
shift
cd "$(dirname "$0")/../../.."
mkdir -p "$images"
partial=$(mktemp -d "$images/.partial.XXXXXX")
trap 'rm -rf "$partial"' EXIT
docker build --quiet "$@" -f apps/vmia-node/image/Dockerfile --iidfile "$partial/id" . >/dev/null
container=$(docker create "$(cat "$partial/id")")
mkdir "$partial/root"
docker export "$container" | tar -x -C "$partial/root"
docker rm "$container" >/dev/null
digest=$(sed 's/^sha256://' "$partial/id")
chmod 755 "$partial/root"
[ -e "$images/$digest" ] || mv -T "$partial/root" "$images/$digest"
echo "$digest"
