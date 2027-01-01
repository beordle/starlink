#!/bin/sh
# 撤掉 setup.sh 与节点程序留下的防火墙规则和挂载；工作目录自行删除。
work=${E2E_WORK:-/tmp/starlink-e2e}
nft delete table ip e2e
nft delete table inet starlink_brains
umount "$work/cgroup"
