#!/bin/sh
# 把宿主机打包成一个只含用到的代码的文件：npm run -w @starlink/vmia-node bundle:host -- /host.mjs
set -eu
# `ws` 是 CommonJS，打包后仍要用 `require` 取 Node 内置模块。
exec esbuild "$(dirname "$0")/../../../packages/agent-host-runtime/bin.ts" \
  --bundle --platform=node --target=node22 --format=esm --log-level=warning \
  --banner:js='import { createRequire } from "node:module"; const require = createRequire(import.meta.url);' \
  --outfile="$1"
