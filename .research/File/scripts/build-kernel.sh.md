---
type: File
name: scripts/build-kernel.sh
repo: colbymchenry/codegraph
---

跨平台构建原生 kernel 并暂存为 prebuilds/<platform>/codegraph-kernel.node

## 机制

rust triple 到平台名映射（darwin-arm64/darwin-x64/linux-x64/linux-arm64/win32-x64/win32-arm64）；cargo build --release [--target]；按平台取 .dylib/.so/.dll；覆盖前 rm -f 保证新 inode（macOS per-inode 签名缓存，原地覆盖会被 SIGKILL）；kernel 缺失时回退 wasm。

## 角色

平台矩阵命名与二进制原子替换细节
