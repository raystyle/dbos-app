---
type: File
name: scripts/build-bundle.sh
repo: colbymchenry/codegraph
---

生成自包含跨平台 bundle 的打包脚本

## 机制

下载官方 Node 运行时并用 SHASUMS256.txt 校验 SHA-256；目录 codegraph-<target>/{node|node.exe, lib/, bin/}；unix 打包 tar.gz，win 打包 zip；launcher 用相对路径调用 bundle 内 Node。

## 角色

归档布局与完整性校验纪律
