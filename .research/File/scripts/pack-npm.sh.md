---
type: File
name: scripts/pack-npm.sh
repo: colbymchenry/codegraph
---

生成 per-platform 包与主 shim 包的发布脚本

## 机制

遍历 release/codegraph-<target>.tar.gz|.zip；为每平台写 package.json 含 os:[os]、cpu:[arch]、files:[node,lib,bin]、repository（npm provenance 需要）；主包 bin={codegraph:'npm-shim.js'}，optionalDependencies 指向全部平台包；先发平台包后发主包。

## 角色

optionalDependencies 平台分包法（esbuild 模式）的实现
