---
type: File
name: package.json
repo: colbymchenry/codegraph
---

npm 包入口字段与发布内容定义

## 机制

name @colbymchenry/codegraph，version 1.6.7，license MIT；源码态 bin={codegraph: ./dist/bin/codegraph.js}；files=[dist,scripts,README.md]；发布主包的 bin 由 pack-npm.sh 改写为 npm-shim.js。

## 角色

npm 入口字段对照（dev 与 published 形态不同）
