---
type: Repo
license: MIT
name: colbymchenry/codegraph
role: reference
stars: 81406
version: 1.6.7
EXPOSES:
  - "[[File/BUNDLING.md]]"
  - "[[File/_.github/workflows/release.yml]]"
  - "[[File/package.json]]"
  - "[[File/scripts/build-bundle.sh]]"
  - "[[File/scripts/build-kernel.sh]]"
  - "[[File/scripts/npm-shim.js]]"
  - "[[File/scripts/pack-npm.sh]]"
---

Rust kernel + Node 应用的 npm 分发范本：npm 主包 bin 指向 npm-shim.js，各平台包作为 optionalDependencies（os/cpu 过滤）携带自包含 bundle；镜像漏装时 shim 从 GitHub Releases 下载 + SHA256SUMS 校验到缓存目录自愈；release.yml 统一构建 6 平台 + attestation + npm OIDC 发布。
