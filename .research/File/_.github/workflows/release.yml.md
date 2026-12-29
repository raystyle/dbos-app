---
type: File
name: .github/workflows/release.yml
repo: colbymchenry/codegraph
---

全平台构建 + 校验和 + attestation + npm OIDC 发布流水线

## 机制

kernel job 用 macos-15/ubuntu-22.04/ubuntu-22.04-arm/windows-latest 矩阵构建 6 个 target 并 upload-artifact；release job 下载后逐平台 build-bundle.sh、生成 SHA256SUMS、actions/attest-build-provenance、gh release create、pack-npm.sh + npm publish --access public --provenance（OIDC，无 NPM_TOKEN）、发布后轮询 npm registry 确认。

## 角色

发布流水线范本（含平台矩阵与 provenance 细节）
