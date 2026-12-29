---
type: File
name: BUNDLING.md
repo: colbymchenry/codegraph
---

分发策略总览：三条安装渠道交付同一 bundle

## 机制

渠道：curl|sh install.sh（免 Node）、npm shim（optionalDependencies + 自愈）、Windows install.ps1；目标平台 darwin-arm64/darwin-x64/linux-x64/linux-arm64/win32-x64/win32-arm64；预期 macOS 公证与 Windows Authenticode 尚未做。

## 角色

分发渠道与已知缺口（签名/公证）
