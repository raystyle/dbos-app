---
type: File
name: scripts/npm-shim.js
repo: colbymchenry/codegraph
---

npm 薄壳启动器：定位平台包、exec、缺失自愈下载

## 机制

target=process.platform+'-'+process.arch，包名 @colbymchenry/codegraph-<target>；require.resolve(pkg+'/bin/codegraph') + spawnSync(stdio:'inherit')；失败则从 GitHub Releases 下载 codegraph-<target>.tar.gz/.zip 到 ~/.codegraph/bundles/<target>-<version>/，用 SHA256SUMS 校验，tar 解压，prune 旧版本；Windows 直接 spawn 包内 node.exe 绕开 .cmd（EINVAL，CVE-2024-27980）；透传 CODEGRAPH_HOST_PPID 防止父进程退出后孤儿；SIGKILL 退出码按 128+signo 映射。

## 角色

npm 分发多平台二进制入口与自愈机制范本
