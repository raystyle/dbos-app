---
type: File
name: examples/servers/Cargo.toml
repo: modelcontextprotocol/rust-sdk
---

官方服务端示例统一依赖与 feature 组合

## 机制

rmcp features=[server, macros, client, transport-io, transport-streamable-http-server, auth, elicitation, request-state, schemars, skills-fs]；搭配 tokio(macros,rt,rt-multi-thread,io-std,signal)、axum 0.8、tracing-subscriber 0.3(env-filter,std,fmt)、anyhow 1.0、schemars 1.0、tokio-util 0.7。

## 角色

可直接复用的 feature/依赖组合（按需去掉 client/auth/skills-fs）
