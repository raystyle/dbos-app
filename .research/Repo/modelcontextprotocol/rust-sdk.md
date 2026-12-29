---
type: Repo
license: Apache-2.0
name: modelcontextprotocol/rust-sdk
role: adopted
stars: 4292
version: 3.17.1
EXPOSES:
  - "[[File/README.md]]"
  - "[[File/crates/rmcp/Cargo.toml]]"
  - "[[File/crates/rmcp/src/model/tool.rs]]"
  - "[[File/docs/OAUTH_SUPPORT.md]]"
  - "[[File/examples/servers/Cargo.toml]]"
  - "[[File/examples/servers/src/counter_streamhttp.rs]]"
  - "[[File/examples/servers/src/elicitation_stdio.rs]]"
  - "[[File/examples/servers/src/progress_demo.rs]]"
  - "[[File/examples/servers/src/simple_auth_streamhttp.rs]]"
---

官方 MCP Rust SDK：rmcp + rmcp-macros 3.17.1（MSRV 1.88，crates.io 73M+ 下载，2026-12-28 发版），支持 stdio 与 Streamable HTTP、#[tool]/#[tool_router] 宏、schemars schema、elicitation、OAuth 2.1 客户端。已实测在 rustc 1.97 + features [server, transport-io, transport-streamable-http-server, macros] 下 cargo check 通过。
