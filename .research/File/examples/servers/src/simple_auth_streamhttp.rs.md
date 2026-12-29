---
type: File
name: examples/servers/src/simple_auth_streamhttp.rs
repo: modelcontextprotocol/rust-sdk
---

Bearer token axum 中间件保护 /mcp 的示例

## 机制

middleware::from_fn_with_state + HeaderMap 解析 Authorization: Bearer；无效 token 返回 401；路由含 /mcp 与 /health；演示用 token store。

## 角色

自托管 HTTP MCP 鉴权中间件参考（单应用共享密钥）
