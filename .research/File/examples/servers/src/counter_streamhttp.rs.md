---
type: File
name: examples/servers/src/counter_streamhttp.rs
repo: modelcontextprotocol/rust-sdk
---

axum 0.8 挂载 Streamable HTTP MCP 的最小服务

## 机制

StreamableHttpService::new(|| Ok(Counter::new()), LocalSessionManager::default().into(), StreamableHttpServerConfig::default().with_cancellation_token(ct.child_token()))；axum::Router::new().route_service('/mcp', service)；TcpListener::bind('127.0.0.1:8000')；ctrl_c 时 ct.cancel() 优雅关闭。

## 角色

HTTP MCP 入口骨架
