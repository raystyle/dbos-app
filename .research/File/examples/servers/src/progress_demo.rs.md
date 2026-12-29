---
type: File
name: examples/servers/src/progress_demo.rs
repo: modelcontextprotocol/rust-sdk
---

单 binary 内 stdio 与 Streamable HTTP 双传输切换示例

## 机制

从 argv[1] 或 TRANSPORT_MODE 取 stdio|http|all；stdio 分支 server.serve(stdio()).await + waiting()；http 分支 StreamableHttpService::new(|| Ok(Handler::new()), LocalSessionManager::default().into(), StreamableHttpServerConfig::default().with_cancellation_token(ct)) 挂在 axum Router::route_service('/mcp', service)；tracing_subscriber 显式 with_writer(std::io::stderr())，注释说明 stdio 模式 stdout 承载 MCP 协议。

## 角色

单 binary 双入口（CLI + MCP stdio/HTTP）实现范本
