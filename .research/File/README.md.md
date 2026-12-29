---
type: File
name: README.md
repo: modelcontextprotocol/rust-sdk
---

rmcp 3.17.1 用法总纲与 feature/传输/工具/elicitation/迁移入口

## 机制

Tools 节：#[tool]/#[tool_router(server_handler)]/#[tool_handler] + Parameters<T> + schemars JsonSchema，返回 String 或 CallToolResult，业务错误用 CallToolResult::error；Transports 表：stdio=transport-io，Streamable HTTP server=transport-streamable-http-server（Tower service 可挂 axum/hyper），旧 2024-11-05 HTTP+SSE 明确不提供；Elicitation 节：form 模式 ctx.peer.elicit::<T>() + elicit_safe!，URL 模式 elicit_url，客户端需在 get_info 声明 capability；3.x 迁移见 discussions/969。

## 角色

rmcp 依赖/feature 与编码方式基线
