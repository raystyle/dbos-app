---
type: File
name: docs/OAUTH_SUPPORT.md
repo: modelcontextprotocol/rust-sdk
---

rmcp 的 OAuth 2.1 支持文档（面向客户端授权）

## 机制

支持 PKCE S256、RFC 8707 resource、RFC 9728/8414 元数据发现、DCR RFC 7591、CIMD、scope 升级、token refresh；启用 auth + transport-streamable-http-client-reqwest + reqwest（rustls）；允许注入自定义 OAuthHttpClient。

## 角色

认证边界：给 MCP 客户端用；自托管服务端仍需 axum bearer 中间件
