//! MCP 客户端薄封装：bcm-fork 的 streamable HTTP 面（`--listen`）。
//!
//! 协议互通判例：fork 服务端是 rust_mcp_axum（标准 MCP streamable HTTP），
//! 客户端用 rmcp 官方 SDK（`transport-streamable-http-client-reqwest`）——
//! initialize 握手 / mcp-session-id / SSE 流解析全部由 SDK 承担。
//!
//! 连接生命周期：每次调用独立握手（connect → call → drop）。MCP 会话不是
//! DBOS step 的可序列化状态，跨 step 复用会把浏览器会话与工作流检查点
//! 耦合（step 重放时会话可能早已超时）；页面级幂等的设计里每次 step
//! 自带完整语义，不依赖连接存活。

use rmcp::model::{CallToolRequestParams, CallToolResult};
use rmcp::service::{RoleClient, RunningService};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::ServiceExt;

/// bcm-fork MCP 端点（如 http://100.64.0.10:8080/mcp）。
#[derive(Debug, Clone)]
pub struct BrowseMcp {
    pub url: String,
}

#[derive(Debug, thiserror::Error)]
pub enum McpError {
    #[error("mcp connect {url}: {message}")]
    Connect { url: String, message: String },
    #[error("tool {tool} 调用失败: {message}")]
    Tool { tool: String, message: String },
    #[error("tool {tool} 回复体无文本内容")]
    NoText { tool: String },
}

impl BrowseMcp {
    pub fn from_env() -> Self {
        Self {
            url: std::env::var("BROWSE_MCP_URL")
                .unwrap_or_else(|_| "http://100.64.0.10:8080/mcp".into()),
        }
    }

    /// 建立一次 MCP 会话（initialize + initialized）。
    pub async fn connect(&self) -> Result<RunningService<RoleClient, ()>, McpError> {
        let transport = StreamableHttpClientTransport::from_uri(self.url.clone());
        ()
            .serve(transport)
            .await
            .map_err(|e| McpError::Connect { url: self.url.clone(), message: e.to_string() })
    }
}

/// 调一个工具并取文本内容（bcm-fork 全部工具走 text_content JSON 形）。
/// is_error=true → Err（工具层失败带原始消息，step 据此重试/终态）。
pub async fn call_tool_text(
    client: &RunningService<RoleClient, ()>,
    tool: &str,
    args: serde_json::Value,
) -> Result<String, McpError> {
    let arguments = serde_to_json_object(args)
        .ok_or_else(|| McpError::Tool { tool: tool.into(), message: "arguments 非对象".into() })?;
    let result: CallToolResult = client
        .call_tool(CallToolRequestParams::new(tool.to_owned()).with_arguments(arguments))
        .await
        .map_err(|e| McpError::Tool { tool: tool.into(), message: e.to_string() })?;
    if result.is_error.unwrap_or(false) {
        return Err(McpError::Tool {
            tool: tool.into(),
            message: text_joined(&result).unwrap_or_else(|| "（无错误正文）".into()),
        });
    }
    text_joined(&result).ok_or_else(|| McpError::NoText { tool: tool.into() })
}

fn text_joined(result: &CallToolResult) -> Option<String> {
    let mut out = String::new();
    for block in &result.content {
        if let rmcp::model::ContentBlock::Text(t) = block {
            out.push_str(&t.text);
        }
    }
    (!out.is_empty()).then_some(out)
}

/// serde_json::Value → rmcp JsonObject（schemars map 形）。
fn serde_to_json_object(v: serde_json::Value) -> Option<rmcp::model::JsonObject> {
    let map = v.as_object()?.clone();
    serde_json::from_value(serde_json::Value::Object(map)).ok()
}
