//! rust-mcp-sdk 1.1.0 → rmcp 3.17 迁移兼容垫片。
//!
//! 目标（选型普查 mcp-ui-lint-stack-audit 裁定）：fork 主体代码与测试
//! 站位零改动——类型经本模块再导出/包装，构造器吸收为自由函数，transport
//! 与 trait impl 集中在 lib.rs / handler/mod.rs 两处重写。
//!
//! 站位对照（迁移时实测计数）：
//! - `CallToolRequestParams` 341× / `CallToolResult` 79× / `Tool` 256× →
//!   rmcp::model 直再导出（字段同名）
//! - `CallToolError::from_message` 273× → newtype（rmcp 无 CallToolError；
//!   Display 只吐 message——47 处 unwrap_err().to_string() 直等消息文本）
//! - `CallToolResult::text_content(vec![…])` 79× → 自由函数（泛型
//!   S: Into<String> 吸收 50 处 `.into()` 站位）
//! - `macros::mcp_tool` / `macros::JsonSchema` → bcm-tool-macros + schemars
//!   （`use crate::compat as macros;` 保 61 站位）
//! - `ContentBlock::TextContent/ImageContent` → rmcp 变体名 Text/Image
//!   （sed）
//! - `as_text_content()` → rmcp `as_text()`（sed）
//! - `McpServer` trait → 空壳（全部 handler 调用点忽略 runtime 参数；
//!   DummyMcpServer 只剩空 impl——测试站位不动）

pub use rmcp::model::{
    CallToolRequestParams, CallToolResult, CallToolResponse, ContentBlock, EmbeddedResource,
    ImageContent, Implementation, InitializeResult, ListToolsResult, PaginatedRequestParams,
    ProtocolVersion, ResourceContents as EmbeddedResourceResource, ServerCapabilities,
    TextContent, Tool,
};
pub use rmcp::model::ToolsCapability as ServerCapabilitiesTools;
pub use rmcp::model::ResourceContents::{BlobResourceContents, TextResourceContents};

// macros 面（`use …::{macros, schema::{…}}` 嵌套导入形 + `use … as macros;`
// 站位形都能解析）
pub mod macros {
    pub use bcm_tool_macros::mcp_tool;
    pub use schemars::JsonSchema;
}
pub use bcm_tool_macros::mcp_tool;
pub use schemars::JsonSchema;

/// `use rust_mcp_sdk::schema::X` 站位形的子模块镜像。
pub mod schema {
    pub use super::{
        CallToolError, CallToolRequestParams, CallToolResult, CallToolResponse, ContentBlock,
        EmbeddedResource, EmbeddedResourceResource, ImageContent, Implementation,
        InitializeResult, ListToolsResult, PaginatedRequestParams, ProtocolVersion,
        ServerCapabilities, ServerCapabilitiesTools, TextContent, Tool,
    };
    pub use super::{BlobResourceContents, TextResourceContents};
    pub use super::text_content;
}

/// 工具错误：rmcp ErrorData 的 newtype（保 `CallToolError::from_message`
/// 273 站位 + Display/Debug 直等消息文本的断言）。
#[derive(Clone)]
pub struct CallToolError(pub rmcp::model::ErrorData);

impl CallToolError {
    /// 单句消息错误（上游 1.1.0 from_message 同语义：内部错误码）。
    pub fn from_message(message: impl Into<String>) -> Self {
        Self(rmcp::model::ErrorData::internal_error(message.into(), None))
    }

    /// 未知工具（上游 1.1.0 同名构造：invalid_params 形）。
    pub fn unknown_tool(name: impl Into<String>) -> Self {
        Self(rmcp::model::ErrorData::invalid_params(
            format!("Unknown tool: {}", name.into()),
            None,
        ))
    }
}

impl std::fmt::Debug for CallToolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // 1.1.0 形：CallToolError(Box<MsgError>) 的 Debug = 元组包裹
        // "CallToolError(<msg>)"——测试 endswith("…url)") 依赖末尾括号
        write!(f, "CallToolError({})", self.0.message)
    }
}

impl std::fmt::Display for CallToolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // 只吐 message：测试断言 `unwrap_err().to_string() == "…"` 直比
        write!(f, "{}", self.0.message)
    }
}

impl std::error::Error for CallToolError {}

impl From<CallToolError> for rmcp::model::ErrorData {
    fn from(e: CallToolError) -> Self {
        e.0
    }
}

/// `CallToolResult::text_content(vec![…])` 站位（79×）：文本块单参工具结果。
///
/// `Vec<String>` 直收——既有 `.into()` 站位（`.to_string().into()` 等）
/// 以 String 为唯一推断目标恒等解析。
pub fn text_content(texts: Vec<String>) -> CallToolResult {
    CallToolResult::success(
        texts
            .into_iter()
            .map(|t| ContentBlock::text(t))
            .collect(),
    )
}

/// 上游 `McpServer` 运行时 trait 的空壳：全部 handler 调用点都忽略
/// runtime 参数（`_runtime` / 未触达），DummyMcpServer 只留空 impl——
/// 1026 测试的 `Arc::new(DummyMcpServer {})` 传参站位不动。
#[async_trait::async_trait]
pub trait McpServer: Send + Sync + 'static {}

/// 非 test 站位的空实现（rmcp ServerHandler 装配的 handle_* 委托传参用）。
pub struct NoopMcpServer;
impl McpServer for NoopMcpServer {}

/// 测试站位：上游 1.1.0 JsonSchema 派生生成的 `json_schema()`
/// （Value 形）。schemars 1.2 等价物经本 trait 提供同名能力——宏生成的
/// `tool()` 走 `Self::__schema_value()` 同源。
pub trait SchemaValue: schemars::JsonSchema + Sized {
    fn __schema_value() -> serde_json::Value {
        use schemars::SchemaGenerator;
        let schema = SchemaGenerator::default().into_root_schema_for::<Self>();
        serde_json::to_value(&schema).unwrap_or_default()
    }
}
impl<T: schemars::JsonSchema> SchemaValue for T {}

/// schemars 1.2 的 `$ref: #/$defs/X` 递归展开为内联（1.1.0 与下游
/// schema_compat/Gemini 归一都是全内联 schema）。同层其余字段
/// （description 等）保留，`$defs` 移除，环引用截断为 `{}`。
pub fn inline_schema_refs(mut value: serde_json::Value) -> serde_json::Value {
    fn resolve(v: &mut serde_json::Value, defs: &serde_json::Map<String, serde_json::Value>, depth: u8) {
        if depth == 0 {
            return;
        }
        let serde_json::Value::Object(map) = v else {
            if let serde_json::Value::Array(items) = v {
                for item in items {
                    resolve(item, defs, depth - 1);
                }
            }
            return;
        };
        // 顶层/嵌套 $defs：并入解析表（常态只在根部，防御性处理）
        if let Some(defs_local) = map.remove("$defs") {
            if let Some(local) = defs_local.as_object() {
                let mut merged = defs.clone();
                for (k, val) in local {
                    merged.insert(k.clone(), val.clone());
                }
                for item in map.values_mut() {
                    resolve(item, &merged, depth - 1);
                }
                return;
            }
        }
        // $ref 展开（含兄弟字段覆盖）
        if let Some(reference) = map.get("$ref").and_then(|r| r.as_str()) {
            if let Some(name) = reference.strip_prefix("#/$defs/") {
                if let Some(target) = defs.get(name).cloned() {
                    map.remove("$ref");
                    let mut merged = match target {
                        serde_json::Value::Object(t) => t,
                        other => {
                            *v = other;
                            return;
                        }
                    };
                    for (k, val) in map.iter() {
                        merged.insert(k.clone(), val.clone());
                    }
                    *v = serde_json::Value::Object(merged);
                    resolve(v, defs, depth - 1);
                    return;
                }
            }
        }
        // 先递归子树（让内层 $ref/枚举先归一）
        for item in map.values_mut() {
            resolve(item, defs, depth - 1);
        }
        // Option<T> 折叠：anyOf 含恰一个 null 型 + 一个其他型 → 其他型
        // （保持兄弟字段 default/description 等——schemars 常见形）
        if let Some(serde_json::Value::Array(items)) = map.get_mut("anyOf") {
            if items.len() == 2 {
                let is_null = |i: &serde_json::Value| {
                    i.get("type").and_then(|t| t.as_str()) == Some("null")
                        || i.get("const").and_then(|c| c.as_null()).is_some()
                };
                let (a, b) = (items[0].clone(), items[1].clone());
                let other = if is_null(&a) && !is_null(&b) {
                    Some(b)
                } else if is_null(&b) && !is_null(&a) {
                    Some(a)
                } else {
                    None
                };
                if let Some(other) = other {
                    map.remove("anyOf");
                    if let serde_json::Value::Object(mut om) = other {
                        for (k, val) in map.iter() {
                            om.insert(k.clone(), val.clone());
                        }
                        // 兄弟字段（default 等）优先于内层
                        let mut merged = map.clone();
                        for (k, val) in om {
                            if !merged.contains_key(&k) || k == "description" {
                                merged.insert(k, val);
                            }
                        }
                        *v = serde_json::Value::Object(merged);
                        // 归一后可能再触发枚举翻译
                        resolve(v, defs, depth - 1);
                        return;
                    }
                }
            }
        }
        // 枚举翻译：oneOf 全 const 项（schemars 1.2 单元变体形）→
        // 1.1.0 等价 {"enum": [...], "type": "string"}
        if let Some(serde_json::Value::Array(items)) = map.get_mut("oneOf") {
            let all_const = items
                .iter()
                .all(|i| i.get("const").is_some());
            if all_const && !items.is_empty() {
                let values: Vec<serde_json::Value> = items
                    .iter()
                    .filter_map(|i| i.get("const").cloned())
                    .collect();
                map.remove("oneOf");
                map.insert("enum".into(), serde_json::Value::Array(values));
                if !map.contains_key("type") {
                    map.insert("type".into(), serde_json::Value::String("string".into()));
                }
                return;
            }
        }
    }
    let defs = value
        .as_object()
        .and_then(|m| m.get("$defs"))
        .and_then(|d| d.as_object())
        .cloned()
        .unwrap_or_default();
    resolve(&mut value, &defs, 12);
    value
}
