//! bcm-tool-macros：`#[mcp_tool]` 工具声明宏（rmcp 3.17 形）。
//!
//! rust-mcp-sdk 1.1.0 → rmcp 3.17 迁移的兼容层：属性语法与上游
//! `mcp_tool` 完全一致（name/description/read_only_hint/destructive_hint），
//! 生成物改为 rmcp 形：
//! - `tool_name() -> String`
//! - `request_params() -> rmcp::model::CallToolRequestParams`
//! - `tool() -> rmcp::model::Tool`（input_schema 经 schemars 1.2 生成，
//!   read_only_hint/destructive_hint 映射到 ToolAnnotations）
//!
//! 再导出 `JsonSchema`（= schemars::JsonSchema）——工具结构体上的
//! `#[derive(..., macros::JsonSchema)]` sed 后零改动。
//!
//! 生成物引用的 rmcp 符号经调用方环境解析（`rmcp::model::...`），本
//! crate 不依赖 rmcp——避免版本锁定双重声明。

use proc_macro::TokenStream;
use quote::quote;
use syn::{parse_macro_input, Item};
use syn::parse::Parser;

/// 属性键（与上游 mcp_tool 对齐的子集）
#[derive(Default)]
struct ToolAttrs {
    name: Option<String>,
    description: Option<String>,
    /// None = 未声明（annotation 缺省 None）；Some(v) = 显式声明
    read_only_hint: Option<bool>,
    destructive_hint: Option<bool>,
}

#[proc_macro_attribute]
pub fn mcp_tool(attributes: TokenStream, input: TokenStream) -> TokenStream {
    let item = parse_macro_input!(input as Item);
    let ident = match &item {
        Item::Struct(s) => s.ident.clone(),
        Item::Type(t) => t.ident.clone(),
        _ => {
            return syn::Error::new_spanned(&item, "#[mcp_tool] 只能用于 struct 或 type 别名")
                .to_compile_error()
                .into();
        }
    };

    // name = "…", description = "…", read_only_hint = true, destructive_hint = true
    // （syn 正规解析——description 长文含逗号，不能按逗号裸切）
    let mut attrs = ToolAttrs::default();
    if !attributes.is_empty() {
        let metas = match syn::punctuated::Punctuated::<syn::Meta, syn::Token![,]>::parse_terminated
            .parse(attributes)
        {
            Ok(m) => m,
            Err(e) => return e.to_compile_error().into(),
        };
        for meta in metas {
            if let syn::Meta::NameValue(nv) = meta {
                let key = nv.path.get_ident().map(|i| i.to_string()).unwrap_or_default();
                match (key.as_str(), &nv.value) {
                    ("name", syn::Expr::Lit(lit)) => {
                        if let syn::Lit::Str(s) = &lit.lit {
                            attrs.name = Some(s.value());
                        }
                    }
                    ("description", syn::Expr::Lit(lit)) => {
                        if let syn::Lit::Str(s) = &lit.lit {
                            attrs.description = Some(s.value());
                        }
                    }
                    ("read_only_hint", syn::Expr::Lit(lit)) => {
                        if let syn::Lit::Bool(b) = &lit.lit {
                            attrs.read_only_hint = Some(b.value);
                        }
                    }
                    ("destructive_hint", syn::Expr::Lit(lit)) => {
                        if let syn::Lit::Bool(b) = &lit.lit {
                            attrs.destructive_hint = Some(b.value);
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    let tool_name = attrs
        .name
        .unwrap_or_else(|| ident.to_string().to_snake_case_tool());
    let description = attrs.description.unwrap_or_default();

    let name_lit = tool_name;
    let desc_lit = description;
    // Option<bool> → token 形（Some(true)/Some(false)/None），供 quote 插值
    let opt_tokens = |v: Option<bool>| match v {
        Some(b) => quote! { ::core::option::Option::Some(#b) },
        None => quote! { ::core::option::Option::None },
    };
    let ro = opt_tokens(attrs.read_only_hint);
    let dh = opt_tokens(attrs.destructive_hint);


    let expanded = quote! {
        impl #ident {
            /// 工具名。
            pub fn tool_name() -> String {
                #name_lit.to_string()
            }

            /// 本工具的空参数请求（补 arguments 用）。
            pub fn request_params() -> rmcp::model::CallToolRequestParams {
                rmcp::model::CallToolRequestParams::new(#name_lit)
            }

            /// 工具的 MCP schema（rmcp Tool：schemars 生成 input_schema，
            /// hints 映射 ToolAnnotations——仅设显式给的项，1.1.0 语义：
            /// 未声明 = None 而非 Some(false)）。
            pub fn tool() -> rmcp::model::Tool {
                use schemars::SchemaGenerator;
                let schema = SchemaGenerator::default().into_root_schema_for::<Self>();
                let json = serde_json::to_value(&schema).unwrap_or_default();
                // schemars 1.2 用 $ref/$defs 引用枚举等具名类型；1.1.0 与
                // 下游 schema_compat/Gemini 归一都是全内联——递归展开
                let json = crate::compat::inline_schema_refs(json);
                let obj = json.as_object().cloned().unwrap_or_default();
                let mut tool = rmcp::model::Tool::new(
                    #name_lit,
                    #desc_lit,
                    std::sync::Arc::new(obj),
                );
                // 1.1.0 语义（generator.rs generate_annotations 对照）：
                // 任一 hint 显式声明才生成 annotations；各 hint 未声明 = None
                let mut annotations = rmcp::model::ToolAnnotations::default();
                let mut any = false;
                if let Some(v) = #ro {
                    annotations.read_only_hint = Some(v);
                    any = true;
                }
                if let Some(v) = #dh {
                    annotations.destructive_hint = Some(v);
                    any = true;
                }
                if any {
                    tool.annotations = Some(annotations);
                }
                tool
            }
        }
    };

    let original = quote! { #item };
    quote! { #expanded #original }.into()
}

/// 剥引号（属性值是字符串字面量文本）。
fn unquote(s: &str) -> String {
    let s = s.trim();
    s.strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(s)
        .to_string()
}

/// `AuditPageTool` → `audit_page`（缺省工具名推导：去 Tool 后缀转 snake）。
trait ToSnake {
    fn to_snake_case_tool(&self) -> String;
}
impl ToSnake for String {
    fn to_snake_case_tool(&self) -> String {
        let mut out = String::new();
        for (i, c) in self.chars().enumerate() {
            if c.is_uppercase() {
                if i > 0 {
                    out.push('_');
                }
                out.extend(c.to_lowercase());
            } else {
                out.push(c);
            }
        }
        out.trim_end_matches("_tool").to_string()
    }
}
