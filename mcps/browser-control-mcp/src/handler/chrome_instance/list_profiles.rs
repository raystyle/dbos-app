use crate::compat::{
    macros,
    schema::{CallToolError, CallToolRequestParams, CallToolResult},
};

/// hvperv:list_profiles — 遍历持久浏览器 profile 存储
/// (`%LOCALAPPDATA%\bcm-profiles`,open_instance 的 `profile` 参数按名取用)。
#[macros::mcp_tool(
    name = "list_profiles",
    description = "Lists the stored persistent browser profiles (name, path, last modified) that open_instance's 'profile' argument can reuse. Open one with {\"profile\": \"<name>\"}; a new name creates it on first use.",
    read_only_hint = true
)]
#[derive(Debug, ::serde::Deserialize, ::serde::Serialize, macros::JsonSchema)]
pub struct ListProfilesTool {}

impl ListProfilesTool {
    pub async fn handle(
        _params: CallToolRequestParams,
        _handler: &crate::handler::McpHandler,
    ) -> Result<CallToolResult, CallToolError> {
        let rows: Vec<serde_json::Value> = crate::util::profile_store::list_stored()
            .into_iter()
            .map(|p| {
                serde_json::json!({
                    "name": p.name,
                    "path": p.path,
                    "modified": p.modified,
                })
            })
            .collect();
        let count = rows.len();
        let mut reply = serde_json::json!({
            "profiles": rows,
            "root": crate::util::profile_store::profiles_root(),
            "count": count,
        });
        if count == 0 {
            reply["hint"] = serde_json::json!(
                "No stored profiles yet. open_instance with {\"profile\": \"<name>\"} creates one; its logins, cookies and extensions persist across restarts."
            );
        }
        Ok(crate::compat::text_content(vec![
            serde_json::to_string_pretty(&reply)
                .map_err(|e| CallToolError::from_message(e.to_string()))?
                .into(),
        ]))
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn profile_names_are_sanitized() {
        // sanitize 是 list/open 共用的守门:名字带路径分隔符直接拒
        assert!(crate::util::profile_store::sanitize_profile_name("a/b").is_err());
        assert!(crate::util::profile_store::sanitize_profile_name("lab").is_ok());
    }
}
