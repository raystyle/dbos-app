use crate::handler::{McpHandler, parse_args};
use crate::util::userscript_store;
use rust_mcp_sdk::{
    macros,
    schema::{CallToolError, CallToolRequestParams, CallToolResult},
};
use std::path::PathBuf;

/// hvperv:manage_userscript — 油猴脚本盘上管理(browse_rs REQ #79 契约平移)。
///
/// 作用域:一个实例的持久 profile(`open_instance` 的 `profile` 参数)。
/// 引擎(clean-chrome)启动时读 `<profile>/Default/Userscripts/`,装改后
/// 重开实例(restart_browser 或 close+open)生效,按 `@match` 注入。
#[macros::mcp_tool(
    name = "manage_userscript",
    description = "Manages the userscripts (Tampermonkey-style .user.js) installed in an instance's persistent profile: install, list, enable, disable, remove, update, path. The browser injects them by @match; changes take effect after the browser restarts (restart_browser, or close_instance + open_instance with the same profile). Chrome only (not available on Firefox).",
    destructive_hint = false
)]
#[derive(Debug, ::serde::Deserialize, ::serde::Serialize, macros::JsonSchema)]
pub struct ManageUserscriptTool {
    /// The instance whose profile the scripts install into. Default: 'default'.
    pub instance_id: Option<String>,
    /// install: 1-5 absolute .user.js paths under the upload roots, or inline 'source'.
    /// update: exactly one path (or inline 'source'); other actions: none.
    pub files: Option<Vec<String>>,
    /// Inline userscript source (with or without the ==UserScript== header) instead of 'files'.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// A name for the inline source (default 'inline'); ignored with 'files'.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// What to do: install (default), list, enable, disable, remove, update, path.
    pub action: Option<UserscriptAction>,
    /// The script to enable/disable/remove/update/path: its id (or a unique
    /// id prefix, or its exact name).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub script: Option<String>,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, ::serde::Deserialize, ::serde::Serialize, macros::JsonSchema,
)]
pub enum UserscriptAction {
    #[serde(rename = "install")]
    Install,
    #[serde(rename = "list")]
    List,
    #[serde(rename = "enable")]
    Enable,
    #[serde(rename = "disable")]
    Disable,
    #[serde(rename = "remove")]
    Remove,
    #[serde(rename = "update")]
    Update,
    #[serde(rename = "path")]
    Path,
}

/// Most files one install takes.
const MAX_FILES: usize = 5;

impl ManageUserscriptTool {
    pub async fn handle(
        params: CallToolRequestParams,
        handler: &McpHandler,
    ) -> Result<CallToolResult, CallToolError> {
        let args: ManageUserscriptTool = parse_args(params)?;
        let action = args.action.unwrap_or(UserscriptAction::Install);
        let profile = instance_profile(handler, args.instance_id.as_deref())?;
        let roots = &handler.upload_roots;
        let result = match action {
            UserscriptAction::Install => args.install(&profile, roots)?,
            UserscriptAction::List => {
                userscript_store::list(&profile).map_err(CallToolError::from_message)?
            }
            UserscriptAction::Enable | UserscriptAction::Disable => {
                let enabled = action == UserscriptAction::Enable;
                userscript_store::set_enabled(&profile, args.script()?, enabled)
                    .map_err(CallToolError::from_message)?
            }
            UserscriptAction::Remove => userscript_store::remove(&profile, args.script()?)
                .map_err(CallToolError::from_message)?,
            UserscriptAction::Update => args.update(&profile, roots)?,
            UserscriptAction::Path => serde_json::json!(
                userscript_store::script_path(&profile, args.script()?)
                    .map_err(CallToolError::from_message)?
                    .display()
                    .to_string()
            ),
        };
        let body = serde_json::to_string_pretty(&result)
            .map_err(|e| CallToolError::from_message(e.to_string()))?;
        Ok(CallToolResult::text_content(vec![
            format!(
                "userscript {action:?} on profile {}\n{body}",
                profile.display()
            )
            .into(),
        ]))
    }

    fn script(&self) -> Result<&str, CallToolError> {
        self.script.as_deref().ok_or_else(|| {
            CallToolError::from_message(
                "'script' (id, id prefix or name) is required for this action",
            )
        })
    }

    /// install:upload-root-checked files, or the inline source.
    fn install(
        &self,
        profile: &std::path::Path,
        roots: &[PathBuf],
    ) -> Result<serde_json::Value, CallToolError> {
        if let Some(source) = &self.source {
            let stem = self.name.as_deref().unwrap_or("inline");
            return userscript_store::install_source(profile, source, stem)
                .map_err(CallToolError::from_message);
        }
        let files = self.checked_files(roots)?;
        userscript_store::install(profile, &files).map_err(CallToolError::from_message)
    }

    /// update:one upload-root-checked file, or the inline source, onto `script`.
    fn update(
        &self,
        profile: &std::path::Path,
        roots: &[PathBuf],
    ) -> Result<serde_json::Value, CallToolError> {
        let target = self.script()?.to_string();
        if let Some(source) = &self.source {
            let stem = self.name.as_deref().unwrap_or("inline");
            return userscript_store::update(profile, &target, source, stem)
                .map_err(CallToolError::from_message);
        }
        let files = self.checked_files(roots)?;
        let [file] = files.as_slice() else {
            return Err(CallToolError::from_message(
                "update takes exactly one file (or inline 'source')",
            ));
        };
        let src = std::fs::read_to_string(file)
            .map_err(|e| CallToolError::from_message(format!("read {}: {e}", file.display())))?;
        let stem = file
            .file_stem()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_default();
        userscript_store::update(profile, &target, &src, &stem).map_err(CallToolError::from_message)
    }

    /// The .user.js files to install: absolute, existing, under the upload
    /// roots once resolved (same discipline as upload_file: `..` and symlinks
    /// cannot leave them).
    fn checked_files(&self, roots: &[PathBuf]) -> Result<Vec<PathBuf>, CallToolError> {
        let files = self.files.as_deref().ok_or_else(|| {
            CallToolError::from_message("give 'files' (upload-root paths) or inline 'source'")
        })?;
        if files.is_empty() || files.len() > MAX_FILES {
            return Err(CallToolError::from_message(format!(
                "1 to {MAX_FILES} .user.js files, got {}",
                files.len()
            )));
        }
        let allowed = crate::handler::cdp_domains::input::upload_file::allowed_roots(roots);
        let mut checked = Vec::new();
        for path in files {
            let p = std::path::Path::new(path);
            if !p.is_absolute() {
                return Err(CallToolError::from_message(format!(
                    "'{path}' is not an absolute path"
                )));
            }
            let Ok(resolved) = std::fs::canonicalize(p) else {
                return Err(CallToolError::from_message(format!(
                    "'{path}' does not exist"
                )));
            };
            if !resolved.is_file() {
                return Err(CallToolError::from_message(format!(
                    "'{path}' is not a file"
                )));
            }
            if !allowed.iter().any(|root| resolved.starts_with(root)) {
                return Err(CallToolError::from_message(format!(
                    "'{path}' is outside the upload roots; start the server with --upload-root <dir> to allow another directory"
                )));
            }
            checked.push(resolved);
        }
        Ok(checked)
    }
}

/// The persistent profile directory of `instance_id` (default: 'default').
///
/// Errors when the instance does not exist or runs without a persistent
/// profile: userscripts live in the profile, so there is nowhere to install.
fn instance_profile(
    handler: &McpHandler,
    instance_id: Option<&str>,
) -> Result<PathBuf, CallToolError> {
    let id = instance_id.unwrap_or("default");
    let desc = handler
        .registry
        .list_descriptors()
        .into_iter()
        .find(|d| d.id == id)
        .ok_or_else(|| {
            CallToolError::from_message(format!(
                "Instance id '{id}' not found. Use 'list_instances' to discover instance IDs."
            ))
        })?;
    desc.profile_dir.ok_or_else(|| {
        CallToolError::from_message(format!(
            "Instance '{id}' has no persistent profile (attached or ephemeral). Open one with open_instance {{\"profile\": \"<name>\"}} to manage its userscripts."
        ))
    })
}
