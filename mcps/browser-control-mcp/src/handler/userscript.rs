//! 油猴脚本管理（browse_rs userscript_store 同构移植，dbos-app 增强）。
//!
//! 引擎（clean-chrome 155+）内置油猴运行时：`<profile>/Default/Userscripts/`
//! 下的 `.user.js` 按 `@match` 在导航后自动注入，GM_* 全家可用。本模块只做
//! 置场：安装/列表/启停/删除，**不手构 store JSON 之外的任何形态**——id 与
//! 引擎 `MakeId` 同构（`SHA256("namespace@name")` 前 6 字节 hex）。
//!
//! 判例（browse_rs 评审沉淀，随源码继承）：
//! - index.json 存在但形坏必须报错（吞成空册会把真册覆盖）
//! - index 原子写：同目录 tmp 写稳后 rename（崩溃窗口不留半截）
//! - remove 先删目录后写 index（反序留幻影态）
//! - install 后需引擎重启生效（引擎启动时读盘）

use std::path::{Path, PathBuf};

use rust_mcp_sdk::{
    macros,
    schema::{CallToolError, CallToolRequestParams, CallToolResult},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::handler::McpHandler;

// ---------------------------------------------------------------------------
// 盘上契约（与 browse_rs crates/browse-core/src/userscript_store.rs 同构）
// ---------------------------------------------------------------------------

/// 引擎侧 Userscripts 目录（Chrome profile 下的固定相对位）。
pub(crate) fn userscripts_root(profile: &Path) -> PathBuf {
    profile.join("Default").join("Userscripts")
}

/// 脚本 id：`SHA256("namespace@name")` 前 6 字节 hex，与引擎 `MakeId` 同构。
pub(crate) fn make_id(namespace: &str, name: &str) -> String {
    let mut h = Sha256::new();
    h.update(format!("{namespace}@{name}"));
    h.finalize()
        .iter()
        .take(6)
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// `==UserScript==` 头解析结果（无 `@name` 用文件基名，无 `@namespace` 用 `"file"`）。
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ScriptMeta {
    pub name: String,
    pub namespace: String,
    pub matches: Vec<String>,
    pub includes: Vec<String>,
    pub excludes: Vec<String>,
    pub connects: Vec<String>,
    pub grants: Vec<String>,
    pub noframes: bool,
    pub run_at: Option<String>,
    pub version: Option<String>,
    pub update_url: Option<String>,
}

/// 解析 `==UserScript==` 头；无头块时按全缺省 meta 返回。
pub(crate) fn parse_header(src: &str, file_stem: &str) -> ScriptMeta {
    let mut m = ScriptMeta {
        name: file_stem.to_string(),
        namespace: "file".to_string(),
        matches: Vec::new(),
        includes: Vec::new(),
        excludes: Vec::new(),
        connects: Vec::new(),
        grants: Vec::new(),
        noframes: false,
        run_at: None,
        version: None,
        update_url: None,
    };
    let Some(block) = header_block(src) else {
        return m;
    };
    for line in block.lines() {
        let t = line.trim_start_matches([' ', '\t']).trim();
        let Some(rest) = t.strip_prefix("//") else { continue };
        let rest = rest.trim_start();
        let Some(kv) = rest.strip_prefix('@') else { continue };
        let (k, v) = match kv.split_once(char::is_whitespace) {
            Some((k, v)) => (k, v.trim()),
            None => (kv, ""),
        };
        match k {
            "name" => m.name = v.to_string(),
            "namespace" => m.namespace = v.to_string(),
            "match" => m.matches.push(v.to_string()),
            "include" => m.includes.push(v.to_string()),
            "exclude" => m.excludes.push(v.to_string()),
            "connect" => m.connects.push(v.to_string()),
            "grant" => m.grants.push(v.to_string()),
            "noframes" => m.noframes = true,
            "run-at" => m.run_at = Some(v.to_string()),
            "version" => m.version = Some(v.to_string()),
            _ if k.eq_ignore_ascii_case("updateurl") || k.eq_ignore_ascii_case("update-url") => {
                m.update_url = Some(v.to_string())
            }
            _ => {}
        }
    }
    m
}

fn header_block(src: &str) -> Option<&str> {
    let start = src.find("==UserScript==")?;
    let end = src[start..].find("==/UserScript==")? + start;
    Some(&src[start..end])
}

/// 读 index；缺文件视为空册，**存在但形坏必须报错**（吞错会覆盖真册）。
fn read_index(root: &Path) -> Result<Value, String> {
    let p = root.join("index.json");
    let Some(txt) = std::fs::read_to_string(&p).ok() else {
        return Ok(json!({"scripts": [], "version": 1}));
    };
    let v: Value = serde_json::from_str(&txt)
        .map_err(|e| format!("{} 形坏: {e}(不覆盖;手工修复或删除该文件重来)", p.display()))?;
    if v["scripts"].as_array().is_none() {
        return Err(format!("{} scripts 非数组(不覆盖)", p.display()));
    }
    Ok(v)
}

/// 原子写 index：tmp 写稳后 rename 覆盖。
fn write_index(root: &Path, idx: &Value) -> Result<(), String> {
    let stamped;
    let idx = if idx["version"].is_null() {
        let mut v = idx.clone();
        v["version"] = json!(1);
        stamped = v;
        &stamped
    } else {
        idx
    };
    let p = root.join("index.json");
    let tmp = root.join("index.json.tmp");
    let s = serde_json::to_string_pretty(idx).map_err(|e| format!("index 序列化失败: {e}"))?;
    std::fs::write(&tmp, &s).map_err(|e| format!("写 {} 失败: {e}", tmp.display()))?;
    std::fs::rename(&tmp, &p).map_err(|e| format!("落 {} 失败: {e}", p.display()))
}

/// meta.json 键面与引擎 CDP 写盘（userscript_store.cc MetaToJson）同构。
fn meta_json(m: &ScriptMeta) -> Value {
    let mut v = json!({
        "name": m.name, "namespace": m.namespace,
        "match": m.matches, "include": m.includes, "exclude": m.excludes,
        "connect": m.connects, "noframes": m.noframes, "grant": m.grants,
    });
    let o = v.as_object_mut().expect("json! 字面量必是对象");
    if let Some(ra) = &m.run_at {
        o.insert("run-at".into(), json!(ra));
    }
    if let Some(u) = &m.update_url {
        o.insert("update-url".into(), json!(u));
    }
    if let Some(ver) = &m.version {
        o.insert("version".into(), json!(ver));
    }
    v
}

/// 安装 `.user.js` 批：写 `scripts/<id>/{meta.json, script.user.js}`（脚本体
/// **保留全文头**——引擎从头再读 require/resource），index 条目 upsert
/// （幂等重装覆盖源码与 meta，`enabled` 保留现值）。
pub(crate) fn install(profile: &Path, files: &[PathBuf]) -> Result<Value, String> {
    let root = userscripts_root(profile);
    std::fs::create_dir_all(&root).map_err(|e| format!("建 {} 失败: {e}", root.display()))?;
    let mut idx = read_index(&root)?;
    let scripts = idx["scripts"]
        .as_array_mut()
        .ok_or("index.json scripts 非数组")?;
    let mut out = Vec::new();
    for f in files {
        let src = std::fs::read_to_string(f).map_err(|e| format!("读 {} 失败: {e}", f.display()))?;
        let stem = f
            .file_stem()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_default();
        let m = parse_header(&src, &stem);
        let id = make_id(&m.namespace, &m.name);
        let dir = root.join("scripts").join(&id);
        std::fs::create_dir_all(&dir).map_err(|e| format!("建 {} 失败: {e}", dir.display()))?;
        let meta_s = serde_json::to_string(&meta_json(&m))
            .map_err(|e| format!("meta 序列化失败: {e}"))?;
        std::fs::write(dir.join("meta.json"), &meta_s).map_err(|e| format!("写 meta 失败: {e}"))?;
        std::fs::write(dir.join("script.user.js"), &src)
            .map_err(|e| format!("写脚本体失败: {e}"))?;
        let existing = scripts
            .iter()
            .position(|e| e["id"].as_str() == Some(id.as_str()));
        let replaced = existing.is_some();
        let entry = match existing {
            Some(i) => {
                scripts[i]["name"] = json!(m.name);
                scripts[i]["namespace"] = json!(m.namespace);
                scripts[i].clone()
            }
            None => {
                let position = scripts.len();
                let e = json!({"id": id, "name": m.name, "namespace": m.namespace, "enabled": true, "position": position});
                scripts.push(e.clone());
                e
            }
        };
        out.push(json!({"id": id, "name": entry["name"].clone(), "namespace": entry["namespace"].clone(),
            "enabled": entry["enabled"].clone(), "position": entry["position"].clone(), "replaced": replaced}));
    }
    write_index(&root, &idx)?;
    Ok(json!({"installed": out, "root": root, "note": "install 后需重启浏览器实例生效（引擎启动时读盘）"}))
}

/// 定位条目（id 全名/前缀或 name 匹配）下标。
fn find_entry(scripts: &[Value], id_or_name: &str) -> Result<usize, String> {
    if let Some(i) = scripts
        .iter()
        .position(|e| e["id"].as_str() == Some(id_or_name))
    {
        return Ok(i);
    }
    if let Some(i) = scripts
        .iter()
        .position(|e| e["name"].as_str() == Some(id_or_name))
    {
        return Ok(i);
    }
    let hit_idx: Vec<usize> = scripts
        .iter()
        .enumerate()
        .filter(|(_, e)| {
            e["id"]
                .as_str()
                .is_some_and(|id| id.starts_with(id_or_name))
                || e["name"]
                    .as_str()
                    .is_some_and(|n| n.starts_with(id_or_name))
        })
        .map(|(i, _)| i)
        .collect();
    if hit_idx.len() == 1 {
        return Ok(hit_idx[0]);
    }
    let names: Vec<String> = scripts
        .iter()
        .filter_map(|e| {
            e["id"]
                .as_str()
                .map(|id| format!("{id} {}", e["name"].as_str().unwrap_or("")))
        })
        .collect();
    Err(format!(
        "未命中或歧义脚本 {id_or_name:?}(候选 {} 条);在册:\n{}",
        hit_idx.len(),
        names.join("\n")
    ))
}

/// 列表。
pub(crate) fn list(profile: &Path) -> Result<Value, String> {
    let root = userscripts_root(profile);
    let idx = read_index(&root)?;
    Ok(json!({"root": root, "scripts": idx["scripts"].clone()}))
}

/// 启停一个脚本（改 index 条目 `enabled`；重启后生效）。
pub(crate) fn set_enabled(profile: &Path, id_or_name: &str, enabled: bool) -> Result<Value, String> {
    let root = userscripts_root(profile);
    let mut idx = read_index(&root)?;
    let scripts = idx["scripts"]
        .as_array_mut()
        .ok_or("index.json scripts 非数组")?;
    let i = find_entry(scripts, id_or_name)?;
    scripts[i]["enabled"] = json!(enabled);
    let e = scripts[i].clone();
    write_index(&root, &idx)?;
    Ok(e)
}

/// 删除一个脚本：先删目录后写 index（反序留幻影态判例）。
pub(crate) fn remove(profile: &Path, id_or_name: &str) -> Result<Value, String> {
    let root = userscripts_root(profile);
    let mut idx = read_index(&root)?;
    let scripts = idx["scripts"]
        .as_array_mut()
        .ok_or("index.json scripts 非数组")?;
    let i = find_entry(scripts, id_or_name)?;
    let dir = root
        .join("scripts")
        .join(scripts[i]["id"].as_str().unwrap_or_default());
    if dir.exists() {
        std::fs::remove_dir_all(&dir).map_err(|e2| format!("删 {} 失败: {e2}", dir.display()))?;
    }
    let e = scripts.remove(i);
    for (n, s) in scripts.iter_mut().enumerate() {
        s["position"] = json!(n);
    }
    write_index(&root, &idx)?;
    Ok(e)
}

// ---------------------------------------------------------------------------
// profile 解析：命名 profile（profile_store）或托管实例的盘上目录
// ---------------------------------------------------------------------------

async fn resolve_profile_dir(handler: &McpHandler, profile: Option<&str>) -> Result<PathBuf, String> {
    if let Some(name) = profile {
        let dir = crate::util::profile_store::profile_dir(name)?;
        if !dir.exists() {
            return Err(format!(
                "profile {name:?} 不存在({});先让浏览器以该 profile 启动一次",
                dir.display()
            ));
        }
        return Ok(dir);
    }
    // 缺省：托管实例（default）的盘上 profile 目录
    let mgr = handler.default_session.chrome_manager.lock().await;
    mgr.profile_dir()
        .await
        .ok_or_else(|| "当前浏览器实例无盘上 profile(ephemeral?)——显式传 profile 名".to_string())
}

fn text_ok(v: Value) -> CallToolResult {
    CallToolResult::text_content(vec![serde_json::to_string_pretty(&v).unwrap_or_default().into()])
}

fn err<E: std::fmt::Display>(e: E) -> CallToolError {
    CallToolError::from_message(e.to_string())
}

// ---------------------------------------------------------------------------
// MCP 工具四件
// ---------------------------------------------------------------------------

#[macros::mcp_tool(
    name = "install_userscripts",
    description = "安装油猴脚本(.user.js 文件路径批)进浏览器 profile 的引擎脚本区;头解析// ==UserScript==(@name/@namespace/@match/@grant...),id 与引擎同构,幂等重装覆盖。需重启浏览器实例生效。Chrome only (not available on Firefox).",
    destructive_hint = false
)]
#[derive(Debug, ::serde::Deserialize, ::serde::Serialize, macros::JsonSchema)]
pub struct InstallUserscriptsTool {
    /// .user.js 文件路径批(容器内路径)
    pub files: Vec<String>,
    /// 命名 profile;缺省=当前托管实例的 profile
    pub profile: Option<String>,
}

impl InstallUserscriptsTool {
    pub async fn handle(
        params: CallToolRequestParams,
        handler: &McpHandler,
    ) -> Result<CallToolResult, CallToolError> {
        let args: InstallUserscriptsTool = crate::handler::parse_args(params)?;
        let dir = resolve_profile_dir(handler, args.profile.as_deref()).await.map_err(err)?;
        let files: Vec<PathBuf> = args.files.iter().map(PathBuf::from).collect();
        let v = install(&dir, &files).map_err(err)?;
        Ok(text_ok(v))
    }
}

#[macros::mcp_tool(
    name = "list_userscripts",
    description = "列出浏览器 profile 已安装的油猴脚本(id/name/namespace/enabled/position)。Chrome only (not available on Firefox).",
    read_only_hint = true
)]
#[derive(Debug, ::serde::Deserialize, ::serde::Serialize, macros::JsonSchema)]
pub struct ListUserscriptsTool {
    /// 命名 profile;缺省=当前托管实例的 profile
    pub profile: Option<String>,
}

impl ListUserscriptsTool {
    pub async fn handle(
        params: CallToolRequestParams,
        handler: &McpHandler,
    ) -> Result<CallToolResult, CallToolError> {
        let args: ListUserscriptsTool = crate::handler::parse_args(params)?;
        let dir = resolve_profile_dir(handler, args.profile.as_deref()).await.map_err(err)?;
        let v = list(&dir).map_err(err)?;
        Ok(text_ok(v))
    }
}

#[macros::mcp_tool(
    name = "set_userscript_enabled",
    description = "启/停一个油猴脚本(id 前缀或 name 匹配);需重启浏览器实例生效。Chrome only (not available on Firefox).",
    destructive_hint = false
)]
#[derive(Debug, ::serde::Deserialize, ::serde::Serialize, macros::JsonSchema)]
pub struct SetUserscriptEnabledTool {
    /// 脚本 id(前缀可)或 name
    pub id_or_name: String,
    /// true=启用 false=停用
    pub enabled: bool,
    /// 命名 profile;缺省=当前托管实例的 profile
    pub profile: Option<String>,
}

impl SetUserscriptEnabledTool {
    pub async fn handle(
        params: CallToolRequestParams,
        handler: &McpHandler,
    ) -> Result<CallToolResult, CallToolError> {
        let args: SetUserscriptEnabledTool = crate::handler::parse_args(params)?;
        let dir = resolve_profile_dir(handler, args.profile.as_deref()).await.map_err(err)?;
        let v = set_enabled(&dir, &args.id_or_name, args.enabled).map_err(err)?;
        Ok(text_ok(v))
    }
}

#[macros::mcp_tool(
    name = "remove_userscript",
    description = "删除一个油猴脚本(目录与册条目同删;id 前缀或 name 匹配);需重启浏览器实例生效。Chrome only (not available on Firefox).",
    destructive_hint = true
)]
#[derive(Debug, ::serde::Deserialize, ::serde::Serialize, macros::JsonSchema)]
pub struct RemoveUserscriptTool {
    /// 脚本 id(前缀可)或 name
    pub id_or_name: String,
    /// 命名 profile;缺省=当前托管实例的 profile
    pub profile: Option<String>,
}

impl RemoveUserscriptTool {
    pub async fn handle(
        params: CallToolRequestParams,
        handler: &McpHandler,
    ) -> Result<CallToolResult, CallToolError> {
        let args: RemoveUserscriptTool = crate::handler::parse_args(params)?;
        let dir = resolve_profile_dir(handler, args.profile.as_deref()).await.map_err(err)?;
        let v = remove(&dir, &args.id_or_name).map_err(err)?;
        Ok(text_ok(v))
    }
}
