//! hvperv:userscript(油猴脚本)盘上契约管理。
//!
//! 平移自 browse_rs `crates/browse-core/src/userscript_store.rs`(REQ #79,
//! 实装机与 clean-chrome 引擎 `UserscriptStore` 对账过):对
//! `<profile>/Default/Userscripts/` 的同构读写——安装、列表、启停、删除、
//! 换源、路径输出。引擎启动时读盘,装改后需重启浏览器生效
//! (restart_browser;桌面 spawn 形态下 close 后重开 instance)。
//!
//! id 与引擎 `MakeId` 同构:`SHA256("namespace@name")` 前 6 字节 hex。

use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};

/// 引擎侧 Userscripts 目录(Chrome profile 下的固定相对位)。
pub(crate) fn userscripts_root(profile: &Path) -> PathBuf {
    profile.join("Default").join("Userscripts")
}

/// 脚本 id:`SHA256("namespace@name")` 前 6 字节 hex,与引擎 `MakeId` 同构。
pub(crate) fn make_id(namespace: &str, name: &str) -> String {
    let mut h = sha2::Sha256::new();
    use sha2::Digest;
    h.update(format!("{namespace}@{name}"));
    h.finalize()
        .iter()
        .take(6)
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// `==UserScript==` 头解析结果(缺省语义:无 `@name` 用文件基名,
/// 无 `@namespace` 用 `"file"`)。
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ScriptMeta {
    /// 显示名(index 条目与 id 计入)。
    pub name: String,
    /// 命名空间(id 计入)。
    pub namespace: String,
    /// `@match` 列表。
    pub matches: Vec<String>,
    /// `@include` 列表。
    pub includes: Vec<String>,
    /// `@exclude` 列表。
    pub excludes: Vec<String>,
    /// `@connect` 列表(连域闸)。
    pub connects: Vec<String>,
    /// `@grant` 列表(显式授权面,含 unsafeWindow)。
    pub grants: Vec<String>,
    /// `@noframes`。
    pub noframes: bool,
    /// `@run-at`(引擎注入时机;meta 落盘,与引擎 CDP 写盘同构)。
    pub run_at: Option<String>,
    /// `@version`(引擎更新比较位;meta 落盘)。
    pub version: Option<String>,
    /// `@updateURL`(引擎更新检查源;meta 落盘为 `update-url` 键)。
    pub update_url: Option<String>,
}

/// 解析 `==UserScript==` 头;无头块时按全缺省 meta 返回(仍可安装,等于
/// 一段无匹配面的普通脚本)。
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
        let Some(rest) = t.strip_prefix("//") else {
            continue;
        };
        let rest = rest.trim_start();
        let Some(kv) = rest.strip_prefix('@') else {
            continue;
        };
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
            // 头拼写两形都收(@updateURL 驼峰 / @update-url 连字),meta 键统一 update-url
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

/// 剥头后的脚本体(头块连同收尾标记剔除;无头块返回原文)。
pub(crate) fn script_body(src: &str) -> &str {
    let Some(end) = src.find("==/UserScript==") else {
        return src;
    };
    let tail = &src[end + "==/UserScript==".len()..];
    // 收尾标记后的第一个换行剥掉,避免正文以空行起头
    tail.strip_prefix('\n').unwrap_or(tail)
}

/// 读 index;缺文件视为空册(首装),**存在但形坏必须报错**——半写的坏
/// 盘若被吞成空册,下一次写会把真册盖掉。
fn read_index(root: &Path) -> Result<Value, String> {
    let p = root.join("index.json");
    let Some(txt) = fs::read_to_string(&p).ok() else {
        return Ok(json!({"scripts": [], "version": 1}));
    };
    let v: Value = serde_json::from_str(&txt).map_err(|e| {
        format!(
            "{} is malformed: {e} (not overwritten; fix or delete it by hand)",
            p.display()
        )
    })?;
    if v["scripts"].as_array().is_none() {
        return Err(format!(
            "{} scripts is not an array (not overwritten)",
            p.display()
        ));
    }
    Ok(v)
}

/// 原子写 index:同目录临时文件写稳后 rename 覆盖——崩溃窗口不留半截
/// 真名文件(`fs::write` 直写的截断窗口会让下次读把坏盘当空册)。
fn write_index(root: &Path, idx: &Value) -> Result<(), String> {
    // 引擎写盘带顶层 version 键:旧册缺则补 1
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
    let s = serde_json::to_string_pretty(idx).map_err(|e| format!("index serialize: {e}"))?;
    fs::write(&tmp, &s).map_err(|e| format!("write {}: {e}", tmp.display()))?;
    fs::rename(&tmp, &p).map_err(|e| format!("rename onto {}: {e}", p.display()))
}

/// meta.json 键面与引擎 CDP 写盘(userscript_store.cc MetaToJson)同构:
/// 恒有 name/namespace/match/include/exclude/connect/noframes/grant,
/// 可选 run-at/update-url/version 缺省不落键;require/resource/download-url
/// 不入 meta——由脚本体保留的全文头携带。
fn meta_json(m: &ScriptMeta) -> Value {
    let mut v = json!({
        "name": m.name, "namespace": m.namespace,
        "match": m.matches, "include": m.includes, "exclude": m.excludes,
        "connect": m.connects, "noframes": m.noframes, "grant": m.grants,
    });
    let o = v
        .as_object_mut()
        .unwrap_or_else(|| unreachable!("json! literal is an object"));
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

/// 安装一段脚本体(source 全文,保留头):写 `scripts/<id>/{meta.json,
/// script.user.js}`(脚本体保留全文头——引擎要从头再读 require/resource 等),
/// index 条目 upsert(幂等重装覆盖源码与 meta,`enabled` 保留现值)。
pub(crate) fn install_source(profile: &Path, src: &str, stem: &str) -> Result<Value, String> {
    let root = userscripts_root(profile);
    fs::create_dir_all(&root).map_err(|e| format!("create {}: {e}", root.display()))?;
    let mut idx = read_index(&root)?;
    let scripts = idx["scripts"]
        .as_array_mut()
        .ok_or("index.json scripts is not an array")?;
    let m = parse_header(src, stem);
    let id = make_id(&m.namespace, &m.name);
    let dir = root.join("scripts").join(&id);
    fs::create_dir_all(&dir).map_err(|e| format!("create {}: {e}", dir.display()))?;
    let meta_s =
        serde_json::to_string(&meta_json(&m)).map_err(|e| format!("meta serialize: {e}"))?;
    fs::write(dir.join("meta.json"), &meta_s).map_err(|e| format!("write meta: {e}"))?;
    fs::write(dir.join("script.user.js"), src).map_err(|e| format!("write script body: {e}"))?;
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
    let out = json!({"id": id, "name": entry["name"].clone(), "namespace": entry["namespace"].clone(),
        "enabled": entry["enabled"].clone(), "position": entry["position"].clone(), "replaced": replaced});
    write_index(&root, &idx)?;
    Ok(json!({"installed": [out], "root": root}))
}

/// 安装一个或多个 `.user.js` 文件。
pub(crate) fn install(profile: &Path, files: &[PathBuf]) -> Result<Value, String> {
    let mut out = Vec::new();
    for f in files {
        let src = fs::read_to_string(f).map_err(|e| format!("read {}: {e}", f.display()))?;
        let stem = f
            .file_stem()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_default();
        let r = install_source(profile, &src, &stem)?;
        if let Some(arr) = r["installed"].as_array() {
            out.extend(arr.iter().cloned());
        }
    }
    Ok(json!({"installed": out, "root": userscripts_root(profile)}))
}

/// 定位条目(id 前缀或全名匹配)下标;找不到报带候选提示的错误。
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
        "script {id_or_name:?} not found or ambiguous ({} candidates); installed:\n{}",
        hit_idx.len(),
        names.join("\n")
    ))
}

/// 列表:对读 index.json。
pub(crate) fn list(profile: &Path) -> Result<Value, String> {
    let root = userscripts_root(profile);
    let idx = read_index(&root)?;
    Ok(json!({"root": root, "scripts": idx["scripts"].clone()}))
}

/// 启停一个脚本(改 index 条目 `enabled`)。
pub(crate) fn set_enabled(
    profile: &Path,
    id_or_name: &str,
    enabled: bool,
) -> Result<Value, String> {
    let root = userscripts_root(profile);
    let mut idx = read_index(&root)?;
    let scripts = idx["scripts"]
        .as_array_mut()
        .ok_or("index.json scripts is not an array")?;
    let i = find_entry(scripts, id_or_name)?;
    scripts[i]["enabled"] = json!(enabled);
    let e = scripts[i].clone();
    write_index(&root, &idx)?;
    Ok(e)
}

/// 删除一个脚本:index 条目与 `scripts/<id>/` 目录同删。
pub(crate) fn remove(profile: &Path, id_or_name: &str) -> Result<Value, String> {
    let root = userscripts_root(profile);
    let mut idx = read_index(&root)?;
    let scripts = idx["scripts"]
        .as_array_mut()
        .ok_or("index.json scripts is not an array")?;
    let i = find_entry(scripts, id_or_name)?;
    // 先删目录后写 index:目录删失败时条目仍在册,可重试;反序会留下
    // 「条目已无、目录残留」的幻影态
    let dir = root
        .join("scripts")
        .join(scripts[i]["id"].as_str().unwrap_or_default());
    if dir.exists() {
        fs::remove_dir_all(&dir).map_err(|e| format!("remove {}: {e}", dir.display()))?;
    }
    let e = scripts.remove(i);
    // position 重排(引擎按序装载)
    for (n, s) in scripts.iter_mut().enumerate() {
        s["position"] = json!(n);
    }
    write_index(&root, &idx)?;
    Ok(e)
}

/// 同 id 换源:以新内容重写 meta 与脚本体(name/namespace 由新头决定,
/// id 随之;若 id 漂移视为新装+旧删的原子组合)。
pub(crate) fn update(
    profile: &Path,
    id_or_name: &str,
    src: &str,
    stem: &str,
) -> Result<Value, String> {
    // 先解析新源再动旧:源解析失败不动在册脚本一步
    let m = parse_header(src, stem);
    let new_id = make_id(&m.namespace, &m.name);
    let root = userscripts_root(profile);
    let old = {
        let idx = read_index(&root)?;
        let scripts = idx["scripts"]
            .as_array()
            .ok_or("index.json scripts is not an array")?;
        scripts[find_entry(scripts, id_or_name)?].clone()
    };
    let old_id = old["id"].as_str().unwrap_or_default().to_string();
    let installed = install_source(profile, src, stem)?;
    let removed = if new_id != old_id {
        Some(remove(profile, &old_id)?)
    } else {
        None
    };
    Ok(
        json!({"removed": removed, "installed": installed["installed"], "id_moved": new_id != old_id}),
    )
}

/// 输出脚本体文件路径(编辑入口:改后 `update` 同 id 回写或直接编辑该文件)。
pub(crate) fn script_path(profile: &Path, id_or_name: &str) -> Result<PathBuf, String> {
    let root = userscripts_root(profile);
    let idx = read_index(&root)?;
    let scripts = idx["scripts"]
        .as_array()
        .ok_or("index.json scripts is not an array")?;
    let e = &scripts[find_entry(scripts, id_or_name)?];
    let dir = root
        .join("scripts")
        .join(e["id"].as_str().unwrap_or_default());
    if dir.join("script.user.js").exists() {
        Ok(dir.join("script.user.js"))
    } else {
        Err(format!(
            "no script.user.js under {} (missing on disk)",
            dir.display()
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_meta_when_making_id_then_engine_shape() {
        let id = make_id("browse-repro", "gmxhr-cors-repro");
        assert_eq!(id.len(), 12);
        assert!(id.chars().all(|c| c.is_ascii_hexdigit()));
        // 实装机对账过的实值(在册探针)
        assert_eq!(make_id("file", "gm-bridge probe"), "95bc31b2ef12");
    }

    #[test]
    fn given_header_when_parsing_then_all_keys_and_defaults() {
        let src = "// ==UserScript==\n// @name  t1 \n// @namespace ns\n// @version 2.3\n// @match http://a/*\n// @connect 127.0.0.1\n// @grant GM_xmlhttpRequest\n// @grant unsafeWindow\n// @noframes\n// @run-at document-start\n// @updateURL http://u/x.user.js\n// ==/UserScript==\nbody();\n";
        let m = parse_header(src, "stem");
        assert_eq!((m.name.as_str(), m.namespace.as_str()), ("t1", "ns"));
        assert_eq!(m.matches, ["http://a/*"]);
        assert_eq!(m.connects, ["127.0.0.1"]);
        assert_eq!(m.grants, ["GM_xmlhttpRequest", "unsafeWindow"]);
        assert!(m.noframes);
        assert_eq!(m.run_at.as_deref(), Some("document-start"));
        assert_eq!(m.version.as_deref(), Some("2.3"));
        assert_eq!(m.update_url.as_deref(), Some("http://u/x.user.js"));
        assert_eq!(script_body(src), "body();\n");

        let d = parse_header("no header", "stem");
        assert_eq!((d.name.as_str(), d.namespace.as_str()), ("stem", "file"));
        assert!(d.version.is_none() && d.update_url.is_none());
        assert_eq!(script_body("no header"), "no header");
    }

    #[test]
    fn given_meta_when_writing_then_json_matches_engine_keyface() {
        let m = parse_header(
            "// ==UserScript==\n// @name mv\n// @namespace ns\n// @version 3.1\n// @run-at document-end\n// @updateURL http://u/v.user.js\n// @match http://a/*\n// ==/UserScript==\n",
            "s",
        );
        let j = meta_json(&m);
        assert_eq!(j["name"], "mv");
        assert_eq!(j["namespace"], "ns");
        assert_eq!(j["run-at"], "document-end");
        assert_eq!(j["update-url"], "http://u/v.user.js");
        assert_eq!(j["version"], "3.1");
        let bare = meta_json(&parse_header(
            "// ==UserScript==\n// @name b\n// ==/UserScript==\n",
            "s",
        ));
        for k in ["run-at", "update-url", "version"] {
            assert!(bare.get(k).is_none(), "absent keys stay out: {k}");
        }
    }

    #[test]
    fn given_script_when_managed_then_install_list_toggle_remove_roundtrip() {
        let tmp = std::env::temp_dir().join(format!("us-store-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let js = tmp.join("a.user.js");
        fs::create_dir_all(&tmp).unwrap();
        let src = "// ==UserScript==\n// @name a\n// @version 1.2\n// @match http://x/*\n// @grant GM_setValue\n// ==/UserScript==\nrun();";
        fs::write(&js, src).unwrap();

        let r = install(&tmp, std::slice::from_ref(&js)).unwrap();
        let id = r["installed"][0]["id"].as_str().unwrap().to_string();
        assert_eq!(r["installed"][0]["replaced"], false);
        // meta 落盘带 grant
        let meta = fs::read_to_string(
            tmp.join("Default/Userscripts/scripts")
                .join(&id)
                .join("meta.json"),
        )
        .unwrap();
        assert!(meta.contains("GM_setValue"));

        // 列表
        let l = list(&tmp).unwrap();
        assert_eq!(l["scripts"].as_array().unwrap().len(), 1);

        // 幂等重装保留 enabled 现值
        set_enabled(&tmp, &id, false).unwrap();
        let r2 = install(&tmp, std::slice::from_ref(&js)).unwrap();
        assert_eq!(r2["installed"][0]["replaced"], true);
        assert_eq!(r2["installed"][0]["enabled"], false);

        // 路径 + 删除
        assert!(script_path(&tmp, "a").unwrap().ends_with("script.user.js"));
        remove(&tmp, &id).unwrap();
        assert!(
            list(&tmp).unwrap()["scripts"]
                .as_array()
                .unwrap()
                .is_empty()
        );

        // update:id 漂移 = 新装+旧删
        let js2 = tmp.join("b.user.js");
        fs::write(
            &js2,
            "// ==UserScript==\n// @name b\n// ==/UserScript==\nb();",
        )
        .unwrap();
        install(&tmp, std::slice::from_ref(&js)).unwrap();
        let u = update(
            &tmp,
            "a",
            "// ==UserScript==\n// @name b\n// ==/UserScript==\nb();",
            "b",
        )
        .unwrap();
        assert_eq!(u["id_moved"], true);
        assert!(find_entry(list(&tmp).unwrap()["scripts"].as_array().unwrap(), "a").is_err());
        let _ = fs::remove_dir_all(&tmp);
    }
}
