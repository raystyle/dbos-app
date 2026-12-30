//! hvperv:持久浏览器 profile 存储。
//!
//! 每个命名 profile = 登录用户 home 下的一个 Chrome user-data-dir
//! (`%LOCALAPPDATA%\bcm-profiles\<name>`),open_instance 按名取用:登录态、
//! cookies、扩展跨实例/跨重启保留。`list_profiles` 遍历本存储。
//!
//! 服务(session 0)形态下 profile 必须落在桌面登录用户的目录里(服务自己的
//! temp 用户不可写),目录解析走 [`crate::util::windows_desktop::profiles_root`]。

use std::path::PathBuf;

/// profile 名合法字符:字母数字与 `-`、`_`、`.`。禁路径分隔符与遍历,
/// 长度上限 64(目录名友好,也足够表达)。
pub(crate) fn sanitize_profile_name(name: &str) -> Result<String, String> {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return Err("profile name is empty".to_string());
    }
    if trimmed.len() > 64 {
        return Err("profile name is longer than 64 characters".to_string());
    }
    if trimmed.starts_with('.') {
        return Err("profile name must not start with '.'".to_string());
    }
    if !trimmed
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    {
        return Err(format!(
            "profile name '{trimmed}' may only contain letters, digits, '-', '_' and '.'"
        ));
    }
    Ok(trimmed.to_string())
}

/// profiles 根目录:优先登录用户(桌面会话)的 home;取不到回退当前进程的
/// LOCALAPPDATA(以用户身份前台跑 server 的常态),再回退 temp。
pub(crate) fn profiles_root() -> PathBuf {
    #[cfg(windows)]
    {
        if let Some(root) = crate::util::windows_desktop::profiles_root() {
            return root;
        }
    }
    if let Some(local) = std::env::var_os("LOCALAPPDATA") {
        if !local.is_empty() {
            return PathBuf::from(local).join("bcm-profiles");
        }
    }
    std::env::temp_dir().join("bcm-profiles")
}

/// 命名 profile 的 user-data-dir(不创建;Chrome 自建)。
pub(crate) fn profile_dir(name: &str) -> Result<PathBuf, String> {
    let name = sanitize_profile_name(name)?;
    Ok(profiles_root().join(name))
}

/// 一个已存储的 profile(目录存在才算)。
pub(crate) struct StoredProfile {
    pub name: String,
    pub path: PathBuf,
    /// 目录最后修改时间(RFC 3339)。
    pub modified: Option<String>,
}

/// 遍历已存储的 profiles(按名排序)。根目录不存在 = 空(还没建过任何 profile)。
pub(crate) fn list_stored() -> Vec<StoredProfile> {
    let root = profiles_root();
    let Ok(entries) = std::fs::read_dir(&root) else {
        return Vec::new();
    };
    let mut out: Vec<StoredProfile> = entries
        .flatten()
        .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().into_owned();
            let modified = e.metadata().and_then(|m| m.modified()).ok().map(|t| {
                // RFC 3339(UTC):辨识"上次用到哪个 profile"够了
                chrono::DateTime::<chrono::Utc>::from(t)
                    .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
            });
            Some(StoredProfile {
                name,
                path: e.path(),
                modified,
            })
        })
        .collect();
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_valid_name_when_sanitizing_then_kept() {
        assert_eq!(sanitize_profile_name("ida-lab").unwrap(), "ida-lab");
        assert_eq!(sanitize_profile_name(" p2._1 ").unwrap(), "p2._1");
    }

    #[test]
    fn given_path_chars_when_sanitizing_then_rejected() {
        for bad in ["", "  ", "..", "a/b", "a\\b", "a b", ".hidden", "名字"] {
            assert!(sanitize_profile_name(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn given_long_name_when_sanitizing_then_rejected() {
        assert!(sanitize_profile_name(&"a".repeat(65)).is_err());
        assert!(sanitize_profile_name(&"a".repeat(64)).is_ok());
    }

    /// profile 名不可逃出存储根(遍历/分隔符在 sanitize 已拒)。
    #[test]
    fn given_name_when_resolving_then_under_profiles_root() {
        let dir = profile_dir("lab").unwrap();
        assert!(dir.ends_with("lab"));
        assert!(dir.parent().is_some());
        assert!(profile_dir("../escape").is_err());
    }
}
