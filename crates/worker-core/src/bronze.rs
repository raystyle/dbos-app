//! bronze 直写湖写链（v2 第③步，dbos-native-v2 裁决）。
//!
//! Rust worker 侧：行集 → Parquet（Polars 判例——fleet 已有 0.55.2
//! workspace 依赖）→ R2 staging 键 → bronze_lake.py（PyIceberg 0.12）
//! 信封化 + append commit。Rust 不做 Iceberg 主写（iceberg-rust
//! append-only 不足以主写判例，.research/dbos-native-v2）。
//!
//! 幂等语义（语义映射表判例）：
//! - staging 键 = bronze-staging/<table>/<batch_id>.parquet（确定性——
//!   同批重写同键，覆盖而非堆积）
//! - bronze_lake.py 写前 _batch_id 预查（同批已 commit 跳过）
//! - 外壳调用本身在 DBOS step 内（at-least-once，两层吸收）
//!
//! 崩溃一致性（v2-bronze-direct-write 验收判据）：
//! - 上传 staging 前杀 → 无痕（step 重放重做）
//! - 上传后 commit 前杀 → staging 孤儿文件（无害，重放同键覆盖）
//! - commit 后 checkpoint 前杀 → step 重放，_batch_id 预查跳过 → 收敛

use std::path::PathBuf;

use polars::prelude::*;

use crate::config::R2Config;
use crate::r2::{build_store, put_bytes};

/// 行集 → Parquet 字节（schema 从首行推断；空行集返回 None——空批不写）。
/// 原样语义：所有列按 JSON 值类型落（字符串优先——Databricks bronze 判例：
/// 未验证数据列存 string 保护 schema 漂移；数值/嵌套由 silver 层定型）。
pub fn rows_to_parquet(rows: &[serde_json::Value]) -> Result<Option<Vec<u8>>, String> {
    if rows.is_empty() {
        return Ok(None);
    }
    // 统一 string 化（bronze 契约：原样 + 不清洗；JSON 值→规范 JSON 字符串）
    let sers: Vec<String> = rows
        .iter()
        .map(|r| serde_json::to_string(r).map_err(|e| e.to_string()))
        .collect::<Result<_, _>>()?;
    let df = df!["payload" => sers].map_err(|e| e.to_string())?;
    let mut buf = Vec::new();
    let mut writer = ParquetWriter::new(&mut buf);
    writer
        .finish(&mut df.clone())
        .map_err(|e| format!("parquet: {e}"))?;
    Ok(Some(buf))
}

/// staging 上传 + 触发 bronze commit（调 bronze_lake.py；uv 单文件脚本，
/// PEP 723 自管依赖）。`table` = bronze namespace 下的表名。
///
/// 返回 commit 回执 JSON（bronze_lake.py stdout：committed/reason/snapshot_id）。
pub async fn commit_bronze(
    cfg: &R2Config,
    table: &str,
    batch_id: &str,
    workflow_id: &str,
    source: &str,
    source_ref: &str,
    rows: &[serde_json::Value],
    create_if_missing: bool,
) -> Result<serde_json::Value, String> {
    let Some(parquet) = rows_to_parquet(rows)? else {
        return Ok(serde_json::json!({"committed": false, "reason": "empty_batch"}));
    };
    // 确定性 staging 键：同批重写同键（崩溃孤儿自愈）
    let staging_key = format!("bronze-staging/{table}/{batch_id}.parquet");
    put_bytes(cfg, &staging_key, parquet)
        .await
        .map_err(|e| format!("staging upload: {e}"))?;

    // bronze_lake.py 从 R2 拉 staging 文件再 commit（同容器网络直连 R2）
    let endpoint = cfg.endpoint();
    let script = std::env::var("BRONZE_LAKE_SCRIPT")
        .unwrap_or_else(|_| "/scripts/bronze_lake.py".into());
    let mut cmd = tokio::process::Command::new("uv");
    cmd.arg("run")
        .arg(script)
        .arg("commit")
        .arg(table)
        .arg(&staging_key)
        .arg("--r2-staging")
        .arg("--batch-id").arg(batch_id)
        .arg("--workflow-id").arg(workflow_id)
        .arg("--source").arg(source)
        .arg("--source-ref").arg(source_ref)
        .env("R2_ACCOUNT_ID", std::env::var("R2_ACCOUNT_ID").unwrap_or_default())
        .env("R2_BUCKET", &cfg.bucket)
        .env("R2_ACCESS_KEY_ID", &cfg.access_key_id)
        .env("R2_SECRET_ACCESS_KEY", &cfg.secret_access_key)
        .env("CF_CATALOG_TOKEN", std::env::var("CF_CATALOG_TOKEN").unwrap_or_default())
        .env("AWS_ENDPOINT", &endpoint)
        .kill_on_drop(true);
    if create_if_missing {
        cmd.arg("--create-if-missing");
    }
    let out = tokio::time::timeout(
        std::time::Duration::from_secs(600),
        cmd.output(),
    )
    .await
    .map_err(|_| "bronze_lake 超时 600s".to_string())?
    .map_err(|e| format!("spawn uv bronze_lake: {e}"))?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        return Err(format!(
            "bronze_lake exit {}: {} / {}",
            out.status,
            stdout.chars().take(300).collect::<String>(),
            stderr.chars().take(500).collect::<String>()
        ));
    }
    // stdout 尾行是回执 JSON（uv 依赖安装行在前）
    let last = stdout.lines().rev().find(|l| l.starts_with('{'))
        .ok_or_else(|| format!("bronze_lake 无 JSON 回执: {stdout}"))?;
    serde_json::from_str(last).map_err(|e| format!("回执解析: {e}"))
}

/// 拉一个 staging parquet（bronze_lake.py --r2-staging 路径的对照实现，
/// 也可供 control 查询面复用）。
pub async fn fetch_staging(
    cfg: &R2Config,
    staging_key: &str,
    dest: &PathBuf,
) -> Result<(), String> {
    use object_store::ObjectStoreExt;
    let store = build_store(cfg).map_err(|e| e.to_string())?;
    let obj = object_store::path::Path::from(staging_key);
    let data = store
        .get(&obj)
        .await
        .map_err(|e| format!("get {staging_key}: {e}"))?
        .bytes()
        .await
        .map_err(|e| e.to_string())?;
    tokio::fs::write(dest, &data)
        .await
        .map_err(|e| e.to_string())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_to_parquet_roundtrip() {
        let rows = vec![
            serde_json::json!({"url": "https://a.example", "status": 200}),
            serde_json::json!({"url": "https://b.example", "status": 404}),
        ];
        let bytes = rows_to_parquet(&rows).unwrap().unwrap();
        assert!(!bytes.is_empty());
        assert_eq!(&bytes[..4], b"PAR1", "parquet magic");
        // 读回（Polars）——payload 列是 JSON 字符串行
        let cursor = std::io::Cursor::new(&bytes);
        let df = polars::prelude::ParquetReader::new(cursor)
            .finish()
            .unwrap();
        assert_eq!(df.height(), 2);
        let col = df.column("payload").unwrap();
        let first = col.str().unwrap().get(0).unwrap();
        assert!(first.contains("a.example"));
    }

    #[test]
    fn empty_rows_none() {
        assert!(rows_to_parquet(&[]).unwrap().is_none());
    }
}
