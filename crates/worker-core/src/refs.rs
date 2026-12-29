//! 引用传递契约：workflow input/output 只存引用，blob 永在 R2 / topic。
//!
//! DBOS 把 workflow input/output 序列化进 Postgres system database——
//! 大对象走引用是全系统最重要的数据面约定（对照 Conductor 专有 external storage 的免费平替）。

use serde::{Deserialize, Serialize};

/// 引用指向的数据形态。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RefKind {
    /// Kafka topic（记录流，经 Nisshi 读写）
    Topic,
    /// 湖表（Iceberg/Delta，经 catalog 或路径）
    Table,
    /// 裸 Parquet 文件集（前缀扫描）
    Parquet,
}

/// 湖表格式。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TableFormat {
    Parquet,
    Delta,
    Iceberg,
}

/// 产物/输入引用。面向任意读者（worker / 未来 server / 本地 DuckDB），
/// 指向 topic/表而不是应用私有 object key。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArtifactRef {
    pub kind: RefKind,
    /// topic 名或表名
    pub name: String,
    pub bucket: String,
    /// 表：namespace/目录前缀；parquet：扫描前缀
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub format: Option<TableFormat>,
    /// RFC3339 时间范围（闭开区间）
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_range: Option<(String, String)>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub record_count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes: Option<u64>,
    /// 裸 parquet：manifest etag；iceberg：snapshot id
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// 产生本引用的 workflow id（血缘）
    #[serde(skip_serializing_if = "Option::is_none")]
    pub producer_workflow_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
}

impl ArtifactRef {
    /// topic 引用（记录流式交接的常用形）
    pub fn topic(bucket: &str, name: impl Into<String>) -> Self {
        Self {
            kind: RefKind::Topic,
            name: name.into(),
            bucket: bucket.to_owned(),
            prefix: None,
            format: None,
            time_range: None,
            record_count: None,
            bytes: None,
            version: None,
            producer_workflow_id: None,
            created_at: None,
        }
    }

    /// 湖表引用
    pub fn table(bucket: &str, name: impl Into<String>, format: TableFormat, prefix: impl Into<String>) -> Self {
        Self {
            kind: RefKind::Table,
            name: name.into(),
            bucket: bucket.to_owned(),
            prefix: Some(prefix.into()),
            format: Some(format),
            time_range: None,
            record_count: None,
            bytes: None,
            version: None,
            producer_workflow_id: None,
            created_at: None,
        }
    }

    /// 裸 parquet 前缀引用
    pub fn parquet(bucket: &str, prefix: impl Into<String>) -> Self {
        let p: String = prefix.into();
        Self {
            kind: RefKind::Parquet,
            name: p.clone(),
            bucket: bucket.to_owned(),
            prefix: Some(p),
            format: Some(TableFormat::Parquet),
            time_range: None,
            record_count: None,
            bytes: None,
            version: None,
            producer_workflow_id: None,
            created_at: None,
        }
    }
}
