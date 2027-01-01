//! 回执统一信封（evo-2027-01-02-receipt-envelope——research 裁定自创）。
//!
//! 字段集参照（研究判例 .research/Requirement/evo-2027-01-02-receipt-envelope）：
//! - CloudEvents 1.0 必填面：id / source / type / specversion
//! - Temporal：结果=不透明负载+自描述 metadata；大件走引用
//! - Prefect State：单一状态枚举 + 可选 details 子对象
//! - Dagster：kind 判别（消费方容忍未知 kind——防版本 skew）
//!
//! 形态：control 查询面（GET /api/v1/workflows/{id}）的 output 归一层
//! ——worker 回执 struct 保留业务字段不动，control 在 get_workflow
//! 出口包 envelope（common fields 从 sysdb 行取，payload=原 output）。

use serde::{Deserialize, Serialize};

/// 信封 spec 版本（schema 演进判别键）
pub const ENVELOPE_SPECVERSION: &str = "1.0";

/// 统一回执信封
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReceiptEnvelope {
    // ── CloudEvents 必填面 ──
    /// 事件唯一 id（= workflow_id——sysdb 行 ↔ 遥测面互查键）
    pub id: String,
    /// 产出源（= application_name——worker 部署名，观测本体对齐）
    pub source: String,
    /// 回执类型（判别键：run_pipe→"pipe.receipt"、fetch_quake→
    /// "quake.receipt"……消费方未知 kind 须容忍）
    #[serde(rename = "type")]
    pub kind: String,
    pub specversion: String,

    // ── Prefect State 面 ──
    /// 工作流终态（SUCCESS/ERROR/PENDING...——sysdb status 直传）
    pub status: String,
    /// 错误详情（status=ERROR 时——细节分层判例）
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<serde_json::Value>,
    /// 时间面（epoch ms——sysdb created/completed）
    pub created_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<i64>,

    // ── Temporal 面：结果负载 ──
    /// worker 原始回执（业务字段不动——kind 判别后的 payload）
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<serde_json::Value>,
}

impl ReceiptEnvelope {
    /// sysdb workflow 行 + 原 output → envelope
    pub fn from_row(row: &serde_json::Value) -> Self {
        let kind = format!(
            "{}.receipt",
            row.get("name").and_then(|n| n.as_str()).unwrap_or("unknown")
        );
        Self {
            id: row
                .get("workflow_id")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_owned(),
            source: row
                .get("application_name")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_owned(),
            kind,
            specversion: ENVELOPE_SPECVERSION.to_owned(),
            status: row
                .get("status")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_owned(),
            error: row.get("error").cloned().filter(|e| !e.is_null()),
            created_at: row.get("created_at").and_then(|v| v.as_i64()).unwrap_or(0),
            completed_at: row.get("completed_at").and_then(|v| v.as_i64()),
            payload: row.get("output").cloned().filter(|o| !o.is_null()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn envelope_from_row() {
        let row = serde_json::json!({
            "workflow_id": "quake:fetch_quake:queue:123",
            "application_name": "worker-quake",
            "name": "fetch_quake",
            "status": "SUCCESS",
            "created_at": 1798840000000i64,
            "completed_at": 1798840060000i64,
            "output": "[{\"fetched\": 79}]",
            "error": null,
        });
        let e = ReceiptEnvelope::from_row(&row);
        assert_eq!(e.id, "quake:fetch_quake:queue:123");
        assert_eq!(e.source, "worker-quake");
        assert_eq!(e.kind, "fetch_quake.receipt");
        assert_eq!(e.specversion, "1.0");
        assert_eq!(e.status, "SUCCESS");
        assert!(e.error.is_none());
        assert!(e.payload.is_some());
    }

    #[test]
    fn error_row_keeps_details() {
        let row = serde_json::json!({
            "workflow_id": "x", "application_name": "worker-pipe",
            "name": "run_pipe", "status": "ERROR",
            "created_at": 1, "error": {"kind": "io", "message": "boom"},
        });
        let e = ReceiptEnvelope::from_row(&row);
        assert_eq!(e.status, "ERROR");
        assert!(e.error.is_some());
        assert!(e.payload.is_none());
    }
}
