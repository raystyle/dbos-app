//! 遥测数据分析面：三源合一（DBOS 工作流 / Quickwit 语料 / CF 计费水位）。
//!
//! 同一份数据三个界面：REST /api/v1/telemetry/*、MCP telemetry_* 工具、
//! SSE 事件面复用。外部源不可达时优雅降级（字段置 null，不废整体）。

use axum::{Json, extract::State};
use serde_json::{json, Value};

use crate::state::AppState;
use dbos::WorkflowFilter;

/// 总览：工作流统计 + 索引量 + 计费水位。任何子源失败只影响自己字段。
/// REST 与 MCP 共用（三界面同源判例）。
pub async fn overview_json(state: &AppState) -> Value {
    let (workflows, indexes, watermark) = tokio::join!(
        workflow_stats(state),
        quickwit_stats(state),
        cost_watermark(state)
    );
    json!({
        "workflows": workflows,
        "indexes": indexes,
        "cost_watermark": watermark,
        "generated_at": chrono_now_ms(),
    })
}

/// REST 路由壳
pub async fn overview(State(state): State<std::sync::Arc<AppState>>) -> Json<Value> {
    Json(overview_json(&state).await)
}

async fn workflow_stats(state: &AppState) -> Value {
    let mut rows = Vec::new();
    // DBOS client 分页拉全量状态行（量级可控；后续可换 SQL 直聚）
    match state
        .client
        .list_workflows(&WorkflowFilter {
            ..Default::default()
        })
        .await
    {
        Ok(all) => rows = all,
        Err(e) => return json!({"error": e.to_string()}),
    }
    let mut by_status: std::collections::BTreeMap<String, u64> = Default::default();
    let mut by_app: std::collections::BTreeMap<String, std::collections::BTreeMap<String, u64>> =
        Default::default();
    for r in &rows {
        let s = format!("{:?}", r.status).to_lowercase();
        // app 名嵌在 app_version（"worker-downloader-0.1.0" 形）；去尾部版本号
        let app = r
            .app_version
            .as_deref()
            .and_then(|v| v.rsplit_once('-').map(|(a, _)| a))
            .unwrap_or("?")
            .to_owned();
        *by_status.entry(s.clone()).or_default() += 1;
        *by_app.entry(app).or_default().entry(s).or_default() += 1;
    }
    json!({ "total": rows.len(), "by_status": by_status, "by_app": by_app })
}

async fn quickwit_stats(state: &AppState) -> Value {
    let base = std::env::var("QUICKWIT_URL").unwrap_or_else(|_| "http://quickwit:7280".into());
    let mut out = serde_json::Map::new();
    for idx in ["crawl-receipts", "pages"] {
        let url = format!("{base}/api/v1/{idx}/search");
        let v = match state
            .http
            .post(&url)
            .json(&json!({"query": "*", "max_hits": 0}))
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => resp
                .json::<Value>()
                .await
                .map(|d| d.get("num_hits").cloned().unwrap_or(Value::Null))
                .unwrap_or(Value::Null),
            _ => Value::Null,
        };
        out.insert(idx.to_owned(), v);
    }
    Value::Object(out)
}

/// CF 计费水位：catalog 操作/compaction 近 30 天用量 vs 免费线。
/// 需 token 有 Analytics 读权限；无权限时返回原因（不炸整体）。
async fn cost_watermark(state: &AppState) -> Value {
    let account = match std::env::var("R2_ACCOUNT_ID") {
        Ok(a) => a,
        Err(_) => return json!({"error": "R2_ACCOUNT_ID 未配置"}),
    };
    let token = match std::env::var("CF_CATALOG_TOKEN") {
        Ok(t) if !t.is_empty() => t,
        _ => return json!({"error": "CF_CATALOG_TOKEN 未配置"}),
    };
    let since = chrono_now_ms() - 30 * 24 * 3600 * 1000;
    let query = json!({
        "query": format!(
            r#"{{
              viewer {{ accounts(filter: {{accountTag: "{account}"}}) {{
                r2CatalogDataOperationsAdaptiveGroups(
                  limit: 1, filter: {{date_geq: {since}}}
                  orderBy: [count_DESC]
                ) {{ sum {{ count }} }}
                r2CatalogTableMaintenanceAdaptiveGroups(
                  limit: 1, filter: {{date_geq: {since}}}
                  orderBy: [inputBytes_DESC]
                ) {{ sum {{ inputBytes filesProcessed }} }}
              }} }}
            }}"#
        )
    });
    match state
        .http
        .post("https://api.cloudflare.com/client/v4/graphql")
        .bearer_auth(&token)
        .json(&query)
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => {
            let d: Value = resp.json().await.unwrap_or(Value::Null);
            let acc = &d["data"]["viewer"]["accounts"][0];
            json!({
                "window_days": 30,
                "free_tier": {
                    "catalog_operations_per_month": 1_000_000,
                    "compaction_bytes_per_month": 10_000_000_000i64,
                    "compaction_objects_per_month": 1_000_000,
                },
                "catalog_operations_30d": acc["r2CatalogDataOperationsAdaptiveGroups"][0]["sum"]["count"],
                "compaction_bytes_30d": acc["r2CatalogTableMaintenanceAdaptiveGroups"][0]["sum"]["inputBytes"],
                "compaction_objects_30d": acc["r2CatalogTableMaintenanceAdaptiveGroups"][0]["sum"]["filesProcessed"],
            })
        }
        Ok(resp) => json!({"error": format!("CF GraphQL HTTP {}", resp.status())}),
        Err(e) => json!({"error": format!("CF GraphQL: {e}")}),
    }
}

fn chrono_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
