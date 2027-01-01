//! MCP 面：agent 工具集（与 REST 同源 core）+ stdio 传输。
//!
//! rmcp 3.x 形态：`#[tool_router(server_handler)]` 宏自动实现 ServerHandler；
//! 工具入参用 `Parameters<T>`（T: Deserialize + JsonSchema，Option 字段 = 可选）。
//! 破坏性操作在工具描述里显式标注（LLM 客户端可据此请求确认）。

use std::sync::Arc;
use std::time::Duration;

use rmcp::{
    handler::server::wrapper::Parameters, tool, tool_router, ServiceExt,
    transport::stdio,
};
use serde_json::json;

use crate::state::AppState;

// ---------------- 工具入参（mcp_params.rs） ----------------

use crate::mcp_params::{
    CancelReq, GetReq, ListArtifactsReq, ListWorkflowsReq, PresignReq, RecoverReq,
    SubmitBrowseReq, SubmitSpiderReq,
};

// ---------------- 工具集 ----------------

pub struct ControlTools {
    state: Arc<AppState>,
}

#[tool_router(server_handler)]
impl ControlTools {
    pub fn new(state: Arc<AppState>) -> Self {
        Self { state }
    }

    #[tool(description = "列出 DBOS 持久工作流（全部 worker 应用；可按 app/status/prefix 过滤）")]
    async fn list_workflows(
        &self,
        Parameters(req): Parameters<ListWorkflowsReq>,
    ) -> Result<rmcp::model::CallToolResult, rmcp::ErrorData> {
        let st: Vec<dbos::WorkflowState> = match req.status.as_deref() {
            None => vec![],
            Some("SUCCESS") => vec![dbos::WorkflowState::Success],
            Some("ERROR") => vec![dbos::WorkflowState::Error],
            Some("PENDING") => vec![dbos::WorkflowState::Pending],
            Some("ENQUEUED") => vec![dbos::WorkflowState::Enqueued],
            Some(other) => {
                return Err(rmcp::ErrorData::invalid_params(
                    format!("未知 status: {other}（SUCCESS/ERROR/PENDING/ENQUEUED）"),
                    None,
                ))
            }
        };
        let filter = dbos::WorkflowFilter {
            status: st,
            workflow_id_prefixes: req.prefix.as_deref().into_iter().collect(),
            app_scope: req.app.as_deref().map(|a| dbos::sysdb::types::AppScope::Named(vec![a])).unwrap_or_default(),
            limit: Some(req.limit.unwrap_or(20) as i64),
            sort_desc: true,
            ..Default::default()
        };
        let rows = self
            .state
            .client
            .list_workflows(&filter)
            .await
            .map_err(|e| rmcp::ErrorData::internal_error(format!("list 失败: {e}"), None))?;
        let rows: Vec<_> = rows
            .into_iter()
            .map(|r| {
                json!({
                    "workflow_id": r.workflow_id,
                    "status": format!("{:?}", r.status),
                    "app_name": r.app_name,
                    "name": r.name,
                    "executor_id": r.executor_id,
                    "updated_at": r.updated_at,
                })
            })
            .collect();
        let summary = json!({ "count": rows.len(), "workflows": rows });
        ok_text(summary.to_string())
    }

    #[tool(description = "查询单个工作流详情（workflow_id 精确匹配）")]
    async fn get_workflow(
        &self,
        Parameters(req): Parameters<GetReq>,
    ) -> Result<rmcp::model::CallToolResult, rmcp::ErrorData> {
        let filter = dbos::WorkflowFilter {
            workflow_ids: vec![req.workflow_id.as_str()],
            ..Default::default()
        };
        let mut rows = self
            .state
            .client
            .list_workflows(&filter)
            .await
            .map_err(|e| rmcp::ErrorData::internal_error(format!("查询失败: {e}"), None))?;
        match rows.pop() {
            Some(row) => ok_text(json!(row).to_string()),
            None => ok_text(
                json!({ "error": "not found", "workflow_id": req.workflow_id }).to_string(),
            ),
        }
    }

    #[tool(description = "【破坏性】取消工作流（取消后经 resume 可重新入队；include_children 连子工作流一并取消）")]
    async fn cancel_workflow(
        &self,
        Parameters(req): Parameters<CancelReq>,
    ) -> Result<rmcp::model::CallToolResult, rmcp::ErrorData> {
        let _ = req.include_children; // 0.7 Client.cancel 为单参形态（子树走 cancel_all，后续版本暴露）
        self.state
            .client
            .cancel(req.workflow_id.as_str())
            .await
            .map_err(|e| rmcp::ErrorData::internal_error(format!("cancel 失败: {e}"), None))?;
        ok_text(json!({ "cancelled": req.workflow_id }).to_string())
    }

    #[tool(description = "恢复已取消/失败的工作流（重新入队执行）")]
    async fn resume_workflow(
        &self,
        Parameters(req): Parameters<GetReq>,
    ) -> Result<rmcp::model::CallToolResult, rmcp::ErrorData> {
        self.state
            .client
            .resume::<serde_json::Value, dbos::EngineOnly>(req.workflow_id.as_str())
            .await
            .map_err(|e| rmcp::ErrorData::internal_error(format!("resume 失败: {e}"), None))?;
        ok_text(json!({ "resumed": req.workflow_id }).to_string())
    }

    #[tool(description = "生成 R2 产物的预签名下载链接（默认 1 小时）")]
    async fn presign_artifact(
        &self,
        Parameters(req): Parameters<PresignReq>,
    ) -> Result<rmcp::model::CallToolResult, rmcp::ErrorData> {
        let cfg = worker_core::config::R2Config::from_env()
            .map_err(|e| rmcp::ErrorData::internal_error(e.to_string(), None))?;
        let store = worker_core::r2::build_store(&cfg)
            .map_err(|e| rmcp::ErrorData::internal_error(e.to_string(), None))?;
        let url = worker_core::r2::presign_get(
            &store,
            &req.key,
            Duration::from_secs(req.ttl_secs.unwrap_or(3600)),
        )
        .await
        .map_err(|e| rmcp::ErrorData::internal_error(e.to_string(), None))?;
        ok_text(json!({ "url": url }).to_string())
    }

    #[tool(description = "下达爬取任务（核心操作）：控制爬什么（url/mode/patterns/max_pages）与怎么爬（key_prefix 等）。llms 模式=分析 llms.txt markdown 抽取链接批量采集语料；spider=页面爬取收集匹配文件；direct=直下单文件。任务持久化执行，完成后 list_artifacts/presign_artifact 取产物")]
    async fn submit_spider_job(
        &self,
        Parameters(req): Parameters<SubmitSpiderReq>,
    ) -> Result<rmcp::model::CallToolResult, rmcp::ErrorData> {
        let mode = req.mode.clone().unwrap_or_else(|| "spider".to_owned());
        if !matches!(mode.as_str(), "spider" | "llms" | "direct") {
            return Err(rmcp::ErrorData::invalid_params(
                format!("未知 mode: {mode}（spider/llms/direct）"),
                None,
            ));
        }
        let job_key = format!("job-{}", now_millis());
        // 只序列化有值字段——null 会挂 schema 校验（InvalidRecord 87）
        let mut m = serde_json::Map::new();
        m.insert("url".into(), serde_json::json!(req.url));
        m.insert("mode".into(), serde_json::json!(mode));
        m.insert("max_pages".into(), serde_json::json!(req.max_pages.unwrap_or(10)));
        if let Some(v) = req.key { m.insert("key".into(), serde_json::json!(v)); }
        if let Some(v) = req.sha256 { m.insert("sha256".into(), serde_json::json!(v)); }
        if let Some(v) = req.patterns { m.insert("patterns".into(), serde_json::json!(v)); }
        if let Some(v) = req.key_prefix { m.insert("key_prefix".into(), serde_json::json!(v)); }
        let value = serde_json::Value::Object(m);
        // v2 收网：QUEUE_EDGE_SUBMIT=1 直 enqueue（download_files，queue downloader）
        if std::env::var("QUEUE_EDGE_SUBMIT").unwrap_or_default() == "1" {
            let wf_id = crate::rest::enqueue_queue_pub(
                &self.state, "downloader", "worker-downloader", "download_files", &req.url,
                serde_json::json!({"jobs": [value]}),
            )
            .await
            .map_err(|e| rmcp::ErrorData::internal_error(format!("任务投递失败: {e}"), None))?;
            return ok_text(
                serde_json::json!({
                    "submitted": true, "mode": mode, "edge": "queue", "workflow_id": wf_id,
                    "hint": "list_workflows 查执行进度（id 前缀 downloader:queue:），完成后 list_artifacts 查产物",
                })
                .to_string(),
            );
        }
        worker_core::publish::produce_json(
            &self.state.kafka_broker,
            "downloads",
            0,
            vec![(Some(job_key), value)],
        )
        .await
        .map_err(|e| rmcp::ErrorData::internal_error(format!("任务投递失败: {e}"), None))?;
        ok_text(
            serde_json::json!({
                "submitted": true,
                "mode": mode,
                "hint": "已持久化投递到 downloads topic；list_workflows 查执行进度（前缀 download:），完成后 list_artifacts 查产物",
            })
            .to_string(),
        )
    }

    #[tool(description = "下达浏览器抓取任务：chrome-service 真实渲染目标页（重 JS/X 站静态爬不动的补位），抽取表达式可定制（缺省=标题+正文文本）。产物进 pages 流（三温度层：Quickwit 检索/Basin 归档），cleaned/ R2 可直取。任务持久化执行")]
    async fn submit_browse_job(
        &self,
        Parameters(req): Parameters<SubmitBrowseReq>,
    ) -> Result<rmcp::model::CallToolResult, rmcp::ErrorData> {
        let job_key = format!("job-{}", now_millis());
        // 只序列化有值字段——null 会挂 schema 校验（InvalidRecord 87）
        let mut m = serde_json::Map::new();
        m.insert("url".into(), serde_json::json!(req.url));
        if let Some(v) = req.js { m.insert("js".into(), serde_json::json!(v)); }
        if let Some(v) = req.key_prefix { m.insert("key_prefix".into(), serde_json::json!(v)); }
        if let Some(v) = req.instance_id { m.insert("instance_id".into(), serde_json::json!(v)); }
        let value = serde_json::Value::Object(m);
        // v2 收网：QUEUE_EDGE_SUBMIT=1 直 enqueue（browse_site，queue browser）
        if std::env::var("QUEUE_EDGE_SUBMIT").unwrap_or_default() == "1" {
            let wf_id = crate::rest::enqueue_queue_pub(
                &self.state, "browser", "worker-browser", "browse_site", &req.url,
                serde_json::json!({"jobs": [value]}),
            )
            .await
            .map_err(|e| rmcp::ErrorData::internal_error(format!("任务投递失败: {e}"), None))?;
            return ok_text(
                serde_json::json!({
                    "submitted": true, "url": req.url, "edge": "queue", "workflow_id": wf_id,
                    "hint": "list_workflows 查执行进度（id 前缀 browser:queue:），完成后 pages 流/Quickwit 检索",
                })
                .to_string(),
            );
        }
        worker_core::publish::produce_json(
            &self.state.kafka_broker,
            "browse",
            0,
            vec![(Some(job_key), value)],
        )
        .await
        .map_err(|e| rmcp::ErrorData::internal_error(format!("任务投递失败: {e}"), None))?;
        ok_text(
            serde_json::json!({
                "submitted": true,
                "url": req.url,
                "hint": "已持久化投递到 browse topic；list_workflows 查执行进度（前缀 browse:），完成后 products 在 pages 流/Quickwit 检索",
            })
            .to_string(),
        )
    }

    #[tool(description = "遥测数据分析总览：工作流统计（按 app/status）+ 语料索引量（回执/pages）+ CF 计费水位（catalog 操作/compaction 近30天 vs 免费线）。三源合一，子源故障只影响自己字段")]
    async fn telemetry_overview(
        &self,
    ) -> Result<rmcp::model::CallToolResult, rmcp::ErrorData> {
        let v = crate::telemetry::overview_json(&self.state).await;
        Ok(rmcp::model::CallToolResult::success(vec![rmcp::model::ContentBlock::text(
            serde_json::to_string_pretty(&v).unwrap_or_default(),
        )]))
    }

    #[tool(description = "列出 R2 已采集产物（默认 downloads/ 全部；可按 prefix 过滤），返回 key/大小/时间")]
    async fn list_artifacts(
        &self,
        Parameters(req): Parameters<ListArtifactsReq>,
    ) -> Result<rmcp::model::CallToolResult, rmcp::ErrorData> {
        let cfg = worker_core::config::R2Config::from_env()
            .map_err(|e| rmcp::ErrorData::internal_error(e.to_string(), None))?;
        let store = worker_core::r2::build_store(&cfg)
            .map_err(|e| rmcp::ErrorData::internal_error(e.to_string(), None))?;
        let prefix = req.prefix.unwrap_or_else(|| "downloads".to_owned());
        let list_prefix = if prefix.ends_with('/') { prefix } else { format!("{prefix}/") };
        use futures::TryStreamExt;
        use object_store::ObjectStore;
        let mut items = Vec::new();
        let mut it = store.list(Some(&object_store::path::Path::from(list_prefix)));
        while let Some(meta) = it
            .try_next()
            .await
            .map_err(|e| rmcp::ErrorData::internal_error(e.to_string(), None))?
        {
            items.push(serde_json::json!({
                "key": meta.location.to_string(),
                "bytes": meta.size,
                "last_modified": meta.last_modified.to_rfc3339(),
            }));
            if items.len() >= req.limit.unwrap_or(50) {
                break;
            }
        }
        ok_text(serde_json::json!({ "count": items.len(), "artifacts": items }).to_string())
    }

    #[tool(description = "恢复协调：让 worker 应用恢复已停止 executor 留下的 PENDING 工作流（app=应用名；executor_ids=已停执行器列表）")]
    async fn recover_workflows(
        &self,
        Parameters(req): Parameters<RecoverReq>,
    ) -> Result<rmcp::model::CallToolResult, rmcp::ErrorData> {
        let base = self.state.admin_url(&req.app).ok_or_else(|| {
            rmcp::ErrorData::invalid_params(format!("未注册的 worker 应用: {}", req.app), None)
        })?;
        let resp = self
            .state
            .http
            .post(format!("{base}/admin/recover-workflows"))
            .json(&json!({ "executor_ids": req.executor_ids }))
            .send()
            .await
            .map_err(|e| rmcp::ErrorData::internal_error(format!("代理失败: {e}"), None))?;
        let body: serde_json::Value = resp.json().await.unwrap_or(json!({}));
        ok_text(body.to_string())
    }
}


fn now_millis() -> String {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis().to_string())
        .unwrap_or_else(|_| "0".to_owned())
}

/// 统一成功回执（text content 单块）
fn ok_text(text: String) -> Result<rmcp::model::CallToolResult, rmcp::ErrorData> {
    Ok(rmcp::model::CallToolResult::success(vec![rmcp::model::ContentBlock::text(text)]))
}

/// stdio 模式（本地 MCP 调试；日志写 stderr）
pub async fn serve_stdio(state: Arc<AppState>) -> anyhow::Result<()> {
    let service = ControlTools::new(state);
    let server = service.serve(stdio()).await?;
    server.waiting().await?;
    Ok(())
}
