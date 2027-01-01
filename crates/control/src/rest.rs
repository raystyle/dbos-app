//! REST 面：/api/v1/*（bearer 鉴权，web-ready）+ /mcp 挂载 + /api/v1/events SSE。

use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::sse::{Event, KeepAlive, Sse},
    routing::{get, post},
    Json, Router,
};
use dbos::{WorkflowFilter, WorkflowState};
use futures::stream::Stream;
use serde::Deserialize;
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use crate::mcp;
use crate::sse;
use crate::state::AppState;

pub async fn serve(app: std::sync::Arc<AppState>) -> anyhow::Result<()> {
    let port: u16 = std::env::var("CONTROL_HTTP_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(8800);
    let addr = std::net::SocketAddr::from(([0, 0, 0, 0], port));

    let state = app;
    let state_for_mw = state.clone();
    let state_for_mcp = state.clone();
    let ct = tokio_util::sync::CancellationToken::new();
    let mcp_allowed_hosts: Vec<String> = std::env::var("CONTROL_MCP_ALLOWED_HOSTS")
        .map(|s| s.split(',').map(|h| h.trim().to_owned()).collect())
        .unwrap_or_else(|_| {
            vec![
                "localhost".into(),
                "127.0.0.1".into(),
                "::1".into(),
                "0.0.0.0".into(),
            ]
        });
    let mcp_service = rmcp::transport::streamable_http_server::StreamableHttpService::new(
        move || Ok(mcp::ControlTools::new(state_for_mcp.clone())),
        rmcp::transport::streamable_http_server::session::local::LocalSessionManager::default()
            .into(),
        rmcp::transport::StreamableHttpServerConfig::default()
            .with_allowed_hosts(mcp_allowed_hosts)
            .with_cancellation_token(ct.child_token()),
    );
    let router = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        // MCP（Streamable HTTP）
        .route_service("/mcp", mcp_service)
        // REST
        .route("/api/v1/workflows", get(list_workflows))
        .route("/api/v1/workflows/{id}", get(get_workflow))
        .route("/api/v1/workflows/{id}/cancel", post(cancel_workflow))
        .route("/api/v1/workflows/{id}/resume", post(resume_workflow))
        .route("/api/v1/workflows/{id}/rerun", post(rerun_workflow))
        .route("/api/v1/http/jobs", post(submit_scan))
        // sysdb 只读查询面（owner 调度语义定形：面向 DBOS 的 psql——
        // workflow_status/operation_outputs 等系统表直查，K8s etcd 直读同构）
        .route("/api/v1/sysdb/query", post(sysdb_query))
        .route("/api/v1/quake/jobs", post(submit_quake))
        .route("/api/v1/browse/jobs", post(submit_browse))
        .route("/api/v1/pipe/jobs", post(submit_pipe))
        .route("/api/v1/http/results", get(scan_results))
        .route("/api/v1/http/receipts", get(scan_receipt))
        .route("/api/v1/artifacts/presign", get(presign))
        // 大件产物直传（宽表 CSV 可数十 MB）——share 单独提 body 帽
        .route(
            "/api/v1/artifacts/share",
            post(share).layer(axum::extract::DefaultBodyLimit::max(
                128 * 1024 * 1024,
            )),
        )
        .route("/api/v1/admin/recover", post(recover))
        // SSE
        .route("/api/v1/events", get(events))
        .route("/api/v1/telemetry/overview", get(crate::telemetry::overview))
        .layer(axum::middleware::from_fn_with_state(state_for_mw, auth_mw))
        .with_state(state.clone());

    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(%addr, "control serving (REST /api/v1 + MCP /mcp + SSE /api/v1/events)");
    axum::serve(
        listener,
        router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
        .with_graceful_shutdown({
            let ct = ct.clone();
            async move {
            let ctrl_c = async { tokio::signal::ctrl_c().await.ok() };
            #[cfg(unix)]
            let term = async {
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("SIGTERM")
                    .recv()
                    .await;
            };
            #[cfg(not(unix))]
            let term = std::future::pending::<()>();
            tokio::select! { _ = ctrl_c => {}, _ = term => {} }
            ct.cancel();
            }
        })
        .await?;
    Ok(())
}

/// bearer + IP ACL 中间件（CONTROL_API_TOKEN 未设=放行；CONTROL_ALLOWED_IPS 未设=放行，均 dev 形态）
async fn auth_mw(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    req: axum::http::Request<axum::body::Body>,
    next: axum::middleware::Next,
) -> Result<axum::response::Response, StatusCode> {
    // IP ACL（生产必设：只允许我们的出口）
    if let Some(allowed) = &state.allowed_ips {
        let peer = req
            .extensions()
            .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
            .map(|ci| ci.0.ip().to_string())
            .or_else(|| {
                req.headers()
                    .get("x-forwarded-for")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.split(',').next())
                    .map(|s| s.trim().to_owned())
            })
            .unwrap_or_default();
        if !allowed.iter().any(|a| a == &peer) {
            tracing::warn!(%peer, "IP 拒绝（不在 allowlist）");
            return Err(StatusCode::FORBIDDEN);
        }
    }
    let provided = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "));
    if state.check_token(provided) {
        Ok(next.run(req).await)
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

#[derive(Deserialize, Default)]
struct WfQuery {
    app: Option<String>,
    name: Option<String>,
    status: Option<String>,
    prefix: Option<String>,
    limit: Option<usize>,
}

fn parse_status(s: &str) -> Option<WorkflowState> {
    Some(match s.to_lowercase().as_str() {
        "pending" => WorkflowState::Pending,
        "enqueued" => WorkflowState::Enqueued,
        "success" => WorkflowState::Success,
        "error" => WorkflowState::Error,
        "cancelled" => WorkflowState::Cancelled,
        _ => return None,
    })
}

async fn list_workflows(
    State(state): State<Arc<AppState>>,
    Query(q): Query<WfQuery>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let status: Vec<WorkflowState> =
        q.status.as_deref().and_then(parse_status).into_iter().collect();
    let filter = WorkflowFilter {
        names: q.name.as_deref().into_iter().collect(),
        workflow_id_prefixes: q.prefix.as_deref().into_iter().collect(),
        app_scope: q.app.as_deref().map(|a| dbos::sysdb::types::AppScope::Named(vec![a])).unwrap_or_default(),
        status,
        limit: Some(q.limit.unwrap_or(50) as i64),
        sort_desc: true,
        ..WorkflowFilter::default()
    };
    let rows = state
        .client
        .list_workflows(&filter)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(json!({ "workflows": rows, "count": rows.len() })))
}

async fn get_workflow(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let filter = WorkflowFilter {
        workflow_ids: vec![id.as_str()],
        ..WorkflowFilter::default()
    };
    let mut rows = state
        .client
        .list_workflows(&filter)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    match rows.pop() {
        Some(row) => Ok(Json(json!(row))),
        None => Err(StatusCode::NOT_FOUND),
    }
}

async fn cancel_workflow(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    state
        .client
        .cancel(id.as_str())
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(json!({ "cancelled": id })))
}

async fn resume_workflow(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    state
        .client
        .resume::<serde_json::Value, dbos::EngineOnly>(id.as_str())
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(json!({ "resumed": id })))
}

// ---------------- scan 任务面（px CLI 正位：控制全走 API 非 ssh，裁定 2026-12-31）----------------

/// v2 收网：DBOS Client 直 enqueue 的统一形（五 worker queue 边——
/// pipe 判例泛化）。workflow_id 历史幂等；partition_key=业务键。
async fn enqueue_queue(
    state: &AppState,
    queue: &str,
    app: &str,
    workflow: &str,
    partition_key: &str,
    input: serde_json::Value,
) -> Result<String, String> {
    let wf_id = format!("{queue}:{workflow}:queue:{}", _now_millis());
    let mut opts = dbos::EnqueueOptions::new(queue);
    opts.workflow_id = Some(wf_id.as_str());
    opts.partition_key = Some(partition_key);
    opts.app_name = Some(app);
    state
        .client
        .enqueue_with::<serde_json::Value, serde_json::Value, dbos::sysdb::Error>(
            dbos::sysdb::types::QualifiedWorkflowName::new(workflow),
            input,
            opts,
        )
        .await
        .map_err(|e| format!("enqueue: {e}"))?;
    Ok(wf_id)
}

/// MCP 面用的 pub 形（同 enqueue_queue——收网判例：三界面同 core）
pub async fn enqueue_queue_pub(
    state: &AppState,
    queue: &str,
    app: &str,
    workflow: &str,
    partition_key: &str,
    input: serde_json::Value,
) -> Result<String, String> {
    enqueue_queue(state, queue, app, workflow, partition_key, input).await
}

fn _now_millis() -> String {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis().to_string())
        .unwrap_or_else(|_| "0".to_owned())
}

/// 投递 http 探测任务（路由对齐本体 worker-http；topic http 双轨期）
#[derive(Deserialize)]
struct ScanSubmitReq {
    targets: Vec<String>,
    #[serde(default)]
    rate: Option<u32>,
    #[serde(default)]
    extras: Vec<String>,
    #[serde(default)]
    proxy: Option<String>,
    /// httpx 超时秒（缺省 10——owner 裁定）
    #[serde(default)]
    timeout_secs: Option<u32>,
    /// 每块目标数（缺省 100，钳 1..=1000——块=检查点/流批次粒度）
    #[serde(default)]
    chunk_size: Option<usize>,
    /// 页面内容抓取归档（body 落 R2，行携带 content_key）
    #[serde(default)]
    content: Option<bool>,
    /// 自定义路径集（源×路径展开）
    #[serde(default)]
    paths: Option<Vec<String>>,
}

async fn submit_scan(
    State(state): State<Arc<AppState>>,
    Json(req): Json<ScanSubmitReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    if req.targets.is_empty() {
        return Err((StatusCode::BAD_REQUEST, "targets 空".into()));
    }
    for e in &req.extras {
        if !matches!(
            e.as_str(),
            "tech" | "ip" | "tls" | "cdn" | "location" | "web-server" | "response-time" | "follow"
        ) {
            return Err((StatusCode::BAD_REQUEST, format!("未知 extras: {e}")));
        }
    }
    // 只序列化有值字段——null 会挂 schema 校验（InvalidRecord 87 判例）
    let mut m = serde_json::Map::new();
    m.insert("targets".into(), json!(req.targets));
    if let Some(r) = req.rate {
        m.insert("rate".into(), json!(r));
    }
    if !req.extras.is_empty() {
        m.insert("extras".into(), json!(req.extras));
    }
    if let Some(p) = req.proxy.filter(|p| !p.trim().is_empty()) {
        m.insert("proxy".into(), json!(p));
    }
    if let Some(t) = req.timeout_secs {
        m.insert("timeout_secs".into(), json!(t));
    }
    if let Some(c) = req.chunk_size {
        m.insert("chunk_size".into(), json!(c));
    }
    if req.content == Some(true) {
        m.insert("content".into(), json!(true));
    }
    if let Some(paths) = req.paths.as_deref().filter(|p| !p.is_empty()) {
        m.insert("paths".into(), json!(paths));
    }
    // v2 收网：QUEUE_EDGE_SUBMIT=1 直 enqueue（scan_targets，queue http）
    if std::env::var("QUEUE_EDGE_SUBMIT").unwrap_or_default() == "1" {
        let wf_id = enqueue_queue(
            &state, "http", "worker-http", "scan_targets", "http",
            serde_json::json!({"jobs": [serde_json::Value::Object(m)]}),
        )
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, e))?;
        return Ok(Json(json!({
            "submitted": true, "targets": req.targets.len(),
            "edge": "queue", "workflow_id": wf_id,
            "hint": "GET /api/v1/workflows/{id} 查进度"
        })));
    }
    let key = format!("px-{}", _now_millis());
    let offset = worker_core::publish::produce_json(
        &state.kafka_broker,
        "http",
        0,
        vec![(Some(key), serde_json::Value::Object(m))],
    )
    .await
    .map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;
    // poller 单记录批的 workflow_id 可精确预判；并批时为 hint（px jobs 校正）
    let hint = offset.map(|o| format!("scan:http:0:worker-scan:{o}"));
    Ok(Json(json!({
        "submitted": true,
        "targets": req.targets.len(),
        "topic": "http",
        "offset": offset,
        "workflow_id_hint": hint,
        "hint": "px jobs 查实际 workflow_id / px watch 等终态"
    })))
}

/// 投递浏览器任务（browse topic → worker-browser → bcm-fork MCP）
#[derive(Deserialize)]
struct BrowseSubmitReq {
    /// 目标页 URL
    url: String,
    /// 抽取表达式（JS，IIFE 或末值表达式；返回 {title,text}）
    #[serde(default)]
    js: Option<String>,
    /// R2 key 前缀（cleaned/ 下）
    #[serde(default)]
    key_prefix: Option<String>,
    /// bcm-fork 实例 id（多实例分流）
    #[serde(default)]
    instance_id: Option<String>,
    /// node 脚本引擎门（学 pipe）：js 脚本操作 CDP（deploy/scripts/js/ 白名单）
    #[serde(default)]
    script: Option<String>,
}

async fn submit_browse(
    State(state): State<Arc<AppState>>,
    Json(req): Json<BrowseSubmitReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    if req.url.trim().is_empty() {
        return Err((StatusCode::BAD_REQUEST, "url 空".into()));
    }
    let mut m = serde_json::Map::new();
    m.insert("url".into(), json!(req.url));
    if let Some(j) = req.js.filter(|j| !j.trim().is_empty()) {
        m.insert("js".into(), json!(j));
    }
    if let Some(p) = req.key_prefix.filter(|p| !p.trim().is_empty()) {
        m.insert("key_prefix".into(), json!(p));
    }
    if let Some(i) = req.instance_id.filter(|i| !i.trim().is_empty()) {
        m.insert("instance_id".into(), json!(i));
    }
    if let Some(s) = req.script.filter(|s| !s.trim().is_empty()) {
        m.insert("script".into(), json!(s));
    }
    // v2 收网：QUEUE_EDGE_SUBMIT=1 直 enqueue（browse_site，queue browser）
    if std::env::var("QUEUE_EDGE_SUBMIT").unwrap_or_default() == "1" {
        let url = m.get("url").and_then(|u| u.as_str()).unwrap_or("browse").to_owned();
        let wf_id = enqueue_queue(
            &state, "browser", "worker-browser", "browse_site", &url,
            serde_json::json!({"jobs": [serde_json::Value::Object(m)]}),
        )
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, e))?;
        return Ok(Json(json!({
            "submitted": true, "url": req.url,
            "edge": "queue", "workflow_id": wf_id,
            "hint": "GET /api/v1/workflows/{id} 查进度"
        })));
    }
    let key = format!("px-{}", _now_millis());
    let offset = worker_core::publish::produce_json(
        &state.kafka_broker,
        "web",
        0,
        vec![(Some(key), serde_json::Value::Object(m))],
    )
    .await
    .map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;
    let hint = offset.map(|o| format!("browse:web:0:worker-browser:{o}"));
    Ok(Json(json!({
        "submitted": true,
        "url": req.url,
        "topic": "web",
        "offset": offset,
        "workflow_id_hint": hint,
        "hint": "px jobs 查进度；产物落 R2 cleaned/ + pages 流"
    })))
}

/// 投递管道任务（nu 白名单脚本清洗/聚合；worker-pipe 消费，原 shell/jobs 更名 owner 裁定 2027-01-01）
#[derive(Deserialize)]
struct PipeSubmitReq {
    /// 白名单脚本名（deploy/scripts/nu/ 下）
    script: String,
    /// inline 单文档 或 r2_refs 对象引用
    input: serde_json::Value,
    /// 透传参数
    #[serde(default)]
    params: Option<serde_json::Value>,
    /// 结果产出 topic
    #[serde(default)]
    output: Option<String>,
    /// bronze 直写目标表（v2 第③步：行集入 bronze Iceberg，替代流边）
    #[serde(default)]
    bronze_table: Option<String>,
    /// silver 落湖目标表（v2 第④步：质量门好行入 silver 层）
    #[serde(default)]
    silver_table: Option<String>,
    /// gold 落湖目标表（v2 第④步：聚合行入 gold 层）
    #[serde(default)]
    gold_table: Option<String>,
    /// bronze 信封 source 列（缺省=脚本名）
    #[serde(default)]
    bronze_source: Option<String>,
}

async fn submit_pipe(
    State(state): State<Arc<AppState>>,
    Json(req): Json<PipeSubmitReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    if req.script.trim().is_empty() {
        return Err((StatusCode::BAD_REQUEST, "script 空".into()));
    }
    if !req.input.is_object() {
        return Err((StatusCode::BAD_REQUEST, "input 须为对象 {kind:...}".into()));
    }
    let mut m = serde_json::Map::new();
    m.insert("script".into(), json!(req.script));
    m.insert("input".into(), req.input);
    if let Some(p) = req.params.filter(|p| !p.is_null()) {
        m.insert("params".into(), json!(p));
    }
    if let Some(t) = req.output.filter(|t| !t.trim().is_empty()) {
        m.insert("output".into(), json!(t));
    }
    // v2 bronze 直写门（第③步）：bronze_table → 行集入 bronze Iceberg
    // （与 output topic 可并存——双轨对账期）
    if let Some(t) = req.bronze_table.filter(|t| !t.trim().is_empty()) {
        m.insert("bronze_table".into(), json!(t));
        if let Some(s) = req.bronze_source.filter(|s| !s.trim().is_empty()) {
            m.insert("bronze_source".into(), json!(s));
        }
    }
    if let Some(t) = req.silver_table.filter(|t| !t.trim().is_empty()) {
        m.insert("silver_table".into(), json!(t));
    }
    if let Some(t) = req.gold_table.filter(|t| !t.trim().is_empty()) {
        m.insert("gold_table".into(), json!(t));
    }
    // v2 queue 边（dbos-native-v2 裁决）：QUEUE_EDGE_SUBMIT=1 时跳过 Kafka,
    // 经 DBOS Client 直 enqueue worker-pipe 的 nu 队列——历史幂等挂
    // workflow_id(确定性,含 SUCCESS/ERROR 终态复用),不挂 deduplication_id
    // (仅活跃态);分区键=script(同脚本串行,异脚本并发)。
    if std::env::var("QUEUE_EDGE_SUBMIT").unwrap_or_default() == "1" {
        let wf_id = format!("pipe:nu:queue:{}", _now_millis());
        let mut opts = dbos::EnqueueOptions::new("pipe");
        opts.workflow_id = Some(wf_id.as_str());
        opts.partition_key = Some(req.script.as_str());
        opts.app_name = Some("worker-pipe");
        state
            .client
            .enqueue_with::<serde_json::Value, serde_json::Value, dbos::sysdb::Error>(
                dbos::sysdb::types::QualifiedWorkflowName::new("run_pipe"),
                serde_json::json!({"jobs": [serde_json::Value::Object(m)]}),
                opts,
            )
            .await
            .map_err(|e| (StatusCode::BAD_GATEWAY, format!("enqueue: {e}")))?;
        return Ok(Json(json!({
            "submitted": true,
            "script": req.script,
            "edge": "queue",
            "workflow_id": wf_id,
            "hint": "px jobs 查进度；结果入 output topic（>900KB 走 R2 引用行）"
        })));
    }
    let key = format!("px-{}", _now_millis());
    let offset = worker_core::publish::produce_json(
        &state.kafka_broker,
        "nu",
        0,
        vec![(Some(key), serde_json::Value::Object(m))],
    )
    .await
    .map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;
    let hint = offset.map(|o| format!("pipe:nu:0:worker-pipe:{o}"));
    Ok(Json(json!({
        "submitted": true,
        "script": req.script,
        "topic": "nu",
        "offset": offset,
        "workflow_id_hint": hint,
        "hint": "px jobs 查进度；结果入 output topic（>900KB 走 R2 引用行）"
    })))
}

/// 投递 Quake 资产查询任务（quake topic 经 control produce）
#[derive(Deserialize)]
struct QuakeSubmitReq {
    query: String,
    /// service（默认）| host
    #[serde(default)]
    dataset: Option<String>,
    #[serde(default)]
    size: Option<u32>,
    #[serde(default)]
    max_pages: Option<u32>,
    #[serde(default)]
    latest: Option<bool>,
    #[serde(default)]
    start_time: Option<String>,
    #[serde(default)]
    end_time: Option<String>,
    /// IP 圈定列表（body ip_list；宽表 IP 集拉取用）
    #[serde(default)]
    ips: Option<Vec<String>>,
}

async fn submit_quake(
    State(state): State<Arc<AppState>>,
    Json(req): Json<QuakeSubmitReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    if req.query.trim().is_empty() {
        return Err((StatusCode::BAD_REQUEST, "query 空".into()));
    }
    if let Some(d) = req.dataset.as_deref() {
        if !matches!(d, "service" | "host") {
            return Err((StatusCode::BAD_REQUEST, format!("未知 dataset: {d}")));
        }
    }
    // 只序列化有值字段——null 会挂 schema 校验（InvalidRecord 87 判例）
    let mut m = serde_json::Map::new();
    m.insert("query".into(), json!(req.query));
    if let Some(d) = req.dataset.filter(|d| !d.trim().is_empty()) {
        m.insert("dataset".into(), json!(d));
    }
    if let Some(s) = req.size {
        m.insert("size".into(), json!(s));
    }
    if let Some(p) = req.max_pages {
        m.insert("max_pages".into(), json!(p));
    }
    if let Some(l) = req.latest {
        m.insert("latest".into(), json!(l));
    }
    if let Some(t) = req.start_time.filter(|t| !t.trim().is_empty()) {
        m.insert("start_time".into(), json!(t));
    }
    if let Some(t) = req.end_time.filter(|t| !t.trim().is_empty()) {
        m.insert("end_time".into(), json!(t));
    }
    if let Some(ips) = req.ips.as_deref().filter(|i| !i.is_empty()) {
        m.insert("ips".into(), json!(ips));
    }
    // v2 收网：QUEUE_EDGE_SUBMIT=1 直 enqueue（fetch_quake，queue quake）
    if std::env::var("QUEUE_EDGE_SUBMIT").unwrap_or_default() == "1" {
        let key = m.get("query").and_then(|q| q.as_str()).unwrap_or("quake").to_owned();
        let wf_id = enqueue_queue(
            &state, "quake", "worker-quake", "fetch_quake", &key,
            serde_json::json!({"jobs": [serde_json::Value::Object(m)]}),
        )
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, e))?;
        return Ok(Json(json!({
            "submitted": true, "query": req.query,
            "edge": "queue", "workflow_id": wf_id,
            "hint": "GET /api/v1/workflows/{id} 查进度"
        })));
    }
    let key = format!("px-{}", _now_millis());
    let offset = worker_core::publish::produce_json(
        &state.kafka_broker,
        "asset",
        0,
        vec![(Some(key), serde_json::Value::Object(m))],
    )
    .await
    .map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;
    let hint = offset.map(|o| format!("quake:asset:0:worker-quake:{o}"));
    Ok(Json(json!({
        "submitted": true,
        "query": req.query,
        "topic": "asset",
        "offset": offset,
        "workflow_id_hint": hint,
        "hint": "px jobs 查实际 workflow_id / 限流由 worker 内 AIMD 自适应"
    })))
}

/// 重复任务：fork 全量重放（继承原 inputs 从 step 0 重跑，新 workflow_id）
async fn rerun_workflow(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let forked = format!("{id}-rerun-{}", _now_millis());
    let fork = dbos::Fork {
        forked_id: Some(forked.as_str()),
        ..dbos::Fork::new(id.as_str(), 0)
    };
    let handle = state
        .client
        .fork_with::<serde_json::Value, dbos::EngineOnly>(fork, dbos::ForkOptions::default())
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(Json(json!({
        "rerun": handle.workflow_id(),
        "source": id,
        "start_step": 0,
        "hint": "全量重放（同 inputs 从头跑）；px jobs 查进度"
    })))
}

/// 订阅任务结果（热层 scan-results Avro 流；--job 过滤 / offset 续订）
#[derive(Deserialize)]
struct ScanResultsQuery {
    job: Option<String>,
    offset: Option<i64>,
    limit: Option<usize>,
}

async fn scan_results(
    State(state): State<Arc<AppState>>,
    Query(q): Query<ScanResultsQuery>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let offset = q.offset.unwrap_or(0);
    let recs = worker_core::consume::fetch_records(&state.kafka_broker, "scan-results", 0, offset, 500)
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;
    // 末条 offset+1 = 续订游标（fetch 返回全部现存，px 据此续读）
    let next_offset = recs.last().map(|r| r.offset + 1).unwrap_or(offset);
    let mut rows: Vec<serde_json::Value> = Vec::new();
    for r in &recs {
        if let Some(v) = &r.value {
            rows.extend(
                worker_core::avro::ocf_decode(v)
                    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?,
            );
        }
    }
    // 去重（重复行兜底层之一）：worker 逐块 at-least-once——崩溃重放/超时
    // 重试可产生重复行，Iceberg 冷层 append-only 只增不改（.research
    // nisshi-long-job-produce-patterns 判例），查询语义层去重（保末次）。
    // key=(job_id,url)：同任务内 url 唯一；rerun=新 job_id 其行独立保留。
    let mut seen = std::collections::HashSet::new();
    let mut deduped: Vec<serde_json::Value> = Vec::with_capacity(rows.len());
    for r in rows.iter().rev() {
        let k = format!(
            "{}\u{1}{}",
            r.get("job_id").and_then(|v| v.as_str()).unwrap_or(""),
            r.get("url").and_then(|v| v.as_str()).unwrap_or(""),
        );
        if seen.insert(k) {
            deduped.push(r.clone());
        }
    }
    deduped.reverse();
    rows = deduped;
    if let Some(job) = &q.job {
        rows.retain(|r| {
            r.get("job_id").and_then(|v| v.as_str()) == Some(job.as_str())
                || r.get("workflow_id").and_then(|v| v.as_str()) == Some(job.as_str())
        });
    }
    let count = rows.len();
    if let Some(l) = q.limit {
        rows.truncate(l);
    }
    Ok(Json(json!({
        "rows": rows, "count": count,
        "scanned": recs.len(), "next_offset": next_offset,
    })))
}

// ---------------- sysdb 只读查询面（owner 调度语义定形：面向 DBOS 的 psql）----------------

#[derive(Deserialize)]
struct SysdbQueryReq {
    /// 只读 SQL（仅 SELECT/WITH；分号截断防多语句）
    sql: String,
    /// 行数帽（默认 100，上限 1000）
    #[serde(default)]
    limit: Option<usize>,
}

/// sysdb 只读直查：DBOS system database 的 workflow_status /
/// operation_outputs / workflow_input / workflow_output 等系统表。
/// 语义=K8s 的 etcd 直读同构（调度走 Client API，状态面直查库）。
/// 安全门：①仅 SELECT/WITH 开头 ②分号截断单语句 ③行数帽 ④默认
/// 只读连接串（DBOS_SYSTEM_DATABASE_URL 派生——复用运行时凭据）。
async fn sysdb_query(
    State(state): State<Arc<AppState>>,
    Json(req): Json<SysdbQueryReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let sql = req.sql.trim().trim_end_matches(';');
    let head = sql.split_whitespace().next().unwrap_or("").to_uppercase();
    if head != "SELECT" && head != "WITH" {
        return Err((StatusCode::BAD_REQUEST, "仅允许 SELECT/WITH（只读面）".into()));
    }
    if sql.contains(';') {
        return Err((StatusCode::BAD_REQUEST, "多语句拒绝（单条只读查询）".into()));
    }
    let limit = req.limit.unwrap_or(100).min(1000);
    // 只读包裹:外层子查询帽行数
    let wrapped = format!("SELECT * FROM ({sql}) AS q LIMIT {limit}");
    let rows = state
        .sysdb_query(&wrapped)
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, format!("sysdb: {e}")))?;
    Ok(Json(json!({ "rows": rows, "count": rows.len() })))
}

/// 任务回执（scan-done JSON topic 按 workflow_id 精确取）
#[derive(Deserialize)]
struct ScanReceiptQuery {
    id: String,
}

async fn scan_receipt(
    State(state): State<Arc<AppState>>,
    Query(q): Query<ScanReceiptQuery>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let recs = worker_core::consume::fetch_records(&state.kafka_broker, "http-done", 0, 0, 500)
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;
    for r in recs.iter().rev() {
        let Some(v) = &r.value else { continue };
        let Ok(val) = serde_json::from_slice::<serde_json::Value>(v) else { continue };
        if val.get("workflow_id").and_then(|x| x.as_str()) == Some(q.id.as_str()) {
            return Ok(Json(val));
        }
    }
    Err((StatusCode::NOT_FOUND, format!("回执未到（任务未完成？）: {}", q.id)))
}

#[derive(Deserialize)]
struct PresignQuery {
    key: String,
    #[serde(default = "default_ttl")]
    ttl_secs: u64,
}
fn default_ttl() -> u64 {
    3600
}

async fn presign(
    State(state): State<Arc<AppState>>,
    Query(q): Query<PresignQuery>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    // dev 形态无鉴权时也要防滥用：仅 dev；生产必设 CONTROL_API_TOKEN
    if state.token.is_none() {
        tracing::warn!("presign 在无鉴权模式下被调用（dev）");
    }
    let cfg = worker_core::config::R2Config::from_env()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let store = worker_core::r2::build_store(&cfg)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let url = worker_core::r2::presign_get(&store, &q.key, Duration::from_secs(q.ttl_secs))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(json!({ "url": url, "ttl_secs": q.ttl_secs })))
}

#[derive(Deserialize)]
struct RecoverReq {
    app: String,
    executor_ids: Vec<String>,
}

async fn recover(
    State(state): State<Arc<AppState>>,
    Json(req): Json<RecoverReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let base = state
        .admin_url(&req.app)
        .ok_or((StatusCode::NOT_FOUND, format!("未注册的 worker 应用: {}", req.app)))?
        .to_owned();
    let resp = state
        .http
        .post(format!("{base}/admin/recover-workflows"))
        .json(&json!({ "executor_ids": req.executor_ids }))
        .send()
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;
    let status = resp.status();
    let body: serde_json::Value = resp.json().await.unwrap_or(json!({}));
    Ok(Json(json!({ "worker": req.app, "status": status.as_u16(), "result": body })))
}

/// 上传文件字节 → R2 → 回共享 URL。
///
/// 内置分享道（owner 裁定 2026-12-31：R2 文件分享要内置）：
/// - 默认公共桶 dbos-app-public（r2.dev 稳定直链，R2_PUBLIC_BASE 配基址）
/// - `?private=1` 改走主桶 presign（限时签名链接）
#[derive(Deserialize)]
struct ShareQuery {
    name: String,
    /// 秒；仅 private=1 时生效（presign TTL）
    #[serde(default = "default_ttl")]
    ttl_secs: u64,
    /// 1 = 主桶 presign；缺省 0 = 公共桶直链
    #[serde(default)]
    private: u8,
}

async fn share(
    State(state): State<Arc<AppState>>,
    Query(q): Query<ShareQuery>,
    body: axum::body::Bytes,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    if body.is_empty() {
        return Err((StatusCode::BAD_REQUEST, "空文件".into()));
    }
    // key 清洗：只留安全字符，防路径穿越
    let safe: String = q
        .name
        .chars()
        .filter(|c| c.is_alphanumeric() || matches!(c, '.' | '-' | '_'))
        .collect();
    if safe.is_empty() {
        return Err((StatusCode::BAD_REQUEST, "非法文件名".into()));
    }
    let key = format!("exports/{safe}");

    let mut cfg = worker_core::config::R2Config::from_env()
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let public_base = std::env::var("R2_PUBLIC_BASE").ok().filter(|b| !b.is_empty());

    let url = if q.private == 1 {
        // 主桶 + presign
        let store = worker_core::r2::build_store(&cfg)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        use object_store::ObjectStoreExt;
        store
            .put(&object_store::path::Path::from(key.as_str()),
                 object_store::PutPayload::from(body.to_vec()))
            .await
            .map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;
        let u = worker_core::r2::presign_get(&store, &key, Duration::from_secs(q.ttl_secs))
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        u.to_string()
    } else {
        // 公共桶直链（r2.dev）
        let base = public_base.ok_or((
            StatusCode::PRECONDITION_FAILED,
            "R2_PUBLIC_BASE 未配置（公共桶 r2.dev 基址）".into(),
        ))?;
        cfg.bucket = "dbos-app-public".to_owned();
        let store = worker_core::r2::build_store(&cfg)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        use object_store::ObjectStoreExt;
        store
            .put(&object_store::path::Path::from(key.as_str()),
                 object_store::PutPayload::from(body.to_vec()))
            .await
            .map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;
        format!("{}/{}", base.trim_end_matches('/'), key)
    };

    tracing::info!(%key, bytes = body.len(), private = q.private, "shared file");
    Ok(Json(json!({ "url": url, "key": key, "bytes": body.len() })))
}

async fn events(State(state): State<Arc<AppState>>) -> Sse<impl Stream<Item = Result<Event, String>>> {

    let stream = sse::workflow_events(state);
    Sse::new(stream).keep_alive(KeepAlive::default())
}

// BTreeMap 引用防未用告警（events 后续扩展用）
#[allow(dead_code)]
type _Ev = BTreeMap<String, String>;
