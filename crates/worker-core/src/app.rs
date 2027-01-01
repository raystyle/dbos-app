//! worker 应用引导：launch → poller 后台 → admin 恢复路由 → 优雅关停。
//!
//! 新 worker 的 main 只需：构造 Config → DBOS::new → register_workflow → run_app
//! （topic poller 形）或 serve_admin（v2 queue 边形，无 Kafka 依赖）。
//! admin 路由是 control 恢复协调的入口（recover_workflows 只能点名已停 executor）。

use std::net::SocketAddr;

use dbos::{DBOS, WorkflowRef};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde::Serialize;

use crate::poller::{self, PollerConfig, ParseRecord};

#[derive(Deserialize)]
struct RecoverRequest {
    executor_ids: Vec<String>,
}

/// 启动一个 DBOS worker 应用（阻塞至关停信号）。
///
/// - `app_name`：DBOS 应用名（与注册名一致，3-256 小写字母/数字/中划线/下划线）
/// - `admin_port`：admin/health 路由端口（control 恢复协调入口）
/// - `dbos`/`workflow`：已注册（本函数内 launch，注册必须在调用前完成）
/// - `id_prefix`：poller 派生的幂等 workflow_id 前缀
pub async fn run_app<P, R, E>(
    app_name: &str,
    admin_port: u16,
    dbos: DBOS,
    workflow: WorkflowRef<P, R, E>,
    poller_cfg: PollerConfig,
    id_prefix: String,
    parse: ParseRecord<P>,
) -> Result<(), Box<dyn std::error::Error>>
where
    P: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    R: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    E: serde::Serialize + DeserializeOwned + Clone + Send + Sync + std::error::Error + 'static,
{
    dbos.launch().await?;
    tracing::info!(app = app_name, version = env!("CARGO_PKG_VERSION"), "dbos launched");

    tokio::spawn(poller::run(poller_cfg, workflow, id_prefix, parse));

    let dbos_api = dbos.clone();
    let app = axum::Router::new()
        .route("/healthz", axum::routing::get(|| async { "ok" }))
        .route(
            "/admin/recover-workflows",
            axum::routing::post(
                |axum::Json(req): axum::Json<RecoverRequest>| async move {
                    let ids: Vec<&str> = req.executor_ids.iter().map(|s| s.as_str()).collect();
                    match dbos_api.recover_workflows(&ids).await {
                        Ok(recovered) => (
                            axum::http::StatusCode::OK,
                            axum::Json(serde_json::json!({ "recovered": recovered })),
                        ),
                        Err(e) => (
                            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                            axum::Json(serde_json::json!({ "error": e.to_string() })),
                        ),
                    }
                },
            ),
        );

    let addr = SocketAddr::from(([0, 0, 0, 0], admin_port));
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(%addr, "admin route listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let ctrl_c = async { tokio::signal::ctrl_c().await.ok() };
            #[cfg(unix)]
            let term = async {
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("SIGTERM handler")
                    .recv()
                    .await;
            };
            #[cfg(not(unix))]
            let term = std::future::pending::<()>();
            tokio::select! { _ = ctrl_c => {}, _ = term => {} }
        })
        .await?;

    // 优雅关停：运行中的 workflow 不失败，下次 launch 恢复
    dbos.shutdown().await;
    Ok(())
}

/// run_app 的扩展形：额外挂 worker 自有路由（四接口面——worker-browser
/// 的 API/CDP/UI 判例）。admin 路由（healthz/recover）+ extra 合并。
pub async fn run_app_with_router<P, R, E>(
    app_name: &str,
    admin_port: u16,
    dbos: DBOS,
    workflow: WorkflowRef<P, R, E>,
    poller_cfg: PollerConfig,
    id_prefix: String,
    parse: ParseRecord<P>,
    extra: axum::Router,
) -> Result<(), Box<dyn std::error::Error>>
where
    P: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    R: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    E: serde::Serialize + DeserializeOwned + Clone + Send + Sync + std::error::Error + 'static,
{
    dbos.launch().await?;
    tracing::info!(app = app_name, version = env!("CARGO_PKG_VERSION"), "dbos launched");

    tokio::spawn(poller::run(poller_cfg, workflow, id_prefix, parse));

    let dbos_api = dbos.clone();
    let app = axum::Router::new()
        .route("/healthz", axum::routing::get(|| async { "ok" }))
        .route(
            "/admin/recover-workflows",
            axum::routing::post(
                |axum::Json(req): axum::Json<RecoverRequest>| async move {
                    let ids: Vec<&str> = req.executor_ids.iter().map(|s| s.as_str()).collect();
                    match dbos_api.recover_workflows(&ids).await {
                        Ok(recovered) => (
                            axum::http::StatusCode::OK,
                            axum::Json(serde_json::json!({ "recovered": recovered })),
                        ),
                        Err(e) => (
                            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                            axum::Json(serde_json::json!({ "error": e.to_string() })),
                        ),
                    }
                },
            ),
        )
        .merge(extra);

    let addr = SocketAddr::from(([0, 0, 0, 0], admin_port));
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(%addr, "admin route listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let ctrl_c = async { tokio::signal::ctrl_c().await.ok() };
            #[cfg(unix)]
            let term = async {
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("SIGTERM handler")
                    .recv()
                    .await;
            };
            #[cfg(not(unix))]
            let term = std::future::pending::<()>();
            tokio::select! { _ = ctrl_c => {}, _ = term => {} }
        })
        .await?;

    dbos.shutdown().await;
    Ok(())
}

/// queue 边模式引导（五 worker 收网模板——pipe 判例泛化）：
/// launch → register_queue → 可选 spawn 附加循环 → serve_admin。
/// `queue_name` 归本 app 所有（注册即持有）；`extra` 在 launch 后
/// 运行（如 pipe 的 silver sync 循环）。
pub async fn run_queue_edge(
    app_name: &str,
    admin_port: u16,
    dbos: DBOS,
    queue_name: &str,
    concurrency: usize,
    extra: Option<tokio::task::JoinHandle<()>>,
) -> Result<(), Box<dyn std::error::Error>> {
    dbos.launch().await?;
    dbos.register_queue(
        queue_name,
        dbos::QueueOptions {
            worker_concurrency: Some(concurrency as i32),
            ..Default::default()
        },
        dbos::QueueConflict::UpdateIfLatestVersion,
    )
    .await?;
    tracing::info!(queue = queue_name, "queue edge mode（无 Kafka 消费）");
    if let Some(task) = extra {
        let _ = task; // 持有不弃（任务自跑）
    }
    serve_admin(app_name, admin_port, dbos).await
}

/// run_queue_edge 的扩展形：额外挂 worker 自有路由（browser 四接口判例）。
pub async fn run_queue_edge_with_router(
    app_name: &str,
    admin_port: u16,
    dbos: DBOS,
    queue_name: &str,
    concurrency: usize,
    extra: axum::Router,
) -> Result<(), Box<dyn std::error::Error>> {
    dbos.launch().await?;
    dbos.register_queue(
        queue_name,
        dbos::QueueOptions {
            worker_concurrency: Some(concurrency as i32),
            ..Default::default()
        },
        dbos::QueueConflict::UpdateIfLatestVersion,
    )
    .await?;
    tracing::info!(queue = queue_name, "queue edge mode（无 Kafka 消费）");
    serve_admin_with_router(app_name, admin_port, dbos, extra).await
}

/// serve_admin 的扩展形（extra router 合并）。
pub async fn serve_admin_with_router(
    app_name: &str,
    admin_port: u16,
    dbos: DBOS,
    extra: axum::Router,
) -> Result<(), Box<dyn std::error::Error>> {
    tracing::info!(app = app_name, version = env!("CARGO_PKG_VERSION"), "admin face starting");

    let dbos_api = dbos.clone();
    let app = axum::Router::new()
        .route("/healthz", axum::routing::get(|| async { "ok" }))
        .route(
            "/admin/recover-workflows",
            axum::routing::post(
                |axum::Json(req): axum::Json<RecoverRequest>| async move {
                    let ids: Vec<&str> = req.executor_ids.iter().map(|s| s.as_str()).collect();
                    match dbos_api.recover_workflows(&ids).await {
                        Ok(recovered) => (
                            axum::http::StatusCode::OK,
                            axum::Json(serde_json::json!({ "recovered": recovered })),
                        ),
                        Err(e) => (
                            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                            axum::Json(serde_json::json!({ "error": e.to_string() })),
                        ),
                    }
                },
            ),
        )
        .merge(extra);

    let addr = SocketAddr::from(([0, 0, 0, 0], admin_port));
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(%addr, "admin route listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let ctrl_c = async { tokio::signal::ctrl_c().await.ok() };
            #[cfg(unix)]
            let term = async {
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("SIGTERM handler")
                    .recv()
                    .await;
            };
            #[cfg(not(unix))]
            let term = std::future::pending::<()>();
            tokio::select! { _ = ctrl_c => {}, _ = term => {} }
        })
        .await?;

    dbos.shutdown().await;
    Ok(())
}

/// admin/health 路由面（queue 边形态 worker 用：无 poller，只留恢复协调
/// 入口与存活探针）。
///
/// **不 launch**——调用方须先 `dbos.launch()`（判例：`register_queue` 是
/// sysdb 行写，须在 launch 后；QUEUE_EDGE 形 worker 的序 = launch →
/// register_queue → 本函数）。
///
/// 恢复协调：`recover_workflows` 只能点名已停 executor——control 按稳定
/// executor_id + 本体 worker 映射触发（v2 裁判：死信=终态行，查询面走
/// control list_workflows(status)）。
pub async fn serve_admin(
    app_name: &str,
    admin_port: u16,
    dbos: DBOS,
) -> Result<(), Box<dyn std::error::Error>> {
    tracing::info!(app = app_name, version = env!("CARGO_PKG_VERSION"), "admin face starting");

    let dbos_api = dbos.clone();
    let app = axum::Router::new()
        .route("/healthz", axum::routing::get(|| async { "ok" }))
        .route(
            "/admin/recover-workflows",
            axum::routing::post(
                |axum::Json(req): axum::Json<RecoverRequest>| async move {
                    let ids: Vec<&str> = req.executor_ids.iter().map(|s| s.as_str()).collect();
                    match dbos_api.recover_workflows(&ids).await {
                        Ok(recovered) => (
                            axum::http::StatusCode::OK,
                            axum::Json(serde_json::json!({ "recovered": recovered })),
                        ),
                        Err(e) => (
                            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                            axum::Json(serde_json::json!({ "error": e.to_string() })),
                        ),
                    }
                },
            ),
        );

    let addr = SocketAddr::from(([0, 0, 0, 0], admin_port));
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(%addr, "admin route listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let ctrl_c = async { tokio::signal::ctrl_c().await.ok() };
            #[cfg(unix)]
            let term = async {
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("SIGTERM handler")
                    .recv()
                    .await;
            };
            #[cfg(not(unix))]
            let term = std::future::pending::<()>();
            tokio::select! { _ = ctrl_c => {}, _ = term => {} }
        })
        .await?;

    dbos.shutdown().await;
    Ok(())
}

/// main 的公共前置：dotenvy + tracing（RUST_LOG，默认 info）。
/// 注意 tracing 默认写 stdout；容器部署若要 stderr 需自行调整。
pub fn init_logging() {
    // v2 OTel：OTLP endpoint 配置时直推 OpenObserve（stdout 双写）；
    // 否则纯 stdout（dev 形）——见 telemetry.rs（v2-otel-observability）
    let _guard = crate::telemetry::init("worker");
    // guard 进程生命周期持有（main 里应改为持 telemetry::init 的返回值）
}

/// worker 的 DBOS Config（共用 main 必须用这个构造）。
/// 判例：共享 system database 下 `application_version` 全局唯一——两个 worker
/// 都用裸 CARGO_PKG_VERSION 会 RegisteredByAnother 启动即崩。app_name 前缀隔离。
pub fn worker_config(app_name: &str) -> dbos::Config {
    dbos::Config {
        app_version: Some(format!("{app_name}-{}", env!("CARGO_PKG_VERSION"))),
        ..dbos::Config::from_env(app_name)
    }
}
