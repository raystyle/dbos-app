//! worker-metrics：首个 DBOS worker。
//!
//! 架构（两总线分工）：
//! - Kafka topic = 数据交接面：poller 消费 `metrics` 记录，聚合产物 produce 到 `metrics-summary`
//!   （Nisshi 湖写落 R2）
//! - DBOS = 任务调度面：poller 每批派一个幂等 workflow（workflow_id 由 topic:partition:offset 派生），
//!   crash 后 launch() 自动恢复 PENDING
//!
//! 外部 IO（Kafka produce）只在 step 内；Polars 计算走 spawn_blocking（worker-core 约定）。

use std::time::Duration;

use dbos::{Config, DBOS, StartOptions, WorkflowRef};
use nisshi_client::{consumer::NoRebalanceListener, consumer::ConsumerRecord, Consumer};
use nisshi_sans_io::{
    Ack, ProduceRequest,
    produce_request::{PartitionProduceData, TopicProduceData},
    record::{Record, deflated, inflated},
};
use serde::{Deserialize, Serialize};
use worker_core::compute::run_blocking;

const APP_NAME: &str = "worker-metrics";
const INPUT_TOPIC: &str = "metrics";
const OUTPUT_TOPIC: &str = "metrics-summary";
const GROUP_ID: &str = "worker-metrics";

/// workflow 应用错误类型（skill 约定：serde + std::error::Error）
#[derive(Debug, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "kind", content = "message", rename_all = "snake_case")]
pub enum WorkerError {
    #[error("io: {0}")]
    Io(String),
    #[error("kafka: {0}")]
    Kafka(String),
}

impl From<anyhow::Error> for WorkerError {
    fn from(e: anyhow::Error) -> Self {
        WorkerError::Io(e.to_string())
    }
}

// ---------------------------------------------------------------------------
// 数据类型
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MetricRecord {
    #[serde(default)]
    user: String,
    event: String,
    score: i64,
    #[serde(default)]
    ts: i64,
}

/// workflow 输入：一批消费到的记录（小 JSON 批；引用传递规则针对 GB 级 blob）
#[derive(Debug, Clone, Serialize, Deserialize)]
struct BatchInput {
    partition: i32,
    first_offset: i64,
    last_offset: i64,
    records: Vec<MetricRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct GroupSummary {
    event: String,
    count: u32,
    avg_score: f64,
    max_score: i64,
    source_workflow_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BatchOutput {
    output_topic: String,
    produced: usize,
    groups: Vec<GroupSummary>,
}

// ---------------------------------------------------------------------------
// workflow：compute（Polars）→ publish（Kafka produce，step 内）
// ---------------------------------------------------------------------------

async fn summarize_metrics(input: BatchInput) -> dbos::Result<BatchOutput, WorkerError> {
    let records = input.records.clone();

    // step 1: 计算（CPU 重活 → spawn_blocking，Polars lazy 聚合）
    // step 体返回裸 Result<T, E>；await 得 Result<T, dbos::Error<E>>
    // 闭包是 FnMut（step 可重试）：每次调用 clone records
    let records_for_step = records.clone();
    let groups: Vec<GroupSummary> =
        dbos::step::<Vec<GroupSummary>, WorkerError, _, _>("compute_groups", move || {
            let records = records_for_step.clone();
            async move {
                run_blocking(move || -> anyhow::Result<Vec<GroupSummary>> {
                    compute_groups(records)
                })
                .await
                .map_err(|e| dbos::Error::Application(WorkerError::Io(e.to_string())))
            }
        })
        .await?;

    // workflow_id 从上下文取（产物血缘）
    let wf_id = dbos::workflow_id().unwrap_or_default();
    let groups: Vec<GroupSummary> = groups
        .into_iter()
        .map(|mut g| {
            g.source_workflow_id = wf_id.clone();
            g
        })
        .collect();

    // step 2: 发布到输出 topic（外部 IO 在 step 内，at-least-once）
    let to_produce = groups.clone();
    dbos::step::<(), WorkerError, _, _>("publish_summary", move || {
        let to_produce = to_produce.clone();
        async move {
            publish_groups(to_produce)
                .await
                .map_err(dbos::Error::Application)
        }
    })
    .await?;

    Ok(BatchOutput {
        output_topic: OUTPUT_TOPIC.to_owned(),
        produced: groups.len(),
        groups,
    })
}

/// Polars 聚合（同步重计算，运行在 spawn_blocking 里）
fn compute_groups(records: Vec<MetricRecord>) -> anyhow::Result<Vec<GroupSummary>> {
    use polars::prelude::*;
    let df = df![
        "event" => records.iter().map(|r| r.event.as_str()).collect::<Vec<_>>(),
        "score" => records.iter().map(|r| r.score).collect::<Vec<_>>(),
    ]?;
    let agg = df
        .lazy()
        .group_by([col("event")])
        .agg([
            col("score").count().alias("count"),
            col("score").mean().alias("avg_score"),
            col("score").max().alias("max_score"),
        ])
        .collect()?;
    let mut out = Vec::new();
    let events = agg.column("event")?.str()?;
    let counts = agg.column("count")?.u32()?;
    let avgs = agg.column("avg_score")?.f64()?;
    let maxs = agg.column("max_score")?.i64()?;
    for i in 0..agg.height() {
        out.push(GroupSummary {
            event: events.get(i).unwrap_or_default().to_owned(),
            count: counts.get(i).unwrap_or_default(),
            avg_score: avgs.get(i).unwrap_or_default(),
            max_score: maxs.get(i).unwrap_or_default(),
            source_workflow_id: String::new(),
        });
    }
    Ok(out)
}

/// Kafka produce（nisshi-client）。返回 Err 时 step 重试（at-least-once）。
async fn publish_groups(groups: Vec<GroupSummary>) -> Result<(), WorkerError> {
    let broker: url::Url = std::env::var("KAFKA_BROKER_URL")
        .unwrap_or_else(|_| "tcp://127.0.0.1:9092".to_owned())
        .parse()
        .map_err(|e: url::ParseError| WorkerError::Kafka(e.to_string()))?;
    let origin = nisshi_client::ConnectionManager::builder(broker)
        .client_id(Some(APP_NAME.to_owned()))
        .build()
        .await
        .map(nisshi_client::Client::new)
        .map_err(|e| WorkerError::Kafka(e.to_string()))?;

    let mut builder = inflated::Batch::builder();
    for g in &groups {
        let key = g.event.clone();
        let value = serde_json::json!({
            "event": g.event, "count": g.count,
            "avg_score": g.avg_score, "max_score": g.max_score,
            "source_workflow_id": g.source_workflow_id,
        });
        builder = builder.record(
            Record::builder()
                .key(Some(bytes::Bytes::from(key.into_bytes())))
                .value(Some(bytes::Bytes::from(value.to_string().into_bytes()))),
        );
    }
    let frame = builder
        .build()
        .map(|batch| inflated::Frame { batches: vec![batch] })
        .and_then(deflated::Frame::try_from)
        .map_err(|e| WorkerError::Kafka(e.to_string()))?;

    let resp = origin
        .call(
            ProduceRequest::default()
                .timeout_ms(30_000) // pitfall：Nisshi 湖写 R2 首批延迟，放宽 deadline
                .acks(Ack::Leader.into())
                .topic_data(Some(
                    [TopicProduceData::default()
                        .name(OUTPUT_TOPIC.to_owned())
                        .partition_data(Some(
                            [PartitionProduceData::default()
                                .index(0)
                                .records(Some(frame))]
                            .into(),
                        ))]
                    .into(),
                )),
        )
        .await
        .map_err(|e: nisshi_client::Error| WorkerError::Kafka(e.to_string()))?;
    // 分区级错误在响应体里（如 topic 不存在）——Debug 全量记录便于排查
    tracing::info!(?resp, groups = groups.len(), "produced");
    Ok(())
}

// ---------------------------------------------------------------------------
// poller：Kafka 消费 → 幂等派发 workflow → 成功后提交 offset
// ---------------------------------------------------------------------------

async fn run_poller(dbos: DBOS, workflow: WorkflowRef<BatchInput, BatchOutput, WorkerError>) {
    let bootstrap = std::env::var("KAFKA_BOOTSTRAP").unwrap_or_else(|_| "127.0.0.1:9092".into());
    let consumer = match Consumer::new([
        ("bootstrap.servers", bootstrap),
        ("group.id", GROUP_ID.to_owned()),
        ("client.id", APP_NAME.to_owned()),
        // 新消费组从最早开始（默认 latest 会漏掉启动前投的记录）
        ("auto.offset.reset", "earliest".to_owned()),
        // 关自动提交：只在 workflow 派发成功后手动 commit（裁定模式）
        ("enable.auto.commit", "false".to_owned()),
    ]) {
        Ok(c) => c,
        Err(e) => {
            tracing::error!(?e, "consumer init failed");
            return;
        }
    };
    if let Err(e) = consumer.subscribe([INPUT_TOPIC], NoRebalanceListener) {
        tracing::error!(?e, "subscribe failed");
        return;
    }
    tracing::info!(topic = INPUT_TOPIC, group = GROUP_ID, "poller started");

    loop {
        let batch = match consumer.poll(Duration::from_secs(1)).await {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(?e, "poll error, retrying");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        if batch.is_empty() {
            continue;
        }
        if let Err(e) = handle_batch(&workflow, batch).await {
            tracing::error!(?e, "batch dispatch failed（offset 不提交，下轮重投）");
            continue; // 不提交 offset：redelivery 由幂等 workflow_id 吸收
        }
        if let Err(e) = consumer.commit_sync(None, None).await {
            tracing::error!(?e, "commit failed");
        }
        let _ = &dbos;
    }
}

async fn handle_batch(
    workflow: &WorkflowRef<BatchInput, BatchOutput, WorkerError>,
    batch: Vec<ConsumerRecord>,
) -> Result<(), anyhow::Error> {
    let partition = batch.first().map(|r| r.partition).unwrap_or(0);
    let first = batch.first().map(|r| r.offset).unwrap_or(0);
    let last = batch.last().map(|r| r.offset).unwrap_or(0);

    let mut records = Vec::with_capacity(batch.len());
    for r in &batch {
        let value = r
            .value
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("record without value at offset {}", r.offset))?;
        let m: MetricRecord = serde_json::from_slice(value)
            .map_err(|e| anyhow::anyhow!("bad record at offset {}: {e}", r.offset))?;
        records.push(m);
    }
    let input = BatchInput { partition, first_offset: first, last_offset: last, records };

    // 幂等派发：重投/重启时同 ID 返回已有 workflow
    let wf_id = format!("metrics-summary:{INPUT_TOPIC}:{partition}:{first}-{last}");
    let handle = workflow
        .start_with(
            input,
            StartOptions {
                workflow_id: Some(&wf_id),
                ..Default::default()
            },
        )
        .await?;
    tracing::info!(workflow = %handle.workflow_id(), "dispatched");
    Ok(())
}

// ---------------------------------------------------------------------------
// main：launch → poller 后台 → admin 路由（供 control 触发恢复）
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(std::env::var("RUST_LOG").unwrap_or_else(|_| "info".into()))
        .init();

    // DBOS_SYSTEM_DATABASE_URL 由 from_env 读取
    let config = Config {
        app_version: Some(env!("CARGO_PKG_VERSION").to_owned()),
        ..Config::from_env(APP_NAME)
    };
    let dbos = DBOS::new(config);
    let workflow = dbos.register_workflow("summarize_metrics", summarize_metrics)?;
    dbos.launch().await?;
    tracing::info!(app = APP_NAME, version = env!("CARGO_PKG_VERSION"), "dbos launched");

    // poller 后台任务
    tokio::spawn(run_poller(dbos.clone(), workflow.clone()));

    // admin 路由：control 的恢复协调入口（recover_workflows 只能点名已停 executor）
    let dbos_for_api = dbos.clone();
    let app = axum::Router::new()
        .route("/healthz", axum::routing::get(|| async { "ok" }))
        .route(
            "/admin/recover-workflows",
            axum::routing::post(
                |axum::Json(req): axum::Json<RecoverRequest>| async move {
                    let ids: Vec<&str> = req.executor_ids.iter().map(|s| s.as_str()).collect();
                    match dbos_for_api.recover_workflows(&ids).await {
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
    let port: u16 = std::env::var("WORKER_ADMIN_PORT")
        .unwrap_or_else(|_| "3001".into())
        .parse()?;
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await?;
    tracing::info!(port, "admin route listening");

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

#[derive(Deserialize)]
struct RecoverRequest {
    executor_ids: Vec<String>,
}
