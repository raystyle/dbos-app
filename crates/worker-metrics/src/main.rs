//! worker-metrics：worker-core 框架上的示例 worker（新 worker 照此三件套复制）。
//!
//! 三件套：①输入/输出类型 ②workflow 函数（step 化：compute→publish）
//!        ③parse 回调（消费批 → workflow 输入）+ main 装配。

use dbos::{Config, DBOS};
use serde::{Deserialize, Serialize};
use worker_core::app::run_app;
use worker_core::compute::run_blocking;
use worker_core::poller::{ConsumedRecord, PollerConfig};
use worker_core::publish::produce_json;

const APP_NAME: &str = "worker-metrics";
const INPUT_TOPIC: &str = "metrics";
const OUTPUT_TOPIC: &str = "metrics-summary";
const ID_PREFIX: &str = "metrics-summary";

/// workflow 应用错误（thiserror + serde + Clone，DurableError 约定）
#[derive(Debug, Clone, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "kind", content = "message", rename_all = "snake_case")]
pub enum WorkerError {
    #[error("io: {0}")]
    Io(String),
    #[error("kafka: {0}")]
    Kafka(String),
}

// ① 类型 ---------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MetricRecord {
    #[serde(default)]
    user: String,
    event: String,
    score: i64,
    #[serde(default)]
    ts: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BatchInput {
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

// ② workflow：compute（Polars）→ publish（Kafka，step 内） ------------------

async fn summarize_metrics(input: BatchInput) -> dbos::Result<BatchOutput, WorkerError> {
    let records = input.records.clone();

    let records2 = records.clone();
    let groups: Vec<GroupSummary> =
        dbos::step::<Vec<GroupSummary>, WorkerError, _, _>("compute_groups", move || {
            let records = records2.clone();
            async move {
                run_blocking(move || compute_groups(records))
                    .await
                    .map_err(|e| dbos::Error::Application(WorkerError::Io(e.to_string())))
            }
        })
        .await?;

    let wf_id = dbos::workflow_id().unwrap_or_default();
    let groups: Vec<GroupSummary> = groups
        .into_iter()
        .map(|mut g| {
            g.source_workflow_id = wf_id.clone();
            g
        })
        .collect();

    let to_produce = groups.clone();
    dbos::step::<(), WorkerError, _, _>("publish_summary", move || {
        let to_produce = to_produce.clone();
        async move {
            let broker =
                std::env::var("KAFKA_BROKER_URL").unwrap_or_else(|_| "tcp://127.0.0.1:9092".into());
            let records = to_produce
                .iter()
                .map(|g| {
                    (
                        Some(g.event.clone()),
                        serde_json::json!({
                            "event": g.event, "count": g.count,
                            "avg_score": g.avg_score, "max_score": g.max_score,
                            "source_workflow_id": g.source_workflow_id,
                        }),
                    )
                })
                .collect();
            produce_json(&broker, OUTPUT_TOPIC, 0, records)
                .await
                .map_err(|e| dbos::Error::Application(WorkerError::Kafka(e.to_string())))
        }
    })
    .await?;

    Ok(BatchOutput {
        output_topic: OUTPUT_TOPIC.to_owned(),
        produced: groups.len(),
        groups,
    })
}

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

// ③ parse 回调 + main 装配 -------------------------------------------------

fn parse_batch(batch: Vec<ConsumedRecord>) -> Result<BatchInput, String> {
    let mut records = Vec::with_capacity(batch.len());
    for r in &batch {
        let v = r.value.as_deref().ok_or("record without value")?;
        let m: MetricRecord =
            serde_json::from_slice(v).map_err(|e| format!("offset {}: {e}", r.offset))?;
        records.push(m);
    }
    Ok(BatchInput { records })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    worker_core::app::init_logging();

    let config = Config {
        app_version: Some(env!("CARGO_PKG_VERSION").to_owned()),
        ..Config::from_env(APP_NAME)
    };
    let dbos = DBOS::new(config);
    let workflow = dbos.register_workflow("summarize_metrics", summarize_metrics)?;

    run_app(
        APP_NAME,
        std::env::var("WORKER_ADMIN_PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(3001),
        dbos,
        workflow,
        PollerConfig::from_env(APP_NAME, &[INPUT_TOPIC]),
        ID_PREFIX.to_owned(),
        parse_batch,
    )
    .await
}
