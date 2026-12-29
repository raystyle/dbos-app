//! 通用 Kafka poller：topic → 幂等 DBOS workflow 派发 → 成功后提交 offset。
//!
//! 固化的实测配置（勿改）：`enable.auto.commit=false`（空转也会提交 position，
//! 压过 earliest）+ `auto.offset.reset=earliest`（新组不漏存量）。
//! 派发失败不提交 offset：redelivery 由幂等 workflow_id 吸收。

use std::time::Duration;

use dbos::{StartOptions, WorkflowRef};
use nisshi_client::{consumer::NoRebalanceListener, consumer::ConsumerRecord, Consumer};
use serde::de::DeserializeOwned;
use serde::Serialize;

#[derive(Debug, Clone)]
pub struct PollerConfig {
    /// host:port 形态（如 127.0.0.1:9092）
    pub bootstrap: String,
    pub group_id: String,
    pub topics: Vec<String>,
}

impl PollerConfig {
    pub fn from_env(app_name: &str, topics: &[&str]) -> Self {
        Self {
            bootstrap: std::env::var("KAFKA_BOOTSTRAP")
                .unwrap_or_else(|_| "127.0.0.1:9092".to_owned()),
            group_id: app_name.to_owned(),
            topics: topics.iter().map(|s| s.to_string()).collect(),
        }
    }
}

/// 消费批 → workflow 输入。Err 时本批跳过并告警（不重投，避免毒丸堵死队列）；
/// 需要重投语义的解析失败应返回 Err 并由调用方决定。
pub type ParseBatch<P> = fn(Vec<ConsumedRecord>) -> Result<P, String>;

/// 消费到的记录（脱壳 ConsumerRecord，value 为原始 JSON bytes）
#[derive(Debug, Clone)]
pub struct ConsumedRecord {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
}

/// 幂等 workflow_id 派生：默认 `f"{prefix}:{topic}:{partition}:{first}-{last}"`
pub fn default_workflow_id(prefix: &str, topic: &str, partition: i32, first: i64, last: i64) -> String {
    format!("{prefix}:{topic}:{partition}:{first}-{last}")
}

/// 运行 poller（通常由 [`crate::app::run_app`] 后台拉起，不直接调用）。
pub async fn run<P, R, E>(
    cfg: PollerConfig,
    workflow: WorkflowRef<P, R, E>,
    id_prefix: String,
    parse: ParseBatch<P>,
) where
    P: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    R: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    E: serde::Serialize + DeserializeOwned + Clone + Send + Sync + std::error::Error + 'static,
{
    let consumer = match Consumer::new([
        ("bootstrap.servers", cfg.bootstrap.clone()),
        ("group.id", cfg.group_id.clone()),
        ("client.id", cfg.group_id.clone()),
        ("auto.offset.reset", "earliest".to_owned()),
        ("enable.auto.commit", "false".to_owned()),
    ]) {
        Ok(c) => c,
        Err(e) => {
            tracing::error!(?e, "consumer init failed");
            return;
        }
    };
    let topics = cfg.topics.clone();
    if let Err(e) = consumer.subscribe(topics, NoRebalanceListener) {
        tracing::error!(?e, "subscribe failed");
        return;
    }
    tracing::info!(topics = ?cfg.topics, group = %cfg.group_id, "poller started");

    loop {
        let batch: Vec<ConsumerRecord> = match consumer.poll(Duration::from_secs(1)).await {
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
        let consumed: Vec<ConsumedRecord> = batch
            .into_iter()
            .map(|r| ConsumedRecord {
                topic: r.topic,
                partition: r.partition,
                offset: r.offset,
                key: r.key.map(|k| k.to_vec()),
                value: r.value.map(|v| v.to_vec()),
            })
            .collect();

        match dispatch(&workflow, &id_prefix, parse, consumed).await {
            Ok(id) => tracing::info!(workflow = %id, "dispatched"),
            Err(e) => {
                // 不提交 offset：下轮重投，幂等 workflow_id 吸收重复
                tracing::error!(?e, "batch dispatch failed（offset 不提交，下轮重投）");
                tokio::time::sleep(Duration::from_secs(2)).await;
                continue;
            }
        }
        if let Err(e) = consumer.commit_sync(None, None).await {
            tracing::error!(?e, "commit failed");
        }
    }
}

async fn dispatch<P, R, E>(
    workflow: &WorkflowRef<P, R, E>,
    id_prefix: &str,
    parse: ParseBatch<P>,
    batch: Vec<ConsumedRecord>,
) -> Result<String, anyhow::Error>
where
    P: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    R: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    E: serde::Serialize + DeserializeOwned + Clone + Send + Sync + std::error::Error + 'static,
{
    let first = batch.first().map(|r| r.offset).unwrap_or(0);
    let last = batch.last().map(|r| r.offset).unwrap_or(0);
    let topic = batch.first().map(|r| r.topic.clone()).unwrap_or_default();
    let partition = batch.first().map(|r| r.partition).unwrap_or(0);

    let input = parse(batch).map_err(|e| anyhow::anyhow!("parse batch [{topic}:{first}-{last}]: {e}"))?;
    let wf_id = default_workflow_id(id_prefix, &topic, partition, first, last);
    let handle = workflow
        .start_with(
            input,
            StartOptions {
                workflow_id: Some(&wf_id),
                ..Default::default()
            },
        )
        .await?;
    Ok(handle.workflow_id().to_owned())
}
