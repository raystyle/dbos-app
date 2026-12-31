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

        // ── 判例（evo R1 实锤 2026-12-31）：poll() 返回即推进 position，
        // commit_sync(None) 提交各分区当前位置——失败批「continue 不提交」
        // 挡不住下批成功把位置越顶带过去 = 静默丢批。
        // 正道（DBOS 官方 receiver 语义）：批就地处决——解析失败（毒丸）
        // 即时 DLQ；派发失败（基础设施）原地限次重试，耗尽 DLQ；DLQ 后
        // 显式提交越位（DLQ 本身就是持久留痕，批不放行不丢）。
        let first = consumed.first().map(|r| r.offset).unwrap_or(0);
        let last = consumed.last().map(|r| r.offset).unwrap_or(0);
        let topic = consumed.first().map(|r| r.topic.clone()).unwrap_or_default();
        let partition = consumed.first().map(|r| r.partition).unwrap_or(0);

        let input = match parse(consumed.clone()) {
            Ok(i) => i,
            Err(e) => {
                let err = format!("parse batch [{topic}:{first}-{last}]: {e}");
                tracing::error!(%err, "毒丸批（解析失败）→ DLQ");
                dead_letter(&cfg, &err, Some(&consumed)).await;
                if let Err(e) = consumer.commit_sync(None, None).await {
                    tracing::error!(?e, "commit after DLQ failed");
                }
                continue;
            }
        };
        let wf_id = default_workflow_id(&id_prefix, topic.as_str(), partition, first, last);
        let mut attempt = 0u32;
        loop {
            match workflow
                .start_with(
                    input.clone(),
                    StartOptions {
                        workflow_id: Some(&wf_id),
                        ..Default::default()
                    },
                )
                .await
            {
                Ok(_) => {
                    tracing::info!(workflow = %wf_id, "dispatched");
                    break;
                }
                Err(e) if attempt < 5 => {
                    // 基础设施错（sysdb 不可达/启动冲突）：5s→80s 倍增原地重试
                    let wait = 5u64 << attempt;
                    tracing::error!(?e, attempt, wait_s = wait, "dispatch failed（原地重试）");
                    tokio::time::sleep(Duration::from_secs(wait)).await;
                    attempt += 1;
                }
                Err(e) => {
                    let err = format!("dispatch [{topic}:{first}-{last}] 重试耗尽: {e}");
                    tracing::error!(%err, "→ DLQ");
                    dead_letter(&cfg, &err, Some(&consumed)).await;
                    break;
                }
            }
        }
        if let Err(e) = consumer.commit_sync(None, None).await {
            tracing::error!(?e, "commit failed");
        }
    }
}

/// 毒丸/耗尽批 → dead-letter topic（持久留痕，携原始记录 b64）。
/// DLQ 后调用方提交越位——批不放行不丢（Kafka Connect DLQ 判例形）
async fn dead_letter(cfg: &PollerConfig, error: &str, records: Option<&[ConsumedRecord]>) {
    fn hex(v: &[u8]) -> String {
        v.iter().map(|b| format!("{b:02x}")).collect::<String>()
    }
    let payload = serde_json::json!({
        "worker": cfg.group_id,
        "topic": cfg.topics.first().cloned().unwrap_or_default(),
        "error": error,
        "records": records.map(|rs| rs.iter().map(|r| serde_json::json!({
            "topic": r.topic, "partition": r.partition, "offset": r.offset,
            "key": r.key.as_ref().map(|k| hex(k)),
            "value": r.value.as_ref().map(|v| hex(v)),
        })).collect::<Vec<_>>()),
    });
    if let Err(e) = crate::publish::produce_json(
        &format!("tcp://{}", cfg.bootstrap),
        "dead-letter",
        0,
        vec![(None, payload)],
    )
    .await
    {
        tracing::error!(?e, "dead-letter produce 失败（DLQ topic 存在？）");
    }
}
