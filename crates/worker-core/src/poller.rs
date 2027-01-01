//! 通用 Kafka poller：topic → per-message 幂等 DBOS workflow 派发 → 批结清提交。
//!
//! 固化的实测配置（勿改）：`enable.auto.commit=false`（空转也会提交 position，
//! 压过 earliest）+ `auto.offset.reset=earliest`（新组不漏存量）。
//!
//! 幂等语义（DBOS 官方 receiver 模型，per-message-idempotency 判例）：
//! - workflow_id = `{prefix}:{topic}:{partition}:{group}:{offset}`——锚点
//!   是 broker 坐标（group 内 offset 恒定），与 fetch 批边界无关：重投/
//!   重启/rebalance 派生同 id，DBOS workflow id 复用吸收（旧区间形
//!   `{first}-{last}` 随批边界漂移幂等失效，已退役）
//! - 毒丸粒度=单条：解析失败只 DLQ 该 record，不再处决整批
//! - 提交粒度=批结清：批内全部 record 派发或 DLQ 后才 commit——
//!   中途崩溃的未提交 record 重投后由同 id workflow 吸收
//! - ERROR 终态 workflow 不随重投复活：同 id 再派发返回既有工作流，
//!   复活走 control 恢复协调（admin/recover-workflows）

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
            // 消费组可显式覆盖（KAFKA_GROUP_ID）：app 改名时锚定旧组保持
            // 消费位连续——换组名 = earliest 重吃全量历史（worker-scan →
            // worker-http 更名判例：组不动，位不动）
            group_id: std::env::var("KAFKA_GROUP_ID").unwrap_or_else(|_| app_name.to_owned()),
            topics: topics.iter().map(|s| s.to_string()).collect(),
        }
    }
}

/// 单条消费记录 → workflow 输入（per-message 派发）。毒丸（Err）即时
/// DLQ 该条，不牵连批内其他 record；批聚合语义由 workflow 内部表达。
pub type ParseRecord<P> = fn(&ConsumedRecord) -> Result<P, String>;

/// 消费到的记录（脱壳 ConsumerRecord，value 为原始 JSON bytes）
#[derive(Debug, Clone)]
pub struct ConsumedRecord {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
}

/// 幂等 workflow_id 派生（DBOS receiver 语义）：per-message
/// `{prefix}:{topic}:{partition}:{group}:{offset}`——offset 在 group 内
/// 恒定，重投/重启/批边界变化派生同 id（幂等锚点）
pub fn message_workflow_id(
    prefix: &str,
    topic: &str,
    partition: i32,
    group: &str,
    offset: i64,
) -> String {
    format!("{prefix}:{topic}:{partition}:{group}:{offset}")
}

/// 运行 poller（通常由 [`crate::app::run_app`] 后台拉起，不直接调用）。
pub async fn run<P, R, E>(
    cfg: PollerConfig,
    workflow: WorkflowRef<P, R, E>,
    id_prefix: String,
    parse: ParseRecord<P>,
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
        // commit_sync(None) 提交各分区当前位置——失败「continue 不提交」
        // 挡不住下批成功把位置越顶带过去 = 静默丢批。
        // 正道（DBOS 官方 receiver 语义，per-message 形）：批内逐条就地处决
        // ——解析失败（毒丸）单条即时 DLQ；派发失败（基础设施）原地限次
        // 重试，耗尽单条 DLQ；全部 record 结清后才提交越位（DLQ 本身就是
        // 持久留痕，批不放行不丢）。
        for r in consumed {
            let input = match parse(&r) {
                Ok(i) => i,
                Err(e) => {
                    let err =
                        format!("parse [{}:{}:{}]: {e}", r.topic, r.partition, r.offset);
                    tracing::error!(%err, "毒丸（解析失败）→ DLQ");
                    dead_letter(&cfg, &err, Some(std::slice::from_ref(&r))).await;
                    continue;
                }
            };
            let wf_id = message_workflow_id(
                &id_prefix,
                &r.topic,
                r.partition,
                &cfg.group_id,
                r.offset,
            );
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
                        let err = format!(
                            "dispatch [{}:{}:{}] 重试耗尽: {e}",
                            r.topic, r.partition, r.offset
                        );
                        tracing::error!(%err, "→ DLQ");
                        dead_letter(&cfg, &err, Some(std::slice::from_ref(&r))).await;
                        break;
                    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_id_is_stable_across_batch_boundaries() {
        // 同一 record 重投（无论落进哪个 fetch 批）派生同 id——幂等锚点
        let a = message_workflow_id("scan", "port", 0, "worker-port", 1234);
        let b = message_workflow_id("scan", "port", 0, "worker-port", 1234);
        assert_eq!(a, b);
        assert_eq!(a, "scan:port:0:worker-port:1234");
        // 相邻 record 不同 id；不同 group 不同 id（各自消费组独立处理面）
        assert_ne!(
            message_workflow_id("scan", "port", 0, "worker-port", 1235),
            a
        );
        assert_ne!(
            message_workflow_id("scan", "port", 0, "other-group", 1234),
            a
        );
    }
}
