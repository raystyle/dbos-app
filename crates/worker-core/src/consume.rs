//! Kafka 一次性按 offset 拉取（Nisshi）——control 结果端点用。
//!
//! 配方与 nisshi-cat consume 同源（fetch 不走消费组，无副作用）：
//! Metadata 拿 topic_id → FetchRequest（-1 epoch 形）→ 响应 inflated
//! batches → 过滤 < fetch_offset 的记录（fetch 按整批返回，首批可能
//! 从更早 offset 起）。

use nisshi_client::{Client, ConnectionManager};
use nisshi_sans_io::{
    ErrorCode, MetadataRequest, NULL_TOPIC_ID,
    fetch_request::{FetchPartition, FetchRequest, FetchTopic, ReplicaState},
    metadata_request::MetadataRequestTopic,
    record::inflated,
};

#[derive(Debug, thiserror::Error)]
pub enum ConsumeError {
    #[error("broker url 解析失败: {0}")]
    BadBroker(String),
    #[error("kafka 连接/调用失败: {0}")]
    Kafka(String),
    #[error("metadata 错误 (topic={topic} code={code})")]
    Metadata { topic: String, code: i16 },
    #[error("fetch 错误 (topic={topic} part={partition} code={code})")]
    Fetch {
        topic: String,
        partition: i32,
        code: i16,
    },
    #[error("记录解码失败: {0}")]
    Decode(String),
}

/// 拉到的原始记录（key/value 未解码——JSON topic 直 parse，Avro topic 走 ocf_decode）
#[derive(Debug, Clone)]
pub struct FetchedRecord {
    pub offset: i64,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
}

/// 单次 fetch：从 `fetch_offset` 起拉 `partition` 全部现存记录（max_wait
/// 到期即返，不阻塞）。无消费组、无 offset 提交——只读快照。
pub async fn fetch_records(
    broker: &str,
    topic: &str,
    partition: i32,
    fetch_offset: i64,
    max_wait_ms: i32,
) -> Result<Vec<FetchedRecord>, ConsumeError> {
    let url: url::Url = broker
        .parse()
        .map_err(|e: url::ParseError| ConsumeError::BadBroker(e.to_string()))?;
    let client = ConnectionManager::builder(url)
        .client_id(Some("worker-core-fetch".to_owned()))
        .build()
        .await
        .map(Client::new)
        .map_err(|e| ConsumeError::Kafka(e.to_string()))?;

    let metadata = client
        .call(
            MetadataRequest::default()
                .allow_auto_topic_creation(Some(false))
                .include_cluster_authorized_operations(Some(false))
                .include_topic_authorized_operations(Some(false))
                .topics(Some(
                    [MetadataRequestTopic::default()
                        .name(Some(topic.to_owned()))
                        .topic_id(Some(NULL_TOPIC_ID))]
                    .into(),
                )),
        )
        .await
        .map_err(|e| ConsumeError::Kafka(e.to_string()))?;

    let meta = metadata
        .topics
        .unwrap_or_default()
        .into_iter()
        .find(|t| t.name.as_deref() == Some(topic));
    if let Some(code) = meta.as_ref().map(|t| t.error_code).filter(|c| *c != 0) {
        return Err(ConsumeError::Metadata {
            topic: topic.to_owned(),
            code,
        });
    }
    let topic_id = meta.and_then(|t| t.topic_id).unwrap_or(NULL_TOPIC_ID);

    let response = client
        .call(
            FetchRequest::default()
                .cluster_id(Some(String::new()))
                .replica_id(Some(-1))
                .replica_state(Some(ReplicaState::default()))
                .max_wait_ms(max_wait_ms)
                .min_bytes(1)
                .max_bytes(Some(8 * 1024 * 1024))
                .isolation_level(Some(1))
                .session_id(Some(-1))
                .session_epoch(Some(-1))
                .topics(Some(vec![
                    FetchTopic::default()
                        .topic(Some(topic.to_owned()))
                        .topic_id(Some(topic_id))
                        .partitions(Some(vec![
                            // epoch 不跟踪（非 follower）：-1 形（cat consume 判例）
                            FetchPartition::default()
                                .partition(partition)
                                .current_leader_epoch(Some(-1))
                                .fetch_offset(fetch_offset)
                                .last_fetched_epoch(Some(-1))
                                .log_start_offset(Some(-1))
                                .partition_max_bytes(4 * 1024 * 1024),
                        ])),
                ]))
                .forgotten_topics_data(Some([].into()))
                .rack_id(Some(String::new())),
        )
        .await
        .map_err(|e| ConsumeError::Kafka(e.to_string()))?;

    let mut out = Vec::new();
    for tr in response.responses.iter().flatten() {
        for pr in tr.partitions.iter().flatten() {
            if pr.error_code != i16::from(ErrorCode::None) {
                return Err(ConsumeError::Fetch {
                    topic: topic.to_owned(),
                    partition: pr.partition_index,
                    code: pr.error_code,
                });
            }
            let Some(frame) = &pr.records else { continue };
            let batches = inflated::Frame::try_from(frame.clone())
                .map_err(|e| ConsumeError::Decode(e.to_string()))?
                .batches;
            for batch in batches {
                if batch.is_control() {
                    continue; // 事务标记非记录（cat consume 判例）
                }
                for record in &batch.records {
                    let offset = batch.base_offset + i64::from(record.offset_delta);
                    if offset < fetch_offset {
                        continue; // 整批返回，首批可能含更早记录
                    }
                    out.push(FetchedRecord {
                        offset,
                        key: record.key.as_ref().map(|b| b.to_vec()),
                        value: record.value.as_ref().map(|b| b.to_vec()),
                    });
                }
            }
        }
    }
    out.sort_by_key(|r| r.offset);
    Ok(out)
}
