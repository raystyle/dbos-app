//! Kafka produce（Nisshi）：JSON 记录发布。
//!
//! 实测坑（INVALID_RECORD 87 两副面孔，本模块固化正确形态）：
//! - 每分区**恰一批**（多批→"a produce request must contain exactly one record batch per partition"）
//! - 批内多记录时 `last_offset_delta` 必须**手动设为 count-1**（builder 默认 0 不自动算，
//!   否则→"last_offset_delta + 1 does not equal record_count"）
//! - 响应的分区级 error_code 必须检查（连接层成功≠broker 接受）

use nisshi_sans_io::produce_response::ProduceResponse;
use nisshi_sans_io::{
    Ack, ProduceRequest,
    produce_request::{PartitionProduceData, TopicProduceData},
    record::{Record, inflated},
};

#[derive(Debug, thiserror::Error)]
pub enum PublishError {
    #[error("broker url 解析失败: {0}")]
    BadBroker(String),
    #[error("kafka 连接/调用失败: {0}")]
    Kafka(String),
    #[error("broker 拒绝 (topic={topic} part={partition} code={code}): {message}")]
    Rejected {
        topic: String,
        partition: i32,
        code: i16,
        message: String,
    },
    #[error("记录编码失败: {0}")]
    Encode(String),
}

/// 向 topic 发布 JSON 记录（key 可选）。每记录一个 batch。
/// at-least-once：调用方（DBOS step）重试安全，幂等性由消费端按确定性 key 去重。
/// 返回末条记录的 offset（单分区单批语义；调用方可据此预判 poller 派生的
/// workflow_id `<prefix>:<topic>:<part>:<o>-<o>`）。
pub async fn produce_json(
    broker: &str,
    topic: &str,
    partition: i32,
    records: Vec<(Option<String>, serde_json::Value)>,
) -> Result<Option<i64>, PublishError> {
    if records.is_empty() {
        return Ok(None);
    }
    let url: url::Url = broker
        .parse()
        .map_err(|e: url::ParseError| PublishError::BadBroker(e.to_string()))?;
    let origin = nisshi_client::ConnectionManager::builder(url)
        .client_id(Some("worker-core-publish".to_owned()))
        .build()
        .await
        .map(nisshi_client::Client::new)
        .map_err(|e| PublishError::Kafka(e.to_string()))?;

    // 每分区恰一批；批头 last_offset_delta=count-1 且每条 Record 各设 offset_delta=i
    // （两者 builder 都不自动算——对照 nisshi-cat produce.rs 的 add_to_batch）
    // 关键判例：key/value 都是 **JSON 文档**——key 必须发 serde_json 编码形
    // （"login" 带引号），裸字节会被 schema 校验以 "expected value" 拒掉（87）
    let mut batch_builder = inflated::Batch::builder();
    for (i, (key, value)) in records.iter().enumerate() {
        let key_bytes = key
            .as_ref()
            .and_then(|k| serde_json::to_vec(k).ok())
            .map(bytes::Bytes::from);
        batch_builder = batch_builder.record(
            Record::builder()
                .key(key_bytes)
                .value(Some(bytes::Bytes::from(value.to_string().into_bytes())))
                .offset_delta(i as i32),
        );
    }
        // 压缩判例（2026-12-31 quake 模型评审 D4）：broker 1MiB 帽按线上批
    // 字节计，缺省 Compression::None 直发肥批必撞（18MB 实证）；Zstd 是
    // 大 JSON 载荷的第一道（Confluent 口径），claim-check/切块才是次选
    batch_builder.attributes = nisshi_sans_io::BatchAttribute::default()
        .compression(nisshi_sans_io::Compression::Zstd)
        .timestamp(nisshi_sans_io::TimestampType::CreateTime)
        .into();
    batch_builder.last_offset_delta = (records.len() - 1) as i32;
    let batch = batch_builder
        .build()
        .map_err(|e| PublishError::Encode(e.to_string()))?;
    let frame: nisshi_sans_io::record::deflated::Frame = inflated::Frame { batches: vec![batch] }
        .try_into()
        .map_err(|e: nisshi_sans_io::Error| PublishError::Encode(e.to_string()))?;

    let resp: ProduceResponse = origin
        .call(
            ProduceRequest::default()
                .timeout_ms(30_000) // Nisshi 湖写 R2 首批延迟，放宽 deadline
                .acks(Ack::Leader.into())
                .topic_data(Some(
                    [TopicProduceData::default()
                        .name(topic.to_owned())
                        .partition_data(Some(
                            [PartitionProduceData::default()
                                .index(partition)
                                .records(Some(frame))]
                            .into(),
                        ))]
                    .into(),
                )),
        )
        .await
        .map_err(|e| PublishError::Kafka(e.to_string()))?;
    tracing::debug!(?resp, topic, "produce response");

    // 分区级错误检查（连接成功≠接受）+ 末条 offset 回传
    let mut last_offset = None;
    for tr in resp.responses.iter().flatten() {
        for pr in tr.partition_responses.iter().flatten() {
            if pr.error_code != 0 {
                return Err(PublishError::Rejected {
                    topic: tr.name.clone(),
                    partition: pr.index,
                    code: pr.error_code,
                    message: pr
                        .error_message
                        .clone()
                        .unwrap_or_else(|| "no message".into()),
                });
            }
            // 批 base_offset = 首条 offset；末条 = base + count - 1
            last_offset = Some(pr.base_offset + (records.len() as i64 - 1));
        }
    }
    Ok(last_offset)
}
