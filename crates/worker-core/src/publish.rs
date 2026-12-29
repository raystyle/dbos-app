//! Kafka produce（Nisshi）：JSON 记录发布。
//!
//! 实测坑：多记录必须**一记录一批**——broker 校验 `last_offset_delta + 1 == record_count`，
//! 单批多记录的构建会被 INVALID_RECORD(87) 拒绝（error_message: "last_offset_delta + 1
//! does not equal record_count"）。本模块固化正确形态。
//! 另：响应的分区级 error_code 必须检查（连接层成功≠broker 接受）。

use nisshi_sans_io::produce_response::ProduceResponse;
use nisshi_sans_io::{
    Ack, ProduceRequest,
    produce_request::{PartitionProduceData, TopicProduceData},
    record::{Record, deflated, inflated},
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
pub async fn produce_json(
    broker: &str,
    topic: &str,
    partition: i32,
    records: Vec<(Option<String>, serde_json::Value)>,
) -> Result<(), PublishError> {
    if records.is_empty() {
        return Ok(());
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

    // 一记录一批（见模块注释）
    let mut batches = Vec::with_capacity(records.len());
    for (key, value) in &records {
        let batch = inflated::Batch::builder()
            .record(
                Record::builder()
                    .key(key.as_ref().map(|k| bytes::Bytes::from(k.clone().into_bytes())))
                    .value(Some(bytes::Bytes::from(value.to_string().into_bytes()))),
            )
            .build()
            .map_err(|e| PublishError::Encode(e.to_string()))?;
        batches.push(batch);
    }
    let frame: nisshi_sans_io::record::deflated::Frame =
        inflated::Frame { batches }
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

    // 分区级错误检查（连接成功≠接受）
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
        }
    }
    Ok(())
}
