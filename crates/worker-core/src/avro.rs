//! Avro 产/消面：Nisshi Avro topic 的 wire 契约。
//!
//! Nisshi 判例（docs/schema-registry-avro + nisshi-cat produce.rs 源码）：
//! - value 必须是 **Avro Object Container File**（avro.codec 为 null 或缺省）
//! - Kafka 层 key 仍恒为 serde_json 编码（与 JSON topic 同形）
//! - OCF 内记录 = 完整消息文档 {"key": ..., "value": ...}，按注册的 .avsc 编码
//!
//! 消费侧（worker-indexer 桥）：OCF bytes → 解码 → serde_json，
//! 供 Quickwit ingest REST 等只认 JSON 的下游。

use apache_avro as avro;
use crate::publish::PublishError;
use avro::Schema;
use avro::types::Value as AvroValue;
use avro::Reader as AvroReader;
use avro::Writer as AvroWriter;
use nisshi_sans_io::produce_response::ProduceResponse;
use nisshi_sans_io::{
    Ack, ProduceRequest,
    produce_request::{PartitionProduceData, TopicProduceData},
    record::{deflated, inflated, Record},
};

/// serde_json → avro Value（按 schema 递归；支持 nisshi 消息文档所需类型面）。
pub fn json_to_avro(schema: &Schema, json: &serde_json::Value) -> Result<AvroValue, String> {
    use serde_json::Value as J;
    Ok(match schema {
        Schema::Null => match json {
            J::Null => AvroValue::Null,
            _ => return Err("expected null".into()),
        },
        Schema::Boolean => AvroValue::Boolean(json.as_bool().ok_or("expected boolean")?),
        Schema::Int => AvroValue::Int(
            json.as_i64().ok_or("expected int")? as i32,
        ),
        Schema::Long => AvroValue::Long(json.as_i64().ok_or("expected long")?),
        Schema::Double => AvroValue::Double(json.as_f64().ok_or("expected double")?),
        Schema::String => AvroValue::String(json.as_str().ok_or("expected string")?.to_owned()),
        Schema::Enum(es) => {
            let s = json.as_str().ok_or("expected enum symbol string")?;
            if !es.symbols.contains(&s.to_owned()) {
                return Err(format!("symbol {s} not in enum"));
            }
            AvroValue::Enum(0, s.to_owned()) // 索引按写入时查找；Writer 校验符号
        }
        Schema::Array(arr) => AvroValue::Array(
            json.as_array()
                .ok_or("expected array")?
                .iter()
                .map(|j| json_to_avro(&arr.items, j))
                .collect::<Result<_, _>>()?,
        ),
        Schema::Record(rs) => {
            let obj = json.as_object().ok_or("expected record object")?;
            let mut fields = Vec::with_capacity(rs.fields.len());
            for f in &rs.fields {
                let jv = obj.get(&f.name).ok_or_else(|| format!("missing field {}", f.name))?;
                fields.push((f.name.clone(), json_to_avro(&f.schema, jv)?));
            }
            AvroValue::Record(fields)
        }
        Schema::Union(us) => {
            // ["null", T] 为主的可空联合
            if json.is_null() {
                if !us.variants().iter().any(|s| matches!(s, Schema::Null)) {
                    return Err("null not in union".into());
                }
                return Ok(AvroValue::Null);
            }
            let non_null = us
                .variants()
                .iter()
                .find(|s| !matches!(s, Schema::Null))
                .ok_or("union has no non-null variant")?;
            json_to_avro(non_null, json)?
        }
        other => return Err(format!("unsupported avro schema kind: {other:?}")),
    })
}

/// 一条消息文档 → 单记录 OCF 字节（codec 缺省 = null，Nisshi 契约）。
pub fn ocf_encode(avsc: &str, doc: &serde_json::Value) -> Result<Vec<u8>, String> {
    let schema =
        Schema::parse_str(avsc).map_err(|e| format!("parse avsc: {e}"))?;
    let value = json_to_avro(&schema, doc)?;
    if !value.validate(&schema) {
        return Err("avro value 不符合 schema".into());
    }
    let mut w = AvroWriter::new(&schema, Vec::new());
    w.append(value).map_err(|e| format!("avro append: {e}"))?;
    w.into_inner().map_err(|e| format!("avro flush: {e}"))
}

/// OCF bytes → 内部全部记录 → serde_json 数组（消费侧桥用）。
pub fn ocf_decode(bytes: &[u8]) -> Result<Vec<serde_json::Value>, String> {
    let reader = AvroReader::new(bytes).map_err(|e| format!("avro reader: {e}"))?;
    let mut out = Vec::new();
    for v in reader {
        let v = v.map_err(|e| format!("avro decode: {e}"))?;
        let j = avro_to_json(&v)?;
        out.push(j);
    }
    Ok(out)
}

fn avro_to_json(v: &AvroValue) -> Result<serde_json::Value, String> {
    Ok(match v {
        AvroValue::Null => serde_json::Value::Null,
        AvroValue::Boolean(b) => (*b).into(),
        AvroValue::Int(i) => (*i).into(),
        AvroValue::Long(l) => (*l).into(),
        AvroValue::Double(d) => (*d).into(),
        AvroValue::String(s) => s.as_str().into(),
        AvroValue::Enum(_, s) => s.as_str().into(),
        AvroValue::Array(items) => items
            .iter()
            .map(avro_to_json)
            .collect::<Result<_, _>>()?,
        AvroValue::Record(fields) => {
            let mut m = serde_json::Map::new();
            for (name, val) in fields {
                m.insert(name.clone(), avro_to_json(val)?);
            }
            serde_json::Value::Object(m)
        }
        other => return Err(format!("unsupported avro value kind: {other:?}")),
    })
}

/// 向 Avro topic 发布（协议与 produce_json 相同；value=OCF、key=serde_json）。
#[allow(clippy::too_many_arguments)]
pub async fn produce_avro(
    broker: &str,
    topic: &str,
    partition: i32,
    avsc: &str,
    records: Vec<(Option<String>, serde_json::Value)>,
) -> Result<(), PublishError> {
    if records.is_empty() {
        return Ok(());
    }
    // 先全部编码（编码错不占协议面）
    let mut encoded = Vec::with_capacity(records.len());
    for (k, v) in &records {
        let doc = serde_json::json!({ "key": k, "value": v });
        let ocf = ocf_encode(avsc, &doc).map_err(PublishError::Encode)?;
        encoded.push((k.clone(), ocf));
    }

    let url: url::Url = broker
        .parse()
        .map_err(|e: url::ParseError| PublishError::BadBroker(e.to_string()))?;
    let origin = nisshi_client::ConnectionManager::builder(url)
        .client_id(Some("worker-core-avro".to_owned()))
        .build()
        .await
        .map(nisshi_client::Client::new)
        .map_err(|e| PublishError::Kafka(e.to_string()))?;

    let mut batch_builder = inflated::Batch::builder();
    for (i, (key, ocf)) in encoded.iter().enumerate() {
        let key_bytes = key
            .as_ref()
            .and_then(|k| serde_json::to_vec(k).ok())
            .map(bytes::Bytes::from);
        batch_builder = batch_builder.record(
            Record::builder()
                .key(key_bytes)
                .value(Some(bytes::Bytes::from(ocf.clone())))
                .offset_delta(i as i32),
        );
    }
    batch_builder.last_offset_delta = (encoded.len() - 1) as i32;
    let batch = batch_builder
        .build()
        .map_err(|e| PublishError::Encode(e.to_string()))?;
    let frame: nisshi_sans_io::record::deflated::Frame = inflated::Frame { batches: vec![batch] }
        .try_into()
        .map_err(|e: nisshi_sans_io::Error| PublishError::Encode(e.to_string()))?;

    let resp: ProduceResponse = origin
        .call(
            ProduceRequest::default()
                .timeout_ms(30_000)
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
    tracing::debug!(?resp, topic, "avro produce response");
    Ok(())
}
