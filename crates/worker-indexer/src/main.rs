//! worker-indexer：Avro 内容流 → Quickwit 温层检索桥。
//!
//! 链路：topic `pages`（Avro OCF，实时流）→ OCF 解码取 value → NDJSON
//!   → POST Quickwit ingest REST（index `pages`，jieba 中文检索）。
//!
//! 语义：at-least-once —— step 重试会重复 POST，Quickwit 无去重时索引
//! 可能出现重复文档（搜索面容忍；彻底解法待 Quickwit 去重配置）。
//! 幂等下限：workflow_id 由 poller 从 offset 派生，同批不重投。

use dbos::DBOS;
use serde::{Deserialize, Serialize};
use worker_core::app::run_app;
use worker_core::avro::ocf_decode;
use worker_core::poller::{ConsumedRecord, PollerConfig};

const APP_NAME: &str = "worker-indexer";
const INPUT_TOPIC: &str = "pages";
const ID_PREFIX: &str = "index";

#[derive(Debug, Clone, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "kind", content = "message", rename_all = "snake_case")]
pub enum IndexerError {
    #[error("decode: {0}")]
    Decode(String),
    #[error("ingest: {0}")]
    Ingest(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BatchInput {
    /// 每条 = Avro 文档里的 value 记录（待索引文档）
    docs: Vec<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BatchOutput {
    indexed: usize,
}

fn parse_batch(batch: Vec<ConsumedRecord>) -> Result<BatchInput, String> {
    let mut docs = Vec::with_capacity(batch.len());
    for r in &batch {
        let v = r.value.as_deref().ok_or("record without value")?;
        // OCF → [{key, value}]，取 value 记录
        let decoded = ocf_decode(v).map_err(|e| format!("offset {}: {e}", r.offset))?;
        for doc in decoded {
            let value = doc
                .get("value")
                .cloned()
                .ok_or_else(|| format!("offset {}: doc without value", r.offset))?;
            docs.push(value);
        }
    }
    Ok(BatchInput { docs })
}

async fn index_batch(input: BatchInput) -> dbos::Result<BatchOutput, IndexerError> {
    if input.docs.is_empty() {
        return Ok(BatchOutput { indexed: 0 });
    }
    let docs = input.docs.clone();
    let n = dbos::step::<usize, IndexerError, _, _>("ingest", move || {
        let docs = docs.clone();
        async move { ingest(docs).await.map_err(dbos::Error::Application) }
    })
    .await?;
    Ok(BatchOutput { indexed: n })
}

async fn ingest(docs: Vec<serde_json::Value>) -> Result<usize, IndexerError> {
    let base = std::env::var("QUICKWIT_URL").unwrap_or_else(|_| "http://quickwit:7280".into());
    let index = std::env::var("QUICKWIT_INDEX").unwrap_or_else(|_| INPUT_TOPIC.to_owned());
    // NDJSON：一对象一行（Quickwit ingest REST 契约——不收数组体）
    let body = docs
        .iter()
        .map(|d| serde_json::to_string(d))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| IndexerError::Ingest(e.to_string()))?
        .join("\n");
    let url = format!("{base}/api/v1/{index}/ingest");
    let client = reqwest::Client::new();
    let resp = client
        .post(&url)
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .map_err(|e| IndexerError::Ingest(format!("{url}: {e}")))?;
    let status = resp.status();
    if !status.is_success() {
        let text = resp.text().await.unwrap_or_default();
        return Err(IndexerError::Ingest(format!("{url} -> {status}: {text}")));
    }
    Ok(docs.len())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    worker_core::app::init_logging();

    let config = worker_core::app::worker_config(APP_NAME);
    let dbos = DBOS::new(config);
    let workflow = dbos.register_workflow("index_batch", index_batch)?;

    run_app(
        APP_NAME,
        std::env::var("WORKER_ADMIN_PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(3004),
        dbos,
        workflow,
        PollerConfig::from_env(APP_NAME, &[INPUT_TOPIC]),
        ID_PREFIX.to_owned(),
        parse_batch,
    )
    .await
}
