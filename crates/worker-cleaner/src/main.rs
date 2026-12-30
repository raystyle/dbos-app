//! worker-cleaner：清洗 worker（nushell 引擎）。
//!
//! 链路：topic `downloads-done`（原始产物回执）→ 挑 HTML 产物 → R2 拉回本地
//!   → **exec nu 脚本**（脚本 = git 权威源，容器卷挂载，每次执行现读 → 改脚本
//!     下个任务即生效，零重启零重编）→ 清洗文本落 R2 `cleaned/` 前缀
//!   → 回执 `cleaned-done`（schema'd → Basin Iceberg 表 + 供后续消费）
//!
//! 幂等：workflow_id 由 poller 从 topic:partition:offset 派生；重跑覆盖同 key。
//! 隔离：nu 子进程执行，脚本报错=step 错误，DBOS 重试兜底，不炸 worker。

use std::path::PathBuf;

use dbos::DBOS;
use object_store::{ObjectStore, ObjectStoreExt};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use worker_core::app::run_app;
use worker_core::config::R2Config;
use worker_core::poller::{ConsumedRecord, PollerConfig};
use worker_core::publish::produce_json;
use worker_core::r2::build_store;

const APP_NAME: &str = "worker-cleaner";
const INPUT_TOPIC: &str = "downloads-done";
const OUTPUT_TOPIC: &str = "cleaned-done";
const ID_PREFIX: &str = "clean";
const R2_PREFIX: &str = "cleaned";

#[derive(Debug, Clone, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "kind", content = "message", rename_all = "snake_case")]
pub enum CleanerError {
    #[error("clean: {0}")]
    Clean(String),
    #[error("upload: {0}")]
    Upload(String),
    #[error("kafka: {0}")]
    Kafka(String),
    #[error("io: {0}")]
    Io(String),
}

// ---------------------------------------------------------------------------
// 数据形
// ---------------------------------------------------------------------------

/// downloads-done 回执（我们只消费声明字段，忽略 error/sha256_mismatch 等未声明附加）
#[derive(Debug, Clone, Serialize, Deserialize)]
struct RawReceipt {
    url: String,
    key: String,
    #[serde(default)]
    #[allow(dead_code)]
    bytes: u64,
    workflow_id: String,
}

/// nu 脚本输出（stdout JSON）
#[derive(Debug, Clone, Serialize, Deserialize)]
struct NuOutput {
    #[serde(default)]
    title: String,
    #[serde(default)]
    text: String,
}

/// cleaned-done 回执（全字段必然非空——0.9.2 iceberg 单批次 Arrow Null 判例）
#[derive(Debug, Clone, Serialize, Deserialize)]
struct CleanReceipt {
    url: String,
    raw_key: String,
    cleaned_key: String,
    bytes: u64,
    sha256: String,
    title: String,
    chars: u64,
    script: String,
    workflow_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BatchInput {
    receipts: Vec<RawReceipt>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BatchOutput {
    receipts: Vec<CleanReceipt>,
    skipped: usize,
}

// ---------------------------------------------------------------------------
// 工作流
// ---------------------------------------------------------------------------

async fn clean_batch(input: BatchInput) -> dbos::Result<BatchOutput, CleanerError> {
    let wf_id = dbos::workflow_id().unwrap_or_default();
    let tmp = tmp_base(&wf_id);
    let cfg = R2Config::from_env().map_err(|e| CleanerError::Io(e.to_string()))?;
    let script = script_path();

    // 只清洗 HTML 产物（MVP：zip 等二进制跳过）
    let html_receipts: Vec<RawReceipt> = input
        .receipts
        .iter()
        .filter(|r| r.key.to_lowercase().ends_with(".html") || r.key.to_lowercase().ends_with(".htm"))
        .cloned()
        .collect();
    let skipped = input.receipts.len() - html_receipts.len();

    // 全部跳过时早退：不跑任何 step、不发空批（空 records 批会被
    // Nisshi "每分区恰一批"校验拒绝 → 毒丸批堵 poller）
    if html_receipts.is_empty() {
        return Ok(BatchOutput { receipts: Vec::new(), skipped });
    }

    // step 0: 拉原始产物到本地
    let recs0 = html_receipts.clone();
    let tmp0 = tmp.clone();
    let store0 = cfg.clone();
    let fetched = dbos::step::<Vec<(RawReceipt, PathBuf)>, CleanerError, _, _>("fetch_raw", move || {
        let recs = recs0.clone();
        let tmp = tmp0.clone();
        let cfg = store0.clone();
        async move { fetch_raw(cfg, recs, tmp).await.map_err(dbos::Error::Application) }
    })
    .await?;

    // step 1: nu 清洗（子进程，脚本现读）
    let f1 = fetched.clone();
    let script1 = script.clone();
    let cleaned = dbos::step::<Vec<(RawReceipt, NuOutput, PathBuf)>, CleanerError, _, _>(
        "clean",
        move || {
            let f = f1.clone();
            let s = script1.clone();
            async move { run_nu_all(s, f).await.map_err(dbos::Error::Application) }
        },
    )
    .await?;

    // step 2: 上传清洗产物 + 组回执
    let c2 = cleaned.clone();
    let tmp2 = tmp.clone();
    let wf2 = wf_id.clone();
    let script2 = script.clone();
    let cfg2 = cfg.clone();
    let receipts = dbos::step::<Vec<CleanReceipt>, CleanerError, _, _>("upload", move || {
        let c = c2.clone();
        let tmp = tmp2.clone();
        let wf = wf2.clone();
        let s = script2.clone();
        let cfg = cfg2.clone();
        async move { upload_all(cfg, c, tmp, wf, s).await.map_err(dbos::Error::Application) }
    })
    .await?;

    // step 3: 回执发布
    let out = BatchOutput { receipts: receipts.clone(), skipped };
    let broker = std::env::var("KAFKA_BROKER_URL").unwrap_or_else(|_| "tcp://nisshi:9092".into());
    let recs_pub: Vec<(Option<String>, serde_json::Value)> = out
        .receipts
        .iter()
        .map(|r| (Some(r.cleaned_key.clone()), serde_json::to_value(r).unwrap()))
        .collect();
    dbos::step::<(), CleanerError, _, _>("publish", move || {
        let b = broker.clone();
        let p = recs_pub.clone();
        async move {
            produce_json(&b, OUTPUT_TOPIC, 0, p)
                .await
                .map_err(|e| dbos::Error::Application(CleanerError::Kafka(e.to_string())))
        }
    })
    .await?;

    Ok(out)
}

// ---------------------------------------------------------------------------
// 步骤实现
// ---------------------------------------------------------------------------

fn script_path() -> PathBuf {
    std::env::var("CLEAN_SCRIPT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/scripts/html-to-text.nu"))
}

fn tmp_base(wf_id: &str) -> PathBuf {
    let base = std::env::var("WORKER_TMP_DIR").unwrap_or_else(|_| "/tmp/dbos-cleaner".into());
    let safe: String = wf_id
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') { c } else { '_' })
        .collect();
    PathBuf::from(base).join(safe)
}

async fn fetch_raw(
    cfg: R2Config,
    recs: Vec<RawReceipt>,
    tmp: PathBuf,
) -> Result<Vec<(RawReceipt, PathBuf)>, CleanerError> {
    let store = build_store(&cfg).map_err(|e| CleanerError::Io(e.to_string()))?;
    tokio::fs::create_dir_all(&tmp)
        .await
        .map_err(|e| CleanerError::Io(e.to_string()))?;
    let mut out = Vec::new();
    for (i, r) in recs.into_iter().enumerate() {
        let path = tmp.join(format!("{i:04}.html"));
        let obj = object_store::path::Path::from(r.key.as_str());
        let data = store
            .get(&obj)
            .await
            .map_err(|e| CleanerError::Io(format!("get {}: {e}", r.key)))?
            .bytes()
            .await
            .map_err(|e| CleanerError::Io(format!("read {}: {e}", r.key)))?;
        tokio::fs::write(&path, &data)
            .await
            .map_err(|e| CleanerError::Io(e.to_string()))?;
        out.push((r, path));
    }
    Ok(out)
}

/// nu 子进程：job JSON 落盘 → `nu <script> <job_path>` → stdout JSON
async fn run_nu(
    script: &PathBuf,
    meta: &serde_json::Value,
    tmp: &PathBuf,
) -> Result<NuOutput, CleanerError> {
    let job_path = tmp.with_extension("job.json");
    let meta_str = serde_json::to_string(meta).unwrap();
    tokio::fs::write(&job_path, meta_str)
        .await
        .map_err(|e| CleanerError::Io(e.to_string()))?;

    let out = tokio::process::Command::new("nu")
        .arg(script)
        .arg(&job_path)
        .kill_on_drop(true)
        .output()
        .await
        .map_err(|e| CleanerError::Clean(format!("spawn nu: {e}")))?;

    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        return Err(CleanerError::Clean(format!(
            "nu exit {}: {}",
            out.status,
            stderr.chars().take(500).collect::<String>()
        )));
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    serde_json::from_str(stdout.trim())
        .map_err(|e| CleanerError::Clean(format!("nu stdout 不是 JSON: {e}")))
}

async fn run_nu_all(
    script: PathBuf,
    fetched: Vec<(RawReceipt, PathBuf)>,
) -> Result<Vec<(RawReceipt, NuOutput, PathBuf)>, CleanerError> {
    let mut out = Vec::new();
    for (r, path) in fetched {
        let meta = serde_json::json!({
            "url": r.url,
            "key": r.key,
            "local_path": path.to_string_lossy(),
        });
        let nu_out = run_nu(&script, &meta, &path).await?;
        out.push((r, nu_out, path));
    }
    Ok(out)
}

async fn upload_all(
    cfg: R2Config,
    cleaned: Vec<(RawReceipt, NuOutput, PathBuf)>,
    _tmp: PathBuf,
    wf_id: String,
    script: PathBuf,
) -> Result<Vec<CleanReceipt>, CleanerError> {
    let store = build_store(&cfg).map_err(|e| CleanerError::Io(e.to_string()))?;
    let script_name = script
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| "unknown".into());
    let mut receipts = Vec::new();
    for (r, nu_out, _path) in cleaned {
        let text = &nu_out.text;
        let cleaned_key = format!("{}.txt", r.key);
        // R2 对象落 cleaned/ 前缀；回执字段保持与 raw_key 同形的相对键
        let obj = object_store::path::Path::from(format!("cleaned/{cleaned_key}").as_str());
        store
            .put(&obj, text.clone().into())
            .await
            .map_err(|e| CleanerError::Upload(format!("{cleaned_key}: {e}")))?;
        let sha256 = hex(&Sha256::digest(text.as_bytes()));
        receipts.push(CleanReceipt {
            url: r.url.clone(),
            raw_key: r.key.clone(),
            cleaned_key,
            bytes: text.len() as u64,
            sha256,
            title: nu_out.title.clone(),
            chars: text.chars().count() as u64,
            script: script_name.clone(),
            workflow_id: wf_id.clone(),
        });
    }
    Ok(receipts)
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

// ---------------------------------------------------------------------------
// parse + main
// ---------------------------------------------------------------------------

fn parse_batch(batch: Vec<ConsumedRecord>) -> Result<BatchInput, String> {
    let mut receipts = Vec::with_capacity(batch.len());
    for r in &batch {
        let v = r.value.as_deref().ok_or("record without value")?;
        let rec: RawReceipt =
            serde_json::from_slice(v).map_err(|e| format!("offset {}: {e}", r.offset))?;
        receipts.push(rec);
    }
    Ok(BatchInput { receipts })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    worker_core::app::init_logging();

    let config = worker_core::app::worker_config(APP_NAME);
    let dbos = DBOS::new(config);
    let workflow = dbos.register_workflow("clean_batch", clean_batch)?;

    run_app(
        APP_NAME,
        std::env::var("WORKER_ADMIN_PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(3003),
        dbos,
        workflow,
        PollerConfig::from_env(APP_NAME, &[INPUT_TOPIC]),
        ID_PREFIX.to_owned(),
        parse_batch,
    )
    .await
}
