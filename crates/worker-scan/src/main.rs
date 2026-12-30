//! worker-scan：httpx 批量探测的 DBOS 持久任务。
//!
//! 链路：topic `scan`（任务）→ 分块 step（每块一次 httpx 子进程，代理 +
//! 限速，**step 即检查点**——长任务跨重启续扫）→ 结果逐行入 `scan-results`
//! topic（Avro 流；Nisshi 自动湖写 Basin Iceberg）→ 回执 `scan-done` topic。
//!
//! 设计判例：
//! - **分块步进**：单条 URL 一个 step 会被 DBOS 检查点开销淹没；整表
//!   一个 step 又丢粒度（小时级扫描重启从头来）。每块 = 一次 httpx 批
//!   （httpx 自带 -rl 限速），块间检查点——重启从断块续。
//! - **毒丸容忍**：单 URL 失败不废批（httpx 对不可达目标输出空行即
//!   天然跳过）；子进程崩溃才 step 失败重试（at-least-once：重试重扫
//!   该块，结果覆盖写幂等）。
//! - **低速持久**：默认 5 rps——目标是 VPN 出口卫生（反爬视角多 IP
//!   低频），不是吞吐。

use dbos::DBOS;
use serde::{Deserialize, Serialize};
use worker_core::app::run_app;
use worker_core::poller::{ConsumedRecord, PollerConfig};
use worker_core::publish::produce_json;

mod parse;

use parse::{strip_ansi, ScanRow, ScanSummary};

const APP_NAME: &str = "worker-scan";
const INPUT_TOPIC: &str = "scan";
const OUTPUT_TOPIC: &str = "scan-done";
/// 数据流 topic（Avro；Nisshi 校验 → Basin Iceberg 冷层）
const DATA_TOPIC: &str = "scan-results";
const ID_PREFIX: &str = "scan";
/// 每块目标数：一次 httpx 批的粒度（=检查点粒度）
const CHUNK: usize = 100;
/// httpx 二进制（workers 镜像内）
const HTTPX: &str = "httpx";

#[derive(Debug, Clone, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "kind", content = "message", rename_all = "snake_case")]
pub enum ScanError {
    #[error("scan: {0}")]
    Scan(String),
    #[error("upload: {0}")]
    Upload(String),
    #[error("kafka: {0}")]
    Kafka(String),
    #[error("io: {0}")]
    Io(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ScanJob {
    /// 目标 URL 列表（直接内联；超大批次建议先落 R2 再给 key——二期）
    targets: Vec<String>,
    /// 每秒请求数（默认 5，低速持久判例）
    #[serde(default)]
    rate: Option<u32>,
    /// 代理（compose 网络内默认 http://proxy-pool:8888）
    #[serde(default)]
    proxy: Option<String>,
    /// 附加 httpx 探测项：tech/ip/tls/cdn/location/web-server/response-time/follow
    #[serde(default)]
    extras: Vec<String>,
    /// httpx 超时秒（默认 10——owner 裁定：默认 15s 拖慢实效速率，
    /// 10s 平衡死目标快断与慢站误杀；job 可经 timeout_secs 覆盖）
    #[serde(default)]
    timeout_secs: Option<u32>,
    /// 每块目标数（默认 100）：块=检查点粒度=流批次粒度，钳 1..=1000
    #[serde(default)]
    chunk_size: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BatchInput {
    jobs: Vec<ScanJob>,
}

/// 回执：每 job 一条（控制面元数据，scan-done topic JSON）
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ScanReceipt {
    job_id: String,
    total: usize,
    alive: usize,
    /// 数据流：scan-results topic（Avro；冷层经 Nisshi 自动入 Basin）
    data_topic: String,
    /// 汇总（回执即携带）
    summary: ScanSummary,
    workflow_id: String,
    duration_secs: u64,
}

async fn scan_targets(input: BatchInput) -> dbos::Result<Vec<ScanReceipt>, ScanError> {
    let wf_id = dbos::workflow_id().unwrap_or_default();
    use std::time::Instant;
    let started = Instant::now();

    let mut all_receipts = Vec::new();
    for (ji, job) in input.jobs.into_iter().enumerate() {
        let job_id = format!("{wf_id}-job{ji}");
        let rate = job.rate.unwrap_or(5);
        let proxy = job.proxy.clone().unwrap_or_else(|| "http://proxy-pool:8888".into());
        let timeout = job.timeout_secs.unwrap_or(10);

        // 逐块入流（用户裁定 2026-12-31：一次性归档不科学——批攒内存末把
        // 入流=热层零产出直到终局，长扫描崩溃=数据全迟）：每块 = httpx 批
        // → 解析 → **立即 produce_avro 入 scan-results**；step 输出只回小
        // 统计碎片（检查点不背原始行）。块级 at-least-once：崩溃重放该块
        // 可能重复入流，消费端按 (job_id, url) 去重（control 端点已做）。
        let total = job.targets.len();
        // 块大小 job 级可调（缺省 100）：块=检查点粒度=流批次粒度——
        // 小=崩溃损失小/流批次密，大=检查点开销低。钳 1..=1000 防极端。
        let chunk_size = job.chunk_size.unwrap_or(CHUNK).clamp(1, 1000);
        let mut stats: Vec<parse::ChunkStat> = Vec::new();
        for (ci, chunk) in job.targets.chunks(chunk_size).enumerate() {
            let part_targets: Vec<String> = chunk.to_vec();
            let proxy2 = proxy.clone();
            let extras2 = job.extras.clone();
            let job2 = job_id.clone();
            let wf2 = wf_id.clone();
            let stat = dbos::step::<parse::ChunkStat, ScanError, _, _>(
                &format!("scan_chunk_{ji}_{ci}"),
                move || {
                    let (t, p, e) = (part_targets.clone(), proxy2.clone(), extras2.clone());
                    let (j, w) = (job2.clone(), wf2.clone());
                    async move {
                        scan_chunk_stream(t, rate, p, e, timeout, j, w)
                            .await
                            .map_err(dbos::Error::Application)
                    }
                },
            )
            .await?;
            stats.push(stat);
        }

        // 末步只发回执（控制面合并——数据已在流里，这里聚合碎片出摘要）
        let alive = stats.iter().map(|s| s.alive).sum();
        let summary = parse::merge_stats(&stats);
        let receipts = {
            let wf2 = wf_id.clone();
            let job2 = job_id.clone();
            let dur = started.elapsed().as_secs();
            dbos::step::<ScanReceipt, ScanError, _, _>("receipt", move || {
                let (w, j) = (wf2.clone(), job2.clone());
                let s = summary.clone();
                async move {
                    publish_receipt(total, alive, s, w, j, dur)
                        .await
                        .map_err(dbos::Error::Application)
                }
            })
            .await?
        };
        all_receipts.push(receipts);
    }
    Ok(all_receipts)
}

/// 一次 httpx 批：写临时目标文件 → 子进程（-rl 限速 -proxy 代理）→ 输出行
///
/// **代理三重强制**（用户裁定 2026-12-30：扫描必须强制走代理）：
/// ① `-proxy` 旗标（缺省 proxy-pool，job 不可清空——空串回落默认）
/// ② 子进程环境 HTTP_PROXY/HTTPS_PROXY 兜底（旗标被吞时仍走代理）
/// ③ 扫前代理探活（池挂即 step 失败重试，绝不直连漏出）
async fn scan_chunk_stream(
    targets: Vec<String>,
    rate: u32,
    proxy: String,
    extras: Vec<String>,
    timeout_secs: u32,
    job_id: String,
    wf_id: String,
) -> Result<parse::ChunkStat, ScanError> {
    // ① 代理缺省强制：空串/未给 → proxy-pool（job 不能关闭代理）
    let proxy = if proxy.trim().is_empty() {
        "http://proxy-pool:8888".to_string()
    } else {
        proxy
    };

    let tmp = std::env::var("WORKER_TMP_DIR").unwrap_or_else(|_| "/tmp/scan".into());
    let dir = std::path::PathBuf::from(&tmp);
    tokio::fs::create_dir_all(&dir)
        .await
        .map_err(|e| ScanError::Io(e.to_string()))?;
    // 文件名掺 workflow_id：{pid}-{step_id} 跨工作流撞车判例（两工作流
    // 并发跑同容器，一个块 remove_file 时另一 httpx 正要读=No input）
    let id = format!(
        "{}-{}-{}",
        std::process::id(),
        wf_id.replace(':', "_"),
        dbos::step_id().unwrap_or(0)
    );
    let list = dir.join(format!("{id}-targets.txt"));
    tokio::fs::write(&list, targets.join("\n"))
        .await
        .map_err(|e| ScanError::Io(e.to_string()))?;

    // ③ 代理探活（fail-fast：池不可用绝不直连扫——px-scan 判例移植）
    let probe = tokio::process::Command::new("curl")
        .args(["-s", "-o", "/dev/null", "-w", "%{http_code}", "--max-time", "8", "-x"])
        .arg(&proxy)
        .arg("http://example.com")
        .output()
        .await
        .map_err(|e| ScanError::Scan(format!("spawn curl 探活: {e}")))?;
    let code = String::from_utf8_lossy(&probe.stdout).trim().to_owned();
    if code != "200" {
        return Err(ScanError::Scan(format!(
            "代理 {proxy} 探活失败（http_code={code}）——拒绝直连扫描（强制代理裁定）"
        )));
    }

    // 附加探测项映射（px-scan 旗标同款）
    let mut args: Vec<String> = vec![
        "-l".into(), list.to_string_lossy().into_owned(),
        "-proxy".into(), proxy.clone(),
        "-rl".into(), rate.to_string(),
        // 超时调小（owner 裁定 2026-12-31：默认 15s → 10s——死目标快断，
        // 实效速率从 ~1.8rps 恢复；job 可经 timeout_secs 覆盖）
        "-timeout".into(), timeout_secs.to_string(),
        "-silent".into(), "-status-code".into(), "-title".into(),
    ];
    for e in &extras {
        match e.as_str() {
            "tech" => args.push("-tech-detect".into()),
            "ip" => { args.push("-ip".into()); args.push("-cname".into()); }
            "tls" => args.push("-tls-probe".into()),
            "cdn" => args.push("-cdn".into()),
            "location" => args.push("-location".into()),
            "web-server" => args.push("-web-server".into()),
            "response-time" => args.push("-response-time".into()),
            // 跟随重定向（301/302/307/308 → 终点状态+内容；缺省不跟随）
            "follow" => args.push("-follow-redirects".into()),
            other => return Err(ScanError::Scan(format!("未知 extras: {other}"))),
        }
    }

    let out = tokio::process::Command::new(HTTPX)
        .args(&args)
        // ② 环境兜底：旗标若被 httpx 某路径忽略，代理仍生效
        .env("HTTP_PROXY", &proxy)
        .env("HTTPS_PROXY", &proxy)
        .kill_on_drop(true)
        .output()
        .await
        .map_err(|e| ScanError::Scan(format!("spawn httpx: {e}（镜像缺二进制？）")))?;
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        return Err(ScanError::Scan(format!(
            "httpx exit {}: {}",
            out.status,
            err.chars().take(400).collect::<String>()
        )));
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let rows: Vec<ScanRow> = stdout
        .lines()
        .map(|l| ScanRow::parse(&strip_ansi(l), &job_id, &wf_id))
        .collect();
    let _ = tokio::fs::remove_file(&list).await;

    // 逐块入流（本 step 的数据面产出——崩溃在 commit 前重放=可能重复行，
    // 消费端按 (job_id, url) 去重；完成后的块重放走检查点不再执行此处）
    produce_chunk_rows(&rows).await?;
    Ok(parse::chunk_stat(&rows))
}

/// 块结果行立即入 scan-results 流（Avro OCF；Nisshi→Basin 自动湖写）
async fn produce_chunk_rows(rows: &[ScanRow]) -> Result<(), ScanError> {
    if rows.is_empty() {
        return Ok(());
    }
    let broker = std::env::var("KAFKA_BROKER_URL").unwrap_or_else(|_| "tcp://nisshi:9092".into());
    let avsc = std::fs::read_to_string(
        std::env::var("SCAN_AVSC").unwrap_or_else(|_| "/schema/scan-results.avsc".into()),
    )
    .map_err(|e| ScanError::Io(format!("read avsc: {e}")))?;
    let records: Vec<(Option<String>, serde_json::Value)> = rows
        .iter()
        .map(|r| {
            (
                Some(r.url.clone()),
                serde_json::json!({
                    "url": r.url, "status": r.status, "title": r.title,
                    "rt_ms": r.rt_ms, "techs": r.techs,
                    "job_id": r.job_id, "workflow_id": r.workflow_id,
                }),
            )
        })
        .collect();
    worker_core::avro::produce_avro(&broker, DATA_TOPIC, 0, &avsc, records)
        .await
        .map_err(|e| ScanError::Kafka(e.to_string()))
}

/// 末步回执（控制面合并）：聚合各块统计碎片 → scan-done JSON。
/// 数据已在逐块步骤入流，这里不碰数据面。
async fn publish_receipt(
    total: usize,
    alive: usize,
    summary: ScanSummary,
    wf_id: String,
    job_id: String,
    duration_secs: u64,
) -> Result<ScanReceipt, ScanError> {
    let broker =
        std::env::var("KAFKA_BROKER_URL").unwrap_or_else(|_| "tcp://nisshi:9092".into());

    // —— 控制面：回执（scan-done topic JSON）——
    let receipt = ScanReceipt {
        job_id: job_id.clone(),
        total,
        alive,
        data_topic: DATA_TOPIC.to_owned(),
        summary,
        workflow_id: wf_id,
        duration_secs,
    };
    produce_json(
        &broker,
        OUTPUT_TOPIC,
        0,
        vec![(Some(job_id), serde_json::to_value(&receipt).unwrap())],
    )
    .await
    .map_err(|e| ScanError::Kafka(e.to_string()))?;
    Ok(receipt)
}

fn parse_batch(batch: Vec<ConsumedRecord>) -> Result<BatchInput, String> {
    let mut jobs = Vec::with_capacity(batch.len());
    for r in &batch {
        let v = r.value.as_deref().ok_or("record without value")?;
        let j: ScanJob =
            serde_json::from_slice(v).map_err(|e| format!("offset {}: {e}", r.offset))?;
        jobs.push(j);
    }
    Ok(BatchInput { jobs })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    worker_core::app::init_logging();

    let config = worker_core::app::worker_config(APP_NAME);
    let dbos = DBOS::new(config);
    let workflow = dbos.register_workflow("scan_targets", scan_targets)?;

    run_app(
        APP_NAME,
        std::env::var("WORKER_ADMIN_PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(3006),
        dbos,
        workflow,
        PollerConfig::from_env(APP_NAME, &[INPUT_TOPIC]),
        ID_PREFIX.to_owned(),
        parse_batch,
    )
    .await
}
