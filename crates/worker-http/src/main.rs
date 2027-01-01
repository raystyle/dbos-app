//! worker-http：httpx 批量探测的 DBOS 持久任务（scan:http 族；旧名 worker-scan，
//! owner 裁定 2027-01-01 更名对齐族命名——scan:port/scan:http）。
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

use parse::{ScanRow, ScanSummary};

const APP_NAME: &str = "worker-http";
const INPUT_TOPIC: &str = "http";
const OUTPUT_TOPIC: &str = "http-done";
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

impl worker_core::retry::TransientError for ScanError {
    /// 类型层瞬态分类：扫描域错误天然网络抖动重（代理/远端/超时），
    /// 全部委托共享分类器（探活失败族已收编 worker-core）；
    /// Io=本地 schema/文件错，重试同结果判永久
    fn is_transient(&self) -> bool {
        match self {
            ScanError::Scan(m) | ScanError::Upload(m) | ScanError::Kafka(m) => {
                worker_core::retry::is_transient_msg(m)
            }
            ScanError::Io(_) => false,
        }
    }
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
    /// 页面内容抓取归档（默认 false）：body 落 R2 `scan-content/…`，
    /// 行携带 content_key/content_len（owner 裁定 2026-12-31：http 扫描
    /// 还要获取网页内容）
    #[serde(default)]
    content: Option<bool>,
    /// 自定义路径集（owner 裁定 2026-12-31）：targets 被视为源
    /// （scheme://host[:port]），每个源 × 每条 path 展开成完整 URL
    #[serde(default)]
    paths: Option<Vec<String>>,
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
        // 自研核：tech/rt 恒有；follow 由 extras 携带；其余 extras 已废
        let follow = job.extras.iter().any(|e| e == "follow");
        let content = job.content.unwrap_or(false);
        // paths 展开：源 × 路径（owner 裁定 2026-12-31——自定义 URL 扫描；
        // 带 path 的 target 不受影响，只有「纯源」才展开）
        let expanded: Vec<String> = match &job.paths {
            Some(paths) if !paths.is_empty() => job
                .targets
                .iter()
                .flat_map(|origin| {
                    let base = origin.trim_end_matches('/');
                    paths
                        .iter()
                        .map(move |p| format!("{base}/{}", p.trim_start_matches('/')))
                })
                .collect(),
            _ => job.targets.clone(),
        };

        // 逐块入流（用户裁定 2026-12-31：一次性归档不科学——批攒内存末把
        // 入流=热层零产出直到终局，长扫描崩溃=数据全迟）：每块 = httpx 批
        // → 解析 → **立即 produce_avro 入 scan-results**；step 输出只回小
        // 统计碎片（检查点不背原始行）。块级 at-least-once：崩溃重放该块
        // 可能重复入流，消费端按 (job_id, url) 去重（control 端点已做）。
        let total = expanded.len();
        // 块大小 job 级可调（缺省 100）：块=检查点粒度=流批次粒度——
        // 小=崩溃损失小/流批次密，大=检查点开销低。钳 1..=1000 防极端。
        let chunk_size = job.chunk_size.unwrap_or(CHUNK).clamp(1, 1000);
        let mut stats: Vec<parse::ChunkStat> = Vec::new();
        for (ci, chunk) in expanded.chunks(chunk_size).enumerate() {
            let part_targets: Vec<String> = chunk.to_vec();
            let proxy2 = proxy.clone();
            let job2 = job_id.clone();
            let wf2 = wf_id.clone();
            let stat = dbos::step_with::<parse::ChunkStat, ScanError, _, _>(
                &format!("scan_chunk_{ji}_{ci}"),
                worker_core::retry::typed::<ScanError>(),
                move || {
                    let (t, p, f, c) =
                        (part_targets.clone(), proxy2.clone(), follow, content);
                    let (j, w) = (job2.clone(), wf2.clone());
                    async move {
                        scan_chunk_stream(t, rate, p, f, c, timeout, j, w)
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
            dbos::step_with::<ScanReceipt, ScanError, _, _>(
                "receipt",
                worker_core::retry::typed::<ScanError>(),
                move || {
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

/// 一块探测：进程内自研探测核（owner 裁定 2026-12-31 淘汰 httpx）——
/// 代理三重强制照旧（① job 空串回落 ② 探活 fail-fast ③ 显式注入），
/// 限速=启动间隔节流 + 并发帽（死目标吃超时不堵队）。
async fn scan_chunk_stream(
    targets: Vec<String>,
    rate: u32,
    proxy: String,
    follow: bool,
    content: bool,
    timeout_secs: u32,
    job_id: String,
    wf_id: String,
) -> Result<parse::ChunkStat, ScanError> {
    // ① 代理缺省强制
    let proxy = if proxy.trim().is_empty() {
        "http://proxy-pool:8888".to_string()
    } else {
        proxy
    };
    let opts = worker_core::probe::ProxyOpts { url: proxy.clone() };

    // ③ 探活 fail-fast
    worker_core::probe::proxy_alive(&opts, std::time::Duration::from_secs(8))
        .await
        .map_err(ScanError::Scan)?;

    // ② 探测扇出：信号量并发 + 启动间隔节流（rate/秒）
    let concurrency = 50usize;
    let start_gap = std::time::Duration::from_millis(1000 / rate.max(1) as u64);
    let timeout = std::time::Duration::from_secs(timeout_secs.max(1) as u64);
    let sem = std::sync::Arc::new(tokio::sync::Semaphore::new(concurrency));
    let throttle = std::sync::Arc::new(tokio::sync::Mutex::new(()));
    let ua = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/155.0.0.0 Safari/537.36";

    let mut handles = Vec::with_capacity(targets.len());
    for url in targets {
        let permit = sem.clone().acquire_owned().await.unwrap();
        // 节流：每个启动间隔最多放行一个
        {
            let _g = throttle.lock().await;
            tokio::time::sleep(start_gap).await;
        }
        let (opts2, throttle2) = (opts.clone(), throttle.clone());
        let handle = tokio::spawn(async move {
            let _permit = permit;
            let _ = throttle2;
            worker_core::probe::http_probe(&url, &opts2, timeout, follow, ua).await
        });
        handles.push(handle);
    }
    drop(sem);

    let mut rows = Vec::with_capacity(handles.len());
    for h in handles {
        match h.await {
            Ok(Ok(p)) => {
                // 内容归档（Iceberg 表 schema 冻结判例：scan-results 不扩列
                // ——引用走独立 scan-content topic）
                if content && !p.body.is_empty() {
                    match archive_content(&job_id, &p).await {
                        Ok(()) => {}
                        Err(e) => tracing::warn!(error = %e, "content archive failed"),
                    }
                }
                rows.push(parse::ScanRow {
                    url: p.url,
                    status: p.status,
                    title: p.title,
                    rt_ms: p.rt_ms,
                    techs: p.techs,
                    job_id: job_id.clone(),
                    workflow_id: wf_id.clone(),
                });
            }
            // 单目标失败（网络/超时）不废批——毒丸容忍判例
            Ok(Err(e)) => tracing::warn!(error = %e, "probe failed"),
            Err(e) => tracing::warn!(error = %e, "probe task panicked"),
        }
    }
    rows.sort_by(|a, b| a.url.cmp(&b.url));

    // 入流（逐块 produce 判例）
    produce_chunk_rows(&rows).await?;
    Ok(parse::chunk_stat(&rows))
}

/// 页面内容归档：R2 `scan-content/<job 前 8>/<sha8>.<ext>`（内容寻址
/// ——同内容跨任务只存一份）+ 引用行入 scan-content topic。
async fn archive_content(
    job_id: &str,
    probe: &worker_core::probe::HttpProbe,
) -> Result<(), ScanError> {
    let cfg = worker_core::config::R2Config::from_env().map_err(|e| ScanError::Io(e.to_string()))?;
    let sha = worker_core::r2::sha256_hex(&probe.body);
    let ext = if probe.content_type.contains("json") {
        "json"
    } else if probe.content_type.contains("xml") {
        "xml"
    } else {
        "html"
    };
    let prefix = format!("scan-content/{}", &job_id[..job_id.len().min(8)]);
    let key = format!("{}/{}.{}", prefix, &sha[..8], ext);
    // 原始响应两物件：body 原文 + 全响应头（owner 裁定：原始响应内容
    // 与解析字段都要——头以原始序保真）
    worker_core::r2::put_bytes(&cfg, &key, probe.body.to_vec())
        .await
        .map_err(|e| ScanError::Upload(e.to_string()))?;
    let headers_key = format!("{}/{}.{}.headers.json", prefix, &sha[..8], ext);
    let headers_json = serde_json::to_string_pretty(&probe.headers).unwrap_or_default();
    worker_core::r2::put_bytes(&cfg, &headers_key, headers_json.into_bytes())
        .await
        .map_err(|e| ScanError::Upload(e.to_string()))?;

    // 引用行入 scan-content topic（独立 schema；块内第二 produce——
    // at-least-once 重复由消费端 (job_id,url) 去重）
    let broker =
        std::env::var("KAFKA_BROKER_URL").unwrap_or_else(|_| "tcp://nisshi:9092".into());
    let avsc = std::fs::read_to_string(
        std::env::var("CONTENT_AVSC").unwrap_or_else(|_| "/schema/scan-content.avsc".into()),
    )
    .map_err(|e| ScanError::Io(format!("read avsc: {e}")))?;
    let wf = probe_url_to_wf(job_id);
    worker_core::avro::produce_avro(
        &broker,
        "scan-content",
        0,
        &avsc,
        vec![(
            Some(probe.url.clone()),
            serde_json::json!({
                "url": probe.url, "content_key": key,
                "content_len": probe.body.len() as i64, "sha256": sha,
                "headers": probe.headers.join("\n"),
                "job_id": job_id, "workflow_id": wf,
            }),
        )],
    )
    .await
    .map_err(|e| ScanError::Kafka(e.to_string()))?;
    Ok(())
}

/// 归档行的 workflow_id 就用 job_id 所属工作流（同值——job_id 形如
/// `<wf>-job<N>`）。
fn probe_url_to_wf(job_id: &str) -> String {
    job_id.rsplit_once("-job").map(|(wf, _)| wf.to_string()).unwrap_or_else(|| job_id.to_string())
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

fn parse_record(r: &ConsumedRecord) -> Result<BatchInput, String> {
    let v = r.value.as_deref().ok_or("record without value")?;
    let j: ScanJob =
        serde_json::from_slice(v).map_err(|e| format!("offset {}: {e}", r.offset))?;
    Ok(BatchInput { jobs: vec![j] })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    worker_core::app::init_logging();

    let config = worker_core::app::worker_config(APP_NAME);
    let dbos = DBOS::new(config);
    let _workflow = dbos.register_workflow("scan_targets", scan_targets)?;

        // v2 收网（架构 review 切序）：QUEUE_EDGE=1 切 DBOS 原生 queue
        //（无 Kafka 消费）；缺省走 topic poller（对账期双轨）
        if std::env::var("QUEUE_EDGE").unwrap_or_default() == "1" {
            return worker_core::app::run_queue_edge(
                APP_NAME,
                std::env::var("WORKER_ADMIN_PORT")
                    .ok()
                    .and_then(|p| p.parse().ok())
                    .unwrap_or(3006),
                dbos,
                "http",
                2,
                None,
            )
            .await;
        }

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
        parse_record,
    )
    .await
}

#[cfg(test)]
mod retry_tests {
    use super::*;
    use worker_core::retry::TransientError;

    #[test]
    fn classifies_transient_vs_permanent() {
        // 瞬态：代理探活族 + 网络族 + broker code=7 deadline
        assert!(ScanError::Scan("代理 socks5://proxy-pool:1080 探活失败（http_code=502）".into()).is_transient());
        assert!(ScanError::Scan("网络错误: connection reset".into()).is_transient());
        assert!(ScanError::Kafka("broker 拒绝 (code=7): deadline passed".into()).is_transient());
        assert!(ScanError::Upload("connection closed".into()).is_transient());
        // 永久：schema 拒（code=87）/ 超限（code=10）/ 本地文件错
        assert!(!ScanError::Kafka("broker 拒绝 (code=87)".into()).is_transient());
        assert!(!ScanError::Kafka("broker 拒绝 (code=10)".into()).is_transient());
        assert!(!ScanError::Io("read avsc".into()).is_transient());
    }
}
