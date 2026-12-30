//! worker-scan：httpx 批量探测的 DBOS 持久任务。
//!
//! 链路：topic `scan`（任务）→ 分块 step（每块一次 httpx 子进程，代理 +
//! 限速，**step 即检查点**——长任务跨重启续扫）→ 结果合并落 R2 `scan/`
//! → 回执 `scan-done` topic。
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
use worker_core::config::R2Config;
use worker_core::poller::{ConsumedRecord, PollerConfig};
use worker_core::publish::produce_json;
use worker_core::r2::build_store;

const APP_NAME: &str = "worker-scan";
const INPUT_TOPIC: &str = "scan";
const OUTPUT_TOPIC: &str = "scan-done";
const ID_PREFIX: &str = "scan";
const R2_PREFIX: &str = "scan";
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
    /// 附加 httpx 探测项：tech/ip/tls/cdn/location/web-server/response-time
    #[serde(default)]
    extras: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BatchInput {
    jobs: Vec<ScanJob>,
}

/// 回执：每 job 一条（存活行 + 归档位置 + 分析汇总）
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ScanReceipt {
    job_id: String,
    total: usize,
    alive: usize,
    result_key: String,
    /// 分析 key（R2，JSON）
    analysis_key: String,
    /// 汇总速览（完整版在 analysis_key）
    summary: ScanSummary,
    presigned_url: String,
    workflow_id: String,
    duration_secs: u64,
}

/// 结果行汇总统计（随归档产出，Polars/人工可直读）
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct ScanSummary {
    /// 状态码分布（"200" → count）
    status_codes: std::collections::BTreeMap<String, usize>,
    /// 技术栈提及数（httpx -tech-detect 输出的逗号拆分）
    techs: std::collections::BTreeMap<String, usize>,
    /// 响应时间（毫秒；extras 含 response-time 才有）分位数 [p50, p90, p99]
    response_ms: Option<[f64; 3]>,
    /// 标题抓到的目标（title 非空）计数
    titled: usize,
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

        // 分块 step：每块一次 httpx 批（chunk 前缀 = 检查点名）
        let mut chunk_results: Vec<String> = Vec::new();
        for (ci, chunk) in job.targets.chunks(CHUNK).enumerate() {
            let part_targets: Vec<String> = chunk.to_vec();
            let proxy2 = proxy.clone();
            let extras2 = job.extras.clone();
            let out = dbos::step::<Vec<String>, ScanError, _, _>(
                &format!("scan_chunk_{ji}_{ci}"),
                move || {
                    let t = part_targets.clone();
                    let p = proxy2.clone();
                    let e = extras2.clone();
                    async move { scan_chunk(t, rate, p, e).await.map_err(dbos::Error::Application) }
                },
            )
            .await?;
            chunk_results.extend(out);
        }

        // 合并归档 R2 + 分析 + 回执（step：幂等覆盖写）
        let total = job.targets.len();
        let alive = chunk_results.iter().filter(|l| !l.trim().is_empty()).count();
        let result_key = format!("{}/{}.txt", prefix_for(&wf_id, ji), job_id);
        let body = chunk_results.join("\n") + "\n";
        let analysis_key = format!("{}/{}.analysis.json", prefix_for(&wf_id, ji), job_id);
        let receipts = {
            let key2 = result_key.clone();
            let akey2 = analysis_key.clone();
            let body2 = body.clone();
            let wf2 = wf_id.clone();
            let (t, a) = (total, alive);
            let dur = started.elapsed().as_secs();
            dbos::step::<ScanReceipt, ScanError, _, _>("archive", move || {
                let key = key2.clone();
                let akey = akey2.clone();
                let b = body2.clone();
                let w = wf2.clone();
                async move {
                    archive_and_receipt(key, akey, b, t, a, w, dur)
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

fn prefix_for(wf_id: &str, job: usize) -> String {
    // R2 前缀：scan/<wf>-job<N>——同任务幂等覆盖
    format!("{}/{}-job{job}", R2_PREFIX, sanitize(wf_id))
}

/// 一次 httpx 批：写临时目标文件 → 子进程（-rl 限速 -proxy 代理）→ 输出行
///
/// **代理三重强制**（用户裁定 2026-12-30：扫描必须强制走代理）：
/// ① `-proxy` 旗标（缺省 proxy-pool，job 不可清空——空串回落默认）
/// ② 子进程环境 HTTP_PROXY/HTTPS_PROXY 兜底（旗标被吞时仍走代理）
/// ③ 扫前代理探活（池挂即 step 失败重试，绝不直连漏出）
async fn scan_chunk(
    targets: Vec<String>,
    rate: u32,
    proxy: String,
    extras: Vec<String>,
) -> Result<Vec<String>, ScanError> {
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
    let id = format!("{}-{}", std::process::id(), dbos::step_id().unwrap_or(0));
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
    let lines: Vec<String> = stdout
        .lines()
        .map(|l| strip_ansi(l).to_owned())
        .filter(|l| !l.trim().is_empty())
        .collect();
    let _ = tokio::fs::remove_file(&list).await;
    Ok(lines)
}

/// httpx silent 输出带 ANSI 色码——入库前剥掉
fn strip_ansi(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\x1b' {
            for c2 in chars.by_ref() {
                if c2 == 'm' {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

async fn archive_and_receipt(
    result_key: String,
    analysis_key: String,
    body: String,
    total: usize,
    alive: usize,
    wf_id: String,
    duration_secs: u64,
) -> Result<ScanReceipt, ScanError> {
    use object_store::{ObjectStore, ObjectStoreExt};
    let cfg = R2Config::from_env().map_err(|e| ScanError::Io(e.to_string()))?;
    let store = build_store(&cfg).map_err(|e| ScanError::Upload(e.to_string()))?;
    let location = object_store::path::Path::from(result_key.as_str());
    store
        .put(&location, body.clone().into())
        .await
        .map_err(|e| ScanError::Upload(format!("{result_key}: {e}")))?;

    // —— 数据分析：结果行 → 汇总统计（随任务产出，Polars/人可直读）——
    let summary = analyze(&body);
    let analysis_json = serde_json::to_string_pretty(&summary)
        .map_err(|e| ScanError::Io(format!("analysis 序列化: {e}")))?;
    let aloc = object_store::path::Path::from(analysis_key.as_str());
    store
        .put(&aloc, analysis_json.clone().into())
        .await
        .map_err(|e| ScanError::Upload(format!("{analysis_key}: {e}")))?;

    let broker =
        std::env::var("KAFKA_BROKER_URL").unwrap_or_else(|_| "tcp://nisshi:9092".into());
    let job_id = result_key.rsplit('/').next().unwrap_or("scan").to_owned();
    let receipt = ScanReceipt {
        job_id: job_id.clone(),
        total,
        alive,
        analysis_key: analysis_key.clone(),
        summary: summary.clone(),
        presigned_url: String::new(),
        result_key: result_key.clone(),
        workflow_id: wf_id.clone(),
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

    let link = worker_core::r2::presign_get(&store, &result_key, std::time::Duration::from_secs(7 * 24 * 3600))
        .await
        .map_err(|e| ScanError::Upload(e.to_string()))?;
    Ok(ScanReceipt { presigned_url: link.to_string(), ..receipt })
}

/// httpx 响应时间字段两种单位（"821.654023ms" / "1.328358445s"）→ 毫秒。
fn parse_time_ms(f: &str) -> Option<f64> {
    f.strip_suffix("ms")
        .and_then(|t| t.parse::<f64>().ok())
        .or_else(|| f.strip_suffix('s').and_then(|t| t.parse::<f64>().ok()).map(|s| s * 1000.0))
}

/// 结果行解析汇总。行形（ANSI 已剥）：
/// `https://url [200] [Title] [821.654023ms] [Tech1,Tech2]`
/// —— 方括号按位置语义取：第 1 个=状态码，其后 title/rt/tech 按内容识别。
fn analyze(body: &str) -> ScanSummary {
    let mut s = ScanSummary::default();
    let mut times: Vec<f64> = Vec::new();
    for line in body.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        // 括号段提取
        let mut fields: Vec<String> = Vec::new();
        let mut depth = 0;
        let mut cur = String::new();
        for c in line.chars() {
            match c {
                '[' => {
                    depth += 1;
                    cur.clear();
                }
                ']' if depth > 0 => {
                    depth -= 1;
                    fields.push(cur.clone());
                }
                _ if depth > 0 => cur.push(c),
                _ => {}
            }
        }
        for f in &fields {
            if f.chars().all(|c| c.is_ascii_digit()) && !f.is_empty() {
                *s.status_codes.entry(f.clone()).or_insert(0) += 1;
            } else if let Some(ms) = parse_time_ms(f) {
                times.push(ms);
            } else if f.contains(',') || f.contains("HTTP") {
                for tech in f.split(',').map(str::trim).filter(|t| !t.is_empty()) {
                    *s.techs.entry(tech.to_owned()).or_insert(0) += 1;
                }
            } else if !f.trim().is_empty() {
                s.titled += 1;
            }
        }
    }
    if !times.is_empty() {
        times.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let pick = |q: f64| times[(q * (times.len() - 1) as f64).round() as usize];
        s.response_ms = Some([pick(0.50), pick(0.90), pick(0.99)]);
    }
    s
}

fn sanitize(s: &str) -> String {
    s.chars()
        .map(|c| if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') { c } else { '_' })
        .collect()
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn analyze_parses_status_tech_time() {
        let body = "\
https://x.com [200] [X] [1.328358445s] [Cloudflare,HTTP/3,Arkose Labs]
https://example.com [200] [Example Domain] [821.654023ms] [Cloudflare,HTTP/3]
https://old.gov [403] [Forbidden]
";
        let s = analyze(body);
        assert_eq!(s.status_codes.get("200"), Some(&2));
        assert_eq!(s.status_codes.get("403"), Some(&1));
        assert_eq!(s.techs.get("Cloudflare"), Some(&2));
        assert_eq!(s.techs.get("Arkose Labs"), Some(&1));
        assert_eq!(s.titled, 3); // [X]/[Example Domain]/[Forbidden]（时间与技术除外）
        let ms = s.response_ms.unwrap();
        assert_eq!(ms[0], 1328.358445); // p50（round 半离零，两样本取上者）
    }

    #[test]
    fn analyze_empty_is_default() {
        assert!(analyze("").response_ms.is_none());
    }
}
