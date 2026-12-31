//! worker-quake：360 Quake 资产查询的 DBOS 持久任务（自研 API 客户端）。
//!
//! 链路：topic `quake`（任务）→ 逐页 step（scroll 游标翻页，AIMD 自适应
//! 限流，**逐页入流**）→ 回执 `quake-done`。
//!
//! 设计判例（与 worker-scan/worker-port 同源）：
//! - **API 契约源**：raystyle/quake-mcp（TS）实证——`X-QuakeToken` 头鉴权、
//!   `POST /api/v3/scroll/quake_service|quake_host`、body {query, size,
//!   latest, pagination_id}、响应 meta.total.value + meta.pagination_id、
//!   服务端错误信封 {code != 0, message}（企业端点实发 q3005 限流/q3012）
//! - **AIMD 自适应限流**（ratelimit.ts 判例 Rust 化）：连续成功间隔线性
//!   收紧 200ms/次（下限 800ms）；q3005/HTTP 429 指数退避 + 30s 静默期
//!   （服务端 Retry-After 取 max）；调用方无感
//! - **scroll 翻页**：只做「拉取」（no-cache 语义——每页结果随时不同），
//!   游标来自 meta.pagination_id，其余参数须与首次一致
//! - **逐页入流**：每页一个 step = 检查点 = 流批次；step 输出只回小统计
//!   碎片（不背原始行）；at-least-once 重复由消费端按 doc_id 去重
//! - **非法 doc 过滤拒收计数**：空 id 文档不构造行（共享主键互相覆盖判例）
//! - latest 显式发送：官方文档默认 false 与企业端点实测默认 true 不同源，
//!   防口径漂移（quake-mcp service-scroll 同款注记）

use dbos::DBOS;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::Mutex;
use worker_core::app::run_app;
use worker_core::avro::produce_avro;
use worker_core::poller::{ConsumedRecord, PollerConfig};
use worker_core::publish::produce_json;

const APP_NAME: &str = "worker-quake";
const INPUT_TOPIC: &str = "asset";
const OUTPUT_TOPIC: &str = "asset-done";
const DATA_TOPIC: &str = "quake-assets";
const ID_PREFIX: &str = "quake";

// ---------------------------------------------------------------------------
// 类型
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "kind", content = "message", rename_all = "snake_case")]
pub enum QuakeError {
    #[error("quake: {0}")]
    Quake(String),
    #[error("kafka: {0}")]
    Kafka(String),
    #[error("io: {0}")]
    Io(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct QuakeJob {
    /// Quake 检索语法（如 `service:"nginx" AND country:"CN"`）
    query: String,
    /// 数据面：service（默认，quake_service 文档流）| host（quake_host）
    #[serde(default)]
    dataset: Option<String>,
    /// 单页条数（默认 100；scroll 无 search 的 size 上限语义但仍礼貌）
    #[serde(default)]
    size: Option<u32>,
    /// 翻页页数帽（默认 100 = 万条级；防失控烧积分）
    #[serde(default)]
    max_pages: Option<u32>,
    /// true=每资产仅最新一次观测（默认，量小）；false=全部历史观测
    #[serde(default)]
    latest: Option<bool>,
    /// 起始时间（UTC，如 2026-01-01 00:00:00）
    #[serde(default)]
    start_time: Option<String>,
    /// 截止时间（UTC）
    #[serde(default)]
    end_time: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BatchInput {
    jobs: Vec<QuakeJob>,
}

/// 回执（quake-done topic JSON）
#[derive(Debug, Clone, Serialize, Deserialize)]
struct QuakeReceipt {
    job_id: String,
    query: String,
    dataset: String,
    pages: usize,
    fetched: usize,
    rejected: usize,
    /// 服务端 total（口径随 latest：false=历史多行）
    total: Option<u64>,
    data_topic: String,
    workflow_id: String,
    duration_secs: u64,
}

/// 页统计碎片（step 输出——不背原始行判例）
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct PageStat {
    count: usize,
    rejected: usize,
    /// 服务端 total（meta.total.value；search 族 pagination.total 同取）
    total: Option<u64>,
    /// 下一页游标（None=翻完）
    pagination_id: Option<String>,
}

/// 流入 quake-assets 的行（与 quake-assets.avsc value 同形）。
/// port 用 0 哨兵（Iceberg/nisshi 校验对 nullable union 挂 InvalidRecord 87
/// 判例——worker-port 的 port-results 同款平 schema）
#[derive(Debug, Clone, Serialize, Deserialize)]
struct AssetRow {
    doc_id: String,
    ip: String,
    port: i64,
    transport: String,
    service_name: String,
    hostname: String,
    country: String,
    time: String,
    /// 原始文档 JSON 原文（审计面——解析字段之外的字段都在里面）
    raw_json: String,
    query: String,
    job_id: String,
    workflow_id: String,
}

// ---------------------------------------------------------------------------
// AIMD 自适应限流（ratelimit.ts 判例 Rust 化；进程内单实例即够——
// 每 worker 顺序翻页，无跨进程共享需求）
// ---------------------------------------------------------------------------

const RL_INIT_MS: u64 = 3_000;
const RL_MIN_MS: u64 = 800;
const RL_STEP_DOWN_MS: u64 = 200;
const RL_COOLDOWN_MS: u64 = 30_000;

#[derive(Debug, Clone)]
struct RateState {
    min_interval_ms: u64,
    last_call_at: Option<std::time::Instant>,
    cooldown_until: Option<std::time::Instant>,
    consecutive_limited: u32,
    total_calls: u64,
    total_limited: u64,
}

impl Default for RateState {
    fn default() -> Self {
        Self {
            min_interval_ms: RL_INIT_MS,
            last_call_at: None,
            cooldown_until: None,
            consecutive_limited: 0,
            total_calls: 0,
            total_limited: 0,
        }
    }
}

#[derive(Clone)]
struct RateLimiter(Arc<Mutex<RateState>>);

impl RateLimiter {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(RateState::default())))
    }

    /// 调用前闸门：到点自动等到点；静默期内自动等完（最长等一轮）。
    /// 返回等待原因（仅日志面）。
    async fn acquire(&self) {
        loop {
            let wait = {
                let mut st = self.0.lock().await;
                let now = std::time::Instant::now();
                // 静默期
                if let Some(until) = st.cooldown_until {
                    if until > now {
                        let w = until - now;
                        drop(st);
                        tracing::info!(secs = w.as_secs(), "quake 限流静默期等待");
                        tokio::time::sleep(w).await;
                        continue;
                    }
                    st.cooldown_until = None;
                }
                // 最小间隔
                if let Some(last) = st.last_call_at {
                    let elapsed = now.duration_since(last);
                    if elapsed.as_millis() < st.min_interval_ms as u128 {
                        let w = std::time::Duration::from_millis(st.min_interval_ms)
                            - elapsed;
                        drop(st);
                        if w.as_secs() >= 2 {
                            tracing::info!(secs = w.as_secs(), "quake 自适应间隔等待");
                        }
                        tokio::time::sleep(w).await;
                        continue;
                    }
                }
                st.last_call_at = Some(now);
                st.total_calls += 1;
                String::new()
            };
            let _ = wait;
            return;
        }
    }

    /// 成功反馈：间隔线性收紧 200ms/次，不低于 800ms
    async fn report_ok(&self) {
        let mut st = self.0.lock().await;
        st.consecutive_limited = 0;
        st.min_interval_ms = st.min_interval_ms.saturating_sub(RL_STEP_DOWN_MS).max(RL_MIN_MS);
    }

    /// 限流反馈：指数退避（间隔 × 2^n）+ 静默期（本地 30s 与服务端
    /// Retry-After 取 max）
    async fn report_limited(&self, retry_after_secs: Option<u64>) {
        let mut st = self.0.lock().await;
        st.consecutive_limited += 1;
        st.total_limited += 1;
        let n = st.consecutive_limited.min(8) as u32;
        st.min_interval_ms = (st.min_interval_ms.saturating_mul(1 << n)).min(300_000);
        let local_cooldown = std::time::Duration::from_millis(RL_COOLDOWN_MS);
        let cooldown = match retry_after_secs {
            Some(s) => local_cooldown.max(std::time::Duration::from_secs(s)),
            None => local_cooldown,
        };
        st.cooldown_until = Some(std::time::Instant::now() + cooldown);
        tracing::warn!(
            min_interval_ms = st.min_interval_ms,
            cooldown_secs = cooldown.as_secs(),
            "quake 限流退避（q3005/429）"
        );
    }
}

// ---------------------------------------------------------------------------
// Quake API 客户端
// ---------------------------------------------------------------------------

fn quake_host() -> String {
    std::env::var("QUAKE_HOST").unwrap_or_else(|_| "https://qiye.quake.360.net".into())
}

fn quake_token() -> Result<String, QuakeError> {
    let t = std::env::var("QUAKE_API_KEY")
        .or_else(|_| std::env::var("QUAKE_TOKEN"))
        .unwrap_or_default();
    let t = t.trim();
    if t.is_empty() {
        return Err(QuakeError::Quake("未设置 QUAKE_API_KEY 环境变量".into()));
    }
    Ok(t.to_string())
}

/// 一页 scroll 请求：信封判定（code != 0 = 错误；0/'0' = 成功），
/// q3005/HTTP 429 喂限流器。返回原始 JSON body。
async fn quake_scroll_page(
    client: &reqwest::Client,
    dataset: &str,
    body: &serde_json::Value,
    rl: &RateLimiter,
) -> Result<serde_json::Value, QuakeError> {
    let token = quake_token()?;
    let path = match dataset {
        "host" => "/api/v3/scroll/quake_host",
        _ => "/api/v3/scroll/quake_service",
    };
    let url = format!("{}{}", quake_host(), path);

    loop {
        rl.acquire().await;
        let res = client
            .post(&url)
            .header("X-QuakeToken", &token)
            .json(body)
            .timeout(std::time::Duration::from_secs(60))
            .send()
            .await
            .map_err(|e| QuakeError::Quake(format!("网络错误: {e}")))?;
        let status = res.status();
        let retry_after = res
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok());
        let json: serde_json::Value = res
            .json()
            .await
            .map_err(|e| QuakeError::Quake(format!("响应解析失败: {e}")))?;

        // 限流信号（q3005 错误码或 HTTP 429）：喂限流器后重试本页
        let code = json.get("code").and_then(|c| c.as_i64());
        let limited = code == Some(3005)
            || code.map(|c| c.to_string()).as_deref() == Some("q3005")
            || status.as_u16() == 429;
        if limited {
            rl.report_limited(retry_after).await;
            continue;
        }

        // 服务端错误信封：code 非 0/'0'
        if let Some(c) = json.get("code") {
            let is_ok = c == &serde_json::json!(0) || c == &serde_json::json!("0");
            if !is_ok {
                let msg = json
                    .get("message")
                    .and_then(|m| m.as_str())
                    .unwrap_or("(无 message)");
                return Err(QuakeError::Quake(format!(
                    "code={c} message={msg}"
                )));
            }
        }
        if !status.is_success() {
            return Err(QuakeError::Quake(format!("HTTP {}", status.as_u16())));
        }
        rl.report_ok().await;
        return Ok(json);
    }
}

/// 响应 → 行：非法/缺失 doc id 返回 None（拒收计数判例——空串会令
/// 多条非法文档共享主键互相覆盖）
fn to_asset_row(
    it: &serde_json::Value,
    query: &str,
    job_id: &str,
    wf_id: &str,
) -> Option<AssetRow> {
    let id = it.get("id")?.as_str()?.trim();
    if id.is_empty() {
        return None;
    }
    let port = it.get("port").and_then(|p| p.as_i64()).unwrap_or(0);
    let hostname = match it.get("hostname") {
        Some(serde_json::Value::Array(a)) => a
            .iter()
            .filter_map(|h| h.as_str())
            .collect::<Vec<_>>()
            .join(","),
        Some(serde_json::Value::String(s)) => s.clone(),
        _ => String::new(),
    };
    Some(AssetRow {
        doc_id: id.to_string(),
        ip: str_field(it, &["ip"]),
        port,
        transport: str_field(it, &["transport"]),
        service_name: it
            .pointer("/service/name")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string(),
        hostname,
        country: it
            .pointer("/location/country_cn")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string(),
        time: str_field(it, &["time"]),
        raw_json: serde_json::to_string(it).unwrap_or_default(),
        query: query.to_string(),
        job_id: job_id.to_string(),
        workflow_id: wf_id.to_string(),
    })
}

fn str_field(v: &serde_json::Value, names: &[&str]) -> String {
    for n in names {
        if let Some(s) = v.get(*n).and_then(|x| x.as_str()) {
            return s.to_string();
        }
    }
    String::new()
}

/// meta.total 三形统一取值（pagination.total 数值 / total 裸数值 /
/// total.value——quake-mcp schemas.ts 判例）；meta 漂移不连坐 data
fn total_of(json: &serde_json::Value) -> Option<u64> {
    let meta = json.get("meta")?;
    meta.pointer("/pagination/total")
        .and_then(|v| v.as_u64())
        .or_else(|| {
            meta.get("total").and_then(|t| match t {
                serde_json::Value::Number(n) => n.as_u64(),
                serde_json::Value::Object(_) => t.get("value").and_then(|v| v.as_u64()),
                _ => None,
            })
        })
}

fn pagination_id_of(json: &serde_json::Value) -> Option<String> {
    json.pointer("/meta/pagination_id")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .filter(|s| !s.is_empty())
}

// ---------------------------------------------------------------------------
// 工作流
// ---------------------------------------------------------------------------

async fn fetch_quake(input: BatchInput) -> dbos::Result<Vec<QuakeReceipt>, QuakeError> {
    let wf_id = dbos::workflow_id().unwrap_or_default();
    let started = std::time::Instant::now();
    let client = reqwest::Client::new();
    let rl = RateLimiter::new();

    let mut all = Vec::new();
    for (ji, job) in input.jobs.into_iter().enumerate() {
        let job_id = format!("{wf_id}-job{ji}");
        let dataset = match job.dataset.as_deref() {
            Some("host") => "host",
            _ => "service",
        };
        let size = job.size.unwrap_or(100).clamp(1, 500);
        let max_pages = job.max_pages.unwrap_or(100).clamp(1, 10_000);
        let latest = job.latest.unwrap_or(true);

        // scroll 首页 body；翻页只追加 pagination_id（其余参数须与首次一致）
        let mut body = serde_json::json!({
            "query": job.query,
            "size": size,
            "latest": latest,
            "ignore_cache": true,
        });
        if let Some(t) = job.start_time.as_deref().filter(|t| !t.is_empty()) {
            body["start_time"] = serde_json::json!(t);
        }
        if let Some(t) = job.end_time.as_deref().filter(|t| !t.is_empty()) {
            body["end_time"] = serde_json::json!(t);
        }

        // 逐页入流：每页一个 step = 检查点 = 流批次；step 输出只回
        // PageStat 碎片（不背原始行判例）
        let mut pagination: Option<String> = None;
        let mut pages = 0usize;
        let mut fetched = 0usize;
        let mut rejected = 0usize;
        let mut total: Option<u64> = None;
        for pi in 0..max_pages {
            let mut page_body = body.clone();
            if let Some(p) = pagination.as_deref() {
                page_body["pagination_id"] = serde_json::json!(p);
            }
            let (q2, j2, w2, rl2) =
                (job.query.clone(), job_id.clone(), wf_id.clone(), rl.clone());
            let client_outer = client.clone();
            let stat = dbos::step::<PageStat, QuakeError, _, _>(
                &format!("quake_page_{ji}_{pi}"),
                move || {
                    let (c, q, j, w, rl) =
                        (client_outer.clone(), q2.clone(), j2.clone(), w2.clone(), rl2.clone());
                    let b = page_body.clone();
                    async move {
                        quake_page_step(&c, &b, dataset, &q, &j, &w, &rl)
                            .await
                            .map_err(dbos::Error::Application)
                    }
                },
            )
            .await?;
            pages += 1;
            fetched += stat.count;
            rejected += stat.rejected;
            if total.is_none() {
                total = stat.total;
            }
            match stat.pagination_id {
                Some(p) => pagination = Some(p),
                None => break, // 翻完
            }
        }

        // 回执
        let receipt = QuakeReceipt {
            job_id: job_id.clone(),
            query: job.query.clone(),
            dataset: dataset.to_string(),
            pages,
            fetched,
            rejected,
            total,
            data_topic: DATA_TOPIC.to_owned(),
            workflow_id: wf_id.clone(),
            duration_secs: started.elapsed().as_secs(),
        };
        let broker =
            std::env::var("KAFKA_BROKER_URL").unwrap_or_else(|_| "tcp://nisshi:9092".into());
        produce_json(
            &broker,
            OUTPUT_TOPIC,
            0,
            vec![(Some(job_id), serde_json::to_value(&receipt).unwrap_or_default())],
        )
        .await
        .map_err(|e| dbos::Error::Application(QuakeError::Kafka(e.to_string())))?;
        all.push(receipt);
    }
    Ok(all)
}

/// 一页：API 调用（限流闸内）→ 行化（非法 doc 拒收）→ 逐页入流
async fn quake_page_step(
    client: &reqwest::Client,
    body: &serde_json::Value,
    dataset: &str,
    query: &str,
    job_id: &str,
    wf_id: &str,
    rl: &RateLimiter,
) -> Result<PageStat, QuakeError> {
    let json = quake_scroll_page(client, dataset, body, rl).await?;
    let items = json
        .get("data")
        .and_then(|d| d.as_array())
        .cloned()
        .unwrap_or_default();
    let mut rejected = 0usize;
    let mut rows = Vec::with_capacity(items.len());
    for it in &items {
        match to_asset_row(it, query, job_id, wf_id) {
            Some(r) => rows.push(r),
            None => rejected += 1,
        }
    }
    let stat = PageStat {
        count: rows.len(),
        rejected,
        total: total_of(&json),
        pagination_id: pagination_id_of(&json),
    };
    if !rows.is_empty() {
        produce_rows(&rows).await?;
    }
    Ok(stat)
}

/// 页结果行立即入 quake-assets 流（Avro OCF；Nisshi→Basin 自动湖写；
/// 空页不发空批——Nisshi 毒丸判例）
async fn produce_rows(rows: &[AssetRow]) -> Result<(), QuakeError> {
    let broker = std::env::var("KAFKA_BROKER_URL").unwrap_or_else(|_| "tcp://nisshi:9092".into());
    let avsc = std::fs::read_to_string(
        std::env::var("QUAKE_AVSC").unwrap_or_else(|_| "/schema/quake-assets.avsc".into()),
    )
    .map_err(|e| QuakeError::Io(format!("read avsc: {e}")))?;
    let records: Vec<(Option<String>, serde_json::Value)> = rows
        .iter()
        .map(|r| {
            (
                Some(r.doc_id.clone()),
                serde_json::json!({
                    "doc_id": r.doc_id, "ip": r.ip, "port": r.port,
                    "transport": r.transport, "service_name": r.service_name,
                    "hostname": r.hostname, "country": r.country, "time": r.time,
                    "raw_json": r.raw_json, "query": r.query,
                    "job_id": r.job_id, "workflow_id": r.workflow_id,
                }),
            )
        })
        .collect();
    produce_avro(&broker, DATA_TOPIC, 0, &avsc, records)
        .await
        .map_err(|e| QuakeError::Kafka(e.to_string()))
}

fn parse_batch(batch: Vec<ConsumedRecord>) -> Result<BatchInput, String> {
    let mut jobs = Vec::with_capacity(batch.len());
    for r in &batch {
        let v = r.value.as_deref().ok_or("record without value")?;
        let j: QuakeJob =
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
    let workflow = dbos.register_workflow("fetch_quake", fetch_quake)?;

    run_app(
        APP_NAME,
        std::env::var("WORKER_ADMIN_PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(3008),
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
    fn quake_job_parses_minimal() {
        let j: QuakeJob = serde_json::from_str(r#"{"query": "service:\"nginx\""}"#).unwrap();
        assert_eq!(j.query, "service:\"nginx\"");
        assert!(j.dataset.is_none());
        assert!(j.size.is_none());
        assert!(j.max_pages.is_none());
    }

    #[test]
    fn asset_row_from_service_doc() {
        let doc = serde_json::json!({
            "id": "abc123", "ip": "1.2.3.4", "port": 443,
            "transport": "tcp", "hostname": ["a.com", "b.com"],
            "service": {"name": "https"}, "time": "2026-12-01T00:00:00",
            "location": {"country_cn": "美国"}
        });
        let r = to_asset_row(&doc, "q", "j", "w").unwrap();
        assert_eq!(r.doc_id, "abc123");
        assert_eq!(r.port, 443);
        assert_eq!(r.service_name, "https");
        assert_eq!(r.hostname, "a.com,b.com");
        assert_eq!(r.country, "美国");
        assert!(r.raw_json.contains("abc123"));
    }

    #[test]
    fn asset_row_rejects_missing_id() {
        assert!(to_asset_row(&serde_json::json!({"ip": "1.1.1.1"}), "q", "j", "w").is_none());
        // 空 id 同拒（共享主键互相覆盖判例）
        assert!(to_asset_row(&serde_json::json!({"id": "", "ip": "1.1.1.1"}), "q", "j", "w").is_none());
    }

    #[test]
    fn total_takes_three_shapes() {
        // scroll 族：meta.total.value
        let a = serde_json::json!({"meta": {"total": {"value": 42}}});
        assert_eq!(total_of(&a), Some(42));
        // search 族：meta.pagination.total
        let b = serde_json::json!({"meta": {"pagination": {"total": 7}}});
        assert_eq!(total_of(&b), Some(7));
        // meta 裸 total 数值
        let c = serde_json::json!({"meta": {"total": 9}});
        assert_eq!(total_of(&c), Some(9));
        // 漂移不连坐
        assert_eq!(total_of(&serde_json::json!({})), None);
    }

    #[test]
    fn pagination_id_takes_and_empty_filters() {
        let a = serde_json::json!({"meta": {"pagination_id": "66c59379"}});
        assert_eq!(pagination_id_of(&a), Some("66c59379".into()));
        let b = serde_json::json!({"meta": {"pagination_id": ""}});
        assert_eq!(pagination_id_of(&b), None);
    }

    #[test]
    fn receipt_serializes() {
        let r = QuakeReceipt {
            job_id: "j".into(),
            query: "service:http".into(),
            dataset: "service".into(),
            pages: 3,
            fetched: 290,
            rejected: 2,
            total: Some(1234),
            data_topic: DATA_TOPIC.into(),
            workflow_id: "w".into(),
            duration_secs: 42,
        };
        let v = serde_json::to_value(&r).unwrap();
        assert_eq!(v["fetched"], 290);
        assert_eq!(v["data_topic"], "quake-assets");
    }
}
