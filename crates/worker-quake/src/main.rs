//! worker-quake：360 Quake 资产查询的 DBOS 持久任务（自研 API 客户端）。
//!
//! 链路：topic `quake`（任务）→ 逐页 step（scroll 游标翻页，AIMD 自适应
//! 限流，**逐页入流**）→ 回执 `quake-done`。
//!
//! 设计判例（与 worker-http/worker-port 同源）：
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
/// 数据面分表判例（owner 2026-12-31）：service 面与 host 面文档结构
/// 不同——不同数据表，不挤一流
const SERVICE_TOPIC: &str = "quake-service";
const HOST_TOPIC: &str = "quake-host";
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

impl worker_core::retry::TransientError for QuakeError {
    /// 类型层瞬态分类（Temporal ApplicationFailure.non_retryable 模型，
    /// evo R1 裁定：类型层判，消息子串仅遗留兜底）。
    /// 瞬态=限流族（q3005/429）与 broker deadline（code=7——写可能
    /// 已完成，at-least-once 重试由读层 doc_id 去重兜）；
    /// 非瞬态=语法错/凭据缺/topic 缺失/schema 拒——重试同结果。
    /// 共享族（限流/broker 暂态/网络）统一委托 worker-core 分类器
    fn is_transient(&self) -> bool {
        match self {
            QuakeError::Quake(m) | QuakeError::Kafka(m) => {
                worker_core::retry::is_transient_msg(m)
            }
            QuakeError::Io(_) => false,
        }
    }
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
    /// IP 圈定列表（body ip_list——查询 DSL 不收 IP 列表判例，quake-mcp
    /// 单设此参的原因；与 query 正交：query 描述"什么服务"，ips 圈"哪些资产"）
    #[serde(default)]
    ips: Option<Vec<String>>,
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

/// service 面行（与 quake-service.avsc value 同形；宽表同粒度
/// doc_id = ip_port_transport）。
/// port 用 0 哨兵（Iceberg/nisshi 校验对 nullable union 挂
/// InvalidRecord 87 判例——port-results 同款平 schema）
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ServiceRow {
    doc_id: String,
    ip: String,
    port: i64,
    transport: String,
    service_name: String,
    hostname: String,
    country: String,
    /// 观测时间（epoch µs；avsc logicalType timestamp-micros——
    /// ISO string 落湖废分区变换判例，建表窗口内修正）
    time: i64,
    /// 原始文档 JSON 原文（审计面——解析字段之外的字段都在里面）
    raw_json: String,
    query: String,
    job_id: String,
    workflow_id: String,
}

/// host 面行（与 quake-host.avsc value 同形；host 文档结构与 service
/// 完全不同——独立表，doc_id = ip）
#[derive(Debug, Clone, Serialize, Deserialize)]
struct HostRow {
    doc_id: String,
    ip: String,
    hostname: String,
    org: String,
    asn: String,
    country: String,
    province: String,
    city: String,
    time: i64,
    raw_json: String,
    query: String,
    job_id: String,
    workflow_id: String,
}

// ---------------------------------------------------------------------------
// AIMD 自适应限流（raystyle/quake-mcp ratelimit.ts 忠实移植）
// 语义四要点（与原实现逐条对齐）：
// - acquire 只问不睡：返回需等待毫秒与原因，调用方睡完重问
// - 抖动 0-500ms：多等待方同时解禁时错峰（惊群防 q3005 连撞）
// - clamp 域 [800ms, 300s]：成功线性收紧、限流指数退避均在域内
// - 状态落盘（ratelimit.json 临时文件+rename 原子写）：重启/重部署
//   不丢已学节奏；损坏文件逐字段回落默认（原实现同款容错）
// 原实现的跨进程文件锁（Windows 无 flock → wx 锁文件+陈旧偷取）在本
// 形不需要——单进程 tokio Mutex 即互斥；落盘只为跨启动存续
// ---------------------------------------------------------------------------

const RL_INIT_MS: u64 = 3_000;
const RL_MIN_MS: u64 = 800;
const RL_MAX_MS: u64 = 300_000;
const RL_STEP_DOWN_MS: u64 = 200;
const RL_COOLDOWN_MS: u64 = 30_000;

fn rl_clamp(v: u64) -> u64 {
    v.min(RL_MAX_MS).max(RL_MIN_MS)
}

/// epoch 毫秒基（持久化用；跨启动存续——rl_persist/rl_load 面）
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
struct RateState {
    min_interval_ms: u64,
    last_call_at_ms: Option<u64>,
    cooldown_until_ms: Option<u64>,
    consecutive_limited: u32,
    consecutive_ok: u32,
    total_calls: u64,
    total_limited: u64,
}

impl RateState {
    fn fresh() -> Self {
        Self { min_interval_ms: RL_INIT_MS, ..Default::default() }
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn rl_state_path() -> std::path::PathBuf {
    let base = std::env::var("WORKER_TMP_DIR").unwrap_or_else(|_| "/tmp/dbos-quake".into());
    std::path::PathBuf::from(base).join("ratelimit.json")
}

/// 损坏/缺失文件逐字段回落默认（原实现同款容错：数值域校验才收）
fn rl_load() -> RateState {
    let Ok(text) = std::fs::read_to_string(rl_state_path()) else {
        return RateState::fresh();
    };
    let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) else {
        return RateState::fresh();
    };
    let num = |k: &str| v.get(k).and_then(|x| x.as_u64());
    RateState {
        min_interval_ms: num("min_interval_ms").map(rl_clamp).unwrap_or(RL_INIT_MS),
        last_call_at_ms: num("last_call_at_ms"),
        cooldown_until_ms: num("cooldown_until_ms"),
        consecutive_limited: num("consecutive_limited").unwrap_or(0) as u32,
        consecutive_ok: num("consecutive_ok").unwrap_or(0) as u32,
        total_calls: num("total_calls").unwrap_or(0),
        total_limited: num("total_limited").unwrap_or(0),
    }
}

/// 原子写（原实现同款：临时文件 + rename，读方永不见半截）
fn rl_persist(st: &RateState) {
    let p = rl_state_path();
    if let Some(dir) = p.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    let tmp = p.with_extension("json.tmp");
    if let Ok(body) = serde_json::to_vec(st) {
        if std::fs::write(&tmp, body).is_ok() {
            let _ = std::fs::rename(&tmp, &p);
        }
    }
}

#[derive(Clone)]
struct RateLimiter(Arc<Mutex<RateState>>);

/// 闸门应答：0 = 已获发射权（本次调用已占位）；>0 = 需等待毫秒
struct Gate {
    wait_ms: u64,
    reason: &'static str, // "cooldown" | "interval" | ""
}

impl RateLimiter {
    /// 进程级单例 + 落盘恢复（判例 2026-12-31：per-workflow 实例在并发
    /// 工作流下 = N 倍速率打爆 q3005——全 worker 一把闸；且节奏跨重启
    /// 存续，重部署不重新学起）
    fn new() -> Self {
        static GLOBAL: std::sync::OnceLock<Arc<Mutex<RateState>>> = std::sync::OnceLock::new();
        Self(GLOBAL.get_or_init(|| Arc::new(Mutex::new(rl_load()))).clone())
    }

    /// 调用前问一次（原实现 acquire 语义：只问不睡，占位即扣）
    async fn acquire(&self) -> Gate {
        let mut st = self.0.lock().await;
        let now = now_ms();
        if let Some(until) = st.cooldown_until_ms {
            if until > now {
                return Gate { wait_ms: until - now + jitter(), reason: "cooldown" };
            }
            st.cooldown_until_ms = None;
        }
        if let Some(last) = st.last_call_at_ms {
            if now > last && now - last < st.min_interval_ms {
                return Gate {
                    wait_ms: st.min_interval_ms - (now - last) + jitter(),
                    reason: "interval",
                };
            }
        }
        st.last_call_at_ms = Some(now);
        st.total_calls += 1;
        rl_persist(&st);
        Gate { wait_ms: 0, reason: "" }
    }

    /// 成功上报：线性收紧（clamp 域内）
    async fn report_ok(&self) {
        let mut st = self.0.lock().await;
        st.min_interval_ms = rl_clamp(st.min_interval_ms.saturating_sub(RL_STEP_DOWN_MS));
        st.consecutive_ok += 1;
        st.consecutive_limited = 0;
        rl_persist(&st);
    }

    /// q3005/429 上报：指数退避 + 静默期（本地 30s 与 Retry-After 取
    /// max，clamp 到 5min 帽——原实现防服务端异常巨值冻结整天）
    async fn report_limited(&self, retry_after_secs: Option<u64>) {
        let mut st = self.0.lock().await;
        let n = st.consecutive_limited + 1;
        st.min_interval_ms = rl_clamp(st.min_interval_ms.saturating_mul(1 << n.min(8)));
        st.consecutive_limited = n;
        st.consecutive_ok = 0;
        st.total_limited += 1;
        let cooldown_ms = RL_MAX_MS.min(RL_COOLDOWN_MS.max(
            retry_after_secs.unwrap_or(0).saturating_mul(1000),
        ));
        st.cooldown_until_ms = Some(now_ms() + cooldown_ms);
        rl_persist(&st);
        tracing::warn!(
            min_interval_ms = st.min_interval_ms,
            cooldown_ms,
            "quake 限流退避（q3005/429）"
        );
    }

    /// 节奏概览（不占额度；日志/回执面用）
    async fn peek(&self) -> (u64, bool, u64) {
        let st = self.0.lock().await;
        let now = now_ms();
        (
            st.min_interval_ms,
            st.cooldown_until_ms.map(|u| u > now).unwrap_or(false),
            st.cooldown_until_ms.map(|u| u.saturating_sub(now)).unwrap_or(0),
        )
    }
}

/// 0-500ms 随机抖动：多等待方同时解禁时错峰（原实现惊群防）
fn jitter() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    (nanos % 500) as u64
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

    // 闸门循环（quake-mcp acquire 只问不睡语义的 worker 形改）：多任务
    // 共享全局限流器时 2-3s 排队等待是正常节流（非风暴）——原 CLI 的
    // 「attempt>0 即弃」防挂终端语义在拉取器里会误杀排队批（48 任务
    // 18 撞墙实证）。worker 形：只弃超额单次等待（> 一轮静默 35s =
    // 真风暴），正常间隔排队无限耐心睡完重问。
    loop {
        let gate = rl.acquire().await;
        if gate.wait_ms > 0 {
            if gate.wait_ms > RL_COOLDOWN_MS + 5_000 {
                return Err(QuakeError::Quake(format!(
                    "限流等待超限（需 {}ms，{}）——稍后 rerun/resume 续跑",
                    gate.wait_ms, gate.reason
                )));
            }
            if gate.wait_ms > 2_000 {
                tracing::info!(wait_ms = gate.wait_ms, reason = gate.reason, "quake 闸门等待");
            }
            tokio::time::sleep(std::time::Duration::from_millis(gate.wait_ms)).await;
            continue;
        }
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

/// service 面行化：非法/缺失 doc id 返回 None（拒收计数判例——空串
/// 会令多条非法文档共享主键互相覆盖）
fn to_service_row(
    it: &serde_json::Value,
    query: &str,
    job_id: &str,
    wf_id: &str,
) -> Option<ServiceRow> {
    let id = it.get("id")?.as_str()?.trim();
    if id.is_empty() {
        return None;
    }
    let port = it.get("port").and_then(|p| p.as_i64()).unwrap_or(0);
    Some(ServiceRow {
        doc_id: id.to_string(),
        ip: str_field(it, &["ip"]),
        port,
        transport: str_field(it, &["transport"]),
        service_name: it
            .pointer("/service/name")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string(),
        hostname: hostname_field(it),
        country: it
            .pointer("/location/country_cn")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string(),
        time: iso_to_epoch_us(&str_field(it, &["time"])),
        raw_json: serde_json::to_string(it).unwrap_or_default(),
        query: query.to_string(),
        job_id: job_id.to_string(),
        workflow_id: wf_id.to_string(),
    })
}

/// host 面行化：doc_id = ip（host 文档无服务粒度 id）
fn to_host_row(
    it: &serde_json::Value,
    query: &str,
    job_id: &str,
    wf_id: &str,
) -> Option<HostRow> {
    let ip = it.get("ip")?.as_str()?.trim();
    if ip.is_empty() {
        return None;
    }
    Some(HostRow {
        doc_id: ip.to_string(),
        ip: ip.to_string(),
        hostname: hostname_field(it),
        org: str_field(it, &["org"]),
        asn: str_field(it, &["asn"]),
        country: it
            .pointer("/location/country_cn")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string(),
        province: it
            .pointer("/location/province_cn")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string(),
        city: it
            .pointer("/location/city_cn")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string(),
        time: iso_to_epoch_us(&str_field(it, &["time", "update_time"])),
        raw_json: serde_json::to_string(it).unwrap_or_default(),
        query: query.to_string(),
        job_id: job_id.to_string(),
        workflow_id: wf_id.to_string(),
    })
}

/// quake ISO 时间（2026-12-31T07:04:48.660Z 形）→ epoch 微秒。
/// 解析失败回 0（缺时间字段的 doc 保持可入流——time 是观测面非主键）
fn iso_to_epoch_us(s: &str) -> i64 {
    let s = s.trim();
    if s.is_empty() {
        return 0;
    }
    let inner = || -> Option<i64> {
        let (date, rest) = s.split_once('T')?;
        let mut d = date.split('-');
        let y: i64 = d.next()?.parse().ok()?;
        let mo: i64 = d.next()?.parse().ok()?;
        let da: i64 = d.next()?.parse().ok()?;
        let (tim, _zone) = rest.split_once(['Z', '+']).unwrap_or((rest, ""));
        let mut t = tim.split(':');
        let h: i64 = t.next()?.parse().ok()?;
        let mi: i64 = t.next()?.parse().ok()?;
        let secf: f64 = t.next().unwrap_or("0").parse().unwrap_or(0.0);
        // days from civil epoch（Howard Hinnant 算法）
        let yy = if mo <= 2 { y - 1 } else { y };
        let era = if yy >= 0 { yy } else { yy - 399 } / 400;
        let yoe = yy - era * 400;
        let mp = (mo + 9) % 12;
        let doy = (153 * mp + 2) / 5 + da - 1;
        let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        let days = era * 146097 + doe - 719468;
        Some(days * 86_400_000_000 + h * 3_600_000_000 + mi * 60_000_000 + (secf * 1_000_000.0) as i64)
    };
    inner().unwrap_or(0)
}

/// hostname 字段：数组 join / 单串 / 缺失三形
fn hostname_field(it: &serde_json::Value) -> String {
    match it.get("hostname") {
        Some(serde_json::Value::Array(a)) => a
            .iter()
            .filter_map(|h| h.as_str())
            .collect::<Vec<_>>()
            .join(","),
        Some(serde_json::Value::String(s)) => s.clone(),
        _ => String::new(),
    }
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
        if let Some(ips) = job.ips.as_deref().filter(|i| !i.is_empty()) {
            body["ip_list"] = serde_json::json!(ips);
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
            // 瞬态退避判例（worker-core::retry）：q3005/deadline 类 5 次
            // 倍增自动重试——步级与 quake 内 AIMD 限流器互补（限流器管
            // 节奏，退避管已穿透失败的复活），人肉 rerun 退役
            let stat = dbos::step_with::<PageStat, QuakeError, _, _>(
                &format!("quake_page_{ji}_{pi}"),
                worker_core::retry::typed::<QuakeError>(),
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
            data_topic: match dataset { "host" => HOST_TOPIC, _ => SERVICE_TOPIC }.to_owned(),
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
    let stat = match dataset {
        "host" => {
            let mut rows = Vec::with_capacity(items.len());
            for it in &items {
                match to_host_row(it, query, job_id, wf_id) {
                    Some(r) => rows.push(r),
                    None => rejected += 1,
                }
            }
            let n = rows.len();
            if !rows.is_empty() {
                produce_hosts(&rows).await?;
            }
            n
        }
        _ => {
            let mut rows = Vec::with_capacity(items.len());
            for it in &items {
                match to_service_row(it, query, job_id, wf_id) {
                    Some(r) => rows.push(r),
                    None => rejected += 1,
                }
            }
            let n = rows.len();
            if !rows.is_empty() {
                produce_services(&rows).await?;
            }
            n
        }
    };
    Ok(PageStat {
        count: stat,
        rejected,
        total: total_of(&json),
        pagination_id: pagination_id_of(&json),
    })
}

/// service 行入 quake-service 流（Avro OCF；Nisshi→Basin 湖写；
/// 空页不发空批——毒丸判例；字节切块防 1MiB 帽）
async fn produce_services(rows: &[ServiceRow]) -> Result<(), QuakeError> {
    let broker = std::env::var("KAFKA_BROKER_URL").unwrap_or_else(|_| "tcp://nisshi:9092".into());
    let avsc = std::fs::read_to_string(
        std::env::var("QUAKE_SERVICE_AVSC")
            .unwrap_or_else(|_| "/schema/quake-service.avsc".into()),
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
    produce_byte_bounded(&broker, SERVICE_TOPIC, &avsc, records).await
}

/// host 行入 quake-host 流
async fn produce_hosts(rows: &[HostRow]) -> Result<(), QuakeError> {
    let broker = std::env::var("KAFKA_BROKER_URL").unwrap_or_else(|_| "tcp://nisshi:9092".into());
    let avsc = std::fs::read_to_string(
        std::env::var("QUAKE_HOST_AVSC")
            .unwrap_or_else(|_| "/schema/quake-host.avsc".into()),
    )
    .map_err(|e| QuakeError::Io(format!("read avsc: {e}")))?;
    let records: Vec<(Option<String>, serde_json::Value)> = rows
        .iter()
        .map(|r| {
            (
                Some(r.doc_id.clone()),
                serde_json::json!({
                    "doc_id": r.doc_id, "ip": r.ip, "hostname": r.hostname,
                    "org": r.org, "asn": r.asn,
                    "country": r.country, "province": r.province, "city": r.city,
                    "time": r.time, "raw_json": r.raw_json, "query": r.query,
                    "job_id": r.job_id, "workflow_id": r.workflow_id,
                }),
            )
        })
        .collect();
    produce_byte_bounded(&broker, HOST_TOPIC, &avsc, records).await
}

/// 判例：quake doc raw_json 肥（页均可达 180KB），100 行批 18MB 超
/// Kafka 1MiB record batch 帽（code=10 实证）——按字节切块逐批入流
async fn produce_byte_bounded(
    broker: &str,
    topic: &str,
    avsc: &str,
    records: Vec<(Option<String>, serde_json::Value)>,
) -> Result<(), QuakeError> {
    // 批帽判例链：18MB 未压缩撞 1MiB 帽（code=10）→ 800KB→400KB 治帽
    // 但治出「提交太多」——每 produce 一次 Iceberg commit（WAN 往返），
    // 9 并发 × 肥页几十 commit 排队把 120s 死限吃穿（code=7，数据仍
    // 晚点落表实证 4268 行零湖写错误）。Zstd 已开（JSON 压缩比 ~5-10×），
    // 线上批远低于 1MiB 帽——帽放大到 2MB 未压缩（≈200-400KB 线上），
    // 提交数 ÷5
    const BATCH_CAP: usize = 2 * 1024 * 1024;
    let mut batch: Vec<(Option<String>, serde_json::Value)> = Vec::new();
    let mut batch_bytes = 0usize;
    for (k, v) in records {
        let sz = serde_json::to_vec(&v).map(|b| b.len()).unwrap_or(0);
        if !batch.is_empty() && batch_bytes + sz > BATCH_CAP {
            let chunk = std::mem::take(&mut batch);
            produce_avro(broker, topic, 0, avsc, chunk)
                .await
                .map_err(|e| QuakeError::Kafka(e.to_string()))?;
            batch_bytes = 0;
        }
        batch_bytes += sz;
        batch.push((k, v));
    }
    if !batch.is_empty() {
        produce_avro(broker, topic, 0, avsc, batch)
            .await
            .map_err(|e| QuakeError::Kafka(e.to_string()))?;
    }
    Ok(())
}

fn parse_record(r: &ConsumedRecord) -> Result<BatchInput, String> {
    let v = r.value.as_deref().ok_or("record without value")?;
    let j: QuakeJob =
        serde_json::from_slice(v).map_err(|e| format!("offset {}: {e}", r.offset))?;
    Ok(BatchInput { jobs: vec![j] })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    worker_core::app::init_logging();

    let config = worker_core::app::worker_config(APP_NAME);
    let dbos = DBOS::new(config);
    let _workflow = dbos.register_workflow("fetch_quake", fetch_quake)?;

    // v2 收网（架构 review 切序首位）：QUEUE_EDGE=1 切 DBOS 原生
    // queue（无 Kafka 消费）；缺省走 topic poller（对账期双轨）
    if std::env::var("QUEUE_EDGE").unwrap_or_default() == "1" {
        return worker_core::app::run_queue_edge(
            APP_NAME,
            std::env::var("WORKER_ADMIN_PORT")
                .ok()
                .and_then(|p| p.parse().ok())
                .unwrap_or(3008),
            dbos,
            "quake",
            2,
            None,
        )
        .await;
    }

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
        parse_record,
    )
    .await
}

#[cfg(test)]
mod tests {
    #[test]
    fn classifies_transient_vs_permanent() {
        use super::*;
        use worker_core::retry::TransientError;
        // 瞬态：限流族 + broker code=7 deadline
        assert!(QuakeError::Quake("code=\"q3005\" message=调用API过于频繁".into()).is_transient());
        assert!(QuakeError::Kafka(
            "broker 拒绝 (topic=quake-service part=0 code=7): deadline passed".into()
        )
        .is_transient());
        // 永久：查询语法错（q3015）/ topic 缺（code=3）/ 本地文件错
        assert!(!QuakeError::Quake("code=\"q3015\" 查询语句解析错误".into()).is_transient());
        assert!(!QuakeError::Kafka("broker 拒绝 (code=3)".into()).is_transient());
        assert!(!QuakeError::Io("read avsc".into()).is_transient());
    }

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
        let r = to_service_row(&doc, "q", "j", "w").unwrap();
        assert_eq!(r.doc_id, "abc123");
        assert_eq!(r.port, 443);
        assert_eq!(r.service_name, "https");
        assert_eq!(r.hostname, "a.com,b.com");
        assert_eq!(r.country, "美国");
        assert!(r.raw_json.contains("abc123"));
    }

    #[test]
    fn asset_row_rejects_missing_id() {
        assert!(to_service_row(&serde_json::json!({"ip": "1.1.1.1"}), "q", "j", "w").is_none());
        // 空 id 同拒（共享主键互相覆盖判例）
        assert!(to_service_row(&serde_json::json!({"id": "", "ip": "1.1.1.1"}), "q", "j", "w").is_none());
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
    fn iso_time_parses_to_epoch_us() {
        // quake 实形：毫秒 + Z
        assert_eq!(iso_to_epoch_us("2026-12-31T07:04:48.660Z"), 1798700688660000);
        // 无毫秒形
        assert_eq!(iso_to_epoch_us("2026-01-01T00:00:00Z"), 1767225600000000);
        // 坏形/空回 0（可入流判例）
        assert_eq!(iso_to_epoch_us(""), 0);
        assert_eq!(iso_to_epoch_us("not-a-time"), 0);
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
            data_topic: SERVICE_TOPIC.into(),
            workflow_id: "w".into(),
            duration_secs: 42,
        };
        let v = serde_json::to_value(&r).unwrap();
        assert_eq!(v["fetched"], 290);
        assert_eq!(v["data_topic"], "quake-service");
    }
}
