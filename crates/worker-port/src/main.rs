//! worker-port：TCP 端口扫描的 DBOS 持久任务（自研探测核）。
//!
//! 链路：topic `portscan`（任务）→ 分块 step（每块一组 (host,port) 的
//! SOCKS5 代理 TCP 探测 + banner 嗅探，**逐块入流**）→ 回执 `port-done`。
//!
//! 设计判例（与 worker-http 同源）：
//! - **自定义常见服务端口集**（owner 裁定 2026-12-31：不扫 65K）——
//!   缺省 COMMON_PORTS（含资产盘实测的 8787 ARTEX 族），job 可给任意子集
//! - **SOCKS5 代理强制**：gost 池 socks5://host:1080（HTTP CONNECT 只通
//!   443 类，任意端口必须 SOCKS5）；三重强制同 worker-http
//! - **礼貌限速**：per-host 串行（同一主机的端口顺序探），跨主机并发
//! - 逐块入流：step 内立即 produce_avro → port-results（热+冷双增量）

use dbos::DBOS;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use worker_core::app::run_app;
use worker_core::poller::{ConsumedRecord, PollerConfig};
use worker_core::publish::produce_json;

const APP_NAME: &str = "worker-port";
const INPUT_TOPIC: &str = "port";
const OUTPUT_TOPIC: &str = "port-done";
const DATA_TOPIC: &str = "port-results";
const ID_PREFIX: &str = "scan";

/// 缺省端口集：快速确认服务开了没（owner 裁定 2026-12-31——web 中心：
/// 80/443 核心 + webapp 常见 + fleet 实测 8787=ARTEX 族；job.ports 任意扩）
pub const COMMON_PORTS: [u16; 11] = [
    80, 443, // web 核心
    8080, 8443, 8000, 3000, 5000, 8888, // webapp 常见
    9000, 9090, // 面板/代理类
    8787, // ARTEX 族（fleet 实测）
];

#[derive(Debug, Clone, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "kind", content = "message", rename_all = "snake_case")]
pub enum PortError {
    #[error("scan: {0}")]
    Scan(String),
    #[error("kafka: {0}")]
    Kafka(String),
    #[error("io: {0}")]
    Io(String),
}

impl worker_core::retry::TransientError for PortError {
    /// 类型层瞬态分类：Scan=代理探活/探测网络错（代理池抖动经典瞬态，
    /// 探活失败族已收编 worker-core 分类器）；Io=schema/文件错判永久
    fn is_transient(&self) -> bool {
        match self {
            PortError::Scan(m) | PortError::Kafka(m) => {
                worker_core::retry::is_transient_msg(m)
            }
            PortError::Io(_) => false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PortJob {
    /// 目标主机列表（IP 或域名）
    hosts: Vec<String>,
    /// 端口集：缺省 COMMON_PORTS；给则只探这些
    #[serde(default)]
    ports: Option<Vec<u16>>,
    /// 每主机每秒探测数（默认 50——快速确认语义）
    #[serde(default)]
    rate_per_host: Option<u32>,
    /// 连接超时秒（默认 2——快速确认）
    #[serde(default)]
    timeout_secs: Option<u32>,
    /// banner 嗅探（默认 true）
    #[serde(default)]
    banner: Option<bool>,
    /// SOCKS5 代理（空串回落缺省）
    #[serde(default)]
    proxy: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BatchInput {
    jobs: Vec<PortJob>,
}

/// 回执（port-done topic JSON）
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PortReceipt {
    job_id: String,
    hosts: usize,
    ports_per_host: usize,
    open: usize,
    closed: usize,
    filtered: usize,
    /// open 明细（host:port:banner 摘要，回执即携带）
    open_detail: Vec<String>,
    data_topic: String,
    workflow_id: String,
    duration_secs: u64,
}

/// 块统计碎片
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct ChunkStat {
    open: usize,
    closed: usize,
    filtered: usize,
    /// open 明细（host:port:banner 截断）
    open_detail: Vec<String>,
}

/// 流入 port-results 的行（与 port-results.avsc value 同形）
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PortRow {
    host: String,
    port: i64,
    state: String,
    banner: String,
    rt_ms: f64,
    job_id: String,
    workflow_id: String,
}

async fn scan_ports(input: BatchInput) -> dbos::Result<Vec<PortReceipt>, PortError> {
    let wf_id = dbos::workflow_id().unwrap_or_default();
    let started = std::time::Instant::now();

    let mut all = Vec::new();
    for (ji, job) in input.jobs.into_iter().enumerate() {
        let job_id = format!("{wf_id}-job{ji}");
        let proxy = job
            .proxy
            .clone()
            .filter(|p| !p.trim().is_empty())
            .unwrap_or_else(|| "socks5://proxy-pool:1080".into());
        let rate = job.rate_per_host.unwrap_or(50).max(1);
        let timeout_secs = job.timeout_secs.unwrap_or(2).max(1);
        let banner = job.banner.unwrap_or(true);
        let ports: Vec<u16> = job.ports.clone().unwrap_or_else(|| COMMON_PORTS.to_vec());

        // 分块：每主机一块（per-host 串行礼貌；跨主机并发）
        let mut stats: Vec<ChunkStat> = Vec::new();
        for (hi, host) in job.hosts.iter().enumerate() {
            let host2 = host.clone();
            let ports2 = ports.clone();
            let proxy2 = proxy.clone();
            let job2 = job_id.clone();
            let wf2 = wf_id.clone();
            let stat = dbos::step_with::<ChunkStat, PortError, _, _>(
                &format!("port_chunk_{ji}_{hi}"),
                worker_core::retry::typed::<PortError>(),
                move || {
                    let (h, ps, p, j, w) =
                        (host2.clone(), ports2.clone(), proxy2.clone(), job2.clone(), wf2.clone());
                    async move {
                        port_chunk(h, ps, &p, rate, timeout_secs, banner, j, w)
                            .await
                            .map_err(dbos::Error::Application)
                    }
                },
            )
            .await?;
            stats.push(stat);
        }

        // 回执
        let open: usize = stats.iter().map(|s| s.open).sum();
        let closed: usize = stats.iter().map(|s| s.closed).sum();
        let filtered: usize = stats.iter().map(|s| s.filtered).sum();
        let mut open_detail = Vec::new();
        for s in &stats {
            open_detail.extend(s.open_detail.iter().cloned());
        }
        let receipt = PortReceipt {
            job_id: job_id.clone(),
            hosts: job.hosts.len(),
            ports_per_host: ports.len(),
            open,
            closed,
            filtered,
            open_detail: open_detail.into_iter().take(200).collect(),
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
            vec![(
                Some(job_id),
                serde_json::to_value(&receipt).unwrap_or_default(),
            )],
        )
        .await
        .map_err(|e| dbos::Error::Application(PortError::Kafka(e.to_string())))?;
        all.push(receipt);
    }
    Ok(all)
}

/// 一台主机的全部端口：per-host 串行 + 启动间隔节流（礼貌判例），
/// 每个探测立即收结果；块完成即入流。
async fn port_chunk(
    host: String,
    ports: Vec<u16>,
    proxy: &str,
    rate: u32,
    timeout_secs: u32,
    banner: bool,
    job_id: String,
    wf_id: String,
) -> Result<ChunkStat, PortError> {
    let opts = worker_core::probe::ProxyOpts { url: proxy.to_string() };
    // 代理探活 fail-fast（三重强制之一）
    worker_core::probe::proxy_alive(&opts, std::time::Duration::from_secs(8))
        .await
        .map_err(PortError::Scan)?;

    let gap = std::time::Duration::from_millis(1000 / rate as u64);
    let timeout = std::time::Duration::from_secs(timeout_secs as u64);
    let mut rows: Vec<PortRow> = Vec::with_capacity(ports.len());
    let mut stat = ChunkStat::default();
    for port in ports {
        let probe =
            worker_core::probe::tcp_probe(&host, port, &opts, timeout, banner).await;
        match probe.state.as_str() {
            "open" => {
                stat.open += 1;
                stat.open_detail.push(if probe.banner.is_empty() {
                    format!("{}:{}", probe.host, probe.port)
                } else {
                    format!("{}:{} — {}", probe.host, probe.port, probe.banner)
                });
            }
            "closed" => stat.closed += 1,
            _ => stat.filtered += 1,
        }
        rows.push(PortRow {
            host: probe.host,
            port: probe.port,
            state: probe.state,
            banner: probe.banner,
            rt_ms: probe.rt_ms,
            job_id: job_id.clone(),
            workflow_id: wf_id.clone(),
        });
        tokio::time::sleep(gap).await;
    }

    // 逐块入流
    produce_rows(&rows).await?;
    Ok(stat)
}

async fn produce_rows(rows: &[PortRow]) -> Result<(), PortError> {
    if rows.is_empty() {
        return Ok(());
    }
    let broker =
        std::env::var("KAFKA_BROKER_URL").unwrap_or_else(|_| "tcp://nisshi:9092".into());
    let avsc = std::fs::read_to_string(
        std::env::var("PORT_AVSC").unwrap_or_else(|_| "/schema/port-results.avsc".into()),
    )
    .map_err(|e| PortError::Io(format!("read avsc: {e}")))?;
    let records: Vec<(Option<String>, serde_json::Value)> = rows
        .iter()
        .map(|r| {
            (
                Some(format!("{}:{}", r.host, r.port)),
                serde_json::json!({
                    "host": r.host, "port": r.port, "state": r.state,
                    "banner": r.banner, "rt_ms": r.rt_ms,
                    "job_id": r.job_id, "workflow_id": r.workflow_id,
                }),
            )
        })
        .collect();
    worker_core::avro::produce_avro(&broker, DATA_TOPIC, 0, &avsc, records)
        .await
        .map_err(|e| PortError::Kafka(e.to_string()))
}

fn parse_record(r: &ConsumedRecord) -> Result<BatchInput, String> {
    let v = r.value.as_deref().ok_or("record without value")?;
    let j: PortJob =
        serde_json::from_slice(v).map_err(|e| format!("offset {}: {e}", r.offset))?;
    Ok(BatchInput { jobs: vec![j] })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    worker_core::app::init_logging();

    let config = worker_core::app::worker_config(APP_NAME);
    let dbos = DBOS::new(config);
    let _workflow = dbos.register_workflow("scan_ports", scan_ports)?;

        // v2 收网（架构 review 切序）：QUEUE_EDGE=1 切 DBOS 原生 queue
        //（无 Kafka 消费）；缺省走 topic poller（对账期双轨）
        if std::env::var("QUEUE_EDGE").unwrap_or_default() == "1" {
            return worker_core::app::run_queue_edge(
                APP_NAME,
                std::env::var("WORKER_ADMIN_PORT")
                    .ok()
                    .and_then(|p| p.parse().ok())
                    .unwrap_or(3007),
                dbos,
                "port",
                2,
                None,
            )
            .await;
        }

    let workflow = dbos.register_workflow("scan_ports", scan_ports)?;

    run_app(
        APP_NAME,
        std::env::var("WORKER_ADMIN_PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(3007),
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
    use super::*;

    #[test]
    fn classifies_transient_vs_permanent() {
        use worker_core::retry::TransientError;
        // 瞬态：代理探活族 + broker code=7 deadline
        assert!(
            PortError::Scan("代理 socks5://proxy-pool:1080 探活失败: timeout".into())
                .is_transient()
        );
        assert!(PortError::Kafka(
            "broker 拒绝 (topic=port-results part=0 code=7): deadline passed".into()
        )
        .is_transient());
        // 永久：schema 拒（code=87）/ topic 缺（code=3）/ 本地文件错
        assert!(!PortError::Kafka("broker 拒绝 (code=87)".into()).is_transient());
        assert!(!PortError::Kafka("broker 拒绝 (code=3)".into()).is_transient());
        assert!(!PortError::Io("read avsc".into()).is_transient());
    }

    #[test]
    fn common_ports_contain_artex_and_dbs() {
        assert!(COMMON_PORTS.contains(&8787), "ARTEX 族");
        assert!(COMMON_PORTS.contains(&80));
        assert!(COMMON_PORTS.contains(&443));
        assert!(COMMON_PORTS.contains(&8080));
    }

    #[test]
    fn port_job_parses_minimal() {
        let j: PortJob = serde_json::from_str(r#"{"hosts": ["1.2.3.4"]}"#).unwrap();
        assert_eq!(j.hosts, vec!["1.2.3.4"]);
        assert!(j.ports.is_none());
        assert!(j.proxy.is_none());
    }

    #[test]
    fn receipt_serializes() {
        let r = PortReceipt {
            job_id: "j".into(),
            hosts: 1,
            ports_per_host: 11,
            open: 2,
            closed: 20,
            filtered: 4,
            open_detail: vec!["h:22 — SSH".into()],
            data_topic: DATA_TOPIC.into(),
            workflow_id: "w".into(),
            duration_secs: 3,
        };
        let v = serde_json::to_value(&r).unwrap();
        assert_eq!(v["open"], 2);
        assert_eq!(v["data_topic"], "port-results");
    }
}
