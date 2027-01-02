//! worker-tls —— TLS 指纹探针 worker（owner 裁定 2027-01-02：参考
//! github.com/yourpwnguy/grip 定制）。
//!
//! 吸收裁定（research 判例）：grip MIT 许可——`tls`/`fp` 纯函数核
//! （无 I/O）经 git 依赖直接用（JA3/JA4/JA4S+证书摘要）；`net` 面
//! 不吸收（grip 直连，owner 全代理裁定须走 gost 池）——本 crate
//! 自写 HTTP CONNECT 隧道（proxy-pool:8888），TLS 字节面仍 grip。
//!
//! 链路：queue `tls`（任务）→ 逐目标 step（代理隧道+grip 握手采集
//! +指纹计算）→ bronze/tls_probes 直写 → 回执 workflow output。
//!
//! 产出行：{host, port, sni, ja3, ja4, ja4s, alpn, cert_subject,
//! cert_not_after, tls_version, cipher, error?}——ARTEX 族等资产的
//! TLS 指纹面（CDN/面板/源站识别的补充判据）。

use dbos::DBOS;
use serde::{Deserialize, Serialize};
use std::time::Duration;

const APP_NAME: &str = "worker-tls";
/// 代理池（HTTP CONNECT 隧道——TLS 透传，gost 8888 面）
const PROXY_ENV: &str = "CRAWL_PROXIES";
/// 缺省 SNI 缺省目标 host

#[derive(Debug, Clone, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "kind", content = "message", rename_all = "snake_case")]
pub enum TlsProbeError {
    #[error("probe: {0}")]
    Probe(String),
    #[error("io: {0}")]
    Io(String),
}

impl worker_core::retry::TransientError for TlsProbeError {
    /// 类型层瞬态分类：Probe=代理/网络/握手错（代理池抖动经典瞬态）；
    /// Io=配置错判永久
    fn is_transient(&self) -> bool {
        match self {
            TlsProbeError::Probe(m) => worker_core::retry::is_transient_msg(m),
            TlsProbeError::Io(_) => false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TlsJob {
    /// 目标 host:port 列表（host 可为 IP 或域名；443 缺省）
    targets: Vec<String>,
    /// SNI 覆盖（虚拟主机路由——CDN 后源站必带）
    #[serde(default)]
    sni: Option<String>,
    /// 单目标超时秒（缺省 10）
    #[serde(default)]
    timeout_secs: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BatchInput {
    jobs: Vec<TlsJob>,
}

/// 单目标探针结果（bronze 行形）
#[derive(Debug, Clone, Serialize, Deserialize)]
struct TlsRow {
    host: String,
    port: u16,
    sni: String,
    ja3: String,
    ja4: String,
    ja4s: String,
    /// 协商 ALPN（http/1.1、h2 等）
    alpn: String,
    /// 证书主体 CN（链首）
    cert_subject: String,
    /// 证书链长度
    cert_count: u32,
    /// TLS 版本字符串（ServerHello 解析）
    tls_version: String,
    /// 协商密码套件（hex）
    cipher: String,
    #[serde(default)]
    error: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProbeStat {
    probed: usize,
    failed: usize,
}

// ---------------------------------------------------------------------------
// 代理隧道（HTTP CONNECT——gost 8888 面；TLS 字节在隧道内透传）
// ---------------------------------------------------------------------------

/// 经代理池建 TCP 隧道到 target:port。返回隧道后的 TcpStream。
/// 裁定：owner 全代理（2027-01-02）——本 worker 无直连路径。
async fn connect_via_proxy(
    proxy_url: &str,
    host: &str,
    port: u16,
    timeout: Duration,
) -> Result<std::net::TcpStream, String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    // proxy_url 形 http://host:port
    let proxy_addr = proxy_url
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_owned();
    let stream = tokio::time::timeout(timeout, tokio::net::TcpStream::connect(&proxy_addr))
        .await
        .map_err(|_| format!("代理连接超时 {proxy_addr}"))?
        .map_err(|e| format!("代理连接失败 {proxy_addr}: {e}"))?;

    let mut stream = stream;
    // HTTP CONNECT 隧道（gost 对 443/8787 等任意端口透传）
    let connect_req = format!("CONNECT {host}:{port} HTTP/1.1\r\nHost: {host}:{port}\r\n\r\n");
    tokio::time::timeout(timeout, stream.write_all(connect_req.as_bytes()))
        .await
        .map_err(|_| "CONNECT 写超时".to_string())?
        .map_err(|e| format!("CONNECT 写失败: {e}"))?;

    let mut buf = Vec::with_capacity(128);
    tokio::time::timeout(timeout, async {
        let mut chunk = [0u8; 256];
        loop {
            let n = stream.read(&mut chunk).await.map_err(|e| e.to_string())?;
            if n == 0 {
                return Err("代理连接中断".to_string());
            }
            buf.extend_from_slice(&chunk[..n]);
            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                return Ok(());
            }
        }
    })
    .await
    .map_err(|_| "CONNECT 响应超时".to_string())??;

    let head = String::from_utf8_lossy(&buf);
    if !head.starts_with("HTTP/1.1 200") && !head.starts_with("HTTP/1.0 200") {
        return Err(format!("CONNECT 拒绝: {}", head.lines().next().unwrap_or("")));
    }
    stream.into_std().map_err(|e| format!("into_std: {e}"))
}

// ---------------------------------------------------------------------------
// grip 探针（隧道内 TLS 字节面——吸收 grip::tls/fp）
// ---------------------------------------------------------------------------

/// 32 字节随机（grip dial::random_32 私有——自写等价面）
fn random_32() -> [u8; 32] {
    let mut b = [0u8; 32];
    use std::io::Read;
    if let Ok(mut f) = std::fs::File::open("/dev/urandom") {
        let _ = f.read_exact(&mut b);
    }
    b
}

/// grip 握手采集+指纹计算（sync 面——blocking 线程池包）
fn grip_probe_via_stream(
    stream: &mut std::net::TcpStream,
    host: &str,
    port: u16,
    sni: Option<String>,
    timeout: Duration,
) -> Result<TlsRow, String> {
    use grip::fp::{compute_ja3, compute_ja4, compute_ja4s};
    use grip::tls::certificate::CertificateChain;
    use grip::tls::client_hello::ClientHello;
    use grip::tls::server_hello::ServerHello;
    use grip::tls::ClientHelloBuilder;
    use std::io::{Read, Write};

    let sni = sni.or_else(|| host.parse::<std::net::IpAddr>().is_err().then(|| host.to_string())).unwrap_or_default();
    let ch_raw = ClientHelloBuilder::new()
        .with_sni(Some(sni.clone()))
        .with_random(random_32())
        .build();
    let _ch = ClientHello::parse(&ch_raw).map_err(|e| format!("CH parse: {e}"))?;

    stream
        .set_read_timeout(Some(timeout))
        .map_err(|e| format!("set timeout: {e}"))?;
    stream
        .write_all(&ch_raw)
        .map_err(|e| format!("CH 写失败: {e}"))?;

    // 读 ServerHello（TLS record 面——一次 record 读足够 SH;证书在后续 record）
    let mut buf = vec![0u8; 16384];
    let n = stream
        .read(&mut buf)
        .map_err(|e| format!("SH 读失败: {e}"))?;
    if n == 0 {
        return Err("连接关闭(无 SH)".into());
    }
    let sh_raw = &buf[..n];
    let sh = ServerHello::parse(sh_raw).map_err(|e| format!("SH parse: {e}"))?;
    let ja4s = compute_ja4s(&sh);

    // 证书链（SH 后续 record——尽力取，失败不废探针）
    let cert_chain = CertificateChain::parse_tls_certificate(sh_raw).ok();
    // 证书通常在后续 record——非阻塞尽力再读一次
    let _ = stream.read(&mut buf);

    let ja4 = compute_ja4(&_ch);
    let ja3 = compute_ja3(&_ch);
    let cert_subject = cert_chain
        .as_ref()
        .and_then(|c| c.0.first().map(|ci| ci.subject.clone()))
        .unwrap_or_default();
    let cert_count = cert_chain.map(|c| c.0.len() as u32).unwrap_or(0);

    Ok(TlsRow {
        host: host.to_owned(),
        port,
        sni,
        ja3,
        ja4: ja4.0,
        ja4s: ja4s.0,
        alpn: sh
            .extensions
            .iter()
            .find_map(|ext| match ext {
                grip::tls::extensions::Extension::Alpn(list) => list.first().cloned(),
                _ => None,
            })
            .unwrap_or_default(),
        cert_subject,
        cert_count,
        tls_version: format!("{:#06x}", sh.legacy_version),
        cipher: format!("0x{:04x}", sh.cipher_suite),
        error: String::new(),
    })
}

// ---------------------------------------------------------------------------
// 工作流
// ---------------------------------------------------------------------------

async fn probe_tls(input: BatchInput) -> dbos::Result<Vec<ProbeStat>, TlsProbeError> {
    let wf_id = dbos::workflow_id().unwrap_or_default();
    let proxy = std::env::var(PROXY_ENV)
        .unwrap_or_else(|_| "http://proxy-pool:8888".into());
    let mut all = Vec::new();

    for (ji, job) in input.jobs.into_iter().enumerate() {
        let timeout = Duration::from_secs(job.timeout_secs.unwrap_or(10));
        let mut probed = 0usize;
        let mut failed = 0usize;
        let mut rows: Vec<serde_json::Value> = Vec::new();

        for (ti, target) in job.targets.iter().enumerate() {
            // target 形 host:port(缺省 443)
            let (host, port) = match target.rsplit_once(':') {
                Some((h, p)) => (h.to_owned(), p.parse().unwrap_or(443u16)),
                None => (target.clone(), 443u16),
            };
            let step_name = format!("tls_probe_{ji}_{ti}");
            let (host2, proxy2) = (host.clone(), proxy.clone());
            let sni = job.sni.clone();
            let res = dbos::step::<TlsRow, TlsProbeError, _, _>(
                &step_name,
                move || {
                    let (host, proxy, sni) = (host2.clone(), proxy2.clone(), sni.clone());
                    async move {
                        // blocking 面（grip sync IO）→ spawn_blocking；
                        // 隧道 tokio 面（CONNECT）在 async 域，握手段转 std
                        let host3 = host.clone();
                        let mut stream =
                            connect_via_proxy(&proxy, &host3, port, timeout)
                                .await
                                .map_err(TlsProbeError::Probe)
                                .map_err(dbos::Error::Application)?;
                        let mut std_stream = stream; // 已 into_std
                        let row = tokio::task::spawn_blocking(move || {
                            grip_probe_via_stream(&mut std_stream, &host3, port, sni, timeout)
                        })
                        .await
                        .map_err(|e| TlsProbeError::Probe(format!("join: {e}")))?
                        .map_err(TlsProbeError::Probe)
                        .map_err(dbos::Error::Application)?;
                        Ok(row)
                    }
                },
            )
            .await
            .unwrap_or_else(|e: dbos::Error<TlsProbeError>| {
                // 失败降级为 error 行（毒丸容忍判例——失败目标不废批）
                TlsRow {
                    host: host.clone(),
                    port,
                    sni: job.sni.clone().unwrap_or_default(),
                    ja3: String::new(),
                    ja4: String::new(),
                    ja4s: String::new(),
                    alpn: String::new(),
                    cert_subject: String::new(),
                    cert_count: 0,
                    tls_version: String::new(),
                    cipher: String::new(),
                    error: e.to_string(),
                }
            });

            {
                let row = res;
                if row.error.is_empty() {
                    probed += 1;
                } else {
                    failed += 1;
                    tracing::warn!(host = %host, error = %row.error, "tls probe 失败");
                }
                rows.push(serde_json::json!({
                    "host": row.host, "port": row.port, "sni": row.sni,
                    "ja3": row.ja3, "ja4": row.ja4, "ja4s": row.ja4s,
                    "alpn": row.alpn, "cert_subject": row.cert_subject,
                    "cert_count": row.cert_count,
                    "tls_version": row.tls_version, "cipher": row.cipher,
                    "error": row.error,
                    "job_id": format!("{wf_id}-job{ji}"),
                    "workflow_id": wf_id,
                    "_batch_id": format!("{wf_id}-job{ji}"),
                    "_workflow_id": wf_id,
                    "_source": "tls",
                }));
            }
        }

        // bronze 直写（tls_probes 表——模板族自动建索引）
        if !rows.is_empty() {
            let cfg = worker_core::config::R2Config::from_env()
                .map_err(|e| TlsProbeError::Io(e.to_string()))?;
            let rows2 = rows.clone();
            let wf2 = wf_id.clone();
            let cfg2 = cfg.clone();
            dbos::step::<serde_json::Value, TlsProbeError, _, _>(
                &format!("tls_publish_{ji}"),
                move || {
                    let (rows, wf, cfg) = (rows2.clone(), wf2.clone(), cfg2.clone());
                    async move {
                        worker_core::lake::commit_layer(
                            "bronze", &cfg, "tls_probes", &wf, &wf, "tls",
                            "probe_tls", &rows, true,
                        )
                        .await
                        .map_err(|e| TlsProbeError::Io(format!("bronze commit: {e}")))
                        .map_err(dbos::Error::Application)
                    }
                },
            )
            .await?;
        }
        all.push(ProbeStat { probed, failed });
    }
    Ok(all)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    worker_core::app::init_logging("worker-tls");

    let config = worker_core::app::worker_config(APP_NAME);
    let dbos = DBOS::new(config);
    let _workflow = dbos.register_workflow("probe_tls", probe_tls)?;

    // queue 边唯一形态（六 worker 同形）
    worker_core::app::run_queue_edge(
        APP_NAME,
        std::env::var("WORKER_ADMIN_PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(3010),
        dbos,
        "tls",
        2,
        None,
    )
    .await
}
