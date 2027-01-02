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
/// 缺省 SOCKS5（任意端口透传——worker-port 判例）
const DEFAULT_PROXY: &str = "socks5://proxy-pool:1080";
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
    /// 目标 host:port 列表（host 可为 IP 或域名；443 缺省；ssh 面缺省 22）
    targets: Vec<String>,
    /// 探针协议：tls（缺省）| ssh（banner+KEXINIT→HASSH）
    #[serde(default)]
    proto: Option<String>,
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

/// 经代理池建 TCP 隧道到 target:port。返回隧道后的 std TcpStream
/// （grip sync IO 面）。裁定：owner 全代理（2027-01-02）——无直连路径。
///
/// 协议自适应：socks5:// → SOCKS5（no-auth + CONNECT——任意端口透传，
/// worker-port 判例：HTTP CONNECT 只通 443 类）；http:// → HTTP CONNECT。
/// 缺省 SOCKS5（gost 1080——TLS 指纹探针的任意端口面）。
async fn connect_via_proxy(
    proxy_url: &str,
    host: &str,
    port: u16,
    timeout: Duration,
) -> Result<std::net::TcpStream, String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    if proxy_url.starts_with("socks5://") {
        // ── SOCKS5（RFC 1928 no-auth 形——gost 1080）──
        let proxy_addr = proxy_url
            .trim_start_matches("socks5://")
            .trim_end_matches('/')
            .to_owned();
        let mut stream = tokio::time::timeout(
            timeout,
            tokio::net::TcpStream::connect(&proxy_addr),
        )
        .await
        .map_err(|_| format!("SOCKS5 代理连接超时 {proxy_addr}"))?
        .map_err(|e| format!("SOCKS5 代理连接失败 {proxy_addr}: {e}"))?;

        // 1) 方法协商：VER=5 NMETHODS=1 METHOD=0(no-auth)
        stream
            .write_all(&[0x05, 0x01, 0x00])
            .await
            .map_err(|e| format!("SOCKS5 方法协商写失败: {e}"))?;
        let mut resp = [0u8; 2];
        stream
            .read_exact(&mut resp)
            .await
            .map_err(|e| format!("SOCKS5 方法协商读失败: {e}"))?;
        if resp != [0x05, 0x00] {
            return Err(format!("SOCKS5 方法被拒: {resp:02x?}"));
        }
        // 2) CONNECT 请求：VER=5 CMD=1 RSV=0 ATYP=3(域名) ADDR LEN PORT
        let mut req = vec![0x05, 0x01, 0x00, 0x03, host.len() as u8];
        req.extend_from_slice(host.as_bytes());
        req.extend_from_slice(&port.to_be_bytes());
        stream
            .write_all(&req)
            .await
            .map_err(|e| format!("SOCKS5 CONNECT 写失败: {e}"))?;
        // 3) 应答：VER REP RSV ATYP ADDR... PORT（变长——读到 10+）
        let mut reply = [0u8; 10];
        stream
            .read_exact(&mut reply[..4])
            .await
            .map_err(|e| format!("SOCKS5 CONNECT 应答读失败: {e}"))?;
        if reply[1] != 0x00 {
            return Err(format!("SOCKS5 CONNECT 被拒: rep={:#x}", reply[1]));
        }
        // 按 ATYP 吃掉剩余（域名/IPv4/IPv6）
        let rest = match reply[3] {
            0x01 => 4 + 2,
            0x03 => {
                let mut l = [0u8; 1];
                stream.read_exact(&mut l).await.map_err(|e| e.to_string())?;
                l[0] as usize + 2
            }
            0x04 => 16 + 2,
            other => return Err(format!("SOCKS5 未知 ATYP {other:#x}")),
        };
        let mut tail = vec![0u8; rest];
        stream
            .read_exact(&mut tail)
            .await
            .map_err(|e| format!("SOCKS5 尾读失败: {e}"))?;
        let s = stream.into_std().map_err(|e| format!("into_std: {e}"))?;
        // 判例:tokio into_std 保留 nonblocking=true——std read 会 EAGAIN
        // (os error 11)。探针 sync IO 须阻塞形。
        s.set_nonblocking(false)
            .map_err(|e| format!("set_nonblocking: {e}"))?;
        Ok(s)
    } else {
        // ── HTTP CONNECT（gost 8888——TLS 透传但端口面受限）──
        let proxy_addr = proxy_url
            .trim_start_matches("http://")
            .trim_end_matches('/')
            .to_owned();
        let mut stream = tokio::time::timeout(
            timeout,
            tokio::net::TcpStream::connect(&proxy_addr),
        )
        .await
        .map_err(|_| format!("代理连接超时 {proxy_addr}"))?
        .map_err(|e| format!("代理连接失败 {proxy_addr}: {e}"))?;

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
        let s = stream.into_std().map_err(|e| format!("into_std: {e}"))?;
        s.set_nonblocking(false)
            .map_err(|e| format!("set_nonblocking: {e}"))?;
        Ok(s)
    }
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
// SSH 探针（banner + KEXINIT → HASSH——原始 TCP 自解析,grip 同风格）
// ---------------------------------------------------------------------------

/// SSH 探针结果行
#[derive(Debug, Clone, Serialize, Deserialize)]
struct SshRow {
    host: String,
    port: u16,
    /// 服务端 banner（SSH-2.0-OpenSSH_9.6 ...——实现识别主力）
    banner: String,
    /// HASSH 拼接串（kex;enc;mac;comp 的服务端 name-list）
    hassh_str: String,
    /// HASSH MD5
    hassh: String,
    /// KEX 原始 name-list（检索面）
    kex_algorithms: String,
    #[serde(default)]
    error: String,
}

/// KEXINIT name-list 解析（RFC 4253 §7.1——SSH_MSG_KEXINIT msg=20）
fn parse_kexinit(buf: &[u8]) -> Result<Vec<String>, String> {
    // SSH 二进制包：u32 len + u8 padding_len + payload + padding
    if buf.len() < 6 {
        return Err("包过短".into());
    }
    let pkt_len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    let pad_len = buf[4] as usize;
    let payload = &buf[5..5 + pkt_len - pad_len];
    if payload.is_empty() || payload[0] != 20 {
        return Err(format!("非 KEXINIT（msg type {}）", payload.get(0).map(|b| b.to_string()).unwrap_or_default()));
    }
    // KEXINIT payload: cookie[16] + 10 个 name-list(string)
    let mut pos = 1 + 16;
    let mut lists = Vec::with_capacity(10);
    for _ in 0..10 {
        if pos + 4 > payload.len() {
            return Err("name-list 截断".into());
        }
        let l = u32::from_be_bytes([
            payload[pos], payload[pos + 1], payload[pos + 2], payload[pos + 3],
        ]) as usize;
        pos += 4;
        if pos + l > payload.len() {
            return Err("name-list 体截断".into());
        }
        lists.push(String::from_utf8_lossy(&payload[pos..pos + l]).to_string());
        pos += l;
    }
    Ok(lists)
}

/// SSH 探针（SOCKS5 隧道内——banner 交换+KEXINIT 采集+HASSH）
fn ssh_probe_via_stream(
    stream: &mut std::net::TcpStream,
    host: &str,
    port: u16,
    timeout: Duration,
) -> Result<SshRow, String> {
    use std::io::{Read, Write};
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|e| format!("set timeout: {e}"))?;
    stream
        .set_write_timeout(Some(timeout))
        .map_err(|e| format!("set timeout: {e}"))?;

    // 1) 服务端 banner（服务端先发）
    let mut buf = vec![0u8; 512];
    let n = stream
        .read(&mut buf)
        .map_err(|e| format!("banner 读失败: {e}"))?;
    if n == 0 {
        return Err("连接关闭(无 banner)".into());
    }
    let banner = String::from_utf8_lossy(&buf[..n])
        .lines()
        .next()
        .unwrap_or("")
        .trim()
        .to_string();
    if !banner.starts_with("SSH-") {
        return Err(format!("非 SSH banner: {banner:.40}"));
    }
    // 2) 客户端 banner
    stream
        .write_all(b"SSH-2.0-DBOSProbe_1.0\r\n")
        .map_err(|e| format!("banner 写失败: {e}"))?;
    // 3) 服务端 KEXINIT（可能是 SSH_MSG_IGNORE/DEBUG 夹层——循环读直到 KEXINIT）
    let lists = loop {
        let mut kbuf = vec![0u8; 8192];
        let kn = stream
            .read(&mut kbuf)
            .map_err(|e| format!("KEXINIT 读失败: {e}"))?;
        if kn == 0 {
            return Err("连接关闭(无 KEXINIT)".into());
        }
        // 包头对齐：SSH 包可能不从此 buffer 0 开始（banner 后残包）——
        // 找 msg=20 的 KEXINIT 起点简化（探测面够用：KEXINIT 通常紧跟）
        match parse_kexinit(&kbuf[..kn]) {
            Ok(lists) => break lists,
            Err(e) => {
                // 再读一次（DEBUG/IGNORE 包夹层判例）
                let kn2 = stream
                    .read(&mut kbuf)
                    .map_err(|e| format!("KEXINIT 重读失败: {e}"))?;
                if kn2 == 0 {
                    return Err(format!("KEXINIT 解析失败且连接关闭: {e}"));
                }
                let mut all = kbuf[..kn].to_vec();
                all.extend_from_slice(&kbuf[..kn2]);
                match parse_kexinit(&all) {
                    Ok(l) => break l,
                    Err(_) => return Err(format!("KEXINIT 解析失败: {e}")),
                }
            }
        }
    };
    // HASSH：name-list 顺序 kex_enc_mac_comp（服务端面 md5）
    // HASSH 规格:KEX algorithms, encryption, MAC, compression
    let hassh_str = format!(
        "{};{};{};{}",
        lists.first().unwrap_or(&String::new()),
        lists.get(2).unwrap_or(&String::new()),
        lists.get(3).unwrap_or(&String::new()),
        lists.get(4).unwrap_or(&String::new()),
    );
    use md5::{Digest, Md5};
    let mut h = Md5::new();
    h.update(hassh_str.as_bytes());
    let hassh = hex::encode(h.finalize());
    Ok(SshRow {
        host: host.to_owned(),
        port,
        banner,
        hassh_str,
        hassh,
        kex_algorithms: lists.first().cloned().unwrap_or_default(),
        error: String::new(),
    })
}

// ---------------------------------------------------------------------------
// 工作流
// ---------------------------------------------------------------------------

async fn probe_tls(input: BatchInput) -> dbos::Result<Vec<ProbeStat>, TlsProbeError> {
    let wf_id = dbos::workflow_id().unwrap_or_default();
    let proxy = std::env::var(PROXY_ENV)
        .unwrap_or_else(|_| DEFAULT_PROXY.into());
    let mut all = Vec::new();

    for (ji, job) in input.jobs.into_iter().enumerate() {
        let timeout = Duration::from_secs(job.timeout_secs.unwrap_or(10));
        let mut probed = 0usize;
        let mut failed = 0usize;
        let mut rows: Vec<serde_json::Value> = Vec::new();

        let is_ssh = job.proto.as_deref() == Some("ssh");
        for (ti, target) in job.targets.iter().enumerate() {
            // target 形 host:port(缺省:tls=443 / ssh=22)
            let default_port = if is_ssh { 22u16 } else { 443u16 };
            let (host, port) = match target.rsplit_once(':') {
                Some((h, p)) => (h.to_owned(), p.parse().unwrap_or(default_port)),
                None => (target.clone(), default_port),
            };
            let step_name = format!("{}_probe_{ji}_{ti}", if is_ssh { "ssh" } else { "tls" });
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
                            if is_ssh {
                                ssh_probe_via_stream(&mut std_stream, &host3, port, timeout)
                                    .map(|r| TlsRow {
                                        host: r.host, port: r.port,
                                        sni: String::new(), ja3: String::new(),
                                        ja4: r.hassh.clone(), ja4s: String::new(),
                                        alpn: r.kex_algorithms,
                                        cert_subject: r.hassh_str,
                                        cert_count: 0,
                                        tls_version: r.banner,
                                        cipher: r.hassh,
                                        error: r.error,
                                    })
                            } else {
                                grip_probe_via_stream(&mut std_stream, &host3, port, sni, timeout)
                            }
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
                    // 标准观测面(成功留痕——service_name=worker-tls 进
                    // OpenObserve workers org,ja4/耗时可查)
                    tracing::info!(
                        host = %host, port, ja4 = %row.ja4, ja4s = %row.ja4s,
                        alpn = %row.alpn, cert_cn = %row.cert_subject,
                        "tls 探针完成"
                    );
                } else {
                    failed += 1;
                    tracing::warn!(host = %host, error = %row.error, "探针失败");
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
                            "bronze", &cfg, if is_ssh { "ssh_probes" } else { "tls_probes" }, &wf, &wf, "tls",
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
        tracing::info!(job = ji, probed, failed, "tls/ssh 批完成");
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
