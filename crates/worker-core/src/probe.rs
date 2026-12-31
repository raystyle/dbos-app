//! 自研探测核：HTTP 探测（reqwest）+ TCP 端口探测（SOCKS5）。
//!
//! 取代 httpx 子进程（owner 裁定 2026-12-31：淘汰 httpx 用自研）——
//! 进程内探测去掉了临时文件/ANSI 剥离/行解析三道脆弱面，超时/限速/代理
//! 全自持。与端口扫描共用同一套代理语义（三重强制判例）。
//!
//! 设计判例：
//! - 限速=per-target 间隔（interval/并发数），不是全局限速器——探测
//!   礼貌的单位是目标主机
//! - tech 指纹 V1=响应头规则集（Server/X-Powered-By/特征头）+ 少量
//!   HTML 标记；不引 Wappalyzer 全集（依赖面，按需扩）
//! - title=正则轻提取（<title> 无嵌套结构的稳定面），不引 DOM 解析器

use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct ProxyOpts {
    pub url: String,
}

/// HTTP 探测结果（scan-results 流的 value 字段同形）
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct HttpProbe {
    pub url: String,
    pub status: i64,
    pub title: String,
    pub rt_ms: f64,
    pub techs: String,
    /// 跟随重定向后的落点（未跟随=同 url）
    pub final_url: String,
    /// 响应体原文（有界 512KB；content 抓取归档用，不进流行）
    pub body: bytes::Bytes,
    /// Content-Type（归档扩展名判定）
    pub content_type: String,
    /// 全部响应头（原始序保持，`Name: Value` 行数组——owner 裁定
    /// 2026-12-31：要原始响应内容和解析字段，头也是原始面）
    pub headers: Vec<String>,
}

/// TCP 端口探测结果（port-results 流的 value 字段同形）
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TcpProbe {
    pub host: String,
    pub port: i64,
    /// open | closed | filtered（timeout/代理拒=filtered）
    pub state: String,
    pub banner: String,
    pub rt_ms: f64,
}

/// 单次 HTTP 探测：GET（HEAD 常被 405），跟随重定向按 policy，
/// 代理必经（reqwest Proxy all 显式注入）。
pub async fn http_probe(
    url: &str,
    proxy: &ProxyOpts,
    timeout: Duration,
    follow: bool,
    user_agent: &str,
) -> Result<HttpProbe, String> {
    let started = Instant::now();
    let proxy = reqwest::Proxy::all(&proxy.url).map_err(|e| format!("proxy url: {e}"))?;
    let client = reqwest::Client::builder()
        .proxy(proxy)
        .timeout(timeout)
        .user_agent(user_agent)
        .redirect(if follow {
            reqwest::redirect::Policy::limited(10)
        } else {
            reqwest::redirect::Policy::none()
        })
        .danger_accept_invalid_certs(true) // 探测语义：证书不是判据
        .build()
        .map_err(|e| e.to_string())?;
    let resp = client.get(url).send().await.map_err(|e| e.to_string())?;
    let status = resp.status().as_u16() as i64;
    let final_url = resp.url().to_string();
    let headers = resp.headers().clone();
    let raw_headers: Vec<String> = headers
        .iter()
        .map(|(n, v)| format!("{}: {}", n.as_str(), v.to_str().unwrap_or("")))
        .collect();
    let content_type = headers
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    // 有界读 512KB（内容归档与 title/指纹都够了；防超大页撑内存）
    let body = resp.bytes().await.map_err(|e| e.to_string())?;
    let body = if body.len() > 512 * 1024 {
        body.slice(0..512 * 1024)
    } else {
        body
    };
    let body_text = String::from_utf8_lossy(&body);
    let rt_ms = started.elapsed().as_secs_f64() * 1000.0;
    Ok(HttpProbe {
        url: url.to_string(),
        status,
        title: extract_title(&body_text),
        rt_ms: (rt_ms * 1000.0).round() / 1000.0,
        techs: fingerprint(&headers, &body_text),
        final_url,
        body,
        content_type,
        headers: raw_headers,
    })
}

/// 单次 TCP 端口探测：SOCKS5 代理连接 + 可选 banner 嗅探（先发问候的
/// 服务：SSH/FTP/SMTP）。closed=代理可达但目标拒绝；filtered=超时/代理拒。
pub async fn tcp_probe(
    host: &str,
    port: u16,
    proxy: &ProxyOpts,
    timeout: Duration,
    banner: bool,
) -> TcpProbe {
    let started = Instant::now();
    let rt = || (started.elapsed().as_secs_f64() * 1000.0 * 1000.0).round() / 1000.0;

    // socks5://host:port → tokio-socks 的 (host, port) 形
    let cleaned = proxy
        .url
        .trim_start_matches("socks5://")
        .trim_start_matches("http://")
        .to_string();
    let Some((phost, pport)) = cleaned.rsplit_once(':') else {
        return TcpProbe {
            host: host.into(), port: port as i64, state: "filtered".into(),
            banner: String::new(), rt_ms: rt(),
        };
    };
    let Ok(pport) = pport.parse::<u16>() else {
        return TcpProbe {
            host: host.into(), port: port as i64, state: "filtered".into(),
            banner: String::new(), rt_ms: rt(),
        };
    };

    use tokio::io::AsyncReadExt;
    let conn = tokio::time::timeout(
        timeout,
        tokio_socks::tcp::Socks5Stream::connect((phost, pport), (host, port)),
    )
    .await;

    let mut stream = match conn {
        Ok(Ok(s)) => s,
        Ok(Err(_)) => {
            return TcpProbe {
                host: host.into(), port: port as i64, state: "closed".into(),
                banner: String::new(), rt_ms: rt(),
            }
        }
        Err(_) => {
            return TcpProbe {
                host: host.into(), port: port as i64, state: "filtered".into(),
                banner: String::new(), rt_ms: rt(),
            }
        }
    };

    let mut banner_text = String::new();
    if banner {
        let mut buf = [0u8; 256];
        if let Ok(Ok(n)) =
            tokio::time::timeout(Duration::from_secs(1), stream.read(&mut buf)).await
        {
            banner_text = String::from_utf8_lossy(&buf[..n])
                .lines()
                .next()
                .unwrap_or("")
                .trim()
                .chars()
                .take(120)
                .collect();
        }
    }
    TcpProbe {
        host: host.into(),
        port: port as i64,
        state: "open".into(),
        banner: banner_text,
        rt_ms: rt(),
    }
}

/// `<title>` 轻提取（大小写不敏感，截 120 字符）。
pub fn extract_title(body: &str) -> String {
    let lower = body.to_lowercase();
    if let Some(start) = lower.find("<title") {
        if let Some(gt) = lower[start..].find('>') {
            let content_start = start + gt + 1;
            if let Some(end) = lower[content_start..].find("</title") {
                return body[content_start..content_start + end]
                    .trim()
                    .chars()
                    .take(120)
                    .collect();
            }
        }
    }
    String::new()
}

/// 响应头 + HTML 标记指纹（V1 自维护规则集）。
pub fn fingerprint(
    headers: &reqwest::header::HeaderMap,
    body: &str,
) -> String {
    let mut found: Vec<String> = Vec::new();
    let server = headers
        .get(reqwest::header::SERVER)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !server.is_empty() {
        // "nginx/1.24.0 (Ubuntu)" → "Nginx:1.24.0,Ubuntu"
        let s = server.to_string();
        let name = s.split('/').next().unwrap_or("");
        let cap = |w: &str| -> String {
            let mut c = w.chars();
            match c.next() {
                Some(f) => f.to_uppercase().collect::<String>() + c.as_str(),
                None => String::new(),
            }
        };
        let mut parts: Vec<String> = s
            .split(|c| c == '/' || c == ' ' || c == '(' || c == ')')
            .filter(|p| !p.is_empty() && *p != name)
            .map(|p| p.to_string())
            .collect();
        let _ = name;
        let mut out = vec![cap(name)];
        out.append(&mut parts);
        found.push(out.join(":"));
    }
    for (header, tag) in [
        ("x-powered-by", ""),
        ("x-aspnet-version", "ASP.NET"),
        ("x-drupal-cache", "Drupal"),
        ("x-generator", "Drupal"),
    ] {
        if let Some(v) = headers.get(header).and_then(|v| v.to_str().ok()) {
            if !v.is_empty() {
                found.push(if tag.is_empty() { v.to_string() } else { tag.to_string() });
            }
        }
    }
    let lower = body.to_lowercase();
    for (marker, tag) in [
        ("wp-content", "WordPress"),
        ("__next", "Next.js"),
        ("nuxt", "Nuxt.js"),
        ("react", "React"),
        ("vue.js", "Vue.js"),
        ("angular.js", "AngularJS"),
        ("jquery", "jQuery"),
        ("laravel_session", "Laravel"),
        ("django", "Django"),
    ] {
        if lower.contains(marker) {
            found.push(tag.to_string());
        }
    }
    // 去重保序
    let mut seen = std::collections::BTreeSet::new();
    found.retain(|t| seen.insert(t.clone()));
    found.join(",")
}

/// 探测代理探活（三重强制判例之一：扫前 fail-fast，绝不直连漏出）。
pub async fn proxy_alive(proxy: &ProxyOpts, timeout: Duration) -> Result<(), String> {
    let client = reqwest::Client::builder()
        .proxy(
            reqwest::Proxy::all(&proxy.url).map_err(|e| format!("proxy url: {e}"))?,
        )
        .timeout(timeout)
        .build()
        .map_err(|e| e.to_string())?;
    let code = client
        .get("http://example.com")
        .send()
        .await
        .map_err(|e| format!("代理 {} 探活失败: {e}", proxy.url))?
        .status()
        .as_u16();
    if code == 200 {
        Ok(())
    } else {
        Err(format!("代理 {} 探活失败（http_code={}）——拒绝直连扫描", proxy.url, code))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn title_extraction() {
        assert_eq!(extract_title("<html><Title>My Site</TITLE></html>"), "My Site");
        assert_eq!(extract_title("no title here"), "");
        let long = format!("<title>{}</title>", "x".repeat(300));
        assert_eq!(extract_title(&long).len(), 120);
    }

    #[test]
    fn fingerprint_from_headers() {
        let mut h = reqwest::header::HeaderMap::new();
        h.insert("server", "nginx/1.24.0 (Ubuntu)".parse().unwrap());
        let fp = fingerprint(&h, "");
        assert!(fp.starts_with("Nginx:"), "{fp}");
        assert!(fp.contains("1.24.0") || fp.contains("Ubuntu"), "{fp}");
    }

    #[test]
    fn fingerprint_from_body_markers() {
        let h = reqwest::header::HeaderMap::new();
        let fp = fingerprint(&h, "<script src='/wp-content/themes/x.js'></script>");
        assert!(fp.contains("WordPress"), "{fp}");
    }
}
