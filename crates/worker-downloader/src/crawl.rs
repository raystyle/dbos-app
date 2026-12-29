//! 蜘蛛爬取（spider-rs）：种子页并发 BFS → 收集匹配的文件 URL。
//!
//! spider 负责 BFS/并发/去重/同域约束；本模块只从已访问页面的 HTML 里
//! 提取匹配扩展名的文件链接。license MIT。

use std::collections::BTreeSet;

use url::Url;

/// 默认收集的文件扩展名（小写，不带点）
pub const DEFAULT_PATTERNS: &[&str] = &[
    "pdf", "zip", "tar", "gz", "bz2", "xz", "7z", "iso", "rar",
    "exe", "dmg", "pkg", "deb", "rpm", "apk", "jar",
    "doc", "docx", "xls", "xlsx", "ppt", "pptx", "csv", "epub", "mobi",
    "mp3", "mp4", "avi", "mkv", "flac", "wav", "ogg",
    "txt", "md", "json", "xml", "yaml", "parquet",
];

pub struct CrawlOutcome {
    /// 发现的文件 URL（确定性排序，幂等重放一致）
    pub file_urls: Vec<Url>,
    /// 爬过的页面本体（url, HTML）——页面也是产物
    pub page_bodies: Vec<(String, String)>,
    /// 爬过的页面数（llms 模式=1）
    pub pages: usize,
}

/// llms.txt 专用：拉取 llms.txt 索引，提取 markdown 链接 `[text](url)`，
/// 返回全部 http(s) 目标（通常是 .md 文档语料）。max 限制链接数。
pub async fn crawl_llms_txt(
    client: &reqwest::Client,
    seed: &str,
    max_links: usize,
) -> anyhow::Result<CrawlOutcome> {
    let body = client.get(seed).send().await?.error_for_status()?.text().await?;
    let base = Url::parse(seed)?;
    let mut seen = std::collections::BTreeSet::new();
    // markdown 链接 [x](url) —— 不解析 HTML
    for cap in body.split(']').filter_map(|seg| seg.split('(').nth(1)) {
        let url = cap.split(')').next().unwrap_or("").trim();
        if url.is_empty() {
            continue;
        }
        if let Ok(abs) = base.join(url) {
            if abs.scheme() == "http" || abs.scheme() == "https" {
                let mut clean = abs;
                clean.set_fragment(None);
                seen.insert(clean.to_string());
            }
        }
    }
    let file_urls: Vec<Url> = seen
        .into_iter()
        .take(max_links)
        .filter_map(|s| Url::parse(&s).ok())
        .collect();
    Ok(CrawlOutcome { file_urls, page_bodies: Vec::new(), pages: 1 })
}

/// spider 爬取 + 模式提取。`same_domain=false` 时 spider 的跨域放行由
/// 外层 with_ 配置控制（默认同域）。
pub async fn crawl(
    seed: &str,
    max_pages: usize,
    patterns: Option<Vec<String>>,
) -> anyhow::Result<CrawlOutcome> {
    let pats: Vec<String> = patterns
        .unwrap_or_else(|| DEFAULT_PATTERNS.iter().map(|s| s.to_string()).collect())
        .into_iter()
        .map(|p| p.trim_start_matches('.').to_lowercase())
        .collect();

    // 代理出口（部署级配置）：CRAWL_PROXIES="socks5://h:1,socks5://h:2" —— 多 VPN
    // 出口容器轮换 IP（架构见 .research；单容器 reconnect 换 IP 不可取）
    let proxies: Option<Vec<String>> = std::env::var("CRAWL_PROXIES")
        .ok()
        .filter(|s| !s.is_empty())
        .map(|s| s.split(',').map(|p| p.trim().to_owned()).collect());

    let mut website = spider::website::Website::new(seed)
        .with_limit(max_pages as u32)
        .with_proxies(proxies)
        .build()?;
    let mut rx = website.subscribe(0);

    // 收集任务在后台跑，crawl().await 驱动
    let collector = tokio::spawn(async move {
        let mut pages = 0usize;
        let mut files: BTreeSet<String> = BTreeSet::new();
        let mut page_bodies: Vec<(String, String)> = Vec::new();
        while let Ok(page) = rx.recv().await {
            pages += 1;
            page_bodies.push((page.get_url().to_owned(), page.get_html()));
            let base = match Url::parse(page.get_url()) {
                Ok(u) => u,
                Err(_) => continue,
            };
            let html = page.get_html();
            let doc = scraper::Html::parse_document(&html);
            let Ok(sel) = scraper::Selector::parse("a[href], link[href]") else { continue };
            for el in doc.select(&sel) {
                let Some(href) = el.value().attr("href") else { continue };
                let Ok(mut abs) = base.join(href) else { continue };
                abs.set_fragment(None);
                if abs.scheme() != "https" && abs.scheme() != "http" {
                    continue;
                }
                let path = abs.path().to_lowercase();
                if let Some(ext) = path.rsplit('.').next() {
                    if pats.iter().any(|p| *p == ext) {
                        files.insert(abs.to_string());
                    }
                }
            }
        }
        (files, pages, page_bodies)
    });

    website.crawl().await;
    website.unsubscribe();
    let (files, pages, page_bodies) = collector.await?;

    Ok(CrawlOutcome {
        file_urls: files.into_iter().filter_map(|s| Url::parse(&s).ok()).collect(),
        page_bodies,
        pages,
    })
}
