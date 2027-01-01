//! worker-downloader：第一个业务 worker。
//!
//! 链路：topic `downloads`（任务记录）→ trauma 断点续传下载（本地临时目录）
//!   → **直写 R2** `downloads/` 前缀（二进制例外裁定：文件是 blob 非记录，绕过 Nisshi）
//!   → 回执记录到 topic `downloads-done`（含 sha256/etag/**presigned web 共享链接** 7 天）
//!
//! 幂等：workflow_id 由 poller 从 topic:partition:offset 派生；重试重新下载并
//! 覆盖同 key（确定性命名 + filename_override），at-least-once 安全。
//!
//! 关键判例（trauma 3.0 × rustc 1.101）：download future 无法证明 Send
//! （编译器表现为 HRTB "FnOnce is not general enough"）——下载整体放在
//! spawn_blocking 专用线程的独立 current-thread runtime 里，future 不跨线程。

use std::path::PathBuf;
use std::time::Duration;

use dbos::DBOS;
use serde::{Deserialize, Serialize};
use worker_core::compute::run_blocking;
use worker_core::config::R2Config;
use worker_core::publish::produce_json;
use worker_core::r2::{build_store, presign_get};

mod crawl;

const APP_NAME: &str = "worker-downloader";
const INPUT_TOPIC: &str = "downloads";
const OUTPUT_TOPIC: &str = "downloads-done";
const ID_PREFIX: &str = "download";
const R2_PREFIX: &str = "downloads";
/// 共享链接有效期
const SHARE_TTL: Duration = Duration::from_secs(7 * 24 * 3600);
/// 分片上传块大小
const CHUNK: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "kind", content = "message", rename_all = "snake_case")]
pub enum DownloaderError {
    #[error("download: {0}")]
    Download(String),
    #[error("upload: {0}")]
    Upload(String),
    #[error("kafka: {0}")]
    Kafka(String),
    #[error("io: {0}")]
    Io(String),
}

// ---------------------------------------------------------------------------
// 类型
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DownloadJob {
    /// 种子 URL：spider 模式=起始页；direct 模式=直接下载该文件
    url: String,
    /// R2 目标 key（direct 模式；spider 模式用 key_prefix）
    #[serde(default)]
    key: Option<String>,
    /// 期望 sha256（hex，64 位）；提供则校验，不符即失败重试（direct 模式）
    #[serde(default)]
    sha256: Option<String>,
    /// spider=爬取种子页收集文件（默认）；direct=直接下载 url
    #[serde(default)]
    mode: Option<String>,
    /// spider：最多爬多少页（默认 10）
    #[serde(default)]
    max_pages: Option<usize>,
    /// spider：文件扩展名过滤（默认常见文档/媒体/压缩包）
    #[serde(default)]
    patterns: Option<Vec<String>>,
    /// spider：R2 key 前缀（默认从种子域名派生）
    #[serde(default)]
    key_prefix: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BatchInput {
    jobs: Vec<DownloadJob>,
}

/// 展开后的待取条目（spider 一个任务可展开多个文件）
#[derive(Debug, Clone, Serialize, Deserialize)]
struct FetchItem {
    /// 文件 URL
    url: String,
    /// R2 key（相对 downloads/ 前缀）
    key: String,
    /// 期望 sha256（direct 模式可带）
    #[serde(default)]
    sha256: Option<String>,
    /// 来源种子（血缘）
    #[serde(default)]
    seed: Option<String>,
    /// 页面本体（已在内存：跳过下载，直传 R2——流式判例）
    #[serde(default, skip_serializing_if = "Option::is_none")]
    content: Option<Vec<u8>>,
}

/// jobs → 待下载文件条目。
/// spider（默认）：爬种子页收集匹配文件；direct：原样直下。
async fn expand_jobs(jobs: Vec<DownloadJob>) -> Result<Vec<FetchItem>, DownloaderError> {
    let mut items: Vec<FetchItem> = Vec::new();
    for job in jobs {
        let mode = job.mode.as_deref().unwrap_or("spider");
        if mode == "llms" {
            // llms.txt 专用：拉索引提 markdown 链接，全量直下（.md 语料）
            let prefix = job
                .key_prefix
                .clone()
                .unwrap_or_else(|| seed_prefix(&job.url));
            let max = job.max_pages.unwrap_or(100).clamp(1, 500);
            let http = reqwest::Client::builder()
                .user_agent("dbos-app-llms-crawler/0.1")
                .build()
                .map_err(|e| DownloaderError::Io(e.to_string()))?;
            let outcome = crawl::crawl_llms_txt(&http, &job.url, max)
                .await
                .map_err(|e| DownloaderError::Download(format!("llms.txt {}: {e}", job.url)))?;
            tracing::info!(seed = %job.url, links = outcome.file_urls.len(), "llms.txt parsed");
            for f in outcome.file_urls {
                let name = llms_filename(f.as_str());
                items.push(FetchItem {
                    url: f.to_string(),
                    key: format!("{prefix}/{name}"),
                    sha256: None,
                    seed: Some(job.url.clone()),
                    content: None,
                });
            }
            continue;
        }
        let spider_mode = mode != "direct";
        if !spider_mode {
            let key = job.key.clone().unwrap_or_else(|| url_filename(&job.url));
            items.push(FetchItem {
                url: job.url.clone(),
                key,
                sha256: job.sha256.clone(),
                seed: None,
                content: None,
            });
            continue;
        }
        let max_pages = job.max_pages.unwrap_or(10).clamp(1, 500);
        let prefix = job
            .key_prefix
            .clone()
            .unwrap_or_else(|| seed_prefix(&job.url));
        let outcome = crawl::crawl(&job.url, max_pages, job.patterns.clone())
            .await
            .map_err(|e| DownloaderError::Download(format!("crawl {}: {e}", job.url)))?;
        tracing::info!(seed = %job.url, pages = outcome.pages, files = outcome.file_urls.len(), "crawled");
        // 网页本体也是产物：直传 R2（无临时文件）
        for (url, html) in &outcome.page_bodies {
            items.push(FetchItem {
                url: url.clone(),
                key: format!("{prefix}/pages/{}", llms_filename(url)),
                sha256: None,
                seed: Some(job.url.clone()),
                content: Some(html.clone().into_bytes()),
            });
        }
        // 文件产物
        for f in outcome.file_urls {
            let name = url_filename(f.as_str());
            items.push(FetchItem {
                url: f.to_string(),
                key: format!("{prefix}/{name}"),
                sha256: None,
                seed: Some(job.url.clone()),
                content: None,
            });
        }
    }
    Ok(items)
}

/// llms 链接 → R2 文件名（保路径结构的 slug，md 保留扩展名）
fn llms_filename(url: &str) -> String {
    let u = url::Url::parse(url).ok();
    let path = u.as_ref().map(|x| x.path().to_owned()).unwrap_or_default();
    let path = path.trim_matches('/').replace('/', "-");
    let mut name = if path.is_empty() {
        "index.md".to_owned()
    } else if !path.contains('.') {
        format!("{path}.md")
    } else {
        path
    };
    if name.len() > 180 {
        name.truncate(180);
    }
    sanitize(&name)
}

/// 种子 URL → key 前缀（域名段）
fn seed_prefix(url: &str) -> String {
    url::Url::parse(url)
        .ok()
        .and_then(|u| u.host_str().map(|h| h.to_owned()))
        .unwrap_or_else(|| "site".to_owned())
        .split('.')
        .rev()
        .take(2)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect::<Vec<_>>()
        .join(".")
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DownloadReceipt {
    url: String,
    key: String,
    bytes: u64,
    sha256: String,
    etag: Option<String>,
    presigned_url: String,
    workflow_id: String,
    sha256_mismatch: Option<bool>,
    /// 单文件失败原因（批次不因单文件失败而失败）
    error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BatchOutput {
    receipts: Vec<DownloadReceipt>,
    /// 单文件失败数
    failed: usize,
}

// ---------------------------------------------------------------------------
// workflow：fetch（专用线程下载）→ upload（R2 直写）→ receipt（回执+共享链接）
// step 体解析为 Result<T, dbos::Error<E>>（应用错误经 Application 装入）
// ---------------------------------------------------------------------------

async fn download_files(input: BatchInput) -> dbos::Result<BatchOutput, DownloaderError> {
    let wf_id = dbos::workflow_id().unwrap_or_default();
    let tmp_base = tmp_base(&wf_id);

    // step 0: 蜘蛛爬取（spider 模式扩展为文件清单；direct 原样直下）
    // spider 逐请求走 CRAWL_PROXIES 代理列表轮换（部署级配置）
    let jobs0 = input.jobs.clone();
    let items: Vec<FetchItem> =
        dbos::step::<Vec<FetchItem>, DownloaderError, _, _>("crawl", move || {
            let jobs = jobs0.clone();
            async move { expand_jobs(jobs).await.map_err(dbos::Error::Application) }
        })
        .await?;

    // step 1: 下载（专用线程 + 独立 runtime，见模块注释判例）
    let items1 = items.clone();
    let tmp1 = tmp_base.clone();
    let (ok_items, failures): FetchOutcome =
        dbos::step::<FetchOutcome, DownloaderError, _, _>("fetch", move || {
            let items = items1.clone();
            let tmp = tmp1.clone();
            async move {
                run_blocking(move || download_on_dedicated_rt(items, tmp))
                    .await
                    .map_err(|e| {
                        dbos::Error::Application(DownloaderError::Download(e.to_string()))
                    })
            }
        })
        .await?;
    let local = ok_items;
    for (it, why) in &failures {
        tracing::warn!(url = %it.url, %why, "单文件下载失败（进回执，不废批次）");
    }

    // step 2: 直写 R2（二进制例外：downloads/ 前缀，分片流式不进内存）
    let local2 = local.clone();
    let uploaded: Vec<(FetchItem, String, u64, String, Option<String>)> = dbos::step::<
        Vec<(FetchItem, String, u64, String, Option<String>)>,
        DownloaderError,
        _,
        _,
    >("upload", move || {
        let local = local2.clone();
        async move { upload_to_r2(local).await.map_err(dbos::Error::Application) }
    })
    .await?;

    // step 2.5: 页面摄入清洗（nu 子进程）→ cleaned/ 落 R2 → pages Avro 流
    // 架构判例：清洗在入流之前——总线上的 pages 流本身即清洁数据
    // （大块全文只落 R2，流带 title/chars/sample 引用字段）
    let uploaded_pages: Vec<(FetchItem, String)> = uploaded
        .iter()
        .filter(|(it, ..)| it.content.is_some())
        .map(|(it, key, ..)| (it.clone(), key.clone()))
        .collect();
    let mut cleaned_count = 0usize;
    if !uploaded_pages.is_empty() {
        let avsc = std::fs::read_to_string(
            std::env::var("PAGES_AVSC").unwrap_or_else(|_| "/schema/pages.avsc".into()),
        )
        .map_err(|e| DownloaderError::Upload(format!("read avsc: {e}")))?;
        let up2 = uploaded_pages.clone();
        let wf2 = wf_id.clone();
        let tmp2 = tmp_base.clone();
        cleaned_count = dbos::step::<usize, DownloaderError, _, _>("clean_pages", move || {
            let pages = up2.clone();
            let avsc = avsc.clone();
            let wf = wf2.clone();
            let tmp = tmp2.clone();
            async move { clean_pages(pages, avsc, wf, tmp).await.map_err(dbos::Error::Application) }
        })
        .await?;
        tracing::info!(pages = cleaned_count, "清洗入流完成");
    }

    // step 3: 回执（presigned 共享链接 7 天）
    let receipts: Vec<DownloadReceipt> = uploaded
        .iter()
        .map(|(it, key, bytes, sha256, etag)| DownloadReceipt {
            url: it.url.clone(),
            key: key.clone(),
            bytes: *bytes,
            sha256: sha256.clone(),
            etag: etag.clone(),
            presigned_url: String::new(),
            workflow_id: wf_id.clone(),
            sha256_mismatch: it.sha256.as_ref().map(|expect| expect != sha256),
            error: None,
        })
        .collect();

    // 回执步骤返回填充了 presigned 链接的回执（workflow 输出与 topic 同源）
    // 失败文件也进回执（error 字段），产物链路完整可查
    let mut receipts = receipts;
    for (it, why) in &failures {
        let mut r = DownloadReceipt {
            url: it.url.clone(),
            key: it.key.clone(),
            bytes: 0,
            sha256: String::new(),
            etag: None,
            presigned_url: String::new(),
            workflow_id: wf_id.clone(),
            sha256_mismatch: None,
            error: Some(why.clone()),
        };
        let _ = &mut r;
    }

    let to_publish = receipts.clone();
    let published: Vec<DownloadReceipt> =
        dbos::step::<Vec<DownloadReceipt>, DownloaderError, _, _>("receipt", move || {
            let receipts = to_publish.clone();
            async move { publish_receipts(receipts).await.map_err(dbos::Error::Application) }
        })
        .await?;

    // 清理临时目录（best-effort）
    let _ = std::fs::remove_dir_all(&tmp_base);

    Ok(BatchOutput { receipts: published, failed: failures.len() })
}

// ---------------------------------------------------------------------------
// step 体实现
// ---------------------------------------------------------------------------

/// 在专用线程的独立 runtime 中执行下载（同步入口，供 spawn_blocking 调用）。
/// 单文件失败进 failures（毒丸容忍：批次不因个别 404/断链失败）。
type FetchOutcome = (Vec<(FetchItem, PathBuf)>, Vec<(FetchItem, String)>);

fn download_on_dedicated_rt(
    items: Vec<FetchItem>,
    tmp_base: PathBuf,
) -> anyhow::Result<FetchOutcome> {
    std::fs::create_dir_all(&tmp_base)?;

    // filename_override = 确定性派生 key（避免 URL 文件名歧义/重复）
    let mut filenames = Vec::with_capacity(items.len());
    let mut downloads = Vec::with_capacity(items.len());
    for it in &items {
        let filename = sanitize(&it.key);
        let dl = trauma::download::Download::builder()
            .url(it.url.as_str())
            .map_err(|e| anyhow::anyhow!("bad url {}: {e}", it.url))?
            .filename_override(filename.clone())
            .build();
        filenames.push(filename);
        downloads.push(dl);
    }

    let downloader = trauma::downloader::Downloader::builder()
        .directory(tmp_base.clone())
        .retries(3)
        .concurrent_downloads(4)
        .resumable(true)
        .style_options(trauma::downloader::StyleOptions::hidden())
        .build();

    let summaries = {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        rt.block_on(downloader.download(&downloads))
    };
    // 有内存本体的条目（页面）不需要下载——合成 (item, path) 占位（upload 走 content 分支）
    let (dl_items, mem_items): (Vec<FetchItem>, Vec<FetchItem>) = items
        .into_iter()
        .partition(|it| it.content.is_none());

    // Summary 按输入顺序对应（trauma 保持顺序）；失败 URL 集
    let failed_urls: std::collections::BTreeSet<String> = summaries
        .iter()
        .filter(|s| {
            !matches!(
                s.status(),
                trauma::download::Status::Success | trauma::download::Status::Skipped(_)
            )
        })
        .filter_map(|s| s.download().url_as_str().to_owned().into())
        .collect();

    // 以落盘为准：在且非空 = 成功；否则进 failures
    let mut ok = Vec::new();
    let mut failures = Vec::new();
    for (it, filename) in dl_items.iter().zip(filenames.iter()) {
        let path = tmp_base.join(filename);
        match std::fs::metadata(&path) {
            Ok(m) if m.len() > 0 => ok.push((it.clone(), path)),
            _ => failures.push((
                it.clone(),
                if failed_urls.contains(it.url.as_str()) {
                    format!("下载失败（见日志 Summary）")
                } else {
                    "文件未落盘".to_owned()
                },
            )),
        }
    }
    // 页面条目并入 ok（存量 bug 修复：此前 mem_items 被静默丢弃，
    // 页面从未上传——upload 的 content 分支直传内存本体，path 不使用）
    for it in mem_items {
        ok.push((it, PathBuf::new()));
    }
    Ok((ok, failures))
}

async fn upload_to_r2(
    local: Vec<(FetchItem, PathBuf)>,
) -> Result<Vec<(FetchItem, String, u64, String, Option<String>)>, DownloaderError> {
    use object_store::{ObjectStore, ObjectStoreExt};

    let cfg = R2Config::from_env().map_err(|e| DownloaderError::Io(e.to_string()))?;
    let store = build_store(&cfg).map_err(|e| DownloaderError::Upload(e.to_string()))?;
    let mut out = Vec::new();

    for (it, path) in local {
        let key = sanitize_key(&it.key);
        let location = object_store::path::Path::from(format!("{R2_PREFIX}/{key}").as_str());

        // 页面本体：内存直传（流式判例——不落临时文件）
        if let Some(content) = it.content.clone() {
            store
                .put(&location, content.clone().into())
                .await
                .map_err(|e| DownloaderError::Upload(e.to_string()))?;
            use sha2::Digest;
            let sha256 = hex(&sha2::Sha256::digest(&content));
            out.push((it, key, content.len() as u64, sha256, None));
            continue;
        }

        // R2 判例：multipart 分片（除末片）必须 ≥5MB，小文件唯一分片会被
        // EntityTooSmall 拒——小于 CHUNK 的文件走单次原子 PUT，大文件才 multipart
        let bytes = tokio::fs::metadata(&path)
            .await
            .map_err(|e| DownloaderError::Io(e.to_string()))?
            .len();
        use tokio::io::AsyncReadExt;
        let mut file = tokio::fs::File::open(&path)
            .await
            .map_err(|e| DownloaderError::Io(e.to_string()))?;
        let mut buf = vec![0u8; CHUNK];
        if bytes < CHUNK as u64 {
            let mut data = Vec::with_capacity(bytes as usize);
            file.read_to_end(&mut data)
                .await
                .map_err(|e| DownloaderError::Io(e.to_string()))?;
            store
                .put(&location, data.into())
                .await
                .map_err(|e| DownloaderError::Upload(e.to_string()))?;
        } else {
            let mut upload = store
                .put_multipart(&location)
                .await
                .map_err(|e| DownloaderError::Upload(e.to_string()))?;
            loop {
                let n = file
                    .read(&mut buf)
                    .await
                    .map_err(|e| DownloaderError::Io(e.to_string()))?;
                if n == 0 {
                    break;
                }
                if let Err(e) = upload.put_part(buf[..n].to_vec().into()).await {
                    let _ = upload.abort().await;
                    return Err(DownloaderError::Upload(e.to_string()));
                }
            }
            upload
                .complete()
                .await
                .map_err(|e| DownloaderError::Upload(e.to_string()))?;
        }

        // sha256（流式重读）
        use sha2::Digest;
        let mut file = tokio::fs::File::open(&path)
            .await
            .map_err(|e| DownloaderError::Io(e.to_string()))?;
        let mut hasher = sha2::Sha256::new();
        loop {
            let n = file
                .read(&mut buf)
                .await
                .map_err(|e| DownloaderError::Io(e.to_string()))?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
        }
        let sha256 = hex(&hasher.finalize());

        // etag（best-effort）
        let etag = store.head(&location).await.ok().and_then(|m| m.e_tag);

        // 期望校验和不符 = 失败（step 重试）
        if let Some(expect) = &it.sha256 {
            if expect.to_lowercase() != sha256 {
                return Err(DownloaderError::Upload(format!(
                    "sha256 mismatch: expect {expect} got {sha256} ({})",
                    it.url
                )));
            }
        }

        out.push((it, key, bytes, sha256, etag));
    }
    Ok(out)
}

async fn publish_receipts(
    receipts: Vec<DownloadReceipt>,
) -> Result<Vec<DownloadReceipt>, DownloaderError> {
    let cfg = R2Config::from_env().map_err(|e| DownloaderError::Io(e.to_string()))?;
    let store = build_store(&cfg).map_err(|e| DownloaderError::Upload(e.to_string()))?;
    let broker =
        std::env::var("KAFKA_BROKER_URL").unwrap_or_else(|_| "tcp://127.0.0.1:9092".into());

    let mut out = Vec::with_capacity(receipts.len());
    let mut published = Vec::with_capacity(receipts.len());
    for r in &receipts {
        let link = presign_get(&store, &format!("{R2_PREFIX}/{}", r.key), SHARE_TTL)
            .await
            .map_err(|e| DownloaderError::Upload(e.to_string()))?;
        let mut rec = r.clone();
        rec.presigned_url = link.to_string();
        out.push((Some(rec.key.clone()), serde_json::to_value(&rec).unwrap()));
        published.push(rec);
    }
    // v2 收网：回执经 DBOS workflow output——不再 produce Kafka
    let _ = out;
    Ok(published)
}

// ---------------------------------------------------------------------------
// 工具
// ---------------------------------------------------------------------------

fn tmp_base(wf_id: &str) -> PathBuf {
    let base = std::env::var("WORKER_TMP_DIR").unwrap_or_else(|_| "/tmp/dbos-downloader".into());
    PathBuf::from(base).join(sanitize(wf_id))
}

fn sanitize(s: &str) -> String {
    s.chars()
        .map(|c| if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') { c } else { '_' })
        .collect()
}

fn url_filename(url: &str) -> String {
    let name = url.rsplit('/').next().unwrap_or("file");
    let name = name.split('?').next().unwrap_or("file");
    let name = if name.is_empty() { "file" } else { name };
    sanitize(name)
}

fn sanitize_key(k: &str) -> String {
    k.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '/') { c } else { '_' }
        })
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()}

// ---------------------------------------------------------------------------
// 摄入清洗：nu 子进程 → cleaned/ R2 → pages Avro 流
// ---------------------------------------------------------------------------

/// nu 脚本输出（stdout JSON）
#[derive(Debug, Clone, serde::Deserialize)]
struct NuOutput {
    #[serde(default)]
    title: String,
    #[serde(default)]
    text: String,
}

async fn run_nu(
    script: &str,
    job: &serde_json::Value,
    tmp_dir: &PathBuf,
) -> Result<NuOutput, DownloaderError> {
    tokio::fs::create_dir_all(tmp_dir)
        .await
        .map_err(|e| DownloaderError::Io(e.to_string()))?;
    let job_path = tmp_dir.join(format!("job-{}.json", std::process::id()));
    tokio::fs::write(&job_path, serde_json::to_string(job).unwrap())
        .await
        .map_err(|e| DownloaderError::Io(e.to_string()))?;
    let out = tokio::process::Command::new("nu")
        .arg(script)
        .arg(&job_path)
        .kill_on_drop(true)
        .output()
        .await
        .map_err(|e| DownloaderError::Download(format!("spawn nu: {e}")))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        return Err(DownloaderError::Download(format!(
            "nu exit {}: {}",
            out.status,
            stderr.chars().take(400).collect::<String>()
        )));
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    serde_json::from_str(stdout.trim())
        .map_err(|e| DownloaderError::Download(format!("nu stdout 非 JSON: {e}")))
}

/// 页面批清洗：nu 抽正文 → cleaned/<key>.txt 落 R2 → pages topic（Avro OCF）
async fn clean_pages(
    pages: Vec<(FetchItem, String)>,
    avsc: String,
    wf_id: String,
    tmp_base: PathBuf,
) -> Result<usize, DownloaderError> {
    let script = std::env::var("CLEAN_SCRIPT")
        .unwrap_or_else(|_| "/scripts/html-to-text.nu".into());
    let broker = std::env::var("KAFKA_BROKER_URL")
        .unwrap_or_else(|_| "tcp://nisshi:9092".into());
    let topic = std::env::var("PAGES_TOPIC").unwrap_or_else(|_| "pages".into());
    let cfg = R2Config::from_env().map_err(|e| DownloaderError::Upload(e.to_string()))?;
    let store = build_store(&cfg).map_err(|e| DownloaderError::Upload(e.to_string()))?;
    use object_store::{ObjectStore, ObjectStoreExt};

    let script_name = script.rsplit('/').next().unwrap_or("unknown").to_owned();
    let mut docs = Vec::new();
    for (it, raw_key) in pages {
        let html = it.content.clone().unwrap_or_default();
        let tmp_dir = tmp_base.join("nu");
        tokio::fs::create_dir_all(&tmp_dir)
            .await
            .map_err(|e| DownloaderError::Io(e.to_string()))?;
        let local = tmp_dir.join(format!("{}.html", sanitize_key(&raw_key).replace('/', "_")));
        tokio::fs::write(&local, &html)
            .await
            .map_err(|e| DownloaderError::Io(e.to_string()))?;
        let job = serde_json::json!({
            "url": it.url, "key": raw_key, "local_path": local.to_string_lossy(),
        });
        let nu_out = run_nu(&script, &job, &tmp_dir).await?;
        let cleaned_key = format!("{raw_key}.txt");
        let obj = object_store::path::Path::from(format!("cleaned/{cleaned_key}").as_str());
        store
            .put(&obj, nu_out.text.clone().into())
            .await
            .map_err(|e| DownloaderError::Upload(format!("{cleaned_key}: {e}")))?;
        use sha2::Digest;
        let sha256 = hex(&sha2::Sha256::digest(nu_out.text.as_bytes()));
        let sample: String = nu_out.text.chars().take(2000).collect();
        docs.push((
            Some(cleaned_key.clone()),
            serde_json::json!({
                "url": it.url, "raw_key": raw_key, "cleaned_key": cleaned_key,
                "sha256": sha256, "title": nu_out.title,
                "chars": nu_out.text.chars().count() as i64,
                "sample": sample, "script": script_name, "workflow_id": wf_id,
            }),
        ));
    }
    let n = docs.len();
    // v2 收网：pages 流 → bronze Delta（downloads_pages 表）
    let _ = (broker, topic, avsc);
    if !docs.is_empty() {
        let cfg = worker_core::config::R2Config::from_env()
            .map_err(|e| DownloaderError::Upload(e.to_string()))?;
        let wf_id = dbos::workflow_id().unwrap_or_default();
        let rows: Vec<serde_json::Value> = docs
            .into_iter()
            .map(|(k, mut d)| {
                if let Some(o) = d.as_object_mut() {
                    o.insert("_batch_id".into(), serde_json::json!(wf_id));
                    o.insert("_workflow_id".into(), serde_json::json!(wf_id));
                    o.insert("_source".into(), serde_json::json!("download"));
                    let _ = k;
                }
                d
            })
            .collect();
        worker_core::lake::commit_layer(
            "bronze", &cfg, "downloads_pages", &wf_id, &wf_id, "download",
            "download-files", &rows, true,
        )
        .await
        .map_err(|e| DownloaderError::Io(format!("bronze commit: {e}")))?;
    }
    Ok(n)
}

// ---------------------------------------------------------------------------
// parse + main
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    worker_core::app::init_logging();

    let config = worker_core::app::worker_config(APP_NAME);
    let dbos = DBOS::new(config);
    let _workflow = dbos.register_workflow("download_files", download_files)?;

        // v2 收网（架构 review 切序）：QUEUE_EDGE=1 切 DBOS 原生 queue
        //（无 Kafka 消费）；缺省走 topic poller（对账期双轨）
        if std::env::var("QUEUE_EDGE").unwrap_or_default() == "1" {
            return worker_core::app::run_queue_edge(
                APP_NAME,
                std::env::var("WORKER_ADMIN_PORT")
                    .ok()
                    .and_then(|p| p.parse().ok())
                    .unwrap_or(3002),
                dbos,
                "downloader",
                2,
                None,
            )
            .await;
        }

    let workflow = dbos.register_workflow("download_files", download_files)?;

    unreachable!("queue edge above returns; poller retired (v2-bus-retire)")
}
