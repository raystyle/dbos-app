//! worker-browser：DBOS 持久工作流驱动 chrome-service（bcm-fork MCP）抓页面。
//!
//! 终态架构第一块（用户裁定 2026-12-30）：DBOS 编排 → browse API → chrome
//! 渲染补位（X 等重 JS 站静态爬不动），数据出 pages Avro 流进三温度层。
//!
//! 链路：topic `browse`（任务）→ MCP streamable HTTP 调 bcm-fork
//!   → navigate + evaluate_js（页面级原子 step）→ 抽取文本落 R2 cleaned/
//!   → pages topic（Avro OCF，与 worker-downloader clean_pages 同契约）
//!
//! 幂等判例（浏览器态不可持久化）：**navigate+evaluate 合体单 step**——
//! step 是 DBOS 检查点原子单位，恢复重放 = 整页重抓（navigate 幂等，静态
//! 页安全）；拆两个 step 会让 evaluate 重放在丢失的浏览器态上执行。
//! 多动作序列（click/fill 链）是后续形态，需显式检查点设计（回放前
//! navigate 回检查点页）。
//!
//! MCP 会话生命周期：每 step 独立握手（connect→call→drop），见 mcp.rs 注释。

use dbos::DBOS;
use serde::{Deserialize, Serialize};
use worker_core::config::R2Config;
use worker_core::r2::build_store;

mod interfaces;
mod mcp;

const APP_NAME: &str = "worker-browser";
/// node 脚本超时秒（学 NU_TIMEOUT_SECS 形）
const NODE_TIMEOUT_SECS: u64 = 300;
const INPUT_TOPIC: &str = "web";
const ID_PREFIX: &str = "browse";
/// R2 清洗产物前缀（与 worker-downloader 的 cleaned/ 同根）
const R2_PREFIX: &str = "cleaned";
/// pages 流的清洗脚本名（血缘标记；本 worker 抽取即清洗，无 nu 脚本）
const SCRIPT_NAME: &str = "browse-extract";

#[derive(Debug, Clone, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "kind", content = "message", rename_all = "snake_case")]
pub enum BrowserError {
    #[error("browse: {0}")]
    Browse(String),
    #[error("upload: {0}")]
    Upload(String),
    #[error("kafka: {0}")]
    Kafka(String),
    #[error("io: {0}")]
    Io(String),
}

// ---------------------------------------------------------------------------
// 任务与产物类型
// ---------------------------------------------------------------------------

/// browse 任务（topic `browse` 的记录）
#[derive(Debug, Clone, Serialize, Deserialize)]
struct BrowseJob {
    /// 目标页 URL
    url: String,
    /// 抽取表达式（JS，IIFE 或末值表达式）；返回对象建议 {title, text}
    /// 缺省：document.title + body.innerText
    #[serde(default)]
    js: Option<String>,
    /// R2 key 前缀（cleaned/ 下）；缺省 browse/<host>
    #[serde(default)]
    key_prefix: Option<String>,
    /// bcm-fork 实例 id（多实例分流用）；缺省 default
    #[serde(default)]
    instance_id: Option<String>,
    /// node 脚本引擎门（owner 裁定 2027-01-01：Chrome 操作学 pipe——
    /// 挂载 node 的 js 操作 CDP 完成任务）：设此字段时走 node 执行器
    /// （deploy/scripts/js/ 白名单脚本，同 nu 热挂载模式），忽略
    /// bcm-fork 路径；params = {url, expression, ...} 透传脚本
    #[serde(default)]
    script: Option<String>,
    /// 脚本 params 透传（timeout_ms 等——脚本自由面）
    #[serde(default)]
    params: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BatchInput {
    jobs: Vec<BrowseJob>,
}

/// 一次浏览抽取的结果（browse step 的检查点产物）
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PageContent {
    /// 实际落点 URL（重定向后）
    final_url: String,
    title: String,
    /// 抽取文本全文
    text: String,
}

/// 交付回执（workflow 输出，兼日志面）
#[derive(Debug, Clone, Serialize, Deserialize)]
struct BatchOutput {
    receipts: Vec<Receipt>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Receipt {
    url: String,
    final_url: String,
    cleaned_key: String,
    sha256: String,
    chars: usize,
    title: String,
    workflow_id: String,
}

// ---------------------------------------------------------------------------
// workflow：browse（MCP 页面原子 step）→ publish（R2 + pages Avro 流）
// ---------------------------------------------------------------------------

async fn browse_site(input: BatchInput) -> dbos::Result<BatchOutput, BrowserError> {
    let wf_id = dbos::workflow_id().unwrap_or_default();

    // step 1: 逐页浏览抽取（页面级原子——见模块注释幂等判例）
    // node 引擎门（学 pipe）：job 带 script 字段走 js 脚本操作 CDP
    let use_node = input.jobs.iter().any(|j| j.script.is_some());
    let pages: Vec<PageContent> = if use_node {
        let jobs0 = input.jobs.clone();
        dbos::step::<Vec<PageContent>, BrowserError, _, _>("node_browse", move || {
            let jobs = jobs0.clone();
            async move { node_browse_all(jobs).await.map_err(dbos::Error::Application) }
        })
        .await?
    } else {
        let jobs0 = input.jobs.clone();
        dbos::step::<Vec<PageContent>, BrowserError, _, _>("browse", move || {
            let jobs = jobs0.clone();
            async move { browse_all(jobs).await.map_err(dbos::Error::Application) }
        })
        .await?
    };

    // step 2: 产物落位（R2 cleaned/ + pages Avro 流）
    let pages2 = pages.clone();
    let wf2 = wf_id.clone();
    let receipts: Vec<Receipt> = dbos::step::<Vec<Receipt>, BrowserError, _, _>(
        "publish",
        move || {
            let pages = pages2.clone();
            let wf = wf2.clone();
            async move { publish_pages(pages, wf).await.map_err(dbos::Error::Application) }
        },
    )
    .await?;

    Ok(BatchOutput { receipts })
}

/// node 引擎执行器（学 pipe 的 run_nu 形）：js 白名单脚本 + CDP。
/// 脚本签名（与 nu 同构契约）：`node <script.js> <job.json>`，
/// stdout = JSON {rows: [{url, title, evaluated, ...}]}。
/// CDP 目标：CDP_HTTP env（缺省 http://127.0.0.1:9222——compose 的
/// chrome 服务面）。
async fn node_browse_all(jobs: Vec<BrowseJob>) -> Result<Vec<PageContent>, BrowserError> {
    let mut out = Vec::with_capacity(jobs.len());
    for job in jobs {
        let script_name = job.script.clone().unwrap_or_default();
        // 白名单校验（同 pipe：文件名形，拒穿越）
        if script_name.is_empty()
            || script_name.contains('/')
            || script_name.contains('\\')
            || script_name.contains("..")
            || !script_name.ends_with(".js")
        {
            return Err(BrowserError::Browse(format!(
                "脚本名 {script_name:?} 不在白名单形（须为 JS_SCRIPT_DIR 下的 .js 文件名）"
            )));
        }
        let dir = std::env::var("JS_SCRIPT_DIR").unwrap_or_else(|_| "/scripts/js".into());
        let script_path = std::path::PathBuf::from(dir).join(&script_name);
        let job_id = format!("{}-node", dbos::workflow_id().unwrap_or_default());
        let tmp = std::env::temp_dir().join(&job_id);
        tokio::fs::create_dir_all(&tmp)
            .await
            .map_err(|e| BrowserError::Io(e.to_string()))?;
        let job_path = tmp.join("job.json");
        // params 构建(宏不支持 spread——Map 合并形)
        let mut params_map = serde_json::Map::new();
        params_map.insert("url".into(), serde_json::json!(job.url));
        params_map.insert("expression".into(), serde_json::json!(job.js));
        if let Some(extra) = job.params.as_ref().and_then(|v| v.as_object()) {
            for (k, v) in extra {
                params_map.insert(k.clone(), v.clone());
            }
        }
        let job_json = serde_json::json!({
            "job_id": job_id,
            "workflow_id": dbos::workflow_id().unwrap_or_default(),
            "inputs": [],
            "params": params_map,
        });
        tokio::fs::write(&job_path, serde_json::to_vec(&job_json).unwrap())
            .await
            .map_err(|e| BrowserError::Io(e.to_string()))?;

        // node 子进程（kill_on_drop + 时间闸——毒丸可杀，学 nu v1 形）
        let fut = tokio::process::Command::new("node")
            .arg(&script_path)
            .arg(&job_path)
            .env("CDP_HTTP", std::env::var("CDP_HTTP").unwrap_or_else(|_| "http://127.0.0.1:9222".into()))
            .kill_on_drop(true)
            .output();
        let outp = tokio::time::timeout(
            std::time::Duration::from_secs(NODE_TIMEOUT_SECS),
            fut,
        )
        .await
        .map_err(|_| BrowserError::Browse(format!("node 超时 {NODE_TIMEOUT_SECS}s")))?
        .map_err(|e| BrowserError::Browse(format!("spawn node: {e}")))?;
        if !outp.status.success() {
            let stderr = String::from_utf8_lossy(&outp.stderr);
            return Err(BrowserError::Browse(format!(
                "node exit {}: {}",
                outp.status,
                stderr.chars().take(500).collect::<String>()
            )));
        }
        let stdout = String::from_utf8_lossy(&outp.stdout);
        let parsed: serde_json::Value = serde_json::from_str(stdout.trim())
            .map_err(|e| BrowserError::Browse(format!("node stdout 非 JSON: {e}")))?;
        let rows = parsed["rows"].as_array().cloned().unwrap_or_default();
        for row in rows {
            out.push(PageContent {
                final_url: row["url"].as_str().unwrap_or(&job.url).to_owned(),
                title: row["title"].as_str().unwrap_or_default().to_owned(),
                text: row["evaluated"]["text"].as_str().unwrap_or_default().to_owned(),
            });
        }
    }
    Ok(out)
}

/// 逐任务：MCP 握手 → navigate → evaluate_js → PageContent。
/// 单任务失败废整批（与毒丸容忍的 downloader 不同：browse 批通常单任务，
/// 失败即该工作流终态错误，由上游重投语义决定重试）。
async fn browse_all(jobs: Vec<BrowseJob>) -> Result<Vec<PageContent>, BrowserError> {
    let mcp = mcp::BrowseMcp::from_env();
    let mut out = Vec::with_capacity(jobs.len());
    for job in jobs {
        let client = mcp.connect().await.map_err(|e| {
            BrowserError::Browse(format!("{} {}: {e}", job.url, mcp.url))
        })?;

        // navigate：重定向跟随，最终 URL 进产物（实例池满时自动清残留再重试）
        let mut nav_args = serde_json::json!({ "url": job.url });
        if let Some(id) = &job.instance_id {
            nav_args["instance_id"] = serde_json::json!(id);
        }
        let keep = job.instance_id.clone().unwrap_or_else(|| "default".into());
        let nav_text = call_with_hygiene(&mcp, &client, "navigate", nav_args, &keep)
            .await
            .map_err(|e| BrowserError::Browse(format!("{} navigate: {e}", job.url)))?;
        let final_url = serde_json::from_str::<serde_json::Value>(&nav_text)
            .ok()
            .and_then(|v| v["url"].as_str().map(str::to_owned))
            .unwrap_or_else(|| job.url.clone());

        // evaluate_js：抽取表达式（缺省 title+body 文本）
        let expression = job.js.clone().unwrap_or_else(|| DEFAULT_EXTRACT.into());
        let mut eval_args = serde_json::json!({ "expression": expression });
        if let Some(id) = &job.instance_id {
            eval_args["instance_id"] = serde_json::json!(id);
        }
        let eval_text = mcp::call_tool_text(&client, "evaluate_js", eval_args)
            .await
            .map_err(|e| BrowserError::Browse(format!("{} evaluate: {e}", job.url)))?;
        // bcm-fork 回复体：{value, type, ...}（text_content JSON 形）
        let reply: serde_json::Value = serde_json::from_str(eval_text.trim())
            .map_err(|e| BrowserError::Browse(format!("{} evaluate 回复非 JSON: {e}", job.url)))?;
        if reply.get("truncated").and_then(|t| t.as_bool()).unwrap_or(false) {
            return Err(BrowserError::Browse(format!(
                "{}: 抽取超 100k 截断——缩小抽取表达式",
                job.url
            )));
        }
        let value = &reply["value"];
        let (title, text) = extract_title_text(value)
            .ok_or_else(|| BrowserError::Browse(format!("{}: 抽取结果非 {{title,text}} 形", job.url)))?;

        tracing::info!(url = %job.url, final = %final_url, chars = text.chars().count(), "页面抽取完成");
        out.push(PageContent { final_url, title, text });
    }
    Ok(out)
}

/// 调工具；实例池满时自动清非目标实例后重试一次。
/// 实例卫生判例：bcm-fork `--max-instances` 是全局池，残留实例（此前测试/
/// 崩溃未收）会堵住 default 会话注册（Instance limit reached）——自动清
/// 非目标实例（close_instance：非 default 移除、default 停后按需重起），
/// 一批任务只清一次不反复。
async fn call_with_hygiene(
    mcp: &mcp::BrowseMcp,
    client: &rmcp::service::RunningService<rmcp::service::RoleClient, rmcp::model::ClientConfig>,
    tool: &str,
    args: serde_json::Value,
    keep: &str,
) -> Result<String, mcp::McpError> {
    match mcp::call_tool_text(client, tool, args.clone()).await {
        Ok(text) => Ok(text),
        Err(mcp::McpError::Tool { tool: t, message }) if message.contains("Instance limit reached") => {
            let list = mcp::call_tool_text(client, "list_instances", serde_json::json!({})).await?;
            let rows: Vec<serde_json::Value> = serde_json::from_str(list.trim())
                .map_err(|e| mcp::McpError::Tool {
                    tool: "list_instances".into(),
                    message: format!("回复非 JSON 数组: {e}"),
                })?;
            let stale: Vec<String> = rows
                .iter()
                .filter_map(|r| r["id"].as_str().map(str::to_owned))
                .filter(|id| id != keep)
                .collect();
            for id in &stale {
                match mcp::call_tool_text(
                    client,
                    "close_instance",
                    serde_json::json!({ "instance_id": id }),
                )
                .await
                {
                    Ok(_) => tracing::info!(instance = %id, "清理残留实例"),
                    Err(e) => tracing::warn!(instance = %id, %e, "残留实例清理失败（继续重试）"),
                }
            }
            if stale.is_empty() {
                // 池满但全是目标实例——重试也没用，报原文
                return Err(mcp::McpError::Tool { tool: t, message });
            }
            mcp::call_tool_text(client, tool, args).await
        }
        Err(e) => Err(e),
    }
}

/// 缺省抽取表达式：对象形返回（evaluate_js value = JSON.stringify 形）
const DEFAULT_EXTRACT: &str = r#"({ title: document.title, text: document.body ? document.body.innerText : "" })"#;

/// evaluate value → (title, text)。接受 {title,text} 对象或纯字符串（title 缺省空）。
fn extract_title_text(value: &serde_json::Value) -> Option<(String, String)> {
    match value {
        serde_json::Value::String(s) => Some((String::new(), s.clone())),
        serde_json::Value::Object(o) => {
            let text = o.get("text")?.as_str()?.to_owned();
            let title = o.get("title").and_then(|t| t.as_str()).unwrap_or("").to_owned();
            Some((title, text))
        }
        _ => None,
    }
}

/// 产物落位：cleaned/browse/<prefix>.txt → R2；pages 流（Avro）与
/// worker-downloader 同契约（url/raw_key/cleaned_key/sha256/title/chars/
/// sample/script/workflow_id）。
async fn publish_pages(
    pages: Vec<PageContent>,
    wf_id: String,
) -> Result<Vec<Receipt>, BrowserError> {
    use object_store::ObjectStoreExt;

    let cfg = R2Config::from_env().map_err(|e| BrowserError::Io(e.to_string()))?;
    let store = build_store(&cfg).map_err(|e| BrowserError::Upload(e.to_string()))?;
    let broker = std::env::var("KAFKA_BROKER_URL").unwrap_or_else(|_| "tcp://nisshi:9092".into());
    let topic = std::env::var("PAGES_TOPIC").unwrap_or_else(|_| "pages".into());
    let avsc = std::fs::read_to_string(
        std::env::var("PAGES_AVSC").unwrap_or_else(|_| "/schema/pages.avsc".into()),
    )
    .map_err(|e| BrowserError::Io(format!("read avsc: {e}")))?;

    let mut docs = Vec::with_capacity(pages.len());
    let mut receipts = Vec::with_capacity(pages.len());
    for p in &pages {
        // key：确定性派生（同 URL 重抓覆盖——幂等重放安全）
        let prefix = key_prefix_for(&p.final_url);
        let cleaned_key = format!("browse/{prefix}/{}.txt", slug(&p.final_url));
        let obj = object_store::path::Path::from(format!("{R2_PREFIX}/{cleaned_key}").as_str());
        store
            .put(&obj, p.text.clone().into())
            .await
            .map_err(|e| BrowserError::Upload(format!("{cleaned_key}: {e}")))?;
        use sha2::Digest;
        let sha256 = hex(&sha2::Sha256::digest(p.text.as_bytes()));
        let sample: String = p.text.chars().take(2000).collect();
        docs.push((
            Some(cleaned_key.clone()),
            serde_json::json!({
                "url": p.final_url, "raw_key": cleaned_key.trim_end_matches(".txt"),
                "cleaned_key": cleaned_key, "sha256": sha256, "title": p.title,
                "chars": p.text.chars().count() as i64, "sample": sample,
                "script": SCRIPT_NAME, "workflow_id": wf_id,
            }),
        ));
        receipts.push(Receipt {
            url: p.final_url.clone(),
            final_url: p.final_url.clone(),
            cleaned_key,
            sha256,
            chars: p.text.chars().count(),
            title: p.title.clone(),
            workflow_id: wf_id.clone(),
        });
    }
    // v2 收网：pages 流 → bronze Delta（pages 表；结构化列——
    // 检索走 quickwit silver 同步面/表读走 sysdb）
    let _ = (broker, topic, avsc);
    if !docs.is_empty() {
        let cfg = worker_core::config::R2Config::from_env()
            .map_err(|e| BrowserError::Upload(e.to_string()))?;
        let wf_id = dbos::workflow_id().unwrap_or_default();
        let rows: Vec<serde_json::Value> = docs
            .into_iter()
            .map(|(k, mut d)| {
                if let Some(o) = d.as_object_mut() {
                    o.insert("_batch_id".into(), serde_json::json!(wf_id));
                    o.insert("_workflow_id".into(), serde_json::json!(wf_id));
                    o.insert("_source".into(), serde_json::json!("browse"));
                    let _ = k;
                }
                d
            })
            .collect();
        worker_core::lake::commit_layer(
            "bronze", &cfg, "pages", &wf_id, &wf_id, "browse", "browse-site", &rows, true,
        )
        .await
        .map_err(|e| BrowserError::Io(format!("bronze commit: {e}")))?;
    }
    Ok(receipts)
}

/// URL → R2 key 前缀（域名段，与 downloader seed_prefix 同形）
fn key_prefix_for(url: &str) -> String {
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

/// URL → slug 文件名（路径+查询压平，防撞防越界）
fn slug(url: &str) -> String {
    let path = url::Url::parse(url)
        .ok()
        .map(|u| u.path().to_owned())
        .unwrap_or_default();
    let mut name = path.trim_matches('/').replace('/', "-");
    if name.is_empty() {
        name = "index".into();
    }
    if name.len() > 160 {
        name.truncate(160);
    }
    name.chars()
        .map(|c| if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') { c } else { '_' })
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

// ---------------------------------------------------------------------------
// parse + main
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {    worker_core::app::init_logging("worker-browser");

    let config = worker_core::app::worker_config(APP_NAME);
    let dbos = DBOS::new(config);
    let _workflow = dbos.register_workflow("browse_site", browse_site)?;

    // v2 收网（bus-retire 第二刀）：queue 边唯一形态。
    // 四接口面（owner 定形：MCP=agent / CLI=node js CDP / API=control / UI=人看）
    // 挂在 admin 路由旁（extra router）
    let extra = interfaces::router();
    worker_core::app::run_queue_edge_with_router(
        APP_NAME,
        std::env::var("WORKER_ADMIN_PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(3005),
        dbos,
        "browser",
        2,
        extra,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_prefix_takes_registrable_domain() {
        assert_eq!(key_prefix_for("https://nginx.org/en/docs/"), "nginx.org");
        assert_eq!(key_prefix_for("https://a.b.example.com/x"), "example.com");
        assert_eq!(key_prefix_for("not a url"), "site");
    }

    #[test]
    fn slug_flattens_path() {
        assert_eq!(slug("https://x.cn/en/docs/index.html"), "en-docs-index.html");
        assert_eq!(slug("https://x.cn/"), "index");
        // 非 ASCII 经 url crate 百分号编码后压平（确定性派生即可）
        assert_eq!(slug("https://x.cn/中文/页面"), "_E4_B8_AD_E6_96_87-_E9_A1_B5_E9_9D_A2");
        let long = "a".repeat(300);
        assert_eq!(slug(&format!("https://x.cn/{long}")).len(), 160);
    }

    #[test]
    fn extract_accepts_object_and_string() {
        let v: serde_json::Value =
            serde_json::from_str(r#"{"title":"T","text":"正文"}"#).unwrap();
        assert_eq!(extract_title_text(&v), Some(("T".into(), "正文".into())));
        let v: serde_json::Value = serde_json::from_str(r#""纯文本""#).unwrap();
        assert_eq!(extract_title_text(&v), Some((String::new(), "纯文本".into())));
        let v: serde_json::Value = serde_json::from_str("42").unwrap();
        assert_eq!(extract_title_text(&v), None);
    }

    #[test]
    fn default_extract_is_object_form() {
        // bcm-fork evaluate_js：对象 value = JSON.stringify 形，{title,text} 可往返
        let v: serde_json::Value =
            serde_json::from_str(r#"{"value":{"title":"t","text":"x"},"type":"object"}"#)
                .unwrap();
        assert_eq!(
            extract_title_text(&v["value"]),
            Some(("t".into(), "x".into()))
        );
    }
}

