//! MCP 工具入参结构（从 mcp.rs 拆出——工具 impl 留原处，参数面独立成模块）。

use rmcp::schemars;
use serde::Deserialize;

#[derive(Deserialize, schemars::JsonSchema)]
pub struct ListWorkflowsReq {
    /// 过滤应用名（如 worker-downloader；缺省=全部应用）
    #[serde(default)]
    pub app: Option<String>,
    /// 过滤状态：SUCCESS / ERROR / PENDING / ENQUEUED
    #[serde(default)]
    pub status: Option<String>,
    /// workflow_id 前缀
    #[serde(default)]
    pub prefix: Option<String>,
    /// 返回上限（默认 20）
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct CancelReq {
    pub workflow_id: String,
    /// 连同子工作流一并取消（默认 false）
    #[serde(default)]
    pub include_children: bool,
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct PresignReq {
    /// R2 对象键，如 downloads/nginx-prod/nginx-1.0.15.zip
    pub key: String,
    /// 有效期秒数（默认 3600）
    #[serde(default)]
    pub ttl_secs: Option<u64>,
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct RecoverReq {
    /// worker 应用名（如 worker-downloader）
    pub app: String,
    /// 已停止执行器的 ID 列表
    pub executor_ids: Vec<String>,
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct GetReq {
    pub workflow_id: String,
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct SubmitSpiderReq {
    /// 起始 URL（spider=种子页；llms=llms.txt 索引地址；direct=直接下载的文件 URL）
    pub url: String,
    /// 爬取模式：spider=页面爬取收集文件（默认）；llms=分析 llms.txt markdown 抽取链接批量采集（LLM 语料专用）；direct=直下该文件
    #[serde(default)]
    pub mode: Option<String>,
    /// 文件扩展名过滤（小写不带点，如 ["pdf","zip"]；spider 模式用；缺省=常见文档/媒体/压缩包）
    #[serde(default)]
    pub patterns: Option<Vec<String>>,
    /// 最多爬多少页 / llms 模式=最多采集多少链接（默认 10，上限 500）
    #[serde(default)]
    pub max_pages: Option<usize>,
    /// R2 key 前缀（产物命名空间；默认从种子域名派生）
    #[serde(default)]
    pub key_prefix: Option<String>,
    /// direct 模式：R2 目标 key（相对 downloads/ 前缀）
    #[serde(default)]
    pub key: Option<String>,
    /// direct 模式：期望 sha256（hex）；不符则失败重试
    #[serde(default)]
    pub sha256: Option<String>,
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct SubmitBrowseReq {
    /// 目标页 URL（chrome 渲染后抽取）
    pub url: String,
    /// 抽取 JS 表达式（IIFE 或末值；返回对象建议 {title, text}；缺省=标题+正文文本）
    #[serde(default)]
    pub js: Option<String>,
    /// 产物 key 前缀（cleaned/browse/ 下；默认从 URL 域名派生）
    #[serde(default)]
    pub key_prefix: Option<String>,
    /// chrome-service 浏览器实例 id（多实例分流；缺省 default）
    #[serde(default)]
    pub instance_id: Option<String>,
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct ListArtifactsReq {
    /// R2 前缀（默认 downloads/ 全部产物）
    #[serde(default)]
    pub prefix: Option<String>,
    /// 返回上限（默认 50）
    #[serde(default)]
    pub limit: Option<usize>,
}
