//! control 状态：DBOS Client（nameless=全量读）+ 鉴权 + worker 注册表。

use dbos::{Client, ClientConfig, ClientConnection, ClientDatabase};
use serde::{Deserialize, Serialize};

/// worker 注册表（恢复代理的调用目标；worker 服务发现后续可自动化）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerEntry {
    /// worker 的 DBOS 应用名（workflow 的 application_name 过滤用）
    pub app: String,
    /// admin 路由地址（compose 网络内）
    pub admin_url: String,
}

pub struct AppState {
    /// nameless Client：读全应用工作流（运营者视图）
    pub client: Client,
    /// Kafka broker（submit_spider_job 投递用）
    pub kafka_broker: String,
    /// Bearer 鉴权；None = dev 无鉴权
    pub token: Option<String>,
    /// IP ACL（生产必设：只允许我们的出口）；None = dev 不限
    pub allowed_ips: Option<Vec<String>>,
    /// 已注册 worker（恢复代理）
    pub workers: Vec<WorkerEntry>,
    /// HTTP 客户端（admin 代理 + 未来扩展）
    pub http: reqwest::Client,
}

impl AppState {
    pub async fn connect() -> anyhow::Result<Self> {
        // DBOS_SYSTEM_DATABASE_URL 由 from_env 读取
        let mut config: ClientConfig =
            ClientConfig {
                app_name: None, // nameless：全应用只读视图
                connection: ClientConnection::Database(ClientDatabase::new(std::env::var(
                    "DBOS_SYSTEM_DATABASE_URL",
                )
                .map_err(|_| anyhow::anyhow!("缺少 DBOS_SYSTEM_DATABASE_URL"))?)),
                ..ClientConfig::from_env()
            };
        config.app_name = None;
        let client = Client::connect(config).await?;

        let workers: Vec<WorkerEntry> = serde_json::from_str(
            &std::env::var("CONTROL_WORKERS").unwrap_or_else(|_| {
                r#"[{"app":"worker-metrics","admin_url":"http://worker-metrics:3001"},
                    {"app":"worker-downloader","admin_url":"http://worker-downloader:3002"}]"#
                    .to_owned()
            }),
        )?;

        let kafka_broker = std::env::var("KAFKA_BROKER_URL")
            .unwrap_or_else(|_| "tcp://nisshi:9092".to_owned());

        Ok(Self {
            client,
            kafka_broker,
            token: std::env::var("CONTROL_API_TOKEN").ok().filter(|t| !t.is_empty()),
            allowed_ips: std::env::var("CONTROL_ALLOWED_IPS")
                .ok()
                .filter(|s| !s.is_empty())
                .map(|s| s.split(',').map(|ip| ip.trim().to_owned()).collect()),
            workers,
            http: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(30))
                .build()?,
        })
    }

    pub fn check_token(&self, provided: Option<&str>) -> bool {
        match (&self.token, provided) {
            (None, _) => true, // dev 无鉴权
            (Some(_), None) => false,
            (Some(t), Some(p)) => t == p,
        }
    }

    /// 按 app 名找 worker 的 admin 地址
    pub fn admin_url(&self, app: &str) -> Option<&str> {
        self.workers
            .iter()
            .find(|w| w.app == app)
            .map(|w| w.admin_url.as_str())
    }
}
