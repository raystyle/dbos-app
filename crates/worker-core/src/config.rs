//! 环境配置：R2 连接参数（与 .env / .env.example 的变量名一一对应）。

use thiserror::Error;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("缺少环境变量 {0}（见 .env.example）")]
    Missing(&'static str),
}

/// R2 连接配置，从环境变量读取：
/// `R2_ACCOUNT_ID` / `R2_ACCESS_KEY_ID` / `R2_SECRET_ACCESS_KEY` / `R2_BUCKET` / `R2_REGION`(默认 auto)
#[derive(Debug, Clone)]
pub struct R2Config {
    pub account_id: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub bucket: String,
    pub region: String,
}

impl R2Config {
    pub fn from_env() -> Result<Self, ConfigError> {
        Ok(Self {
            account_id: env_req("R2_ACCOUNT_ID")?,
            access_key_id: env_req("R2_ACCESS_KEY_ID")?,
            secret_access_key: env_req("R2_SECRET_ACCESS_KEY")?,
            bucket: env_req("R2_BUCKET")?,
            region: std::env::var("R2_REGION").unwrap_or_else(|_| "auto".to_owned()),
        })
    }

    /// S3 API endpoint：<account>.r2.cloudflarestorage.com
    pub fn endpoint(&self) -> String {
        format!("https://{}.r2.cloudflarestorage.com", self.account_id)
    }

    /// Iceberg REST catalog（Cloudflare Catalog）URI。
    /// 需要单独的 Bearer API Token（`R2_CATALOG_TOKEN`），S3 密钥对无效。
    pub fn catalog_uri(&self) -> String {
        format!("https://catalog.cloudflarestorage.com/{}/{}", self.account_id, self.bucket)
    }

    pub fn warehouse(&self) -> String {
        format!("{}_{}", self.account_id, self.bucket)
    }
}

fn env_req(name: &'static str) -> Result<String, ConfigError> {
    std::env::var(name)
        .ok()
        .filter(|v| !v.is_empty())
        .ok_or(ConfigError::Missing(name))
}
