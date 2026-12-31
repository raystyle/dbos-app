//! R2 对象存储客户端（object_store 0.14.3 统一客户端）。
//!
//! pitfall 备忘（.research 图）：
//! - env 变量名是 `AWS_ENDPOINT`（object_store 惯例）而非 AWS_ENDPOINT_URL；这里显式构建不走 from_env
//! - region 固定 `auto`
//! - presign（`Signer`）只在具体 `AmazonS3` 类型上可用，不能经 `dyn ObjectStore` —— 本模块返回具体类型
//! - 直写 R2 仅限 dev fixture；生产写入一律经 Nisshi produce

use std::time::Duration;

use http::Method;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use object_store::signer::Signer;
use url::Url;

use crate::config::R2Config;

/// 构建指向 R2 的对象存储客户端（虚拟主机风格，Cloudflare 两种都支持）。
pub fn build_store(cfg: &R2Config) -> Result<object_store::aws::AmazonS3, anyhow::Error> {
    let store = AmazonS3Builder::new()
        .with_endpoint(cfg.endpoint())
        .with_bucket_name(&cfg.bucket)
        .with_region(&cfg.region)
        .with_access_key_id(&cfg.access_key_id)
        .with_secret_access_key(&cfg.secret_access_key)
        .build()?;
    Ok(store)
}

/// 生成预签名下载 URL（GET，默认 1 小时）。
/// 用途：control 的 REST/MCP `presign_artifact`；worker 自身不使用。
pub async fn presign_get(
    store: &object_store::aws::AmazonS3,
    key: &str,
    ttl: Duration,
) -> Result<Url, anyhow::Error> {
    let path = Path::from(key);
    Ok(store.signed_url(Method::GET, &path, ttl).await?)
}

/// 直写对象（content 抓取归档用：探测核抓的页面原文落 R2）。
pub async fn put_bytes(cfg: &R2Config, key: &str, bytes: Vec<u8>) -> Result<(), anyhow::Error> {
    use object_store::{ObjectStore, ObjectStoreExt};
    let store = build_store(cfg)?;
    store
        .put(
            &object_store::path::Path::from(key),
            object_store::PutPayload::from(bytes),
        )
        .await?;
    Ok(())
}

/// sha256 十六进制（内容指纹/键名派生）。
pub fn sha256_hex(data: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(data);
    let out = h.finalize();
    out.iter().map(|b| format!("{b:02x}")).collect()
}
