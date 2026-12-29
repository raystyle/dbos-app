//! Polars 云扫描：从 R2 直接 lazy scan Parquet（GB 级主路径）。
//!
//! - Parquet 有 row-group 统计，谓词可下推跳块；CSV/JSONL 行式无统计（后续按需加）
//! - collect 是同步重计算，调用方必须经 [`crate::compute::run_blocking`]
//! - 凭据经 CloudOptions 传入（复用 .research 裁定的 object_store 0.14.3 通道）
//! - Polars 0.55 形态：`scan_parquet(PlRefPath, args)` + `args.glob=true` 展開通配

use polars::io::cloud::options::{AmazonS3ConfigKey, CloudOptions};
use polars::prelude::{LazyFrame, PolarsResult, ScanArgsParquet};

use crate::config::R2Config;

/// R2 凭据 → Polars CloudOptions（走 object_store 0.14.x）。
pub fn cloud_options(cfg: &R2Config) -> CloudOptions {
    CloudOptions::with_aws(
        CloudOptions::default(),
        [
            (AmazonS3ConfigKey::AccessKeyId, cfg.access_key_id.clone()),
            (AmazonS3ConfigKey::SecretAccessKey, cfg.secret_access_key.clone()),
            (AmazonS3ConfigKey::Endpoint, cfg.endpoint()),
            (AmazonS3ConfigKey::Region, cfg.region.clone()),
        ],
    )
}

/// 构造对 `s3://<bucket>/<glob>` 的惰性扫描。
/// 例：`scan_parquet_glob(&cfg, "dev/fixture/*.parquet")`
pub fn scan_parquet_glob(cfg: &R2Config, glob: &str) -> PolarsResult<LazyFrame> {
    let pattern = format!("s3://{}/{}", cfg.bucket, glob);
    let args = ScanArgsParquet {
        cloud_options: Some(cloud_options(cfg)),
        glob: true,
        ..Default::default()
    };
    // PlRefPath: From<&str>（目标类型由签名推断，无需 import）
    LazyFrame::scan_parquet(pattern.as_str().into(), args)
}
