//! 冒烟工具：验证 worker-core 的 R2 客户端与 Polars 云扫描主路径。
//!
//! 用法：
//!   worker-quickstats --fixture        # 写一个小 parquet 到 dev/fixture/（仅测试数据，非产物路径）
//!   worker-quickstats                  # 扫描 dev/fixture/ 并输出统计
//!   worker-quickstats --prefix <p>     # 扫描任意前缀

use futures::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt};
use polars::prelude::*;
use worker_core::{compute::run_blocking, config::R2Config, r2, scan};

const FIXTURE_KEY: &str = "dev/fixture/smoke.parquet";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(std::env::var("RUST_LOG").unwrap_or_else(|_| "info".into()))
        .init();

    let cfg = R2Config::from_env()?;
    let store = r2::build_store(&cfg)?;
    tracing::info!(bucket = %cfg.bucket, "R2 store ready");

    if std::env::args().any(|a| a == "--fixture") {
        write_fixture(&store).await?;
    }

    let prefix = std::env::args()
        .nth(std::env::args().position(|a| a == "--prefix").map(|i| i + 1).unwrap_or(usize::MAX))
        .unwrap_or_else(|| "dev/fixture".to_owned());

    // 列对象（验证读通道 1：object_store list）
    let mut n = 0u32;
    let mut meta_opt = None;
    let mut it = store.list(Some(&object_store::path::Path::from(format!("{prefix}/"))));
    while let Some(meta) = it.try_next().await? {
        n += 1;
        if n <= 5 {
            tracing::info!(key = %meta.location, bytes = meta.size, "object");
        }
        meta_opt = Some(meta);
    }
    anyhow::ensure!(n > 0, "前缀 {prefix}/ 下没有对象——先跑 --fixture 生成测试数据");
    let total_bytes: u64 = meta_opt.map(|_| 0).unwrap_or(0); // 仅取计数，size 见日志

    // 云扫描（验证读通道 2：Polars scan_parquet over R2）
    // Nisshi parquet 布局是 <topic>/<partition>/<file>，优先递归 glob，平铺兜底
    let lf = match scan::scan_parquet_glob(&cfg, &format!("{prefix}/**/*.parquet")) {
        Ok(lf) => lf,
        Err(_) => scan::scan_parquet_glob(&cfg, &format!("{prefix}/*.parquet"))?,
    };
    let df = run_blocking(move || {
        let df = lf.collect()?;
        Ok::<_, anyhow::Error>(df)
    })
    .await?;
    println!(
        "scan ok: {} rows x {} cols, {} objects listed, prefix bytes ≥ {total_bytes}",
        df.height(),
        df.width(),
        n
    );
    println!("{}", df.head(Some(5)));
    Ok(())
}

/// 写测试 parquet（开发 fixture，走 object_store 直写——生产产物只经 Nisshi produce）。
async fn write_fixture(store: &object_store::aws::AmazonS3) -> anyhow::Result<()> {
    let mut df = df![
        "user" => ["ada", "grace", "linus", "guido", "rust"],
        "score" => [95i64, 98, 88, 91, 99],
        "tag" => ["alpha", "beta", "gamma", "delta", "epsilon"],
    ]?;
    let mut buf = Vec::new();
    ParquetWriter::new(&mut buf).finish(&mut df)?;
    store
        .put(&object_store::path::Path::from(FIXTURE_KEY), buf.into())
        .await?;
    tracing::info!(key = FIXTURE_KEY, "fixture written");
    Ok(())
}
