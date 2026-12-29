//! 计算隔离：Polars/tantivy 等同步重计算必须经此进入 workflow step。
//!
//! pitfall（.research 图）：Polars 内部 rayon 线程池，直接在 async 上下文 collect
//! 会堵 tokio runtime；容器 CPU limit 下还要控线程数（`POLARS_MAX_THREADS=4`）。

/// 在 blocking 线程池执行同步重计算（spawn_blocking）。
/// 计算闭包内的错误经 `anyhow` 透传。
pub async fn run_blocking<F, T>(f: F) -> anyhow::Result<T>
where
    F: FnOnce() -> anyhow::Result<T> + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| anyhow::anyhow!("blocking task panicked: {e}"))?
}
