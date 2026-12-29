//! worker-core：DBOS worker 群共享的数据面库。
//!
//! 架构口径（.research/dbos-open-control-plane 裁定）：
//! - **写路径单一咽喉**：所有 R2 写入经 Nisshi（Kafka produce → 落湖），worker 不直接写 R2
//! - **读路径开放两面**：Polars scan R2 表 / Kafka consume，worker、server、本地同一种读法
//! - **引用传递**：workflow input/output 只存 [`refs::ArtifactRef`]，大 blob 永不进 system database
//! - **计算隔离**：Polars 同步重计算必须经 [`compute::run_blocking`]（spawn_blocking）进 workflow step

pub mod compute;
pub mod config;
pub mod r2;
pub mod refs;
pub mod scan;
