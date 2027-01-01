//! worker-core：DBOS worker 群共享的数据面库 + worker 框架。
//!
//! 架构口径（.research/dbos-open-control-plane 裁定）：
//! - **写路径单一咽喉**：所有 R2 写入经 Nisshi（Kafka produce → 落湖），worker 不直接写 R2
//! - **读路径开放两面**：Polars scan R2 表 / Kafka consume，worker、server、本地同一种读法
//! - **引用传递**：workflow input/output 只存 [`refs::ArtifactRef`]，大 blob 永不进 system database
//! - **两总线分工**：DBOS 队列=任务调度面（触发/重试/恢复），Kafka topic=数据交接面
//!
//! 框架用法（新 worker 五分钟）：定义输入/输出类型 + workflow 函数 + parse 回调，
//! 注册后交给 [`app::run_app`]——poller 派发、admin 恢复路由、优雅关停全部内置。
//!
//! 实测坑（已固化，勿复犯）：
//! - Kafka produce 多记录必须**一记录一批**（broker 校验 last_offset_delta+1==record_count）
//! - consumer 必须 `enable.auto.commit=false` + `auto.offset.reset=earliest`
//! - dev 重置工作流要 `TRUNCATE workflow_status, operation_outputs, ... CASCADE`
//!   （只删 workflow 行会留下步骤记录，同 ID 重跑=检查点重放不执行 body）
//! - tracing 默认写 **stdout**（不是 stderr）

pub mod app;
pub mod avro;
pub mod lake;
pub mod compute;
pub mod config;
pub mod consume;
pub mod poller;
pub mod probe;
pub mod publish;
pub mod retry;
pub mod telemetry;
pub mod r2;
pub mod refs;
pub mod scan;
