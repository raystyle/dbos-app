//! control：三界面控制平面（产品主线闭环的"控制"侧）。
//!
//! - REST  /api/v1/*（web-ready：过滤/bearer 鉴权）
//! - MCP   /mcp（Streamable HTTP，agent 面；stdio 子命令供本地调试）
//! - SSE   /api/v1/events（workflow 状态变化事件流）
//!
//! 数据面 = DBOS system database（Client 只读全量 + 点名写），
//! 恢复协调 = 代理各 worker 的 admin 路由，产物分享 = R2 presign。

mod envelope;
mod mcp;
mod mcp_params;
mod rest;
mod sse;
pub mod telemetry;
mod state;

use clap::Parser;

#[derive(Parser, Debug)]
#[command(name = "control", about = "dbos-app 控制平面")]
struct Args {
    /// serve=常驻 HTTP/MCP/SSE（默认）；stdio=本地 MCP 调试
    #[command(subcommand)]
    mode: Option<Mode>,
}

#[derive(clap::Subcommand, Debug)]
enum Mode {
    Serve,
    Stdio,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    worker_core::app::init_logging("control");
    let args = Args::parse();

    let app = std::sync::Arc::new(state::AppState::connect().await?);

    match args.mode {
        Some(Mode::Stdio) | None if std::env::var("CONTROL_STDIO").is_ok() => {
            // stdio 模式：日志必须 stderr（tracing 默认 stdout——重定向到 stderr）
            mcp::serve_stdio(app).await
        }
        _ => rest::serve(app).await,
    }
}
