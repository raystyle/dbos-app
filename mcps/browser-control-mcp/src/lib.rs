//! # browser-control-mcp
//!
//! An MCP (Model Context Protocol) server that lets an LLM agent **control
//! and debug** real browsers at runtime: breakpoints, pause on load, call
//! frames, evaluation in a paused frame, stepping and script search on
//! Chrome (CDP) and Firefox (WebDriver BiDi + the Firefox Remote Debugging
//! Protocol).
//!
//! The binary (`src/main.rs`) only parses the command line and calls
//! [`run`]; everything else lives in this library so that every public item
//! is documented and testable.

pub mod backend;
pub mod compat;

pub mod cli;
mod handler;
pub mod secrets;
pub mod server_info;
pub mod util;

pub use cli::Args;
use handler::{HandlerParams, McpHandler, SharedMcpHandler};

/// Runs the MCP server over stdio until its transport ends or the process
/// is asked to stop, then stops every browser it started (Firefox keeps an
/// orphan automation session otherwise). The exit code reports failures.
pub async fn run(args: Args) -> std::process::ExitCode {
    init_logging();
    let (args, secrets) = match prepare(args) {
        Ok(prepared) => prepared,
        Err(e) => {
            tracing::error!(error = %e, "cannot start");
            return std::process::ExitCode::FAILURE;
        }
    };
    // streamable HTTP + SSE mode: same handler, network transport.
    if let Some(addr) = args.listen.clone() {
        return run_http(args, secrets, addr).await;
    }
    let handler = build_handler(args, secrets);
    let shutdown = handler.shutdown_hook();
    // rmcp：serve(stdio) 完成握手后返回 RunningService；waiting 等传输终
    // 或 stop_signal 取消。server_info（initialize_result）经 rmcp 的
    // negotiate_initialize 默认实现消费（ServerHandler::get_info）。
    use rmcp::service::ServiceExt as _;
    let running = handler.serve(rmcp::transport::stdio()).await;
    let served = match running {
        Ok(service) => {
            tokio::select! {
                result = service.waiting() => {
                    result.map(|_| ()).map_err(|e| e.to_string())
                }
                () = stop_signal() => Ok(()),
            }
        }
        Err(e) => Err(e.to_string()),
    };
    if let Err(e) = &served {
        tracing::error!(error = %e, "server stopped with an error");
    }
    let failures = shutdown.stop_all(std::time::Duration::from_secs(5)).await;
    if served.is_ok() && failures.is_empty() {
        std::process::ExitCode::SUCCESS
    } else {
        std::process::ExitCode::FAILURE
    }
}

/// Ctrl-C on every OS, and SIGTERM on Unix. If a handler cannot be
/// installed it never fires (the server then stops only with its transport).
async fn stop_signal() {
    let ctrl_c = async {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
    tracing::info!("stop requested; shutting down");
}

/// Logs go to stderr (stdout is the MCP channel), filtered by `RUST_LOG`
/// (default `info`). A second call is a no-op, which keeps tests simple.
fn init_logging() {
    let rust_log = std::env::var("RUST_LOG").unwrap_or_else(|_| "info".to_string());
    let _ = tracing_subscriber::fmt()
        .with_env_filter(util::log_filter(&rust_log))
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .try_init();
}

/// Builds the MCP handler from the command line. Logs the arguments through
/// their redacting `Debug` (never the raw values).
/// The arguments and secrets the server starts with, or why it cannot
/// start: the message names the flag, the file and the line, never a value.
fn prepare(mut args: Args) -> Result<(Args, secrets::Secrets), String> {
    checked_proxy_server(&mut args)?;
    let secrets = match args.secrets.secrets.as_deref() {
        None => secrets::Secrets::default(),
        Some(path) => secrets::Secrets::load(path)?,
    };
    Ok((args, secrets))
}

/// `--proxy-server` as the browsers take it: `host:port` gets `http://`;
/// a proxy of another shape stops the server at start-up (#110: Chrome ran
/// with `--proxy-server=<unparsable url>` and every navigation failed).
fn checked_proxy_server(args: &mut Args) -> Result<(), String> {
    if let Some(raw) = &args.proxy.proxy_server {
        let proxy =
            util::url::proxy_with_scheme(raw).map_err(|e| format!("--proxy-server: {e}"))?;
        args.proxy.proxy_server = Some(proxy);
    }
    Ok(())
}

/// hvperv:`--allowed-hosts a,b` → Some(vec![a,b]);None/空串→None(不设防,SDK 警告)。
fn parse_allowed_hosts(list: Option<&str>) -> Option<Vec<String>> {
    let hosts: Vec<String> = list?
        .split(',')
        .map(str::trim)
        .filter(|h| !h.is_empty())
        .map(str::to_string)
        .collect();
    if hosts.is_empty() { None } else { Some(hosts) }
}

/// Streamable HTTP + SSE mode (`--listen host:port`): the same handler and
/// tool surface as stdio, served over the network. Chrome/Firefox still run
/// where this process runs; only the MCP transport changes.
async fn run_http(args: Args, secrets: secrets::Secrets, addr: String) -> std::process::ExitCode {
    tracing::info!(%addr, "starting browser-control-mcp over streamable HTTP");
    let (host, port) = match addr.rsplit_once(':') {
        Some((h, p)) => match p.parse::<u16>() {
            Ok(p) => (h.to_string(), p),
            Err(_) => {
                tracing::error!("--listen expects host:port, got {addr}");
                return std::process::ExitCode::FAILURE;
            }
        },
        None => {
            tracing::error!("--listen expects host:port, got {addr}");
            return std::process::ExitCode::FAILURE;
        }
    };
    // hvperv:DNS-rebinding 防护接线——wildcard 绑定(0.0.0.0)时
    // StreamableHttpService 无法自动推导 allowed_hosts(只打警告),HTTP 面
    // 等于不设防;--allowed-hosts 显式给值后 Host 头不匹配的请求 403
    // (browser-tools-mcp 1.x RCE 坑史对拍项)。
    let allowed_hosts = parse_allowed_hosts(args.allowed_hosts.as_deref()).unwrap_or_default();
    let handler = build_handler(args, secrets);
    let shutdown = handler.shutdown_hook();
    // /ui 聚合面先行抽出（/mcp 的会话工厂消费 handler，/ui 路由此后只
    // 依赖 UiFace——registry/default_session 自持）
    let ui_face = handler.ui.clone();
    let handler = std::sync::Arc::new(handler);
    // rmcp：StreamableHttpService 每会话经工厂拿一份 ServerHandler
    // （McpHandler 字段全 Arc，clone 廉价；DNS-rebinding 经 with_allowed_hosts）
    let mcp_service = rmcp::transport::streamable_http_server::StreamableHttpService::new(
        move || Ok(SharedMcpHandler(handler.clone())),
        rmcp::transport::streamable_http_server::session::local::LocalSessionManager::default()
            .into(),
        rmcp::transport::streamable_http_server::StreamableHttpServerConfig::default()
            .with_allowed_hosts(allowed_hosts),
    );
    // hvperv:/ui 可视操作面——CDP screencast 旁路（chrome-ui-cdp-screencast
    // 裁定）：静态页 + WS（帧下行/输入上行/租约仲裁）。守卫：自带 Origin
    // 校验 + 可选 UI_TOKEN（/mcp 的 allowed_hosts 不覆盖附加路由）。
    let app = axum::Router::new()
        .route_service("/mcp", mcp_service)
        .route(
            "/ui",
            axum::routing::get(crate::handler::ui::routes::serve_page),
        )
        .route(
            "/ui/ws",
            axum::routing::get(crate::handler::ui::routes::ws_upgrade)
                .with_state(ui_face),
        );
    let listener = match tokio::net::TcpListener::bind((host.as_str(), port)).await {
        Ok(l) => l,
        Err(e) => {
            tracing::error!(error = %e, "cannot bind {host}:{port}");
            return std::process::ExitCode::FAILURE;
        }
    };
    let served = tokio::select! {
        result = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        ) => result.map_err(|e| e.to_string()),
        () = stop_signal() => Ok(()),
    };
    if let Err(e) = &served {
        tracing::error!(error = %e, "server stopped with an error");
    }
    let failures = shutdown.stop_all(std::time::Duration::from_secs(5)).await;
    if served.is_ok() && failures.is_empty() {
        std::process::ExitCode::SUCCESS
    } else {
        std::process::ExitCode::FAILURE
    }
}

fn build_handler(args: Args, secrets: secrets::Secrets) -> McpHandler {
    // The arguments through their redacting `Debug` (never the raw values):
    // the start-up line must exist (SEC-02 asserts on it) and stay secret-free.
    tracing::info!(args = ?args, "starting browser-control-mcp");
    let max_instances = args.max_instances;
    let handler = McpHandler::new_with_params(HandlerParams {
        host: args.host,
        port: args.port,
        default_browser: args.browser_kind,
        browser: args.browser,
        server: args.server,
        proxy: args.proxy,
        firefox: args.firefox,
        upload: args.upload,
        tools: args.tools,
        secrets,
    });
    handler
        .registry
        .max_instances
        .store(max_instances, std::sync::atomic::Ordering::SeqCst);
    handler
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    /// PROXY-11 (#110): `--proxy-server host:port` reaches the browsers as
    /// `http://host:port`; a proxy of another shape stops the start-up with
    /// a message that never repeats the value.
    #[test]
    fn proxy_server_gets_a_scheme_at_start_up() {
        let args = |proxy: &str| Args::parse_from(["browser-control-mcp", "--proxy-server", proxy]);
        let mut plain = args("127.0.0.1:18790");
        checked_proxy_server(&mut plain).unwrap();
        assert_eq!(
            plain.proxy.proxy_server.as_deref(),
            Some("http://127.0.0.1:18790")
        );
        let mut odd = args("ftp://u:s3cr3t@h:21");
        let error = checked_proxy_server(&mut odd).unwrap_err();
        assert!(
            error.starts_with("--proxy-server: ") && !error.contains("s3cr3t"),
            "{error}"
        );
        let mut none = Args::parse_from(["browser-control-mcp"]);
        checked_proxy_server(&mut none).unwrap();
        assert_eq!(none.proxy.proxy_server, None);
    }

    /// SEC-02: Startup logs never carry secrets.
    #[test]
    fn startup_logs_never_contain_the_proxy_password() {
        // Given a captured subscriber and arguments with a proxy password
        let (logs, _guard) = util::log_capture::capture();
        let args = Args::parse_from([
            "browser-control-mcp",
            "--proxy-server",
            "http://u:p@proxy:8080",
            "--proxy-password",
            "s3cr3t",
        ]);
        // When the start-up path builds the handler
        let _handler = build_handler(args, secrets::Secrets::default());
        // Then the start-up line was logged without any secret
        let text = logs.text();
        assert!(text.contains("starting browser-control-mcp"), "{text}");
        assert!(!text.contains("s3cr3t") && !text.contains("u:p@"), "{text}");
    }
}
