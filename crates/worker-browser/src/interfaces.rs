//! worker-browser 接口面（owner 裁定链 2027-01-01 定形）：
//! worker 不需要 API——任务提交/查询全走 Postgres 队列协调，任何持
//! DBOS Client 的进程（control）都能入队，worker 只出队执行。
//! 四接口修正：①MCP=给 agent（control MCP 面入队）②CLI=node js
//! 直接操作 CDP（脚本开发/调试面，不经 worker）③API=control 的
//! DBOS 原生操作面（唯一程序入口）④UI=给人看（本 worker 的观察面）。
//!
//! 本文件只剩 UI + CDP 说明页；admin 路由（healthz/recover）由
//! run_app_with_router 提供。

use axum::response::Html;
use axum::routing::get;
use axum::Router;

/// 接口路由表（UI + CDP 指引；无 submit——control 是唯一 API 入口）。
pub fn router() -> Router {
    Router::new()
        // CDP 直通说明（CLI 面：node js 直连 chrome-cdp:9222——Host
        // 校验判例见 js 脚本注释；HTTP 反代挂 caddy 网关层）
        .route(
            "/cdp/{*path}",
            get(|| async { Html("<h1>CDP</h1><p>CLI 面：node js 直连 chrome-cdp:9222（Host: localhost 判例）；HTTP 直通挂 caddy 层。</p>") }),
        )
        // UI：给人看（任务提交走 control API/MCP——本页只观察与指引）
        .route(
            "/",
            get(|| async {
                Html(UI_PAGE)
            }),
        )
}

const UI_PAGE: &str = r#"<!doctype html>
<html lang="zh">
<head>
<meta charset="utf-8">
<title>worker-browser 控制台</title>
<style>
body { font-family: system-ui, sans-serif; max-width: 720px; margin: 2rem auto; padding: 0 1rem; }
input, button { padding: .5rem; font-size: 1rem; }
#out { margin-top: 1rem; padding: .75rem; background: #f6f6f6; border-radius: 6px; min-height: 2rem; white-space: pre-wrap; }
</style>
</head>
<body>
<h1>worker-browser</h1>
<p>任务提交走 control（API=程序面 / MCP=agent 面）——worker 只出队执行。</p>
<ul>
  <li>API：POST http://control:8800/api/v1/browse/jobs {url, script}</li>
  <li>MCP（agent）：control MCP 工具面 submit_browse_job</li>
  <li>CLI：node js 直连 chrome-cdp:9222（CDP）</li>
  <li>状态：control 查询面 GET /api/v1/workflows/{id}</li>
</ul>
<p>本页=观察面板（后续段加任务列表/截图/live view）。</p>
</body>
</html>"#;
