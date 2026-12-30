//! /ui 路由与 WS 面：screencast 帧下行 + 人工输入上行 + 租约仲裁。
//!
//! 参考判例（iii-hq/workers browser worker，2026-12-30 用户指定参考）：
//! - 输入泵语义：moves 最新者胜、wheel 增量累积、IN_FLIGHT≈3 在途合并
//!   （Chromium 对合成 wheel/move 的 ack 约 2 帧后，一次一发会把滚动
//!   腰斩到半帧率——实测 29 更新/秒@60 tick）
//! - mouse buttons 位图：left=1 right=2 middle=4 back=8 forward=16
//! 客户端（ui_page.html，include_str 内嵌）负责坐标换算（帧像素→CSS
//! 视口，按 deviceWidth÷naturalWidth）与输入合并；服务端只校验租约、
//! 透传 `Input.dispatch*`。
//!
//! 写者模型：单 mpsc 出口（帧泵/租约回执/错误全走它），一任务专职
//! `tx.send`——避免 SplitSink 分身；断连即止。

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::SinkExt;
use futures_util::StreamExt;
use tokio::sync::mpsc;

use super::lease::StreamKey;
use super::{UiFace, UiInput, UiStream};

/// Basic 认证（UI_USER/UI_PASS；未配置 = 内网/开发不设防）。
fn basic_auth_ok(headers: &HeaderMap) -> bool {
    let (user, pass) = match (std::env::var("UI_USER"), std::env::var("UI_PASS")) {
        (Ok(u), Ok(p)) => (u, p),
        _ => return true,
    };
    let Some(auth) = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let Some(b64) = auth.strip_prefix("Basic ") else { return false };
    let decoded = base64::Engine::decode(
        &base64::engine::general_purpose::STANDARD,
        b64.as_bytes(),
    )
    .unwrap_or_default();
    let Ok(creds) = std::str::from_utf8(&decoded) else { return false };
    creds == format!("{user}:{pass}")
}

/// 401 挑战（浏览器原生登录框）。
fn unauthorized() -> Response {
    Response::builder()
        .status(StatusCode::UNAUTHORIZED)
        .header("WWW-Authenticate", "Basic realm=\"dbos-app browser\"")
        .body(axum::body::Body::empty())
        .unwrap()
}

/// /ui 静态页（include_str 单文件客户端）。
pub(crate) async fn serve_page(headers: HeaderMap) -> Response {
    if !basic_auth_ok(&headers) {
        return unauthorized();
    }
    Response::builder()
        .header(axum::http::header::CONTENT_TYPE, "text/html; charset=utf-8")
        .body(axum::body::Body::from(include_str!("../../../ui_page.html")))
        .unwrap()
}

/// 连接 id 源。
static NEXT_CONN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// /ui/ws 升级口。Query: `instance`（default）/ `tab`（活跃 tab）/ `token`。
pub(crate) async fn ws_upgrade(
    ws: WebSocketUpgrade,
    Query(q): Query<std::collections::HashMap<String, String>>,
    headers: HeaderMap,
    State(face): State<Arc<UiFace>>,
) -> Response {
    if !basic_auth_ok(&headers) {
        return unauthorized();
    }
    // Origin 守卫（/mcp 的 DNS-rebinding 防护不覆盖附加路由——自带）
    if let Some(origin) = headers
        .get(axum::http::header::ORIGIN)
        .and_then(|v| v.to_str().ok())
    {
        let host = headers
            .get(axum::http::header::HOST)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        let origin_host = origin.rsplit_once("://").map(|(_, h)| h).unwrap_or(origin);
        if !origin_host.eq_ignore_ascii_case(host) {
            return StatusCode::FORBIDDEN.into_response();
        }
    }
    // token 守卫（设了 UI_TOKEN 就必须带对）
    if let Ok(expect) = std::env::var("UI_TOKEN")
        && !expect.is_empty()
        && q.get("token").map(String::as_str) != Some(expect.as_str())
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    let instance = q.get("instance").cloned().unwrap_or_else(|| "default".into());
    let tab = q.get("tab").cloned();
    ws.on_upgrade(move |socket| handle_socket(socket, face, instance, tab))
        .into_response()
}

/// WS 会话：解析 tab → 取/建旁路流 → 租约 → 帧下行/输入上行双泵。
async fn handle_socket(
    socket: WebSocket,
    face: Arc<UiFace>,
    instance: String,
    tab_id: Option<String>,
) {
    let (sink, mut source) = socket.split();
    let (out_tx, out_rx) = mpsc::unbounded_channel::<Message>();
    // 单写者：所有下行都进 out_tx，由本任务写出
    let writer = tokio::spawn(write_all(sink, out_rx));

    let result = run_session(&mut source, &out_tx, &face, instance, tab_id).await;
    if let Err(e) = &result {
        // 错误必达客户端再关（此前静默关——用户只见"连接断开"判例）
        tracing::warn!(%e, "/ui 会话失败");
        let _ = out_tx.send(err(e));
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // 断连：写者停（drop 所有发送端）
    drop(out_tx);
    let _ = writer.await;
}

/// 会话主体（错误以 `{"t":"error"}` 回执后返回）。
async fn run_session(
    source: &mut SplitStream<WebSocket>,
    out_tx: &mpsc::UnboundedSender<Message>,
    face: &Arc<UiFace>,
    instance: String,
    tab_id: Option<String>,
) -> Result<(), String> {
    let session = face
        .resolve_session(Some(instance.clone()))
        .await
        .map_err(|e| format!("实例 {instance} 不可用: {e}"))?;
    // 浏览器须在（懒实例此时才真正起）
    {
        let mut manager = session.chrome_manager.lock().await;
        manager
            .ensure_instance()
            .await
            .map_err(|e| format!("浏览器启动失败: {e}"))?;
    }
    let (tab_key, target_id, port) = match resolve_tab(&session, tab_id.as_deref()).await {
        Ok(v) => v,
        Err(e) if tab_id.is_none() && e.contains("无 tab 参数且无活跃 tab") => {
            // 新实例（重启后）无 tab：自动开一个（iii-hq 语义）。开页前先
            // 接通 session 的 page client（事件泵 + 首页发现）——否则新 tab
            // 的 Target 事件无人听、注册表空转（判例：browser_client 开页
            // 不等于 session 泵就绪）
            let _ = session.get_or_connect().await;
            let browser = session
                .browser_client()
                .await
                .map_err(|e| format!("browser client failed: {e}"))?;
            browser
                .new_tab("about:blank")
                .await
                .map_err(|e| format!("auto-open tab failed: {e}"))?;
            // 等注册表拾取（事件泵后台发现）
            for _ in 0..30 {
                if resolve_tab(&session, None).await.is_ok() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
            resolve_tab(&session, None).await?
        }
        Err(e) => return Err(e),
    };
    let debug_addr = format!("127.0.0.1:{port}");

    // 旁路流（第二 CDP 连接）+ screencast + 客户端计数
    let stream = face
        .hub
        .get_or_attach(&instance, &tab_key, &target_id, &debug_addr)
        .await?;
    stream.client_add();
    let frame_guard = AttachGuard { face: face.clone(), instance, tab_key, stream: stream.clone() };
    stream.start(None).await.map_err(|e| format!("screencast 启动失败: {e}"))?;

    // 租约：首连 controller 或 viewer
    let key: StreamKey = (frame_guard.instance.clone(), frame_guard.tab_key.clone());
    let conn = NEXT_CONN.fetch_add(1, Ordering::SeqCst);
    let (generation, controller) =
        frame_guard.face.leases.claim(&key, conn, false).await;
    let _ = out_tx.send(ws_text(&serde_json::json!({
        "t": "hello", "controller": controller, "generation": generation, "target": target_id,
    })));

    // 帧下行泵（watch 最新帧 → mpsc；25fps 帽防突变雪崩）
    let mut frames = stream.subscribe();
    let frame_tx = out_tx.clone();
    let frame_task = tokio::spawn(async move {
        let mut last = Instant::now() - Duration::from_millis(1000);
        loop {
            let Ok(()) = frames.changed().await else { return };
            let frame = frames.borrow_and_update().clone();
            let Some(frame) = frame else { continue };
            let now = Instant::now();
            if now.duration_since(last) < Duration::from_millis(40) {
                continue;
            }
            last = now;
            let _ = frame_tx.send(ws_text(&serde_json::json!({
                "t": "frame", "data": frame.data, "meta": frame.metadata,
            })));
        }
    });

    // 输入上行泵（takeover 成功后本地代际随之更新）
    let leases = &frame_guard.face.leases;
    let mut generation = generation;
    loop {
        let Some(Ok(msg)) = source.next().await else { break };
        let Ok(text) = msg.into_text() else { continue };
        let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) else {
            continue;
        };
        match v["t"].as_str() {
            Some("ping") => {}
            Some("takeover") => {
                let (gen_new, controller_new) = leases.claim(&key, conn, true).await;
                if controller_new {
                    generation = gen_new;
                }
                let _ = out_tx.send(ws_text(&serde_json::json!({
                    "t": "lease", "controller": controller_new, "generation": gen_new,
                })));
            }
            Some("release") => {
                leases.release(&key, conn, generation).await;
            }
            Some("input") => {
                if !leases.allow_input(&key, conn, generation).await {
                    continue;
                }
                match serde_json::from_value::<UiInput>(v["input"].clone()) {
                    Ok(input) => {
                        let _ = stream.dispatch_input(&input);
                    }
                    Err(e) => {
                        let _ = out_tx.send(err(&format!("input 形坏: {e}")));
                    }
                }
            }
            // —— 数据面 op（iii-hq native-ui 语义移植：tab 条/地址栏/
            //    控制台/网络卡片）——
            Some("tabs") => {
                let _ = out_tx.send(ws_text(&serde_json::json!({
                    "t": "tabs", "tabs": list_tabs(&session),
                })));
            }
            Some("navigate") => {
                let Some(url) = v["url"].as_str() else {
                    let _ = out_tx.send(err("navigate 需要 url"));
                    continue;
                };
                // 地址栏走旁路连接的 Page.navigate（不占 agent 工具闸门；
                // 人工主动导航正是持锁场景）
                let nav = match stream.navigate(url).await {
                    Ok(v) => serde_json::json!({ "t": "navigated", "url": v }),
                    Err(e) => serde_json::json!({ "t": "error", "message": e }),
                };
                let _ = out_tx.send(ws_text(&nav));
            }
            Some("history") => {
                let dir = match v["dir"].as_str() {
                    Some("back") => -1,
                    Some("forward") => 1,
                    _ => { let _ = out_tx.send(err("history dir 需要 back/forward")); continue; }
                };
                let nav = match stream.history(dir).await {
                    Ok(()) => serde_json::json!({ "t": "history", "dir": v["dir"] }),
                    Err(e) => serde_json::json!({ "t": "error", "message": e }),
                };
                let _ = out_tx.send(ws_text(&nav));
            }
            Some("console") => {
                let _ = out_tx.send(ws_text(&serde_json::json!({
                    "t": "console", "messages": read_console(&session, &frame_guard.tab_key).await,
                })));
            }
            Some("network") => {
                let _ = out_tx.send(ws_text(&serde_json::json!({
                    "t": "network", "requests": read_network(&session, &frame_guard.tab_key).await,
                })));
            }
            _ => {}
        }
    }
    frame_task.abort();
    Ok(())
}

/// 写出任务：mpsc → WebSocket。
async fn write_all(mut sink: SplitSink<WebSocket, Message>, mut rx: mpsc::UnboundedReceiver<Message>) {
    while let Some(msg) = rx.recv().await {
        if sink.send(msg).await.is_err() {
            return;
        }
    }
}

fn ws_text(v: &serde_json::Value) -> Message {
    Message::Text(v.to_string().into())
}

fn err(message: &str) -> Message {
    ws_text(&serde_json::json!({ "t": "error", "message": message }))
}

/// RAII 客户端计数与旁路流回收（drop = 断连清理）。
struct AttachGuard {
    face: Arc<UiFace>,
    instance: String,
    tab_key: String,
    stream: Arc<UiStream>,
}

impl Drop for AttachGuard {
    fn drop(&mut self) {
        let face = self.face.clone();
        let instance = self.instance.clone();
        let tab_key = self.tab_key.clone();
        let stream = self.stream.clone();
        tokio::spawn(async move {
            stream.client_remove();
            if stream.client_count() == 0 {
                stream.stop().await;
                face.hub.remove(&instance, &tab_key).await;
            }
        });
    }
}

/// tab 解析：TabRegistry 的活跃 tab 或指定 id → (tab_key, target_id, port)。
async fn resolve_tab(
    session: &Arc<crate::handler::BrowserSession>,
    tab_id: Option<&str>,
) -> Result<(String, String, u16), String> {
    let port = session.chrome_manager.lock().await.get_port();
    let registry = crate::util::sync::read(&session.tabs);
    let entry = match tab_id {
        Some(id) => registry.tabs.get(id),
        None => registry
            .active_tab_id
            .as_ref()
            .and_then(|active| registry.tabs.get(active)),
    };
    let entry = entry.ok_or_else(|| match tab_id {
        Some(id) => format!("tab {id} 不存在"),
        None => "无 tab 参数且无活跃 tab".to_owned(),
    })?;
    let tab_key = tab_id.map(str::to_owned).unwrap_or_else(|| {
        registry
            .active_tab_id
            .clone()
            .unwrap_or_else(|| entry.tab.target_id().to_owned())
    });
    Ok((tab_key, entry.tab.target_id().to_owned(), port))
}

// ---------------------------------------------------------------------------
// 数据面 op 实现（iii-hq native-ui 语义移植）
// ---------------------------------------------------------------------------

/// tab 条：注册表全 tab（id/label/url/active）。
fn list_tabs(session: &Arc<crate::handler::BrowserSession>) -> Vec<serde_json::Value> {
    let registry = crate::util::sync::read(&session.tabs);
    let active = registry.active_tab_id.clone();
    registry
        .tabs
        .iter()
        .map(|(id, entry)| {
            serde_json::json!({
                "id": id,
                "label": entry.label,
                "url": entry.url,
                "active": active.as_deref() == Some(id.as_str()),
            })
        })
        .collect()
}

/// 控制台卡：该 tab 最近 N 条（旧→新；倒序取再翻）。
async fn read_console(session: &Arc<crate::handler::BrowserSession>, tab_key: &str) -> Vec<serde_json::Value> {
    // std RwLock guard 不跨 await（非 Send）：先克隆 Arc 再出作用域
    let log_state = {
        let registry = crate::util::sync::read(&session.tabs);
        let entry = registry.tabs.get(tab_key);
        // hvperv:Runtime 域用时可启用（console 消息流事件源；反检测收窄
        // 判例——默认不随 tab 开，/ui 控制台卡首拉时启用，此后事件常驻）
        if let Some(entry) = entry {
            let _ = entry
                .tab
                .send_raw_command_no_reply("Runtime.enable", serde_json::json!({}));
        }
        entry.map(|e| e.log_state.clone())
    };
    let Some(log_state) = log_state else {
        return Vec::new();
    };
    let log = log_state.lock().await;
    log.messages
        .iter()
        .rev()
        .take(50)
        .rev()
        .map(|m| {
            serde_json::json!({
                "source": m.source, "level": m.level, "text": m.text,
                "url": m.url, "line": m.line_number,
            })
        })
        .collect()
}

/// 网络卡：当前导航桶的请求摘要（url/method/状态）。
async fn read_network(session: &Arc<crate::handler::BrowserSession>, tab_key: &str) -> Vec<serde_json::Value> {
    // std RwLock guard 不跨 await（非 Send）：先克隆 Arc 再出作用域
    let network_state = {
        let registry = crate::util::sync::read(&session.tabs);
        registry.tabs.get(tab_key).map(|e| e.network_state.clone())
    };
    let Some(network_state) = network_state else {
        return Vec::new();
    };
    let network = network_state.lock().await;
    let Some(bucket) = network.navigations.back() else {
        return Vec::new();
    };
    let all: Vec<serde_json::Value> = bucket
        .order
        .iter()
        .filter_map(|id| bucket.requests.get(id))
        .map(|r| {
            serde_json::json!({
                "url": r.url, "method": r.method, "type": r.resource_type,
                "status": r.response_status, "statusText": r.response_status_text,
            })
        })
        .collect();
    let start = all.len().saturating_sub(50);
    all[start..].to_vec()
}
