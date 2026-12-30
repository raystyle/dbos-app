//! /ui 可视交互面：CDP screencast 第二连接（旁路，不动 event_pump）。
//!
//! 架构裁定（.research/chrome-ui-cdp-screencast 收根 2026-12-30）：
//! - **第二条 CDP 连接**：独立 `BrowserClient::connect(debug_addr)` 再
//!   `attach(target_id)`——与自动化共用的 page client / browser client 完全
//!   分离（4096 broadcast ring 多订阅者 clone 大帧坑 + `race_interruptions`
//!   逐命令临时订阅都会放大 screencast 流量，旁路是正解）。
//! - **latest-frame-wins**：帧存 `watch` 单槽（丢帧无害，客户端按自身节奏
//!   取最新帧渲染）；`screencastFrameAck` 即收即发（ack 的 `sessionId` 是
//!   **流会话 id**（事件 params 里带），不 ack 永久停帧判例）。
//! - **输入**：网页端事件 → `Input.dispatch*`，走本 Tab 的
//!   `send_raw_command_no_reply`（保序无回复；文本用 `Input.insertText`
//!   提交——中文 IME 逐键合成不友好判例）。
//! - **坐标换算**：帧像素 ≠ CSS 视口——按 `metadata.deviceWidth ÷
//!   image.naturalWidth` 比例换算后再发（CDP 判例，不可用配置视口）。
//! - **后台 tab 不出帧**：start 前先 `activate()`（判例），客户端首帧可
//!   用 `captureScreenshot` 兜底。

pub(crate) mod lease;
pub(crate) mod routes;

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use cdp_browser_lite::{BrowserClient, Tab};
use tokio::sync::{Mutex, watch};

/// /ui 聚合面：旁路流池 + 人机租约 + 实例解析。
///
/// 自持 registry/default_session（`to_mcp_server_handler(self)` 会消费
/// McpHandler，/ui 路由拿不到它——UiFace 从构造时就持有全部所需 Arc，
/// 与 MCP 工具面共享同一实例注册表）。
pub(crate) struct UiFace {
    pub hub: UiHub,
    pub leases: std::sync::Arc<lease::UiLeases>,
    pub registry: Arc<crate::handler::chrome_instance::registry::Registry>,
    /// Weak 持有：强引用会让测试助手 mock_handler 的 Arc::get_mut 永远
    /// None（152 mock 测试连环 panic 判例）；McpHandler 终身持有强引用，
    /// upgrade 必成。
    pub default_session: std::sync::Weak<crate::handler::BrowserSession>,
    pub default_port: u16,
}

impl UiFace {
    pub(crate) fn new(
        registry: Arc<crate::handler::chrome_instance::registry::Registry>,
        default_session: std::sync::Weak<crate::handler::BrowserSession>,
        default_port: u16,
        leases: std::sync::Arc<lease::UiLeases>,
    ) -> Self {
        Self { hub: UiHub::default(), leases, registry, default_session, default_port }
    }

    /// 实例解析（复刻 McpHandler::session 的懒注册：default 不在册时按
    /// `Instance limit reached` 判例同款路径补注册）。
    pub(crate) async fn resolve_session(
        &self,
        id: Option<String>,
    ) -> Result<Arc<crate::handler::BrowserSession>, String> {
        let id = id.unwrap_or_else(|| "default".to_string());
        if let Some(session) = self.registry.get_session(&id) {
            return Ok(session);
        }
        if id == "default" {
            let default_session = self
                .default_session
                .upgrade()
                .ok_or("default session 已释放（McpHandler 不在——内部错误）")?;
            let default_features = {
                let mgr = default_session.chrome_manager.lock().await;
                mgr.features().iter().map(|f| f.as_name().to_string()).collect::<Vec<_>>()
            };
            let desc = crate::handler::chrome_instance::registry::InstanceDescriptor::default_instance(
                self.default_port,
                default_features,
            );
            self.registry
                .add_session(desc, default_session.clone())
                .map_err(|e| format!("Failed to register default session: {e}"))?;
            return Ok(default_session);
        }
        let available: Vec<_> =
            self.registry.list_descriptors().into_iter().map(|d| d.id).collect();
        Err(format!(
            "实例 {id} 不存在;在册: {}",
            available.join(", ")
        ))
    }
}

/// 一帧画面（watch 载荷：jpeg base64 + 元数据，latest-frame-wins）。
#[derive(Debug, Clone)]
pub(crate) struct FrameMsg {
    /// jpeg 的 base64（CDP data 字段原样）
    pub data: String,
    /// 事件 params 原样（deviceWidth/Height 等坐标换算用）
    pub metadata: serde_json::Value,
}

/// 单 (实例, tab) 的旁路流：第二连接 + screencast + 输入。
pub(crate) struct UiStream {
    tab: Tab,
    frame_tx: watch::Sender<Option<FrameMsg>>,
    /// 在线 /ui 客户端数（归零即撤旁路流）
    clients: AtomicU64,
}

impl UiStream {
    /// 独立 BrowserClient 连 `debug_addr` 后 attach 目标 tab。
    pub(crate) async fn attach(debug_addr: &str, target_id: &str) -> Result<Self, String> {
        let browser = BrowserClient::connect(debug_addr, Duration::from_secs(10))
            .await
            .map_err(|e| format!("旁路连接 {debug_addr} 失败: {e}"))?;
        let tab = browser
            .attach(target_id)
            .await
            .map_err(|e| format!("attach tab {target_id} 失败: {e}"))?;
        let (frame_tx, _) = watch::channel(None);
        Ok(Self { tab, frame_tx, clients: AtomicU64::new(0) })
    }

    /// /ui 客户端计数（AttachGuard 增减；归零撤流）。
    pub(crate) fn client_add(&self) {
        self.clients.fetch_add(1, Ordering::SeqCst);
    }
    pub(crate) fn client_remove(&self) {
        self.clients.fetch_sub(1, Ordering::SeqCst);
    }
    pub(crate) fn client_count(&self) -> u64 {
        self.clients.load(Ordering::SeqCst)
    }

    /// 启动 screencast：先 activate（后台 tab 不出帧判例），再帧循环。
    /// `every_n`：每 N 帧取一（per-client maxFps 由 watch 消费端限，这里
    /// 控源头产出率）。
    pub(crate) async fn start(&self, every_n: Option<i64>) -> Result<(), String> {
        self.tab
            .activate()
            .await
            .map_err(|e| format!("activate tab 失败: {e}"))?;
        self.tab
            .send_raw_command(
                "Page.startScreencast",
                serde_json::json!({
                    "format": "jpeg", "quality": 70,
                    "maxWidth": 1280, "maxHeight": 720,
                    "everyNthFrame": every_n.unwrap_or(1),
                }),
            )
            .await
            .map_err(|e| format!("startScreencast 失败: {e}"))?;
        // 帧循环：screencastFrame → watch 槽 + 即收即 ack
        let tab = self.tab.clone();
        let frame_tx = self.frame_tx.clone();
        tokio::spawn(async move {
            use futures_util::StreamExt;
            let mut events = tab.on_domain("Page");
            while let Some(Ok(ev)) = events.next().await {
                let Some("Page.screencastFrame") = ev.method.as_deref() else {
                    continue;
                };
                let Some(params) = ev.params.clone() else { continue };
                // ack 的 sessionId = 流会话 id（事件 params.sessionId，非帧号）
                let _ = tab.send_raw_command_no_reply(
                    "Page.screencastFrameAck",
                    serde_json::json!({ "sessionId": params["sessionId"] }),
                );
                let msg = FrameMsg {
                    data: params["data"].as_str().unwrap_or_default().to_owned(),
                    metadata: params["metadata"].clone(),
                };
                let _ = frame_tx.send_replace(Some(msg));
            }
            // 事件流断（连接死/会话终）：帧槽清空，客户端显示断流
            frame_tx.send_replace(None);
        });
        Ok(())
    }

    /// 停流（连接 drop 即随终；显式 stopScreencast 让浏览器侧也收）。
    pub(crate) async fn stop(&self) {
        let _ = self
            .tab
            .send_raw_command_no_reply("Page.stopScreencast", serde_json::json!({}));
    }

    /// 订阅最新帧（每个 WS 客户端一个 receiver，自行限速）。
    pub(crate) fn subscribe(&self) -> watch::Receiver<Option<FrameMsg>> {
        self.frame_tx.subscribe()
    }

    /// 网页端输入事件 → `Input.dispatch*`（no_reply 保序）。
    /// 坐标已按 deviceWidth÷naturalWidth 换算成 CSS 视口值（客户端做，
    /// 服务端不重算——两套坐标知识不进服务器）。
    pub(crate) fn dispatch_input(&self, ev: &UiInput) -> Result<(), String> {
        let (method, params) = ev.to_cdp()?;
        self.tab
            .send_raw_command_no_reply(&method, params)
            .map_err(|e| format!("input dispatch 失败: {e}"))
    }
}

/// 网页端回传的输入事件（/ui 客户端 → WS → 这里）。
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum UiInput {
    /// mousePressed / mouseReleased / mouseMoved / mouseWheel
    Mouse {
        action: String,
        x: f64,
        y: f64,
        #[serde(default)]
        button: Option<String>,
        #[serde(default)]
        buttons: i64,
        #[serde(default)]
        click_count: Option<i64>,
        #[serde(default)]
        delta_x: Option<f64>,
        #[serde(default)]
        delta_y: Option<f64>,
        #[serde(default)]
        modifiers: Option<i64>,
    },
    /// keyDown / keyUp（rawKey 用 text=空；可打印键 text 带 char）
    Key {
        action: String,
        #[serde(default)]
        key: Option<String>,
        #[serde(default)]
        code: Option<String>,
        #[serde(default)]
        text: Option<String>,
        #[serde(default)]
        modifiers: Option<i64>,
    },
    /// 文本提交（中文 IME 走这条——dispatchKeyEvent 逐键合成对输入法不友好）
    InsertText { text: String },
}

impl UiInput {
    /// → (CDP 方法, params)
    fn to_cdp(&self) -> Result<(String, serde_json::Value), String> {
        match self {
            UiInput::Mouse { action, x, y, button, buttons, click_count, delta_x, delta_y, modifiers } => {
                // mousePressed/mouseReleased/mouseMoved/mouseWheel 全走同一个
                // CDP 方法，action 进 params.type（判例：dispatchMouseEvent 是
                // 常量方法名，不是 Input.dispatch{action} 拼接）
                match action.as_str() {
                    "mousePressed" | "mouseReleased" | "mouseMoved" | "mouseWheel" => {}
                    other => return Err(format!("未知 mouse action: {other}")),
                }
                let method = "Input.dispatchMouseEvent".to_owned();
                let mut p = serde_json::json!({
                    "type": action, "x": x, "y": y,
                    "button": button.clone().unwrap_or_else(|| "none".into()),
                    "buttons": buttons,
                });
                if let Some(c) = click_count { p["clickCount"] = (*c).into(); }
                if let Some(dx) = delta_x { p["deltaX"] = (*dx).into(); }
                if let Some(dy) = delta_y { p["deltaY"] = (*dy).into(); }
                if let Some(m) = modifiers { p["modifiers"] = (*m).into(); }
                Ok((method, p))
            }
            UiInput::Key { action, key, code, text, modifiers } => {
                // keyDown/keyUp/rawKeyDown 全走 Input.dispatchKeyEvent（同上
                // 判例：常量方法名，action 进 params.type）
                match action.as_str() {
                    "keyDown" | "keyUp" | "rawKeyDown" => {}
                    other => return Err(format!("未知 key action: {other}")),
                }
                let method = "Input.dispatchKeyEvent".to_owned();
                let mut p = serde_json::json!({ "type": action });
                if let Some(k) = key { p["key"] = k.clone().into(); }
                if let Some(c) = code { p["code"] = c.clone().into(); }
                if let Some(t) = text { p["text"] = t.clone().into(); }
                if let Some(m) = modifiers { p["modifiers"] = (*m).into(); }
                Ok((method, p))
            }
            UiInput::InsertText { text } => {
                Ok(("Input.insertText".into(), serde_json::json!({ "text": text })))
            }
        }
    }
}

/// 实例级 UiStream 注册表（每 (instance, tab) 一条旁路流）。
#[derive(Default)]
pub(crate) struct UiHub {
    streams: Mutex<HashMap<(String, String), Arc<UiStream>>>,
}

impl UiHub {
    /// 取或建旁路流。`debug_addr` 由调用方从 ChromeManager 解析
    /// （get_port → 127.0.0.1:port）。
    pub(crate) async fn get_or_attach(
        &self,
        instance: &str,
        tab_id: &str,
        target_id: &str,
        debug_addr: &str,
    ) -> Result<Arc<UiStream>, String> {
        let key = (instance.to_owned(), tab_id.to_owned());
        let mut map = self.streams.lock().await;
        if let Some(existing) = map.get(&key) {
            return Ok(existing.clone());
        }
        let stream = Arc::new(UiStream::attach(debug_addr, target_id).await?);
        map.insert(key, stream.clone());
        Ok(stream)
    }

    /// 流随断连清理（WS 全断时调用）。
    pub(crate) async fn remove(&self, instance: &str, tab_id: &str) {
        let key = (instance.to_owned(), tab_id.to_owned());
        let stream = self.streams.lock().await.remove(&key);
        if let Some(s) = stream {
            s.stop().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_input_maps_to_dispatch_key_event() {
        let ev = UiInput::Key {
            action: "keyDown".into(),
            key: Some("a".into()),
            code: Some("KeyA".into()),
            text: Some("a".into()),
            modifiers: None,
        };
        let (method, params) = ev.to_cdp().unwrap();
        assert_eq!(method, "Input.dispatchKeyEvent");
        assert_eq!(params["type"], "keyDown");
        assert_eq!(params["key"], "a");
    }

    #[test]
    fn mouse_input_maps_to_dispatch_method() {
        let ev = UiInput::Mouse {
            action: "mousePressed".into(),
            x: 10.0,
            y: 20.0,
            button: Some("left".into()),
            buttons: 1,
            click_count: Some(1),
            delta_x: None,
            delta_y: None,
            modifiers: None,
        };
        let (method, params) = ev.to_cdp().unwrap();
        assert_eq!(method, "Input.dispatchMouseEvent");
        assert_eq!(params["type"], "mousePressed");
        assert_eq!(params["button"], "left");
        assert_eq!(params["clickCount"], 1);
    }

    #[test]
    fn drag_must_carry_buttons_bit() {
        // 拖拽判例：mouseMoved 必须带 buttons 位（left=1），否则页面丢拖拽态
        let ev = UiInput::Mouse {
            action: "mouseMoved".into(),
            x: 15.0,
            y: 25.0,
            button: None,
            buttons: 1,
            click_count: None,
            delta_x: None,
            delta_y: None,
            modifiers: None,
        };
        let (_, params) = ev.to_cdp().unwrap();
        assert_eq!(params["buttons"], 1);
    }

    #[test]
    fn unknown_action_rejected() {
        let ev = UiInput::Mouse {
            action: "teleport".into(),
            x: 0.0,
            y: 0.0,
            button: None,
            buttons: 0,
            click_count: None,
            delta_x: None,
            delta_y: None,
            modifiers: None,
        };
        assert!(ev.to_cdp().is_err());
    }

    #[test]
    fn insert_text_for_ime() {
        let ev = UiInput::InsertText { text: "中文输入".into() };
        let (method, params) = ev.to_cdp().unwrap();
        assert_eq!(method, "Input.insertText");
        assert_eq!(params["text"], "中文输入");
    }
}

impl UiStream {
    /// 地址栏导航：旁路连接上 Page.navigate（人工主动导航，持锁场景）。
    pub(crate) async fn navigate(&self, url: &str) -> Result<String, String> {
        let reply = self
            .tab
            .send_raw_command("Page.navigate", serde_json::json!({ "url": url }))
            .await
            .map_err(|e| format!("Page.navigate 失败: {e}"))?;
        if let Some(err) = reply.error {
            return Err(format!("Page.navigate 被拒: {err}"));
        }
        Ok(url.to_owned())
    }

    /// 历史跳转（地址栏 ‹ ›）：back=-1 / forward=+1。
    pub(crate) async fn history(&self, dir: i32) -> Result<(), String> {
        let reply = self
            .tab
            .send_raw_command("Page.getNavigationHistory", serde_json::json!({}))
            .await
            .map_err(|e| format!("getNavigationHistory 失败: {e}"))?;
        let value = reply.result.ok_or("getNavigationHistory 无结果")?;
        let index = value["currentIndex"].as_i64().ok_or("currentIndex 缺失")?;
        let target = index + dir as i64;
        if target < 0 {
            return Err("已是最早一页".into());
        }
        self.tab
            .send_raw_command(
                "Page.navigateToHistoryEntry",
                serde_json::json!({ "entryId": value["entries"][target as usize]["id"] }),
            )
            .await
            .map_err(|e| format!("navigateToHistoryEntry 失败: {e}"))?;
        Ok(())
    }
}
