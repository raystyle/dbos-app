//! hvperv:管道形态本地桥(先例:chrome-pipe-proxy「daemon 持单管道对外伪装
//! /json/version HTTP+WS」模型)。
//!
//! Chrome 管道态不开任何 TCP 调试端口(服务形态的 9333/9222 都没有)——CDP
//! 只走两条匿名管道。cdp-browser-lite 的客户端只会连 `host:port`(GET
//! /json/version、/json/list,再 WS),所以本桥在 127.0.0.1 上起一个迷你
//! 端点把它翻译回管道:
//!
//! - `GET /json/version` → 桥内部经管道 `Browser.getVersion` 后合成
//! - `GET /json/list` → 桥内部 `Target.getTargets` 后合成(page 目标)
//! - `GET /devtools/browser/<token>`(WS) → 消息原样进管道(浏览器级)
//! - `GET /devtools/page/<targetId>`(WS) → 建连时桥内部
//!   `Target.attachToTarget`(flatten)拿 sessionId;此后该连接每条消息注入
//!   sessionId 再进管道,回来时剥掉(上游 per-page WS 端点的线上语义)
//!
//! 多连接复用:管道是单客户端通道,每条 WS 的 JSON-RPC id 改写为
//! `(conn << 32) | id` 全局唯一,回包按高位路由还原;事件按 sessionId 路由
//! 到属主连接。桥随本进程死 → 管道句柄关 → Chrome 自退(断管即关,S005)。

use serde_json::{Value, json};
use std::collections::HashMap;
use std::io::{PipeReader, PipeWriter};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

/// 一条 WS 连接的形态。
#[derive(Debug, Clone)]
enum ConnKind {
    /// 浏览器级(/devtools/browser/…):sessionId 原样上/下线。
    Browser,
    /// 页级(/devtools/page/<targetId>):下行注入、上行剥除 sessionId。
    Page(String),
}

struct Conn {
    kind: ConnKind,
    out: mpsc::UnboundedSender<Message>,
}

struct BridgeState {
    /// 管道写端(独立写线程持有,避免阻塞写占 tokio 池)。
    write_tx: std::sync::mpsc::SyncSender<String>,
    /// 回包路由:mapped id → (conn, 原始 id)。
    routes: Mutex<HashMap<u64, (u64, u64)>>,
    /// 桥内部调用(conn 0)的挂起响应。
    internal: Mutex<HashMap<u64, oneshot::Sender<Value>>>,
    /// sessionId → 属主连接。
    sessions: Mutex<HashMap<String, u64>>,
    /// targetId → sessionId(页级端点建连后的绑定)。
    target_sessions: Mutex<HashMap<String, String>>,
    conns: Mutex<HashMap<u64, Conn>>,
    next_conn: AtomicU64,
    next_pipe_id: AtomicU64,
    shutting_down: AtomicBool,
    /// 管道已断(写线程断管或读泵 EOF):入口 fail-fast,挂起调用立即报错
    /// (补课③:puppeteer fail-fast 语义——旧形态客户端只会静默等到超时)。
    broken: AtomicBool,
}

/// 起好的桥:本地端口(cdp-lite attach 到它)。
pub(crate) struct PipeBridge {
    pub port: u16,
    state: Arc<BridgeState>,
}

impl PipeBridge {
    /// 起 TCP 桥:`write` 为往 Chrome 写的管道端;`read` 为 Chrome 写出的
    /// 管道端(所有权移入读泵线程)。
    ///
    /// # Errors
    ///
    /// 绑定 127.0.0.1 失败(端口耗尽)或线程起不来。
    pub(crate) fn start(read: PipeReader, write: PipeWriter) -> Result<Self, String> {
        // 写线程:sync channel 缓冲 256,阻塞写在游离线程(对端不读时卡)
        let (write_tx, write_rx) = std::sync::mpsc::sync_channel::<String>(256);
        let mut write = write;
        let state_for_writer = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer_flag = state_for_writer.clone();
        std::thread::Builder::new()
            .name("bcm-pipe-write".into())
            .spawn(move || {
                for msg in write_rx {
                    if crate::util::chrome_pipe::write_frame(&mut write, &msg).is_err() {
                        // 管道断:浏览器没了——置 broken,入口立刻拒新命令
                        writer_flag.store(true, Ordering::SeqCst);
                        break;
                    }
                }
            })
            .map_err(|e| format!("pipe write thread: {e}"))?;

        let state = Arc::new(BridgeState {
            write_tx,
            routes: Mutex::new(HashMap::new()),
            internal: Mutex::new(HashMap::new()),
            sessions: Mutex::new(HashMap::new()),
            target_sessions: Mutex::new(HashMap::new()),
            conns: Mutex::new(HashMap::new()),
            next_conn: AtomicU64::new(1), // 0 保留给桥内部
            next_pipe_id: AtomicU64::new(1),
            shutting_down: AtomicBool::new(false),
            broken: AtomicBool::new(false),
        });
        // 写线程的 broken 旗插到共享 state(两个 AtomicBool 单调只置位,等价)
        {
            let st = state.clone();
            std::thread::spawn(move || {
                loop {
                    if state_for_writer.load(Ordering::SeqCst) {
                        st.mark_broken();
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(200));
                }
            });
        }

        // 分发线程:管道帧 → 路由(必须先于 ready 门:回包靠它投递)。
        // std 线程 + std channel,与 tokio runtime 解耦——ready 门会同步
        // 阻塞调用线程 45s,若分发也在同一 runtime,冷启动窗口里回包会
        // 被饿死(实测:回包进了泵,分发没跑)。
        let (frame_tx, frame_rx) = std::sync::mpsc::channel::<Vec<u8>>();
        let st = state.clone();
        std::thread::Builder::new()
            .name("bcm-pipe-dispatch".into())
            .spawn(move || {
                for bytes in frame_rx {
                    st.route_frame(&bytes);
                }
            })
            .map_err(|e| format!("pipe dispatch thread: {e}"))?;

        // 读泵:管道 → 分发通道(游离线程,EOF 即断管;必须先于 ready 门)。
        // EOF = 浏览器没了 → mark_broken(pending 全拒,WS 客户端立刻看到)。
        crate::util::chrome_pipe::pump_frames_with_eof(
            read,
            {
                let tx = frame_tx.clone();
                move |frame: &[u8]| {
                    let _ = tx.send(frame.to_vec());
                }
            },
            {
                let st_eof = state.clone();
                move || {
                    st_eof.mark_broken();
                }
            },
        )?;

        let port = {
            let rt = tokio::runtime::Handle::try_current()
                .map_err(|e| format!("pipe bridge needs a tokio runtime: {e}"))?;
            let st2 = state.clone();
            let (port_tx, port_rx) = std::sync::mpsc::channel::<u16>();
            std::thread::Builder::new()
                .name("bcm-bridge-accept".into())
                .spawn(move || {
                    let _ = rt.block_on(async move {
                        let listener = TcpListener::bind("127.0.0.1:0")
                            .await
                            .map_err(|e| format!("bridge bind: {e}"))?;
                        let port = listener
                            .local_addr()
                            .map_err(|e| format!("bridge local_addr: {e}"))?
                            .port();
                        let _ = port_tx.send(port);
                        loop {
                            let Ok((stream, _)) = listener.accept().await else {
                                break;
                            };
                            let st = st2.clone();
                            tokio::spawn(async move {
                                if let Err(e) = serve(stream, st, port).await {
                                    tracing::debug!(error = %e, "bridge connection ended");
                                }
                            });
                        }
                        Ok::<(), String>(())
                    });
                })
                .map_err(|e| format!("bridge accept thread: {e}"))?;
            port_rx
                .recv_timeout(Duration::from_secs(5))
                .map_err(|e| format!("bridge bind wait: {e}"))?
        };

        // Chrome 就绪门:管道上第一条回包(桥内部 getTargets——pipe-smoke
        // 实证在管道上可通)证明浏览器的 pipe handler 已活——cdp-lite 的
        // connect_timeout(10s)容不下 Chrome 冷启动,先在此等到位再放行。
        // 必须在全链路(写线程/分发/读泵/accept)就绪之后:回包靠读泵+分发投递。
        // Handle 在本线程(async 上下文)取好再 move 进线程:block_on 要在
        // runtime 外的线程上跑(在 runtime 线程内 block_on 会 panic)。
        let rt = tokio::runtime::Handle::try_current()
            .map_err(|e| format!("pipe bridge needs a tokio runtime: {e}"))?;
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<()>();
        let st_ready = state.clone();
        std::thread::Builder::new()
            .name("bcm-pipe-ready".into())
            .spawn(move || {
                let _ = rt.block_on(async move {
                    for _ in 0..60 {
                        if st_ready.call("Target.getTargets", json!({})).await.is_ok() {
                            let _ = ready_tx.send(());
                            return;
                        }
                        tokio::time::sleep(Duration::from_millis(500)).await;
                    }
                });
            })
            .map_err(|e| format!("pipe ready thread: {e}"))?;
        ready_rx
            .recv_timeout(Duration::from_secs(45))
            .map_err(|_| "Chrome did not answer over the pipe within 45s".to_string())?;

        Ok(Self { port, state })
    }
}

impl BridgeState {
    /// 管道帧路由:回包(id)按映射还原;事件按 sessionId 路由。
    /// conn 0 = 桥内部调用:internal 表以**原始 id** 为键(routes 表里
    /// 根本没有它——不能因未命中就把 id 抹零)。
    fn route_frame(&self, bytes: &[u8]) {
        let Ok(mut msg) = serde_json::from_slice::<Value>(bytes) else {
            return; // 非 JSON 帧(CBOR 模式未启用)丢弃
        };
        if let Some(id) = msg.get("id").and_then(Value::as_u64) {
            let routed = {
                let mut routes = self.routes.lock().unwrap();
                routes.remove(&id)
            };
            match routed {
                None => {
                    // 桥内部调用的回包:原始 id 直接是键
                    let slot = self.internal.lock().unwrap().remove(&id);
                    if let Some(tx) = slot {
                        let _ = tx.send(msg);
                    }
                }
                Some((conn, orig)) => {
                    msg["id"] = json!(orig);
                    let out = {
                        let conns = self.conns.lock().unwrap();
                        conns.get(&conn).map(|c| (c.out.clone(), c.kind.clone()))
                    };
                    if let Some((out, kind)) = out {
                        let payload = strip_if_page(&mut msg, &kind);
                        let _ = out.send(Message::Text(payload.into()));
                    }
                }
            }
            return;
        }
        // 事件:sessionId → 属主连接(页级剥、浏览器级原样)。属主缺席
        // (浏览器级客户端自己 attachToTarget 的 session,桥不登记)时广播
        // 给全部浏览器级连接(原样带 sessionId——BrowserClient 靠它区分 tab);
        // 无 sessionId 的 browser 级事件同样广播。
        let session = msg
            .get("sessionId")
            .and_then(Value::as_str)
            .map(str::to_string);
        let owner = session
            .as_ref()
            .and_then(|sid| self.sessions.lock().unwrap().get(sid).copied());
        match owner {
            Some(owner) => {
                let out = {
                    let conns = self.conns.lock().unwrap();
                    conns.get(&owner).map(|c| (c.out.clone(), c.kind.clone()))
                };
                if let Some((out, kind)) = out {
                    let payload = strip_if_page(&mut msg, &kind);
                    let _ = out.send(Message::Text(payload.into()));
                }
            }
            None => {
                let conns = self.conns.lock().unwrap();
                for c in conns.values() {
                    if matches!(c.kind, ConnKind::Browser) {
                        let _ = c.out.send(Message::Text(
                            String::from_utf8_lossy(bytes).into_owned().into(),
                        ));
                    }
                }
            }
        }
    }

    /// 一条 WS 消息进管道:id 改写,页级注入 sessionId。
    ///
    /// id 映射:管道上的 id 空间是**每连接独立**的(conn 自己的小 id 序列,
    /// 1、2、3…),回包按「当前投递中的 conn」+原 id 还原——上游 pipe
    /// handler 对大数字 id 不作答(实测 4294967297 无回包),`(conn<<32)|id`
    /// 位打包形态在此引擎上不可用。
    fn forward_to_pipe(&self, conn: u64, kind: &ConnKind, text: &str) {
        if self.broken.load(Ordering::SeqCst) {
            // fail-fast:浏览器没了,丢弃并让 WS 断连暴露给客户端(而非静默等超时)
            tracing::warn!(conn, "dropping WS command: pipe broken");
            return;
        }
        let Ok(mut msg) = serde_json::from_str::<Value>(text) else {
            return;
        };
        let orig = msg.get("id").and_then(Value::as_u64);
        if let Some(orig) = orig {
            let mapped = self.next_pipe_id.fetch_add(1, Ordering::Relaxed);
            self.routes.lock().unwrap().insert(mapped, (conn, orig));
            msg["id"] = json!(mapped);
        }
        if let ConnKind::Page(target) = kind {
            let sid = self.target_sessions.lock().unwrap().get(target).cloned();
            if let Some(sid) = sid {
                msg["sessionId"] = json!(sid);
            }
        }
        let payload = serde_json::to_string(&msg).unwrap_or_default();
        let _ = self.write_tx.try_send(payload); // 满时丢弃(命令超时在客户端侧暴露)
    }

    /// 桥内部 CDP 调用:等回包(带超时——Chrome 起来前命令在管道缓冲,
    /// 起来后作答)。与客户端命令共用 `next_pipe_id` 小 id 空间。
    async fn call(&self, method: &str, params: Value) -> Result<Value, String> {
        if self.broken.load(Ordering::SeqCst) {
            return Err(format!("{method}: pipe is broken (browser gone)"));
        }
        let id = self.next_pipe_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.internal.lock().unwrap().insert(id, tx);
        let msg = json!({"id": id, "method": method, "params": params});
        let payload = serde_json::to_string(&msg).map_err(|e| e.to_string())?;
        if self.write_tx.try_send(payload).is_err() {
            // 写通道满或写线程已死:入表回滚 + fail-fast
            self.internal.lock().unwrap().remove(&id);
            return Err(format!("{method}: pipe write channel unavailable"));
        }
        match tokio::time::timeout(Duration::from_secs(20), rx).await {
            Ok(Ok(reply)) => Ok(reply),
            _ => Err(format!("{method} timed out over the pipe")),
        }
    }

    /// 管道断(写线程断管/读泵 EOF):置 broken、拒掉全部挂起内部调用
    /// (puppeteer Connection.#onClose 语义——pending 全 reject,客户端不挂)。
    fn mark_broken(&self) {
        self.broken.store(true, Ordering::SeqCst);
        let pending: Vec<oneshot::Sender<Value>> = self
            .internal
            .lock()
            .unwrap()
            .drain()
            .map(|(_, v)| v)
            .collect();
        for tx in pending {
            let _ = tx.send(json!({"error": {"message": "pipe broken (browser gone)"}}));
        }
    }
}

/// 页级连接剥 sessionId(上游 per-page WS 的线上语义);浏览器级原样。
fn strip_if_page(msg: &mut Value, kind: &ConnKind) -> String {
    if matches!(kind, ConnKind::Page(_)) {
        if let Some(map) = msg.as_object_mut() {
            map.remove("sessionId");
        }
    }
    serde_json::to_string(msg).unwrap_or_default()
}

/// 先回放 `prefix`(已消费的请求头)再透传 `inner` 的流:WS 握手需要完整
/// 请求,而 serve 已把头部读掉判路径。
struct PrefixedStream {
    prefix: Vec<u8>,
    pos: usize,
    inner: TcpStream,
}

impl AsyncRead for PrefixedStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        if self.pos < self.prefix.len() {
            let n = (self.prefix.len() - self.pos).min(buf.remaining());
            buf.put_slice(&self.prefix[self.pos..self.pos + n]);
            self.pos += n;
            return std::task::Poll::Ready(Ok(()));
        }
        std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for PrefixedStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
    }
    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// 一条进来的 TCP 连接:读完整请求头(消费),按路径分流。
async fn serve(mut stream: TcpStream, state: Arc<BridgeState>, port: u16) -> Result<(), String> {
    // 读到头部末尾(\r\n\r\n):HTTP 分支要应答后干净关闭(peek 不消费会让
    // 内核缓冲留未读数据,drop 时 Windows 发 RST——cdp-lite 读不到响应);
    // WS 分支把已消费的头部经 [`PrefixedStream`] 回放给 tungstenite 握手。
    let mut head = Vec::new();
    let mut chunk = [0u8; 1024];
    let head_end = loop {
        if let Some(pos) = head.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        if head.len() > 16384 {
            return Err("request head too long".into());
        }
        let n = stream.read(&mut chunk).await.map_err(|e| e.to_string())?;
        if n == 0 {
            return Err("connection closed before the request head".into());
        }
        head.extend_from_slice(&chunk[..n]);
    };
    let head_text = String::from_utf8_lossy(&head[..head_end]).into_owned();
    let path = head_text
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .unwrap_or("")
        .to_string();

    if path == "/json/version" || path == "/json/list" {
        let body = if path == "/json/version" {
            state.version_body(port).await?
        } else {
            state.list_body(port).await?
        };
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        use tokio::io::AsyncWriteExt;
        stream
            .write_all(resp.as_bytes())
            .await
            .map_err(|e| e.to_string())?;
        stream
            .write_all(body.as_slice())
            .await
            .map_err(|e| e.to_string())?;
        stream.flush().await.map_err(|e| e.to_string())?;
        return Ok(());
    }

    // WS:头部已消费,回放给 tungstenite 再接续原流
    let kind = if let Some(target) = path.strip_prefix("/devtools/page/") {
        ConnKind::Page(target.to_string())
    } else {
        ConnKind::Browser
    };
    let replay = PrefixedStream {
        prefix: head,
        pos: 0,
        inner: stream,
    };
    let ws = tokio_tungstenite::accept_hdr_async(replay, |req: &Request, resp: Response| {
        let _ = req; // 路径已从请求头取到
        Ok(resp)
    })
    .await
    .map_err(|e| format!("ws handshake: {e}"))?;

    let conn_id = state.next_conn.fetch_add(1, Ordering::Relaxed);
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Message>();

    // 页级连接:先 attachToTarget 拿 sessionId,再注册连接——握手完成到
    // 注册之间到达的命令会因缺 sessionId 映射被当成 browser-session
    // 消息(事件/回包全丢)。attach 成功后一切就绪才放行 reader。
    if let ConnKind::Page(target) = &kind {
        match state
            .call(
                "Target.attachToTarget",
                json!({"targetId": target, "flatten": true}),
            )
            .await
        {
            Ok(reply) => {
                if let Some(sid) = reply.pointer("/result/sessionId").and_then(Value::as_str) {
                    let sid = sid.to_string();
                    state.sessions.lock().unwrap().insert(sid.clone(), conn_id);
                    state
                        .target_sessions
                        .lock()
                        .unwrap()
                        .insert(target.clone(), sid);
                }
            }
            Err(e) => {
                return Err(format!("attachToTarget({target}): {e}"));
            }
        }
    }

    state.conns.lock().unwrap().insert(
        conn_id,
        Conn {
            kind: kind.clone(),
            out: out_tx,
        },
    );

    let (mut ws_sink, mut ws_source) = futures_util::StreamExt::split(ws);
    let st = state.clone();
    let cid = conn_id;
    let kind2 = kind.clone();
    let reader = async move {
        use futures_util::StreamExt;
        while let Some(Ok(msg)) = ws_source.next().await {
            if let Message::Text(text) = msg {
                st.forward_to_pipe(cid, &kind2, &text);
            }
        }
    };
    let writer = async move {
        use futures_util::SinkExt;
        while let Some(msg) = out_rx.recv().await {
            if ws_sink.send(msg).await.is_err() {
                break;
            }
        }
    };
    tokio::select! {
        _ = reader => {},
        _ = writer => {},
    }
    // 连接收尾:清本连接的会话绑定(浏览器级连接的多 session 交还浏览器自身)
    if let ConnKind::Page(target) = &kind {
        let sid = state.target_sessions.lock().unwrap().remove(target);
        if let Some(sid) = sid {
            state.sessions.lock().unwrap().remove(&sid);
        }
    }
    state.conns.lock().unwrap().remove(&conn_id);
    let mut routes = state.routes.lock().unwrap();
    routes.retain(|_, (c, _)| *c != conn_id);
    Ok(())
}

impl BridgeState {
    /// `/json/version` 响应体:合成字段。先例(mimkorn/chrome-pipe-proxy)
    /// 用 `Browser.getVersion` 回填,但实测 clean-chrome 的 pipe handler
    /// 不应答该命令(应答面是 `Target.*`);回填会把每次 /json/version
    /// 拖进 20s 超时。产品名固定,attach 语义不依赖它。
    async fn version_body(&self, port: u16) -> Result<Vec<u8>, String> {
        let body = json!({
            "Browser": "Chrome",
            "Protocol-Version": "1.3",
            "User-Agent": "Chrome",
            "V8": "",
            "webSocketDebuggerUrl": format!("ws://127.0.0.1:{port}/devtools/browser/bcm-pipe"),
        });
        serde_json::to_vec(&body).map_err(|e| e.to_string())
    }

    /// `/json/list` 响应体:Target.getTargets 的 page 目标(cdp-lite 的
    /// CdpClient::new 从这里挑页级端点)。
    async fn list_body(&self, port: u16) -> Result<Vec<u8>, String> {
        let reply = self.call("Target.getTargets", json!({})).await?;
        let empty = Vec::new();
        let targets = reply
            .pointer("/result/targetInfos")
            .and_then(Value::as_array)
            .unwrap_or(&empty);
        let pages: Vec<Value> = targets
            .iter()
            .filter(|t| t.get("type").and_then(Value::as_str) == Some("page"))
            .map(|t| {
                let id = t.get("targetId").and_then(Value::as_str).unwrap_or("");
                let url = t.get("url").and_then(Value::as_str).unwrap_or("");
                let title = t.get("title").and_then(Value::as_str).unwrap_or(url);
                json!({
                    "description": "",
                    "devtoolsFrontendUrl": "",
                    "id": id,
                    "title": title,
                    "type": "page",
                    "url": url,
                    "webSocketDebuggerUrl": format!("ws://127.0.0.1:{port}/devtools/page/{id}"),
                })
            })
            .collect();
        serde_json::to_vec(&pages).map_err(|e| e.to_string())
    }
}

impl Drop for PipeBridge {
    fn drop(&mut self) {
        // 显式停机信号(写线程随 sync channel 关闭退出;管道句柄由各持有方
        // Drop 关闭 → Chrome 断管自退)
        self.state.shutting_down.store(true, Ordering::SeqCst);
    }
}
