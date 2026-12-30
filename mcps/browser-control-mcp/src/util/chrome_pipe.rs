//! hvperv:Chrome 管道调试形态(`--remote-debugging-pipe` 家族)的底座。
//!
//! 契约(clean-chrome S005 / ADR-0006,上游 content/browser/devtools):
//! 启动器建两条匿名管道,把「子读端,子写端」经
//! `--remote-debugging-io-pipes=<in>,<out>`(Windows 十进制句柄)传入;协议
//! ASCIIZ(NUL 分隔 JSON);**断管即关浏览器**(`CloseBrowserSoon`)——服务
//! 死亡管道句柄随进程消失,Chrome 自退,零孤儿。
//!
//! 先例:browse_rs `crates/cdp/src/{pipe.rs,spawn.rs}`(Rust Windows 形态)、
//! kopuz `daemon/server/src/cookies/cdp.rs`(std::io::pipe + SetHandleInformation
//! + 双开关)、chromedp `pipe.go`(ASCIIZ 帧语义)、clean-chrome
//! `tools/pipe-smoke.py`(Windows io-pipes 契约实证)。
//!
//! 句柄传递用 `std::io::pipe()`(Rust 1.87+)+ raw handle 值:spawn 后子进程
//! 持继承副本,我方保留 `PipeReader/PipeWriter` 所有权——它们 Drop 时关我方
//! 句柄,Chrome 读端见 EOF 自退(断管即关)。

#![expect(
    unsafe_code,
    reason = "SetHandleInformation FFI: no safe alternative; mirrors kopuz/browse_rs pipe precedents"
)]

use std::io::{PipeReader, PipeWriter};
use std::path::Path;

/// 我方持有的一台管道 Chrome:Chrome 写出的读端 + 往 Chrome 写的写端。
pub(crate) struct PipeChrome {
    /// 我方读端:Chrome 写出的字节流(ASCIIZ 帧)。
    pub(crate) read: PipeReader,
    /// 我方写端:往 Chrome 写的字节流(ASCIIZ 帧)。
    pub(crate) write: PipeWriter,
    /// Chrome 主进程 pid(Job Object / 强杀兜底用)。
    pub(crate) pid: u32,
}

/// 建两条匿名管道并标子端可继承:`((子读端, 我方写端), (我方读端, 子写端))`。
/// std::io::pipe() 返回 (reader, writer)。
fn pipe_pair() -> Result<((PipeReader, PipeWriter), (PipeReader, PipeWriter)), String> {
    let (child_read, our_write) = std::io::pipe().map_err(|e| format!("pipe(in): {e}"))?;
    let (our_read, child_write) = std::io::pipe().map_err(|e| format!("pipe(out): {e}"))?;
    Ok(((child_read, our_write), (our_read, child_write)))
}

#[cfg(windows)]
fn raw_handle(h: &PipeReader) -> usize {
    use std::os::windows::io::AsRawHandle;
    h.as_raw_handle() as usize
}

#[cfg(windows)]
fn raw_handle_writer(h: &PipeWriter) -> usize {
    use std::os::windows::io::AsRawHandle;
    h.as_raw_handle() as usize
}

#[cfg(windows)]
fn set_inheritable_reader(h: &PipeReader) -> Result<(), String> {
    use std::os::windows::io::AsRawHandle;
    use windows::Win32::Foundation::{HANDLE, HANDLE_FLAGS, SetHandleInformation};
    const HANDLE_FLAG_INHERIT: u32 = 0x0000_0001;
    // SAFETY: `h` 是活管道读端;SetHandleInformation 只改继承标志。
    unsafe {
        SetHandleInformation(
            HANDLE(h.as_raw_handle()),
            HANDLE_FLAG_INHERIT,
            HANDLE_FLAGS(HANDLE_FLAG_INHERIT),
        )
    }
    .map_err(|e| format!("SetHandleInformation(read): {e}"))
}

#[cfg(windows)]
fn set_inheritable_writer(h: &PipeWriter) -> Result<(), String> {
    use std::os::windows::io::AsRawHandle;
    use windows::Win32::Foundation::{HANDLE, HANDLE_FLAGS, SetHandleInformation};
    const HANDLE_FLAG_INHERIT: u32 = 0x0000_0001;
    // SAFETY: 同上。
    unsafe {
        SetHandleInformation(
            HANDLE(h.as_raw_handle()),
            HANDLE_FLAG_INHERIT,
            HANDLE_FLAGS(HANDLE_FLAG_INHERIT),
        )
    }
    .map_err(|e| format!("SetHandleInformation(write): {e}"))
}

#[cfg(not(windows))]
fn set_inheritable_reader(_h: &PipeReader) -> Result<(), String> {
    // POSIX 走 fd 3/4 布线(browse_rs pre_exec 范式);本 fork 的管道形态
    // 只在 Windows 服务形态部署,非 Windows 暂不实现。
    Err("pipe spawn is Windows-only in this fork".to_string())
}

#[cfg(not(windows))]
fn set_inheritable_writer(_h: &PipeWriter) -> Result<(), String> {
    Err("pipe spawn is Windows-only in this fork".to_string())
}

/// 桌面会话管道 spawn:建管 → 子端标可继承 → WTS 链拉 Chrome(桌面会话,
/// 有头,句柄白名单只继承管道两端)→ 我方持管。WTS 链不可用(非 LocalSystem
/// 服务,如前台跑)时回退**当前会话直接 spawn**(std Command,句柄继承走
/// std 的 bInheritHandles=TRUE 路径——pipe-smoke.py 同款)。
///
/// `profile` 为 user-data-dir;`CLEAN_CHROME_DEBUG=pipe` 抑制 9222 端口
/// (clean-chrome 补丁契约)。
///
/// # Errors
///
/// 建管/继承标记/spawn 失败(带人话原因)。
pub(crate) fn spawn_pipe_on_desktop(
    chrome: &str,
    profile: &Path,
    headless: bool,
) -> Result<PipeChrome, String> {
    let ((child_read, our_write), (our_read, child_write)) = pipe_pair()?;
    set_inheritable_reader(&child_read)?;
    set_inheritable_writer(&child_write)?;
    let (in_h, out_h) = (raw_handle(&child_read), raw_handle_writer(&child_write));

    let mut args = vec![
        format!("--user-data-dir={}", profile.display()),
        "--remote-debugging-pipe".into(),
        format!("--remote-debugging-io-pipes={in_h},{out_h}"),
        "--no-first-run".into(),
        "--no-default-browser-check".into(),
    ];
    if headless {
        args.push("--headless".into());
    }
    args.push("about:blank".into());

    // 先试桌面会话(WTS 链);SE_TCB 不可用时回退当前会话直接 spawn
    let pid = match crate::util::windows_desktop::spawn_on_desktop_full(
        chrome,
        &args,
        &[("CLEAN_CHROME_DEBUG", "pipe")],
        &[in_h, out_h],
    ) {
        Ok(pid) => pid,
        Err(e) => {
            tracing::warn!(error = %e, "desktop pipe spawn unavailable; spawning in the current session");
            let mut cmd = std::process::Command::new(chrome);
            cmd.args(&args)
                .env("CLEAN_CHROME_DEBUG", "pipe")
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null());
            let child = cmd
                .spawn()
                .map_err(|e| format!("spawn {chrome} (pipes, current session): {e}"))?;
            child.id()
        }
    };
    // 子进程已在 spawn 时收养两端(继承副本);我方关掉子侧端(浏览器的读端
    // 要见 EOF,须全部写端关闭——我方持子端副本会让「断管即关」失效)。
    drop(child_read);
    drop(child_write);
    Ok(PipeChrome {
        read: our_read,
        write: our_write,
        pid,
    })
}

/// ASCIIZ 帧写入(一条 JSON + NUL)。
pub(crate) fn write_frame(write: &mut PipeWriter, msg: &str) -> std::io::Result<()> {
    use std::io::Write;
    let mut bytes = msg.as_bytes().to_vec();
    bytes.push(0);
    write.write_all(&bytes)
}

/// [`pump_frames`] 带 EOF 回调:读端关闭(浏览器没了)时通知桥层
/// (mark_broken → pending 全拒,fail-fast)。
pub(crate) fn pump_frames_with_eof<F, E>(
    read: PipeReader,
    mut on_frame: F,
    on_eof: E,
) -> Result<(), String>
where
    F: FnMut(&[u8]) + Send + 'static,
    E: FnOnce() + Send + 'static,
{
    use std::io::Read;
    std::thread::Builder::new()
        .name("bcm-pipe-read".into())
        .spawn(move || {
            let mut read = read;
            let mut carry = Vec::new();
            let mut chunk = [0u8; 8192];
            loop {
                match read.read(&mut chunk) {
                    Ok(0) | Err(_) => break, // EOF / 断管
                    Ok(n) => {
                        carry.extend_from_slice(&chunk[..n]);
                        while let Some(pos) = carry.iter().position(|&b| b == 0) {
                            let frame: Vec<u8> = carry.drain(..=pos).collect();
                            on_frame(&frame[..frame.len() - 1]);
                        }
                    }
                }
            }
            on_eof();
        })
        .map(|_| ())
        .map_err(|e| format!("pipe read thread: {e}"))
}

/// 阻塞读端上的 ASCIIZ 帧泵:游离线程读块、切 NUL 帧、`on_frame` 逐帧回调;
/// EOF/断管即线程结束(浏览器侧没了)。
///
/// `read` 的所有权移入线程(线程结束即关读端)。
pub(crate) fn pump_frames<F>(read: PipeReader, on_frame: F) -> Result<(), String>
where
    F: FnMut(&[u8]) + Send + 'static,
{
    use std::io::Read;
    std::thread::Builder::new()
        .name("bcm-pipe-read".into())
        .spawn(move || {
            let mut read = read;
            let mut on_frame = on_frame;
            let mut carry = Vec::new();
            let mut chunk = [0u8; 8192];
            loop {
                match read.read(&mut chunk) {
                    Ok(0) | Err(_) => break, // EOF / 断管
                    Ok(n) => {
                        carry.extend_from_slice(&chunk[..n]);
                        while let Some(pos) = carry.iter().position(|&b| b == 0) {
                            let frame: Vec<u8> = carry.drain(..=pos).collect();
                            on_frame(&frame[..frame.len() - 1]);
                        }
                    }
                }
            }
        })
        .map(|_| ())
        .map_err(|e| format!("pipe read thread: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `pump_frames` 帧回调直测:两条帧 + EOF。
    #[test]
    fn pump_frames_delivers_frames_until_eof() {
        // std::io::pipe() 返回 (reader, writer)
        let (r, mut w) = std::io::pipe().unwrap();
        let (tx, rx) = std::sync::mpsc::channel::<String>();
        pump_frames(r, move |frame| {
            let _ = tx.send(String::from_utf8_lossy(frame).into_owned());
        })
        .unwrap();
        write_frame(&mut w, r#"{"id":1,"result":{}}"#).unwrap();
        write_frame(&mut w, r#"{"method":"Event.x"}"#).unwrap();
        drop(w); // EOF:读端关闭
        let f1 = rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
        let f2 = rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
        assert!(f1.contains(r#""id":1"#), "{f1}");
        assert!(f2.contains("Event.x"), "{f2}");
        assert!(rx.recv_timeout(std::time::Duration::from_secs(2)).is_err());
    }

    // ── 补课③回归面(moli tests/cli/remote_debugging_pipe.rs + puppeteer
    //    PipeTransport 语义)——帧泵必须处理的真实管线形态 ─────────────────
    use std::io::Write as _;

    /// 半帧跨读重组:两次写拼一帧(moli 用例 1:强制服务端跨读重组)。
    #[test]
    fn pump_frames_reassembles_frame_split_across_reads() {
        let (r, mut w) = std::io::pipe().unwrap();
        let (tx, rx) = std::sync::mpsc::channel::<String>();
        pump_frames(r, move |frame| {
            let _ = tx.send(String::from_utf8_lossy(frame).into_owned());
        })
        .unwrap();
        let full = br#"{"id":1,"method":"Browser.getVersion"}"#;
        w.write_all(&full[..20]).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(2)); // 强制分读
        w.write_all(&full[20..]).unwrap();
        w.write_all(b"\0").unwrap();
        drop(w);
        let f = rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
        assert_eq!(
            f,
            String::from_utf8_lossy(full),
            "half-frames must join into one"
        );
        assert!(
            rx.recv_timeout(std::time::Duration::from_millis(300))
                .is_err(),
            "exactly one frame"
        );
    }

    /// 一次 chunk 多帧:两帧带两个 NUL 一次写入(puppeteer #dispatch while 形态)。
    #[test]
    fn pump_frames_delivers_multiple_frames_in_one_chunk() {
        let (r, mut w) = std::io::pipe().unwrap();
        let (tx, rx) = std::sync::mpsc::channel::<String>();
        pump_frames(r, move |frame| {
            let _ = tx.send(String::from_utf8_lossy(frame).into_owned());
        })
        .unwrap();
        let mut buf = br#"{"id":1}"#.to_vec();
        buf.push(0);
        buf.extend_from_slice(br#"{"id":2}"#);
        buf.push(0);
        w.write_all(&buf).unwrap();
        drop(w);
        let f1 = rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
        let f2 = rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
        assert!(f1.contains(r#""id":1"#), "{f1}");
        assert!(f2.contains(r#""id":2"#), "{f2}");
    }

    /// EOF 尾残帧不派发(puppeteer:未遇 \0 不 dispatch;半包留缓冲随 close 丢)。
    #[test]
    fn pump_frames_swallows_partial_frame_on_eof() {
        let (r, mut w) = std::io::pipe().unwrap();
        let (tx, rx) = std::sync::mpsc::channel::<String>();
        pump_frames(r, move |frame| {
            let _ = tx.send(String::from_utf8_lossy(frame).into_owned());
        })
        .unwrap();
        write_frame(&mut w, r#"{"id":1}"#).unwrap();
        w.write_all(br#"{"partial":"no-terminator"#).unwrap(); // 无 NUL
        drop(w);
        let f1 = rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
        assert!(f1.contains(r#""id":1"#), "{f1}");
        assert!(
            rx.recv_timeout(std::time::Duration::from_millis(400))
                .is_err(),
            "残帧必须被吞"
        );
    }

    /// EOF 后读泵线程及时退出(pump_frames_with_eof 的 on_eof 也必须被调)。
    #[test]
    fn pump_frames_with_eof_reports_eof_and_exits() {
        let (r, mut w) = std::io::pipe().unwrap();
        let (frame_tx, frame_rx) = std::sync::mpsc::channel::<String>();
        let (eof_tx, eof_rx) = std::sync::mpsc::channel::<()>();
        pump_frames_with_eof(
            r,
            move |frame| {
                let _ = frame_tx.send(String::from_utf8_lossy(frame).into_owned());
            },
            move || {
                let _ = eof_tx.send(());
            },
        )
        .unwrap();
        write_frame(&mut w, r#"{"id":9}"#).unwrap();
        drop(w);
        assert!(
            frame_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap()
                .contains(r#""id":9"#)
        );
        assert!(
            eof_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .is_ok(),
            "EOF 回调必须触发"
        );
    }
}
