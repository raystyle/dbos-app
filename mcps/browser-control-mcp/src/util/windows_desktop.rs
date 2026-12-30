//! Windows 桌面会话浏览器启动器(hvperv fork 增补)。
//!
//! 服务(session 0)进程 `CreateProcess` 永远留在 session 0,spawn 的有头 Chrome
//! 不可见。本模块走 WTS 链(枚举 Active 会话 → 复制用户令牌 → CreateProcessAsUserW
//! + WinSta0\Default 桌面)把 Chrome 拉到交互会话,使 browser-control-mcp 以服务
//! 形态部署时也具备"冷启动有头浏览器"的能力。
//!
//! 先例:本仓 mcps/vm-repl-mcp 的 SessionResolver/ProcessLauncher(murrayju/
//! CreateProcessAsUser 与 PowerToys MIT 实践)。
//!
//! 上游无 unsafe 政策的审计例外(hvperv):WTS/CreateProcessAsUserW FFI 无安全替代,
//! 语义与 vm-repl-mcp 的 C# P/Invoke 同源,代码面收在本模块。

#![expect(
    unsafe_code,
    reason = "WTSQueryUserToken/CreateProcessAsUserW FFI: no safe alternative; mirrors audited vm-repl-mcp P/Invoke"
)]

/// 端口有 TCP 监听者即认为浏览器已在跑(attach 语义,不重复拉起)。
pub(crate) fn port_listening(port: u16) -> bool {
    std::net::TcpStream::connect(("127.0.0.1", port)).is_ok()
}

/// 本进程是否跑在服务会话(session 0)。
///
/// 桌面 spawn 分支的门槛:交互会话里的进程直接 spawn 就在桌面,不必走
/// WTS 链;也让在开发者机器上跑的单测天然跳过该分支(不真拉 Chrome,
/// hermetic 门)。非 Windows 恒 false。
pub(crate) fn in_service_session() -> bool {
    #[cfg(windows)]
    {
        imp::current_session_id().is_some_and(|sid| sid == 0)
    }
    #[cfg(not(windows))]
    {
        false
    }
}

/// 挑一个空闲 TCP 端口(`127.0.0.1:0` 即绑即放)。
///
/// 桌面 spawn 一个自选端口的 Chrome(LaunchNew 形态)需要预先定口——
/// 端口在 spawn 前选定、spawn 后 attach。本机竞窗极小,不做重试。
pub(crate) fn free_port() -> Option<u16> {
    std::net::TcpListener::bind(("127.0.0.1", 0))
        .ok()?
        .local_addr()
        .ok()
        .map(|a| a.port())
}

/// 活动桌面会话登录用户的 `%TEMP%` 目录。
///
/// 服务进程的 `std::env::temp_dir()` 是 `C:\Windows\SystemTemp`(用户不可写):
/// 桌面 spawn 的浏览器 profile 必须落在用户自己的 temp 下,否则 Chromium
/// 报"无法创建数据目录"。取不到时返回 `None`(调用方回退服务 temp)。
#[cfg(windows)]
pub(crate) fn user_temp_dir() -> Option<std::path::PathBuf> {
    imp::user_temp_dir()
}

#[cfg(not(windows))]
pub(crate) fn user_temp_dir() -> Option<std::path::PathBuf> {
    None
}

/// 登录用户 home 下的持久 profile 根目录(`<profile>\AppData\Local\bcm-profiles`)。
/// Windows-only;非 Windows 返回 None。
#[cfg(windows)]
pub(crate) fn profiles_root() -> Option<std::path::PathBuf> {
    imp::profiles_root()
}

#[cfg(not(windows))]
pub(crate) fn profiles_root() -> Option<std::path::PathBuf> {
    None
}

/// 在活动桌面会话以登录用户身份启动 `exe`,带 `args`。
/// 返回新进程 PID。失败返回人话错误(进 tool 输出)。
pub(crate) fn spawn_on_desktop(exe: &str, args: &[String]) -> Result<u32, String> {
    spawn_on_desktop_env(exe, args, &[])
}

/// [`spawn_on_desktop`] 带环境追加与句柄继承。
///
/// `env_extra` 追加/覆盖到用户环境块(如 `CLEAN_CHROME_DEBUG=pipe` 抑制
/// clean-chrome 的 9222 默认端口);`inherit` 是要交给子进程的 raw 句柄
/// 白名单(管道形态的 io-pipes 两端)——bInheritHandles=TRUE 只对白名单
/// 生效(PROC_THREAD_ATTRIBUTE_HANDLE_LIST),服务进程的其余句柄不泄漏。
pub(crate) fn spawn_on_desktop_env(
    exe: &str,
    args: &[String],
    env_extra: &[(&str, &str)],
) -> Result<u32, String> {
    spawn_on_desktop_full(exe, args, env_extra, &[])
}

/// [`spawn_on_desktop_env`] 加句柄白名单。
pub(crate) fn spawn_on_desktop_full(
    exe: &str,
    args: &[String],
    env_extra: &[(&str, &str)],
    inherit: &[usize],
) -> Result<u32, String> {
    #[cfg(windows)]
    {
        spawn_on_desktop_win(exe, args, env_extra, inherit)
    }
    #[cfg(not(windows))]
    {
        let _ = (exe, args, env_extra, inherit);
        Err("desktop spawn is Windows-only".to_string())
    }
}

/// 把 `pid` 罩进全局 Job Object(死亡关联):本进程退出时内核关闭 job
/// 句柄,JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE 终止 Chrome 整个子树——服务
/// 死后 session-1 Chrome 不残留(chrome-devtools-mcp #2621 同坑)。
///
/// 进程已死(竞速)不算失败。Windows-only;非 Windows 无操作。
#[cfg(windows)]
pub(crate) fn assign_kill_on_close_job(pid: u32) -> Result<(), String> {
    imp::assign_kill_on_close_job(pid)
}

#[cfg(not(windows))]
pub(crate) fn assign_kill_on_close_job(_pid: u32) -> Result<(), String> {
    Ok(())
}

#[cfg(windows)]
mod imp {
    use windows::Win32::Foundation::{CloseHandle, HANDLE};
    use windows::Win32::Security::{
        DuplicateTokenEx, SecurityImpersonation, TOKEN_ALL_ACCESS, TokenPrimary,
    };
    use windows::Win32::System::Environment::{CreateEnvironmentBlock, DestroyEnvironmentBlock};
    use windows::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
        SetInformationJobObject,
    };
    use windows::Win32::System::RemoteDesktop::{
        WTS_SESSION_INFOW, WTSActive, WTSEnumerateSessionsW, WTSFreeMemory,
        WTSGetActiveConsoleSessionId, WTSQueryUserToken,
    };
    use windows::Win32::System::Threading::{
        CREATE_UNICODE_ENVIRONMENT, CreateProcessAsUserW, DeleteProcThreadAttributeList,
        EXTENDED_STARTUPINFO_PRESENT, InitializeProcThreadAttributeList, OpenProcess,
        PROC_THREAD_ATTRIBUTE_HANDLE_LIST, PROCESS_INFORMATION, PROCESS_SET_QUOTA,
        PROCESS_TERMINATE, STARTUPINFOEXW, UpdateProcThreadAttribute,
    };
    use windows::Win32::UI::Shell::GetUserProfileDirectoryW;
    use windows::core::PWSTR;

    /// ProcessIdToSessionId 的极薄封装:本进程所在会话 id。
    pub(crate) fn current_session_id() -> Option<u32> {
        use windows::Win32::System::RemoteDesktop::ProcessIdToSessionId;
        let mut sid: u32 = 0;
        // SAFETY: 传当前进程 id(GetCurrentProcessId 同义伪句柄展开),
        // ProcessIdToSessionId 只写 u32。
        unsafe {
            ProcessIdToSessionId(std::process::id(), &mut sid).ok()?;
        }
        Some(sid)
    }

    /// WTS 枚举里第一个 State==Active 的会话 id(先例:vm-repl-mcp
    /// SessionTarget.cs FindActiveConsoleSessionId;VMConnect 增强会话是
    /// RDP 型,console 会话可能只是"已连接"无用户,真桌面在枚举里)。
    pub(crate) fn first_active_session() -> Option<u32> {
        // SAFETY: WTS_CURRENT_SERVER(None)枚举本机会话;缓冲由 WTS 分配,
        // 用后 WTSFreeMemory 释放。
        unsafe {
            let mut info: *mut WTS_SESSION_INFOW = std::ptr::null_mut();
            let mut count: u32 = 0;
            if WTSEnumerateSessionsW(None, 0, 1, &mut info, &mut count).is_err() {
                return None;
            }
            let mut found = None;
            for i in 0..count {
                let item = &*info.add(i as usize);
                if item.State == WTSActive {
                    found = Some(item.SessionId);
                    break;
                }
            }
            WTSFreeMemory(info.cast());
            found
        }
    }

    pub(crate) fn spawn(
        exe: &str,
        args: &[String],
        env_extra: &[(&str, &str)],
        inherit: &[usize],
    ) -> Result<u32, String> {
        // 1. 桌面会话用户令牌(console 优先,WTS Active 兜底,见
        //    desktop_session_token)。
        let token = desktop_session_token()?;

        // 3. 命令行 + 桌面
        let cmdline = format!("\"{}\" {}", exe, args.join(" "));
        let mut wide: Vec<u16> = cmdline.encode_utf16().chain(std::iter::once(0)).collect();
        let mut desktop: Vec<u16> = "winsta0\\default\0".encode_utf16().collect();

        // 4. 环境:按用户令牌重建(CreateEnvironmentBlock bInherit=false)。
        //    服务自己的环境不能直接给:TEMP 指向 SystemTemp 等用户不可写路径,
        //    且逐字节复制 GetEnvironmentStringsW 曾丢字符串间 NUL 分隔符导致
        //    环境块畸形(先例:vm-repl-mcp SessionTarget.cs 同链)。
        let mut env_block: *mut core::ffi::c_void = std::ptr::null_mut();
        let env_ok = unsafe { CreateEnvironmentBlock(&mut env_block, Some(token), false).is_ok() };
        if !env_ok {
            unsafe {
                let _ = CloseHandle(token);
            }
            return Err("CreateEnvironmentBlock failed".to_string());
        }

        // 4b. 环境追加(如 CLEAN_CHROME_DEBUG=pipe):重建 UTF-16 块并覆盖
        //     同名变量——解析 `\0` 分隔的 NAME=value 串,末尾保持双 NUL。
        let mut env = if env_extra.is_empty() {
            None
        } else {
            Some(build_env_with(env_block, env_extra))
        };
        let env_ptr = match env.as_mut() {
            Some(v) => v.as_mut_ptr() as *const _,
            None => env_block as *const _,
        };

        let mut si = STARTUPINFOEXW::default();
        si.StartupInfo.cb = std::mem::size_of::<STARTUPINFOEXW>() as u32;
        si.StartupInfo.lpDesktop = PWSTR(desktop.as_mut_ptr());

        // 5. 句柄白名单(PROC_THREAD_ATTRIBUTE_HANDLE_LIST):bInheritHandles
        //    只对列出的句柄生效,服务进程的其余句柄不进子进程。
        let mut attrs: Option<AttrList> = None;
        if !inherit.is_empty() {
            attrs = Some(AttrList::with_handle_list(inherit).map_err(|e| {
                unsafe {
                    let _ = DestroyEnvironmentBlock(env_block);
                    let _ = CloseHandle(token);
                }
                e
            })?);
            si.lpAttributeList = attrs.as_ref().map(|a| a.list()).unwrap_or_default();
        }
        let inherit_handles = !inherit.is_empty();
        // 属性表必须与 EXTENDED_STARTUPINFO_PRESENT 同现;句柄表存在即已带
        let flags = CREATE_UNICODE_ENVIRONMENT | EXTENDED_STARTUPINFO_PRESENT;
        let mut pi = PROCESS_INFORMATION::default();

        let result = unsafe {
            CreateProcessAsUserW(
                Some(token),
                None,
                Some(PWSTR(wide.as_mut_ptr())),
                None,
                None,
                inherit_handles,
                flags,
                Some(env_ptr),
                None,
                si_ptr(&si),
                &mut pi,
            )
        };
        drop(attrs); // DeleteProcThreadAttributeList + 缓冲回收在 Drop
        unsafe {
            let _ = DestroyEnvironmentBlock(env_block);
        }
        let pid = pi.dwProcessId;
        unsafe {
            if !pi.hProcess.is_invalid() {
                let _ = CloseHandle(pi.hProcess);
            }
            if !pi.hThread.is_invalid() {
                let _ = CloseHandle(pi.hThread);
            }
            let _ = CloseHandle(token);
        }
        result.map_err(|e| format!("CreateProcessAsUserW failed: {e}"))?;
        Ok(pid)
    }

    /// STARTUPINFOEXW → *mut STARTUPINFOW(EXTENDED_STARTUPINFO_PRESENT 期望的指针形态)。
    fn si_ptr(si: &STARTUPINFOEXW) -> *mut windows::Win32::System::Threading::STARTUPINFOW {
        &si.StartupInfo as *const _ as *mut _
    }

    /// 环境块追加/覆盖:解析 UTF-16 双 NUL 块,改写同名变量,重拼。
    /// 失败时回退原块(调用方拿不到改写环境的报错不如降级可观测)。
    fn build_env_with(env_block: *mut core::ffi::c_void, extra: &[(&str, &str)]) -> Vec<u16> {
        let mut vars: Vec<(String, String)> = Vec::new();
        // SAFETY: env_block 来自 CreateEnvironmentBlock,双 NUL 结尾。
        unsafe {
            if !env_block.is_null() {
                let mut p = env_block as *const u16;
                loop {
                    let mut len = 0usize;
                    while *p.add(len) != 0 {
                        len += 1;
                    }
                    if len == 0 {
                        break; // 尾 NUL:块结束
                    }
                    let s = String::from_utf16_lossy(std::slice::from_raw_parts(p, len));
                    if let Some((k, v)) = s.split_once('=') {
                        vars.push((k.to_string(), v.to_string()));
                    }
                    p = p.add(len + 1);
                }
            }
        }
        for (k, v) in extra {
            vars.retain(|(ek, _)| !ek.eq_ignore_ascii_case(k));
            vars.push((k.to_string(), v.to_string()));
        }
        let mut out: Vec<u16> = Vec::new();
        for (k, v) in &vars {
            out.extend(format!("{k}={v}").encode_utf16());
            out.push(0);
        }
        out.push(0); // 双 NUL 收尾
        out
    }

    /// 进程线程属性表的 RAII 持有:Initialize → Update(句柄表) →
    /// Drop 时 Delete + 缓冲回收。
    ///
    /// `handles` 必须与表同活:`UpdateProcThreadAttribute` **不拷贝** lpvalue
    /// 指向的数据,句柄数组在 `DeleteProcThreadAttributeList` 前被释放会让
    /// `CreateProcess` 读到悬空指针(继承失败,子进程收养无效句柄即闪退)。
    struct AttrList {
        buf: Vec<u64>,
        #[allow(dead_code)]
        handles: Vec<HANDLE>,
    }

    impl AttrList {
        /// 建表并挂句柄白名单(`inherit` 为 raw 句柄值)。
        fn with_handle_list(inherit: &[usize]) -> Result<Self, String> {
            use windows::Win32::System::Threading::LPPROC_THREAD_ATTRIBUTE_LIST;
            // SAFETY: 以下调用按 Win32 两段式契约(NULL 首调取尺寸)。
            unsafe {
                let mut size = 0usize;
                let _ = InitializeProcThreadAttributeList(None, 1, None, &mut size);
                if size == 0 {
                    return Err("InitializeProcThreadAttributeList size probe failed".into());
                }
                let words = size.div_ceil(std::mem::size_of::<u64>());
                let mut buf = vec![0u64; words];
                let lp = LPPROC_THREAD_ATTRIBUTE_LIST(buf.as_mut_ptr().cast());
                InitializeProcThreadAttributeList(Some(lp), 1, None, &mut size)
                    .map_err(|e| format!("InitializeProcThreadAttributeList: {e}"))?;
                let mut handles: Vec<HANDLE> =
                    inherit.iter().map(|h| HANDLE(*h as *mut _)).collect();
                let ok = UpdateProcThreadAttribute(
                    lp,
                    0,
                    PROC_THREAD_ATTRIBUTE_HANDLE_LIST as usize,
                    Some(handles.as_mut_ptr().cast()),
                    std::mem::size_of::<HANDLE>() * handles.len(),
                    None,
                    None,
                );
                if let Err(e) = ok {
                    let _ = DeleteProcThreadAttributeList(lp);
                    return Err(format!("UpdateProcThreadAttribute(handle list): {e}"));
                }
                Ok(Self { buf, handles })
            }
        }

        /// STARTUPINFOEXW.lpAttributeList 期望的指针形态。
        fn list(&self) -> windows::Win32::System::Threading::LPPROC_THREAD_ATTRIBUTE_LIST {
            windows::Win32::System::Threading::LPPROC_THREAD_ATTRIBUTE_LIST(
                self.buf.as_ptr() as *mut _
            )
        }
    }

    impl Drop for AttrList {
        fn drop(&mut self) {
            use windows::Win32::System::Threading::LPPROC_THREAD_ATTRIBUTE_LIST;
            // SAFETY: buf 由 with_handle_list 建表成功;Delete 只清表不动数据。
            unsafe {
                DeleteProcThreadAttributeList(LPPROC_THREAD_ATTRIBUTE_LIST(
                    self.buf.as_mut_ptr().cast(),
                ));
            }
        }
    }

    /// 桌面会话的用户主令牌(调用方负责 CloseHandle)。
    ///
    /// console 活动会话优先;console 上取不到用户令牌(VMConnect 增强会话
    /// 是 RDP 型,console 可能只是"已连接"无用户)时按 WTS 枚举找
    /// State==Active 的会话(先例:vm-repl-mcp SessionTarget.cs 同链)。
    ///
    /// WTSQueryUserToken 的句柄对 CreateProcessAsUserW 权限不足(murrayju
    /// 坑,vm-repl-mcp 先例同款):必须 DuplicateTokenEx(TOKEN_ALL_ACCESS,
    /// Primary)复制出全权主令牌再交进程创建。
    fn desktop_session_token() -> Result<HANDLE, String> {
        // SAFETY: WTSQueryUserToken 按 Win32 契约写 HANDLE;失败即无该会话用户。
        let raw = unsafe {
            let console_session = WTSGetActiveConsoleSessionId();
            let mut token = HANDLE::default();
            if console_session != 0xFFFFFFFF
                && WTSQueryUserToken(console_session, &mut token).is_ok()
            {
                Some(token)
            } else {
                first_active_session().and_then(|active| {
                    let mut token = HANDLE::default();
                    (WTSQueryUserToken(active, &mut token).is_ok()).then_some(token)
                })
            }
        };
        let raw =
            raw.ok_or("no interactive session with a user token (服务须以 LocalSystem 运行)")?;
        // SAFETY: DuplicateTokenEx 按两段契约写目标句柄;源句柄用后即关。
        unsafe {
            let mut primary = HANDLE::default();
            let ok = DuplicateTokenEx(
                raw,
                TOKEN_ALL_ACCESS,
                None,
                SecurityImpersonation,
                TokenPrimary,
                &mut primary,
            )
            .is_ok();
            let _ = CloseHandle(raw);
            if ok {
                Ok(primary)
            } else {
                Err("DuplicateTokenEx failed (WTS 令牌复制全权主令牌)".to_string())
            }
        }
    }

    /// 登录用户 profile 目录(先例:vm-repl-mcp SessionTarget.cs 同链)。
    /// 桌面会话令牌 → GetUserProfileDirectoryW。
    fn user_profile_dir() -> Result<std::path::PathBuf, String> {
        let token = desktop_session_token()?;
        // 两段式:NULL 缓冲首调预期失败(FALSE + len=所需字符数,含 NUL),再取字符串
        let mut len: u32 = 0;
        let dir = unsafe {
            let _ = GetUserProfileDirectoryW(token, None, &mut len);
            if len > 0 {
                let mut buf = vec![0u16; len as usize];
                if GetUserProfileDirectoryW(token, Some(PWSTR(buf.as_mut_ptr())), &mut len).is_ok()
                {
                    let end = buf.iter().position(|&c| c == 0).unwrap_or(buf.len());
                    Some(String::from_utf16_lossy(&buf[..end]))
                } else {
                    None
                }
            } else {
                None
            }
        };
        unsafe {
            let _ = CloseHandle(token);
        }
        dir.map(std::path::PathBuf::from)
            .ok_or_else(|| "GetUserProfileDirectoryW failed".to_string())
    }

    /// 登录用户的 %TEMP%:`<profile>\AppData\Local\Temp`。
    /// CreateEnvironmentBlock 已按用户令牌重建环境,但拿单个路径以 profile
    /// 目录拼装最稳(不解析环境块)。
    pub(crate) fn user_temp_dir() -> Option<std::path::PathBuf> {
        user_profile_dir()
            .ok()
            .map(|p| p.join("AppData").join("Local").join("Temp"))
    }

    /// 登录用户 home 下的持久 profile 根:`<profile>\AppData\Local\bcm-profiles`。
    /// 桌面 spawn 的持久会话 profile 都住这里(用户可写,重启保留)。
    pub(crate) fn profiles_root() -> Option<std::path::PathBuf> {
        let root = user_profile_dir()
            .ok()
            .map(|p| p.join("AppData").join("Local").join("bcm-profiles"))?;
        std::fs::create_dir_all(&root).ok()?;
        Some(root)
    }

    /// 把 `pid` 罩进全局 Job Object(死亡关联):本进程退出时内核关闭 job
    /// 句柄,JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE 终止 Chrome 整个子树——
    /// 服务死后 session-1 Chrome 不残留(chrome-devtools-mcp #2621 同坑)。
    /// 进程已死(竞速)不算失败。
    pub(crate) fn assign_kill_on_close_job(pid: u32) -> Result<(), String> {
        // SAFETY: Job Object 生命周期调用;job 句柄故意泄漏给进程(死亡关联
        // 的载体),OpenProcess 句柄用后即关。
        unsafe {
            let job = CreateJobObjectW(None, None).map_err(|e| format!("CreateJobObjectW: {e}"))?;
            let mut info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            SetInformationJobObject(
                job,
                JobObjectExtendedLimitInformation,
                &info as *const _ as *const core::ffi::c_void,
                std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            )
            .map_err(|e| {
                let _ = CloseHandle(job);
                format!("SetInformationJobObject: {e}")
            })?;
            let process = match OpenProcess(PROCESS_TERMINATE | PROCESS_SET_QUOTA, false, pid) {
                Ok(h) => h,
                Err(_) => {
                    // 竞速:进程已死;job 句柄随进程退出自然回收
                    let _ = CloseHandle(job);
                    return Ok(());
                }
            };
            let assigned = AssignProcessToJobObject(job, process);
            let _ = CloseHandle(process);
            if assigned.is_err() {
                let _ = CloseHandle(job);
                return Err(format!("AssignProcessToJobObject({pid}) failed"));
            }
            // job 句柄不关:本进程退出 → 内核关句柄 → KILL_ON_JOB_CLOSE 收割
            Ok(())
        }
    }
}

#[cfg(windows)]
fn spawn_on_desktop_win(
    exe: &str,
    args: &[String],
    env_extra: &[(&str, &str)],
    inherit: &[usize],
) -> Result<u32, String> {
    imp::spawn(exe, args, env_extra, inherit)
}
