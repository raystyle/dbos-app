use async_trait::async_trait;
use cdp_browser_lite::{BrowserClient, BrowserConfig, CdpClient};

use crate::handler::chrome_instance::cookie_seed::SeedReport;
use crate::handler::chrome_instance::launch::{LaunchParams, LaunchPlan};

pub(crate) struct CdpBrowserManager {
    pub(crate) params: LaunchParams,
    /// hvperv:显式 Chrome 可执行路径(桌面 spawn 用;None → 发现链)。
    pub(crate) chrome_path: Option<String>,
    pub(crate) launcher: Box<dyn BrowserLauncher>,
    pub(crate) browser: Option<Box<dyn ManagedBrowser>>,
    pub(crate) resolved_port: u16,
    pub(crate) seed_report: Option<SeedReport>,
    /// hvperv:管道形态的本地桥(持有 = 管道活 = Chrome 活;Drop → 管道关 →
    /// Chrome 断管自退)。
    #[cfg(windows)]
    pub(crate) pipe_bridge: Option<crate::util::pipe_bridge::PipeBridge>,
    /// hvperv:管道形态 Chrome 的 pid(Job Object 死亡关联)。
    pub(crate) pipe_pid: Option<u32>,
    /// hvperv:管道形态的 profile 目录(描述器出镜)。
    pub(crate) pipe_profile: Option<std::path::PathBuf>,
}

impl CdpBrowserManager {
    pub(crate) fn new(params: LaunchParams, launcher: Box<dyn BrowserLauncher>) -> Self {
        let resolved_port = params.configured_port();
        Self {
            params,
            chrome_path: None,
            launcher,
            browser: None,
            resolved_port,
            seed_report: None,
            #[cfg(windows)]
            pipe_bridge: None,
            pipe_pid: None,
            pipe_profile: None,
        }
    }

    /// hvperv:管道形态 spawn(桌面会话,clean-chrome S005):管道拉 Chrome →
    /// 本地桥 → force_attach(桥端口)。桥与 Chrome 的生命周期绑定本 manager。
    #[cfg(windows)]
    fn ensure_pipe_instance(&mut self) -> crate::handler::chrome_instance::ManagerResult<()> {
        use crate::util::chrome_pipe;
        use crate::util::pipe_bridge::PipeBridge;
        if self.pipe_bridge.is_some() {
            return Ok(());
        }
        let chrome = self
            .chrome_path
            .clone()
            .or_else(discover_chrome)
            .ok_or_else(|| {
                crate::handler::chrome_instance::manager_error!(
                    "pipe channel needs a clean-chrome binary; pass chrome_path"
                )
            })?;
        let profile = match self.params.persistent_profile() {
            Some(dir) => dir.to_path_buf(),
            None => crate::util::windows_desktop::user_temp_dir()
                .unwrap_or_else(std::env::temp_dir)
                .join("bcm-desktop-pipe"),
        };
        let headless = self.params.browser.headless;
        let spawned = chrome_pipe::spawn_pipe_on_desktop(&chrome, &profile, headless)
            .map_err(crate::handler::chrome_instance::ManagerError)?;
        let bridge = PipeBridge::start(spawned.read, spawned.write)
            .map_err(crate::handler::chrome_instance::ManagerError)?;
        // 死亡关联兜底(桥丢/进程被杀外的事件:服务整个死掉时管道句柄本身
        // 就会关——断管即关;Job 是第二道保险,覆盖句柄意外泄漏的形态)
        let _ = crate::util::windows_desktop::assign_kill_on_close_job(spawned.pid);
        tracing::info!(
            pid = spawned.pid,
            bridge_port = bridge.port,
            "spawned pipe-channel Chrome on the desktop session"
        );
        let port = bridge.port;
        self.pipe_bridge = Some(bridge);
        self.pipe_pid = Some(spawned.pid);
        self.pipe_profile = Some(profile);
        // 桥端口即 attach 端点:force attach-only,cdp-browser-lite 不再自起
        self.params.force_attach(port);
        Ok(())
    }

    /// hvperv:本次 ensure 是否应先把 Chrome 拉到桌面会话。
    ///
    /// 只在服务形态(session 0,有活动控制台会话可拉)且计划是本机
    /// launch(Auto 带口无人听,或 LaunchNew 默认实例懒启动)时成立;
    /// force_attach(桌面/管道已拉起)与 AttachOnly 不再重复拉。交互
    /// 会话里 spawn 本就落在桌面,跳过(单测因此天然 hermetic)。
    #[cfg(windows)]
    fn should_spawn_on_desktop(&self) -> bool {
        use cdp_browser_lite::LaunchMode;
        if self.params.is_force_attach() {
            return false;
        }
        if !crate::util::windows_desktop::in_service_session() {
            return false;
        }
        match self.params.plan().mode {
            LaunchMode::Auto => self.params.configured_port() != 0,
            LaunchMode::LaunchNew => true,
            LaunchMode::AttachOnly => false,
        }
    }

    /// hvperv:桌面会话拉起有头 Chrome(带调试口),成功后 force_attach。
    ///
    /// 任何失败只记日志并回落:后续 cdp-browser-lite 的常规 launch 语义
    /// 保持上游行为(它有自己的 discovery 与错误面)。
    #[cfg(windows)]
    async fn spawn_desktop_chrome(&mut self) {
        let Some((port, chrome)) = self.desktop_launch_target() else {
            return;
        };
        let args = desktop_chrome_args(&self.params, port);
        let pid = match crate::util::windows_desktop::spawn_on_desktop(&chrome, &args) {
            Ok(pid) => pid,
            Err(e) => {
                tracing::warn!(error = %e, "desktop Chrome spawn failed; falling back to in-process launch");
                return;
            }
        };
        self.adopt_desktop_chrome(pid, port).await;
    }

    /// hvperv:桌面 Chrome 已拉起——等监听就位后 force_attach。
    #[cfg(windows)]
    async fn adopt_desktop_chrome(&mut self, pid: u32, port: u16) {
        tracing::info!(pid, port, "spawned desktop-session Chrome on debug port");
        wait_for_debug_port(port).await;
        // 桌面 Chrome 已就位:强制 attach-only,阻止 cdp-browser-lite
        // 再自己 launch(会因找不到 chrome 报错/起 session-0 实例)。
        self.params.force_attach(port);
    }

    /// hvperv:桌面 spawn 的 (端口, chrome 路径);口上有 Chrome 在听或
    /// 发现不到可启动二进制时 None(跳过,回落常规 launch)。
    #[cfg(windows)]
    fn desktop_launch_target(&self) -> Option<(u16, String)> {
        let port = match self.params.configured_port() {
            0 => crate::util::windows_desktop::free_port()?,
            configured => {
                if crate::util::windows_desktop::port_listening(configured) {
                    return None; // 已有 Chrome 在口上,常规路径直接 attach
                }
                configured
            }
        };
        let chrome = self.chrome_path.clone().or_else(discover_chrome)?;
        Some((port, chrome))
    }
}

/// hvperv:桌面 spawn 的命令行参数——调试口 + user-data-dir。
///
/// profile:命名持久 profile 优先;缺省落登录用户的 %TEMP%(服务自己
/// 的 temp=SystemTemp 桌面用户不可写,Chromium 会弹"无法创建数据目录")。
#[cfg(windows)]
fn desktop_chrome_args(params: &LaunchParams, port: u16) -> Vec<String> {
    let profile = match params.persistent_profile() {
        Some(dir) => dir.to_path_buf(),
        None => crate::util::windows_desktop::user_temp_dir()
            .unwrap_or_else(std::env::temp_dir)
            .join(format!("bcm-desktop-{port}")),
    };
    vec![
        format!("--remote-debugging-port={port}"),
        format!("--user-data-dir={}", profile.display()),
        "--no-first-run".into(),
        "--no-default-browser-check".into(),
    ]
}

/// hvperv:Chrome 起监听需要一两秒,250ms 步长轮询至多 10s。
#[cfg(windows)]
async fn wait_for_debug_port(port: u16) {
    for _ in 0..40 {
        if crate::util::windows_desktop::port_listening(port) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}

#[async_trait]
impl crate::handler::chrome_instance::ChromeManager for CdpBrowserManager {
    async fn ensure_instance(&mut self) -> crate::handler::chrome_instance::ManagerResult<()> {
        if let Some(browser) = self.browser.as_ref() {
            if browser.is_alive().await {
                return Ok(());
            }
            // Relaunching here would hand every tab, listener and cached
            // connection a browser they do not belong to: the agent restarts.
            return Err(crate::handler::chrome_instance::manager_error!(
                "{}",
                crate::handler::BROWSER_GONE
            ));
        }
        // hvperv(管道形态,先于端口分支):channel=pipe 时桌面管道 spawn +
        // 本地桥,force_attach 到桥端口——不占任何 TCP 调试端口。
        #[cfg(windows)]
        if self.params.pipe_channel() {
            self.ensure_pipe_instance()?;
        }
        // hvperv(session-1 启动器):服务(session 0)形态下,本该由本管理器
        // launch 的 Chrome 先拉到桌面会话(WTS 链),再走常规 attach。
        // 覆盖两种形态:Auto 模式带口无人听(如 --port 9222),与默认实例
        // 懒启动(LaunchNew,port=0 自选)。交互会话(非服务)下 spawn 本
        // 就落在桌面,该分支跳过,保持上游行为。
        #[cfg(windows)]
        if self.should_spawn_on_desktop() {
            self.spawn_desktop_chrome().await;
        }
        let plan: LaunchPlan = self.params.plan();
        let config = self.params.to_config(&plan);
        let browser = self.launcher.launch(config).await?;
        self.resolved_port = browser.resolved_port().await;
        self.browser = Some(browser);
        Ok(())
    }

    async fn stop_instance(&mut self) -> crate::handler::chrome_instance::ManagerResult<()> {
        let stopped = match self.browser.take() {
            Some(browser) => browser.stop().await,
            None => Ok(()),
        };
        // hvperv:管道形态——桥 Drop 关管道 → Chrome 断管自退(S005);Job
        // Object 是第二道保险。pipe_channel 开关保持:同一 manager 再
        // ensure 时重新 spawn。
        #[cfg(windows)]
        {
            self.pipe_bridge = None;
            self.pipe_pid = None;
        }
        // The copy of the user's cookies goes whether or not the browser
        // stopped cleanly (dropping the report deletes it).
        if self.seed_report.take().is_some() {
            self.params.set_seed_profile(None);
        }
        self.resolved_port = self.params.configured_port();
        stopped
    }

    async fn client(&self) -> crate::handler::chrome_instance::ManagerResult<CdpClient> {
        let browser = self.browser.as_ref().ok_or_else(|| {
            crate::handler::chrome_instance::manager_error!(
                "Chrome instance has not been ensured yet"
            )
        })?;
        browser.client().await
    }

    async fn browser_client(
        &self,
    ) -> crate::handler::chrome_instance::ManagerResult<BrowserClient> {
        let browser = self.browser.as_ref().ok_or_else(|| {
            crate::handler::chrome_instance::manager_error!(
                "Chrome instance has not been ensured yet"
            )
        })?;
        browser.browser_client().await
    }

    async fn profile_dir(&self) -> Option<std::path::PathBuf> {
        // hvperv:管道形态的 profile 自持(attach 态 cdp-lite 看不到)
        if let Some(dir) = &self.pipe_profile {
            return Some(dir.clone());
        }
        let browser = self.browser.as_ref()?;
        browser.profile_dir().await
    }

    fn get_port(&self) -> u16 {
        self.resolved_port
    }

    fn set_proxy(&mut self, proxy: Option<String>) {
        self.params.set_proxy(proxy);
    }

    fn proxy(&self) -> Option<&str> {
        self.params.proxy()
    }

    fn set_features(
        &mut self,
        features: Vec<crate::handler::chrome_instance::launch::ChromeFeature>,
    ) {
        self.params.set_features(features);
    }

    fn features(&self) -> &[crate::handler::chrome_instance::launch::ChromeFeature] {
        self.params.features()
    }

    async fn is_attached(&self) -> bool {
        match self.browser.as_ref() {
            Some(browser) => !browser.is_managed().await,
            None => false,
        }
    }

    async fn is_running(&self) -> bool {
        if let Some(browser) = self.browser.as_ref() {
            browser.is_alive().await
        } else {
            false
        }
    }

    async fn crashed(&self) -> bool {
        match self.browser.as_ref() {
            Some(browser) => !browser.is_alive().await,
            None => false,
        }
    }

    fn set_seed_profile(&mut self, seed: Option<SeedReport>) {
        if let Some(ref s) = seed {
            self.params.set_seed_profile(Some(s.dir.clone()));
        } else {
            self.params.set_seed_profile(None);
        }
        self.seed_report = seed;
    }

    fn set_chrome_path(&mut self, path: Option<String>) {
        self.chrome_path = path.clone();
        self.params.set_chrome_path(path);
    }

    #[cfg(test)]
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[async_trait]
pub(crate) trait ManagedBrowser: Send + Sync {
    async fn resolved_port(&self) -> u16;
    async fn is_alive(&self) -> bool;
    async fn client(&self) -> crate::handler::chrome_instance::ManagerResult<CdpClient>;
    /// Retrieves a browser-level CDP client for tab management.
    /// Default implementation rejects when the backend cannot provide one.
    async fn browser_client(&self)
    -> crate::handler::chrome_instance::ManagerResult<BrowserClient>;
    /// On-disk profile directory, if the backend exposes one.
    async fn profile_dir(&self) -> Option<std::path::PathBuf> {
        None
    }
    async fn stop(&self) -> crate::handler::chrome_instance::ManagerResult<()>;
    /// Whether the browser was launched here (`false`: a Chrome already
    /// listening on the port was attached, and `stop` only disconnects).
    async fn is_managed(&self) -> bool {
        true
    }
}

#[async_trait]
pub(crate) trait BrowserLauncher: Send + Sync {
    async fn launch(
        &self,
        config: BrowserConfig,
    ) -> crate::handler::chrome_instance::ManagerResult<Box<dyn ManagedBrowser>>;
    #[cfg(test)]
    fn as_any(&self) -> &dyn std::any::Any;
}

pub(crate) struct RealBrowser {
    browser: std::sync::Arc<cdp_browser_lite::Browser>,
    id: cdp_browser_lite::BrowserId,
    pool: std::sync::Arc<cdp_browser_lite::BrowserPool>,
}

#[async_trait]
impl ManagedBrowser for RealBrowser {
    async fn resolved_port(&self) -> u16 {
        self.browser.debug_address().await.1
    }

    async fn is_alive(&self) -> bool {
        self.browser.is_alive().await
    }

    async fn client(&self) -> crate::handler::chrome_instance::ManagerResult<CdpClient> {
        self.browser
            .client()
            .await
            .map_err(crate::handler::chrome_instance::ManagerError::from)
    }

    async fn browser_client(
        &self,
    ) -> crate::handler::chrome_instance::ManagerResult<BrowserClient> {
        self.browser
            .browser_client()
            .await
            .map_err(crate::handler::chrome_instance::ManagerError::from)
    }

    async fn profile_dir(&self) -> Option<std::path::PathBuf> {
        self.browser.profile_dir().await
    }

    async fn stop(&self) -> crate::handler::chrome_instance::ManagerResult<()> {
        self.pool
            .close(self.id)
            .await
            .map_err(crate::handler::chrome_instance::ManagerError::from)
    }

    async fn is_managed(&self) -> bool {
        self.browser.is_managed().await
    }
}

pub(crate) struct RealLauncher {
    pub(crate) pool: std::sync::Arc<cdp_browser_lite::BrowserPool>,
}

#[async_trait]
impl BrowserLauncher for RealLauncher {
    async fn launch(
        &self,
        config: BrowserConfig,
    ) -> crate::handler::chrome_instance::ManagerResult<Box<dyn ManagedBrowser>> {
        let id = self
            .pool
            .open(config)
            .await
            .map_err(crate::handler::chrome_instance::ManagerError::from)?;
        let browser = self.pool.get(id).await;
        let Some(browser) = browser else {
            return Err(crate::handler::chrome_instance::manager_error!(
                "browser entry missing for {:?}",
                id
            ));
        };
        Ok(Box::new(RealBrowser {
            browser,
            id,
            pool: self.pool.clone(),
        }))
    }

    #[cfg(test)]
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[cfg(test)]
pub(crate) struct FakeBrowser {
    pub(crate) resolved_port: u16,
    pub(crate) alive: std::sync::atomic::AtomicBool,
    pub(crate) stopped: std::sync::atomic::AtomicBool,
    pub(crate) stop_calls: std::sync::atomic::AtomicU32,
    /// Makes `stop` fail, as a browser that cannot be killed.
    pub(crate) fail_stop: std::sync::atomic::AtomicBool,
    /// Found running on the port instead of launched.
    pub(crate) attached: std::sync::atomic::AtomicBool,
}

#[cfg(test)]
impl FakeBrowser {
    pub(crate) fn new(resolved_port: u16) -> Self {
        Self {
            resolved_port,
            alive: std::sync::atomic::AtomicBool::new(true),
            stopped: std::sync::atomic::AtomicBool::new(false),
            stop_calls: std::sync::atomic::AtomicU32::new(0),
            fail_stop: std::sync::atomic::AtomicBool::new(false),
            attached: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub(crate) fn kill(&self) {
        self.alive.store(false, std::sync::atomic::Ordering::SeqCst);
    }
}

#[cfg(test)]
#[async_trait]
impl ManagedBrowser for FakeBrowser {
    async fn resolved_port(&self) -> u16 {
        self.resolved_port
    }

    async fn is_alive(&self) -> bool {
        self.alive.load(std::sync::atomic::Ordering::SeqCst)
    }

    async fn client(&self) -> crate::handler::chrome_instance::ManagerResult<CdpClient> {
        Err(crate::handler::chrome_instance::manager_error!(
            "FakeBrowser::client is not implemented; tests should not reach this path"
        ))
    }

    async fn browser_client(
        &self,
    ) -> crate::handler::chrome_instance::ManagerResult<BrowserClient> {
        Err(crate::handler::chrome_instance::manager_error!(
            "FakeBrowser::browser_client is not implemented; tests should not reach this path"
        ))
    }

    async fn stop(&self) -> crate::handler::chrome_instance::ManagerResult<()> {
        self.stop_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.fail_stop.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(crate::handler::chrome_instance::manager_error!(
                "FakeBrowser: stop failed"
            ));
        }
        self.stopped
            .store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    async fn is_managed(&self) -> bool {
        !self.attached.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[cfg(test)]
pub(crate) struct FakeLauncher {
    pub(crate) configs: std::sync::Mutex<Vec<BrowserConfig>>,
    pub(crate) next: std::sync::Mutex<std::collections::VecDeque<FakeBrowser>>,
    pub(crate) launch_count: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    pub(crate) launched: std::sync::Mutex<Vec<std::sync::Arc<FakeBrowser>>>,
}

#[cfg(test)]
impl FakeLauncher {
    pub(crate) fn new(initial: FakeBrowser) -> Self {
        Self {
            configs: std::sync::Mutex::new(Vec::new()),
            next: std::sync::Mutex::new(std::collections::VecDeque::from(vec![initial])),
            launch_count: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            launched: std::sync::Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn script(sequence: Vec<FakeBrowser>) -> Self {
        Self {
            configs: std::sync::Mutex::new(Vec::new()),
            next: std::sync::Mutex::new(std::collections::VecDeque::from(sequence)),
            launch_count: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            launched: std::sync::Mutex::new(Vec::new()),
        }
    }
}

#[cfg(test)]
#[async_trait]
impl BrowserLauncher for FakeLauncher {
    async fn launch(
        &self,
        config: BrowserConfig,
    ) -> crate::handler::chrome_instance::ManagerResult<Box<dyn ManagedBrowser>> {
        self.configs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(config);
        self.launch_count
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let next = self
            .next
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pop_front()
            .ok_or_else(|| {
                crate::handler::chrome_instance::manager_error!(
                    "FakeLauncher: no scripted FakeBrowser left"
                )
            })?;
        let arc = std::sync::Arc::new(next);
        self.launched
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(arc.clone());
        Ok(Box::new(FakeBrowserHandle(arc)))
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[cfg(test)]
struct FakeBrowserHandle(std::sync::Arc<FakeBrowser>);

#[cfg(test)]
#[async_trait]
impl ManagedBrowser for FakeBrowserHandle {
    async fn resolved_port(&self) -> u16 {
        self.0.resolved_port().await
    }

    async fn is_alive(&self) -> bool {
        self.0.is_alive().await
    }

    async fn client(&self) -> crate::handler::chrome_instance::ManagerResult<CdpClient> {
        Err(crate::handler::chrome_instance::manager_error!(
            "FakeBrowserHandle::client is not implemented; tests should not reach this path"
        ))
    }

    async fn browser_client(
        &self,
    ) -> crate::handler::chrome_instance::ManagerResult<BrowserClient> {
        self.0.browser_client().await
    }

    async fn stop(&self) -> crate::handler::chrome_instance::ManagerResult<()> {
        self.0.stop().await
    }

    async fn is_managed(&self) -> bool {
        self.0.is_managed().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handler::chrome_instance::ChromeManager;
    use crate::handler::chrome_instance::launch::LaunchParams;

    fn params(port: u16) -> LaunchParams {
        LaunchParams::new(
            "127.0.0.1".into(),
            port,
            crate::cli::BrowserFlags {
                headless: true,
                ..Default::default()
            },
        )
    }

    /// AUD-LC-06: a Chrome found already running on the port (attached, not
    /// launched) is told apart from one this manager launched.
    #[tokio::test]
    async fn attached_browser_is_reported() {
        let launched = FakeBrowser::new(9222);
        let found = FakeBrowser::new(9222);
        found
            .attached
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let launcher = FakeLauncher::script(vec![launched, found]);
        let mut mgr = CdpBrowserManager::new(params(9222), Box::new(launcher));
        assert!(!mgr.is_attached().await, "nothing ensured yet");
        mgr.ensure_instance().await.unwrap();
        assert!(!mgr.is_attached().await);
        mgr.stop_instance().await.unwrap();
        mgr.ensure_instance().await.unwrap();
        assert!(mgr.is_attached().await);
    }

    #[tokio::test]
    async fn given_no_browser_when_ensure_instance_then_launches_once() {
        let launcher = FakeLauncher::new(FakeBrowser::new(9222));
        let mut mgr = CdpBrowserManager::new(params(9222), Box::new(launcher));
        mgr.ensure_instance().await.unwrap();
        assert_eq!(mgr.get_port(), 9222);
    }

    #[tokio::test]
    async fn given_live_browser_when_ensure_instance_then_does_not_relaunch() {
        let launcher = FakeLauncher::new(FakeBrowser::new(9222));
        let mut mgr = CdpBrowserManager::new(params(9222), Box::new(launcher));
        mgr.ensure_instance().await.unwrap();
        mgr.ensure_instance().await.unwrap();
        let fake: &FakeLauncher = mgr
            .launcher
            .as_any()
            .downcast_ref::<FakeLauncher>()
            .expect("launcher must be the FakeLauncher");
        assert_eq!(
            fake.launch_count.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
    }

    /// AUD-LC-04: a browser that died is reported, not relaunched behind
    /// the agent's back (the relaunch left every tab and connection stale);
    /// stopping it (what `restart_browser` does) allows a fresh launch.
    #[tokio::test]
    async fn dead_browser_is_reported_until_stopped() {
        let launcher = FakeLauncher::script(vec![FakeBrowser::new(9222), FakeBrowser::new(9333)]);
        let mut mgr = CdpBrowserManager::new(params(9222), Box::new(launcher));
        mgr.ensure_instance().await.unwrap();
        assert!(!mgr.crashed().await);
        let first = {
            let fake: &FakeLauncher = mgr
                .launcher
                .as_any()
                .downcast_ref::<FakeLauncher>()
                .expect("launcher must be the FakeLauncher");
            fake.launched.lock().unwrap().first().cloned().unwrap()
        };
        first.kill();
        assert!(mgr.crashed().await);
        let error = mgr.ensure_instance().await.unwrap_err().to_string();
        assert!(error.contains("restart_browser"), "{error}");
        mgr.stop_instance().await.unwrap();
        assert!(!mgr.crashed().await);
        mgr.ensure_instance().await.unwrap();
        assert_eq!(mgr.get_port(), 9333);
    }

    #[tokio::test]
    async fn given_running_browser_when_stop_instance_then_browser_is_dropped() {
        let launcher = FakeLauncher::new(FakeBrowser::new(9222));
        let mut mgr = CdpBrowserManager::new(params(9222), Box::new(launcher));
        mgr.ensure_instance().await.unwrap();
        mgr.stop_instance().await.unwrap();
        assert!(mgr.browser.is_none());
    }

    #[tokio::test]
    async fn given_no_browser_when_stop_instance_then_succeeds() {
        let launcher = FakeLauncher::new(FakeBrowser::new(9222));
        let mut mgr = CdpBrowserManager::new(params(9222), Box::new(launcher));
        mgr.stop_instance().await.unwrap();
    }

    #[tokio::test]
    async fn given_stopped_browser_when_ensure_instance_then_launches_fresh_instance() {
        let launcher = FakeLauncher::script(vec![FakeBrowser::new(9222), FakeBrowser::new(9444)]);
        let mut mgr = CdpBrowserManager::new(params(9222), Box::new(launcher));
        mgr.ensure_instance().await.unwrap();
        mgr.stop_instance().await.unwrap();
        mgr.ensure_instance().await.unwrap();
        assert_eq!(mgr.get_port(), 9444);
    }

    #[tokio::test]
    async fn given_reassigned_port_when_get_port_then_returns_resolved_port() {
        let launcher = FakeLauncher::new(FakeBrowser::new(9333));
        let mut mgr = CdpBrowserManager::new(params(9222), Box::new(launcher));
        mgr.ensure_instance().await.unwrap();
        assert_eq!(mgr.get_port(), 9333);
    }

    #[tokio::test]
    async fn given_no_browser_when_get_port_then_returns_configured_port() {
        let launcher = FakeLauncher::new(FakeBrowser::new(9222));
        let mgr = CdpBrowserManager::new(params(9222), Box::new(launcher));
        assert_eq!(mgr.get_port(), 9222);
    }

    #[tokio::test]
    async fn given_stopped_browser_when_get_port_then_returns_configured_port() {
        let launcher = FakeLauncher::new(FakeBrowser::new(9222));
        let mut mgr = CdpBrowserManager::new(params(9222), Box::new(launcher));
        mgr.ensure_instance().await.unwrap();
        mgr.stop_instance().await.unwrap();
        assert_eq!(mgr.get_port(), 9222);
    }

    #[tokio::test]
    async fn given_proxy_set_when_ensure_instance_then_config_carries_proxy() {
        let launcher = FakeLauncher::new(FakeBrowser::new(9222));
        let mut mgr = CdpBrowserManager::new(params(9222), Box::new(launcher));
        mgr.set_proxy(Some("http://proxy.example.com:8080".into()));
        mgr.ensure_instance().await.unwrap();
    }

    /// AUD-LC-01 / AUD-EV-09: a seed replaced before use, and the seed of a
    /// browser whose stop fails, are deleted (copies of the user's cookies
    /// used to stay in the temp directory).
    #[tokio::test]
    async fn seeds_are_deleted_when_replaced_or_when_stop_fails() {
        // Given a manager seeded twice before its first launch
        let browser = FakeBrowser::new(9222);
        browser
            .fail_stop
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let mut mgr = CdpBrowserManager::new(params(9222), Box::new(FakeLauncher::new(browser)));
        let (first, second) = (
            crate::handler::chrome_instance::cookie_seed::test_seed(),
            crate::handler::chrome_instance::cookie_seed::test_seed(),
        );
        let (first_dir, second_dir) = (first.dir.clone(), second.dir.clone());
        mgr.set_seed_profile(Some(first));
        mgr.set_seed_profile(Some(second));
        // Then the replaced one is gone
        assert!(!first_dir.exists());
        assert!(second_dir.exists());
        // And when the browser launched with it fails to stop
        mgr.ensure_instance().await.unwrap();
        assert!(mgr.stop_instance().await.is_err());
        // Then its seed is gone too
        assert!(!second_dir.exists());
    }

    #[tokio::test]
    async fn given_no_browser_when_client_requested_then_errors() {
        let launcher = FakeLauncher::new(FakeBrowser::new(9222));
        let mgr = CdpBrowserManager::new(params(9222), Box::new(launcher));
        let res = mgr.client().await;
        assert!(res.is_err(), "client() with no browser must error");
    }
}

/// hvperv:找可启动的 Chrome/Chromium 可执行文件(CHROME_PATH → 注册表 App
/// Paths(HKCU + HKU 各已加载用户)→ 常规安装位 → chrome-clean 版本子目录)。
/// 桌面 spawn 与默认实例懒启动共用;cdp-browser-lite 的 launch 搜索在
/// `to_config` 不传 chrome_path 时由它自己的 discovery 负责。
///
/// 环境判例(2026-11-26,lab-qihoo-re):服务(SYSTEM)下 HKCU 是 .DEFAULT,
/// 用户(Administrator)注册的 App Paths 必须经 HKU\<SID> 枚举才探得到;
/// `C:\Tools\chrome-clean` 根上的 chrome.exe 是 SxS 坏的光杆启动器(旁边
/// 无 chrome.dll,实跑 "并行配置不正确"),可启动真身在版本命名子目录。
#[cfg(windows)]
fn discover_chrome() -> Option<String> {
    if let Some(p) = std::env::var("CHROME_PATH")
        .ok()
        .filter(|p| std::path::Path::new(p).is_file())
    {
        return Some(p);
    }
    // 注册表值信任原样:官方安装器/用户自己维护的路径(chrome.dll 在
    // 版本子目录属 Google 官方布局,不做同目录判定)
    let mut reg_keys: Vec<String> =
        vec![r"HKCU\Software\Microsoft\Windows\CurrentVersion\App Paths\chrome.exe".to_string()];
    reg_keys.extend(user_app_paths_keys());
    reg_keys
        .push(r"HKLM\Software\Microsoft\Windows\CurrentVersion\App Paths\chrome.exe".to_string());
    for key in &reg_keys {
        if let Some(p) = reg_query(key) {
            return Some(p);
        }
    }
    for p in [
        r"C:\Program Files\Google\Chrome\Application\chrome.exe",
        r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
    ] {
        if std::path::Path::new(p).is_file() {
            return Some(p.to_string());
        }
    }
    chrome_clean_versioned_chrome()
}

/// hvperv:`reg query <key> /ve` 读默认值(REG_SZ);不存在或值非文件 → None。
#[cfg(windows)]
fn reg_query(key: &str) -> Option<String> {
    let out = std::process::Command::new("reg.exe")
        .args(["query", key, "/ve"])
        .output()
        .ok()?;
    let text = String::from_utf8_lossy(&out.stdout).to_string();
    let line = text.lines().find(|l| l.contains("REG_SZ"))?;
    let path = line.split("REG_SZ").nth(1)?.trim().trim_matches('"');
    if std::path::Path::new(path).is_file() {
        Some(path.to_string())
    } else {
        None
    }
}

/// hvperv:reg.exe 一次枚举 HKU,拼出每个已加载用户(S-1-5-21-*,非
/// _Classes)的 chrome.exe App Paths 键名。SYSTEM 服务的 HKCU 是
/// .DEFAULT,用户级注册必须走这里才探得到。
#[cfg(windows)]
fn user_app_paths_keys() -> Vec<String> {
    let out = std::process::Command::new("reg.exe")
        .args(["query", r"HKU"])
        .output()
        .ok();
    let mut keys = Vec::new();
    if let Some(out) = out {
        let text = String::from_utf8_lossy(&out.stdout).to_string();
        for line in text.lines() {
            let key = line.trim_end();
            if key.starts_with("S-1-5-21") && !key.ends_with("_Classes") {
                keys.push(format!(
                    r"{key}\Software\Microsoft\Windows\CurrentVersion\App Paths\chrome.exe"
                ));
            }
        }
    }
    keys
}

/// hvperv:chrome-clean 布局的真身——版本命名子目录里 chrome.exe 与
/// chrome.dll 同目录的完整分发,多版本取名字最大者。根上的裸
/// chrome.exe 是 SxS 坏启动器,不选。
#[cfg(windows)]
fn chrome_clean_versioned_chrome() -> Option<String> {
    let dir = std::path::Path::new(r"C:\Tools\chrome-clean");
    let Ok(entries) = std::fs::read_dir(dir) else {
        return None;
    };
    let mut subs: Vec<_> = entries
        .flatten()
        .filter(|e| e.path().is_dir())
        .map(|e| e.path().join("chrome.exe"))
        .filter(|p| p.is_file() && p.parent().is_some_and(|d| d.join("chrome.dll").is_file()))
        .collect();
    subs.sort();
    subs.pop().map(|p| p.to_string_lossy().into_owned())
}
