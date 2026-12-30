//! /ui 人机争用仲裁：Controller lease（selkies 三态角色的简化移植）。
//!
//! 用户裁定（2026-12-30）：争用用**状态锁定**——人工上 /ui 操作时锁住
//! 浏览器实例，自动化（agent 工具/worker-browser）让位；主场景是手动
//! 登录（人工完成 captcha/登录，登录态由持久 profile 承接，自动化后接）。
//!
//! 语义（借 selkies input/authority）：
//! - **controller**：独占输入权。首个交互的 /ui 客户端获得；显式接管
//!   （takeover 消息）可夺；3s 无输入自动降级为 viewer（空窗允许接管）。
//! - **viewer**：只读看帧，输入消息被服务端拒并回执降级提示。
//! - **agent 闸门**：持锁期间工具（navigate 等自动化动作）被拒——工具
//!   handler 过 `gate()`；锁释放（3s 空窗/显式释放）自动放行。
//!
//! 锁粒度 = (instance, tab)：人工看着哪个 tab 就锁哪个，其他 tab 的
//! 自动化不受影响（实例级锁会误伤 worker 在别的 tab 的活）。

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::Mutex;

/// 输入空窗多久降级（selkies 语义 3s；远程操作网络抖动安全）。
const IDLE_RELEASE: Duration = Duration::from_secs(3);

pub(crate) type StreamKey = (String, String);

struct LeaseState {
    /// 持锁代际号（每次易主 +1；旧 controller 迟到消息按代际拒）。
    generation: AtomicU64,
    /// 当前 controller 的连接 id 与最后输入时刻。
    controller: Mutex<Option<Controller>>,
}

#[derive(Clone)]
struct Controller {
    conn: u64,
    last_input: std::time::Instant,
}

/// /ui 侧租约注册表。
#[derive(Default)]
pub(crate) struct UiLeases {
    states: Mutex<HashMap<StreamKey, std::sync::Arc<LeaseState>>>,
}

impl UiLeases {
    async fn state_of(&self, key: &StreamKey) -> std::sync::Arc<LeaseState> {
        let mut map = self.states.lock().await;
        map.entry(key.clone()).or_insert_with(|| {
            std::sync::Arc::new(LeaseState {
                generation: AtomicU64::new(0),
                controller: Mutex::new(None),
            })
        })
        .clone()
    }

    /// 连接上线时请求 controller。锁空（含空窗过期）即得；被他人持有则
    /// 成 viewer（除非 `takeover`：显式接管，selkies 的 controller 抢占）。
    /// 返回 (generation, 是否 controller)。
    pub(crate) async fn claim(
        &self,
        key: &StreamKey,
        conn: u64,
        takeover: bool,
    ) -> (u64, bool) {
        let state = self.state_of(key).await;
        let mut controller = state.controller.lock().await;
        let held_alive = controller
            .as_ref()
            .is_some_and(|c| c.last_input.elapsed() < IDLE_RELEASE);
        if !held_alive || takeover {
            let generation = state.generation.fetch_add(1, Ordering::SeqCst) + 1;
            *controller = Some(Controller { conn, last_input: std::time::Instant::now() });
            (generation, true)
        } else {
            (state.generation.load(Ordering::SeqCst), false)
        }
    }

    /// 输入事件校验：controller 且代际一致才放行（迟到旧主消息拒）。
    /// 放行顺带刷新空窗计时。
    pub(crate) async fn allow_input(&self, key: &StreamKey, conn: u64, generation: u64) -> bool {
        let state = self.state_of(key).await;
        let mut controller = state.controller.lock().await;
        match controller.as_ref() {
            Some(c) if c.conn == conn && state.generation.load(Ordering::SeqCst) == generation => {
                controller.as_mut().unwrap().last_input = std::time::Instant::now();
                true
            }
            _ => false,
        }
    }

    /// 主动释放（断连/显式 release）。
    pub(crate) async fn release(&self, key: &StreamKey, conn: u64, generation: u64) {
        let state = self.state_of(key).await;
        let mut controller = state.controller.lock().await;
        if controller.as_ref().is_some_and(|c| c.conn == conn)
            && state.generation.load(Ordering::SeqCst) == generation
        {
            *controller = None;
        }
    }

    /// agent 闸门：工具调用前问「人类是否正在操作这个 tab」。
    /// 持锁且未空窗 → 拒（调用方转告 busy）。
    pub(crate) async fn human_holds(&self, key: &StreamKey) -> bool {
        let state = self.state_of(key).await;
        let controller = state.controller.lock().await;
        let held = controller
            .as_ref()
            .is_some_and(|c| c.last_input.elapsed() < IDLE_RELEASE);
        held
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> StreamKey {
        ("default".into(), "tab-1".into())
    }

    #[tokio::test]
    async fn first_claim_wins_and_second_is_viewer() {
        let leases = UiLeases::default();
        let (generation, is_ctrl) = leases.claim(&key(), 1, false).await;
        assert!(is_ctrl);
        let (_, is_ctrl2) = leases.claim(&key(), 2, false).await;
        assert!(!is_ctrl2, "持锁中第二连接只能是 viewer");
        assert!(leases.allow_input(&key(), 1, generation).await);
        assert!(!leases.allow_input(&key(), 2, generation).await);
    }

    #[tokio::test]
    async fn takeover_changes_generation() {
        let leases = UiLeases::default();
        let (gen1, _) = leases.claim(&key(), 1, false).await;
        let (gen2, is_ctrl) = leases.claim(&key(), 2, true).await;
        assert!(is_ctrl);
        assert!(gen2 > gen1, "接管必须换代际");
        assert!(!leases.allow_input(&key(), 1, gen1).await, "旧主迟到消息拒");
        assert!(leases.allow_input(&key(), 2, gen2).await);
    }

    #[tokio::test]
    async fn release_frees_the_lease() {
        let leases = UiLeases::default();
        let (generation, _) = leases.claim(&key(), 1, false).await;
        assert!(leases.human_holds(&key()).await);
        leases.release(&key(), 1, generation).await;
        assert!(!leases.human_holds(&key()).await);
        let (_, is_ctrl) = leases.claim(&key(), 3, false).await;
        assert!(is_ctrl, "释放后可再得");
    }

    #[tokio::test]
    async fn idle_window_expires() {
        let leases = UiLeases::default();
        let (generation, _) = leases.claim(&key(), 1, false).await;
        // 手动把空窗拨过线
        {
            let state = leases.state_of(&key()).await;
            let mut controller = state.controller.lock().await;
            controller.as_mut().unwrap().last_input =
                std::time::Instant::now() - IDLE_RELEASE - Duration::from_millis(1);
        }
        let _ = generation;
        let (_, is_ctrl) = leases.claim(&key(), 2, false).await;
        assert!(is_ctrl, "空窗过期后新连接可无抢占取锁");
    }
}
