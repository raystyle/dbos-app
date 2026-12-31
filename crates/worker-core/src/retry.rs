//! 步级退避重试（DBOS StepOptions 面）。
//!
//! 判例（2026-12-31 evo 第一差距）：平台自带完整退避机制
//! （max_attempts/interval/backoff_rate/max_interval + should_retry
//! 谓词分流 4xx/5xx），缺省 max_attempts=1 = 关闭——全栈无选项 step 形
//! 一步即死 ERROR 终态，靠人肉 rerun（quake q3005 风暴 + broker code=7
//! deadline 三波手跑实证）。
//!
//! 本模块给全栈一个统一瞬态策略 + 错误消息分类器：
//! - 可重试信号：限流族（q3005/429/调用API过于频繁/限流等待）、
//!   broker 暂态族（code=7 deadline「may still complete」——at-least-once
//!   下重试安全，读层按 doc_id 去重兜重复）、网络族（网络错误/timeout/
//!   connection）
//! - 不可重试：code=3 topic 缺失（配置错）、code=87/10 schema/超限
//!   （数据形错——重试同结果）、语法/凭据错

use dbos::StepOptions;
use std::time::Duration;

/// 全栈瞬态策略：5 次，5s 起倍增至 5min 帽。
/// 尺寸依据（实测）：quake 静默期 30s → 5s/10s/20s/40s 序列恰穿一轮；
/// broker deadline 晚点完成通常 <60s
pub fn transient<E>() -> StepOptions<E> {
    StepOptions {
        max_attempts: 5,
        interval: Duration::from_secs(5),
        backoff_rate: 2.0,
        max_interval: Duration::from_secs(300),
        ..Default::default()
    }
}

/// 全 worker 通用的 Display 分类步选项：错误枚举（thiserror 形）
/// 的 Display 串过消息分类器。
/// 判例（R1 裁定 #5）：一次定义，全舰队 step_with 直接挂——
/// `dbos::step_with(name, worker_core::retry::display::<MyError>(), body)`
/// 注：消息子串是过渡形（R1 判例：终态应上移错误类型层，见 backlog）
pub fn display<E>() -> StepOptions<E>
where
    E: std::error::Error + Send + Sync + 'static,
{
    StepOptions {
        max_attempts: 5,
        interval: Duration::from_secs(5),
        backoff_rate: 2.0,
        max_interval: Duration::from_secs(300),
        ..Default::default()
    }
    .should_retry(|e: &dbos::Error<E>| match e {
        dbos::Error::Application(app) => is_transient_msg(&app.to_string()),
        _ => false,
    })
}

/// 消息级瞬态分类（worker 错误 enum 是 kind+String 形，统一走消息匹配）
pub fn is_transient_msg(msg: &str) -> bool {
    let s = msg.as_bytes();
    let contains = |pat: &str| {
        let p = pat.as_bytes();
        s.windows(p.len().max(1)).any(|w| w == p)
    };
    // 限流族
    contains("q3005")
        || contains("调用API过于频繁")
        || contains("限流等待超限")
        || contains("Retry-After")
        // broker 暂态族（code=7 deadline：写可能已完成，重试由读层去重兜）
        || contains("code=7")
        || contains("deadline passed")
        || contains("may still complete")
        // 网络族
        || contains("网络错误")
        || contains("timeout")
        || contains("Timeout")
        || contains("connection")
        || contains("temporarily unavailable")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_transient_vs_permanent() {
        assert!(is_transient_msg("code=\"q3005\" message=调用API过于频繁"));
        assert!(is_transient_msg(
            "broker 拒绝 (topic=quake-service part=0 code=7): the request's deadline passed"
        ));
        assert!(is_transient_msg("限流等待超限（需 3000ms）"));
        assert!(is_transient_msg("网络错误: connection reset"));
        // 不可重试族
        assert!(!is_transient_msg(
            "broker 拒绝 (topic=x part=0 code=3): does not host this topic-partition"
        ));
        assert!(!is_transient_msg("broker 拒绝 (topic=x part=0 code=87)"));
        assert!(!is_transient_msg("broker 拒绝 (topic=x part=0 code=10)"));
        assert!(!is_transient_msg("code=\"q3015\" message=查询语句解析错误"));
        assert!(!is_transient_msg("未设置 QUAKE_API_KEY 环境变量"));
    }

    #[test]
    fn transient_policy_shape() {
        let o = transient::<dbos::EngineOnly>();
        assert_eq!(o.max_attempts, 5);
        assert_eq!(o.interval, Duration::from_secs(5));
        assert_eq!(o.max_interval, Duration::from_secs(300));
    }
}
