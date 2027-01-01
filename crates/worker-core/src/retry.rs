//! 步级退避重试（DBOS StepOptions 面）。
//!
//! 判例（2026-12-31 evo 第一差距）：平台自带完整退避机制
//! （max_attempts/interval/backoff_rate/max_interval + should_retry
//! 谓词分流 4xx/5xx），缺省 max_attempts=1 = 关闭——全栈无选项 step 形
//! 一步即死 ERROR 终态，靠人肉 rerun（quake q3005 风暴 + broker code=7
//! deadline 三波手跑实证）。
//!
//! 分类分两层（err-type-migration 判例，Temporal ApplicationFailure 模型）：
//! - 类型层：worker 错误枚举 impl [`TransientError`]——variant 即语义，
//!   域专属裁定写在各自 impl（如 shell 脚本错全判永久）
//! - 共享族：[`is_transient_msg`] 收编全舰队共有的消息族——限流族
//!   （q3005/429/调用API过于频繁/限流等待）、broker 暂态族（code=7
//!   deadline「may still complete」——at-least-once 下重试安全，读层按
//!   doc_id 去重兜重复）、网络族（网络错误/timeout/connection）、代理
//!   探活族（消息生产方就是 worker-core probe.rs 自身）。
//!   不可重试：code=3 topic 缺失（配置错）、code=87/10 schema/超限
//!   （数据形错——重试同结果）、语法/凭据错。
//! Display 泛型分类器（display()）已随迁移退役。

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

/// 类型层瞬态分类契约：错误枚举自己声明哪些失败可重试——分类上移到
/// 拥有错误语义的类型（variant 即裁定面），共享消息族委托
/// [`is_transient_msg`] 兜底
pub trait TransientError: std::error::Error {
    fn is_transient(&self) -> bool;
}

/// 类型层分类步选项（舰队统一挂法）：
/// `dbos::step_with(name, worker_core::retry::typed::<MyError>(), body)`
pub fn typed<E>() -> StepOptions<E>
where
    E: TransientError + Send + Sync + 'static,
{
    transient::<E>().should_retry(|e: &dbos::Error<E>| match e {
        dbos::Error::Application(app) => app.is_transient(),
        _ => false,
    })
}

/// 共享族消息分类（限流/broker 暂态/网络/代理探活）——各 worker 的
/// [`TransientError`] impl 委托此处，不自建子串表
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
        // 代理探活族（probe.rs 自产消息——代理池抖动经典瞬态）
        || contains("探活失败")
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
        assert!(is_transient_msg("代理 socks5://proxy-pool:1080 探活失败: timeout"));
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
