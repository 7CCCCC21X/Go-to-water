//! 外部数据源。每个数据源是一个独立的 tokio 任务，只通过 [`crate::engine::Event`] 和引擎通信。
//!
//! - [`odds_api`]：The Odds API v4（传统体育，NBA 等），带月度额度预算
//! - [`oddspapi`]：OddsPapi v5（电竞自动接，传统体育可选），自己记请求次数、按月度额度均摊
//! - [`manual`]：手动赔率文件（从比价网站读数后写入，保存即生效）
//! - [`polymarket`]：Polymarket 市场频道 WebSocket（只读，实时参考价）+ Gamma 查 token/开赛时间

pub mod kalshi;
pub mod manual;
pub mod odds_api;
pub mod oddspapi;
pub mod polymarket;

use crate::types::MarketId;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

/// 队名归一化：只保留字母数字并转小写，用于跨数据源匹配。
pub fn normalize_name(s: &str) -> String {
    s.chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(|c| c.to_lowercase())
        .collect()
}

/// “请尽快刷新赔率”的信号：一组市场 id + 唤醒。
/// 用集合而不是无界队列：引擎每秒都可能请求，轮询任务停摆（额度用完）时也不会无限堆积。
#[derive(Clone, Default)]
pub struct RefreshSignal {
    inner: Arc<(Mutex<HashSet<MarketId>>, Notify)>,
}

impl RefreshSignal {
    pub fn request(&self, market: &str) {
        let mut set = self.inner.0.lock().unwrap_or_else(|e| e.into_inner());
        if set.insert(market.to_string()) {
            self.inner.1.notify_one();
        }
    }

    /// 取走所有待刷新的市场。
    pub fn take(&self) -> HashSet<MarketId> {
        std::mem::take(&mut *self.inner.0.lock().unwrap_or_else(|e| e.into_inner()))
    }

    pub fn pending(&self) -> usize {
        self.inner.0.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    pub async fn notified(&self) {
        self.inner.1.notified().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize() {
        assert_eq!(normalize_name("THE ONE"), "theone");
        assert_eq!(normalize_name("Los Angeles Lakers"), "losangeleslakers");
        assert_eq!(normalize_name("MOUZ."), "mouz");
    }

    #[test]
    fn refresh_signal_is_bounded() {
        let r = RefreshSignal::default();
        for _ in 0..10_000 {
            r.request("m1");
            r.request("m2");
        }
        assert_eq!(r.pending(), 2, "占用只和市场数有关");
        assert_eq!(r.take().len(), 2);
        assert_eq!(r.pending(), 0);
    }
}
