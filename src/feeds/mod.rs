//! 外部数据源。每个数据源是一个独立的 tokio 任务，只通过 [`crate::engine::Event`] 和引擎通信。
//!
//! - [`odds_api`]：The Odds API v4（传统体育，NBA 等），带月度额度预算
//! - [`manual`]：手动赔率文件（从比价网站读数后写入，保存即生效；电竞没有 API 时的过渡方案）
//! - [`polymarket`]：Polymarket 市场频道 WebSocket（只读，实时参考价）+ Gamma 查 token/开赛时间

pub mod manual;
pub mod odds_api;
pub mod polymarket;

/// 队名归一化：只保留字母数字并转小写，用于跨数据源匹配。
pub fn normalize_name(s: &str) -> String {
    s.chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(|c| c.to_lowercase())
        .collect()
}

#[cfg(test)]
mod tests {
    #[test]
    fn normalize() {
        assert_eq!(super::normalize_name("THE ONE"), "theone");
        assert_eq!(
            super::normalize_name("Los Angeles Lakers"),
            "losangeleslakers"
        );
        assert_eq!(super::normalize_name("MOUZ."), "mouz");
    }
}
