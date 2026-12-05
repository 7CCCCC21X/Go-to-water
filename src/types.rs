//! 通用类型与价格网格工具。
//!
//! 约定：所有价格都是“A 结果获胜”的概率价（0~1）。
//! - Bid = 买入 A；
//! - Ask = 卖出 A。没有 A 持仓时，用“买入 B @ (1 − ask)”实现，收益结构完全等价。

use serde::{Deserialize, Serialize};

pub type MarketId = String;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum QuoteSide {
    Bid,
    Ask,
}

impl QuoteSide {
    /// 成交后对 A 净持仓的方向：Bid 成交 +1，Ask 成交 −1。
    pub fn sign(self) -> f64 {
        match self {
            QuoteSide::Bid => 1.0,
            QuoteSide::Ask => -1.0,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            QuoteSide::Bid => "bid",
            QuoteSide::Ask => "ask",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct Level {
    pub price: f64,
    pub size: f64,
}

/// 盘口最优一档（以 A 结果概率价表示）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize)]
pub struct Top {
    pub bid: Option<Level>,
    pub ask: Option<Level>,
}

impl Top {
    pub fn mid(&self) -> Option<f64> {
        Some(0.5 * (self.bid?.price + self.ask?.price))
    }
}

const TICK_EPS: f64 = 1e-9;

/// 向下取整到 tick（买单用：只会让买价更低，不会多付）。
pub fn floor_tick(p: f64, tick: f64) -> f64 {
    ((p / tick) + TICK_EPS).floor() * tick
}

/// 向上取整到 tick（卖单用：只会让卖价更高）。
pub fn ceil_tick(p: f64, tick: f64) -> f64 {
    ((p / tick) - TICK_EPS).ceil() * tick
}

/// tick 对应的小数位数，例如 0.01 → 2，0.001 → 3。
pub fn tick_decimals(tick: f64) -> usize {
    let mut d = 0;
    let mut t = tick;
    while d < 8 && (t - t.round()).abs() > TICK_EPS {
        t *= 10.0;
        d += 1;
    }
    d
}

/// 把价格转成整数 tick 数（用于比较、作为 map key）。
pub fn price_ticks(p: f64, tick: f64) -> i64 {
    (p / tick).round() as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tick_rounding_is_conservative() {
        assert!((floor_tick(0.4567, 0.01) - 0.45).abs() < 1e-12);
        assert!((ceil_tick(0.4512, 0.01) - 0.46).abs() < 1e-12);
        // 已经在网格上的价格不应被移动（浮点误差保护）
        assert!((floor_tick(0.45, 0.01) - 0.45).abs() < 1e-12);
        assert!((ceil_tick(0.45, 0.01) - 0.45).abs() < 1e-12);
        assert!((ceil_tick(0.7, 0.001) - 0.7).abs() < 1e-12);
        assert!((floor_tick(0.29, 0.01) - 0.29).abs() < 1e-12);
    }

    #[test]
    fn decimals() {
        assert_eq!(tick_decimals(0.01), 2);
        assert_eq!(tick_decimals(0.001), 3);
        assert_eq!(tick_decimals(0.1), 1);
    }
}
