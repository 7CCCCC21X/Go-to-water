//! 持仓与风控。
//!
//! 二元盘里，同时持有 1 股 A 和 1 股 B 稳拿 1 美元（无风险）。所以真正的风险是：
//! - 净仓 = A − B（股）；
//! - 最坏情况亏损 = −min(A 赢时的盈亏, B 赢时的盈亏)。
//!
//! 注意：撤单只能撤掉挂单，撤不掉已经成交的仓位。开赛前的“全撤”之后，
//! 手里的净仓会原样带进比赛，这部分风险要靠只减仓阶段和最坏亏损上限来控制。

use crate::types::QuoteSide;
use serde::{Deserialize, Serialize};

/// 一笔报价在链上/撮合层的实际执行方式。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Execution {
    /// Bid：买入 A @ 报价
    BuyA,
    /// Bid：卖出手上的 B @ (1 − 报价)（释放资金，不需要 merge）
    SellB,
    /// Ask：卖出手上的 A @ 报价
    SellA,
    /// Ask：买入 B @ (1 − 报价)
    BuyB,
}

impl Execution {
    /// 有对应持仓时优先“卖出平仓”，否则“买入另一边”。
    /// 买入另一边会让资金被双边占用（A、B 各一份），要 merge 才能释放。
    pub fn choose(side: QuoteSide, pos: &Position, size: f64) -> Execution {
        match side {
            QuoteSide::Bid if pos.b >= size => Execution::SellB,
            QuoteSide::Bid => Execution::BuyA,
            QuoteSide::Ask if pos.a >= size => Execution::SellA,
            QuoteSide::Ask => Execution::BuyB,
        }
    }

    pub fn side(self) -> QuoteSide {
        match self {
            Execution::BuyA | Execution::SellB => QuoteSide::Bid,
            Execution::SellA | Execution::BuyB => QuoteSide::Ask,
        }
    }

    /// 是否交易 A 结果的 token（否则交易 B）。
    pub fn trades_a(self) -> bool {
        matches!(self, Execution::BuyA | Execution::SellA)
    }

    pub fn is_buy(self) -> bool {
        matches!(self, Execution::BuyA | Execution::BuyB)
    }

    /// 该执行方式下 token 的实际成交价（报价是 A 计价）。
    pub fn token_price(self, quote_price: f64) -> f64 {
        if self.trades_a() {
            quote_price
        } else {
            1.0 - quote_price
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Position {
    /// A 结果 token 持仓（股）
    pub a: f64,
    /// B 结果 token 持仓（股）
    pub b: f64,
    /// 现金流（买入为负，卖出为正，已扣手续费）
    pub cash: f64,
    pub fees: f64,
    pub volume: f64,
    pub fills: u64,
}

impl Position {
    /// 记录一笔成交。`quote_price` 是 A 计价的报价。
    pub fn apply(&mut self, exec: Execution, quote_price: f64, shares: f64, fee: f64) {
        let px = exec.token_price(quote_price);
        match exec {
            Execution::BuyA => {
                self.a += shares;
                self.cash -= px * shares;
            }
            Execution::SellA => {
                self.a -= shares;
                self.cash += px * shares;
            }
            Execution::BuyB => {
                self.b += shares;
                self.cash -= px * shares;
            }
            Execution::SellB => {
                self.b -= shares;
                self.cash += px * shares;
            }
        }
        self.cash -= fee;
        self.fees += fee;
        self.volume += shares;
        self.fills += 1;
    }

    pub fn net(&self) -> f64 {
        self.a - self.b
    }

    pub fn pnl_if_a_wins(&self) -> f64 {
        self.cash + self.a
    }

    pub fn pnl_if_b_wins(&self) -> f64 {
        self.cash + self.b
    }

    pub fn worst_case_loss(&self) -> f64 {
        (-self.pnl_if_a_wins().min(self.pnl_if_b_wins())).max(0.0)
    }

    /// 按公允价估值的盈亏。
    pub fn mark(&self, p: f64) -> f64 {
        self.cash + p * self.a + (1.0 - p) * self.b
    }

    /// 在“最坏亏损 ≤ limit”的约束下，该方向按价格 p 最多还能成交多少股。
    ///
    /// Bid 成交 s 股：B 赢时盈亏减少 p·s；Ask 成交：A 赢时减少 (1−p)·s。
    /// 减仓方向（例如多 A 时卖出）会先改善最坏情况，所以上限自然更大。
    pub fn size_cap(&self, side: QuoteSide, p: f64, limit: f64) -> f64 {
        let p = p.clamp(1e-6, 1.0 - 1e-6);
        match side {
            QuoteSide::Bid => ((limit + self.pnl_if_b_wins()) / p).max(0.0),
            QuoteSide::Ask => ((limit + self.pnl_if_a_wins()) / (1.0 - p)).max(0.0),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RiskConfig {
    /// 单场最坏亏损上限（美元）。
    pub max_event_loss: f64,
    /// 所有场次最坏亏损之和的上限（美元）。达到后全局只允许减仓。
    pub max_total_loss: f64,
}

impl Default for RiskConfig {
    fn default() -> Self {
        Self {
            max_event_loss: 150.0,
            max_total_loss: 500.0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn close(a: f64, b: f64) -> bool {
        (a - b).abs() < 1e-9
    }

    #[test]
    fn both_sides_filled_is_riskless_spread() {
        let mut p = Position::default();
        p.apply(Execution::BuyA, 0.47, 100.0, 0.0);
        p.apply(Execution::BuyB, 0.53, 100.0, 0.0); // 卖 A @ 0.53 = 买 B @ 0.47
        assert!(close(p.net(), 0.0));
        assert!(close(p.pnl_if_a_wins(), 6.0));
        assert!(close(p.pnl_if_b_wins(), 6.0));
        assert!(close(p.worst_case_loss(), 0.0));
    }

    #[test]
    fn sell_and_buy_other_side_are_equivalent() {
        let mut x = Position::default();
        x.apply(Execution::BuyA, 0.40, 50.0, 0.0);
        let mut y = x.clone();
        x.apply(Execution::SellA, 0.45, 50.0, 0.0);
        y.apply(Execution::BuyB, 0.45, 50.0, 0.0);
        assert!(close(x.pnl_if_a_wins(), y.pnl_if_a_wins()));
        assert!(close(x.pnl_if_b_wins(), y.pnl_if_b_wins()));
        assert!(close(x.pnl_if_a_wins(), 2.5));
    }

    #[test]
    fn worst_case_and_caps() {
        let mut p = Position::default();
        p.apply(Execution::BuyA, 0.60, 100.0, 0.5);
        // B 赢：亏 60 + 0.5
        assert!(close(p.worst_case_loss(), 60.5));
        // 上限 100：B 赢方向还剩 39.5，按 0.6 还能买 65.83 股
        assert!(close(p.size_cap(QuoteSide::Bid, 0.6, 100.0), 39.5 / 0.6));
        // 卖出方向：A 赢时盈亏 = 39.5，上限很宽
        assert!(p.size_cap(QuoteSide::Ask, 0.6, 100.0) > 300.0);
        assert!(close(p.mark(0.6), -0.5));
    }

    #[test]
    fn execution_choice() {
        let mut p = Position::default();
        assert_eq!(Execution::choose(QuoteSide::Ask, &p, 10.0), Execution::BuyB);
        p.apply(Execution::BuyA, 0.5, 20.0, 0.0);
        assert_eq!(
            Execution::choose(QuoteSide::Ask, &p, 10.0),
            Execution::SellA
        );
        assert_eq!(Execution::choose(QuoteSide::Ask, &p, 30.0), Execution::BuyB);
        assert_eq!(Execution::choose(QuoteSide::Bid, &p, 10.0), Execution::BuyA);
        assert!(close(Execution::BuyB.token_price(0.53), 0.47));
    }
}
