//! 持仓与风控。
//!
//! 二元盘里，同时持有 1 股 A 和 1 股 B 稳拿 1 美元（无风险）。所以真正的风险是：
//! - 净仓 = A − B（股）；
//! - 最坏情况亏损 = −min(A 赢时的盈亏, B 赢时的盈亏)。
//!
//! 风控必须把**所有未终结的订单**（待确认、在簿、部分成交余量、撤单中、状态未知）都算进去：
//! 它们随时可能成交，只看已成交仓位会让多场同时成交时击穿全局上限。见 [`committed_worst_case`]。
//!
//! 注意：撤单只能撤掉挂单，撤不掉已经成交的仓位。开赛前的“全撤”之后，
//! 手里的净仓会原样带进比赛，这部分风险要靠只减仓阶段和最坏亏损上限来控制。

use crate::types::QuoteSide;
use serde::{Deserialize, Serialize};

/// 一笔报价在撮合层的实际执行方式。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Execution {
    /// Bid：买入 A @ 报价
    BuyA,
    /// Bid：卖出手上的 B @ (1 − 报价)
    SellB,
    /// Ask：卖出手上的 A @ 报价
    SellA,
    /// Ask：买入 B @ (1 − 报价)
    BuyB,
}

impl Execution {
    /// 默认（`allow_sell = false`）：买单固定用“买 A”，卖单固定用“买 B”。
    /// 两侧永远不在同一个 token 上，成交归因和对账最简单，也是 Predict 文档推荐的双边报价方式；
    /// 代价是会同时持有 A 和 B（成对持有无风险，但资金要等结算或 merge 才释放）。
    /// `allow_sell = true` 时，有对应持仓就卖出平仓以释放资金。
    pub fn choose(side: QuoteSide, pos: &Position, size: f64, allow_sell: bool) -> Execution {
        Self::choose_sellable(side, pos.a, pos.b, size, allow_sell)
    }

    /// 同 [`Execution::choose`]，但按“可卖”的持仓判断（总持仓减去在途卖单已锁定的部分）。
    pub fn choose_sellable(
        side: QuoteSide,
        sellable_a: f64,
        sellable_b: f64,
        size: f64,
        allow_sell: bool,
    ) -> Execution {
        match side {
            QuoteSide::Bid if allow_sell && sellable_b + 1e-9 >= size => Execution::SellB,
            QuoteSide::Bid => Execution::BuyA,
            QuoteSide::Ask if allow_sell && sellable_a + 1e-9 >= size => Execution::SellA,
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

    /// 每股占用的 USDT：买入要付 token 价格，卖出不需要 USDT。
    pub fn collateral_per_share(self, quote_price: f64) -> f64 {
        if self.is_buy() {
            self.token_price(quote_price)
        } else {
            0.0
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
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
    /// 当前 A / B 持仓的成本（平均成本法）。`cash = 已实现盈亏 − basis_a − basis_b`，
    /// 重启后持仓以链上为准时，靠它把已实现盈亏带过去（见 [`Position::realized`]）。
    pub basis_a: f64,
    pub basis_b: f64,
}

impl Position {
    /// 记录一笔成交。`quote_price` 是 A 计价的报价。
    pub fn apply(&mut self, exec: Execution, quote_price: f64, shares: f64, fee: f64) {
        let px = exec.token_price(quote_price);
        // 卖出按平均成本减少 basis
        let reduce = |basis: &mut f64, held: f64| {
            if held > 1e-12 {
                *basis -= *basis * (shares / held).min(1.0);
            }
        };
        match exec {
            Execution::BuyA => {
                self.a += shares;
                self.cash -= px * shares;
                self.basis_a += px * shares;
            }
            Execution::SellA => {
                reduce(&mut self.basis_a, self.a);
                self.a -= shares;
                self.cash += px * shares;
            }
            Execution::BuyB => {
                self.b += shares;
                self.cash -= px * shares;
                self.basis_b += px * shares;
            }
            Execution::SellB => {
                reduce(&mut self.basis_b, self.b);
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

    /// 已实现盈亏（已扣手续费）：平掉的部分赚的/亏的钱，不含当前持仓。
    pub fn realized(&self) -> f64 {
        self.cash + self.basis_a + self.basis_b
    }

    /// 从链上持仓重建：`cost_*` 是当前持仓的成本，`realized` 是要带过来的已实现盈亏。
    pub fn rebuilt(a: f64, b: f64, cost_a: f64, cost_b: f64, realized: f64) -> Self {
        Self {
            a,
            b,
            basis_a: cost_a,
            basis_b: cost_b,
            cash: realized - cost_a - cost_b,
            ..Default::default()
        }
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
}

/// 一张未终结订单的风险视图（A 计价）。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct OpenExposure {
    pub side: QuoteSide,
    pub price: f64,
    pub remaining: f64,
}

/// 含所有未终结订单的最坏亏损。
///
/// 买单（Bid）成交只会降低“B 赢”时的盈亏，卖单（Ask）成交只会降低“A 赢”时的盈亏。
/// 所以最坏情况就是“所有买单都成交”或“所有卖单都成交”，取两者中更差的一个。
pub fn committed_worst_case(pos: &Position, orders: impl IntoIterator<Item = OpenExposure>) -> f64 {
    let (mut bid_cost, mut ask_cost) = (0.0, 0.0);
    for o in orders {
        let s = o.remaining.max(0.0);
        match o.side {
            QuoteSide::Bid => bid_cost += o.price * s,
            QuoteSide::Ask => ask_cost += (1.0 - o.price) * s,
        }
    }
    let if_bids = -(pos.pnl_if_b_wins() - bid_cost);
    let if_asks = -(pos.pnl_if_a_wins() - ask_cost);
    if_bids.max(if_asks).max(0.0)
}

/// 报价时用的风险视图（由引擎按全局状态算好）。
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct RiskView {
    pub pnl_if_a: f64,
    pub pnl_if_b: f64,
    pub net: f64,
    /// 本市场允许的最坏亏损 = min(单场上限, 全局上限 − 其他市场已承诺的最坏亏损)。
    pub event_limit: f64,
    /// 本市场已到/超过自己的额度：只允许减仓，且减仓量不超过净仓（不能反手）。
    pub over_limit: bool,
    /// 本市场还能用于买单的 USDT（实盘 = 可用余额 − 其他市场买单占用；模拟盘为无穷大）。
    /// 不扣本市场自己的挂单：否则挂上去的单会因为“占了自己的额度”被撤掉，撤完又挂。
    pub collateral_room: f64,
    /// 可以直接卖出（不占 USDT）的持仓股数（`allow_sell_inventory = false` 时为 0）。
    pub sellable_a: f64,
    pub sellable_b: f64,
}

impl RiskView {
    pub fn unlimited(pos: &Position) -> Self {
        Self {
            pnl_if_a: pos.pnl_if_a_wins(),
            pnl_if_b: pos.pnl_if_b_wins(),
            net: pos.net(),
            event_limit: f64::INFINITY,
            over_limit: false,
            collateral_room: f64::INFINITY,
            sellable_a: 0.0,
            sellable_b: 0.0,
        }
    }

    /// 由持仓、限额和“其他市场已承诺”的最坏亏损构造。
    pub fn new(
        pos: &Position,
        max_event_loss: f64,
        max_total_loss: f64,
        others_committed: f64,
        collateral_room: f64,
    ) -> Self {
        let event_limit = max_event_loss.min(max_total_loss - others_committed);
        Self {
            pnl_if_a: pos.pnl_if_a_wins(),
            pnl_if_b: pos.pnl_if_b_wins(),
            net: pos.net(),
            event_limit,
            over_limit: pos.worst_case_loss() >= event_limit - 1e-9,
            collateral_room,
            sellable_a: 0.0,
            sellable_b: 0.0,
        }
    }

    /// 设置可直接卖出的持仓（只在允许卖出持仓时调用）。
    pub fn with_sellable(mut self, a: f64, b: f64) -> Self {
        self.sellable_a = a.max(0.0);
        self.sellable_b = b.max(0.0);
        self
    }

    /// 这一侧挂 `size` 股能否整单用“卖出持仓”实现（不占 USDT）。
    pub fn sells(&self, side: QuoteSide, size: f64) -> bool {
        let s = match side {
            QuoteSide::Bid => self.sellable_b,
            QuoteSide::Ask => self.sellable_a,
        };
        size > 0.0 && size <= s + 1e-9
    }

    pub fn is_reducing(&self, side: QuoteSide) -> bool {
        match side {
            QuoteSide::Bid => self.net < -1e-9,
            QuoteSide::Ask => self.net > 1e-9,
        }
    }

    /// 按实际挂单价格 `price`（A 计价），该方向最多还能挂多少股。
    /// Bid 每股使“B 赢”亏损增加 price；Ask（买 B @ 1−price）每股使“A 赢”亏损增加 1−price。
    pub fn cap(&self, side: QuoteSide, price: f64) -> f64 {
        let cost = match side {
            QuoteSide::Bid => price,
            QuoteSide::Ask => 1.0 - price,
        }
        .max(1e-6);
        let other_pnl = match side {
            QuoteSide::Bid => self.pnl_if_b,
            QuoteSide::Ask => self.pnl_if_a,
        };
        let by_loss = ((self.event_limit + other_pnl) / cost).max(0.0);
        let by_collateral = (self.collateral_room / cost).max(0.0);
        let net_abs = self.net.abs();
        let risk_cap = if self.is_reducing(side) {
            // 减仓到 0 永远不会增加最坏亏损；超限时只许减到 0，不许反手
            if self.over_limit {
                net_abs
            } else {
                by_loss.max(net_abs)
            }
        } else if self.over_limit {
            0.0
        } else {
            by_loss
        };
        // 买入要占 USDT；整单卖出手上的持仓不占 USDT（USDT 用光时也能卖仓）
        let sellable = match side {
            QuoteSide::Bid => self.sellable_b,
            QuoteSide::Ask => self.sellable_a,
        };
        risk_cap.min(by_collateral).max(risk_cap.min(sellable))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RiskConfig {
    /// 单场最坏亏损上限（美元），含所有未终结订单。
    pub max_event_loss: f64,
    /// 所有场次最坏亏损之和的上限（美元），含所有未终结订单。
    pub max_total_loss: f64,
    /// 实盘：新买单占用的 USDT 不超过链上余额 × (1 − collateral_reserve)。
    pub collateral_reserve: f64,
}

impl Default for RiskConfig {
    fn default() -> Self {
        Self {
            max_event_loss: 150.0,
            max_total_loss: 500.0,
            collateral_reserve: 0.02,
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
        // 已实现盈亏 = 平掉部分的盈亏（平均成本法），不含当前持仓
        let mut r = Position::default();
        r.apply(Execution::BuyA, 0.40, 100.0, 0.0);
        r.apply(Execution::BuyA, 0.60, 100.0, 0.0);
        assert!(close(r.realized(), 0.0));
        r.apply(Execution::SellA, 0.45, 50.0, 0.1);
        // 平均成本 0.50，卖 50 股 @0.45：-2.5，再减手续费 0.1
        assert!(close(r.realized(), -2.6));
        assert!(close(r.basis_a, 75.0));
        let back = Position::rebuilt(r.a, r.b, r.basis_a, r.basis_b, r.realized());
        assert!(close(back.cash, r.cash));
        assert!(close(back.pnl_if_a_wins(), r.pnl_if_a_wins()));
    }

    #[test]
    fn committed_includes_open_orders() {
        let mut p = Position::default();
        p.apply(Execution::BuyA, 0.50, 98.0, 0.0);
        assert!(close(p.worst_case_loss(), 49.0));
        let orders = [
            OpenExposure {
                side: QuoteSide::Bid,
                price: 0.46,
                remaining: 50.0,
            },
            OpenExposure {
                side: QuoteSide::Ask,
                price: 0.54,
                remaining: 50.0,
            },
        ];
        // 所有买单都成交：B 赢时再亏 0.46×50 = 23
        assert!(close(committed_worst_case(&p, orders), 72.0));
        assert!(close(committed_worst_case(&p, []), 49.0));
    }

    #[test]
    fn caps_use_actual_price_and_limits() {
        let mut p = Position::default();
        p.apply(Execution::BuyA, 0.60, 100.0, 0.0);
        // 单场上限 100、其他市场没有占用：B 赢方向还剩 40，按 0.58 挂单最多 68.97 股
        let rv = RiskView::new(&p, 100.0, 1000.0, 0.0, f64::INFINITY);
        assert!(!rv.over_limit);
        assert!(close(rv.cap(QuoteSide::Bid, 0.58), 40.0 / 0.58));
        // 卖出（减仓）方向至少能减到 0，且在额度内可以反手
        assert!(rv.cap(QuoteSide::Ask, 0.62) >= 100.0);
        // 全局只剩 50 的额度 < 本场已有最坏亏损 60 → 只许减仓到 0
        let rv = RiskView::new(&p, 100.0, 500.0, 450.0, f64::INFINITY);
        assert!(rv.over_limit);
        assert_eq!(rv.cap(QuoteSide::Bid, 0.58), 0.0);
        assert!(close(rv.cap(QuoteSide::Ask, 0.62), 100.0));
        // 资金约束
        let rv = RiskView::new(&p, 1000.0, 1000.0, 0.0, 10.0);
        assert!(close(rv.cap(QuoteSide::Bid, 0.5), 20.0));
    }

    #[test]
    fn execution_choice() {
        let mut p = Position::default();
        assert_eq!(
            Execution::choose(QuoteSide::Ask, &p, 10.0, true),
            Execution::BuyB
        );
        p.apply(Execution::BuyA, 0.5, 20.0, 0.0);
        assert_eq!(
            Execution::choose(QuoteSide::Ask, &p, 10.0, true),
            Execution::SellA
        );
        assert_eq!(
            Execution::choose(QuoteSide::Ask, &p, 10.0, false),
            Execution::BuyB
        );
        assert_eq!(
            Execution::choose(QuoteSide::Ask, &p, 30.0, true),
            Execution::BuyB
        );
        assert_eq!(
            Execution::choose(QuoteSide::Bid, &p, 10.0, true),
            Execution::BuyA
        );
        assert!(close(Execution::BuyB.token_price(0.53), 0.47));
        assert!(close(Execution::BuyB.collateral_per_share(0.53), 0.47));
        assert_eq!(Execution::SellA.collateral_per_share(0.53), 0.0);
    }
}
