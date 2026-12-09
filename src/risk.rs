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

/// 手上的 `held` 股够不够整单卖出 `size` 股。容差只留浮点误差（1e-11 股）：以前是 1e-9 股，
/// 49.9999999995 股会被当成 50 股整单卖出，交易所因余额不足拒单，这一侧暂停后又重复同样的单。
pub const SELL_EPS: f64 = 1e-11;

pub fn covers(held: f64, size: f64) -> bool {
    held + SELL_EPS >= size
}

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
            QuoteSide::Bid if allow_sell && covers(sellable_b, size) => Execution::SellB,
            QuoteSide::Bid => Execution::BuyA,
            QuoteSide::Ask if allow_sell && covers(sellable_a, size) => Execution::SellA,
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
    /// 是总持仓，不扣自己在簿上的卖单：那张单就是这一侧的目标本身，扣掉会让它被判成“超额”，
    /// 撤完又挂、循环不停。
    pub sellable_a: f64,
    pub sellable_b: f64,
    /// 同侧撤单后仍可能成交的股数（撤单前已撮合、还没结算的部分，见 [`RiskView::with_pending`]）：
    /// 按“已经成交”从净仓余量和减仓额度里扣掉。
    pub pending_bid: f64,
    pub pending_ask: f64,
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
            pending_bid: 0.0,
            pending_ask: 0.0,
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
            pending_bid: 0.0,
            pending_ask: 0.0,
        }
    }

    /// 设置可直接卖出的持仓（只在允许卖出持仓时调用）。
    pub fn with_sellable(mut self, a: f64, b: f64) -> Self {
        self.sellable_a = a.max(0.0);
        self.sellable_b = b.max(0.0);
        self
    }

    /// 撤单后仍可能成交的量（撤单前已撮合、还没结算的部分）：按“已经成交”从**同侧**额度里扣。
    /// 买单一侧成交只会让“B 赢”多亏 `bid_cost`（Σ 价格 × 股数），卖单一侧只会让“A 赢”多亏
    /// `ask_cost`（Σ (1 − 价格) × 股数）。另一侧不因此放宽：这些单也可能根本没成交。
    /// 不这样扣的话，撤掉一张单立刻再挂一张，两张都成交就会超过单场上限、或者减仓减过头变成反手。
    pub fn with_pending(
        mut self,
        bid_shares: f64,
        bid_cost: f64,
        ask_shares: f64,
        ask_cost: f64,
    ) -> Self {
        self.pnl_if_b -= bid_cost.max(0.0);
        self.pnl_if_a -= ask_cost.max(0.0);
        self.pending_bid = bid_shares.max(0.0);
        self.pending_ask = ask_shares.max(0.0);
        self
    }

    fn sellable(&self, side: QuoteSide) -> f64 {
        match side {
            QuoteSide::Bid => self.sellable_b,
            QuoteSide::Ask => self.sellable_a,
        }
    }

    fn pending(&self, side: QuoteSide) -> f64 {
        match side {
            QuoteSide::Bid => self.pending_bid,
            QuoteSide::Ask => self.pending_ask,
        }
    }

    /// 这一侧挂 `size` 股能否整单用“卖出持仓”实现（不占 USDT）。
    pub fn sells(&self, side: QuoteSide, size: f64) -> bool {
        size > 0.0 && covers(self.sellable(side), size)
    }

    /// 净仓上限 `max_net` 之内，这一侧还能再加多少股（同侧可能已成交的量按已成交算）。
    pub fn net_room(&self, side: QuoteSide, max_net: f64) -> f64 {
        (max_net - side.sign() * self.net - self.pending(side)).max(0.0)
    }

    /// 这一侧最多能减多少股而不反手（同侧可能已成交的量按已成交算）；不是减仓方向时为 0。
    pub fn reducible(&self, side: QuoteSide) -> f64 {
        if self.is_reducing(side) {
            (self.net.abs() - self.pending(side)).max(0.0)
        } else {
            0.0
        }
    }

    pub fn is_reducing(&self, side: QuoteSide) -> bool {
        match side {
            QuoteSide::Bid => self.net < -1e-9,
            QuoteSide::Ask => self.net > 1e-9,
        }
    }

    /// 每股让“另一种结果”多亏多少（也是买入时每股占用的 USDT）。
    fn unit_cost(side: QuoteSide, price: f64) -> f64 {
        match side {
            QuoteSide::Bid => price,
            QuoteSide::Ask => 1.0 - price,
        }
        .max(1e-6)
    }

    /// 只看亏损额度（不看 USDT 和可卖持仓）：该方向最多还能挂多少股。
    fn loss_cap(&self, side: QuoteSide, cost: f64) -> f64 {
        let other_pnl = match side {
            QuoteSide::Bid => self.pnl_if_b,
            QuoteSide::Ask => self.pnl_if_a,
        };
        let by_loss = ((self.event_limit + other_pnl) / cost).max(0.0);
        if self.is_reducing(side) {
            // 减仓到 0 永远不会增加最坏亏损；超限时只许减到 0，不许反手
            let reducible = self.reducible(side);
            if self.over_limit {
                reducible
            } else {
                by_loss.max(reducible)
            }
        } else if self.over_limit {
            0.0
        } else {
            by_loss
        }
    }

    /// 按实际挂单价格 `price`（A 计价），该方向最多还能挂多少股。
    /// Bid 每股使“B 赢”亏损增加 price；Ask（买 B @ 1−price）每股使“A 赢”亏损增加 1−price。
    /// 买入和卖出持仓两种执行方式里取较大的：定目标数量时用（具体用哪种由数量和可卖持仓决定）。
    pub fn cap(&self, side: QuoteSide, price: f64) -> f64 {
        let cost = Self::unit_cost(side, price);
        let risk_cap = self.loss_cap(side, cost);
        let by_collateral = (self.collateral_room / cost).max(0.0);
        // 买入要占 USDT；整单卖出手上的持仓不占 USDT（USDT 用光时也能卖仓）
        risk_cap
            .min(by_collateral)
            .max(risk_cap.min(self.sellable(side)))
    }

    /// 同 [`RiskView::cap`]，但只按这张单**实际的**执行方式算：买入看 USDT，卖出持仓看可卖持仓。
    /// 核对已经在簿上的单用它。用 `cap` 的话，一张 USDT 已经不够的买单会因为“改成卖出持仓
    /// 也挂得下”被留在簿上，成交时链上结算失败。
    pub fn cap_for(&self, exec: Execution, price: f64) -> f64 {
        let side = exec.side();
        let cost = Self::unit_cost(side, price);
        let risk_cap = self.loss_cap(side, cost);
        if exec.is_buy() {
            risk_cap.min((self.collateral_room / cost).max(0.0))
        } else {
            risk_cap.min(self.sellable(side))
        }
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

    /// 核对簿上的单要按它实际的执行方式：买单看 USDT，卖出持仓的单看可卖持仓，不能互相顶替
    #[test]
    fn cap_for_checks_the_orders_own_execution() {
        let mut pos = Position::default();
        pos.apply(Execution::BuyA, 0.5, 60.0, 0.0);
        // USDT 只剩 5 美元，手上有 60 股 A 可卖
        let r = RiskView::new(&pos, 150.0, 1000.0, 0.0, 5.0).with_sellable(60.0, 0.0);
        // 定目标数量时两种方式取较大的：卖侧可以整单卖出 60 股
        assert!(close(r.cap(QuoteSide::Ask, 0.55), 60.0));
        assert!(close(r.cap_for(Execution::SellA, 0.55), 60.0));
        // 但一张“买 B”的旧单只能按 USDT 算：5 美元 / 0.45
        assert!(close(r.cap_for(Execution::BuyB, 0.55), 5.0 / (1.0 - 0.55)));
        // 买侧没有 B 可卖：只能买入，卖出持仓的额度是 0
        assert!(close(r.cap_for(Execution::BuyA, 0.47), 5.0 / 0.47));
        assert!(close(r.cap_for(Execution::SellB, 0.47), 0.0));
    }

    /// 刚撤掉、仍可能成交的单占用同侧的额度：亏损上限、净仓余量、减仓量都按“已成交”算
    #[test]
    fn pending_cancelled_orders_use_up_their_own_sides_room() {
        // 空仓，单场上限 30：买单 @0.47 最多 63.8 股
        let r = RiskView::new(&Position::default(), 30.0, 1000.0, 0.0, f64::INFINITY);
        assert!(close(r.cap(QuoteSide::Bid, 0.47), 30.0 / 0.47));
        // 刚撤掉一张 50 股 @0.47 的买单：同侧只剩 6.5 美元的额度；卖侧不受影响也不放宽
        let p = r.with_pending(50.0, 23.5, 0.0, 0.0);
        assert!(close(p.cap(QuoteSide::Bid, 0.47), 6.5 / 0.47));
        assert!(close(
            p.cap(QuoteSide::Ask, 0.53),
            r.cap(QuoteSide::Ask, 0.53)
        ));
        assert!(close(p.net_room(QuoteSide::Bid, 300.0), 250.0));
        assert!(close(p.net_room(QuoteSide::Ask, 300.0), 300.0));

        // 多 50 股且已超限：只许减仓到 0。刚撤掉的 50 股卖单可能已经成交 → 再挂就会反手
        let mut long = Position::default();
        long.apply(Execution::BuyA, 0.5, 50.0, 0.0);
        let r = RiskView::new(&long, 20.0, 1000.0, 0.0, f64::INFINITY);
        assert!(r.over_limit);
        assert!(close(r.cap(QuoteSide::Ask, 0.55), 50.0));
        let p = r.with_pending(0.0, 0.0, 50.0, 22.5);
        assert!(close(p.reducible(QuoteSide::Ask), 0.0));
        assert!(close(p.cap(QuoteSide::Ask, 0.55), 0.0));
        // 只撤掉 20 股的话还能减 30 股
        let p = r.with_pending(0.0, 0.0, 20.0, 9.0);
        assert!(close(p.cap(QuoteSide::Ask, 0.55), 30.0));
        // 不是减仓方向时没有“可减”的量
        assert!(close(p.reducible(QuoteSide::Bid), 0.0));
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
