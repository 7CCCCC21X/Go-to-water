//! 订单对账：期望报价 vs 自己的在途挂单 → 撤单 / 下单动作。
//!
//! 规则：
//! 1. **撤单优先**：某一侧本轮发出了撤单，这一侧本轮就不下新单，等撤单确认后下一轮再挂，
//!    避免新旧单同时在簿上造成双倍敞口。某一侧有“撤单中”或“状态未知”的单时也不下新单。
//! 2. **防抖保队列**：已挂单与目标价差 ≤ `price_tolerance_ticks` 个 tick、剩余量在容差内、
//!    且仍满足保留边界（`bid_keep_max` / `ask_keep_min`）时，原单不动，保住排队位置。
//! 3. **硬约束优先于防抖**：剩余量超过本侧硬上限（风控 / 净仓余量 / 只减仓），
//!    或签名的过期时间晚于当前允许的最晚时间（开赛提前、新闻窗口），一律撤掉。
//! 4. 每侧最多一张单；多余的撤掉。

use crate::risk::{Execution, OpenExposure};
use crate::strategy::quoter::{QuoteLevel, QuotePlan};
use crate::types::QuoteSide;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum OrderStatus {
    /// 已发出、未确认
    PendingNew,
    /// 交易所确认在簿
    Live,
    /// 已发出撤单、未确认
    PendingCancel,
    /// 下单结果未知（超时/断线）：交易所可能已经接单。执行通道负责查明并清理，
    /// 在此之前这张单计入风控、并阻止同侧再下单。
    Unknown,
    /// 交易所已撮合、链上结算未完成：计入风控、阻止同侧再下单、不能撤（已经成交了）。
    Settling,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct OwnOrder {
    pub client_id: u64,
    pub venue_id: Option<String>,
    pub side: QuoteSide,
    pub exec: Execution,
    /// A 计价的报价
    pub price: f64,
    pub size: f64,
    pub filled: f64,
    pub status: OrderStatus,
    pub sent_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    /// 撤单失败后的下次重试时间（指数退避）。
    pub retry_at: Option<DateTime<Utc>>,
    pub cancel_attempts: u32,
}

impl OwnOrder {
    pub fn remaining(&self) -> f64 {
        (self.size - self.filled).max(0.0)
    }

    /// 引擎可以直接发撤单的状态。
    pub fn is_active(&self) -> bool {
        matches!(self.status, OrderStatus::PendingNew | OrderStatus::Live)
    }

    /// 风控视图。引擎账本里的单都未终结（终结的会被移除），全部计入。
    pub fn exposure(&self) -> OpenExposure {
        OpenExposure {
            side: self.side,
            price: self.price,
            remaining: self.remaining(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ReconcileConfig {
    pub price_tolerance_ticks: f64,
    /// 剩余量与目标量的相对容差（0.5 = ±50%）；永远不能超过本侧硬上限。
    pub size_tolerance: f64,
}

impl Default for ReconcileConfig {
    fn default() -> Self {
        Self {
            price_tolerance_ticks: 1.0,
            size_tolerance: 0.5,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Action {
    Cancel { client_id: u64 },
    Place { side: QuoteSide, level: QuoteLevel },
}

/// `plan = None` 表示全撤。`max_expiry`：已挂单允许的最晚过期时间
/// （见 [`crate::strategy::schedule::max_allowed_expiry`]）；已经过期的单也不算有效报价。
pub fn reconcile(
    orders: &[OwnOrder],
    plan: Option<&QuotePlan>,
    tick: f64,
    cfg: &ReconcileConfig,
    now: DateTime<Utc>,
    max_expiry: DateTime<Utc>,
) -> Vec<Action> {
    let mut cancels = Vec::new();
    let mut places = Vec::new();
    // 一侧所有未终结的单实际占着的 USDT（卖出持仓的单不占）
    let resting_cost = |side: QuoteSide| -> f64 {
        orders
            .iter()
            .filter(|o| o.side == side)
            .map(|o| o.exec.collateral_per_share(o.price) * o.remaining())
            .sum()
    };
    // 计划里一侧的目标要占的 USDT：整单卖出持仓时为 0
    let planned_cost = |side: QuoteSide| -> f64 {
        let Some(p) = plan else { return 0.0 };
        let level = match side {
            QuoteSide::Bid => p.bid,
            QuoteSide::Ask => p.ask,
        };
        match level {
            Some(l) if !p.risk.is_some_and(|r| r.sells(side, l.size)) => {
                l.size
                    * match side {
                        QuoteSide::Bid => l.price,
                        QuoteSide::Ask => 1.0 - l.price,
                    }
            }
            _ => 0.0,
        }
    };
    for side in [QuoteSide::Bid, QuoteSide::Ask] {
        let other_side = match side {
            QuoteSide::Bid => QuoteSide::Ask,
            QuoteSide::Ask => QuoteSide::Bid,
        };
        let side_orders: Vec<&OwnOrder> = orders.iter().filter(|o| o.side == side).collect();
        let busy = side_orders.iter().any(|o| {
            matches!(
                o.status,
                OrderStatus::PendingCancel | OrderStatus::Unknown | OrderStatus::Settling
            )
        });
        let active: Vec<&OwnOrder> = side_orders
            .iter()
            .copied()
            .filter(|o| o.is_active())
            .collect();

        let target = plan.and_then(|p| match side {
            QuoteSide::Bid => p.bid,
            QuoteSide::Ask => p.ask,
        });
        let Some(target) = target else {
            cancels.extend(active.iter().map(|o| Action::Cancel {
                client_id: o.client_id,
            }));
            continue;
        };
        let plan = plan.expect("target 存在则 plan 存在");
        let hard_max = match side {
            QuoteSide::Bid => plan.bid_max_size,
            QuoteSide::Ask => plan.ask_max_size,
        };

        let keepable = |o: &OwnOrder| {
            let price_ok =
                (o.price - target.price).abs() <= cfg.price_tolerance_ticks * tick + 1e-9;
            let rem = o.remaining();
            let size_ok = rem >= target.size * (1.0 - cfg.size_tolerance) - 1e-9
                && rem <= target.size * (1.0 + cfg.size_tolerance) + 1e-9
                && rem <= hard_max + 1e-9;
            let bound_ok = match side {
                QuoteSide::Bid => o.price <= plan.bid_keep_max + 1e-9,
                QuoteSide::Ask => o.price >= plan.ask_keep_min - 1e-9,
            };
            let expiry_ok = o.expires_at <= max_expiry && o.expires_at > now;
            // 旧单可能比目标价更贵（1 个 tick 容差内）：按旧单自己的价格、自己的执行方式重新核对
            // 风险额度（买单看 USDT，卖出持仓的单看可卖持仓；两种方式不能互相顶替）
            let risk_ok = plan
                .risk
                .is_none_or(|r| rem <= r.cap_for(o.exec, o.price) + 1e-9);
            let budget = match side {
                QuoteSide::Bid => plan.bid_budget,
                QuoteSide::Ask => plan.ask_budget,
            };
            // USDT：这张买单占的钱，连同另一侧（簿上实际占着的和计划要占的，取大的）必须一起
            // 放得下。另一侧簿上的单可能撤不掉（撤单中、结果未知、已撮合等结算），钱一直占着；
            // 只看“这一侧的份额”会把两边加起来超出余额的单留在簿上，两边都成交时结算失败
            let own_cost = o.exec.collateral_per_share(o.price) * rem;
            let budget_ok = match plan.risk {
                _ if own_cost <= 1e-9 => true,
                None => !budget.is_finite() || own_cost <= budget + 1e-6,
                Some(r) => {
                    let other = resting_cost(other_side).max(planned_cost(other_side));
                    own_cost + other <= r.collateral_room + 1e-6
                }
            };
            price_ok && size_ok && bound_ok && expiry_ok && risk_ok && budget_ok
        };
        let keep = active.iter().find(|o| keepable(o)).map(|o| o.client_id);
        let mut cancelled_now = false;
        for o in &active {
            if Some(o.client_id) != keep {
                cancels.push(Action::Cancel {
                    client_id: o.client_id,
                });
                cancelled_now = true;
            }
        }
        // 新买单要占的钱加上另一侧簿上还挂着的（包括这一轮才发撤单、交易所还没确认的）必须
        // 放得下：同一轮里撤掉一侧、在另一侧挂满，撤单确认之前两张单同时在簿上，合计会超出余额。
        // 放不下就等另一侧撤单确认后的下一轮再挂
        let fits = plan.risk.is_none_or(|r| {
            let cost = planned_cost(side);
            cost <= 1e-9 || cost + resting_cost(other_side) <= r.collateral_room + 1e-6
        });
        if keep.is_none() && !cancelled_now && !busy && fits {
            places.push(Action::Place {
                side,
                level: target,
            });
        }
    }
    cancels.extend(places);
    cancels
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    fn now() -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000, 0).unwrap()
    }

    fn far() -> DateTime<Utc> {
        now() + Duration::hours(1)
    }

    fn order(id: u64, side: QuoteSide, price: f64, size: f64, status: OrderStatus) -> OwnOrder {
        OwnOrder {
            client_id: id,
            venue_id: Some(format!("v{id}")),
            side,
            exec: if side == QuoteSide::Bid {
                Execution::BuyA
            } else {
                Execution::BuyB
            },
            price,
            size,
            filled: 0.0,
            status,
            sent_at: now(),
            expires_at: now() + Duration::minutes(10),
            retry_at: None,
            cancel_attempts: 0,
        }
    }

    fn plan(bid: Option<(f64, f64)>, ask: Option<(f64, f64)>) -> QuotePlan {
        QuotePlan {
            fair: 0.5,
            reservation: 0.5,
            half_spread: 0.025,
            bid: bid.map(|(price, size)| QuoteLevel { price, size }),
            ask: ask.map(|(price, size)| QuoteLevel { price, size }),
            bid_keep_max: 0.495,
            ask_keep_min: 0.505,
            bid_max_size: 1e9,
            ask_max_size: 1e9,
            bid_budget: f64::INFINITY,
            ask_budget: f64::INFINITY,
            risk: None,
            notes: vec![],
        }
    }

    const T: f64 = 0.01;

    /// 簿上的旧买单 USDT 已经不够时，不能因为“改成卖出持仓也挂得下”就留着
    #[test]
    fn resting_buy_is_not_kept_on_the_strength_of_sellable_inventory() {
        use crate::risk::{Position, RiskView};
        let mut pos = Position::default();
        pos.apply(Execution::BuyA, 0.5, 60.0, 0.0);
        // 卖侧目标 50 股 @0.55；手上 60 股 A 可卖，USDT 只剩 5 美元
        let mut p = plan(None, Some((0.55, 50.0)));
        p.risk = Some(RiskView::new(&pos, 150.0, 1000.0, 0.0, 5.0).with_sellable(60.0, 0.0));
        // 旧单是“买 B 50 股 @0.45”，要 22.5 美元：撤
        let buy_b = order(1, QuoteSide::Ask, 0.55, 50.0, OrderStatus::Live);
        let acts = rc(std::slice::from_ref(&buy_b), Some(&p));
        assert_eq!(acts, vec![Action::Cancel { client_id: 1 }], "{acts:?}");
        // 旧单是“卖 A 50 股”：不占 USDT，原样保留——哪怕它自己锁着这 50 股
        let sell_a = OwnOrder {
            exec: Execution::SellA,
            ..order(2, QuoteSide::Ask, 0.55, 50.0, OrderStatus::Live)
        };
        assert!(rc(std::slice::from_ref(&sell_a), Some(&p)).is_empty());
        // 持仓不够整单卖出时（只剩 40 股），卖单也要撤
        let mut small = Position::default();
        small.apply(Execution::BuyA, 0.5, 40.0, 0.0);
        let mut p2 = plan(None, Some((0.55, 50.0)));
        p2.risk = Some(RiskView::new(&small, 150.0, 1000.0, 0.0, 5.0).with_sellable(40.0, 0.0));
        let acts = rc(std::slice::from_ref(&sell_a), Some(&p2));
        assert_eq!(acts, vec![Action::Cancel { client_id: 2 }], "{acts:?}");
    }

    /// 计划把一侧当成“卖出持仓”（不占 USDT）时，另一侧可以用掉整份额度；
    /// 簿上那张还占着 USDT 的旧买单必须一起算，放不下就撤
    #[test]
    fn stale_buy_on_a_planned_sell_side_counts_against_the_shared_usdt() {
        use crate::risk::{Position, RiskView};
        let mut pos = Position::default();
        pos.apply(Execution::BuyA, 0.5, 50.0, 0.0);
        let risk = |room: f64| {
            Some(RiskView::new(&pos, 150.0, 1000.0, 0.0, room).with_sellable(50.0, 0.0))
        };
        // 买侧要买 50 股 @0.47（23.5 美元）；卖侧计划整单卖出 50 股 A
        let mut p = plan(Some((0.47, 50.0)), Some((0.55, 50.0)));
        // 卖侧簿上是旧的“买 B 50 股 @0.45”（22.5 美元）。额度 40：单看它放得下，两边合计 46 放不下
        let stale = order(1, QuoteSide::Ask, 0.55, 50.0, OrderStatus::Live);
        p.risk = risk(40.0);
        let acts = rc(std::slice::from_ref(&stale), Some(&p));
        // 撤掉旧单，但同一轮不在买侧挂新单：撤单确认之前旧单还在簿上，23.5 + 22.5 > 40
        assert_eq!(acts, vec![Action::Cancel { client_id: 1 }], "{acts:?}");
        // 额度够两边一起用（100）时保留，不为了换执行方式丢掉排队位置
        p.risk = risk(100.0);
        let acts = rc(std::slice::from_ref(&stale), Some(&p));
        assert!(!acts.contains(&Action::Cancel { client_id: 1 }), "{acts:?}");
        // 两侧都是计划内的买单、合计在额度内：互不影响
        let none = Position::default();
        let mut q = plan(Some((0.47, 50.0)), Some((0.55, 50.0)));
        q.risk = Some(RiskView::new(&none, 150.0, 1000.0, 0.0, 46.5));
        let both = [
            order(1, QuoteSide::Bid, 0.47, 50.0, OrderStatus::Live),
            order(2, QuoteSide::Ask, 0.55, 50.0, OrderStatus::Live),
        ];
        assert!(rc(&both, Some(&q)).is_empty());
    }

    /// 同一轮里撤掉一侧、在另一侧挂满：撤单确认之前两张单都在簿上，合计超出余额。
    /// 新单要等另一侧的钱真正腾出来（撤单确认）之后再挂
    #[test]
    fn placing_waits_until_the_other_sides_cancel_frees_the_usdt() {
        use crate::risk::{Position, RiskView};
        // 余额只够一张：卖侧簿上是“买 B 50 股 @0.45”（22.5），计划改成只挂买侧 50 股 @0.47（23.5）
        let mut p = plan(Some((0.47, 50.0)), None);
        p.risk = Some(RiskView::new(
            &Position::default(),
            150.0,
            1000.0,
            0.0,
            26.0,
        ));
        let ask = order(1, QuoteSide::Ask, 0.55, 50.0, OrderStatus::Live);
        let acts = rc(std::slice::from_ref(&ask), Some(&p));
        assert_eq!(acts, vec![Action::Cancel { client_id: 1 }], "{acts:?}");
        // 撤单发出去了、还没确认：仍然不挂
        let pending = OwnOrder {
            status: OrderStatus::PendingCancel,
            ..ask.clone()
        };
        assert!(rc(std::slice::from_ref(&pending), Some(&p)).is_empty());
        // 撤单确认（单子没了）：挂
        let acts = rc(&[], Some(&p));
        assert!(
            matches!(
                acts.as_slice(),
                [Action::Place {
                    side: QuoteSide::Bid,
                    ..
                }]
            ),
            "{acts:?}"
        );
        // 余额够两张：照常同一轮挂
        p.risk = Some(RiskView::new(
            &Position::default(),
            150.0,
            1000.0,
            0.0,
            50.0,
        ));
        let acts = rc(std::slice::from_ref(&ask), Some(&p));
        assert_eq!(acts.len(), 2, "{acts:?}");
    }

    /// 另一侧撤不掉的单（已撮合等结算、撤单中、结果未知）一直占着钱：这一侧的旧单不能因为
    /// “在自己的份额之内”就留下，合计超出余额就要撤，也不能再挂新的
    #[test]
    fn usdt_held_by_an_uncancellable_order_on_the_other_side_is_respected() {
        use crate::risk::{Position, RiskView};
        // 余额 30，计划两侧各 30 股（各 14.4 左右），份额各 15
        let mut p = plan(Some((0.48, 30.0)), Some((0.52, 30.0)));
        p.bid_budget = 15.0;
        p.ask_budget = 15.0;
        p.risk = Some(RiskView::new(
            &Position::default(),
            150.0,
            1000.0,
            0.0,
            30.0,
        ));
        // 卖侧有一张已撮合、等结算的“买 B 50 股 @0.52”（24）；买侧簿上 30 股 @0.48（14.4）
        for status in [
            OrderStatus::Settling,
            OrderStatus::PendingCancel,
            OrderStatus::Unknown,
        ] {
            let held = order(1, QuoteSide::Ask, 0.52, 50.0, status);
            let bid = order(2, QuoteSide::Bid, 0.48, 30.0, OrderStatus::Live);
            let acts = rc(&[held.clone(), bid], Some(&p));
            assert_eq!(
                acts,
                vec![Action::Cancel { client_id: 2 }],
                "{status:?}: {acts:?}"
            );
            // 买侧空了也不挂：14.4 + 24 > 30
            assert!(
                rc(std::slice::from_ref(&held), Some(&p)).is_empty(),
                "{status:?}"
            );
        }
    }

    /// P1-4：容差内保留的旧单可能更贵：按旧单自己的价格重新核对风险额度
    #[test]
    fn kept_order_is_rechecked_at_its_own_price() {
        use crate::risk::{Position, RiskView};
        let mut p = plan(Some((0.03, 300.0)), None);
        // 剩余额度 10：0.03 能挂 333 股，0.04 只能 250 股
        p.risk = Some(RiskView::new(
            &Position::default(),
            10.0,
            1000.0,
            0.0,
            f64::INFINITY,
        ));
        let old = order(1, QuoteSide::Bid, 0.04, 300.0, OrderStatus::Live);
        let acts = rc(std::slice::from_ref(&old), Some(&p));
        assert!(acts.contains(&Action::Cancel { client_id: 1 }), "{acts:?}");
        // 在额度内的旧单照常保留（不为一个 tick 去撤单重挂）
        let small = order(2, QuoteSide::Bid, 0.04, 240.0, OrderStatus::Live);
        let mut p2 = plan(Some((0.03, 240.0)), None);
        p2.risk = p.risk;
        assert!(rc(&[small], Some(&p2)).is_empty());
    }

    fn rc(orders: &[OwnOrder], p: Option<&QuotePlan>) -> Vec<Action> {
        reconcile(orders, p, T, &ReconcileConfig::default(), now(), far())
    }

    #[test]
    fn places_when_empty() {
        let p = plan(Some((0.47, 50.0)), Some((0.53, 50.0)));
        let a = rc(&[], Some(&p));
        assert_eq!(a.len(), 2);
        assert!(a.iter().all(|x| matches!(x, Action::Place { .. })));
    }

    #[test]
    fn keeps_order_within_tolerance() {
        let p = plan(Some((0.47, 50.0)), None);
        let orders = [order(1, QuoteSide::Bid, 0.46, 40.0, OrderStatus::Live)];
        assert!(rc(&orders, Some(&p)).is_empty());
    }

    #[test]
    fn cancel_first_then_place_next_round() {
        let p = plan(Some((0.44, 50.0)), None);
        let orders = [order(1, QuoteSide::Bid, 0.47, 50.0, OrderStatus::Live)];
        assert_eq!(rc(&orders, Some(&p)), vec![Action::Cancel { client_id: 1 }]);
        let orders = [order(
            1,
            QuoteSide::Bid,
            0.47,
            50.0,
            OrderStatus::PendingCancel,
        )];
        assert!(rc(&orders, Some(&p)).is_empty());
        assert_eq!(rc(&[], Some(&p)).len(), 1);
    }

    #[test]
    fn unknown_order_blocks_side() {
        let p = plan(Some((0.47, 50.0)), None);
        let orders = [order(1, QuoteSide::Bid, 0.47, 50.0, OrderStatus::Unknown)];
        assert!(
            rc(&orders, Some(&p)).is_empty(),
            "状态未知的单可能在簿上，不能再挂一张"
        );
    }

    #[test]
    fn keep_bound_overrides_tolerance() {
        let p = plan(Some((0.49, 50.0)), None);
        let orders = [order(1, QuoteSide::Bid, 0.50, 50.0, OrderStatus::Live)];
        assert_eq!(rc(&orders, Some(&p)), vec![Action::Cancel { client_id: 1 }]);
    }

    #[test]
    fn reduce_only_hard_cap_overrides_size_tolerance() {
        // 谨慎阶段挂了 25 股卖单；进入只减仓，净仓只有 20：25 在 ±50% 容差内，但超过硬上限 → 必须撤
        let mut p = plan(None, Some((0.54, 20.0)));
        p.ask_max_size = 20.0;
        let orders = [order(1, QuoteSide::Ask, 0.54, 25.0, OrderStatus::Live)];
        assert_eq!(rc(&orders, Some(&p)), vec![Action::Cancel { client_id: 1 }]);
        // 20 股以内的旧单可以保留
        let orders = [order(1, QuoteSide::Ask, 0.54, 20.0, OrderStatus::Live)];
        assert!(rc(&orders, Some(&p)).is_empty());
    }

    #[test]
    fn expiry_after_new_cutoff_forces_cancel() {
        // 开赛提前：旧单签名过期 now+10m，但新的截止在 now+5m —— 价格数量都没变也要撤
        let p = plan(Some((0.47, 50.0)), None);
        let orders = [order(1, QuoteSide::Bid, 0.47, 50.0, OrderStatus::Live)];
        let a = reconcile(
            &orders,
            Some(&p),
            T,
            &ReconcileConfig::default(),
            now(),
            now() + Duration::minutes(5),
        );
        assert_eq!(a, vec![Action::Cancel { client_id: 1 }]);
        // 已经过期的单不算有效报价
        let a = reconcile(
            &orders,
            Some(&p),
            T,
            &ReconcileConfig::default(),
            now() + Duration::minutes(11),
            far(),
        );
        assert_eq!(a, vec![Action::Cancel { client_id: 1 }]);
    }

    #[test]
    fn duplicates_and_cancel_all() {
        let p = plan(Some((0.47, 50.0)), Some((0.53, 50.0)));
        let orders = [
            order(1, QuoteSide::Bid, 0.47, 50.0, OrderStatus::Live),
            order(2, QuoteSide::Bid, 0.47, 50.0, OrderStatus::PendingNew),
            order(3, QuoteSide::Ask, 0.53, 50.0, OrderStatus::Live),
        ];
        assert_eq!(rc(&orders, Some(&p)), vec![Action::Cancel { client_id: 2 }]);
        assert_eq!(rc(&orders, None).len(), 3);
    }

    #[test]
    fn pending_new_is_not_duplicated() {
        let p = plan(Some((0.47, 50.0)), None);
        let orders = [order(
            1,
            QuoteSide::Bid,
            0.47,
            50.0,
            OrderStatus::PendingNew,
        )];
        assert!(rc(&orders, Some(&p)).is_empty());
    }

    #[test]
    fn partially_filled_order_replaced_when_too_small() {
        let p = plan(Some((0.47, 50.0)), None);
        let mut o = order(1, QuoteSide::Bid, 0.47, 50.0, OrderStatus::Live);
        o.filled = 40.0; // 剩 10 < 25
        assert_eq!(rc(&[o], Some(&p)), vec![Action::Cancel { client_id: 1 }]);
    }
}
