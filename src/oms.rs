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
    for side in [QuoteSide::Bid, QuoteSide::Ask] {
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
            // 旧单可能比目标价更贵（1 个 tick 容差内）：按旧单自己的价格重新核对风险额度和 USDT 份额
            let risk_ok = plan.risk.is_none_or(|r| rem <= r.cap(side, o.price) + 1e-9);
            let budget = match side {
                QuoteSide::Bid => plan.bid_budget,
                QuoteSide::Ask => plan.ask_budget,
            };
            let budget_ok =
                !budget.is_finite() || o.exec.collateral_per_share(o.price) * rem <= budget + 1e-6;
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
        if keep.is_none() && !cancelled_now && !busy {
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
