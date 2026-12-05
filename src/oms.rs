//! 订单对账：期望报价 vs 自己的在途挂单 → 撤单 / 下单动作。
//!
//! 三条规则：
//! 1. **撤单优先**：某一侧本轮发出了撤单，这一侧本轮就不下新单，等撤单确认后下一轮再挂，
//!    避免新旧单同时在簿上造成双倍敞口。
//! 2. **防抖保队列**：已挂单与目标价差 ≤ `price_tolerance_ticks` 个 tick、剩余量在容差内、
//!    且仍满足保留边界（`bid_keep_max` / `ask_keep_min`）时，原单不动，保住排队位置。
//! 3. 每侧最多一张单；多余的撤掉。

use crate::risk::Execution;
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
}

impl OwnOrder {
    pub fn remaining(&self) -> f64 {
        (self.size - self.filled).max(0.0)
    }

    pub fn is_active(&self) -> bool {
        matches!(self.status, OrderStatus::PendingNew | OrderStatus::Live)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ReconcileConfig {
    pub price_tolerance_ticks: f64,
    /// 剩余量与目标量的相对容差（0.5 = ±50%）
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

/// `plan = None` 表示全撤。
pub fn reconcile(
    orders: &[OwnOrder],
    plan: Option<&QuotePlan>,
    tick: f64,
    cfg: &ReconcileConfig,
) -> Vec<Action> {
    let mut cancels = Vec::new();
    let mut places = Vec::new();
    for side in [QuoteSide::Bid, QuoteSide::Ask] {
        let side_orders: Vec<&OwnOrder> = orders.iter().filter(|o| o.side == side).collect();
        let pending_cancel = side_orders
            .iter()
            .any(|o| o.status == OrderStatus::PendingCancel);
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

        let keepable = |o: &OwnOrder| {
            let price_ok =
                (o.price - target.price).abs() <= cfg.price_tolerance_ticks * tick + 1e-9;
            let rem = o.remaining();
            let size_ok = rem >= target.size * (1.0 - cfg.size_tolerance) - 1e-9
                && rem <= target.size * (1.0 + cfg.size_tolerance) + 1e-9;
            let bound_ok = match side {
                QuoteSide::Bid => o.price <= plan.bid_keep_max + 1e-9,
                QuoteSide::Ask => o.price >= plan.ask_keep_min - 1e-9,
            };
            price_ok && size_ok && bound_ok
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
        if keep.is_none() && !cancelled_now && !pending_cancel {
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

    fn now() -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000, 0).unwrap()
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
            expires_at: now(),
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
            notes: vec![],
        }
    }

    const T: f64 = 0.01;

    #[test]
    fn places_when_empty() {
        let p = plan(Some((0.47, 50.0)), Some((0.53, 50.0)));
        let a = reconcile(&[], Some(&p), T, &ReconcileConfig::default());
        assert_eq!(a.len(), 2);
        assert!(a.iter().all(|x| matches!(x, Action::Place { .. })));
    }

    #[test]
    fn keeps_order_within_tolerance() {
        let p = plan(Some((0.47, 50.0)), None);
        let orders = [order(1, QuoteSide::Bid, 0.46, 40.0, OrderStatus::Live)];
        assert!(reconcile(&orders, Some(&p), T, &ReconcileConfig::default()).is_empty());
    }

    #[test]
    fn cancel_first_then_place_next_round() {
        let p = plan(Some((0.44, 50.0)), None);
        let orders = [order(1, QuoteSide::Bid, 0.47, 50.0, OrderStatus::Live)];
        let a = reconcile(&orders, Some(&p), T, &ReconcileConfig::default());
        assert_eq!(a, vec![Action::Cancel { client_id: 1 }]);
        // 撤单未确认：仍然不下单
        let orders = [order(
            1,
            QuoteSide::Bid,
            0.47,
            50.0,
            OrderStatus::PendingCancel,
        )];
        assert!(reconcile(&orders, Some(&p), T, &ReconcileConfig::default()).is_empty());
        // 撤单已确认（订单移除后）：下新单
        let a = reconcile(&[], Some(&p), T, &ReconcileConfig::default());
        assert_eq!(a.len(), 1);
    }

    #[test]
    fn keep_bound_overrides_tolerance() {
        // 目标 0.49，已挂 0.50：只差 1 tick，但已越过保留边界 0.495 → 必须撤
        let p = plan(Some((0.49, 50.0)), None);
        let orders = [order(1, QuoteSide::Bid, 0.50, 50.0, OrderStatus::Live)];
        let a = reconcile(&orders, Some(&p), T, &ReconcileConfig::default());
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
        let a = reconcile(&orders, Some(&p), T, &ReconcileConfig::default());
        assert_eq!(a, vec![Action::Cancel { client_id: 2 }]);
        let a = reconcile(&orders, None, T, &ReconcileConfig::default());
        assert_eq!(a.len(), 3);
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
        assert!(reconcile(&orders, Some(&p), T, &ReconcileConfig::default()).is_empty());
    }

    #[test]
    fn partially_filled_order_replaced_when_too_small() {
        let p = plan(Some((0.47, 50.0)), None);
        let mut o = order(1, QuoteSide::Bid, 0.47, 50.0, OrderStatus::Live);
        o.filled = 40.0; // 剩 10 < 25
        let a = reconcile(&[o], Some(&p), T, &ReconcileConfig::default());
        assert_eq!(a, vec![Action::Cancel { client_id: 1 }]);
    }
}
