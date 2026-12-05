//! 模拟盘：订单立即确认；参考盘口（Polymarket）的价格穿过我们的挂单价时按我们的价格成交。
//!
//! 这是偏保守的模拟：只有在“市场走到我们这边”时才成交，正好对应逆向选择最严重的情形；
//! 没有模拟 Predict 本地的散户主动单，所以成交量会偏少、成交质量偏差。

use super::{ExecReport, VenueCommand};
use crate::types::{MarketId, QuoteSide, Top};
use chrono::{DateTime, Utc};
use std::collections::BTreeMap;

#[derive(Debug, Clone)]
struct PaperOrder {
    market: MarketId,
    side: QuoteSide,
    price: f64,
    remaining: f64,
    expires_at: DateTime<Utc>,
}

#[derive(Debug, Default)]
pub struct PaperVenue {
    orders: BTreeMap<u64, PaperOrder>,
    /// fee = fee_rate × min(p, 1−p) × 股数
    pub fee_rate: f64,
}

impl PaperVenue {
    pub fn new(fee_rate: f64) -> Self {
        Self {
            orders: BTreeMap::new(),
            fee_rate,
        }
    }

    pub fn open_orders(&self) -> usize {
        self.orders.len()
    }

    pub fn handle(&mut self, cmd: VenueCommand, now: DateTime<Utc>) -> Vec<ExecReport> {
        match cmd {
            VenueCommand::Place {
                market,
                client_id,
                side,
                price,
                size,
                expires_at,
                ..
            } => {
                if expires_at <= now {
                    return vec![ExecReport::Rejected {
                        market,
                        client_id,
                        reason: "订单已过期".into(),
                    }];
                }
                self.orders.insert(
                    client_id,
                    PaperOrder {
                        market: market.clone(),
                        side,
                        price,
                        remaining: size,
                        expires_at,
                    },
                );
                vec![ExecReport::Accepted {
                    market,
                    client_id,
                    venue_id: format!("paper-{client_id}"),
                }]
            }
            VenueCommand::Cancel { market, client_id } => match self.orders.remove(&client_id) {
                Some(_) => vec![ExecReport::Cancelled { market, client_id }],
                None => vec![ExecReport::CancelRejected {
                    market,
                    client_id,
                    reason: "not found".into(),
                }],
            },
            VenueCommand::CancelAll { market } => {
                let ids: Vec<u64> = self
                    .orders
                    .iter()
                    .filter(|(_, o)| market.as_ref().is_none_or(|m| *m == o.market))
                    .map(|(id, _)| *id)
                    .collect();
                ids.into_iter()
                    .filter_map(|id| {
                        self.orders.remove(&id).map(|o| ExecReport::Cancelled {
                            market: o.market,
                            client_id: id,
                        })
                    })
                    .collect()
            }
        }
    }

    /// 参考盘口更新：卖一 ≤ 我们的买价 → 买单成交；买一 ≥ 我们的卖价 → 卖单成交。
    pub fn on_reference(&mut self, market: &str, top: &Top, now: DateTime<Utc>) -> Vec<ExecReport> {
        let mut out = Vec::new();
        let mut done = Vec::new();
        for (id, o) in self.orders.iter_mut().filter(|(_, o)| o.market == market) {
            let available = match o.side {
                QuoteSide::Bid => top
                    .ask
                    .filter(|a| a.price <= o.price + 1e-9)
                    .map(|a| a.size),
                QuoteSide::Ask => top
                    .bid
                    .filter(|b| b.price >= o.price - 1e-9)
                    .map(|b| b.size),
            };
            let Some(available) = available else { continue };
            let shares = o.remaining.min(available);
            if shares <= 0.0 {
                continue;
            }
            o.remaining -= shares;
            let fee = self.fee_rate * o.price.min(1.0 - o.price) * shares;
            out.push(ExecReport::Fill {
                market: market.to_string(),
                client_id: *id,
                price: o.price,
                shares,
                fee,
                ts: now,
            });
            if o.remaining <= 1e-9 {
                done.push(*id);
            }
        }
        for id in done {
            self.orders.remove(&id);
        }
        out
    }

    /// 处理过期订单。
    pub fn on_tick(&mut self, now: DateTime<Utc>) -> Vec<ExecReport> {
        let expired: Vec<u64> = self
            .orders
            .iter()
            .filter(|(_, o)| o.expires_at <= now)
            .map(|(id, _)| *id)
            .collect();
        expired
            .into_iter()
            .filter_map(|id| {
                self.orders.remove(&id).map(|o| ExecReport::Cancelled {
                    market: o.market,
                    client_id: id,
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::risk::Execution;
    use crate::types::Level;
    use chrono::Duration;

    fn now() -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000, 0).unwrap()
    }

    fn place(v: &mut PaperVenue, id: u64, side: QuoteSide, price: f64) {
        let r = v.handle(
            VenueCommand::Place {
                market: "m".into(),
                client_id: id,
                side,
                exec: Execution::BuyA,
                price,
                size: 50.0,
                expires_at: now() + Duration::minutes(5),
            },
            now(),
        );
        assert!(matches!(r[0], ExecReport::Accepted { .. }));
    }

    #[test]
    fn fills_when_reference_trades_through() {
        let mut v = PaperVenue::new(0.0);
        place(&mut v, 1, QuoteSide::Bid, 0.47);
        place(&mut v, 2, QuoteSide::Ask, 0.53);
        let top = Top {
            bid: Some(Level {
                price: 0.46,
                size: 100.0,
            }),
            ask: Some(Level {
                price: 0.48,
                size: 100.0,
            }),
        };
        assert!(v.on_reference("m", &top, now()).is_empty());
        let top = Top {
            bid: Some(Level {
                price: 0.45,
                size: 100.0,
            }),
            ask: Some(Level {
                price: 0.47,
                size: 30.0,
            }),
        };
        let fills = v.on_reference("m", &top, now());
        assert_eq!(fills.len(), 1);
        assert!(
            matches!(fills[0], ExecReport::Fill { client_id: 1, shares, .. } if shares == 30.0)
        );
        assert_eq!(v.open_orders(), 2);
        let fills = v.on_reference("m", &top, now());
        assert!(matches!(fills[0], ExecReport::Fill { shares, .. } if shares == 20.0));
        assert_eq!(v.open_orders(), 1);
    }

    #[test]
    fn cancel_and_expiry() {
        let mut v = PaperVenue::new(0.0);
        place(&mut v, 1, QuoteSide::Bid, 0.47);
        place(&mut v, 2, QuoteSide::Ask, 0.53);
        let r = v.handle(
            VenueCommand::Cancel {
                market: "m".into(),
                client_id: 1,
            },
            now(),
        );
        assert!(matches!(r[0], ExecReport::Cancelled { client_id: 1, .. }));
        let r = v.on_tick(now() + Duration::minutes(6));
        assert!(matches!(r[0], ExecReport::Cancelled { client_id: 2, .. }));
        assert_eq!(v.open_orders(), 0);
    }
}
