//! 模拟盘。
//!
//! 撮合规则（偏保守，只在“市场走到我们这边”时成交，对应逆向选择最严重的情形）：
//! - 用哪个盘口撮合由 `engine.paper_fill_source` 决定：Polymarket 参考盘口，或 Predict 真实盘口；
//! - 默认必须**穿价**才成交（对手价严格优于我们的挂单价）；`fill_on_touch` 打开后，等价也算；
//! - 同一档对手流动性只能被吃一次：重复的盘口快照不会重复成交，档位数量增加才有新的可成交量；
//! - 订单过期后不会再成交（成交前先检查过期）；
//! - 可选延迟：下单 `latency` 后才可能成交，撤单 `latency` 后才生效，期间仍可能被成交。
//!
//! 没有模拟 Predict 本地散户主动单和排队位置，成交量会偏少、成交质量偏差。
//! Predict 挂单方（maker）不收手续费，所以默认手续费为 0。

use super::{ExecReport, VenueCommand};
use crate::types::{MarketId, QuoteSide, Top};
use chrono::{DateTime, Duration, Utc};
use std::collections::{BTreeMap, HashMap};

#[derive(Debug, Clone)]
struct PaperOrder {
    market: MarketId,
    side: QuoteSide,
    price: f64,
    remaining: f64,
    expires_at: DateTime<Utc>,
    active_from: DateTime<Utc>,
    cancel_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Default)]
pub struct PaperVenue {
    orders: BTreeMap<u64, PaperOrder>,
    /// (市场, 对手方向) → (对手最优价 key, 该价位已被吃掉的数量)
    consumed: HashMap<(MarketId, QuoteSide), (i64, f64)>,
    /// fee = fee_rate × min(p, 1−p) × 股数
    pub fee_rate: f64,
    pub latency: Duration,
    pub fill_on_touch: bool,
    seq: u64,
}

fn key(p: f64) -> i64 {
    (p * 1_000_000.0).round() as i64
}

impl PaperVenue {
    pub fn new(fee_rate: f64) -> Self {
        Self {
            fee_rate,
            ..Default::default()
        }
    }

    pub fn with_latency(mut self, latency: Duration) -> Self {
        self.latency = latency;
        self
    }

    pub fn with_fill_on_touch(mut self, on: bool) -> Self {
        self.fill_on_touch = on;
        self
    }

    pub fn open_orders(&self) -> usize {
        self.orders.len()
    }

    fn cancel_one(&mut self, client_id: u64, now: DateTime<Utc>) -> Option<ExecReport> {
        if self.latency <= Duration::zero() {
            let o = self.orders.remove(&client_id)?;
            return Some(ExecReport::Cancelled {
                market: o.market,
                client_id,
            });
        }
        let o = self.orders.get_mut(&client_id)?;
        if o.cancel_at.is_none() {
            o.cancel_at = Some(now + self.latency);
        }
        None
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
                        reason: "paper_order_expired".into(),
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
                        active_from: now + self.latency,
                        cancel_at: None,
                    },
                );
                vec![ExecReport::Accepted {
                    market,
                    client_id,
                    venue_id: format!("paper-{client_id}"),
                }]
            }
            VenueCommand::Cancel { market, client_id } => {
                if !self.orders.contains_key(&client_id) {
                    return vec![ExecReport::CancelRejected {
                        market,
                        client_id,
                        reason: "not found".into(),
                        gone: true,
                    }];
                }
                self.cancel_one(client_id, now).into_iter().collect()
            }
            VenueCommand::CancelAll { market } => {
                let ids: Vec<u64> = self
                    .orders
                    .iter()
                    .filter(|(_, o)| market.as_ref().is_none_or(|m| *m == o.market))
                    .map(|(id, _)| *id)
                    .collect();
                ids.into_iter()
                    .filter_map(|id| self.cancel_one(id, now))
                    .collect()
            }
        }
    }

    /// 盘口更新（A 计价）：对手价穿过我们的挂单价时成交，每档流动性只算一次。
    pub fn on_book(&mut self, market: &str, top: &Top, now: DateTime<Utc>) -> Vec<ExecReport> {
        let mut out = self.expire(now);
        // 倒挂 / 交叉的盘口是脏数据：拿它撮合会让买单卖单同时成交，凭空造出套利利润
        if let (Some(b), Some(a)) = (top.bid, top.ask)
            && b.price >= a.price
        {
            return out;
        }
        // 对手档位变了（价格不同）→ 该档的已消耗量清零
        for (opp, level) in [(QuoteSide::Ask, top.ask), (QuoteSide::Bid, top.bid)] {
            let k = (market.to_string(), opp);
            match level {
                Some(l) => {
                    let entry = self.consumed.entry(k).or_insert((key(l.price), 0.0));
                    if entry.0 != key(l.price) {
                        *entry = (key(l.price), 0.0);
                    }
                }
                None => {
                    self.consumed.remove(&k);
                }
            }
        }
        let mut done = Vec::new();
        let ids: Vec<u64> = self
            .orders
            .iter()
            .filter(|(_, o)| o.market == market)
            .map(|(id, _)| *id)
            .collect();
        for id in ids {
            let o = self.orders.get(&id).expect("存在").clone();
            if now < o.active_from || o.cancel_at.is_some_and(|t| t <= now) {
                continue;
            }
            let (opp_side, level) = match o.side {
                QuoteSide::Bid => (QuoteSide::Ask, top.ask),
                QuoteSide::Ask => (QuoteSide::Bid, top.bid),
            };
            let Some(level) = level else { continue };
            let crosses = match o.side {
                QuoteSide::Bid => {
                    level.price < o.price - 1e-9
                        || (self.fill_on_touch && level.price <= o.price + 1e-9)
                }
                QuoteSide::Ask => {
                    level.price > o.price + 1e-9
                        || (self.fill_on_touch && level.price >= o.price - 1e-9)
                }
            };
            if !crosses {
                continue;
            }
            let consumed = self
                .consumed
                .get(&(market.to_string(), opp_side))
                .map_or(0.0, |(_, c)| *c);
            let available = (level.size - consumed).max(0.0);
            let shares = o.remaining.min(available);
            if shares <= 1e-9 {
                continue;
            }
            if let Some(entry) = self.consumed.get_mut(&(market.to_string(), opp_side)) {
                entry.1 += shares;
            }
            let po = self.orders.get_mut(&id).expect("存在");
            po.remaining -= shares;
            self.seq += 1;
            out.push(ExecReport::Fill {
                market: market.to_string(),
                client_id: id,
                fill_id: format!("paper-{id}-{}", self.seq),
                price: o.price,
                shares,
                fee: self.fee_rate * o.price.min(1.0 - o.price) * shares,
                ts: now,
            });
            if po.remaining <= 1e-9 {
                done.push(id);
            }
        }
        for id in done {
            self.orders.remove(&id);
        }
        out
    }

    /// 兼容旧名字：参考盘口更新。
    pub fn on_reference(&mut self, market: &str, top: &Top, now: DateTime<Utc>) -> Vec<ExecReport> {
        self.on_book(market, top, now)
    }

    fn expire(&mut self, now: DateTime<Utc>) -> Vec<ExecReport> {
        let gone: Vec<u64> = self
            .orders
            .iter()
            .filter(|(_, o)| o.expires_at <= now || o.cancel_at.is_some_and(|t| t <= now))
            .map(|(id, _)| *id)
            .collect();
        gone.into_iter()
            .filter_map(|id| {
                self.orders.remove(&id).map(|o| ExecReport::Cancelled {
                    market: o.market,
                    client_id: id,
                })
            })
            .collect()
    }

    /// 处理过期订单和到期生效的撤单。
    pub fn on_tick(&mut self, now: DateTime<Utc>) -> Vec<ExecReport> {
        self.expire(now)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::risk::Execution;
    use crate::types::Level;

    fn now() -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000, 0).unwrap()
    }

    fn place(v: &mut PaperVenue, id: u64, side: QuoteSide, price: f64, size: f64, ttl: Duration) {
        let r = v.handle(
            VenueCommand::Place {
                market: "m".into(),
                client_id: id,
                side,
                exec: Execution::BuyA,
                price,
                size,
                expires_at: now() + ttl,
            },
            now(),
        );
        assert!(matches!(r[0], ExecReport::Accepted { .. }));
    }

    fn top(bid: (f64, f64), ask: (f64, f64)) -> Top {
        Top {
            bid: Some(Level {
                price: bid.0,
                size: bid.1,
            }),
            ask: Some(Level {
                price: ask.0,
                size: ask.1,
            }),
        }
    }

    fn filled(r: &[ExecReport]) -> f64 {
        r.iter()
            .map(|x| match x {
                ExecReport::Fill { shares, .. } => *shares,
                _ => 0.0,
            })
            .sum()
    }

    #[test]
    fn fills_only_when_reference_trades_through() {
        let mut v = PaperVenue::new(0.0);
        place(&mut v, 1, QuoteSide::Bid, 0.48, 50.0, Duration::minutes(5));
        place(&mut v, 2, QuoteSide::Ask, 0.53, 50.0, Duration::minutes(5));
        // 卖一正好 0.48：默认要穿价才成交
        assert_eq!(
            filled(&v.on_book("m", &top((0.46, 100.0), (0.48, 100.0)), now())),
            0.0
        );
        // 卖一 0.47 < 0.48：成交 30（该档只有 30）
        let r = v.on_book("m", &top((0.45, 100.0), (0.47, 30.0)), now());
        assert_eq!(filled(&r), 30.0);
        assert_eq!(v.open_orders(), 2);
    }

    #[test]
    fn crossed_reference_book_never_fills() {
        // 审计 P2-8：倒挂的脏盘口（买一 0.55 ≥ 卖一 0.45）不能同时成交两边
        let mut v = PaperVenue::new(0.0);
        place(&mut v, 1, QuoteSide::Bid, 0.48, 50.0, Duration::minutes(5));
        place(&mut v, 2, QuoteSide::Ask, 0.53, 50.0, Duration::minutes(5));
        let r = v.on_book("m", &top((0.55, 100.0), (0.45, 100.0)), now());
        assert_eq!(filled(&r), 0.0);
        assert_eq!(v.open_orders(), 2);
    }

    #[test]
    fn repeated_snapshot_does_not_refill() {
        let mut v = PaperVenue::new(0.0);
        place(&mut v, 1, QuoteSide::Bid, 0.48, 100.0, Duration::minutes(5));
        let t = top((0.45, 100.0), (0.47, 30.0));
        let mut total = 0.0;
        for _ in 0..5 {
            total += filled(&v.on_book("m", &t, now()));
        }
        assert_eq!(total, 30.0, "同一档 30 股只能被吃一次");
        // 该档加了 20 股新挂单：再成交 20
        total += filled(&v.on_book("m", &top((0.45, 100.0), (0.47, 50.0)), now()));
        assert_eq!(total, 50.0);
        // 档位价格变了：新的流动性
        total += filled(&v.on_book("m", &top((0.44, 100.0), (0.46, 10.0)), now()));
        assert_eq!(total, 60.0);
    }

    #[test]
    fn expired_order_never_fills() {
        let mut v = PaperVenue::new(0.0);
        place(&mut v, 1, QuoteSide::Bid, 0.48, 50.0, Duration::seconds(60));
        // 过期 1 秒后、还没跑 on_tick 就来了穿价盘口：不能成交
        let r = v.on_book(
            "m",
            &top((0.45, 100.0), (0.40, 100.0)),
            now() + Duration::seconds(61),
        );
        assert_eq!(filled(&r), 0.0);
        assert!(
            r.iter()
                .any(|x| matches!(x, ExecReport::Cancelled { client_id: 1, .. }))
        );
        assert_eq!(v.open_orders(), 0);
    }

    #[test]
    fn latency_lets_fill_race_cancel() {
        let mut v = PaperVenue::new(0.0).with_latency(Duration::milliseconds(300));
        place(&mut v, 1, QuoteSide::Bid, 0.48, 50.0, Duration::minutes(5));
        // 下单后 100ms：订单还没进簿
        assert_eq!(
            filled(&v.on_book(
                "m",
                &top((0.4, 1.0), (0.45, 10.0)),
                now() + Duration::milliseconds(100)
            )),
            0.0
        );
        // 发撤单；撤单在途的 300ms 内仍可能被成交
        let t1 = now() + Duration::milliseconds(400);
        assert!(
            v.handle(
                VenueCommand::Cancel {
                    market: "m".into(),
                    client_id: 1
                },
                t1
            )
            .is_empty()
        );
        let r = v.on_book(
            "m",
            &top((0.4, 1.0), (0.44, 10.0)),
            t1 + Duration::milliseconds(100),
        );
        assert_eq!(filled(&r), 10.0);
        let r = v.on_tick(t1 + Duration::milliseconds(301));
        assert!(matches!(r[0], ExecReport::Cancelled { client_id: 1, .. }));
    }

    #[test]
    fn cancel_and_expiry() {
        let mut v = PaperVenue::new(0.0);
        place(&mut v, 1, QuoteSide::Bid, 0.47, 50.0, Duration::minutes(5));
        place(&mut v, 2, QuoteSide::Ask, 0.53, 50.0, Duration::minutes(5));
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
