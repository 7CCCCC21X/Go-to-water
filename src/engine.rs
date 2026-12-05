//! 事件驱动的单线程引擎。
//!
//! 所有状态都在这里；数据源和下单通道只通过事件进出（[`Event`] 进、[`VenueCommand`] 出）。
//! 好处：没有锁、行为确定，测试里可以直接回放一串事件。
//!
//! 每次有数据变化（赔率、Poly 盘口、自家盘口、成交回报）或定时 tick，都会对相关市场重新评估：
//! 时间表阶段 → 报价决策（[`Quoter`]）→ 对账（[`reconcile`]）→ 发出撤单/下单。

use crate::config::{AppConfig, EngineConfig, MarketConfig};
use crate::oms::{Action, OrderStatus, OwnOrder, ReconcileConfig, reconcile};
use crate::pricing::book::{L2Book, RefSignal, SeriesBuffer};
use crate::pricing::consensus::{BookQuote, ConsensusConfig, FairValue, consensus};
use crate::risk::{Execution, Position, RiskConfig};
use crate::strategy::quoter::{Decision, QuoteInputs, Quoter};
use crate::strategy::schedule::{Phase, ScheduleConfig, active_blackout};
use crate::strategy::toxicity::{Toxicity, ToxicityConfig};
use crate::types::{MarketId, QuoteSide, Top};
use crate::venue::{ExecReport, VenueCommand};
use anyhow::Result;
use chrono::{DateTime, Duration, Utc};
use std::collections::{BTreeMap, HashMap, VecDeque};
use tokio::sync::mpsc::UnboundedSender;
use tracing::{debug, info, warn};

#[derive(Debug, Clone)]
pub enum Event {
    /// 一场比赛的一组博彩公司报价（已按 [A, B, (平)] 排好）。
    Odds {
        market: MarketId,
        quotes: Vec<BookQuote>,
    },
    /// 某个数据源给出的开赛时间（引擎取所有来源中最早的）。
    StartTime {
        market: MarketId,
        source: String,
        start: DateTime<Utc>,
    },
    /// 参考盘口（Polymarket，A 计价）更新。
    Reference {
        market: MarketId,
        signal: Option<RefSignal>,
        top: Top,
    },
    ReferenceDown {
        market: MarketId,
    },
    /// 自家挂单场所的订单簿（A 计价，含自己的挂单）。
    VenueBook {
        market: MarketId,
        book: L2Book,
    },
    Exec(ExecReport),
    Tick,
}

#[derive(Debug, Clone)]
pub struct MarketState {
    pub id: MarketId,
    pub cfg: MarketConfig,
    pub schedule: ScheduleConfig,
    pub quoter: Quoter,
    pub tox: Toxicity,
    pub position: Position,
    pub orders: Vec<OwnOrder>,
    pub fair: Option<FairValue>,
    pub anchor_seq: u64,
    pub ref_signal: Option<RefSignal>,
    pub ref_series: SeriesBuffer,
    pub venue_book: Option<L2Book>,
    pub start_sources: BTreeMap<String, DateTime<Utc>>,
    pub last_fused_fair: Option<f64>,
    pub last_decision: Option<Decision>,
    last_logged: String,
    venue_unhealthy_until: Option<DateTime<Utc>>,
    /// 最近移除的订单（撤单与成交可能交错到达，成交仍需知道执行方式）。
    recently_closed: VecDeque<(u64, QuoteSide, Execution)>,
    /// “影子单”：刚撤掉/成交完的自家挂单。交易所盘口快照有延迟，几秒内仍可能显示它们，
    /// 不扣掉的话会把自己刚撤的单当成别人的报价，和“只比别人好一个 tick”一起造成反复撤挂。
    ghosts: VecDeque<(QuoteSide, f64, f64, DateTime<Utc>)>,
}

/// 影子单保留时间。
const GHOST_TTL_SECS: i64 = 5;

impl MarketState {
    /// 开赛时间：配置值与所有数据源中最早的一个（保守，宁可早撤）。
    pub fn effective_start(&self) -> DateTime<Utc> {
        self.start_sources
            .values()
            .copied()
            .chain(std::iter::once(self.cfg.start_time))
            .min()
            .expect("至少有配置的开赛时间")
    }

    pub fn phase(&self, now: DateTime<Utc>) -> Phase {
        self.schedule.phase(self.effective_start(), now)
    }

    fn own_book_levels(&self, now: DateTime<Utc>) -> Vec<(QuoteSide, f64, f64)> {
        let ttl = Duration::seconds(GHOST_TTL_SECS);
        self.orders
            .iter()
            .map(|o| (o.side, o.price, o.remaining()))
            .chain(
                self.ghosts
                    .iter()
                    .filter(|(_, _, _, t)| now - *t < ttl)
                    .map(|(side, price, size, _)| (*side, *price, *size)),
            )
            .collect()
    }

    fn close_order(&mut self, client_id: u64, now: DateTime<Utc>) -> Option<OwnOrder> {
        let idx = self.orders.iter().position(|o| o.client_id == client_id)?;
        let o = self.orders.remove(idx);
        self.recently_closed
            .push_back((o.client_id, o.side, o.exec));
        if self.recently_closed.len() > 64 {
            self.recently_closed.pop_front();
        }
        // 可能还显示在盘口快照里的量：成交完的按原始量，撤掉的按剩余量
        let shown = if o.remaining() <= 1e-9 {
            o.size
        } else {
            o.remaining()
        };
        self.ghosts.push_back((o.side, o.price, shown, now));
        let ttl = Duration::seconds(GHOST_TTL_SECS);
        while self
            .ghosts
            .front()
            .is_some_and(|(_, _, _, t)| now - *t >= ttl)
        {
            self.ghosts.pop_front();
        }
        Some(o)
    }
}

pub struct Engine {
    pub markets: BTreeMap<MarketId, MarketState>,
    engine_cfg: EngineConfig,
    consensus_cfg: ConsensusConfig,
    tox_cfg: ToxicityConfig,
    risk_cfg: RiskConfig,
    reconcile_cfg: ReconcileConfig,
    venue_tx: UnboundedSender<VenueCommand>,
    refresh_tx: Option<UnboundedSender<MarketId>>,
    next_client_id: u64,
    /// 退出中：之后的每次评估都只撤不挂（否则撤单回执触发的重新评估会再挂新单）。
    shutting_down: bool,
}

impl Engine {
    pub fn new(
        cfg: &AppConfig,
        venue_tx: UnboundedSender<VenueCommand>,
        refresh_tx: Option<UnboundedSender<MarketId>>,
        now: DateTime<Utc>,
    ) -> Result<Self> {
        let mut markets = BTreeMap::new();
        for m in cfg.active_markets() {
            let mut position = Position::default();
            if let Some(p) = &m.initial_position {
                position.a = p.a;
                position.b = p.b;
                position.cash = -p.cost;
            }
            markets.insert(
                m.id.clone(),
                MarketState {
                    id: m.id.clone(),
                    cfg: m.clone(),
                    schedule: cfg.schedule_for(m)?.clone(),
                    quoter: Quoter::new(cfg.quoter_for(m)?),
                    tox: Toxicity::default(),
                    position,
                    orders: Vec::new(),
                    fair: None,
                    anchor_seq: 0,
                    ref_signal: None,
                    ref_series: SeriesBuffer::new(Duration::hours(2)),
                    venue_book: None,
                    start_sources: BTreeMap::new(),
                    last_fused_fair: None,
                    last_decision: None,
                    last_logged: String::new(),
                    venue_unhealthy_until: None,
                    recently_closed: VecDeque::new(),
                    ghosts: VecDeque::new(),
                },
            );
        }
        Ok(Self {
            markets,
            engine_cfg: cfg.engine.clone(),
            consensus_cfg: cfg.consensus.clone(),
            tox_cfg: cfg.toxicity.clone(),
            risk_cfg: cfg.risk.clone(),
            reconcile_cfg: cfg.reconcile.clone(),
            venue_tx,
            refresh_tx,
            // 用时间戳做起点，重启后 client_id 不会和旧订单冲突
            next_client_id: (now.timestamp_millis().max(0) as u64) * 1000,
            shutting_down: false,
        })
    }

    pub fn handle(&mut self, ev: Event, now: DateTime<Utc>) {
        match ev {
            Event::Odds { market, quotes } => {
                let Some(m) = self.markets.get_mut(&market) else {
                    return;
                };
                match consensus(&quotes, &self.consensus_cfg, now) {
                    Some(fv) => {
                        debug!(market = %market, p = fv.p, n = fv.n_used, anchored = fv.anchored, "新赔率锚");
                        m.fair = Some(fv);
                        m.anchor_seq += 1;
                    }
                    None => {
                        warn!(market = %market, "本批赔率没有可用报价（抽水/过期/偏离过滤后为空）")
                    }
                }
                self.evaluate(&market, now);
            }
            Event::StartTime {
                market,
                source,
                start,
            } => {
                let Some(m) = self.markets.get_mut(&market) else {
                    return;
                };
                let before = m.effective_start();
                m.start_sources.insert(source.clone(), start);
                let all: Vec<DateTime<Utc>> = m
                    .start_sources
                    .values()
                    .copied()
                    .chain(std::iter::once(m.cfg.start_time))
                    .collect();
                let spread = *all.iter().max().expect("非空") - *all.iter().min().expect("非空");
                if spread > self.engine_cfg.start_time_tolerance {
                    warn!(market = %market, source = %source, start = %start,
                        "各来源开赛时间相差 {} 分钟，按最早的时间截止", spread.num_minutes());
                }
                if m.effective_start() != before {
                    info!(market = %market, "开赛时间更新为 {}（来源 {source}）", m.effective_start());
                }
                self.evaluate(&market, now);
            }
            Event::Reference {
                market,
                signal,
                top: _,
            } => {
                let Some(m) = self.markets.get_mut(&market) else {
                    return;
                };
                m.ref_signal = signal;
                if let Some(s) = signal {
                    m.ref_series.push(s.ts, s.micro);
                }
                self.evaluate(&market, now);
            }
            Event::ReferenceDown { market } => {
                let Some(m) = self.markets.get_mut(&market) else {
                    return;
                };
                m.ref_signal = None;
                self.evaluate(&market, now);
            }
            Event::VenueBook { market, book } => {
                let Some(m) = self.markets.get_mut(&market) else {
                    return;
                };
                m.venue_book = Some(book);
                self.evaluate(&market, now);
            }
            Event::Exec(r) => {
                let market = r.market().to_string();
                self.on_exec(r, now);
                self.evaluate(&market, now);
            }
            Event::Tick => {
                self.housekeeping(now);
                let ids: Vec<MarketId> = self.markets.keys().cloned().collect();
                for id in ids {
                    self.evaluate(&id, now);
                }
            }
        }
    }

    fn on_exec(&mut self, r: ExecReport, now: DateTime<Utc>) {
        let Some(m) = self.markets.get_mut(r.market()) else {
            return;
        };
        match r {
            ExecReport::Accepted {
                client_id,
                venue_id,
                ..
            } => {
                if let Some(o) = m.orders.iter_mut().find(|o| o.client_id == client_id) {
                    if o.status == OrderStatus::PendingNew {
                        o.status = OrderStatus::Live;
                    }
                    o.venue_id = Some(venue_id);
                }
            }
            ExecReport::Rejected {
                client_id, reason, ..
            } => {
                warn!(market = %m.id, client_id, "下单被拒：{reason}");
                m.close_order(client_id, now);
            }
            ExecReport::Cancelled { client_id, .. } => {
                m.close_order(client_id, now);
            }
            ExecReport::CancelRejected {
                client_id, reason, ..
            } => {
                // 订单不存在，或已过期（交易所已按 expiration 失效）→ 视为已撤，避免每秒重复撤单
                let expired = m
                    .orders
                    .iter()
                    .any(|o| o.client_id == client_id && o.expires_at <= now);
                let gone = reason.to_lowercase().contains("not found") || expired;
                if gone {
                    m.close_order(client_id, now);
                } else if let Some(o) = m.orders.iter_mut().find(|o| o.client_id == client_id) {
                    warn!(market = %m.id, client_id, "撤单失败：{reason}，下轮重试");
                    o.status = OrderStatus::Live;
                }
            }
            ExecReport::Fill {
                client_id,
                price,
                shares,
                fee,
                ts,
                ..
            } => {
                let (side, exec) = if let Some(o) =
                    m.orders.iter_mut().find(|o| o.client_id == client_id)
                {
                    o.filled += shares;
                    (o.side, o.exec)
                } else if let Some((_, s, e)) =
                    m.recently_closed.iter().find(|(id, _, _)| *id == client_id)
                {
                    (*s, *e)
                } else {
                    warn!(market = %m.id, client_id, "收到未知订单的成交，忽略（请人工核对持仓）");
                    return;
                };
                m.position.apply(exec, price, shares, fee);
                let fair_at_fill = m.last_fused_fair.unwrap_or(price);
                m.tox.on_fill(&self.tox_cfg, ts, side, fair_at_fill);
                info!(
                    market = %m.id, side = side.label(), ?exec, price, shares,
                    net = m.position.net(), worst = m.position.worst_case_loss(),
                    "成交（公允 {:.3}，优势 {:+.1}¢）", fair_at_fill, side.sign() * (fair_at_fill - price) * 100.0
                );
                if m.orders
                    .iter()
                    .any(|o| o.client_id == client_id && o.remaining() <= 1e-9)
                {
                    m.close_order(client_id, now);
                }
            }
        }
    }

    /// 定时维护：确认超时重发撤单；到期订单主动撤（不依赖交易所是否真的执行了 expiration）。
    fn housekeeping(&mut self, now: DateTime<Utc>) {
        let timeout = self.engine_cfg.ack_timeout;
        for m in self.markets.values_mut() {
            for o in m.orders.iter_mut() {
                if o.status == OrderStatus::Live && o.expires_at <= now {
                    debug!(market = %m.id, client_id = o.client_id, "订单到期，发撤单确认");
                    o.status = OrderStatus::PendingCancel;
                    o.sent_at = now;
                    let _ = self.venue_tx.send(VenueCommand::Cancel {
                        market: m.id.clone(),
                        client_id: o.client_id,
                    });
                }
            }
            let mut stuck = false;
            for o in m.orders.iter_mut() {
                let pending = matches!(
                    o.status,
                    OrderStatus::PendingNew | OrderStatus::PendingCancel
                );
                if pending && now - o.sent_at > timeout {
                    stuck = true;
                    warn!(market = %m.id, client_id = o.client_id, status = ?o.status, "交易所确认超时，重发撤单");
                    o.status = OrderStatus::PendingCancel;
                    o.sent_at = now;
                    let _ = self.venue_tx.send(VenueCommand::Cancel {
                        market: m.id.clone(),
                        client_id: o.client_id,
                    });
                }
            }
            if stuck {
                m.venue_unhealthy_until = Some(now + Duration::seconds(60));
            }
        }
    }

    fn total_worst_case(&self) -> f64 {
        self.markets
            .values()
            .map(|m| m.position.worst_case_loss())
            .sum()
    }

    pub fn evaluate(&mut self, id: &str, now: DateTime<Utc>) {
        let total_worst = self.total_worst_case();
        let Some(m) = self.markets.get_mut(id) else {
            return;
        };
        let start = m.effective_start();
        let phase = m.schedule.phase(start, now);

        let decision = if self.shutting_down {
            Decision::CancelAll {
                reason: "正在退出，只撤不挂".into(),
                halt: false,
                refresh_anchor: false,
            }
        } else if !m.cfg.settlement_verified {
            Decision::CancelAll {
                reason: "结算规则未核对（settlement_verified = false），不挂单".into(),
                halt: true,
                refresh_anchor: false,
            }
        } else if m.venue_unhealthy_until.is_some_and(|t| now < t) {
            Decision::CancelAll {
                reason: "交易所确认超时，暂停挂单".into(),
                halt: false,
                refresh_anchor: false,
            }
        } else {
            let poly_now = m
                .ref_signal
                .filter(|s| now - s.ts <= self.engine_cfg.poly_max_age);
            let poly_at_anchor = m.fair.as_ref().and_then(|f| m.ref_series.at(f.as_of));
            let venue_top = m
                .venue_book
                .as_ref()
                .map(|b| b.without(&m.own_book_levels(now)).top())
                .unwrap_or_default();
            let p_ref = m.fair.as_ref().map_or(0.5, |f| f.p);
            let net = m.position.net();
            let mut bid_cap =
                m.position
                    .size_cap(QuoteSide::Bid, p_ref, self.risk_cfg.max_event_loss);
            let mut ask_cap =
                m.position
                    .size_cap(QuoteSide::Ask, p_ref, self.risk_cfg.max_event_loss);
            if total_worst >= self.risk_cfg.max_total_loss {
                if net >= 0.0 {
                    bid_cap = 0.0;
                }
                if net <= 0.0 {
                    ask_cap = 0.0;
                }
            }
            let inputs = QuoteInputs {
                now,
                phase,
                blackout: active_blackout(&m.cfg.blackouts, now).map(|b| b.reason.clone()),
                fair: m.fair.clone(),
                anchor_seq: m.anchor_seq,
                poly_now,
                poly_at_anchor,
                venue_top,
                net_shares: net,
                bid_size_cap: bid_cap,
                ask_size_cap: ask_cap,
                toxicity_penalty: m.tox.penalty(&self.tox_cfg, now),
                alarm: m.tox.take_alarm(),
            };
            m.quoter.decide(&inputs)
        };

        // 成交毒性：用最新公允价结算到期的 markout
        let fair_now = match &decision {
            Decision::Quote(p) => Some(p.fair),
            _ => m.fair.as_ref().map(|f| f.p),
        };
        if let Some(f) = fair_now {
            m.tox.on_fair(&self.tox_cfg, now, f);
        }
        if let Decision::Quote(p) = &decision {
            m.last_fused_fair = Some(p.fair);
        }
        if let Decision::CancelAll {
            refresh_anchor: true,
            ..
        } = &decision
            && let Some(tx) = &self.refresh_tx
        {
            let _ = tx.send(m.id.clone());
        }

        let plan = match &decision {
            Decision::Quote(p) => Some(p),
            Decision::CancelAll { .. } => None,
        };
        let tick = m.quoter.cfg.tick;
        let actions = reconcile(&m.orders, plan, tick, &self.reconcile_cfg);
        for a in actions {
            match a {
                Action::Cancel { client_id } => {
                    if let Some(o) = m.orders.iter_mut().find(|o| o.client_id == client_id) {
                        o.status = OrderStatus::PendingCancel;
                        o.sent_at = now;
                    }
                    let _ = self.venue_tx.send(VenueCommand::Cancel {
                        market: m.id.clone(),
                        client_id,
                    });
                }
                Action::Place { side, level } => {
                    let Some(expires_at) =
                        m.schedule
                            .order_expiry(start, now, self.engine_cfg.order_ttl)
                    else {
                        continue;
                    };
                    let exec = Execution::choose(side, &m.position, level.size);
                    self.next_client_id += 1;
                    let client_id = self.next_client_id;
                    m.orders.push(OwnOrder {
                        client_id,
                        venue_id: None,
                        side,
                        exec,
                        price: level.price,
                        size: level.size,
                        filled: 0.0,
                        status: OrderStatus::PendingNew,
                        sent_at: now,
                        expires_at,
                    });
                    let _ = self.venue_tx.send(VenueCommand::Place {
                        market: m.id.clone(),
                        client_id,
                        side,
                        exec,
                        price: level.price,
                        size: level.size,
                        expires_at,
                    });
                }
            }
        }

        // 只在决策类型/原因变化时打 info 日志，报价细节打 debug
        let kind = match &decision {
            Decision::CancelAll { reason, halt, .. } => {
                format!("{}{reason}", if *halt { "[熔断] " } else { "[撤单] " })
            }
            Decision::Quote(_) => "[报价]".to_string(),
        };
        if kind != m.last_logged {
            info!(market = %m.id, phase = phase.label(), "{}", decision.summary());
            m.last_logged = kind;
        } else {
            debug!(market = %m.id, "{}", decision.summary());
        }
        m.last_decision = Some(decision);
    }

    /// 全撤（退出前调用）。
    pub fn cancel_everything(&mut self, now: DateTime<Utc>) {
        self.shutting_down = true;
        for m in self.markets.values_mut() {
            for o in m.orders.iter_mut().filter(|o| o.is_active()) {
                o.status = OrderStatus::PendingCancel;
                o.sent_at = now;
            }
        }
        let _ = self.venue_tx.send(VenueCommand::CancelAll { market: None });
    }

    pub fn open_order_count(&self) -> usize {
        self.markets.values().map(|m| m.orders.len()).sum()
    }

    /// 人工确认后解除某个市场的熔断。
    pub fn reset_halt(&mut self, id: &str) {
        if let Some(m) = self.markets.get_mut(id) {
            m.quoter.reset_halt();
        }
    }

    /// 状态摘要（定期打印）。
    pub fn status_lines(&self, now: DateTime<Utc>) -> Vec<String> {
        let marks: HashMap<&str, f64> = self
            .markets
            .values()
            .filter_map(|m| {
                m.last_fused_fair
                    .or(m.fair.as_ref().map(|f| f.p))
                    .map(|p| (m.id.as_str(), p))
            })
            .collect();
        self.markets
            .values()
            .map(|m| {
                let mark = marks.get(m.id.as_str()).map(|p| m.position.mark(*p));
                format!(
                    "{} | {} | 距开赛 {} | {} | 净仓 {:+.0} | 最坏亏损 {:.2} | 估值盈亏 {} | 挂单 {}",
                    m.id,
                    m.phase(now).label(),
                    crate::strategy::schedule::format_duration(m.effective_start() - now),
                    m.last_decision.as_ref().map_or("-".into(), |d| d.summary()),
                    m.position.net(),
                    m.position.worst_case_loss(),
                    mark.map_or("-".into(), |v| format!("{v:+.2}")),
                    m.orders.len(),
                )
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::AppConfig;
    use crate::venue::paper::PaperVenue;
    use tokio::sync::mpsc;

    const CFG: &str = r#"
[engine]
order_ttl = "10m"

[[markets]]
id = "m"
sport = "cs2"
schedule = "esports"
start_time = "2030-01-01T12:00:00Z"
outcome_a = "A"
outcome_b = "B"
settlement_verified = true
"#;

    fn start() -> DateTime<Utc> {
        "2030-01-01T12:00:00Z".parse().unwrap()
    }

    struct Harness {
        engine: Engine,
        venue: PaperVenue,
        cmd_rx: mpsc::UnboundedReceiver<VenueCommand>,
        refresh_rx: mpsc::UnboundedReceiver<MarketId>,
    }

    impl Harness {
        fn new(cfg_text: &str, now: DateTime<Utc>) -> Self {
            let cfg = AppConfig::parse(cfg_text).unwrap();
            let (tx, cmd_rx) = mpsc::unbounded_channel();
            let (rtx, refresh_rx) = mpsc::unbounded_channel();
            Self {
                engine: Engine::new(&cfg, tx, Some(rtx), now).unwrap(),
                venue: PaperVenue::new(0.0),
                cmd_rx,
                refresh_rx,
            }
        }

        /// 投递事件；引擎发出的命令交给模拟盘，回报再送回引擎，直到没有新动作。
        fn send(&mut self, ev: Event, now: DateTime<Utc>) {
            let mut reports = Vec::new();
            match &ev {
                Event::Reference { market, top, .. } => {
                    reports.extend(self.venue.on_reference(market, top, now))
                }
                Event::Tick => reports.extend(self.venue.on_tick(now)),
                _ => {}
            }
            self.engine.handle(ev, now);
            loop {
                while let Ok(cmd) = self.cmd_rx.try_recv() {
                    reports.extend(self.venue.handle(cmd, now));
                }
                if reports.is_empty() {
                    break;
                }
                for r in std::mem::take(&mut reports) {
                    self.engine.handle(Event::Exec(r), now);
                }
            }
        }

        fn market(&self) -> &MarketState {
            &self.engine.markets["m"]
        }

        fn quotes(&self) -> (Option<f64>, Option<f64>) {
            let m = self.market();
            let px = |s| {
                m.orders
                    .iter()
                    .find(|o| o.side == s && o.is_active())
                    .map(|o| o.price)
            };
            (px(QuoteSide::Bid), px(QuoteSide::Ask))
        }

        fn drain_refresh(&mut self) -> usize {
            std::iter::from_fn(|| self.refresh_rx.try_recv().ok()).count()
        }
    }

    fn odds(now: DateTime<Utc>, a: f64, b: f64) -> Event {
        Event::Odds {
            market: "m".into(),
            quotes: vec![
                BookQuote {
                    bookmaker: "pinnacle".into(),
                    odds: vec![a, b],
                    as_of: now,
                },
                BookQuote {
                    bookmaker: "betfair_ex_eu".into(),
                    odds: vec![a + 0.01, b + 0.02],
                    as_of: now,
                },
            ],
        }
    }

    fn reference(now: DateTime<Utc>, bid: f64, ask: f64, size: f64) -> Event {
        let mut book = L2Book::new();
        book.replace([(bid, size)], [(ask, size)], now);
        Event::Reference {
            market: "m".into(),
            signal: book.signal(0.03),
            top: book.top(),
        }
    }

    fn approx(a: Option<f64>, b: f64) -> bool {
        a.is_some_and(|x| (x - b).abs() < 1e-9)
    }

    #[test]
    fn full_lifecycle_fill_drift_reduce_cutoff() {
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        h.send(reference(t0, 0.49, 0.51, 1000.0), t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        let (bid, ask) = h.quotes();
        assert!(approx(bid, 0.48) && approx(ask, 0.52), "{bid:?} {ask:?}");
        h.drain_refresh();

        // Poly 价格跳水，卖一 0.47 穿过我们的买价 0.48 → 买单全部成交；
        // 同时漂移 −4¢ ≥ 3¢ → 全撤并请求刷新赔率
        let t1 = t0 + Duration::seconds(5);
        h.send(reference(t1, 0.45, 0.47, 1000.0), t1);
        assert!(
            (h.market().position.net() - 50.0).abs() < 1e-9,
            "net {}",
            h.market().position.net()
        );
        assert_eq!(h.quotes(), (None, None));
        assert!(h.drain_refresh() >= 1, "应请求刷新赔率");

        // 新锚确认下跌；多头库存让报价整体下移，卖出方向（减仓）可以贴近公允价
        let t2 = t1 + Duration::seconds(70);
        h.send(odds(t2, 2.12, 1.81), t2);
        h.send(reference(t2, 0.45, 0.47, 1000.0), t2);
        // 赔率先到、Poly 数据已过期 → 先按“无 Poly”加宽挂 0.43 / 0.48；
        // Poly 恢复后目标买价变 0.44，只差 1 个 tick → 原单保留（防抖，保住排队位置）
        let (bid2, ask2) = h.quotes();
        assert!(
            approx(bid2, 0.43) && approx(ask2, 0.48),
            "{bid2:?} {ask2:?} {:?}",
            h.market().last_decision
        );
        match &h.market().last_decision {
            Some(Decision::Quote(p)) => assert!(approx(p.bid.map(|l| l.price), 0.44)),
            d => panic!("{d:?}"),
        }
        let ask_order = h
            .market()
            .orders
            .iter()
            .find(|o| o.side == QuoteSide::Ask)
            .unwrap();
        assert_eq!(
            ask_order.exec,
            Execution::SellA,
            "持有 A 时卖出平仓，而不是买 B"
        );

        // 只减仓阶段：只挂卖单，订单过期时间不晚于截止
        let t3 = start() - Duration::minutes(30);
        h.send(Event::Tick, t3); // 旧单早已到期
        h.send(odds(t3, 2.12, 1.81), t3);
        h.send(reference(t3, 0.45, 0.47, 1000.0), t3);
        let (b3, a3) = h.quotes();
        assert!(
            b3.is_none() && a3.is_some(),
            "{:?}",
            h.market().last_decision
        );
        let ask_order = h
            .market()
            .orders
            .iter()
            .find(|o| o.side == QuoteSide::Ask)
            .unwrap();
        assert!(ask_order.size <= 50.0 + 1e-9);
        assert!(ask_order.expires_at <= start() - Duration::minutes(20));

        // 截止：全撤
        let t4 = start() - Duration::minutes(19);
        h.send(Event::Tick, t4);
        assert_eq!(h.engine.open_order_count(), 0);
        assert_eq!(h.venue.open_orders(), 0);
        // 撤单撤不掉仓位：净仓原样带进比赛，由最坏亏损上限兜底
        assert!((h.market().position.net() - 50.0).abs() < 1e-9);
    }

    #[test]
    fn shutdown_never_replaces_orders() {
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        assert_eq!(h.engine.open_order_count(), 2);
        h.engine.cancel_everything(t0);
        // 撤单回执会触发重新评估：退出中不能再挂新单
        h.send(Event::Tick, t0);
        assert_eq!(h.engine.open_order_count(), 0);
        assert_eq!(h.venue.open_orders(), 0);
        h.send(odds(t0, 1.95, 1.95), t0);
        assert_eq!(h.venue.open_orders(), 0);
    }

    #[test]
    fn rejected_cancel_of_expired_order_is_not_retried() {
        let t0 = start() - Duration::hours(5);
        let cfg = AppConfig::parse(CFG).unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut e = Engine::new(&cfg, tx, None, t0).unwrap();
        e.handle(odds(t0, 1.95, 1.95), t0);
        let ids: Vec<u64> = std::iter::from_fn(|| rx.try_recv().ok())
            .filter_map(|c| match c {
                VenueCommand::Place { client_id, .. } => Some(client_id),
                _ => None,
            })
            .collect();
        for id in &ids {
            e.handle(
                Event::Exec(ExecReport::Accepted {
                    market: "m".into(),
                    client_id: *id,
                    venue_id: format!("v{id}"),
                }),
                t0,
            );
        }
        // 10 分钟后订单到期 → 引擎主动发撤单；交易所回“订单已失效”之类的错误
        let t1 = t0 + Duration::minutes(10) + Duration::seconds(1);
        e.handle(Event::Tick, t1);
        for id in &ids {
            e.handle(
                Event::Exec(ExecReport::CancelRejected {
                    market: "m".into(),
                    client_id: *id,
                    reason: "order expired".into(),
                }),
                t1,
            );
        }
        assert!(
            e.markets["m"]
                .orders
                .iter()
                .all(|o| !ids.contains(&o.client_id))
        );
    }

    #[test]
    fn unverified_settlement_never_quotes() {
        let cfg = CFG.replace("settlement_verified = true", "settlement_verified = false");
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(&cfg, t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        assert_eq!(h.engine.open_order_count(), 0);
        assert!(matches!(
            h.market().last_decision,
            Some(Decision::CancelAll { halt: true, .. })
        ));
    }

    #[test]
    fn earliest_start_time_wins() {
        let t0 = start() - Duration::hours(3);
        let mut h = Harness::new(CFG, t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        assert!(h.quotes().0.is_some());
        // 赔率源说比赛 40 分钟后就开始（配置里是 3 小时后）→ 立即按更早的时间进入只减仓阶段
        h.send(
            Event::StartTime {
                market: "m".into(),
                source: "odds_api".into(),
                start: t0 + Duration::minutes(40),
            },
            t0,
        );
        assert_eq!(h.market().phase(t0), Phase::ReduceOnly);
        assert_eq!(h.quotes(), (None, None), "无持仓的只减仓阶段不挂单");
    }

    #[test]
    fn venue_book_excludes_own_and_ghost_orders() {
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        let (bid, ask) = h.quotes();
        assert!(approx(bid, 0.48) && approx(ask, 0.53), "{bid:?} {ask:?}");
        // 自家盘口 = 我们自己的单 + 别人很差的价（0.30 / 0.70）
        let mut book = L2Book::new();
        book.replace(
            [(0.48, 50.0), (0.30, 10.0)],
            [(0.53, 50.0), (0.70, 10.0)],
            t0,
        );
        h.send(
            Event::VenueBook {
                market: "m".into(),
                book,
            },
            t0,
        );
        // 只需比别人好一个 tick；刚撤掉的 0.48/0.53 仍在旧快照里，但被当作影子单扣掉
        let (b2, a2) = h.quotes();
        assert!(approx(b2, 0.31) && approx(a2, 0.69), "{b2:?} {a2:?}");
        h.send(Event::Tick, t0 + Duration::seconds(1));
        assert_eq!(h.quotes(), (b2, a2), "不能来回撤挂");
    }

    #[test]
    fn total_loss_limit_blocks_new_exposure() {
        let cfg = format!("{CFG}\n[risk]\nmax_event_loss = 1000\nmax_total_loss = 10\n");
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(&cfg, t0);
        h.engine
            .markets
            .get_mut("m")
            .unwrap()
            .position
            .apply(Execution::BuyA, 0.5, 40.0, 0.0);
        h.send(odds(t0, 1.95, 1.95), t0);
        let (bid, ask) = h.quotes();
        assert!(bid.is_none(), "最坏亏损 20 ≥ 总上限 10，不能再买");
        assert!(ask.is_some(), "减仓方向仍可挂");
    }

    #[test]
    fn ack_timeout_pauses_market() {
        let t0 = start() - Duration::hours(5);
        let cfg = AppConfig::parse(CFG).unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut e = Engine::new(&cfg, tx, None, t0).unwrap();
        e.handle(odds(t0, 1.95, 1.95), t0);
        let placed: Vec<VenueCommand> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        assert_eq!(placed.len(), 2);
        // 交易所一直不回 → 超时后重发撤单并暂停该市场
        let t1 = t0 + Duration::seconds(20);
        e.handle(Event::Tick, t1);
        let cmds: Vec<VenueCommand> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        assert_eq!(cmds.len(), 2);
        assert!(
            cmds.iter()
                .all(|c| matches!(c, VenueCommand::Cancel { .. }))
        );
        assert!(matches!(
            e.markets["m"].last_decision,
            Some(Decision::CancelAll { .. })
        ));
    }
}
