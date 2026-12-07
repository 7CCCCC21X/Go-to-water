//! 事件驱动的单线程引擎。
//!
//! 所有状态都在这里；数据源和下单通道只通过事件进出（[`Event`] 进、[`VenueCommand`] 出）。
//! 好处：没有锁、行为确定，测试里可以直接回放一串事件。
//!
//! 每次有数据变化（赔率、Poly 盘口、自家盘口、成交回报）或定时 tick，都会对相关市场重新评估：
//! 时间表阶段 → 风控视图（含所有未终结订单、全局额度）→ 报价决策（[`Quoter`]）
//! → 对账（[`reconcile`]）→ 发出撤单/下单。任何成交都会让**所有**市场重新评估（全局额度变了）。

use crate::config::{
    AppConfig, EngineConfig, MarketConfig, Mode, SelectionConfig, quoter_with_overrides,
};
use crate::dashboard::{
    BookView, EngineView, FillView, LevelView, MarketView, OrderView, PositionView, RefView,
    VenueView, exec_label, finite, side_label, status_label,
};
use crate::feeds::RefreshSignal;
use crate::oms::{Action, OrderStatus, OwnOrder, ReconcileConfig, reconcile};
use crate::pricing::book::{L2Book, RefSignal, SeriesBuffer};
use crate::pricing::consensus::{BookQuote, ConsensusConfig, FairValue, consensus};
use crate::risk::{Execution, Position, RiskConfig, RiskView, committed_worst_case};
use crate::selection::{PolyMeta, exclusion};
use crate::strategy::quoter::{Decision, QuoteInputs, Quoter, QuoterConfig};
use crate::strategy::schedule::{
    Phase, ScheduleConfig, active_blackout, max_allowed_expiry, order_expiry,
};
use crate::strategy::toxicity::{Toxicity, ToxicityConfig};
use crate::types::{MarketId, QuoteSide, Top};
use crate::venue::{ExecReport, VenueCommand};
use anyhow::Result;
use chrono::{DateTime, Duration, Utc};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use tokio::sync::mpsc::UnboundedSender;
use tracing::{debug, error, info, warn};

#[derive(Debug, Clone)]
pub enum Event {
    /// 一批博彩公司报价（已按 [A, B, (平)] 排好）。按公司合并进该市场已有的报价。
    Odds {
        market: MarketId,
        quotes: Vec<BookQuote>,
    },
    /// 某个来源对这场比赛失效（比赛从赔率源消失、改期等）：清掉该来源的报价。
    AnchorLost {
        market: MarketId,
        source: String,
        reason: String,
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
    /// 参考连接仍然活着（收到心跳）：盘口静止不代表数据过期。
    ReferenceAlive {
        market: MarketId,
    },
    /// Polymarket 上这场比赛的等级信息（启动时和定期复查时发）。决定按等级挑选和报价参数。
    PolyMeta {
        market: MarketId,
        meta: PolyMeta,
    },
    /// 参考市场可用性（例如 Gamma 显示已关闭 / 不再接单）。
    ReferenceStatus {
        market: MarketId,
        usable: bool,
        reason: String,
    },
    ReferenceDown {
        market: MarketId,
    },
    /// 自家挂单场所的订单簿（A 计价；实盘时含自己的挂单）。
    VenueBook {
        market: MarketId,
        book: L2Book,
    },
    /// 自家市场是否可交易（Predict 的 tradingStatus / status）。
    VenueStatus {
        market: MarketId,
        tradable: bool,
        reason: String,
    },
    /// 钱包里的 USDT 余额（实盘）。
    Collateral {
        usdt: f64,
    },
    /// 启动时从交易所/链上恢复的持仓。
    PositionSync {
        market: MarketId,
        a: f64,
        b: f64,
        cost: f64,
    },
    /// 外部要求熔断（持仓对不上等）。market = None 表示全部。
    Halt {
        market: Option<MarketId>,
        reason: String,
    },
    Exec(ExecReport),
    Tick,
}

#[derive(Debug, Clone)]
struct ClosedOrder {
    client_id: u64,
    side: QuoteSide,
    exec: Execution,
}

/// 实盘撤单后暂留的风险占用：撤单前可能已撮合、尚未结算的部分。
#[derive(Debug, Clone)]
struct Shadow {
    client_id: u64,
    side: QuoteSide,
    exec: Execution,
    price: f64,
    remaining: f64,
    until: DateTime<Utc>,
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
    /// 各公司最新报价（按公司合并，多个来源不会互相覆盖）。
    quotes: HashMap<String, BookQuote>,
    pub fair: Option<FairValue>,
    pub anchor_seq: u64,
    anchor_fp: Option<u64>,
    /// 漂移基准时刻：赔率最近一次真正变化（或定期重新定基）的时间。
    anchor_ref_time: Option<DateTime<Utc>>,
    pub ref_signal: Option<RefSignal>,
    pub ref_series: SeriesBuffer,
    ref_alive_at: Option<DateTime<Utc>>,
    ref_usable: bool,
    pub venue_book: Option<L2Book>,
    venue_book_at: Option<DateTime<Utc>>,
    venue_tradable: bool,
    venue_status_reason: String,
    pub start_sources: BTreeMap<String, DateTime<Utc>>,
    pub last_fused_fair: Option<f64>,
    pub last_decision: Option<Decision>,
    last_logged: String,
    venue_unhealthy_until: Option<DateTime<Utc>>,
    /// 最近移除的订单（撤单与成交可能交错到达，成交仍需知道执行方式）。
    recently_closed: VecDeque<ClosedOrder>,
    /// “影子单”：刚撤掉/成交完的自家挂单。交易所盘口快照有延迟，几秒内仍可能显示它们；
    /// 只用于“只比别人好一个 tick”的同侧视图，防吃单始终看完整盘口。
    ghosts: VecDeque<(QuoteSide, f64, f64, DateTime<Utc>)>,
    /// 每侧下单被拒后的退避（截至时间，连续次数）。
    reject_backoff: HashMap<QuoteSide, (DateTime<Utc>, u32)>,
    seen_fills: HashSet<String>,
    seen_fill_order: VecDeque<String>,
    /// 撤单后暂留的风险占用（见 [`Shadow`]）。
    shadows: Vec<Shadow>,
    /// Polymarket 给的比赛等级等信息（还没查到时为 None）。
    pub poly_meta: Option<PolyMeta>,
    /// 按 [selection] 规则不做这场的原因。
    pub excluded: Option<String>,
}

/// 影子单保留时间。
const GHOST_TTL_SECS: i64 = 5;
/// 撤单被拒后，过期多久仍未确认就视为已失效。
const EXPIRED_CANCEL_GRACE_SECS: i64 = 60;
/// 报价时间最多可以比现在晚这么多（各数据源的时钟误差）。
const FUTURE_QUOTE_TOLERANCE_SECS: i64 = 60;
/// 订单在簿上活过这么久才清掉这一侧的拒单退避（交易所 201 之后仍可能异步取消）。
const BACKOFF_CLEAR_SECS: i64 = 20;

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

    /// 已承诺的最坏亏损（持仓 + 所有未终结订单 + 撤单后暂留的占用）。
    pub fn committed(&self) -> f64 {
        committed_worst_case(
            &self.position,
            self.orders
                .iter()
                .map(|o| o.exposure())
                .chain(self.shadows.iter().map(|s| crate::risk::OpenExposure {
                    side: s.side,
                    price: s.price,
                    remaining: s.remaining,
                })),
        )
    }

    /// 未终结买单（含撤单后暂留的）占用的 USDT。
    fn buy_collateral(&self) -> f64 {
        self.orders
            .iter()
            .map(|o| o.exec.collateral_per_share(o.price) * o.remaining())
            .chain(
                self.shadows
                    .iter()
                    .map(|s| s.exec.collateral_per_share(s.price) * s.remaining),
            )
            .sum()
    }

    /// 允许卖出（不占 USDT）的持仓：总持仓减去在途卖单已锁定的部分。
    fn sellable(&self) -> (f64, f64) {
        let locked = |e: Execution| {
            self.orders
                .iter()
                .filter(|o| o.exec == e)
                .map(|o| o.remaining())
                .sum::<f64>()
        };
        (
            (self.position.a - locked(Execution::SellA)).max(0.0),
            (self.position.b - locked(Execution::SellB)).max(0.0),
        )
    }

    /// 自家盘口里属于自己的量（在簿或撤单中的单 + 影子单）。待确认的新单不扣：
    /// 它可能还没进簿，扣掉会把同价位别人的单也扣掉。
    fn own_book_levels(&self, now: DateTime<Utc>) -> Vec<(QuoteSide, f64, f64)> {
        let ttl = Duration::seconds(GHOST_TTL_SECS);
        self.orders
            .iter()
            .filter(|o| matches!(o.status, OrderStatus::Live | OrderStatus::PendingCancel))
            .map(|o| (o.side, o.price, o.remaining()))
            .chain(
                self.ghosts
                    .iter()
                    .filter(|(_, _, _, t)| now - *t < ttl)
                    .map(|(side, price, size, _)| (*side, *price, *size)),
            )
            .collect()
    }

    /// 移除订单。`shadow` 不为零时，剩余量在这段时间内继续计入风险（实盘撤单的结算宽限）。
    fn close_order(
        &mut self,
        client_id: u64,
        now: DateTime<Utc>,
        shadow: Duration,
    ) -> Option<OwnOrder> {
        let idx = self.orders.iter().position(|o| o.client_id == client_id)?;
        let o = self.orders.remove(idx);
        if shadow > Duration::zero() && o.remaining() > 1e-9 {
            self.shadows.push(Shadow {
                client_id: o.client_id,
                side: o.side,
                exec: o.exec,
                price: o.price,
                remaining: o.remaining(),
                until: now + shadow,
            });
        }
        self.recently_closed.push_back(ClosedOrder {
            client_id: o.client_id,
            side: o.side,
            exec: o.exec,
        });
        if self.recently_closed.len() > 256 {
            self.recently_closed.pop_front();
        }
        if matches!(o.status, OrderStatus::Live | OrderStatus::PendingCancel) {
            let shown = if o.remaining() <= 1e-9 {
                o.size
            } else {
                o.remaining()
            };
            self.ghosts.push_back((o.side, o.price, shown, now));
        }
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

    fn remember_fill(&mut self, fill_id: &str) -> bool {
        if !self.seen_fills.insert(fill_id.to_string()) {
            return false;
        }
        self.seen_fill_order.push_back(fill_id.to_string());
        if self.seen_fill_order.len() > 10_000
            && let Some(old) = self.seen_fill_order.pop_front()
        {
            self.seen_fills.remove(&old);
        }
        true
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
    refresh: Option<RefreshSignal>,
    next_client_id: u64,
    /// 退出中：之后的每次评估都只撤不挂（否则撤单回执触发的重新评估会再挂新单）。
    shutting_down: bool,
    /// 实盘：自家盘口里包含自己的挂单（需要扣掉）。模拟盘的订单不在真实盘口里。
    own_orders_on_book: bool,
    usdt_balance: Option<f64>,
    /// 最近成交（新的在前），给看板用。
    recent_fills: VecDeque<FillView>,
    selection: SelectionConfig,
    /// 全局 [quoter]：等级变化时重新叠加等级覆盖和市场覆盖。
    base_quoter: QuoterConfig,
}

/// 看板保留的最近成交条数。
const RECENT_FILLS: usize = 100;

/// 下单被拒的处理方式。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RejectClass {
    /// 配置/签名/授权问题：重试没用，熔断该市场等人处理。
    Fatal,
    /// 市场暂停、资金不足：长时间退避。
    Pause,
    /// 其他（限流、过期太近、价格刚好会成交……）：指数退避。
    Transient,
}

pub fn classify_reject(reason: &str) -> RejectClass {
    const FATAL: &[&str] = &[
        "create_order_fee_rate_too_low",
        "create_order_invalid_fee_rate_bps",
        "create_order_contract_fee_too_high",
        "create_order_maker_signer_mismatch",
        "create_order_invalid_signature",
        "create_order_contract_invalid_signature",
        "create_order_hash_mismatch",
        "create_order_market_token_not_found",
        "create_order_contract_invalid_token_id",
        "create_order_exchange_not_approved",
        "create_order_neg_risk_adapter_not_approved",
        "create_order_insufficient_collateral_allowance",
        "create_order_unsupported_wallet",
        "create_order_price_precision_too_high",
        "create_order_limit_amounts_mismatch",
        "create_order_post_only_not_supported",
        "create_order_invalid_signature_type",
        "create_order_contract_invalid_nonce",
        "create_order_invalid_nonce",
        "forbidden",
    ];
    const PAUSE: &[&str] = &[
        "create_order_market_not_trading",
        "create_order_trading_disabled",
        "create_order_exchange_paused",
        "create_order_contract_paused",
        "create_order_insufficient_collateral_balance",
        "create_order_insufficient_shares_balance",
        "create_order_max_orders_per_market_exceeded",
    ];
    if FATAL.iter().any(|c| reason.contains(c)) {
        RejectClass::Fatal
    } else if PAUSE.iter().any(|c| reason.contains(c)) {
        RejectClass::Pause
    } else {
        RejectClass::Transient
    }
}

/// 一张未终结订单的摘要（退出时打印）。
#[derive(Debug, Clone)]
pub struct OpenOrderInfo {
    pub market: MarketId,
    pub client_id: u64,
    pub venue_id: Option<String>,
    pub side: QuoteSide,
    pub price: f64,
    pub remaining: f64,
    pub status: OrderStatus,
    pub expires_at: DateTime<Utc>,
}

impl Engine {
    pub fn new(
        cfg: &AppConfig,
        venue_tx: UnboundedSender<VenueCommand>,
        refresh: Option<RefreshSignal>,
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
                    quotes: HashMap::new(),
                    fair: None,
                    anchor_seq: 0,
                    anchor_fp: None,
                    anchor_ref_time: None,
                    ref_signal: None,
                    ref_series: SeriesBuffer::new(Duration::hours(12)),
                    ref_alive_at: None,
                    ref_usable: true,
                    venue_book: None,
                    venue_book_at: None,
                    venue_tradable: true,
                    venue_status_reason: String::new(),
                    start_sources: BTreeMap::new(),
                    last_fused_fair: None,
                    last_decision: None,
                    last_logged: String::new(),
                    venue_unhealthy_until: None,
                    recently_closed: VecDeque::new(),
                    ghosts: VecDeque::new(),
                    reject_backoff: HashMap::new(),
                    seen_fills: HashSet::new(),
                    seen_fill_order: VecDeque::new(),
                    shadows: Vec::new(),
                    poly_meta: None,
                    excluded: exclusion(&cfg.selection, m, None),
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
            refresh,
            // 用时间戳做起点，重启后 client_id 不会和旧订单冲突
            next_client_id: (now.timestamp_millis().max(0) as u64) * 1000,
            shutting_down: false,
            own_orders_on_book: cfg.engine.mode == Mode::Live,
            usdt_balance: None,
            recent_fills: VecDeque::new(),
            selection: cfg.selection.clone(),
            base_quoter: cfg.quoter.clone(),
        })
    }

    fn evaluate_all(&mut self, now: DateTime<Utc>) {
        let ids: Vec<MarketId> = self.markets.keys().cloned().collect();
        for id in ids {
            self.evaluate(&id, now);
        }
    }

    pub fn handle(&mut self, ev: Event, now: DateTime<Utc>) {
        match ev {
            Event::Odds { market, quotes } => {
                let Some(m) = self.markets.get_mut(&market) else {
                    return;
                };
                for q in quotes {
                    // 报价时间在未来：时区写错或数据源异常。当作新报价会让过期保护失效、
                    // Poly 漂移归零，并挡住之后所有更正
                    if q.as_of > now + Duration::seconds(FUTURE_QUOTE_TOLERANCE_SECS) {
                        warn!(market = %market, bookmaker = %q.bookmaker, source = %q.source, as_of = %q.as_of, "报价时间在未来，丢弃（时区写错？）");
                        continue;
                    }
                    let key = q.bookmaker.to_lowercase();
                    match m.quotes.get(&key) {
                        // 手动赔率文件以最新内容为准：人工更正哪怕时间更早也要生效
                        Some(existing)
                            if existing.source == crate::feeds::manual::SOURCE
                                && q.source == crate::feeds::manual::SOURCE =>
                        {
                            m.quotes.insert(key, q);
                        }
                        // 乱序到达的旧报价不覆盖新的
                        Some(existing) if existing.as_of > q.as_of => {
                            warn!(market = %market, bookmaker = %q.bookmaker, source = %q.source, have = %existing.as_of, got = %q.as_of, "收到比现有更旧的报价，丢弃");
                        }
                        _ => {
                            m.quotes.insert(key, q);
                        }
                    }
                }
                self.recompute_fair(&market, now);
                self.evaluate(&market, now);
            }
            Event::AnchorLost {
                market,
                source,
                reason,
            } => {
                let Some(m) = self.markets.get_mut(&market) else {
                    return;
                };
                let before = m.quotes.len();
                m.quotes.retain(|_, q| q.source != source);
                if m.quotes.len() != before {
                    warn!(market = %market, source = %source, "赔率来源失效：{reason}");
                }
                self.recompute_fair(&market, now);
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
                if let (Some(new), Some(old)) = (signal, m.ref_signal)
                    && new.ts < old.ts
                {
                    debug!(market = %market, "丢弃乱序的参考盘口");
                    return;
                }
                m.ref_signal = signal;
                m.ref_alive_at = Some(now);
                if let Some(s) = signal {
                    m.ref_series.push(s.ts, s.micro);
                }
                self.evaluate(&market, now);
            }
            Event::ReferenceAlive { market } => {
                if let Some(m) = self.markets.get_mut(&market)
                    && m.ref_signal.is_some()
                {
                    m.ref_alive_at = Some(now);
                }
            }
            Event::PolyMeta { market, meta } => {
                let Some(m) = self.markets.get_mut(&market) else {
                    return;
                };
                let old_tier = m.poly_meta.as_ref().and_then(|x| x.tier);
                let new_tier = meta.tier;
                m.poly_meta = Some(meta);
                if new_tier != old_tier {
                    let over =
                        new_tier.and_then(|t| self.selection.tier_quoter.get(&t.to_string()));
                    match quoter_with_overrides(&self.base_quoter, over, m.cfg.quoter.as_ref()) {
                        Ok(q) => m.quoter.cfg = q,
                        // 配置加载时已对每个等级校验过，正常不会走到这里
                        Err(e) => {
                            error!(market = %market, "等级 {new_tier:?} 的报价参数无效：{e:#}")
                        }
                    }
                }
                let excluded = exclusion(&self.selection, &m.cfg, m.poly_meta.as_ref());
                if excluded != m.excluded {
                    match &excluded {
                        Some(why) => warn!(market = %market, "按比赛等级规则不做这场：{why}"),
                        None => info!(
                            market = %market,
                            tier = ?new_tier,
                            "比赛等级符合规则，参与报价"
                        ),
                    }
                    m.excluded = excluded;
                }
                self.evaluate(&market, now);
            }
            Event::ReferenceStatus {
                market,
                usable,
                reason,
            } => {
                let Some(m) = self.markets.get_mut(&market) else {
                    return;
                };
                if m.ref_usable != usable {
                    warn!(market = %market, usable, "参考市场状态变化：{reason}");
                }
                m.ref_usable = usable;
                if !usable {
                    m.ref_signal = None;
                }
                self.evaluate(&market, now);
            }
            Event::ReferenceDown { market } => {
                let Some(m) = self.markets.get_mut(&market) else {
                    return;
                };
                m.ref_signal = None;
                m.ref_alive_at = None;
                self.evaluate(&market, now);
            }
            Event::VenueBook { market, book } => {
                let Some(m) = self.markets.get_mut(&market) else {
                    return;
                };
                if let (Some(new_t), Some(old_t)) = (
                    book.updated_at,
                    m.venue_book.as_ref().and_then(|b| b.updated_at),
                ) && new_t < old_t
                {
                    debug!(market = %market, "丢弃乱序的自家盘口快照");
                    return;
                }
                m.venue_book = Some(book);
                m.venue_book_at = Some(now);
                self.evaluate(&market, now);
            }
            Event::VenueStatus {
                market,
                tradable,
                reason,
            } => {
                let Some(m) = self.markets.get_mut(&market) else {
                    return;
                };
                if m.venue_tradable != tradable {
                    warn!(market = %market, tradable, "自家市场状态变化：{reason}");
                }
                m.venue_tradable = tradable;
                m.venue_status_reason = reason;
                self.evaluate(&market, now);
            }
            Event::Collateral { usdt } => {
                self.usdt_balance = Some(usdt);
                self.evaluate_all(now);
            }
            Event::PositionSync { market, a, b, cost } => {
                let Some(m) = self.markets.get_mut(&market) else {
                    return;
                };
                info!(market = %market, a, b, cost, "从交易所恢复持仓");
                m.position.a = a;
                m.position.b = b;
                m.position.cash = -cost;
                self.evaluate_all(now);
            }
            Event::Halt { market, reason } => {
                for m in self.markets.values_mut() {
                    if market.as_ref().is_none_or(|id| *id == m.id) {
                        error!(market = %m.id, "熔断：{reason}");
                        m.quoter.halt(reason.clone());
                    }
                }
                self.evaluate_all(now);
            }
            Event::Exec(r) => {
                let market = r.market().to_string();
                let is_fill = matches!(r, ExecReport::Fill { .. });
                self.on_exec(r, now);
                if is_fill {
                    // 成交改变了全局额度：所有市场都要重新评估、必要时撤掉超限挂单
                    self.evaluate_all(now);
                } else {
                    self.evaluate(&market, now);
                }
            }
            Event::Tick => {
                self.housekeeping(now);
                self.evaluate_all(now);
            }
        }
    }

    /// 合并后的报价 → 公允价。赔率真正变化（指纹不同）才算新锚、重置漂移基准；
    /// 只有 last_update 前进（数据源又确认了一次）不重置，否则停更的数据源会把漂移清零。
    fn recompute_fair(&mut self, id: &str, now: DateTime<Utc>) {
        let rebase_after = self.engine_cfg.drift_rebase_after;
        let Some(m) = self.markets.get_mut(id) else {
            return;
        };
        let quotes: Vec<BookQuote> = m.quotes.values().cloned().collect();
        match consensus(&quotes, &self.consensus_cfg, now, m.cfg.draw_rule) {
            Some(fv) => {
                let changed = m.anchor_fp != Some(fv.fingerprint);
                let rebase = !changed
                    && m.anchor_ref_time
                        .is_some_and(|t| fv.as_of - t >= rebase_after);
                if changed || rebase || m.anchor_ref_time.is_none() {
                    m.anchor_seq += 1;
                    m.anchor_fp = Some(fv.fingerprint);
                    m.anchor_ref_time = Some(fv.as_of);
                    debug!(market = %id, p = fv.p, n = fv.n_used, changed, rebase, "锚更新");
                }
                m.fair = Some(fv);
            }
            None => {
                if m.fair.is_some() {
                    warn!(market = %id, "没有可用报价（抽水/过期/偏离过滤后为空），撤单");
                }
                m.fair = None;
                m.anchor_fp = None;
                m.anchor_ref_time = None;
            }
        }
    }

    fn on_exec(&mut self, r: ExecReport, now: DateTime<Utc>) {
        let backoff_max = self.engine_cfg.reject_backoff_max;
        // 实盘撤单后的结算宽限：撤单前已撮合的部分可能稍后才结算
        let grace = if self.own_orders_on_book {
            self.engine_cfg.settle_grace
        } else {
            Duration::zero()
        };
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
                    if matches!(o.status, OrderStatus::PendingNew | OrderStatus::Unknown) {
                        o.status = OrderStatus::Live;
                    }
                    // 不在这里清退避：交易所 201 之后仍可能异步取消（post-only 会成交、余额不足）。
                    // 订单活过一段时间后才清（见 housekeeping）。
                    o.venue_id = Some(venue_id);
                }
            }
            ExecReport::Rejected {
                client_id, reason, ..
            } => {
                let side = m
                    .orders
                    .iter()
                    .find(|o| o.client_id == client_id)
                    .map(|o| o.side);
                m.close_order(client_id, now, Duration::zero());
                let class = classify_reject(&reason);
                match class {
                    RejectClass::Fatal => {
                        error!(market = %m.id, client_id, "下单被拒（配置/签名/授权问题，熔断该市场）：{reason}");
                        m.quoter.halt(format!("下单被拒：{reason}"));
                    }
                    RejectClass::Pause | RejectClass::Transient => {
                        if let Some(side) = side {
                            let n = m.reject_backoff.get(&side).map_or(0, |(_, n)| *n) + 1;
                            let wait = if class == RejectClass::Pause {
                                Duration::minutes(5)
                            } else {
                                (Duration::seconds(1)
                                    * 2_i32.saturating_pow(n.saturating_sub(1).min(16)))
                                .min(backoff_max)
                            };
                            m.reject_backoff.insert(side, (now + wait, n));
                            warn!(market = %m.id, client_id, side = side.label(), "下单被拒（{}s 后重试）：{reason}", wait.num_seconds());
                        }
                    }
                }
            }
            ExecReport::PlaceUnknown {
                client_id, reason, ..
            } => {
                if let Some(o) = m.orders.iter_mut().find(|o| o.client_id == client_id) {
                    warn!(market = %m.id, client_id, "下单结果未知，等待执行通道查清：{reason}");
                    o.status = OrderStatus::Unknown;
                    o.sent_at = now;
                }
            }
            ExecReport::Cancelled { client_id, .. } => {
                m.close_order(client_id, now, grace);
            }
            ExecReport::CancelRejected {
                client_id,
                reason,
                gone,
                ..
            } => {
                let Some(o) = m.orders.iter_mut().find(|o| o.client_id == client_id) else {
                    return;
                };
                if o.status == OrderStatus::Settling {
                    return; // 已撮合、等结算的单本来就撤不掉
                }
                let expired = o.expires_at + Duration::seconds(EXPIRED_CANCEL_GRACE_SECS) <= now;
                if gone || expired {
                    m.close_order(client_id, now, grace);
                } else {
                    o.cancel_attempts += 1;
                    let wait = (Duration::seconds(1) * 2_i32.pow(o.cancel_attempts.min(5)))
                        .min(Duration::seconds(30));
                    o.retry_at = Some(now + wait);
                    o.status = OrderStatus::Live;
                    let attempts = o.cancel_attempts;
                    warn!(market = %m.id, client_id, attempts, "撤单失败：{reason}，{}s 后重试", wait.num_seconds());
                    if attempts >= 3 {
                        // 撤单接口一直失败：撤不掉的单还挂着，先停止在这场下新单
                        m.venue_unhealthy_until = Some(now + Duration::seconds(60));
                    }
                }
            }
            ExecReport::Settling { client_id, .. } => {
                if let Some(o) = m.orders.iter_mut().find(|o| o.client_id == client_id)
                    && o.status != OrderStatus::Settling
                {
                    info!(market = %m.id, client_id, "订单已撮合，等链上结算（期间继续占用风险额度）");
                    o.status = OrderStatus::Settling;
                }
            }
            ExecReport::Fault { reason, .. } => {
                error!(market = %m.id, "执行通道异常，熔断该市场：{reason}");
                m.quoter.halt(reason);
            }
            ExecReport::Fill {
                client_id,
                fill_id,
                price,
                shares,
                fee,
                ts,
                ..
            } => {
                if !m.remember_fill(&fill_id) {
                    debug!(market = %m.id, fill_id, "重复的成交回报，忽略");
                    return;
                }
                let (side, exec) = if let Some(o) =
                    m.orders.iter_mut().find(|o| o.client_id == client_id)
                {
                    o.filled += shares;
                    (o.side, o.exec)
                } else if let Some(c) = m.recently_closed.iter().find(|c| c.client_id == client_id)
                {
                    (c.side, c.exec)
                } else {
                    // 持仓是真实的：不能丢。无法归因 → 熔断等人核对
                    error!(market = %m.id, client_id, shares, "收到未知订单的成交，无法记入持仓，熔断");
                    m.quoter.halt(format!(
                        "收到无法归因的成交（client_id {client_id}，{shares} 股），请人工核对持仓"
                    ));
                    return;
                };
                m.position.apply(exec, price, shares, fee);
                // 撤单后暂留的占用：这部分已经成交，不再按挂单计
                if let Some(sh) = m.shadows.iter_mut().find(|s| s.client_id == client_id) {
                    sh.remaining = (sh.remaining - shares).max(0.0);
                }
                m.shadows.retain(|s| s.remaining > 1e-9);
                // 买入花掉的 USDT 立刻从余额里扣（链上余额下一次刷新前也不会超额下单）；
                // 卖出的钱等链上到账再算
                if let Some(u) = self.usdt_balance.as_mut() {
                    *u -= exec.collateral_per_share(price) * shares + fee;
                }
                let fair_at_fill = m.last_fused_fair.unwrap_or(price);
                m.tox.on_fill(&self.tox_cfg, ts, side, fair_at_fill);
                self.recent_fills.push_front(FillView {
                    ts,
                    market: m.id.clone(),
                    side: side_label(side),
                    exec: exec_label(exec),
                    price,
                    shares,
                    fee,
                    fair: fair_at_fill,
                    edge_cents: side.sign() * (fair_at_fill - price) * 100.0,
                });
                self.recent_fills.truncate(RECENT_FILLS);
                info!(
                    market = %m.id, side = side.label(), ?exec, price, shares,
                    net = m.position.net(), worst = m.position.worst_case_loss(),
                    "成交（公允 {:.3}，优势 {:+.1}¢）", fair_at_fill, side.sign() * (fair_at_fill - price) * 100.0
                );
                if m.orders
                    .iter()
                    .any(|o| o.client_id == client_id && o.remaining() <= 1e-9)
                {
                    m.close_order(client_id, now, Duration::zero());
                }
            }
        }
    }

    /// 定时维护：确认超时；到期订单主动撤（不依赖交易所是否执行了 expiration）。
    fn housekeeping(&mut self, now: DateTime<Utc>) {
        let timeout = self.engine_cfg.ack_timeout;
        for m in self.markets.values_mut() {
            m.shadows.retain(|s| s.until > now);
            // 在簿上活过一段时间的单说明交易所真的接受了：这一侧的拒单退避可以清掉
            let settled_sides: Vec<QuoteSide> = m
                .orders
                .iter()
                .filter(|o| {
                    o.status == OrderStatus::Live
                        && now - o.sent_at >= Duration::seconds(BACKOFF_CLEAR_SECS)
                })
                .map(|o| o.side)
                .collect();
            for side in settled_sides {
                m.reject_backoff.remove(&side);
            }
            for o in m.orders.iter_mut() {
                if o.status == OrderStatus::Live
                    && o.expires_at <= now
                    && o.retry_at.is_none_or(|t| t <= now)
                {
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
                if o.status == OrderStatus::Unknown && now - o.sent_at > timeout * 4 {
                    stuck = true;
                }
            }
            if stuck {
                m.venue_unhealthy_until = Some(now + Duration::seconds(60));
            }
        }
    }

    pub fn evaluate(&mut self, id: &str, now: DateTime<Utc>) {
        let committed: HashMap<MarketId, f64> = self
            .markets
            .iter()
            .map(|(k, m)| (k.clone(), m.committed()))
            .collect();
        let total_committed: f64 = committed.values().sum();
        let total_buy_collateral: f64 = self.markets.values().map(|m| m.buy_collateral()).sum();
        let own_buy_collateral = self.markets.get(id).map_or(0.0, |m| m.buy_collateral());
        // 本市场能用的 USDT = 可用余额 − 其他市场买单占用。不扣本市场自己的挂单（和风控
        // `others` 的口径一致），否则刚挂上的单会因为“占了自己的额度”被撤掉，撤完又挂，循环不停
        let collateral_room = match self.usdt_balance {
            Some(usdt) => (usdt * (1.0 - self.risk_cfg.collateral_reserve)
                - (total_buy_collateral - own_buy_collateral))
                .max(0.0),
            None => f64::INFINITY,
        };
        let allow_sell = self.engine_cfg.allow_sell_inventory;
        let require_book = self.engine_cfg.require_venue_book();
        let book_max_age = self.engine_cfg.venue_book_max_age;
        let own_on_book = self.own_orders_on_book;
        let Some(m) = self.markets.get_mut(id) else {
            return;
        };
        let start = m.effective_start();
        let phase = m.schedule.phase(start, now);
        let fresh_book = m
            .venue_book
            .as_ref()
            .filter(|_| m.venue_book_at.is_some_and(|t| now - t <= book_max_age));

        let decision = if self.shutting_down {
            Decision::cancel("正在退出，只撤不挂")
        } else if let Some(why) = &m.excluded {
            Decision::cancel(why.clone())
        } else if !m.cfg.settlement_verified {
            Decision::halt("结算规则未核对（settlement_verified = false），不挂单")
        } else if m.venue_unhealthy_until.is_some_and(|t| now < t) {
            Decision::cancel("交易所确认超时，暂停挂单")
        } else if !m.venue_tradable {
            Decision::cancel(format!("自家市场不可交易：{}", m.venue_status_reason))
        } else if require_book && fresh_book.is_none() {
            Decision::cancel("自家盘口缺失或已过期，暂停挂单")
        } else if require_book && fresh_book.is_some_and(L2Book::is_crossed) {
            Decision::cancel("自家盘口交叉（数据异常），暂停挂单")
        } else {
            let alive_at = m
                .ref_alive_at
                .into_iter()
                .chain(m.ref_signal.map(|s| s.ts))
                .max();
            let poly_now = m
                .ref_signal
                .filter(|_| m.ref_usable)
                .filter(|_| alive_at.is_some_and(|t| now - t <= self.engine_cfg.poly_max_age));
            let poly_at_anchor = m.anchor_ref_time.and_then(|t| m.ref_series.reference_at(t));
            let venue_raw = fresh_book.map(L2Book::top).unwrap_or_default();
            let venue_top = match fresh_book {
                Some(b) if own_on_book => b.without(&m.own_book_levels(now)).top(),
                Some(b) => b.top(),
                None => Top::default(),
            };
            let others = total_committed - committed.get(id).copied().unwrap_or(0.0);
            let (sell_a, sell_b) = if allow_sell { m.sellable() } else { (0.0, 0.0) };
            let risk = RiskView::new(
                &m.position,
                self.risk_cfg.max_event_loss,
                self.risk_cfg.max_total_loss,
                others,
                collateral_room,
            )
            .with_sellable(sell_a, sell_b);
            let inputs = QuoteInputs {
                now,
                phase,
                blackout: active_blackout(&m.cfg.blackouts, now).map(|b| b.reason.clone()),
                fair: m.fair.clone(),
                anchor_seq: m.anchor_seq,
                poly_now,
                poly_at_anchor,
                venue_raw,
                venue_top,
                risk,
                toxicity_penalty: m.tox.penalty(&self.tox_cfg, now),
                alarm: m.tox.take_alarm(),
            };
            m.quoter.decide(&inputs)
        };

        // 成交毒性：用最新公允价（撤单状态下用锚 + Poly 漂移）结算到期的 markout
        let fair_now = match &decision {
            Decision::Quote(p) => Some(p.fair),
            _ => m.fair.as_ref().map(|f| {
                let drift = m
                    .ref_signal
                    .zip(m.anchor_ref_time.and_then(|t| m.ref_series.reference_at(t)))
                    .map_or(0.0, |(s, p0)| s.micro - p0);
                (f.p + drift).clamp(0.0, 1.0)
            }),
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
            && let Some(r) = &self.refresh
        {
            r.request(&m.id);
        }

        let plan = match &decision {
            Decision::Quote(p) => Some(p),
            Decision::CancelAll { .. } => None,
        };
        let tick = m.quoter.cfg.tick;
        let max_expiry = max_allowed_expiry(&m.schedule, start, &m.cfg.blackouts, now);
        let actions = reconcile(&m.orders, plan, tick, &self.reconcile_cfg, now, max_expiry);
        for a in actions {
            match a {
                Action::Cancel { client_id } => {
                    let Some(o) = m.orders.iter_mut().find(|o| o.client_id == client_id) else {
                        continue;
                    };
                    if o.retry_at.is_some_and(|t| now < t) {
                        continue;
                    }
                    o.status = OrderStatus::PendingCancel;
                    o.sent_at = now;
                    let _ = self.venue_tx.send(VenueCommand::Cancel {
                        market: m.id.clone(),
                        client_id,
                    });
                }
                Action::Place { side, level } => {
                    if m.reject_backoff.get(&side).is_some_and(|(t, _)| now < *t) {
                        continue;
                    }
                    let Some(expires_at) = order_expiry(
                        &m.schedule,
                        start,
                        &m.cfg.blackouts,
                        now,
                        self.engine_cfg.order_ttl,
                        self.engine_cfg.min_order_ttl,
                    ) else {
                        continue;
                    };
                    let (sell_a, sell_b) = m.sellable();
                    let exec = Execution::choose_sellable(
                        side,
                        sell_a,
                        sell_b,
                        level.size,
                        self.engine_cfg.allow_sell_inventory,
                    );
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
                        retry_at: None,
                        cancel_attempts: 0,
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

    pub fn open_orders(&self) -> Vec<OpenOrderInfo> {
        self.markets
            .values()
            .flat_map(|m| {
                m.orders.iter().map(|o| OpenOrderInfo {
                    market: m.id.clone(),
                    client_id: o.client_id,
                    venue_id: o.venue_id.clone(),
                    side: o.side,
                    price: o.price,
                    remaining: o.remaining(),
                    status: o.status,
                    expires_at: o.expires_at,
                })
            })
            .collect()
    }

    /// 人工确认后解除某个市场的熔断。
    pub fn reset_halt(&mut self, id: &str) {
        if let Some(m) = self.markets.get_mut(id) {
            m.quoter.reset_halt();
        }
    }

    pub fn total_committed(&self) -> f64 {
        self.markets.values().map(|m| m.committed()).sum()
    }

    /// 给网页看板的状态快照。
    pub fn snapshot(&self, now: DateTime<Utc>) -> EngineView {
        let secs = |t: DateTime<Utc>| (now - t).num_seconds();
        let markets = self
            .markets
            .values()
            .map(|m| {
                let (state, reason, plan) = match (&m.last_decision, m.quoter.halted()) {
                    _ if m.excluded.is_some() => ("excluded", m.excluded.clone(), None),
                    (_, Some(why)) => ("halted", Some(why.to_string()), None),
                    (Some(Decision::Quote(p)), None) => ("quoting", None, Some(p)),
                    (Some(Decision::CancelAll { reason, halt, .. }), None) => (
                        if *halt { "halted" } else { "cancelled" },
                        Some(reason.clone()),
                        None,
                    ),
                    (None, None) => ("waiting", None, None),
                };
                let level = |l: Option<&crate::strategy::quoter::QuoteLevel>| {
                    l.map(|l| LevelView {
                        price: l.price,
                        size: l.size,
                    })
                };
                let top = m.venue_book.as_ref().map(|b| b.top());
                let mark_price = m.last_fused_fair.or(m.fair.as_ref().map(|f| f.p));
                MarketView {
                    id: m.id.clone(),
                    sport: m.cfg.sport.clone(),
                    outcome_a: m.cfg.outcome_a.clone(),
                    outcome_b: m.cfg.outcome_b.clone(),
                    start: m.effective_start(),
                    secs_to_start: (m.effective_start() - now).num_seconds(),
                    phase: m.phase(now).label(),
                    state,
                    reason,
                    tier: m.poly_meta.as_ref().and_then(|x| x.tier),
                    league: m.poly_meta.as_ref().and_then(|x| x.label()),
                    fair: m.fair.as_ref().map(|f| f.p),
                    fused_fair: m.last_fused_fair,
                    anchored: m.fair.as_ref().map(|f| f.anchored),
                    dispersion: m.fair.as_ref().map(|f| f.dispersion),
                    odds_age_secs: m.fair.as_ref().map(|f| secs(f.as_of)),
                    books: m
                        .fair
                        .as_ref()
                        .map(|f| {
                            f.books
                                .iter()
                                .map(|b| BookView {
                                    bookmaker: b.bookmaker.clone(),
                                    p: finite(b.p),
                                    margin: finite(b.margin),
                                    age_secs: b.age_secs,
                                    anchor: b.anchor,
                                    used: b.used,
                                    priced: b.priced,
                                    note: b.note.clone(),
                                })
                                .collect()
                        })
                        .unwrap_or_default(),
                    poly: m.ref_signal.as_ref().map(|r| RefView {
                        bid: r.bid,
                        ask: r.ask,
                        mid: r.mid,
                        age_secs: secs(m.ref_alive_at.map_or(r.ts, |t| t.max(r.ts))),
                    }),
                    poly_usable: m.ref_usable,
                    venue: VenueView {
                        bid: top.and_then(|t| t.bid).map(|l| LevelView {
                            price: l.price,
                            size: l.size,
                        }),
                        ask: top.and_then(|t| t.ask).map(|l| LevelView {
                            price: l.price,
                            size: l.size,
                        }),
                        age_secs: m.venue_book_at.map(secs),
                        tradable: m.venue_tradable,
                        reason: m.venue_status_reason.clone(),
                    },
                    our_bid: level(plan.and_then(|p| p.bid.as_ref())),
                    our_ask: level(plan.and_then(|p| p.ask.as_ref())),
                    orders: m
                        .orders
                        .iter()
                        .map(|o| OrderView {
                            side: side_label(o.side),
                            exec: exec_label(o.exec),
                            price: o.price,
                            size: o.size,
                            filled: o.filled,
                            status: status_label(o.status),
                            expires_in_secs: (o.expires_at - now).num_seconds(),
                        })
                        .collect(),
                    position: PositionView {
                        a: m.position.a,
                        b: m.position.b,
                        net: m.position.net(),
                        cash: m.position.cash,
                        fees: m.position.fees,
                        volume: m.position.volume,
                        fills: m.position.fills,
                        pnl_if_a: m.position.pnl_if_a_wins(),
                        pnl_if_b: m.position.pnl_if_b_wins(),
                        worst_case_loss: m.position.worst_case_loss(),
                    },
                    committed: m.committed(),
                    mark_pnl: mark_price.map(|p| m.position.mark(p)),
                }
            })
            .collect();
        EngineView {
            shutting_down: self.shutting_down,
            committed: self.total_committed(),
            max_total_loss: self.risk_cfg.max_total_loss,
            max_event_loss: self.risk_cfg.max_event_loss,
            usdt_balance: self.usdt_balance,
            markets,
            fills: self.recent_fills.iter().cloned().collect(),
        }
    }

    /// 状态摘要（定期打印）。
    pub fn status_lines(&self, now: DateTime<Utc>) -> Vec<String> {
        let mut out: Vec<String> = self
            .markets
            .values()
            .map(|m| {
                let mark = m
                    .last_fused_fair
                    .or(m.fair.as_ref().map(|f| f.p))
                    .map(|p| m.position.mark(p));
                let count = |s: OrderStatus| m.orders.iter().filter(|o| o.status == s).count();
                format!(
                    "{} | {} | 距开赛 {} | {} | 净仓 {:+.0} | 最坏亏损 {:.2}（含挂单 {:.2}）| 估值盈亏 {} | 挂单 在簿{} 待确认{} 撤单中{} 未知{}",
                    m.id,
                    m.phase(now).label(),
                    crate::strategy::schedule::format_duration(m.effective_start() - now),
                    m.last_decision.as_ref().map_or("-".into(), |d| d.summary()),
                    m.position.net(),
                    m.position.worst_case_loss(),
                    m.committed(),
                    mark.map_or("-".into(), |v| format!("{v:+.2}")),
                    count(OrderStatus::Live),
                    count(OrderStatus::PendingNew),
                    count(OrderStatus::PendingCancel),
                    count(OrderStatus::Unknown),
                )
            })
            .collect();
        out.push(format!(
            "全局：已承诺最坏亏损 {:.2} / 上限 {:.2}{}",
            self.total_committed(),
            self.risk_cfg.max_total_loss,
            self.usdt_balance
                .map_or(String::new(), |u| format!("，USDT 余额 {u:.2}"))
        ));
        out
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
        refresh: RefreshSignal,
    }

    impl Harness {
        fn new(cfg_text: &str, now: DateTime<Utc>) -> Self {
            let cfg = AppConfig::parse(cfg_text).unwrap();
            let (tx, cmd_rx) = mpsc::unbounded_channel();
            let refresh = RefreshSignal::default();
            Self {
                engine: Engine::new(&cfg, tx, Some(refresh.clone()), now).unwrap(),
                venue: PaperVenue::new(0.0),
                cmd_rx,
                refresh,
            }
        }

        /// 投递事件；引擎发出的命令交给模拟盘，回报再送回引擎，直到没有新动作。
        fn send(&mut self, ev: Event, now: DateTime<Utc>) {
            let mut reports = Vec::new();
            match &ev {
                Event::Reference { market, top, .. } => {
                    reports.extend(self.venue.on_book(market, top, now))
                }
                Event::Tick => reports.extend(self.venue.on_tick(now)),
                _ => {}
            }
            self.engine.handle(ev, now);
            self.pump(reports, now);
        }

        fn pump(&mut self, mut reports: Vec<ExecReport>, now: DateTime<Utc>) {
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
    }

    fn quote(book: &str, a: f64, b: f64, as_of: DateTime<Utc>) -> BookQuote {
        BookQuote {
            bookmaker: book.into(),
            odds: vec![a, b],
            as_of,
            source: "odds_api".into(),
        }
    }

    fn odds_for(market: &str, now: DateTime<Utc>, a: f64, b: f64) -> Event {
        Event::Odds {
            market: market.into(),
            quotes: vec![
                quote("pinnacle", a, b, now),
                quote("betfair_ex_eu", a + 0.01, b + 0.02, now),
            ],
        }
    }

    fn odds(now: DateTime<Utc>, a: f64, b: f64) -> Event {
        odds_for("m", now, a, b)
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

    // ───── 实盘模式：手工回报执行结果（不经模拟盘）─────

    const CFG_LIVE: &str = r#"
[engine]
mode = "live"
order_ttl = "10m"
require_venue_book = false

[[markets]]
id = "m"
sport = "cs2"
schedule = "esports"
start_time = "2030-01-01T12:00:00Z"
outcome_a = "A"
outcome_b = "B"
settlement_verified = true
[markets.predict]
market_id = "123"
token_a = "111"
token_b = "222"
"#;

    struct Live {
        e: Engine,
        rx: mpsc::UnboundedReceiver<VenueCommand>,
    }

    impl Live {
        fn new(cfg: &str, now: DateTime<Utc>) -> Self {
            let cfg = AppConfig::parse(cfg).unwrap();
            let (tx, rx) = mpsc::unbounded_channel();
            Self {
                e: Engine::new(&cfg, tx, None, now).unwrap(),
                rx,
            }
        }
        fn cmds(&mut self) -> Vec<VenueCommand> {
            let mut v = Vec::new();
            while let Ok(c) = self.rx.try_recv() {
                v.push(c);
            }
            v
        }
        /// 把引擎发出的下单全部回报为“已接单”，返回这些下单。
        fn accept_all(&mut self, now: DateTime<Utc>) -> Vec<VenueCommand> {
            let cmds = self.cmds();
            for c in &cmds {
                if let VenueCommand::Place { client_id, .. } = c {
                    self.e.handle(
                        Event::Exec(ExecReport::Accepted {
                            market: "m".into(),
                            client_id: *client_id,
                            venue_id: format!("v{client_id}"),
                        }),
                        now,
                    );
                }
            }
            cmds
        }
        fn m(&self) -> &MarketState {
            &self.e.markets["m"]
        }
        fn exec(&mut self, r: ExecReport, now: DateTime<Utc>) {
            self.e.handle(Event::Exec(r), now);
        }
    }

    fn placed_collateral(cmds: &[VenueCommand]) -> f64 {
        cmds.iter()
            .filter_map(|c| match c {
                VenueCommand::Place {
                    exec, price, size, ..
                } => Some(exec.collateral_per_share(*price) * size),
                _ => None,
            })
            .sum()
    }

    /// P0-1：本市场自己的挂单不占自己的 USDT 额度——挂上去之后不会被自己撤掉再挂
    #[test]
    fn own_resting_orders_do_not_squeeze_their_own_collateral_room() {
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(CFG_LIVE, t0);
        l.e.handle(Event::Collateral { usdt: 60.0 }, t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        let placed = l.accept_all(t0);
        assert_eq!(placed.len(), 2, "{placed:?}");
        assert!(placed_collateral(&placed) <= 60.0 * 0.98 + 1e-9);
        for i in 1..=5 {
            l.e.handle(Event::Tick, t0 + Duration::seconds(i));
            let cmds = l.cmds();
            assert!(cmds.is_empty(), "第 {i} 次评估不应撤单重挂：{cmds:?}");
        }
    }

    /// P0-1：两侧都是买单时共用一份 USDT，合计不超过可用余额
    #[test]
    fn both_buy_sides_share_one_usdt_budget() {
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(CFG_LIVE, t0);
        l.e.handle(Event::Collateral { usdt: 25.0 }, t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        let placed = l.accept_all(t0);
        assert_eq!(placed.len(), 2, "两边都还能挂（各分一半）：{placed:?}");
        assert!(
            placed_collateral(&placed) <= 25.0 * 0.98 + 1e-9,
            "合计 {} 超过可用 USDT",
            placed_collateral(&placed)
        );
        // 后续评估也不会因为预算分配来回撤单
        l.e.handle(Event::Tick, t0 + Duration::seconds(1));
        assert!(l.cmds().is_empty());
    }

    /// P1-2：买单成交立刻从 USDT 余额里扣，不等下一次链上余额刷新
    #[test]
    fn buy_fill_deducts_usdt_immediately() {
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(CFG_LIVE, t0);
        l.e.handle(Event::Collateral { usdt: 1000.0 }, t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        let placed = l.accept_all(t0);
        let (cid, price, size) = placed
            .iter()
            .find_map(|c| match c {
                VenueCommand::Place {
                    client_id,
                    side: QuoteSide::Bid,
                    price,
                    size,
                    ..
                } => Some((*client_id, *price, *size)),
                _ => None,
            })
            .unwrap();
        l.exec(
            ExecReport::Fill {
                market: "m".into(),
                client_id: cid,
                fill_id: "f1".into(),
                price,
                shares: size,
                fee: 0.0,
                ts: t0,
            },
            t0,
        );
        let usdt = l.e.snapshot(t0).usdt_balance.unwrap();
        assert!((usdt - (1000.0 - price * size)).abs() < 1e-9, "{usdt}");
    }

    /// P1-3：允许卖出持仓时，USDT 用光也能挂卖单平仓
    #[test]
    fn inventory_can_be_sold_without_usdt() {
        let cfg = CFG_LIVE
            .replace("[engine]\n", "[engine]\nallow_sell_inventory = true\n")
            .replace(
                "settlement_verified = true\n",
                "settlement_verified = true\ninitial_position = { a = 50.0, b = 0.0, cost = 24.0 }\n",
            );
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(&cfg, t0);
        l.e.handle(Event::Collateral { usdt: 0.0 }, t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        let placed = l.accept_all(t0);
        assert!(
            placed.iter().any(|c| matches!(
                c,
                VenueCommand::Place { exec: Execution::SellA, size, .. } if *size > 0.0 && *size <= 50.0
            )),
            "{placed:?}"
        );
        assert!(
            !placed
                .iter()
                .any(|c| matches!(c, VenueCommand::Place { exec, .. } if exec.is_buy())),
            "没有 USDT 不能挂买单"
        );
    }

    /// 实盘撤单后的结算宽限：撤单前可能已撮合的部分，短时间内仍计入风险
    #[test]
    fn cancelled_live_orders_keep_their_risk_briefly() {
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(CFG_LIVE, t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        l.accept_all(t0);
        let before = l.m().committed();
        assert!(before > 0.0);
        // 赔率源失效 → 全撤；撤单完成后不再挂
        l.e.handle(
            Event::AnchorLost {
                market: "m".into(),
                source: "odds_api".into(),
                reason: "test".into(),
            },
            t0,
        );
        for c in l.cmds() {
            if let VenueCommand::Cancel { client_id, .. } = c {
                l.exec(
                    ExecReport::Cancelled {
                        market: "m".into(),
                        client_id,
                    },
                    t0,
                );
            }
        }
        assert!(l.m().orders.is_empty());
        assert!((l.m().committed() - before).abs() < 1e-9, "宽限期内仍计入");
        // 宽限期过后释放
        l.e.handle(Event::Tick, t0 + Duration::seconds(21));
        assert!(l.m().committed() < 1e-9, "{}", l.m().committed());
    }

    /// 已撮合、等结算的单：继续占额度、不能撤、同侧不再下单
    #[test]
    fn settling_orders_block_their_side() {
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(CFG_LIVE, t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        let placed = l.accept_all(t0);
        let bid = placed
            .iter()
            .find_map(|c| match c {
                VenueCommand::Place {
                    client_id,
                    side: QuoteSide::Bid,
                    ..
                } => Some(*client_id),
                _ => None,
            })
            .unwrap();
        l.exec(
            ExecReport::Settling {
                market: "m".into(),
                client_id: bid,
            },
            t0,
        );
        // 赔率大变：引擎想撤单重挂。结算中的单不能撤，也不在同侧补单
        let t1 = t0 + Duration::seconds(1);
        l.e.handle(odds(t1, 1.70, 2.30), t1);
        let cmds = l.cmds();
        assert!(
            !cmds
                .iter()
                .any(|c| matches!(c, VenueCommand::Cancel { client_id, .. } if *client_id == bid)),
            "{cmds:?}"
        );
        assert!(
            !cmds.iter().any(|c| matches!(
                c,
                VenueCommand::Place {
                    side: QuoteSide::Bid,
                    ..
                }
            )),
            "{cmds:?}"
        );
        assert!(l.m().orders.iter().any(|o| o.client_id == bid));
    }

    /// P1-5：撤单失败只有执行通道明确说“已不在”才关单；连续失败暂停这场
    #[test]
    fn cancel_rejected_needs_an_explicit_gone_flag() {
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(CFG_LIVE, t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        l.accept_all(t0);
        let cid = l.m().orders[0].client_id;
        for i in 0..3 {
            l.exec(
                ExecReport::CancelRejected {
                    market: "m".into(),
                    client_id: cid,
                    reason: "HTTP 404: 404 Not Found".into(),
                    gone: false,
                },
                t0 + Duration::seconds(i),
            );
            assert!(
                l.m().orders.iter().any(|o| o.client_id == cid),
                "网关的 404 文字不能让引擎以为订单没了"
            );
        }
        assert!(
            l.m().venue_unhealthy_until.is_some(),
            "连续撤单失败要暂停在这场下新单"
        );
        l.exec(
            ExecReport::CancelRejected {
                market: "m".into(),
                client_id: cid,
                reason: "执行通道没有这张单".into(),
                gone: true,
            },
            t0,
        );
        assert!(!l.m().orders.iter().any(|o| o.client_id == cid));
    }

    /// P1-9：交易所 201 之后又异步取消：退避逐次加长，不会被 Accepted 清零
    #[test]
    fn accepted_does_not_reset_the_reject_backoff() {
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(CFG_LIVE, t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        let mut t = t0;
        let mut waits = Vec::new();
        for _ in 0..4 {
            let placed = l.accept_all(t);
            let bid = placed.iter().find_map(|c| match c {
                VenueCommand::Place {
                    client_id,
                    side: QuoteSide::Bid,
                    ..
                } => Some(*client_id),
                _ => None,
            });
            let Some(bid) = bid else { break };
            l.exec(
                ExecReport::Rejected {
                    market: "m".into(),
                    client_id: bid,
                    reason: "venue_cancelled: 交易所接单后又取消".into(),
                },
                t + Duration::seconds(1),
            );
            let (until, _) = l.m().reject_backoff[&QuoteSide::Bid];
            waits.push((until - (t + Duration::seconds(1))).num_seconds());
            t = until + Duration::seconds(1);
            l.e.handle(Event::Tick, t);
        }
        assert!(
            waits.windows(2).all(|w| w[1] > w[0]),
            "退避应逐次加长：{waits:?}"
        );
    }

    /// P0-5：未来时间的报价丢弃；手动赔率的更正即使时间更早也生效
    #[test]
    fn future_dated_quotes_are_dropped_and_manual_corrections_apply() {
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        let future = BookQuote {
            source: crate::feeds::manual::SOURCE.into(),
            ..quote("pinnacle", 1.95, 1.95, t0 + Duration::hours(8))
        };
        h.send(
            Event::Odds {
                market: "m".into(),
                quotes: vec![future],
            },
            t0,
        );
        assert!(h.market().fair.is_none(), "未来 8 小时的报价不能当成新报价");
        let manual = |a: f64, b: f64, at| Event::Odds {
            market: "m".into(),
            quotes: vec![BookQuote {
                source: crate::feeds::manual::SOURCE.into(),
                ..quote("pinnacle", a, b, at)
            }],
        };
        h.send(manual(1.95, 1.95, t0), t0);
        let p1 = h.market().fair.as_ref().unwrap().p;
        // 人工更正：读数时间比上一版早（例如上次写错了），也以文件最新内容为准
        h.send(manual(1.60, 2.50, t0 - Duration::minutes(5)), t0);
        let p2 = h.market().fair.as_ref().unwrap().p;
        assert!(p2 > p1 + 0.05, "{p1} → {p2}");
    }

    fn meta(tier: Option<u8>, league: &str) -> Event {
        Event::PolyMeta {
            market: "m".into(),
            meta: PolyMeta {
                tier,
                league: Some(league.into()),
                ..Default::default()
            },
        }
    }

    #[test]
    fn tier_rules_exclude_low_tier_and_resize_by_tier() {
        let cfg = format!(
            "{CFG}\n[selection]\nmax_tier = 3\n[selection.tier_quoter.1]\nbase_size = 80\n"
        );
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(&cfg, t0);
        h.send(reference(t0, 0.49, 0.51, 1000.0), t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        // 默认 unknown_tier = allow：还不知道等级时照常报价（默认数量 50）
        assert!(h.quotes().0.is_some());
        assert!(
            h.market()
                .orders
                .iter()
                .all(|o| (o.size - 50.0).abs() < 1e-9)
        );

        // Polymarket 说是 5 级 → 不做：挂单全撤，看板显示“不做”和原因
        h.send(meta(Some(5), "United21"), t0);
        assert_eq!(h.quotes(), (None, None));
        assert_eq!(h.engine.open_order_count(), 0);
        assert_eq!(h.venue.open_orders(), 0);
        let snap = h.engine.snapshot(t0);
        let m = &snap.markets[0];
        assert_eq!((m.state, m.tier), ("excluded", Some(5)));
        assert!(m.reason.as_deref().unwrap().contains("United21"));
        assert_eq!(m.league.as_deref(), Some("United21"));
        // 之后的定时评估也不会再挂
        let t1 = t0 + Duration::seconds(2);
        h.send(Event::Tick, t1);
        assert_eq!(h.quotes(), (None, None));

        // 等级更新为 1 → 参与报价，并换成 1 级的数量
        h.send(meta(Some(1), "DreamLeague"), t1);
        h.send(Event::Tick, t1);
        assert!(h.quotes().0.is_some() && h.quotes().1.is_some());
        assert!(
            h.market()
                .orders
                .iter()
                .all(|o| (o.size - 80.0).abs() < 1e-9),
            "{:?}",
            h.market().orders
        );
        assert_eq!(h.engine.snapshot(t1).markets[0].state, "quoting");
    }

    #[test]
    fn unknown_tier_skip_waits_for_the_tier() {
        let cfg = format!("{CFG}\n[selection]\nunknown_tier = \"skip\"\n");
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(&cfg, t0);
        h.send(reference(t0, 0.49, 0.51, 1000.0), t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        assert_eq!(h.quotes(), (None, None), "拿不到等级时不做");
        assert_eq!(h.engine.snapshot(t0).markets[0].state, "excluded");
        // Polymarket 给了等级（默认 max_tier = 5 不限）→ 开始报价
        h.send(meta(Some(4), "CCT Europe"), t0);
        assert!(h.quotes().0.is_some());
        // Polymarket 返回里没有等级 → 又不做
        h.send(meta(None, "CCT Europe"), t0);
        assert_eq!(h.quotes(), (None, None));
    }

    #[test]
    fn dashboard_snapshot_reflects_quotes_fills_and_risk() {
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        let snap = h.engine.snapshot(t0);
        assert_eq!(snap.markets[0].state, "waiting");
        assert!(snap.fills.is_empty());

        h.send(reference(t0, 0.49, 0.51, 1000.0), t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        let snap = h.engine.snapshot(t0);
        let m = &snap.markets[0];
        assert_eq!(m.state, "quoting");
        assert_eq!(m.phase, "正常");
        assert_eq!(m.secs_to_start, 5 * 3600);
        // 两家锚（1.95/1.95 和 1.96/1.97）的加权平均，略高于 0.5
        assert!(
            m.fair.is_some_and(|p| (p - 0.5).abs() < 0.005),
            "{:?}",
            m.fair
        );
        assert!(approx(m.our_bid.map(|l| l.price), 0.48));
        assert!(approx(m.our_ask.map(|l| l.price), 0.52));
        assert_eq!(m.orders.len(), 2);
        assert!(
            m.orders
                .iter()
                .any(|o| o.side == "买 A" && o.status == "在簿")
        );
        assert!(
            m.books
                .iter()
                .any(|b| b.bookmaker == "pinnacle" && b.anchor)
        );
        assert!(approx(m.poly.as_ref().map(|p| p.mid), 0.5));
        assert!(m.committed > 0.0);
        assert!(snap.committed > 0.0 && snap.committed <= snap.max_total_loss);

        // 卖一穿过我们的买价 → 成交出现在最近成交里，持仓随之变化
        let t1 = t0 + Duration::seconds(5);
        h.send(reference(t1, 0.45, 0.47, 1000.0), t1);
        let snap = h.engine.snapshot(t1);
        assert_eq!(snap.fills.len(), 1);
        let f = &snap.fills[0];
        assert_eq!((f.market.as_str(), f.side, f.exec), ("m", "买 A", "买入 A"));
        assert!((f.shares - 50.0).abs() < 1e-9);
        let m = &snap.markets[0];
        assert!((m.position.net - 50.0).abs() < 1e-9);
        assert_eq!(m.position.fills, 1);
        assert!(m.position.worst_case_loss > 0.0);
        assert_eq!(m.state, "cancelled", "漂移过大 → 撤单");
        assert!(m.reason.is_some());
        // 能序列化（NaN 之类不会让 JSON 失败）
        let json = serde_json::to_string(&snap).unwrap();
        assert!(json.contains("\"fills\""));
    }

    #[test]
    fn full_lifecycle_fill_drift_reduce_cutoff() {
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        h.send(reference(t0, 0.49, 0.51, 1000.0), t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        let (bid, ask) = h.quotes();
        assert!(approx(bid, 0.48) && approx(ask, 0.52), "{bid:?} {ask:?}");
        h.refresh.take();

        // Poly 跳水，卖一 0.47 穿过我们的买价 0.48 → 买单成交；漂移 −4¢ → 全撤并请求刷新
        let t1 = t0 + Duration::seconds(5);
        h.send(reference(t1, 0.45, 0.47, 1000.0), t1);
        assert!(
            (h.market().position.net() - 50.0).abs() < 1e-9,
            "net {}",
            h.market().position.net()
        );
        assert_eq!(h.quotes(), (None, None));
        assert!(h.refresh.take().contains("m"), "应请求刷新赔率");

        // 新锚确认下跌；赔率先到、Poly 数据已过期 → 先按“无 Poly”加宽
        let t2 = t1 + Duration::seconds(70);
        h.send(odds(t2, 2.12, 1.81), t2);
        h.send(reference(t2, 0.45, 0.47, 1000.0), t2);
        let (bid2, ask2) = h.quotes();
        assert!(
            approx(bid2, 0.43) && approx(ask2, 0.48),
            "{bid2:?} {ask2:?} {:?}",
            h.market().last_decision
        );
        let ask_order = h
            .market()
            .orders
            .iter()
            .find(|o| o.side == QuoteSide::Ask)
            .unwrap();
        assert_eq!(
            ask_order.exec,
            Execution::BuyB,
            "默认卖单用买 B 实现，两侧不共用 token"
        );

        // 只减仓阶段：只挂卖单，数量不超过净仓，过期时间不晚于截止
        let t3 = start() - Duration::minutes(30);
        h.send(Event::Tick, t3);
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
        assert!(
            (h.market().position.net() - 50.0).abs() < 1e-9,
            "撤单撤不掉仓位"
        );
    }

    #[test]
    fn stale_unchanged_odds_do_not_reset_drift() {
        // P0-6：数据源停更但 HTTP 一直 200 —— 同样的赔率反复到达，不能把 Poly 漂移清零
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        h.send(reference(t0, 0.49, 0.51, 1000.0), t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        assert!(h.quotes().0.is_some());
        // 突发消息：Poly 涨到 0.54（漂移 +4¢）→ 撤单
        let t1 = t0 + Duration::seconds(30);
        h.send(reference(t1, 0.53, 0.55, 1000.0), t1);
        assert_eq!(h.quotes(), (None, None));
        // 赔率源 30 秒后又返回同样的赔率（last_update 也前进了）：仍然必须撤单
        let t2 = t1 + Duration::seconds(30);
        h.send(odds(t2, 1.95, 1.95), t2);
        h.send(reference(t2, 0.53, 0.55, 1000.0), t2);
        assert_eq!(h.quotes(), (None, None), "{:?}", h.market().last_decision);
        // 赔率真正跟上（变成 0.54 左右）→ 恢复报价
        let t3 = t2 + Duration::seconds(30);
        h.send(odds(t3, 1.80, 2.13), t3);
        h.send(reference(t3, 0.53, 0.55, 1000.0), t3);
        h.send(Event::Tick, t3 + Duration::seconds(61));
        assert!(h.quotes().0.is_some(), "{:?}", h.market().last_decision);
    }

    #[test]
    fn anchor_lost_cancels() {
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        assert!(h.quotes().0.is_some());
        h.send(
            Event::AnchorLost {
                market: "m".into(),
                source: "odds_api".into(),
                reason: "比赛从赔率源消失".into(),
            },
            t0,
        );
        assert_eq!(h.quotes(), (None, None));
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
    fn earliest_start_time_wins_and_cancels_late_expiry() {
        let t0 = start() - Duration::hours(3);
        let mut h = Harness::new(CFG, t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        assert!(h.quotes().0.is_some());
        let exp = h.market().orders[0].expires_at;
        // 开赛提前到 25 分钟后（新截止 = 5 分钟后，早于旧单的签名过期时间）
        let new_start = t0 + Duration::minutes(25);
        assert!(exp > new_start - Duration::minutes(20));
        h.send(
            Event::StartTime {
                market: "m".into(),
                source: "odds_api".into(),
                start: new_start,
            },
            t0,
        );
        assert_eq!(h.market().phase(t0), Phase::ReduceOnly);
        assert_eq!(h.quotes(), (None, None));
        assert_eq!(h.venue.open_orders(), 0, "过期时间晚于新截止的旧单必须撤掉");
    }

    #[test]
    fn earlier_start_cancels_even_when_price_unchanged() {
        // 只减仓阶段持有净仓：价格数量都不变，但签名过期时间晚于新截止 → 撤掉重挂
        let t0 = start() - Duration::minutes(40);
        let mut h = Harness::new(CFG, t0);
        h.engine
            .markets
            .get_mut("m")
            .unwrap()
            .position
            .apply(Execution::BuyA, 0.5, 20.0, 0.0);
        h.send(odds(t0, 1.95, 1.95), t0);
        let old = h
            .market()
            .orders
            .iter()
            .find(|o| o.side == QuoteSide::Ask)
            .cloned()
            .unwrap();
        assert!(old.expires_at <= start() - Duration::minutes(20));
        h.send(
            Event::StartTime {
                market: "m".into(),
                source: "polymarket".into(),
                start: start() - Duration::minutes(15),
            },
            t0,
        );
        let new_cutoff = start() - Duration::minutes(35);
        assert!(
            h.market()
                .orders
                .iter()
                .all(|o| o.client_id != old.client_id),
            "旧单必须撤"
        );
        assert!(h.market().orders.iter().all(|o| o.expires_at <= new_cutoff));
    }

    #[test]
    fn venue_book_excludes_own_and_ghost_orders() {
        let t0 = start() - Duration::hours(5);
        let cfg =
            format!("{CFG}\n").replace("[engine]\n", "[engine]\nrequire_venue_book = false\n");
        let mut h = Harness::new(&cfg, t0);
        h.engine.own_orders_on_book = true; // 模拟实盘：自己的单在自家盘口里
        h.send(odds(t0, 1.95, 1.95), t0);
        let (bid, ask) = h.quotes();
        assert!(approx(bid, 0.48) && approx(ask, 0.53), "{bid:?} {ask:?}");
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
        let (b2, a2) = h.quotes();
        assert!(approx(b2, 0.31) && approx(a2, 0.69), "{b2:?} {a2:?}");
        h.send(Event::Tick, t0 + Duration::seconds(1));
        assert_eq!(h.quotes(), (b2, a2), "不能来回撤挂");
    }

    #[test]
    fn live_mode_requires_fresh_venue_book() {
        let t0 = start() - Duration::hours(5);
        let cfg = CFG.replace("[engine]\n", "[engine]\nrequire_venue_book = true\n");
        let mut h = Harness::new(&cfg, t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        assert_eq!(h.quotes(), (None, None), "没有自家盘口不挂单");
        let mut book = L2Book::new();
        book.replace([(0.40, 10.0)], [(0.60, 10.0)], t0);
        h.send(
            Event::VenueBook {
                market: "m".into(),
                book,
            },
            t0,
        );
        assert!(h.quotes().0.is_some());
        // 盘口 11 秒没更新：撤单
        h.send(Event::Tick, t0 + Duration::seconds(11));
        assert_eq!(h.quotes(), (None, None));
    }

    #[test]
    fn ten_markets_cannot_breach_global_limit() {
        // P0-5：10 场各已买入 98 股 @0.50（单场最坏 49，合计 490 < 500），同时挂单再全部成交也不能超过 500
        let mut cfg = String::from(
            "[engine]\norder_ttl = \"10m\"\n\n[risk]\nmax_event_loss = 150\nmax_total_loss = 500\n",
        );
        for i in 0..10 {
            cfg.push_str(&format!(
                "\n[[markets]]\nid = \"m{i}\"\nsport = \"cs2\"\nschedule = \"esports\"\nstart_time = \"2030-01-01T12:00:00Z\"\noutcome_a = \"A\"\noutcome_b = \"B\"\nsettlement_verified = true\n"
            ));
        }
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(&cfg, t0);
        for m in h.engine.markets.values_mut() {
            m.position.apply(Execution::BuyA, 0.50, 98.0, 0.0);
        }
        for i in 0..10 {
            h.engine
                .handle(odds_for(&format!("m{i}"), t0, 1.95, 1.95), t0);
        }
        h.pump(vec![], t0);
        let committed = h.engine.total_committed();
        assert!(
            committed <= 500.0 + 1e-6,
            "含挂单的最坏亏损 {committed:.2} 超过全局上限 500"
        );
        // 所有挂单真的全部成交
        let mut fills = Vec::new();
        for m in h.engine.markets.values() {
            for o in &m.orders {
                fills.push(ExecReport::Fill {
                    market: m.id.clone(),
                    client_id: o.client_id,
                    fill_id: format!("f{}", o.client_id),
                    price: o.price,
                    shares: o.remaining(),
                    fee: 0.0,
                    ts: t0,
                });
            }
        }
        for f in fills {
            h.engine.handle(Event::Exec(f), t0);
        }
        let realized: f64 = h
            .engine
            .markets
            .values()
            .map(|m| m.position.worst_case_loss())
            .sum();
        assert!(realized <= 500.0 + 1e-6, "全部成交后最坏亏损 {realized:.2}");
    }

    #[test]
    fn reduce_only_replaces_oversized_old_order() {
        // P0-5：谨慎阶段 net +20 挂了卖单 25（> 净仓），进入只减仓后必须撤掉换成 ≤ 20
        let t0 = start() - Duration::minutes(46);
        let mut h = Harness::new(CFG, t0);
        h.engine
            .markets
            .get_mut("m")
            .unwrap()
            .position
            .apply(Execution::BuyA, 0.5, 20.0, 0.0);
        h.send(odds(t0, 1.95, 1.95), t0);
        let ask = h
            .market()
            .orders
            .iter()
            .find(|o| o.side == QuoteSide::Ask)
            .cloned()
            .unwrap();
        assert_eq!(ask.size, 25.0, "谨慎阶段 50 × 0.5");
        let t1 = start() - Duration::minutes(44);
        h.send(odds(t1, 1.95, 1.95), t1);
        h.send(Event::Tick, t1);
        let asks: Vec<&OwnOrder> = h
            .market()
            .orders
            .iter()
            .filter(|o| o.side == QuoteSide::Ask)
            .collect();
        assert!(
            asks.iter().all(|o| o.remaining() <= 20.0 + 1e-9),
            "{asks:?}"
        );
        assert!(asks.iter().all(|o| o.client_id != ask.client_id));
    }

    #[test]
    fn global_over_limit_reduce_never_reverses() {
        let mut cfg = String::from("[risk]\nmax_event_loss = 100\nmax_total_loss = 100\n");
        for id in ["big", "m"] {
            cfg.push_str(&format!(
                "\n[[markets]]\nid = \"{id}\"\nsport = \"cs2\"\nschedule = \"esports\"\nstart_time = \"2030-01-01T12:00:00Z\"\noutcome_a = \"A\"\noutcome_b = \"B\"\nsettlement_verified = true\n"
            ));
        }
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(&cfg, t0);
        h.engine
            .markets
            .get_mut("big")
            .unwrap()
            .position
            .apply(Execution::BuyA, 0.5, 200.0, 0.0);
        h.engine
            .markets
            .get_mut("m")
            .unwrap()
            .position
            .apply(Execution::BuyA, 0.5, 10.0, 0.0);
        h.engine.handle(odds_for("m", t0, 1.95, 1.95), t0);
        h.pump(vec![], t0);
        let m = h.market();
        assert!(
            m.orders.iter().all(|o| o.side == QuoteSide::Ask),
            "超限时不能加仓"
        );
        assert!(
            m.orders.iter().all(|o| o.size <= 10.0 + 1e-9),
            "减仓不超过净仓 10，不能反手"
        );
    }

    #[test]
    fn fills_are_deduplicated() {
        let t0 = start() - Duration::hours(5);
        let cfg = AppConfig::parse(CFG).unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut e = Engine::new(&cfg, tx, None, t0).unwrap();
        e.handle(odds(t0, 1.95, 1.95), t0);
        let id = std::iter::from_fn(|| rx.try_recv().ok())
            .find_map(|c| match c {
                VenueCommand::Place {
                    client_id,
                    side: QuoteSide::Bid,
                    ..
                } => Some(client_id),
                _ => None,
            })
            .unwrap();
        let fill = ExecReport::Fill {
            market: "m".into(),
            client_id: id,
            fill_id: "same".into(),
            price: 0.48,
            shares: 10.0,
            fee: 0.0,
            ts: t0,
        };
        e.handle(Event::Exec(fill.clone()), t0);
        e.handle(Event::Exec(fill), t0);
        assert!((e.markets["m"].position.net() - 10.0).abs() < 1e-9);
    }

    #[test]
    fn rejections_back_off_and_fatal_halts() {
        let t0 = start() - Duration::hours(5);
        let cfg = AppConfig::parse(CFG).unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut e = Engine::new(&cfg, tx, None, t0).unwrap();
        e.handle(odds(t0, 1.95, 1.95), t0);
        let places: Vec<u64> = std::iter::from_fn(|| rx.try_recv().ok())
            .filter_map(|c| match c {
                VenueCommand::Place {
                    client_id,
                    side: QuoteSide::Bid,
                    ..
                } => Some(client_id),
                _ => None,
            })
            .collect();
        e.handle(
            Event::Exec(ExecReport::Rejected {
                market: "m".into(),
                client_id: places[0],
                reason: "create_order_expiry_too_soon: ...".into(),
            }),
            t0,
        );
        // 立即重新评估：被拒的一侧在退避期内不再下单
        e.handle(Event::Tick, t0);
        let again: Vec<VenueCommand> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        assert!(!again.iter().any(|c| matches!(
            c,
            VenueCommand::Place {
                side: QuoteSide::Bid,
                ..
            }
        )));
        e.handle(Event::Tick, t0 + Duration::seconds(2));
        let later: Vec<VenueCommand> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        let new_bid = later
            .iter()
            .find_map(|c| match c {
                VenueCommand::Place {
                    client_id,
                    side: QuoteSide::Bid,
                    ..
                } => Some(*client_id),
                _ => None,
            })
            .expect("退避结束后重新下单");
        // 费率太低是配置问题：熔断
        e.handle(
            Event::Exec(ExecReport::Rejected {
                market: "m".into(),
                client_id: new_bid,
                reason: "create_order_fee_rate_too_low: signed 0 < 200".into(),
            }),
            t0 + Duration::seconds(2),
        );
        assert!(matches!(
            e.markets["m"].last_decision,
            Some(Decision::CancelAll { halt: true, .. })
        ));
        assert_eq!(
            classify_reject("create_order_market_not_trading"),
            RejectClass::Pause
        );
    }

    #[test]
    fn unknown_place_blocks_side_and_counts_risk() {
        let t0 = start() - Duration::hours(5);
        let cfg = AppConfig::parse(CFG).unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut e = Engine::new(&cfg, tx, None, t0).unwrap();
        e.handle(odds(t0, 1.95, 1.95), t0);
        let bid_id = std::iter::from_fn(|| rx.try_recv().ok())
            .find_map(|c| match c {
                VenueCommand::Place {
                    client_id,
                    side: QuoteSide::Bid,
                    ..
                } => Some(client_id),
                _ => None,
            })
            .unwrap();
        e.handle(
            Event::Exec(ExecReport::PlaceUnknown {
                market: "m".into(),
                client_id: bid_id,
                reason: "timeout".into(),
            }),
            t0,
        );
        e.handle(Event::Tick, t0 + Duration::seconds(1));
        let cmds: Vec<VenueCommand> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        assert!(
            !cmds.iter().any(|c| matches!(
                c,
                VenueCommand::Place {
                    side: QuoteSide::Bid,
                    ..
                }
            )),
            "{cmds:?}"
        );
        assert!(e.markets["m"].committed() > 0.0, "状态未知的单计入风控");
    }

    #[test]
    fn shutdown_never_replaces_orders() {
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        assert_eq!(h.engine.open_order_count(), 2);
        h.engine.cancel_everything(t0);
        h.send(Event::Tick, t0);
        assert_eq!(h.engine.open_order_count(), 0);
        assert_eq!(h.venue.open_orders(), 0);
        h.send(odds(t0, 1.95, 1.95), t0);
        assert_eq!(h.venue.open_orders(), 0);
    }

    #[test]
    fn rejected_cancel_of_expired_order_is_not_retried_forever() {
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
        // 到期后撤单失败：宽限期内保留并退避重试，宽限期后视为已失效
        let t1 = t0 + Duration::minutes(10) + Duration::seconds(1);
        e.handle(Event::Tick, t1);
        for id in &ids {
            e.handle(
                Event::Exec(ExecReport::CancelRejected {
                    market: "m".into(),
                    client_id: *id,
                    reason: "internal_server_error".into(),
                    gone: false,
                }),
                t1,
            );
        }
        assert!(
            e.markets["m"]
                .orders
                .iter()
                .any(|o| ids.contains(&o.client_id)),
            "宽限期内不能提前当作已撤"
        );
        let t2 = t1 + Duration::seconds(61);
        for id in &ids {
            e.handle(
                Event::Exec(ExecReport::CancelRejected {
                    market: "m".into(),
                    client_id: *id,
                    reason: "internal_server_error".into(),
                    gone: false,
                }),
                t2,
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
    fn ack_timeout_pauses_market() {
        let t0 = start() - Duration::hours(5);
        let cfg = AppConfig::parse(CFG).unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut e = Engine::new(&cfg, tx, None, t0).unwrap();
        e.handle(odds(t0, 1.95, 1.95), t0);
        let placed: Vec<VenueCommand> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        assert_eq!(placed.len(), 2);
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

    #[test]
    fn venue_not_tradable_cancels() {
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        assert!(h.quotes().0.is_some());
        h.send(
            Event::VenueStatus {
                market: "m".into(),
                tradable: false,
                reason: "status=PAUSED".into(),
            },
            t0,
        );
        assert_eq!(h.quotes(), (None, None));
    }
}
