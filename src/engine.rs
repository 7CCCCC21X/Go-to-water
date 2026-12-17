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
    BookView, ControlAction, EngineView, FillView, LevelView, MarketView, OrderView, PositionView,
    RefView, ScheduleView, VenueView, clean_text, exec_label, finite, side_label, status_label,
};
use crate::feeds::RefreshSignal;
use crate::monitor::SourceMonitor;
use crate::oms::{Action, OrderStatus, OwnOrder, ReconcileConfig, reconcile};
use crate::pricing::book::{L2Book, RefSignal, RefSource, SeriesBuffer, TimeMedian};
use crate::pricing::consensus::{BookQuote, ConsensusConfig, FairValue, consensus};
use crate::risk::{Execution, Position, RiskConfig, RiskView, committed_worst_case};
use crate::selection::{PolyMeta, exclusion};
use crate::state::{SavedMarket, SavedState, StateStore};
use crate::strategy::quoter::{Decision, QuoteInputs, QuoteLevel, Quoter, QuoterConfig, RefInput};
use crate::strategy::schedule::{
    Phase, ScheduleConfig, active_blackout, max_allowed_expiry, order_expiry,
};
use crate::strategy::toxicity::{Toxicity, ToxicityConfig};
use crate::types::{MarketId, QuoteSide, Top};
use crate::venue::{ExecReport, VenueCommand};
use anyhow::{Context, Result};
use chrono::{DateTime, Duration, Utc};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use tokio::sync::mpsc::UnboundedSender;
use tracing::{debug, error, info, warn};

#[derive(Debug, Clone)]
pub enum Event {
    /// 某个来源对这场比赛的**完整**报价快照（已按 [A, B, (平)] 排好）。按公司合并进已有报价，
    /// 同一来源里快照中没有的公司（停盘、下架）会被移除；空快照 = 这个来源暂时没有任何报价。
    Odds {
        market: MarketId,
        source: String,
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
    /// 参考盘口（Polymarket / Kalshi，A 计价）更新。
    Reference {
        market: MarketId,
        source: RefSource,
        signal: Option<RefSignal>,
        top: Top,
    },
    /// 参考连接仍然活着（收到心跳）：盘口静止不代表数据过期。
    ReferenceAlive {
        market: MarketId,
        source: RefSource,
    },
    /// Polymarket 上这场比赛的等级信息（启动时和定期复查时发）。决定按等级挑选和报价参数。
    PolyMeta {
        market: MarketId,
        meta: PolyMeta,
    },
    /// 参考市场可用性（例如 Gamma / Kalshi 显示已关闭 / 不再交易）。
    ReferenceStatus {
        market: MarketId,
        source: RefSource,
        usable: bool,
        reason: String,
    },
    ReferenceDown {
        market: MarketId,
        source: RefSource,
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
    /// 执行通道整体是否健康：看不到自己的挂单和成交（拉取挂单一直失败）、后台任务异常退出时
    /// 不能继续报价（成交了也不知道）。恢复后再报。
    VenueHealth {
        healthy: bool,
        reason: String,
    },
    /// 钱包里的 USDT 余额（实盘）。
    Collateral {
        usdt: f64,
    },
    /// 启动时从链上恢复的持仓（实盘每个市场都发，包括空仓）。`cost_*` 是当前持仓的成本。
    PositionSync {
        market: MarketId,
        a: f64,
        b: f64,
        cost_a: f64,
        cost_b: f64,
    },
    /// 外部要求熔断。market = None 表示全部。`unknown_exposure`：持仓对不上 / 拿不到成本，
    /// 真实敞口未知，这个市场按单场亏损上限占用全局额度，直到人工解除。
    Halt {
        market: Option<MarketId>,
        reason: String,
        unknown_exposure: bool,
    },
    Exec(ExecReport),
    Tick,
}

#[derive(Debug, Clone)]
struct ClosedOrder {
    client_id: u64,
    side: QuoteSide,
    exec: Execution,
    at: DateTime<Utc>,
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
    /// 配置里的时间安排（看板上改过之后，点“恢复”回到它）
    config_schedule: ScheduleConfig,
    /// 时间安排是看板上改的（覆盖配置，写进状态文件）
    schedule_overridden: bool,
    /// 这场的赔率共识参数（全局 [consensus] 叠加按项目、按市场的覆盖）
    consensus: ConsensusConfig,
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
    /// 上一次请求提前刷新赔率：(锚序号, 当时参考市场的最大移动, 时间)。去重用：同一个锚下，
    /// 参考市场要再多走 `refresh_drift` 才再请求；撤单等赔率的状态下每 5 分钟最多再请求一次
    refresh_req: Option<(u64, f64, DateTime<Utc>)>,
    /// 参考市场（Polymarket、Kalshi）各自的状态。
    pub refs: BTreeMap<RefSource, RefState>,
    /// 这场比赛会接 Kalshi：全局开关开着、而且这场填了有效的 ticker / event（看板显示用）
    kalshi_on: bool,
    pub venue_book: Option<L2Book>,
    venue_book_at: Option<DateTime<Utc>>,
    venue_tradable: bool,
    venue_status_reason: String,
    pub start_sources: BTreeMap<String, DateTime<Utc>>,
    pub last_fused_fair: Option<f64>,
    /// 估值用的公允价（锚 + 参考市场的确认漂移）：成交时记下、markout 结算时对比，见 evaluate。
    pub mark_fair: Option<f64>,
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
    /// 真实敞口未知（持仓对不上、无法归因的成交、拿不到成本）：committed 至少按这个数算，
    /// 免得其他市场把全局额度用满。0 = 没有。人工解除熔断或链上持仓重新同步后清零。
    unknown_floor: f64,
    /// 重启前保存的持仓（实盘等链上持仓同步时对账用）。
    restored_position: Option<Position>,
}

/// 一个参考市场在一场比赛上的状态。
#[derive(Debug, Clone)]
pub struct RefState {
    /// 最新一帧
    pub signal: Option<RefSignal>,
    /// 确认价的历史（锚定时刻的参考价从这里查）
    pub series: SeriesBuffer,
    /// 最近一段时间合格的参考价，算时间加权中位数（确认价）
    confirm: TimeMedian,
    alive_at: Option<DateTime<Utc>>,
    usable: bool,
}

impl RefState {
    fn new(window: Duration) -> Self {
        Self {
            signal: None,
            series: SeriesBuffer::new(Duration::hours(12)),
            confirm: TimeMedian::new(window),
            alive_at: None,
            usable: true,
        }
    }

    /// 最后一次确认连接活着（数据或心跳）的时间。
    fn alive(&self) -> Option<DateTime<Utc>> {
        self.alive_at
            .into_iter()
            .chain(self.signal.map(|s| s.ts))
            .max()
    }

    /// 收到一帧盘口。`good`：这一帧能不能用来定价（参考市场可用、深度够、价差不太宽）。
    /// 用我们自己收到它的时间计时：确认价只认我们亲眼看到的时长，不认对方给的时间戳。
    fn on_frame(&mut self, signal: Option<RefSignal>, good: bool, now: DateTime<Utc>) {
        self.signal = signal;
        self.alive_at = Some(now);
        match signal {
            Some(s) if good => self.confirm.push(now, s.micro),
            // 不合格的一帧（空簿、太薄、太宽、市场不可用）：从现在起不算“观察到”
            _ => self.confirm.gap(now),
        }
    }

    /// 每次评估前调用：数据断了（超过 `max_age` 没有数据也没有心跳）就从最后一次活着的时间起
    /// 中断观察；恢复了就接着观察；然后把此刻的确认价记进历史。
    /// 确认价是随时间变化的（一个新价格要持续半个窗口才被确认），所以必须按时间采样，
    /// 不能只在收到新盘口的那一刻记——否则价格变动后盘口长时间不动，历史里就一直是旧价。
    fn maintain(&mut self, good: bool, now: DateTime<Utc>, max_age: Duration) {
        let alive = self.alive();
        let fresh = alive.is_some_and(|t| now - t <= max_age);
        if !fresh {
            if self.confirm.is_observing() {
                match alive {
                    Some(t) => self.confirm.gap(t),
                    None => self.confirm.clear(),
                }
            }
        } else if good
            && !self.confirm.is_observing()
            && let Some(s) = self.signal
        {
            self.confirm.push(now, s.micro);
        } else if !good && self.confirm.is_observing() {
            // 连接还活着（有心跳），但现在的盘口已经不合格了：例如比赛等级信息到了、深度要求
            // 变严了，而盘口一直没变、没有新的一帧。从现在起不算观察到，确认价不能继续沿用
            self.confirm.gap(now);
        }
        // 没有确认价的时段在历史里记成中断：锚定时刻落在里面时，基准用恢复后的第一个确认价，
        // 不能沿用中断前的旧价（参考市场断线期间跟着赔率一起动了的话，恢复后会被算成一大笔
        // “漂移 / 偏差”，白白撤单甚至熔断）
        match self.confirm.value(now) {
            Some(v) => self.series.push(now, v),
            // 从观察真正中断的时刻起算（断线是事后才发现的）
            None => self
                .series
                .gap(self.confirm.unobserved_since().unwrap_or(now)),
        }
    }

    pub fn usable(&self) -> bool {
        self.usable
    }
}

/// 影子单保留时间。
const GHOST_TTL_SECS: i64 = 5;
/// 撤单被拒后，过期多久仍未确认就视为已失效。
const EXPIRED_CANCEL_GRACE_SECS: i64 = 60;
/// 报价时间最多可以比现在晚这么多（各数据源的时钟误差）。
const FUTURE_QUOTE_TOLERANCE_SECS: i64 = 60;
/// 订单在簿上活过这么久才清掉这一侧的拒单退避（交易所 201 之后仍可能异步取消）。
const BACKOFF_CLEAR_SECS: i64 = 20;
/// 撤掉 / 成交完的订单记多久（迟到的成交要靠它归因）。按时间淘汰，数量上限只防内存失控。
const RECENTLY_CLOSED_SECS: i64 = 600;
const RECENTLY_CLOSED_MAX: usize = 20_000;
/// 状态文件最多每隔这么久检查一次是否需要写（成交、熔断等会立刻写）。
const PERSIST_EVERY_SECS: i64 = 5;
/// 解除熔断请求文件的检查间隔。
const UNHALT_CHECK_SECS: i64 = 2;
/// 没有新赔率时，每隔这么久重算一次公允价（让过期报价按时退出、新鲜度权重衰减）。
const FAIR_REFRESH_SECS: i64 = 10;
/// 链上持仓与重启前记录的容差（股）。
const POSITION_MATCH_TOL: f64 = 1e-3;
/// 买入成交后这么久内，链上 USDT 读数只能让余额变少（节点可能还没同步到这笔成交）。
const USDT_FILL_GRACE_SECS: i64 = 60;
/// 撤单等赔率刷新时（锚过期、参考市场大幅移动），同一个锚下多久再请求一次刷新。
const REFRESH_REPEAT_SECS: i64 = 300;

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
    /// 真实敞口未知时至少按单场亏损上限算（见 `unknown_floor`）。
    pub fn committed(&self) -> f64 {
        self.computed_committed().max(self.unknown_floor)
    }

    fn computed_committed(&self) -> f64 {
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

    /// 未终结买单（不含撤单后暂留的）占用的 USDT。
    fn active_buy_collateral(&self) -> f64 {
        self.orders
            .iter()
            .map(|o| o.exec.collateral_per_share(o.price) * o.remaining())
            .sum::<f64>()
            + 0.0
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

    /// 可以卖出（不占 USDT）的持仓：每个 token 的总持仓，减去刚撤掉、仍可能成交的卖单（影子单）
    /// 的股数——那些股可能已经卖出去了，再挂一张卖同一批股的单，两张都成交就是卖了两次。
    ///
    /// 不扣自己在簿上的卖单：每侧最多一张单，卖 A 只会出现在卖侧、卖 B 只会出现在买侧，簿上
    /// 那张卖单就是这一侧的目标本身（要么原样保留、要么撤掉重挂）。扣掉它的话目标数量会缩成
    /// “剩下的持仓”，刚挂上的卖单随即被判成超额撤掉，撤完又挂，循环不停。
    fn sellable(&self, now: DateTime<Utc>) -> (f64, f64) {
        let pending = |e: Execution| -> f64 {
            self.shadows
                .iter()
                .filter(|s| s.until > now && s.exec == e)
                .map(|s| s.remaining)
                .sum::<f64>()
                + 0.0
        };
        (
            (self.position.a - pending(Execution::SellA)).max(0.0),
            (self.position.b - pending(Execution::SellB)).max(0.0),
        )
    }

    /// 撤单后仍可能成交的量（影子单），按侧汇总：(买侧股数, 买侧成本, 卖侧股数, 卖侧成本)。
    /// 成本 = 成交后“另一种结果”多亏的钱，和 [`committed_worst_case`] 的口径一致。
    fn pending(&self, now: DateTime<Utc>) -> (f64, f64, f64, f64) {
        let mut p = (0.0, 0.0, 0.0, 0.0);
        for s in self.shadows.iter().filter(|s| s.until > now) {
            match s.side {
                QuoteSide::Bid => {
                    p.0 += s.remaining;
                    p.1 += s.price * s.remaining;
                }
                QuoteSide::Ask => {
                    p.2 += s.remaining;
                    p.3 += (1.0 - s.price) * s.remaining;
                }
            }
        }
        p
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
        self.remove_order(client_id, now, shadow, true)
    }

    /// `remember = false`：被拒的单从没进簿、不会有成交，不占“最近关闭”的位置。
    fn remove_order(
        &mut self,
        client_id: u64,
        now: DateTime<Utc>,
        shadow: Duration,
        remember: bool,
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
        if remember {
            self.recently_closed.push_back(ClosedOrder {
                client_id: o.client_id,
                side: o.side,
                exec: o.exec,
                at: now,
            });
        }
        let keep = Duration::seconds(RECENTLY_CLOSED_SECS);
        while self
            .recently_closed
            .front()
            .is_some_and(|c| now - c.at > keep)
            || self.recently_closed.len() > RECENTLY_CLOSED_MAX
        {
            self.recently_closed.pop_front();
        }
        // 影子单只记还没成交的部分：已经成交的量不会再出现在盘口上，按原始数量扣会把
        // 同价位别人真实的挂单也扣掉
        if matches!(o.status, OrderStatus::Live | OrderStatus::PendingCancel)
            && o.remaining() > 1e-9
        {
            self.ghosts.push_back((o.side, o.price, o.remaining(), now));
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
    tox_cfg: ToxicityConfig,
    risk_cfg: RiskConfig,
    reconcile_cfg: ReconcileConfig,
    venue_tx: UnboundedSender<VenueCommand>,
    /// 赔率源的“请尽快刷新”信号（每个轮询赔率的来源一个）
    refresh: Vec<RefreshSignal>,
    next_client_id: u64,
    /// 退出中：之后的每次评估都只撤不挂（否则撤单回执触发的重新评估会再挂新单）。
    shutting_down: bool,
    /// 实盘：自家盘口里包含自己的挂单（需要扣掉）。模拟盘的订单不在真实盘口里。
    own_orders_on_book: bool,
    /// 执行通道异常（见 [`Event::VenueHealth`]）：有值时所有市场只撤不挂
    venue_degraded: Option<String>,
    usdt_balance: Option<f64>,
    /// 配置里停用（enabled = false）的市场。
    disabled: HashSet<MarketId>,
    /// 停用了、但状态文件里还有持仓（或未核对的敞口）的市场 → 最坏亏损。这些仓位在比赛结算前
    /// 风险仍在，照样占用全局额度；以前完全不算，其他市场可以把全局额度用满
    inactive_reserve: BTreeMap<MarketId, f64>,
    /// 数据源监控（只读，不影响报价）
    monitor: SourceMonitor,
    last_monitor_report: Option<DateTime<Utc>>,
    /// 最近一次买入成交（成交时已从 `usdt_balance` 里扣过）的时间，见 [`USDT_FILL_GRACE_SECS`]
    last_buy_fill_at: Option<DateTime<Utc>>,
    /// 最近成交（新的在前），给看板用。
    recent_fills: VecDeque<FillView>,
    selection: SelectionConfig,
    /// 全局 [quoter]：等级变化时重新叠加等级覆盖和市场覆盖。
    base_quoter: QuoterConfig,
    /// 状态落盘（没配 state_file 时为 None）。
    store: Option<StateStore>,
    /// 上次落盘的内容（含不在当前配置里的市场，原样保留）。
    saved: SavedState,
    last_persist: Option<DateTime<Utc>>,
    last_unhalt_check: Option<DateTime<Utc>>,
    last_fair_refresh: Option<DateTime<Utc>>,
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
    let reason = reason.to_ascii_lowercase();
    // 本地组单 / 签名失败（配置或程序问题，重试没用）、HTTP 403（IP 被封、没有权限）也是致命的
    let fatal_extra = ["build_order_failed", "http_403", "403 forbidden"];
    if FATAL
        .iter()
        .chain(fatal_extra.iter())
        .any(|c| reason.contains(c))
    {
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
    /// 实际在交易所的操作（买 A / 卖 A / 买 B / 卖 B）
    pub exec: Execution,
    pub price: f64,
    pub remaining: f64,
    pub status: OrderStatus,
    pub expires_at: DateTime<Utc>,
}

/// 全局占用汇总（各市场的最坏亏损、买单占用的 USDT 及其合计）。
struct Totals {
    committed: HashMap<MarketId, f64>,
    buy: HashMap<MarketId, f64>,
    total_committed: f64,
    total_buy: f64,
}

impl Totals {
    /// `reserved`：不在报价的市场（停用了但还有持仓）占住的最坏亏损，见 `Engine::inactive_reserve`。
    fn of(markets: &BTreeMap<MarketId, MarketState>, reserved: f64) -> Self {
        let mut t = Totals {
            committed: HashMap::with_capacity(markets.len()),
            buy: HashMap::with_capacity(markets.len()),
            total_committed: reserved,
            total_buy: 0.0,
        };
        for m in markets.values() {
            t.update(m);
        }
        t
    }

    fn update(&mut self, m: &MarketState) {
        let c = m.committed();
        let b = m.buy_collateral();
        self.total_committed += c - self.committed.insert(m.id.clone(), c).unwrap_or(0.0);
        self.total_buy += b - self.buy.insert(m.id.clone(), b).unwrap_or(0.0);
    }
}

/// 锚定时刻的参考价要等这么久才能从确认价里读出来（见 [`anchor_baseline`]）：确认价是过去
/// 一个窗口的时间中位数，新价格要持续半个窗口才被确认；再多等四分之一个窗口，赔率和参考市场
/// 前后差几秒变动的也算同时。
fn baseline_delay(window: Duration) -> Duration {
    window * 3 / 4
}

/// 锚定时刻 `anchor_t` 的参考价（漂移基准），按确认价的滞后对齐（见 [`baseline_delay`]）。
/// 以前直接取锚定时刻的确认价：赔率和参考市场同时变动时，读到的还是变动前的旧价，被当成
/// 一大笔漂移（撤单）甚至偏差（熔断），对称模式下还会把这次变动算两遍。
/// 那个时刻还没到（锚刚变）时返回 None。
fn anchor_baseline(
    series: &SeriesBuffer,
    anchor_t: DateTime<Utc>,
    now: DateTime<Utc>,
    window: Duration,
    max_stale: Duration,
) -> Option<f64> {
    let t = anchor_t + baseline_delay(window);
    if t > now {
        return None;
    }
    series.reference_at(t, max_stale)
}

/// 重启后的持仓对账：链上持仓（`a`、`b`）与重启前的记录一致 → 沿用记录（现金流里含
/// 已实现盈亏和手续费）。没有记录 → 按链上成本重建（已实现盈亏未知，记 0）。
///
/// 不一致（停机期间遗留挂单成交、手动交易、合并 / 赎回）→ 以链上为准、成本用交易所的平均价，
/// 已实现盈亏沿用记录，并返回一个熔断原因：停机期间发生了什么程序不知道，交给人核对。
/// 以前持仓减少时按 0 价卖出记亏：正常的盈利平仓、合并也会被记成大笔亏损，超过单场上限后
/// 这个市场再也挂不了单（解除熔断也没用）；持仓增加时又什么都不记，期间卖亏的钱就“洗白”了。
pub fn reconcile_position(
    market: &str,
    restored: Option<Position>,
    a: f64,
    b: f64,
    cost_a: f64,
    cost_b: f64,
) -> (Position, Option<String>) {
    let close =
        |x: f64, y: f64| (x - y).abs() <= POSITION_MATCH_TOL * x.abs().max(y.abs()).max(1.0);
    match restored {
        Some(prev) if close(prev.a, a) && close(prev.b, b) => {
            info!(
                market,
                a,
                b,
                realized = prev.realized(),
                "链上持仓与重启前的记录一致，沿用记录（含已实现盈亏）"
            );
            (Position { a, b, ..prev }, None)
        }
        Some(prev) => {
            let realized = prev.realized();
            warn!(
                market,
                prev_a = prev.a,
                prev_b = prev.b,
                a,
                b,
                realized,
                "链上持仓与重启前的记录不一致：以链上为准，成本用交易所的平均价，已实现盈亏沿用记录，熔断等人核对"
            );
            let mut p = Position::rebuilt(a, b, cost_a, cost_b, realized);
            p.fees = prev.fees;
            p.volume = prev.volume;
            p.fills = prev.fills;
            let reason = format!(
                "停机期间持仓变了（A {:.2} → {:.2}，B {:.2} → {:.2}）：已按链上持仓和交易所的平均成本重建，\
                 停机期间的盈亏程序不知道（已实现盈亏沿用重启前的 {:+.2}）。请到 Predict 上核对成交记录，确认没问题后解除",
                prev.a, a, prev.b, b, realized
            );
            (p, Some(reason))
        }
        None => {
            if a > 0.0 || b > 0.0 {
                info!(
                    market,
                    a,
                    b,
                    cost = cost_a + cost_b,
                    "从链上恢复持仓（没有重启前的记录，已实现盈亏按 0 计）"
                );
            }
            (Position::rebuilt(a, b, cost_a, cost_b, 0.0), None)
        }
    }
}

impl Engine {
    pub fn new(
        cfg: &AppConfig,
        venue_tx: UnboundedSender<VenueCommand>,
        refresh: Vec<RefreshSignal>,
        now: DateTime<Utc>,
    ) -> Result<Self> {
        let mut markets = BTreeMap::new();
        for m in cfg.active_markets() {
            let mut position = Position::default();
            if let Some(p) = &m.initial_position {
                // 成本记进持仓成本（按股数摊到 A / B），已实现盈亏从 0 起算；
                // 只写现金流的话，还没平的仓会被显示成“已实现亏损 = 全部成本”
                let held = p.a + p.b;
                position = if held > 1e-12 {
                    Position::rebuilt(p.a, p.b, p.cost * p.a / held, p.cost * p.b / held, 0.0)
                } else {
                    Position::rebuilt(0.0, 0.0, 0.0, 0.0, -p.cost)
                };
            }
            markets.insert(
                m.id.clone(),
                MarketState {
                    id: m.id.clone(),
                    cfg: m.clone(),
                    schedule: cfg.schedule_for(m)?.clone(),
                    config_schedule: cfg.schedule_for(m)?.clone(),
                    schedule_overridden: false,
                    consensus: cfg.consensus_for(m)?,
                    quoter: Quoter::new(cfg.quoter_for(m)?),
                    tox: Toxicity::default(),
                    position,
                    orders: Vec::new(),
                    quotes: HashMap::new(),
                    fair: None,
                    anchor_seq: 0,
                    anchor_fp: None,
                    anchor_ref_time: None,
                    refresh_req: None,
                    kalshi_on: cfg.references_for(m).contains(&RefSource::Kalshi),
                    refs: RefSource::ALL
                        .into_iter()
                        .map(|s| (s, RefState::new(cfg.engine.reference_confirm)))
                        .collect(),
                    venue_book: None,
                    venue_book_at: None,
                    venue_tradable: true,
                    venue_status_reason: String::new(),
                    start_sources: BTreeMap::new(),
                    last_fused_fair: None,
                    mark_fair: None,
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
                    unknown_floor: 0.0,
                    restored_position: None,
                },
            );
        }
        Ok(Self {
            markets,
            engine_cfg: cfg.engine.clone(),
            tox_cfg: cfg.toxicity.clone(),
            risk_cfg: cfg.risk.clone(),
            reconcile_cfg: cfg.reconcile.clone(),
            venue_tx,
            refresh,
            // 用时间戳做起点，重启后 client_id 不会和旧订单冲突
            next_client_id: (now.timestamp_millis().max(0) as u64) * 1000,
            shutting_down: false,
            own_orders_on_book: cfg.engine.mode == Mode::Live,
            venue_degraded: None,
            usdt_balance: None,
            disabled: cfg
                .markets
                .iter()
                .filter(|m| !m.enabled.unwrap_or(true))
                .map(|m| m.id.clone())
                .collect(),
            inactive_reserve: BTreeMap::new(),
            monitor: SourceMonitor::new(cfg.monitor.clone()),
            last_monitor_report: None,
            last_buy_fill_at: None,
            recent_fills: VecDeque::new(),
            selection: cfg.selection.clone(),
            base_quoter: cfg.quoter.clone(),
            store: None,
            saved: SavedState::default(),
            last_persist: None,
            last_unhalt_check: None,
            last_fair_refresh: None,
        })
    }

    /// 接上状态文件：恢复上次的熔断、持仓现金流、漂移基准，处理积压的解除熔断请求，
    /// 然后立刻写一次（确认文件可写；写不进去直接报错，不带着“重启会失忆”的状态运行）。
    pub fn attach_store(
        &mut self,
        mut store: StateStore,
        saved: SavedState,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let max_event_loss = self.risk_cfg.max_event_loss;
        for (id, sm) in &saved.markets {
            let Some(m) = self.markets.get_mut(id) else {
                continue;
            };
            m.position = sm.position.clone();
            m.restored_position = Some(sm.position.clone());
            if let Some(reason) = &sm.halted {
                warn!(market = %id, since = ?sm.halted_at, "重启前已熔断：{reason}。确认无误后运行 prematch-mm unhalt {id} 解除");
                m.quoter.halt(reason.clone());
            }
            if sm.unknown_exposure {
                m.unknown_floor = max_event_loss;
            }
            if let Some(why) = &sm.suspect {
                warn!(market = %id, "重启前锚存疑：{why}。参考市场恢复并和锚对得上之前不挂单；确认没问题可以运行 prematch-mm unhalt {id}");
                m.quoter.restore_suspect(why.clone());
            }
            if let Some(s) = &sm.schedule_override {
                match s.validate() {
                    Ok(()) => {
                        info!(market = %id, "这场用看板上改过的时间安排（配置里的不生效），要用配置的在看板上点“恢复配置”");
                        m.schedule = s.clone();
                        m.schedule_overridden = true;
                    }
                    Err(e) => {
                        warn!(market = %id, "状态文件里看板改过的时间安排不对（{e}），改用配置里的")
                    }
                }
            }
            if let (Some(fp), Some(t)) = (sm.anchor_fp, sm.anchor_ref_time) {
                // 漂移基准：新进程拿到同一组赔率（指纹相同）时沿用，重启前的漂移不会被抹掉
                let mut values: Vec<(RefSource, f64)> = sm
                    .anchor_ref_values
                    .iter()
                    .filter_map(|(k, v)| Some((RefSource::from_key(k)?, *v)))
                    .collect();
                if values.is_empty()
                    && let Some(v) = sm.anchor_ref_value
                {
                    values.push((RefSource::Polymarket, v)); // 旧版状态文件
                }
                if !values.is_empty() {
                    m.anchor_fp = Some(fp);
                    m.anchor_ref_time = Some(t);
                    // 恢复的锚也算一个“新锚”：报价器要检查它和参考市场的偏差（作为之后判断偏差
                    // 突变的基准）。以前序号停在 0，和报价器的初始值一样，这个锚被当成已经检查过，
                    // 重启后的第一次偏差突变就不会触发冷却
                    m.anchor_seq = m.anchor_seq.max(1);
                    // 存下来的是按滞后对齐后的值（见 anchor_baseline）：补在同一个时刻，查得到原值
                    let at = t + baseline_delay(self.engine_cfg.reference_confirm);
                    for (src, v) in values {
                        if let Some(st) = m.refs.get_mut(&src) {
                            st.series.seed(at, v);
                        }
                    }
                }
            }
            if sm.position.fills > 0 || sm.position.a.abs() > 1e-9 || sm.position.b.abs() > 1e-9 {
                info!(
                    market = %id,
                    a = sm.position.a,
                    b = sm.position.b,
                    realized = sm.position.realized(),
                    fees = sm.position.fees,
                    "恢复重启前的持仓记录"
                );
            }
        }
        // 不在报价的市场：停用的照样按最坏亏损占用全局额度；配置里已经删掉的当作已结算，只提醒
        self.inactive_reserve.clear();
        for (id, sm) in &saved.markets {
            if self.markets.contains_key(id) {
                continue;
            }
            let mut worst = committed_worst_case(&sm.position, std::iter::empty());
            if sm.unknown_exposure {
                worst = worst.max(max_event_loss);
            }
            if worst <= 1e-9 {
                continue;
            }
            if self.disabled.contains(id) {
                warn!(
                    market = %id,
                    a = sm.position.a,
                    b = sm.position.b,
                    unknown_exposure = sm.unknown_exposure,
                    "市场已停用，但状态文件里还有持仓（或未核对的敞口）：比赛结算前，它的最坏亏损 {worst:.2} USDT 照样占用全局额度。已经结算的话，把它从配置里删掉"
                );
                self.inactive_reserve.insert(id.clone(), worst);
            } else {
                warn!(
                    market = %id,
                    a = sm.position.a,
                    b = sm.position.b,
                    unknown_exposure = sm.unknown_exposure,
                    "状态文件里有一场不在配置里的比赛还有持仓（或未核对的敞口），按已结算处理，最坏亏损 {worst:.2} USDT 不计入全局额度。还没结算的话，把它加回配置并设 enabled = false"
                );
            }
        }
        info!(path = %store.path().display(), markets = saved.markets.len(), "已读取状态文件");
        self.saved = saved;
        // 先解除、再暂停：同一批里既有解除又有暂停时，暂停要赢（安全的那一边）
        for id in store.take_unhalt_requests() {
            self.unhalt(&id, now);
        }
        for (id, reason) in store.take_halt_requests() {
            self.manual_halt(&id, &reason, now);
        }
        let snapshot = self.state_snapshot(now);
        store
            .save(&snapshot, now)
            .with_context(|| format!("状态文件 {} 写不进去", store.path().display()))?;
        self.saved = snapshot;
        self.store = Some(store);
        self.last_persist = Some(now);
        Ok(())
    }

    /// 当前要落盘的状态。不在配置里的市场原样保留。
    fn state_snapshot(&self, now: DateTime<Utc>) -> SavedState {
        let mut out = self.saved.clone();
        for (id, m) in &self.markets {
            let prev = self.saved.markets.get(id);
            let halted = m.quoter.halted().map(String::from);
            let halted_at = match (&halted, prev) {
                (Some(h), Some(p)) if p.halted.as_ref() == Some(h) => p.halted_at.or(Some(now)),
                (Some(_), _) => Some(now),
                (None, _) => None,
            };
            let anchor_ref_values: BTreeMap<String, f64> = m
                .anchor_ref_time
                .map(|t| {
                    m.refs
                        .iter()
                        .filter_map(|(src, st)| {
                            Some((
                                src.key().to_string(),
                                anchor_baseline(
                                    &st.series,
                                    t,
                                    now,
                                    self.engine_cfg.reference_confirm,
                                    self.engine_cfg.poly_max_age,
                                )?,
                            ))
                        })
                        .collect()
                })
                .unwrap_or_default();
            let anchor_ref_value = anchor_ref_values.get(RefSource::Polymarket.key()).copied();
            let has_ref = !anchor_ref_values.is_empty();
            out.markets.insert(
                id.clone(),
                SavedMarket {
                    position: m.position.clone(),
                    halted,
                    halted_at,
                    unknown_exposure: m.unknown_floor > 0.0,
                    suspect: m.quoter.suspect().map(String::from),
                    anchor_fp: m.anchor_fp.filter(|_| has_ref),
                    anchor_ref_time: m.anchor_ref_time.filter(|_| has_ref),
                    anchor_ref_value,
                    anchor_ref_values,
                    schedule_override: m.schedule_overridden.then(|| m.schedule.clone()),
                },
            );
        }
        out
    }

    /// 落盘（内容没变不写）。成交、熔断、解除、持仓同步后立即调用；其余靠定时检查。
    fn persist(&mut self, now: DateTime<Utc>) {
        if self.store.is_none() {
            return;
        }
        let snapshot = self.state_snapshot(now);
        if let Some(store) = self.store.as_mut() {
            store.save_or_log(&snapshot, now);
        }
        self.saved = snapshot;
        self.last_persist = Some(now);
    }

    /// 解除熔断（`id = "all"` 表示全部）。也清掉“敞口未知”的占位和交易所异常暂停。
    pub fn unhalt(&mut self, id: &str, now: DateTime<Utc>) {
        let ids: Vec<MarketId> = if id.eq_ignore_ascii_case("all") {
            self.markets.keys().cloned().collect()
        } else if self.markets.contains_key(id) {
            vec![id.to_string()]
        } else {
            warn!(market = %id, "解除熔断：配置里没有这个市场（或没启用），忽略");
            return;
        };
        for id in ids {
            let Some(m) = self.markets.get_mut(&id) else {
                continue;
            };
            let was = m.quoter.halted().or(m.quoter.suspect()).map(String::from);
            if was.is_none() && m.unknown_floor == 0.0 {
                continue;
            }
            if m.unknown_floor > 0.0 {
                // 真实持仓不确定（成交没法归因、成交单位对不上、链上余额对不上、拿不到成本）：
                // 在线解除就是按一个可能不对的持仓恢复满额报价，卡住的订单和余额核对也不会恢复。
                // 必须重启：启动时从链上重新读持仓和成本，读对了敞口就不再“未知”，再来解除
                warn!(
                    market = %id,
                    was = was.as_deref().unwrap_or("-"),
                    "持仓未核实，不能在线解除：请重启程序（持仓会从链上重新同步），核对没问题后再解除"
                );
                continue;
            }
            m.quoter.reset_halt();
            m.unknown_floor = 0.0;
            m.venue_unhealthy_until = None;
            m.reject_backoff.clear();
            warn!(market = %id, was = was.as_deref().unwrap_or("-"), "已人工解除熔断");
        }
        self.persist(now);
        self.evaluate_all(now);
    }

    fn evaluate_all(&mut self, now: DateTime<Utc>) {
        // 全局占用只算一次，每评估完一个市场只更新它那一项（以前每个市场都全量重算，O(M²)）
        let mut totals = Totals::of(&self.markets, self.inactive_reserved());
        let ids: Vec<MarketId> = self.markets.keys().cloned().collect();
        for id in ids {
            self.evaluate_with(&id, now, &mut totals);
        }
        self.persist_if_halts_changed(now);
    }

    pub fn handle(&mut self, ev: Event, now: DateTime<Utc>) {
        match ev {
            Event::Odds {
                market,
                source,
                quotes,
            } => {
                let Some(m) = self.markets.get_mut(&market) else {
                    return;
                };
                let old_fair = m.fair.as_ref().map(|f| f.p);
                // 快照语义：这个来源里已经不报的公司（例如 Pinnacle 因突发消息停盘下架）要移除，
                // 否则旧报价会作为“幽灵锚”继续主导公允价
                let listed: HashSet<String> =
                    quotes.iter().map(|q| q.bookmaker.to_lowercase()).collect();
                let gone: Vec<String> = m
                    .quotes
                    .iter()
                    .filter(|(k, q)| q.source == source && !listed.contains(*k))
                    .map(|(k, _)| k.clone())
                    .collect();
                if !gone.is_empty() {
                    warn!(market = %market, source = %source, ?gone, "这些公司不在最新报价里（停盘或下架），移除它们的旧报价");
                    for k in &gone {
                        m.quotes.remove(k);
                    }
                }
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
                // 数据源监控：每家公司去水后的价格，按它自己的读数时间记。数据源给了变价时间
                // （OddsPapi 的 changedAt）就用变价时间：轮询来的报价按拉取时间记的话，所有公司
                // 都像是在拉取那一刻同时变的，分不出谁先动
                if self.monitor.enabled() {
                    let books: Vec<(String, f64, DateTime<Utc>)> = self
                        .markets
                        .get(&market)
                        .and_then(|m| Some((m, m.fair.as_ref()?)))
                        .map(|(m, f)| {
                            f.books
                                .iter()
                                .filter(|b| b.p.is_finite())
                                .map(|b| {
                                    let read = now
                                        - Duration::milliseconds(
                                            (b.age_secs.max(0.0) * 1000.0) as i64,
                                        );
                                    let changed = m
                                        .quotes
                                        .get(&b.bookmaker)
                                        .and_then(|q| q.changed_at)
                                        .map_or(read, |c| c.min(read));
                                    (b.bookmaker.clone(), b.p, changed)
                                })
                                .collect()
                        })
                        .unwrap_or_default();
                    for (book, p, t) in books {
                        self.monitor.observe(&market, &book, t, p, now);
                    }
                }
                self.evaluate(&market, now);
                if source == crate::feeds::manual::SOURCE {
                    self.manual_receipt(&market, old_fair, now);
                }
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
                source,
                signal,
                top: _,
            } => {
                let window = self.engine_cfg.reference_confirm;
                let Some(m) = self.markets.get_mut(&market) else {
                    return;
                };
                if let Some(s) = signal
                    && s.ts > now + Duration::seconds(FUTURE_QUOTE_TOLERANCE_SECS)
                {
                    warn!(market = %market, source = source.key(), ts = %s.ts, "参考盘口时间在未来，丢弃");
                    return;
                }
                let qcfg = m.quoter.cfg.clone();
                let st = m
                    .refs
                    .entry(source)
                    .or_insert_with(|| RefState::new(window));
                if let (Some(new), Some(old)) = (signal, st.signal)
                    && new.ts < old.ts
                {
                    debug!(market = %market, source = source.key(), "丢弃乱序的参考盘口");
                    return;
                }
                // 只有能用来定价的信号才算数：参考市场标记不可用、盘口太薄或太宽时的价格不进确认窗口，
                // 也不能当作“锚定时刻的参考价”，否则一次薄盘口就会造成永久的偏差熔断。
                // 漂移基准的历史存的是确认价（时间加权中位数，在 evaluate 里按时间采样）
                let good = st.usable && signal.is_some_and(|s| qcfg.poly_signal_ok(&s));
                st.on_frame(signal, good, now);
                // 数据源监控：只记能用来定价的盘口（太薄、太宽的价格跳动是噪音）
                if good && let Some(s) = signal {
                    self.monitor
                        .observe(&market, source.key(), s.ts, s.micro, now);
                }
                self.evaluate(&market, now);
            }
            Event::ReferenceAlive { market, source } => {
                if let Some(st) = self
                    .markets
                    .get_mut(&market)
                    .and_then(|m| m.refs.get_mut(&source))
                    && st.signal.is_some()
                {
                    st.alive_at = Some(now);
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
                    // ignore_tier_rules：这场不受比赛等级规则约束，等级对应的报价参数也不套用
                    let over = new_tier
                        .filter(|_| !m.cfg.ignore_tier_rules)
                        .and_then(|t| self.selection.tier_quoter.get(&t.to_string()));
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
                source,
                usable,
                reason,
            } => {
                let window = self.engine_cfg.reference_confirm;
                let Some(m) = self.markets.get_mut(&market) else {
                    return;
                };
                let st = m
                    .refs
                    .entry(source)
                    .or_insert_with(|| RefState::new(window));
                if st.usable != usable {
                    warn!(market = %market, source = source.key(), usable, "参考市场状态变化：{reason}");
                }
                st.usable = usable;
                if !usable {
                    st.signal = None;
                    st.confirm.clear();
                }
                self.evaluate(&market, now);
            }
            Event::ReferenceDown { market, source } => {
                let Some(st) = self
                    .markets
                    .get_mut(&market)
                    .and_then(|m| m.refs.get_mut(&source))
                else {
                    return;
                };
                st.signal = None;
                st.alive_at = None;
                st.confirm.clear();
                // 万一序列里混进了未来时间点：清掉，否则之后的正常数据都会被当成乱序丢弃
                st.series.truncate_after(now);
                self.evaluate(&market, now);
            }
            Event::VenueBook { market, book } => {
                let Some(m) = self.markets.get_mut(&market) else {
                    return;
                };
                if book
                    .updated_at
                    .is_some_and(|t| t > now + Duration::seconds(FUTURE_QUOTE_TOLERANCE_SECS))
                {
                    warn!(market = %market, ts = ?book.updated_at, "自家盘口时间在未来，丢弃");
                    return;
                }
                if let (Some(new_t), Some(old_t)) = (
                    book.updated_at,
                    m.venue_book.as_ref().and_then(|b| b.updated_at),
                ) && new_t < old_t
                {
                    debug!(market = %market, "丢弃乱序的自家盘口快照");
                    return;
                }
                // 数据源监控：Predict 盘口的中间价，扣掉我们自己的挂单（不然看到的是自己在动）
                if self.monitor.enabled() {
                    let top = book.top_without(&m.own_book_levels(now));
                    if let (Some(b), Some(a)) = (top.bid, top.ask)
                        && a.price > b.price
                        && a.price - b.price <= m.quoter.cfg.venue_check_max_spread
                    {
                        let t = book.updated_at.unwrap_or(now);
                        self.monitor
                            .observe(&market, "predict", t, 0.5 * (a.price + b.price), now);
                    }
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
                // 刚有买入成交（已经从余额里扣了）：之后一小段时间里读到更高的余额，可能来自还没
                // 同步到这笔成交的 RPC 节点——不能用它把扣掉的钱加回去，只接受不高于当前值的读数
                let recent_buy = self
                    .last_buy_fill_at
                    .is_some_and(|t| now - t < Duration::seconds(USDT_FILL_GRACE_SECS));
                let next = match self.usdt_balance {
                    Some(cur) if recent_buy && usdt > cur => cur,
                    _ => usdt,
                };
                self.usdt_balance = Some(next);
                self.evaluate_all(now);
            }
            Event::VenueHealth { healthy, reason } => {
                let next = (!healthy).then_some(reason);
                if next != self.venue_degraded {
                    match &next {
                        Some(why) => error!("执行通道异常，所有市场暂停报价：{why}"),
                        None => info!("执行通道恢复正常，恢复报价"),
                    }
                    self.venue_degraded = next;
                    self.evaluate_all(now);
                }
            }
            Event::PositionSync {
                market,
                a,
                b,
                cost_a,
                cost_b,
            } => {
                let Some(m) = self.markets.get_mut(&market) else {
                    return;
                };
                let (position, mismatch) =
                    reconcile_position(&market, m.restored_position.take(), a, b, cost_a, cost_b);
                m.position = position;
                if let Some(reason) = mismatch {
                    m.quoter.halt(reason);
                }
                // 链上持仓（数量和成本都对得上）是真实值：敞口不再“未知”。熔断本身保留，等人工解除
                m.unknown_floor = 0.0;
                self.persist(now);
                self.evaluate_all(now);
            }
            Event::Halt {
                market,
                reason,
                unknown_exposure,
            } => {
                let floor = self.risk_cfg.max_event_loss;
                for m in self.markets.values_mut() {
                    if market.as_ref().is_none_or(|id| *id == m.id) {
                        error!(market = %m.id, "熔断：{reason}");
                        m.quoter.halt(reason.clone());
                        if unknown_exposure {
                            m.unknown_floor = floor;
                        }
                    }
                }
                self.persist(now);
                self.evaluate_all(now);
            }
            Event::Exec(r) => {
                let market = r.market().to_string();
                let is_fill = matches!(r, ExecReport::Fill { .. });
                let is_fault = matches!(r, ExecReport::Fault { .. });
                let may_halt = is_fault || matches!(r, ExecReport::Rejected { .. });
                self.on_exec(r, now);
                if is_fill || may_halt {
                    self.persist(now);
                }
                if is_fill || is_fault {
                    // 成交、执行异常（敞口按上限占住）改变了全局额度：所有市场都要重新评估、
                    // 必要时撤掉超限挂单
                    self.evaluate_all(now);
                } else {
                    self.evaluate(&market, now);
                }
            }
            Event::Tick => {
                self.housekeeping(now);
                self.report_sources(now);
                // 定期重算公允价：没有新赔率时，过期的报价（超过 max_age）也要按时退出共识，
                // 新鲜度权重也要随时间衰减，不能冻结在最后一次收到赔率时的结果
                if self
                    .last_fair_refresh
                    .is_none_or(|t| now - t >= Duration::seconds(FAIR_REFRESH_SECS))
                {
                    self.last_fair_refresh = Some(now);
                    let ids: Vec<MarketId> = self.markets.keys().cloned().collect();
                    for id in ids {
                        if !self.markets[&id].quotes.is_empty() {
                            self.recompute_fair(&id, now);
                        }
                    }
                }
                self.evaluate_all(now);
                if self.store.is_some() {
                    if self
                        .last_unhalt_check
                        .is_none_or(|t| now - t >= Duration::seconds(UNHALT_CHECK_SECS))
                    {
                        self.last_unhalt_check = Some(now);
                        let (halts, unhalts) = self
                            .store
                            .as_ref()
                            .map(|s| (s.take_halt_requests(), s.take_unhalt_requests()))
                            .unwrap_or_default();
                        // 先解除、再暂停：同一轮里两种请求都有时，暂停要赢（安全的那一边）
                        for id in unhalts {
                            self.unhalt(&id, now);
                        }
                        for (id, reason) in halts {
                            self.manual_halt(&id, &reason, now);
                        }
                    }
                    if self
                        .last_persist
                        .is_none_or(|t| now - t >= Duration::seconds(PERSIST_EVERY_SECS))
                    {
                        self.persist(now);
                    }
                }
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
        match consensus(&quotes, &m.consensus, now, m.cfg.draw_rule) {
            Some(fv) => {
                let changed = m.anchor_fp != Some(fv.fingerprint);
                // 定期重置要数据源真的又看到过这个价（confirmed_at），不能只看拉取时间：轮询来的
                // 报价（OddsPapi）每次拉取 as_of 都前进，采集悄悄停了也一样，旧价会被当成刚确认过
                let rebase = !changed
                    && m.anchor_ref_time
                        .is_some_and(|t| fv.confirmed_at - t >= rebase_after);
                if changed || rebase || m.anchor_ref_time.is_none() {
                    m.anchor_seq += 1;
                    m.anchor_fp = Some(fv.fingerprint);
                    // 不晚于现在：时钟误差内的“未来”读数时间会让漂移基准一直跟着参考市场走，
                    // 期间参考市场怎么动都算不出漂移
                    m.anchor_ref_time = Some(fv.as_of.min(now));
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
        let max_event_loss = self.risk_cfg.max_event_loss;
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
                        // “在簿上活了多久”从接单时算：结果未知了一阵才确认接单的单，不能一确认就
                        // 当成已经活过 20 秒、马上清掉这一侧的拒单退避（见 housekeeping）
                        o.sent_at = now;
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
                // `venue_*`：交易所接单后又取消了。它在簿上待过，取消前可能已经撮合了一部分，
                // 成交稍后才结算、才报上来：和撤单一样留影子、记进“最近关闭”，晚到的成交才能
                // 记到它头上（以前当成从没进簿的拒单丢掉，晚到的成交无法归因，整个市场熔断）
                if reason.starts_with("venue_") {
                    m.remove_order(client_id, now, grace, true);
                } else {
                    m.remove_order(client_id, now, Duration::zero(), false);
                }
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
                // 执行通道出了问题（成交单位对不上、已撮合的单迟迟不结算、查不到了）：这个市场的
                // 真实持仓不确定。和无法归因的成交一样，按单场亏损上限占住全局额度，否则撤单后
                // 它的承诺额度回到 0，别的市场会把总额度用满
                error!(market = %m.id, "执行通道异常，熔断该市场：{reason}");
                m.quoter.halt(reason);
                m.unknown_floor = max_event_loss;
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
                    // 持仓是真实的：不能丢。无法归因 → 熔断等人核对；真实敞口未知，
                    // 按单场上限占住全局额度，免得其他市场把总额度用满
                    error!(market = %m.id, client_id, shares, "收到未知订单的成交，无法记入持仓，熔断");
                    m.quoter.halt(format!(
                        "收到无法归因的成交（client_id {client_id}，{shares} 股），请人工核对持仓"
                    ));
                    m.unknown_floor = self.risk_cfg.max_event_loss;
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
                if exec.is_buy() {
                    self.last_buy_fill_at = Some(now);
                }
                // 和 markout 结算用同一个公允价（见 evaluate 里的 mark_fair）
                let fair_at_fill = m.mark_fair.or(m.last_fused_fair).unwrap_or(price);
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
                let order_id = m
                    .orders
                    .iter()
                    .find(|o| o.client_id == client_id)
                    .and_then(|o| o.venue_id.clone())
                    .unwrap_or_default();
                info!(
                    market = %m.id, client_id, order_id = %order_id, side = side.label(), ?exec, price, shares, fee,
                    net = m.position.net(), worst = m.position.worst_case_loss(),
                    realized = m.position.realized(),
                    "成交 {} {:.3} × {:.2} 股（公允 {:.3}，优势 {:+.1}¢；已实现盈亏累计 {:+.2} USDT）",
                    side.label(), price, shares, fair_at_fill,
                    side.sign() * (fair_at_fill - price) * 100.0,
                    m.position.realized()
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
        let mut totals = Totals::of(&self.markets, self.inactive_reserved());
        self.evaluate_with(id, now, &mut totals);
        self.persist_if_halts_changed(now);
    }

    /// 报价器刚熔断（或锚刚存疑 / 刚恢复）：和上次落盘的不一样就马上写。以前要等定时落盘（最多
    /// 5 秒），这期间崩溃的话熔断就丢了；刚熔断就运行 unhalt 时，命令行读到的也还是“没熔断”
    fn persist_if_halts_changed(&mut self, now: DateTime<Utc>) {
        if self.store.is_none() {
            return;
        }
        let changed = self.markets.iter().any(|(id, m)| {
            let prev = self.saved.markets.get(id);
            m.quoter.halted() != prev.and_then(|p| p.halted.as_deref())
                || m.quoter.suspect() != prev.and_then(|p| p.suspect.as_deref())
        });
        if changed {
            self.persist(now);
        }
    }

    fn evaluate_with(&mut self, id: &str, now: DateTime<Utc>, totals: &mut Totals) {
        let total_committed = totals.total_committed;
        let own_committed = totals.committed.get(id).copied().unwrap_or(0.0);
        let total_buy_collateral = totals.total_buy;
        // 本市场能用的 USDT = 可用余额 − 其他市场买单占用 − 本市场刚撤掉、仍可能成交的买单。
        // 不扣本市场自己还挂着的单（和风控 `others` 的口径一致），否则刚挂上的单会因为“占了自己
        // 的额度”被撤掉，撤完又挂，循环不停；刚撤掉的却要扣：它可能已经成交，钱可能已经花了，
        // 不扣的话撤一张挂一张，两张都成交就超出余额（以前只有别的市场为它让出额度）
        let own_active_buy = self
            .markets
            .get(id)
            .map_or(0.0, MarketState::active_buy_collateral);
        let collateral_room = match self.usdt_balance {
            Some(usdt) => (usdt * (1.0 - self.risk_cfg.collateral_reserve)
                - (total_buy_collateral - own_active_buy))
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
        // 新闻窗口：这场配置里写死时间的 + 时间表里相对开赛时间的（例如足球首发名单）
        let blackouts = m.schedule.blackouts_for(start, &m.cfg.blackouts);
        let phase = m.schedule.phase(start, now);
        let fresh_book = m
            .venue_book
            .as_ref()
            .filter(|_| m.venue_book_at.is_some_and(|t| now - t <= book_max_age));
        // 参考市场：先维护确认窗口和确认价历史，再取当前可用的（标记可用、连接没断）
        let poly_max_age = self.engine_cfg.poly_max_age;
        let confirm_window = self.engine_cfg.reference_confirm;
        {
            let qcfg = &m.quoter.cfg;
            for st in m.refs.values_mut() {
                let good = st.usable && st.signal.is_some_and(|s| qcfg.poly_signal_ok(&s));
                st.maintain(good, now, poly_max_age);
            }
        }
        let refs: Vec<RefInput> = m
            .refs
            .iter()
            .filter_map(|(src, st)| {
                let sig = st.signal?;
                if !st.usable || st.alive().is_none_or(|t| now - t > poly_max_age) {
                    return None;
                }
                Some(RefInput {
                    source: *src,
                    latest: sig,
                    confirmed: st.confirm.value(now),
                    at_anchor: m.anchor_ref_time.and_then(|t| {
                        anchor_baseline(&st.series, t, now, confirm_window, poly_max_age)
                    }),
                    prior: m
                        .anchor_ref_time
                        .and_then(|t| st.series.reference_at(t, poly_max_age)),
                    first_seen: st.confirm.first_seen(),
                })
            })
            .collect();
        // 估值用的公允价 = 锚 + 参考市场的确认漂移（中位数）。成交时记下它、到期时再用它结算 markout：
        // 两头必须是同一种算法，否则参考市场只要稳定地偏离基准，每笔成交都会被算成“被知情资金打了”。
        // 不报价的时候也照常结算，markout 不会被推迟到恢复报价时
        m.mark_fair = m.fair.as_ref().map(|f| {
            // 和锚对不上（现在和锚定时刻都差很多，报价时被忽略）的参考市场也不参与估值；
            // 锚定后才走开的（锚过时了）照常参与：估值要跟上
            let halt = m.quoter.cfg.basis_halt;
            let drifts: Vec<f64> = refs
                .iter()
                .filter(|r| m.quoter.cfg.poly_signal_ok(&r.latest))
                .filter(|r| {
                    let far_now = r.confirmed.is_some_and(|cf| (f.p - cf).abs() >= halt);
                    let far_then = r.at_anchor.is_none_or(|a| (f.p - a).abs() >= halt);
                    !(far_now && far_then)
                })
                .filter_map(|r| {
                    let (cf, a) = (r.confirmed?, r.at_anchor?);
                    Some(crate::strategy::quoter::away_from_anchor(cf - a, a - f.p))
                })
                .collect();
            let drift = crate::pricing::consensus::median_of(drifts).unwrap_or(0.0);
            (f.p + drift).clamp(0.0, 1.0)
        });
        if let Some(mark) = m.mark_fair {
            m.tox.on_fair(&self.tox_cfg, now, mark);
        }

        let decision = if self.shutting_down {
            Decision::cancel("正在退出，只撤不挂")
        } else if let Some(why) = &m.excluded {
            Decision::cancel(why.clone())
        } else if !m.cfg.settlement_verified {
            Decision::halt("结算规则未核对（settlement_verified = false），不挂单")
        } else if let Some(why) = &self.venue_degraded {
            Decision::cancel(format!("执行通道异常：{why}"))
        } else if self.own_orders_on_book && self.usdt_balance.is_none() {
            // 实盘：还没读到链上 USDT 余额（启动对账没完成）时不挂单，不能按“余额无限”报价
            Decision::cancel("还没读到链上 USDT 余额，暂不挂单")
        } else if m.venue_unhealthy_until.is_some_and(|t| now < t) {
            Decision::cancel("交易所确认超时，暂停挂单")
        } else if !m.venue_tradable {
            Decision::cancel(format!("自家市场不可交易：{}", m.venue_status_reason))
        } else if require_book && fresh_book.is_none() {
            Decision::cancel("自家盘口缺失或已过期，暂停挂单")
        } else if require_book && fresh_book.is_some_and(L2Book::is_crossed) {
            Decision::cancel("自家盘口交叉（数据异常），暂停挂单")
        } else {
            let venue_raw = fresh_book.map(L2Book::top).unwrap_or_default();
            let venue_top = match fresh_book {
                Some(b) if own_on_book => b.top_without(&m.own_book_levels(now)),
                Some(b) => b.top(),
                None => Top::default(),
            };
            let others = total_committed - own_committed;
            let (sell_a, sell_b) = if allow_sell {
                m.sellable(now)
            } else {
                (0.0, 0.0)
            };
            // 本市场刚撤掉、仍可能成交的单：其他市场通过 committed 已经看到它们，这里让本市场
            // 自己的下一张单也让出这部分额度
            let (pend_bid, pend_bid_cost, pend_ask, pend_ask_cost) = m.pending(now);
            let risk = RiskView::new(
                &m.position,
                self.risk_cfg.max_event_loss,
                self.risk_cfg.max_total_loss,
                others,
                collateral_room,
            )
            .with_sellable(sell_a, sell_b)
            .with_pending(pend_bid, pend_bid_cost, pend_ask, pend_ask_cost);
            let inputs = QuoteInputs {
                now,
                phase,
                blackout: active_blackout(&blackouts, now).map(|b| b.reason.clone()),
                fair: m.fair.clone(),
                anchor_seq: m.anchor_seq,
                refs,
                venue_raw,
                venue_top,
                risk,
                toxicity_penalty: m.tox.penalty(&self.tox_cfg, now),
                alarm: m.tox.take_alarm(),
            };
            m.quoter.decide(&inputs)
        };

        // 报价用的公允价只在报价时有意义：停挂后清掉，以前一直显示停挂前的值（看板、状态行、
        // 按它估的持仓盈亏都停在旧价上）
        m.last_fused_fair = match &decision {
            Decision::Quote(p) => Some(p.fair),
            Decision::CancelAll { .. } => None,
        };
        // 请求提前刷新赔率：撤单等赔率（锚过期、参考市场大幅移动），或者参考市场已经先动了
        // refresh_drift（照常报价，但马上去看博彩公司动没动）。去重：以前撤单期间每次评估都请求，
        // 轮询赔率的来源会一直按最短间隔拉，额度很快用完；有人来回推参考市场也一样
        let waiting = matches!(
            &decision,
            Decision::CancelAll {
                refresh_anchor: true,
                ..
            }
        );
        let drift = m.quoter.last_drift();
        let step = m.quoter.cfg.refresh_drift;
        let moved = step > 0.0 && drift >= step;
        if (waiting || moved) && !self.refresh.is_empty() {
            let due = match m.refresh_req {
                Some((seq, level, at)) if seq == m.anchor_seq => {
                    (step > 0.0 && drift >= level + step)
                        || (waiting && now - at >= Duration::seconds(REFRESH_REPEAT_SECS))
                }
                _ => true,
            };
            if due {
                m.refresh_req = Some((m.anchor_seq, drift, now));
                debug!(market = %m.id, drift, waiting, "请求提前刷新赔率");
                for r in &self.refresh {
                    r.request(&m.id);
                }
            }
        }

        let plan = match &decision {
            Decision::Quote(p) => Some(p),
            Decision::CancelAll { .. } => None,
        };
        let tick = m.quoter.cfg.tick;
        let max_expiry = max_allowed_expiry(&m.schedule, start, &blackouts, now);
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
                        &blackouts,
                        now,
                        self.engine_cfg.order_ttl,
                        self.engine_cfg.min_order_ttl,
                    ) else {
                        continue;
                    };
                    let (sell_a, sell_b) = m.sellable(now);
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
        // 这个市场的挂单可能变了：更新汇总，后面评估的市场看到的是最新的全局占用
        totals.update(m);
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
                    exec: o.exec,
                    price: o.price,
                    remaining: o.remaining(),
                    status: o.status,
                    expires_at: o.expires_at,
                })
            })
            .collect()
    }

    /// 实盘 dry-run：订单只签名、打印，不发给交易所。它们不会出现在交易所的盘口里，也不占链上
    /// USDT，所以按模拟盘的方式对待：不从自家盘口里扣自己的单，不等链上 USDT 余额就报价。
    /// 以前 dry-run 一直在等一个永远不会来的余额，一张单都不签。
    pub fn set_dry_run(&mut self) {
        self.own_orders_on_book = false;
    }

    /// 人工确认后解除某个市场的熔断。
    pub fn reset_halt(&mut self, id: &str) {
        if let Some(m) = self.markets.get_mut(id) {
            m.quoter.reset_halt();
            m.unknown_floor = 0.0;
        }
    }

    /// 退出前最后写一次状态文件。
    pub fn persist_final(&mut self, now: DateTime<Utc>) {
        self.persist(now);
    }

    /// 这一帧参考盘口会不会被引擎收下：参考市场可用、时间不在未来、不比上一帧旧。模拟盘按参考
    /// 盘口撮合时只用收下的帧——以前先撮合再过滤，乱序、未来时间、已标记不可用（例如已停止
    /// 接单）的盘口也能造成模拟成交
    pub fn accepts_reference(
        &self,
        market: &str,
        source: RefSource,
        signal: Option<&RefSignal>,
        now: DateTime<Utc>,
    ) -> bool {
        let Some(m) = self.markets.get(market) else {
            return false;
        };
        if signal.is_some_and(|s| s.ts > now + Duration::seconds(FUTURE_QUOTE_TOLERANCE_SECS)) {
            return false;
        }
        match m.refs.get(&source) {
            None => true,
            Some(st) => {
                st.usable
                    && match (signal, st.signal) {
                        (Some(new), Some(old)) => new.ts >= old.ts,
                        _ => true,
                    }
            }
        }
    }

    /// 定期在日志里打一行数据源监控的汇总（谁先动、各自变价多少）。
    fn report_sources(&mut self, now: DateTime<Utc>) {
        if !self.monitor.enabled() {
            return;
        }
        match self.last_monitor_report {
            None => self.last_monitor_report = Some(now),
            Some(t) if now - t >= self.monitor.report_every() => {
                self.last_monitor_report = Some(now);
                let stats = self.monitor.stats(now);
                if stats.is_empty() {
                    return;
                }
                let fastest = stats
                    .first()
                    .filter(|s| s.joint > 0)
                    .map(|s| s.source.clone());
                info!(
                    fastest = fastest.as_deref(),
                    joint_moves = self.monitor.joint_moves(now),
                    "{}",
                    self.monitor.summary(now)
                );
            }
            Some(_) => {}
        }
    }

    pub fn total_committed(&self) -> f64 {
        // 从 +0 起加：f64 的空求和是 -0，没有市场时状态行会显示“-0.00”
        self.markets
            .values()
            .map(|m| m.committed())
            .fold(0.0, |a, b| a + b)
            + self.inactive_reserved()
    }

    /// 停用了、比赛还没结算、状态文件里还有持仓（或未核对敞口）的市场占住的最坏亏损合计。
    fn inactive_reserved(&self) -> f64 {
        self.inactive_reserve.values().fold(0.0, |a, b| a + b)
    }

    /// 给网页看板的状态快照。
    pub fn snapshot(&self, now: DateTime<Utc>) -> EngineView {
        let secs = |t: DateTime<Utc>| (now - t).num_seconds();
        let markets = self
            .markets
            .values()
            .map(|m| {
                let ref_view = |src: RefSource| {
                    let st = m.refs.get(&src)?;
                    let r = st.signal?;
                    Some(RefView {
                        bid: r.bid,
                        ask: r.ask,
                        mid: r.mid,
                        price: r.micro,
                        confirmed: st.confirm.value(now),
                        age_secs: secs(st.alive().unwrap_or(r.ts)),
                    })
                };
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
                // 持仓估值：锚 + 参考市场确认漂移（不报价时也照常更新），和 markout 同一口径
                let mark_price = m.mark_fair.or(m.fair.as_ref().map(|f| f.p));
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
                    poly: ref_view(RefSource::Polymarket),
                    poly_usable: m.refs.get(&RefSource::Polymarket).is_none_or(|r| r.usable),
                    kalshi: ref_view(RefSource::Kalshi),
                    kalshi_usable: m.refs.get(&RefSource::Kalshi).is_none_or(|r| r.usable),
                    // 只配了 [markets.kalshi]、但 [kalshi] enabled = false：不算（不会拉 Kalshi）
                    kalshi_configured: m.kalshi_on,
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
                    schedule: ScheduleView::of(
                        &m.cfg.schedule,
                        &m.schedule,
                        &m.cfg.blackouts,
                        m.schedule_overridden,
                    ),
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
            sources: self.monitor.stats(now),
            source_joint_moves: self.monitor.joint_moves(now),
            source_move_cents: self.monitor.config().move_cents,
            source_window_mins: self.monitor.config().window.num_minutes(),
        }
    }

    /// 状态摘要（定期打印）。
    /// 手动赔率改完立刻给回执：公允价新旧对比、这一轮的目标报价（不用等 30 秒的状态行）。
    fn manual_receipt(&self, id: &str, old_fair: Option<f64>, now: DateTime<Utc>) {
        let Some(m) = self.markets.get(id) else {
            return;
        };
        let new_fair = m.fair.as_ref().map(|f| f.p);
        let fmt_p = |p: Option<f64>| p.map_or("-".to_string(), |p| format!("{p:.3}"));
        let target = match &m.last_decision {
            Some(Decision::Quote(plan)) => {
                let lvl = |l: Option<QuoteLevel>| {
                    l.map_or("不挂".to_string(), |l| {
                        format!("{:.3}×{:.0}", l.price, l.size)
                    })
                };
                format!("目标 买A {} / 卖A {}", lvl(plan.bid), lvl(plan.ask))
            }
            Some(d) => d.summary(),
            None => "-".into(),
        };
        let age = m.fair.as_ref().map_or("-".into(), |f| {
            format!("{}s", (now - f.as_of).num_seconds())
        });
        info!(
            market = %id,
            old_fair = old_fair,
            fair = new_fair,
            "手动赔率生效：公允 {} → {}，{}（报价年龄 {}）",
            fmt_p(old_fair),
            fmt_p(new_fair),
            target,
            age
        );
    }

    /// 看板发来的操作。返回给人看的结果（成功）或原因（没做）。
    pub fn control(&mut self, action: ControlAction, now: DateTime<Utc>) -> Result<String, String> {
        let known = |e: &Self, id: &str| {
            e.markets
                .contains_key(id)
                .then_some(())
                .ok_or_else(|| format!("没有这场比赛：{id}（不在配置里或没启用）"))
        };
        match action {
            ControlAction::SetSchedule { market, schedule } => {
                known(self, &market)?;
                let new = schedule.to_schedule()?;
                let m = self.markets.get_mut(&market).expect("上面查过");
                let old = m.schedule.clone();
                m.schedule = new.clone();
                m.schedule_overridden = new != m.config_schedule;
                let mm = |d: Duration| d.num_minutes();
                warn!(
                    market = %market,
                    "看板修改了时间安排：开始挂单 {}→{}、谨慎 {}→{}、只减仓 {}→{}、截止 {}→{} 分钟（开赛前），停挂窗口 {} 个",
                    mm(old.open_before),
                    mm(new.open_before),
                    mm(old.caution_before),
                    mm(new.caution_before),
                    mm(old.reduce_only_before),
                    mm(new.reduce_only_before),
                    mm(old.cutoff_before),
                    mm(new.cutoff_before),
                    new.blackouts.len()
                );
                self.persist(now);
                // 马上生效：截止提前了的话，签名过期时间晚于新截止时刻的挂单这一轮就撤
                self.evaluate_all(now);
                Ok(format!(
                    "已保存：开赛前 {} 分钟截止撤单（重启也保持）",
                    mm(new.cutoff_before)
                ))
            }
            ControlAction::ResetSchedule { market } => {
                known(self, &market)?;
                let m = self.markets.get_mut(&market).expect("上面查过");
                m.schedule = m.config_schedule.clone();
                m.schedule_overridden = false;
                warn!(market = %market, "看板恢复了配置里的时间安排");
                self.persist(now);
                self.evaluate_all(now);
                Ok("已恢复配置里的时间安排".into())
            }
            ControlAction::Halt { market, reason } => {
                let all = market.eq_ignore_ascii_case("all");
                if !all {
                    known(self, &market)?;
                }
                let reason = clean_text(&reason, 100);
                let reason = if reason.is_empty() {
                    "看板手动暂停".to_string()
                } else {
                    format!("看板：{reason}")
                };
                self.manual_halt(&market, &reason, now);
                Ok(if all {
                    "已暂停全部比赛，挂单正在撤销".into()
                } else {
                    "已暂停，挂单正在撤销".into()
                })
            }
            ControlAction::Unhalt { market } => {
                known(self, &market)?;
                let m = &self.markets[&market];
                if m.quoter.halted().is_none()
                    && m.quoter.suspect().is_none()
                    && m.unknown_floor == 0.0
                {
                    return Ok("这场没有暂停，不用恢复".into());
                }
                if m.unknown_floor > 0.0 {
                    return Err(
                        "持仓未核实，不能在线恢复：重新部署一次（启动时会从链上重新同步持仓），核对没问题后再恢复"
                            .into(),
                    );
                }
                self.unhalt(&market, now);
                Ok("已恢复，满足条件就会重新挂单".into())
            }
        }
    }

    /// 人工暂停一场（`prematch-mm halt` 或看板）：熔断并落盘，之后要 unhalt 才恢复。
    pub fn manual_halt(&mut self, id: &str, reason: &str, now: DateTime<Utc>) {
        let ids: Vec<MarketId> = if id.eq_ignore_ascii_case("all") {
            self.markets.keys().cloned().collect()
        } else if self.markets.contains_key(id) {
            vec![id.to_string()]
        } else {
            warn!(market = %id, "人工暂停：配置里没有这个市场（或没启用），忽略");
            return;
        };
        for id in ids {
            if let Some(m) = self.markets.get_mut(&id) {
                warn!(market = %id, "人工暂停：{reason}");
                m.quoter.halt(format!("人工暂停：{reason}"));
            }
        }
        self.persist(now);
        self.evaluate_all(now);
    }

    /// 一场比赛的状态摘要（状态日志、测试用）。
    pub fn market_status(&self, m: &MarketState, now: DateTime<Utc>) -> MarketStatus {
        let count = |s: OrderStatus| m.orders.iter().filter(|o| o.status == s).count();
        let side_orders = |side: QuoteSide| -> Vec<RestingOrder> {
            m.orders
                .iter()
                .filter(|o| o.side == side && o.status == OrderStatus::Live)
                .map(|o| RestingOrder {
                    price: o.price,
                    size: o.remaining(),
                    exec: o.exec,
                })
                .collect()
        };
        let secs = |t: DateTime<Utc>| (now - t).num_seconds().max(0);
        let fair = m.last_fused_fair.or(m.fair.as_ref().map(|f| f.p));
        let ref_age = |src: RefSource| {
            m.refs
                .get(&src)
                .filter(|r| r.signal.is_some())
                .and_then(|r| r.alive())
                .map(secs)
        };
        MarketStatus {
            market: m.id.clone(),
            outcome_a: m.cfg.outcome_a.clone(),
            phase: m.phase(now).label(),
            tts_secs: (m.effective_start() - now).num_seconds(),
            decision: m.last_decision.as_ref().map(|d| d.summary()),
            halted: m.quoter.halted().map(String::from),
            fair,
            bids: side_orders(QuoteSide::Bid),
            asks: side_orders(QuoteSide::Ask),
            net: m.position.net(),
            worst_usdt: m.position.worst_case_loss(),
            committed_usdt: m.committed(),
            mark_pnl_usdt: fair.map(|p| m.position.mark(p)),
            realized_usdt: m.position.realized(),
            anchor_age_s: m.fair.as_ref().map(|f| secs(f.as_of)),
            poly_age_s: ref_age(RefSource::Polymarket),
            kalshi_age_s: ref_age(RefSource::Kalshi),
            has_poly: m.cfg.polymarket.is_some(),
            has_kalshi: m.cfg.kalshi.is_some(),
            book_age_s: m.venue_book_at.map(secs),
            live: count(OrderStatus::Live),
            pending: count(OrderStatus::PendingNew),
            cancelling: count(OrderStatus::PendingCancel),
            settling: count(OrderStatus::Settling),
            unknown: count(OrderStatus::Unknown),
        }
    }

    /// 全局资金与风险摘要。
    pub fn global_status(&self) -> GlobalStatus {
        // + 0.0：空求和是 -0.0，日志里会显示成 “-0.00”
        let locked: f64 = self
            .markets
            .values()
            .map(|m| m.buy_collateral())
            .sum::<f64>()
            + 0.0;
        let reserve = self
            .usdt_balance
            .map(|u| u * self.risk_cfg.collateral_reserve);
        GlobalStatus {
            committed_usdt: self.total_committed(),
            max_total_loss_usdt: self.risk_cfg.max_total_loss,
            usdt_balance: self.usdt_balance,
            usdt_locked: locked,
            usdt_reserve: reserve,
            usdt_free: self
                .usdt_balance
                .zip(reserve)
                .map(|(u, r)| (u - r - locked).max(0.0)),
        }
    }

    /// 打印状态（每场一条、再加一条全局），带结构化字段：JSON 日志里可以按
    /// `@market:<id>` 过滤，也能直接按数值字段查。
    pub fn log_status(&self, now: DateTime<Utc>) {
        for m in self.markets.values() {
            let s = self.market_status(m, now);
            let first = |v: &[RestingOrder]| v.first().map(|o| (o.price, o.size));
            info!(
                market = %s.market,
                outcome_a = %s.outcome_a,
                phase = s.phase,
                tts_secs = s.tts_secs,
                halted = s.halted.is_some(),
                fair = s.fair,
                bid = first(&s.bids).map(|x| x.0),
                bid_size = first(&s.bids).map(|x| x.1),
                ask = first(&s.asks).map(|x| x.0),
                ask_size = first(&s.asks).map(|x| x.1),
                net = s.net,
                worst_usdt = s.worst_usdt,
                committed_usdt = s.committed_usdt,
                mark_pnl_usdt = s.mark_pnl_usdt,
                realized_usdt = s.realized_usdt,
                anchor_age_s = s.anchor_age_s,
                poly_age_s = s.poly_age_s,
                kalshi_age_s = s.kalshi_age_s,
                book_age_s = s.book_age_s,
                live = s.live,
                pending = s.pending,
                cancelling = s.cancelling,
                settling = s.settling,
                unknown = s.unknown,
                "{}",
                s.line()
            );
        }
        let g = self.global_status();
        info!(
            committed_usdt = g.committed_usdt,
            max_total_loss_usdt = g.max_total_loss_usdt,
            usdt = g.usdt_balance,
            usdt_locked = g.usdt_locked,
            usdt_reserve = g.usdt_reserve,
            usdt_free = g.usdt_free,
            "{}",
            g.line()
        );
    }

    pub fn status_lines(&self, now: DateTime<Utc>) -> Vec<String> {
        let mut out: Vec<String> = self
            .markets
            .values()
            .map(|m| self.market_status(m, now).line())
            .collect();
        out.push(self.global_status().line());
        out
    }
}

/// 一张在簿挂单（状态行用）。
#[derive(Debug, Clone, PartialEq)]
pub struct RestingOrder {
    pub price: f64,
    pub size: f64,
    pub exec: Execution,
}

/// 一场比赛的状态（`log_status` 的结构化字段 + 一行人读文本）。
#[derive(Debug, Clone, PartialEq)]
pub struct MarketStatus {
    pub market: MarketId,
    pub outcome_a: String,
    pub phase: &'static str,
    pub tts_secs: i64,
    pub decision: Option<String>,
    pub halted: Option<String>,
    pub fair: Option<f64>,
    pub bids: Vec<RestingOrder>,
    pub asks: Vec<RestingOrder>,
    pub net: f64,
    pub worst_usdt: f64,
    pub committed_usdt: f64,
    pub mark_pnl_usdt: Option<f64>,
    pub realized_usdt: f64,
    pub anchor_age_s: Option<i64>,
    pub poly_age_s: Option<i64>,
    pub kalshi_age_s: Option<i64>,
    /// 这场配了 Polymarket / Kalshi（没配的不在状态行里显示）
    pub has_poly: bool,
    pub has_kalshi: bool,
    pub book_age_s: Option<i64>,
    pub live: usize,
    pub pending: usize,
    pub cancelling: usize,
    pub settling: usize,
    pub unknown: usize,
}

impl MarketStatus {
    /// 窄屏友好的一行：最重要的在前，金额带 USDT、仓位带“股”和队名，卖单注明等价的买 B 价。
    /// 例：`[正常 15h14m] MOUZ 公允 0.610 | 实挂 买A 0.58×50 / 卖A 0.65×50(=买B 0.35) | 仓 +0股 MOUZ | 亏 0.00/含挂 29.00 USDT | 源 锚12s Poly3s 簿1s | 单 簿2/待0/撤0/结0/未0`
    pub fn line(&self) -> String {
        let tts = if self.tts_secs >= 0 {
            crate::strategy::schedule::format_duration(Duration::seconds(self.tts_secs))
        } else {
            format!(
                "已开赛 {}",
                crate::strategy::schedule::format_duration(Duration::seconds(-self.tts_secs))
            )
        };
        let order = |label: &str, o: &RestingOrder| match o.exec {
            Execution::BuyB => format!(
                "{label} {:.3}×{:.0}(=买B {:.3})",
                o.price,
                o.size,
                1.0 - o.price
            ),
            Execution::SellB => format!(
                "{label} {:.3}×{:.0}(=卖B {:.3})",
                o.price,
                o.size,
                1.0 - o.price
            ),
            _ => format!("{label} {:.3}×{:.0}", o.price, o.size),
        };
        let mut resting: Vec<String> = self.bids.iter().map(|o| order("买A", o)).collect();
        resting.extend(self.asks.iter().map(|o| order("卖A", o)));
        let resting = if resting.is_empty() {
            "无".to_string()
        } else {
            resting.join(" / ")
        };
        let age = |label: &str, a: Option<i64>| match a {
            Some(s) => format!(
                "{label}{}",
                crate::strategy::schedule::format_duration(Duration::seconds(s))
            ),
            None => format!("{label}-"),
        };
        let mut line = format!(
            "[{} {}] {} {} 公允 {} | 实挂 {} | 仓 {:+.0}股 {} | 亏 {:.2}/含挂 {:.2} USDT | 估值 {} | 源 {}{}{} {} | 单 簿{}/待{}/撤{}/结{}/未{}",
            self.phase,
            tts,
            self.market,
            self.outcome_a,
            self.fair.map_or("-".into(), |p| format!("{p:.3}")),
            resting,
            self.net,
            self.outcome_a,
            self.worst_usdt,
            self.committed_usdt,
            self.mark_pnl_usdt
                .map_or("-".into(), |v| format!("{v:+.2} USDT")),
            age("锚", self.anchor_age_s),
            if self.has_poly {
                format!(" {}", age("Poly", self.poly_age_s))
            } else {
                String::new()
            },
            if self.has_kalshi {
                format!(" {}", age("Kalshi", self.kalshi_age_s))
            } else {
                String::new()
            },
            age("簿", self.book_age_s),
            self.live,
            self.pending,
            self.cancelling,
            self.settling,
            self.unknown,
        );
        if let Some(h) = &self.halted {
            line.push_str(&format!(" | 熔断：{h}"));
        } else if self.live + self.pending == 0
            && let Some(d) = &self.decision
        {
            line.push_str(&format!(" | {d}"));
        }
        line
    }
}

/// 全局资金与风险。
#[derive(Debug, Clone, PartialEq)]
pub struct GlobalStatus {
    pub committed_usdt: f64,
    pub max_total_loss_usdt: f64,
    pub usdt_balance: Option<f64>,
    /// 未成交买单占用的 USDT
    pub usdt_locked: f64,
    /// 按 collateral_reserve 留着不用的部分
    pub usdt_reserve: Option<f64>,
    /// 还能用来挂新买单的：余额 − 保留 − 占用
    pub usdt_free: Option<f64>,
}

impl GlobalStatus {
    pub fn line(&self) -> String {
        let usdt = match (self.usdt_balance, self.usdt_reserve, self.usdt_free) {
            (Some(u), Some(r), Some(f)) => format!(
                " | USDT 余额 {u:.2} | 挂单占 {:.2} | 可用 {f:.2}（保留 {r:.2}）",
                self.usdt_locked
            ),
            _ => String::new(),
        };
        format!(
            "全局：已承诺最坏亏损 {:.2} / 上限 {:.2} USDT{usdt}",
            self.committed_usdt, self.max_total_loss_usdt
        )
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

    /// 默认的 engine.poly_max_age
    const STALE: Duration = Duration::seconds(30);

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
                engine: Engine::new(&cfg, tx, vec![refresh.clone()], now).unwrap(),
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
            changed_at: None,
            confirmed_at: None,
        }
    }

    fn odds_for(market: &str, now: DateTime<Utc>, a: f64, b: f64) -> Event {
        Event::Odds {
            market: market.into(),
            source: "odds_api".into(),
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
            source: RefSource::Polymarket,
            signal: book.signal(0.03, 50.0),
            top: book.top(),
        }
    }

    /// 某个来源的参考盘口（bid / ask 各 size 股）。
    fn reference_from(
        source: RefSource,
        now: DateTime<Utc>,
        bid: f64,
        ask: f64,
        size: f64,
    ) -> Event {
        let mut book = L2Book::new();
        book.replace([(bid, size)], [(ask, size)], now);
        Event::Reference {
            market: "m".into(),
            source,
            signal: book.signal(0.03, 50.0),
            top: book.top(),
        }
    }

    fn approx(a: Option<f64>, b: f64) -> bool {
        a.is_some_and(|x| (x - b).abs() < 1e-9)
    }

    /// USDT 很少、手上有 B：改成卖出持仓的那张单挂上后要留在簿上，不能下一轮就撤、20 秒后再挂
    #[test]
    fn a_sell_of_held_shares_when_short_of_usdt_stays_on_the_book() {
        let cfg = CFG_LIVE
            .replace("[engine]\n", "[engine]\nallow_sell_inventory = true\n")
            .replace(
                "settlement_verified = true\n",
                "settlement_verified = true\ninitial_position = { a = 0.0, b = 7.0, cost = 3.5 }\n",
            );
        let t0 = start() - Duration::hours(5);
        let mut l = Live::without_balance(&cfg, t0);
        l.e.handle(Event::Collateral { usdt: 4.0 }, t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        let (mut places, mut cancels) = (0, 0);
        let mut t = t0;
        while t < t0 + Duration::seconds(90) {
            for c in l.cmds() {
                match c {
                    VenueCommand::Place { client_id, .. } => {
                        places += 1;
                        l.exec(
                            ExecReport::Accepted {
                                market: "m".into(),
                                client_id,
                                venue_id: format!("v{client_id}"),
                            },
                            t,
                        );
                    }
                    VenueCommand::Cancel { client_id, .. } => {
                        cancels += 1;
                        l.exec(
                            ExecReport::Cancelled {
                                market: "m".into(),
                                client_id,
                            },
                            t,
                        );
                    }
                    _ => {}
                }
            }
            t += Duration::seconds(1);
            l.e.handle(Event::Tick, t);
        }
        assert!(places >= 1, "应当挂出卖出持仓的单");
        assert!(
            places <= 2 && cancels <= 1,
            "挂了 {places} 次、撤了 {cancels} 次：在反复挂撤"
        );
    }

    /// 25 秒后才确认接单：这一侧的拒单退避要等它在簿上活过 20 秒才清，不是一确认就清
    #[test]
    fn a_late_acceptance_does_not_clear_the_reject_backoff_at_once() {
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(CFG_LIVE, t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        let placed: Vec<(u64, QuoteSide)> = l
            .cmds()
            .iter()
            .filter_map(|c| match c {
                VenueCommand::Place {
                    client_id, side, ..
                } => Some((*client_id, *side)),
                _ => None,
            })
            .collect();
        let side = placed[0].1;
        l.e.markets
            .get_mut("m")
            .unwrap()
            .reject_backoff
            .insert(side, (t0, 1));
        // 两张单都是 25 秒后才确认接单（确认超时之前）
        let t1 = t0 + Duration::seconds(25);
        for (cid, _) in &placed {
            l.exec(
                ExecReport::Accepted {
                    market: "m".into(),
                    client_id: *cid,
                    venue_id: format!("v{cid}"),
                },
                t1,
            );
        }
        l.e.handle(Event::Tick, t1 + Duration::seconds(1));
        assert!(
            l.m().reject_backoff.contains_key(&side),
            "刚确认接单就清了退避"
        );
        l.e.handle(Event::Tick, t1 + Duration::seconds(BACKOFF_CLEAR_SECS + 1));
        assert!(!l.m().reject_backoff.contains_key(&side));
    }

    /// 看板上的“配了 Kalshi”：[kalshi] 关着的话不算（不会拉 Kalshi 行情）
    #[test]
    fn kalshi_is_shown_as_configured_only_when_it_will_be_used() {
        let t0 = start() - Duration::hours(5);
        let with = |enabled: bool| {
            let cfg = format!(
                "{}\n[markets.kalshi]\nevent = \"KXCS2GAME-26DEC09ABC\"\n\n[kalshi]\nenabled = {enabled}\n",
                CFG.trim_end()
            );
            let h = Harness::new(&cfg, t0);
            h.engine.snapshot(t0).markets[0].kalshi_configured
        };
        assert!(with(true));
        assert!(!with(false));
    }

    /// 模拟盘按参考盘口撮合时只用引擎收下的帧：乱序、未来时间、参考市场不可用的都不算
    #[test]
    fn paper_fills_only_use_reference_frames_the_engine_accepts() {
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        let sig = |ev: &Event| match ev {
            Event::Reference { signal, .. } => *signal,
            _ => unreachable!(),
        };
        let accepts = |h: &Harness, ev: &Event, now| {
            h.engine
                .accepts_reference("m", RefSource::Polymarket, sig(ev).as_ref(), now)
        };
        let first = reference(t0, 0.49, 0.51, 1000.0);
        assert!(accepts(&h, &first, t0));
        h.send(first, t0);
        let t1 = t0 + Duration::seconds(5);
        assert!(accepts(&h, &reference(t1, 0.49, 0.51, 1000.0), t1));
        // 比上一帧旧
        let old = reference(t0 - Duration::seconds(1), 0.30, 0.31, 1000.0);
        assert!(!accepts(&h, &old, t1));
        // 时间在未来
        let future = reference(t1 + Duration::minutes(5), 0.30, 0.31, 1000.0);
        assert!(!accepts(&h, &future, t1));
        // 参考市场标记不可用（例如已停止接单）
        h.send(
            Event::ReferenceStatus {
                source: RefSource::Polymarket,
                market: "m".into(),
                usable: false,
                reason: "closed".into(),
            },
            t1,
        );
        assert!(!accepts(&h, &reference(t1, 0.49, 0.51, 1000.0), t1));
        assert!(
            !h.engine
                .accepts_reference("other", RefSource::Polymarket, None, t1)
        );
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
        /// 默认已读到一个很大的 USDT 余额（实盘没有余额不挂单）；关心余额的测试自己再发。
        fn new(cfg: &str, now: DateTime<Utc>) -> Self {
            let mut l = Self::without_balance(cfg, now);
            l.e.handle(Event::Collateral { usdt: 1e9 }, now);
            l
        }
        fn without_balance(cfg: &str, now: DateTime<Utc>) -> Self {
            let cfg = AppConfig::parse(cfg).unwrap();
            let (tx, rx) = mpsc::unbounded_channel();
            Self {
                e: Engine::new(&cfg, tx, vec![], now).unwrap(),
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

    /// 买入成交已经从余额里扣了钱：紧接着从落后节点读到的旧余额（更高）不能把它加回去；
    /// 过了宽限期照常采用读数，更低的读数随时采用
    #[test]
    fn a_stale_balance_read_right_after_a_buy_fill_does_not_refund_it() {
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
        let after_fill = 1000.0 - price * size;
        let usdt = |l: &Live, t| l.e.snapshot(t).usdt_balance.unwrap();
        // 落后节点：还是成交前的 1000
        let t = t0 + Duration::seconds(10);
        l.e.handle(Event::Collateral { usdt: 1000.0 }, t);
        assert!((usdt(&l, t) - after_fill).abs() < 1e-9, "{}", usdt(&l, t));
        // 更低的读数照常采用
        l.e.handle(
            Event::Collateral {
                usdt: after_fill - 5.0,
            },
            t,
        );
        assert!((usdt(&l, t) - (after_fill - 5.0)).abs() < 1e-9);
        // 宽限期过后：采用读数（例如充值了）
        let t = t0 + Duration::seconds(USDT_FILL_GRACE_SECS + 1);
        l.e.handle(Event::Collateral { usdt: 1200.0 }, t);
        assert!((usdt(&l, t) - 1200.0).abs() < 1e-9);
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

    /// 卖出持仓的单挂上去之后，不会因为“锁住了自己要卖的持仓”被判成超额而撤掉重挂
    #[test]
    fn inventory_sell_order_is_not_squeezed_by_its_own_lock() {
        let cfg = CFG_LIVE
            .replace("[engine]\n", "[engine]\nallow_sell_inventory = true\n")
            .replace(
                "settlement_verified = true\n",
                "settlement_verified = true\ninitial_position = { a = 60.0, b = 0.0, cost = 28.0 }\n",
            );
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(&cfg, t0);
        l.e.handle(Event::Collateral { usdt: 0.0 }, t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        let placed = l.accept_all(t0);
        // 60 股里卖 50 股（一张单的标准数量），剩 10 股不够再挂一张
        assert!(
            matches!(
                placed.as_slice(),
                [VenueCommand::Place { exec: Execution::SellA, size, .. }] if *size == 50.0
            ),
            "{placed:?}"
        );
        for i in 1..=5 {
            l.e.handle(Event::Tick, t0 + Duration::seconds(i));
            let cmds = l.cmds();
            assert!(cmds.is_empty(), "第 {i} 次评估不应撤单重挂：{cmds:?}");
        }
        assert_eq!(l.m().orders.len(), 1);
    }

    /// 刚撤掉的单在结算宽限期内仍可能成交：本市场自己的下一张单也要让出这部分额度，
    /// 新旧两张都成交也不超过单场上限
    #[test]
    fn replacement_orders_leave_room_for_cancelled_ones_that_may_still_fill() {
        let cfg = format!("{CFG_LIVE}\n[risk]\nmax_event_loss = 30.0\n");
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(&cfg, t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        let first = l.accept_all(t0);
        assert_eq!(first.len(), 2, "{first:?}");
        assert!(l.m().committed() <= 30.0 + 1e-9);
        // 赔率变了 → 两边改价：旧单撤掉（进入结算宽限），马上挂新单
        let t1 = t0 + Duration::seconds(5);
        l.e.handle(odds(t1, 1.80, 2.10), t1);
        let cancels: Vec<u64> = l
            .cmds()
            .iter()
            .filter_map(|c| match c {
                VenueCommand::Cancel { client_id, .. } => Some(*client_id),
                _ => None,
            })
            .collect();
        assert_eq!(cancels.len(), 2, "两边都应改价");
        for client_id in cancels {
            l.exec(
                ExecReport::Cancelled {
                    market: "m".into(),
                    client_id,
                },
                t1,
            );
        }
        l.e.handle(Event::Tick, t1);
        let second = l.accept_all(t1);
        // 新单只用剩下的额度（旧单 50 股可能已成交）：挂得出来，但明显小于标准的 50 股
        let sizes: Vec<f64> = second
            .iter()
            .filter_map(|c| match c {
                VenueCommand::Place { size, .. } => Some(*size),
                _ => None,
            })
            .collect();
        assert!(!sizes.is_empty(), "剩余额度内仍应报价");
        assert!(sizes.iter().all(|s| *s < 20.0), "{sizes:?}");
        assert!(
            l.m().committed() <= 30.0 + 1e-9,
            "旧单 + 新单的最坏亏损 {} 超过单场上限",
            l.m().committed()
        );
        // 宽限期过后旧单的占用释放，恢复标准数量，全程不超限
        for i in 0..6 {
            let t = t1 + Duration::seconds(21 + i);
            l.e.handle(Event::Tick, t);
            for c in l.accept_all(t) {
                if let VenueCommand::Cancel { client_id, .. } = c {
                    l.exec(
                        ExecReport::Cancelled {
                            market: "m".into(),
                            client_id,
                        },
                        t,
                    );
                }
            }
            assert!(l.m().committed() <= 30.0 + 1e-9, "{}", l.m().committed());
        }
    }

    /// 撤单确认后马上改价重挂：撤掉的买单在结算宽限期内仍可能成交、钱可能已经花了，
    /// 本市场的新单也要让出这部分 USDT（以前只有别的市场让，本市场照挂满：合计接近余额的两倍）
    #[test]
    fn cancelled_buys_that_may_still_fill_hold_their_own_markets_usdt() {
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(CFG_LIVE, t0);
        l.e.handle(Event::Collateral { usdt: 50.0 }, t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        let first = l.accept_all(t0);
        assert_eq!(first.len(), 2, "{first:?}");
        let room = 50.0 * 0.98;
        assert!(l.m().buy_collateral() <= room + 1e-9);
        let t1 = t0 + Duration::seconds(5);
        l.e.handle(odds(t1, 1.80, 2.10), t1);
        for c in l.cmds() {
            if let VenueCommand::Cancel { client_id, .. } = c {
                l.exec(
                    ExecReport::Cancelled {
                        market: "m".into(),
                        client_id,
                    },
                    t1,
                );
            }
        }
        l.e.handle(Event::Tick, t1);
        l.accept_all(t1);
        assert!(
            l.m().buy_collateral() <= room + 1e-9,
            "撤掉的旧单 + 新单占用 {} USDT，超过可用的 {room}",
            l.m().buy_collateral()
        );
        // 宽限期过后旧单的占用释放，恢复报价，全程不超出余额
        for i in 0..6 {
            let t = t1 + Duration::seconds(21 + i);
            l.e.handle(Event::Tick, t);
            for c in l.accept_all(t) {
                if let VenueCommand::Cancel { client_id, .. } = c {
                    l.exec(
                        ExecReport::Cancelled {
                            market: "m".into(),
                            client_id,
                        },
                        t,
                    );
                }
            }
            assert!(
                l.m().buy_collateral() <= room + 1e-9,
                "{}",
                l.m().buy_collateral()
            );
        }
        assert!(
            l.m().orders.iter().any(|o| o.side == QuoteSide::Bid),
            "宽限期过后应恢复报价"
        );
    }

    /// 刚撤掉、仍可能成交的卖单占着那些股：同一批股不能马上再挂一张卖单（两张都成交就卖了两次）
    #[test]
    fn shares_in_a_cancelled_sell_are_not_offered_again_during_the_grace() {
        let cfg = CFG_LIVE
            .replace("[engine]\n", "[engine]\nallow_sell_inventory = true\n")
            .replace(
                "settlement_verified = true\n",
                "settlement_verified = true\ninitial_position = { a = 50.0, b = 0.0, cost = 25.0 }\n",
            );
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(&cfg, t0);
        l.e.handle(Event::Collateral { usdt: 0.0 }, t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        let first = l.accept_all(t0);
        assert!(
            matches!(
                first.as_slice(),
                [VenueCommand::Place {
                    exec: Execution::SellA,
                    ..
                }]
            ),
            "{first:?}"
        );
        // 改价：卖单撤掉（50 股可能已经卖出去了），宽限期内不再挂卖这批股的单
        let t1 = t0 + Duration::seconds(5);
        l.e.handle(odds(t1, 1.80, 2.10), t1);
        for c in l.cmds() {
            if let VenueCommand::Cancel { client_id, .. } = c {
                l.exec(
                    ExecReport::Cancelled {
                        market: "m".into(),
                        client_id,
                    },
                    t1,
                );
            }
        }
        l.e.handle(Event::Tick, t1);
        let again = l.accept_all(t1);
        assert!(
            !again.iter().any(|c| matches!(
                c,
                VenueCommand::Place {
                    exec: Execution::SellA,
                    ..
                }
            )),
            "宽限期内又挂了一张卖同一批股的单：{again:?}"
        );
        // 宽限期过后照常卖
        let t2 = t1 + Duration::seconds(21);
        l.e.handle(Event::Tick, t2);
        let later = l.accept_all(t2);
        assert!(
            later.iter().any(|c| matches!(
                c,
                VenueCommand::Place {
                    exec: Execution::SellA,
                    ..
                }
            )),
            "{later:?}"
        );
    }

    /// 执行通道异常（Fault）：真实持仓不确定，按单场上限占住全局额度，其他市场马上收缩
    #[test]
    fn execution_fault_reserves_the_event_limit_and_shrinks_other_markets() {
        let cfg = format!(
            "{CFG_LIVE}\n[[markets]]\nid = \"m2\"\nsport = \"cs2\"\nschedule = \"esports\"\nstart_time = \"2030-01-01T12:00:00Z\"\noutcome_a = \"C\"\noutcome_b = \"D\"\nsettlement_verified = true\n[markets.predict]\nmarket_id = \"124\"\ntoken_a = \"333\"\ntoken_b = \"444\"\n\n[risk]\nmax_event_loss = 100.0\nmax_total_loss = 110.0\n"
        );
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(&cfg, t0);
        l.e.handle(odds_for("m2", t0, 1.95, 1.95), t0);
        l.cmds();
        assert!(l.e.markets["m2"].committed() > 20.0);
        l.exec(
            ExecReport::Fault {
                market: "m".into(),
                reason: "已撮合的单迟迟不结算".into(),
            },
            t0 + Duration::seconds(1),
        );
        assert!(l.m().quoter.halted().is_some());
        assert_eq!(l.m().committed(), 100.0, "敞口未知：按单场上限占住");
        // 其他市场立刻重新评估：总额度只剩 10
        let shrink = l.cmds();
        assert!(
            shrink
                .iter()
                .any(|c| matches!(c, VenueCommand::Cancel { .. })),
            "其他市场没有收缩：{shrink:?}"
        );
        // 重启后也保持（写进状态的“持仓未核实”）
        let snap = l.e.state_snapshot(t0 + Duration::seconds(2));
        assert!(snap.markets["m"].unknown_exposure);
    }

    /// 实盘 dry-run：订单只签名不发送，不会有链上 USDT 余额，也要照常报价（打印签名后的请求）
    #[test]
    fn live_dry_run_quotes_without_waiting_for_a_usdt_balance() {
        let t0 = start() - Duration::hours(5);
        let mut l = Live::without_balance(CFG_LIVE, t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        assert!(l.cmds().is_empty(), "真实实盘：没读到余额不挂单");
        let mut d = Live::without_balance(CFG_LIVE, t0);
        d.e.set_dry_run();
        d.e.handle(odds(t0, 1.95, 1.95), t0);
        let placed = d.cmds();
        assert_eq!(
            placed
                .iter()
                .filter(|c| matches!(c, VenueCommand::Place { .. }))
                .count(),
            2,
            "{placed:?}"
        );
    }

    /// 赔率和参考市场同时大幅变动（突发消息）：确认价要过半个窗口才跟上，不能因此把锚定时刻的
    /// 参考价当成旧价——那会算出一大笔“偏差”（30 秒后熔断）或“漂移”（撤单 15 分钟）
    #[test]
    fn bookmaker_and_reference_moving_together_is_neither_drift_nor_mismatch() {
        for (a, b, label) in [(1.55, 2.53, "12¢"), (1.84, 2.08, "4¢")] {
            let t0 = start() - Duration::hours(5);
            let mut h = Harness::new(CFG, t0);
            idle_with_reference(&mut h, t0, t0 + Duration::seconds(15), 0.49, 0.51);
            let t1 = t0 + Duration::seconds(20);
            h.send(odds(t1, 1.95, 1.95), t1);
            assert!(h.quotes().0.is_some());
            // 参考市场一直有数据，直到同一时刻赔率变了、参考市场也到了新价位
            let t2 = t1 + Duration::seconds(30);
            idle_with_reference(&mut h, t1, t2 - Duration::seconds(5), 0.49, 0.51);
            h.send(odds(t2, a, b), t2);
            let fair = h.market().fair.as_ref().unwrap().p;
            let mid = (fair * 100.0).round() / 100.0;
            idle_with_reference(
                &mut h,
                t2,
                t2 + Duration::seconds(60),
                mid - 0.01,
                mid + 0.01,
            );
            let m = h.market();
            assert!(
                m.quoter.halted().is_none(),
                "{label}：误熔断 {:?}",
                m.quoter.halted()
            );
            assert!(
                m.quoter.suspect().is_none(),
                "{label}：{:?}",
                m.quoter.suspect()
            );
            assert!(
                h.quotes().0.is_some(),
                "{label}：一分钟后仍不报价：{:?}",
                m.last_decision
            );
        }
    }

    /// 赔率的读数时间比现在晚一点（时钟误差内）：锚定时刻不能在未来，否则漂移基准会一直
    /// 跟着参考市场走，期间参考市场怎么动都算不出漂移
    #[test]
    fn anchor_time_is_never_in_the_future() {
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        h.send(odds(t0 + Duration::seconds(50), 1.95, 1.95), t0);
        assert_eq!(h.market().anchor_ref_time, Some(t0));
    }

    /// 持仓未核实的市场不能在线解除：重启（持仓从链上重新同步）之后才能解除
    #[test]
    fn unknown_exposure_needs_a_chain_resync_before_unhalt() {
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(CFG_LIVE, t0);
        l.e.handle(
            Event::Halt {
                market: Some("m".into()),
                reason: "无法归因的成交".into(),
                unknown_exposure: true,
            },
            t0,
        );
        let limit = l.e.risk_cfg.max_event_loss;
        assert_eq!(l.m().committed(), limit);
        // 在线解除：拒绝，额度继续占着
        l.e.unhalt("m", t0 + Duration::seconds(1));
        assert!(l.m().quoter.halted().is_some(), "持仓未核实就恢复了报价");
        assert_eq!(l.m().committed(), limit);
        // 重启后从链上读到持仓（数量和成本都对得上）：敞口不再未知，熔断还在，这时可以解除
        l.e.handle(
            Event::PositionSync {
                market: "m".into(),
                a: 0.0,
                b: 0.0,
                cost_a: 0.0,
                cost_b: 0.0,
            },
            t0 + Duration::seconds(2),
        );
        assert!(l.m().quoter.halted().is_some());
        assert_eq!(l.m().committed(), 0.0);
        l.e.unhalt("m", t0 + Duration::seconds(3));
        assert!(l.m().quoter.halted().is_none());
    }

    /// 重启时链上持仓和记录对不上：不记假亏损（以前按 0 价卖出记亏，超过上限后这个市场再也
    /// 挂不了单，解除熔断也没用），按链上重建、熔断等人核对；核对后解除就能照常报价
    #[test]
    fn changed_position_after_restart_halts_for_review_without_fake_losses() {
        let cfg = format!("{CFG_LIVE}\n[risk]\nmax_event_loss = 30.0\n");
        let path = tmp_state("changed");
        let t0 = start() - Duration::hours(5);
        let mut prev = Position::default();
        prev.apply(Execution::BuyA, 0.5, 100.0, 0.0);
        let mut saved = SavedState::default();
        saved.markets.insert(
            "m".into(),
            SavedMarket {
                position: prev,
                ..Default::default()
            },
        );
        let (mut store, _) = StateStore::open(path.clone(), "live").unwrap();
        store.save(&saved, t0).unwrap();
        let mut l = Live::new(&cfg, t0);
        with_store(&mut l.e, &path, "live", t0);
        // 停机期间 100 股都卖掉了（其实是赚钱卖的，程序不知道）
        l.e.handle(
            Event::PositionSync {
                market: "m".into(),
                a: 0.0,
                b: 0.0,
                cost_a: 0.0,
                cost_b: 0.0,
            },
            t0,
        );
        let why = l.m().quoter.halted().unwrap_or_default().to_string();
        assert!(why.contains("停机期间持仓变了"), "{why}");
        assert!(l.m().position.realized().abs() < 1e-9, "记了一笔假亏损");
        // 核对后解除：照常报价
        l.e.unhalt("m", t0 + Duration::seconds(1));
        l.cmds();
        l.e.handle(
            odds(t0 + Duration::seconds(2), 1.95, 1.95),
            t0 + Duration::seconds(2),
        );
        let placed = l.cmds();
        assert!(
            placed
                .iter()
                .any(|c| matches!(c, VenueCommand::Place { .. })),
            "解除后挂不了单：{:?}",
            l.m().last_decision
        );
    }

    /// 交易所接单后又取消（venue_*）：它在簿上待过，取消前撮合的成交晚到时要记到它头上，
    /// 不能当成“无法归因的成交”熔断整个市场
    #[test]
    fn late_fill_of_an_order_the_exchange_cancelled_is_still_attributed() {
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(CFG_LIVE, t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        let (cid, price) = l
            .accept_all(t0)
            .iter()
            .find_map(|c| match c {
                VenueCommand::Place {
                    client_id,
                    price,
                    exec: Execution::BuyA,
                    ..
                } => Some((*client_id, *price)),
                _ => None,
            })
            .unwrap();
        let t1 = t0 + Duration::seconds(5);
        l.exec(
            ExecReport::Rejected {
                market: "m".into(),
                client_id: cid,
                reason: "venue_cancelled: 交易所接单后又取消".into(),
            },
            t1,
        );
        l.exec(
            ExecReport::Fill {
                market: "m".into(),
                client_id: cid,
                fill_id: "late".into(),
                price,
                shares: 10.0,
                fee: 0.0,
                ts: t1,
            },
            t1 + Duration::seconds(5),
        );
        assert!(
            l.m().quoter.halted().is_none(),
            "{:?}",
            l.m().quoter.halted()
        );
        assert!((l.m().position.a - 10.0).abs() < 1e-9);
    }

    /// 执行通道看不到自己的挂单（拉取一直失败）：所有市场暂停报价，恢复后再报
    #[test]
    fn venue_health_pauses_and_resumes_quoting() {
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(CFG_LIVE, t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        let placed = l.accept_all(t0);
        assert_eq!(placed.len(), 2);
        let t1 = t0 + Duration::seconds(1);
        l.e.handle(
            Event::VenueHealth {
                healthy: false,
                reason: "拉不到自己的挂单".into(),
            },
            t1,
        );
        let mut cancelled = 0;
        for c in l.cmds() {
            if let VenueCommand::Cancel { client_id, .. } = c {
                cancelled += 1;
                l.exec(
                    ExecReport::Cancelled {
                        market: "m".into(),
                        client_id,
                    },
                    t1,
                );
            }
        }
        assert_eq!(cancelled, 2);
        l.e.handle(Event::Tick, t1 + Duration::seconds(1));
        assert!(l.cmds().is_empty(), "暂停期间又挂了单");
        l.e.handle(
            Event::VenueHealth {
                healthy: true,
                reason: String::new(),
            },
            t1 + Duration::seconds(30),
        );
        let resumed = l.cmds();
        assert!(
            resumed
                .iter()
                .any(|c| matches!(c, VenueCommand::Place { .. })),
            "{resumed:?}"
        );
    }

    /// 同一轮里既有解除又有暂停：暂停要赢
    #[test]
    fn halt_and_unhalt_in_the_same_round_end_halted() {
        let path = tmp_state("order");
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        with_store(&mut h.engine, &path, "paper", t0);
        crate::state::request_halt(&path, &["m".into()], "紧急").unwrap();
        crate::state::request_unhalt(&path, &["m".into()]).unwrap();
        h.send(Event::Tick, t0 + Duration::seconds(10));
        assert!(
            h.market().quoter.halted().is_some(),
            "暂停被同一轮的解除抵消了"
        );
        // 重启时读到的也一样
        let path2 = tmp_state("order2");
        let (store, _) = StateStore::open(path2.clone(), "paper").unwrap();
        drop(store);
        crate::state::request_unhalt(&path2, &["m".into()]).unwrap();
        crate::state::request_halt(&path2, &["m".into()], "紧急").unwrap();
        let mut h2 = Harness::new(CFG, t0);
        with_store(&mut h2.engine, &path2, "paper", t0);
        assert!(h2.market().quoter.halted().is_some());
    }

    /// initial_position 的成本记成持仓成本：已实现盈亏从 0 起算，两种结果下的盈亏不变
    #[test]
    fn initial_position_cost_is_basis_not_a_realized_loss() {
        let cfg = CFG.replace(
            "settlement_verified = true\n",
            "settlement_verified = true\ninitial_position = { a = 30.0, b = 20.0, cost = 24.0 }\n",
        );
        let h = Harness::new(&cfg, start() - Duration::hours(5));
        let p = &h.engine.markets["m"].position;
        assert!(p.realized().abs() < 1e-9, "{}", p.realized());
        assert!((p.pnl_if_a_wins() - 6.0).abs() < 1e-9);
        assert!((p.pnl_if_b_wins() + 4.0).abs() < 1e-9);
        assert!((p.basis_a + p.basis_b - 24.0).abs() < 1e-9);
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
            changed_at: None,
            confirmed_at: None,
            ..quote("pinnacle", 1.95, 1.95, t0 + Duration::hours(8))
        };
        h.send(
            Event::Odds {
                market: "m".into(),
                source: crate::feeds::manual::SOURCE.into(),
                quotes: vec![future],
            },
            t0,
        );
        assert!(h.market().fair.is_none(), "未来 8 小时的报价不能当成新报价");
        let manual = |a: f64, b: f64, at| Event::Odds {
            market: "m".into(),
            source: crate::feeds::manual::SOURCE.into(),
            quotes: vec![BookQuote {
                source: crate::feeds::manual::SOURCE.into(),
                changed_at: None,
                confirmed_at: None,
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

    /// 比赛等级信息到了、深度要求变严，而参考盘口一直没变（只有心跳）：
    /// 现在不合格的盘口不能继续算“观察到”，确认价不能一直沿用
    #[test]
    fn a_stricter_depth_rule_stops_confirming_a_static_book() {
        let cfg = format!("{CFG}\n[selection.tier_quoter.4]\npoly_min_depth = 5000\n");
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(&cfg, t0);
        idle_with_reference(&mut h, t0, t0 + Duration::seconds(15), 0.49, 0.51);
        let observing = |h: &Harness| {
            h.market().refs[&RefSource::Polymarket]
                .confirm
                .is_observing()
        };
        assert!(observing(&h));
        let t1 = t0 + Duration::seconds(16);
        h.send(meta(Some(4), "Some Cup"), t1);
        let mut t = t1;
        while t < t1 + Duration::seconds(60) {
            t += Duration::seconds(5);
            h.send(
                Event::ReferenceAlive {
                    market: "m".into(),
                    source: RefSource::Polymarket,
                },
                t,
            );
            h.send(Event::Tick, t);
        }
        assert!(!observing(&h), "不合格的盘口还在算观察");
        let st = &h.market().refs[&RefSource::Polymarket];
        assert_eq!(st.confirm.value(t), None);
    }

    /// ignore_tier_rules：这场不受等级规则约束，等级对应的报价参数也不套用
    #[test]
    fn ignore_tier_rules_also_skips_tier_quoter_overrides() {
        let cfg = CFG.replace(
            "settlement_verified = true\n",
            "settlement_verified = true\nignore_tier_rules = true\n",
        ) + "\n[selection.tier_quoter.1]\nbase_size = 80\n";
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(&cfg, t0);
        let before = h.market().quoter.cfg.base_size;
        h.send(meta(Some(1), "Major"), t0);
        assert_eq!(h.market().quoter.cfg.base_size, before);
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

    /// OddsPapi 风格的报价：拉取时间是 `now`，数据源最后一次看到这个盘口有变化是 `seen`。
    fn polled_odds(now: DateTime<Utc>, seen: DateTime<Utc>, a: f64, b: f64) -> Event {
        let q = |book: &str, a: f64, b: f64| BookQuote {
            bookmaker: book.into(),
            odds: vec![a, b],
            as_of: now,
            source: crate::feeds::oddspapi::SOURCE.into(),
            changed_at: Some(seen),
            confirmed_at: Some(seen),
        };
        Event::Odds {
            market: "m".into(),
            source: crate::feeds::oddspapi::SOURCE.into(),
            quotes: vec![q("pinnacle", a, b), q("betfair-ex", a + 0.01, b + 0.02)],
        }
    }

    /// 参考市场大幅移动后，赔率每分钟原样到达，持续 20 分钟。返回最后的时间。
    fn hold_unchanged(
        h: &mut Harness,
        from: DateTime<Utc>,
        odds_at: impl Fn(DateTime<Utc>) -> Event,
    ) -> DateTime<Utc> {
        let mut t = from;
        for _ in 0..20 {
            t += Duration::minutes(1);
            h.send(odds_at(t), t);
            h.send(reference(t, 0.53, 0.55, 1000.0), t);
            h.send(Event::Tick, t);
        }
        t
    }

    /// 审查意见：OddsPapi 的报价时间是拉取时间，它的采集悄悄停了（没标断线）时旧价每次都显得
    /// 刚确认过。漂移基准的定期重置（drift_rebase_after，15 分钟）必须按数据源真的又看到这个
    /// 盘口的时间算，否则参考市场因为突发消息走开 15 分钟后，我们就按卡住的旧价恢复挂单
    #[test]
    fn a_silently_stalled_polled_feed_does_not_lift_drift_protection() {
        let t0 = start() - Duration::hours(5);
        let seen = t0 - Duration::minutes(10);
        let mut h = Harness::new(CFG, t0);
        h.send(reference(t0, 0.49, 0.51, 1000.0), t0);
        h.send(polled_odds(t0, seen, 1.95, 1.95), t0);
        assert!(h.quotes().0.is_some());
        // 突发消息：参考市场涨 4¢ → 撤单
        let t1 = t0 + Duration::seconds(30);
        h.send(reference(t1, 0.53, 0.55, 1000.0), t1);
        assert_eq!(h.quotes(), (None, None));
        // 之后 20 分钟，每次拉取都是同样的价格、OddsPapi 也没再看到任何变化：一直不挂
        hold_unchanged(&mut h, t1, |t| polled_odds(t, seen, 1.95, 1.95));
        assert_eq!(h.quotes(), (None, None), "{:?}", h.market().last_decision);

        // 对照：OddsPapi 一直在看到这个盘口的变化（例如限额在调整），价格就是没变——
        // 公司确实在维护这个价，15 分钟后按规则重新以它为基准
        let mut h = Harness::new(CFG, t0);
        h.send(reference(t0, 0.49, 0.51, 1000.0), t0);
        h.send(polled_odds(t0, seen, 1.95, 1.95), t0);
        h.send(reference(t1, 0.53, 0.55, 1000.0), t1);
        let end = hold_unchanged(&mut h, t1, |t| polled_odds(t, t, 1.95, 1.95));
        h.send(Event::Tick, end + Duration::seconds(61));
        assert!(h.quotes().0.is_some(), "{:?}", h.market().last_decision);

        // 对照：The Odds API 的 last_update 本来就是“又看到这个价”的时间，行为不变
        let mut h = Harness::new(CFG, t0);
        h.send(reference(t0, 0.49, 0.51, 1000.0), t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        h.send(reference(t1, 0.53, 0.55, 1000.0), t1);
        let end = hold_unchanged(&mut h, t1, |t| odds(t, 1.95, 1.95));
        h.send(Event::Tick, end + Duration::seconds(61));
        assert!(h.quotes().0.is_some(), "{:?}", h.market().last_decision);
    }

    /// 同样的赔率，电竞那场只用 Pinnacle 定价（Betfair 只做校验），足球那场两家都是锚
    #[test]
    fn each_market_prices_with_its_own_sport_consensus() {
        let cfg = format!(
            "{CFG}\n[[markets]]\nid = \"s\"\nsport = \"soccer_epl\"\nschedule = \"esports\"\nstart_time = \"2030-01-01T12:00:00Z\"\noutcome_a = \"A\"\noutcome_b = \"B\"\nsettlement_verified = true\n\n[consensus_by_sport.esports]\nanchors = [\"pinnacle\"]\n\n[consensus_by_sport.soccer]\nanchors = [\"pinnacle\", \"betfair-ex\"]\n"
        );
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(&cfg, t0);
        for id in ["m", "s"] {
            let q = |book: &str, a: f64, b: f64| BookQuote {
                bookmaker: book.into(),
                odds: vec![a, b],
                as_of: t0,
                source: "odds_api".into(),
                changed_at: None,
                confirmed_at: None,
            };
            h.send(
                Event::Odds {
                    market: id.into(),
                    source: "odds_api".into(),
                    quotes: vec![q("pinnacle", 1.95, 1.95), q("betfair-ex", 1.84, 2.08)],
                },
                t0,
            );
        }
        let p = |id: &str| h.engine.markets[id].fair.as_ref().unwrap().p;
        assert!((p("m") - 0.5).abs() < 1e-9, "电竞只用 Pinnacle：{}", p("m"));
        assert!(p("s") > 0.51, "足球两家都是锚：{}", p("s"));
    }

    /// 足球时间表：首发名单窗口里不挂单（之前挂的撤掉），窗口过后接着挂
    #[test]
    fn the_soccer_lineup_window_pauses_quoting() {
        let cfg = CFG.replace("schedule = \"esports\"", "schedule = \"soccer\"");
        let t0 = start() - Duration::minutes(100);
        let mut h = Harness::new(&cfg, t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        assert!(h.quotes().0.is_some(), "{:?}", h.market().last_decision);
        // 开赛前 70 分钟：名单窗口里
        let t1 = start() - Duration::minutes(70);
        h.send(odds(t1, 1.95, 1.95), t1);
        assert_eq!(h.quotes(), (None, None), "{:?}", h.market().last_decision);
        assert!(
            format!("{:?}", h.market().last_decision).contains("首发名单"),
            "{:?}",
            h.market().last_decision
        );
        // 开赛前 50 分钟：窗口过了，赔率是新的，接着挂
        let t2 = start() - Duration::minutes(50);
        h.send(odds(t2, 1.95, 1.95), t2);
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
        h.engine.usdt_balance = Some(1e9);
        h.send(odds(t0, 1.95, 1.95), t0);
        let (bid, ask) = h.quotes();
        let (bid, ask) = (bid.unwrap(), ask.unwrap());
        assert!(bid < 0.5 && ask > 0.5 && ask - bid < 0.08, "{bid} {ask}");
        // 自家盘口里最好的两档就是我们自己的单
        let mut book = L2Book::new();
        book.replace([(bid, 50.0), (0.30, 10.0)], [(ask, 50.0), (0.70, 10.0)], t0);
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
        let mut e = Engine::new(&cfg, tx, vec![], t0).unwrap();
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
        let mut e = Engine::new(&cfg, tx, vec![], t0).unwrap();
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
        let mut e = Engine::new(&cfg, tx, vec![], t0).unwrap();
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
        let mut e = Engine::new(&cfg, tx, vec![], t0).unwrap();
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
        let mut e = Engine::new(&cfg, tx, vec![], t0).unwrap();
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

    // ───── 审计 P1-1 / P1-12：状态落盘、重启对账、未知敞口、实盘等余额 ─────

    fn tmp_state(name: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!(
            "prematch-engine-{name}-{}-{}",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ));
        std::fs::create_dir_all(&d).unwrap();
        d.join("state.json")
    }

    fn with_store(e: &mut Engine, path: &std::path::Path, mode: &str, now: DateTime<Utc>) {
        let (store, saved) = StateStore::open(path.to_path_buf(), mode).unwrap();
        e.attach_store(store, saved, now).unwrap();
    }

    /// 没有市场时，全局已承诺最坏亏损是 0，不是 -0（状态行显示“-0.00”）
    #[test]
    fn no_markets_commit_plus_zero() {
        let cfg = "[engine]\nmode = \"paper\"\n";
        let h = Harness::new(cfg, start());
        let c = h.engine.total_committed();
        assert!(c == 0.0 && c.is_sign_positive(), "{c}");
        assert_eq!(format!("{c:.2}"), "0.00");
    }

    /// 停用的市场在状态文件里还有持仓（比赛没结算）：它的最坏亏损占住全局额度，其他市场
    /// 不能把全局额度用满；配置里已经删掉的市场当作已结算，不占
    #[test]
    fn a_disabled_market_with_a_saved_position_still_holds_global_room() {
        let extra = r#"
[[markets]]
id = "old"
sport = "cs2"
schedule = "esports"
start_time = "2030-01-01T10:00:00Z"
outcome_a = "C"
outcome_b = "D"
settlement_verified = true
enabled = false
[markets.predict]
market_id = "456"
token_a = "333"
token_b = "444"
"#;
        let cfg =
            format!("{CFG_LIVE}{extra}\n[risk]\nmax_total_loss = 240\nmax_event_loss = 200\n");
        let t0 = start() - Duration::hours(5);
        let mut prev = Position::default();
        prev.apply(Execution::BuyA, 0.46, 500.0, 0.0);
        let worst = 0.46 * 500.0;
        for (id, reserved) in [("old", true), ("gone", false)] {
            let path = tmp_state(&format!("inactive-{id}"));
            let mut saved = SavedState::default();
            saved.markets.insert(
                id.into(),
                SavedMarket {
                    position: prev.clone(),
                    ..Default::default()
                },
            );
            let (mut store, _) = StateStore::open(path.clone(), "live").unwrap();
            store.save(&saved, t0).unwrap();
            let mut l = Live::new(&cfg, t0);
            with_store(&mut l.e, &path, "live", t0);
            let expect = if reserved { worst } else { 0.0 };
            assert!(
                (l.e.total_committed() - expect).abs() < 1e-6,
                "{id}: {}",
                l.e.total_committed()
            );
            l.e.handle(odds(t0, 1.95, 1.95), t0);
            l.accept_all(t0);
            let own = l.m().committed();
            if reserved {
                // 全局只剩 240 − 230 = 10
                assert!(own <= 240.0 - worst + 1e-6, "{id}: {own}");
            } else {
                assert!(own > 240.0 - worst, "{id}: 没被占用时照常报价：{own}");
            }
            assert!(l.e.total_committed() <= 240.0 + 1e-6, "{id}");
        }
    }

    #[test]
    fn halts_and_realized_loss_survive_a_restart() {
        let path = tmp_state("restart");
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(CFG_LIVE, t0);
        with_store(&mut l.e, &path, "live", t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        let cmds = l.accept_all(t0);
        let bid = cmds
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
        // 买 50 股 @0.48，再以 0.40 卖掉一半（亏 4）
        l.exec(
            ExecReport::Fill {
                market: "m".into(),
                client_id: bid,
                fill_id: "f1".into(),
                price: 0.48,
                shares: 50.0,
                fee: 0.0,
                ts: t0,
            },
            t0,
        );
        l.e.markets
            .get_mut("m")
            .unwrap()
            .position
            .apply(Execution::SellA, 0.40, 25.0, 0.0);
        let realized = l.m().position.realized();
        assert!((realized + 2.0).abs() < 1e-9, "{realized}");
        l.e.handle(
            Event::Halt {
                market: Some("m".into()),
                reason: "余额核对不一致".into(),
                unknown_exposure: true,
            },
            t0,
        );
        l.e.persist_final(t0);

        // 重启：熔断仍在，持仓记录恢复
        let t1 = t0 + Duration::minutes(5);
        let mut l2 = Live::new(CFG_LIVE, t1);
        with_store(&mut l2.e, &path, "live", t1);
        assert_eq!(l2.m().quoter.halted(), Some("余额核对不一致"));
        assert!(
            l2.m().committed() >= 100.0 - 1e-9,
            "敞口未知：按单场上限占用"
        );
        // 链上持仓与记录一致 → 沿用记录（含已实现亏损）
        l2.e.handle(
            Event::PositionSync {
                market: "m".into(),
                a: 25.0,
                b: 0.0,
                cost_a: 12.0,
                cost_b: 0.0,
            },
            t1,
        );
        assert!((l2.m().position.realized() - realized).abs() < 1e-9);
        assert_eq!(l2.m().unknown_floor, 0.0, "链上持仓同步后敞口已知");
        assert!(l2.m().quoter.halted().is_some(), "熔断要人工解除");
        l2.e.handle(odds(t1, 1.95, 1.95), t1);
        assert!(
            l2.cmds()
                .iter()
                .all(|c| !matches!(c, VenueCommand::Place { .. })),
            "熔断中不挂单"
        );
        // 人工解除（请求文件）→ 下一个 Tick 生效并恢复报价
        crate::state::request_unhalt(&path, &["m".into()]).unwrap();
        let t2 = t1 + Duration::seconds(3);
        l2.e.handle(Event::Tick, t2);
        assert!(l2.m().quoter.halted().is_none());
        assert!(
            l2.cmds()
                .iter()
                .any(|c| matches!(c, VenueCommand::Place { .. })),
            "解除后恢复报价"
        );
        // 解除也落盘了
        let (_, saved) = StateStore::open(path.clone(), "live").unwrap();
        assert!(saved.markets["m"].halted.is_none());
    }

    #[test]
    fn restart_reconciliation_trusts_chain_but_keeps_realized() {
        let mut prev = Position::default();
        prev.apply(Execution::BuyA, 0.50, 100.0, 0.0);
        prev.apply(Execution::SellA, 0.40, 50.0, 0.5); // 已实现 -5.5
        assert!((prev.realized() + 5.5).abs() < 1e-9);
        // 一致：原样沿用，不熔断
        let (same, why) = reconcile_position("m", Some(prev.clone()), 50.0, 0.0, 99.0, 0.0);
        assert_eq!(same, prev);
        assert!(why.is_none());
        // 停机期间少了 20 股（可能是盈利卖出、合并）：不再按 0 价卖出记一笔假亏损（那会超过上限、
        // 这个市场永远挂不了单），按链上重建、已实现沿用，熔断等人核对
        let (less, why) = reconcile_position("m", Some(prev.clone()), 30.0, 0.0, 15.0, 0.0);
        assert!((less.a - 30.0).abs() < 1e-9);
        assert!((less.realized() + 5.5).abs() < 1e-9, "{}", less.realized());
        assert!((less.basis_a - 15.0).abs() < 1e-9);
        assert!(why.is_some_and(|w| w.contains("50.00 → 30.00")));
        // 停机期间多了（可能先卖亏再买回更多）：同样熔断等人核对，不能悄悄当成没事
        let (more, why) = reconcile_position("m", Some(prev.clone()), 80.0, 0.0, 41.0, 0.0);
        assert!((more.realized() + 5.5).abs() < 1e-9);
        assert!((more.pnl_if_b_wins() - (-5.5 - 41.0)).abs() < 1e-9);
        assert!(why.is_some());
        // 没有记录：只按链上成本
        let (fresh, why) = reconcile_position("m", None, 10.0, 0.0, 4.0, 0.0);
        assert!((fresh.cash + 4.0).abs() < 1e-9);
        assert_eq!(fresh.realized(), 0.0);
        assert!(why.is_none());
    }

    #[test]
    fn drift_baseline_survives_a_restart() {
        let path = tmp_state("drift");
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        with_store(&mut h.engine, &path, "paper", t0);
        h.send(reference(t0, 0.49, 0.51, 1000.0), t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        assert!(h.quotes().0.is_some());
        // Poly 在重启前已经涨到 0.54（漂移 +4¢）
        let t1 = t0 + Duration::seconds(30);
        h.send(reference(t1, 0.53, 0.55, 1000.0), t1);
        assert_eq!(h.quotes(), (None, None));
        h.engine.persist_final(t1);
        // 重启：同样的赔率、Poly 仍是 0.54 —— 漂移基准必须还是 0.50，不能当成 0
        let t2 = t1 + Duration::minutes(2);
        let mut h2 = Harness::new(CFG, t2);
        with_store(&mut h2.engine, &path, "paper", t2);
        h2.send(reference(t2, 0.53, 0.55, 1000.0), t2);
        h2.send(odds(t2, 1.95, 1.95), t2);
        assert_eq!(
            h2.quotes(),
            (None, None),
            "重启不能抹掉漂移：{:?}",
            h2.market().last_decision
        );
        let why = format!("{:?}", h2.market().last_decision);
        assert!(why.contains("自锚定后移动"), "{why}");
        // 对照：没有状态文件的新进程会把漂移当成 0 照常报价（这正是要修的问题）
        let mut h3 = Harness::new(CFG, t2);
        h3.send(reference(t2, 0.53, 0.55, 1000.0), t2);
        h3.send(odds(t2, 1.95, 1.95), t2);
        assert!(h3.quotes().0.is_some(), "{:?}", h3.market().last_decision);
    }

    #[test]
    fn unattributable_fill_reserves_the_event_limit_globally() {
        let mut cfg = String::from("[risk]\nmax_event_loss = 100\nmax_total_loss = 150\n");
        for i in 0..2 {
            cfg.push_str(&format!(
                "\n[[markets]]\nid = \"m{i}\"\nsport = \"cs2\"\nschedule = \"esports\"\nstart_time = \"2030-01-01T12:00:00Z\"\noutcome_a = \"A\"\noutcome_b = \"B\"\nsettlement_verified = true\n"
            ));
        }
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(&cfg, t0);
        h.engine.handle(
            Event::Exec(ExecReport::Fill {
                market: "m0".into(),
                client_id: 999_999,
                fill_id: "ghost".into(),
                price: 0.5,
                shares: 10.0,
                fee: 0.0,
                ts: t0,
            }),
            t0,
        );
        assert!(h.engine.markets["m0"].quoter.halted().is_some());
        assert!((h.engine.markets["m0"].committed() - 100.0).abs() < 1e-9);
        // m1 只剩 150 − 100 = 50 的全局额度
        h.engine.handle(odds_for("m1", t0, 1.95, 1.95), t0);
        h.pump(vec![], t0);
        assert!(
            h.engine.total_committed() <= 150.0 + 1e-6,
            "{}",
            h.engine.total_committed()
        );
        assert!(h.engine.markets["m1"].committed() <= 50.0 + 1e-6);
    }

    #[test]
    fn late_fills_are_attributed_for_ten_minutes_and_rejects_do_not_crowd_them_out() {
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(CFG_LIVE, t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        let cmds = l.accept_all(t0);
        let cid = cmds
            .iter()
            .find_map(|c| match c {
                VenueCommand::Place { client_id, .. } => Some(*client_id),
                _ => None,
            })
            .unwrap();
        l.exec(
            ExecReport::Cancelled {
                market: "m".into(),
                client_id: cid,
            },
            t0,
        );
        let before = l.m().recently_closed.len();
        // 大量被拒的单不进“最近关闭”
        for i in 0..300 {
            let m = l.e.markets.get_mut("m").unwrap();
            let mut o = m
                .orders
                .first()
                .cloned()
                .unwrap_or_else(|| panic!("需要一张单来复制：{:?}", m.last_decision));
            o.client_id = 5_000_000 + i;
            m.orders.push(o);
            l.exec(
                ExecReport::Rejected {
                    market: "m".into(),
                    client_id: 5_000_000 + i,
                    reason: "x".into(),
                },
                t0,
            );
        }
        assert_eq!(l.m().recently_closed.len(), before);
        // 5 分钟后迟到的成交仍能归因
        let t1 = t0 + Duration::minutes(5);
        l.exec(
            ExecReport::Fill {
                market: "m".into(),
                client_id: cid,
                fill_id: "late".into(),
                price: 0.48,
                shares: 1.0,
                fee: 0.0,
                ts: t1,
            },
            t1,
        );
        assert!(
            l.m().quoter.halted().is_none(),
            "{:?}",
            l.m().quoter.halted()
        );
        assert!(l.m().position.fills >= 1);
    }

    #[test]
    fn live_waits_for_usdt_balance_before_quoting() {
        let t0 = start() - Duration::hours(5);
        let mut l = Live::without_balance(CFG_LIVE, t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        assert!(
            l.cmds()
                .iter()
                .all(|c| !matches!(c, VenueCommand::Place { .. })),
            "没读到余额不能按“余额无限”挂单"
        );
        l.e.handle(Event::Collateral { usdt: 100.0 }, t0);
        assert!(
            l.cmds()
                .iter()
                .any(|c| matches!(c, VenueCommand::Place { .. }))
        );
    }

    #[test]
    fn thin_poly_book_does_not_poison_the_drift_baseline() {
        // 审计 P1-15：锚定前的一个薄盘口（每侧几美元）不能成为“锚定时刻的 Poly 价”
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        h.send(reference(t0, 0.30, 0.32, 5.0), t0);
        let t1 = t0 + Duration::seconds(1);
        h.send(odds(t1, 1.95, 1.95), t1);
        let t2 = t1 + Duration::seconds(1);
        h.send(reference(t2, 0.49, 0.51, 1000.0), t2);
        assert!(
            h.market().quoter.halted().is_none(),
            "{:?}",
            h.market().quoter.halted()
        );
        assert!(h.quotes().0.is_some(), "{:?}", h.market().last_decision);
    }

    #[test]
    fn bookmakers_missing_from_a_source_snapshot_are_removed() {
        // 审计 P1-16：Pinnacle 停盘下架后不能作为“幽灵锚”继续定价
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        assert_eq!(h.market().quotes.len(), 2);
        let t1 = t0 + Duration::seconds(30);
        h.send(
            Event::Odds {
                market: "m".into(),
                source: "odds_api".into(),
                quotes: vec![quote("betfair_ex_eu", 1.80, 2.10, t1)],
            },
            t1,
        );
        assert!(!h.market().quotes.contains_key("pinnacle"));
        let fv = h.market().fair.as_ref().unwrap();
        assert_eq!(fv.n_used, 1);
        // 另一个来源的报价不受影响；空快照 = 这个来源全部停盘 → 没有公允价 → 撤单
        h.send(
            Event::Odds {
                market: "m".into(),
                source: crate::feeds::manual::SOURCE.into(),
                quotes: vec![BookQuote {
                    source: crate::feeds::manual::SOURCE.into(),
                    changed_at: None,
                    confirmed_at: None,
                    ..quote("pinnacle", 1.85, 2.0, t1)
                }],
            },
            t1,
        );
        h.send(
            Event::Odds {
                market: "m".into(),
                source: "odds_api".into(),
                quotes: vec![],
            },
            t1,
        );
        assert_eq!(h.market().quotes.len(), 1, "{:?}", h.market().quotes.keys());
        assert_eq!(
            h.market().quotes["pinnacle"].source,
            crate::feeds::manual::SOURCE
        );
        h.send(
            Event::Odds {
                market: "m".into(),
                source: crate::feeds::manual::SOURCE.into(),
                quotes: vec![],
            },
            t1,
        );
        assert!(h.market().fair.is_none());
        assert_eq!(h.quotes(), (None, None));
    }

    #[test]
    fn expired_quotes_leave_the_consensus_without_new_odds() {
        // 审计 P2-3：没有新赔率时，超过 max_age 的报价也要按时退出共识
        let t0 = start() - Duration::hours(8);
        let mut h = Harness::new(CFG, t0);
        h.send(
            Event::Odds {
                market: "m".into(),
                source: "odds_api".into(),
                quotes: vec![
                    quote("pinnacle", 1.95, 1.95, t0 - Duration::minutes(359)),
                    quote("betfair_ex_eu", 1.96, 1.97, t0 - Duration::minutes(357)),
                ],
            },
            t0,
        );
        assert_eq!(h.market().fair.as_ref().unwrap().n_used, 2);
        h.send(Event::Tick, t0 + Duration::minutes(2));
        assert_eq!(
            h.market().fair.as_ref().unwrap().n_used,
            1,
            "6 小时前的 Pinnacle 已经过期"
        );
    }

    #[test]
    fn reject_classification_is_case_insensitive() {
        assert_eq!(classify_reject("Forbidden"), RejectClass::Fatal);
        assert_eq!(classify_reject("http_403: blocked"), RejectClass::Fatal);
        assert_eq!(
            classify_reject("build_order_failed: 价格超过 3 位有效数字"),
            RejectClass::Fatal
        );
        assert_eq!(
            classify_reject("CREATE_ORDER_INSUFFICIENT_COLLATERAL_BALANCE"),
            RejectClass::Pause
        );
        assert_eq!(classify_reject("http_500: oops"), RejectClass::Transient);
    }

    #[test]
    fn status_line_shows_resting_orders_units_and_ages() {
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(CFG_LIVE, t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        l.accept_all(t0);
        let t1 = t0 + Duration::seconds(12);
        let s = l.e.market_status(l.m(), t1);
        assert_eq!(s.live, 2);
        assert_eq!(s.anchor_age_s, Some(12));
        let line = s.line();
        for want in [
            "实挂 买A",
            "卖A",
            "(=买B",
            "股 A",
            "USDT",
            "锚12s",
            "单 簿2/",
            "[正常",
        ] {
            assert!(line.contains(want), "缺少 {want}：{line}");
        }
        let g = l.e.global_status();
        assert!(g.usdt_locked > 0.0);
        let free = g.usdt_free.unwrap();
        let reserve = g.usdt_reserve.unwrap();
        assert!((free + reserve + g.usdt_locked - g.usdt_balance.unwrap()).abs() < 1e-6);
        assert!(g.line().contains("挂单占"));
    }

    #[test]
    fn manual_halt_request_stops_one_market_and_persists() {
        let path = tmp_state("halt");
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(CFG_LIVE, t0);
        with_store(&mut l.e, &path, "live", t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        l.accept_all(t0);
        crate::state::request_halt(&path, &["m".into()], "核对结算规则").unwrap();
        let t1 = t0 + Duration::seconds(3);
        l.e.handle(Event::Tick, t1);
        assert!(
            l.m()
                .quoter
                .halted()
                .is_some_and(|h| h.contains("核对结算规则")),
            "{:?}",
            l.m().quoter.halted()
        );
        assert!(
            l.cmds()
                .iter()
                .any(|c| matches!(c, VenueCommand::Cancel { .. })),
            "暂停要撤单"
        );
        let (_, saved) = StateStore::open(path.clone(), "live").unwrap();
        assert!(saved.markets["m"].halted.is_some(), "暂停要落盘");
    }

    fn edit(open: f64, caution: f64, reduce: f64, cutoff: f64) -> crate::dashboard::ScheduleEdit {
        crate::dashboard::ScheduleEdit {
            open_before_mins: open,
            caution_before_mins: caution,
            reduce_only_before_mins: reduce,
            cutoff_before_mins: cutoff,
            blackouts: vec![],
        }
    }

    /// 看板改时间安排：马上生效（截止提前到现在之前 → 撤单），写进状态文件，重启后还在；
    /// 恢复配置后回到原来的
    #[test]
    fn dashboard_schedule_edits_apply_at_once_and_survive_restart() {
        let path = tmp_state("sched");
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(CFG_LIVE, t0);
        with_store(&mut l.e, &path, "live", t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        l.accept_all(t0);
        assert!(l.m().orders.iter().any(|o| o.is_active()));
        l.cmds();
        // 不合理的：顺序不对 / 截止 0 分钟 / 没有这场
        let bad = l.e.control(
            ControlAction::SetSchedule {
                market: "m".into(),
                schedule: edit(60.0, 120.0, 45.0, 20.0),
            },
            t0,
        );
        assert!(bad.unwrap_err().contains("顺序"));
        assert!(
            l.e.control(
                ControlAction::SetSchedule {
                    market: "m".into(),
                    schedule: edit(600.0, 120.0, 45.0, 0.0)
                },
                t0
            )
            .is_err()
        );
        assert!(
            l.e.control(ControlAction::ResetSchedule { market: "x".into() }, t0)
                .is_err()
        );
        assert_eq!(l.m().schedule.cutoff_before, Duration::minutes(20), "没改");
        // 截止改成开赛前 6 小时（现在是开赛前 5 小时）：马上撤单
        let ok = l.e.control(
            ControlAction::SetSchedule {
                market: "m".into(),
                schedule: edit(36.0 * 60.0, 8.0 * 60.0, 7.0 * 60.0, 6.0 * 60.0),
            },
            t0,
        );
        assert!(ok.unwrap().contains("360"), "回执里有新的截止时间");
        assert!(
            l.cmds()
                .iter()
                .any(|c| matches!(c, VenueCommand::Cancel { .. })),
            "截止提前到现在之前，要撤单"
        );
        let view = l.e.snapshot(t0);
        assert!(view.markets[0].schedule.overridden);
        assert_eq!(view.markets[0].schedule.cutoff_before_mins, 360.0);
        // 重启：状态文件里的时间安排还在
        let mut l2 = Live::new(CFG_LIVE, t0);
        with_store(&mut l2.e, &path, "live", t0);
        assert_eq!(l2.m().schedule.cutoff_before, Duration::hours(6));
        // 恢复配置
        assert!(
            l2.e.control(ControlAction::ResetSchedule { market: "m".into() }, t0)
                .is_ok()
        );
        assert_eq!(l2.m().schedule.cutoff_before, Duration::minutes(20));
        assert!(!l2.e.snapshot(t0).markets[0].schedule.overridden);
        let (_, saved) = StateStore::open(path.clone(), "live").unwrap();
        assert!(saved.markets["m"].schedule_override.is_none());
        // 状态文件里看板改的时间安排坏了（截止比开始挂单还早）：不用它，用配置里的
        let (mut store, mut saved) = StateStore::open(path.clone(), "live").unwrap();
        let mut broken = l2.m().schedule.clone();
        broken.cutoff_before = Duration::hours(40);
        saved.markets.get_mut("m").unwrap().schedule_override = Some(broken);
        store.save(&saved, t0).unwrap();
        let mut l3 = Live::new(CFG_LIVE, t0);
        with_store(&mut l3.e, &path, "live", t0);
        assert_eq!(l3.m().schedule.cutoff_before, Duration::minutes(20));
        assert!(!l3.e.snapshot(t0).markets[0].schedule.overridden);
    }

    /// 看板暂停 / 恢复：暂停撤单并落盘；恢复后重新挂单；持仓未核实的不能在线恢复
    #[test]
    fn dashboard_pause_and_resume() {
        let path = tmp_state("pause");
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(CFG_LIVE, t0);
        with_store(&mut l.e, &path, "live", t0);
        l.e.handle(odds(t0, 1.95, 1.95), t0);
        l.accept_all(t0);
        l.cmds();
        let unknown = l.e.control(
            ControlAction::Halt {
                market: "x".into(),
                reason: String::new(),
            },
            t0,
        );
        assert!(unknown.unwrap_err().contains("没有这场比赛"));
        let r = l.e.control(
            ControlAction::Halt {
                market: "m".into(),
                reason: "看一下\u{7}结算规则".into(),
            },
            t0,
        );
        assert!(r.is_ok());
        assert!(
            l.m()
                .quoter
                .halted()
                .is_some_and(|h| h.contains("看板：看一下结算规则")),
            "原因去掉控制字符：{:?}",
            l.m().quoter.halted()
        );
        assert!(
            l.cmds()
                .iter()
                .any(|c| matches!(c, VenueCommand::Cancel { .. }))
        );
        let (_, saved) = StateStore::open(path.clone(), "live").unwrap();
        assert!(saved.markets["m"].halted.is_some());
        let t1 = t0 + Duration::seconds(30);
        assert!(
            l.e.control(ControlAction::Unhalt { market: "m".into() }, t1)
                .unwrap()
                .contains("已恢复")
        );
        assert!(l.m().quoter.halted().is_none());
        // 持仓未核实
        l.e.markets.get_mut("m").unwrap().unknown_floor = 10.0;
        l.e.control(
            ControlAction::Halt {
                market: "all".into(),
                reason: String::new(),
            },
            t1,
        )
        .unwrap();
        let e =
            l.e.control(ControlAction::Unhalt { market: "m".into() }, t1)
                .unwrap_err();
        assert!(e.contains("持仓未核实"), "{e}");
        assert!(l.m().quoter.halted().is_some());
    }

    // ───── 防操纵（参考市场）─────

    /// 盘口：真实挂单 bid / ask 各 size 股，外加一些额外档位。
    fn reference_book(
        source: RefSource,
        now: DateTime<Utc>,
        bids: &[(f64, f64)],
        asks: &[(f64, f64)],
    ) -> Event {
        let mut book = L2Book::new();
        book.replace(bids.iter().copied(), asks.iter().copied(), now);
        Event::Reference {
            market: "m".into(),
            source,
            signal: book.signal(0.03, 50.0),
            top: book.top(),
        }
    }

    #[test]
    fn dust_order_on_poly_does_not_move_quotes() {
        let t0 = start() - Duration::hours(5);
        let real = [(0.49, 1000.0)];
        let ask = [(0.51, 1000.0)];
        let mut h = Harness::new(CFG, t0);
        h.send(reference_book(RefSource::Polymarket, t0, &real, &ask), t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        let before = h.quotes();
        assert!(before.0.is_some());
        // 有人在 0.505 挂 1 股买单（尘埃单）想把参考价往上带：最优价变了，参考价（冲击价）几乎不变
        let t1 = t0 + Duration::seconds(5);
        h.send(
            reference_book(
                RefSource::Polymarket,
                t1,
                &[(0.505, 1.0), (0.49, 1000.0)],
                &ask,
            ),
            t1,
        );
        let sig = h.market().refs[&RefSource::Polymarket].signal.unwrap();
        assert_eq!(sig.bid, 0.505);
        assert!((sig.micro - 0.50).abs() < 0.001, "{}", sig.micro);
        assert_eq!(h.quotes(), before, "{:?}", h.market().last_decision);
    }

    #[test]
    fn spoof_at_anchor_time_does_not_set_the_drift_baseline() {
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        let book = |p: f64| {
            let (b, a) = (p - 0.01, p + 0.01);
            (vec![(b, 1000.0)], vec![(a, 1000.0)])
        };
        let (b, a) = book(0.50);
        h.send(reference_book(RefSource::Polymarket, t0, &b, &a), t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        // 60 秒后有人把 Poly 推到 0.53，正好这时赔率更新（新锚）……
        let t1 = t0 + Duration::seconds(60);
        let (b, a) = book(0.53);
        h.send(reference_book(RefSource::Polymarket, t1, &b, &a), t1);
        let t2 = t1 + Duration::seconds(1);
        h.send(odds(t2, 1.94, 1.96), t2);
        let anchor_t = h.market().anchor_ref_time.unwrap();
        // ……漂移基准用的是确认价（时间中位数），不是被推上去的 0.53
        let p0 = h.market().refs[&RefSource::Polymarket]
            .series
            .reference_at(anchor_t, STALE)
            .unwrap();
        assert!((p0 - 0.50).abs() < 1e-9, "{p0}");
        // 诱导单撤掉、价格回到 0.50：没有“漂移”，报价照常（不会因为假基准被往下带）
        let t3 = t2 + Duration::seconds(5);
        let (b, a) = book(0.50);
        h.send(reference_book(RefSource::Polymarket, t3, &b, &a), t3);
        assert!(h.quotes().0.is_some(), "{:?}", h.market().last_decision);
        let d = format!("{:?}", h.market().last_decision);
        assert!(!d.contains("漂移 -0.03"), "{d}");
        // 对照：关掉确认窗口（reference_confirm = 0）时，被推上去的 0.53 就成了基准
        let cfg = CFG.replace("[engine]\n", "[engine]\nreference_confirm = \"0s\"\n");
        let mut h0 = Harness::new(&cfg, t0);
        let (b, a) = book(0.50);
        h0.send(reference_book(RefSource::Polymarket, t0, &b, &a), t0);
        h0.send(odds(t0, 1.95, 1.95), t0);
        let (b, a) = book(0.53);
        h0.send(reference_book(RefSource::Polymarket, t1, &b, &a), t1);
        h0.send(odds(t2, 1.94, 1.96), t2);
        let t = h0.market().anchor_ref_time.unwrap();
        let p0 = h0.market().refs[&RefSource::Polymarket]
            .series
            .reference_at(t, STALE)
            .unwrap();
        assert!((p0 - 0.53).abs() < 1e-9, "{p0}");
    }

    #[test]
    fn kalshi_confirms_the_anchor_when_poly_is_pushed_away() {
        let cfg = format!("{CFG}[markets.kalshi]\nticker = \"KXTEST-A\"\n");
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(&cfg, t0);
        h.send(
            reference_from(RefSource::Kalshi, t0, 0.49, 0.51, 1000.0),
            t0,
        );
        h.send(
            reference_from(RefSource::Polymarket, t0, 0.62, 0.64, 1000.0),
            t0,
        );
        h.send(odds(t0, 1.95, 1.95), t0);
        // Poly 和锚差 13¢，Kalshi 和锚一致：不熔断，照常报价（只是不用 Poly）
        assert!(h.market().quoter.halted().is_none());
        assert!(h.quotes().0.is_some(), "{:?}", h.market().last_decision);
        // 状态行里有 Kalshi 的数据年龄
        let s = h
            .engine
            .market_status(h.market(), t0 + Duration::seconds(4));
        assert_eq!(s.kalshi_age_s, Some(4));
        assert!(s.line().contains("Kalshi4s"), "{}", s.line());
    }

    /// 重启后恢复的漂移基准只代表锚定时刻：停机期间赔率变了、新锚的时刻落在停机期间时，
    /// 基准要用恢复后确认的价格，不能拿停机前的旧价去比
    #[test]
    fn anchor_set_during_downtime_is_not_compared_with_the_price_before_the_restart() {
        let t_a = start() - Duration::hours(5);
        let path = tmp_state("downtime");
        let mut saved = SavedState::default();
        saved.markets.insert(
            "m".into(),
            SavedMarket {
                anchor_fp: Some(42),
                anchor_ref_time: Some(t_a),
                anchor_ref_values: [("polymarket".to_string(), 0.50)].into_iter().collect(),
                ..Default::default()
            },
        );
        let (mut store, _) = StateStore::open(path.clone(), "paper").unwrap();
        store.save(&saved, t_a).unwrap();
        // 12:05 停机，12:20 赔率大幅变化，12:30 重启：拿到的赔率是 12:20 读的
        let t_r = t_a + Duration::minutes(30);
        let mut h = Harness::new(CFG, t_r);
        with_store(&mut h.engine, &path, "paper", t_r);
        h.send(odds(t_a + Duration::minutes(20), 1.55, 2.53), t_r);
        let fair = h.market().fair.as_ref().unwrap().p;
        assert!((fair - 0.62).abs() < 0.01, "{fair}");
        assert_eq!(
            h.market().anchor_ref_time,
            Some(t_a + Duration::minutes(20))
        );
        // 参考市场也早就到了新价位
        let mid = (fair * 100.0).round() / 100.0;
        let mut t = t_r;
        while t <= t_r + Duration::seconds(60) {
            h.send(reference(t, mid - 0.01, mid + 0.01, 1000.0), t);
            h.send(Event::Tick, t);
            t += Duration::seconds(5);
        }
        let m = h.market();
        let p0 = m.refs[&RefSource::Polymarket]
            .series
            .reference_at(m.anchor_ref_time.unwrap(), STALE)
            .unwrap();
        assert!(
            (p0 - mid).abs() < 1e-9,
            "基准应是重启后确认的 {mid}，不是停机前的 0.50：{p0}"
        );
        assert!(m.quoter.halted().is_none(), "{:?}", m.quoter.halted());
        assert!(m.quoter.suspect().is_none(), "{:?}", m.quoter.suspect());
        assert!(h.quotes().0.is_some(), "{:?}", m.last_decision);
    }

    /// “锚存疑”（参考市场说过锚差很多、还没确认没问题）重启后也要保持：
    /// 参考市场还不可用的话，新进程不能带着可能配反的锚恢复报价
    #[test]
    fn suspect_anchor_survives_a_restart_until_unhalted() {
        let path = tmp_state("suspect");
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        with_store(&mut h.engine, &path, "paper", t0);
        // 参考市场在 0.30，锚是 0.70（方向可能配反了）
        idle_with_reference(&mut h, t0, t0 + Duration::seconds(15), 0.29, 0.31);
        let t1 = t0 + Duration::seconds(15);
        h.send(odds(t1, 1.43, 3.3), t1);
        assert!(h.market().quoter.suspect().is_some());
        assert!(h.quotes().0.is_none());
        // 还没到熔断的 30 秒，参考市场就断了：不挂单
        let t2 = t1 + Duration::seconds(5);
        h.send(
            Event::ReferenceDown {
                market: "m".into(),
                source: RefSource::Polymarket,
            },
            t2,
        );
        assert!(h.quotes().0.is_none(), "{:?}", h.market().last_decision);
        assert!(h.market().quoter.halted().is_none());
        h.engine.persist_final(t2);
        // 重启：参考市场仍然不可用，同一组赔率进来也不挂单
        let t3 = t2 + Duration::minutes(2);
        let mut h2 = Harness::new(CFG, t3);
        with_store(&mut h2.engine, &path, "paper", t3);
        assert!(h2.market().quoter.suspect().is_some());
        h2.send(odds(t3, 1.43, 3.3), t3);
        assert!(h2.quotes().0.is_none(), "{:?}", h2.market().last_decision);
        // 人工确认没问题：unhalt 解除，恢复报价（参考市场不可用时照常加宽）
        h2.engine.unhalt("m", t3);
        assert!(h2.market().quoter.suspect().is_none());
        h2.send(Event::Tick, t3 + Duration::seconds(1));
        assert!(h2.quotes().0.is_some(), "{:?}", h2.market().last_decision);
    }

    /// 重启后恢复的锚也要和参考市场核对一次（记下偏差的基准）：以前序号停在 0，被当成已核对，
    /// 之后第一次偏差突变不会触发冷却
    #[test]
    fn a_restored_anchor_is_checked_against_the_reference() {
        let t0 = start() - Duration::hours(5);
        let mut h0 = Harness::new(CFG, t0);
        h0.send(odds(t0, 1.95, 1.95), t0);
        let fp = h0.market().anchor_fp.unwrap();
        let path = tmp_state("anchor-seq");
        let mut saved = SavedState::default();
        saved.markets.insert(
            "m".into(),
            SavedMarket {
                anchor_fp: Some(fp),
                anchor_ref_time: Some(t0 - Duration::minutes(2)),
                anchor_ref_values: BTreeMap::from([("polymarket".to_string(), 0.5)]),
                ..Default::default()
            },
        );
        let (mut store, _) = StateStore::open(path.clone(), "paper").unwrap();
        store.save(&saved, t0).unwrap();
        let mut h = Harness::new(CFG, t0);
        with_store(&mut h.engine, &path, "paper", t0);
        idle_with_reference(&mut h, t0, t0 + Duration::seconds(20), 0.49, 0.51);
        let t1 = t0 + Duration::seconds(20);
        h.send(odds(t1, 1.95, 1.95), t1);
        assert_eq!(h.market().anchor_fp, Some(fp), "同一组赔率：沿用恢复的锚");
        assert!(
            h.market().quoter.basis_ewma().is_some(),
            "恢复的锚没有和参考市场核对"
        );
    }

    /// 锚刚存疑（或刚熔断）就写进状态文件，不等定时落盘：这期间崩溃不会丢，命令行也读得到
    #[test]
    fn a_new_suspect_or_halt_is_written_at_once() {
        let path = tmp_state("persist-now");
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        with_store(&mut h.engine, &path, "paper", t0);
        idle_with_reference(&mut h, t0, t0 + Duration::seconds(15), 0.29, 0.31);
        let t1 = t0 + Duration::seconds(15);
        h.send(odds(t1, 1.43, 3.3), t1);
        assert!(h.market().quoter.suspect().is_some());
        let on_disk: SavedState =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert!(
            on_disk
                .markets
                .get("m")
                .is_some_and(|m| m.suspect.is_some()),
            "锚存疑还没写进状态文件"
        );
    }

    /// 停挂之后不再显示停挂前报价用的公允价（看板、状态行）；持仓估值用一直在更新的估值公允价
    #[test]
    fn the_quoting_fair_is_cleared_once_quoting_stops() {
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        assert!(h.market().last_fused_fair.is_some());
        let t1 = t0 + Duration::seconds(1);
        h.engine.manual_halt("m", "test", t1);
        assert!(h.market().last_fused_fair.is_none());
        let view = h.engine.snapshot(t1);
        let mv = &view.markets[0];
        assert!(mv.fused_fair.is_none());
        assert!(mv.fair.is_some());
    }

    /// 锚定之后参考市场因突发消息移动 12¢、赔率还没更新：这是锚过时了，撤单等赔率刷新；
    /// 不是“锚和参考市场对不上”（不能记成存疑，更不能 30 秒后熔断要人工解除）
    #[test]
    fn a_news_move_after_anchoring_waits_for_fresh_odds_instead_of_halting() {
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        idle_with_reference(&mut h, t0, t0 + Duration::seconds(20), 0.49, 0.51);
        let t1 = t0 + Duration::seconds(20);
        h.send(odds(t1, 1.95, 1.95), t1);
        // 锚定后参考价稳定一阵（锚定时刻的参考价读得到）
        idle_with_reference(&mut h, t1, t1 + Duration::seconds(30), 0.49, 0.51);
        assert!(h.quotes().0.is_some(), "{:?}", h.market().last_decision);
        // 突发消息：参考市场到 0.62，赔率没动，持续 90 秒
        let t2 = t1 + Duration::seconds(35);
        idle_with_reference(&mut h, t2, t2 + Duration::seconds(90), 0.61, 0.63);
        assert!(
            h.market().quoter.halted().is_none(),
            "{:?}",
            h.market().quoter.halted()
        );
        assert!(
            h.market().quoter.suspect().is_none(),
            "{:?}",
            h.market().quoter.suspect()
        );
        match &h.market().last_decision {
            Some(Decision::CancelAll {
                halt: false,
                refresh_anchor: true,
                reason,
            }) => assert!(reason.contains("自锚定后移动"), "{reason}"),
            d => panic!("应当撤单等赔率刷新：{d:?}"),
        }
        // 估值跟上参考市场
        let mark = h.market().mark_fair.unwrap();
        assert!(mark > 0.58, "{mark}");
    }

    /// 赔率先动 12¢，参考市场 8 秒后才跟上（确认价有滞后）：可以短暂停挂，但不能熔断，跟上后恢复报价
    #[test]
    fn a_reference_that_follows_the_odds_a_few_seconds_late_does_not_halt() {
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        idle_with_reference(&mut h, t0, t0 + Duration::seconds(20), 0.49, 0.51);
        let t1 = t0 + Duration::seconds(20);
        h.send(odds(t1, 1.95, 1.95), t1);
        idle_with_reference(&mut h, t1, t1 + Duration::seconds(30), 0.49, 0.51);
        // 赔率变成约 0.62
        let t2 = t1 + Duration::seconds(35);
        h.send(odds(t2, 1.55, 2.53), t2);
        let mut t = t2;
        while t < t2 + Duration::seconds(8) {
            t += Duration::seconds(1);
            h.send(reference(t, 0.49, 0.51, 1000.0), t);
            h.send(Event::Tick, t);
        }
        let mut quoted_again = false;
        while t < t2 + Duration::seconds(120) {
            t += Duration::seconds(1);
            h.send(reference(t, 0.61, 0.63, 1000.0), t);
            h.send(Event::Tick, t);
            assert!(
                h.market().quoter.halted().is_none(),
                "{:?}",
                h.market().quoter.halted()
            );
            quoted_again |= h.quotes().0.is_some();
        }
        assert!(quoted_again, "{:?}", h.market().last_decision);
        assert!(h.market().quoter.suspect().is_none());
    }

    /// 数据源监控：Polymarket 先涨 3¢，30 秒后赔率才跟上——看板上 Polymarket 排第一，
    /// 博彩公司的跟随延迟是 30 秒；Predict 盘口（扣掉自己的单）也记进去
    #[test]
    fn the_source_monitor_ranks_who_moved_first() {
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        idle_with_reference(&mut h, t0, t0 + Duration::seconds(20), 0.49, 0.51);
        let mut venue = L2Book::new();
        venue.replace([(0.48, 500.0)], [(0.52, 500.0)], t0);
        h.send(
            Event::VenueBook {
                market: "m".into(),
                book: venue,
            },
            t0,
        );
        // Polymarket 先涨到 0.53
        let t1 = t0 + Duration::seconds(60);
        idle_with_reference(&mut h, t1, t1 + Duration::seconds(20), 0.52, 0.54);
        // 30 秒后赔率跟上（约 0.53）
        let t2 = t1 + Duration::seconds(30);
        h.send(odds(t2, 1.82, 2.08), t2);
        let mut venue = L2Book::new();
        venue.replace([(0.51, 500.0)], [(0.55, 500.0)], t2 + Duration::seconds(10));
        h.send(
            Event::VenueBook {
                market: "m".into(),
                book: venue,
            },
            t2 + Duration::seconds(10),
        );
        let view = h.engine.snapshot(t2 + Duration::seconds(20));
        let first = &view.sources[0];
        assert_eq!(first.source, "polymarket", "{:?}", view.sources);
        assert!(first.led >= 1);
        let pin = view
            .sources
            .iter()
            .find(|s| s.source == "pinnacle")
            .expect("pinnacle");
        assert_eq!(pin.median_lag_secs, Some(30.0), "{pin:?}");
        let predict = view.sources.iter().find(|s| s.source == "predict").unwrap();
        assert_eq!(predict.median_lag_secs, Some(40.0), "{predict:?}");
        assert!(view.source_joint_moves >= 1);
    }

    /// 轮询来的报价（OddsPapi）：拉取时间比变价晚了 25 秒，监控按数据源给的变价时间
    /// （changedAt）算谁先动，不按拉取时间。否则定时拉取的公司永远显得比推送的市场慢一个拉取间隔
    #[test]
    fn the_source_monitor_uses_the_bookmaker_change_time_when_given() {
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        idle_with_reference(&mut h, t0, t0 + Duration::seconds(20), 0.49, 0.51);
        // Polymarket 先涨到 0.53
        let t1 = t0 + Duration::seconds(60);
        idle_with_reference(&mut h, t1, t1 + Duration::seconds(20), 0.52, 0.54);
        // Pinnacle 在 t1 + 5 秒变价，30 秒后才被拉到
        let t2 = t1 + Duration::seconds(30);
        let mut q = quote("pinnacle", 1.82, 2.08, t2);
        q.source = crate::feeds::oddspapi::SOURCE.into();
        q.changed_at = Some(t1 + Duration::seconds(5));
        h.send(
            Event::Odds {
                market: "m".into(),
                source: crate::feeds::oddspapi::SOURCE.into(),
                quotes: vec![q],
            },
            t2,
        );
        let view = h.engine.snapshot(t2 + Duration::seconds(5));
        let pin = view
            .sources
            .iter()
            .find(|s| s.source == "pinnacle")
            .expect("pinnacle");
        assert_eq!(pin.median_lag_secs, Some(5.0), "{:?}", view.sources);
    }

    /// 参考市场先动了 1.6¢（还没到 3¢ 撤单线）：照常报价，但马上请求刷新赔率，只请求一次；
    /// 再多走 1.5¢ 才再请求；撤单等赔率时每 5 分钟最多再请求一次；赔率变了（新锚）重新算
    #[test]
    fn reference_moves_request_an_early_odds_refresh_without_spamming() {
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        idle_with_reference(&mut h, t0, t0 + Duration::seconds(30), 0.49, 0.51);
        h.refresh.take();
        // 小于 1.5¢ 的移动：不请求
        let mut t = t0 + Duration::seconds(35);
        h.send(reference(t, 0.495, 0.515, 1000.0), t);
        assert!(h.refresh.take().is_empty());
        // +1.6¢：照常报价，请求一次
        t += Duration::seconds(5);
        h.send(reference(t, 0.506, 0.526, 1000.0), t);
        assert!(h.quotes().0.is_some(), "{:?}", h.market().last_decision);
        assert!(
            h.refresh.take().contains("m"),
            "参考市场先动了，应请求刷新赔率"
        );
        // 停在这里：不再请求
        for _ in 0..10 {
            t += Duration::seconds(5);
            h.send(reference(t, 0.506, 0.526, 1000.0), t);
            h.send(Event::Tick, t);
        }
        assert!(h.refresh.take().is_empty(), "同一个位置不重复请求");
        // 走到 +3.2¢：撤单，再请求一次
        t += Duration::seconds(5);
        h.send(reference(t, 0.522, 0.542, 1000.0), t);
        assert_eq!(h.quotes(), (None, None));
        assert!(h.refresh.take().contains("m"));
        // 撤单等赔率：4 分钟内不再请求，5 分钟后再请求一次
        let wait_from = t;
        while t < wait_from + Duration::minutes(4) {
            t += Duration::seconds(10);
            h.send(reference(t, 0.522, 0.542, 1000.0), t);
            h.send(Event::Tick, t);
        }
        assert!(
            h.refresh.take().is_empty(),
            "撤单期间每次评估都请求会一直按最短间隔拉"
        );
        while t < wait_from + Duration::minutes(5) + Duration::seconds(10) {
            t += Duration::seconds(10);
            h.send(reference(t, 0.522, 0.542, 1000.0), t);
            h.send(Event::Tick, t);
        }
        assert!(h.refresh.take().contains("m"));
        // 赔率跟上（新锚）：从头算，参考市场相对新锚没动就不请求
        t += Duration::seconds(10);
        h.send(odds(t, 1.85, 2.08), t);
        for _ in 0..8 {
            t += Duration::seconds(5);
            h.send(reference(t, 0.522, 0.542, 1000.0), t);
            h.send(Event::Tick, t);
        }
        assert!(h.quotes().0.is_some(), "{:?}", h.market().last_decision);
        assert!(h.refresh.take().is_empty());
    }

    /// 参考盘口每 5 秒一帧、定时器每 5 秒一次，持续到 `to`。
    fn idle_with_reference(
        h: &mut Harness,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        bid: f64,
        ask: f64,
    ) {
        let mut t = from;
        while t <= to {
            h.send(reference(t, bid, ask, 1000.0), t);
            h.send(Event::Tick, t);
            t += Duration::seconds(5);
        }
    }

    #[test]
    fn anchor_reference_values_persist_per_source_and_old_files_still_load() {
        let t0 = start() - Duration::hours(5);
        let anchor_t = t0 - Duration::minutes(3);
        // 旧版状态文件：只有 Polymarket 的一个值
        let path = tmp_state("refs-old");
        let mut old = SavedState::default();
        old.markets.insert(
            "m".into(),
            SavedMarket {
                anchor_fp: Some(42),
                anchor_ref_time: Some(anchor_t),
                anchor_ref_value: Some(0.47),
                ..Default::default()
            },
        );
        let (mut store, _) = StateStore::open(path.clone(), "paper").unwrap();
        store.save(&old, t0).unwrap();
        let mut h = Harness::new(CFG, t0);
        with_store(&mut h.engine, &path, "paper", t0);
        let poly = &h.market().refs[&RefSource::Polymarket];
        assert_eq!(poly.series.reference_at(anchor_t, STALE), Some(0.47));
        // 新版：每个参考市场各存一个，Kalshi 的也能恢复
        let path2 = tmp_state("refs-new");
        let mut new = SavedState::default();
        new.markets.insert(
            "m".into(),
            SavedMarket {
                anchor_fp: Some(42),
                anchor_ref_time: Some(anchor_t),
                anchor_ref_values: [
                    ("polymarket".to_string(), 0.47),
                    ("kalshi".to_string(), 0.49),
                ]
                .into_iter()
                .collect(),
                ..Default::default()
            },
        );
        let (mut store, _) = StateStore::open(path2.clone(), "paper").unwrap();
        store.save(&new, t0).unwrap();
        let mut h2 = Harness::new(CFG, t0);
        with_store(&mut h2.engine, &path2, "paper", t0);
        let k = &h2.market().refs[&RefSource::Kalshi];
        assert_eq!(k.series.reference_at(anchor_t, STALE), Some(0.49));
        // 再写回去，两个值都在
        h2.engine.persist_final(t0);
        let (_, back) = StateStore::open(path2, "paper").unwrap();
        let v = &back.markets["m"].anchor_ref_values;
        assert_eq!(v.get("kalshi"), Some(&0.49));
        assert_eq!(v.get("polymarket"), Some(&0.47));
        assert_eq!(back.markets["m"].anchor_ref_value, Some(0.47));
    }

    // ───── 审查修复：确认价的采样、观察中断、markout 口径 ─────

    /// 心跳 + 定时评估，每 `step` 秒一次，从 `from` 到 `to`（含）。
    fn idle(h: &mut Harness, from: DateTime<Utc>, to: DateTime<Utc>, step: i64) {
        let mut t = from;
        while t <= to {
            h.send(
                Event::ReferenceAlive {
                    market: "m".into(),
                    source: RefSource::Polymarket,
                },
                t,
            );
            h.send(Event::Tick, t);
            t += Duration::seconds(step);
        }
    }

    #[test]
    fn drift_baseline_follows_the_confirmed_price_while_the_book_is_static() {
        // Poly 真实地从 0.50 涨到 0.54，之后盘口 5 分钟不动（只有心跳，没有新的盘口消息）。
        // 这时赔率更新（新锚）：基准必须是 0.54。以前只在收到盘口的那一刻记确认价，
        // 历史里一直是 0.50，新锚一来就被当成“又漂了 4¢”，无缘无故地撤单
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        h.send(reference(t0, 0.49, 0.51, 1000.0), t0);
        h.send(odds(t0, 1.95, 1.95), t0);
        let t1 = t0 + Duration::seconds(60);
        h.send(reference(t1, 0.53, 0.55, 1000.0), t1);
        assert_eq!(h.quotes(), (None, None), "真实的 +4¢ 漂移：撤单等赔率");
        idle(
            &mut h,
            t1 + Duration::seconds(10),
            t1 + Duration::minutes(5),
            10,
        );
        // 新赔率（公允 ≈ 0.54），赔率自己的时间比我们收到它早 30 秒
        let t2 = t1 + Duration::minutes(5) + Duration::seconds(5);
        h.send(odds(t2 - Duration::seconds(30), 1.80, 2.13), t2);
        let anchor_t = h.market().anchor_ref_time.unwrap();
        let p0 = h.market().refs[&RefSource::Polymarket]
            .series
            .reference_at(anchor_t, STALE)
            .unwrap();
        assert!((p0 - 0.54).abs() < 1e-9, "基准应是已确认的 0.54，实际 {p0}");
        let why = format!("{:?}", h.market().last_decision);
        assert!(!why.contains("自锚定后移动"), "{why}");
    }

    #[test]
    fn first_frame_after_reconnect_is_not_a_confirmed_baseline() {
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        h.send(reference(t0, 0.49, 0.51, 1000.0), t0);
        idle(
            &mut h,
            t0 + Duration::seconds(5),
            t0 + Duration::seconds(15),
            5,
        );
        h.send(
            odds(t0 + Duration::seconds(15), 1.95, 1.95),
            t0 + Duration::seconds(15),
        );
        assert!(h.quotes().0.is_some());
        // 断线重连
        let t1 = t0 + Duration::seconds(20);
        h.send(
            Event::ReferenceDown {
                market: "m".into(),
                source: RefSource::Polymarket,
            },
            t1,
        );
        // 重连后的第一帧是被人推到 0.56 的盘口，同一秒赔率也更新了（新锚）
        let t2 = t1 + Duration::seconds(5);
        h.send(reference(t2, 0.55, 0.57, 1000.0), t2);
        h.send(odds(t2, 1.94, 1.96), t2);
        let st = &h.market().refs[&RefSource::Polymarket];
        assert_eq!(st.confirm.value(t2), None, "第一帧不能直接算已确认");
        let anchor_t = h.market().anchor_ref_time.unwrap();
        let p0 = st.series.reference_at(anchor_t, STALE).unwrap();
        assert!(
            (p0 - 0.50).abs() < 1e-9,
            "基准仍是断线前确认过的 0.50，实际 {p0}"
        );
        // 相对基准 +6¢：保护性撤单
        assert_eq!(h.quotes(), (None, None));
        // 诱导单撤掉，价格回到 0.50：没有假基准，报价恢复
        let t3 = t2 + Duration::seconds(5);
        h.send(reference(t3, 0.49, 0.51, 1000.0), t3);
        assert!(h.quotes().0.is_some(), "{:?}", h.market().last_decision);
    }

    /// 参考市场断线很久、期间赔率变了（新锚）：恢复后的基准是恢复后确认的价格，
    /// 不能拿断线前的旧价去和新锚比（会算出一大笔并不存在的偏差，白白撤单甚至熔断）
    #[test]
    fn anchor_set_during_a_long_reference_outage_is_based_on_the_price_after_it_returns() {
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        h.send(reference(t0, 0.49, 0.51, 1000.0), t0);
        idle(
            &mut h,
            t0 + Duration::seconds(5),
            t0 + Duration::seconds(15),
            5,
        );
        h.send(
            odds(t0 + Duration::seconds(15), 1.95, 1.95),
            t0 + Duration::seconds(15),
        );
        assert!(h.quotes().0.is_some());
        // 断线；10 分钟后赔率大幅变化，锚从 0.50 到 0.62
        let t1 = t0 + Duration::seconds(20);
        h.send(
            Event::ReferenceDown {
                market: "m".into(),
                source: RefSource::Polymarket,
            },
            t1,
        );
        let t2 = t1 + Duration::minutes(10);
        h.send(odds(t2, 1.55, 2.53), t2);
        let fair = h.market().fair.as_ref().unwrap().p;
        assert!((fair - 0.62).abs() < 0.01, "{fair}");
        // 再过 10 分钟恢复：参考市场早就跟着走到新价位了（和新锚一致，离旧价 12¢ 以上）
        let mid = (fair * 100.0).round() / 100.0;
        let t3 = t2 + Duration::minutes(10);
        let mut t = t3;
        while t <= t3 + Duration::seconds(60) {
            h.send(reference(t, mid - 0.01, mid + 0.01, 1000.0), t);
            h.send(Event::Tick, t);
            t += Duration::seconds(5);
        }
        let m = h.market();
        let p0 = m.refs[&RefSource::Polymarket]
            .series
            .reference_at(m.anchor_ref_time.unwrap(), STALE)
            .unwrap();
        assert!(
            (p0 - mid).abs() < 1e-9,
            "基准应是恢复后确认的 {mid}，不是断线前的 0.50：{p0}"
        );
        assert!(m.quoter.halted().is_none(), "{:?}", m.quoter.halted());
        assert!(h.quotes().0.is_some(), "{:?}", m.last_decision);
    }

    /// 断线是事后才发现的（超过 poly_max_age 没有数据也没有心跳）。发现之前如果按心跳
    /// 补记过一次观察，中断时刻会早于那条记录：不能因此一直停在“观察中”
    #[test]
    fn stale_connection_after_a_heartbeat_revival_still_stops_the_observation() {
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        let observing = |h: &Harness| {
            h.market().refs[&RefSource::Polymarket]
                .confirm
                .is_observing()
        };
        h.send(reference(t0, 0.49, 0.51, 1000.0), t0);
        // 40 秒没有任何数据：判定断线
        let mut t = t0 + Duration::seconds(5);
        while t <= t0 + Duration::seconds(40) {
            h.send(Event::Tick, t);
            t += Duration::seconds(5);
        }
        assert!(!observing(&h));
        // 来了一次心跳（连接其实还在）；下一秒的定时评估按心跳恢复观察
        let beat = t0 + Duration::seconds(45);
        h.send(
            Event::ReferenceAlive {
                market: "m".into(),
                source: RefSource::Polymarket,
            },
            beat,
        );
        h.send(Event::Tick, beat + Duration::seconds(1));
        assert!(observing(&h));
        // 从此彻底没有数据：最后一次确认活着是那次心跳，早于上面补记的观察
        let mut t = beat + Duration::seconds(10);
        while t <= beat + Duration::minutes(10) {
            h.send(Event::Tick, t);
            t += Duration::seconds(10);
        }
        assert!(!observing(&h), "断线之后不能还算“观察中”");
        let st = &h.market().refs[&RefSource::Polymarket];
        assert_eq!(st.confirm.value(t), None, "断线 10 分钟后不应该还有确认价");
    }

    #[test]
    fn unobserved_time_is_not_credited_to_the_last_good_price() {
        // 盘口变薄 10 分钟（期间价格从 0.50 走到 0.60）。恢复后的第一帧不能得出“确认价 0.50”
        let t0 = start() - Duration::hours(5);
        let mut h = Harness::new(CFG, t0);
        h.send(reference(t0, 0.49, 0.51, 1000.0), t0);
        idle(
            &mut h,
            t0 + Duration::seconds(5),
            t0 + Duration::seconds(15),
            5,
        );
        let t1 = t0 + Duration::seconds(20);
        h.send(reference(t1, 0.54, 0.56, 5.0), t1); // 太薄：不合格
        let st = &h.market().refs[&RefSource::Polymarket];
        assert!(!st.confirm.is_observing());
        let t2 = t1 + Duration::minutes(10);
        h.send(reference(t2, 0.59, 0.61, 1000.0), t2);
        let st = &h.market().refs[&RefSource::Polymarket];
        assert_eq!(st.confirm.value(t2), None);
        assert_eq!(st.confirm.first_seen(), Some(0.60));
        // 数据和心跳都停了超过 poly_max_age（默认 30 秒）：观察中断，不会把 0.60 一直延长下去
        let t3 = t2 + Duration::seconds(45);
        h.send(Event::Tick, t3);
        let st = &h.market().refs[&RefSource::Polymarket];
        assert!(!st.confirm.is_observing());
        assert_eq!(
            st.confirm.value(t3),
            None,
            "只真的观察了 30 秒之前的那一小段"
        );
    }

    #[test]
    fn steady_reference_drift_is_not_counted_as_toxic_flow() {
        // 参考市场稳定地比基准高 2.5¢（不到撤单线）。这期间的成交，之后价格没动，markout 应该是 0。
        // 以前成交时记的是“报价用的公允价”，结算时用的是“锚 + 全部漂移”，两头口径不同，
        // 每笔成交都会被算成亏 1.7¢，几笔之后就触发毒性冷却
        let t0 = start() - Duration::hours(5);
        let mut l = Live::new(CFG_LIVE, t0);
        l.e.handle(reference(t0, 0.49, 0.51, 1000.0), t0);
        let t1 = t0 + Duration::seconds(15);
        l.e.handle(Event::Tick, t1);
        l.e.handle(odds(t1, 1.95, 1.95), t1);
        // 锚定之后 Poly 涨到 0.525 并停在那里（锚定后 20 秒，明显晚于锚定）
        let t2 = t1 + Duration::seconds(20);
        l.e.handle(
            reference(t1 + Duration::seconds(10), 0.49, 0.51, 1000.0),
            t1 + Duration::seconds(10),
        );
        l.e.handle(Event::Tick, t1 + Duration::seconds(16));
        l.e.handle(reference(t2, 0.515, 0.535, 1000.0), t2);
        let t3 = t2 + Duration::seconds(30);
        l.e.handle(Event::Tick, t3);
        // 估值 = 锚 + 离锚而去的漂移：参考市场从比锚略低的 0.50 涨过锚到 0.525，估值就是 0.525
        let mark = l.m().mark_fair.unwrap();
        let anchor = l.m().fair.as_ref().unwrap().p;
        assert!((mark - 0.525).abs() < 1e-6, "{mark} vs {anchor}");
        let cmds = l.accept_all(t3);
        let ask = cmds
            .iter()
            .rev()
            .find_map(|c| match c {
                VenueCommand::Place {
                    client_id,
                    side: QuoteSide::Ask,
                    price,
                    ..
                } => Some((*client_id, *price)),
                _ => None,
            })
            .expect("有卖单");
        l.exec(
            ExecReport::Fill {
                market: "m".into(),
                client_id: ask.0,
                fill_id: "tox1".into(),
                price: ask.1,
                shares: 10.0,
                fee: 0.0,
                ts: t3,
            },
            t3,
        );
        // 两分多钟后价格没变：结算出来的 markout 是 0
        let t4 = t3 + Duration::seconds(130);
        l.e.handle(
            Event::ReferenceAlive {
                market: "m".into(),
                source: RefSource::Polymarket,
            },
            t4,
        );
        l.e.handle(Event::Tick, t4);
        let tox_cfg = ToxicityConfig::default();
        assert_eq!(l.m().tox.samples, 1);
        assert!(
            l.m().tox.markout(&tox_cfg, t4).abs() < 1e-6,
            "{}",
            l.m().tox.markout(&tox_cfg, t4)
        );
    }
}
