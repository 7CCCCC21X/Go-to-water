//! 报价决策：输入（锚、Poly、自家盘口、持仓、阶段……）→ 全撤 / 报价方案。
//!
//! 决策顺序（任何一步不满足就全撤，撤单永远优先于挂单）：
//! 1. 熔断（粘滞，需人工确认后重启）→ 一次性告警（先启动冷却，任何提前返回都不会吞掉它）
//!    → 阶段（未开盘 / 已截止）→ 新闻窗口
//! 2. 外部赔率锚是否存在、是否过期（过期上限随阶段收紧）
//! 3. 参考市场（Polymarket、Kalshi）校验。只用盘口的冲击价，从不用成交价：
//!    - 所有参考市场都和锚相差 ≥ `basis_halt`，且持续一段时间 → 熔断（疑似映射/结算规则错配，
//!      或 A/B 方向搞反）；只有部分参考市场偏离 → 忽略那几个（可能被操纵、过期或配错）
//!    - 新锚到来时，偏差相对历史均值突变 ≥ `basis_jump` → 冷却（参考市场暂不可用时延后到可用再检查）
//!    - 任一参考市场自锚定时刻以来漂移 ≥ `drift_cancel` → 全撤，等赔率刷新
//!    - 漂移较小时：默认（`ref_mode = defensive`）只做保护性调整——涨了只抬卖价、跌了只压买价；
//!      `symmetric` 才两边一起移，且只用已确认（时间中位数）、各参考市场方向一致的部分
//! 4. 自家盘口（Predict）校验：中间价与公允价偏差 ≥ `basis_halt` → 撤单；
//!    若与 1 − 公允价 接近 → 熔断（token / 订单簿方向疑似配反）
//! 5. 半价差 = 基础 + 离散度 + 漂移 + 偏差 + 过期 + 无锚 + 无 Poly + 毒性，再乘阶段系数
//! 6. 库存偏斜：中心价 = 公允 − max_skew × (净仓 / 上限)
//! 7. 优势保护：加仓方向离公允至少 `min_edge`；减仓方向至少 `reduce_min_edge`
//! 8. 取整（买向下、卖向上）→ 防吃单（用**完整**盘口，不扣自己的单）→ 只比别人好一个 tick
//!    （用扣掉自己单后的盘口）
//! 9. 数量：阶段系数、净仓余量、风控上限（按实际挂单价）、最小下单额；只减仓阶段只挂减仓方向。
//!    方案里带每侧的硬上限，对账时旧单剩余量超过它也必须撤

use super::schedule::Phase;
use crate::pricing::book::{RefSignal, RefSource};
use crate::pricing::consensus::FairValue;
use crate::risk::RiskView;
use crate::types::{QuoteSide, Top, ceil_tick, floor_tick};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};

/// 参考市场的价格变动怎么用到报价上。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum RefMode {
    /// 只做保护性调整（默认）：参考价涨了只抬高卖价、跌了只压低买价。有人在 Poly / Kalshi
    /// 上挂单拉抬或打压，最多让我们报得更保守（少成交），不可能让他拿到更好的价格
    #[default]
    Defensive,
    /// 两边一起平移（成交更多）：只用已确认的（时间中位数）、多个参考市场方向一致的漂移
    Symmetric,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct QuoterConfig {
    // —— 价格网格与范围 ——
    /// 挂单场所的最小价格变动（Predict 市场的 decimalPrecision：2 → 0.01，3 → 0.001）。
    pub tick: f64,
    /// 不在极端尾部挂单。
    pub min_price: f64,
    pub max_price: f64,

    // —— 价差（概率单位，0.01 = 1¢）——
    pub base_half_spread: f64,
    pub min_half_spread: f64,
    /// 需要的半价差超过这个值就不挂（不确定性太大）。
    pub max_half_spread: f64,
    /// 加仓方向距离公允价的最小优势（应覆盖模型误差；Predict 挂单方不收手续费）。
    pub min_edge: f64,
    /// 减仓方向的最小优势（可为 0：平价平仓也可以接受）。
    pub reduce_min_edge: f64,
    /// 已挂单的保留条件：优势仍 ≥ min_edge × keep_edge_frac 就不撤（防抖，保住排队位置）。
    pub keep_edge_frac: f64,
    pub k_dispersion: f64,
    pub k_drift: f64,
    pub k_basis: f64,
    /// 锚年龄超过宽限期后，每分钟加宽多少。
    pub stale_grace_secs: f64,
    pub stale_per_min: f64,
    /// 没有锐庄锚（只有软庄中位数）时额外加宽。
    pub unanchored_extra: f64,
    /// 没有可用 Poly 参考时额外加宽。
    pub no_poly_extra: f64,
    pub caution_spread_mult: f64,
    pub reduce_spread_mult: f64,

    // —— Poly 参考 ——
    /// 用 Poly 自锚定以来的漂移修正公允价的比例 β。
    pub poly_beta: f64,
    pub poly_max_adjust: f64,
    /// Poly 中间价 ±poly_depth_band 内、**每一侧**的挂单金额（买单按价格、卖单按 1−价格，
    /// 即吃掉它真正要花的钱）低于此值时，不信任其信号。
    pub poly_min_depth: f64,
    pub poly_max_spread: f64,
    pub drift_cancel: f64,
    /// 任一参考市场自锚定后移动这么多（还没到 `drift_cancel`）：照常报价，但请求提前刷新赔率
    /// （参考市场先动，马上去看博彩公司动没动）。0 = 不提前刷新。同一个锚下，参考市场每再多走
    /// 这么多才再请求一次，被人来回推不会一直刷
    pub refresh_drift: f64,
    pub basis_jump: f64,
    pub basis_halt: f64,
    pub basis_ewma_alpha: f64,
    /// 参考市场（Polymarket / Kalshi）怎么影响报价，见 [`RefMode`]。默认 defensive。
    pub ref_mode: RefMode,
    pub require_poly: bool,
    pub cooldown_secs: i64,

    // —— 自家盘口校验 ——
    /// 自家盘口（别人的单）买卖价差不超过这个值时，才用它的中间价做方向/偏差校验。
    pub venue_check_max_spread: f64,
    /// 方向校验（疑似 A/B 配反 → 熔断）要求自家盘口每侧最优档至少这么多 USDT：
    /// 防止别人挂一两股的“尘埃单”就让我们熔断。
    pub venue_check_min_notional: f64,

    // —— 锚的新鲜度上限（秒，按阶段）——
    pub max_anchor_age_normal_secs: f64,
    pub max_anchor_age_caution_secs: f64,
    pub max_anchor_age_reduce_secs: f64,

    // —— 库存与数量（股）——
    pub max_net_shares: f64,
    /// 满仓时报价中心偏移多少。
    pub max_skew: f64,
    pub base_size: f64,
    pub min_size: f64,
    pub size_step: f64,
    pub caution_size_mult: f64,
    /// 单笔买单最少花多少 USDT（Predict：买单价值至少 1 USDT，否则 `create_order_min_order_value_not_met`）。
    pub min_notional: f64,

    /// 别人的最优价比我们的极限价差很多时，只比别人好一个 tick，不白送优势。
    pub improve_one_tick_only: bool,
}

impl QuoterConfig {
    /// Poly 信号够不够格用来定价（深度、价差）。引擎写漂移基准序列时也用同一个标准。
    pub fn poly_signal_ok(&self, s: &RefSignal) -> bool {
        s.depth_notional >= self.poly_min_depth && s.spread <= self.poly_max_spread
    }
}

impl Default for QuoterConfig {
    fn default() -> Self {
        Self {
            tick: 0.01,
            min_price: 0.03,
            max_price: 0.97,
            base_half_spread: 0.015,
            min_half_spread: 0.01,
            max_half_spread: 0.06,
            min_edge: 0.01,
            reduce_min_edge: 0.0,
            keep_edge_frac: 0.5,
            k_dispersion: 1.0,
            k_drift: 0.5,
            k_basis: 0.25,
            stale_grace_secs: 120.0,
            stale_per_min: 0.001,
            unanchored_extra: 0.01,
            no_poly_extra: 0.005,
            caution_spread_mult: 1.3,
            reduce_spread_mult: 1.6,
            poly_beta: 0.8,
            poly_max_adjust: 0.02,
            poly_min_depth: 100.0,
            poly_max_spread: 0.04,
            drift_cancel: 0.03,
            refresh_drift: 0.015,
            basis_jump: 0.025,
            basis_halt: 0.10,
            basis_ewma_alpha: 0.3,
            ref_mode: RefMode::Defensive,
            require_poly: false,
            cooldown_secs: 60,
            venue_check_max_spread: 0.10,
            venue_check_min_notional: 50.0,
            max_anchor_age_normal_secs: 1800.0,
            max_anchor_age_caution_secs: 300.0,
            max_anchor_age_reduce_secs: 300.0,
            max_net_shares: 300.0,
            max_skew: 0.02,
            base_size: 50.0,
            min_size: 5.0,
            size_step: 1.0,
            caution_size_mult: 0.5,
            min_notional: 1.0,
            improve_one_tick_only: true,
        }
    }
}

/// 报价所需的全部输入（由引擎组装）。
#[derive(Debug, Clone)]
pub struct QuoteInputs {
    pub now: DateTime<Utc>,
    pub phase: Phase,
    pub blackout: Option<String>,
    pub fair: Option<FairValue>,
    /// 锚的序号：赔率真正变化（或按期重新定基）时 +1。
    pub anchor_seq: u64,
    /// 参考市场（引擎已剔除断线、过期、标记不可用的）。
    pub refs: Vec<RefInput>,
    /// 自家盘口完整视图（含自己的挂单）：用于防吃单。宁可多看到流动性，也不能漏看。
    pub venue_raw: Top,
    /// 自家盘口里“别人”的最优价（扣掉自己的挂单和刚撤掉的影子单）：用于只让一个 tick、方向校验。
    pub venue_top: Top,
    pub risk: RiskView,
    /// 毒性带来的半价差加宽。
    pub toxicity_penalty: f64,
    /// 一次性告警（扫单、markout 跌破阈值）→ 触发冷却。
    pub alarm: Option<String>,
}

/// 一个参考市场的输入。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RefInput {
    pub source: RefSource,
    /// 最新一帧（冲击价、深度、价差）
    pub latest: RefSignal,
    /// 确认价：最近一段时间按时长加权的中位数（观察时间还不够时为 None）
    pub confirmed: Option<f64>,
    /// 锚定时刻的参考价（漂移基准）：引擎按确认价的滞后对齐过（取锚定后半个确认窗口时的确认价，
    /// 它反映的正是锚定那一刻的价格）。锚刚变、还没到那个时刻时为 None
    pub at_anchor: Option<f64>,
    /// 锚定时刻之前最后一个确认价（刚断线不久的话沿用断线前的）。`at_anchor` 还不知道的那
    /// 半个窗口里当漂移基准用：重连后被人推过的第一帧不能当基准，赔率刚变时参考市场的大幅变动
    /// 也要能看出来。只用于漂移（保护性），不用于偏差统计和对称平移
    pub prior: Option<f64>,
    /// 这一段连续观察里第一次看到的参考价：还没有确认价时的临时基准，只用于保护性判断
    pub first_seen: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct QuoteLevel {
    pub price: f64,
    pub size: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct QuotePlan {
    /// 融合后的公允价（锚 + Poly 漂移修正）。
    pub fair: f64,
    /// 库存偏斜后的中心价。
    pub reservation: f64,
    pub half_spread: f64,
    pub bid: Option<QuoteLevel>,
    pub ask: Option<QuoteLevel>,
    /// 已挂买单价格 ≤ 此值才保留；已挂卖单 ≥ ask_keep_min 才保留。
    pub bid_keep_max: f64,
    pub ask_keep_min: f64,
    /// 每侧硬上限（风控、净仓余量、只减仓）：已挂单剩余量超过它也必须撤。
    pub bid_max_size: f64,
    pub ask_max_size: f64,
    /// 两侧都买入、USDT 不够同时挂满时，分给每侧的 USDT（否则为无穷大）。已挂单按它自己的价格核对。
    pub bid_budget: f64,
    pub ask_budget: f64,
    /// 算这份报价用的风险视图：保留旧单时要按旧单自己的价格重新核对额度。
    pub risk: Option<RiskView>,
    pub notes: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub enum Decision {
    CancelAll {
        reason: String,
        /// 熔断（需人工处理）。
        halt: bool,
        /// 建议立即刷新外部赔率（预算允许时）。
        refresh_anchor: bool,
    },
    Quote(QuotePlan),
}

impl Decision {
    pub fn cancel(reason: impl Into<String>) -> Self {
        Decision::CancelAll {
            reason: reason.into(),
            halt: false,
            refresh_anchor: false,
        }
    }

    fn cancel_refresh(reason: impl Into<String>) -> Self {
        Decision::CancelAll {
            reason: reason.into(),
            halt: false,
            refresh_anchor: true,
        }
    }

    pub fn halt(reason: impl Into<String>) -> Self {
        Decision::CancelAll {
            reason: reason.into(),
            halt: true,
            refresh_anchor: false,
        }
    }

    /// 用于日志去重的简短状态。
    pub fn summary(&self) -> String {
        match self {
            Decision::CancelAll { reason, halt, .. } => {
                format!("{}: {reason}", if *halt { "熔断" } else { "撤单" })
            }
            Decision::Quote(p) => format!(
                "报价 fair={:.3} bid={} ask={}",
                p.fair,
                p.bid
                    .map_or("-".into(), |l| format!("{:.3}x{}", l.price, l.size)),
                p.ask
                    .map_or("-".into(), |l| format!("{:.3}x{}", l.price, l.size)),
            ),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Quoter {
    pub cfg: QuoterConfig,
    basis_ewma: Option<f64>,
    /// 已完成 basis 检查的锚序号（Poly 不可用时不推进，等可用时补做检查）。
    checked_anchor_seq: u64,
    cooldown_until: Option<DateTime<Utc>>,
    cooldown_reason: String,
    halted: Option<String>,
    /// 自家盘口“像是配反了”的连续观察。
    flip_seen: Option<Streak>,
    /// 所有参考市场都和锚差很多的连续观察。
    basis_seen: Option<Streak>,
    /// 参考市场说过“锚差很多”，之后还没有任何已确认的参考价和锚对得上：这期间不挂单。
    /// 熔断要连续确认 30 秒；没有这个标记的话，参考市场在确认前消失（断线、盘口变薄），
    /// 我们就会带着一个可能配反了的锚恢复报价。
    basis_suspect: Option<String>,
    /// 上一次评估时，参考市场自锚定以来移动最多的那个移动了多少（概率，绝对值）。
    last_drift: f64,
}

/// 连续看到某个异常的记录。
#[derive(Debug, Clone, Copy, PartialEq)]
struct Streak {
    since: DateTime<Utc>,
    last: DateTime<Utc>,
    n: u32,
}

/// 两次看到之间最多隔这么久还算“连续”。隔得更久（中间没有评估过：新闻窗口、锚过期……）
/// 就重新开始计——“持续 30 秒”必须是真的一直看到，不能是相隔十分钟的两次一瞥。
const STREAK_MAX_GAP_SECS: i64 = 10;

/// 又看到一次：接上之前的记录，或者重新开始。
fn bump(streak: &mut Option<Streak>, now: DateTime<Utc>) -> Streak {
    let s = match *streak {
        Some(s) if now >= s.last && now - s.last <= Duration::seconds(STREAK_MAX_GAP_SECS) => {
            Streak {
                last: now,
                n: s.n + 1,
                ..s
            }
        }
        _ => Streak {
            since: now,
            last: now,
            n: 1,
        },
    };
    *streak = Some(s);
    s
}

/// 参考市场和锚严重不符要持续这么久、看到这么多次才熔断（之前只撤单）：
/// 有人短时间把参考市场推开，最多让我们暂停报价，不会让我们熔断到人工处理。
const BASIS_CONFIRM_COUNT: u32 = 3;
const BASIS_CONFIRM_SECS: i64 = 30;

/// 计算中的一个参考市场。
struct RefCalc {
    label: &'static str,
    /// 现在还没有确认价：只参与保护性判断（撤单、往保守方向调），不能熔断、不能记成或解除
    /// “锚存疑”、不参与偏差统计和对称平移，也不能让一个已确认、说锚差很多的参考市场被忽略
    provisional: bool,
    latest: f64,
    confirmed: Option<f64>,
    /// 锚 − 参考市场现在的价格（已确认的用确认价，没确认的用最新一帧）。判断“锚和参考市场
    /// 差很多”（配错比赛、方向反了）用它：锚定时刻的价格会因为确认的滞后而落后，赔率和参考
    /// 市场一起变动时会被当成一大笔偏差
    basis: f64,
    /// 锚 − 锚定时刻的参考价：锚变了以后，新锚和参考市场的结构性偏差（偏差突变检查用）
    basis_at_anchor: Option<f64>,
    raw_drift: f64,
    conf_drift: f64,
}

/// 参考市场相对漂移基准的移动 `drift` 里，真正“离锚而去”的那部分。`basis0` = 基准价 − 锚。
///
/// 朝着锚靠拢、把锚定时的偏差抹平的那一段不算漂移：赔率先动、参考市场几秒后才跟上来时，
/// 锚是新的，并没有过时（以前这会被当成一大笔漂移，撤单等刷新，刷新回来指纹不变，一停就是
/// 十几分钟）。越过锚以后的部分照算。
pub fn away_from_anchor(drift: f64, basis0: f64) -> f64 {
    if drift * basis0 < 0.0 {
        drift.signum() * (drift.abs() - basis0.abs()).max(0.0)
    } else {
        drift
    }
}

fn median(mut v: Vec<f64>) -> Option<f64> {
    if v.is_empty() {
        return None;
    }
    v.sort_by(|a, b| a.total_cmp(b));
    let n = v.len();
    Some(if n % 2 == 1 {
        v[n / 2]
    } else {
        0.5 * (v[n / 2 - 1] + v[n / 2])
    })
}

/// 疑似 A/B 配反要连续看到这么多次、跨越这么久才熔断（之前只撤单）。
const FLIP_CONFIRM_COUNT: u32 = 3;
const FLIP_CONFIRM_SECS: i64 = 10;
/// 公允价离 0.5 至少这么远，才能区分“盘口 ≈ 1−公允价”和“盘口 ≈ 公允价”。
const FLIP_MIN_DISTANCE: f64 = 0.10;

fn secs(d: Duration) -> f64 {
    d.num_milliseconds() as f64 / 1000.0
}

impl Quoter {
    pub fn new(cfg: QuoterConfig) -> Self {
        Self {
            cfg,
            basis_ewma: None,
            checked_anchor_seq: 0,
            cooldown_until: None,
            cooldown_reason: String::new(),
            halted: None,
            flip_seen: None,
            basis_seen: None,
            basis_suspect: None,
            last_drift: 0.0,
        }
    }

    /// 上一次评估时参考市场自锚定以来最大的移动（绝对值；没有可用的参考市场时为 0）。
    pub fn last_drift(&self) -> f64 {
        self.last_drift
    }

    pub fn halted(&self) -> Option<&str> {
        self.halted.as_deref()
    }

    /// 锚存疑（参考市场说过锚差很多、还没被确认没问题）的原因。
    pub fn suspect(&self) -> Option<&str> {
        self.basis_suspect.as_deref()
    }

    /// 锚与参考市场偏差的平滑值（检查偏差突变用；还没检查过任何锚时为 None）。
    pub fn basis_ewma(&self) -> Option<f64> {
        self.basis_ewma
    }

    /// 人工确认后解除熔断（也清掉“锚存疑”）。
    pub fn reset_halt(&mut self) {
        self.halted = None;
        self.basis_ewma = None;
        self.basis_suspect = None;
        self.basis_seen = None;
        // 解除前看到的“反向”次数也作废：否则解除后 10 秒内再看到一次就凑够次数又熔断
        self.flip_seen = None;
    }

    pub fn halt(&mut self, reason: impl Into<String>) {
        self.halted = Some(reason.into());
    }

    /// 恢复重启前的“锚存疑”。
    pub fn restore_suspect(&mut self, why: impl Into<String>) {
        self.basis_suspect = Some(why.into());
    }

    fn start_cooldown(&mut self, now: DateTime<Utc>, reason: String) {
        let until = now + Duration::seconds(self.cfg.cooldown_secs);
        // 已在更长的冷却里：不缩短
        if self.cooldown_until.is_none_or(|u| u < until) {
            self.cooldown_until = Some(until);
            self.cooldown_reason = reason;
        }
    }

    pub fn decide(&mut self, x: &QuoteInputs) -> Decision {
        self.last_drift = 0.0;
        if let Some(r) = &self.halted {
            return Decision::halt(r.clone());
        }
        // 一次性告警最先处理：后面任何提前返回（漂移撤单、无锚……）都不能把它吞掉
        if let Some(alarm) = &x.alarm {
            self.start_cooldown(x.now, alarm.clone());
        }
        match x.phase {
            Phase::NotOpen => return Decision::cancel("离开赛还太远，未到挂单时间"),
            Phase::Closed => return Decision::cancel("已到开赛前截止时间，全撤，不带单进滚球"),
            _ => {}
        }
        if let Some(b) = &x.blackout {
            return Decision::cancel(format!("新闻/阵容窗口：{b}"));
        }
        let Some(fv) = x.fair.as_ref() else {
            return Decision::cancel_refresh("没有可用的外部赔率锚");
        };
        let c = self.cfg.clone();

        let age = secs(x.now - fv.as_of).max(0.0);
        let max_age = match x.phase {
            Phase::Caution => c.max_anchor_age_caution_secs,
            Phase::ReduceOnly => c.max_anchor_age_reduce_secs,
            _ => c.max_anchor_age_normal_secs,
        };
        if age > max_age {
            return Decision::cancel_refresh(format!(
                "赔率锚 {age:.0}s 未更新（本阶段上限 {max_age:.0}s）"
            ));
        }

        let fair = fv.p;
        let mut extra = 0.0;
        let mut notes = Vec::new();
        // 参考市场对买价 / 卖价中心的调整（默认只做保护性调整，见 RefMode）
        let mut bid_shift = 0.0;
        let mut ask_shift = 0.0;

        let mut refs: Vec<RefCalc> = x
            .refs
            .iter()
            .filter(|r| c.poly_signal_ok(&r.latest))
            .map(|r| {
                // 漂移基准：锚定时刻的参考价；还不知道（锚刚变）时用锚定时刻之前最后一个确认价，
                // 再没有就用现在的确认价、这段观察里第一次看到的价格
                let p0 = r
                    .at_anchor
                    .or(r.prior)
                    .or(r.confirmed)
                    .or(r.first_seen)
                    .unwrap_or(r.latest.micro);
                RefCalc {
                    label: r.source.label(),
                    provisional: r.confirmed.is_none(),
                    latest: r.latest.micro,
                    confirmed: r.confirmed,
                    basis: fv.p - r.confirmed.unwrap_or(r.latest.micro),
                    basis_at_anchor: r.at_anchor.map(|a| fv.p - a),
                    raw_drift: away_from_anchor(r.latest.micro - p0, p0 - fv.p),
                    conf_drift: match (r.confirmed, r.at_anchor) {
                        (Some(cf), Some(a)) => away_from_anchor(cf - a, a - fv.p),
                        _ => 0.0,
                    },
                }
            })
            .collect();
        self.last_drift = refs.iter().map(|r| r.raw_drift.abs()).fold(0.0, f64::max);
        if refs.is_empty() {
            self.basis_seen = None;
            if let Some(why) = &self.basis_suspect {
                // 参考市场最后一次说的是“锚差很多”，然后它不可用了。没有参考价确认锚没问题之前
                // 不能恢复报价：真是方向配反 / 比赛对错的话，参考市场时有时无，每次它一消失
                // 我们就会按错的价格挂出去
                return Decision::cancel(format!(
                    "{why}，之后参考市场不可用：等它恢复并和锚对得上再挂单（确认没问题也可以人工 unhalt）"
                ));
            }
            if c.require_poly {
                return Decision::cancel(
                    "参考市场（Polymarket / Kalshi）都不可用（断线/深度不足/价差过宽）",
                );
            }
            extra += c.no_poly_extra;
            notes.push("无可用参考市场，加宽".into());
        } else {
            // —— 锚与参考市场的偏差 ——
            // 现在差很多、而且锚定时刻（知道的话）也差很多，才算“锚和参考市场对不上”（比赛配错、
            // A/B 反了）。锚定时刻对得上、之后参考市场才走开的，是锚过时了（突发消息、赔率还没
            // 更新）：交给下面的漂移检查撤单等赔率刷新，不能当成配错去熔断
            let far = |r: &RefCalc| {
                r.basis.abs() >= c.basis_halt
                    && r.basis_at_anchor.is_none_or(|b| b.abs() >= c.basis_halt)
            };
            let names = refs.iter().map(|r| r.label).collect::<Vec<_>>().join(" / ");
            let confirmed: Vec<&RefCalc> = refs.iter().filter(|r| !r.provisional).collect();
            if !confirmed.is_empty() && confirmed.iter().all(|r| far(r)) {
                // 已确认的参考市场都和锚差很多：多半是比赛映射 / 结算规则错了，或 A/B 方向搞反。
                // 记成“存疑”（重启也保持），不挂单；连还没确认的也都差很多、并且连续看到一段时间
                // 才熔断——还没确认的参考市场和锚对得上时不熔断，但也不能拿它当理由照常报价
                //（以前一个刚连上、还没确认的参考市场就能让已确认的那个被忽略，按配反的锚挂单）
                let all_far = refs.iter().all(far);
                let r = confirmed
                    .iter()
                    .min_by(|a, b| a.basis.abs().total_cmp(&b.basis.abs()))
                    .expect("非空");
                let price = r.confirmed.unwrap_or(r.latest);
                self.basis_suspect = Some(format!(
                    "{} 曾显示锚 {:.3} 偏差 {:+.1}¢",
                    r.label,
                    fv.p,
                    r.basis * 100.0
                ));
                if !all_far {
                    self.basis_seen = None;
                    return Decision::cancel(format!(
                        "锚 {:.3} 与已确认的 {} {:.3} 相差 {:+.1}¢，只有还没确认的参考价和锚对得上：先不挂单",
                        fv.p,
                        r.label,
                        price,
                        r.basis * 100.0
                    ));
                }
                let streak = bump(&mut self.basis_seen, x.now);
                let held = x.now - streak.since;
                if streak.n >= BASIS_CONFIRM_COUNT && held >= Duration::seconds(BASIS_CONFIRM_SECS)
                {
                    let flipped = ((1.0 - fv.p) - price).abs();
                    let reason = if flipped < c.basis_jump {
                        format!(
                            "锚 {:.3} 与 {names} {:.3} 相差 {:+.1}¢，而 1−锚 只差 {:.1}¢（持续 {}s）：疑似 A/B 方向搞反，熔断",
                            fv.p,
                            price,
                            r.basis * 100.0,
                            flipped * 100.0,
                            held.num_seconds()
                        )
                    } else {
                        format!(
                            "锚 {:.3} 与 {names} {:.3} 相差 {:+.1}¢（持续 {}s）：疑似比赛映射或结算规则不一致（整场/单图、弃赛、加时），熔断",
                            fv.p,
                            price,
                            r.basis * 100.0,
                            held.num_seconds()
                        )
                    };
                    self.halted = Some(reason.clone());
                    return Decision::halt(reason);
                }
                return Decision::cancel(format!(
                    "锚 {:.3} 与 {names} {:.3} 相差 {:+.1}¢（确认中，已持续 {}s），暂不挂单",
                    fv.p,
                    price,
                    r.basis * 100.0,
                    held.num_seconds()
                ));
            }
            self.basis_seen = None;
            if let Some(why) = &self.basis_suspect {
                // 之前已确认的参考市场说锚差很多。要有一个**已确认**的参考价和锚对得上才算解除：
                // 刚恢复、还没确认的第一眼不算（哪怕历史上的锚定价和锚对得上）
                if confirmed.iter().any(|r| !far(r)) {
                    self.basis_suspect = None;
                } else {
                    return Decision::cancel(format!(
                        "{why}，现在的参考价还没确认：确认和锚对得上之后再挂单"
                    ));
                }
            }
            if confirmed.is_empty() && refs.iter().all(far) {
                // 都还没确认、最新一帧都离锚很远：这一刻先不挂，但不记成“存疑”
                // （挂一下就撤的单不能让我们长时间停挂）
                return Decision::cancel(format!(
                    "{names} 的最新价离锚 {:.3} 很远（还没确认），先不挂单",
                    fv.p
                ));
            }
            if refs.iter().any(far) {
                // 只有部分参考市场和锚差很多：那几个可能被操纵、过期或配错，不用它们
                for r in refs.iter().filter(|r| far(r)) {
                    notes.push(format!(
                        "{} 与锚相差 {:+.1}¢，其他参考市场正常：忽略 {}",
                        r.label,
                        r.basis * 100.0,
                        r.label
                    ));
                }
                refs.retain(|r| !far(r));
            }
            // 偏差统计（突变 → 冷却）：新锚和锚定时刻参考价的偏差。锚定时刻的价格还不知道（锚刚变）
            // 就留到知道之后再检查这个锚
            let confirmed_basis = median(
                refs.iter()
                    .filter(|r| !r.provisional)
                    .filter_map(|r| r.basis_at_anchor)
                    .collect(),
            );
            if let Some(basis) = confirmed_basis
                && x.anchor_seq != self.checked_anchor_seq
            {
                if let Some(b) = self.basis_ewma
                    && (basis - b).abs() >= c.basis_jump
                {
                    self.start_cooldown(
                        x.now,
                        format!(
                            "锚与参考市场的偏差突变 {:+.1}¢ → {:+.1}¢",
                            b * 100.0,
                            basis * 100.0
                        ),
                    );
                }
                self.basis_ewma = Some(match self.basis_ewma {
                    None => basis,
                    Some(b) => b + c.basis_ewma_alpha * (basis - b),
                });
                self.checked_anchor_seq = x.anchor_seq;
            }
            // —— 漂移 ——
            // 任何一个参考市场大幅移动：撤单等赔率刷新（防守动作，被人推一下最多让我们暂停）
            let worst = refs
                .iter()
                .max_by(|a, b| a.raw_drift.abs().total_cmp(&b.raw_drift.abs()))
                .expect("非空");
            let max_raw = worst.raw_drift.abs();
            if max_raw >= c.drift_cancel {
                return Decision::cancel_refresh(format!(
                    "{} 自锚定后移动 {:+.1}¢，锚可能已过时，撤单等赔率刷新",
                    worst.label,
                    worst.raw_drift * 100.0
                ));
            }
            let lim = |d: f64| d.clamp(-c.poly_max_adjust, c.poly_max_adjust);
            match c.ref_mode {
                RefMode::Defensive => {
                    // 涨了只抬卖价、跌了只压买价：被人拉抬 / 打压，最多让我们报得更保守
                    let up = refs.iter().map(|r| r.raw_drift).fold(0.0, f64::max);
                    let down = refs.iter().map(|r| r.raw_drift).fold(0.0, f64::min);
                    ask_shift = c.poly_beta * lim(up);
                    bid_shift = c.poly_beta * lim(down);
                }
                RefMode::Symmetric => {
                    // 两边一起移：只用已确认的、所有参考市场方向一致的那部分
                    // （还没确认的参考市场确认漂移记 0，所以有一个没确认就不移）
                    let d = if refs.iter().all(|r| r.conf_drift > 0.0) {
                        refs.iter()
                            .map(|r| r.conf_drift)
                            .fold(f64::INFINITY, f64::min)
                    } else if refs.iter().all(|r| r.conf_drift < 0.0) {
                        refs.iter()
                            .map(|r| r.conf_drift)
                            .fold(f64::NEG_INFINITY, f64::max)
                    } else {
                        0.0
                    };
                    bid_shift = c.poly_beta * lim(d);
                    ask_shift = bid_shift;
                }
            }
            let basis = median(refs.iter().map(|r| r.basis).collect()).unwrap_or(0.0);
            extra += c.k_drift * max_raw + c.k_basis * basis.abs();
            notes.push(
                refs.iter()
                    .map(|r| {
                        format!(
                            "{} 参考 {:.3}（{}）漂移 {:+.3} 偏差 {:+.3}",
                            r.label,
                            r.latest,
                            match r.confirmed {
                                Some(cf) => format!("确认 {cf:.3}"),
                                None => "确认中".to_string(),
                            },
                            r.raw_drift,
                            r.basis
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("；"),
            );
        }

        // 自家盘口方向/偏差校验（只用别人的单，且盘口不能太宽）
        if let (Some(b), Some(a)) = (x.venue_top.bid, x.venue_top.ask)
            && a.price > b.price
            && a.price - b.price <= c.venue_check_max_spread
        {
            let mid = 0.5 * (a.price + b.price);
            let dev = fv.p - mid;
            if dev.abs() >= c.basis_halt {
                let flipped = ((1.0 - fv.p) - mid).abs();
                // 买一按价格、卖一按 1−价格算真金：吃掉它要花的钱
                let deep = b.price * b.size >= c.venue_check_min_notional
                    && (1.0 - a.price) * a.size >= c.venue_check_min_notional;
                let looks_flipped =
                    flipped < c.basis_jump && (fv.p - 0.5).abs() >= FLIP_MIN_DISTANCE && deep;
                if looks_flipped {
                    let Streak { since, n, .. } = bump(&mut self.flip_seen, x.now);
                    if n >= FLIP_CONFIRM_COUNT
                        && x.now - since >= Duration::seconds(FLIP_CONFIRM_SECS)
                    {
                        let reason = format!(
                            "Predict 盘口中间价 {mid:.3} 与公允价 {:.3} 相差 {:+.1}¢，而与 1−公允价 只差 {:.1}¢（连续 {n} 次）：\
                             token_a/token_b 或 book_outcome 疑似配反，熔断",
                            fv.p,
                            dev * 100.0,
                            flipped * 100.0
                        );
                        self.halted = Some(reason.clone());
                        return Decision::halt(reason);
                    }
                    return Decision::cancel(format!(
                        "Predict 盘口中间价 {mid:.3} ≈ 1−公允价，疑似 A/B 配反（确认中 {n}/{FLIP_CONFIRM_COUNT}），暂不挂单"
                    ));
                }
                self.flip_seen = None;
                return Decision::cancel(format!(
                    "Predict 盘口中间价 {mid:.3} 与公允价 {:.3} 相差 {:+.1}¢，暂不挂单",
                    fv.p,
                    dev * 100.0
                ));
            }
        }
        self.flip_seen = None;

        if let Some(until) = self.cooldown_until {
            if x.now < until {
                return Decision::cancel(format!("冷却中（{}）", self.cooldown_reason));
            }
            self.cooldown_until = None;
        }
        // 买价 / 卖价各自的中心（参考市场调整后）；越出 (0, 1) 的截回来（之后的报价还受 min/max_price 约束）
        let fair_bid = (fair + bid_shift).clamp(0.001, 0.999);
        let fair_ask = (fair + ask_shift).clamp(0.001, 0.999);
        let fair = 0.5 * (fair_bid + fair_ask);

        // —— 半价差 ——
        let stale_pen = ((age - c.stale_grace_secs).max(0.0) / 60.0) * c.stale_per_min;
        let mut h = c.base_half_spread
            + c.k_dispersion * fv.dispersion
            + extra
            + stale_pen
            + if fv.anchored { 0.0 } else { c.unanchored_extra }
            + x.toxicity_penalty;
        h *= match x.phase {
            Phase::Caution => c.caution_spread_mult,
            Phase::ReduceOnly => c.reduce_spread_mult,
            _ => 1.0,
        };
        h = h.max(c.min_half_spread).max(c.min_edge);
        if h > c.max_half_spread {
            return Decision::cancel(format!(
                "所需半价差 {:.1}¢ 超过上限 {:.1}¢，不确定性太大",
                h * 100.0,
                c.max_half_spread * 100.0
            ));
        }

        // —— 库存偏斜 ——
        let net = x.risk.net;
        let inv = (net / c.max_net_shares.max(1e-9)).clamp(-1.0, 1.0);
        let skew = c.max_skew * inv;
        let reservation = fair - skew;

        // —— 优势保护 ——
        // 只有整笔单都在减仓（不会越过零变成反向持仓）时才用较低的减仓门槛：
        // 净仓 +1 股时，50 股的卖单有 49 股是在开新空仓。浮点尘埃（1e-16）也不算持仓
        let mult = if x.phase == Phase::Caution {
            c.caution_size_mult
        } else {
            1.0
        };
        let base = c.base_size * mult;
        let reducing_size = if x.phase == Phase::ReduceOnly {
            1e-9 // 只减仓阶段数量本来就不超过净仓
        } else {
            base.max(1e-9)
        };
        // 净仓按“刚撤掉、仍可能成交的同侧单已经成交”算（见 RiskView::reducible）：刚撤掉一张
        // 50 股的减仓卖单，它可能已经卖出去了，新的卖单就可能是在开反向仓，不能再享受减仓门槛
        let bid_increases = x.risk.reducible(QuoteSide::Bid) < reducing_size - 1e-9;
        let ask_increases = x.risk.reducible(QuoteSide::Ask) < reducing_size - 1e-9;
        let bid_edge = if bid_increases {
            c.min_edge
        } else {
            c.reduce_min_edge
        };
        let ask_edge = if ask_increases {
            c.min_edge
        } else {
            c.reduce_min_edge
        };
        let bid_limit = floor_tick((fair_bid - skew - h).min(fair_bid - bid_edge), c.tick);
        let ask_limit = ceil_tick((fair_ask - skew + h).max(fair_ask + ask_edge), c.tick);

        // —— 盘口感知 ——
        let mut bid = bid_limit;
        let mut ask = ask_limit;
        // 防吃单：用完整盘口（含自己的单）。扣掉自己的单可能把同价位的别人的单也扣掉，从而误以为可以穿价
        if let Some(oa) = x.venue_raw.ask {
            bid = bid.min(floor_tick(oa.price - c.tick, c.tick));
        }
        if let Some(ob) = x.venue_raw.bid {
            ask = ask.max(ceil_tick(ob.price + c.tick, c.tick));
        }
        if c.improve_one_tick_only {
            if let Some(ob) = x.venue_top.bid {
                let cap = floor_tick(ob.price + c.tick, c.tick);
                if cap < bid {
                    bid = cap.max(c.min_price).min(bid);
                    notes.push(format!("别人最优买价 {:.3}，只加价一个 tick", ob.price));
                }
            }
            if let Some(oa) = x.venue_top.ask {
                let floor = ceil_tick(oa.price - c.tick, c.tick);
                if floor > ask {
                    ask = floor.min(c.max_price).max(ask);
                    notes.push(format!("别人最优卖价 {:.3}，只让价一个 tick", oa.price));
                }
            }
        }
        let eps = 1e-9;
        let bid_ok = bid >= c.min_price - eps && bid <= c.max_price + eps;
        let ask_ok = ask >= c.min_price - eps && ask <= c.max_price + eps && ask > bid + eps;

        // —— 数量 ——
        let step = c.size_step.max(0.01);
        let floor_step = |s: f64| ((s / step) + 1e-9).floor() * step;
        let ceil_step = |s: f64| ((s / step) - 1e-9).ceil() * step;
        // 硬上限：净仓余量 + 风控（按实际挂单价）+ 只减仓。同侧刚撤掉、仍可能成交的量按已成交算
        // （见 RiskView::with_pending），否则撤一张挂一张、两张都成交就会超出净仓上限或减过头
        let mut bid_max = x
            .risk
            .net_room(QuoteSide::Bid, c.max_net_shares)
            .min(x.risk.cap(QuoteSide::Bid, bid));
        let mut ask_max = x
            .risk
            .net_room(QuoteSide::Ask, c.max_net_shares)
            .min(x.risk.cap(QuoteSide::Ask, ask));
        if x.phase == Phase::ReduceOnly {
            if net > 1e-9 {
                bid_max = 0.0;
                ask_max = ask_max.min(x.risk.reducible(QuoteSide::Ask));
            } else if net < -1e-9 {
                ask_max = 0.0;
                bid_max = bid_max.min(x.risk.reducible(QuoteSide::Bid));
            } else {
                return Decision::cancel("只减仓阶段，且没有持仓");
            }
        }
        // 整单卖出手上的持仓：不占 USDT；Predict 限价卖单至少 1 股
        let min_sell = ceil_step(c.min_size.max(1.0));
        // 手上能卖的全部（按数量步长向下取整，不向上凑：凑上去的那一点点并不在手上）
        let sell_all = |max: f64, sellable: f64| -> Option<QuoteLevel> {
            let size = ((sellable.min(max) + crate::risk::SELL_EPS) / step).floor() * step;
            (size > 0.0 && size >= min_sell - 1e-9).then_some(QuoteLevel { price: 0.0, size })
        };
        let mut size_for = |side_ok: bool,
                            cost: f64,
                            max: f64,
                            sellable: f64,
                            reducing_only: Option<f64>,
                            label: &str|
         -> Option<QuoteLevel> {
            if !side_ok {
                return None;
            }
            let mut size = floor_step(base.min(max));
            if size > 0.0 && crate::risk::covers(sellable, size) {
                return (size >= min_sell - 1e-9).then_some(QuoteLevel { price: 0.0, size });
            }
            // 最小下单额：不够就在硬上限内补足；补不足的话，手上有持仓就改成把它卖掉（不占
            // USDT），也没有就不挂。按减仓门槛报价的单（`reducing_only` = 最多能减多少）补足后
            // 不能越过零：越过的那部分是在开反向仓，却只按减仓的价格要求挂出去
            let need = ceil_step(c.min_notional / cost.max(1e-6));
            if size < need {
                if reducing_only.is_some_and(|r| need > r + 1e-9) {
                    notes.push(format!(
                        "{label} 凑到最小下单额 {:.2} USDT 会越过零变成反向持仓（这张单按减仓价报），不挂",
                        c.min_notional
                    ));
                    return None;
                } else if need <= max + 1e-9 {
                    size = need;
                } else if let Some(l) = sell_all(max, sellable) {
                    notes.push(format!(
                        "{label} 达不到最小下单额 {:.2} USDT，改为卖出手上的 {:.2} 股",
                        c.min_notional, l.size
                    ));
                    return Some(l);
                } else {
                    notes.push(format!(
                        "{label} 达不到最小下单额 {:.2} USDT，不挂",
                        c.min_notional
                    ));
                    return None;
                }
            }
            (size > 1e-9 && size >= c.min_size - 1e-9 && size <= max + 1e-9)
                .then_some(QuoteLevel { price: 0.0, size })
        };
        // 最终价格落回 tick 网格的精确表示（避免 0.47000000000000003 这种浮点尾巴）
        let snap = |p: f64| (p / c.tick).round() * c.tick;
        let (bid, ask) = (snap(bid), snap(ask));
        let reducing_only =
            |increases: bool, side: QuoteSide| (!increases).then(|| x.risk.reducible(side));
        let mut bid_level = size_for(
            bid_ok,
            bid,
            bid_max,
            x.risk.sellable_b,
            reducing_only(bid_increases, QuoteSide::Bid),
            "买单",
        )
        .map(|l| QuoteLevel { price: bid, ..l });
        let mut ask_level = size_for(
            ask_ok,
            1.0 - ask,
            ask_max,
            x.risk.sellable_a,
            reducing_only(ask_increases, QuoteSide::Ask),
            "卖单",
        )
        .map(|l| QuoteLevel { price: ask, ..l });

        // 两侧都要买入时共用同一份 USDT：分别按整份额度限量，合计会超出余额（链上结算失败）。
        // 减仓一侧优先拿够，都不是减仓就按比例分。
        let mut bid_budget = f64::INFINITY;
        let mut ask_budget = f64::INFINITY;
        let room = x.risk.collateral_room;
        let bid_buy = bid_level
            .filter(|l| !x.risk.sells(QuoteSide::Bid, l.size))
            .map(|l| l.size * bid);
        let ask_buy = ask_level
            .filter(|l| !x.risk.sells(QuoteSide::Ask, l.size))
            .map(|l| l.size * (1.0 - ask));
        if let (Some(bc), Some(ac)) = (bid_buy, ask_buy)
            && room.is_finite()
            && bc + ac > room + 1e-9
        {
            let (bb, ab) = if !bid_increases {
                let b = bc.min(room);
                (b, room - b)
            } else if !ask_increases {
                let a = ac.min(room);
                (room - a, a)
            } else {
                (room * bc / (bc + ac), room * ac / (bc + ac))
            };
            bid_budget = bb.max(0.0);
            ask_budget = ab.max(0.0);
            let mut shrink = |lvl: Option<QuoteLevel>,
                              budget: f64,
                              cost: f64,
                              max: f64,
                              sellable: f64,
                              label: &str| {
                let l = lvl?;
                let size = floor_step(l.size.min(budget / cost.max(1e-6)));
                let need = ceil_step(c.min_notional / cost.max(1e-6)).max(c.min_size);
                if size <= 1e-9 || size + 1e-9 < need {
                    // 买不起：手上有这一侧可卖的持仓就改成卖出（不占 USDT）
                    if let Some(s) = sell_all(max, sellable) {
                        notes.push(format!(
                            "USDT 不够两边同时挂满，{label}改为卖出手上的 {:.2} 股",
                            s.size
                        ));
                        return Some(QuoteLevel { size: s.size, ..l });
                    }
                    notes.push(format!("USDT 不够两边同时挂满，{label}不挂"));
                    return None;
                }
                Some(QuoteLevel { size, ..l })
            };
            bid_level = shrink(
                bid_level,
                bid_budget,
                bid,
                bid_max,
                x.risk.sellable_b,
                "买单",
            );
            ask_level = shrink(
                ask_level,
                ask_budget,
                1.0 - ask,
                ask_max,
                x.risk.sellable_a,
                "卖单",
            );
        }
        if bid_level.is_none() && ask_level.is_none() {
            notes.push("两边都不满足挂单条件（价格范围/数量/仓位上限/风控）".into());
        }
        let bid_sells = bid_level.is_some_and(|l| x.risk.sells(QuoteSide::Bid, l.size));
        let ask_sells = ask_level.is_some_and(|l| x.risk.sells(QuoteSide::Ask, l.size));

        let keep = c.min_edge * c.keep_edge_frac;
        Decision::Quote(QuotePlan {
            fair,
            reservation,
            half_spread: h,
            bid: bid_level,
            ask: ask_level,
            bid_keep_max: fair_bid
                - if bid_increases {
                    keep
                } else {
                    c.reduce_min_edge
                },
            ask_keep_min: fair_ask
                + if ask_increases {
                    keep
                } else {
                    c.reduce_min_edge
                },
            // USDT 预算只约束买入。这一侧改成卖出手上的持仓时（见 shrink），上限按风控和可卖持仓：
            // 以前仍按 USDT 预算算，卖出持仓的单比它大，下一轮就被当成超额撤掉，20 秒后又挂
            bid_max_size: if bid_budget.is_finite() && !bid_sells {
                bid_max.min(bid_budget / bid.max(1e-6))
            } else {
                bid_max
            },
            ask_max_size: if ask_budget.is_finite() && !ask_sells {
                ask_max.min(ask_budget / (1.0 - ask).max(1e-6))
            } else {
                ask_max
            },
            bid_budget,
            ask_budget,
            risk: Some(x.risk),
            notes,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::risk::{Execution, Position};
    use crate::types::Level;

    fn now() -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000, 0).unwrap()
    }

    fn fv(p: f64, age_secs: i64) -> FairValue {
        FairValue {
            p,
            anchored: true,
            n_used: 2,
            dispersion: 0.005,
            as_of: now() - Duration::seconds(age_secs),
            confirmed_at: now() - Duration::seconds(age_secs),
            fingerprint: 0,
            books: vec![],
        }
    }

    fn pos_net(net: f64) -> Position {
        let mut p = Position::default();
        if net > 0.0 {
            p.apply(Execution::BuyA, 0.5, net, 0.0);
        } else if net < 0.0 {
            p.apply(Execution::BuyB, 0.5, -net, 0.0);
        }
        p
    }

    fn inputs(p: f64) -> QuoteInputs {
        QuoteInputs {
            now: now(),
            phase: Phase::Normal,
            blackout: None,
            fair: Some(fv(p, 10)),
            anchor_seq: 1,
            refs: vec![],
            venue_raw: Top::default(),
            venue_top: Top::default(),
            risk: RiskView::unlimited(&Position::default()),
            toxicity_penalty: 0.0,
            alarm: None,
        }
    }

    fn with_net(mut x: QuoteInputs, net: f64) -> QuoteInputs {
        x.risk = RiskView::unlimited(&pos_net(net));
        x
    }

    /// 手上 49.9999999995 股：整单卖 50 股并不在手上（交易所会因余额不足拒单，之后反复如此）。
    /// 只有浮点误差那么小的差别才算“够”
    #[test]
    fn a_whole_sell_needs_the_shares_actually_held() {
        use crate::risk::{Execution, covers};
        let short = 50.0 - 5e-10;
        assert!(!covers(short, 50.0));
        assert_eq!(
            Execution::choose_sellable(QuoteSide::Ask, short, 0.0, 50.0, true),
            Execution::BuyB,
            "按买 B 报（占 USDT），不能按卖 A"
        );
        let noise = 0.1 + 0.2 + 49.7; // 50 的浮点误差
        assert!(covers(noise, 50.0));
        let cfg = QuoterConfig {
            base_size: 50.0,
            max_net_shares: 1000.0,
            ..QuoterConfig::default()
        };
        let mut x = with_net(inputs(0.5), short);
        x.risk = x.risk.with_sellable(short, 0.0);
        let Decision::Quote(p) = Quoter::new(cfg).decide(&x) else {
            panic!("应当报价")
        };
        let ask = p.ask.expect("卖单");
        assert!(
            !x.risk.sells(QuoteSide::Ask, ask.size) || ask.size <= short,
            "整单卖出的股数超过持仓：{ask:?}"
        );
    }

    /// USDT 不够两边同时买：手上有这一侧可卖的持仓时改成卖出（不占 USDT），而不是这一侧不挂
    #[test]
    fn short_of_usdt_a_side_sells_what_it_holds_instead_of_going_dark() {
        let cfg = QuoterConfig {
            base_size: 50.0,
            min_notional: 5.0,
            max_net_shares: 1000.0,
            ..QuoterConfig::default()
        };
        let mut pos = Position::default();
        pos.apply(Execution::BuyA, 0.5, 5.0, 0.0);
        pos.apply(Execution::BuyB, 0.5, 5.0, 0.0);
        // 8 USDT：单边买得起、两边一起买不起；3 USDT：单边也凑不够最小下单额
        for room in [8.0, 3.0] {
            let mut x = inputs(0.5);
            x.risk = RiskView::new(&pos, 1000.0, 1000.0, 0.0, room).with_sellable(5.0, 5.0);
            let Decision::Quote(p) = Quoter::new(cfg.clone()).decide(&x) else {
                panic!("应当报价")
            };
            for (label, side, lvl) in [("买", QuoteSide::Bid, p.bid), ("卖", QuoteSide::Ask, p.ask)]
            {
                let l = lvl.unwrap_or_else(|| panic!("{room}: {label}单不挂了：{:?}", p.notes));
                assert!((l.size - 5.0).abs() < 1e-9, "{room} {label}: {l:?}");
                assert!(x.risk.sells(side, l.size), "{room} {label}: 应当是卖出持仓");
            }
        }
    }

    /// USDT 不够、一侧改成卖出持仓时，计划里这一侧的上限不能还按 USDT 预算算：
    /// 否则卖出持仓的单比上限大，下一轮对账就被撤掉，20 秒后又挂，循环不停
    #[test]
    fn a_sell_fallback_is_not_capped_by_the_usdt_budget() {
        let cfg = QuoterConfig {
            base_size: 50.0,
            min_notional: 5.0,
            max_net_shares: 1000.0,
            ..QuoterConfig::default()
        };
        let mut pos = Position::default();
        pos.apply(Execution::BuyB, 0.5, 15.0, 0.0);
        let mut x = inputs(0.5);
        x.risk = RiskView::new(&pos, 1000.0, 1000.0, 0.0, 8.0).with_sellable(0.0, 15.0);
        let Decision::Quote(p) = Quoter::new(cfg).decide(&x) else {
            panic!("应当报价")
        };
        let bid = p.bid.expect("买 A 一侧改成卖出 B");
        assert!(x.risk.sells(QuoteSide::Bid, bid.size), "{bid:?}");
        assert!(
            bid.size <= p.bid_max_size + 1e-9,
            "目标 {bid:?} 超过了自己的上限 {}",
            p.bid_max_size
        );
    }

    /// 刚撤掉的减仓卖单可能已经成交：新的卖单可能是在开反向仓，不能再按减仓门槛报价
    #[test]
    fn pending_reducing_orders_do_not_keep_the_reduce_edge() {
        let cfg = QuoterConfig {
            min_edge: 0.05,
            reduce_min_edge: 0.0,
            max_skew: 0.04,
            max_net_shares: 100.0,
            ..QuoterConfig::default()
        };
        let x = with_net(inputs(0.5), 50.0);
        let ask = |x: &QuoteInputs| match Quoter::new(cfg.clone()).decide(x) {
            Decision::Quote(p) => (p.ask.map(|l| l.price), p.ask_keep_min),
            d => panic!("{d:?}"),
        };
        let (reducing, keep_reducing) = ask(&x);
        let reducing = reducing.expect("减仓卖单");
        assert!(reducing < 0.55 - 1e-9, "{reducing}");
        // 刚撤掉 50 股的卖单（可能已经卖掉）：净仓按 0 算，卖单是开新仓，至少离公允 5¢
        let mut y = x.clone();
        y.risk = y.risk.with_pending(0.0, 0.0, 50.0, 25.0);
        let (opening, keep_opening) = ask(&y);
        assert!(opening.expect("卖单") >= 0.55 - 1e-9, "{opening:?}");
        assert!(keep_opening > keep_reducing, "保留旧单的下限也要按开仓算");
    }

    /// 只减仓阶段：刚撤掉的减仓单可能已经成交，同侧不能马上再挂满（两张都成交就反手了）
    #[test]
    fn reduce_only_counts_orders_that_may_still_fill() {
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = with_net(inputs(0.5), 50.0);
        x.phase = Phase::ReduceOnly;
        let Decision::Quote(p) = q.decide(&x) else {
            panic!("应当挂减仓单")
        };
        assert_eq!(p.ask.map(|l| l.size), Some(50.0));
        assert!(p.bid.is_none());
        // 刚撤掉 50 股卖单：减仓额度用完
        x.risk = x.risk.with_pending(0.0, 0.0, 50.0, 25.0);
        let Decision::Quote(p) = q.decide(&x) else {
            panic!("仍然是报价决策")
        };
        assert!(p.ask.is_none(), "{:?}", p.ask);
        assert_eq!(p.ask_max_size, 0.0);
        // 只撤掉 30 股：还能减 20 股
        x.risk = RiskView::unlimited(&pos_net(50.0)).with_pending(0.0, 0.0, 30.0, 15.0);
        let Decision::Quote(p) = q.decide(&x) else {
            panic!("仍然是报价决策")
        };
        assert_eq!(p.ask.map(|l| l.size), Some(20.0));
    }

    /// 一个参考市场输入（确认价默认等于最新价）。
    fn rref(source: RefSource, sig: RefSignal, at_anchor: Option<f64>) -> RefInput {
        RefInput {
            source,
            latest: sig,
            confirmed: Some(sig.micro),
            at_anchor,
            prior: None,
            first_seen: Some(sig.micro),
        }
    }

    /// 设置（或去掉）Polymarket 参考。
    fn set_poly(x: &mut QuoteInputs, sig: Option<RefSignal>, at_anchor: Option<f64>) {
        x.refs.retain(|r| r.source != RefSource::Polymarket);
        if let Some(sig) = sig {
            x.refs.push(rref(RefSource::Polymarket, sig, at_anchor));
        }
    }

    fn poly(micro: f64) -> RefSignal {
        RefSignal {
            bid: micro - 0.01,
            ask: micro + 0.01,
            mid: micro,
            micro,
            spread: 0.02,
            depth_notional: 1000.0,
            ts: now(),
        }
    }

    fn plan(d: Decision) -> QuotePlan {
        match d {
            Decision::Quote(p) => p,
            other => panic!("期望报价，得到 {other:?}"),
        }
    }

    fn approx(a: f64, b: f64) -> bool {
        (a - b).abs() < 1e-9
    }

    #[test]
    fn symmetric_quote() {
        let mut q = Quoter::new(QuoterConfig::default());
        let p = plan(q.decide(&inputs(0.50)));
        // h = 0.015 + 0.005(离散度) + 0.005(无 Poly) = 0.025
        assert!(approx(p.half_spread, 0.025));
        assert!(approx(p.bid.unwrap().price, 0.47));
        assert!(approx(p.ask.unwrap().price, 0.53));
        assert_eq!(p.bid.unwrap().size, 50.0);
        assert!(approx(p.bid_keep_max, 0.495));
        assert!(approx(p.ask_keep_min, 0.505));
    }

    #[test]
    fn inventory_skew_and_limits() {
        let mut q = Quoter::new(QuoterConfig::default());
        let x = with_net(inputs(0.50), 150.0); // 半仓多头 → 中心价下移 1¢
        let p = plan(q.decide(&x));
        assert!(approx(p.reservation, 0.49));
        assert!(approx(p.bid.unwrap().price, 0.46));
        assert!(approx(p.ask.unwrap().price, 0.52));
        // 满仓：不再加仓
        let p = plan(q.decide(&with_net(inputs(0.50), 300.0)));
        assert!(p.bid.is_none());
        assert_eq!(p.bid_max_size, 0.0);
        assert_eq!(p.ask.unwrap().size, 50.0);
    }

    #[test]
    fn risk_caps_use_actual_prices() {
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.50);
        // 单场只剩 3 美元额度：0.47 的买单最多 6 股
        x.risk = RiskView::new(&Position::default(), 3.0, 1000.0, 0.0, f64::INFINITY);
        let p = plan(q.decide(&x));
        assert!(approx(p.bid_max_size, 3.0 / 0.47));
        assert_eq!(p.bid.unwrap().size, 6.0);
        // 额度耗尽：0 股
        x.risk = RiskView::new(&Position::default(), 0.0, 1000.0, 0.0, f64::INFINITY);
        let p = plan(q.decide(&x));
        assert!(p.bid.is_none() && p.ask.is_none());
    }

    #[test]
    fn global_over_limit_reduces_without_reversing() {
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.50);
        let pos = pos_net(10.0);
        // 其他市场已占满全局额度 → 本场只能减仓，且不超过净仓
        x.risk = RiskView::new(&pos, 150.0, 100.0, 105.0, f64::INFINITY);
        let p = plan(q.decide(&x));
        assert!(p.bid.is_none());
        assert_eq!(p.ask.unwrap().size, 10.0);
        assert!(approx(p.ask_max_size, 10.0));
    }

    #[test]
    fn reduce_side_may_quote_at_fair() {
        let cfg = QuoterConfig {
            max_skew: 0.05,
            ..Default::default()
        };
        let mut q = Quoter::new(cfg);
        let x = with_net(inputs(0.50), 300.0); // 满仓多头 → 中心价 0.45，卖价 0.475 低于公允
        let p = plan(q.decide(&x));
        assert!(approx(p.ask.unwrap().price, 0.50));
    }

    #[test]
    fn stale_anchor_and_phases_cancel() {
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.5);
        x.fair = Some(fv(0.5, 4000));
        assert!(matches!(
            q.decide(&x),
            Decision::CancelAll {
                refresh_anchor: true,
                ..
            }
        ));
        x.fair = Some(fv(0.5, 400));
        x.phase = Phase::Caution;
        assert!(matches!(q.decide(&x), Decision::CancelAll { .. }));
        x.phase = Phase::Normal;
        assert!(matches!(q.decide(&x), Decision::Quote(_)));
        x.phase = Phase::Closed;
        assert!(matches!(
            q.decide(&x),
            Decision::CancelAll { halt: false, .. }
        ));
        x.phase = Phase::NotOpen;
        assert!(matches!(q.decide(&x), Decision::CancelAll { .. }));
        x.phase = Phase::Normal;
        x.blackout = Some("NBA 伤病名单".into());
        assert!(matches!(q.decide(&x), Decision::CancelAll { .. }));
    }

    #[test]
    fn reduce_only_phase_hard_caps() {
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.5);
        x.phase = Phase::ReduceOnly;
        assert!(matches!(q.decide(&x), Decision::CancelAll { .. }));
        let mut x = with_net(x, 20.0);
        x.phase = Phase::ReduceOnly;
        let p = plan(q.decide(&x));
        assert!(p.bid.is_none());
        assert_eq!(p.ask.unwrap().size, 20.0);
        assert_eq!(p.ask_max_size, 20.0, "对账时旧卖单剩余量 > 20 必须撤");
        assert_eq!(p.bid_max_size, 0.0);
    }

    #[test]
    fn poly_drift_adjusts_fair_then_cancels() {
        // 两边一起移的模式（symmetric）：公允价 += β × 漂移
        let mut q = Quoter::new(QuoterConfig {
            ref_mode: RefMode::Symmetric,
            ..Default::default()
        });
        let mut x = inputs(0.60);
        set_poly(&mut x, Some(poly(0.62)), Some(0.60)); // 锚定时和锚一致，之后离锚而去 +2¢
        let p = plan(q.decide(&x));
        assert!(approx(p.fair, 0.60 + 0.8 * 0.02));
        // h = 0.015 + 0.005 + 0.5×0.02（漂移）+ 0.25×0.02（偏差：锚 0.60 − 参考 0.62）
        assert!(approx(p.half_spread, 0.035));
        set_poly(&mut x, Some(poly(0.635)), Some(0.60)); // 漂移 +3.5¢
        match q.decide(&x) {
            Decision::CancelAll {
                refresh_anchor,
                halt,
                ..
            } => assert!(refresh_anchor && !halt),
            d => panic!("{d:?}"),
        }
    }

    #[test]
    fn thin_poly_is_ignored() {
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.60);
        let mut s = poly(0.70);
        s.depth_notional = 50.0;
        set_poly(&mut x, Some(s), Some(0.70));
        let p = plan(q.decide(&x));
        assert!(approx(p.fair, 0.60));
    }

    #[test]
    fn huge_basis_halts_and_detects_flip() {
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.70);
        set_poly(&mut x, Some(poly(0.30)), Some(0.30));
        // 先撤单确认（防止被人短时间推开参考价就熔断到人工处理），连续看到 30 秒以上才熔断
        let at = |x: &QuoteInputs, secs: i64| {
            let mut y = x.clone();
            y.now = now() + Duration::seconds(secs);
            y.fair = Some(fv(0.70, 10 - secs));
            y
        };
        for secs in [0, 8, 16, 24] {
            match q.decide(&at(&x, secs)) {
                Decision::CancelAll {
                    halt: false,
                    reason,
                    ..
                } => assert!(reason.contains("确认中"), "{reason}"),
                d => panic!("{d:?}"),
            }
        }
        match q.decide(&at(&x, 32)) {
            Decision::CancelAll {
                halt: true, reason, ..
            } => assert!(reason.contains("方向搞反"), "{reason}"),
            d => panic!("{d:?}"),
        }
        let mut y = inputs(0.70);
        set_poly(&mut y, Some(poly(0.70)), None);
        assert!(matches!(
            q.decide(&y),
            Decision::CancelAll { halt: true, .. }
        ));
        q.reset_halt();
        assert!(matches!(q.decide(&y), Decision::Quote(_)));
    }

    /// 解除熔断时，之前累计的“盘口疑似 A/B 配反”次数也清掉：解除后再看到一次不能立刻又熔断
    #[test]
    fn unhalting_clears_the_flip_count() {
        let mut q = Quoter::new(QuoterConfig::default());
        let at = |secs: i64| {
            let mut y = inputs(0.70);
            y.now = now() + Duration::seconds(secs);
            y.fair = Some(fv(0.70, 0));
            // 自家盘口中间价 0.30 ≈ 1 − 公允价，两边都够深
            y.venue_top = Top {
                bid: Some(Level {
                    price: 0.29,
                    size: 1000.0,
                }),
                ask: Some(Level {
                    price: 0.31,
                    size: 1000.0,
                }),
            };
            y
        };
        for secs in [0, 8] {
            assert!(matches!(
                q.decide(&at(secs)),
                Decision::CancelAll { halt: false, .. }
            ));
        }
        q.reset_halt();
        match q.decide(&at(12)) {
            Decision::CancelAll {
                halt: false,
                reason,
                ..
            } => assert!(reason.contains("1/3"), "{reason}"),
            d => panic!("解除后第一次看到就熔断了：{d:?}"),
        }
    }

    /// 按减仓门槛报价的单，凑最小下单额时不能越过零（越过的部分是在开反向仓）
    #[test]
    fn a_reduce_priced_order_is_not_bumped_past_zero_for_the_minimum() {
        let cfg = QuoterConfig {
            base_size: 5.0,
            min_size: 1.0,
            min_notional: 5.0,
            max_net_shares: 1000.0,
            ..QuoterConfig::default()
        };
        // 多 6 股：卖单按减仓价报，5 股只值 2.4 USDT，凑到 5 USDT 要 10 股以上，会变成空 4 股
        let x = with_net(inputs(0.5), 6.0);
        let Decision::Quote(p) = Quoter::new(cfg).decide(&x) else {
            panic!("应当报价")
        };
        if let Some(a) = p.ask {
            assert!(a.size <= 6.0 + 1e-9, "减仓价的卖单越过了零：{a:?}");
        }
        assert!(
            p.notes.iter().any(|n| n.contains("越过零")),
            "{:?}",
            p.notes
        );
    }

    /// 参考市场说“锚差很多”之后、熔断确认之前就消失了（断线 / 盘口变薄）：
    /// 不能带着一个可能配反的锚恢复报价，要等已确认的参考价和锚对得上
    #[test]
    fn far_reference_that_disappears_keeps_quotes_off_until_one_agrees() {
        let mut q = Quoter::new(QuoterConfig::default());
        let at = |x: &QuoteInputs, secs: i64| {
            let mut y = x.clone();
            y.now = now() + Duration::seconds(secs);
            y.fair = Some(fv(0.70, 10 - secs));
            y
        };
        let mut far = inputs(0.70);
        set_poly(&mut far, Some(poly(0.30)), Some(0.30));
        assert!(matches!(
            q.decide(&at(&far, 0)),
            Decision::CancelAll { halt: false, .. }
        ));
        // 8 秒后参考市场不可用了：没有任何参考价时本来会加宽照挂，现在不行
        let none = inputs(0.70);
        for secs in [8, 60, 600] {
            match q.decide(&at(&none, secs)) {
                Decision::CancelAll {
                    halt: false,
                    reason,
                    ..
                } => assert!(reason.contains("不可用"), "{reason}"),
                d => panic!("{secs}s：{d:?}"),
            }
        }
        // 参考市场回来了，和锚对得上，但还没确认（刚恢复的第一眼）：继续等
        let mut fresh = inputs(0.70);
        fresh.refs.push(RefInput {
            source: RefSource::Polymarket,
            latest: poly(0.70),
            confirmed: None,
            at_anchor: None,
            prior: None,
            first_seen: Some(0.70),
        });
        match q.decide(&at(&fresh, 610)) {
            Decision::CancelAll {
                halt: false,
                reason,
                ..
            } => assert!(reason.contains("还没确认"), "{reason}"),
            d => panic!("{d:?}"),
        }
        // 确认之后恢复报价
        let mut ok = inputs(0.70);
        set_poly(&mut ok, Some(poly(0.70)), Some(0.70));
        assert!(matches!(q.decide(&at(&ok, 625)), Decision::Quote(_)));
        assert!(q.suspect().is_none());
        // 之后参考市场再消失：照常加宽报价（没有“存疑”就不拦）
        assert!(matches!(q.decide(&at(&none, 630)), Decision::Quote(_)));
        // 人工 unhalt 也能清掉“存疑”
        assert!(matches!(
            q.decide(&at(&far, 640)),
            Decision::CancelAll { .. }
        ));
        assert!(q.suspect().is_some());
        q.reset_halt();
        assert!(matches!(q.decide(&at(&none, 645)), Decision::Quote(_)));
    }

    fn unconfirmed(source: RefSource, latest: f64, at_anchor: Option<f64>) -> RefInput {
        RefInput {
            source,
            latest: poly(latest),
            confirmed: None,
            at_anchor,
            prior: None,
            first_seen: Some(latest),
        }
    }

    /// 已确认的参考市场说锚差很多（可能配反了），另一个刚连上、还没确认的说对得上：
    /// 不能拿还没确认的那个当理由按这个锚挂单（以前会），也不能就此熔断
    #[test]
    fn an_unconfirmed_reference_cannot_overrule_a_confirmed_one_that_disagrees() {
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.70);
        set_poly(&mut x, Some(poly(0.30)), Some(0.30));
        x.refs.push(unconfirmed(RefSource::Kalshi, 0.70, None));
        for secs in [0, 20, 40, 80] {
            let mut y = x.clone();
            y.now = now() + Duration::seconds(secs);
            y.fair = Some(fv(0.70, 10 - secs));
            match q.decide(&y) {
                Decision::CancelAll { halt, reason, .. } => {
                    assert!(!halt, "{secs}s 只有一个参考市场确认过，不熔断：{reason}")
                }
                d => panic!("{secs}s 按可能配反的锚报价了：{d:?}"),
            }
        }
        assert!(q.suspect().is_some());
    }

    /// 存疑之后参考市场重连：第一帧还没确认（哪怕锚定时刻的历史价和锚对得上）不能解除存疑
    #[test]
    fn suspect_is_not_cleared_by_an_unconfirmed_frame_with_a_matching_history() {
        let mut q = Quoter::new(QuoterConfig::default());
        let mut far = inputs(0.70);
        set_poly(&mut far, Some(poly(0.30)), Some(0.30));
        assert!(matches!(q.decide(&far), Decision::CancelAll { .. }));
        assert!(q.suspect().is_some());
        // 重连：最新一帧离锚 40¢、还没确认；锚定时刻的历史价是 0.70
        let mut back = inputs(0.70);
        back.refs
            .push(unconfirmed(RefSource::Polymarket, 0.30, Some(0.70)));
        assert!(matches!(q.decide(&back), Decision::CancelAll { .. }));
        assert!(q.suspect().is_some(), "没确认的一帧就把存疑清掉了");
        // 最新一帧和锚对得上、历史价也对得上，但还没确认（可能是被推过来的）：照样不解除
        let mut agree = inputs(0.70);
        agree
            .refs
            .push(unconfirmed(RefSource::Polymarket, 0.70, Some(0.70)));
        assert!(matches!(q.decide(&agree), Decision::CancelAll { .. }));
        assert!(q.suspect().is_some(), "没确认的一帧就把存疑清掉了");
        // 确认之后才解除
        let mut ok = inputs(0.70);
        set_poly(&mut ok, Some(poly(0.70)), Some(0.70));
        assert!(matches!(q.decide(&ok), Decision::Quote(_)));
        assert!(q.suspect().is_none());
    }

    /// 只有一帧还没确认的价格离锚很远（挂一下就撤的单）：这一刻不挂，但不记成“存疑”
    /// （存疑会写进状态文件、重启也保持，参考市场断了就一直停挂）
    #[test]
    fn a_single_unconfirmed_far_frame_does_not_mark_the_anchor_suspect() {
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.70);
        x.refs.push(unconfirmed(RefSource::Polymarket, 0.30, None));
        assert!(matches!(
            q.decide(&x),
            Decision::CancelAll { halt: false, .. }
        ));
        assert!(q.suspect().is_none());
        // 参考市场随后断了：照常（加宽）报价
        assert!(matches!(q.decide(&inputs(0.70)), Decision::Quote(_)));
    }

    /// 参考市场朝着锚靠拢（赔率先动、参考市场跟上来）不算漂移；离锚而去、越过锚的部分照算
    #[test]
    fn a_reference_catching_up_with_the_anchor_is_not_drift() {
        assert_eq!(away_from_anchor(0.13, -0.12), 0.01_f64.max(0.13 - 0.12));
        assert!((away_from_anchor(0.13, -0.12) - 0.01).abs() < 1e-12);
        assert_eq!(away_from_anchor(0.05, -0.12), 0.0);
        assert_eq!(away_from_anchor(-0.05, -0.12), -0.05);
        assert_eq!(away_from_anchor(0.06, 0.0), 0.06);
        // 赔率已经到 0.62，锚定时参考市场还在 0.50，现在到了 0.63：照常报价（不撤单等刷新）
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.62);
        set_poly(&mut x, Some(poly(0.63)), Some(0.50));
        assert!(
            matches!(q.decide(&x), Decision::Quote(_)),
            "{:?}",
            q.decide(&x)
        );
        // 锚定时参考市场比锚低 4¢，之后再往下走 4¢（离锚而去，偏差 8¢ 还不到熔断线）：撤单等刷新
        set_poly(&mut x, Some(poly(0.54)), Some(0.58));
        assert!(matches!(
            q.decide(&x),
            Decision::CancelAll {
                refresh_anchor: true,
                ..
            }
        ));
    }

    #[test]
    fn basis_jump_on_new_anchor_triggers_cooldown() {
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.60);
        set_poly(&mut x, Some(poly(0.60)), Some(0.60));
        assert!(matches!(q.decide(&x), Decision::Quote(_)));
        x.anchor_seq = 2;
        x.fair = Some(fv(0.64, 5));
        assert!(matches!(q.decide(&x), Decision::CancelAll { .. }));
        x.now = now() + Duration::seconds(30);
        x.fair = Some(fv(0.64, -25));
        assert!(matches!(q.decide(&x), Decision::CancelAll { .. }));
        x.now = now() + Duration::seconds(61);
        x.fair = Some(fv(0.64, -55));
        assert!(matches!(q.decide(&x), Decision::Quote(_)));
    }

    #[test]
    fn basis_check_is_deferred_until_poly_is_available() {
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.60);
        set_poly(&mut x, Some(poly(0.60)), Some(0.60));
        assert!(matches!(q.decide(&x), Decision::Quote(_)));
        // 新锚到达时 Poly 恰好断线：不能跳过这个锚的突变检查
        x.anchor_seq = 2;
        x.fair = Some(fv(0.64, 5));
        set_poly(&mut x, None, None);
        assert!(matches!(q.decide(&x), Decision::Quote(_)));
        // Poly 恢复：补做检查，发现突变 → 冷却
        set_poly(&mut x, Some(poly(0.60)), Some(0.60));
        assert!(matches!(q.decide(&x), Decision::CancelAll { .. }));
    }

    #[test]
    fn alarm_is_not_swallowed_by_early_cancel() {
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.60);
        // 同一时刻：扫单告警 + Poly 漂移 4¢（提前返回）
        x.alarm = Some("扫单".into());
        set_poly(&mut x, Some(poly(0.64)), Some(0.60));
        assert!(matches!(q.decide(&x), Decision::CancelAll { .. }));
        // 2 秒后 Poly 回到 2.8¢ 以内：仍在 60 秒冷却里
        x.alarm = None;
        x.now = now() + Duration::seconds(2);
        x.fair = Some(fv(0.60, 8));
        set_poly(&mut x, Some(poly(0.628)), Some(0.60));
        match q.decide(&x) {
            Decision::CancelAll { reason, .. } => assert!(reason.contains("冷却"), "{reason}"),
            d => panic!("{d:?}"),
        }
    }

    #[test]
    fn alarm_triggers_cooldown() {
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.5);
        x.alarm = Some("扫单".into());
        assert!(matches!(q.decide(&x), Decision::CancelAll { .. }));
        x.alarm = None;
        assert!(matches!(q.decide(&x), Decision::CancelAll { .. }));
        x.now = now() + Duration::seconds(61);
        x.fair = Some(fv(0.5, -51));
        assert!(matches!(q.decide(&x), Decision::Quote(_)));
    }

    #[test]
    fn venue_aware_pricing() {
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.50);
        let top = |b: Option<f64>, a: Option<f64>| Top {
            bid: b.map(|price| Level { price, size: 100.0 }),
            ask: a.map(|price| Level { price, size: 100.0 }),
        };
        // 别人最优买 0.40、最优卖 0.60：我们只需要 0.41 / 0.59 就是最优价
        x.venue_top = top(Some(0.40), Some(0.60));
        x.venue_raw = x.venue_top;
        let p = plan(q.decide(&x));
        assert!(approx(p.bid.unwrap().price, 0.41));
        assert!(approx(p.ask.unwrap().price, 0.59));
        // 别人卖价 0.46 已低于我们的买价 0.47：不能吃单，买价压到 0.45
        x.venue_top = top(Some(0.44), Some(0.46));
        x.venue_raw = x.venue_top;
        let p = plan(q.decide(&x));
        assert!(approx(p.bid.unwrap().price, 0.45));
        assert!(approx(p.ask.unwrap().price, 0.53));
        // 别人的买价比我们愿意出的还高：留在自己的价位，不追
        x.venue_top = top(Some(0.48), None);
        x.venue_raw = x.venue_top;
        let p = plan(q.decide(&x));
        assert!(approx(p.bid.unwrap().price, 0.47));
    }

    #[test]
    fn crossing_guard_uses_raw_book() {
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.50);
        // 完整盘口里 0.46 有卖单（可能是别人的，也可能是我们还没上簿的单）；
        // 扣掉自己单后的视图里看不到它。防吃单必须以完整盘口为准
        x.venue_raw = Top {
            bid: None,
            ask: Some(Level {
                price: 0.46,
                size: 50.0,
            }),
        };
        x.venue_top = Top::default();
        let p = plan(q.decide(&x));
        assert!(approx(p.bid.unwrap().price, 0.45), "{:?}", p.bid);
    }

    #[test]
    fn venue_orientation_check() {
        let book = |bid: f64, ask: f64, size: f64| Top {
            bid: Some(Level { price: bid, size }),
            ask: Some(Level { price: ask, size }),
        };
        let at = |x: &QuoteInputs, secs: i64| {
            let mut y = x.clone();
            y.now = x.now + Duration::seconds(secs);
            y
        };
        // Predict 盘口（别人的单）在 0.24/0.26：正好是 1 − 公允价 → token 配反。
        // 要连续看到 3 次、跨越 10 秒才熔断，之前只撤单
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.75);
        x.venue_top = book(0.24, 0.26, 300.0);
        for secs in [0, 5] {
            match q.decide(&at(&x, secs)) {
                Decision::CancelAll {
                    halt: false,
                    reason,
                    ..
                } => assert!(reason.contains("确认中"), "{reason}"),
                d => panic!("{d:?}"),
            }
        }
        match q.decide(&at(&x, 10)) {
            Decision::CancelAll {
                halt: true, reason, ..
            } => assert!(reason.contains("配反"), "{reason}"),
            d => panic!("{d:?}"),
        }
        // 尘埃单（每侧不到 50 USDT）：再多次也不熔断
        let mut q = Quoter::new(QuoterConfig::default());
        x.venue_top = book(0.24, 0.26, 2.0);
        for secs in [0, 5, 10, 20, 60] {
            assert!(matches!(
                q.decide(&at(&x, secs)),
                Decision::CancelAll { halt: false, .. }
            ));
        }
        // 中途恢复正常：计数清零
        let mut q = Quoter::new(QuoterConfig::default());
        x.venue_top = book(0.24, 0.26, 300.0);
        q.decide(&at(&x, 0));
        q.decide(&at(&x, 5));
        x.venue_top = Top::default();
        assert!(matches!(q.decide(&at(&x, 6)), Decision::Quote(_)));
        x.venue_top = book(0.24, 0.26, 300.0);
        assert!(matches!(
            q.decide(&at(&x, 12)),
            Decision::CancelAll { halt: false, .. }
        ));
        // 公允价靠近 0.5（0.56 对盘口 0.40/0.48）：分不清是不是配反，只撤单
        let mut q = Quoter::new(QuoterConfig::default());
        let mut y = inputs(0.56);
        y.venue_top = book(0.40, 0.48, 1000.0);
        for secs in [0, 5, 10, 30] {
            assert!(matches!(
                q.decide(&at(&y, secs)),
                Decision::CancelAll { halt: false, .. }
            ));
        }
        // 偏差大但不是镜像：只撤单不熔断
        let mut q = Quoter::new(QuoterConfig::default());
        x.venue_top = book(0.55, 0.57, 300.0);
        assert!(matches!(
            q.decide(&x),
            Decision::CancelAll { halt: false, .. }
        ));
    }

    #[test]
    fn min_notional_bumps_or_skips() {
        let cfg = QuoterConfig {
            base_size: 10.0,
            min_size: 1.0,
            ..Default::default()
        };
        let mut q = Quoter::new(cfg);
        // 公允 0.08：买单 0.05 × 10 = 0.5 USDT < 1 → 补到 20 股
        let p = plan(q.decide(&inputs(0.08)));
        assert_eq!(p.bid.unwrap().size, 20.0);
        // 风控只允许 12 股：补不足 → 不挂
        let mut x = inputs(0.08);
        x.risk = RiskView::new(&Position::default(), 0.6, 1000.0, 0.0, f64::INFINITY);
        let p = plan(q.decide(&x));
        assert!(p.bid.is_none());
    }

    #[test]
    fn too_uncertain_to_quote() {
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.5);
        let mut f = fv(0.5, 10);
        f.dispersion = 0.05;
        x.fair = Some(f);
        assert!(matches!(q.decide(&x), Decision::CancelAll { .. }));
    }

    #[test]
    fn tail_prices_skipped() {
        let mut q = Quoter::new(QuoterConfig::default());
        let p = plan(q.decide(&inputs(0.96)));
        assert!(p.ask.is_none(), "卖价 > max_price");
        assert!(p.bid.is_some());
    }

    #[test]
    fn reduce_edge_only_when_the_whole_order_reduces() {
        let c = QuoterConfig::default();
        let keep = c.min_edge * c.keep_edge_frac;
        // 浮点尘埃不算持仓：两边都用正常门槛
        let p = plan(Quoter::new(c.clone()).decide(&with_net(inputs(0.5), 1e-16)));
        assert!(approx(p.ask_keep_min, 0.5 + keep), "{}", p.ask_keep_min);
        assert!(approx(p.bid_keep_max, 0.5 - keep), "{}", p.bid_keep_max);
        // 净仓 +1 股、每次挂 50 股：卖单大部分是在开空仓，不能用 0 门槛
        let p = plan(Quoter::new(c.clone()).decide(&with_net(inputs(0.5), 1.0)));
        assert!(approx(p.ask_keep_min, 0.5 + keep), "{}", p.ask_keep_min);
        // 净仓 +100 ≥ 一笔单：卖单整笔都在减仓，用减仓门槛
        let p = plan(Quoter::new(c.clone()).decide(&with_net(inputs(0.5), 100.0)));
        assert!(
            approx(p.ask_keep_min, 0.5 + c.reduce_min_edge),
            "{}",
            p.ask_keep_min
        );
    }

    #[test]
    fn fair_is_clamped_and_sizes_are_never_zero() {
        // 公允 0.995 + Poly 上漂：融合后不能超过 1
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.995);
        set_poly(&mut x, Some(poly(0.999)), Some(0.985));
        if let Decision::Quote(p) = q.decide(&x) {
            assert!(p.fair < 1.0, "{}", p.fair);
        }
        // min_size = 0、min_notional = 0 且风控余量为 0：不能发 0 股的单
        let cfg = QuoterConfig {
            min_size: 0.0,
            min_notional: 0.0,
            ..Default::default()
        };
        let mut q = Quoter::new(cfg.clone());
        let mut x = with_net(inputs(0.5), cfg.max_net_shares);
        x.risk = RiskView::unlimited(&pos_net(cfg.max_net_shares));
        if let Decision::Quote(p) = q.decide(&x) {
            assert!(p.bid.is_none_or(|l| l.size > 0.0), "{:?}", p.bid);
            assert!(p.ask.is_none_or(|l| l.size > 0.0), "{:?}", p.ask);
        }
        // 价格是 tick 网格的精确表示
        let p = plan(Quoter::new(QuoterConfig::default()).decide(&inputs(0.47)));
        let b = p.bid.unwrap().price;
        assert_eq!(b, (b / 0.01).round() * 0.01);
    }

    // ───── 防操纵：参考市场只做保护性调整 / 交叉确认 ─────

    #[test]
    fn defensive_mode_never_moves_prices_toward_the_manipulator() {
        let flat = {
            let mut x = inputs(0.60);
            set_poly(&mut x, Some(poly(0.60)), Some(0.60));
            plan(Quoter::new(QuoterConfig::default()).decide(&x))
        };
        let quote = |p_now: f64, mode: RefMode| {
            let mut x = inputs(0.60);
            set_poly(&mut x, Some(poly(p_now)), Some(0.60));
            plan(
                Quoter::new(QuoterConfig {
                    ref_mode: mode,
                    ..Default::default()
                })
                .decide(&x),
            )
        };
        let (fb, fa) = (flat.bid.unwrap().price, flat.ask.unwrap().price);
        // 有人在 Poly 上把价格拉高 2¢：卖价抬高（不被便宜买走），买价绝不跟着抬（拉抬的人卖不到高价给我们）
        let up = quote(0.62, RefMode::Defensive);
        assert!(up.bid.unwrap().price <= fb + 1e-9, "{:?} vs {fb}", up.bid);
        assert!(up.ask.unwrap().price > fa, "{:?} vs {fa}", up.ask);
        assert!(up.bid_keep_max <= flat.bid_keep_max + 1e-9);
        // 打压 2¢：买价压低，卖价绝不跟着降
        let down = quote(0.58, RefMode::Defensive);
        assert!(
            down.ask.unwrap().price >= fa - 1e-9,
            "{:?} vs {fa}",
            down.ask
        );
        assert!(down.bid.unwrap().price < fb, "{:?} vs {fb}", down.bid);
        assert!(down.ask_keep_min >= flat.ask_keep_min - 1e-9);
        // 对照：两边一起移的模式下，拉抬会把买价也抬上去
        let sym = quote(0.62, RefMode::Symmetric);
        assert!(sym.bid.unwrap().price > up.bid.unwrap().price);
    }

    #[test]
    fn one_off_reference_is_ignored_when_another_agrees_with_the_anchor() {
        // Poly 被人推到 0.75（与锚差 15¢），Kalshi 仍在 0.60：不熔断、不用 Poly，照常报价
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.60);
        x.refs = vec![
            rref(RefSource::Polymarket, poly(0.75), Some(0.75)),
            rref(RefSource::Kalshi, poly(0.60), Some(0.60)),
        ];
        let p = plan(q.decide(&x));
        assert!(approx(p.fair, 0.60), "{}", p.fair);
        assert!(
            p.notes.iter().any(|n| n.contains("忽略 Poly")),
            "{:?}",
            p.notes
        );
        // 两个参考市场都和锚差很多：先撤单确认，持续后才熔断
        let mut y = inputs(0.60);
        y.refs = vec![
            rref(RefSource::Polymarket, poly(0.75), Some(0.75)),
            rref(RefSource::Kalshi, poly(0.74), Some(0.74)),
        ];
        assert!(matches!(
            q.decide(&y),
            Decision::CancelAll { halt: false, .. }
        ));
    }

    #[test]
    fn symmetric_mode_needs_confirmed_and_agreeing_drift() {
        let cfg = QuoterConfig {
            ref_mode: RefMode::Symmetric,
            ..Default::default()
        };
        let fair_of = |refs: Vec<RefInput>| {
            let mut x = inputs(0.60);
            x.refs = refs;
            plan(Quoter::new(cfg.clone()).decide(&x)).fair
        };
        // 刚冒出来的尖刺：最新 0.62，确认价还是 0.60 → 不移
        let spike = RefInput {
            confirmed: Some(0.60),
            ..rref(RefSource::Polymarket, poly(0.62), Some(0.60))
        };
        assert!(approx(fair_of(vec![spike]), 0.60));
        // 两个参考市场都确认上涨：取小的那个（0.01）
        let both = vec![
            rref(RefSource::Polymarket, poly(0.62), Some(0.60)),
            rref(RefSource::Kalshi, poly(0.61), Some(0.60)),
        ];
        assert!(approx(fair_of(both), 0.60 + 0.8 * 0.01));
        // 方向相反：不移
        let split = vec![
            rref(RefSource::Polymarket, poly(0.62), Some(0.60)),
            rref(RefSource::Kalshi, poly(0.59), Some(0.60)),
        ];
        assert!(approx(fair_of(split), 0.60));
    }

    #[test]
    fn basis_halt_needs_a_continuous_streak() {
        // 审查发现：两次相隔很久的“一瞥”（中间是新闻窗口，没有评估）不能凑成“持续 30 秒”
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.70);
        set_poly(&mut x, Some(poly(0.30)), Some(0.30));
        let at = |x: &QuoteInputs, secs: i64| {
            let mut y = x.clone();
            y.now = now() + Duration::seconds(secs);
            y.fair = Some(fv(0.70, 10 - secs));
            y
        };
        assert!(matches!(
            q.decide(&at(&x, 0)),
            Decision::CancelAll { halt: false, .. }
        ));
        // 10 分钟的新闻窗口：decide 提前返回，这段时间什么都没看到
        let mut blackout = at(&x, 300);
        blackout.blackout = Some("阵容公布".into());
        assert!(matches!(
            q.decide(&blackout),
            Decision::CancelAll { halt: false, .. }
        ));
        // 之后又看到几次：从头开始计，不熔断
        for secs in [600, 601, 602, 603] {
            assert!(
                matches!(
                    q.decide(&at(&x, secs)),
                    Decision::CancelAll { halt: false, .. }
                ),
                "t+{secs}s"
            );
        }
        assert!(q.halted().is_none());
        // 真的连续 30 秒：熔断
        for secs in [610, 618, 626] {
            q.decide(&at(&x, secs));
        }
        assert!(matches!(
            q.decide(&at(&x, 634)),
            Decision::CancelAll { halt: true, .. }
        ));
    }

    #[test]
    fn unconfirmed_reference_can_only_make_us_more_careful() {
        // 刚连上的参考市场（还没有确认价、也没有基准）：第一次看到的价格只是临时基准
        let fresh = |first: f64, latest: f64| RefInput {
            source: RefSource::Polymarket,
            latest: poly(latest),
            confirmed: None,
            at_anchor: None,
            prior: None,
            first_seen: Some(first),
        };
        // 1) 它和锚差很多：只撤单，永远不熔断（哪怕一直持续）
        let mut q = Quoter::new(QuoterConfig::default());
        for secs in [0, 8, 16, 24, 32, 40, 48] {
            let mut x = inputs(0.70);
            x.now = now() + Duration::seconds(secs);
            x.fair = Some(fv(0.70, 10 - secs));
            x.refs = vec![fresh(0.30, 0.30)];
            assert!(
                matches!(q.decide(&x), Decision::CancelAll { halt: false, .. }),
                "t+{secs}s"
            );
        }
        assert!(q.halted().is_none());
        // 2) 相对第一次看到的价格大幅移动：照样撤单（保护性动作不用等确认）
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.60);
        x.refs = vec![fresh(0.60, 0.64)];
        match q.decide(&x) {
            Decision::CancelAll {
                refresh_anchor: true,
                halt: false,
                ..
            } => {}
            d => panic!("{d:?}"),
        }
        // 3) 对称模式下不会跟着没确认的价格平移；也不记进偏差统计（确认后才检查这个锚）
        let mut q = Quoter::new(QuoterConfig {
            ref_mode: RefMode::Symmetric,
            ..Default::default()
        });
        let mut x = inputs(0.60);
        x.refs = vec![fresh(0.60, 0.62)];
        let p = plan(q.decide(&x));
        assert!(approx(p.fair, 0.60), "{}", p.fair);
        assert!(q.basis_ewma.is_none());
        assert_eq!(q.checked_anchor_seq, 0);
        assert!(
            p.notes.iter().any(|n| n.contains("确认中")),
            "{:?}",
            p.notes
        );
    }
}
