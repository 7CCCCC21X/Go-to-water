//! 报价决策：输入（锚、Poly、自家盘口、持仓、阶段……）→ 全撤 / 报价方案。
//!
//! 决策顺序（任何一步不满足就全撤，撤单永远优先于挂单）：
//! 1. 熔断（粘滞，需人工确认后重启）→ 阶段（未开盘 / 已截止）→ 新闻窗口
//! 2. 外部赔率锚是否存在、是否过期（过期上限随阶段收紧）
//! 3. Poly 校验：
//!    - 锚与 Poly 偏差 ≥ `basis_halt` → 熔断（疑似映射/结算规则错配，或 A/B 方向搞反）
//!    - 新锚到来时，偏差相对历史均值突变 ≥ `basis_jump` → 冷却
//!    - Poly 自锚定时刻以来漂移 ≥ `drift_cancel` → 全撤，等赔率刷新
//!    - 漂移较小时：公允价 += β × 漂移（锚低频、Poly 实时，补上锚的延迟）
//! 4. 冷却 / 毒性告警（短时连续成交、markout 为负）
//! 5. 半价差 = 基础 + 离散度 + 漂移 + 偏差 + 过期 + 无锚 + 无 Poly + 毒性，再乘阶段系数；
//!    超过 `max_half_spread` 说明不确定性太大，不挂
//! 6. 库存偏斜：中心价 = 公允 − max_skew × (净仓 / 上限)
//! 7. 优势保护：加仓方向离公允至少 `min_edge`；减仓方向至少 `reduce_min_edge`
//! 8. 取整（买向下、卖向上）→ 防吃单（不碰别人的对手价）→ 只比别人好一个 tick
//! 9. 数量：阶段系数、净仓余量、风控上限；只减仓阶段只挂减仓方向

use super::schedule::Phase;
use crate::pricing::book::RefSignal;
use crate::pricing::consensus::FairValue;
use crate::types::{Top, ceil_tick, floor_tick};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct QuoterConfig {
    // —— 价格网格与范围 ——
    /// 挂单场所的最小价格变动。
    pub tick: f64,
    /// 不在极端尾部挂单。
    pub min_price: f64,
    pub max_price: f64,

    // —— 价差（概率单位，0.01 = 1¢）——
    pub base_half_spread: f64,
    pub min_half_spread: f64,
    /// 需要的半价差超过这个值就不挂（不确定性太大）。
    pub max_half_spread: f64,
    /// 加仓方向距离公允价的最小优势（应覆盖手续费 + 模型误差）。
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
    /// Poly 中间价 ±poly_depth_band 内的挂单金额低于此值时，不信任其信号。
    pub poly_min_depth: f64,
    pub poly_max_spread: f64,
    pub drift_cancel: f64,
    pub basis_jump: f64,
    pub basis_halt: f64,
    pub basis_ewma_alpha: f64,
    pub require_poly: bool,
    pub cooldown_secs: i64,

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

    /// 别人的最优价比我们的极限价差很多时，只比别人好一个 tick，不白送优势。
    pub improve_one_tick_only: bool,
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
            poly_min_depth: 200.0,
            poly_max_spread: 0.04,
            drift_cancel: 0.03,
            basis_jump: 0.025,
            basis_halt: 0.10,
            basis_ewma_alpha: 0.3,
            require_poly: false,
            cooldown_secs: 60,
            max_anchor_age_normal_secs: 1800.0,
            max_anchor_age_caution_secs: 300.0,
            max_anchor_age_reduce_secs: 300.0,
            max_net_shares: 300.0,
            max_skew: 0.02,
            base_size: 50.0,
            min_size: 5.0,
            size_step: 1.0,
            caution_size_mult: 0.5,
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
    /// 锚的序号：每来一个新锚 +1（用于只在新锚到来时更新 basis 均值）。
    pub anchor_seq: u64,
    /// 当前 Poly 信号（引擎已剔除过期的）。
    pub poly_now: Option<RefSignal>,
    /// 锚 as-of 时刻的 Poly 微观价格。
    pub poly_at_anchor: Option<f64>,
    /// 我们挂单场所上“别人”的最优价（已扣掉自己的挂单，A 计价）。
    pub venue_top: Top,
    /// A 的净持仓（股），正数 = 多 A。
    pub net_shares: f64,
    /// 风控给出的各方向最大可成交量（股）。
    pub bid_size_cap: f64,
    pub ask_size_cap: f64,
    /// 毒性带来的半价差加宽。
    pub toxicity_penalty: f64,
    /// 一次性告警（扫单、markout 跌破阈值）→ 触发冷却。
    pub alarm: Option<String>,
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
    fn cancel(reason: impl Into<String>) -> Self {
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

    fn halt(reason: impl Into<String>) -> Self {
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
    last_anchor_seq: u64,
    cooldown_until: Option<DateTime<Utc>>,
    cooldown_reason: String,
    halted: Option<String>,
}

fn secs(d: Duration) -> f64 {
    d.num_milliseconds() as f64 / 1000.0
}

impl Quoter {
    pub fn new(cfg: QuoterConfig) -> Self {
        Self {
            cfg,
            basis_ewma: None,
            last_anchor_seq: 0,
            cooldown_until: None,
            cooldown_reason: String::new(),
            halted: None,
        }
    }

    pub fn halted(&self) -> Option<&str> {
        self.halted.as_deref()
    }

    /// 人工确认后解除熔断。
    pub fn reset_halt(&mut self) {
        self.halted = None;
        self.basis_ewma = None;
    }

    pub fn halt(&mut self, reason: impl Into<String>) {
        self.halted = Some(reason.into());
    }

    fn start_cooldown(&mut self, now: DateTime<Utc>, reason: String) {
        self.cooldown_until = Some(now + Duration::seconds(self.cfg.cooldown_secs));
        self.cooldown_reason = reason;
    }

    pub fn decide(&mut self, x: &QuoteInputs) -> Decision {
        if let Some(r) = &self.halted {
            return Decision::halt(r.clone());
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

        let new_anchor = x.anchor_seq != self.last_anchor_seq;
        self.last_anchor_seq = x.anchor_seq;

        let mut fair = fv.p;
        let mut extra = 0.0;
        let mut notes = Vec::new();

        let poly = x
            .poly_now
            .filter(|s| s.depth_notional >= c.poly_min_depth && s.spread <= c.poly_max_spread);
        match poly {
            Some(sig) => {
                let p0 = x.poly_at_anchor.unwrap_or(sig.micro);
                let basis = fv.p - p0;
                if basis.abs() >= c.basis_halt {
                    let flipped = ((1.0 - fv.p) - p0).abs();
                    let reason = if flipped < c.basis_jump {
                        format!(
                            "锚 {:.3} 与 Poly {:.3} 相差 {:+.1}¢，而 1−锚 与 Poly 只差 {:.1}¢：疑似 A/B 方向搞反，熔断",
                            fv.p,
                            p0,
                            basis * 100.0,
                            flipped * 100.0
                        )
                    } else {
                        format!(
                            "锚 {:.3} 与 Poly {:.3} 相差 {:+.1}¢：疑似比赛映射或结算规则不一致（整场/单图、弃赛、加时），熔断",
                            fv.p,
                            p0,
                            basis * 100.0
                        )
                    };
                    self.halted = Some(reason.clone());
                    return Decision::halt(reason);
                }
                if new_anchor {
                    if let Some(b) = self.basis_ewma
                        && (basis - b).abs() >= c.basis_jump
                    {
                        self.start_cooldown(
                            x.now,
                            format!(
                                "锚与 Poly 的偏差突变 {:+.1}¢ → {:+.1}¢",
                                b * 100.0,
                                basis * 100.0
                            ),
                        );
                    }
                    self.basis_ewma = Some(match self.basis_ewma {
                        None => basis,
                        Some(b) => b + c.basis_ewma_alpha * (basis - b),
                    });
                }
                let drift = sig.micro - p0;
                if drift.abs() >= c.drift_cancel {
                    return Decision::cancel_refresh(format!(
                        "Poly 自锚定后移动 {:+.1}¢，锚可能已过时，撤单等赔率刷新",
                        drift * 100.0
                    ));
                }
                fair += c.poly_beta * drift.clamp(-c.poly_max_adjust, c.poly_max_adjust);
                extra += c.k_drift * drift.abs() + c.k_basis * basis.abs();
                notes.push(format!(
                    "poly micro={:.3} 漂移={:+.3} 偏差={:+.3}",
                    sig.micro, drift, basis
                ));
            }
            None => {
                if c.require_poly {
                    return Decision::cancel("Poly 参考不可用（断线/深度不足/价差过宽）");
                }
                extra += c.no_poly_extra;
                notes.push("无可用 Poly 参考，加宽".into());
            }
        }

        if let Some(alarm) = &x.alarm {
            self.start_cooldown(x.now, alarm.clone());
        }
        if let Some(until) = self.cooldown_until {
            if x.now < until {
                return Decision::cancel(format!("冷却中（{}）", self.cooldown_reason));
            }
            self.cooldown_until = None;
        }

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
        let inv = (x.net_shares / c.max_net_shares.max(1e-9)).clamp(-1.0, 1.0);
        let reservation = fair - c.max_skew * inv;

        // —— 优势保护 ——
        let bid_increases = x.net_shares >= 0.0;
        let ask_increases = x.net_shares <= 0.0;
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
        let bid_limit = floor_tick((reservation - h).min(fair - bid_edge), c.tick);
        let ask_limit = ceil_tick((reservation + h).max(fair + ask_edge), c.tick);

        // —— 盘口感知 ——
        let mut bid = bid_limit;
        let mut ask = ask_limit;
        if let Some(oa) = x.venue_top.ask {
            // 防吃单：买价必须低于别人的最低卖价
            bid = bid.min(floor_tick(oa.price - c.tick, c.tick));
        }
        if let Some(ob) = x.venue_top.bid {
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
        let mult = if x.phase == Phase::Caution {
            c.caution_size_mult
        } else {
            1.0
        };
        let base = c.base_size * mult;
        let mut bid_size = base
            .min((c.max_net_shares - x.net_shares).max(0.0))
            .min(x.bid_size_cap.max(0.0));
        let mut ask_size = base
            .min((c.max_net_shares + x.net_shares).max(0.0))
            .min(x.ask_size_cap.max(0.0));
        if x.phase == Phase::ReduceOnly {
            if x.net_shares > 0.0 {
                bid_size = 0.0;
                ask_size = ask_size.min(x.net_shares);
            } else if x.net_shares < 0.0 {
                ask_size = 0.0;
                bid_size = bid_size.min(-x.net_shares);
            } else {
                return Decision::cancel("只减仓阶段，且没有持仓");
            }
        }
        let step = c.size_step.max(0.01);
        let round = |s: f64| ((s / step) + 1e-9).floor() * step;
        let (bid_size, ask_size) = (round(bid_size), round(ask_size));

        let bid_level = (bid_ok && bid_size >= c.min_size).then_some(QuoteLevel {
            price: bid,
            size: bid_size,
        });
        let ask_level = (ask_ok && ask_size >= c.min_size).then_some(QuoteLevel {
            price: ask,
            size: ask_size,
        });
        if bid_level.is_none() && ask_level.is_none() {
            notes.push("两边都不满足挂单条件（价格范围/数量/仓位上限）".into());
        }

        let keep = c.min_edge * c.keep_edge_frac;
        Decision::Quote(QuotePlan {
            fair,
            reservation,
            half_spread: h,
            bid: bid_level,
            ask: ask_level,
            bid_keep_max: fair
                - if bid_increases {
                    keep
                } else {
                    c.reduce_min_edge
                },
            ask_keep_min: fair
                + if ask_increases {
                    keep
                } else {
                    c.reduce_min_edge
                },
            notes,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
            books: vec![],
        }
    }

    fn inputs(p: f64) -> QuoteInputs {
        QuoteInputs {
            now: now(),
            phase: Phase::Normal,
            blackout: None,
            fair: Some(fv(p, 10)),
            anchor_seq: 1,
            poly_now: None,
            poly_at_anchor: None,
            venue_top: Top::default(),
            net_shares: 0.0,
            bid_size_cap: f64::INFINITY,
            ask_size_cap: f64::INFINITY,
            toxicity_penalty: 0.0,
            alarm: None,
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
        let mut x = inputs(0.50);
        x.net_shares = 150.0; // 半仓多头 → 中心价下移 1¢
        let p = plan(q.decide(&x));
        assert!(approx(p.reservation, 0.49));
        assert!(approx(p.bid.unwrap().price, 0.46));
        assert!(approx(p.ask.unwrap().price, 0.52));
        // 满仓：不再加仓
        x.net_shares = 300.0;
        let p = plan(q.decide(&x));
        assert!(p.bid.is_none());
        assert_eq!(p.ask.unwrap().size, 50.0);
        // 风控上限
        x.net_shares = 0.0;
        x.bid_size_cap = 3.0;
        let p = plan(q.decide(&x));
        assert!(p.bid.is_none(), "低于 min_size");
    }

    #[test]
    fn reduce_side_may_quote_at_fair() {
        let cfg = QuoterConfig {
            max_skew: 0.05,
            ..Default::default()
        };
        let mut q = Quoter::new(cfg);
        let mut x = inputs(0.50);
        x.net_shares = 300.0; // 满仓多头 → 中心价 0.45，卖价 0.475 低于公允
        let p = plan(q.decide(&x));
        // 卖出是减仓方向，下限是 fair + reduce_min_edge = 0.50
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
        // 谨慎阶段对新鲜度要求更高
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
    fn reduce_only_phase() {
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.5);
        x.phase = Phase::ReduceOnly;
        assert!(matches!(q.decide(&x), Decision::CancelAll { .. }));
        x.net_shares = 40.0;
        let p = plan(q.decide(&x));
        assert!(p.bid.is_none());
        assert_eq!(p.ask.unwrap().size, 40.0);
    }

    #[test]
    fn poly_drift_adjusts_fair_then_cancels() {
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.60);
        x.poly_at_anchor = Some(0.58);
        x.poly_now = Some(poly(0.60)); // 漂移 +2¢
        let p = plan(q.decide(&x));
        assert!(approx(p.fair, 0.60 + 0.8 * 0.02));
        // h = 0.015 + 0.005 + 0.5×0.02 + 0.25×0.02 = 0.035
        assert!(approx(p.half_spread, 0.035));
        x.poly_now = Some(poly(0.615)); // 漂移 +3.5¢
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
        x.poly_now = Some(s);
        x.poly_at_anchor = Some(0.70);
        let p = plan(q.decide(&x));
        assert!(approx(p.fair, 0.60));
    }

    #[test]
    fn huge_basis_halts_and_detects_flip() {
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.70);
        x.poly_now = Some(poly(0.30));
        x.poly_at_anchor = Some(0.30);
        match q.decide(&x) {
            Decision::CancelAll {
                halt: true, reason, ..
            } => assert!(reason.contains("方向搞反"), "{reason}"),
            d => panic!("{d:?}"),
        }
        // 熔断是粘滞的
        let mut y = inputs(0.70);
        y.poly_now = Some(poly(0.70));
        assert!(matches!(
            q.decide(&y),
            Decision::CancelAll { halt: true, .. }
        ));
        q.reset_halt();
        assert!(matches!(q.decide(&y), Decision::Quote(_)));
    }

    #[test]
    fn basis_jump_on_new_anchor_triggers_cooldown() {
        let mut q = Quoter::new(QuoterConfig::default());
        let mut x = inputs(0.60);
        x.poly_at_anchor = Some(0.60);
        x.poly_now = Some(poly(0.60));
        assert!(matches!(q.decide(&x), Decision::Quote(_)));
        // 新锚：书商跳到 0.64，Poly 没动 → 偏差 +4¢ 突变
        x.anchor_seq = 2;
        x.fair = Some(fv(0.64, 5));
        assert!(matches!(q.decide(&x), Decision::CancelAll { .. }));
        // 冷却 60 秒内仍然撤单
        x.now = now() + Duration::seconds(30);
        x.fair = Some(fv(0.64, -25));
        assert!(matches!(q.decide(&x), Decision::CancelAll { .. }));
        x.now = now() + Duration::seconds(61);
        x.fair = Some(fv(0.64, -55));
        assert!(matches!(q.decide(&x), Decision::Quote(_)));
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
        // 别人最优买 0.40、最优卖 0.60：我们只需要 0.41 / 0.59 就是最优价
        x.venue_top = Top {
            bid: Some(Level {
                price: 0.40,
                size: 100.0,
            }),
            ask: Some(Level {
                price: 0.60,
                size: 100.0,
            }),
        };
        let p = plan(q.decide(&x));
        assert!(approx(p.bid.unwrap().price, 0.41));
        assert!(approx(p.ask.unwrap().price, 0.59));
        // 别人卖价 0.46 已低于我们的买价 0.47：不能吃单，买价压到 0.45
        x.venue_top = Top {
            bid: Some(Level {
                price: 0.44,
                size: 10.0,
            }),
            ask: Some(Level {
                price: 0.46,
                size: 10.0,
            }),
        };
        let p = plan(q.decide(&x));
        assert!(approx(p.bid.unwrap().price, 0.45));
        assert!(approx(p.ask.unwrap().price, 0.53));
        // 别人的买价比我们愿意出的还高：留在自己的价位，不追
        x.venue_top = Top {
            bid: Some(Level {
                price: 0.48,
                size: 10.0,
            }),
            ask: None,
        };
        let p = plan(q.decide(&x));
        assert!(approx(p.bid.unwrap().price, 0.47));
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
}
