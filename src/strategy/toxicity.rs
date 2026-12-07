//! 成交毒性（adverse selection）监控。
//!
//! 每笔成交记下当时的公允价；过 `horizon_secs` 后看公允价往哪走：
//! 买入后公允价下跌 / 卖出后公允价上涨 = 被知情资金打了。
//! - 负的 EWMA → 连续加宽价差（`penalty`）；
//! - 跌破 `alarm_threshold` → 触发一次冷却（边沿触发，避免永久卡死）；
//! - EWMA 随时间向 0 衰减：停挂一段时间后惩罚会逐渐消失；
//! - 短时间内同方向连续成交（盘口被扫）→ 触发一次冷却。

use crate::types::QuoteSide;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ToxicityConfig {
    pub horizon_secs: i64,
    pub ewma_alpha: f64,
    pub decay_half_life_secs: f64,
    /// 半价差加宽 = penalty_k × max(0, −EWMA)
    pub penalty_k: f64,
    pub max_penalty: f64,
    /// EWMA 低于此值（概率单位，例如 −0.02 = −2¢）触发冷却。
    pub alarm_threshold: f64,
    pub burst_window_secs: i64,
    pub burst_fills: usize,
}

impl Default for ToxicityConfig {
    fn default() -> Self {
        Self {
            horizon_secs: 120,
            ewma_alpha: 0.3,
            decay_half_life_secs: 1800.0,
            penalty_k: 0.5,
            max_penalty: 0.03,
            alarm_threshold: -0.02,
            burst_window_secs: 60,
            burst_fills: 3,
        }
    }
}

#[derive(Debug, Clone)]
struct PendingFill {
    ts: DateTime<Utc>,
    side: QuoteSide,
    fair_at_fill: f64,
}

#[derive(Debug, Clone, Default)]
pub struct Toxicity {
    pending: VecDeque<PendingFill>,
    ewma: f64,
    ewma_at: Option<DateTime<Utc>>,
    below_alarm: bool,
    recent: VecDeque<(DateTime<Utc>, QuoteSide)>,
    alarm: Option<String>,
    pub samples: u64,
}

/// 待结算成交最多记这么多笔（防止长时间没有公允价时无限增长）。
const MAX_PENDING: usize = 1000;

impl Toxicity {
    pub fn on_fill(
        &mut self,
        cfg: &ToxicityConfig,
        ts: DateTime<Utc>,
        side: QuoteSide,
        fair_at_fill: f64,
    ) {
        // 按时间有序插入：乱序到达的成交不能堵在队头，也不能让扫单窗口裁剪失效
        let at = self.pending.partition_point(|f| f.ts <= ts);
        self.pending.insert(
            at,
            PendingFill {
                ts,
                side,
                fair_at_fill,
            },
        );
        while self.pending.len() > MAX_PENDING {
            self.pending.pop_front();
        }
        let at = self.recent.partition_point(|(t, _)| *t <= ts);
        self.recent.insert(at, (ts, side));
        let newest = self.recent.back().map_or(ts, |(t, _)| *t);
        self.recent
            .retain(|(t, _)| (newest - *t).num_seconds() <= cfg.burst_window_secs);
        let same = self.recent.iter().filter(|(_, s)| *s == side).count();
        if same >= cfg.burst_fills {
            self.alarm = Some(format!(
                "{}s 内 {} 次 {} 方向成交，疑似被扫单",
                cfg.burst_window_secs,
                same,
                side.label()
            ));
            self.recent.clear();
        }
    }

    /// 用最新公允价结算到期的成交。
    /// 超过 `2 × horizon` 才结算的成交直接丢弃：例如数据源断了两小时，恢复后的价格变化
    /// 不能当成“成交后 2 分钟的逆向选择”。
    pub fn on_fair(&mut self, cfg: &ToxicityConfig, now: DateTime<Utc>, fair: f64) {
        while let Some(f) = self.pending.front() {
            let age = (now - f.ts).num_seconds();
            if age < cfg.horizon_secs {
                break;
            }
            let f = self.pending.pop_front().expect("front 已检查");
            if age > 2 * cfg.horizon_secs.max(1) {
                continue;
            }
            let markout = f.side.sign() * (fair - f.fair_at_fill);
            self.update(cfg, now, markout);
        }
    }

    fn decayed(&self, cfg: &ToxicityConfig, now: DateTime<Utc>) -> f64 {
        match self.ewma_at {
            None => 0.0,
            Some(t) => {
                let dt = ((now - t).num_milliseconds() as f64 / 1000.0).max(0.0);
                self.ewma * 0.5_f64.powf(dt / cfg.decay_half_life_secs.max(1.0))
            }
        }
    }

    fn update(&mut self, cfg: &ToxicityConfig, now: DateTime<Utc>, markout: f64) {
        let cur = self.decayed(cfg, now);
        // 时间衰减已让 EWMA 回到阈值之上：重新武装边沿触发，否则下一次毒单不会再告警
        if cur >= cfg.alarm_threshold {
            self.below_alarm = false;
        }
        self.ewma = cur + cfg.ewma_alpha * (markout - cur);
        self.ewma_at = Some(now);
        self.samples += 1;
        if self.ewma < cfg.alarm_threshold {
            if !self.below_alarm {
                self.below_alarm = true;
                self.alarm = Some(format!(
                    "成交后 {}s 平均不利变动 {:+.2}¢（markout 为负）",
                    cfg.horizon_secs,
                    self.ewma * 100.0
                ));
            }
        } else {
            self.below_alarm = false;
        }
    }

    /// 当前 markout EWMA（已按时间衰减，正数对我们有利）。
    pub fn markout(&self, cfg: &ToxicityConfig, now: DateTime<Utc>) -> f64 {
        self.decayed(cfg, now)
    }

    /// 半价差加宽量。
    pub fn penalty(&self, cfg: &ToxicityConfig, now: DateTime<Utc>) -> f64 {
        ((-self.decayed(cfg, now)).max(0.0) * cfg.penalty_k).min(cfg.max_penalty)
    }

    /// 取走一次性告警（用于触发冷却）。
    pub fn take_alarm(&mut self) -> Option<String> {
        self.alarm.take()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    fn t(s: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000 + s, 0).unwrap()
    }

    #[test]
    fn adverse_fills_raise_penalty_and_alarm_once() {
        let cfg = ToxicityConfig::default();
        let mut tox = Toxicity::default();
        // 在 0.50 买入，两分钟后公允价跌到 0.45
        for i in 0..3 {
            tox.on_fill(&cfg, t(i * 100), QuoteSide::Bid, 0.50);
        }
        assert!(tox.take_alarm().is_none(), "间隔 100s，不算扫单");
        // 引擎每次评估都会调用 on_fair：各笔在到期后不久结算
        for s in [130, 230, 330] {
            tox.on_fair(&cfg, t(s), 0.45);
        }
        assert_eq!(tox.samples, 3);
        assert!(tox.markout(&cfg, t(330)) < -0.02);
        assert!(tox.penalty(&cfg, t(330)) > 0.0);
        assert!(tox.take_alarm().is_some());
        assert!(tox.take_alarm().is_none(), "告警只触发一次");
        // 时间衰减
        let later = t(330) + Duration::hours(3);
        assert!(tox.penalty(&cfg, later) < tox.penalty(&cfg, t(330)) / 10.0);
    }

    #[test]
    fn favourable_fills_no_penalty() {
        let cfg = ToxicityConfig::default();
        let mut tox = Toxicity::default();
        tox.on_fill(&cfg, t(0), QuoteSide::Ask, 0.60);
        tox.on_fair(&cfg, t(60), 0.50); // 还没到 horizon
        assert_eq!(tox.samples, 0);
        tox.on_fair(&cfg, t(200), 0.55); // 卖出后价格下跌，对我们有利
        assert_eq!(tox.samples, 1);
        assert_eq!(tox.penalty(&cfg, t(200)), 0.0);
        assert!(tox.take_alarm().is_none());
    }

    #[test]
    fn alarm_rearms_after_decay() {
        let cfg = ToxicityConfig::default();
        let mut tox = Toxicity::default();
        for i in 0..3 {
            tox.on_fill(&cfg, t(i * 100), QuoteSide::Bid, 0.50);
        }
        for s in [130, 230, 330] {
            tox.on_fair(&cfg, t(s), 0.45);
        }
        assert!(tox.take_alarm().is_some());
        // 4 小时没有成交，EWMA 衰减回接近 0；随后再次被毒单打穿阈值，必须再告警一次
        let later = 400 + 4 * 3600;
        for i in 0..3 {
            tox.on_fill(&cfg, t(later + i * 100), QuoteSide::Bid, 0.50);
        }
        for s in [130, 230, 330] {
            tox.on_fair(&cfg, t(later + s), 0.43);
        }
        assert!(tox.markout(&cfg, t(later + 330)) < cfg.alarm_threshold);
        assert!(tox.take_alarm().is_some(), "衰减后应重新武装告警");
    }

    #[test]
    fn burst_detection() {
        let cfg = ToxicityConfig::default();
        let mut tox = Toxicity::default();
        tox.on_fill(&cfg, t(0), QuoteSide::Ask, 0.5);
        tox.on_fill(&cfg, t(10), QuoteSide::Bid, 0.5);
        tox.on_fill(&cfg, t(20), QuoteSide::Ask, 0.5);
        assert!(tox.take_alarm().is_none());
        tox.on_fill(&cfg, t(30), QuoteSide::Ask, 0.5);
        assert!(tox.take_alarm().unwrap().contains("ask"));
    }

    #[test]
    fn stale_and_out_of_order_fills() {
        let cfg = ToxicityConfig::default();
        let t0: DateTime<Utc> = "2030-01-01T00:00:00Z".parse().unwrap();
        // 断源 2 小时后才有公允价：这笔成交不计入毒性
        let mut t = Toxicity::default();
        t.on_fill(&cfg, t0, QuoteSide::Bid, 0.50);
        t.on_fair(&cfg, t0 + chrono::Duration::hours(2), 0.30);
        assert_eq!(t.samples, 0);
        assert_eq!(t.penalty(&cfg, t0 + chrono::Duration::hours(2)), 0.0);
        // 乱序到达：先到的是晚的那笔，早的那笔不能被堵在后面
        let mut t = Toxicity::default();
        t.on_fill(
            &cfg,
            t0 + chrono::Duration::seconds(100),
            QuoteSide::Bid,
            0.50,
        );
        t.on_fill(&cfg, t0, QuoteSide::Bid, 0.50);
        t.on_fair(&cfg, t0 + chrono::Duration::seconds(130), 0.48);
        assert_eq!(t.samples, 1, "早的那笔已到期");
    }
}
