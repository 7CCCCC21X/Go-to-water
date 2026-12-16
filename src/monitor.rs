//! 数据源监控：每个数据源多久变一次价、价格联动时谁先动、其他的晚多久跟上。只读，不影响报价。
//!
//! 数据源（每场比赛分开记，汇总时合在一起）：
//! - 每家博彩公司（去水后的 A 胜概率；时间用数据源给的读数时间 `as_of`）
//! - `polymarket`、`kalshi`（冲击价中点；时间用盘口的时间）
//! - `predict`：Predict 自家盘口的中间价（扣掉我们自己的挂单）
//!
//! **联动**：一个源相对它上次的“基准价”移动了至少 `move_cents`，记一次移动；同一场比赛里，
//! 同一方向、相隔不超过 `window` 的几次移动（来自不同的源）算同一次联动。联动里时间最早的是
//! “先动”，其余的是“跟随”，跟随延迟 = 它的移动时间 − 先动的时间。只有一个源动了的不算联动
//! （可能是噪音，也可能别的源还没跟上）。
//!
//! 时间口径有差别：The Odds API 是定时轮询（间隔见 `[odds_api]`），它给的读数时间是它自己
//! 看到变化的时间；手动赔率的时间是人写的；Kalshi 每 `poll_every` 拉一次；Predict 盘口每
//! `book_poll_every` 拉一次；Polymarket 是推送。轮询的源天然会晚一个轮询间隔以内。

use crate::strategy::schedule::dur;
use crate::types::MarketId;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, VecDeque};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MonitorConfig {
    pub enabled: bool,
    /// 移动多少（美分，A 胜概率 × 100）算一次移动。
    pub move_cents: f64,
    /// 不同源的同向移动相隔多久以内算同一次联动。
    #[serde(with = "dur")]
    pub window: Duration,
    /// 多久在日志里打一次汇总。
    #[serde(with = "dur")]
    pub report_every: Duration,
}

impl Default for MonitorConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            move_cents: 1.0,
            window: Duration::minutes(10),
            report_every: Duration::minutes(5),
        }
    }
}

/// 统计看最近这么久的联动。
pub const HORIZON_HOURS: i64 = 6;
/// “变化次数 / 小时”按最近一小时算。
const RATE_WINDOW_MINS: i64 = 60;
/// 小于这个的变化（浮点误差、0.1¢ 以下的抖动）不算变价。
const MIN_CHANGE: f64 = 0.0005;
/// 每场比赛最多记这么多次移动（内存上限）。
const MAX_EPISODES: usize = 5_000;
/// 每个源最多记这么多个变价时间。
const MAX_CHANGES: usize = 20_000;

#[derive(Debug, Default)]
pub struct SourceMonitor {
    cfg: MonitorConfig,
    markets: HashMap<MarketId, MarketTrack>,
}

#[derive(Debug, Default)]
struct MarketTrack {
    sources: BTreeMap<String, SourceTrack>,
    episodes: VecDeque<Episode>,
}

#[derive(Debug, Default)]
struct SourceTrack {
    /// 上次看到的价格（判断有没有变价）
    last: Option<f64>,
    /// 判断“移动”的基准价：上次移动后的价格
    level: Option<f64>,
    changes: VecDeque<DateTime<Utc>>,
    last_change: Option<DateTime<Utc>>,
}

/// 一次联动：同一方向、时间相近的几次移动（每个源最多一次）。
#[derive(Debug, Clone)]
struct Episode {
    dir: i8,
    members: Vec<(String, DateTime<Utc>)>,
}

impl Episode {
    fn first_t(&self) -> DateTime<Utc> {
        self.members
            .iter()
            .map(|(_, t)| *t)
            .min()
            .expect("至少一个成员")
    }

    fn has(&self, source: &str) -> bool {
        self.members.iter().any(|(s, _)| s == source)
    }

    /// 先动的源和它的时间（时间相同时按名字取第一个，结果稳定）。
    fn leader(&self) -> (&str, DateTime<Utc>) {
        self.members
            .iter()
            .min_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)))
            .map(|(s, t)| (s.as_str(), *t))
            .expect("至少一个成员")
    }
}

/// 一个数据源的汇总（所有比赛合在一起）。
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SourceStat {
    pub source: String,
    /// 最近一小时变价次数
    pub changes_last_hour: u32,
    /// 参与的联动次数（最近 `HORIZON_HOURS` 小时）
    pub joint: u32,
    /// 其中先动的次数
    pub led: u32,
    /// 其中跟随的次数
    pub followed: u32,
    /// 跟随时的延迟中位数（秒）
    pub median_lag_secs: Option<f64>,
    /// 先动时，其他源平均晚多少秒跟上
    pub lead_by_secs: Option<f64>,
    /// 距最近一次变价多少秒
    pub last_change_secs: Option<i64>,
}

impl SourceStat {
    /// 先动的比例（参与过联动才有）。
    pub fn lead_share(&self) -> Option<f64> {
        (self.joint > 0).then(|| self.led as f64 / self.joint as f64)
    }
}

impl SourceMonitor {
    pub fn new(cfg: MonitorConfig) -> Self {
        Self {
            cfg,
            markets: HashMap::new(),
        }
    }

    pub fn enabled(&self) -> bool {
        self.cfg.enabled
    }

    pub fn report_every(&self) -> Duration {
        self.cfg.report_every
    }

    pub fn config(&self) -> &MonitorConfig {
        &self.cfg
    }

    /// 记下一个源在 `t` 时的价格 `p`（A 胜概率）。`t` 晚于 `now` 的按 `now` 算。
    pub fn observe(
        &mut self,
        market: &str,
        source: &str,
        t: DateTime<Utc>,
        p: f64,
        now: DateTime<Utc>,
    ) {
        if !self.cfg.enabled || !p.is_finite() || !(0.0..=1.0).contains(&p) {
            return;
        }
        let t = t.min(now);
        let threshold = self.cfg.move_cents / 100.0;
        let window = self.cfg.window;
        let m = self.markets.entry(market.to_string()).or_default();
        let s = m.sources.entry(source.to_string()).or_default();
        // 变价
        match s.last {
            Some(last) if (p - last).abs() < MIN_CHANGE => {}
            Some(_) => {
                s.changes.push_back(t);
                if s.changes.len() > MAX_CHANGES {
                    s.changes.pop_front();
                }
                s.last_change = Some(s.last_change.map_or(t, |c| c.max(t)));
                s.last = Some(p);
            }
            None => s.last = Some(p),
        }
        let rate_from = now - Duration::minutes(RATE_WINDOW_MINS);
        while s.changes.front().is_some_and(|c| *c < rate_from) {
            s.changes.pop_front();
        }
        // 移动：相对基准价至少 threshold
        let Some(level) = s.level else {
            s.level = Some(p);
            return;
        };
        let d = p - level;
        if d.abs() < threshold {
            return;
        }
        s.level = Some(p);
        let dir: i8 = if d > 0.0 { 1 } else { -1 };
        match m
            .episodes
            .iter_mut()
            .rev()
            .find(|e| e.dir == dir && (t - e.first_t()).abs() <= window && !e.has(source))
        {
            Some(e) => e.members.push((source.to_string(), t)),
            None => {
                m.episodes.push_back(Episode {
                    dir,
                    members: vec![(source.to_string(), t)],
                });
                if m.episodes.len() > MAX_EPISODES {
                    m.episodes.pop_front();
                }
            }
        }
        let keep_from = now - Duration::hours(HORIZON_HOURS) - window;
        while m.episodes.front().is_some_and(|e| e.first_t() < keep_from) {
            m.episodes.pop_front();
        }
    }

    /// 比赛不再跟踪时清掉它的记录。
    pub fn forget_market(&mut self, market: &str) {
        self.markets.remove(market);
    }

    /// 所有比赛合在一起的汇总，最快的在前：先动比例高的在前，再看跟随延迟短的、变价多的。
    pub fn stats(&self, now: DateTime<Utc>) -> Vec<SourceStat> {
        let from = now - Duration::hours(HORIZON_HOURS);
        let rate_from = now - Duration::minutes(RATE_WINDOW_MINS);
        let mut out: BTreeMap<String, SourceStat> = BTreeMap::new();
        let mut lags: BTreeMap<String, Vec<f64>> = BTreeMap::new();
        let mut leads: BTreeMap<String, Vec<f64>> = BTreeMap::new();
        fn slot<'a>(out: &'a mut BTreeMap<String, SourceStat>, s: &str) -> &'a mut SourceStat {
            out.entry(s.to_string()).or_insert_with(|| SourceStat {
                source: s.to_string(),
                changes_last_hour: 0,
                joint: 0,
                led: 0,
                followed: 0,
                median_lag_secs: None,
                lead_by_secs: None,
                last_change_secs: None,
            })
        }
        for m in self.markets.values() {
            for (name, s) in &m.sources {
                let st = slot(&mut out, name);
                st.changes_last_hour +=
                    s.changes.iter().filter(|c| **c >= rate_from).count() as u32;
                if let Some(c) = s.last_change {
                    let ago = (now - c).num_seconds().max(0);
                    st.last_change_secs = Some(st.last_change_secs.map_or(ago, |x| x.min(ago)));
                }
            }
            for e in m.episodes.iter().filter(|e| e.first_t() >= from) {
                if e.members.len() < 2 {
                    continue;
                }
                let (leader, t0) = e.leader();
                let leader = leader.to_string();
                for (name, t) in &e.members {
                    let st = slot(&mut out, name);
                    st.joint += 1;
                    if *name == leader {
                        st.led += 1;
                    } else {
                        st.followed += 1;
                        let lag = (*t - t0).num_milliseconds() as f64 / 1000.0;
                        lags.entry(name.clone()).or_default().push(lag);
                        leads.entry(leader.clone()).or_default().push(lag);
                    }
                }
            }
        }
        for (name, st) in out.iter_mut() {
            st.median_lag_secs = lags.get(name).and_then(|v| median(v.clone()));
            st.lead_by_secs = leads
                .get(name)
                .filter(|v| !v.is_empty())
                .map(|v| v.iter().sum::<f64>() / v.len() as f64);
        }
        let mut v: Vec<SourceStat> = out.into_values().collect();
        v.sort_by(|a, b| {
            b.lead_share()
                .unwrap_or(-1.0)
                .total_cmp(&a.lead_share().unwrap_or(-1.0))
                .then_with(|| {
                    a.median_lag_secs
                        .unwrap_or(f64::INFINITY)
                        .total_cmp(&b.median_lag_secs.unwrap_or(f64::INFINITY))
                })
                .then_with(|| b.changes_last_hour.cmp(&a.changes_last_hour))
                .then_with(|| a.source.cmp(&b.source))
        });
        v
    }

    /// 最近 `HORIZON_HOURS` 小时里的联动次数（至少两个源参与的）。
    pub fn joint_moves(&self, now: DateTime<Utc>) -> usize {
        let from = now - Duration::hours(HORIZON_HOURS);
        self.markets
            .values()
            .flat_map(|m| m.episodes.iter())
            .filter(|e| e.members.len() >= 2 && e.first_t() >= from)
            .count()
    }

    /// 日志里的一行汇总。
    pub fn summary(&self, now: DateTime<Utc>) -> String {
        let stats = self.stats(now);
        if stats.is_empty() {
            return "数据源监控：还没有数据".into();
        }
        let joint = self.joint_moves(now);
        let ranked: Vec<String> = stats
            .iter()
            .filter(|s| s.joint > 0)
            .map(|s| {
                let mut part = format!("{}（先动 {}/{}", s.source, s.led, s.joint);
                if let Some(l) = s.median_lag_secs {
                    part.push_str(&format!("，跟随时晚 {}", secs_text(l)));
                }
                part.push('）');
                part
            })
            .collect();
        let rates: Vec<String> = {
            let mut by_rate = stats.clone();
            by_rate.sort_by(|a, b| {
                b.changes_last_hour
                    .cmp(&a.changes_last_hour)
                    .then_with(|| a.source.cmp(&b.source))
            });
            by_rate
                .iter()
                .map(|s| format!("{} {}", s.source, s.changes_last_hour))
                .collect()
        };
        let head = format!(
            "数据源监控（最近 {HORIZON_HOURS} 小时，≥{:.1}¢ 的联动 {joint} 次）",
            self.cfg.move_cents
        );
        if ranked.is_empty() {
            format!(
                "{head}：还没有联动；最近一小时变价次数：{}",
                rates.join("、")
            )
        } else {
            format!(
                "{head}：谁先动 {}；最近一小时变价次数：{}",
                ranked.join(" > "),
                rates.join("、")
            )
        }
    }
}

fn median(mut v: Vec<f64>) -> Option<f64> {
    if v.is_empty() {
        return None;
    }
    v.sort_by(f64::total_cmp);
    let n = v.len();
    Some(if n % 2 == 1 {
        v[n / 2]
    } else {
        0.5 * (v[n / 2 - 1] + v[n / 2])
    })
}

fn secs_text(s: f64) -> String {
    if s < 90.0 {
        format!("{s:.0} 秒")
    } else {
        format!("{:.1} 分钟", s / 60.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t0() -> DateTime<Utc> {
        "2026-12-16T10:00:00Z".parse().unwrap()
    }

    fn at(s: i64) -> DateTime<Utc> {
        t0() + Duration::seconds(s)
    }

    fn mon() -> SourceMonitor {
        SourceMonitor::new(MonitorConfig::default())
    }

    fn stat<'a>(v: &'a [SourceStat], s: &str) -> &'a SourceStat {
        v.iter().find(|x| x.source == s).expect(s)
    }

    /// Polymarket 先动、Kalshi 8 秒后、Predict 40 秒后、Pinnacle 3 分钟后：排名和延迟都对
    #[test]
    fn the_source_that_moves_first_ranks_first() {
        let mut m = mon();
        let now = at(600);
        for (s, p) in [
            ("polymarket", 0.50),
            ("kalshi", 0.50),
            ("predict", 0.50),
            ("pinnacle", 0.50),
        ] {
            m.observe("m1", s, at(0), p, now);
        }
        m.observe("m1", "polymarket", at(100), 0.53, now);
        m.observe("m1", "kalshi", at(108), 0.525, now);
        m.observe("m1", "predict", at(140), 0.53, now);
        m.observe("m1", "pinnacle", at(280), 0.52, now);
        let v = m.stats(now);
        let order: Vec<&str> = v.iter().map(|s| s.source.as_str()).collect();
        assert_eq!(order, ["polymarket", "kalshi", "predict", "pinnacle"]);
        assert_eq!(stat(&v, "polymarket").led, 1);
        assert_eq!(stat(&v, "kalshi").median_lag_secs, Some(8.0));
        assert_eq!(stat(&v, "predict").median_lag_secs, Some(40.0));
        assert_eq!(stat(&v, "pinnacle").median_lag_secs, Some(180.0));
        let lead = stat(&v, "polymarket").lead_by_secs.unwrap();
        assert!((lead - (8.0 + 40.0 + 180.0) / 3.0).abs() < 1e-9, "{lead}");
        assert_eq!(m.joint_moves(now), 1);
        let line = m.summary(now);
        assert!(line.contains("polymarket（先动 1/1）"), "{line}");
        assert!(
            line.contains("pinnacle（先动 0/1，跟随时晚 3.0 分钟）"),
            "{line}"
        );
    }

    /// 轮询来的数据晚到，但它自己的时间更早（例如赔率接口给的读数时间）：按时间算它先动
    #[test]
    fn a_late_report_with_an_earlier_timestamp_is_the_leader() {
        let mut m = mon();
        let now = at(400);
        m.observe("m1", "polymarket", at(0), 0.40, now);
        m.observe("m1", "pinnacle", at(0), 0.40, now);
        m.observe("m1", "polymarket", at(300), 0.45, now);
        // 赔率接口 5 分钟后才轮询到，但读数时间是第 250 秒
        m.observe("m1", "pinnacle", at(250), 0.45, now);
        let v = m.stats(now);
        assert_eq!(v[0].source, "pinnacle");
        assert_eq!(stat(&v, "polymarket").median_lag_secs, Some(50.0));
    }

    /// 方向不同、相隔太久、只有一个源动的都不算联动；小于门槛的变化只算变价、不算移动
    #[test]
    fn only_same_direction_moves_close_in_time_count() {
        let mut m = mon();
        let now = at(3_000);
        m.observe("m1", "a", at(0), 0.50, now);
        m.observe("m1", "b", at(0), 0.50, now);
        m.observe("m1", "a", at(10), 0.52, now); // a 涨
        m.observe("m1", "b", at(20), 0.48, now); // b 跌：方向不同
        m.observe("m1", "b", at(20 + 11 * 60), 0.50, now); // b 涨，但离 a 的移动超过 10 分钟
        assert_eq!(m.joint_moves(now), 0);
        m.observe("m1", "a", at(900), 0.525, now); // 0.5¢：只算变价
        let v = m.stats(now);
        assert_eq!(stat(&v, "a").changes_last_hour, 2);
        assert_eq!(stat(&v, "a").joint, 0);
        // 不同比赛的移动不会凑成一次联动
        m.observe("m2", "a", at(1_000), 0.30, now);
        m.observe("m3", "b", at(1_000), 0.30, now);
        m.observe("m2", "a", at(1_010), 0.35, now);
        m.observe("m3", "b", at(1_011), 0.35, now);
        assert_eq!(m.joint_moves(now), 0);
    }

    /// 关掉就什么都不记；时间在未来的按现在算；越界的价格不收
    #[test]
    fn disabled_future_and_invalid_inputs() {
        let mut off = SourceMonitor::new(MonitorConfig {
            enabled: false,
            ..MonitorConfig::default()
        });
        off.observe("m1", "a", at(0), 0.5, at(0));
        assert!(off.stats(at(0)).is_empty());
        let mut m = mon();
        m.observe("m1", "a", at(0), 0.5, at(0));
        m.observe("m1", "b", at(0), 0.5, at(0));
        m.observe("m1", "a", at(10), 0.6, at(10));
        m.observe("m1", "b", at(9_999), 0.6, at(12)); // 未来的时间按 12 秒算
        let v = m.stats(at(12));
        assert_eq!(stat(&v, "b").median_lag_secs, Some(2.0));
        m.observe("m1", "c", at(0), f64::NAN, at(12));
        m.observe("m1", "c", at(0), 1.5, at(12));
        assert!(m.stats(at(12)).iter().all(|s| s.source != "c"));
    }

    /// 很久以前的联动不再算；变价次数只算最近一小时
    #[test]
    fn old_moves_age_out() {
        let mut m = mon();
        m.observe("m1", "a", at(0), 0.5, at(0));
        m.observe("m1", "b", at(0), 0.5, at(0));
        m.observe("m1", "a", at(10), 0.6, at(10));
        m.observe("m1", "b", at(20), 0.6, at(20));
        assert_eq!(m.joint_moves(at(30)), 1);
        let later = at(HORIZON_HOURS * 3600 + 60);
        assert_eq!(m.joint_moves(later), 0);
        assert!(m.stats(later).iter().all(|s| s.changes_last_hour == 0));
        assert!(m.summary(later).contains("还没有联动"));
    }
}
