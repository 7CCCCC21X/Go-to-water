//! 按距开赛时间分阶段 + 新闻窗口 + 订单过期时间。
//!
//! 盘前做市最容易亏钱的不是平时，而是开赛前的信息真空期
//! （电竞的 BP/选图、临时替补；NBA 的伤病名单）。所以：
//! - 越接近开赛，挂单越少、价差越宽、对赔率新鲜度要求越高；
//! - 最后一段只做减仓；截止后全撤；
//! - 每张订单签名时写入的过期时间都不晚于截止时间和下一个新闻窗口 ——
//!   机器人宕机，单子也会在截止前自己失效。
//!   开赛时间提前时，已挂单的过期时间可能晚于新的截止时间，引擎会主动撤掉重挂
//!   （见 [`max_allowed_expiry`] 与 oms 对账）。

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum Phase {
    /// 离开赛太远：信息少、赔率稀，暂不挂单。
    NotOpen,
    /// 正常双边报价。
    Normal,
    /// 临近开赛：缩量、加宽、赔率新鲜度要求更高。
    Caution,
    /// 只挂减仓方向。
    ReduceOnly,
    /// 截止：全撤，不带单进滚球。
    Closed,
}

impl Phase {
    pub fn label(self) -> &'static str {
        match self {
            Phase::NotOpen => "未开盘",
            Phase::Normal => "正常",
            Phase::Caution => "谨慎",
            Phase::ReduceOnly => "只减仓",
            Phase::Closed => "已截止",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleConfig {
    /// 开赛前多久开始挂单。
    #[serde(with = "dur")]
    pub open_before: Duration,
    /// 开赛前多久进入谨慎阶段。
    #[serde(with = "dur")]
    pub caution_before: Duration,
    /// 开赛前多久进入只减仓阶段。
    #[serde(with = "dur")]
    pub reduce_only_before: Duration,
    /// 开赛前多久全撤（截止）。
    #[serde(with = "dur")]
    pub cutoff_before: Duration,
    /// 相对开赛时间的新闻窗口（例如足球首发名单），这段时间不挂单。开赛时间变了跟着变。
    #[serde(default)]
    pub blackouts: Vec<RelativeBlackout>,
}

/// 开赛前 `from` 到开赛前 `to` 之间不挂单（`from` > `to`）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RelativeBlackout {
    #[serde(with = "dur")]
    pub from: Duration,
    #[serde(with = "dur")]
    pub to: Duration,
    pub reason: String,
}

impl ScheduleConfig {
    /// 电竞默认：BP/选图通常在开赛前 10~20 分钟，截止要更早。
    pub fn esports_default() -> Self {
        Self {
            open_before: Duration::hours(36),
            caution_before: Duration::hours(2),
            reduce_only_before: Duration::minutes(45),
            cutoff_before: Duration::minutes(20),
            blackouts: vec![],
        }
    }

    /// 传统体育默认（NBA 等）：伤病名单在开赛前 30~60 分钟最终确认。
    pub fn traditional_default() -> Self {
        Self {
            open_before: Duration::hours(24),
            caution_before: Duration::minutes(90),
            reduce_only_before: Duration::minutes(45),
            cutoff_before: Duration::minutes(15),
            blackouts: vec![],
        }
    }

    /// 足球默认：首发名单通常在开赛前 60–75 分钟公布，开赛前 80 到 55 分钟不挂单（名单一出赔率
    /// 可能跳好几美分，知道得早的人会来扫单）。名单公布后信息最透明，按谨慎阶段（价差放宽、
    /// 数量减半）继续挂，开赛前 15 分钟只减仓、5 分钟全撤。
    pub fn soccer_default() -> Self {
        Self {
            open_before: Duration::hours(24),
            caution_before: Duration::minutes(90),
            reduce_only_before: Duration::minutes(15),
            cutoff_before: Duration::minutes(5),
            blackouts: vec![RelativeBlackout {
                from: Duration::minutes(80),
                to: Duration::minutes(55),
                reason: "首发名单公布".into(),
            }],
        }
    }

    /// 这场比赛所有的新闻窗口：配置里写死时间的，加上时间表里相对开赛时间的（按现在的开赛时间算）。
    pub fn blackouts_for(&self, start: DateTime<Utc>, fixed: &[Blackout]) -> Vec<Blackout> {
        fixed
            .iter()
            .cloned()
            .chain(self.blackouts.iter().map(|r| Blackout {
                start: start - r.from,
                end: start - r.to,
                reason: r.reason.clone(),
            }))
            .collect()
    }

    pub fn validate(&self) -> Result<(), String> {
        let ok = self.open_before > self.caution_before
            && self.caution_before > self.reduce_only_before
            && self.reduce_only_before > self.cutoff_before
            && self.cutoff_before >= Duration::zero();
        if !ok {
            return Err(
                "需要 open_before > caution_before > reduce_only_before > cutoff_before ≥ 0".into(),
            );
        }
        for b in &self.blackouts {
            if !(b.from > b.to && b.to >= Duration::zero()) {
                return Err(format!(
                    "blackouts「{}」：需要 from > to ≥ 0（开赛前 from 到开赛前 to 之间不挂单）",
                    b.reason
                ));
            }
        }
        Ok(())
    }

    pub fn phase(&self, start: DateTime<Utc>, now: DateTime<Utc>) -> Phase {
        let t = start - now;
        if t <= self.cutoff_before {
            Phase::Closed
        } else if t <= self.reduce_only_before {
            Phase::ReduceOnly
        } else if t <= self.caution_before {
            Phase::Caution
        } else if t <= self.open_before {
            Phase::Normal
        } else {
            Phase::NotOpen
        }
    }

    /// 截止时刻。
    pub fn cutoff_at(&self, start: DateTime<Utc>) -> DateTime<Utc> {
        start - self.cutoff_before
    }
}

/// 新闻/阵容窗口：这段时间内不挂单（例如已知的伤病名单发布时间、BP 时间）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Blackout {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub reason: String,
}

pub fn active_blackout(blackouts: &[Blackout], now: DateTime<Utc>) -> Option<&Blackout> {
    blackouts.iter().find(|b| b.start <= now && now < b.end)
}

/// 已挂单允许的最晚过期时间 = min(截止时刻, 下一个新闻窗口开始)。
/// 已挂单的签名过期时间晚于它（例如开赛时间提前了），就必须撤掉重挂。
pub fn max_allowed_expiry(
    schedule: &ScheduleConfig,
    start: DateTime<Utc>,
    blackouts: &[Blackout],
    now: DateTime<Utc>,
) -> DateTime<Utc> {
    blackouts
        .iter()
        .filter(|b| b.end > now)
        .map(|b| b.start)
        .fold(schedule.cutoff_at(start), DateTime::min)
}

/// 新订单的过期时间 = min(现在 + ttl, [`max_allowed_expiry`])。
/// 剩余寿命不足 `min_ttl` 时不下单：Predict 要求过期时间至少在 2 分钟之后，
/// 否则返回 `create_order_expiry_too_soon`（截止前最后两分钟反复下单被拒会打满限流）。
pub fn order_expiry(
    schedule: &ScheduleConfig,
    start: DateTime<Utc>,
    blackouts: &[Blackout],
    now: DateTime<Utc>,
    ttl: Duration,
    min_ttl: Duration,
) -> Option<DateTime<Utc>> {
    let exp = (now + ttl).min(max_allowed_expiry(schedule, start, blackouts, now));
    (exp - now >= min_ttl).then_some(exp)
}

/// 解析 "36h"、"1h30m"、"90s"、"2d" 这类时长；纯数字按秒。不接受负数。
/// 时长上限（100 年）：再大就是写错了，而且会让时间运算溢出。
const MAX_DURATION_SECS: i64 = 100 * 365 * 86_400;

/// 秒数 → Duration，超出范围报错（chrono 对超大值会直接 panic）。
pub fn checked_seconds(secs: i64) -> Result<Duration, String> {
    if secs < 0 {
        return Err(format!("时长不能为负: {secs}"));
    }
    if secs > MAX_DURATION_SECS {
        return Err(format!("时长太长: {secs} 秒"));
    }
    Ok(Duration::seconds(secs))
}

pub fn parse_duration(s: &str) -> Result<Duration, String> {
    let s = s.trim();
    if s.is_empty() {
        return Err("空时长".into());
    }
    if let Ok(secs) = s.parse::<i64>() {
        return checked_seconds(secs);
    }
    let mut total: i64 = 0;
    let mut num = String::new();
    // 数字和单位之间可以有空格（"1h 30m"），数字内部不行（"1 30m" 不能读成 130m）
    let mut gap_after_digit = false;
    for ch in s.chars() {
        if ch.is_ascii_digit() {
            if gap_after_digit {
                return Err(format!("时长格式错误（数字中间有空格）: {s}"));
            }
            num.push(ch);
            continue;
        }
        if ch.is_whitespace() {
            gap_after_digit = !num.is_empty();
            continue;
        }
        gap_after_digit = false;
        let n: i64 = num.parse().map_err(|_| format!("时长格式错误: {s}"))?;
        num.clear();
        let unit: i64 = match ch {
            'd' => 86_400,
            'h' => 3_600,
            'm' => 60,
            's' => 1,
            _ => return Err(format!("未知时长单位 '{ch}'（支持 d/h/m/s）: {s}")),
        };
        total = n
            .checked_mul(unit)
            .and_then(|x| total.checked_add(x))
            .ok_or_else(|| format!("时长太长: {s}"))?;
    }
    if !num.is_empty() {
        return Err(format!("时长缺少单位: {s}"));
    }
    checked_seconds(total).map_err(|e| format!("{e}（{s}）"))
}

pub fn format_duration(d: Duration) -> String {
    let mut secs = d.num_seconds();
    if secs == 0 {
        return "0s".into();
    }
    let mut out = String::new();
    if secs < 0 {
        out.push('-');
        secs = -secs;
    }
    for (unit, size) in [('d', 86_400), ('h', 3_600), ('m', 60), ('s', 1)] {
        if secs >= size {
            out.push_str(&format!("{}{unit}", secs / size));
            secs %= size;
        }
    }
    out
}

/// serde：时长用 "1h30m" 这样的字符串（或非负整数秒）。
pub mod dur {
    use super::{format_duration, parse_duration};
    use chrono::Duration;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(d: &Duration, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&format_duration(*d))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Secs(i64),
            Text(String),
        }
        match Raw::deserialize(d)? {
            Raw::Secs(s) => super::checked_seconds(s).map_err(serde::de::Error::custom),
            Raw::Text(t) => parse_duration(&t).map_err(serde::de::Error::custom),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn start() -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000, 0).unwrap()
    }

    #[test]
    fn phases_by_time_to_start() {
        let cfg = ScheduleConfig::esports_default();
        let at = |mins: i64| cfg.phase(start(), start() - Duration::minutes(mins));
        assert_eq!(at(60 * 40), Phase::NotOpen);
        assert_eq!(at(60 * 10), Phase::Normal);
        assert_eq!(at(90), Phase::Caution);
        assert_eq!(at(30), Phase::ReduceOnly);
        assert_eq!(at(20), Phase::Closed);
        assert_eq!(at(-5), Phase::Closed);
        cfg.validate().unwrap();
        ScheduleConfig::traditional_default().validate().unwrap();
    }

    #[test]
    fn expiry_never_passes_cutoff_and_respects_min_ttl() {
        let cfg = ScheduleConfig::esports_default();
        let min_ttl = Duration::seconds(135);
        let now = start() - Duration::minutes(25);
        let exp = order_expiry(&cfg, start(), &[], now, Duration::minutes(10), min_ttl).unwrap();
        assert_eq!(exp, start() - Duration::minutes(20));
        // 离截止只剩 90 秒：Predict 要求至少 2 分钟，不再下单
        let late = start() - Duration::minutes(20) - Duration::seconds(90);
        assert!(order_expiry(&cfg, start(), &[], late, Duration::minutes(10), min_ttl).is_none());
    }

    #[test]
    fn expiry_stops_before_next_blackout() {
        let cfg = ScheduleConfig::esports_default();
        let now = start() - Duration::hours(3);
        let b = vec![Blackout {
            start: now + Duration::minutes(5),
            end: now + Duration::minutes(15),
            reason: "BP".into(),
        }];
        let exp = order_expiry(
            &cfg,
            start(),
            &b,
            now,
            Duration::minutes(10),
            Duration::seconds(135),
        )
        .unwrap();
        assert_eq!(exp, now + Duration::minutes(5));
        assert_eq!(
            max_allowed_expiry(&cfg, start(), &b, now),
            now + Duration::minutes(5)
        );
        // 窗口过去之后不再受它限制
        let after = now + Duration::minutes(16);
        assert_eq!(
            max_allowed_expiry(&cfg, start(), &b, after),
            cfg.cutoff_at(start())
        );
    }

    /// 足球默认时间表：首发名单窗口（开赛前 80 到 55 分钟）不挂单，跟着开赛时间走；
    /// 窗口开始前挂出的单要在窗口开始前过期
    #[test]
    fn soccer_lineup_window_follows_the_start_time() {
        let s = ScheduleConfig::soccer_default();
        assert!(s.validate().is_ok());
        let start: DateTime<Utc> = "2026-12-20T20:00:00Z".parse().unwrap();
        let b = s.blackouts_for(start, &[]);
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].start, start - Duration::minutes(80));
        assert_eq!(b[0].end, start - Duration::minutes(55));
        assert!(active_blackout(&b, start - Duration::minutes(70)).is_some());
        assert!(active_blackout(&b, start - Duration::minutes(50)).is_none());
        // 开赛推迟半小时：窗口一起推迟
        let later = s.blackouts_for(start + Duration::minutes(30), &[]);
        assert!(active_blackout(&later, start - Duration::minutes(70)).is_none());
        // 窗口开始前挂的单：最晚在窗口开始时过期
        let now = start - Duration::minutes(90);
        assert_eq!(
            max_allowed_expiry(&s, start, &b, now),
            start - Duration::minutes(80)
        );
        // 写反了（from 比 to 小）：报错
        let mut bad = s.clone();
        bad.blackouts[0].from = Duration::minutes(50);
        assert!(bad.validate().is_err());
    }

    #[test]
    fn blackout_window() {
        let t0 = start();
        let b = vec![Blackout {
            start: t0,
            end: t0 + Duration::minutes(10),
            reason: "伤病名单".into(),
        }];
        assert!(active_blackout(&b, t0 - Duration::seconds(1)).is_none());
        assert!(active_blackout(&b, t0 + Duration::minutes(5)).is_some());
        assert!(active_blackout(&b, t0 + Duration::minutes(10)).is_none());
    }

    #[test]
    fn duration_parsing() {
        assert_eq!(parse_duration("36h").unwrap(), Duration::hours(36));
        assert_eq!(parse_duration("1h30m").unwrap(), Duration::minutes(90));
        assert_eq!(parse_duration("90").unwrap(), Duration::seconds(90));
        assert_eq!(parse_duration("2d 6h").unwrap(), Duration::hours(54));
        assert!(parse_duration("10x").is_err());
        assert!(parse_duration("10h5").is_err());
        assert!(parse_duration("-10").is_err());
        assert_eq!(format_duration(Duration::minutes(90)), "1h30m");
        let cfg: ScheduleConfig = toml::from_str(
            "open_before = \"36h\"\ncaution_before = \"2h\"\nreduce_only_before = 2700\ncutoff_before = \"20m\"",
        )
        .unwrap();
        assert_eq!(cfg, ScheduleConfig::esports_default());
        assert!(
            toml::from_str::<ScheduleConfig>(
                "open_before = -5\ncaution_before = 1\nreduce_only_before = 1\ncutoff_before = 1"
            )
            .is_err()
        );
        assert!(
            toml::from_str::<ScheduleConfig>(
                "open_before = \"36h\"\ncaution_before = \"2h\"\nreduce_only_before = 2700\ncutoff_before = \"20m\"\ntypo = 1"
            )
            .is_err(),
            "未知字段必须报错"
        );
    }

    #[test]
    fn duration_parsing_is_strict_and_never_panics() {
        assert_eq!(parse_duration("1h 30m").unwrap(), Duration::minutes(90));
        assert_eq!(parse_duration(" 45 s ").unwrap(), Duration::seconds(45));
        assert!(parse_duration("1 30m").is_err(), "不能读成 130m");
        assert!(parse_duration("99999999999999d").is_err());
        assert!(parse_duration("9223372036854775807").is_err());
        assert!(parse_duration("-5").is_err());
        assert!(checked_seconds(i64::MAX).is_err());
    }
}
