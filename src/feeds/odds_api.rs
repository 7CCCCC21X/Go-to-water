//! The Odds API v4（传统体育，例如 NBA 整场胜负 h2h，含加时）。
//!
//! 请求：`GET /v4/sports/{sport}/odds?apiKey=…&regions=eu&markets=h2h&oddsFormat=decimal&dateFormat=iso`
//! 响应（v4 公开格式；本环境无法访问官方文档逐字核对，接入前请用你的 key 实际请求一次确认）：
//! ```json
//! [{ "id": "...", "sport_key": "basketball_nba", "commence_time": "2026-12-06T00:30:00Z",
//!    "home_team": "...", "away_team": "...",
//!    "bookmakers": [{ "key": "pinnacle", "title": "Pinnacle", "last_update": "...",
//!       "markets": [{ "key": "h2h", "last_update": "...",
//!          "outcomes": [{ "name": "...", "price": 1.91 }] }] }] }]
//! ```
//! 额度：响应头 `x-requests-remaining` / `x-requests-used` / `x-requests-last`。
//!
//! 额度预算：免费档每月 500 次，平均每天十几次。按“每分钟拉一次”不到 9 小时就会用光，
//! 之后整个月都没有锚。这里按剩余额度 / 本月剩余时间自动拉长间隔，离开赛越近拉得越勤。

use super::normalize_name;
use crate::config::{MarketOddsApi, OddsApiConfig};
use crate::engine::Event;
use crate::pricing::consensus::BookQuote;
use crate::types::MarketId;
use anyhow::{Context, Result, bail};
use chrono::{DateTime, Datelike, Duration, TimeZone, Utc};
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tracing::{debug, error, info, warn};

#[derive(Debug, Clone, Deserialize)]
pub struct OddsEvent {
    pub id: String,
    #[serde(default)]
    pub sport_key: String,
    pub commence_time: DateTime<Utc>,
    #[serde(default)]
    pub home_team: Option<String>,
    #[serde(default)]
    pub away_team: Option<String>,
    #[serde(default)]
    pub bookmakers: Vec<Bookmaker>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Bookmaker {
    pub key: String,
    #[serde(default)]
    pub last_update: Option<DateTime<Utc>>,
    #[serde(default)]
    pub markets: Vec<OddsMarket>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct OddsMarket {
    pub key: String,
    #[serde(default)]
    pub last_update: Option<DateTime<Utc>>,
    #[serde(default)]
    pub outcomes: Vec<Outcome>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Outcome {
    pub name: String,
    pub price: f64,
}

/// 找到对应的比赛：优先 event_id；否则两队名字都匹配且开赛时间相差 ≤ 12 小时。
pub fn find_event<'a>(
    events: &'a [OddsEvent],
    m: &MarketOddsApi,
    start: DateTime<Utc>,
) -> Option<&'a OddsEvent> {
    if let Some(id) = &m.event_id {
        return events.iter().find(|e| &e.id == id);
    }
    let want: Vec<String> = m.names.iter().take(2).map(|n| normalize_name(n)).collect();
    events.iter().find(|e| {
        let teams: Vec<String> = [&e.home_team, &e.away_team]
            .iter()
            .filter_map(|t| t.as_deref().map(normalize_name))
            .collect();
        want.iter().all(|w| teams.contains(w)) && (e.commence_time - start).num_hours().abs() <= 12
    })
}

/// 把一场比赛转成按 [A, B, (平)] 排好的各家报价。缺任何一个结果的公司直接跳过。
/// `as_of` = 抓取时间 − 数据源刷新延迟；公司自己的 last_update 超过 6 小时的视为已停更。
pub fn quotes_for(event: &OddsEvent, names: &[String], as_of: DateTime<Utc>) -> Vec<BookQuote> {
    let want: Vec<String> = names.iter().map(|n| normalize_name(n)).collect();
    let mut out = Vec::new();
    for bm in &event.bookmakers {
        let Some(mkt) = bm.markets.iter().find(|mk| mk.key == "h2h") else {
            continue;
        };
        let updated = mkt.last_update.or(bm.last_update);
        if updated.is_some_and(|u| as_of - u > Duration::hours(6)) {
            continue;
        }
        let odds: Option<Vec<f64>> = want
            .iter()
            .map(|w| {
                mkt.outcomes
                    .iter()
                    .find(|o| normalize_name(&o.name) == *w)
                    .map(|o| o.price)
            })
            .collect();
        // 多出来的结果（例如有平局但我们只配了两个名字）说明盘口类型不一致，跳过
        if let Some(odds) = odds.filter(|_| mkt.outcomes.len() == want.len()) {
            out.push(BookQuote {
                bookmaker: bm.key.to_lowercase(),
                odds,
                as_of,
            });
        }
    }
    out
}

/// 额度预算。
#[derive(Debug, Clone, Default)]
pub struct Budget {
    pub remaining: Option<f64>,
    pub last_cost: Option<f64>,
}

impl Budget {
    pub fn update_from_headers(&mut self, headers: &reqwest::header::HeaderMap) {
        let get = |k: &str| {
            headers
                .get(k)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<f64>().ok())
        };
        if let Some(r) = get("x-requests-remaining") {
            self.remaining = Some(r);
        }
        if let Some(c) = get("x-requests-last")
            && c > 0.0
        {
            self.last_cost = Some(c);
        }
    }

    /// 在预算约束下的最小间隔；额度耗尽返回 None。`streams` = 同时轮询的 sport 数。
    pub fn min_interval(
        &self,
        cfg: &OddsApiConfig,
        now: DateTime<Utc>,
        streams: usize,
    ) -> Option<Duration> {
        let Some(remaining) = self.remaining else {
            return Some(cfg.min_interval);
        };
        let usable = remaining - cfg.reserve_credits as f64;
        if usable <= 0.0 {
            return None;
        }
        let cost = self.last_cost.unwrap_or(1.0);
        let calls = (usable / cost / streams.max(1) as f64).max(1.0);
        let secs_left = (month_end(now) - now).num_seconds().max(60) as f64;
        let by_budget = Duration::seconds((secs_left / calls).ceil() as i64);
        Some(by_budget.max(cfg.min_interval))
    }
}

/// 下个月 1 号 00:00 UTC（额度按自然月重置；若你的套餐按订阅日重置，这里会略保守）。
pub fn month_end(now: DateTime<Utc>) -> DateTime<Utc> {
    let (y, m) = if now.month() == 12 {
        (now.year() + 1, 1)
    } else {
        (now.year(), now.month() + 1)
    };
    Utc.with_ymd_and_hms(y, m, 1, 0, 0, 0)
        .single()
        .expect("合法日期")
}

/// 按距开赛时间选轮询间隔；不在任何档位内（太早）返回 None。
pub fn tier_interval(
    cfg: &OddsApiConfig,
    start: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Option<Duration> {
    let tts = start - now;
    if tts <= Duration::zero() {
        return None;
    }
    cfg.tiers
        .iter()
        .filter(|t| tts <= t.within)
        .map(|t| t.every)
        .min()
}

pub struct OddsApiMarket {
    pub id: MarketId,
    pub cfg: MarketOddsApi,
    pub start: DateTime<Utc>,
}

pub fn build_url(cfg: &OddsApiConfig, sport: &str, key: &str, event_ids: &[String]) -> String {
    let mut url = format!(
        "{}/v4/sports/{}/odds?apiKey={}&markets=h2h&oddsFormat=decimal&dateFormat=iso",
        cfg.base_url.trim_end_matches('/'),
        sport,
        key
    );
    if cfg.bookmakers.is_empty() {
        url.push_str(&format!("&regions={}", cfg.regions));
    } else {
        url.push_str(&format!("&bookmakers={}", cfg.bookmakers.join(",")));
    }
    if !event_ids.is_empty() {
        url.push_str(&format!("&eventIds={}", event_ids.join(",")));
    }
    url
}

async fn fetch(http: &reqwest::Client, url: &str, budget: &mut Budget) -> Result<Vec<OddsEvent>> {
    let resp = http.get(url).send().await.context("请求 The Odds API")?;
    budget.update_from_headers(resp.headers());
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        bail!(
            "HTTP {status}: {}",
            text.chars().take(300).collect::<String>()
        );
    }
    serde_json::from_str(&text).context("解析 The Odds API 响应")
}

/// 轮询任务。`refresh_rx` 收到市场 id 时（例如 Poly 大幅漂移），在额度允许下提前刷新该 sport。
pub async fn run(
    cfg: OddsApiConfig,
    markets: Vec<OddsApiMarket>,
    ev_tx: UnboundedSender<Event>,
    mut refresh_rx: UnboundedReceiver<MarketId>,
) {
    let Ok(key) = std::env::var(&cfg.api_key_env) else {
        error!("环境变量 {} 未设置，The Odds API 不启用", cfg.api_key_env);
        return;
    };
    let http = match reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(15))
        .build()
    {
        Ok(h) => h,
        Err(e) => {
            error!("HTTP 客户端初始化失败: {e}");
            return;
        }
    };
    let mut by_sport: BTreeMap<String, Vec<OddsApiMarket>> = BTreeMap::new();
    for m in markets {
        by_sport.entry(m.cfg.sport_key.clone()).or_default().push(m);
    }
    let sport_of: HashMap<MarketId, String> = by_sport
        .iter()
        .flat_map(|(s, ms)| ms.iter().map(move |m| (m.id.clone(), s.clone())))
        .collect();
    let mut last_fetch: HashMap<String, DateTime<Utc>> = HashMap::new();
    let mut forced: HashMap<String, bool> = HashMap::new();
    let mut budget = Budget::default();
    let mut exhausted_logged = false;

    loop {
        let now = Utc::now();
        let streams = by_sport.len();
        let Some(budget_min) = budget.min_interval(&cfg, now, streams) else {
            if !exhausted_logged {
                error!("The Odds API 额度已用到保留线，停止轮询（锚会过期，引擎将自动撤单）");
                exhausted_logged = true;
            }
            tokio::time::sleep(std::time::Duration::from_secs(300)).await;
            continue;
        };
        let mut next_wake = now + Duration::seconds(60);
        for (sport, ms) in &by_sport {
            let desired = ms
                .iter()
                .filter_map(|m| tier_interval(&cfg, m.start, now))
                .min();
            let Some(desired) = desired else { continue };
            let force = forced.get(sport).copied().unwrap_or(false);
            let interval = if force {
                budget_min
            } else {
                desired.max(budget_min)
            };
            let due = last_fetch.get(sport).map_or(now, |t| *t + interval);
            if due > now {
                next_wake = next_wake.min(due);
                continue;
            }
            forced.remove(sport);
            let ids: Vec<String> = ms.iter().filter_map(|m| m.cfg.event_id.clone()).collect();
            let ids = if ids.len() == ms.len() { ids } else { vec![] };
            let url = build_url(&cfg, sport, &key, &ids);
            last_fetch.insert(sport.clone(), now);
            match fetch(&http, &url, &mut budget).await {
                Ok(events) => {
                    let as_of = now - cfg.source_lag;
                    for m in ms {
                        let Some(ev) = find_event(&events, &m.cfg, m.start) else {
                            warn!(market = %m.id, sport = %sport, "The Odds API 里找不到这场比赛（名字/时间/event_id 不匹配，或已开赛下架）");
                            continue;
                        };
                        let _ = ev_tx.send(Event::StartTime {
                            market: m.id.clone(),
                            source: "odds_api".into(),
                            start: ev.commence_time,
                        });
                        let quotes = quotes_for(ev, &m.cfg.names, as_of);
                        debug!(market = %m.id, n = quotes.len(), "The Odds API 报价");
                        let _ = ev_tx.send(Event::Odds {
                            market: m.id.clone(),
                            quotes,
                        });
                    }
                    info!(sport = %sport, remaining = ?budget.remaining, cost = ?budget.last_cost,
                        "The Odds API 已刷新，下次间隔约 {} 秒", desired.max(budget_min).num_seconds());
                }
                Err(e) => {
                    warn!(sport = %sport, "The Odds API 请求失败: {e:#}");
                    if e.to_string().contains("401") {
                        error!("API key 无效，停止 The Odds API 轮询");
                        return;
                    }
                }
            }
        }
        let sleep = (next_wake - Utc::now())
            .to_std()
            .unwrap_or_default()
            .max(std::time::Duration::from_millis(200));
        tokio::select! {
            _ = tokio::time::sleep(sleep) => {}
            Some(id) = refresh_rx.recv() => {
                if let Some(s) = sport_of.get(&id) {
                    forced.insert(s.clone(), true);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PollTier;

    const SAMPLE: &str = r#"[
      {"id":"e1","sport_key":"basketball_nba","sport_title":"NBA","commence_time":"2026-12-06T00:30:00Z",
       "home_team":"Los Angeles Lakers","away_team":"Boston Celtics",
       "bookmakers":[
         {"key":"pinnacle","title":"Pinnacle","last_update":"2026-12-05T20:00:00Z",
          "markets":[{"key":"h2h","last_update":"2026-12-05T20:00:00Z",
            "outcomes":[{"name":"Boston Celtics","price":1.80},{"name":"Los Angeles Lakers","price":2.10}]}]},
         {"key":"stalebook","title":"Stale","last_update":"2026-12-05T08:00:00Z",
          "markets":[{"key":"h2h","last_update":"2026-12-05T08:00:00Z",
            "outcomes":[{"name":"Boston Celtics","price":1.70},{"name":"Los Angeles Lakers","price":2.20}]}]},
         {"key":"spreadonly","title":"X","last_update":"2026-12-05T20:00:00Z",
          "markets":[{"key":"spreads","outcomes":[{"name":"Boston Celtics","price":1.9}]}]}
       ]}
    ]"#;

    fn mcfg(event_id: Option<&str>) -> MarketOddsApi {
        MarketOddsApi {
            sport_key: "basketball_nba".into(),
            event_id: event_id.map(String::from),
            names: vec!["Los Angeles Lakers".into(), "Boston Celtics".into()],
        }
    }

    #[test]
    fn parse_match_and_orient() {
        let events: Vec<OddsEvent> = serde_json::from_str(SAMPLE).unwrap();
        let start: DateTime<Utc> = "2026-12-06T00:30:00Z".parse().unwrap();
        let ev = find_event(&events, &mcfg(None), start).unwrap();
        assert_eq!(ev.id, "e1");
        assert!(find_event(&events, &mcfg(Some("nope")), start).is_none());
        assert!(find_event(&events, &mcfg(None), start + Duration::days(2)).is_none());
        let as_of: DateTime<Utc> = "2026-12-05T20:01:00Z".parse().unwrap();
        let q = quotes_for(ev, &mcfg(None).names, as_of);
        // 停更 12 小时的公司被丢弃；只有 spreads 盘口的公司被跳过
        assert_eq!(q.len(), 1);
        assert_eq!(q[0].bookmaker, "pinnacle");
        // 顺序按我们的 [A=Lakers, B=Celtics]，而不是数据源里的顺序
        assert_eq!(q[0].odds, vec![2.10, 1.80]);
    }

    #[test]
    fn budget_stretches_interval() {
        let cfg = OddsApiConfig::default();
        let now: DateTime<Utc> = "2026-12-05T00:00:00Z".parse().unwrap();
        let mut b = Budget::default();
        assert_eq!(b.min_interval(&cfg, now, 1), Some(cfg.min_interval));
        // 剩 120 次、保留 20 次 → 100 次撑 27 天 ≈ 每 6.5 小时一次
        b.remaining = Some(120.0);
        b.last_cost = Some(1.0);
        let iv = b.min_interval(&cfg, now, 1).unwrap();
        assert!(iv > Duration::hours(6) && iv < Duration::hours(7), "{iv}");
        // 两个 sport 共用额度 → 间隔翻倍
        let iv2 = b.min_interval(&cfg, now, 2).unwrap();
        assert!(iv2 > iv + Duration::hours(6));
        b.remaining = Some(15.0);
        assert_eq!(b.min_interval(&cfg, now, 1), None);
        assert_eq!(
            month_end(now),
            "2027-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap()
        );
    }

    #[test]
    fn tiers() {
        let cfg = OddsApiConfig {
            tiers: vec![
                PollTier {
                    within: Duration::hours(1),
                    every: Duration::minutes(2),
                },
                PollTier {
                    within: Duration::hours(48),
                    every: Duration::minutes(30),
                },
            ],
            ..Default::default()
        };
        let now: DateTime<Utc> = "2026-12-05T00:00:00Z".parse().unwrap();
        assert_eq!(
            tier_interval(&cfg, now + Duration::minutes(30), now),
            Some(Duration::minutes(2))
        );
        assert_eq!(
            tier_interval(&cfg, now + Duration::hours(5), now),
            Some(Duration::minutes(30))
        );
        assert_eq!(tier_interval(&cfg, now + Duration::hours(50), now), None);
        assert_eq!(tier_interval(&cfg, now - Duration::minutes(1), now), None);
        let url = build_url(&cfg, "basketball_nba", "KEY", &[]);
        assert!(
            url.contains("regions=eu")
                && url.contains("markets=h2h")
                && url.contains("oddsFormat=decimal")
        );
    }
}
