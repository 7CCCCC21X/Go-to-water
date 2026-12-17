//! The Odds API v4（传统体育，例如 NBA 整场胜负 h2h，含加时）。
//!
//! 已对照官方文档（the-odds-api.com，2026-12-05）核对：
//! - API key 用 `x-api-key` 请求头发送（不放进 URL，日志和错误信息里不会出现 key）；支持 gzip
//! - 盘口级 `last_update` = 最后一次看到该公司这个盘口报价的时间；盘口暂停/关闭后不再前进，
//!   约 15 分钟后从响应里消失。公司级 `last_update` 已废弃。所以 `as_of` 直接用盘口级 `last_update`
//! - `GET /v4/sports` 不消耗额度，同样返回 `x-requests-remaining` 等响应头 → 额度用完后用它探测恢复
//! - 额度每月 1 日重置
//! - 错误码：`MISSING_KEY`、`INVALID_KEY`、`DEACTIVATED_KEY`、`EXCEEDED_FREQ_LIMIT`（429）、`OUT_OF_USAGE_CREDITS`
//!
//! 响应：
//! ```json
//! [{ "id": "...", "sport_key": "basketball_nba", "commence_time": "2026-12-06T00:30:00Z",
//!    "home_team": "...", "away_team": "...",
//!    "bookmakers": [{ "key": "pinnacle", "title": "Pinnacle",
//!       "markets": [{ "key": "h2h", "last_update": "...",
//!          "outcomes": [{ "name": "...", "price": 1.91 }] }] }] }]
//! ```
//!
//! 额度预算：免费档每月 500 次，平均每天十几次。按“每分钟拉一次”不到 9 小时就会用光，
//! 之后整个月都没有锚。这里按剩余额度 / 本月剩余时间自动拉长间隔，离开赛越近拉得越勤。

use super::{RefreshSignal, normalize_name};
use crate::config::{MarketOddsApi, OddsApiConfig};
use crate::engine::Event;
use crate::pricing::consensus::BookQuote;
use crate::types::MarketId;
use chrono::{DateTime, Datelike, Duration, TimeZone, Utc};
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap, HashSet};
use tokio::sync::mpsc::UnboundedSender;
use tracing::{debug, error, info, warn};

pub const SOURCE: &str = "odds_api";

#[derive(Debug, Clone, PartialEq, Deserialize)]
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

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Bookmaker {
    pub key: String,
    #[serde(default)]
    pub markets: Vec<OddsMarket>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct OddsMarket {
    pub key: String,
    #[serde(default)]
    pub last_update: Option<DateTime<Utc>>,
    #[serde(default)]
    pub outcomes: Vec<Outcome>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Outcome {
    pub name: String,
    pub price: f64,
}

#[derive(Debug, PartialEq)]
pub enum MatchResult<'a> {
    Found(&'a OddsEvent),
    NotFound,
    /// 同名两队在时间窗口内有多场（例如同日双赛）：不能猜。
    Ambiguous(usize),
}

/// 找到对应的比赛：优先 event_id；否则两队名字都匹配且开赛时间相差 ≤ window，且必须唯一。
pub fn find_event<'a>(
    events: &'a [OddsEvent],
    m: &MarketOddsApi,
    start: DateTime<Utc>,
    window: Duration,
) -> MatchResult<'a> {
    if let Some(id) = &m.event_id {
        return events
            .iter()
            .find(|e| &e.id == id)
            .map_or(MatchResult::NotFound, MatchResult::Found);
    }
    let want: Vec<String> = m.names.iter().take(2).map(|n| normalize_name(n)).collect();
    let hits: Vec<&OddsEvent> = events
        .iter()
        .filter(|e| {
            let teams: Vec<String> = [&e.home_team, &e.away_team]
                .iter()
                .filter_map(|t| t.as_deref().map(normalize_name))
                .collect();
            want.iter().all(|w| teams.contains(w)) && (e.commence_time - start).abs() <= window
        })
        .collect();
    match hits.len() {
        0 => MatchResult::NotFound,
        1 => MatchResult::Found(hits[0]),
        n => MatchResult::Ambiguous(n),
    }
}

/// 交易所（Betfair、Matchbook……）的买价和卖价差得比这还多（按隐含概率，最宽的那个结果），
/// 说明盘口太薄，价格不代表市场，这家不用。官方：交易所的 h2h 结果自动附带卖价（`h2h_lay`），不另收额度。
pub const MAX_EXCHANGE_SPREAD: f64 = 0.04;

/// 把一场比赛转成按 [A, B, (平)] 排好的各家报价。
/// - 没有盘口级 `last_update` 的报价视为不可信，丢弃；
/// - `as_of` = 盘口级 `last_update`（不早于 6 小时、不晚于现在）；
/// - 缺任何一个结果、或结果数和我们配置的不一致（盘口类型不同）的公司跳过。
pub fn quotes_for(event: &OddsEvent, names: &[String], now: DateTime<Utc>) -> Vec<BookQuote> {
    let want: Vec<String> = names.iter().map(|n| normalize_name(n)).collect();
    let mut out = Vec::new();
    for bm in &event.bookmakers {
        let Some(mkt) = bm.markets.iter().find(|mk| mk.key == "h2h") else {
            continue;
        };
        let Some(updated) = mkt.last_update else {
            continue;
        };
        if now - updated > Duration::hours(6) {
            continue;
        }
        // 明显在未来的 last_update（数据源时钟或数据异常）：不可信。以前截成“现在”，
        // 会让卡住的报价每一轮都显得刚刚更新、永远不过期
        if updated > now + Duration::seconds(60) {
            continue;
        }
        if mkt.outcomes.len() != want.len() {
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
        let Some(odds) = odds else { continue };
        // 交易所：用同时返回的卖价检查盘口厚不厚。定价仍用买价（和其他公司一样去水）：
        // 两边的中间价加起来可能略低于 1，会被当成“负抽水”丢掉
        if let Some(lay) = bm.markets.iter().find(|mk| mk.key == "h2h_lay") {
            let lays: Option<Vec<f64>> = want
                .iter()
                .map(|w| {
                    lay.outcomes
                        .iter()
                        .find(|o| normalize_name(&o.name) == *w)
                        .map(|o| o.price)
                })
                .collect();
            if let Some(lays) = lays {
                let spread = odds
                    .iter()
                    .zip(&lays)
                    .map(|(b, l)| 1.0 / b - 1.0 / l)
                    .fold(0.0, f64::max);
                let crossed = odds
                    .iter()
                    .zip(&lays)
                    .any(|(b, l)| !(l.is_finite() && *l > 1.0 && *l >= *b));
                if crossed || spread > MAX_EXCHANGE_SPREAD {
                    debug!(bookmaker = %bm.key, spread, crossed, "交易所盘口太薄（买卖价差太大）或卖价不对，这家不用");
                    continue;
                }
            }
        }
        out.push(BookQuote {
            bookmaker: bm.key.to_lowercase(),
            odds,
            as_of: updated.min(now),
            source: SOURCE.into(),
            changed_at: None,
            confirmed_at: None,
        });
    }
    out
}

/// 提前刷新的请求多久没被执行就作废（分钟）。
const FORCED_TTL_MINS: i64 = 10;

/// 等待执行的提前刷新请求（sport → 请求时间）。
#[derive(Debug, Default)]
struct Forced(HashMap<String, DateTime<Utc>>);

impl Forced {
    /// 记下请求，返回有没有新增的 sport——只有新增才值得把轮询任务提前叫醒
    /// （已经在等的，它的时间已经算进下次唤醒了）。
    /// 只记现在在轮询的 sport：已开赛、离开赛还早的拉不了，记了只会一直挂着。
    fn add(
        &mut self,
        sports: impl IntoIterator<Item = String>,
        now: DateTime<Utc>,
        pollable: impl Fn(&str) -> bool,
    ) -> bool {
        let mut new = false;
        for s in sports {
            if !self.0.contains_key(&s) && pollable(&s) {
                self.0.insert(s, now);
                new = true;
            }
        }
        new
    }

    /// 清掉太久没执行的，和已经不轮询的（记下之后比赛开始了）。
    fn prune(&mut self, now: DateTime<Utc>, pollable: impl Fn(&str) -> bool) {
        self.0
            .retain(|s, t| now - *t < Duration::minutes(FORCED_TTL_MINS) && pollable(s));
    }

    fn contains(&self, sport: &str) -> bool {
        self.0.contains_key(sport)
    }

    fn remove(&mut self, sport: &str) {
        self.0.remove(sport);
    }
}

/// 该不该用免费接口刷新一下额度：额度用完（`budget_min` 为 None），或者按剩下的额度算出来的
/// 轮询间隔比探测间隔还长——例如月初探测得太早，服务端还没重置，读到的是上个月剩下的一点，
/// 以前就会按“剩 21 次撑一个月”轮询，整个月几乎拿不到赔率。距上次探测不到 `probe_every` 不探。
fn should_probe(
    budget_min: Option<Duration>,
    last_probe: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
    probe_every: Duration,
) -> bool {
    budget_min.is_none_or(|m| m > probe_every) && last_probe.is_none_or(|t| now - t >= probe_every)
}

/// 这个 sport 现在轮不轮询：至少有一场比赛落在某个轮询档位里。
fn pollable(
    by_sport: &BTreeMap<String, Vec<OddsApiMarket>>,
    cfg: &OddsApiConfig,
    sport: &str,
    now: DateTime<Utc>,
) -> bool {
    by_sport.get(sport).is_some_and(|ms| {
        ms.iter()
            .any(|m| tier_interval(cfg, m.start, now).is_some())
    })
}

/// 等到 `deadline`，或者等到来了一个新的提前刷新请求。返回 true 表示被新请求叫醒。
///
/// 以前只要还有一个请求在等（包括一个永远轮不到的：比赛已经开始的 sport 会挂满 10 分钟），
/// 就完全不听新的请求，另一个 sport 的提前刷新要等到下次唤醒（最多 60 秒）才被看到。
/// 现在一直听，但只有新的 sport 才叫醒；已经在等的 sport 再来请求不叫醒，免得每来一条
/// Poly 行情就空转一圈。
async fn wait_for_work(
    deadline: tokio::time::Instant,
    refresh: &RefreshSignal,
    forced: &mut Forced,
    sport_of: &HashMap<MarketId, String>,
    pollable: impl Fn(&str, DateTime<Utc>) -> bool,
) -> bool {
    loop {
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => return false,
            _ = refresh.notified() => {
                let now = Utc::now();
                let sports: Vec<String> = refresh
                    .take()
                    .iter()
                    .filter_map(|id| sport_of.get(id).cloned())
                    .collect();
                if forced.add(sports, now, |s| pollable(s, now)) {
                    return true;
                }
            }
        }
    }
}

/// 额度预算。
#[derive(Debug, Clone, Default)]
pub struct Budget {
    pub remaining: Option<f64>,
    pub last_cost: Option<f64>,
    /// `remaining` 是哪个月（UTC）读到的：额度每月 1 日重置，上个月的余量不能拿来算这个月
    pub month: Option<(i32, u32)>,
}

fn year_month(t: DateTime<Utc>) -> (i32, u32) {
    (t.year(), t.month())
}

impl Budget {
    pub fn update_from_headers(&mut self, headers: &reqwest::header::HeaderMap) {
        self.update_from_headers_at(headers, Utc::now());
    }

    pub fn update_from_headers_at(
        &mut self,
        headers: &reqwest::header::HeaderMap,
        now: DateTime<Utc>,
    ) {
        let get = |k: &str| {
            headers
                .get(k)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<f64>().ok())
        };
        if let Some(r) = get("x-requests-remaining") {
            self.remaining = Some(r);
            self.month = Some(year_month(now));
        }
        if let Some(c) = get("x-requests-last")
            && c > 0.0
        {
            self.last_cost = Some(c);
        }
    }

    /// 再拉一次就会动用保留额度（按上一次请求的实际消耗算：多区域、多盘口一次要扣好几点）。
    pub fn exhausted(&self, cfg: &OddsApiConfig) -> bool {
        let cost = self.last_cost.unwrap_or(1.0);
        self.remaining
            .is_some_and(|r| r - cost < cfg.reserve_credits as f64)
    }

    /// 余量是上个月（或更早）读到的：额度已经重置，要先用免费接口刷新。
    pub fn from_previous_month(&self, now: DateTime<Utc>) -> bool {
        self.remaining.is_some() && self.month.is_some_and(|m| m != year_month(now))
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
        if self.from_previous_month(now) {
            // 跨月了：旧余量不算数（不能按“剩 21 次要撑 31 天”去算间隔）
            return Some(cfg.min_interval);
        }
        let usable = remaining - cfg.reserve_credits as f64;
        let cost = self.last_cost.unwrap_or(1.0);
        if usable < cost {
            return None;
        }
        let calls = (usable / cost / streams.max(1) as f64).max(1.0);
        let secs_left = (month_end(now) - now).num_seconds().max(60) as f64;
        let by_budget = Duration::seconds((secs_left / calls).ceil() as i64);
        Some(by_budget.max(cfg.min_interval))
    }
}

/// 下个月 1 号 00:00 UTC（官方：额度每月 1 日重置）。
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

#[derive(Debug, Clone, PartialEq)]
pub enum ApiError {
    /// 本月额度用完：等额度恢复（用免费接口探测），任务不退出
    OutOfCredits,
    /// key 缺失/无效/停用：重试没用，停止轮询
    BadKey(String),
    /// 429：稍后重试
    RateLimited,
    Other(String),
}

pub fn classify_error(status: u16, body: &str) -> ApiError {
    if body.contains("OUT_OF_USAGE_CREDITS") {
        ApiError::OutOfCredits
    } else if let Some(code) = ["INVALID_KEY", "MISSING_KEY", "DEACTIVATED_KEY"]
        .iter()
        .find(|c| body.contains(**c))
    {
        ApiError::BadKey((*code).to_string())
    } else if status == 429 || body.contains("EXCEEDED_FREQ_LIMIT") {
        ApiError::RateLimited
    } else {
        ApiError::Other(format!(
            "HTTP {status}: {}",
            body.chars().take(200).collect::<String>()
        ))
    }
}

pub struct OddsApiMarket {
    pub id: MarketId,
    pub cfg: MarketOddsApi,
    pub start: DateTime<Utc>,
}

/// 请求 URL（不含 key：key 走请求头）。
pub fn build_url(cfg: &OddsApiConfig, sport: &str, event_ids: &[String]) -> String {
    let mut url = format!(
        "{}/v4/sports/{}/odds?markets=h2h&oddsFormat=decimal&dateFormat=iso",
        cfg.base_url.trim_end_matches('/'),
        sport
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

async fn get(
    http: &reqwest::Client,
    url: &str,
    key: &str,
    budget: &mut Budget,
) -> Result<String, ApiError> {
    let mut key_header = reqwest::header::HeaderValue::from_str(key)
        .map_err(|_| ApiError::Other("API key 含有非法字符".into()))?;
    // 标记为敏感：调试输出（Debug）里不会打印出来
    key_header.set_sensitive(true);
    let resp = http
        .get(url)
        .header("x-api-key", key_header)
        .send()
        .await
        // without_url：错误信息里不带 URL
        .map_err(|e| ApiError::Other(e.without_url().to_string()))?;
    budget.update_from_headers(resp.headers());
    let status = resp.status();
    let text = crate::net::read_text_limited(resp, crate::net::MAX_BODY)
        .await
        .map_err(ApiError::Other)?;
    if !status.is_success() {
        return Err(classify_error(status.as_u16(), &text));
    }
    Ok(text)
}

async fn fetch_odds(
    http: &reqwest::Client,
    url: &str,
    key: &str,
    budget: &mut Budget,
) -> Result<Vec<OddsEvent>, ApiError> {
    let text = get(http, url, key, budget).await?;
    serde_json::from_str(&text).map_err(|e| ApiError::Other(format!("解析响应失败: {e}")))
}

/// 用不消耗额度的 /v4/sports 刷新额度信息。
async fn probe(
    http: &reqwest::Client,
    cfg: &OddsApiConfig,
    key: &str,
    budget: &mut Budget,
) -> Result<(), ApiError> {
    let url = format!("{}/v4/sports", cfg.base_url.trim_end_matches('/'));
    get(http, &url, key, budget).await.map(|_| ())
}

/// 轮询任务。`refresh` 里出现的市场（例如 Poly 大幅漂移）会在额度允许下提前刷新。
pub async fn run(
    cfg: OddsApiConfig,
    markets: Vec<OddsApiMarket>,
    ev_tx: UnboundedSender<Event>,
    refresh: RefreshSignal,
) {
    let Ok(key) = std::env::var(&cfg.api_key_env) else {
        error!("环境变量 {} 未设置，The Odds API 不启用", cfg.api_key_env);
        return;
    };
    let http = match crate::net::keyed_client()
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
    // 上次请求失败的 sport：到这个时间再试（按最短间隔），不用等满它的轮询间隔
    let mut retry_at: HashMap<String, DateTime<Utc>> = HashMap::new();
    // 提前刷新的请求：过期作废，免得永远挂着
    let mut forced = Forced::default();
    // 被限流后暂停到这个时间（指数退避）
    let mut paused_until: Option<DateTime<Utc>> = None;
    let mut rate_backoff = Duration::seconds(30);
    let mut misses: HashMap<MarketId, u32> = HashMap::new();
    let mut lost: HashSet<MarketId> = HashSet::new();
    let mut budget = Budget::default();
    let mut last_probe: Option<DateTime<Utc>> = None;

    loop {
        let now = Utc::now();
        let requested: Vec<String> = refresh
            .take()
            .iter()
            .filter_map(|id| sport_of.get(id).cloned())
            .collect();
        forced.add(requested, now, |s| pollable(&by_sport, &cfg, s, now));
        forced.prune(now, |s| pollable(&by_sport, &cfg, s, now));
        if let Some(until) = paused_until {
            if now < until {
                tokio::time::sleep((until - now).to_std().unwrap_or_default()).await;
                continue;
            }
            paused_until = None;
        }
        if budget.from_previous_month(now) {
            // 新的一个月：额度已重置，先用免费接口刷新余量，否则旧的低余量会让轮询停半个月
            match probe(&http, &cfg, &key, &mut budget).await {
                Ok(()) => {
                    info!(remaining = ?budget.remaining, "新的一个月，已刷新 The Odds API 额度")
                }
                Err(ApiError::BadKey(code)) => {
                    error!("The Odds API key 无效（{code}），停止轮询");
                    return;
                }
                Err(e) => {
                    warn!("跨月刷新 The Odds API 额度失败：{e:?}，先按额度未知处理");
                    budget.remaining = None;
                    budget.month = None;
                }
            }
        }
        // 只算现在真的需要轮询的 sport：已开赛 / 离开赛还早的不占预算
        let streams = by_sport
            .values()
            .filter(|ms| {
                ms.iter()
                    .any(|m| tier_interval(&cfg, m.start, now).is_some())
            })
            .count()
            .max(1);
        let budget_min = budget.min_interval(&cfg, now, streams);
        if budget_min.is_some() && should_probe(budget_min, last_probe, now, cfg.probe_every) {
            // 额度紧到轮询间隔比探测间隔还长：刷新一下余量（免费），服务端重置了就恢复正常轮询
            last_probe = Some(now);
            match probe(&http, &cfg, &key, &mut budget).await {
                Ok(()) => info!(remaining = ?budget.remaining, "已刷新 The Odds API 额度"),
                Err(ApiError::BadKey(code)) => {
                    error!("The Odds API key 无效（{code}），停止轮询");
                    return;
                }
                Err(e) => warn!("刷新 The Odds API 额度失败：{e:?}"),
            }
            continue;
        }
        let Some(budget_min) = budget_min else {
            // 额度用完：低频用免费接口探测是否恢复（每月 1 日重置），期间引擎会因锚过期自动撤单
            if should_probe(None, last_probe, now, cfg.probe_every) {
                last_probe = Some(now);
                match probe(&http, &cfg, &key, &mut budget).await {
                    Ok(()) if !budget.exhausted(&cfg) => {
                        info!(remaining = ?budget.remaining, "The Odds API 额度已恢复")
                    }
                    Ok(()) => {
                        warn!(remaining = ?budget.remaining, "The Odds API 额度仍不足，暂停轮询")
                    }
                    Err(ApiError::BadKey(code)) => {
                        error!("The Odds API key 无效（{code}），停止轮询");
                        return;
                    }
                    Err(e) => warn!("探测 The Odds API 额度失败：{e:?}"),
                }
            }
            // 额度用完时不理会提前刷新的请求（反正拉不了），只按时探测
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            continue;
        };
        let mut next_wake = now + Duration::seconds(60);
        for (sport, ms) in by_sport.iter_mut() {
            let desired = ms
                .iter()
                .filter_map(|m| tier_interval(&cfg, m.start, now))
                .min();
            let Some(desired) = desired else { continue };
            let force = forced.contains(sport);
            let interval = if force {
                budget_min
            } else {
                desired.max(budget_min)
            };
            let due = match retry_at.get(sport) {
                Some(t) => *t,
                None => last_fetch.get(sport).map_or(now, |t| *t + interval),
            };
            if due > now {
                next_wake = next_wake.min(due);
                continue;
            }
            // 这一轮前面的 sport 可能已经把余量用到保留线（每次请求后按响应头更新）：剩下的
            // 这轮不拉。以前整轮按开头算的预算，一轮拉好几个 sport 会把保留额度用穿
            if budget.min_interval(&cfg, now, streams).is_none() {
                warn!(sport = %sport, remaining = ?budget.remaining, "The Odds API 额度已到保留线，这一轮剩下的 sport 不拉");
                break;
            }
            forced.remove(sport);
            let ids: Vec<String> = ms.iter().filter_map(|m| m.cfg.event_id.clone()).collect();
            let ids = if ids.len() == ms.len() { ids } else { vec![] };
            let url = build_url(&cfg, sport, &ids);
            // 失败后按最短间隔重试。以前请求前就记成“已拉取”，一次超时或 5xx 就要等满这个
            // sport 的轮询间隔（离开赛远时是几十分钟），锚在这期间过期
            let retry = cfg.min_interval.min(desired.max(budget_min));
            let result = fetch_odds(&http, &url, &key, &mut budget).await;
            if result.is_ok() {
                last_fetch.insert(sport.clone(), now);
                retry_at.remove(sport);
                // 这次拉完之后的下一次时间（不更新的话，再短的间隔也要等满 60 秒）
                next_wake = next_wake.min(now + desired.max(budget_min));
            } else {
                retry_at.insert(sport.clone(), now + retry);
                next_wake = next_wake.min(now + retry);
            }
            match result {
                Ok(events) => {
                    for m in ms.iter_mut() {
                        let lost_reason = match find_event(
                            &events,
                            &m.cfg,
                            m.start,
                            cfg.match_window,
                        ) {
                            MatchResult::Found(ev) => {
                                misses.remove(&m.id);
                                lost.remove(&m.id);
                                if ev.commence_time != m.start {
                                    // 让轮询档位跟着真实开赛时间走
                                    m.start = ev.commence_time;
                                }
                                let _ = ev_tx.send(Event::StartTime {
                                    market: m.id.clone(),
                                    source: SOURCE.into(),
                                    start: ev.commence_time,
                                });
                                let quotes = quotes_for(ev, &m.cfg.names, Utc::now());
                                debug!(market = %m.id, n = quotes.len(), "The Odds API 报价");
                                if quotes.is_empty() {
                                    warn!(market = %m.id, "The Odds API 上这场比赛暂时没有任何公司报价（全部停盘？），清掉它的旧报价");
                                }
                                // 完整快照：不在里面的公司（停盘、下架）由引擎移除
                                let _ = ev_tx.send(Event::Odds {
                                    market: m.id.clone(),
                                    source: SOURCE.into(),
                                    quotes,
                                });
                                None
                            }
                            MatchResult::Ambiguous(n) => Some(format!(
                                "按队名和时间匹配到 {n} 场比赛（同日多场？），请在配置里填 event_id"
                            )),
                            MatchResult::NotFound => {
                                let n = misses.entry(m.id.clone()).or_insert(0);
                                *n += 1;
                                (*n >= cfg.misses_before_lost).then(|| {
                                    format!("连续 {n} 次在 The Odds API 里找不到这场比赛（已开赛下架、改期或名字不匹配）")
                                })
                            }
                        };
                        if let Some(reason) = lost_reason
                            && lost.insert(m.id.clone())
                        {
                            warn!(market = %m.id, "{reason}");
                            let _ = ev_tx.send(Event::AnchorLost {
                                market: m.id.clone(),
                                source: SOURCE.into(),
                                reason,
                            });
                        }
                    }
                    rate_backoff = Duration::seconds(30);
                    info!(sport = %sport, remaining = ?budget.remaining, cost = ?budget.last_cost,
                        "The Odds API 已刷新，下次间隔约 {} 秒", desired.max(budget_min).num_seconds());
                }
                Err(ApiError::OutOfCredits) => {
                    error!("The Odds API 本月额度已用完，暂停轮询并定期探测恢复");
                    budget.remaining = Some(0.0);
                    break;
                }
                Err(ApiError::BadKey(code)) => {
                    error!("The Odds API key 无效（{code}），停止轮询");
                    return;
                }
                Err(ApiError::RateLimited) => {
                    warn!(sport = %sport, "The Odds API 限流（429），{} 秒后再试", rate_backoff.num_seconds());
                    paused_until = Some(Utc::now() + rate_backoff);
                    rate_backoff = (rate_backoff * 2).min(Duration::minutes(10));
                    break;
                }
                Err(ApiError::Other(e)) => warn!(sport = %sport, "The Odds API 请求失败：{e}"),
            }
        }
        let sleep = (next_wake - Utc::now())
            .to_std()
            .unwrap_or_default()
            .max(std::time::Duration::from_millis(200));
        let deadline = tokio::time::Instant::now() + sleep;
        wait_for_work(deadline, &refresh, &mut forced, &sport_of, |s, now| {
            pollable(&by_sport, &cfg, s, now)
        })
        .await;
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
         {"key":"stalebook","title":"Stale",
          "markets":[{"key":"h2h","last_update":"2026-12-05T08:00:00Z",
            "outcomes":[{"name":"Boston Celtics","price":1.70},{"name":"Los Angeles Lakers","price":2.20}]}]},
         {"key":"nolastupdate","title":"X","last_update":"2026-12-05T20:00:00Z",
          "markets":[{"key":"h2h",
            "outcomes":[{"name":"Boston Celtics","price":1.70},{"name":"Los Angeles Lakers","price":2.20}]}]},
         {"key":"spreadonly","title":"X",
          "markets":[{"key":"spreads","last_update":"2026-12-05T20:00:00Z","outcomes":[{"name":"Boston Celtics","price":1.9}]}]}
       ]},
      {"id":"e2","sport_key":"basketball_nba","commence_time":"2026-12-06T05:00:00Z",
       "home_team":"Los Angeles Lakers","away_team":"Boston Celtics","bookmakers":[]}
    ]"#;

    fn mcfg(event_id: Option<&str>) -> MarketOddsApi {
        MarketOddsApi {
            sport_key: "basketball_nba".into(),
            event_id: event_id.map(String::from),
            names: vec!["Los Angeles Lakers".into(), "Boston Celtics".into()],
        }
    }

    /// 交易所：官方说 h2h 结果自动附带卖价（h2h_lay）。买卖价差大（盘口薄）的不用，正常的照用买价
    #[test]
    fn thin_exchange_books_are_dropped_using_the_lay_odds() {
        let text = r#"[{"id":"e1","sport_key":"basketball_nba","commence_time":"2026-12-06T00:30:00Z",
           "home_team":"Los Angeles Lakers","away_team":"Boston Celtics",
           "bookmakers":[
             {"key":"betfair_ex_eu","title":"Betfair","last_update":"2026-12-05T20:00:00Z",
              "markets":[
                {"key":"h2h","last_update":"2026-12-05T20:00:00Z",
                 "outcomes":[{"name":"Boston Celtics","price":1.80},{"name":"Los Angeles Lakers","price":2.18}]},
                {"key":"h2h_lay","last_update":"2026-12-05T20:00:00Z",
                 "outcomes":[{"name":"Boston Celtics","price":1.82},{"name":"Los Angeles Lakers","price":2.22}]}]},
             {"key":"betfair_ex_uk","title":"Betfair UK","last_update":"2026-12-05T20:00:00Z",
              "markets":[
                {"key":"h2h","last_update":"2026-12-05T20:00:00Z",
                 "outcomes":[{"name":"Boston Celtics","price":1.70},{"name":"Los Angeles Lakers","price":2.00}]},
                {"key":"h2h_lay","last_update":"2026-12-05T20:00:00Z",
                 "outcomes":[{"name":"Boston Celtics","price":1.95},{"name":"Los Angeles Lakers","price":2.40}]}]},
             {"key":"matchbook","title":"Matchbook","last_update":"2026-12-05T20:00:00Z",
              "markets":[
                {"key":"h2h","last_update":"2026-12-05T20:00:00Z",
                 "outcomes":[{"name":"Boston Celtics","price":1.80},{"name":"Los Angeles Lakers","price":2.18}]},
                {"key":"h2h_lay","last_update":"2026-12-05T20:00:00Z",
                 "outcomes":[{"name":"Boston Celtics","price":1.75},{"name":"Los Angeles Lakers","price":2.25}]}]}
           ]}]"#;
        let events: Vec<OddsEvent> = serde_json::from_str(text).unwrap();
        let now: DateTime<Utc> = "2026-12-05T20:01:00Z".parse().unwrap();
        let q = quotes_for(&events[0], &mcfg(None).names, now);
        let books: Vec<&str> = q.iter().map(|q| q.bookmaker.as_str()).collect();
        // EU 站点价差 < 1¢：照用买价；UK 站点 Celtics 买卖差 7.5¢：太薄；Matchbook 卖价低于买价：数据不对
        assert_eq!(books, ["betfair_ex_eu"]);
        assert_eq!(q[0].odds, vec![2.18, 1.80], "定价仍用买价，顺序 [A, B]");
    }

    #[test]
    fn parse_match_and_orient() {
        let events: Vec<OddsEvent> = serde_json::from_str(SAMPLE).unwrap();
        let start: DateTime<Utc> = "2026-12-06T00:30:00Z".parse().unwrap();
        let ev = match find_event(&events, &mcfg(None), start, Duration::hours(3)) {
            MatchResult::Found(e) => e,
            other => panic!("{other:?}"),
        };
        assert_eq!(ev.id, "e1");
        assert_eq!(
            find_event(&events, &mcfg(Some("nope")), start, Duration::hours(3)),
            MatchResult::NotFound
        );
        let now: DateTime<Utc> = "2026-12-05T20:01:00Z".parse().unwrap();
        let q = quotes_for(ev, &mcfg(None).names, now);
        // 停更 12 小时的、没有盘口级 last_update 的、只有 spreads 的都被丢弃
        assert_eq!(q.len(), 1);
        assert_eq!(q[0].bookmaker, "pinnacle");
        // 顺序按我们的 [A=Lakers, B=Celtics]，而不是数据源里的顺序
        assert_eq!(q[0].odds, vec![2.10, 1.80]);
        // as_of = 盘口级 last_update（最后一次看到报价），不是抓取时间
        assert_eq!(
            q[0].as_of,
            "2026-12-05T20:00:00Z".parse::<DateTime<Utc>>().unwrap()
        );
        assert_eq!(q[0].source, SOURCE);
        // 审计 P2-6：last_update 在未来 10 分钟（数据异常）→ 不可信，丢弃，而不是截成“现在”
        let early: DateTime<Utc> = "2026-12-05T19:50:00Z".parse().unwrap();
        assert!(quotes_for(ev, &mcfg(None).names, early).is_empty());
    }

    #[test]
    fn same_day_double_header_is_ambiguous() {
        let events: Vec<OddsEvent> = serde_json::from_str(SAMPLE).unwrap();
        // 两场相隔 4.5 小时，配置的开赛时间 01:00：窗口 6 小时内两场都匹配 → 不能猜
        let start: DateTime<Utc> = "2026-12-06T01:00:00Z".parse().unwrap();
        assert_eq!(
            find_event(&events, &mcfg(None), start, Duration::hours(6)),
            MatchResult::Ambiguous(2)
        );
        // 窗口 3 小时：只有 00:30 那一场
        assert!(
            matches!(find_event(&events, &mcfg(None), start, Duration::hours(3)), MatchResult::Found(e) if e.id == "e1")
        );
        // 指定 event_id 永远精确
        assert!(
            matches!(find_event(&events, &mcfg(Some("e2")), start, Duration::hours(6)), MatchResult::Found(e) if e.id == "e2")
        );
    }

    #[test]
    fn errors_are_classified() {
        assert_eq!(
            classify_error(
                401,
                r#"{"message":"Usage quota has been reached","error_code":"OUT_OF_USAGE_CREDITS"}"#
            ),
            ApiError::OutOfCredits
        );
        assert_eq!(
            classify_error(401, r#"{"error_code":"INVALID_KEY"}"#),
            ApiError::BadKey("INVALID_KEY".into())
        );
        assert_eq!(classify_error(429, "{}"), ApiError::RateLimited);
        assert!(matches!(classify_error(500, "oops"), ApiError::Other(_)));
    }

    #[test]
    fn url_never_contains_key() {
        let cfg = OddsApiConfig::default();
        let url = build_url(&cfg, "basketball_nba", &[]);
        assert!(!url.contains("apiKey"));
        assert!(
            url.contains("regions=eu")
                && url.contains("markets=h2h")
                && url.contains("oddsFormat=decimal")
        );
    }

    #[test]
    fn budget_stretches_interval_and_detects_exhaustion() {
        let cfg = OddsApiConfig::default();
        let now: DateTime<Utc> = "2026-12-05T00:00:00Z".parse().unwrap();
        let mut b = Budget::default();
        assert_eq!(b.min_interval(&cfg, now, 1), Some(cfg.min_interval));
        // 剩 120 次、保留 20 次 → 100 次撑 27 天 ≈ 每 6.5 小时一次
        b.remaining = Some(120.0);
        b.last_cost = Some(1.0);
        let iv = b.min_interval(&cfg, now, 1).unwrap();
        assert!(iv > Duration::hours(6) && iv < Duration::hours(7), "{iv}");
        let iv2 = b.min_interval(&cfg, now, 2).unwrap();
        assert!(iv2 > iv + Duration::hours(6));
        b.remaining = Some(15.0);
        assert_eq!(b.min_interval(&cfg, now, 1), None);
        assert!(b.exhausted(&cfg));
        // 一次要扣 3 点（多区域）：剩 22、保留 20 时再拉一次就动用保留额度了
        b.remaining = Some(22.0);
        b.last_cost = Some(3.0);
        assert!(b.exhausted(&cfg));
        assert_eq!(b.min_interval(&cfg, now, 1), None);
        b.last_cost = Some(1.0);
        // 跨月后探测拿到新额度 → 恢复
        b.remaining = Some(500.0);
        assert!(!b.exhausted(&cfg));
        assert!(
            b.min_interval(&cfg, "2027-01-01T00:05:00Z".parse().unwrap(), 1)
                .is_some()
        );
        assert_eq!(
            month_end(now),
            "2027-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap()
        );
    }

    #[test]
    fn last_months_remaining_does_not_throttle_the_new_month() {
        // 审计 P1-16：12 月 31 日剩 21 次（保留 20），1 月 1 日不能还按“1 次撑 31 天”算
        let cfg = OddsApiConfig::default();
        let dec31: DateTime<Utc> = "2026-12-31T22:00:00Z".parse().unwrap();
        let mut h = reqwest::header::HeaderMap::new();
        h.insert("x-requests-remaining", "21".parse().unwrap());
        h.insert("x-requests-last", "1".parse().unwrap());
        let mut b = Budget::default();
        b.update_from_headers_at(&h, dec31);
        assert_eq!(b.month, Some((2026, 12)));
        assert!(!b.from_previous_month(dec31));
        let jan1: DateTime<Utc> = "2027-01-01T00:10:00Z".parse().unwrap();
        assert!(b.from_previous_month(jan1), "跨月要先刷新余量");
        assert_eq!(b.min_interval(&cfg, jan1, 1), Some(cfg.min_interval));
        // 刷新后按新额度算
        h.insert("x-requests-remaining", "500".parse().unwrap());
        b.update_from_headers_at(&h, jan1);
        assert!(!b.from_previous_month(jan1));
        assert!(b.min_interval(&cfg, jan1, 1).unwrap() < Duration::hours(3));
    }

    fn market(id: &str, sport: &str, start: DateTime<Utc>) -> OddsApiMarket {
        OddsApiMarket {
            id: id.into(),
            cfg: MarketOddsApi {
                sport_key: sport.into(),
                ..mcfg(None)
            },
            start,
        }
    }

    #[test]
    fn early_refresh_requests_only_wait_for_sports_that_are_polled() {
        let cfg = OddsApiConfig::default();
        let now = Utc::now();
        let by_sport = BTreeMap::from([
            (
                "live".to_string(),
                vec![market("m1", "live", now + Duration::hours(2))],
            ),
            (
                "started".to_string(),
                vec![market("m2", "started", now - Duration::minutes(5))],
            ),
        ]);
        let ok = |s: &str| pollable(&by_sport, &cfg, s, now);
        assert!(ok("live") && !ok("started") && !ok("unknown"));
        let mut f = Forced::default();
        // 已开赛的 sport：拉不了，不记（以前会挂满 10 分钟，期间别的 sport 的请求叫不醒轮询）
        assert!(!f.add(["started".to_string()], now, ok));
        assert!(!f.contains("started"));
        assert!(f.add(["live".to_string()], now, ok));
        assert!(!f.add(["live".to_string()], now, ok), "已经在等的不算新增");
        // 记下之后比赛开始了：清掉
        let later = now + Duration::hours(3);
        f.prune(later, |s| pollable(&by_sport, &cfg, s, later));
        assert!(!f.contains("live"));
        // 超过 10 分钟没执行：作废
        assert!(f.add(["live".to_string()], now, ok));
        f.prune(now + Duration::minutes(FORCED_TTL_MINS), ok);
        assert!(!f.contains("live"));
        f.add(["live".to_string()], now, ok);
        f.remove("live");
        assert!(!f.contains("live"));
    }

    #[tokio::test]
    async fn a_new_sports_refresh_request_wakes_the_poller_while_another_is_pending() {
        let sport_of: HashMap<MarketId, String> = HashMap::from([
            ("mx".to_string(), "x".to_string()),
            ("my".to_string(), "y".to_string()),
            ("mz".to_string(), "z".to_string()),
        ]);
        // z 现在不轮询（已开赛）
        let ok = |s: &str, _: DateTime<Utc>| s != "z";
        let refresh = RefreshSignal::default();
        let mut forced = Forced::default();
        // x 的提前刷新在等额度（它的时间已经算进这次要睡的时间里）
        forced.add(["x".to_string()], Utc::now(), |_| true);
        let ms = std::time::Duration::from_millis;

        // 睡到一半 y 的请求来了：马上醒（以前有请求在等就不听，要睡到点——实盘是最多 60 秒）
        let r = refresh.clone();
        tokio::spawn(async move {
            tokio::time::sleep(ms(50)).await;
            r.request("my");
        });
        let t0 = tokio::time::Instant::now();
        let woke = wait_for_work(t0 + ms(2000), &refresh, &mut forced, &sport_of, ok).await;
        assert!(woke && forced.contains("y"));
        assert!(t0.elapsed() < ms(1000), "{:?}", t0.elapsed());

        // x 自己再来请求、或者不轮询的 z 来请求：不用醒，睡到点
        let r = refresh.clone();
        tokio::spawn(async move {
            for id in ["mx", "mz", "mx", "nope"] {
                tokio::time::sleep(ms(30)).await;
                r.request(id);
            }
        });
        let t0 = tokio::time::Instant::now();
        let woke = wait_for_work(t0 + ms(400), &refresh, &mut forced, &sport_of, ok).await;
        assert!(!woke);
        assert!(t0.elapsed() >= ms(400));
        assert!(!forced.contains("z"));
        assert_eq!(refresh.pending(), 0, "请求都取走了，不会堆着");
    }

    /// 本地假 The Odds API：按路径返回（状态码, 响应体, 剩余额度, 这次花费）。
    async fn mock_odds(handler: fn(&str) -> (u16, String, f64, f64)) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 4096];
                    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                        let n = sock.read(&mut chunk).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                    }
                    let head = String::from_utf8_lossy(&buf).to_string();
                    let path = head.split_whitespace().nth(1).unwrap_or("").to_string();
                    let (status, text, remaining, last) = handler(&path);
                    let resp = format!(
                        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\nx-requests-remaining: {remaining}\r\nx-requests-last: {last}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{text}",
                        text.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        format!("http://{addr}")
    }

    fn odds_market(id: &str, sport: &str) -> OddsApiMarket {
        OddsApiMarket {
            id: id.into(),
            cfg: MarketOddsApi {
                sport_key: sport.into(),
                event_id: None,
                names: vec!["A".into(), "B".into()],
            },
            start: Utc::now() + Duration::hours(1),
        }
    }

    /// 测试用配置：每 10 秒拉一次，失败后 200 毫秒重试；key 用一个一定存在的环境变量
    fn odds_cfg(base_url: String) -> OddsApiConfig {
        OddsApiConfig {
            base_url,
            api_key_env: "PATH".into(),
            min_interval: Duration::milliseconds(200),
            tiers: vec![PollTier {
                within: Duration::hours(2),
                every: Duration::seconds(10),
            }],
            ..OddsApiConfig::default()
        }
    }

    /// 一次请求失败（5xx / 超时）：按最短间隔重试，不用等满这个 sport 的轮询间隔
    #[tokio::test]
    async fn a_failed_fetch_is_retried_soon() {
        static HITS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        fn handler(path: &str) -> (u16, String, f64, f64) {
            if path.starts_with("/v4/sports/s1/odds")
                && HITS.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0
            {
                return (500, "{}".into(), 1000.0, 0.0);
            }
            (200, "[]".into(), 1000.0, 1.0)
        }
        let cfg = odds_cfg(mock_odds(handler).await);
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(run(
            cfg,
            vec![odds_market("m1", "s1")],
            tx,
            RefreshSignal::default(),
        ));
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
        task.abort();
        assert_eq!(
            HITS.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "失败后没有很快重试（或重试太多次）"
        );
    }

    /// 一轮里前一个 sport 把余量用到保留线：后面的 sport 这一轮不拉
    #[tokio::test]
    async fn the_reserve_holds_within_one_round() {
        static S2: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        fn handler(path: &str) -> (u16, String, f64, f64) {
            let reserve = OddsApiConfig::default().reserve_credits as f64;
            if path.starts_with("/v4/sports/s2/odds") {
                S2.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            // 每次请求之后只剩保留额度
            (200, "[]".into(), reserve, 1.0)
        }
        let cfg = odds_cfg(mock_odds(handler).await);
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(run(
            cfg,
            vec![odds_market("m1", "s1"), odds_market("m2", "s2")],
            tx,
            RefreshSignal::default(),
        ));
        tokio::time::sleep(std::time::Duration::from_millis(800)).await;
        task.abort();
        assert_eq!(
            S2.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "保留额度被这一轮的第二个 sport 用掉了"
        );
    }

    /// 月初探测得太早（服务端还没重置）读到上个月剩下的一点：之后要定期再探测，
    /// 不能按“剩 21 次撑一个月”轮询一整个月
    #[test]
    fn a_tight_budget_keeps_being_refreshed() {
        let cfg = OddsApiConfig::default();
        let now = Utc.with_ymd_and_hms(2027, 1, 1, 0, 0, 5).unwrap();
        let b = Budget {
            remaining: Some(cfg.reserve_credits as f64 + 1.0),
            last_cost: Some(1.0),
            month: Some(year_month(now)),
        };
        let m = b.min_interval(&cfg, now, 1).unwrap();
        assert!(m > Duration::days(20), "{m:?}");
        assert!(should_probe(
            Some(m),
            Some(now - cfg.probe_every),
            now,
            cfg.probe_every
        ));
        assert!(!should_probe(
            Some(m),
            Some(now - Duration::minutes(1)),
            now,
            cfg.probe_every
        ));
        // 额度正常：不用探测
        assert!(!should_probe(
            Some(Duration::minutes(2)),
            None,
            now,
            cfg.probe_every
        ));
        // 额度用完：按探测间隔探测
        assert!(should_probe(None, None, now, cfg.probe_every));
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
    }
}
