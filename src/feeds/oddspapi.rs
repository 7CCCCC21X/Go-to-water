//! OddsPapi v5：博彩公司赔率，电竞（CS2、Dota 2、LoL、Valorant …）和传统体育都有。
//!
//! 已对照官方文档（docs.oddspapi.io，2026-12-17）核对：
//! - 地址 `https://v5.oddspapi.io/{lang}/…`，这里固定用 `en`（语言只影响名字，id 和赔率都一样）
//! - key 用 `X-API-Key` 请求头发送（官方推荐：放在 URL 里会进各种日志）。
//!   401 = key 缺失或无效；403 = 套餐不含这个接口（`channel_not_allowed`）
//! - 限流按 key、按接口：赔率接口每秒 20 次，其他每分钟 500 次；429 带 `Retry-After`（秒）
//! - 免费版每月 250 次请求（官网价格页）。响应里没有剩余次数，所以程序自己计数，记在缓存文件里
//! - `GET /markets?sportId=`：盘口目录。盘口和结果的 id 永久不变（只增不改），查一次存进缓存文件
//! - `GET /fixtures?sportId=&startTimeFrom=&startTimeTo=`：比赛列表（开赛时间是秒）
//! - `GET /fixtures/odds/main?fixtureIds=…&bookmakers=…`：一次最多 100 场的主盘赔率，
//!   带比赛信息（状态、开赛时间、两队）和各公司状态。超过 100 场的部分会被悄悄截掉
//! - 整场胜负：两路 = `moneyline` + `result`（含加时），三路 = `1x2` + `fulltime`（常规时间）；
//!   结果名 "1" = participant1，"2" = participant2，"X" = 平局
//! - 各公司状态 `bookmakers.<slug>`（只有请求带了 bookmakers 参数才有，而且只列出“当前有有效
//!   实时赔率”的公司）：`staleOdds`（和这家的连接断了，赔率可能不是最新的，官方说当成停用开关）、
//!   `suspended`（停盘）、`hasOdds`、`participantsRotated`（这家的主客队和 OddsPapi 相反，
//!   官方说要自己把 "1" / "2" 对调）
//! - 每条赔率：`price`（十进制）、`active`（这个结果能不能下注）、`marketActive`（整个盘口，
//!   很多公司不报，null 不代表关闭）、`changedAt`（OddsPapi 看到这次变价的时间，毫秒）
//!
//! 报价时间（`as_of`）用拉取时间：赔率接口返回的就是现在的价格（官方：最多 1 秒旧）。
//! `changedAt` 是最后一次**变价**的时间，价格几个小时不变很正常，不能当成过期；它只交给数据源
//! 监控，用来判断谁先动。
//!
//! Polymarket、Kalshi 在 OddsPapi 里也算“公司”，但它们已经是参考市场，算进公允价会重复计算，
//! 所以永远不用。主客队对调过的公司，只有这场还有别家没对调的公司可以对照时才用：
//! 万一对调的理解有误，和别家一比就会被剔除，或者两家差太多直接不报价。

use super::{RefreshSignal, normalize_name};
use crate::config::{OddsPapiConfig, OddsPapiTarget, PapiMarket, PollTier};
use crate::engine::Event;
use crate::pricing::consensus::BookQuote;
use crate::types::MarketId;
use chrono::{DateTime, Datelike, Duration, TimeZone, Utc};
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use tokio::sync::mpsc::UnboundedSender;
use tracing::{debug, error, info, warn};

pub const SOURCE: &str = "oddspapi";
/// 名字用哪种语言（只影响名字；队名匹配用英文名）。
pub const LANG: &str = "en";
/// 一次赔率请求最多的比赛数（官方固定上限，超过的部分被悄悄截掉）。
pub const MAX_FIXTURES_PER_CALL: usize = 100;
/// 找不到比赛（或找到多场）后多久再找一次：每找一次花一次请求，比赛常常开赛前一两天才上架。
pub const DISCOVERY_RETRY_MINS: i64 = 60;
/// 缓存里找到的比赛，开赛超过这么多天就清掉。
const FIXTURE_CACHE_DAYS: i64 = 7;

/// 市场的 sport 写法 → OddsPapi 的 sportId。
pub fn sport_id_for(sport: &str) -> Option<u32> {
    let s = normalize_name(sport);
    let id = match s.as_str() {
        "cs2" | "cs" | "csgo" | "counterstrike" | "counterstrike2" => 17,
        "dota2" | "dota" => 16,
        "lol" | "leagueoflegends" => 18,
        "valorant" | "val" => 61,
        "cod" | "callofduty" | "codmw" => 56,
        "overwatch" | "overwatch2" | "ow" => 57,
        "r6" | "r6siege" | "rainbowsix" | "rainbowsixsiege" => 58,
        "rocketleague" | "rl" => 59,
        "starcraft" | "starcraft2" | "sc2" => 60,
        "arenaofvalor" | "aov" => 62,
        "kingofglory" | "kog" => 63,
        "mlbb" | "mobilelegends" => 83,
        "basketball" | "nba" | "wnba" | "ncaab" | "euroleague" => 11,
        "tennis" | "atp" | "wta" => 12,
        "baseball" | "mlb" => 13,
        "americanfootball" | "nfl" | "ncaaf" => 14,
        "icehockey" | "hockey" | "nhl" => 15,
        "mma" | "ufc" => 20,
        "boxing" => 21,
        "soccer" | "football" => 10,
        // The Odds API 的写法（basketball_nba、icehockey_nhl……）：按前缀认项目
        _ => {
            return [
                ("basketball", 11),
                ("tennis", 12),
                ("baseball", 13),
                ("americanfootball", 14),
                ("icehockey", 15),
                ("mma", 20),
                ("boxing", 21),
                ("soccer", 10),
            ]
            .into_iter()
            .find(|(p, _)| s.starts_with(p))
            .map(|(_, id)| id);
        }
    };
    Some(id)
}

/// 是不是电竞项目（没写 `[markets.oddspapi]` 也会自动接）。
pub fn is_esport(sport_id: u32) -> bool {
    matches!(sport_id, 16..=18 | 56..=63 | 65 | 83)
}

/// 已经作为参考市场接入的“公司”：算进公允价会重复计算。
pub fn is_reference_book(slug: &str) -> bool {
    let s = slug.trim().to_ascii_lowercase();
    s == "kalshi" || s == "polymarket" || s.starts_with("polymarket.")
}

fn null_as_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

// ---------------------------------------------------------------------------
// 响应格式（只取用得到的字段，其余忽略）
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Status {
    pub status_id: Option<i64>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct TournamentRef {
    pub tournament_name: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Participants {
    pub participant1_name: Option<String>,
    pub participant1_short_name: Option<String>,
    pub participant1_abbr: Option<String>,
    pub participant2_name: Option<String>,
    pub participant2_short_name: Option<String>,
    pub participant2_abbr: Option<String>,
}

impl Participants {
    /// 显示用：“participant1 vs participant2”。
    pub fn display(&self) -> String {
        let n = |full: &Option<String>, short: &Option<String>| {
            full.clone()
                .or_else(|| short.clone())
                .unwrap_or_else(|| "?".into())
        };
        format!(
            "{} vs {}",
            n(&self.participant1_name, &self.participant1_short_name),
            n(&self.participant2_name, &self.participant2_short_name)
        )
    }

    /// 两边各自的名字写法（全名、简称、缩写），归一化后去重。
    fn side_names(&self) -> (Vec<String>, Vec<String>) {
        let norm = |xs: [&Option<String>; 3]| {
            let mut v: Vec<String> = xs
                .iter()
                .filter_map(|x| x.as_deref().map(normalize_name))
                .filter(|x| !x.is_empty())
                .collect();
            v.dedup();
            v
        };
        (
            norm([
                &self.participant1_name,
                &self.participant1_short_name,
                &self.participant1_abbr,
            ]),
            norm([
                &self.participant2_name,
                &self.participant2_short_name,
                &self.participant2_abbr,
            ]),
        )
    }
}

/// 一条赔率。字段都可能缺，逐条核对，缺了就不用这家。
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Odd {
    pub outcome_id: Option<i64>,
    pub player_id: Option<i64>,
    pub price: Option<f64>,
    pub active: Option<bool>,
    pub market_active: Option<bool>,
    /// OddsPapi 看到这次变化的时间（毫秒）：价格、限额、开关变了都会更新
    pub changed_at: Option<i64>,
    /// 公司自己给的变价时间（毫秒），有的公司没有。`changedAt − bookmakerChangedAt` = OddsPapi 的观测延迟
    pub bookmaker_changed_at: Option<i64>,
    /// 这个价格最多接受多少注（公司给的才有）。交易所是最优一档的挂单量
    pub limit: Option<f64>,
}

/// 一家公司在这场比赛上的状态。
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct BookMeta {
    pub has_odds: Option<bool>,
    pub stale_odds: Option<bool>,
    pub suspended: Option<bool>,
    pub participants_rotated: Option<bool>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Fixture {
    pub fixture_id: String,
    #[serde(default)]
    pub reissued_fixture_id: Option<String>,
    #[serde(default)]
    pub status: Option<Status>,
    #[serde(default)]
    pub tournament: Option<TournamentRef>,
    /// 开赛时间（秒）
    #[serde(default)]
    pub start_time: Option<i64>,
    #[serde(default)]
    pub participants: Option<Participants>,
    /// 公司 slug → (赔率 id → 赔率)
    #[serde(default, deserialize_with = "null_as_default")]
    pub odds: HashMap<String, HashMap<String, Odd>>,
    /// 公司 slug → 状态
    #[serde(default, deserialize_with = "null_as_default")]
    pub bookmakers: HashMap<String, BookMeta>,
}

impl Fixture {
    pub fn start(&self) -> Option<DateTime<Utc>> {
        self.start_time
            .and_then(|s| Utc.timestamp_opt(s, 0).single())
    }

    pub fn status_id(&self) -> Option<i64> {
        self.status.as_ref().and_then(|s| s.status_id)
    }

    /// 还没开始（0 = upcoming）。没有状态的当作没开始。
    pub fn upcoming(&self) -> bool {
        self.status_id().is_none_or(|s| s == 0)
    }

    pub fn tournament_name(&self) -> Option<&str> {
        self.tournament.as_ref()?.tournament_name.as_deref()
    }

    pub fn names(&self) -> String {
        self.participants
            .as_ref()
            .map_or_else(|| "?".into(), Participants::display)
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct MarketOutcome {
    pub outcome_id: i64,
    pub outcome_name: Option<String>,
}

/// 盘口目录里的一条（`GET /markets`）。
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct MarketDef {
    pub market_id: i64,
    pub sport_id: Option<i64>,
    pub market_type: Option<String>,
    pub period: Option<String>,
    pub handicap: Option<f64>,
    pub player_prop: Option<bool>,
    #[serde(deserialize_with = "null_as_default")]
    pub outcomes: Vec<MarketOutcome>,
}

pub fn parse_fixtures(text: &str) -> Result<Vec<Fixture>, String> {
    serde_json::from_str(text).map_err(|e| format!("解析比赛 / 赔率失败: {e}"))
}

pub fn parse_markets(text: &str) -> Result<Vec<MarketDef>, String> {
    serde_json::from_str(text).map_err(|e| format!("解析盘口目录失败: {e}"))
}

// ---------------------------------------------------------------------------
// 整场胜负盘口的结果 id
// ---------------------------------------------------------------------------

/// 整场胜负盘口里各结果的 id：one = participant1 赢，two = participant2 赢，draw = 平局（三路）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutcomeIds {
    pub one: i64,
    pub two: i64,
    #[serde(default)]
    pub draw: Option<i64>,
}

/// 从盘口目录里找整场胜负：两路 `moneyline`/`result`（含加时）；三路 `1x2`/`fulltime`（常规时间，
/// 没有常规时间的项目用 `result`）。只认 "1" / "2" / "X" 这几个结果名，形状不对就报错，不猜。
pub fn pick_outcomes(
    defs: &[MarketDef],
    sport_id: u32,
    three_way: bool,
    market: PapiMarket,
) -> Result<OutcomeIds, String> {
    let find = |ty: &str, period: &str| -> Vec<&MarketDef> {
        defs.iter()
            .filter(|d| {
                d.market_type
                    .as_deref()
                    .is_some_and(|t| t.eq_ignore_ascii_case(ty))
                    && d.period
                        .as_deref()
                        .is_some_and(|p| p.eq_ignore_ascii_case(period))
                    && d.handicap.unwrap_or(0.0).abs() < 1e-9
                    && d.player_prop != Some(true)
                    && d.sport_id.is_none_or(|s| s == i64::from(sport_id))
            })
            .collect()
    };
    let (label, hits) = if market == PapiMarket::ToQualify {
        if three_way {
            return Err("谁晋级（toqualify）只有两路".into());
        }
        // 晋级盘只按盘口类型找（官方 2026-10-05 起叫 toqualify，以前误标成 moneyline）
        let hits: Vec<&MarketDef> = defs
            .iter()
            .filter(|d| {
                d.market_type
                    .as_deref()
                    .is_some_and(|t| t.eq_ignore_ascii_case("toqualify"))
                    && d.handicap.unwrap_or(0.0).abs() < 1e-9
                    && d.player_prop != Some(true)
                    && d.sport_id.is_none_or(|s| s == i64::from(sport_id))
            })
            .collect();
        ("toqualify", hits)
    } else if three_way {
        let regular = find("1x2", "fulltime");
        if regular.is_empty() {
            ("1x2 / result", find("1x2", "result"))
        } else {
            ("1x2 / fulltime", regular)
        }
    } else {
        ("moneyline / result", find("moneyline", "result"))
    };
    let d = match hits.as_slice() {
        [d] => *d,
        [] => return Err(format!("项目 {sport_id} 没有整场胜负盘口（{label}）")),
        many => {
            return Err(format!(
                "项目 {sport_id} 有 {} 个整场胜负盘口（{label}），不知道该用哪个",
                many.len()
            ));
        }
    };
    let want = if three_way { 3 } else { 2 };
    if d.outcomes.len() != want {
        return Err(format!(
            "项目 {sport_id} 的 {label} 盘口有 {} 个结果，应该是 {want} 个",
            d.outcomes.len()
        ));
    }
    let by_name = |n: &str| -> Result<i64, String> {
        let ids: Vec<i64> = d
            .outcomes
            .iter()
            .filter(|o| o.outcome_name.as_deref().map(str::trim) == Some(n))
            .map(|o| o.outcome_id)
            .collect();
        match ids.as_slice() {
            [id] => Ok(*id),
            _ => Err(format!(
                "项目 {sport_id} 的 {label} 盘口里找不到唯一的结果 \"{n}\""
            )),
        }
    };
    Ok(OutcomeIds {
        one: by_name("1")?,
        two: by_name("2")?,
        draw: if three_way { Some(by_name("X")?) } else { None },
    })
}

// ---------------------------------------------------------------------------
// 找比赛
// ---------------------------------------------------------------------------

/// 我们的 A 是 OddsPapi 的 participant1（true）还是 participant2（false）。
/// 两个名字必须一边一个对上（全名、简称、缩写都算）；对不上或两种方向都说得通时返回 None，不猜。
pub fn orientation(p: &Participants, a: &str, b: &str) -> Option<bool> {
    let (s1, s2) = p.side_names();
    let (a, b) = (normalize_name(a), normalize_name(b));
    if a.is_empty() || b.is_empty() || a == b {
        return None;
    }
    let forward = s1.contains(&a) && s2.contains(&b);
    let reverse = s2.contains(&a) && s1.contains(&b);
    match (forward, reverse) {
        (true, false) => Some(true),
        (false, true) => Some(false),
        _ => None,
    }
}

#[derive(Debug)]
pub enum FixtureMatch<'a> {
    /// 找到了；bool = A 是不是 participant1
    Found(&'a Fixture, bool),
    NotFound,
    /// 时间窗口里有多场同名对阵（例如同日两场）：不能猜
    Ambiguous(usize),
}

/// 按队名和开赛时间找还没开始的比赛，必须唯一。
pub fn find_fixture<'a>(
    fixtures: &'a [Fixture],
    a: &str,
    b: &str,
    start: DateTime<Utc>,
    window: Duration,
) -> FixtureMatch<'a> {
    let hits: Vec<(&Fixture, bool)> = fixtures
        .iter()
        .filter(|f| f.upcoming())
        .filter(|f| f.start().is_some_and(|t| (t - start).abs() <= window))
        .filter_map(|f| Some((f, orientation(f.participants.as_ref()?, a, b)?)))
        .collect();
    match hits.as_slice() {
        [] => FixtureMatch::NotFound,
        [(f, a_is_p1)] => FixtureMatch::Found(f, *a_is_p1),
        many => FixtureMatch::Ambiguous(many.len()),
    }
}

/// 找不到比赛时给人看的候选：时间窗口内还没开始的比赛。
pub fn nearby(
    fixtures: &[Fixture],
    start: DateTime<Utc>,
    window: Duration,
    limit: usize,
) -> Vec<String> {
    let mut v: Vec<(DateTime<Utc>, String)> = fixtures
        .iter()
        .filter(|f| f.upcoming())
        .filter_map(|f| Some((f.start()?, f)))
        .filter(|(t, _)| (*t - start).abs() <= window)
        .map(|(t, f)| {
            (
                t,
                format!(
                    "{}（{} UTC，{}，fixture_id = \"{}\"）",
                    f.names(),
                    t.format("%m-%d %H:%M"),
                    f.tournament_name().unwrap_or("?"),
                    f.fixture_id
                ),
            )
        })
        .collect();
    v.sort();
    v.into_iter().take(limit).map(|(_, s)| s).collect()
}

// ---------------------------------------------------------------------------
// 赔率 → 各家报价
// ---------------------------------------------------------------------------

/// 一家公司的处理结果：能用就有 quote，不能用就有 note（说明原因）。
#[derive(Debug, Clone, PartialEq)]
pub struct BookResult {
    pub bookmaker: String,
    pub quote: Option<BookQuote>,
    pub note: Option<String>,
    /// 这家的主客队和 OddsPapi 相反（已按官方说明对调）
    pub rotated: bool,
    /// 各结果里最小的限额（公司给了才有）
    pub limit: Option<f64>,
    /// OddsPapi 看到变化比公司自己的变价时间晚多少（毫秒，取各结果里最大的）
    pub delay_ms: Option<i64>,
}

fn ms_to_time(ms: i64) -> Option<DateTime<Utc>> {
    Utc.timestamp_millis_opt(ms).single()
}

/// 公司自己的变价时间比 OddsPapi 看到的时间早这么多以内才信（再早多半是公司的时钟不对）。
const MAX_OBSERVE_DELAY_MS: i64 = 10 * 60 * 1000;

/// 一家公司几条结果的时间。
#[derive(Debug, Clone, Copy, PartialEq)]
struct RowTimes {
    /// 最近一次变价的时间（数据源监控用）：各结果里最早的那个（两边一起变价时就是变价那一刻；
    /// 之后某一边只是限额变了，不算）。优先用公司自己的时间
    changed: Option<DateTime<Utc>>,
    /// OddsPapi 最后一次看到这个盘口有变化（价格、限额、开关）的时间：各结果里最晚的
    observed: Option<DateTime<Utc>>,
    delay_ms: Option<i64>,
}

fn row_times(rows: &[&Odd], now: DateTime<Utc>) -> RowTimes {
    // 未来的时间不可信（时钟或数据异常）
    let ok = |t: DateTime<Utc>| t <= now + Duration::seconds(60);
    let mut changed: Option<DateTime<Utc>> = None;
    let mut observed: Option<DateTime<Utc>> = None;
    let mut delay_ms: Option<i64> = None;
    for o in rows {
        let Some(t1) = o.changed_at else { continue };
        let book = o
            .bookmaker_changed_at
            .filter(|t0| (0..=MAX_OBSERVE_DELAY_MS).contains(&(t1 - t0)));
        if let Some(t0) = book {
            delay_ms = delay_ms.max(Some(t1 - t0));
        }
        if let Some(t) = ms_to_time(book.unwrap_or(t1)).filter(|t| ok(*t)) {
            changed = Some(changed.map_or(t, |c| c.min(t)));
        }
        if let Some(t) = ms_to_time(t1).filter(|t| ok(*t)) {
            observed = observed.max(Some(t));
        }
    }
    RowTimes {
        changed,
        observed,
        delay_ms,
    }
}

/// 把一场比赛的赔率转成按 [A, B, (平)] 排好的各家报价，顺序同 `bookmakers`。
pub fn quotes_for(
    fx: &Fixture,
    ids: &OutcomeIds,
    a_is_p1: bool,
    bookmakers: &[String],
    now: DateTime<Utc>,
) -> Vec<BookResult> {
    // 响应里的 slug 按小写对：配置里写成 Pinnacle 也能对上
    let odds_keys: HashMap<String, String> = fx
        .odds
        .keys()
        .map(|k| (k.to_ascii_lowercase(), k.clone()))
        .collect();
    let meta_keys: HashMap<String, String> = fx
        .bookmakers
        .keys()
        .map(|k| (k.to_ascii_lowercase(), k.clone()))
        .collect();
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for slug in bookmakers {
        let slug = slug.trim().to_ascii_lowercase();
        if slug.is_empty() || !seen.insert(slug.clone()) {
            continue;
        }
        let mut r = BookResult {
            bookmaker: slug.clone(),
            quote: None,
            note: None,
            rotated: false,
            limit: None,
            delay_ms: None,
        };
        let note = |r: &mut BookResult, s: &str| r.note = Some(s.to_string());
        if is_reference_book(&slug) {
            note(&mut r, "已经是参考市场，不算进公允价");
            out.push(r);
            continue;
        }
        let Some(rows) = odds_keys.get(&slug).and_then(|k| fx.odds.get(k)) else {
            note(&mut r, "没有赔率（这家没开这场，或者套餐不含这家）");
            out.push(r);
            continue;
        };
        let Some(meta) = meta_keys.get(&slug).and_then(|k| fx.bookmakers.get(k)) else {
            note(
                &mut r,
                "OddsPapi 没给这家的状态（只列出当前有有效实时赔率的公司）",
            );
            out.push(r);
            continue;
        };
        if meta.has_odds != Some(true) {
            note(&mut r, "这家现在没有这场的赔率（hasOdds）");
        } else if meta.stale_odds != Some(false) {
            note(&mut r, "和这家的连接中断（staleOdds），赔率可能不是最新的");
        } else if meta.suspended != Some(false) {
            note(&mut r, "停盘（suspended）");
        } else if meta.participants_rotated.is_none() {
            note(&mut r, "不知道这家的主客队顺序（participantsRotated 缺失）");
        }
        if r.note.is_some() {
            out.push(r);
            continue;
        }
        r.rotated = meta.participants_rotated == Some(true);
        let want: Vec<i64> = [ids.one, ids.two].into_iter().chain(ids.draw).collect();
        let mut prices = Vec::with_capacity(want.len());
        let mut rows_used: Vec<&Odd> = Vec::with_capacity(want.len());
        for oid in want {
            let row = rows
                .values()
                .find(|o| o.outcome_id == Some(oid) && o.player_id.unwrap_or(0) == 0);
            let Some(o) = row else {
                note(&mut r, "缺少整场胜负的某一边");
                break;
            };
            if o.active != Some(true) {
                note(&mut r, "有结果暂停下注（active = false）");
                break;
            }
            if o.market_active == Some(false) {
                note(&mut r, "整个盘口关闭（marketActive = false）");
                break;
            }
            let Some(p) = o.price.filter(|p| p.is_finite() && *p > 1.0) else {
                note(&mut r, "赔率无效");
                break;
            };
            prices.push(p);
            rows_used.push(o);
        }
        if r.note.is_some() {
            out.push(r);
            continue;
        }
        let (p1, p2) = if r.rotated {
            (prices[1], prices[0])
        } else {
            (prices[0], prices[1])
        };
        let (pa, pb) = if a_is_p1 { (p1, p2) } else { (p2, p1) };
        let mut odds = vec![pa, pb];
        odds.extend(prices.get(2).copied());
        let times = row_times(&rows_used, now);
        r.limit = rows_used
            .iter()
            .map(|o| o.limit.filter(|l| l.is_finite() && *l >= 0.0))
            .collect::<Option<Vec<f64>>>()
            .and_then(|v| v.into_iter().reduce(f64::min));
        r.delay_ms = times.delay_ms;
        r.quote = Some(BookQuote {
            bookmaker: slug,
            odds,
            as_of: now,
            source: SOURCE.into(),
            changed_at: times.changed,
            confirmed_at: times.observed,
        });
        out.push(r);
    }
    // 对调过的公司要有别家可以对照，否则不用（见模块说明）
    let has_plain = out.iter().any(|r| r.quote.is_some() && !r.rotated);
    if !has_plain {
        for r in out.iter_mut().filter(|r| r.quote.is_some() && r.rotated) {
            r.quote = None;
            r.note = Some(
                "这家的主客队和 OddsPapi 相反（已按官方说明对调），但这场没有别家可以对照，不用"
                    .into(),
            );
        }
    }
    out
}

// ---------------------------------------------------------------------------
// 请求计数和缓存
// ---------------------------------------------------------------------------

/// 缓存文件的内容：本月请求数、盘口目录里查到的结果 id、找到的比赛。
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Cache {
    /// 计数属于哪个月（UTC，例如 "2026-12"）
    pub month: String,
    /// 本月已经发出的请求数
    pub used: u32,
    /// "项目:2" / "项目:3" → 整场胜负的结果 id（盘口 id 永久不变）
    pub outcomes: BTreeMap<String, OutcomeIds>,
    /// 市场 id → 找到的比赛（连同找它用的条件；条件变了就重新找）
    pub fixtures: BTreeMap<String, CachedFixture>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CachedFixture {
    pub fixture_id: String,
    pub key: String,
}

pub fn month_key(now: DateTime<Utc>) -> String {
    format!("{:04}-{:02}", now.year(), now.month())
}

pub fn outcomes_key(sport_id: u32, three_way: bool, market: PapiMarket) -> String {
    match market {
        PapiMarket::ToQualify => format!("{sport_id}:q"),
        PapiMarket::Winner => format!("{sport_id}:{}", if three_way { 3 } else { 2 }),
    }
}

/// 找比赛用的条件：项目、两队名字、配置里的开赛时间。
pub fn fixture_key(target: &OddsPapiTarget, configured_start: DateTime<Utc>) -> String {
    format!(
        "{}|{}|{}",
        target.sport_id,
        target
            .names
            .iter()
            .map(|n| normalize_name(n))
            .collect::<Vec<_>>()
            .join("/"),
        configured_start.timestamp()
    )
}

impl Cache {
    pub fn used_in(&self, month: &str) -> u32 {
        if self.month == month { self.used } else { 0 }
    }

    pub fn load(path: &Path) -> Result<Cache, String> {
        match std::fs::read_to_string(path) {
            Ok(text) => serde_json::from_str(&text)
                .map_err(|e| format!("缓存文件 {} 格式不对: {e}", path.display())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Cache::default()),
            Err(e) => Err(format!("读不了缓存文件 {}: {e}", path.display())),
        }
    }

    /// 先写临时文件再改名：写到一半断电也不会留下半个文件。临时文件名带进程号和序号：
    /// `check --fetch` 和运行中的程序同时写时，不会写进同一个临时文件。
    pub fn save(&self, path: &Path) -> Result<(), String> {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let text = serde_json::to_string_pretty(self).map_err(|e| e.to_string())?;
        let mut tmp = path.as_os_str().to_owned();
        tmp.push(format!(
            ".{}.{}.tmp",
            std::process::id(),
            SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let tmp = PathBuf::from(tmp);
        let r = std::fs::write(&tmp, text).and_then(|_| std::fs::rename(&tmp, path));
        if r.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        r.map_err(|e| format!("写不了缓存文件 {}: {e}", path.display()))
    }
}

/// 计数和缓存。每次改动都先重新读文件：`check --fetch` 可能同时在用同一个文件。
pub struct Ledger {
    path: Option<PathBuf>,
    mem: Cache,
    warned: bool,
}

impl Ledger {
    pub fn new(path: Option<PathBuf>) -> Ledger {
        let mut l = Ledger {
            path,
            mem: Cache::default(),
            warned: false,
        };
        l.reload();
        l
    }

    fn reload(&mut self) {
        let Some(p) = &self.path else { return };
        match Cache::load(p) {
            Ok(c) => self.mem = c,
            Err(e) if !self.warned => {
                self.warned = true;
                warn!("OddsPapi {e}，先按内存里的计数算（下次写入会覆盖它）");
            }
            Err(_) => {}
        }
    }

    /// 读最新的文件 → 改 → 写回，整个过程锁住（`<文件>.lock`）：两个进程同时记账时，
    /// 后写的不会用自己手里的旧数把先写的覆盖掉。
    pub fn update(&mut self, f: impl FnOnce(&mut Cache)) {
        let lock = self.path.as_ref().and_then(|p| {
            let mut lp = p.as_os_str().to_owned();
            lp.push(".lock");
            let file = std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(PathBuf::from(lp))
                .ok()?;
            file.lock().ok()?;
            Some(file)
        });
        if self.path.is_some() && lock.is_none() && !self.warned {
            self.warned = true;
            warn!("OddsPapi 缓存文件加不了锁，和 check --fetch 同时运行时计数可能少记");
        }
        self.reload();
        f(&mut self.mem);
        if let Some(p) = &self.path
            && let Err(e) = self.mem.save(p)
        {
            warn!("OddsPapi {e}（请求计数重启后会丢）");
        }
        // 文件关闭时锁自动释放
        drop(lock);
    }

    /// 本月已用的请求数。
    pub fn used(&mut self, now: DateTime<Utc>) -> u32 {
        self.reload();
        self.mem.used_in(&month_key(now))
    }

    /// 记一次请求（发出前记：失败的请求也可能被计费）。
    pub fn count_request(&mut self, now: DateTime<Utc>) {
        let month = month_key(now);
        self.update(|c| {
            if c.month != month {
                c.month = month;
                c.used = 0;
            }
            c.used += 1;
        });
    }

    pub fn cache(&self) -> &Cache {
        &self.mem
    }

    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }
}

// ---------------------------------------------------------------------------
// 轮询节奏
// ---------------------------------------------------------------------------

/// 按距开赛时间选轮询间隔；不在任何档位内（太早或已开赛）返回 None。
pub fn tier_interval(
    tiers: &[PollTier],
    start: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Option<Duration> {
    let tts = start - now;
    if tts <= Duration::zero() {
        return None;
    }
    tiers
        .iter()
        .filter(|t| tts <= t.within)
        .map(|t| t.every)
        .min()
}

/// 本月能用于常规轮询的次数（扣掉保留的）。
pub fn usable(cfg: &OddsPapiConfig) -> u32 {
    cfg.monthly_requests.saturating_sub(cfg.reserve_requests)
}

/// 这个月的起止（UTC）：额度按自然月算。
fn month_bounds(now: DateTime<Utc>) -> (DateTime<Utc>, DateTime<Utc>) {
    let start = Utc
        .with_ymd_and_hms(now.year(), now.month(), 1, 0, 0, 0)
        .single()
        .expect("合法日期");
    (start, super::odds_api::month_end(now))
}

/// 月初就能用的次数：可用额度的十分之一（至少 5 次）。
pub fn burst(cfg: &OddsPapiConfig) -> f64 {
    let u = f64::from(usable(cfg));
    (u * 0.1).max(5.0).min(u)
}

/// 每秒攒下的次数：可用额度按整个月平均。
fn accrual_per_sec(cfg: &OddsPapiConfig, now: DateTime<Utc>) -> f64 {
    let (s, e) = month_bounds(now);
    f64::from(usable(cfg)) / (e - s).num_seconds().max(1) as f64
}

/// 现在还能花的次数：额度随时间平均攒下来（月初先给一份 [`burst`]），**没用完的留着以后用**。
/// 以前按“剩下的次数 / 剩下的时间”均摊，没有比赛的日子省下来的额度永远用不上，
/// 比赛当天仍然只能按平均的慢节奏拉。
pub fn tokens(cfg: &OddsPapiConfig, used: u32, now: DateTime<Utc>) -> f64 {
    let (s, e) = month_bounds(now);
    let frac = (now - s).num_seconds() as f64 / (e - s).num_seconds().max(1) as f64;
    let u = f64::from(usable(cfg));
    (u * frac.clamp(0.0, 1.0) + burst(cfg)).min(u) - f64::from(used)
}

/// 单独一场比赛从开始拉到开赛，按档位一共要拉多少次（同时进行的几场共用请求，所以几场
/// 加起来是上限）。`open_before` = 开赛前多久开始报价。
pub fn per_match_requests(tiers: &[PollTier], open_before: Duration) -> f64 {
    let span = open_before + Duration::minutes(POLL_LEAD_MINS);
    let mut points: Vec<Duration> = tiers
        .iter()
        .map(|t| t.within)
        .filter(|w| *w > Duration::zero() && *w < span)
        .collect();
    points.push(span);
    points.sort();
    points.dedup();
    let mut total = 0.0;
    let mut lo = Duration::zero();
    for hi in points {
        // 距开赛 (lo, hi] 这一段：within ≥ hi 的档位都适用，取最密的
        if let Some(every) = tiers
            .iter()
            .filter(|t| t.within >= hi)
            .map(|t| t.every)
            .min()
        {
            total += (hi - lo).num_seconds() as f64 / every.num_seconds().max(1) as f64;
        }
        lo = hi;
    }
    total
}

/// 一场要拉赔率的比赛：开赛时间，以及从什么时候开始拉（报价开放前半小时）。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Slot {
    pub start: DateTime<Utc>,
    pub poll_from: DateTime<Utc>,
}

impl Slot {
    fn pollable(&self, tiers: &[PollTier], now: DateTime<Utc>) -> bool {
        now >= self.poll_from && tier_interval(tiers, self.start, now).is_some()
    }
}

/// 下一次拉取的安排。
#[derive(Debug, Clone, PartialEq)]
pub struct Pace {
    /// 最早什么时候拉
    pub at: DateTime<Utc>,
    /// 按现在的额度，两次拉取的间隔
    pub interval: Duration,
    /// 现在能花的次数（已经扣掉留给之后开赛前的）
    pub spare: f64,
    /// 正在某场比赛开赛前最密的那一档里
    pub near_start: bool,
    /// 额度最早什么时候够拉一次（不看间隔）；失败重试也不能早于它
    pub ready: DateTime<Utc>,
}

/// 轮询节奏：按档位（离开赛越近越密）和额度决定下一次什么时候拉。
///
/// - 额度随时间攒（[`tokens`]），没比赛时省下的留到有比赛时用；
/// - 先给之后各场比赛开赛前最密的那一档（默认 2 小时内每 3 分钟）留够次数（扣掉到那时还能攒的），
///   剩下的才给离开赛还远的时候用：额度紧时宁可远期拉得慢，也不让开赛前那段没得拉；
/// - 额度不够按档位拉时，把间隔拉长、平均摊到这一段，不会前面拉得勤、后面断粮；
/// - `forced`（参考市场先动了，请求提前刷新）：只要有富余，过了最小间隔就拉。
///
/// 没有要拉的比赛（都还没到开始拉的时候、或者都开赛了）返回 None。
pub fn pace(
    cfg: &OddsPapiConfig,
    used: u32,
    now: DateTime<Utc>,
    last: Option<DateTime<Utc>>,
    slots: &[Slot],
    forced: bool,
) -> Option<Pace> {
    let desired = slots
        .iter()
        .filter(|s| s.pollable(&cfg.tiers, now))
        .filter_map(|s| tier_interval(&cfg.tiers, s.start, now))
        .min()?;
    let (_, month_end) = month_bounds(now);
    let rate = accrual_per_sec(cfg, now);
    let tokens = tokens(cfg, used, now);
    // 最密的一档（间隔最短）
    let fast = cfg
        .tiers
        .iter()
        .min_by_key(|t| (t.every, std::cmp::Reverse(t.within)))
        .expect("有比赛可拉说明至少有一档");
    // 各场开赛前最密那一档的时间段，合并重叠的
    let mut windows: Vec<(DateTime<Utc>, DateTime<Utc>)> = slots
        .iter()
        .filter(|s| s.start > now)
        .map(|s| ((s.start - fast.within).max(s.poll_from), s.start))
        .filter(|(a, b)| a < b)
        .collect();
    windows.sort();
    let mut merged: Vec<(DateTime<Utc>, DateTime<Utc>)> = Vec::new();
    for (a, b) in windows {
        match merged.last_mut() {
            Some((_, end)) if a <= *end => *end = (*end).max(b),
            _ => merged.push((a, b)),
        }
    }
    let every = fast.every.num_seconds().max(1) as f64;
    let current = merged.iter().find(|(a, b)| *a <= now && now < *b).copied();
    // 之后（还没开始的）各段要用的次数，扣掉到那一段结束时还能攒的：留着不动
    let mut reserve: f64 = 0.0;
    let mut need: f64 = 0.0;
    for (a, b) in merged.iter().filter(|(a, _)| *a > now && *a < month_end) {
        let end = (*b).min(month_end);
        need += (end - *a).num_seconds() as f64 / every;
        reserve = reserve.max(need - rate * (end - now).num_seconds() as f64);
    }
    let spare = tokens - reserve;
    let mut interval = match current {
        // 正在开赛前最密的一档：够就按档位，不够就把剩下的次数摊到这一段
        Some((_, b)) => {
            let left = (b - now).num_seconds() as f64;
            if spare >= left / every || spare < 1.0 {
                desired
            } else {
                Duration::seconds((left / spare).ceil() as i64).max(desired)
            }
        }
        // 离开赛还远：到下一段最密的档位开始之前，能花的次数够不够按档位拉
        None => {
            let until = merged
                .iter()
                .find(|(a, _)| *a > now)
                .map_or(month_end, |(a, _)| *a)
                .min(month_end);
            let span = (until - now).num_seconds().max(1) as f64;
            let capacity = spare + rate * span;
            let wanted = span / desired.num_seconds().max(1) as f64;
            if capacity >= wanted || capacity < 1.0 {
                desired
            } else {
                Duration::seconds((span / capacity).ceil() as i64).max(desired)
            }
        }
    };
    if forced {
        interval = cfg.min_interval;
    }
    interval = interval.max(cfg.min_interval);
    let ready = if spare < 1.0 {
        // 现在没有富余：等攒够一次
        let wait = ((1.0 - spare) / rate.max(1e-12)).ceil();
        (now + Duration::seconds(wait.min(40.0 * 86_400.0) as i64)).min(month_end.max(now))
    } else {
        now
    };
    let at = last.map_or(now, |l| l + interval).max(ready);
    Some(Pace {
        at,
        interval,
        spare,
        near_start: current.is_some(),
        ready,
    })
}

// ---------------------------------------------------------------------------
// HTTP
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub enum ApiError {
    /// 401：key 缺失或无效，重试没用
    BadKey(String),
    /// 403：套餐不含这个接口（或者这些公司），隔一段时间再试
    Forbidden(String),
    /// 429：等这么久再试
    RateLimited(Duration),
    /// 本月能用的次数用完了（没发出去）
    Budget,
    Other(String),
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ApiError::BadKey(c) => write!(f, "key 无效（{c}）"),
            ApiError::Forbidden(c) => write!(f, "没有权限（{c}），套餐可能不含这个接口"),
            ApiError::RateLimited(d) => write!(f, "被限流，{} 秒后再试", d.num_seconds()),
            ApiError::Budget => write!(f, "本月的请求次数用完了"),
            ApiError::Other(e) => write!(f, "{e}"),
        }
    }
}

pub fn classify_error(status: u16, body: &str, retry_after: Option<i64>) -> ApiError {
    let v: Option<serde_json::Value> = serde_json::from_str(body).ok();
    let code = v
        .as_ref()
        .and_then(|v| v.get("code"))
        .and_then(|c| c.as_str())
        .unwrap_or("")
        .to_string();
    let or = |c: String, d: &str| if c.is_empty() { d.to_string() } else { c };
    match status {
        401 => ApiError::BadKey(or(code, "unauthorized")),
        403 => ApiError::Forbidden(or(code, "forbidden")),
        429 => {
            let body_secs = v
                .as_ref()
                .and_then(|v| v.get("retryAfterSec"))
                .and_then(|x| x.as_f64())
                .map(|x| x.ceil() as i64);
            let secs = retry_after.or(body_secs).unwrap_or(1).clamp(1, 86_400);
            ApiError::RateLimited(Duration::seconds(secs))
        }
        _ => ApiError::Other(format!(
            "HTTP {status}: {}",
            body.chars().take(200).collect::<String>()
        )),
    }
}

pub struct Client {
    http: reqwest::Client,
    base: String,
    key: reqwest::header::HeaderValue,
}

impl Client {
    /// key 从环境变量读。
    pub fn from_env(cfg: &OddsPapiConfig) -> Result<Client, String> {
        let key = std::env::var(&cfg.api_key_env)
            .ok()
            .map(|k| k.trim().to_string())
            .filter(|k| !k.is_empty())
            .ok_or_else(|| format!("环境变量 {} 未设置", cfg.api_key_env))?;
        Client::new(cfg, &key)
    }

    pub fn new(cfg: &OddsPapiConfig, key: &str) -> Result<Client, String> {
        let mut key = reqwest::header::HeaderValue::from_str(key)
            .map_err(|_| "OddsPapi API key 含有非法字符".to_string())?;
        // 标记为敏感：调试输出里不会打印
        key.set_sensitive(true);
        let http = crate::net::keyed_client()
            .timeout(std::time::Duration::from_secs(20))
            .build()
            .map_err(|e| format!("HTTP 客户端初始化失败: {e}"))?;
        Ok(Client {
            http,
            base: format!("{}/{LANG}", cfg.base_url.trim().trim_end_matches('/')),
            key,
        })
    }

    /// GET，参数按表单格式编码（公司 slug 里可能有 `+`，比如 pinnacle+5）。
    pub async fn get(&self, path: &str, query: &[(&str, String)]) -> Result<String, ApiError> {
        let mut url = reqwest::Url::parse(&format!("{}{path}", self.base))
            .map_err(|e| ApiError::Other(format!("地址不对: {e}")))?;
        if !query.is_empty() {
            let mut q = url.query_pairs_mut();
            for (k, v) in query {
                q.append_pair(k, v);
            }
        }
        let resp = self
            .http
            .get(url)
            .header("X-API-Key", self.key.clone())
            .send()
            .await
            // without_url：错误信息里不带地址
            .map_err(|e| ApiError::Other(e.without_url().to_string()))?;
        let status = resp.status().as_u16();
        let retry_after = resp
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<i64>().ok());
        let text = crate::net::read_text_limited(resp, crate::net::MAX_BODY)
            .await
            .map_err(ApiError::Other)?;
        if (200..300).contains(&status) {
            Ok(text)
        } else {
            Err(classify_error(status, &text, retry_after))
        }
    }
}

/// 一轮请求：每发一个请求先记账。
pub struct Session<'a> {
    pub client: &'a Client,
    pub cfg: &'a OddsPapiConfig,
    pub ledger: &'a mut Ledger,
    /// 这次运行里已经查过、确认没有整场胜负盘口的项目（不再反复查目录）
    pub no_outcomes: &'a mut HashMap<String, String>,
    /// 这一轮发了几个请求
    pub requests: u32,
    /// 本月最多用到这么多次（轮询：扣掉保留的；`check --fetch`：整个套餐）。每个请求发出前
    /// 都核对：一轮里要查目录、找比赛、拉赔率好几个请求，以前只在一轮开始前看一次，会用穿保留额度
    pub limit: u32,
}

impl Session<'_> {
    async fn get(&mut self, path: &str, query: &[(&str, String)]) -> Result<String, ApiError> {
        let now = Utc::now();
        if self.ledger.used(now) >= self.limit {
            return Err(ApiError::Budget);
        }
        self.ledger.count_request(now);
        self.requests += 1;
        self.client.get(path, query).await
    }

    /// 整场胜负盘口的结果 id：先看缓存，没有就查目录（一次请求，结果永久缓存）。
    /// `Ok(Err(..))` = 这个项目没有这种盘口。
    pub async fn outcomes(
        &mut self,
        sport_id: u32,
        three_way: bool,
        market: PapiMarket,
    ) -> Result<Result<OutcomeIds, String>, ApiError> {
        let key = outcomes_key(sport_id, three_way, market);
        if let Some(ids) = self.ledger.cache().outcomes.get(&key) {
            return Ok(Ok(*ids));
        }
        if let Some(e) = self.no_outcomes.get(&key) {
            return Ok(Err(e.clone()));
        }
        let text = self
            .get("/markets", &[("sportId", sport_id.to_string())])
            .await?;
        let defs = parse_markets(&text).map_err(ApiError::Other)?;
        // 同一份目录里两路、三路、晋级能找到的都存下来，省请求
        let mut found = Vec::new();
        for (tw, mk) in [
            (false, PapiMarket::Winner),
            (true, PapiMarket::Winner),
            (false, PapiMarket::ToQualify),
        ] {
            if let Ok(ids) = pick_outcomes(&defs, sport_id, tw, mk) {
                found.push((outcomes_key(sport_id, tw, mk), ids));
            }
        }
        if !found.is_empty() {
            self.ledger.update(|c| c.outcomes.extend(found));
        }
        match pick_outcomes(&defs, sport_id, three_way, market) {
            Ok(ids) => Ok(Ok(ids)),
            Err(e) => {
                self.no_outcomes.insert(key, e.clone());
                Ok(Err(e))
            }
        }
    }

    /// 某个项目在一段时间内开赛的比赛。
    pub async fn fixtures(
        &mut self,
        sport_id: u32,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<Fixture>, ApiError> {
        let text = self
            .get(
                "/fixtures",
                &[
                    ("sportId", sport_id.to_string()),
                    ("startTimeFrom", from.timestamp().to_string()),
                    ("startTimeTo", to.timestamp().to_string()),
                ],
            )
            .await?;
        parse_fixtures(&text).map_err(ApiError::Other)
    }

    /// 这些比赛的主盘赔率（每 100 场一个请求）。
    pub async fn odds(&mut self, fixture_ids: &[String]) -> Result<Vec<Fixture>, ApiError> {
        let mut out = Vec::new();
        for chunk in fixture_ids.chunks(MAX_FIXTURES_PER_CALL) {
            out.extend(self.odds_chunk(chunk).await?);
        }
        Ok(out)
    }

    /// 一个请求：最多 100 场的主盘赔率。
    pub async fn odds_chunk(&mut self, fixture_ids: &[String]) -> Result<Vec<Fixture>, ApiError> {
        let books = self
            .cfg
            .bookmakers
            .iter()
            .map(|b| b.trim().to_ascii_lowercase())
            .filter(|b| !b.is_empty() && !is_reference_book(b))
            .collect::<Vec<_>>()
            .join(",");
        let ids = &fixture_ids[..fixture_ids.len().min(MAX_FIXTURES_PER_CALL)];
        let text = self
            .get(
                "/fixtures/odds/main",
                &[("fixtureIds", ids.join(",")), ("bookmakers", books)],
            )
            .await?;
        parse_fixtures(&text).map_err(ApiError::Other)
    }
}

// ---------------------------------------------------------------------------
// 轮询任务
// ---------------------------------------------------------------------------

/// 要接 OddsPapi 的一场比赛。
#[derive(Debug, Clone)]
pub struct OddsPapiMarket {
    pub id: MarketId,
    pub target: OddsPapiTarget,
    /// 配置里的开赛时间
    pub start: DateTime<Utc>,
    /// 开赛前多久开始报价（时间表的 `open_before`）。再早半小时开始拉，更早拉了也用不上
    pub open_before: Duration,
}

/// 报价开放前多久开始拉赔率（第一次要找比赛、等赔率到位）。
pub const POLL_LEAD_MINS: i64 = 30;

/// 一场比赛的轮询状态。
struct Tracked {
    m: OddsPapiMarket,
    /// 现在用的开赛时间（OddsPapi 改期后跟着变，轮询档位按它算）
    start: DateTime<Utc>,
    key: String,
    fixture: Option<String>,
    misses: u32,
    /// 已经发过“来源失效”：恢复前不重复发
    lost: bool,
    /// OddsPapi 说比赛已经开始或结束：不再拉
    done: bool,
    /// 上一次报价是空的（避免每轮都打同样的警告）
    empty: bool,
    /// 找不到（或找到多场）之后，到这个时间前不再找：每找一次都要花一次请求
    discover_after: Option<DateTime<Utc>>,
}

impl Tracked {
    fn new(m: OddsPapiMarket, cache: &Cache) -> Tracked {
        let key = fixture_key(&m.target, m.start);
        let fixture = m.target.fixture_id.clone().or_else(|| {
            cache
                .fixtures
                .get(&m.id)
                .filter(|c| c.key == key)
                .map(|c| c.fixture_id.clone())
        });
        Tracked {
            start: m.start,
            key,
            fixture,
            m,
            misses: 0,
            lost: false,
            done: false,
            empty: false,
            discover_after: None,
        }
    }

    fn pinned(&self) -> bool {
        self.m.target.fixture_id.is_some()
    }

    fn a(&self) -> &str {
        &self.m.target.names[0]
    }

    fn b(&self) -> &str {
        &self.m.target.names[1]
    }

    fn three_way(&self) -> bool {
        self.m.target.names.len() == 3
    }

    fn slot(&self) -> Slot {
        Slot {
            start: self.start,
            poll_from: self.start - self.m.open_before - Duration::minutes(POLL_LEAD_MINS),
        }
    }

    fn pollable(&self, tiers: &[PollTier], now: DateTime<Utc>) -> bool {
        !self.done && self.slot().pollable(tiers, now)
    }
}

/// 清掉早就开赛的比赛（键里最后一段是配置的开赛时间）：缓存文件不会越积越大。
fn prune_fixture_cache(ledger: &mut Ledger, now: DateTime<Utc>) {
    let cutoff = (now - Duration::days(FIXTURE_CACHE_DAYS)).timestamp();
    let old = |c: &CachedFixture| {
        c.key
            .rsplit('|')
            .next()
            .and_then(|t| t.parse::<i64>().ok())
            .is_some_and(|t| t < cutoff)
    };
    if ledger.cache().fixtures.values().any(old) {
        ledger.update(|c| c.fixtures.retain(|_, f| !old(f)));
    }
}

fn lose(t: &mut Tracked, reason: String, ev_tx: &UnboundedSender<Event>) {
    if !t.lost {
        t.lost = true;
        warn!(market = %t.m.id, "{reason}");
        let _ = ev_tx.send(Event::AnchorLost {
            market: t.m.id.clone(),
            source: SOURCE.into(),
            reason,
        });
    }
}

fn forget_fixture(t: &mut Tracked, ledger: &mut Ledger) {
    if t.pinned() {
        return;
    }
    t.fixture = None;
    let id = t.m.id.clone();
    ledger.update(|c| {
        c.fixtures.remove(&id);
    });
}

fn miss(
    t: &mut Tracked,
    cfg: &OddsPapiConfig,
    ledger: &mut Ledger,
    ev_tx: &UnboundedSender<Event>,
) {
    t.misses += 1;
    if t.misses >= cfg.misses_before_lost {
        let reason = format!(
            "连续 {} 次在 OddsPapi 里找不到这场比赛（下架、改期或队名对不上；可以用 check --fetch 看候选）",
            t.misses
        );
        lose(t, reason, ev_tx);
        forget_fixture(t, ledger);
    }
}

/// 拉一轮：查目录（必要时）→ 找比赛（必要时）→ 拉赔率 → 发给引擎。返回拉到赔率的比赛数。
async fn poll_once(
    sess: &mut Session<'_>,
    ms: &mut [Tracked],
    ev_tx: &UnboundedSender<Event>,
    now: DateTime<Utc>,
) -> Result<usize, ApiError> {
    let cfg = sess.cfg;
    let active: Vec<usize> = (0..ms.len())
        .filter(|&i| ms[i].pollable(&cfg.tiers, now))
        .collect();
    // 1. 整场胜负盘口的结果 id
    let mut ids_of: HashMap<usize, OutcomeIds> = HashMap::new();
    for &i in &active {
        let (sport, tw) = (ms[i].m.target.sport_id, ms[i].three_way());
        match sess.outcomes(sport, tw, ms[i].m.target.market).await? {
            Ok(ids) => {
                ids_of.insert(i, ids);
            }
            Err(e) => lose(&mut ms[i], format!("OddsPapi：{e}"), ev_tx),
        }
    }
    // 2. 还没对上比赛的，按项目一起找（每个项目一个请求）
    let mut need: BTreeMap<u32, Vec<usize>> = BTreeMap::new();
    for &i in &active {
        if ids_of.contains_key(&i)
            && ms[i].fixture.is_none()
            && ms[i].discover_after.is_none_or(|t| now >= t)
        {
            need.entry(ms[i].m.target.sport_id).or_default().push(i);
        }
    }
    for (sport, idx) in need {
        let from = idx.iter().map(|&i| ms[i].start).min().expect("非空") - cfg.match_window;
        let to = idx.iter().map(|&i| ms[i].start).max().expect("非空") + cfg.match_window;
        let fixtures = sess.fixtures(sport, from, to).await?;
        for i in idx {
            let t = &mut ms[i];
            match find_fixture(&fixtures, t.a(), t.b(), t.start, cfg.match_window) {
                FixtureMatch::Found(f, _) => {
                    info!(market = %t.m.id, fixture = %f.fixture_id, "OddsPapi 找到比赛：{}", f.names());
                    t.fixture = Some(f.fixture_id.clone());
                    let (id, cached) = (
                        t.m.id.clone(),
                        CachedFixture {
                            fixture_id: f.fixture_id.clone(),
                            key: t.key.clone(),
                        },
                    );
                    sess.ledger.update(|c| {
                        c.fixtures.insert(id, cached);
                    });
                }
                FixtureMatch::Ambiguous(n) => {
                    t.discover_after = Some(now + Duration::minutes(DISCOVERY_RETRY_MINS));
                    lose(
                        t,
                        format!(
                            "OddsPapi 里按队名和时间找到 {n} 场比赛（同日多场？），请在 [markets.oddspapi] 写 fixture_id"
                        ),
                        ev_tx,
                    )
                }
                FixtureMatch::NotFound => {
                    t.discover_after = Some(now + Duration::minutes(DISCOVERY_RETRY_MINS));
                    miss(t, cfg, sess.ledger, ev_tx)
                }
            }
        }
    }
    // 3. 赔率：所有对上的比赛一起拉
    let with_fx: Vec<usize> = active
        .iter()
        .copied()
        .filter(|i| ids_of.contains_key(i) && ms[*i].fixture.is_some())
        .collect();
    let (mut sent, reissued) = deliver(sess, ms, &with_fx, &ids_of, ev_tx).await?;
    // 比赛换了新 id：这一轮就把新比赛的赔率拉回来（多花一次请求），不用等下一轮（可能几十分钟后）
    if !reissued.is_empty() {
        sent += deliver(sess, ms, &reissued, &ids_of, ev_tx).await?.0;
    }
    Ok(sent)
}

/// 处理一场比赛在赔率响应里的结果。
enum Applied {
    Sent,
    /// 换了新的比赛 id，还没拉到新比赛的赔率
    Reissued,
    Nothing,
}

/// 拉这些比赛的赔率（每 100 场一个请求）并发给引擎。一批处理完再拉下一批：后面的请求失败，
/// 前面已经花了额度拉回来的不会丢。返回发出赔率的场数和换了新 id 的比赛。
async fn deliver(
    sess: &mut Session<'_>,
    ms: &mut [Tracked],
    idx: &[usize],
    ids_of: &HashMap<usize, OutcomeIds>,
    ev_tx: &UnboundedSender<Event>,
) -> Result<(usize, Vec<usize>), ApiError> {
    let mut fixture_ids: Vec<String> = idx.iter().filter_map(|&i| ms[i].fixture.clone()).collect();
    fixture_ids.sort();
    fixture_ids.dedup();
    let mut sent = 0;
    let mut reissued = Vec::new();
    for chunk in fixture_ids.chunks(MAX_FIXTURES_PER_CALL) {
        let fixtures = sess.odds_chunk(chunk).await?;
        let got = Utc::now();
        let by_id: HashMap<&str, &Fixture> = fixtures
            .iter()
            .map(|f| (f.fixture_id.as_str(), f))
            .collect();
        for &i in idx {
            let Some(fid) = ms[i].fixture.clone().filter(|f| chunk.contains(f)) else {
                continue;
            };
            let fx = by_id.get(fid.as_str()).copied();
            match apply_fixture(sess, &mut ms[i], &fid, fx, ids_of[&i], ev_tx, got) {
                Applied::Sent => sent += 1,
                Applied::Reissued => reissued.push(i),
                Applied::Nothing => {}
            }
        }
    }
    Ok((sent, reissued))
}

fn apply_fixture(
    sess: &mut Session<'_>,
    t: &mut Tracked,
    fid: &str,
    fx: Option<&Fixture>,
    ids: OutcomeIds,
    ev_tx: &UnboundedSender<Event>,
    got: DateTime<Utc>,
) -> Applied {
    let cfg = sess.cfg;
    let Some(fx) = fx else {
        miss(t, cfg, sess.ledger, ev_tx);
        return Applied::Nothing;
    };
    match fx.status_id() {
        Some(3 | 4) => {
            let reissued = fx
                .reissued_fixture_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty() && *s != fid);
            return match reissued {
                Some(new) if !t.pinned() => {
                    info!(market = %t.m.id, old = %fid, new = %new, "OddsPapi：这场比赛换了新的 id，改用新的");
                    t.fixture = Some(new.to_string());
                    let (id, cached) = (
                        t.m.id.clone(),
                        CachedFixture {
                            fixture_id: new.to_string(),
                            key: t.key.clone(),
                        },
                    );
                    sess.ledger.update(|c| {
                        c.fixtures.insert(id, cached);
                    });
                    Applied::Reissued
                }
                _ => {
                    lose(t, "OddsPapi 显示这场比赛已取消（或撤下）".into(), ev_tx);
                    if t.pinned() {
                        // 配置里写死的比赛 id 不会自己变：不再拉它（每次都花额度），改配置后重启
                        t.done = true;
                    } else {
                        forget_fixture(t, sess.ledger);
                    }
                    Applied::Nothing
                }
            };
        }
        Some(1 | 2) => {
            if let Some(start) = fx.start() {
                let _ = ev_tx.send(Event::StartTime {
                    market: t.m.id.clone(),
                    source: SOURCE.into(),
                    start,
                });
            }
            lose(t, "OddsPapi 显示比赛已经开始（或结束）".into(), ev_tx);
            t.done = true;
            return Applied::Nothing;
        }
        _ => {}
    }
    let Some(a_is_p1) = fx
        .participants
        .as_ref()
        .and_then(|p| orientation(p, &t.m.target.names[0], &t.m.target.names[1]))
    else {
        lose(
            t,
            format!(
                "OddsPapi 比赛 {fid} 的队名（{}）和配置（{} / {}）对不上",
                fx.names(),
                t.a(),
                t.b()
            ),
            ev_tx,
        );
        forget_fixture(t, sess.ledger);
        return Applied::Nothing;
    };
    if let Some(start) = fx.start() {
        if start != t.start {
            info!(market = %t.m.id, "OddsPapi 开赛时间 {start}（之前 {}）", t.start);
            t.start = start;
        }
        let _ = ev_tx.send(Event::StartTime {
            market: t.m.id.clone(),
            source: SOURCE.into(),
            start,
        });
    }
    let results = quotes_for(fx, &ids, a_is_p1, &cfg.bookmakers, got);
    for r in &results {
        if let Some(n) = &r.note {
            debug!(market = %t.m.id, bookmaker = %r.bookmaker, "OddsPapi 不用这家：{n}");
        }
    }
    let quotes: Vec<BookQuote> = results.into_iter().filter_map(|r| r.quote).collect();
    if quotes.is_empty() && !t.empty {
        warn!(market = %t.m.id, "OddsPapi 上这场暂时没有可用的公司报价（停盘、断线或没开盘），清掉旧报价");
    }
    t.empty = quotes.is_empty();
    if t.lost {
        info!(market = %t.m.id, "OddsPapi 恢复：重新拿到这场的赔率");
    }
    t.lost = false;
    t.misses = 0;
    // 完整快照：不在里面的公司（停盘、断线）由引擎移除
    let _ = ev_tx.send(Event::Odds {
        market: t.m.id.clone(),
        source: SOURCE.into(),
        quotes,
    });
    Applied::Sent
}

/// 睡到 `deadline`；期间有这些市场要求提前刷新就提前醒（返回 true）。
async fn sleep_or_refresh(
    deadline: DateTime<Utc>,
    refresh: &RefreshSignal,
    ours: &HashSet<MarketId>,
) -> bool {
    let wait = (deadline - Utc::now()).to_std().unwrap_or_default();
    let until = tokio::time::Instant::now() + wait;
    loop {
        tokio::select! {
            _ = tokio::time::sleep_until(until) => return false,
            _ = refresh.notified() => {
                if refresh.take().iter().any(|id| ours.contains(id)) {
                    return true;
                }
            }
        }
    }
}

fn human(d: Duration) -> String {
    let s = d.num_seconds();
    if s >= 3600 {
        format!("{:.1} 小时", s as f64 / 3600.0)
    } else if s >= 60 {
        format!("{} 分钟", s / 60)
    } else {
        format!("{s} 秒")
    }
}

/// 轮询任务。一次请求拉所有比赛，按最近一场的档位和本月剩余额度决定间隔；
/// `refresh` 里出现的市场（例如参考市场大幅漂移）会在额度允许下提前刷新。
pub async fn run(
    cfg: OddsPapiConfig,
    markets: Vec<OddsPapiMarket>,
    ev_tx: UnboundedSender<Event>,
    refresh: RefreshSignal,
    cache_path: Option<PathBuf>,
) {
    let client = match Client::from_env(&cfg) {
        Ok(c) => c,
        Err(e) => {
            error!("{e}，OddsPapi 不启用");
            return;
        }
    };
    run_with(cfg, client, markets, ev_tx, refresh, cache_path).await
}

pub async fn run_with(
    cfg: OddsPapiConfig,
    client: Client,
    markets: Vec<OddsPapiMarket>,
    ev_tx: UnboundedSender<Event>,
    refresh: RefreshSignal,
    cache_path: Option<PathBuf>,
) {
    let mut ledger = Ledger::new(cache_path);
    prune_fixture_cache(&mut ledger, Utc::now());
    let ours: HashSet<MarketId> = markets.iter().map(|m| m.id.clone()).collect();
    let mut ms: Vec<Tracked> = markets
        .into_iter()
        .map(|m| Tracked::new(m, ledger.cache()))
        .collect();
    let mut no_outcomes: HashMap<String, String> = HashMap::new();
    let slots = |ms: &[Tracked]| -> Vec<Slot> {
        ms.iter().filter(|t| !t.done).map(Tracked::slot).collect()
    };
    {
        let now = Utc::now();
        let used = ledger.used(now);
        info!(
            markets = ms.len(),
            used,
            monthly = cfg.monthly_requests,
            cache = %ledger.path().map_or("（只在内存里）".into(), |p| p.display().to_string()),
            "OddsPapi 已启动，本月已用 {used}/{} 次，现在可用约 {:.0} 次",
            cfg.monthly_requests,
            tokens(&cfg, used, now).max(0.0)
        );
    }
    let mut last_fetch: Option<DateTime<Utc>> = None;
    let mut retry_at: Option<DateTime<Utc>> = None;
    let mut fail_streak: u32 = 0;
    let mut paused_until: Option<DateTime<Utc>> = None;
    let mut rate_backoff = Duration::seconds(30);
    let mut forced = false;
    let mut out_warned: Option<String> = None;
    let mut last_interval: Option<Duration> = None;
    loop {
        let now = Utc::now();
        if refresh.take().iter().any(|id| ours.contains(id)) {
            forced = true;
        }
        if let Some(until) = paused_until {
            if now < until {
                tokio::time::sleep((until - now).to_std().unwrap_or_default()).await;
                continue;
            }
            paused_until = None;
        }
        let used = ledger.used(now);
        if used >= usable(&cfg) {
            let month = month_key(now);
            if out_warned.as_deref() != Some(month.as_str()) {
                out_warned = Some(month);
                error!(
                    "OddsPapi 本月请求已用 {used} 次（每月 {}，保留 {}），暂停到下个月；期间这些比赛没有 OddsPapi 赔率",
                    cfg.monthly_requests, cfg.reserve_requests
                );
            }
            forced = false;
            tokio::time::sleep(std::time::Duration::from_secs(600)).await;
            continue;
        }
        let Some(plan) = pace(&cfg, used, now, last_fetch, &slots(&ms), forced) else {
            // 现在没有要拉的比赛：睡到最近一场开始拉（最多 10 分钟醒一次看看）
            forced = false;
            let next = slots(&ms)
                .iter()
                .filter(|s| s.start > now)
                .map(|s| s.poll_from)
                .min()
                .unwrap_or(now + Duration::minutes(10))
                .clamp(now + Duration::seconds(1), now + Duration::minutes(10));
            sleep_or_refresh(next, &refresh, &ours).await;
            continue;
        };
        if last_interval != Some(plan.interval) {
            last_interval = Some(plan.interval);
            info!(
                spare = plan.spare,
                near_start = plan.near_start,
                "OddsPapi 现在每 {}拉一次（本月已用 {used}/{} 次，富余约 {:.0} 次）",
                human(plan.interval),
                cfg.monthly_requests,
                plan.spare.max(0.0)
            );
        }
        let interval = plan.interval;
        // 失败后按退避重试（不用等满间隔），但额度不够时也得等
        let due = retry_at.map_or(plan.at, |r| r.max(plan.ready));
        if due > now {
            if sleep_or_refresh(due, &refresh, &ours).await {
                forced = true;
            }
            continue;
        }
        forced = false;
        let mut sess = Session {
            client: &client,
            cfg: &cfg,
            ledger: &mut ledger,
            no_outcomes: &mut no_outcomes,
            requests: 0,
            limit: usable(&cfg),
        };
        let result = poll_once(&mut sess, &mut ms, &ev_tx, now).await;
        let requests = sess.requests;
        match result {
            Ok(n) => {
                last_fetch = Some(now);
                retry_at = None;
                fail_streak = 0;
                rate_backoff = Duration::seconds(30);
                let used = ledger.used(Utc::now());
                info!(
                    "OddsPapi 已刷新 {n} 场（这轮 {requests} 次请求，本月已用 {used}/{}），下次约 {}后",
                    cfg.monthly_requests,
                    human(interval)
                );
            }
            Err(ApiError::BadKey(code)) => {
                error!(
                    "OddsPapi key 无效（{code}），停止轮询：检查环境变量 {}",
                    cfg.api_key_env
                );
                return;
            }
            Err(ApiError::Forbidden(code)) => {
                error!("OddsPapi 拒绝访问（{code}）：套餐可能不含这个接口或这些公司，1 小时后再试");
                paused_until = Some(Utc::now() + Duration::hours(1));
            }
            Err(ApiError::Budget) => {
                // 一轮里的请求把可用次数用完了：回到循环顶上按“已用完”处理
                last_fetch = Some(now);
                retry_at = None;
            }
            Err(ApiError::RateLimited(wait)) => {
                let wait = wait.max(rate_backoff);
                warn!("OddsPapi 限流（429），{} 秒后再试", wait.num_seconds());
                paused_until = Some(Utc::now() + wait);
                rate_backoff = (rate_backoff * 2).min(Duration::minutes(10));
            }
            Err(ApiError::Other(e)) => {
                // 连续失败按指数退避：每次重试都要花额度，不能每分钟打一次
                fail_streak += 1;
                let backoff = (cfg.min_interval * 2i32.pow(fail_streak.min(10) - 1)).min(interval);
                warn!("OddsPapi 请求失败：{e}；{}后重试", human(backoff));
                retry_at = Some(Utc::now() + backoff);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// check --fetch
// ---------------------------------------------------------------------------

/// `check --fetch` 里一场比赛的核对结果。
#[derive(Debug, Clone, Default)]
pub struct CheckMarket {
    pub market: MarketId,
    /// 对上的比赛
    pub fixture: Option<CheckFixture>,
    pub books: Vec<BookResult>,
    pub problem: Option<String>,
    /// 找不到时的候选比赛
    pub nearby: Vec<String>,
}

/// `check --fetch` 对上的比赛。
#[derive(Debug, Clone)]
pub struct CheckFixture {
    pub id: String,
    /// “participant1 vs participant2”
    pub names: String,
    pub start: Option<DateTime<Utc>>,
    /// 我们的 A 是不是 participant1
    pub a_is_p1: bool,
    pub league: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct CheckReport {
    pub used_before: u32,
    pub used_after: u32,
    pub requests: u32,
    pub markets: Vec<CheckMarket>,
    pub error: Option<String>,
}

/// 只读核对：找比赛、拉一次赔率，不发给引擎。会花请求额度（计入缓存文件里的计数）。
pub async fn check(
    cfg: &OddsPapiConfig,
    client: &Client,
    markets: &[OddsPapiMarket],
    cache_path: Option<PathBuf>,
    now: DateTime<Utc>,
) -> CheckReport {
    let mut ledger = Ledger::new(cache_path);
    let mut report = CheckReport {
        used_before: ledger.used(now),
        ..Default::default()
    };
    let mut no_outcomes = HashMap::new();
    let mut sess = Session {
        client,
        cfg,
        ledger: &mut ledger,
        no_outcomes: &mut no_outcomes,
        requests: 0,
        // 核对时可以用保留的那部分（保留就是为了这个）
        limit: cfg.monthly_requests,
    };
    let result = check_inner(&mut sess, markets, now, &mut report).await;
    report.requests = sess.requests;
    if let Err(e) = result {
        report.error = Some(e.to_string());
    }
    report.used_after = ledger.used(Utc::now());
    report
}

async fn check_inner(
    sess: &mut Session<'_>,
    markets: &[OddsPapiMarket],
    now: DateTime<Utc>,
    report: &mut CheckReport,
) -> Result<(), ApiError> {
    let cfg = sess.cfg;
    let mut rows: Vec<CheckMarket> = markets
        .iter()
        .map(|m| CheckMarket {
            market: m.id.clone(),
            ..Default::default()
        })
        .collect();
    let mut ids_of: HashMap<usize, OutcomeIds> = HashMap::new();
    for (i, m) in markets.iter().enumerate() {
        if m.start <= now {
            rows[i].problem = Some("已经开赛".into());
            continue;
        }
        match sess
            .outcomes(
                m.target.sport_id,
                m.target.names.len() == 3,
                m.target.market,
            )
            .await?
        {
            Ok(ids) => {
                ids_of.insert(i, ids);
            }
            Err(e) => rows[i].problem = Some(e),
        }
    }
    // 找比赛：写了 fixture_id 的直接用，其余按项目一起找（核对时不用缓存，重新找一遍）
    let mut fixture_of: HashMap<usize, String> = HashMap::new();
    let mut need: BTreeMap<u32, Vec<usize>> = BTreeMap::new();
    for &i in ids_of.keys() {
        match &markets[i].target.fixture_id {
            Some(f) => {
                fixture_of.insert(i, f.clone());
            }
            None => need.entry(markets[i].target.sport_id).or_default().push(i),
        }
    }
    for (sport, idx) in need {
        let from = idx.iter().map(|&i| markets[i].start).min().expect("非空") - cfg.match_window;
        let to = idx.iter().map(|&i| markets[i].start).max().expect("非空") + cfg.match_window;
        let fixtures = sess.fixtures(sport, from, to).await?;
        for i in idx {
            let m = &markets[i];
            let names = &m.target.names;
            match find_fixture(&fixtures, &names[0], &names[1], m.start, cfg.match_window) {
                FixtureMatch::Found(f, _) => {
                    fixture_of.insert(i, f.fixture_id.clone());
                    let (id, cached) = (
                        m.id.clone(),
                        CachedFixture {
                            fixture_id: f.fixture_id.clone(),
                            key: fixture_key(&m.target, m.start),
                        },
                    );
                    sess.ledger.update(|c| {
                        c.fixtures.insert(id, cached);
                    });
                }
                FixtureMatch::Ambiguous(n) => {
                    rows[i].problem = Some(format!("按队名和时间找到 {n} 场比赛，请写 fixture_id"));
                    rows[i].nearby = nearby(&fixtures, m.start, cfg.match_window, 8);
                }
                FixtureMatch::NotFound => {
                    rows[i].problem = Some(format!(
                        "开赛前后 {} 小时内找不到 {} vs {}（队名写法不同？可以写 names 或 fixture_id）",
                        cfg.match_window.num_hours(),
                        names[0],
                        names[1]
                    ));
                    rows[i].nearby = nearby(&fixtures, m.start, cfg.match_window, 8);
                }
            }
        }
    }
    let mut ids: Vec<String> = fixture_of.values().cloned().collect();
    ids.sort();
    ids.dedup();
    if !ids.is_empty() {
        let fixtures = sess.odds(&ids).await?;
        let got = Utc::now();
        for (i, fid) in &fixture_of {
            let m = &markets[*i];
            let Some(fx) = fixtures.iter().find(|f| &f.fixture_id == fid) else {
                rows[*i].problem = Some(format!("赔率响应里没有比赛 {fid}"));
                continue;
            };
            let names = &m.target.names;
            let Some(a_is_p1) = fx
                .participants
                .as_ref()
                .and_then(|p| orientation(p, &names[0], &names[1]))
            else {
                rows[*i].problem = Some(format!(
                    "比赛 {fid} 的队名（{}）和配置（{} / {}）对不上",
                    fx.names(),
                    names[0],
                    names[1]
                ));
                continue;
            };
            rows[*i].fixture = Some(CheckFixture {
                id: fid.clone(),
                names: fx.names(),
                start: fx.start(),
                a_is_p1,
                league: fx.tournament_name().map(String::from),
            });
            if !fx.upcoming() {
                rows[*i].problem = Some(format!(
                    "OddsPapi 显示这场的状态是 {}（不是未开始）",
                    fx.status_id().map_or("?".into(), |s| s.to_string())
                ));
                continue;
            }
            rows[*i].books = quotes_for(fx, &ids_of[i], a_is_p1, &cfg.bookmakers, got);
        }
    }
    report.markets = rows;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn t(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }

    fn participants(p1: &str, p2: &str) -> serde_json::Value {
        json!({
            "participant1Id": 1, "participant1Name": p1, "participant1ShortName": p1,
            "participant1Abbr": null,
            "participant2Id": 2, "participant2Name": p2, "participant2ShortName": p2,
            "participant2Abbr": null
        })
    }

    fn row(outcome: i64, price: f64) -> serde_json::Value {
        json!({
            "outcomeId": outcome, "playerId": 0, "price": price, "active": true,
            "changedAt": 1_797_000_000_000i64, "bookmaker": "x", "marketId": 171,
            "marketActive": true, "mainLine": true
        })
    }

    fn meta(rotated: bool) -> serde_json::Value {
        json!({"bookmaker": "x", "hasOdds": true, "staleOdds": false, "suspended": false,
               "participantsRotated": rotated, "updatedAt": "2026-12-17T00:00:00+00:00"})
    }

    /// 一场 CS2 比赛（participant1 = Heroic，participant2 = PURE），各家报 (p1, p2, 是否对调)。
    fn fixture(id: &str, books: &[(&str, f64, f64, bool)]) -> serde_json::Value {
        let mut odds = serde_json::Map::new();
        let mut metas = serde_json::Map::new();
        for (b, p1, p2, rot) in books {
            odds.insert(
                (*b).into(),
                json!({
                    format!("{id}:{b}:171:0"): row(171, *p1),
                    format!("{id}:{b}:172:0"): row(172, *p2),
                }),
            );
            metas.insert((*b).into(), meta(*rot));
        }
        json!({
            "fixtureId": id, "reissuedFixtureId": null, "previousFixtureId": null,
            "status": {"live": false, "statusId": 0, "statusName": "Upcoming"},
            "sport": {"sportId": 17, "sportName": "ESport Counter-Strike"},
            "tournament": {"tournamentId": 1, "tournamentName": "BLAST", "categoryName": "Intl"},
            "startTime": 1_797_854_400i64,
            "participants": participants("Heroic", "PURE"),
            "odds": odds, "bookmakers": metas
        })
    }

    const IDS: OutcomeIds = OutcomeIds {
        one: 171,
        two: 172,
        draw: None,
    };

    fn books(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn sport_ids_cover_esports_and_flag_them() {
        assert_eq!(sport_id_for("cs2"), Some(17));
        assert_eq!(sport_id_for("CS:GO"), Some(17));
        assert_eq!(sport_id_for("Dota 2"), Some(16));
        assert_eq!(sport_id_for("lol"), Some(18));
        assert_eq!(sport_id_for("valorant"), Some(61));
        assert_eq!(sport_id_for("nba"), Some(11));
        assert_eq!(sport_id_for("basketball_nba"), Some(11));
        assert_eq!(sport_id_for("icehockey_nhl"), Some(15));
        assert_eq!(sport_id_for("soccer_epl"), Some(10));
        assert_eq!(sport_id_for("curling"), None);
        assert!(is_esport(17) && is_esport(61) && is_esport(83));
        assert!(!is_esport(11) && !is_esport(10));
        assert!(is_reference_book("Kalshi"));
        assert!(is_reference_book("polymarket.us"));
        assert!(!is_reference_book("pinnacle"));
    }

    #[test]
    fn parses_the_documented_odds_response() {
        // 官方文档 /fixtures/odds/main 示例的结构（公司状态、赔率、比赛信息）
        let text = json!([{
            "fixtureId": "id1400003171515924", "reissuedFixtureId": null, "previousFixtureId": null,
            "status": {"live": false, "statusId": 0, "statusName": "Upcoming"},
            "sport": {"sportId": 14, "sportName": "American Football"},
            "tournament": {"tournamentId": 31, "tournamentName": "NFL", "categoryName": "USA"},
            "season": {"seasonId": 139396, "seasonName": "NFL 26/27", "seasonRound": 6},
            "venue": {"venueId": 15672, "venueName": "Levi's Stadium", "venueLocation": "Santa Clara"},
            "startTime": 1792455300, "trueStartTime": null, "trueEndTime": null,
            "participants": {"participant1Id": 4389, "participant1RotNr": 141,
                "participant1Name": "San Francisco 49ers", "participant1ShortName": "San Francisco",
                "participant1Abbr": "SF", "participant2Id": 4432, "participant2RotNr": 140,
                "participant2Name": "Washington Commanders", "participant2ShortName": "Washington",
                "participant2Abbr": "WAS"},
            "scores": {}, "clock": null, "expectedPeriods": 4, "periodLength": 15,
            "externalProviders": {"betradarId": 71515924, "pinnacleId": 1637707533},
            "odds": {"pinnacle": {
                "id1400003171515924:pinnacle:141:0": {"outcomeId": 141, "playerId": 0, "price": 1.243,
                    "active": true, "changedAt": 1792445529264i64, "bookmaker": "pinnacle", "limit": 61728.0,
                    "marketId": 141, "marketActive": true, "mainLine": true,
                    "bookmakerMarketId": "line/15/889/1637707533/3772276206/0/moneyline",
                    "bookmakerOutcomeId": "home", "bookmakerChangedAt": 1792445529003i64,
                    "priceFractional": "17/70", "priceAmerican": -412},
                "id1400003171515924:pinnacle:142:0": {"outcomeId": 142, "playerId": 0, "price": 4.35,
                    "active": true, "changedAt": 1792445529264i64, "bookmaker": "pinnacle",
                    "marketId": 141, "marketActive": null, "mainLine": true}
            }},
            "bookmakers": {"pinnacle": {"bookmaker": "pinnacle", "bookmakerFixtureId": "1637707533",
                "fixturePath": "https://www.pinnacle.com/en/e/e/e/1637707533", "hasOdds": true,
                "staleOdds": false, "staleOddsResponseCode": 502, "suspended": false,
                "participantsRotated": false, "meta": null,
                "updatedAt": "2026-10-17T14:00:01.921523+00:00"}}
        }])
        .to_string();
        let fx = parse_fixtures(&text).unwrap();
        assert_eq!(fx.len(), 1);
        let f = &fx[0];
        assert_eq!(f.start(), Utc.timestamp_opt(1_792_455_300, 0).single());
        assert!(f.upcoming());
        assert_eq!(f.names(), "San Francisco 49ers vs Washington Commanders");
        let ids = OutcomeIds {
            one: 141,
            two: 142,
            draw: None,
        };
        // 我们的 A = Washington（participant2）：赔率顺序要对调成 [A, B]
        let a_is_p1 = orientation(f.participants.as_ref().unwrap(), "WAS", "49ers SF");
        assert_eq!(a_is_p1, None, "“49ers SF”不是任何一种写法，不能猜");
        let a_is_p1 = orientation(f.participants.as_ref().unwrap(), "Washington", "SF").unwrap();
        assert!(!a_is_p1);
        let now = t("2026-10-20T12:00:00Z");
        let r = quotes_for(f, &ids, a_is_p1, &books(&["pinnacle"]), now);
        let q = r[0].quote.as_ref().unwrap();
        assert_eq!(q.odds, vec![4.35, 1.243]);
        assert_eq!(q.as_of, now, "报价时间用拉取时间");
        // 变价时间优先用公司自己的（pinnacle 给了 bookmakerChangedAt，比 OddsPapi 看到早 261 毫秒）
        assert_eq!(
            q.changed_at,
            Utc.timestamp_millis_opt(1_792_445_529_003).single()
        );
        // “最后一次看到”用 OddsPapi 的时间
        assert_eq!(
            q.confirmed_at,
            Utc.timestamp_millis_opt(1_792_445_529_264).single()
        );
        assert_eq!(r[0].delay_ms, Some(261));
        assert_eq!(r[0].limit, None, "142 那一边没给限额");
        assert_eq!(q.source, SOURCE);
        // 列表接口里没有 odds / bookmakers 字段，或者是 null，也要能解析
        let bare = json!([{"fixtureId": "id1", "odds": null, "bookmakers": null},
                          {"fixtureId": "id2"}])
        .to_string();
        let fx = parse_fixtures(&bare).unwrap();
        assert!(fx[0].odds.is_empty() && fx[1].bookmakers.is_empty());
    }

    #[test]
    fn picks_the_full_match_moneyline_and_refuses_odd_shapes() {
        // 官方 /markets 示例（篮球）：111 = moneyline / result，113 = 1x2 / fulltime
        let text = json!([
            {"marketId": 111, "marketLength": 2, "sportId": 11, "playerProp": false, "handicap": 0.0,
             "period": "result", "marketType": "moneyline", "marketName": "Winner (incl. overtime)",
             "outcomes": [{"outcomeId": 111, "outcomeName": "1"}, {"outcomeId": 112, "outcomeName": "2"}]},
            {"marketId": 1120, "sportId": 11, "handicap": 0.0, "period": "p1", "marketType": "moneyline",
             "outcomes": [{"outcomeId": 1120, "outcomeName": "1"}, {"outcomeId": 1121, "outcomeName": "2"}]},
            {"marketId": 113, "marketLength": 3, "sportId": 11, "playerProp": false, "handicap": 0.0,
             "period": "fulltime", "marketType": "1x2", "marketName": "Regular Time Result",
             "outcomes": [{"outcomeId": 113, "outcomeName": "1"}, {"outcomeId": 114, "outcomeName": "X"},
                          {"outcomeId": 115, "outcomeName": "2"}]},
            {"marketId": 1150, "sportId": 11, "handicap": 2.5, "period": "result", "marketType": "moneyline",
             "outcomes": []}
        ])
        .to_string();
        let defs = parse_markets(&text).unwrap();
        assert_eq!(
            pick_outcomes(&defs, 11, false, PapiMarket::Winner).unwrap(),
            OutcomeIds {
                one: 111,
                two: 112,
                draw: None
            }
        );
        assert_eq!(
            pick_outcomes(&defs, 11, true, PapiMarket::Winner).unwrap(),
            OutcomeIds {
                one: 113,
                two: 115,
                draw: Some(114)
            }
        );
        // 结果名不是 1 / 2：不猜
        let weird = json!([{"marketId": 171, "sportId": 17, "period": "result", "marketType": "moneyline",
            "outcomes": [{"outcomeId": 171, "outcomeName": "Home"}, {"outcomeId": 172, "outcomeName": "Away"}]}])
        .to_string();
        assert!(
            pick_outcomes(
                &parse_markets(&weird).unwrap(),
                17,
                false,
                PapiMarket::Winner
            )
            .is_err()
        );
        // 两个候选：不知道用哪个
        let two = json!([
            {"marketId": 171, "period": "result", "marketType": "moneyline",
             "outcomes": [{"outcomeId": 171, "outcomeName": "1"}, {"outcomeId": 172, "outcomeName": "2"}]},
            {"marketId": 181, "period": "result", "marketType": "moneyline",
             "outcomes": [{"outcomeId": 181, "outcomeName": "1"}, {"outcomeId": 182, "outcomeName": "2"}]}
        ])
        .to_string();
        assert!(
            pick_outcomes(&parse_markets(&two).unwrap(), 17, false, PapiMarket::Winner).is_err()
        );
        // 别的项目的盘口不算
        assert!(pick_outcomes(&defs, 17, false, PapiMarket::Winner).is_err());
    }

    /// 足球淘汰赛“谁晋级”：只在写了 market = "to_qualify" 时用 toqualify 盘口（含加时和点球），
    /// 和整场胜负分开缓存
    #[test]
    fn to_qualify_is_picked_only_when_asked_for() {
        let text = json!([
            {"marketId": 101, "sportId": 10, "handicap": 0.0, "period": "fulltime", "marketType": "1x2",
             "outcomes": [{"outcomeId": 101, "outcomeName": "1"}, {"outcomeId": 102, "outcomeName": "X"},
                          {"outcomeId": 103, "outcomeName": "2"}]},
            {"marketId": 10728, "sportId": 10, "handicap": 0.0, "period": "result", "marketType": "toqualify",
             "outcomes": [{"outcomeId": 10728, "outcomeName": "1"}, {"outcomeId": 10729, "outcomeName": "2"}]}
        ])
        .to_string();
        let defs = parse_markets(&text).unwrap();
        assert_eq!(
            pick_outcomes(&defs, 10, false, PapiMarket::ToQualify).unwrap(),
            OutcomeIds {
                one: 10728,
                two: 10729,
                draw: None
            }
        );
        assert!(pick_outcomes(&defs, 10, true, PapiMarket::ToQualify).is_err());
        // 足球没有两路的整场胜负：不能拿晋级盘顶替
        assert!(pick_outcomes(&defs, 10, false, PapiMarket::Winner).is_err());
        assert_eq!(
            pick_outcomes(&defs, 10, true, PapiMarket::Winner)
                .unwrap()
                .draw,
            Some(102)
        );
        assert_ne!(
            outcomes_key(10, false, PapiMarket::ToQualify),
            outcomes_key(10, false, PapiMarket::Winner)
        );
        assert_eq!(sport_id_for("football"), Some(10));
    }

    #[test]
    fn finds_the_fixture_by_names_and_time_only_when_unique() {
        let start = t("2026-12-16T12:00:00Z");
        let mk = |id: &str, p1: &str, p2: &str, at: &str, status: i64| {
            let mut v = fixture(id, &[]);
            v["participants"] = participants(p1, p2);
            v["startTime"] = json!(t(at).timestamp());
            v["status"]["statusId"] = json!(status);
            v
        };
        let list = vec![
            mk("id1", "Heroic", "PURE", "2026-12-16T12:00:00Z", 0),
            mk("id2", "Heroic", "Other", "2026-12-16T12:00:00Z", 0),
            mk("id3", "PURE", "Heroic", "2026-12-17T12:00:00Z", 0),
            mk("id4", "Heroic", "PURE", "2026-12-16T09:30:00Z", 2),
        ];
        let fx = parse_fixtures(&serde_json::Value::Array(list).to_string()).unwrap();
        let w = Duration::hours(3);
        match find_fixture(&fx, "PURE", "heroic", start, w) {
            FixtureMatch::Found(f, a_is_p1) => {
                assert_eq!(f.fixture_id, "id1");
                assert!(!a_is_p1, "A = PURE 是 participant2");
            }
            other => panic!("{other:?}"),
        }
        // 已结束的（id4）、太远的（id3）不算
        assert!(matches!(
            find_fixture(&fx, "PURE", "Heroic", t("2026-12-17T12:00:00Z"), w),
            FixtureMatch::Found(f, true) if f.fixture_id == "id3"
        ));
        assert!(matches!(
            find_fixture(&fx, "Heroic", "Nobody", start, w),
            FixtureMatch::NotFound
        ));
        // 同一对阵两场（窗口放大到一天以上）
        assert!(matches!(
            find_fixture(&fx, "Heroic", "PURE", start, Duration::hours(30)),
            FixtureMatch::Ambiguous(2)
        ));
        let near = nearby(&fx, start, w, 5);
        assert_eq!(near.len(), 2, "{near:?}");
        assert!(near[0].contains("fixture_id = \"id1\"") || near[1].contains("id1"));
    }

    #[test]
    fn orientation_uses_short_names_and_abbreviations() {
        let p: Participants = serde_json::from_value(json!({
            "participant1Name": "Natus Vincere", "participant1ShortName": "Natus Vincere",
            "participant1Abbr": "NAVI",
            "participant2Name": "Team Vitality", "participant2ShortName": "Vitality",
            "participant2Abbr": "VIT"
        }))
        .unwrap();
        assert_eq!(orientation(&p, "NAVI", "Vitality"), Some(true));
        assert_eq!(
            orientation(&p, "Team Vitality", "Natus Vincere"),
            Some(false)
        );
        assert_eq!(orientation(&p, "NAVI", "NAVI"), None);
        assert_eq!(orientation(&p, "NAVI", "G2"), None);
    }

    #[test]
    fn quotes_follow_our_team_order_and_skip_unusable_books() {
        let mut v = fixture(
            "id17x",
            &[
                ("pinnacle", 1.80, 2.05, false),
                ("bet365", 1.75, 2.00, false),
                ("stake", 1.70, 2.10, false),
                ("1xbet", 1.78, 2.02, false),
                ("thunderpick.io", 1.72, 2.08, false),
                ("ggbet", 1.70, 2.10, false),
            ],
        );
        v["bookmakers"]["bet365"]["suspended"] = json!(true);
        v["bookmakers"]["stake"]["staleOdds"] = json!(true);
        v["odds"]["1xbet"]["id17x:1xbet:172:0"]["active"] = json!(false);
        v["bookmakers"]
            .as_object_mut()
            .unwrap()
            .remove("thunderpick.io");
        let fx: Fixture = serde_json::from_value(v).unwrap();
        let now = t("2026-12-16T10:00:00Z");
        let r = quotes_for(
            &fx,
            &IDS,
            false,
            &books(&[
                "Pinnacle",
                "bet365",
                "stake",
                "1xbet",
                "thunderpick.io",
                "kalshi",
                "betway",
                "pinnacle",
            ]),
            now,
        );
        let names: Vec<&str> = r.iter().map(|x| x.bookmaker.as_str()).collect();
        assert_eq!(
            names,
            [
                "pinnacle",
                "bet365",
                "stake",
                "1xbet",
                "thunderpick.io",
                "kalshi",
                "betway"
            ],
            "按配置顺序、去重、slug 小写"
        );
        // A = PURE（participant2）
        assert_eq!(r[0].quote.as_ref().unwrap().odds, vec![2.05, 1.80]);
        assert!(r[1].note.as_ref().unwrap().contains("suspended"));
        assert!(r[2].note.as_ref().unwrap().contains("staleOdds"));
        assert!(r[3].note.as_ref().unwrap().contains("active"));
        assert!(r[4].note.as_ref().unwrap().contains("状态"));
        assert!(r[5].note.as_ref().unwrap().contains("参考市场"));
        assert!(r[6].note.as_ref().unwrap().contains("没有赔率"));
        assert_eq!(r.iter().filter(|x| x.quote.is_some()).count(), 1);
        // 没在配置里的公司（ggbet）不用
        assert!(!names.contains(&"ggbet"));
    }

    #[test]
    fn rotated_books_are_swapped_only_when_another_book_can_cross_check() {
        let fx: Fixture = serde_json::from_value(fixture(
            "id17x",
            &[
                ("pinnacle", 2.05, 1.80, true),
                ("bet365", 1.75, 2.00, false),
            ],
        ))
        .unwrap();
        let now = t("2026-12-16T10:00:00Z");
        let r = quotes_for(&fx, &IDS, true, &books(&["pinnacle", "bet365"]), now);
        // pinnacle 的 "1" 是它自己的主队 = OddsPapi 的 participant2：对调后 A（participant1）= 1.80
        assert!(r[0].rotated);
        assert_eq!(r[0].quote.as_ref().unwrap().odds, vec![1.80, 2.05]);
        assert_eq!(r[1].quote.as_ref().unwrap().odds, vec![1.75, 2.00]);
        // 只有对调过的公司：没有别家对照，不用
        let r = quotes_for(&fx, &IDS, true, &books(&["pinnacle"]), now);
        assert!(r[0].quote.is_none());
        assert!(r[0].note.as_ref().unwrap().contains("对照"));
        // 状态里没有 participantsRotated：不知道方向，不用
        let mut v = fixture("id17x", &[("pinnacle", 1.8, 2.05, false)]);
        v["bookmakers"]["pinnacle"]
            .as_object_mut()
            .unwrap()
            .remove("participantsRotated");
        let fx: Fixture = serde_json::from_value(v).unwrap();
        let r = quotes_for(&fx, &IDS, true, &books(&["pinnacle"]), now);
        assert!(r[0].quote.is_none());
    }

    #[test]
    fn three_way_odds_keep_the_draw_last_and_future_change_times_are_dropped() {
        let ids = OutcomeIds {
            one: 101,
            two: 103,
            draw: Some(102),
        };
        let v = json!({
            "fixtureId": "id10x", "status": {"statusId": 0}, "startTime": 1_797_854_400i64,
            "participants": participants("Arsenal", "Chelsea"),
            "odds": {"pinnacle": {
                "a": {"outcomeId": 101, "playerId": 0, "price": 2.1, "active": true, "changedAt": 1_797_000_000_000i64},
                "b": {"outcomeId": 102, "playerId": 0, "price": 3.4, "active": true, "changedAt": 1_797_000_000_000i64},
                "c": {"outcomeId": 103, "playerId": 0, "price": 3.6, "active": true, "changedAt": 1_999_000_000_000i64},
                "d": {"outcomeId": 101, "playerId": 77, "price": 9.0, "active": true}
            }},
            "bookmakers": {"pinnacle": meta(false)}
        });
        let fx: Fixture = serde_json::from_value(v).unwrap();
        let now = t("2026-12-16T10:00:00Z");
        let r = quotes_for(&fx, &ids, false, &books(&["pinnacle"]), now);
        let q = r[0].quote.as_ref().unwrap();
        assert_eq!(q.odds, vec![3.6, 2.1, 3.4], "[A, B, 平]，球员盘不算");
        // 未来的变价时间不可信：那一条不算，用其余的
        let past = Utc.timestamp_millis_opt(1_797_000_000_000).single();
        assert_eq!(q.changed_at, past);
        assert_eq!(q.confirmed_at, past);
    }

    #[test]
    fn row_times_prefer_the_bookmakers_own_clock_when_plausible() {
        let now = t("2026-12-16T10:00:00Z");
        let ms = |s: &str| t(s).timestamp_millis();
        let odd = |t1: &str, t0: Option<&str>, limit: Option<f64>| Odd {
            changed_at: Some(ms(t1)),
            bookmaker_changed_at: t0.map(ms),
            limit,
            ..Default::default()
        };
        // 两边在 09:00 一起变价（公司时间 08:59:58），之后 09:30 只是一边的限额变了
        let a = odd(
            "2026-12-16T09:00:00Z",
            Some("2026-12-16T08:59:58Z"),
            Some(500.0),
        );
        let b = odd("2026-12-16T09:30:00Z", None, Some(800.0));
        let rt = row_times(&[&a, &b], now);
        assert_eq!(rt.changed, Some(t("2026-12-16T08:59:58Z")));
        assert_eq!(rt.observed, Some(t("2026-12-16T09:30:00Z")));
        assert_eq!(rt.delay_ms, Some(2000));
        // 公司时间比 OddsPapi 晚（时钟不对）或早太多：不信，用 OddsPapi 的
        let late = odd("2026-12-16T09:00:00Z", Some("2026-12-16T09:00:05Z"), None);
        let early = odd("2026-12-16T09:00:00Z", Some("2026-12-16T08:40:00Z"), None);
        for o in [&late, &early] {
            let rt = row_times(&[o], now);
            assert_eq!(rt.changed, Some(t("2026-12-16T09:00:00Z")));
            assert_eq!(rt.delay_ms, None);
        }
        // 未来的时间不要
        let future = odd("2026-12-16T11:00:00Z", None, None);
        let rt = row_times(&[&future], now);
        assert_eq!((rt.changed, rt.observed), (None, None));
    }

    fn slot(start: &str) -> Slot {
        let start = t(start);
        Slot {
            start,
            poll_from: start - Duration::hours(36) - Duration::minutes(30),
        }
    }

    #[test]
    fn one_match_needs_about_144_requests_with_the_default_tiers() {
        let cfg = OddsPapiConfig::default();
        // 电竞：开赛前 36 小时开始报价、再早半小时开始拉：34.5 小时每 20 分钟 + 最后 2 小时每 3 分钟
        let n = per_match_requests(&cfg.tiers, Duration::hours(36));
        assert!((n - (34.5 * 3.0 + 40.0)).abs() < 1e-9, "{n}");
        // 报价开放比所有档位都早：档位外的时间不拉
        let n = per_match_requests(&cfg.tiers, Duration::hours(60));
        assert!((n - (46.0 * 3.0 + 40.0)).abs() < 1e-9, "{n}");
    }

    #[test]
    fn tokens_accrue_over_the_month_and_unused_ones_carry_over() {
        let cfg = OddsPapiConfig::default();
        assert_eq!(usable(&cfg), 240);
        assert_eq!(burst(&cfg), 24.0, "月初先给十分之一");
        let close = |a: f64, b: f64| (a - b).abs() < 1e-6;
        assert!(close(tokens(&cfg, 0, t("2026-12-01T00:00:00Z")), 24.0));
        // 月中：一半额度 + 月初那份，减掉用了的
        assert!(close(
            tokens(&cfg, 6, t("2026-12-16T12:00:00Z")),
            120.0 + 24.0 - 6.0
        ));
        // 不会超过整月的可用额度
        assert!(close(tokens(&cfg, 0, t("2026-12-31T23:59:59Z")), 240.0));
        assert!(tokens(&cfg, 240, t("2026-12-31T23:59:59Z")) < 1.0);
    }

    /// 免费版月中：前半个月几乎没用，攒下的额度够这场比赛按档位拉（以前按剩余时间均摊只能 3 小时一次）
    #[test]
    fn saved_requests_let_a_match_poll_at_its_tiers() {
        let cfg = OddsPapiConfig::default();
        let now = t("2026-12-16T12:00:00Z");
        let slots = [slot("2026-12-17T18:00:00Z")];
        let p = pace(&cfg, 6, now, None, &slots, false).unwrap();
        assert_eq!(p.interval, Duration::minutes(20));
        assert_eq!(p.at, now);
        assert!(!p.near_start);
        // 开赛前 2 小时那段（40 次）已经先留出来了
        assert!(p.spare > 100.0 && p.spare < 110.0, "{}", p.spare);
        // 进入开赛前 2 小时：每 3 分钟
        let near = t("2026-12-17T17:00:00Z");
        let p = pace(
            &cfg,
            90,
            near,
            Some(near - Duration::minutes(20)),
            &slots,
            false,
        )
        .unwrap();
        assert!(p.near_start);
        assert_eq!(p.interval, Duration::minutes(3));
        assert_eq!(p.at, near);
    }

    /// 月初没攒下什么：先保开赛前那段，远期等额度攒够才拉；开赛前那段不够就把剩下的次数摊开
    #[test]
    fn a_tight_budget_keeps_the_last_hours_before_start() {
        let cfg = OddsPapiConfig::default();
        let now = t("2026-12-01T00:00:00Z");
        let slots = [slot("2026-12-02T06:00:00Z")];
        let p = pace(&cfg, 0, now, None, &slots, false).unwrap();
        assert!(p.spare < 1.0, "{}", p.spare);
        assert!(p.at > now + Duration::hours(20), "{}", p.at);
        // 开赛前 2 小时：攒了 33 次左右，要 40 次 → 间隔拉长到 3.6 分钟左右，整段都有得拉
        let near = t("2026-12-02T04:00:00Z");
        let p = pace(&cfg, 0, near, None, &slots, false).unwrap();
        assert!(p.near_start);
        assert!(
            p.interval > Duration::minutes(3) && p.interval < Duration::minutes(4),
            "{:?}",
            p.interval
        );
    }

    #[test]
    fn a_later_match_keeps_its_share_while_an_earlier_one_polls() {
        let cfg = OddsPapiConfig {
            monthly_requests: 400,
            ..OddsPapiConfig::default()
        };
        let now = t("2026-12-10T00:00:00Z");
        // 两场：今天下午一场，后天晚上一场。第二场开赛前那段的次数要留着
        let slots = [slot("2026-12-10T14:00:00Z"), slot("2026-12-12T20:00:00Z")];
        let one = pace(&cfg, 0, now, None, &slots[..1], false).unwrap();
        let both = pace(&cfg, 0, now, None, &slots, false).unwrap();
        assert!(both.spare < one.spare, "{} vs {}", both.spare, one.spare);
    }

    #[test]
    fn plenty_of_budget_polls_at_the_tiers_and_forced_refresh_waits_only_the_minimum() {
        let cfg = OddsPapiConfig {
            monthly_requests: 10_000,
            ..OddsPapiConfig::default()
        };
        let now = t("2026-12-10T00:00:00Z");
        let slots = [slot("2026-12-10T20:00:00Z")];
        let last = now - Duration::minutes(5);
        let p = pace(&cfg, 100, now, Some(last), &slots, false).unwrap();
        assert_eq!(p.interval, Duration::minutes(20));
        assert_eq!(p.at, last + Duration::minutes(20));
        // 参考市场先动了：过了最小间隔就拉
        let p = pace(&cfg, 100, now, Some(last), &slots, true).unwrap();
        assert_eq!(p.interval, cfg.min_interval);
        assert_eq!(p.at, now);
    }

    #[test]
    fn nothing_is_polled_before_quoting_opens_or_after_the_start() {
        let cfg = OddsPapiConfig::default();
        let s = slot("2026-12-10T20:00:00Z");
        // 开赛前 40 小时：报价开放前半小时以外，不拉（以前按 48 小时的档位提前 12 小时就开始花额度）
        assert!(pace(&cfg, 0, t("2026-12-09T04:00:00Z"), None, &[s], false).is_none());
        assert!(pace(&cfg, 0, t("2026-12-09T08:00:00Z"), None, &[s], false).is_some());
        assert!(pace(&cfg, 0, t("2026-12-10T20:00:00Z"), None, &[s], false).is_none());
        let tiers = &cfg.tiers;
        let start = t("2026-12-10T12:00:00Z");
        assert_eq!(
            tier_interval(tiers, start, start - Duration::hours(1)),
            Some(Duration::minutes(3))
        );
        assert_eq!(
            tier_interval(tiers, start, start - Duration::hours(30)),
            Some(Duration::minutes(20))
        );
        assert_eq!(
            tier_interval(tiers, start, start - Duration::hours(49)),
            None
        );
        assert_eq!(tier_interval(tiers, start, start), None);
    }

    #[test]
    fn errors_are_classified_from_status_and_body() {
        assert_eq!(
            classify_error(
                401,
                r#"{"error":401,"message":"invalid apiKey","code":"invalid_api_key"}"#,
                None
            ),
            ApiError::BadKey("invalid_api_key".into())
        );
        assert_eq!(
            classify_error(403, r#"{"error":403,"code":"channel_not_allowed"}"#, None),
            ApiError::Forbidden("channel_not_allowed".into())
        );
        assert_eq!(
            classify_error(
                429,
                r#"{"error":429,"code":"rate_limited","retryAfterSec":3}"#,
                None
            ),
            ApiError::RateLimited(Duration::seconds(3))
        );
        assert_eq!(
            classify_error(429, "", Some(7)),
            ApiError::RateLimited(Duration::seconds(7)),
            "Retry-After 头优先"
        );
        assert!(
            matches!(classify_error(502, "bad gateway", None), ApiError::Other(e) if e.contains("502"))
        );
    }

    #[test]
    fn the_cache_survives_restarts_and_resets_each_month() {
        let dir = std::env::temp_dir().join(format!("oddspapi-cache-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("oddspapi.json");
        let _ = std::fs::remove_file(&path);
        let dec = t("2026-12-20T00:00:00Z");
        {
            let mut l = Ledger::new(Some(path.clone()));
            assert_eq!(l.used(dec), 0);
            l.count_request(dec);
            l.count_request(dec);
            l.update(|c| {
                c.outcomes
                    .insert(outcomes_key(17, false, PapiMarket::Winner), IDS);
            });
        }
        // 重启后接着算；另一个进程（check --fetch）记的也算进来：a 读过文件之后 b 又记了一次，
        // a 再记时要在 b 的基础上加，不能用自己手里的旧数覆盖掉
        let mut a = Ledger::new(Some(path.clone()));
        let mut b = Ledger::new(Some(path.clone()));
        b.count_request(dec);
        a.count_request(dec);
        assert_eq!(Cache::load(&path).unwrap().used, 4);
        assert_eq!(a.used(dec), 4);
        assert_eq!(a.cache().outcomes.get("17:2"), Some(&IDS));
        // 新的一个月从 0 开始
        let jan = t("2027-01-01T00:00:01Z");
        assert_eq!(a.used(jan), 0);
        a.count_request(jan);
        assert_eq!(b.used(jan), 1);
        assert_eq!(b.cache().outcomes.len(), 1, "目录缓存不随月份清掉");
        // 坏文件：不崩，按内存里的继续，下次写入覆盖
        std::fs::write(&path, "not json").unwrap();
        let mut c = Ledger::new(Some(path.clone()));
        c.count_request(jan);
        assert_eq!(Cache::load(&path).unwrap().used, 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 两个进程（运行中的程序和 check --fetch）同时记账：一次都不能少记
    #[test]
    fn concurrent_counting_loses_nothing() {
        let dir = std::env::temp_dir().join(format!("oddspapi-lock-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("oddspapi.json");
        let _ = std::fs::remove_file(&path);
        let now = t("2026-12-20T00:00:00Z");
        let workers: Vec<_> = (0..4)
            .map(|_| {
                let path = path.clone();
                std::thread::spawn(move || {
                    let mut l = Ledger::new(Some(path));
                    for _ in 0..50 {
                        l.count_request(now);
                    }
                })
            })
            .collect();
        for w in workers {
            w.join().unwrap();
        }
        assert_eq!(Cache::load(&path).unwrap().used, 200);
        let leftovers: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .filter(|n| n.ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 一轮里要发好几个请求时，每个请求发出前都核对额度：到上限就停，不会用穿保留的次数
    #[tokio::test]
    async fn every_request_is_checked_against_the_limit() {
        let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let cfg = cfg_for(mock(handler, log.clone()).await);
        let client = Client::new(&cfg, "k").unwrap();
        let mut ledger = Ledger::new(None);
        let mut no = HashMap::new();
        let mut sess = Session {
            client: &client,
            cfg: &cfg,
            ledger: &mut ledger,
            no_outcomes: &mut no,
            requests: 0,
            limit: 2,
        };
        assert!(
            sess.outcomes(17, false, PapiMarket::Winner)
                .await
                .unwrap()
                .is_ok()
        );
        let now = Utc::now();
        assert!(
            sess.fixtures(17, now, now + Duration::hours(1))
                .await
                .is_ok()
        );
        let r = sess.odds(&["id17abc".to_string()]).await;
        assert!(matches!(r, Err(ApiError::Budget)), "{r:?}");
        assert_eq!(sess.requests, 2);
        assert_eq!(log.lock().unwrap().len(), 2, "第三个请求没有发出去");
    }

    #[test]
    fn fixture_cache_key_changes_with_the_config() {
        let target = OddsPapiTarget {
            sport_id: 17,
            names: vec!["Heroic".into(), "PURE".into()],
            fixture_id: None,
            market: PapiMarket::Winner,
        };
        let s = t("2026-12-16T12:00:00Z");
        let k = fixture_key(&target, s);
        assert_eq!(k, fixture_key(&target, s));
        assert_ne!(k, fixture_key(&target, s + Duration::hours(1)));
        let mut other = target.clone();
        other.names[1] = "Liquid".into();
        assert_ne!(k, fixture_key(&other, s));
    }

    // —— 本地假 OddsPapi ——

    /// 按路径返回（状态码, 响应体）；记录收到的请求路径和 key。
    async fn mock(
        handler: fn(&str) -> (u16, String),
        log: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    ) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let log = log.clone();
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
                    let key = head
                        .lines()
                        .find_map(|l| {
                            l.to_ascii_lowercase()
                                .strip_prefix("x-api-key:")
                                .map(|v| v.trim().to_string())
                        })
                        .unwrap_or_default();
                    log.lock().unwrap().push(format!("{path} key={key}"));
                    let (status, text) = handler(&path);
                    let resp = format!(
                        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{text}",
                        text.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        format!("http://{addr}")
    }

    fn markets_json() -> String {
        json!([
            {"marketId": 171, "sportId": 17, "playerProp": false, "handicap": 0.0, "period": "result",
             "marketType": "moneyline",
             "outcomes": [{"outcomeId": 171, "outcomeName": "1"}, {"outcomeId": 172, "outcomeName": "2"}]}
        ])
        .to_string()
    }

    fn start_in(h: i64) -> DateTime<Utc> {
        // 取整到秒：OddsPapi 的开赛时间是秒
        Utc.timestamp_opt((Utc::now() + Duration::hours(h)).timestamp(), 0)
            .unwrap()
    }

    fn handler(path: &str) -> (u16, String) {
        if path.starts_with("/en/markets?sportId=17") {
            return (200, markets_json());
        }
        if path.starts_with("/en/fixtures?sportId=17") {
            let mut f = fixture("id17abc", &[]);
            f["startTime"] = json!(START.load(std::sync::atomic::Ordering::SeqCst));
            return (200, json!([f]).to_string());
        }
        if path
            .starts_with("/en/fixtures/odds/main?fixtureIds=id17abc&bookmakers=pinnacle%2Cbet365")
        {
            let mut f = fixture(
                "id17abc",
                &[
                    ("pinnacle", 1.80, 2.05, false),
                    ("bet365", 1.75, 2.00, false),
                ],
            );
            f["startTime"] = json!(START.load(std::sync::atomic::Ordering::SeqCst));
            return (200, json!([f]).to_string());
        }
        (404, r#"{"error":404,"code":"not_found"}"#.into())
    }

    static START: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

    fn cfg_for(base: String) -> OddsPapiConfig {
        OddsPapiConfig {
            enabled: true,
            base_url: base,
            bookmakers: books(&["pinnacle", "bet365"]),
            monthly_requests: 1_000_000,
            min_interval: Duration::milliseconds(200),
            tiers: vec![PollTier {
                within: Duration::hours(48),
                every: Duration::seconds(30),
            }],
            ..OddsPapiConfig::default()
        }
    }

    /// 端到端：查目录 → 按队名找比赛 → 拉赔率 → 按 [A, B] 发给引擎；请求计数写进缓存文件；
    /// 重启后用缓存的目录和比赛，只拉赔率。
    #[tokio::test]
    async fn polls_the_mock_api_end_to_end_and_reuses_the_cache_after_restart() {
        let start = start_in(5);
        START.store(start.timestamp(), std::sync::atomic::Ordering::SeqCst);
        let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let base = mock(handler, log.clone()).await;
        let cfg = cfg_for(base);
        let dir = std::env::temp_dir().join(format!("oddspapi-e2e-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("oddspapi.json");
        let _ = std::fs::remove_file(&path);
        let market = OddsPapiMarket {
            id: "m1".into(),
            target: OddsPapiTarget {
                sport_id: 17,
                names: vec!["PURE".into(), "Heroic".into()],
                fixture_id: None,
                market: PapiMarket::Winner,
            },
            start,
            open_before: Duration::hours(36),
        };
        let run_once = |cfg: OddsPapiConfig, path: PathBuf| {
            let market = market.clone();
            async move {
                let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
                let client = Client::new(&cfg, "test-key").unwrap();
                let task = tokio::spawn(run_with(
                    cfg,
                    client,
                    vec![market],
                    tx,
                    RefreshSignal::default(),
                    Some(path),
                ));
                let mut got = None;
                let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
                while got.is_none() {
                    let ev = tokio::time::timeout_at(deadline, rx.recv())
                        .await
                        .expect("5 秒内应该收到赔率")
                        .unwrap();
                    if let Event::Odds {
                        market,
                        source,
                        quotes,
                    } = ev
                    {
                        assert_eq!(market, "m1");
                        assert_eq!(source, SOURCE);
                        got = Some(quotes);
                    }
                }
                task.abort();
                got.unwrap()
            }
        };
        let quotes = run_once(cfg.clone(), path.clone()).await;
        assert_eq!(quotes.len(), 2);
        // A = PURE = participant2
        assert_eq!(quotes[0].bookmaker, "pinnacle");
        assert_eq!(quotes[0].odds, vec![2.05, 1.80]);
        assert_eq!(quotes[1].odds, vec![2.00, 1.75]);
        let first: Vec<String> = log.lock().unwrap().drain(..).collect();
        assert_eq!(first.len(), 3, "{first:?}");
        assert!(
            first.iter().all(|l| l.ends_with("key=test-key")),
            "key 走请求头：{first:?}"
        );
        assert!(
            first.iter().all(|l| !l.contains("apiKey")),
            "key 不能出现在 URL 里"
        );
        let cache = Cache::load(&path).unwrap();
        assert_eq!(cache.used, 3);
        assert_eq!(cache.fixtures["m1"].fixture_id, "id17abc");
        assert_eq!(cache.outcomes["17:2"], IDS);
        // 重启：目录和比赛都从缓存来，只拉赔率
        let quotes = run_once(cfg, path.clone()).await;
        assert_eq!(quotes.len(), 2);
        let second: Vec<String> = log.lock().unwrap().drain(..).collect();
        assert_eq!(second.len(), 1, "{second:?}");
        assert!(second[0].starts_with("/en/fixtures/odds/main"));
        assert_eq!(Cache::load(&path).unwrap().used, 4);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 额度用完（只剩保留的次数）：一个请求都不发。
    #[tokio::test]
    async fn sends_nothing_once_the_monthly_budget_is_used() {
        let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let base = mock(handler, log.clone()).await;
        let mut cfg = cfg_for(base);
        cfg.monthly_requests = 20;
        cfg.reserve_requests = 10;
        let dir = std::env::temp_dir().join(format!("oddspapi-budget-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("oddspapi.json");
        Cache {
            month: month_key(Utc::now()),
            used: 10,
            ..Default::default()
        }
        .save(&path)
        .unwrap();
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let client = Client::new(&cfg, "k").unwrap();
        let market = OddsPapiMarket {
            id: "m1".into(),
            target: OddsPapiTarget {
                sport_id: 17,
                names: vec!["Heroic".into(), "PURE".into()],
                fixture_id: None,
                market: PapiMarket::Winner,
            },
            start: start_in(3),
            open_before: Duration::hours(36),
        };
        let task = tokio::spawn(run_with(
            cfg,
            client,
            vec![market],
            tx,
            RefreshSignal::default(),
            Some(path.clone()),
        ));
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        task.abort();
        assert!(log.lock().unwrap().is_empty());
        assert_eq!(Cache::load(&path).unwrap().used, 10);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 连续失败按指数退避，不会每 200 毫秒打一次（每次都花额度）。
    #[tokio::test]
    async fn repeated_failures_back_off() {
        fn failing(_: &str) -> (u16, String) {
            (500, "{}".into())
        }
        let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let base = mock(failing, log.clone()).await;
        let cfg = cfg_for(base);
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let client = Client::new(&cfg, "k").unwrap();
        let market = OddsPapiMarket {
            id: "m1".into(),
            target: OddsPapiTarget {
                sport_id: 17,
                names: vec!["Heroic".into(), "PURE".into()],
                fixture_id: None,
                market: PapiMarket::Winner,
            },
            start: start_in(3),
            open_before: Duration::hours(36),
        };
        let task = tokio::spawn(run_with(
            cfg,
            client,
            vec![market],
            tx,
            RefreshSignal::default(),
            None,
        ));
        tokio::time::sleep(std::time::Duration::from_millis(1700)).await;
        task.abort();
        // 0、0.2、0.6、1.4 秒各一次（间隔 200、400、800 毫秒），不是每 200 毫秒一次（9 次）
        let n = log.lock().unwrap().len();
        assert!((3..=5).contains(&n), "{n} 次请求");
    }

    fn fast_cfg(base: String) -> OddsPapiConfig {
        OddsPapiConfig {
            monthly_requests: u32::MAX / 2,
            min_interval: Duration::milliseconds(100),
            tiers: vec![PollTier {
                within: Duration::hours(48),
                every: Duration::milliseconds(200),
            }],
            ..cfg_for(base)
        }
    }

    fn market_in(h: i64) -> OddsPapiMarket {
        OddsPapiMarket {
            id: "m1".into(),
            target: OddsPapiTarget {
                sport_id: 17,
                names: vec!["Heroic".into(), "PURE".into()],
                fixture_id: None,
                market: PapiMarket::Winner,
            },
            start: start_in(h),
            open_before: Duration::hours(36),
        }
    }

    /// 找不到比赛：一小时内只找一次（每找一次花一次请求），不是每轮都找。
    #[tokio::test]
    async fn a_missing_fixture_is_searched_at_most_hourly() {
        fn empty(path: &str) -> (u16, String) {
            if path.starts_with("/en/markets") {
                return (200, markets_json());
            }
            if path.starts_with("/en/fixtures?") {
                return (200, "[]".into());
            }
            (500, "{}".into())
        }
        let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let cfg = fast_cfg(mock(empty, log.clone()).await);
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let client = Client::new(&cfg, "k").unwrap();
        let task = tokio::spawn(run_with(
            cfg,
            client,
            vec![market_in(3)],
            tx,
            RefreshSignal::default(),
            None,
        ));
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
        task.abort();
        let reqs = log.lock().unwrap().clone();
        let count = |p: &str| reqs.iter().filter(|l| l.starts_with(p)).count();
        assert_eq!(count("/en/fixtures?"), 1, "{reqs:?}");
        assert_eq!(count("/en/markets"), 1, "{reqs:?}");
        assert_eq!(count("/en/fixtures/odds"), 0, "{reqs:?}");
    }

    static GONE_START: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
    static GONE_ODDS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

    /// 赔率响应里连续两次没有这场：判定来源失效，马上重新找比赛，找到后恢复报价。
    #[tokio::test]
    async fn a_fixture_missing_from_the_odds_is_found_again() {
        fn h(path: &str) -> (u16, String) {
            let start = GONE_START.load(std::sync::atomic::Ordering::SeqCst);
            if path.starts_with("/en/markets") {
                return (200, markets_json());
            }
            if path.starts_with("/en/fixtures?") {
                let mut f = fixture("id17gone", &[]);
                f["startTime"] = json!(start);
                return (200, json!([f]).to_string());
            }
            if path.starts_with("/en/fixtures/odds/main") {
                if GONE_ODDS.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < 2 {
                    return (200, "[]".into());
                }
                let mut f = fixture("id17gone", &[("pinnacle", 1.8, 2.05, false)]);
                f["startTime"] = json!(start);
                return (200, json!([f]).to_string());
            }
            (404, "{}".into())
        }
        let market = market_in(3);
        GONE_START.store(
            market.start.timestamp(),
            std::sync::atomic::Ordering::SeqCst,
        );
        let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let cfg = fast_cfg(mock(h, log.clone()).await);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let client = Client::new(&cfg, "k").unwrap();
        let task = tokio::spawn(run_with(
            cfg,
            client,
            vec![market],
            tx,
            RefreshSignal::default(),
            None,
        ));
        let mut lost = false;
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let quotes = loop {
            match tokio::time::timeout_at(deadline, rx.recv()).await {
                Ok(Some(Event::AnchorLost { .. })) => lost = true,
                Ok(Some(Event::Odds { quotes, .. })) => break quotes,
                Ok(Some(_)) => {}
                other => panic!("5 秒内没有恢复报价：{other:?}"),
            }
        };
        task.abort();
        assert!(lost, "先判定来源失效");
        assert_eq!(quotes.len(), 1);
        assert_eq!(quotes[0].odds, vec![1.8, 2.05], "A = Heroic = participant1");
        let reqs = log.lock().unwrap().clone();
        let kinds: Vec<&str> = reqs
            .iter()
            .map(|l| {
                if l.starts_with("/en/markets") {
                    "markets"
                } else if l.starts_with("/en/fixtures?") {
                    "fixtures"
                } else {
                    "odds"
                }
            })
            .collect();
        assert_eq!(
            kinds,
            ["markets", "fixtures", "odds", "odds", "fixtures", "odds"],
            "{reqs:?}"
        );
    }

    static REISSUE_START: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

    /// 比赛被取消后换了新 id：同一轮就拉新比赛的赔率，不用等下一轮
    #[tokio::test]
    async fn a_reissued_fixture_is_fetched_in_the_same_round() {
        fn h(path: &str) -> (u16, String) {
            let start = REISSUE_START.load(std::sync::atomic::Ordering::SeqCst);
            if path.starts_with("/en/markets") {
                return (200, markets_json());
            }
            if path.starts_with("/en/fixtures?") {
                let mut f = fixture("id17old", &[]);
                f["startTime"] = json!(start);
                return (200, json!([f]).to_string());
            }
            if path.starts_with("/en/fixtures/odds/main?fixtureIds=id17old&") {
                let mut f = fixture("id17old", &[]);
                f["startTime"] = json!(start);
                f["status"]["statusId"] = json!(3);
                f["reissuedFixtureId"] = json!("id17new");
                return (200, json!([f]).to_string());
            }
            if path.starts_with("/en/fixtures/odds/main?fixtureIds=id17new&") {
                let mut f = fixture("id17new", &[("pinnacle", 1.8, 2.05, false)]);
                f["startTime"] = json!(start);
                return (200, json!([f]).to_string());
            }
            (404, "{}".into())
        }
        let market = market_in(3);
        REISSUE_START.store(
            market.start.timestamp(),
            std::sync::atomic::Ordering::SeqCst,
        );
        let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let cfg = cfg_for(mock(h, log.clone()).await);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let client = Client::new(&cfg, "k").unwrap();
        let task = tokio::spawn(run_with(
            cfg,
            client,
            vec![market],
            tx,
            RefreshSignal::default(),
            None,
        ));
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
        let quotes = loop {
            match tokio::time::timeout_at(deadline, rx.recv()).await {
                Ok(Some(Event::Odds { quotes, .. })) => break quotes,
                Ok(Some(_)) => {}
                other => panic!("3 秒内没有拿到新比赛的赔率：{other:?}"),
            }
        };
        task.abort();
        assert_eq!(quotes[0].odds, vec![1.8, 2.05]);
        let reqs = log.lock().unwrap().clone();
        assert_eq!(reqs.len(), 4, "目录、找比赛、旧比赛、新比赛：{reqs:?}");
        assert!(reqs[3].contains("fixtureIds=id17new"), "{reqs:?}");
    }

    #[test]
    fn old_fixtures_are_pruned_from_the_cache() {
        let now = t("2026-12-20T00:00:00Z");
        let mut l = Ledger::new(None);
        let entry = |start: &str| CachedFixture {
            fixture_id: "id1".into(),
            key: format!("17|a/b|{}", t(start).timestamp()),
        };
        l.update(|c| {
            c.fixtures
                .insert("old".into(), entry("2026-12-01T00:00:00Z"));
            c.fixtures
                .insert("new".into(), entry("2026-12-19T00:00:00Z"));
        });
        prune_fixture_cache(&mut l, now);
        let keys: Vec<&String> = l.cache().fixtures.keys().collect();
        assert_eq!(keys, ["new"]);
    }

    /// key 无效：停止轮询，不再发请求。
    #[tokio::test]
    async fn a_bad_key_stops_polling() {
        fn unauthorized(_: &str) -> (u16, String) {
            (
                401,
                r#"{"error":401,"message":"invalid apiKey","code":"invalid_api_key"}"#.into(),
            )
        }
        let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let base = mock(unauthorized, log.clone()).await;
        let cfg = cfg_for(base);
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let client = Client::new(&cfg, "k").unwrap();
        let market = OddsPapiMarket {
            id: "m1".into(),
            target: OddsPapiTarget {
                sport_id: 17,
                names: vec!["Heroic".into(), "PURE".into()],
                fixture_id: None,
                market: PapiMarket::Winner,
            },
            start: start_in(3),
            open_before: Duration::hours(36),
        };
        let task = tokio::spawn(run_with(
            cfg,
            client,
            vec![market],
            tx,
            RefreshSignal::default(),
            None,
        ));
        let finished = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
        assert!(finished.is_ok(), "key 无效时任务应该结束");
        assert_eq!(log.lock().unwrap().len(), 1);
    }
}
