//! Kalshi 参考市场（只读公开行情，不需要账户和密钥）。
//!
//! 接口格式对照官方文档 docs.kalshi.com，并用真实返回核对过（2026-12-08）：
//! - 每场比赛是一个事件（例如 `KXCS2GAME-26DEC081300WBTAVP`），里面每支队伍一个市场
//!   （`…-VP`：YES = Virtus.pro 赢），队名在 `yes_sub_title`；
//! - `GET /markets/{ticker}`：未知 ticker 返回 404；`status` 只有 `active` 表示正在交易；
//! - `GET /markets?event_ticker=…`：事件里的全部市场；
//! - `GET /markets/orderbooks?tickers=A&tickers=B`（最多 100 个）：每个市场只给 YES、NO 两边的
//!   **买单**（`orderbook_fp.yes_dollars` / `no_dollars`，`[价格字符串, 数量字符串]`，价格升序）。
//!   买 NO @ q 等于卖 YES @ 1−q。未知 ticker 也返回 200 和空数组，所以启动时先用上面两个接口核对。
//! - 不登录的公开请求按 IP 限流，429 时指数退避。
//!
//! 两支队伍的市场是互补的（A 赢 = B 输），流动性分散在两个市场里：把它们合成一本以 A 计价的簿：
//! A 的买单 = A 市场的 YES 买单 + B 市场的 NO 买单；A 的卖单 = 1 − A 市场的 NO 买单、1 − B 市场的 YES 买单。
//! 合起来可能“倒挂”（A 的 YES 买价 + B 的 YES 买价 ≥ 1：扣掉手续费后不是套利机会，可以长期存在），
//! 所以合并后把交叉的部分互相抵掉，剩下的才是有效盘口。
//! 只支持两队对阵的事件；有平局市场的事件（足球等）只在 `draw_rule = "not_a"` 时可用
//! （A 市场的 YES 正好就是“A 赢”），且不合并 B。
//!
//! 和 Polymarket 一样，参考价只用盘口的冲击价，从不用成交价（见 [`crate::pricing::book`]）。

use super::normalize_name;
use crate::config::{KalshiConfig, MarketKalshi};
use crate::engine::Event;
use crate::pricing::book::{L2Book, RefSource};
use crate::pricing::consensus::DrawRule;
use crate::types::{MarketId, Top};
use anyhow::{Context, Result, anyhow, bail};
use chrono::Utc;
use serde_json::Value;
use std::collections::{HashMap, HashSet, VecDeque};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tracing::{debug, info, warn};

/// 一个订阅：这场比赛 A 队的市场，以及（两队事件时）B 队的市场。
#[derive(Debug, Clone, PartialEq)]
pub struct KalshiSub {
    pub market: MarketId,
    pub a_ticker: String,
    pub b_ticker: Option<String>,
}

/// 启动时核对出来的结果。
#[derive(Debug, Clone)]
pub struct Resolved {
    pub a_ticker: String,
    pub b_ticker: Option<String>,
    pub event_ticker: String,
    /// 是否正在交易（不是 active 时说明原因）
    pub usable: Result<(), String>,
    /// 事件里所有市场的队名（报错、check 显示用）
    pub names: Vec<String>,
}

/// 事件里的一个市场。
#[derive(Debug, Clone, PartialEq)]
pub struct KMarket {
    pub ticker: String,
    pub event_ticker: String,
    pub yes_sub_title: String,
    pub status: String,
}

fn text(v: &Value, k: &str) -> String {
    v.get(k)
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or_default()
        .to_string()
}

fn parse_market(v: &Value) -> Option<KMarket> {
    let ticker = text(v, "ticker");
    (!ticker.is_empty()).then(|| KMarket {
        ticker,
        event_ticker: text(v, "event_ticker"),
        yes_sub_title: text(v, "yes_sub_title"),
        status: text(v, "status"),
    })
}

/// `GET /markets?event_ticker=…` 的返回 → 市场列表。
pub fn parse_market_list(v: &Value) -> Vec<KMarket> {
    v.get("markets")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(parse_market)
        .collect()
}

fn is_tie(m: &KMarket) -> bool {
    let t = normalize_name(&m.yes_sub_title);
    t == "tie" || t == "draw" || m.ticker.to_ascii_uppercase().ends_with("-TIE")
}

/// 从事件的市场里挑出 A 队（和 B 队）的市场。两队的名字都必须对得上：
/// B 队的名字也核对，是为了防止填成了 A 队的另一场比赛（那样参考价就是别的比赛的）。
pub fn pick(
    markets: &[KMarket],
    name_a: &str,
    name_b: &str,
    draw_rule: Option<DrawRule>,
) -> Result<(KMarket, Option<KMarket>)> {
    if draw_rule == Some(DrawRule::Draw) {
        bail!("平局市场（draw_rule = \"draw\"）不支持 Kalshi 参考：这里只认两队的市场");
    }
    let teams: Vec<&KMarket> = markets.iter().filter(|m| !is_tie(m)).collect();
    let has_tie = teams.len() != markets.len();
    let names = || {
        teams
            .iter()
            .map(|m| m.yes_sub_title.as_str())
            .collect::<Vec<_>>()
            .join(" / ")
    };
    if teams.len() != 2 {
        bail!(
            "Kalshi 事件里有 {} 个队伍市场（{}）：只支持两队对阵的比赛，不支持冠军盘之类的多选事件",
            teams.len(),
            names()
        );
    }
    let find = |name: &str, key: &str| -> Result<KMarket> {
        let want = normalize_name(name);
        teams
            .iter()
            .find(|m| normalize_name(&m.yes_sub_title) == want)
            .map(|m| (*m).clone())
            .ok_or_else(|| {
                anyhow!(
                    "Kalshi 事件里没有叫「{name}」的队伍（有：{}）。用 [markets.kalshi] {key} 写 Kalshi 上的名字",
                    names()
                )
            })
    };
    let a = find(name_a, "outcome_a_name")?;
    let b = find(name_b, "outcome_b_name")?;
    if a.ticker == b.ticker {
        bail!("A、B 两队对上了同一个 Kalshi 市场（{}）", a.ticker);
    }
    if has_tie {
        if draw_rule != Some(DrawRule::NotA) {
            bail!(
                "Kalshi 事件里有平局市场：只有 draw_rule = \"not_a\"（平局算 A 没赢）时，A 队市场的价格才等于 A token 的价格"
            );
        }
        // 有平局时“B 没赢”不等于“A 赢”，不能合并 B 的盘口
        return Ok((a, None));
    }
    Ok((a, Some(b)))
}

fn levels(ob: &Value, key: &str) -> Vec<(f64, f64)> {
    let num = |x: &Value| -> Option<f64> {
        match x {
            Value::String(s) => s.trim().parse().ok(),
            Value::Number(n) => n.as_f64(),
            _ => None,
        }
    };
    ob.get(key)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|l| {
            let a = l.as_array()?;
            let (p, q) = (num(a.first()?)?, num(a.get(1)?)?);
            (p > 0.0 && p < 1.0 && q > 0.0 && q.is_finite()).then_some((p, q))
        })
        .collect()
}

/// A 队市场（和 B 队市场）的 `orderbook_fp` → 以 A 计价的一本簿。
pub fn book_for(a: &Value, b: Option<&Value>, now: chrono::DateTime<Utc>) -> L2Book {
    let mut bids: HashMap<i64, (f64, f64)> = HashMap::new();
    let mut asks: HashMap<i64, (f64, f64)> = HashMap::new();
    let add = |side: &mut HashMap<i64, (f64, f64)>, p: f64, q: f64| {
        let e = side
            .entry((p * 10_000.0).round() as i64)
            .or_insert((p, 0.0));
        e.1 += q;
    };
    for (p, q) in levels(a, "yes_dollars") {
        add(&mut bids, p, q);
    }
    for (p, q) in levels(a, "no_dollars") {
        add(&mut asks, 1.0 - p, q);
    }
    if let Some(b) = b {
        // B 队的 NO = A 赢；B 队的 YES 买单 = A 的卖单
        for (p, q) in levels(b, "no_dollars") {
            add(&mut bids, p, q);
        }
        for (p, q) in levels(b, "yes_dollars") {
            add(&mut asks, 1.0 - p, q);
        }
    }
    let mut bids: Vec<(f64, f64)> = bids.into_values().collect();
    let mut asks: Vec<(f64, f64)> = asks.into_values().collect();
    bids.sort_by(|x, y| y.0.total_cmp(&x.0));
    asks.sort_by(|x, y| x.0.total_cmp(&y.0));
    // 两个市场合起来可能倒挂 / 锁住（买一 ≥ 卖一）。那不是真的可以成交的价差（扣掉手续费没有套利），
    // 但会让这本簿没有“中间价”。把交叉的部分互相抵掉（假想它们成交了），剩下的才是有效盘口；
    // 挂在最前面的 0.01 张“尘埃单”造成的倒挂，这样正好被抵掉
    let (mut i, mut j) = (0, 0);
    while i < bids.len() && j < asks.len() && bids[i].0 >= asks[j].0 - 1e-9 {
        let q = bids[i].1.min(asks[j].1);
        bids[i].1 -= q;
        asks[j].1 -= q;
        if bids[i].1 <= 1e-9 {
            i += 1;
        }
        if asks[j].1 <= 1e-9 {
            j += 1;
        }
    }
    let mut book = L2Book::new();
    book.replace(bids.drain(i..), asks.drain(j..), now);
    book
}

/// `GET /markets/orderbooks` 的返回 → ticker → orderbook_fp。
pub fn parse_orderbooks(v: &Value) -> Result<HashMap<String, Value>> {
    let items = v
        .get("orderbooks")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("Kalshi 订单簿响应里没有 orderbooks 数组"))?;
    // 没有 orderbook_fp（或不是对象）的条目当作没返回：以前按空盘口处理，B 队缺了就只拿 A 队的
    // 一半合成盘口；当作缺失的话，这场这一次明确没有 Kalshi 价格（见 sub_book）
    Ok(items
        .iter()
        .filter_map(|ob| {
            let fp = ob.get("orderbook_fp").filter(|v| v.is_object())?;
            Some((ob.get("ticker")?.as_str()?.to_string(), fp.clone()))
        })
        .collect())
}

/// 一次批量返回里这个订阅的盘口（以 A 计价）。
///
/// 订阅的任何一个 ticker 不在返回里就是 `Err(缺的 ticker)`：以前缺 A 队的悄悄跳过（引擎
/// 继续用上一次的价格，直到它过期），缺 B 队的当成“这个事件没有 B 市场”只用 A 队的一半
/// 合成盘口——少了 B 那边的挂单，冲击价会变、价差会变宽，引擎却把它当成一条正常的新价格。
pub fn sub_book(
    s: &KalshiSub,
    books: &HashMap<String, Value>,
    now: chrono::DateTime<Utc>,
) -> Result<L2Book, String> {
    let a = books.get(&s.a_ticker).ok_or_else(|| s.a_ticker.clone())?;
    let b = match &s.b_ticker {
        Some(t) => Some(books.get(t).ok_or_else(|| t.clone())?),
        None => None,
    };
    Ok(book_for(a, b, now))
}

/// HTTP 错误（区分限流，方便退避）。
#[derive(Debug)]
pub enum KalshiError {
    NotFound,
    RateLimited,
    Other(String),
}

impl std::fmt::Display for KalshiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            KalshiError::NotFound => write!(f, "不存在（404）"),
            KalshiError::RateLimited => write!(f, "被限流（429）"),
            KalshiError::Other(e) => write!(f, "{e}"),
        }
    }
}

pub fn client() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .gzip(true)
        .build()?)
}

/// GET，被限流（429）时退避重试几次（官方：没有 Retry-After，按指数退避）。
async fn get(http: &reqwest::Client, cfg: &KalshiConfig, path: &str) -> Result<Value, KalshiError> {
    let mut wait = std::time::Duration::from_millis(500);
    for _ in 0..3 {
        match get_once(http, cfg, path).await {
            Err(KalshiError::RateLimited) => {
                tokio::time::sleep(wait).await;
                wait *= 2;
            }
            other => return other,
        }
    }
    get_once(http, cfg, path).await
}

async fn get_once(
    http: &reqwest::Client,
    cfg: &KalshiConfig,
    path: &str,
) -> Result<Value, KalshiError> {
    let url = format!("{}{}", cfg.base_url.trim_end_matches('/'), path);
    let resp = http
        .get(&url)
        .send()
        .await
        .map_err(|e| KalshiError::Other(e.without_url().to_string()))?;
    match resp.status().as_u16() {
        404 => return Err(KalshiError::NotFound),
        429 => return Err(KalshiError::RateLimited),
        s if !(200..300).contains(&s) => {
            return Err(KalshiError::Other(format!("HTTP {s}")));
        }
        _ => {}
    }
    let body = crate::net::read_limited(resp, crate::net::MAX_BODY)
        .await
        .map_err(KalshiError::Other)?;
    serde_json::from_slice(&body).map_err(|e| KalshiError::Other(format!("响应不是 JSON：{e}")))
}

fn enc(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// `[markets.kalshi]` 里填的是市场 ticker 还是事件 ticker。
#[derive(Debug, Clone, PartialEq)]
pub enum Target {
    Ticker(String),
    Event(String),
}

/// 没填、或者还是模板里的占位符（“填写…”）都算没有：占位符 ticker 不能挡住填好的 event。
pub fn target(mk: &MarketKalshi) -> Result<Target> {
    let filled = |x: &Option<String>| {
        x.as_deref()
            .map(str::trim)
            .filter(|v| !crate::config::is_placeholder(v))
            .map(String::from)
    };
    match (filled(&mk.ticker), filled(&mk.event)) {
        (Some(t), _) => Ok(Target::Ticker(t)),
        (None, Some(e)) => Ok(Target::Event(e)),
        (None, None) => bail!("[markets.kalshi] 要填 ticker 或 event"),
    }
}

/// 核对这场比赛在 Kalshi 上的市场：ticker 存在、队名对得上、是否正在交易。
pub async fn resolve(
    http: &reqwest::Client,
    cfg: &KalshiConfig,
    mk: &MarketKalshi,
    outcome_a: &str,
    outcome_b: &str,
    draw_rule: Option<DrawRule>,
) -> Result<Resolved> {
    let event_ticker = match target(mk)? {
        Target::Ticker(t) => {
            let v = get(http, cfg, &format!("/markets/{}", enc(&t)))
                .await
                .map_err(|e| anyhow!("读取 Kalshi 市场 {t} 失败：{e}"))?;
            let m = v
                .get("market")
                .and_then(parse_market)
                .ok_or_else(|| anyhow!("Kalshi 市场 {t} 的响应格式不对"))?;
            if m.event_ticker.is_empty() {
                bail!("Kalshi 市场 {t} 没有 event_ticker");
            }
            m.event_ticker
        }
        Target::Event(e) => e,
    };
    let v = get(
        http,
        cfg,
        &format!("/markets?event_ticker={}", enc(&event_ticker)),
    )
    .await
    .map_err(|e| anyhow!("读取 Kalshi 事件 {event_ticker} 失败：{e}"))?;
    let markets = parse_market_list(&v);
    if markets.is_empty() {
        bail!("Kalshi 事件 {event_ticker} 里没有市场");
    }
    let name_a = mk.outcome_a_name.as_deref().unwrap_or(outcome_a);
    let name_b = mk.outcome_b_name.as_deref().unwrap_or(outcome_b);
    let (a, b) = pick(&markets, name_a, name_b, draw_rule)
        .with_context(|| format!("Kalshi 事件 {event_ticker}"))?;
    let usable = [Some(&a), b.as_ref()]
        .into_iter()
        .flatten()
        .find(|m| m.status != "active")
        .map_or(Ok(()), |m| {
            Err(format!(
                "Kalshi 市场 {} 状态是 {}，不在交易",
                m.ticker, m.status
            ))
        });
    Ok(Resolved {
        a_ticker: a.ticker,
        b_ticker: b.map(|m| m.ticker),
        event_ticker,
        usable,
        names: markets.into_iter().map(|m| m.yes_sub_title).collect(),
    })
}

/// 批量拉订单簿（每次最多 100 个 ticker）。
pub async fn fetch_books(
    http: &reqwest::Client,
    cfg: &KalshiConfig,
    tickers: &[String],
) -> Result<HashMap<String, Value>, KalshiError> {
    fetch_books_with(http, cfg, tickers, true).await
}

/// `retry`：被限流时在这里退避重试（一次性的查询用）。轮询循环不重试，由循环自己拉长间隔——
/// 以前每轮在这里重试 3 次、卡 3.5 秒，循环自己的退避再叠上去
async fn fetch_books_with(
    http: &reqwest::Client,
    cfg: &KalshiConfig,
    tickers: &[String],
    retry: bool,
) -> Result<HashMap<String, Value>, KalshiError> {
    let mut out = HashMap::new();
    for chunk in tickers.chunks(100) {
        let q: Vec<String> = chunk
            .iter()
            .map(|t| format!("tickers={}", enc(t)))
            .collect();
        let path = format!("/markets/orderbooks?{}", q.join("&"));
        let v = if retry {
            get(http, cfg, &path).await?
        } else {
            get_once(http, cfg, &path).await?
        };
        out.extend(parse_orderbooks(&v).map_err(|e| KalshiError::Other(format!("{e:#}")))?);
    }
    Ok(out)
}

/// 复查一个 ticker 的状态最多等这么久：复查夹在两次拉盘口之间，不能把盘口拖到过期。
const STATUS_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(4);

/// 轮询的时间参数（测试里用很小的值）。
#[derive(Debug, Clone, Copy)]
struct Timing {
    /// 正常的轮询间隔
    base: std::time::Duration,
    /// 被限流时间隔最多拉到这么长
    max_wait: std::time::Duration,
    /// 多久复查一轮交易状态
    recheck_every: std::time::Duration,
    /// 复查一个 ticker 最多等多久
    status_timeout: std::time::Duration,
}

/// 一轮交易状态复查的进度。
///
/// 每个轮询周期只查一个 ticker（单次请求、不重试、有超时），一个订阅的 ticker 都查完才下结论。
/// 以前是到点后在轮询循环里把所有 ticker 挨个查完才继续拉盘口：十场比赛 20 个 ticker，
/// 碰上限流每个要退避 3.5 秒，一分多钟没有新盘口，所有 Kalshi 参考每十分钟集体过期一次。
#[derive(Debug, Default)]
struct StatusRound {
    queue: VecDeque<(MarketId, String)>,
    /// 这一轮里有 ticker 没查清（请求失败）的比赛：其余 ticker 是 active 也不能报“正在交易”
    unclear: HashSet<MarketId>,
    /// 这一轮里已经查出不在交易的比赛：剩下的 ticker 不用再查
    closed: HashSet<MarketId>,
}

impl StatusRound {
    fn start(subs: &[KalshiSub]) -> Self {
        Self {
            queue: subs
                .iter()
                .flat_map(|s| {
                    std::iter::once(&s.a_ticker)
                        .chain(s.b_ticker.as_ref())
                        .map(|t| (s.market.clone(), t.clone()))
                })
                .collect(),
            ..Default::default()
        }
    }

    /// 下一个要查的（比赛, ticker）；这一轮查完了返回 None。
    fn next(&mut self) -> Option<(MarketId, String)> {
        while let Some((market, ticker)) = self.queue.pop_front() {
            if !self.closed.contains(&market) {
                return Some((market, ticker));
            }
        }
        None
    }

    /// 记下一个 ticker 的状态（`None` = 没查到）。这场比赛有结论时返回（是否可用, 原因）：
    /// 任何一个市场不是 active 就是不可用；全部查到 active 才是可用；有没查清的就保持原状。
    fn record(
        &mut self,
        market: &MarketId,
        ticker: &str,
        status: Option<&str>,
    ) -> Option<(bool, String)> {
        match status {
            Some("active") => {
                let more = self.queue.iter().any(|(m, _)| m == market);
                (!more && !self.unclear.contains(market))
                    .then(|| (true, "Kalshi 显示正在交易".to_string()))
            }
            Some(other) => {
                self.closed.insert(market.clone());
                Some((
                    false,
                    format!("Kalshi 市场 {ticker} 状态是 {other}，不在交易"),
                ))
            }
            None => {
                self.unclear.insert(market.clone());
                None
            }
        }
    }
}

/// 查一个 ticker 的交易状态：单次请求、不重试（被限流就等下一轮）、有超时。
async fn ticker_status(
    http: &reqwest::Client,
    cfg: &KalshiConfig,
    ticker: &str,
    timeout: std::time::Duration,
) -> Result<String, KalshiError> {
    let path = format!("/markets/{}", enc(ticker));
    match tokio::time::timeout(timeout, get_once(http, cfg, &path)).await {
        Ok(Ok(v)) => Ok(v
            .get("market")
            .map(|m| text(m, "status"))
            .unwrap_or_default()),
        Ok(Err(e)) => Err(e),
        Err(_) => Err(KalshiError::Other(format!(
            "{} 毫秒内没有响应",
            timeout.as_millis()
        ))),
    }
}

/// 轮询订单簿，发给引擎（以 A 计价），并定期复查市场是否还在交易。
/// `new_subs`：启动时没核对成功、之后补上的订阅（和启动时的订阅一样轮询、一样复查）。
/// `max_backoff`：被限流时轮询间隔最多拉到这么长——必须明显短于引擎判断“数据过期”的时间
/// （`engine.poly_max_age`），否则 Kalshi 会在“可用 / 过期”之间来回跳。
pub async fn run(
    cfg: KalshiConfig,
    subs: Vec<KalshiSub>,
    ev_tx: UnboundedSender<Event>,
    new_subs: UnboundedReceiver<KalshiSub>,
    max_backoff: std::time::Duration,
) {
    let http = match client() {
        Ok(h) => h,
        Err(e) => {
            warn!("Kalshi HTTP 客户端创建失败：{e:#}");
            return;
        }
    };
    let base = cfg
        .poll_every
        .to_std()
        .unwrap_or(std::time::Duration::from_secs(3))
        .max(std::time::Duration::from_millis(500));
    let timing = Timing {
        base,
        max_wait: max_backoff.max(base),
        recheck_every: cfg
            .recheck_every
            .to_std()
            .unwrap_or(std::time::Duration::from_secs(600))
            .max(std::time::Duration::from_secs(10)),
        status_timeout: STATUS_TIMEOUT,
    };
    poll_loop(&http, &cfg, subs, ev_tx, new_subs, timing).await
}

async fn poll_loop(
    http: &reqwest::Client,
    cfg: &KalshiConfig,
    mut subs: Vec<KalshiSub>,
    ev_tx: UnboundedSender<Event>,
    mut new_subs: UnboundedReceiver<KalshiSub>,
    timing: Timing,
) {
    let mut next_recheck = tokio::time::Instant::now() + timing.recheck_every;
    let mut round: Option<StatusRound> = None;
    let mut wait = timing.base;
    // 状态复查被限流 / 出错：单独退避（不影响拉盘口的节奏）。以前复查被限流时把盘口的间隔翻倍，
    // 下一次盘口成功又重置，复查接着每个周期撞一次 429
    let mut status_pause_until: Option<tokio::time::Instant> = None;
    let mut status_backoff = timing.max_wait;
    let mut failures = 0u32;
    let mut down = false;
    // 批量返回里连续缺了多少次（只用来控制提醒的频率）
    let mut missing: HashMap<MarketId, u32> = HashMap::new();
    loop {
        while let Ok(s) = new_subs.try_recv() {
            info!(market = %s.market, ticker = %s.a_ticker, "补上 Kalshi 订阅");
            subs.push(s);
        }
        if subs.is_empty() {
            match new_subs.recv().await {
                Some(s) => {
                    subs.push(s);
                    continue;
                }
                None => return,
            }
        }
        if round.is_none() && tokio::time::Instant::now() >= next_recheck {
            next_recheck = tokio::time::Instant::now() + timing.recheck_every;
            round = Some(StatusRound::start(&subs));
        }
        let tickers: Vec<String> = subs
            .iter()
            .flat_map(|s| std::iter::once(s.a_ticker.clone()).chain(s.b_ticker.clone()))
            .collect();
        // 复查状态花掉的时间从下面的等待里扣掉，拉盘口的节奏不变
        let mut spent = std::time::Duration::ZERO;
        match fetch_books_with(http, cfg, &tickers, false).await {
            Ok(books) => {
                failures = 0;
                down = false;
                wait = timing.base;
                let now = Utc::now();
                for s in &subs {
                    let (signal, top) = match sub_book(s, &books, now) {
                        Ok(book) => {
                            missing.remove(&s.market);
                            (book.signal(cfg.depth_band, cfg.impact_notional), book.top())
                        }
                        // 这一次没有它的盘口：告诉引擎现在没有 Kalshi 价格（和空盘口一样处理），
                        // 不能悄悄沿用上一次的，更不能只拿一半来合
                        Err(ticker) => {
                            let n = missing.entry(s.market.clone()).or_insert(0);
                            *n += 1;
                            if *n == 1 || n.is_multiple_of(100) {
                                warn!(market = %s.market, ticker = %ticker, times = *n, "Kalshi 的批量返回里没有这个市场的盘口，这场暂时没有 Kalshi 参考价");
                            }
                            (None, Top::default())
                        }
                    };
                    let ev = Event::Reference {
                        market: s.market.clone(),
                        source: RefSource::Kalshi,
                        signal,
                        top,
                    };
                    if ev_tx.send(ev).is_err() {
                        return;
                    }
                }
                // 盘口拉成功了才顺带复查一个 ticker：被限流、出错的时候不再多发请求
                let status_paused =
                    status_pause_until.is_some_and(|t| tokio::time::Instant::now() < t);
                if let Some(r) = round.as_mut().filter(|_| !status_paused) {
                    if let Some((market, ticker)) = r.next() {
                        let t0 = tokio::time::Instant::now();
                        let status = match ticker_status(http, cfg, &ticker, timing.status_timeout)
                            .await
                        {
                            Ok(st) => {
                                status_pause_until = None;
                                status_backoff = timing.max_wait;
                                Some(st)
                            }
                            // 市场不存在了（下架、ticker 改了）：不能再当成正在交易
                            Err(KalshiError::NotFound) => {
                                status_pause_until = None;
                                status_backoff = timing.max_wait;
                                Some("不存在（404）".to_string())
                            }
                            Err(e) => {
                                debug!(market = %market, ticker = %ticker, "复查 Kalshi 市场失败：{e}");
                                status_pause_until =
                                    Some(tokio::time::Instant::now() + status_backoff);
                                status_backoff = (status_backoff * 2).min(timing.recheck_every);
                                None
                            }
                        };
                        spent = t0.elapsed();
                        if let Some((usable, reason)) =
                            r.record(&market, &ticker, status.as_deref())
                        {
                            let ev = Event::ReferenceStatus {
                                market,
                                source: RefSource::Kalshi,
                                usable,
                                reason,
                            };
                            if ev_tx.send(ev).is_err() {
                                return;
                            }
                        }
                    } else {
                        round = None;
                    }
                }
            }
            Err(e) => {
                failures += 1;
                // 限流、5xx、超时都退避（以前只有限流退避，服务端出错时照样每个周期打一次）
                wait = (wait * 2).min(timing.max_wait);
                if failures == 1 || failures.is_multiple_of(20) {
                    warn!(failures, "拉取 Kalshi 订单簿失败：{e}");
                }
                // 连续失败：告诉引擎这个参考市场断了（数据会过期，不能再当真）
                if failures >= 3 && !down {
                    down = true;
                    for s in &subs {
                        let _ = ev_tx.send(Event::ReferenceDown {
                            market: s.market.clone(),
                            source: RefSource::Kalshi,
                        });
                    }
                }
            }
        }
        tokio::time::sleep(wait.saturating_sub(spent)).await;
    }
}

/// 启动时核对失败（网络等）：后台重试，成功后补上订阅。
#[allow(clippy::too_many_arguments)]
pub async fn resolve_later(
    cfg: KalshiConfig,
    market: MarketId,
    mk: MarketKalshi,
    outcome_a: String,
    outcome_b: String,
    draw_rule: Option<DrawRule>,
    ev_tx: UnboundedSender<Event>,
    sub_tx: UnboundedSender<KalshiSub>,
) {
    let Ok(http) = client() else { return };
    let mut wait = std::time::Duration::from_secs(30);
    loop {
        tokio::time::sleep(wait).await;
        match resolve(&http, &cfg, &mk, &outcome_a, &outcome_b, draw_rule).await {
            Ok(r) => {
                info!(market = %market, ticker = %r.a_ticker, "Kalshi 市场核对成功（重试）");
                let (usable, reason) = match &r.usable {
                    Ok(()) => (true, "Kalshi 显示正在交易".to_string()),
                    Err(reason) => (false, reason.clone()),
                };
                let _ = ev_tx.send(Event::ReferenceStatus {
                    market: market.clone(),
                    source: RefSource::Kalshi,
                    usable,
                    reason,
                });
                let _ = sub_tx.send(KalshiSub {
                    market,
                    a_ticker: r.a_ticker,
                    b_ticker: r.b_ticker,
                });
                return;
            }
            Err(e) => {
                wait = (wait * 2).min(std::time::Duration::from_secs(600));
                warn!(market = %market, "Kalshi 市场仍核对失败，{} 秒后再试：{e:#}", wait.as_secs());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn markets() -> Vec<KMarket> {
        // 与 GET /markets?event_ticker=KXCS2GAME-26DEC081300WBTAVP 的真实返回一致（截取）
        parse_market_list(&json!({"cursor": "", "markets": [
            {"ticker": "KXCS2GAME-26DEC081300WBTAVP-VP", "event_ticker": "KXCS2GAME-26DEC081300WBTAVP",
             "yes_sub_title": "Virtus.pro", "status": "active", "yes_bid_dollars": "0.6800"},
            {"ticker": "KXCS2GAME-26DEC081300WBTAVP-WBTA", "event_ticker": "KXCS2GAME-26DEC081300WBTAVP",
             "yes_sub_title": "WBT Academy", "status": "active"}
        ]}))
    }

    #[test]
    fn picks_team_markets_by_name() {
        let ms = markets();
        let (a, b) = pick(&ms, "Virtus Pro", "WBT Academy", None).unwrap();
        assert_eq!(a.ticker, "KXCS2GAME-26DEC081300WBTAVP-VP");
        assert_eq!(b.unwrap().ticker, "KXCS2GAME-26DEC081300WBTAVP-WBTA");
        // A / B 反过来写：A 就是 WBT Academy 的市场
        let (a, _) = pick(&ms, "WBT Academy", "Virtus.pro", None).unwrap();
        assert!(a.ticker.ends_with("-WBTA"));
        let err = pick(&ms, "NAVI", "WBT Academy", None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("Virtus.pro / WBT Academy"), "{err}");
        // 有平局市场：只有 not_a 才能用
        let mut three = ms.clone();
        three.push(KMarket {
            ticker: "X-TIE".into(),
            event_ticker: "X".into(),
            yes_sub_title: "Tie".into(),
            status: "active".into(),
        });
        assert!(pick(&three, "Virtus.pro", "WBT Academy", None).is_err());
        let (a, b) = pick(&three, "Virtus.pro", "WBT Academy", Some(DrawRule::NotA)).unwrap();
        // 平局市场（问的是会不会打平）：Kalshi 这里只认两队的市场，不能当参考
        assert!(pick(&three, "Virtus.pro", "WBT Academy", Some(DrawRule::Draw)).is_err());
        assert!(a.ticker.ends_with("-VP") && b.is_none());
        // B 队名字对不上：报错并提示用 outcome_b_name（不能默认“另一个就是 B”——可能是 A 的另一场比赛）
        let err = pick(&ms, "Virtus.pro", "Winline Academy", None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("outcome_b_name"), "{err}");
        // 冠军盘之类的多队事件：A 的 YES 不是“这场 A 赢”，不能用
        let mut many = ms.clone();
        many.push(KMarket {
            ticker: "X-NAVI".into(),
            event_ticker: "X".into(),
            yes_sub_title: "NAVI".into(),
            status: "active".into(),
        });
        let err = pick(&many, "Virtus.pro", "WBT Academy", None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("3 个队伍市场"), "{err}");
        // A、B 写成同一个队
        assert!(pick(&ms, "Virtus.pro", "Virtus.pro", None).is_err());
    }

    #[test]
    fn placeholder_ticker_does_not_hide_a_real_event() {
        let mk = |ticker: Option<&str>, event: Option<&str>| MarketKalshi {
            ticker: ticker.map(String::from),
            event: event.map(String::from),
            ..Default::default()
        };
        assert_eq!(
            target(&mk(Some("填写"), Some(" KXCS2GAME-X "))).unwrap(),
            Target::Event("KXCS2GAME-X".into())
        );
        assert_eq!(
            target(&mk(Some("KXCS2GAME-X-VP"), Some("KXCS2GAME-X"))).unwrap(),
            Target::Ticker("KXCS2GAME-X-VP".into())
        );
        assert!(target(&mk(Some(""), None)).is_err());
        assert!(target(&mk(None, Some("填写事件"))).is_err());
    }

    #[test]
    fn crossed_or_locked_merged_book_is_netted_out() {
        let now = Utc::now();
        // 真实抓到过的情形：两个市场最前面各挂着 0.01 张的小单，合起来正好锁在 0.70 / 0.70
        let a = json!({"yes_dollars": [["0.6500", "100.00"], ["0.6800", "88.01"]],
                       "no_dollars": [["0.2800", "300.00"], ["0.3000", "0.01"]]});
        let b = json!({"yes_dollars": [["0.2700", "150.00"], ["0.2800", "0.01"]],
                       "no_dollars": [["0.6700", "50.00"], ["0.7000", "0.01"]]});
        let book = book_for(&a, Some(&b), now);
        let top = book.top();
        let (bid, ask) = (top.bid.unwrap(), top.ask.unwrap());
        assert!(bid.price < ask.price, "{bid:?} {ask:?}");
        assert_eq!(
            bid.price, 0.68,
            "0.70 的 0.01 张买单和 0.70 的 0.01 张卖单互相抵掉"
        );
        assert!((ask.price - 0.72).abs() < 1e-9, "{ask:?}");
        assert!(book.signal(0.05, 50.0).is_some(), "抵掉之后有正常的参考价");
        // 真的倒挂（两边都有量）：抵掉重叠的部分，剩下的不交叉
        let a = json!({"yes_dollars": [["0.6000", "500.00"], ["0.7000", "100.00"]],
                       "no_dollars": [["0.2500", "500.00"]]});
        let b = json!({"yes_dollars": [["0.3200", "60.00"]], "no_dollars": []});
        // A 买 0.70×100；B 的 YES 买 0.32×60 = A 卖 0.68×60 → 抵掉 60，剩 A 买 0.70×40
        let book = book_for(&a, Some(&b), now);
        let top = book.top();
        assert_eq!(top.bid.unwrap().price, 0.70);
        assert!((top.bid.unwrap().size - 40.0).abs() < 1e-9);
        assert!((top.ask.unwrap().price - 0.75).abs() < 1e-9);
    }

    #[test]
    fn merges_both_team_books_into_one_a_priced_book() {
        let now = Utc::now();
        // A 队（VP）市场：YES 买 0.68×88，NO 买 0.30×0.01（尘埃单）、0.29×200
        let a = json!({"yes_dollars": [["0.6500", "100.00"], ["0.6800", "88.01"]],
                       "no_dollars": [["0.2900", "200.00"], ["0.3000", "0.01"]]});
        // B 队（WBTA）市场：YES 买 0.28×0.01（尘埃单）、0.27×150；NO 买 0.69×40
        let b = json!({"yes_dollars": [["0.2700", "150.00"], ["0.2800", "0.01"]],
                       "no_dollars": [["0.6900", "40.00"]]});
        let book = book_for(&a, Some(&b), now);
        let top = book.top();
        // A 的买：0.69（B 的 NO）> 0.68（A 的 YES）
        assert_eq!(top.bid.unwrap().price, 0.69);
        // A 的卖：1 − 0.30 = 0.70 和 1 − 0.28 = 0.72 → 最优 0.70（尘埃单）
        assert!((top.ask.unwrap().price - 0.70).abs() < 1e-9);
        // 冲击价不受尘埃单影响：卖侧前 50 USDT 主要来自 0.71（A 市场 NO 0.29×200）
        let s = book.signal(0.03, 50.0).unwrap();
        assert!(s.micro > 0.69 && s.micro < 0.71, "{}", s.micro);
        // 只有 A 市场时也能用
        let only_a = book_for(&a, None, now);
        assert_eq!(only_a.top().bid.unwrap().price, 0.68);
        // 空簿 / 未知 ticker：没有信号
        let empty = book_for(&json!({"yes_dollars": [], "no_dollars": []}), None, now);
        assert!(empty.signal(0.03, 50.0).is_none());
    }

    fn sub(market: &str, a: &str, b: Option<&str>) -> KalshiSub {
        KalshiSub {
            market: market.into(),
            a_ticker: a.into(),
            b_ticker: b.map(String::from),
        }
    }

    #[test]
    fn ticker_missing_from_the_batch_is_no_price_not_half_a_book() {
        let now = Utc::now();
        let a = json!({"yes_dollars": [["0.6800", "88.00"]], "no_dollars": [["0.2900", "200.00"]]});
        let b = json!({"yes_dollars": [["0.2700", "150.00"]], "no_dollars": [["0.6900", "40.00"]]});
        let both = HashMap::from([("A".to_string(), a.clone()), ("B".to_string(), b.clone())]);
        let s = sub("m1", "A", Some("B"));
        let full = sub_book(&s, &both, now).unwrap();
        assert_eq!(full.top().bid.unwrap().price, 0.69, "合并了 B 的 NO 买单");
        // B 队的市场不在返回里：以前当成“没有 B 市场”只用 A 的一半（买一变成 0.68），当成正常价格
        let only_a = HashMap::from([("A".to_string(), a.clone())]);
        assert_eq!(sub_book(&s, &only_a, now).unwrap_err(), "B");
        // A 队的不在：同样没有价格
        let only_b = HashMap::from([("B".to_string(), b)]);
        assert_eq!(sub_book(&s, &only_b, now).unwrap_err(), "A");
        // 本来就只有 A 市场的订阅（有平局的事件）：A 在就行
        let single = sub("m2", "A", None);
        assert_eq!(
            sub_book(&single, &only_a, now)
                .unwrap()
                .top()
                .bid
                .unwrap()
                .price,
            0.68
        );
    }

    #[test]
    fn status_round_checks_one_ticker_at_a_time_and_concludes_per_match() {
        let subs = vec![
            sub("m1", "A1", Some("B1")),
            sub("m2", "A2", Some("B2")),
            sub("m3", "A3", None),
            sub("m4", "A4", Some("B4")),
        ];
        let mut r = StatusRound::start(&subs);
        let step = |r: &mut StatusRound, status: Option<&str>| {
            let (m, t) = r.next().expect("这一轮还没查完");
            let out = r.record(&m, &t, status);
            (m, t, out)
        };
        // m1：两个市场都 active，查完第二个才报“正在交易”
        let (_, t, out) = step(&mut r, Some("active"));
        assert_eq!(t, "A1");
        assert!(out.is_none(), "只查了一个，还不能下结论");
        let (m, t, out) = step(&mut r, Some("active"));
        assert_eq!((m.as_str(), t.as_str()), ("m1", "B1"));
        assert!(out.unwrap().0);
        // m2：A 已经结算 → 马上报不可用，B 不用再查
        let (m, _, out) = step(&mut r, Some("finalized"));
        let (usable, reason) = out.unwrap();
        assert_eq!(m, "m2");
        assert!(
            !usable && reason.contains("A2") && reason.contains("finalized"),
            "{reason}"
        );
        // m3：只有一个市场
        let (m, t, out) = step(&mut r, Some("active"));
        assert_eq!(
            (m.as_str(), t.as_str()),
            ("m3", "A3"),
            "跳过了 m2 剩下的 B2"
        );
        assert!(out.unwrap().0);
        // m4：A 没查到（超时 / 限流），B 是 active → 没有结论，保持原状
        let (_, _, out) = step(&mut r, None);
        assert!(out.is_none());
        let (m, t, out) = step(&mut r, Some("active"));
        assert_eq!((m.as_str(), t.as_str()), ("m4", "B4"));
        assert!(out.is_none(), "有一个没查清，不能报“正在交易”");
        assert!(r.next().is_none(), "这一轮查完了");
        // 没查清的那个之后查到“不在交易”仍然算数
        let mut r = StatusRound::start(&subs[3..]);
        step(&mut r, None);
        let (_, _, out) = step(&mut r, Some("closed"));
        assert!(!out.unwrap().0);
    }

    /// 本地假 Kalshi：按请求路径返回（延迟毫秒, 状态码, JSON）。
    async fn mock_kalshi(handler: fn(&str) -> (u64, u16, String)) -> String {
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
                    let (delay, status, text) = handler(&path);
                    tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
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

    /// 订单簿接口：请求里的每个 ticker 都给一本正常的盘口，除了名字里带 MISSING 的。
    fn books_response(path: &str) -> String {
        let obs: Vec<Value> = path
            .split(['?', '&'])
            .filter_map(|kv| kv.strip_prefix("tickers="))
            .filter(|t| !t.contains("MISSING"))
            .map(|t| {
                let fp = if t.starts_with('A') {
                    json!({"yes_dollars": [["0.6800", "500.00"]], "no_dollars": [["0.3000", "500.00"]]})
                } else {
                    json!({"yes_dollars": [["0.3000", "500.00"]], "no_dollars": [["0.6800", "500.00"]]})
                };
                json!({"ticker": t, "orderbook_fp": fp})
            })
            .collect();
        json!({"orderbooks": obs}).to_string()
    }

    struct Seen {
        /// 每场比赛收到盘口的时刻、有没有价格
        frames: HashMap<MarketId, Vec<(std::time::Instant, bool)>>,
        status: Vec<(MarketId, bool, String)>,
        /// 收到的“参考市场断了”
        down: usize,
    }

    /// 用假 Kalshi 跑一段时间的轮询，收集发给引擎的事件。
    async fn poll_for(
        handler: fn(&str) -> (u64, u16, String),
        subs: Vec<KalshiSub>,
        timing: Timing,
        run_ms: u64,
    ) -> Seen {
        let base_url = mock_kalshi(handler).await;
        let cfg = KalshiConfig {
            base_url,
            ..Default::default()
        };
        let http = client().unwrap();
        let (ev_tx, mut ev_rx) = tokio::sync::mpsc::unbounded_channel();
        let (_sub_tx, sub_rx) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            poll_loop(&http, &cfg, subs, ev_tx, sub_rx, timing).await;
        });
        let mut seen = Seen {
            frames: HashMap::new(),
            status: Vec::new(),
            down: 0,
        };
        let end = tokio::time::Instant::now() + std::time::Duration::from_millis(run_ms);
        while let Ok(Some(ev)) = tokio::time::timeout_at(end, ev_rx.recv()).await {
            match ev {
                Event::Reference { market, signal, .. } => seen
                    .frames
                    .entry(market)
                    .or_default()
                    .push((std::time::Instant::now(), signal.is_some())),
                Event::ReferenceStatus {
                    market,
                    usable,
                    reason,
                    ..
                } => seen.status.push((market, usable, reason)),
                Event::ReferenceDown { .. } => seen.down += 1,
                _ => {}
            }
        }
        task.abort();
        seen
    }

    fn ms(n: u64) -> std::time::Duration {
        std::time::Duration::from_millis(n)
    }

    #[tokio::test]
    async fn slow_status_rechecks_do_not_stall_book_polling() {
        // 状态接口很慢（每个 ticker 400 毫秒，超过复查的超时）；盘口接口正常。
        // 以前到点后在循环里把 10 个 ticker 挨个查完才继续拉盘口：这里会停 4 秒（实盘是一分多钟，
        // 超过引擎的过期时间）。现在每个周期最多等一个 ticker 的超时。
        fn handler(path: &str) -> (u64, u16, String) {
            if path.starts_with("/markets/orderbooks") {
                (0, 200, books_response(path))
            } else {
                (
                    400,
                    200,
                    json!({"market": {"status": "active"}}).to_string(),
                )
            }
        }
        let subs: Vec<KalshiSub> = (0..5)
            .map(|i| sub(&format!("m{i}"), &format!("A{i}"), Some(&format!("B{i}"))))
            .collect();
        let timing = Timing {
            base: ms(20),
            max_wait: ms(40),
            recheck_every: ms(100),
            status_timeout: ms(50),
        };
        let seen = poll_for(handler, subs, timing, 1500).await;
        let frames = &seen.frames["m0"];
        assert!(frames.iter().all(|(_, priced)| *priced));
        // 只数复查开始以后（第一次盘口之后 300 毫秒起）的那 1.2 秒：正常每 50 毫秒左右一次，
        // 有二十来次；挨个查完整轮的话每 500 毫秒才一次，不设超时的话每 400 毫秒一次，只有两三次。
        // 按次数判断，机器忙的时候偶尔卡一下不会误报
        let t0 = frames[0].0;
        let during = frames.iter().filter(|(t, _)| *t - t0 >= ms(300)).count();
        assert!(during >= 8, "复查状态期间的 1.2 秒里只拉了 {during} 次盘口");
        // 状态一个都没查到（全部超时）：不下结论
        assert!(seen.status.is_empty(), "{:?}", seen.status);
    }

    #[tokio::test]
    async fn status_recheck_reports_closed_markets_and_missing_books_carry_no_price() {
        fn handler(path: &str) -> (u64, u16, String) {
            if path.starts_with("/markets/orderbooks") {
                (0, 200, books_response(path))
            } else if path.ends_with("/B1") {
                (
                    0,
                    200,
                    json!({"market": {"status": "finalized"}}).to_string(),
                )
            } else if path.ends_with("/A2") {
                (0, 429, "{}".into())
            } else {
                (0, 200, json!({"market": {"status": "active"}}).to_string())
            }
        }
        let subs = vec![
            sub("m0", "A0", Some("B0")),
            sub("m1", "A1", Some("B1")),
            sub("m2", "A2", Some("B2")),
            // B 队的盘口不在批量返回里
            sub("m3", "A3", Some("B3-MISSING")),
        ];
        let timing = Timing {
            base: ms(10),
            max_wait: ms(20),
            recheck_every: ms(50),
            status_timeout: ms(500),
        };
        let seen = poll_for(handler, subs, timing, 1200).await;
        // m0 正在交易；m1 的 B 市场已结算 → 不可用；m2 有一个被限流没查到 → 不下结论
        let last = |m: &str| seen.status.iter().rev().find(|(x, _, _)| x == m).cloned();
        assert_eq!(last("m0").map(|x| x.1), Some(true));
        let (_, usable, reason) = last("m1").expect("m1 应该有结论");
        assert!(!usable && reason.contains("B1"), "{reason}");
        assert!(last("m2").is_none(), "{:?}", seen.status);
        // 盘口：m0 有价格；m3 每次都明确报“没有价格”，而不是用 A 队的一半合成
        assert!(seen.frames["m0"].iter().all(|(_, priced)| *priced));
        let m3 = &seen.frames["m3"];
        assert!(
            m3.len() >= 5 && m3.iter().all(|(_, priced)| !*priced),
            "{}",
            m3.len()
        );
    }

    /// 服务端出错（5xx）也退避，不是每个周期照打；被限流时不在一轮里内部重试（卡 3.5 秒），
    /// 由循环自己拉长间隔，连续失败很快就告诉引擎参考断了
    #[tokio::test]
    async fn book_errors_back_off_and_rate_limits_are_not_retried_inline() {
        static HITS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        fn server_error(_path: &str) -> (u64, u16, String) {
            HITS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            (0, 500, "{}".into())
        }
        let timing = Timing {
            base: ms(20),
            max_wait: ms(160),
            recheck_every: ms(60_000),
            status_timeout: ms(50),
        };
        let subs = vec![sub("m0", "A0", Some("B0"))];
        let seen = poll_for(server_error, subs.clone(), timing, 1000).await;
        let hits = HITS.load(std::sync::atomic::Ordering::SeqCst);
        assert!(hits <= 15, "服务端出错时 1 秒内请求了 {hits} 次");
        assert!(seen.down >= 1);
        fn limited(_path: &str) -> (u64, u16, String) {
            (0, 429, "{}".into())
        }
        let seen = poll_for(limited, subs, timing, 1000).await;
        assert!(seen.down >= 1, "被限流时一轮卡几秒，迟迟不报参考断了");
    }

    /// 状态复查被限流：复查自己退避，不在每个周期都撞一次 429；拉盘口照常
    #[tokio::test]
    async fn status_rate_limits_back_off_on_their_own() {
        static STATUS_HITS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        fn handler(path: &str) -> (u64, u16, String) {
            if path.starts_with("/markets/orderbooks") {
                (0, 200, books_response(path))
            } else {
                STATUS_HITS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                (0, 429, "{}".into())
            }
        }
        let timing = Timing {
            base: ms(10),
            max_wait: ms(20),
            recheck_every: ms(400),
            status_timeout: ms(500),
        };
        // 10 场比赛、20 个 ticker：不退避的话一轮复查就是连续 20 次 429
        let subs: Vec<KalshiSub> = (0..10)
            .map(|i| sub(&format!("m{i}"), &format!("A{i}"), Some(&format!("B{i}"))))
            .collect();
        let seen = poll_for(handler, subs, timing, 1500).await;
        let hits = STATUS_HITS.load(std::sync::atomic::Ordering::SeqCst);
        assert!(hits <= 15, "复查被限流后 1 秒内又查了 {hits} 次");
        assert!(seen.frames["m0"].len() >= 20, "{}", seen.frames["m0"].len());
    }

    /// 市场查不到了（404）：Kalshi 参考不可用，不能当成正在交易
    #[tokio::test]
    async fn a_ticker_that_no_longer_exists_makes_kalshi_unusable() {
        fn handler(path: &str) -> (u64, u16, String) {
            if path.starts_with("/markets/orderbooks") {
                (0, 200, books_response(path))
            } else if path.ends_with("/B1") {
                (0, 404, "{}".into())
            } else {
                (0, 200, json!({"market": {"status": "active"}}).to_string())
            }
        }
        let timing = Timing {
            base: ms(10),
            max_wait: ms(20),
            recheck_every: ms(50),
            status_timeout: ms(500),
        };
        let seen = poll_for(handler, vec![sub("m1", "A1", Some("B1"))], timing, 800).await;
        let (_, usable, reason) = seen
            .status
            .iter()
            .rev()
            .find(|(m, _, _)| m == "m1")
            .cloned()
            .expect("应该有结论");
        assert!(!usable && reason.contains("404"), "{reason}");
    }

    #[test]
    fn parses_batch_orderbooks() {
        let v = json!({"orderbooks": [
            {"ticker": "A", "orderbook_fp": {"yes_dollars": [["0.5000", "10.00"]], "no_dollars": []}},
            {"ticker": "NOPE", "orderbook_fp": {"yes_dollars": [], "no_dollars": []}}
        ]});
        let m = parse_orderbooks(&v).unwrap();
        assert_eq!(m.len(), 2);
        assert_eq!(levels(&m["A"], "yes_dollars"), vec![(0.5, 10.0)]);
        // 没有 orderbook_fp 的条目当作没返回：不能拿 A 队的一半合成盘口
        let v = json!({"orderbooks": [
            {"ticker": "A0", "orderbook_fp": {"yes_dollars": [["0.5000", "10.00"]], "no_dollars": []}},
            {"ticker": "B0"},
            {"ticker": "B1", "orderbook_fp": null}
        ]});
        let m = parse_orderbooks(&v).unwrap();
        assert_eq!(m.len(), 1);
        let now = Utc::now();
        assert_eq!(
            sub_book(&sub("m0", "A0", Some("B0")), &m, now).unwrap_err(),
            "B0"
        );
        assert!(parse_orderbooks(&json!({"error": "x"})).is_err());
        assert_eq!(enc("KX-A B"), "KX-A%20B");
    }
}
