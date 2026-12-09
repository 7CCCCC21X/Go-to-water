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
use crate::types::MarketId;
use anyhow::{Context, Result, anyhow, bail};
use chrono::Utc;
use serde_json::Value;
use std::collections::HashMap;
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
    Ok(items
        .iter()
        .filter_map(|ob| {
            Some((
                ob.get("ticker")?.as_str()?.to_string(),
                ob.get("orderbook_fp").cloned().unwrap_or(Value::Null),
            ))
        })
        .collect())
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
    resp.json()
        .await
        .map_err(|e| KalshiError::Other(format!("响应不是 JSON：{}", e.without_url())))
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
    let mut out = HashMap::new();
    for chunk in tickers.chunks(100) {
        let q: Vec<String> = chunk
            .iter()
            .map(|t| format!("tickers={}", enc(t)))
            .collect();
        let v = get(http, cfg, &format!("/markets/orderbooks?{}", q.join("&"))).await?;
        out.extend(parse_orderbooks(&v).map_err(|e| KalshiError::Other(format!("{e:#}")))?);
    }
    Ok(out)
}

/// 轮询订单簿，发给引擎（以 A 计价），并定期复查市场是否还在交易。
/// `new_subs`：启动时没核对成功、之后补上的订阅（和启动时的订阅一样轮询、一样复查）。
/// `max_backoff`：被限流时轮询间隔最多拉到这么长——必须明显短于引擎判断“数据过期”的时间
/// （`engine.poly_max_age`），否则 Kalshi 会在“可用 / 过期”之间来回跳。
pub async fn run(
    cfg: KalshiConfig,
    mut subs: Vec<KalshiSub>,
    ev_tx: UnboundedSender<Event>,
    mut new_subs: UnboundedReceiver<KalshiSub>,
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
    let max_wait = max_backoff.max(base);
    let recheck_every = cfg
        .recheck_every
        .to_std()
        .unwrap_or(std::time::Duration::from_secs(600))
        .max(std::time::Duration::from_secs(10));
    let mut next_recheck = tokio::time::Instant::now() + recheck_every;
    let mut wait = base;
    let mut failures = 0u32;
    let mut down = false;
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
        if tokio::time::Instant::now() >= next_recheck {
            next_recheck = tokio::time::Instant::now() + recheck_every;
            if !recheck(&http, &cfg, &subs, &ev_tx).await {
                return;
            }
        }
        let tickers: Vec<String> = subs
            .iter()
            .flat_map(|s| std::iter::once(s.a_ticker.clone()).chain(s.b_ticker.clone()))
            .collect();
        match fetch_books(&http, &cfg, &tickers).await {
            Ok(books) => {
                failures = 0;
                down = false;
                wait = base;
                let now = Utc::now();
                for s in &subs {
                    let Some(a) = books.get(&s.a_ticker) else {
                        continue;
                    };
                    let b = s.b_ticker.as_ref().and_then(|t| books.get(t));
                    let book = book_for(a, b, now);
                    let ev = Event::Reference {
                        market: s.market.clone(),
                        source: RefSource::Kalshi,
                        signal: book.signal(cfg.depth_band, cfg.impact_notional),
                        top: book.top(),
                    };
                    if ev_tx.send(ev).is_err() {
                        return;
                    }
                }
            }
            Err(e) => {
                failures += 1;
                if matches!(e, KalshiError::RateLimited) {
                    wait = (wait * 2).min(max_wait);
                }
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
        tokio::time::sleep(wait).await;
    }
}

/// 一个订阅现在的交易状态：两队的市场都是 active 才算可用。查不到（网络错误）返回 None，保持原状。
async fn sub_status(
    http: &reqwest::Client,
    cfg: &KalshiConfig,
    s: &KalshiSub,
) -> Option<(bool, String)> {
    for t in std::iter::once(&s.a_ticker).chain(s.b_ticker.as_ref()) {
        match get(http, cfg, &format!("/markets/{}", enc(t))).await {
            Ok(v) => {
                let status = v
                    .get("market")
                    .map(|m| text(m, "status"))
                    .unwrap_or_default();
                if status != "active" {
                    return Some((false, format!("Kalshi 市场 {t} 状态是 {status}，不在交易")));
                }
            }
            Err(e) => {
                debug!(market = %s.market, ticker = %t, "复查 Kalshi 市场失败：{e}");
                return None;
            }
        }
    }
    Some((true, "Kalshi 显示正在交易".to_string()))
}

/// 复查所有订阅的交易状态并通知引擎。返回 false 表示引擎已经退出。
async fn recheck(
    http: &reqwest::Client,
    cfg: &KalshiConfig,
    subs: &[KalshiSub],
    ev_tx: &UnboundedSender<Event>,
) -> bool {
    for s in subs {
        let Some((usable, reason)) = sub_status(http, cfg, s).await else {
            continue;
        };
        let ev = Event::ReferenceStatus {
            market: s.market.clone(),
            source: RefSource::Kalshi,
            usable,
            reason,
        };
        if ev_tx.send(ev).is_err() {
            return false;
        }
    }
    true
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

    #[test]
    fn parses_batch_orderbooks() {
        let v = json!({"orderbooks": [
            {"ticker": "A", "orderbook_fp": {"yes_dollars": [["0.5000", "10.00"]], "no_dollars": []}},
            {"ticker": "NOPE", "orderbook_fp": {"yes_dollars": [], "no_dollars": []}}
        ]});
        let m = parse_orderbooks(&v).unwrap();
        assert_eq!(m.len(), 2);
        assert_eq!(levels(&m["A"], "yes_dollars"), vec![(0.5, 10.0)]);
        assert!(parse_orderbooks(&json!({"error": "x"})).is_err());
        assert_eq!(enc("KX-A B"), "KX-A%20B");
    }
}
