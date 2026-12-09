//! Polymarket 市场频道 WebSocket（只读）+ Gamma 查询。
//!
//! 协议细节取自官方 Rust SDK `polymarket_client_sdk_v2` 0.9.2（github.com/Polymarket/rs-clob-client-v2）源码：
//! - 地址：`wss://ws-subscriptions-clob.polymarket.com/ws/market`
//! - 订阅：`{"type":"market","operation":"subscribe","markets":[],"assets_ids":[...],"initial_dump":true}`
//! - 心跳：每 5 秒发文本 `PING`，服务端回 `PONG`
//! - 消息：单个对象或数组，按 `event_type` 区分：`book`（全量快照）、`price_change`（增量）、
//!   `tick_size_change`、`last_trade_price`、`best_bid_ask` 等；价格/数量为字符串，时间戳为毫秒字符串
//! - Gamma：`GET /markets/slug/{slug}`，`outcomes`、`clobTokenIds` 是 JSON 编码的字符串，`gameStartTime` 是字符串
//!
//! `price_change` 里的 `size` 按“该价位新的总量（0 = 删除）”处理。同一条消息里的所有变动先全部应用，
//! 再用每个 asset 最后一条变动附带的 `best_bid`/`best_ask` 校验本地簿：不一致（包括服务端说某一侧
//! 已空而本地还有档位）说明增量丢失，断开重连拿新快照。

use super::normalize_name;
use crate::config::PolymarketConfig;
use crate::engine::Event;
use crate::pricing::book::{L2Book, RefSource};
use crate::selection::PolyMeta;
use crate::types::{MarketId, QuoteSide};
use anyhow::{Context, Result, anyhow, bail};
use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

fn num(v: &Value) -> Option<f64> {
    match v {
        Value::String(s) => s.parse().ok(),
        Value::Number(n) => n.as_f64(),
        _ => None,
    }
}

fn ts_ms(v: Option<&Value>) -> Option<DateTime<Utc>> {
    let ms = match v? {
        Value::String(s) => s.parse::<i64>().ok()?,
        Value::Number(n) => n.as_i64()?,
        _ => return None,
    };
    DateTime::from_timestamp_millis(ms)
}

/// 消息时间戳最多比本地时间超前这么多（时钟误差）。
const FUTURE_TS_TOLERANCE_SECS: i64 = 60;

/// 同一种提醒隔多久才再打一条（秒）。
const FUTURE_TS_WARN_EVERY_SECS: i64 = 300;

/// 给刷屏的提醒限流：每隔一段时间放行一条，其余的只计数。
///
/// 时间戳的单位真变了的话，每一条 `book` / `price_change` 消息都会触发提醒——一秒几十条，
/// 日志被刷满，看板上的告警数也跟着猛涨，直到程序重启。
struct Throttle {
    /// 上次放行的时间（Unix 秒）；`i64::MIN` = 还没放行过
    last: std::sync::atomic::AtomicI64,
    skipped: std::sync::atomic::AtomicU64,
}

impl Throttle {
    const fn new() -> Self {
        Self {
            last: std::sync::atomic::AtomicI64::new(i64::MIN),
            skipped: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// 现在该不该打这条提醒；该打时返回上次放行以来被省掉的条数。
    fn allow(&self, now: DateTime<Utc>, every_secs: i64) -> Option<u64> {
        use std::sync::atomic::Ordering::Relaxed;
        let (prev, ts) = (self.last.load(Relaxed), now.timestamp());
        let due = prev == i64::MIN || ts.saturating_sub(prev) >= every_secs;
        if due
            && self
                .last
                .compare_exchange(prev, ts, Relaxed, Relaxed)
                .is_ok()
        {
            return Some(self.skipped.swap(0, Relaxed));
        }
        self.skipped.fetch_add(1, Relaxed);
        None
    }
}

static FUTURE_TS_WARN: Throttle = Throttle::new();

/// 消息时间：不晚于本地时间。明显在未来（例如单位变成微秒，会被解析成几万年后）就改用本地时间——
/// 一个未来时间点进了参考序列，之后所有正常数据都会被当成“乱序”丢掉，连重连都恢复不了。
fn msg_time(v: Option<&Value>, now: DateTime<Utc>) -> DateTime<Utc> {
    match ts_ms(v) {
        Some(t) if t > now + chrono::Duration::seconds(FUTURE_TS_TOLERANCE_SECS) => {
            if let Some(skipped) = FUTURE_TS_WARN.allow(now, FUTURE_TS_WARN_EVERY_SECS) {
                warn!(ts = %t, skipped, "Polymarket 消息时间戳在未来（单位变了？），改用本地时间（这类提醒每 5 分钟最多一条，skipped = 期间省掉的条数）");
            }
            now
        }
        Some(t) => t.min(now),
        None => now,
    }
}

fn levels(v: Option<&Value>) -> Vec<(f64, f64)> {
    let Some(Value::Array(items)) = v else {
        return vec![];
    };
    items
        .iter()
        .filter_map(|l| Some((num(l.get("price")?)?, num(l.get("size")?)?)))
        .collect()
}

/// 服务端随增量附带的某一侧最优价。
#[derive(Debug, Clone, Copy, PartialEq)]
enum ServerBest {
    /// 没带这个字段：不校验
    Absent,
    /// 明确说这一侧空了：`null`、空字符串、≤0 或 ≥1
    Empty,
    Price(f64),
}

fn server_best(v: Option<&Value>) -> ServerBest {
    match v {
        None => ServerBest::Absent,
        Some(Value::Null) => ServerBest::Empty,
        Some(Value::String(s)) if s.trim().is_empty() => ServerBest::Empty,
        Some(x) => match num(x) {
            Some(p) if p > 0.0 && p < 1.0 => ServerBest::Price(p),
            Some(_) => ServerBest::Empty,
            None => ServerBest::Absent, // 看不懂的值：不据此重连
        },
    }
}

/// 服务端给的某一侧最优价是否与本地一致。服务端说这一侧空了而本地还有档位 = 不一致
/// （以前 `null` 被当成“没给”，本地残留的幽灵买一永远不会被发现）。
fn side_consistent(server: ServerBest, local: Option<f64>) -> bool {
    match (server, local) {
        (ServerBest::Absent, _) => true,
        (ServerBest::Empty, l) => l.is_none(),
        (ServerBest::Price(s), Some(l)) => (s - l).abs() < 1e-9,
        (ServerBest::Price(_), None) => false,
    }
}

/// 把一条 WS 文本应用到本地订单簿，返回被更新的 asset id。
/// 返回 Err 表示需要重新同步（增量与服务端最优价不一致）。
pub fn apply_message(
    text: &str,
    books: &mut HashMap<String, L2Book>,
    now: DateTime<Utc>,
) -> Result<HashSet<String>> {
    let v: Value =
        serde_json::from_str(text).with_context(|| format!("非 JSON 消息: {text:.80}"))?;
    let msgs: Vec<&Value> = match &v {
        Value::Array(a) => a.iter().collect(),
        other => vec![other],
    };
    let mut touched = HashSet::new();
    for m in msgs {
        match m.get("event_type").and_then(Value::as_str) {
            Some("book") => {
                let Some(asset) = m.get("asset_id").and_then(Value::as_str) else {
                    continue;
                };
                let Some(book) = books.get_mut(asset) else {
                    continue;
                };
                let ts = msg_time(m.get("timestamp"), now);
                book.replace(levels(m.get("bids")), levels(m.get("asks")), ts);
                touched.insert(asset.to_string());
            }
            Some("price_change") => {
                let ts = msg_time(m.get("timestamp"), now);
                let Some(Value::Array(changes)) = m.get("price_changes") else {
                    continue;
                };
                // 每个 asset 最后一条变动附带的服务端最优价
                let mut last_best: HashMap<String, (ServerBest, ServerBest)> = HashMap::new();
                for c in changes {
                    let Some(asset) = c.get("asset_id").and_then(Value::as_str) else {
                        continue;
                    };
                    let Some(book) = books.get_mut(asset) else {
                        continue;
                    };
                    if book.updated_at.is_none() {
                        // 还没收到这个 asset 的全量快照：增量没有基准，忽略（快照马上就到）
                        continue;
                    }
                    let side = match c.get("side").and_then(Value::as_str) {
                        Some("BUY") => QuoteSide::Bid,
                        Some("SELL") => QuoteSide::Ask,
                        _ => continue,
                    };
                    if let (Some(price), Some(size)) =
                        (c.get("price").and_then(num), c.get("size").and_then(num))
                    {
                        book.set(side, price, size);
                        book.updated_at = Some(ts);
                        touched.insert(asset.to_string());
                    }
                    // 每条都覆盖：只有某个 asset 的“最后一条”变动附带的最优价才对应最终状态
                    let sb = server_best(c.get("best_bid"));
                    let sa = server_best(c.get("best_ask"));
                    last_best.insert(asset.to_string(), (sb, sa));
                }
                for (asset, (sb, sa)) in last_best {
                    if sb == ServerBest::Absent && sa == ServerBest::Absent {
                        continue; // 最后一条没带最优价：无法校验最终状态
                    }
                    let Some(book) = books.get(&asset) else {
                        continue;
                    };
                    let lb = book.best_bid().map(|l| l.price);
                    let la = book.best_ask().map(|l| l.price);
                    if !side_consistent(sb, lb) || !side_consistent(sa, la) {
                        bail!(
                            "{asset} 本地簿与服务端最优价不一致（本地 {lb:?}/{la:?}，服务端 {sb:?}/{sa:?}），重新同步"
                        );
                    }
                }
            }
            _ => {}
        }
    }
    for a in &touched {
        if books.get(a).is_some_and(L2Book::is_crossed) {
            bail!("{a} 本地簿交叉，重新同步");
        }
    }
    Ok(touched)
}

pub fn subscribe_message(asset_ids: &[String]) -> String {
    json!({
        "type": "market",
        "operation": "subscribe",
        "markets": [],
        "assets_ids": asset_ids,
        "initial_dump": true,
    })
    .to_string()
}

/// Gamma 市场信息里我们需要的部分。
#[derive(Debug, Clone, PartialEq)]
pub struct GammaMarket {
    pub outcomes: Vec<String>,
    pub token_ids: Vec<String>,
    pub game_start: Option<DateTime<Utc>>,
    pub accepting_orders: Option<bool>,
    pub closed: Option<bool>,
    pub active: Option<bool>,
    /// 比赛等级等信息（所属事件的 `eventMetadata`）。
    pub meta: PolyMeta,
}

fn json_string_list(v: Option<&Value>) -> Vec<String> {
    let to_s = |x: &Value| match x {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    };
    match v {
        Some(Value::String(s)) => serde_json::from_str::<Vec<Value>>(s)
            .unwrap_or_default()
            .iter()
            .filter_map(to_s)
            .collect(),
        Some(Value::Array(a)) => a.iter().filter_map(to_s).collect(),
        _ => vec![],
    }
}

/// gameStartTime 格式不固定：先试 RFC3339，再试 "YYYY-MM-DD HH:MM:SS[+00]"（按 UTC）。
pub fn parse_start_time(s: &str) -> Option<DateTime<Utc>> {
    let s = s.trim();
    if let Ok(t) = DateTime::parse_from_rfc3339(s) {
        return Some(t.with_timezone(&Utc));
    }
    // 带非零短偏移的写法："2026-12-05 12:00:00-05"、"+0530"、"+05:30"
    for fmt in [
        "%Y-%m-%d %H:%M:%S%#z",
        "%Y-%m-%dT%H:%M:%S%#z",
        "%Y-%m-%d %H:%M:%S%.f%#z",
        "%Y-%m-%dT%H:%M:%S%.f%#z",
    ] {
        if let Ok(t) = DateTime::parse_from_str(s, fmt) {
            return Some(t.with_timezone(&Utc));
        }
    }
    let trimmed = s
        .trim()
        .trim_end_matches("+00:00")
        .trim_end_matches("+00")
        .trim_end_matches('Z');
    for fmt in [
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
    ] {
        if let Ok(n) = NaiveDateTime::parse_from_str(trimmed, fmt) {
            return Some(Utc.from_utc_datetime(&n));
        }
    }
    None
}

pub fn parse_gamma_market(v: &Value) -> GammaMarket {
    let mut token_ids = json_string_list(v.get("clobTokenIds"));
    if token_ids.is_empty() {
        token_ids = json_string_list(v.get("positionIds"));
    }
    GammaMarket {
        outcomes: json_string_list(v.get("outcomes")),
        token_ids,
        game_start: v
            .get("gameStartTime")
            .and_then(Value::as_str)
            .and_then(parse_start_time),
        accepting_orders: v.get("acceptingOrders").and_then(Value::as_bool),
        closed: v.get("closed").and_then(Value::as_bool),
        active: v.get("active").and_then(Value::as_bool),
        meta: PolyMeta::from_event_metadata(
            v.get("events")
                .and_then(|e| e.get(0))
                .and_then(|e| e.get("eventMetadata")),
        ),
    }
}

impl GammaMarket {
    /// 按结果名字找 token（名字归一化后比较）。
    pub fn token_for(&self, outcome: &str) -> Option<String> {
        let want = normalize_name(outcome);
        let idx = self
            .outcomes
            .iter()
            .position(|o| normalize_name(o) == want)?;
        self.token_ids.get(idx).cloned()
    }

    /// 能否当参考价用：已关闭、未激活、不再接单的市场价格没有意义。
    pub fn usable(&self) -> Result<(), String> {
        if self.closed.is_none() && self.active.is_none() && self.accepting_orders.is_none() {
            // 一个状态字段都没有：响应格式变了或不完整，不能当作“正常”
            return Err("Gamma 没返回市场状态（closed / active / acceptingOrders）".into());
        }
        if self.closed == Some(true) {
            return Err("Polymarket 市场已关闭（closed）".into());
        }
        if self.active == Some(false) {
            return Err("Polymarket 市场未激活（active = false）".into());
        }
        if self.accepting_orders == Some(false) {
            return Err("Polymarket 市场不再接单（acceptingOrders = false）".into());
        }
        Ok(())
    }
}

pub async fn fetch_gamma_market(cfg: &PolymarketConfig, slug: &str) -> Result<GammaMarket> {
    let url = format!(
        "{}/markets/slug/{}",
        cfg.gamma_url.trim_end_matches('/'),
        slug
    );
    static HTTP: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    let http = match HTTP.get() {
        Some(c) => c,
        None => {
            let c = reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(15))
                .build()?;
            HTTP.get_or_init(|| c)
        }
    };
    let resp = http
        .get(&url)
        .send()
        .await
        .with_context(|| format!("请求 {url}"))?
        .error_for_status()?;
    let body = crate::net::read_limited(resp, crate::net::MAX_BODY)
        .await
        .map_err(|e| anyhow!("读取 Gamma 响应：{e}"))?;
    let v: Value = serde_json::from_slice(&body).context("解析 Gamma 响应")?;
    Ok(parse_gamma_market(&v))
}

/// 一个订阅：A 结果的 token → 市场 id。
#[derive(Debug, Clone, PartialEq)]
pub struct PolySub {
    pub market: MarketId,
    pub token_a: String,
}

/// 补上的订阅加进列表（同一个市场 + token 只算一次）；同时排队的几个一起加，只重连一次。
fn add_subs(subs: &mut Vec<PolySub>, first: PolySub, queue: &mut UnboundedReceiver<PolySub>) {
    let mut add = |s: PolySub| {
        if !subs.contains(&s) {
            subs.push(s);
        }
    };
    add(first);
    while let Ok(s) = queue.try_recv() {
        add(s);
    }
}

/// 一条 WS 消息（和一帧）最大这么多字节：正常的盘口消息远小于此。默认的 64 MiB 意味着一条
/// 异常消息就能让进程占用几十 MB 内存
const WS_MAX_MESSAGE: usize = 4 << 20;

/// WS 订阅任务。`new_subs`：启动时没解析出来、之后补上的订阅（加进来后立刻重连订阅全部）。
pub async fn run(
    cfg: PolymarketConfig,
    mut subs: Vec<PolySub>,
    ev_tx: UnboundedSender<Event>,
    mut new_subs: UnboundedReceiver<PolySub>,
) {
    let mut backoff = std::time::Duration::from_secs(1);
    loop {
        if subs.is_empty() {
            // 还没有可订阅的：等后台解析补上
            match new_subs.recv().await {
                Some(sub) => add_subs(&mut subs, sub, &mut new_subs),
                None => return,
            }
            continue;
        }
        let started = std::time::Instant::now();
        match session(&cfg, &subs, &ev_tx, &mut new_subs).await {
            Ok(Some(sub)) => {
                // 几个后台解析差不多同时完成时稍等一下，一起加上再重连（以前来一个重连一次）
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                let before = subs.len();
                add_subs(&mut subs, sub, &mut new_subs);
                info!(
                    added = subs.len() - before,
                    "补上 Polymarket 订阅，重新连接"
                );
                continue;
            }
            Ok(None) => info!("Polymarket WS 连接关闭，准备重连"),
            Err(e) => warn!("Polymarket WS 异常：{e:#}"),
        }
        for s in &subs {
            if ev_tx
                .send(Event::ReferenceDown {
                    market: s.market.clone(),
                    source: RefSource::Polymarket,
                })
                .is_err()
            {
                return;
            }
        }
        if started.elapsed() > std::time::Duration::from_secs(60) {
            backoff = std::time::Duration::from_secs(1);
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(std::time::Duration::from_secs(60));
    }
}

/// WS 建连、发送的超时。
const WS_IO_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

async fn send_timeout<S>(ws: &mut S, msg: Message) -> Result<()>
where
    S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    tokio::time::timeout(WS_IO_TIMEOUT, ws.send(msg))
        .await
        .map_err(|_| anyhow!("Polymarket WS 发送超时（{} 秒）", WS_IO_TIMEOUT.as_secs()))?
        .context("Polymarket WS 发送失败")
}

/// 一次连接。返回 `Ok(Some(sub))` 表示有新订阅要加入（调用方加上后重连）。
async fn session(
    cfg: &PolymarketConfig,
    subs: &[PolySub],
    ev_tx: &UnboundedSender<Event>,
    new_subs: &mut UnboundedReceiver<PolySub>,
) -> Result<Option<PolySub>> {
    // 建连（含 TLS 握手）和每次发送都限时：卡住的握手 / 发送不能让整个采集任务永远挂住
    let ws_config = tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default()
        .max_message_size(Some(WS_MAX_MESSAGE))
        .max_frame_size(Some(WS_MAX_MESSAGE));
    let (mut ws, _) = tokio::time::timeout(
        WS_IO_TIMEOUT,
        tokio_tungstenite::connect_async_with_config(cfg.ws_url.as_str(), Some(ws_config), false),
    )
    .await
    .map_err(|_| anyhow!("连接 Polymarket WS 超时（{} 秒）", WS_IO_TIMEOUT.as_secs()))?
    .context("连接 Polymarket WS")?;
    let mut market_of: HashMap<String, Vec<MarketId>> = HashMap::new();
    for s in subs {
        market_of
            .entry(s.token_a.clone())
            .or_default()
            .push(s.market.clone());
    }
    let assets: Vec<String> = market_of.keys().cloned().collect();
    send_timeout(&mut ws, Message::Text(subscribe_message(&assets).into())).await?;
    info!(n = assets.len(), "Polymarket WS 已订阅");
    let mut books: HashMap<String, L2Book> =
        assets.iter().map(|a| (a.clone(), L2Book::new())).collect();
    let ping_every = cfg
        .ping_every
        .to_std()
        .unwrap_or(std::time::Duration::from_secs(5));
    let mut ping = tokio::time::interval(ping_every);
    ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_msg = std::time::Instant::now();
    // 看门狗至少容忍两个心跳周期（心跳间隔配得比 15 秒长时，30 秒会误判健康连接）
    let watchdog = (ping_every * 2).max(std::time::Duration::from_secs(30));
    loop {
        tokio::select! {
            Some(sub) = new_subs.recv() => return Ok(Some(sub)),
            _ = ping.tick() => {
                if last_msg.elapsed() > watchdog {
                    bail!("{} 秒没有收到任何消息（含 PONG），重连", watchdog.as_secs());
                }
                send_timeout(&mut ws, Message::Text("PING".into())).await?;
            }
            msg = ws.next() => {
                let Some(msg) = msg else { return Ok(None) };
                match msg? {
                    Message::Text(t) => {
                        last_msg = std::time::Instant::now();
                        let text = t.as_str();
                        if text == "PONG" {
                            // 连接健康：盘口静止不代表数据过期
                            for ms in market_of.values() {
                                for m in ms {
                                    let _ = ev_tx.send(Event::ReferenceAlive { market: m.clone(), source: RefSource::Polymarket });
                                }
                            }
                            continue;
                        }
                        if text.is_empty() {
                            continue;
                        }
                        let touched = apply_message(text, &mut books, Utc::now())?;
                        for asset in touched {
                            let (Some(book), Some(markets)) = (books.get(&asset), market_of.get(&asset)) else { continue };
                            for market in markets {
                                let ev = Event::Reference {
                                    market: market.clone(),
                                    source: RefSource::Polymarket,
                                    signal: book.signal(cfg.depth_band, cfg.impact_notional),
                                    top: book.top(),
                                };
                                if ev_tx.send(ev).is_err() {
                                    return Ok(None);
                                }
                            }
                        }
                    }
                    Message::Ping(p) => send_timeout(&mut ws, Message::Pong(p)).await?,
                    Message::Close(_) => return Ok(None),
                    _ => debug!("忽略非文本 WS 消息"),
                }
            }
        }
    }
}

/// 启动前用 Gamma 补全 token、开赛时间和可用性。
#[derive(Debug, Clone)]
pub struct Resolved {
    pub token: String,
    pub game_start: Option<DateTime<Utc>>,
    pub usable: Result<(), String>,
    pub meta: PolyMeta,
}

pub async fn resolve_token(
    cfg: &PolymarketConfig,
    slug: &str,
    outcome_a: &str,
) -> Result<Resolved> {
    let g = fetch_gamma_market(cfg, slug).await?;
    let token = g.token_for(outcome_a).ok_or_else(|| {
        anyhow!(
            "Gamma 市场 {slug} 的结果 {:?} 里没有 '{outcome_a}'",
            g.outcomes
        )
    })?;
    Ok(Resolved {
        token,
        game_start: g.game_start,
        usable: g.usable(),
        meta: g.meta,
    })
}

/// 启动时解析失败（Gamma 暂时不可用）的市场：后台每隔一段时间重试，成功后补发开赛时间、
/// 可用性、等级，并把订阅交给 WS 任务。以前失败一次就要等人工重启。
pub async fn resolve_later(
    cfg: PolymarketConfig,
    market: MarketId,
    slug: String,
    outcome_a: String,
    ev_tx: UnboundedSender<Event>,
    sub_tx: UnboundedSender<PolySub>,
) {
    let mut wait = std::time::Duration::from_secs(30);
    loop {
        tokio::time::sleep(wait).await;
        match resolve_token(&cfg, &slug, &outcome_a).await {
            Ok(r) => {
                info!(market = %market, token = %r.token, "Polymarket token 解析成功（重试）");
                if let Some(start) = r.game_start {
                    let _ = ev_tx.send(Event::StartTime {
                        market: market.clone(),
                        source: "polymarket".into(),
                        start,
                    });
                }
                let (usable, reason) = match &r.usable {
                    Ok(()) => (true, "Gamma 显示正常".to_string()),
                    Err(e) => (false, e.clone()),
                };
                let _ = ev_tx.send(Event::ReferenceStatus {
                    source: RefSource::Polymarket,
                    market: market.clone(),
                    usable,
                    reason,
                });
                let _ = ev_tx.send(Event::PolyMeta {
                    market: market.clone(),
                    meta: r.meta,
                });
                let _ = sub_tx.send(PolySub {
                    market,
                    token_a: r.token,
                });
                return;
            }
            Err(e) => {
                warn!(market = %market, "Polymarket token 仍解析失败，{} 秒后再试：{e:#}", (wait * 2).min(std::time::Duration::from_secs(600)).as_secs());
                wait = (wait * 2).min(std::time::Duration::from_secs(600));
            }
        }
    }
}

/// 定期复查 Gamma：开赛时间改了、市场关闭/停止接单时通知引擎。
pub async fn gamma_watch(
    cfg: PolymarketConfig,
    slugs: Vec<(MarketId, String)>,
    ev_tx: UnboundedSender<Event>,
) {
    if slugs.is_empty() {
        return;
    }
    let every = cfg
        .gamma_recheck_every
        .to_std()
        .unwrap_or(std::time::Duration::from_secs(600));
    let mut tick = tokio::time::interval(every.max(std::time::Duration::from_secs(10)));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // 第一次立刻查：同时配了 token_a 和 slug 的市场启动时没查过 Gamma，不能等 10 分钟
    loop {
        tick.tick().await;
        for (market, slug) in &slugs {
            match fetch_gamma_market(&cfg, slug).await {
                Ok(g) => {
                    if let Some(start) = g.game_start {
                        let _ = ev_tx.send(Event::StartTime {
                            market: market.clone(),
                            source: "polymarket".into(),
                            start,
                        });
                    }
                    let _ = ev_tx.send(Event::PolyMeta {
                        market: market.clone(),
                        meta: g.meta.clone(),
                    });
                    let (usable, reason) = match g.usable() {
                        Ok(()) => (true, "Gamma 显示正常".to_string()),
                        Err(r) => (false, r),
                    };
                    if ev_tx
                        .send(Event::ReferenceStatus {
                            source: RefSource::Polymarket,
                            market: market.clone(),
                            usable,
                            reason,
                        })
                        .is_err()
                    {
                        return;
                    }
                }
                Err(e) => warn!(market = %market, "复查 Gamma 失败：{e:#}"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ASSET: &str =
        "106585164761922456203746651621390029417453862034640469075081961934906147433548";

    fn books() -> HashMap<String, L2Book> {
        HashMap::from([(ASSET.to_string(), L2Book::new())])
    }

    fn snapshot(b: &mut HashMap<String, L2Book>) {
        let snap = format!(
            r#"{{"event_type":"book","asset_id":"{ASSET}","market":"0x01","timestamp":"1234567890",
               "bids":[{{"price":"0.5","size":"100"}}],"asks":[{{"price":"0.52","size":"50"}}]}}"#
        );
        apply_message(&snap, b, Utc::now()).unwrap();
    }

    #[test]
    fn book_then_price_change() {
        let mut b = books();
        snapshot(&mut b);
        let book = &b[ASSET];
        assert_eq!(book.best_bid().unwrap().price, 0.5);
        assert_eq!(book.updated_at.unwrap().timestamp_millis(), 1_234_567_890);

        let delta = format!(
            r#"[{{"event_type":"price_change","market":"0x01","timestamp":"1234567891",
                "price_changes":[{{"asset_id":"{ASSET}","price":"0.51","size":"10","side":"BUY","best_bid":"0.51","best_ask":"0.52"}},
                                 {{"asset_id":"{ASSET}","price":"0.52","size":"0","side":"SELL"}}]}},
               {{"event_type":"last_trade_price","asset_id":"{ASSET}","market":"0x01","price":"0.6","timestamp":"1234567892"}}]"#
        );
        apply_message(&delta, &mut b, Utc::now()).unwrap();
        let book = &b[ASSET];
        assert_eq!(book.best_bid().unwrap().price, 0.51);
        assert!(book.best_ask().is_none(), "size 0 删除该价位");
    }

    #[test]
    fn batch_validated_after_all_changes() {
        let mut b = books();
        snapshot(&mut b);
        // 同一条消息里同一 asset 两条变动；最后一条附带的是整批之后的最优价
        let delta = format!(
            r#"{{"event_type":"price_change","timestamp":"2","price_changes":[
                {{"asset_id":"{ASSET}","price":"0.505","size":"5","side":"BUY","best_bid":"0.51","best_ask":"0.52"}},
                {{"asset_id":"{ASSET}","price":"0.51","size":"5","side":"BUY","best_bid":"0.51","best_ask":"0.52"}}]}}"#
        );
        assert!(apply_message(&delta, &mut b, Utc::now()).is_ok());
    }

    #[test]
    fn mismatch_and_empty_side_trigger_resync() {
        let mut b = books();
        snapshot(&mut b);
        let bad = format!(
            r#"{{"event_type":"price_change","timestamp":"2","price_changes":[{{"asset_id":"{ASSET}","price":"0.49","size":"5","side":"BUY","best_bid":"0.51","best_ask":"0.52"}}]}}"#
        );
        assert!(apply_message(&bad, &mut b, Utc::now()).is_err());
        // 服务端说买盘已空（0），本地还有 0.5 → 不一致
        let mut b = books();
        snapshot(&mut b);
        let empty = format!(
            r#"{{"event_type":"price_change","timestamp":"2","price_changes":[{{"asset_id":"{ASSET}","price":"0.53","size":"5","side":"SELL","best_bid":"0","best_ask":"0.52"}}]}}"#
        );
        assert!(apply_message(&empty, &mut b, Utc::now()).is_err());
        // 不认识的 asset 忽略
        let other = r#"{"event_type":"book","asset_id":"999","timestamp":"1","bids":[],"asks":[]}"#;
        assert!(apply_message(other, &mut b, Utc::now()).unwrap().is_empty());
        // 审计 P1-17：best_bid 明确为 null / ""，本地还残留买一 → 幽灵档位，要重连
        for null_bid in ["null", "\"\""] {
            let mut b = books();
            snapshot(&mut b);
            let msg = format!(
                r#"{{"event_type":"price_change","timestamp":"2","price_changes":[{{"asset_id":"{ASSET}","price":"0.53","size":"5","side":"SELL","best_bid":{null_bid},"best_ask":"0.52"}}]}}"#
            );
            assert!(
                apply_message(&msg, &mut b, Utc::now()).is_err(),
                "{null_bid}"
            );
        }
        // 字段根本没给：不校验
        let mut b = books();
        snapshot(&mut b);
        let msg = format!(
            r#"{{"event_type":"price_change","timestamp":"2","price_changes":[{{"asset_id":"{ASSET}","price":"0.53","size":"5","side":"SELL","best_ask":"0.52"}}]}}"#
        );
        assert!(apply_message(&msg, &mut b, Utc::now()).is_ok());
    }

    #[test]
    fn future_timestamps_are_clamped_to_now() {
        // 微秒时间戳会被当成毫秒解析成几万年后：不能进入盘口时间
        let now = Utc::now();
        let mut b = books();
        let snap = format!(
            r#"{{"event_type":"book","asset_id":"{ASSET}","timestamp":"1765000000000000",
               "bids":[{{"price":"0.5","size":"100"}}],"asks":[{{"price":"0.52","size":"50"}}]}}"#
        );
        apply_message(&snap, &mut b, now).unwrap();
        assert_eq!(b[ASSET].updated_at, Some(now));
        // 稍微超前（时钟误差内）：截到现在
        let soon = (now + chrono::Duration::seconds(5)).timestamp_millis();
        let delta = format!(
            r#"{{"event_type":"price_change","timestamp":"{soon}","price_changes":[{{"asset_id":"{ASSET}","price":"0.51","size":"10","side":"BUY","best_bid":"0.51","best_ask":"0.52"}}]}}"#
        );
        apply_message(&delta, &mut b, now).unwrap();
        assert!(b[ASSET].updated_at.unwrap() <= now);
    }

    #[test]
    fn repeated_warnings_are_throttled() {
        // 时间戳单位变了的话每条消息都会触发提醒：5 分钟里只打一条，其余的计数
        let t = Throttle::new();
        let t0: DateTime<Utc> = "2026-12-08T12:00:00Z".parse().unwrap();
        let at = |secs: i64| t0 + chrono::Duration::seconds(secs);
        assert_eq!(t.allow(at(0), 300), Some(0), "第一条照常打");
        for i in 1..=1000 {
            assert_eq!(t.allow(at(i % 300), 300), None, "5 分钟内不再打");
        }
        assert_eq!(
            t.allow(at(300), 300),
            Some(1000),
            "到点再打一条，带上省掉了多少"
        );
        assert_eq!(t.allow(at(301), 300), None);
        assert_eq!(t.allow(at(600), 300), Some(1));
        // 本地时钟往回拨了也不会出错（只是继续等）
        assert_eq!(t.allow(at(-50), 300), None);
    }

    #[test]
    fn subscribe_format() {
        let s: Value = serde_json::from_str(&subscribe_message(&[ASSET.into()])).unwrap();
        assert_eq!(s["type"], "market");
        assert_eq!(s["assets_ids"][0], ASSET);
        assert_eq!(s["initial_dump"], true);
    }

    #[test]
    fn gamma_market_carries_league_tier() {
        // 和实际 GET /markets/slug/{slug} 返回的结构一致（截取）
        let v = json!({
            "question": "Rocket League: Wolves Esports vs Pioneers (BO5) - RLCS Club Championship Kick-Off Playoffs",
            "outcomes": "[\"Wolves Esports\", \"Pioneers\"]",
            "clobTokenIds": "[\"111\", \"222\"]",
            "sportsMarketType": "moneyline",
            "gameStartTime": "2026-12-09 15:00:00+00",
            "events": [{
                "slug": "rl-wes-kcp1-2026-12-09",
                "eventMetadata": {"league": "RLCS Club Championship", "leagueTier": "1",
                                  "originalStart": "2026-12-09T15:00:00.000Z",
                                  "pandascoreMatchId": 1855693, "serie": "Kick-Off", "tournament": "Playoffs"}
            }]
        });
        let g = parse_gamma_market(&v);
        assert_eq!(g.meta.tier, Some(1));
        assert_eq!(g.meta.league.as_deref(), Some("RLCS Club Championship"));
        assert_eq!(g.meta.tournament.as_deref(), Some("Playoffs"));
        assert_eq!(g.token_ids, vec!["111", "222"]);
        // 没有 events / eventMetadata：等级未知
        let g = parse_gamma_market(&json!({"outcomes": "[\"A\",\"B\"]"}));
        assert_eq!(g.meta, PolyMeta::default());
    }

    #[test]
    fn gamma_parsing_and_usability() {
        let v: Value = serde_json::from_str(
            r#"{"outcomes":"[\"MOUZ\", \"THE ONE\"]","clobTokenIds":"[\"111\", \"222\"]",
                "gameStartTime":"2026-12-05 17:00:00+00","acceptingOrders":true,"closed":false,"active":true}"#,
        )
        .unwrap();
        let g = parse_gamma_market(&v);
        assert_eq!(g.token_for("mouz"), Some("111".into()));
        assert_eq!(g.token_for("The One"), Some("222".into()));
        assert_eq!(g.token_for("NAVI"), None);
        assert_eq!(g.game_start, Some("2026-12-05T17:00:00Z".parse().unwrap()));
        assert!(g.usable().is_ok());
        let closed: Value = serde_json::from_str(
            r#"{"outcomes":"[\"A\",\"B\"]","positionIds":"[\"1\",\"2\"]","acceptingOrders":false}"#,
        )
        .unwrap();
        let g = parse_gamma_market(&closed);
        assert_eq!(
            g.token_for("B"),
            Some("2".into()),
            "没有 clobTokenIds 时用 positionIds"
        );
        assert!(g.usable().is_err());
        assert_eq!(
            parse_start_time("2026-12-05T17:00:00Z"),
            Some("2026-12-05T17:00:00Z".parse().unwrap())
        );
        assert_eq!(parse_start_time("garbage"), None);
        // 审计 P2-7：非零短偏移
        let want: DateTime<Utc> = "2026-12-05T17:00:00Z".parse().unwrap();
        assert_eq!(parse_start_time("2026-12-05 12:00:00-05"), Some(want));
        assert_eq!(parse_start_time("2026-12-05 22:30:00+0530"), Some(want));
        assert_eq!(parse_start_time("2026-12-05T22:30:00+05:30"), Some(want));
        assert_eq!(parse_start_time("2026-12-05 17:00:00+0000"), Some(want));
        assert_eq!(parse_start_time("2026-12-05 17:00:00"), Some(want));
        // 一个状态字段都没有：不能当作可用
        let bare: Value =
            serde_json::from_str(r#"{"outcomes":"[\"A\",\"B\"]","clobTokenIds":"[\"1\",\"2\"]"}"#)
                .unwrap();
        assert!(parse_gamma_market(&bare).usable().is_err());
    }

    #[test]
    fn trade_prints_never_touch_the_book() {
        // 成交价一笔小单就能打出来：只用盘口，last_trade_price 消息必须被完全忽略
        let mut b = books();
        snapshot(&mut b);
        let before = b[ASSET].signal(0.03, 50.0);
        let trade = format!(
            r#"{{"event_type":"last_trade_price","asset_id":"{ASSET}","market":"0x01","price":"0.99","size":"1","side":"BUY","timestamp":"2"}}"#
        );
        let touched = apply_message(&trade, &mut b, Utc::now()).unwrap();
        assert!(touched.is_empty(), "成交消息不更新任何盘口");
        assert_eq!(b[ASSET].signal(0.03, 50.0), before);
    }

    #[test]
    fn price_change_before_snapshot_is_ignored() {
        // 增量先于全量快照到达：没有基准，忽略，不重连也不发出残缺盘口
        let mut b = books();
        let delta = format!(
            r#"{{"event_type":"price_change","timestamp":"2","price_changes":[{{"asset_id":"{ASSET}","price":"0.51","size":"10","side":"BUY","best_bid":"0.51","best_ask":"0.52"}}]}}"#
        );
        let touched = apply_message(&delta, &mut b, Utc::now()).unwrap();
        assert!(touched.is_empty());
        assert!(b[ASSET].best_bid().is_none());
        snapshot(&mut b);
        assert_eq!(b[ASSET].best_bid().unwrap().price, 0.5);
    }

    /// 本地假 Polymarket WS：数连接次数；`big` 时连上后先发一条 5 MiB 的盘口消息。
    async fn mock_ws(conns: &'static std::sync::atomic::AtomicU32, big: bool) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    return;
                };
                conns.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                tokio::spawn(async move {
                    let Ok(mut ws) = tokio_tungstenite::accept_async(sock).await else {
                        return;
                    };
                    if big {
                        let level = r#"{"price":"0.5","size":"10"},"#;
                        let bids = level.repeat((5 << 20) / level.len());
                        let msg = format!(
                            r#"{{"event_type":"book","asset_id":"{ASSET}","bids":[{}],"asks":[]}}"#,
                            bids.trim_end_matches(',')
                        );
                        let _ = ws.send(Message::Text(msg.into())).await;
                    }
                    while let Some(Ok(_)) = ws.next().await {}
                });
            }
        });
        format!("ws://{addr}")
    }

    fn sub(market: &str) -> PolySub {
        PolySub {
            market: market.into(),
            token_a: format!("t-{market}"),
        }
    }

    /// 几个订阅差不多同时补上：一起加、只重连一次（以前来一个断开重连一次）；重复的不加
    #[tokio::test]
    async fn subscriptions_added_together_reconnect_once() {
        static CONNS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let cfg = PolymarketConfig {
            ws_url: mock_ws(&CONNS, false).await,
            ..PolymarketConfig::default()
        };
        let (ev_tx, _ev_rx) = tokio::sync::mpsc::unbounded_channel();
        let (sub_tx, sub_rx) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(run(cfg, vec![sub("m0")], ev_tx, sub_rx));
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        for m in ["m1", "m2", "m3", "m1"] {
            sub_tx.send(sub(m)).unwrap();
        }
        tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
        task.abort();
        assert_eq!(CONNS.load(std::sync::atomic::Ordering::SeqCst), 2);
        let mut subs = vec![sub("m0")];
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        tx.send(sub("m0")).unwrap();
        tx.send(sub("m1")).unwrap();
        add_subs(&mut subs, sub("m1"), &mut rx);
        assert_eq!(subs, vec![sub("m0"), sub("m1")]);
    }

    /// 超大的消息（5 MiB）不收：断开重连，不会把它整个读进内存再解析
    #[tokio::test]
    async fn an_oversized_message_drops_the_connection() {
        static CONNS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let cfg = PolymarketConfig {
            ws_url: mock_ws(&CONNS, true).await,
            ..PolymarketConfig::default()
        };
        let (ev_tx, mut ev_rx) = tokio::sync::mpsc::unbounded_channel();
        let (_sub_tx, sub_rx) = tokio::sync::mpsc::unbounded_channel();
        let s = PolySub {
            market: "m".into(),
            token_a: ASSET.into(),
        };
        let task = tokio::spawn(run(cfg, vec![s], ev_tx, sub_rx));
        let mut got_book = false;
        let mut got_down = false;
        let end = tokio::time::Instant::now() + std::time::Duration::from_millis(2000);
        while let Ok(Some(ev)) = tokio::time::timeout_at(end, ev_rx.recv()).await {
            match ev {
                Event::Reference { .. } => got_book = true,
                Event::ReferenceDown { .. } => got_down = true,
                _ => {}
            }
        }
        task.abort();
        assert!(!got_book, "5 MiB 的消息被收下了");
        assert!(got_down);
    }
}
