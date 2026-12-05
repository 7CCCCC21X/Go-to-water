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
//! `price_change` 里的 `size` 按“该价位新的总量（0 = 删除）”处理；若带了 `best_bid`/`best_ask`
//! 且与本地簿不一致，说明增量丢失，断开重连拿新快照。

use super::normalize_name;
use crate::config::PolymarketConfig;
use crate::engine::Event;
use crate::pricing::book::L2Book;
use crate::types::{MarketId, QuoteSide};
use anyhow::{Context, Result, anyhow, bail};
use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use tokio::sync::mpsc::UnboundedSender;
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

fn levels(v: Option<&Value>) -> Vec<(f64, f64)> {
    let Some(Value::Array(items)) = v else {
        return vec![];
    };
    items
        .iter()
        .filter_map(|l| Some((num(l.get("price")?)?, num(l.get("size")?)?)))
        .collect()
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
                let ts = ts_ms(m.get("timestamp")).unwrap_or(now);
                book.replace(levels(m.get("bids")), levels(m.get("asks")), ts);
                touched.insert(asset.to_string());
            }
            Some("price_change") => {
                let ts = ts_ms(m.get("timestamp")).unwrap_or(now);
                let Some(Value::Array(changes)) = m.get("price_changes") else {
                    continue;
                };
                for c in changes {
                    let Some(asset) = c.get("asset_id").and_then(Value::as_str) else {
                        continue;
                    };
                    let Some(book) = books.get_mut(asset) else {
                        continue;
                    };
                    let side = match c.get("side").and_then(Value::as_str) {
                        Some("BUY") => QuoteSide::Bid,
                        Some("SELL") => QuoteSide::Ask,
                        _ => continue,
                    };
                    let (Some(price), Some(size)) =
                        (c.get("price").and_then(num), c.get("size").and_then(num))
                    else {
                        continue;
                    };
                    book.set(side, price, size);
                    book.updated_at = Some(ts);
                    // 校验：服务端附带的最优价应与本地簿一致（只在两边都有有效价格时比较，
                    // 服务端用什么值表示“空”未核对，避免误判导致反复重连）
                    let check = |server: Option<f64>, local: Option<f64>| match (server, local) {
                        (Some(s), Some(l)) if s > 0.0 && s < 1.0 => (s - l).abs() < 1e-9,
                        _ => true,
                    };
                    let sb = c.get("best_bid").and_then(num);
                    let sa = c.get("best_ask").and_then(num);
                    let lb = book.best_bid().map(|l| l.price);
                    let la = book.best_ask().map(|l| l.price);
                    if !check(sb, lb) || !check(sa, la) {
                        bail!(
                            "{asset} 本地簿与服务端最优价不一致（本地 {lb:?}/{la:?}，服务端 {sb:?}/{sa:?}），重新同步"
                        );
                    }
                    touched.insert(asset.to_string());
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
}

fn json_string_list(v: Option<&Value>) -> Vec<String> {
    match v {
        Some(Value::String(s)) => serde_json::from_str::<Vec<Value>>(s)
            .unwrap_or_default()
            .iter()
            .filter_map(|x| match x {
                Value::String(s) => Some(s.clone()),
                Value::Number(n) => Some(n.to_string()),
                _ => None,
            })
            .collect(),
        Some(Value::Array(a)) => a
            .iter()
            .filter_map(|x| x.as_str().map(String::from))
            .collect(),
        _ => vec![],
    }
}

/// gameStartTime 格式不固定：先试 RFC3339，再试 "YYYY-MM-DD HH:MM:SS[+00]"（按 UTC）。
pub fn parse_start_time(s: &str) -> Option<DateTime<Utc>> {
    if let Ok(t) = DateTime::parse_from_rfc3339(s) {
        return Some(t.with_timezone(&Utc));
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
    GammaMarket {
        outcomes: json_string_list(v.get("outcomes")),
        token_ids: json_string_list(v.get("clobTokenIds")),
        game_start: v
            .get("gameStartTime")
            .and_then(Value::as_str)
            .and_then(parse_start_time),
        accepting_orders: v.get("acceptingOrders").and_then(Value::as_bool),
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
}

pub async fn fetch_gamma_market(cfg: &PolymarketConfig, slug: &str) -> Result<GammaMarket> {
    let url = format!(
        "{}/markets/slug/{}",
        cfg.gamma_url.trim_end_matches('/'),
        slug
    );
    let v: Value = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(15))
        .build()?
        .get(&url)
        .send()
        .await
        .with_context(|| format!("请求 {url}"))?
        .error_for_status()?
        .json()
        .await?;
    Ok(parse_gamma_market(&v))
}

/// 一个订阅：A 结果的 token → 市场 id。
#[derive(Debug, Clone)]
pub struct PolySub {
    pub market: MarketId,
    pub token_a: String,
}

pub async fn run(cfg: PolymarketConfig, subs: Vec<PolySub>, ev_tx: UnboundedSender<Event>) {
    if subs.is_empty() {
        return;
    }
    let mut backoff = std::time::Duration::from_secs(1);
    loop {
        let started = std::time::Instant::now();
        match session(&cfg, &subs, &ev_tx).await {
            Ok(()) => info!("Polymarket WS 连接关闭，准备重连"),
            Err(e) => warn!("Polymarket WS 异常：{e:#}"),
        }
        for s in &subs {
            if ev_tx
                .send(Event::ReferenceDown {
                    market: s.market.clone(),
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

async fn session(
    cfg: &PolymarketConfig,
    subs: &[PolySub],
    ev_tx: &UnboundedSender<Event>,
) -> Result<()> {
    let (mut ws, _) = tokio_tungstenite::connect_async(cfg.ws_url.as_str())
        .await
        .context("连接 Polymarket WS")?;
    let assets: Vec<String> = subs.iter().map(|s| s.token_a.clone()).collect();
    ws.send(Message::Text(subscribe_message(&assets).into()))
        .await?;
    info!(n = assets.len(), "Polymarket WS 已订阅");
    let market_of: HashMap<String, MarketId> = subs
        .iter()
        .map(|s| (s.token_a.clone(), s.market.clone()))
        .collect();
    let mut books: HashMap<String, L2Book> =
        assets.iter().map(|a| (a.clone(), L2Book::new())).collect();
    let mut ping = tokio::time::interval(
        cfg.ping_every
            .to_std()
            .unwrap_or(std::time::Duration::from_secs(5)),
    );
    let mut last_msg = std::time::Instant::now();
    loop {
        tokio::select! {
            _ = ping.tick() => {
                if last_msg.elapsed() > std::time::Duration::from_secs(30) {
                    bail!("30 秒没有收到任何消息（含 PONG），重连");
                }
                ws.send(Message::Text("PING".into())).await?;
            }
            msg = ws.next() => {
                let Some(msg) = msg else { return Ok(()) };
                match msg? {
                    Message::Text(t) => {
                        last_msg = std::time::Instant::now();
                        let text = t.as_str();
                        if text == "PONG" || text.is_empty() {
                            continue;
                        }
                        let touched = apply_message(text, &mut books, Utc::now())?;
                        for asset in touched {
                            let (Some(book), Some(market)) = (books.get(&asset), market_of.get(&asset)) else { continue };
                            let ev = Event::Reference {
                                market: market.clone(),
                                signal: book.signal(cfg.depth_band),
                                top: book.top(),
                            };
                            if ev_tx.send(ev).is_err() {
                                return Ok(());
                            }
                        }
                    }
                    Message::Ping(p) => ws.send(Message::Pong(p)).await?,
                    Message::Close(_) => return Ok(()),
                    _ => debug!("忽略非文本 WS 消息"),
                }
            }
        }
    }
}

/// 启动前用 Gamma 补全 token 和开赛时间。
pub async fn resolve_token(
    cfg: &PolymarketConfig,
    slug: &str,
    outcome_a: &str,
) -> Result<(String, Option<DateTime<Utc>>)> {
    let g = fetch_gamma_market(cfg, slug).await?;
    let token = g.token_for(outcome_a).ok_or_else(|| {
        anyhow!(
            "Gamma 市场 {slug} 的结果 {:?} 里没有 '{outcome_a}'",
            g.outcomes
        )
    })?;
    if g.accepting_orders == Some(false) {
        warn!(
            slug,
            "Polymarket 该市场当前不接受订单（acceptingOrders=false）"
        );
    }
    Ok((token, g.game_start))
}

#[cfg(test)]
mod tests {
    use super::*;

    const ASSET: &str =
        "106585164761922456203746651621390029417453862034640469075081961934906147433548";

    fn books() -> HashMap<String, L2Book> {
        HashMap::from([(ASSET.to_string(), L2Book::new())])
    }

    #[test]
    fn book_then_price_change() {
        let mut b = books();
        let now = Utc::now();
        // 与官方 SDK 测试用例同格式
        let snap = format!(
            r#"{{"event_type":"book","asset_id":"{ASSET}","market":"0x01","timestamp":"1234567890",
               "bids":[{{"price":"0.5","size":"100"}}],"asks":[{{"price":"0.52","size":"50"}}]}}"#
        );
        let t = apply_message(&snap, &mut b, now).unwrap();
        assert!(t.contains(ASSET));
        let book = &b[ASSET];
        assert_eq!(book.best_bid().unwrap().price, 0.5);
        assert_eq!(book.updated_at.unwrap().timestamp_millis(), 1_234_567_890);

        let delta = format!(
            r#"[{{"event_type":"price_change","market":"0x01","timestamp":"1234567891",
                "price_changes":[{{"asset_id":"{ASSET}","price":"0.51","size":"10","side":"BUY","best_bid":"0.51","best_ask":"0.52"}},
                                 {{"asset_id":"{ASSET}","price":"0.52","size":"0","side":"SELL"}}]}},
               {{"event_type":"last_trade_price","asset_id":"{ASSET}","market":"0x01","price":"0.6","timestamp":"1234567892"}}]"#
        );
        apply_message(&delta, &mut b, now).unwrap();
        let book = &b[ASSET];
        assert_eq!(book.best_bid().unwrap().price, 0.51);
        assert!(book.best_ask().is_none(), "size 0 删除该价位");
    }

    #[test]
    fn mismatch_triggers_resync() {
        let mut b = books();
        let now = Utc::now();
        let snap = format!(
            r#"{{"event_type":"book","asset_id":"{ASSET}","timestamp":"1","bids":[{{"price":"0.5","size":"100"}}],"asks":[{{"price":"0.52","size":"50"}}]}}"#
        );
        apply_message(&snap, &mut b, now).unwrap();
        let bad = format!(
            r#"{{"event_type":"price_change","timestamp":"2","price_changes":[{{"asset_id":"{ASSET}","price":"0.49","size":"5","side":"BUY","best_bid":"0.51","best_ask":"0.52"}}]}}"#
        );
        assert!(apply_message(&bad, &mut b, now).is_err());
        // 不认识的 asset 忽略
        let other = r#"{"event_type":"book","asset_id":"999","timestamp":"1","bids":[],"asks":[]}"#;
        assert!(apply_message(other, &mut b, now).unwrap().is_empty());
    }

    #[test]
    fn subscribe_format() {
        let s: Value = serde_json::from_str(&subscribe_message(&[ASSET.into()])).unwrap();
        assert_eq!(s["type"], "market");
        assert_eq!(s["assets_ids"][0], ASSET);
        assert_eq!(s["initial_dump"], true);
    }

    #[test]
    fn gamma_parsing() {
        let v: Value = serde_json::from_str(
            r#"{"outcomes":"[\"MOUZ\", \"THE ONE\"]","clobTokenIds":"[\"111\", \"222\"]",
                "gameStartTime":"2026-12-05 17:00:00+00","acceptingOrders":true}"#,
        )
        .unwrap();
        let g = parse_gamma_market(&v);
        assert_eq!(g.token_for("mouz"), Some("111".into()));
        assert_eq!(g.token_for("The One"), Some("222".into()));
        assert_eq!(g.token_for("NAVI"), None);
        assert_eq!(g.game_start, Some("2026-12-05T17:00:00Z".parse().unwrap()));
        assert_eq!(
            parse_start_time("2026-12-05T17:00:00Z"),
            Some("2026-12-05T17:00:00Z".parse().unwrap())
        );
        assert_eq!(parse_start_time("garbage"), None);
    }
}
