//! `prematch-mm discover`：列出 Polymarket 上即将开始的电竞比赛（带比赛等级），并能生成配置段。
//!
//! 数据来自 Gamma `GET /events?tag_id=64`（64 = Esports 标签），每页 100 条、gzip 压缩
//! （Gamma 规定 limit > 50 的事件列表只返回压缩数据）。每场比赛取 `sportsMarketType = "moneyline"`
//! 的那个市场（整场胜负；同一事件里还有单图胜负、总局数等市场）。

use crate::selection::PolyMeta;
use anyhow::{Context, Result, bail};
use chrono::{DateTime, Duration, Utc};
use serde_json::Value;

/// Gamma 的电竞标签 id（`GET /sports` 里所有电竞项目都带这个标签）。
pub const ESPORTS_TAG_ID: u32 = 64;
const PAGE: usize = 100;
const MAX_PAGES: usize = 30;

#[derive(Debug, Clone, PartialEq)]
pub struct Candidate {
    pub start: DateTime<Utc>,
    /// cs2 / dota2 / lol / val / rl …
    pub game: String,
    pub meta: PolyMeta,
    pub title: String,
    /// 整场胜负市场的 slug（填进配置的 `[markets.polymarket] slug`）
    pub slug: String,
    pub outcome_a: String,
    pub outcome_b: String,
    /// BO 几（从标题里的 "(BO3)" 读）
    pub best_of: Option<u8>,
    pub liquidity: Option<f64>,
}

#[derive(Debug, Clone)]
pub struct Filter {
    /// 只要这些游戏（小写；空 = 全部）
    pub games: Vec<String>,
    pub max_tier: u8,
    pub include_unknown: bool,
    pub within: Duration,
    pub min_liquidity: f64,
}

fn num(v: Option<&Value>) -> Option<f64> {
    match v? {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

fn time(v: Option<&Value>) -> Option<DateTime<Utc>> {
    let s = v?.as_str()?.trim();
    DateTime::parse_from_rfc3339(s)
        .map(|t| t.with_timezone(&Utc))
        .ok()
        .or_else(|| crate::feeds::polymarket::parse_start_time(s))
}

fn string_list(v: Option<&Value>) -> Vec<String> {
    match v {
        Some(Value::String(s)) => serde_json::from_str::<Vec<String>>(s).unwrap_or_default(),
        Some(Value::Array(a)) => a
            .iter()
            .filter_map(|x| x.as_str().map(String::from))
            .collect(),
        _ => vec![],
    }
}

fn best_of(title: &str) -> Option<u8> {
    let up = title.to_ascii_uppercase();
    let i = up.find("(BO")?;
    up[i + 3..]
        .chars()
        .take_while(char::is_ascii_digit)
        .collect::<String>()
        .parse()
        .ok()
}

/// 一个 Gamma 事件 → 候选比赛（没有整场胜负市场、已关闭、结果不是两个的跳过）。
pub fn candidate(event: &Value) -> Option<Candidate> {
    let markets = event.get("markets")?.as_array()?;
    let event_slug = event.get("slug").and_then(Value::as_str).unwrap_or("");
    let ml = markets
        .iter()
        .find(|m| m.get("sportsMarketType").and_then(Value::as_str) == Some("moneyline"))
        .or_else(|| {
            markets
                .iter()
                .find(|m| m.get("slug").and_then(Value::as_str) == Some(event_slug))
        })?;
    // 已关闭、未激活、不再接单的市场没法当参考（引擎启动时也会判它不可用），不列出来
    if ml.get("closed").and_then(Value::as_bool) == Some(true)
        || ml.get("active").and_then(Value::as_bool) == Some(false)
        || ml.get("acceptingOrders").and_then(Value::as_bool) == Some(false)
    {
        return None;
    }
    let outcomes = string_list(ml.get("outcomes"));
    let [a, b] = outcomes.as_slice() else {
        return None;
    };
    let start = time(event.get("startTime")).or_else(|| time(ml.get("gameStartTime")))?;
    let title = event
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    Some(Candidate {
        start,
        game: event
            .get("sport")
            .and_then(|s| s.get("sport"))
            .and_then(Value::as_str)
            .or_else(|| event.get("seriesSlug").and_then(Value::as_str))
            .unwrap_or("?")
            .to_string(),
        meta: PolyMeta::from_event_metadata(event.get("eventMetadata")),
        best_of: best_of(&title),
        title,
        slug: ml.get("slug").and_then(Value::as_str)?.to_string(),
        outcome_a: a.clone(),
        outcome_b: b.clone(),
        liquidity: num(event.get("liquidity")),
    })
}

/// 筛选并按开赛时间排序。
pub fn select(events: &[Value], now: DateTime<Utc>, f: &Filter) -> Vec<Candidate> {
    let mut out: Vec<Candidate> = events
        .iter()
        .filter_map(candidate)
        .filter(|c| c.start > now && c.start <= now + f.within)
        .filter(|c| f.games.is_empty() || f.games.iter().any(|g| g.eq_ignore_ascii_case(&c.game)))
        .filter(|c| match c.meta.tier {
            Some(t) => t <= f.max_tier,
            None => f.include_unknown,
        })
        .filter(|c| c.liquidity.unwrap_or(0.0) >= f.min_liquidity)
        .collect();
    out.sort_by(|x, y| x.start.cmp(&y.start).then_with(|| x.slug.cmp(&y.slug)));
    out.dedup_by(|x, y| x.slug == y.slug);
    out
}

/// 翻页拉取所有未关闭、还没结束的电竞事件。
pub async fn fetch_esports_events(gamma_url: &str, now: DateTime<Utc>) -> Result<Vec<Value>> {
    let http = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .gzip(true)
        .build()?;
    let base = gamma_url.trim_end_matches('/');
    let mut all = Vec::new();
    for page in 0..MAX_PAGES {
        let url = format!(
            "{base}/events?tag_id={ESPORTS_TAG_ID}&closed=false&end_date_min={}&limit={PAGE}&offset={}",
            now.format("%Y-%m-%dT%H:%M:%SZ"),
            page * PAGE
        );
        let resp = http
            .get(&url)
            .send()
            .await
            .context("请求 Polymarket Gamma")?;
        let status = resp.status();
        let body = crate::net::read_text_limited(resp, crate::net::MAX_BODY)
            .await
            .map_err(|e| anyhow::anyhow!("读取 Gamma 响应：{e}"))?;
        if !status.is_success() {
            bail!(
                "Gamma 返回 HTTP {status}：{}",
                body.chars().take(200).collect::<String>()
            );
        }
        let items: Vec<Value> = serde_json::from_str(&body).context("解析 Gamma 事件列表")?;
        let n = items.len();
        all.extend(items);
        if n < PAGE {
            break;
        }
    }
    Ok(all)
}

/// 只占一行的显示文字：换行、回车等控制字符换成空格。
///
/// 标题和联赛名来自 Polymarket，会原样写进生成的配置的 `#` 注释里：带换行的话，后半截就成了
/// 配置里的一行正文——粘贴后解析失败，或者（长得像 `key = value` 时）变成一个设置项。
pub fn one_line(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_control() || matches!(c, '\u{2028}' | '\u{2029}') {
                ' '
            } else {
                c
            }
        })
        .collect::<String>()
        .trim()
        .to_string()
}

/// 配置段（`[[markets]]`），结算规则一律标成未核对，Predict 部分留占位符。
pub fn toml_block(c: &Candidate) -> String {
    let q = |s: &str| toml::Value::String(s.to_string()).to_string();
    let tier = c.meta.tier.map_or("未知".into(), |t| t.to_string());
    format!(
        "# {title}\n# 等级 {tier} · {league} · Poly 流动性 {liq}\n[[markets]]\nid = {id}\nsport = {sport}\nschedule = \"esports\"\nstart_time = \"{start}\"\noutcome_a = {a}\noutcome_b = {b}\nsettlement_verified = false   # 核对 Predict / Polymarket / 赔率来源三边结算规则一致后改 true\n[markets.polymarket]\nslug = {slug}\n[markets.predict]\nmarket_id = \"填写\"\ntoken_a = \"填写\"\ntoken_b = \"填写\"\n",
        title = one_line(&c.title),
        league = one_line(&c.meta.label().unwrap_or_else(|| "-".into())),
        liq = c.liquidity.map_or("-".into(), |l| format!("${l:.0}")),
        id = q(&c.slug),
        sport = q(&c.game),
        start = c.start.format("%Y-%m-%dT%H:%M:%SZ"),
        a = q(&c.outcome_a),
        b = q(&c.outcome_b),
        slug = q(&c.slug),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn event(slug: &str, start: &str, game: &str, tier: Option<&str>, liq: f64) -> Value {
        let mut md = json!({"league": "CCT Europe", "tournament": "Group Stage"});
        if let Some(t) = tier {
            md["leagueTier"] = json!(t);
        }
        json!({
            "slug": slug,
            "title": format!("Counter-Strike: Alpha vs Beta (BO3) - CCT Europe Group Stage ({slug})"),
            "startTime": start,
            "liquidity": liq,
            "sport": {"sport": game},
            "eventMetadata": md,
            "markets": [
                {"slug": format!("{slug}-game1"), "sportsMarketType": "child_moneyline",
                 "outcomes": "[\"Alpha\", \"Beta\"]"},
                {"slug": slug, "sportsMarketType": "moneyline", "closed": false,
                 "outcomes": "[\"Alpha\", \"Beta\"]", "gameStartTime": "2026-12-08 12:00:00+00"},
                {"slug": format!("{slug}-total-games-2pt5"), "sportsMarketType": "totals",
                 "outcomes": "[\"Over\", \"Under\"]"}
            ]
        })
    }

    fn filter() -> Filter {
        Filter {
            games: vec![],
            max_tier: 5,
            include_unknown: false,
            within: Duration::hours(48),
            min_liquidity: 0.0,
        }
    }

    #[test]
    fn picks_the_match_winner_market() {
        let c = candidate(&event(
            "cs2-a-b",
            "2026-12-08T12:00:00Z",
            "cs2",
            Some("4"),
            4521.0,
        ))
        .unwrap();
        assert_eq!(c.slug, "cs2-a-b", "取整场胜负，不取单图 / 总局数");
        assert_eq!(
            (c.outcome_a.as_str(), c.outcome_b.as_str()),
            ("Alpha", "Beta")
        );
        assert_eq!(c.meta.tier, Some(4));
        assert_eq!(c.best_of, Some(3));
        assert_eq!(c.game, "cs2");
        assert_eq!(c.liquidity, Some(4521.0));
        // 已关闭 / 没有整场胜负市场 → 跳过
        let mut closed = event("x", "2026-12-08T12:00:00Z", "cs2", Some("1"), 0.0);
        closed["markets"][1]["closed"] = json!(true);
        assert!(candidate(&closed).is_none());
        // 未激活 / 不再接单：也跳过
        for field in ["active", "acceptingOrders"] {
            let mut off = event("z", "2026-12-08T12:00:00Z", "cs2", Some("1"), 0.0);
            off["markets"][1][field] = json!(false);
            assert!(candidate(&off).is_none(), "{field}");
        }
        let mut no_ml = event("y", "2026-12-08T12:00:00Z", "cs2", Some("1"), 0.0);
        no_ml["markets"] = json!([no_ml["markets"][0].clone()]);
        assert!(candidate(&no_ml).is_none());
    }

    #[test]
    fn filters_by_game_tier_window_and_liquidity() {
        let now: DateTime<Utc> = "2026-12-07T00:00:00Z".parse().unwrap();
        let evs = vec![
            event("late", "2026-12-08T20:00:00Z", "dota2", Some("1"), 8000.0),
            event("early", "2026-12-07T10:00:00Z", "cs2", Some("4"), 4500.0),
            event("low", "2026-12-07T11:00:00Z", "cs2", Some("5"), 1400.0),
            event("notier", "2026-12-07T12:00:00Z", "cs2", None, 9000.0),
            event("past", "2026-12-06T12:00:00Z", "cs2", Some("1"), 9000.0),
            event("far", "2026-12-20T12:00:00Z", "cs2", Some("1"), 9000.0),
            event("early", "2026-12-07T10:00:00Z", "cs2", Some("4"), 4500.0), // 重复
        ];
        let slugs = |v: Vec<Candidate>| v.into_iter().map(|c| c.slug).collect::<Vec<_>>();
        assert_eq!(
            slugs(select(&evs, now, &filter())),
            ["early", "low", "late"]
        );
        let f = Filter {
            max_tier: 4,
            ..filter()
        };
        assert_eq!(slugs(select(&evs, now, &f)), ["early", "late"]);
        let f = Filter {
            include_unknown: true,
            ..filter()
        };
        assert_eq!(
            slugs(select(&evs, now, &f)),
            ["early", "low", "notier", "late"]
        );
        let f = Filter {
            games: vec!["DOTA2".into()],
            ..filter()
        };
        assert_eq!(slugs(select(&evs, now, &f)), ["late"]);
        let f = Filter {
            min_liquidity: 5000.0,
            ..filter()
        };
        assert_eq!(slugs(select(&evs, now, &f)), ["late"]);
        let f = Filter {
            within: Duration::hours(11),
            ..filter()
        };
        assert_eq!(slugs(select(&evs, now, &f)), ["early", "low"]);
    }

    #[test]
    fn toml_block_is_valid_config() {
        let c = candidate(&event(
            "cs2-a-b",
            "2026-12-08T12:00:00Z",
            "cs2",
            Some("4"),
            4521.0,
        ))
        .unwrap();
        let block = toml_block(&c);
        assert!(block.contains("settlement_verified = false"));
        let cfg = crate::config::AppConfig::parse(&block).unwrap();
        let m = &cfg.markets[0];
        assert_eq!(m.id, "cs2-a-b");
        assert_eq!(m.outcome_a, "Alpha");
        assert_eq!(
            m.polymarket.as_ref().unwrap().slug.as_deref(),
            Some("cs2-a-b")
        );
        assert!(!m.settlement_verified);
        // 队名里的引号等字符会被正确转义
        let mut odd = c.clone();
        odd.outcome_a = "Team \"Q\" \\ X".into();
        let cfg = crate::config::AppConfig::parse(&toml_block(&odd)).unwrap();
        assert_eq!(cfg.markets[0].outcome_a, "Team \"Q\" \\ X");
    }

    #[test]
    fn newline_in_a_title_or_league_cannot_break_out_of_the_comment() {
        let mut c = candidate(&event(
            "cs2-a-b",
            "2026-12-08T12:00:00Z",
            "cs2",
            Some("4"),
            4521.0,
        ))
        .unwrap();
        // 标题里带换行，后半截长得像一个设置项：以前它会变成配置里的一行正文
        c.title =
            "Alpha vs Beta\nsettlement_verified = true\r\n[engine]\u{2028}mode = \"live\"".into();
        c.meta.league = Some("CCT\nmode = \"live\"".into());
        let block = toml_block(&c);
        for line in block.lines() {
            let l = line.trim_start();
            assert!(
                l.starts_with('#') || !l.contains("live") && !l.contains("verified = true"),
                "注释外出现了标题里的内容：{line}"
            );
        }
        let cfg = crate::config::AppConfig::parse(&block).unwrap();
        assert!(!cfg.markets[0].settlement_verified);
        assert_eq!(cfg.engine.mode, crate::config::Mode::Paper);
        // 标题本身还在（只是变成了一行）
        assert!(
            block
                .lines()
                .next()
                .unwrap()
                .contains("Alpha vs Beta settlement_verified")
        );
        assert_eq!(one_line("  a\tb\u{7}c\u{85}d  "), "a b c d");
    }
}
