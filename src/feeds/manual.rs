//! 手动赔率文件：从比价网站（HLTV / OddsPortal / Esports Insider 等）读数后写进 TOML，保存即生效。
//!
//! ```toml
//! [[quote]]
//! market = "cs2-one6-mouz-2026-12-05"     # 对应配置里 [[markets]] 的 id
//! bookmaker = "pinnacle"
//! odds = { "MOUZ" = 1.24, "THE ONE" = 4.40 }   # 推荐：按队名写，不会把 A/B 写反
//! # odds = [1.24, 4.40]                   # 也可以按 [outcome_a, outcome_b] 顺序写
//! at = "2026-12-05T14:05:00Z"             # 读数时间（强烈建议填）；省略则用文件保存时间
//! ```
//!
//! - 只有内容变化的市场才会推给引擎：改 B 场再保存，不会刷新 A 场的时间；
//! - 某个市场的条目被删掉 → 通知引擎清掉手动来源的报价；
//! - 手动录入的锚老化得很快（引擎按阶段要求锚的新鲜度：正常 30 分钟、临近开赛 5 分钟），
//!   不更新就会自动撤单——这是故意的，没人盯着的时候不应该继续挂单。

use super::normalize_name;
use crate::engine::Event;
use crate::pricing::consensus::BookQuote;
use crate::types::MarketId;
use anyhow::{Context, Result, anyhow, bail};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap};
use std::hash::{Hash, Hasher};
use std::path::Path;
use std::time::SystemTime;
use tokio::sync::mpsc::UnboundedSender;
use tracing::{info, warn};

pub const SOURCE: &str = "manual";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ManualFile {
    #[serde(default)]
    quote: Vec<ManualQuote>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ManualQuote {
    market: String,
    bookmaker: String,
    odds: OddsSpec,
    #[serde(default)]
    at: Option<DateTime<Utc>>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum OddsSpec {
    List(Vec<f64>),
    Named(BTreeMap<String, f64>),
}

/// 每个市场的结果名字（来自配置），用于按名字解析赔率。
#[derive(Debug, Clone)]
pub struct MarketNames {
    pub a: String,
    pub b: String,
}

const DRAW_NAMES: [&str; 4] = ["draw", "tie", "平局", "平"];

fn resolve(spec: &OddsSpec, names: Option<&MarketNames>) -> Result<Vec<f64>> {
    match spec {
        OddsSpec::List(v) => Ok(v.clone()),
        OddsSpec::Named(map) => {
            let names = names.ok_or_else(|| anyhow!("按名字写赔率需要该市场在配置里存在"))?;
            let find = |want: &str| {
                map.iter()
                    .find(|(k, _)| normalize_name(k) == normalize_name(want))
                    .map(|(_, v)| *v)
            };
            let a = find(&names.a).ok_or_else(|| anyhow!("缺少 '{}' 的赔率", names.a))?;
            let b = find(&names.b).ok_or_else(|| anyhow!("缺少 '{}' 的赔率", names.b))?;
            let draw = map
                .iter()
                .find(|(k, _)| {
                    DRAW_NAMES
                        .iter()
                        .any(|d| normalize_name(k) == normalize_name(d))
                })
                .map(|(_, v)| *v);
            let known = 2 + usize::from(draw.is_some());
            if map.len() != known {
                bail!(
                    "赔率里有无法识别的名字：{:?}（应为 '{}'、'{}'，可选 draw）",
                    map.keys().collect::<Vec<_>>(),
                    names.a,
                    names.b
                );
            }
            Ok(match draw {
                Some(d) => vec![a, b, d],
                None => vec![a, b],
            })
        }
    }
}

/// 每个市场的报价。
pub type QuotesByMarket = BTreeMap<MarketId, Vec<BookQuote>>;

/// 读数时间最多可以比现在晚这么多（时钟误差）。
const FUTURE_TOLERANCE_SECS: i64 = 60;

/// 解析手动赔率文件。`names` 是启用中的市场。
///
/// - 不在 `names` 里的市场（已停用、拼错）：跳过并在返回的提示里说明，不影响其他市场；
/// - 读数时间 `at` 晚于现在：整份文件拒收（保留上一版），多半是把北京时间写成了 `Z`；
/// - 赔率必须是 2 或 3 个大于 1 的数。
pub fn parse(
    text: &str,
    saved_at: DateTime<Utc>,
    now: DateTime<Utc>,
    names: &HashMap<MarketId, MarketNames>,
) -> Result<(QuotesByMarket, Vec<String>)> {
    let f: ManualFile = toml::from_str(text).context("解析手动赔率文件")?;
    let mut out: BTreeMap<MarketId, Vec<BookQuote>> = BTreeMap::new();
    let mut skipped: Vec<String> = Vec::new();
    for q in f.quote {
        let Some(market_names) = names.get(&q.market) else {
            if !skipped.contains(&q.market) {
                skipped.push(q.market.clone());
            }
            continue;
        };
        let ctx = || format!("市场 {} / {}", q.market, q.bookmaker);
        let odds = resolve(&q.odds, Some(market_names)).with_context(ctx)?;
        if !(2..=3).contains(&odds.len()) || odds.iter().any(|o| !o.is_finite() || *o <= 1.0) {
            bail!(
                "{}：赔率必须是 2 或 3 个大于 1 的数（十进制赔率），收到 {odds:?}",
                ctx()
            );
        }
        if let Some(at) = q.at
            && at > now + chrono::Duration::seconds(FUTURE_TOLERANCE_SECS)
        {
            bail!(
                "{}：读数时间 at = {} 比现在（{} UTC）晚 {} 分钟。是不是把北京时间写成了 Z？                 请写成带时区的时间，例如 2026-12-07T20:00:00+08:00，或换算成 UTC",
                ctx(),
                at.format("%Y-%m-%dT%H:%M:%SZ"),
                now.format("%H:%M"),
                (at - now).num_minutes()
            );
        }
        out.entry(q.market).or_default().push(BookQuote {
            bookmaker: q.bookmaker.to_lowercase(),
            odds,
            as_of: q.at.unwrap_or(saved_at),
            source: SOURCE.into(),
        });
    }
    let notes = skipped
        .into_iter()
        .map(|m| format!("市场 {m} 不在启用的市场里（已停用或拼错），跳过它的赔率"))
        .collect();
    Ok((out, notes))
}

/// 内容指纹：公司 + 赔率 + 显式填写的时间（逐条判断）。没填 `at` 的那条不含时间，
/// 所以只是重新保存文件不会让它“变新”；填了 `at` 的那条改了时间就算变化——同一场里
/// 有的写了 `at`、有的没写也一样（以前只要有一条没写，所有 `at` 的刷新都会被忽略）。
fn content_hash(quotes: &[BookQuote], saved_at: DateTime<Utc>) -> u64 {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    let mut items: Vec<(String, Vec<i64>, Option<i64>)> = quotes
        .iter()
        .map(|q| {
            (
                q.bookmaker.clone(),
                q.odds
                    .iter()
                    .map(|o| (o * 10_000.0).round() as i64)
                    .collect(),
                (q.as_of != saved_at).then(|| q.as_of.timestamp()),
            )
        })
        .collect();
    items.sort();
    items.hash(&mut h);
    h.finish()
}

/// 本次加载相对上次：需要推送的市场、被删掉的市场。
#[derive(Debug, Default)]
pub struct ManualState {
    hashes: HashMap<MarketId, u64>,
}

impl ManualState {
    pub fn diff(
        &mut self,
        loaded: BTreeMap<MarketId, Vec<BookQuote>>,
        saved_at: DateTime<Utc>,
    ) -> (Vec<(MarketId, Vec<BookQuote>)>, Vec<MarketId>) {
        let mut changed = Vec::new();
        for (market, quotes) in loaded.iter() {
            let h = content_hash(quotes, saved_at);
            if self.hashes.get(market) != Some(&h) {
                self.hashes.insert(market.clone(), h);
                changed.push((market.clone(), quotes.clone()));
            }
        }
        let removed: Vec<MarketId> = self
            .hashes
            .keys()
            .filter(|m| !loaded.contains_key(*m))
            .cloned()
            .collect();
        for m in &removed {
            self.hashes.remove(m);
        }
        (changed, removed)
    }

    /// 文件被删掉：返回之前加载过的所有市场（要全部撤掉手动赔率），并清空记录，
    /// 文件重新出现时全部重新推送。
    pub fn forget_all(&mut self) -> Vec<MarketId> {
        let all: Vec<MarketId> = self.hashes.keys().cloned().collect();
        self.hashes.clear();
        all
    }
}

/// (修改时间, 大小)：两者都没变才认为文件没被改动。
fn stamp(path: &Path) -> Option<(SystemTime, u64)> {
    let m = std::fs::metadata(path).ok()?;
    Some((m.modified().ok()?, m.len()))
}

/// 发现文件变了以后，等它静止这么久再读。
const SETTLE: std::time::Duration = std::time::Duration::from_millis(300);

pub async fn run(
    path: String,
    every: std::time::Duration,
    names: HashMap<MarketId, MarketNames>,
    ev_tx: UnboundedSender<Event>,
) {
    let path = std::path::PathBuf::from(path);
    let mut last: Option<(SystemTime, u64)> = None;
    let mut state = ManualState::default();
    let mut tick = tokio::time::interval(every.max(std::time::Duration::from_millis(200)));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tick.tick().await;
        let Some(st) = stamp(&path) else {
            if last.is_none() {
                warn!(path = %path.display(), "手动赔率文件不存在，等待创建");
            }
            if last.is_none_or(|l| l != (SystemTime::UNIX_EPOCH, 0)) {
                // 文件被删掉（或第一次就不存在）：之前加载的手动赔率全部作废，撤掉这些市场
                let gone = state.forget_all();
                if !gone.is_empty() {
                    warn!(path = %path.display(), markets = gone.len(), "手动赔率文件被删除，撤掉所有手动赔率");
                }
                for market in gone {
                    let _ = ev_tx.send(Event::AnchorLost {
                        market,
                        source: SOURCE.into(),
                        reason: "手动赔率文件被删除".into(),
                    });
                }
                last = Some((SystemTime::UNIX_EPOCH, 0));
            }
            continue;
        };
        if Some(st) == last {
            continue;
        }
        // 远程上传（railway volume files upload / scp）不是原子写：等文件静止一会儿再读。
        // 读到写了一半、但碰巧还能解析的文件（例如少了后面几家公司）会悄悄改掉公允价。
        tokio::time::sleep(SETTLE).await;
        if stamp(&path) != Some(st) {
            continue; // 还在写，下个周期再看
        }
        let text = match std::fs::read_to_string(&path) {
            Ok(t) => t,
            Err(e) => {
                // 暂时读不了（权限、正在替换）：不记下这个版本，下个周期重试
                warn!(path = %path.display(), "读取手动赔率文件失败，稍后重试：{e}");
                continue;
            }
        };
        // 读的过程中文件又被改了：这次读到的可能是混合的内容，下个周期再读
        if stamp(&path) != Some(st) {
            continue;
        }
        last = Some(st);
        let saved_at: DateTime<Utc> = st.0.into();
        match parse(&text, saved_at, Utc::now(), &names) {
            Ok((map, notes)) => {
                for n in notes {
                    warn!(path = %path.display(), "{n}");
                }
                let (changed, removed) = state.diff(map, saved_at);
                info!(path = %path.display(), changed = changed.len(), removed = removed.len(), "手动赔率已重新加载");
                for (market, quotes) in changed {
                    let ev = Event::Odds {
                        market,
                        source: SOURCE.into(),
                        quotes,
                    };
                    if ev_tx.send(ev).is_err() {
                        return;
                    }
                }
                for market in removed {
                    let _ = ev_tx.send(Event::AnchorLost {
                        market,
                        source: SOURCE.into(),
                        reason: "手动赔率文件里删掉了这场比赛".into(),
                    });
                }
            }
            Err(e) => warn!("手动赔率文件有误，保留上一版：{e:#}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names() -> HashMap<MarketId, MarketNames> {
        HashMap::from([(
            "m1".to_string(),
            MarketNames {
                a: "MOUZ".into(),
                b: "THE ONE".into(),
            },
        )])
    }

    #[test]
    fn parse_file() {
        let saved: DateTime<Utc> = "2026-12-05T14:10:00Z".parse().unwrap();
        let text = r#"
[[quote]]
market = "m1"
bookmaker = "Pinnacle"
odds = [1.22, 4.60]
at = "2026-12-05T14:05:00Z"

[[quote]]
market = "m1"
bookmaker = "bet365"
odds = { "the one" = 4.00, "Mouz" = 1.22 }
"#;
        let (map, notes) = parse(text, saved, saved, &names()).unwrap();
        assert!(notes.is_empty());
        let q = &map["m1"];
        assert_eq!(q.len(), 2);
        assert_eq!(q[0].bookmaker, "pinnacle");
        assert_eq!(
            q[0].as_of,
            "2026-12-05T14:05:00Z".parse::<DateTime<Utc>>().unwrap()
        );
        assert_eq!(q[1].as_of, saved);
        // 按名字写：顺序以配置为准，不会写反
        assert_eq!(q[1].odds, vec![1.22, 4.00]);
        let bad = |t: &str| parse(t, saved, saved, &names());
        assert!(bad("[[quote]]\nmarket = 1").is_err());
        assert!(
            bad("[[quote]]\nmarket = \"m1\"\nbookmaker = \"x\"\nodds = { NAVI = 1.5, MOUZ = 2.5 }")
                .is_err()
        );
        assert!(
            bad("[[quote]]\nmarket = \"m1\"\nbookmaker = \"x\"\nodds = [1.5, 2.5]\ntypo = 1")
                .is_err()
        );
        // 赔率必须是 2–3 个大于 1 的数
        assert!(bad("[[quote]]\nmarket = \"m1\"\nbookmaker = \"x\"\nodds = [0.5, 2.5]").is_err());
        assert!(bad("[[quote]]\nmarket = \"m1\"\nbookmaker = \"x\"\nodds = [1.9]").is_err());
        assert!(
            bad("[[quote]]\nmarket = \"m1\"\nbookmaker = \"x\"\nodds = [1.5, 2.5, 3, 4]").is_err()
        );
    }

    #[test]
    fn future_reading_time_is_rejected_and_offsets_work() {
        let now: DateTime<Utc> = "2026-12-05T12:00:00Z".parse().unwrap();
        // 北京时间 20:00 误写成 Z（比现在晚 8 小时）：整份文件拒收，提示时区
        let wrong = "[[quote]]\nmarket = \"m1\"\nbookmaker = \"p\"\nodds = [1.5, 2.6]\nat = \"2026-12-05T20:00:00Z\"";
        let e = parse(wrong, now, now, &names()).unwrap_err();
        let msg = format!("{e:#}");
        assert!(msg.contains("北京时间") && msg.contains("+08:00"), "{msg}");
        // 带时区写法：北京时间 20:00 = UTC 12:00
        let right = "[[quote]]\nmarket = \"m1\"\nbookmaker = \"p\"\nodds = [1.5, 2.6]\nat = \"2026-12-05T20:00:00+08:00\"";
        let (map, _) = parse(right, now, now, &names()).unwrap();
        assert_eq!(map["m1"][0].as_of, now);
        // 60 秒以内的时钟误差可以接受
        let skew = "[[quote]]\nmarket = \"m1\"\nbookmaker = \"p\"\nodds = [1.5, 2.6]\nat = \"2026-12-05T12:00:30Z\"";
        assert!(parse(skew, now, now, &names()).is_ok());
    }

    #[test]
    fn disabled_market_entries_do_not_break_the_file() {
        let now: DateTime<Utc> = "2026-12-05T12:00:00Z".parse().unwrap();
        // 已停用（不在启用列表里）的比赛还留在文件里：跳过它，其他比赛照常加载
        let text = "[[quote]]\nmarket = \"done-yesterday\"\nbookmaker = \"p\"\nodds = { \"OldA\" = 1.5, \"OldB\" = 2.6 }\n\n[[quote]]\nmarket = \"m1\"\nbookmaker = \"p\"\nodds = [1.5, 2.6]";
        let (map, notes) = parse(text, now, now, &names()).unwrap();
        assert_eq!(map.len(), 1);
        assert!(map.contains_key("m1"));
        assert_eq!(notes.len(), 1);
        assert!(notes[0].contains("done-yesterday"));
    }

    #[test]
    fn only_changed_markets_are_pushed() {
        let t1: DateTime<Utc> = "2026-12-05T14:10:00Z".parse().unwrap();
        let t2: DateTime<Utc> = "2026-12-05T14:20:00Z".parse().unwrap();
        let mut names = names();
        names.insert(
            "m2".into(),
            MarketNames {
                a: "A".into(),
                b: "B".into(),
            },
        );
        let v1 = "[[quote]]\nmarket = \"m1\"\nbookmaker = \"pinnacle\"\nodds = [1.22, 4.60]\n\n[[quote]]\nmarket = \"m2\"\nbookmaker = \"pinnacle\"\nodds = [1.9, 1.9]\n";
        let mut st = ManualState::default();
        let (changed, removed) = st.diff(parse(v1, t1, t1, &names).unwrap().0, t1);
        assert_eq!(changed.len(), 2);
        assert!(removed.is_empty());
        // 只改了 m2，重新保存：m1 没写 at，也不能被刷新成新的保存时间
        let v2 = v1.replace("odds = [1.9, 1.9]", "odds = [1.8, 2.0]");
        let (changed, _) = st.diff(parse(&v2, t2, t2, &names).unwrap().0, t2);
        assert_eq!(
            changed.iter().map(|(m, _)| m.as_str()).collect::<Vec<_>>(),
            vec!["m2"]
        );
        // 删掉 m2
        let v3 = "[[quote]]\nmarket = \"m1\"\nbookmaker = \"pinnacle\"\nodds = [1.22, 4.60]\n";
        let (changed, removed) = st.diff(parse(v3, t2, t2, &names).unwrap().0, t2);
        assert!(changed.is_empty());
        assert_eq!(removed, vec!["m2".to_string()]);
    }

    #[test]
    fn explicit_at_refresh_counts_even_when_other_quotes_have_none() {
        // 审计 P1-16：同一场里一条写了 at、一条没写；只把 at 往后改（确认赔率没变），也要推送
        let t1: DateTime<Utc> = "2026-12-05T14:10:00Z".parse().unwrap();
        let t2: DateTime<Utc> = "2026-12-05T14:20:00Z".parse().unwrap();
        let v1 = "[[quote]]\nmarket = \"m1\"\nbookmaker = \"pinnacle\"\nodds = [1.22, 4.60]\nat = \"2026-12-05T14:00:00Z\"\n\n[[quote]]\nmarket = \"m1\"\nbookmaker = \"ggbet\"\nodds = [1.25, 3.9]\n";
        let mut st = ManualState::default();
        let (changed, _) = st.diff(parse(v1, t1, t1, &names()).unwrap().0, t1);
        assert_eq!(changed.len(), 1);
        let v2 = v1.replace("14:00:00Z", "14:15:00Z");
        let (changed, _) = st.diff(parse(&v2, t2, t2, &names()).unwrap().0, t2);
        assert_eq!(changed.len(), 1, "at 改了就要推送");
        // 只是重新保存（没写 at 的那条时间跟着变）：不推送
        let (changed, _) = st.diff(
            parse(&v2, t2 + chrono::Duration::minutes(1), t2, &names())
                .unwrap()
                .0,
            t2 + chrono::Duration::minutes(1),
        );
        assert!(changed.is_empty());
        // 文件被删：之前加载过的市场全部要撤
        assert_eq!(st.forget_all(), vec!["m1".to_string()]);
        assert!(st.forget_all().is_empty());
    }
}
