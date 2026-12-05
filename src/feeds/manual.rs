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

pub fn parse(
    text: &str,
    saved_at: DateTime<Utc>,
    names: &HashMap<MarketId, MarketNames>,
) -> Result<BTreeMap<MarketId, Vec<BookQuote>>> {
    let f: ManualFile = toml::from_str(text).context("解析手动赔率文件")?;
    let mut out: BTreeMap<MarketId, Vec<BookQuote>> = BTreeMap::new();
    for q in f.quote {
        let odds = resolve(&q.odds, names.get(&q.market))
            .with_context(|| format!("市场 {} / {}", q.market, q.bookmaker))?;
        out.entry(q.market).or_default().push(BookQuote {
            bookmaker: q.bookmaker.to_lowercase(),
            odds,
            as_of: q.at.unwrap_or(saved_at),
            source: SOURCE.into(),
        });
    }
    Ok(out)
}

/// 内容指纹：公司 + 赔率 + 显式填写的时间。没填 `at` 时不含时间，
/// 所以只是重新保存文件不会让这个市场的报价“变新”。
fn content_hash(quotes: &[BookQuote], explicit_at: bool) -> u64 {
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
                explicit_at.then(|| q.as_of.timestamp()),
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
            let explicit = quotes.iter().all(|q| q.as_of != saved_at);
            let h = content_hash(quotes, explicit);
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
        last = Some(st);
        let saved_at: DateTime<Utc> = st.0.into();
        match std::fs::read_to_string(&path)
            .context("读取文件")
            .and_then(|t| parse(&t, saved_at, &names))
        {
            Ok(map) => {
                let (changed, removed) = state.diff(map, saved_at);
                info!(path = %path.display(), changed = changed.len(), removed = removed.len(), "手动赔率已重新加载");
                for (market, quotes) in changed {
                    if ev_tx.send(Event::Odds { market, quotes }).is_err() {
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
        let map = parse(text, saved, &names()).unwrap();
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
        assert!(parse("[[quote]]\nmarket = 1", saved, &names()).is_err());
        assert!(
            parse(
                "[[quote]]\nmarket = \"m1\"\nbookmaker = \"x\"\nodds = { NAVI = 1.5, MOUZ = 2.5 }",
                saved,
                &names()
            )
            .is_err()
        );
        assert!(
            parse(
                "[[quote]]\nmarket = \"m1\"\nbookmaker = \"x\"\nodds = [1.5, 2.5]\ntypo = 1",
                saved,
                &names()
            )
            .is_err()
        );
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
        let (changed, removed) = st.diff(parse(v1, t1, &names).unwrap(), t1);
        assert_eq!(changed.len(), 2);
        assert!(removed.is_empty());
        // 只改了 m2，重新保存：m1 没写 at，也不能被刷新成新的保存时间
        let v2 = v1.replace("odds = [1.9, 1.9]", "odds = [1.8, 2.0]");
        let (changed, _) = st.diff(parse(&v2, t2, &names).unwrap(), t2);
        assert_eq!(
            changed.iter().map(|(m, _)| m.as_str()).collect::<Vec<_>>(),
            vec!["m2"]
        );
        // 删掉 m2
        let v3 = "[[quote]]\nmarket = \"m1\"\nbookmaker = \"pinnacle\"\nodds = [1.22, 4.60]\n";
        let (changed, removed) = st.diff(parse(v3, t2, &names).unwrap(), t2);
        assert!(changed.is_empty());
        assert_eq!(removed, vec!["m2".to_string()]);
    }
}
