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
use std::collections::{BTreeMap, BTreeSet, HashMap};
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

/// 读数时间、文件修改时间最多可以晚这么多（两台机器的时钟误差）。
const FUTURE_TOLERANCE_SECS: i64 = 60;

/// 读数时间比文件保存时间晚、但不超过这么多：多半是把时间往后凑了个整。照常加载，读数时间
/// 按保存时间算（和没写 `at` 一样）。再晚的（时区写错，差几个小时）整份文件拒收。
///
/// 都和**文件保存时间**比，不和现在比：读数不可能晚于写进文件的那一刻。和现在比的话，同一份
/// 没改过的文件过些时候（那个时间过去了、或者程序重启）就“合法”了——几小时前的读数被当成刚读的。
const FUTURE_ROUNDING_SECS: i64 = 600;

/// 解析一份手动赔率文件的结果。
#[derive(Debug, Default)]
pub struct Parsed {
    pub quotes: QuotesByMarket,
    /// 每个市场的内容指纹，见 [`entry_key`]
    keys: BTreeMap<MarketId, u64>,
    /// 每个市场里没写 `at` 的公司（小写）：读数时间按文件保存时间算，见 [`ManualState::load`]
    undated: BTreeMap<MarketId, BTreeSet<String>>,
    /// 要提醒人看的话（跳过的市场和条目、被改过的读数时间）
    pub notes: Vec<String>,
}

/// 一条报价在指纹里的样子：公司、赔率、文件里写的 `at`（不是换算后的读数时间）。
///
/// 用文件里写的原样：只是重新保存文件（改的是别的比赛）、或者程序重启后重新读，指纹都不变，
/// 这条也就不会被当成一次新读数推给引擎——否则 `at` 往后凑整的那条，等那个时间过去后再保存
/// 一次，就会按 `at` 变“新”。没写 `at` 的那条不含时间，重新保存同样不会变新；写了 `at` 的
/// 那条改了时间就算变化（只确认赔率没变也要推送），同一场里有的写了、有的没写也一样。
type EntryKey = (String, Vec<i64>, Option<i64>);

fn entry_key(bookmaker: &str, odds: &[f64], at: Option<DateTime<Utc>>) -> EntryKey {
    (
        bookmaker.to_lowercase(),
        odds.iter().map(|o| (o * 10_000.0).round() as i64).collect(),
        at.map(|t| t.timestamp()),
    )
}

/// 解析手动赔率文件。`mtime` 是文件的修改时间，`names` 是启用中的市场。
///
/// 文件保存时间 = 修改时间，但不晚于现在。修改时间比现在晚超过 1 分钟时不可信（上传时保留了
/// 本机的修改时间、而本机的钟快了）：没写 `at` 的条目确定不了读数时间，跳过并提示。
///
/// - 不在 `names` 里的市场（已停用、拼错）：跳过并在提示里说明，不影响其他市场；
/// - 读数时间 `at` 比文件保存时间晚 1–10 分钟：照常加载，按保存时间算，并在提示里说明；
/// - 读数时间 `at` 比文件保存时间晚 10 分钟以上：整份文件拒收（保留上一版），多半是把北京时间写成了 `Z`；
/// - 赔率必须是 2 或 3 个大于 1 的数。
pub fn parse(
    text: &str,
    mtime: DateTime<Utc>,
    now: DateTime<Utc>,
    names: &HashMap<MarketId, MarketNames>,
) -> Result<Parsed> {
    let f: ManualFile = toml::from_str(text).context("解析手动赔率文件")?;
    let tolerance = chrono::Duration::seconds(FUTURE_TOLERANCE_SECS);
    let rounding = chrono::Duration::seconds(FUTURE_ROUNDING_SECS);
    let saved_at = (mtime <= now + tolerance).then(|| mtime.min(now));
    // 读数时间不可能晚于这个时刻：文件保存时间；保存时间不可信时退一步用现在
    let (limit, limit_name) = match saved_at {
        Some(t) => (t, "文件保存时间"),
        None => (now, "现在"),
    };
    let mut out = Parsed::default();
    let mut items: BTreeMap<MarketId, Vec<EntryKey>> = BTreeMap::new();
    let mut skipped: Vec<String> = Vec::new();
    let mut late: Vec<String> = Vec::new();
    let mut undated: Vec<String> = Vec::new();
    let mut seen_books: HashMap<(MarketId, String), usize> = HashMap::new();
    for (i, q) in f.quote.into_iter().enumerate() {
        let Some(market_names) = names.get(&q.market) else {
            if !skipped.contains(&q.market) {
                skipped.push(q.market.clone());
            }
            continue;
        };
        let ctx = || format!("市场 {} / {}", q.market, q.bookmaker);
        // 同一场同一家公司写了两条：以前后面那条悄悄覆盖前面的（新读数写在上面、旧的忘了删，
        // 生效的就是旧的）。整份拒收，让人删掉一条
        if let Some(prev) = seen_books.insert((q.market.clone(), q.bookmaker.to_lowercase()), i + 1)
        {
            bail!(
                "{}：写了两次（第 {prev} 条和第 {} 条 [[quote]]），请只保留一条",
                ctx(),
                i + 1
            );
        }
        let odds = resolve(&q.odds, Some(market_names)).with_context(ctx)?;
        if !(2..=3).contains(&odds.len()) || odds.iter().any(|o| !o.is_finite() || *o <= 1.0) {
            bail!(
                "{}：赔率必须是 2 或 3 个大于 1 的数（十进制赔率），收到 {odds:?}",
                ctx()
            );
        }
        let as_of = match q.at {
            Some(at) if at - limit > rounding => bail!(
                "{}：读数时间 at = {} 比{limit_name}（{} UTC）晚 {} 分钟。是不是把北京时间写成了 Z？\
                 请写成带时区的时间，例如 2026-12-07T20:00:00+08:00，或换算成 UTC",
                ctx(),
                at.format("%Y-%m-%dT%H:%M:%SZ"),
                limit.format("%H:%M"),
                (at - limit).num_minutes()
            ),
            Some(at) if at - limit > tolerance => {
                late.push(format!(
                    "{}：读数时间 at = {} 比{limit_name}（{} UTC）晚 {} 分钟，读数不可能晚于写进文件的时刻，\
                     按{limit_name}算",
                    ctx(),
                    at.format("%Y-%m-%dT%H:%M:%SZ"),
                    limit.format("%H:%M:%S"),
                    ((at - limit).num_seconds() + 59) / 60
                ));
                limit
            }
            // 时钟误差内比保存时间晚一点的，也不能晚于保存时间（读数不可能来自未来）
            Some(at) => at.min(limit),
            None => match saved_at {
                Some(t) => {
                    out.undated
                        .entry(q.market.clone())
                        .or_default()
                        .insert(q.bookmaker.to_lowercase());
                    t
                }
                None => {
                    undated.push(ctx());
                    continue;
                }
            },
        };
        items
            .entry(q.market.clone())
            .or_default()
            .push(entry_key(&q.bookmaker, &odds, q.at));
        out.quotes.entry(q.market).or_default().push(BookQuote {
            bookmaker: q.bookmaker.to_lowercase(),
            odds,
            as_of,
            source: SOURCE.into(),
            changed_at: None,
            confirmed_at: None,
        });
    }
    out.keys = items
        .into_iter()
        .map(|(market, mut v)| {
            v.sort();
            let mut h = std::collections::hash_map::DefaultHasher::new();
            v.hash(&mut h);
            (market, h.finish())
        })
        .collect();
    out.notes = skipped
        .into_iter()
        .map(|m| format!("市场 {m} 不在启用的市场里（已停用或拼错），跳过它的赔率"))
        .collect();
    out.notes.extend(late);
    if !undated.is_empty() {
        out.notes.push(format!(
            "文件的修改时间（{} UTC）比现在晚 {} 分钟（上传时保留了本机的修改时间、而本机的钟快了？）：\
             没写 at 的 {} 条确定不了读数时间，已跳过（{}）。请给它们写上 at，或者校准本机时钟后重新上传",
            mtime.format("%m-%d %H:%M:%S"),
            ((mtime - now).num_seconds() + 59) / 60,
            undated.len(),
            undated.iter().take(3).cloned().collect::<Vec<_>>().join("、")
        ));
    }
    Ok(out)
}

/// 本次加载相对上次：需要推送的市场、被删掉的市场。
#[derive(Debug, Default)]
pub struct ManualState {
    hashes: HashMap<MarketId, u64>,
    /// 没写 `at` 的条目（市场、公司、赔率）第一次出现的时间。读数时间按它算，不按文件最近一次
    /// 保存的时间：以前改了别的比赛再保存（同一场里别的公司变了、或者程序重启后重新读），
    /// 26 分钟前写下的赔率会被当成 1 分钟前读的。存在手动赔率文件旁边，重启后接着用
    pub first_seen: BTreeMap<String, DateTime<Utc>>,
}

fn seen_key(market: &str, bookmaker: &str, odds: &[f64]) -> String {
    let odds: Vec<String> = odds.iter().map(|o| format!("{o:.4}")).collect();
    format!("{market}|{bookmaker}|{}", odds.join(","))
}

/// 记录“没写 at 的条目第一次出现时间”的文件：手动赔率文件旁边的 `<文件名>.seen.json`。
pub fn first_seen_path(path: &Path) -> std::path::PathBuf {
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_else(|| "manual_odds".into());
    path.with_file_name(format!("{name}.seen.json"))
}

/// 一次加载的结果。
#[derive(Debug)]
pub struct Loaded {
    /// 内容变了、要推给引擎的市场
    pub changed: Vec<(MarketId, Vec<BookQuote>)>,
    /// 文件里删掉了的市场
    pub removed: Vec<MarketId>,
    /// 要提醒人看的话（跳过的市场和条目、被改过的读数时间）
    pub notes: Vec<String>,
}

impl ManualState {
    /// 处理读到的一份文件内容（`mtime` 是文件的修改时间，见 [`parse`]）。
    /// 解析失败时不动已有的记录（保留上一版）。
    pub fn load(
        &mut self,
        text: &str,
        mtime: DateTime<Utc>,
        now: DateTime<Utc>,
        names: &HashMap<MarketId, MarketNames>,
    ) -> Result<Loaded> {
        let mut p = parse(text, mtime, now, names)?;
        // 没写 at 的条目：按第一次见到这条（同一公司、同样的赔率）的时间算；赔率改了就是新读数
        let mut present = BTreeSet::new();
        for (market, quotes) in p.quotes.iter_mut() {
            let Some(books) = p.undated.get(market) else {
                continue;
            };
            for q in quotes.iter_mut().filter(|q| books.contains(&q.bookmaker)) {
                let key = seen_key(market, &q.bookmaker, &q.odds);
                let first = *self.first_seen.entry(key.clone()).or_insert(q.as_of);
                q.as_of = q.as_of.min(first);
                present.insert(key);
            }
        }
        self.first_seen.retain(|k, _| present.contains(k));
        let removed: Vec<MarketId> = self
            .hashes
            .keys()
            .filter(|m| !p.keys.contains_key(*m))
            .cloned()
            .collect();
        for m in &removed {
            self.hashes.remove(m);
        }
        let mut changed = Vec::new();
        for (market, quotes) in p.quotes {
            let key = p.keys[&market];
            if self.hashes.get(&market) != Some(&key) {
                self.hashes.insert(market.clone(), key);
                changed.push((market, quotes));
            }
        }
        Ok(Loaded {
            changed,
            removed,
            notes: p.notes,
        })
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

fn content_hash(text: &str) -> u64 {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    text.hash(&mut h);
    h.finish()
}

fn read_first_seen(path: &Path) -> BTreeMap<String, DateTime<Utc>> {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|t| serde_json::from_str(&t).ok())
        .unwrap_or_default()
}

/// 尽力写（写不进去只提醒一次：手动赔率照常生效，只是重启后没写 at 的条目按文件保存时间算）。
fn write_first_seen(path: &Path, seen: &BTreeMap<String, DateTime<Utc>>, warned: &mut bool) {
    let tmp = path.with_extension("json.tmp");
    let result = serde_json::to_string(seen)
        .map_err(std::io::Error::other)
        .and_then(|t| std::fs::write(&tmp, t))
        .and_then(|()| std::fs::rename(&tmp, path));
    if let Err(e) = result
        && !*warned
    {
        *warned = true;
        warn!(path = %path.display(), "写不进记录文件（没写 at 的赔率第一次出现的时间），重启后这些条目按文件保存时间算：{e}");
    }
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
    // 上次加载的内容（哈希）：修改时间只到秒、同一秒里改了价格而长度没变时，光看修改时间和大小
    // 发现不了
    let mut last_hash: Option<u64> = None;
    let seen_path = first_seen_path(&path);
    let mut seen_warned = false;
    let mut state = ManualState {
        first_seen: read_first_seen(&seen_path),
        ..ManualState::default()
    };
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
        if Some(st) == last
            && std::fs::read_to_string(&path)
                .ok()
                .is_none_or(|t| Some(content_hash(&t)) == last_hash)
        {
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
        last_hash = Some(content_hash(&text));
        let seen_before = state.first_seen.clone();
        match state.load(&text, st.0.into(), Utc::now(), &names) {
            Ok(Loaded {
                changed,
                removed,
                notes,
            }) => {
                if state.first_seen != seen_before {
                    write_first_seen(&seen_path, &state.first_seen, &mut seen_warned);
                }
                for n in notes {
                    warn!(path = %path.display(), "{n}");
                }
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
        let p = parse(text, saved, saved, &names()).unwrap();
        assert!(p.notes.is_empty());
        let q = &p.quotes["m1"];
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
        assert!(!msg.contains("  "), "提示里不该有一长串空格：{msg}");
        // 带时区写法：北京时间 20:00 = UTC 12:00
        let right = "[[quote]]\nmarket = \"m1\"\nbookmaker = \"p\"\nodds = [1.5, 2.6]\nat = \"2026-12-05T20:00:00+08:00\"";
        let p = parse(right, now, now, &names()).unwrap();
        assert_eq!(p.quotes["m1"][0].as_of, now);
        // 60 秒以内的时钟误差可以接受，但读数时间不晚于保存时间（不能来自未来）
        let skew = "[[quote]]\nmarket = \"m1\"\nbookmaker = \"p\"\nodds = [1.5, 2.6]\nat = \"2026-12-05T12:00:30Z\"";
        assert_eq!(
            parse(skew, now, now, &names()).unwrap().quotes["m1"][0].as_of,
            now
        );
    }

    fn names2() -> HashMap<MarketId, MarketNames> {
        let mut n = names();
        n.insert(
            "m2".into(),
            MarketNames {
                a: "A".into(),
                b: "B".into(),
            },
        );
        n
    }

    fn ts(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }

    #[test]
    fn reading_time_rounded_up_a_little_loads_right_away_as_of_the_save() {
        // 14:28:29 保存，at 往后凑整写成 14:30:00（晚 91 秒）。以前整份拒收，而且文件不再变化
        // 就再也不读：过了一会儿它已经“合法”，新赔率却一直不生效
        let mtime = ts("2026-12-05T14:28:29Z");
        let now = mtime + chrono::Duration::seconds(1);
        let text = "[[quote]]\nmarket = \"m1\"\nbookmaker = \"p\"\nodds = [1.5, 2.6]\nat = \"2026-12-05T14:30:00Z\"";
        let mut st = ManualState::default();
        let got = st.load(text, mtime, now, &names()).unwrap();
        assert_eq!(got.changed.len(), 1, "新赔率要立刻生效");
        let q = &got.changed[0].1[0];
        assert_eq!(q.odds, vec![1.5, 2.6]);
        assert_eq!(q.as_of, mtime, "读数不可能晚于写进文件的时刻：按保存时间算");
        assert_eq!(got.notes.len(), 1);
        assert!(got.notes[0].contains("晚 2 分钟"), "{:?}", got.notes);
        // 10 分钟以内都这样处理；再晚就是时区写错了
        let edge = text.replace("14:30:00Z", "14:38:29Z");
        assert!(parse(&edge, mtime, now, &names()).is_ok());
        let far = text.replace("14:30:00Z", "14:38:30Z");
        assert!(parse(&far, mtime, now, &names()).is_err());
    }

    #[test]
    fn rounded_up_reading_time_never_becomes_a_fresher_reading_later() {
        // 14:21 保存 m1，at 往后凑整写成 14:30：按 14:21 算
        let v1 = "[[quote]]\nmarket = \"m1\"\nbookmaker = \"p\"\nodds = [1.5, 2.6]\nat = \"2026-12-05T14:30:00Z\"\n\n[[quote]]\nmarket = \"m2\"\nbookmaker = \"p\"\nodds = [1.9, 1.9]\n";
        let saved = ts("2026-12-05T14:21:00Z");
        let mut st = ManualState::default();
        let got = st.load(v1, saved, saved, &names2()).unwrap();
        let m1 = |l: &Loaded| {
            l.changed
                .iter()
                .find(|(m, _)| m == "m1")
                .map(|(_, q)| q[0].as_of)
        };
        assert_eq!(m1(&got), Some(saved));
        // 14:31 只改了 m2 再保存：14:30 已经过去，但 m1 不能因此按 14:30 重新推一次
        // （以前会：赔率其实是 14:21 之前读的，锚却显得新了 9 分钟）
        let resaved = ts("2026-12-05T14:31:00Z");
        let v2 = v1.replace("odds = [1.9, 1.9]", "odds = [1.8, 2.0]");
        let got = st.load(&v2, resaved, resaved, &names2()).unwrap();
        assert_eq!(
            got.changed
                .iter()
                .map(|(m, _)| m.as_str())
                .collect::<Vec<_>>(),
            vec!["m2"]
        );
        // 文件没再改过，程序在 14:35 重启：还是按保存时间 14:21 算
        let mut fresh = ManualState::default();
        let got = fresh
            .load(v1, saved, ts("2026-12-05T14:35:00Z"), &names2())
            .unwrap();
        assert_eq!(m1(&got), Some(saved));
    }

    #[test]
    fn time_zone_mistake_never_turns_into_a_fresh_reading_later() {
        // 北京时间 20:00 写成了 Z：整份拒收。之后同一份文件（没重新保存）不管什么时候再读——
        // 包括 20:00 已经过去以后重启——都不能变成“刚读的赔率”：那时读数已经是 8 小时前的了
        let saved = ts("2026-12-05T12:00:00Z");
        let text = "[[quote]]\nmarket = \"m1\"\nbookmaker = \"p\"\nodds = [1.5, 2.6]\nat = \"2026-12-05T20:00:00Z\"";
        let mut st = ManualState::default();
        for hours in [0, 7, 8, 9] {
            let now = saved + chrono::Duration::hours(hours) + chrono::Duration::minutes(5);
            let e = st.load(text, saved, now, &names()).unwrap_err();
            assert!(format!("{e:#}").contains("北京时间"), "{e:#}");
        }
        // 拒收不动已有的记录：上一版还在
        let ok = "[[quote]]\nmarket = \"m1\"\nbookmaker = \"p\"\nodds = [1.4, 2.9]";
        assert_eq!(
            st.load(ok, saved, saved, &names()).unwrap().changed.len(),
            1
        );
        assert!(st.load(text, saved, saved, &names()).is_err());
        assert!(
            st.load(ok, saved, saved, &names())
                .unwrap()
                .changed
                .is_empty()
        );
    }

    #[test]
    fn file_time_from_the_future_does_not_date_entries_without_at() {
        // 上传时保留了本机的修改时间，而本机的钟快了一小时：修改时间不可信，没写 at 的条目
        // 确定不了读数时间，跳过（以前要么当成一小时后才读的、要么重启时按重启时刻算，都显得太新）。
        // 写了 at 的照常用
        let now = ts("2026-12-05T12:00:00Z");
        let mtime = now + chrono::Duration::hours(1);
        let text = "[[quote]]\nmarket = \"m1\"\nbookmaker = \"p\"\nodds = [1.5, 2.6]\n\n[[quote]]\nmarket = \"m1\"\nbookmaker = \"q\"\nodds = [1.5, 2.6]\nat = \"2026-12-05T11:55:00Z\"\n\n[[quote]]\nmarket = \"m2\"\nbookmaker = \"p\"\nodds = [1.9, 1.9]\n";
        for later in [0, 40] {
            let now = now + chrono::Duration::minutes(later);
            let p = parse(text, mtime, now, &names2()).unwrap();
            let m1 = &p.quotes["m1"];
            assert_eq!(m1.len(), 1, "{m1:?}");
            assert_eq!(m1[0].bookmaker, "q");
            assert_eq!(m1[0].as_of, ts("2026-12-05T11:55:00Z"));
            assert!(!p.quotes.contains_key("m2"), "m2 只有没写 at 的条目");
            assert_eq!(p.notes.len(), 1);
            assert!(
                p.notes[0].contains("2 条") && p.notes[0].contains("at"),
                "{:?}",
                p.notes
            );
        }
        // 晚一分钟以内（时钟误差）：照常，按现在算
        let close = now + chrono::Duration::seconds(30);
        let p = parse(text, close, now, &names2()).unwrap();
        assert_eq!(p.quotes["m2"][0].as_of, now);
        assert!(p.notes.is_empty());
    }

    #[test]
    fn disabled_market_entries_do_not_break_the_file() {
        let now: DateTime<Utc> = "2026-12-05T12:00:00Z".parse().unwrap();
        // 已停用（不在启用列表里）的比赛还留在文件里：跳过它，其他比赛照常加载
        let text = "[[quote]]\nmarket = \"done-yesterday\"\nbookmaker = \"p\"\nodds = { \"OldA\" = 1.5, \"OldB\" = 2.6 }\n\n[[quote]]\nmarket = \"m1\"\nbookmaker = \"p\"\nodds = [1.5, 2.6]";
        let p = parse(text, now, now, &names()).unwrap();
        assert_eq!(p.quotes.len(), 1);
        assert!(p.quotes.contains_key("m1"));
        assert_eq!(p.notes.len(), 1);
        assert!(p.notes[0].contains("done-yesterday"));
    }

    #[test]
    fn only_changed_markets_are_pushed() {
        let t1 = ts("2026-12-05T14:10:00Z");
        let t2 = ts("2026-12-05T14:20:00Z");
        let names = names2();
        let v1 = "[[quote]]\nmarket = \"m1\"\nbookmaker = \"pinnacle\"\nodds = [1.22, 4.60]\n\n[[quote]]\nmarket = \"m2\"\nbookmaker = \"pinnacle\"\nodds = [1.9, 1.9]\n";
        let mut st = ManualState::default();
        let got = st.load(v1, t1, t1, &names).unwrap();
        assert_eq!(got.changed.len(), 2);
        assert!(got.removed.is_empty());
        // 只改了 m2，重新保存：m1 没写 at，也不能被刷新成新的保存时间
        let v2 = v1.replace("odds = [1.9, 1.9]", "odds = [1.8, 2.0]");
        let got = st.load(&v2, t2, t2, &names).unwrap();
        assert_eq!(
            got.changed
                .iter()
                .map(|(m, _)| m.as_str())
                .collect::<Vec<_>>(),
            vec!["m2"]
        );
        // 删掉 m2
        let v3 = "[[quote]]\nmarket = \"m1\"\nbookmaker = \"pinnacle\"\nodds = [1.22, 4.60]\n";
        let got = st.load(v3, t2, t2, &names).unwrap();
        assert!(got.changed.is_empty());
        assert_eq!(got.removed, vec!["m2".to_string()]);
    }

    #[test]
    fn explicit_at_refresh_counts_even_when_other_quotes_have_none() {
        // 审计 P1-16：同一场里一条写了 at、一条没写；只把 at 往后改（确认赔率没变），也要推送
        let t1 = ts("2026-12-05T14:10:00Z");
        let t2 = ts("2026-12-05T14:20:00Z");
        let v1 = "[[quote]]\nmarket = \"m1\"\nbookmaker = \"pinnacle\"\nodds = [1.22, 4.60]\nat = \"2026-12-05T14:00:00Z\"\n\n[[quote]]\nmarket = \"m1\"\nbookmaker = \"ggbet\"\nodds = [1.25, 3.9]\n";
        let mut st = ManualState::default();
        assert_eq!(st.load(v1, t1, t1, &names()).unwrap().changed.len(), 1);
        let v2 = v1.replace("14:00:00Z", "14:15:00Z");
        let got = st.load(&v2, t2, t2, &names()).unwrap();
        assert_eq!(got.changed.len(), 1, "at 改了就要推送");
        // 只是重新保存（没写 at 的那条时间跟着变）：不推送
        let t3 = t2 + chrono::Duration::minutes(1);
        assert!(st.load(&v2, t3, t3, &names()).unwrap().changed.is_empty());
        // 文件被删：之前加载过的市场全部要撤
        assert_eq!(st.forget_all(), vec!["m1".to_string()]);
        assert!(st.forget_all().is_empty());
    }

    /// 同一场同一家公司写了两条：整份拒收（以前后面那条悄悄覆盖前面的）
    #[test]
    fn the_same_bookmaker_twice_in_one_match_is_refused() {
        let t = ts("2026-12-05T14:10:00Z");
        let text = "[[quote]]\nmarket = \"m1\"\nbookmaker = \"Pinnacle\"\nodds = [1.30, 3.80]\n\n[[quote]]\nmarket = \"m1\"\nbookmaker = \"pinnacle\"\nodds = [1.22, 4.60]\n";
        let err = format!("{:#}", parse(text, t, t, &names()).unwrap_err());
        assert!(err.contains("两次"), "{err}");
        // 不同比赛里的同一家公司没问题
        let ok = text.replace(
            "market = \"m1\"\nbookmaker = \"pinnacle\"",
            "market = \"m2\"\nbookmaker = \"pinnacle\"",
        );
        assert!(parse(&ok, t, t, &names2()).is_ok());
    }

    /// 没写 at 的条目按第一次见到它的时间算：同一场别的公司变了（整场重新推送）、或者程序
    /// 重启后重新读（带着记录），它都不会显得更新；赔率改了才是新读数
    #[test]
    fn an_undated_entry_keeps_the_time_it_was_first_seen() {
        let t1 = ts("2026-12-05T14:00:00Z");
        let v1 = "[[quote]]\nmarket = \"m1\"\nbookmaker = \"p\"\nodds = [1.5, 2.6]\nat = \"2026-12-05T14:00:00Z\"\n\n[[quote]]\nmarket = \"m1\"\nbookmaker = \"q\"\nodds = [1.55, 2.5]\n";
        let mut st = ManualState::default();
        st.load(v1, t1, t1, &names()).unwrap();
        // 26 分钟后只改了 p：m1 整场重新推送，q 还是 14:00 读的
        let t2 = t1 + chrono::Duration::minutes(26);
        let v2 = v1
            .replace("[1.5, 2.6]", "[1.6, 2.4]")
            .replace("14:00:00Z\"", "14:26:00Z\"");
        let got = st.load(&v2, t2, t2, &names()).unwrap();
        let q_at = |l: &Loaded| {
            l.changed[0]
                .1
                .iter()
                .find(|q| q.bookmaker == "q")
                .map(|q| q.as_of)
        };
        assert_eq!(q_at(&got), Some(t1), "没写 at 的旧赔率被当成新读的");
        // 重启（带着记录）：还是 14:00
        let mut restarted = ManualState {
            first_seen: st.first_seen.clone(),
            ..ManualState::default()
        };
        let got = restarted.load(&v2, t2, t2, &names()).unwrap();
        assert_eq!(q_at(&got), Some(t1));
        // q 的赔率改了：新读数，按这次保存的时间
        let t3 = t2 + chrono::Duration::minutes(1);
        let v3 = v2.replace("[1.55, 2.5]", "[1.5, 2.6]");
        let got = restarted.load(&v3, t3, t3, &names()).unwrap();
        assert_eq!(q_at(&got), Some(t3));
        assert_eq!(restarted.first_seen.len(), 1, "旧赔率的记录要清掉");
    }

    /// 同一秒里改了价格、文件长度也没变（修改时间只到秒）：照样重新加载
    #[tokio::test]
    async fn an_edit_within_the_same_second_and_length_is_picked_up() {
        let dir = std::env::temp_dir().join(format!(
            "prematch-manual-{}-{}",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("manual.toml");
        let fixed = SystemTime::now() - std::time::Duration::from_secs(5);
        let write = |odds: &str| {
            let text = format!(
                "[[quote]]\nmarket = \"m1\"\nbookmaker = \"p\"\nodds = {odds}\nat = \"2026-12-05T14:00:00Z\"\n"
            );
            std::fs::write(&path, text).unwrap();
            let f = std::fs::File::options().write(true).open(&path).unwrap();
            f.set_modified(fixed).unwrap();
        };
        write("[1.50, 2.60]");
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(run(
            path.to_string_lossy().to_string(),
            std::time::Duration::from_millis(100),
            names(),
            tx,
        ));
        let first_odds = |ev: Event| match ev {
            Event::Odds { quotes, .. } => Some(quotes[0].odds[0]),
            _ => None,
        };
        let deadline = std::time::Duration::from_secs(3);
        let got = tokio::time::timeout(deadline, async {
            loop {
                if let Some(o) = rx.recv().await.and_then(first_odds) {
                    return o;
                }
            }
        })
        .await
        .expect("第一版没有加载");
        assert!((got - 1.5).abs() < 1e-9);
        write("[1.60, 2.60]");
        let got = tokio::time::timeout(deadline, async {
            loop {
                if let Some(o) = rx.recv().await.and_then(first_odds) {
                    return o;
                }
            }
        })
        .await
        .expect("同一秒、同样长度的修改没有被发现");
        assert!((got - 1.6).abs() < 1e-9);
        task.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
