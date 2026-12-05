//! 手动赔率文件：从比价网站（HLTV / OddsPortal / Esports Insider 等）读数后写进 TOML，保存即生效。
//!
//! ```toml
//! [[quote]]
//! market = "cs2-one6-mouz-2026-12-05"   # 对应配置里 [[markets]] 的 id
//! bookmaker = "pinnacle"
//! odds = [1.22, 4.60]                   # 顺序 = [outcome_a, outcome_b]（有平局再加第三个）
//! at = "2026-12-05T14:05:00Z"           # 读数时间；省略则用文件保存时间
//! ```
//!
//! 注意：手动录入的锚老化得很快（引擎按阶段要求锚的新鲜度：正常 30 分钟、临近开赛 5 分钟），
//! 不更新就会自动撤单——这是故意的，没人盯着的时候不应该继续挂单。

use crate::engine::Event;
use crate::pricing::consensus::BookQuote;
use crate::types::MarketId;
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::Path;
use std::time::SystemTime;
use tokio::sync::mpsc::UnboundedSender;
use tracing::{info, warn};

#[derive(Debug, Deserialize)]
struct ManualFile {
    #[serde(default)]
    quote: Vec<ManualQuote>,
}

#[derive(Debug, Deserialize)]
struct ManualQuote {
    market: String,
    bookmaker: String,
    odds: Vec<f64>,
    #[serde(default)]
    at: Option<DateTime<Utc>>,
}

pub fn parse(text: &str, saved_at: DateTime<Utc>) -> Result<BTreeMap<MarketId, Vec<BookQuote>>> {
    let f: ManualFile = toml::from_str(text).context("解析手动赔率文件")?;
    let mut out: BTreeMap<MarketId, Vec<BookQuote>> = BTreeMap::new();
    for q in f.quote {
        out.entry(q.market).or_default().push(BookQuote {
            bookmaker: q.bookmaker.to_lowercase(),
            odds: q.odds,
            as_of: q.at.unwrap_or(saved_at),
        });
    }
    Ok(out)
}

fn mtime(path: &Path) -> Option<SystemTime> {
    std::fs::metadata(path).and_then(|m| m.modified()).ok()
}

pub async fn run(path: String, every: std::time::Duration, ev_tx: UnboundedSender<Event>) {
    let path = std::path::PathBuf::from(path);
    let mut last: Option<SystemTime> = None;
    let mut tick = tokio::time::interval(every);
    loop {
        tick.tick().await;
        let Some(m) = mtime(&path) else {
            if last.is_none() {
                warn!(path = %path.display(), "手动赔率文件不存在，等待创建");
                last = Some(SystemTime::UNIX_EPOCH);
            }
            continue;
        };
        if Some(m) == last {
            continue;
        }
        last = Some(m);
        let saved_at: DateTime<Utc> = m.into();
        match std::fs::read_to_string(&path)
            .context("读取文件")
            .and_then(|t| parse(&t, saved_at))
        {
            Ok(map) => {
                info!(path = %path.display(), markets = map.len(), "手动赔率已重新加载");
                for (market, quotes) in map {
                    if ev_tx.send(Event::Odds { market, quotes }).is_err() {
                        return;
                    }
                }
            }
            Err(e) => warn!("手动赔率文件有误，保留上一版：{e:#}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
odds = [1.22, 4.00]
"#;
        let map = parse(text, saved).unwrap();
        let q = &map["m1"];
        assert_eq!(q.len(), 2);
        assert_eq!(q[0].bookmaker, "pinnacle");
        assert_eq!(
            q[0].as_of,
            "2026-12-05T14:05:00Z".parse::<DateTime<Utc>>().unwrap()
        );
        assert_eq!(q[1].as_of, saved);
        assert!(parse("[[quote]]\nmarket = 1", saved).is_err());
    }
}
