//! 多家博彩公司 → 一个公允概率。
//!
//! 和“每家去水后取中位数”相比，这里改了三件事：
//! 1. **锐庄为锚**：只要有新鲜的锚（Pinnacle、Betfair 交易所等），公允价只用锚计算；
//!    软庄（高水、调价慢）只用来做偏离校验，不参与定价，避免两家滞后软庄把中位数拖偏。
//! 2. **按权重而不是等权**：权重 = 公司权重 × 新鲜度衰减 × 1/(抽水 + 1%)。
//! 3. **输出不确定度**：离散度（dispersion）、是否有锚、用了几家，交给报价层加宽价差。
//!    只有一家来源时离散度无法估计，用 `single_source_dispersion` 兜底。
//!
//! 三路盘（含平局）必须声明平局怎么结算（[`DrawRule`]），否则不参与定价：
//! 引擎是二元的（A token + B token = 1），直接拿三路里的 P(A) 去给“B token = 1 − P(A)”
//! 定价，只有在 B token 实际等于“A 没赢”时才成立。

use super::devig::{DevigMethod, devig};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// 单家公司对同一场、同一盘口（整场胜负）的报价。
/// `odds` 必须已按我们的结果顺序排好：[A, B] 或 [A, B, 平局]。
#[derive(Debug, Clone, PartialEq)]
pub struct BookQuote {
    pub bookmaker: String,
    pub odds: Vec<f64>,
    /// 这条报价被确认有效的时间。The Odds API 用盘口级 `last_update`
    /// （官方定义：最后一次看到该公司这个盘口的时间；盘口暂停/关闭后不再前进）；
    /// 手动录入用录入时间。
    pub as_of: DateTime<Utc>,
    /// 数据来源（"odds_api" / "manual"），用于来源失效时只清掉该来源的报价。
    pub source: String,
}

/// 三路盘里平局时，我们挂单的二元市场怎么结算。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DrawRule {
    /// B token = “A 没赢”（平局时 A token 归零）：P(A token) = P(A)
    NotA,
    /// 平局时两个 token 各兑付 0.5：P(A token) = P(A) + P(平)/2
    Split,
    /// 平局时市场作废、按成本退款：P(A token) = P(A) / (P(A) + P(B))
    Void,
}

/// 去水后的多路概率 → A token 的公允概率。三路盘没有平局规则时返回 None。
pub fn binary_prob(probs: &[f64], rule: Option<DrawRule>) -> Option<f64> {
    match (probs.len(), rule) {
        (2, _) => Some(probs[0]),
        (3, Some(DrawRule::NotA)) => Some(probs[0]),
        (3, Some(DrawRule::Split)) => Some(probs[0] + probs[2] / 2.0),
        (3, Some(DrawRule::Void)) => {
            let s = probs[0] + probs[1];
            (s > 0.0).then(|| probs[0] / s)
        }
        _ => None,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ConsensusConfig {
    pub method: DevigMethod,
    /// 抽水上限：超过的公司直接丢弃。
    pub max_margin: f64,
    /// 抽水下限：负抽水基本意味着某一边价格过期或抓错。
    pub min_margin: f64,
    /// 报价年龄上限（秒），超过直接丢弃。
    pub max_age_secs: f64,
    /// 新鲜度权重半衰期（秒）。
    pub half_life_secs: f64,
    /// 锐庄锚（公司 key，小写）。
    pub anchors: Vec<String>,
    /// 公司权重（公司 key → 权重）。
    pub weights: HashMap<String, f64>,
    pub default_weight: f64,
    /// 偏离公允价超过此值的公司不参与定价和离散度（疑似滞后）。
    pub outlier_threshold: f64,
    /// 只有一家来源时使用的离散度。
    pub single_source_dispersion: f64,
}

impl Default for ConsensusConfig {
    fn default() -> Self {
        let mut weights = HashMap::new();
        weights.insert("pinnacle".to_string(), 5.0);
        weights.insert("betfair_ex_eu".to_string(), 4.0);
        weights.insert("betfair_ex_uk".to_string(), 4.0);
        Self {
            method: DevigMethod::Power,
            max_margin: 0.10,
            min_margin: -0.002,
            max_age_secs: 6.0 * 3600.0,
            half_life_secs: 600.0,
            anchors: vec![
                "pinnacle".into(),
                "betfair_ex_eu".into(),
                "betfair_ex_uk".into(),
            ],
            weights,
            default_weight: 1.0,
            outlier_threshold: 0.04,
            single_source_dispersion: 0.01,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct BookFair {
    pub bookmaker: String,
    /// A 结果的去水概率（无效时为 NaN）。
    pub p: f64,
    pub margin: f64,
    pub age_secs: f64,
    pub weight: f64,
    pub anchor: bool,
    pub used: bool,
    /// 参与了定价（有锚时只有锚参与定价，软庄只做校验）。
    pub priced: bool,
    pub note: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct FairValue {
    /// A 结果的公允概率。
    pub p: f64,
    /// 是否来自锐庄锚。
    pub anchored: bool,
    /// 参与定价的公司数。
    pub n_used: usize,
    /// 参与定价公司的加权标准差（概率单位）。
    pub dispersion: f64,
    /// 参与定价的报价里最新的 as-of。
    pub as_of: DateTime<Utc>,
    /// 参与定价的报价的赔率指纹：赔率没变时指纹不变（`last_update` 前进不算变化）。
    pub fingerprint: u64,
    pub books: Vec<BookFair>,
}

/// 同一家公司只保留最新的一条（多个来源或乱序到达时去重）。
pub fn latest_per_bookmaker(quotes: &[BookQuote]) -> Vec<BookQuote> {
    let mut by: HashMap<String, BookQuote> = HashMap::new();
    for q in quotes {
        let key = q.bookmaker.to_lowercase();
        match by.get(&key) {
            Some(existing) if existing.as_of >= q.as_of => {}
            _ => {
                by.insert(key, q.clone());
            }
        }
    }
    let mut out: Vec<BookQuote> = by.into_values().collect();
    out.sort_by(|a, b| a.bookmaker.cmp(&b.bookmaker));
    out
}

pub fn consensus(
    quotes: &[BookQuote],
    cfg: &ConsensusConfig,
    now: DateTime<Utc>,
    draw_rule: Option<DrawRule>,
) -> Option<FairValue> {
    let quotes = latest_per_bookmaker(quotes);
    let mut books: Vec<BookFair> = Vec::with_capacity(quotes.len());
    for q in &quotes {
        let key = q.bookmaker.to_lowercase();
        let anchor = cfg.anchors.iter().any(|a| a.eq_ignore_ascii_case(&key));
        let age_secs = ((now - q.as_of).num_milliseconds() as f64 / 1000.0).max(0.0);
        let mut bf = BookFair {
            bookmaker: key.clone(),
            p: f64::NAN,
            margin: f64::NAN,
            age_secs,
            weight: 0.0,
            anchor,
            used: false,
            priced: false,
            note: None,
        };
        match devig(&q.odds, cfg.method) {
            Err(e) => bf.note = Some(format!("去水失败: {e}")),
            Ok(d) => {
                bf.margin = d.margin;
                match binary_prob(&d.probs, draw_rule) {
                    None => bf.note = Some("三路赔率需要在市场配置里指定 draw_rule".into()),
                    Some(p) if d.margin > cfg.max_margin => {
                        bf.p = p;
                        bf.note = Some(format!("抽水 {:.1}% 超过上限", d.margin * 100.0));
                    }
                    Some(p) if d.margin < cfg.min_margin => {
                        bf.p = p;
                        bf.note =
                            Some(format!("负抽水 {:.2}%，疑似一边价格过期", d.margin * 100.0));
                    }
                    Some(p) if age_secs > cfg.max_age_secs => {
                        bf.p = p;
                        bf.note = Some(format!("报价过旧 {age_secs:.0}s"));
                    }
                    Some(p) => {
                        bf.p = p;
                        let w_book = cfg.weights.get(&key).copied().unwrap_or(cfg.default_weight);
                        let freshness = 0.5_f64.powf(age_secs / cfg.half_life_secs.max(1.0));
                        let margin_factor = 1.0 / (d.margin.max(0.0) + 0.01);
                        bf.weight = w_book * freshness * margin_factor;
                        bf.used = bf.weight > 0.0;
                    }
                }
            }
        }
        books.push(bf);
    }

    let has_anchor = books.iter().any(|b| b.used && b.anchor);
    // 第一步：初始公允价（有锚只用锚，加权平均；无锚用全部，加权中位数）
    let initial = if has_anchor {
        weighted_mean(
            books
                .iter()
                .filter(|b| b.used && b.anchor)
                .map(|b| (b.p, b.weight)),
        )?
    } else {
        weighted_median(books.iter().filter(|b| b.used).map(|b| (b.p, b.weight)))?
    };

    // 第二步：剔除偏离过大的公司（锚之间互相偏离太大时也剔除，避免单个坏锚）
    for b in books.iter_mut().filter(|b| b.used) {
        if (b.p - initial).abs() > cfg.outlier_threshold {
            b.used = false;
            b.note = Some(format!(
                "偏离公允价 {:+.1}¢，疑似滞后/异常",
                (b.p - initial) * 100.0
            ));
        }
    }
    for b in books.iter_mut() {
        b.priced = b.used && (!has_anchor || b.anchor);
    }
    let pricing: Vec<&BookFair> = books.iter().filter(|b| b.priced).collect();
    let p = if has_anchor {
        weighted_mean(pricing.iter().map(|b| (b.p, b.weight)))?
    } else {
        weighted_median(pricing.iter().map(|b| (b.p, b.weight)))?
    };
    let n_used = pricing.len();
    let dispersion = if n_used >= 2 {
        weighted_std(pricing.iter().map(|b| (b.p, b.weight)), p)
    } else {
        cfg.single_source_dispersion
    };
    let priced_quotes: Vec<&BookQuote> = quotes
        .iter()
        .zip(books.iter())
        .filter(|(_, b)| b.priced)
        .map(|(q, _)| q)
        .collect();
    let as_of = priced_quotes.iter().map(|q| q.as_of).max()?;
    let fingerprint = odds_fingerprint(priced_quotes.iter().copied());

    Some(FairValue {
        p,
        anchored: has_anchor,
        n_used,
        dispersion,
        as_of,
        fingerprint,
        books,
    })
}

/// 赔率指纹：公司名 + 赔率（精确到 1e-4）。用来判断“锚是不是真的变了”。
/// 赔率指纹。用 FNV-1a 自己算（不用 `DefaultHasher`：它的算法不保证跨 Rust 版本稳定，
/// 指纹会存进状态文件，重启后要和新算的比对）。
pub fn odds_fingerprint<'a>(quotes: impl Iterator<Item = &'a BookQuote>) -> u64 {
    let mut items: Vec<(String, Vec<i64>)> = quotes
        .map(|q| {
            (
                q.bookmaker.to_lowercase(),
                q.odds
                    .iter()
                    .map(|o| (o * 10_000.0).round() as i64)
                    .collect(),
            )
        })
        .collect();
    items.sort();
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut eat = |bytes: &[u8]| {
        for b in bytes {
            h ^= u64::from(*b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
    };
    for (book, odds) in &items {
        eat(&(book.len() as u64).to_le_bytes());
        eat(book.as_bytes());
        eat(&(odds.len() as u64).to_le_bytes());
        for o in odds {
            eat(&o.to_le_bytes());
        }
    }
    h
}

fn weighted_mean(items: impl Iterator<Item = (f64, f64)>) -> Option<f64> {
    let (mut sw, mut swx) = (0.0, 0.0);
    for (x, w) in items {
        sw += w;
        swx += w * x;
    }
    (sw > 0.0).then(|| swx / sw)
}

fn weighted_median(items: impl Iterator<Item = (f64, f64)>) -> Option<f64> {
    let mut v: Vec<(f64, f64)> = items.filter(|(x, w)| x.is_finite() && *w > 0.0).collect();
    if v.is_empty() {
        return None;
    }
    v.sort_by(|a, b| a.0.total_cmp(&b.0));
    let total: f64 = v.iter().map(|(_, w)| w).sum();
    let mut acc = 0.0;
    for (i, (x, w)) in v.iter().enumerate() {
        acc += w;
        if (acc - total / 2.0).abs() < 1e-12 {
            // 恰好落在两点之间：取平均
            return Some(0.5 * (x + v.get(i + 1).map_or(*x, |n| n.0)));
        }
        if acc > total / 2.0 {
            return Some(*x);
        }
    }
    v.last().map(|(x, _)| *x)
}

fn weighted_std(items: impl Iterator<Item = (f64, f64)>, mean: f64) -> f64 {
    let (mut sw, mut sv) = (0.0, 0.0);
    for (x, w) in items {
        sw += w;
        sv += w * (x - mean) * (x - mean);
    }
    if sw > 0.0 { (sv / sw).sqrt() } else { 0.0 }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    fn q(book: &str, a: f64, b: f64, age_secs: i64, now: DateTime<Utc>) -> BookQuote {
        BookQuote {
            bookmaker: book.into(),
            odds: vec![a, b],
            as_of: now - Duration::seconds(age_secs),
            source: "test".into(),
        }
    }

    #[test]
    fn anchor_dominates_soft_books() {
        let now = Utc::now();
        let cfg = ConsensusConfig::default();
        // Pinnacle 说 A≈80%，两家滞后软庄说 A≈77%
        let quotes = vec![
            q("pinnacle", 1.22, 4.60, 30, now),
            q("bet365", 1.25, 3.90, 30, now),
            q("ggbet", 1.25, 3.95, 30, now),
        ];
        let fv = consensus(&quotes, &cfg, now, None).unwrap();
        assert!(fv.anchored);
        assert_eq!(fv.n_used, 1);
        let pin = super::super::devig::devig(&[1.22, 4.60], DevigMethod::Power)
            .unwrap()
            .probs[0];
        assert!((fv.p - pin).abs() < 1e-12, "公允价应只来自锚");
        // 只有一家锚：离散度用兜底值
        assert!((fv.dispersion - cfg.single_source_dispersion).abs() < 1e-12);
    }

    #[test]
    fn weighted_median_without_anchor_and_outlier_rejection() {
        let now = Utc::now();
        let cfg = ConsensusConfig::default();
        let quotes = vec![
            q("book1", 2.00, 1.85, 10, now),
            q("book2", 2.02, 1.83, 10, now),
            q("book3", 1.98, 1.87, 10, now),
            q("broken", 3.50, 1.30, 10, now), // 明显错价
        ];
        let fv = consensus(&quotes, &cfg, now, None).unwrap();
        assert!(!fv.anchored);
        assert_eq!(fv.n_used, 3);
        let broken = fv.books.iter().find(|b| b.bookmaker == "broken").unwrap();
        assert!(!broken.used);
        assert!(fv.p > 0.47 && fv.p < 0.49, "{}", fv.p);
        assert!(fv.dispersion > 0.0 && fv.dispersion < 0.01);
    }

    #[test]
    fn filters_margin_and_age() {
        let now = Utc::now();
        let cfg = ConsensusConfig::default();
        let quotes = vec![
            q("highvig", 1.70, 1.70, 10, now),   // 抽水 17.6%
            q("arb", 2.10, 2.10, 10, now),       // 负抽水
            q("old", 1.90, 1.95, 7 * 3600, now), // 超过 6 小时
        ];
        assert!(consensus(&quotes, &cfg, now, None).is_none());
    }

    #[test]
    fn as_of_is_latest_used_quote_and_dedupes_bookmakers() {
        let now = Utc::now();
        let cfg = ConsensusConfig::default();
        let quotes = vec![
            q("pinnacle", 1.9, 1.95, 120, now),
            q("betfair_ex_eu", 1.92, 1.98, 30, now),
            // 同一家公司的旧报价（例如另一个来源/乱序到达）：只保留最新的
            q("pinnacle", 1.5, 2.8, 600, now),
        ];
        let fv = consensus(&quotes, &cfg, now, None).unwrap();
        assert_eq!(fv.n_used, 2);
        assert_eq!(fv.as_of, now - Duration::seconds(30));
        assert!(
            fv.p > 0.45 && fv.p < 0.55,
            "旧的 1.5/2.8 不应参与: {}",
            fv.p
        );
    }

    #[test]
    fn fingerprint_ignores_time_but_tracks_odds() {
        let now = Utc::now();
        let cfg = ConsensusConfig::default();
        let a = consensus(&[q("pinnacle", 1.9, 1.95, 300, now)], &cfg, now, None).unwrap();
        let b = consensus(&[q("pinnacle", 1.9, 1.95, 5, now)], &cfg, now, None).unwrap();
        let c = consensus(&[q("pinnacle", 1.88, 1.97, 5, now)], &cfg, now, None).unwrap();
        assert_eq!(
            a.fingerprint, b.fingerprint,
            "只有 last_update 前进，赔率没变"
        );
        assert_ne!(a.fingerprint, c.fingerprint);
        // 指纹写进状态文件：同样的赔率在任何版本、任何进程里都要得到同一个值
        assert_eq!(
            odds_fingerprint([q("pinnacle", 1.9, 1.95, 300, now)].iter()),
            0xa94c_e110_b62f_2a7d
        );
    }

    #[test]
    fn three_way_requires_draw_rule() {
        let now = Utc::now();
        let cfg = ConsensusConfig::default();
        let three = BookQuote {
            bookmaker: "pinnacle".into(),
            odds: vec![2.50, 3.40, 2.90],
            as_of: now,
            source: "test".into(),
        };
        assert!(consensus(std::slice::from_ref(&three), &cfg, now, None).is_none());
        let d = devig(&three.odds, DevigMethod::Power).unwrap().probs;
        let not_a = consensus(
            std::slice::from_ref(&three),
            &cfg,
            now,
            Some(DrawRule::NotA),
        )
        .unwrap();
        assert!((not_a.p - d[0]).abs() < 1e-12);
        let split = consensus(
            std::slice::from_ref(&three),
            &cfg,
            now,
            Some(DrawRule::Split),
        )
        .unwrap();
        assert!((split.p - (d[0] + d[2] / 2.0)).abs() < 1e-12);
        let void = consensus(
            std::slice::from_ref(&three),
            &cfg,
            now,
            Some(DrawRule::Void),
        )
        .unwrap();
        assert!((void.p - d[0] / (d[0] + d[1])).abs() < 1e-12);
    }

    #[test]
    fn median_helpers() {
        assert_eq!(
            weighted_median([(0.1, 1.0), (0.2, 1.0), (0.9, 1.0)].into_iter()),
            Some(0.2)
        );
        assert_eq!(
            weighted_median([(0.1, 1.0), (0.3, 1.0)].into_iter()),
            Some(0.2)
        );
        assert_eq!(
            weighted_median([(0.1, 5.0), (0.3, 1.0)].into_iter()),
            Some(0.1)
        );
        assert_eq!(weighted_median(std::iter::empty()), None);
    }
}
