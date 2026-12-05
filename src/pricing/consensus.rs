//! 多家博彩公司 → 一个公允概率。
//!
//! 和“每家去水后取中位数”相比，这里改了三件事：
//! 1. **锐庄为锚**：只要有新鲜的锚（Pinnacle、Betfair 交易所等），公允价只用锚计算；
//!    软庄（高水、调价慢）只用来做偏离校验，不参与定价，避免两家滞后软庄把中位数拖偏。
//! 2. **按权重而不是等权**：权重 = 公司权重 × 新鲜度衰减 × 1/(抽水 + 1%)。
//! 3. **输出不确定度**：离散度（dispersion）、是否有锚、用了几家，交给报价层加宽价差。
//!    只有一家来源时离散度无法估计，用 `single_source_dispersion` 兜底。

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
    /// 这条报价“确认有效”的时间（as-of）。由数据源层计算：
    /// API 源 = 抓取时间 − 源本身的刷新延迟；手动录入 = 录入时间。
    pub as_of: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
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
    pub books: Vec<BookFair>,
}

pub fn consensus(
    quotes: &[BookQuote],
    cfg: &ConsensusConfig,
    now: DateTime<Utc>,
) -> Option<FairValue> {
    let mut books: Vec<BookFair> = Vec::with_capacity(quotes.len());
    for q in quotes {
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
            note: None,
        };
        match devig(&q.odds, cfg.method) {
            Err(e) => bf.note = Some(format!("去水失败: {e}")),
            Ok(d) => {
                bf.p = d.probs[0];
                bf.margin = d.margin;
                if d.margin > cfg.max_margin {
                    bf.note = Some(format!("抽水 {:.1}% 超过上限", d.margin * 100.0));
                } else if d.margin < cfg.min_margin {
                    bf.note = Some(format!("负抽水 {:.2}%，疑似一边价格过期", d.margin * 100.0));
                } else if age_secs > cfg.max_age_secs {
                    bf.note = Some(format!("报价过旧 {age_secs:.0}s"));
                } else {
                    let w_book = cfg.weights.get(&key).copied().unwrap_or(cfg.default_weight);
                    let freshness = 0.5_f64.powf(age_secs / cfg.half_life_secs.max(1.0));
                    let margin_factor = 1.0 / (d.margin.max(0.0) + 0.01);
                    bf.weight = w_book * freshness * margin_factor;
                    bf.used = bf.weight > 0.0;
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
    // 非锚公司在有锚时只做校验，不参与定价
    let pricing: Vec<&BookFair> = books
        .iter()
        .filter(|b| b.used && (!has_anchor || b.anchor))
        .collect();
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
    let as_of = quotes
        .iter()
        .zip(books.iter())
        .filter(|(_, b)| b.used && (!has_anchor || b.anchor))
        .map(|(q, _)| q.as_of)
        .max()?;

    Some(FairValue {
        p,
        anchored: has_anchor,
        n_used,
        dispersion,
        as_of,
        books,
    })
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
        let fv = consensus(&quotes, &cfg, now).unwrap();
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
        let fv = consensus(&quotes, &cfg, now).unwrap();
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
        assert!(consensus(&quotes, &cfg, now).is_none());
    }

    #[test]
    fn as_of_is_latest_used_quote() {
        let now = Utc::now();
        let cfg = ConsensusConfig::default();
        let quotes = vec![
            q("pinnacle", 1.9, 1.95, 120, now),
            q("betfair_ex_eu", 1.92, 1.98, 30, now),
        ];
        let fv = consensus(&quotes, &cfg, now).unwrap();
        assert_eq!(fv.n_used, 2);
        assert_eq!(fv.as_of, now - Duration::seconds(30));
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
