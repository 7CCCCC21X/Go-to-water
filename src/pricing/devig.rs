//! 去水（devig）：把博彩公司的十进制赔率换算成“无水”概率。
//!
//! 支持 2 路和多路（例如 BO2 有平局的 3 路盘）。
//!
//! 同一组赔率，不同方法差别可以很大。以 4.00 / 1.22（总水约 7%）为例，冷门一侧：
//! - 比例（multiplicative）：23.37%
//! - 加法（additive）= Shin：21.52%（二路盘时两者在数学上完全等价）
//! - 幂（power）：20.39%
//!
//! 冷门背着更多的水（favorite-longshot bias），所以比例去水通常高估冷门。
//! 但 power 和 Shin 之间也还差 1 个多点。选哪个应该用你自己的历史数据
//! （去水价 vs 实际赛果的 log-loss）按项目校准，不要凭感觉定。

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum DevigMethod {
    /// 比例去水：p_i = q_i / Σq。假设各结果抽水相同，会高估冷门。
    Multiplicative,
    /// 加法去水：p_i = q_i − (Σq − 1)/n。二路盘时与 Shin 完全相同。
    Additive,
    /// 幂去水：解 Σ q_i^k = 1，p_i = q_i^k。冷门承担更多抽水。
    Power,
    /// Shin 模型：假设有比例为 z 的“内幕资金”，解出 z 后得到概率。
    Shin,
    /// 赔率比法（Cheung）：p_i = q_i / (c + q_i − c·q_i)。
    OddsRatio,
}

impl DevigMethod {
    pub const ALL: [DevigMethod; 5] = [
        DevigMethod::Multiplicative,
        DevigMethod::Additive,
        DevigMethod::Shin,
        DevigMethod::OddsRatio,
        DevigMethod::Power,
    ];

    pub fn name(self) -> &'static str {
        match self {
            DevigMethod::Multiplicative => "multiplicative",
            DevigMethod::Additive => "additive",
            DevigMethod::Power => "power",
            DevigMethod::Shin => "shin",
            DevigMethod::OddsRatio => "odds_ratio",
        }
    }
}

#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum DevigError {
    #[error("至少需要 2 个结果的赔率")]
    TooFewOutcomes,
    #[error("非法十进制赔率 {0}（必须是大于 1.0 的有限数）")]
    InvalidOdds(f64),
    #[error("加法去水得到非正概率（冷门赔率太高），请改用 power 或 shin")]
    NonPositive,
    #[error("求解器未收敛")]
    NoConvergence,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Devigged {
    /// 与输入赔率同顺序的无水概率，和为 1。
    pub probs: Vec<f64>,
    /// 抽水（overround）= Σ(1/odds) − 1。
    pub margin: f64,
    /// 方法参数：power 的 k、shin 的 z、odds_ratio 的 c；其他方法为 None。
    pub param: Option<f64>,
}

/// 十进制赔率 → 含水的隐含概率 1/odds。
pub fn implied(odds: &[f64]) -> Result<Vec<f64>, DevigError> {
    if odds.len() < 2 {
        return Err(DevigError::TooFewOutcomes);
    }
    odds.iter()
        .map(|&o| {
            if o.is_finite() && o > 1.0 {
                Ok(1.0 / o)
            } else {
                Err(DevigError::InvalidOdds(o))
            }
        })
        .collect()
}

pub fn overround(odds: &[f64]) -> Result<f64, DevigError> {
    Ok(implied(odds)?.iter().sum::<f64>() - 1.0)
}

pub fn devig(odds: &[f64], method: DevigMethod) -> Result<Devigged, DevigError> {
    let q = implied(odds)?;
    let s: f64 = q.iter().sum();
    let margin = s - 1.0;
    let n = q.len() as f64;

    // 没有抽水甚至倒挂（Σq ≤ 1）：各方法都退化，直接归一化。
    // 负抽水通常说明某一边价格过期，由上层（consensus 的 min_margin）决定是否丢弃。
    if s <= 1.0 + 1e-12 {
        return Ok(Devigged {
            probs: q.iter().map(|x| x / s).collect(),
            margin,
            param: None,
        });
    }

    let (probs, param): (Vec<f64>, Option<f64>) = match method {
        DevigMethod::Multiplicative => (q.iter().map(|x| x / s).collect(), None),
        DevigMethod::Additive => {
            let p: Vec<f64> = q.iter().map(|x| x - margin / n).collect();
            if p.iter().any(|&x| x <= 0.0) {
                return Err(DevigError::NonPositive);
            }
            (p, None)
        }
        DevigMethod::Power => {
            // f(k) = Σ q_i^k − 1 在 k 上单调递减，f(1) = Σq − 1 > 0
            let f = |k: f64| q.iter().map(|x| x.powf(k)).sum::<f64>() - 1.0;
            let k = solve_decreasing(f, 1.0)?;
            (q.iter().map(|x| x.powf(k)).collect(), Some(k))
        }
        DevigMethod::Shin => {
            let p_of = |z: f64| -> Vec<f64> {
                q.iter()
                    .map(|&qi| {
                        ((z * z + 4.0 * (1.0 - z) * qi * qi / s).sqrt() - z) / (2.0 * (1.0 - z))
                    })
                    .collect()
            };
            // g(z) = Σp(z) − 1：g(0) = √S − 1 > 0，z→1 时 → Σq²/S − 1 < 0
            let g = |z: f64| p_of(z).iter().sum::<f64>() - 1.0;
            let z = bisect(g, 0.0, 1.0 - 1e-9)?;
            (p_of(z), Some(z))
        }
        DevigMethod::OddsRatio => {
            let p_of =
                |c: f64| -> Vec<f64> { q.iter().map(|&qi| qi / (c + qi - c * qi)).collect() };
            let f = |c: f64| p_of(c).iter().sum::<f64>() - 1.0;
            let c = solve_decreasing(f, 1.0)?;
            (p_of(c), Some(c))
        }
    };

    // 消除数值误差，保证和为 1
    let total: f64 = probs.iter().sum();
    Ok(Devigged {
        probs: probs.into_iter().map(|p| p / total).collect(),
        margin,
        param,
    })
}

/// 二路盘便捷函数：返回 (p_a, p_b)。
pub fn devig_two_way(
    odds_a: f64,
    odds_b: f64,
    method: DevigMethod,
) -> Result<(f64, f64), DevigError> {
    let d = devig(&[odds_a, odds_b], method)?;
    Ok((d.probs[0], d.probs[1]))
}

/// 求单调递减函数在 [lo, ∞) 上的零点：要求 f(lo) ≥ 0；hi 从 lo+1 起倍增直到 f(hi) < 0。
/// （原版写死上界 5 的二分，在极端赔率下会找不到根。）
fn solve_decreasing(f: impl Fn(f64) -> f64, lo: f64) -> Result<f64, DevigError> {
    let mut hi = lo + 1.0;
    let mut expansions = 0;
    while f(hi) > 0.0 {
        hi *= 2.0;
        expansions += 1;
        if expansions > 64 || !hi.is_finite() {
            return Err(DevigError::NoConvergence);
        }
    }
    bisect(f, lo, hi)
}

/// 二分：要求 f(lo) ≥ 0 ≥ f(hi)。
fn bisect(f: impl Fn(f64) -> f64, mut lo: f64, mut hi: f64) -> Result<f64, DevigError> {
    if !(f(lo) >= 0.0 && f(hi) <= 0.0) {
        return Err(DevigError::NoConvergence);
    }
    for _ in 0..200 {
        let mid = 0.5 * (lo + hi);
        if f(mid) > 0.0 {
            lo = mid;
        } else {
            hi = mid;
        }
        if hi - lo < 1e-15 {
            break;
        }
    }
    Ok(0.5 * (lo + hi))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn close(a: f64, b: f64, tol: f64) -> bool {
        (a - b).abs() < tol
    }

    // 参考值由 mpmath（40 位精度）独立计算
    #[test]
    fn example_from_bet365_line() {
        let odds = [4.00, 1.22];
        let m = devig(&odds, DevigMethod::Multiplicative).unwrap();
        assert!(close(m.probs[0], 0.2337164751, 1e-9));
        assert!(close(m.margin, 0.069672131147541, 1e-12));

        let a = devig(&odds, DevigMethod::Additive).unwrap();
        assert!(close(a.probs[0], 0.2151639344, 1e-9));

        let p = devig(&odds, DevigMethod::Power).unwrap();
        assert!(close(p.probs[0], 0.2039296267, 1e-9));
        assert!(close(p.param.unwrap(), 1.1469283554, 1e-8));

        let s = devig(&odds, DevigMethod::Shin).unwrap();
        assert!(close(s.probs[0], 0.2151639344, 1e-9));
        assert!(close(s.param.unwrap(), 0.0718523949, 1e-8));

        let o = devig(&odds, DevigMethod::OddsRatio).unwrap();
        assert!(close(o.probs[0], 0.2130949066, 1e-9));
        assert!(close(o.param.unwrap(), 1.2309149098, 1e-8));
    }

    #[test]
    fn shin_equals_additive_for_two_way() {
        for (a, b) in [(4.7, 1.2), (2.1, 1.8), (1.5, 2.9), (9.0, 1.06)] {
            let s = devig(&[a, b], DevigMethod::Shin).unwrap();
            let ad = devig(&[a, b], DevigMethod::Additive).unwrap();
            assert!(close(s.probs[0], ad.probs[0], 1e-10), "{a}/{b}");
        }
    }

    #[test]
    fn three_way_draw_market() {
        let odds = [2.50, 3.40, 2.90];
        let p = devig(&odds, DevigMethod::Power).unwrap();
        assert!(close(p.probs[0], 0.3869119667, 1e-9));
        assert!(close(p.probs[1], 0.2813357462, 1e-9));
        let s = devig(&odds, DevigMethod::Shin).unwrap();
        assert!(close(s.probs[0], 0.3865014847, 1e-9));
        assert!(close(s.param.unwrap(), 0.0194795144, 1e-8));
        for m in DevigMethod::ALL {
            let d = devig(&odds, m).unwrap();
            assert!(close(d.probs.iter().sum::<f64>(), 1.0, 1e-12));
        }
    }

    #[test]
    fn symmetric_line_is_fifty_fifty() {
        for m in DevigMethod::ALL {
            let (a, b) = devig_two_way(1.90, 1.90, m).unwrap();
            assert!(close(a, 0.5, 1e-12) && close(b, 0.5, 1e-12), "{m:?}");
        }
    }

    #[test]
    fn extreme_favourite_needs_bracket_expansion() {
        // 上界写死为 5 的二分在这里会失败
        let d = devig(&[1.001, 2.0], DevigMethod::Power).unwrap();
        assert!(d.param.unwrap() > 5.0);
        assert!(close(d.probs.iter().sum::<f64>(), 1.0, 1e-12));
        assert!(d.probs[0] > 0.99);
    }

    #[test]
    fn rejects_bad_input() {
        assert_eq!(
            devig(&[1.0, 2.0], DevigMethod::Power),
            Err(DevigError::InvalidOdds(1.0))
        );
        assert_eq!(
            devig(&[2.0], DevigMethod::Power),
            Err(DevigError::TooFewOutcomes)
        );
        assert!(devig(&[f64::NAN, 2.0], DevigMethod::Power).is_err());
        // 多路盘里，加法去水在冷门赔率极高、总水又大时会产生负概率（二路盘不会）
        assert_eq!(
            devig(&[200.0, 1.1, 1.5], DevigMethod::Additive),
            Err(DevigError::NonPositive)
        );
    }

    #[test]
    fn negative_margin_is_normalised() {
        let d = devig(&[2.1, 2.1], DevigMethod::Power).unwrap();
        assert!(d.margin < 0.0);
        assert!(close(d.probs[0], 0.5, 1e-12));
        assert_eq!(d.param, None);
    }
}
