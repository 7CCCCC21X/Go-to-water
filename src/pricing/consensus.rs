//! 多家博彩公司 → 一个公允概率。
//!
//! 和“每家去水后取中位数”相比，这里改了三件事：
//! 1. **锐庄为锚**：只要有新鲜的锚（Pinnacle、Betfair 交易所等），公允价只用锚计算；
//!    软庄（高水、调价慢）只用来做偏离校验，不参与定价，避免两家滞后软庄把中位数拖偏。
//! 2. **按权重而不是等权**：权重 = 公司权重 × 新鲜度衰减 × 1/(max(抽水, 2%) + 4%)。
//!    抽水只做温和调整（0% 和 10% 抽水相差约 2.3 倍），不会让零抽水的交易所盘压过配置的公司权重；
//!    同一个交易所的不同站点（`betfair_ex_eu` / `betfair_ex_uk`）只算一家（见 `groups`）。
//! 3. **输出不确定度**：离散度（dispersion）、是否有锚、用了几家，交给报价层加宽价差。
//!    只有一家来源时离散度无法估计，用 `single_source_dispersion` 兜底。
//!
//! 三路盘（含平局）必须声明平局怎么结算（[`DrawRule`]），否则不参与定价：
//! 引擎是二元的（A token + B token = 1），直接拿三路里的 P(A) 去给“B token = 1 − P(A)”
//! 定价，只有在 B token 实际等于“A 没赢”时才成立。

use super::devig::{DevigMethod, devig};
use chrono::{DateTime, Duration, Utc};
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
    /// 这家公司上一次变价的时间（OddsPapi：优先用公司自己的时间 `bookmakerChangedAt`）。
    /// 只给数据源监控判断“谁先动”用，不参与定价：价格几个小时没变很正常，不代表报价过期
    /// （过期看 `as_of`）。
    pub changed_at: Option<DateTime<Utc>>,
    /// 数据源最后一次**确实看到**这家公司这个盘口的时间（OddsPapi：最后一次观察到这个盘口有
    /// 变化，价格、限额、开关都算，即 `changedAt`）。None = 就是 `as_of`（The Odds API 的
    /// `last_update`、手动录入的时间本来就是“确认看到”的时间）。
    ///
    /// 漂移基准的定期重置（`drift_rebase_after`）按它算：OddsPapi 的 `as_of` 是拉取时间，
    /// 只要没被标成断线就一直前进；它的采集悄悄停了的话，旧价每次都被当成“刚确认过”，
    /// 15 分钟后漂移保护就被解除了。
    pub confirmed_at: Option<DateTime<Utc>>,
}

impl BookQuote {
    /// 数据源最后一次确认看到这条报价的时间（见 `confirmed_at`），不晚于 `as_of`。
    pub fn confirmed(&self) -> DateTime<Utc> {
        self.confirmed_at.map_or(self.as_of, |c| c.min(self.as_of))
    }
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
    /// 这个市场本身问的就是“会不会打平”：A = 平局，B = 不是平局。P(A token) = P(平)。
    /// 赔率要三路，写成 [队1, 队2, 平]（两队谁先谁后都行）。足球一场比赛的主胜、平局、客胜
    /// 三个市场可以共用同一份赔率
    Draw,
}

/// 去水后的多路概率 → A token 的公允概率。三路盘没有平局规则时返回 None。
/// 有平局的市场（`not_a` / `split`）只认三路赔率：两路赔率（平局退款 DNB）里没有平局的概率，
/// 直接拿来定价会差 7–20¢。`void`（平局作废退款）正好就是两路的含义，两路三路都可以。
pub fn binary_prob(probs: &[f64], rule: Option<DrawRule>) -> Option<f64> {
    match (probs.len(), rule) {
        (2, None | Some(DrawRule::Void)) => Some(probs[0]),
        (3, Some(DrawRule::NotA)) => Some(probs[0]),
        (3, Some(DrawRule::Split)) => Some(probs[0] + probs[2] / 2.0),
        (3, Some(DrawRule::Draw)) => Some(probs[2]),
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
    /// 同一个流动性来源的不同 key（公司 key → 组名）：同组只保留最新的一条，不重复计权。
    pub groups: HashMap<String, String>,
}

/// 权重低于参与定价总权重的这个比例的报价不参与（衰减到几乎为零的旧报价只会把离散度压扁）。
const MIN_WEIGHT_SHARE: f64 = 0.01;
/// 有效时间取“权重占比至少这么多”的报价里最旧的一个：一条新鲜但权重很低的报价，
/// 不能掩盖主导定价的锚已经很久没更新。
const SIGNIFICANT_WEIGHT_SHARE: f64 = 0.10;
/// 没有哪一条报价的占比够大时（十几家软庄各占百分之几），有效时间取“按权重从旧到新
/// 累计到这个比例”的那一条：四分之一的权重已经这么旧了，整体就算这么旧。
const STALE_WEIGHT_QUANTILE: f64 = 0.25;
/// 同组里和最新一条相差不超过这么久、价格也差不多（见 [`GROUP_TIE_MAX_DIFF`]）的报价算
/// “一样”，按公司名固定取一条。同一个交易所的两个站点交替刷新时，代表不会来回换，公允价和
/// 赔率指纹也就不会跟着抖（指纹一变就会被当成“锚变了”，漂移基准被重置）。
const GROUP_TIE_SECS: i64 = 120;
/// 价格差超过这么多（按配置的方法去掉抽水后 A 结果的概率差）就不算“一样”：价格真的动了
/// （旧的那个站点还是消息前的价），用最新的那条，不能为了不抖而用旧价定价。
const GROUP_TIE_MAX_DIFF: f64 = 0.005;

impl Default for ConsensusConfig {
    fn default() -> Self {
        let mut weights = HashMap::new();
        weights.insert("pinnacle".to_string(), 5.0);
        weights.insert("betfair_ex_eu".to_string(), 4.0);
        weights.insert("betfair_ex_uk".to_string(), 4.0);
        // OddsPapi 里 Betfair 交易所的 slug
        weights.insert("betfair-ex".to_string(), 4.0);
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
                "betfair-ex".into(),
            ],
            weights,
            default_weight: 1.0,
            outlier_threshold: 0.04,
            single_source_dispersion: 0.01,
            // 同一个交易所在 The Odds API（分欧洲、英国两个站点）和 OddsPapi 里的名字
            groups: [
                ("betfair_ex_eu", "betfair_ex"),
                ("betfair_ex_uk", "betfair_ex"),
                ("betfair-ex", "betfair_ex"),
            ]
            .into_iter()
            .map(|(k, g)| (k.to_string(), g.to_string()))
            .collect(),
        }
    }
}

impl ConsensusConfig {
    /// 公司所属的组（没配就是它自己）。
    pub fn group_of(&self, key: &str) -> String {
        let key = key.to_lowercase();
        self.groups
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(&key))
            .map(|(_, g)| g.to_lowercase())
            .unwrap_or(key)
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
    /// 同 `as_of`，但按“数据源最后一次确认看到”的时间算（[`BookQuote::confirmed`]）。
    /// 漂移基准的定期重置用它。
    pub confirmed_at: DateTime<Utc>,
    /// 参与定价的报价的赔率指纹：赔率没变时指纹不变（`last_update` 前进不算变化）。
    pub fingerprint: u64,
    pub books: Vec<BookFair>,
}

/// 同一家公司只保留最新的一条（多个来源或乱序到达时去重）。
pub fn latest_per_bookmaker(quotes: &[BookQuote]) -> Vec<BookQuote> {
    let mut by: HashMap<String, &BookQuote> = HashMap::new();
    for q in quotes {
        let key = q.bookmaker.to_lowercase();
        match by.get(&key) {
            Some(have) if have.as_of >= q.as_of => {}
            _ => {
                by.insert(key, q);
            }
        }
    }
    let mut out: Vec<BookQuote> = by.into_values().cloned().collect();
    out.sort_by(|a, b| a.bookmaker.cmp(&b.bookmaker));
    out
}

/// 同一组（同一个流动性来源）只保留一条，在**能用来定价**的报价里挑（能去水、抽水在范围内、
/// 没过期，见 `priceable`）：最新的；有几条差不多一样新（见 [`GROUP_TIE_SECS`]）时取公司名最小
/// 的那条（同名取最新的），但它去水后的概率和最新那条差超过 [`GROUP_TIE_MAX_DIFF`] 时还是用最新的。
/// 一组里一条能用的都没有时，留最新的那条（好在列表里显示它为什么不能用）。
///
/// 以前先挑代表再检查：同组的另一个站点抽水超限、赔率不合法或快过期时，它可能被挑成代表，
/// 健康的那个站点被丢掉，整组锚就没了。比较“是不是一个价”也改用配置的去水方法
/// （以前按比例去水，强弱悬殊时和默认的 power 去水差得不少）。
fn group_representatives(
    quotes: &[BookQuote],
    group: impl Fn(&str) -> String,
    priceable: impl Fn(&BookQuote) -> Option<f64>,
) -> Vec<BookQuote> {
    let mut by: HashMap<String, Vec<(&BookQuote, Option<f64>)>> = HashMap::new();
    for q in quotes {
        by.entry(group(&q.bookmaker.to_lowercase()))
            .or_default()
            .push((q, priceable(q)));
    }
    let tie = Duration::seconds(GROUP_TIE_SECS);
    fn by_name(a: &BookQuote, b: &BookQuote) -> std::cmp::Ordering {
        a.bookmaker
            .to_lowercase()
            .cmp(&b.bookmaker.to_lowercase())
            .then(b.as_of.cmp(&a.as_of))
    }
    // 最新的一条（一样新时取名字靠前的）
    fn newest_of<'a>(qs: &[(&'a BookQuote, Option<f64>)]) -> Option<(&'a BookQuote, Option<f64>)> {
        qs.iter()
            .copied()
            .min_by(|(a, _), (b, _)| b.as_of.cmp(&a.as_of).then_with(|| by_name(a, b)))
    }
    let mut out: Vec<BookQuote> = by
        .into_values()
        .filter_map(|qs| {
            let ok: Vec<(&BookQuote, Option<f64>)> =
                qs.iter().copied().filter(|(_, p)| p.is_some()).collect();
            if ok.is_empty() {
                return newest_of(&qs).map(|(q, _)| q.clone());
            }
            let (newest, p_new) = newest_of(&ok)?;
            let (stable, p_stable) = ok
                .iter()
                .copied()
                .filter(|(q, _)| newest.as_of - q.as_of <= tie)
                .min_by(|(a, _), (b, _)| by_name(a, b))?;
            let same = match (p_stable, p_new) {
                (Some(a), Some(b)) => (a - b).abs() <= GROUP_TIE_MAX_DIFF,
                _ => false,
            };
            Some(if same { stable.clone() } else { newest.clone() })
        })
        .collect();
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
    let quotes = group_representatives(
        &quotes,
        |k| cfg.group_of(k),
        |q| {
            let d = devig(&q.odds, cfg.method).ok()?;
            let p = binary_prob(&d.probs, draw_rule)?;
            let age_secs = ((now - q.as_of).num_milliseconds() as f64 / 1000.0).max(0.0);
            (d.margin <= cfg.max_margin
                && d.margin >= cfg.min_margin
                && age_secs <= cfg.max_age_secs)
                .then_some(p)
        },
    );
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
                    None => {
                        bf.note = Some(
                            match (d.probs.len(), draw_rule) {
                                (3, None) => "三路赔率需要在市场配置里指定 draw_rule",
                                (2, Some(DrawRule::Draw)) => {
                                    "这是平局市场，要三路赔率（[队1, 队2, 平]）"
                                }
                                (2, Some(_)) => {
                                    "这个市场平局单独结算（draw_rule），两路赔率里没有平局的概率，不能用来定价"
                                }
                                _ => "赔率的结果数不对（只支持两路或三路）",
                            }
                            .into(),
                        )
                    }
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
                        let w_book = cfg
                            .weights
                            .iter()
                            .find(|(k, _)| k.eq_ignore_ascii_case(&key))
                            .map(|(_, w)| *w)
                            .unwrap_or(cfg.default_weight);
                        let freshness = 0.5_f64.powf(age_secs / cfg.half_life_secs.max(1.0));
                        let margin_factor = 1.0 / (d.margin.max(0.02) + 0.04);
                        bf.weight = w_book * freshness * margin_factor;
                        bf.used = bf.weight > 0.0;
                    }
                }
            }
        }
        books.push(bf);
    }

    let has_anchor = books.iter().any(|b| b.used && b.anchor);
    let in_group = |b: &BookFair| b.used && (!has_anchor || b.anchor);
    // 第零步：衰减到几乎为零的报价不参与（否则会把离散度压扁、把 n_used 抬高）
    let group_weight: f64 = books.iter().filter(|b| in_group(b)).map(|b| b.weight).sum();
    for b in books.iter_mut() {
        if in_group(b) && b.weight < group_weight * MIN_WEIGHT_SHARE {
            b.used = false;
            b.note = Some(format!(
                "权重只占 {:.2}%（报价太旧），不参与",
                b.weight / group_weight * 100.0
            ));
        }
    }
    // 第一步：初始公允价用加权中位数（有锚只看锚）：一个坏锚拉不动初值，也就不会把好锚当成异常剔掉
    let initial = weighted_median(
        books
            .iter()
            .filter(|b| in_group(b))
            .map(|b| (b.p, b.weight)),
    )?;
    // 剔除前锚之间的分歧：剔掉异常锚之后它仍然要体现在离散度里
    let anchors_before: Vec<(f64, f64)> = books
        .iter()
        .filter(|b| has_anchor && in_group(b))
        .map(|b| (b.p, b.weight))
        .collect();
    let candidates_before = books.iter().filter(|b| in_group(b)).count();
    // 只有两家（或两个锚）时没有多数：相差超过剔除阈值就判断不了谁对，不报价。以前两家权重
    // 一样时初值取两者的中点，各自离中点只有一半的差距，7¢ 的分歧也能通过
    let group: Vec<f64> = books.iter().filter(|b| in_group(b)).map(|b| b.p).collect();
    if let [a, b] = group[..]
        && (a - b).abs() > cfg.outlier_threshold
    {
        return None;
    }

    // 第二步：剔除偏离过大的公司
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
    let n_used = pricing.len();
    // 参与定价的来源严重分歧、剔除后只剩一个：没有多数，判断不了谁对，不报价
    // （有锚时看锚，无锚时看全部；例如两家软庄一个说 20% 一个说 80%）
    if candidates_before >= 2 && n_used < 2 {
        return None;
    }
    let p = if has_anchor {
        weighted_mean(pricing.iter().map(|b| (b.p, b.weight)))?
    } else {
        weighted_median(pricing.iter().map(|b| (b.p, b.weight)))?
    };
    let dispersion = if n_used >= 2 {
        let after = weighted_std(pricing.iter().map(|b| (b.p, b.weight)), p);
        if anchors_before.len() > n_used {
            after.max(weighted_std(anchors_before.iter().copied(), p))
        } else {
            after
        }
    } else {
        cfg.single_source_dispersion
    };
    let priced: Vec<(&BookQuote, f64)> = quotes
        .iter()
        .zip(books.iter())
        .filter(|(_, b)| b.priced)
        .map(|(q, b)| (q, b.weight))
        .collect();
    let priced_weight: f64 = priced.iter().map(|(_, w)| w).sum();
    // 有效时间：占比不小的报价里最旧的那个；并且不晚于“按权重从旧到新累计到四分之一”的那条。
    // 后一条管的是没有哪家占比够大的情况（十几家软庄各占百分之几）：以前这时退回到最新的一条，
    // 大半报价早就不更新了，锚看起来却是新鲜的
    let effective = |time: &dyn Fn(&BookQuote) -> DateTime<Utc>| -> Option<DateTime<Utc>> {
        let mut by_age: Vec<(DateTime<Utc>, f64)> =
            priced.iter().map(|(q, w)| (time(q), *w)).collect();
        by_age.sort_by_key(|(t, _)| *t);
        let mut acc = 0.0;
        let quantile = by_age
            .iter()
            .find(|(_, w)| {
                acc += w;
                acc >= priced_weight * STALE_WEIGHT_QUANTILE - 1e-12
            })
            .map(|(t, _)| *t)?;
        Some(
            priced
                .iter()
                .filter(|(_, w)| *w >= priced_weight * SIGNIFICANT_WEIGHT_SHARE)
                .map(|(q, _)| time(q))
                .min()
                .map_or(quantile, |t| t.min(quantile)),
        )
    };
    let as_of = effective(&|q| q.as_of)?;
    let confirmed_at = effective(&|q| q.confirmed())?;
    // 指纹按组名算：同组换了一个站点当代表、赔率没变，不算“锚变了”
    let fingerprint = fingerprint_of(
        priced
            .iter()
            .map(|(q, _)| (cfg.group_of(&q.bookmaker), q.odds.as_slice())),
    );

    Some(FairValue {
        p,
        anchored: has_anchor,
        n_used,
        dispersion,
        as_of,
        confirmed_at,
        fingerprint,
        books,
    })
}

/// 赔率指纹：公司名 + 赔率（精确到 1e-4）。用来判断“锚是不是真的变了”。
/// 赔率指纹。用 FNV-1a 自己算（不用 `DefaultHasher`：它的算法不保证跨 Rust 版本稳定，
/// 指纹会存进状态文件，重启后要和新算的比对）。
pub fn odds_fingerprint<'a>(quotes: impl Iterator<Item = &'a BookQuote>) -> u64 {
    fingerprint_of(quotes.map(|q| (q.bookmaker.to_lowercase(), q.odds.as_slice())))
}

/// （名字, 赔率）列表的指纹，和顺序无关。
fn fingerprint_of<'a>(items: impl Iterator<Item = (String, &'a [f64])>) -> u64 {
    let mut items: Vec<(String, Vec<i64>)> = items
        .map(|(name, odds)| {
            (
                name,
                odds.iter().map(|o| (o * 10_000.0).round() as i64).collect(),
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

/// 普通中位数（空则 None）。
pub fn median_of(mut v: Vec<f64>) -> Option<f64> {
    v.retain(|x| x.is_finite());
    if v.is_empty() {
        return None;
    }
    v.sort_by(|a, b| a.total_cmp(b));
    let n = v.len();
    Some(if n % 2 == 1 {
        v[n / 2]
    } else {
        0.5 * (v[n / 2 - 1] + v[n / 2])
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
            source: "test".into(),
            changed_at: None,
            confirmed_at: None,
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
    fn as_of_is_oldest_significant_quote_and_dedupes_bookmakers() {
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
        // 有效时间 = 主导定价的报价里最旧的（两家权重相当：取 120 秒前那条）
        assert_eq!(fv.as_of, now - Duration::seconds(120));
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

    /// 平局市场：A = 平局，价格 = 三路赔率里平局的概率；两路赔率没有平局的概率，不能用
    #[test]
    fn the_draw_market_is_priced_from_the_draw_probability() {
        assert_eq!(
            binary_prob(&[0.5, 0.25, 0.25], Some(DrawRule::Draw)),
            Some(0.25)
        );
        assert_eq!(binary_prob(&[0.6, 0.4], Some(DrawRule::Draw)), None);
        let now = Utc::now();
        let three = BookQuote {
            bookmaker: "pinnacle".into(),
            odds: vec![2.0, 4.0, 4.0],
            as_of: now,
            source: "test".into(),
            changed_at: None,
            confirmed_at: None,
        };
        let fv = consensus(
            std::slice::from_ref(&three),
            &ConsensusConfig::default(),
            now,
            Some(DrawRule::Draw),
        )
        .unwrap();
        assert!((fv.p - 0.25).abs() < 1e-9, "{}", fv.p);
        let two = BookQuote {
            odds: vec![1.9, 1.9],
            ..three
        };
        assert!(
            consensus(
                &[two],
                &ConsensusConfig::default(),
                now,
                Some(DrawRule::Draw)
            )
            .is_none()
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
            changed_at: None,
            confirmed_at: None,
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

    /// 指定 A 胜概率与抽水构造二元赔率（按比例加水）。
    fn qp(book: &str, p: f64, margin: f64, age_secs: i64, now: DateTime<Utc>) -> BookQuote {
        q(
            book,
            1.0 / (p * (1.0 + margin)),
            1.0 / ((1.0 - p) * (1.0 + margin)),
            age_secs,
            now,
        )
    }

    #[test]
    fn zero_vig_exchange_does_not_outweigh_configured_weights() {
        let now = Utc::now();
        let cfg = ConsensusConfig::default();
        let fv = consensus(
            &[
                qp("pinnacle", 0.50, 0.03, 0, now),
                qp("betfair_ex_eu", 0.51, 0.0, 0, now),
            ],
            &cfg,
            now,
            None,
        )
        .unwrap();
        let w = |k: &str| fv.books.iter().find(|b| b.bookmaker == k).unwrap().weight;
        // 配置权重 5 : 4；抽水只做温和调整，不能让 0 抽水的交易所反超
        assert!(
            w("pinnacle") > w("betfair_ex_eu"),
            "{} {}",
            w("pinnacle"),
            w("betfair_ex_eu")
        );
        assert!(fv.p < 0.505, "{}", fv.p);
    }

    #[test]
    fn one_bad_anchor_cannot_evict_two_good_ones() {
        let now = Utc::now();
        let mut cfg = ConsensusConfig::default();
        cfg.anchors.push("smarkets".into());
        cfg.weights.insert("smarkets".into(), 4.0);
        let fv = consensus(
            &[
                qp("pinnacle", 0.50, 0.03, 0, now),
                qp("smarkets", 0.505, 0.02, 0, now),
                qp("betfair_ex_eu", 0.60, 0.0, 0, now), // 坏锚
            ],
            &cfg,
            now,
            None,
        )
        .unwrap();
        let used: Vec<&str> = fv
            .books
            .iter()
            .filter(|b| b.priced)
            .map(|b| b.bookmaker.as_str())
            .collect();
        assert_eq!(used, vec!["pinnacle", "smarkets"], "{:?}", fv.books);
        assert!(fv.p > 0.49 && fv.p < 0.51, "{}", fv.p);
        // 被剔掉的坏锚仍体现在离散度里（加宽报价）
        assert!(fv.dispersion > 0.03, "{}", fv.dispersion);
    }

    #[test]
    fn two_anchors_disagreeing_means_no_price() {
        let now = Utc::now();
        let cfg = ConsensusConfig::default();
        assert!(
            consensus(
                &[
                    qp("pinnacle", 0.50, 0.03, 0, now),
                    qp("betfair_ex_eu", 0.575, 0.01, 0, now),
                ],
                &cfg,
                now,
                None,
            )
            .is_none(),
            "两个锚相差 7.5¢、没有多数：不能挑一个接着紧报价"
        );
        // 分歧在阈值内：正常定价，离散度反映分歧
        let fv = consensus(
            &[
                qp("pinnacle", 0.50, 0.03, 0, now),
                qp("betfair_ex_eu", 0.53, 0.01, 0, now),
            ],
            &cfg,
            now,
            None,
        )
        .unwrap();
        assert_eq!(fv.n_used, 2);
        assert!(fv.dispersion > 0.01, "{}", fv.dispersion);
    }

    #[test]
    fn decayed_quotes_do_not_collapse_dispersion_or_hide_staleness() {
        let now = Utc::now();
        let cfg = ConsensusConfig::default();
        // 5 小时前的锚（权重衰减到 ~1e-9）+ 新鲜的锚
        let fv = consensus(
            &[
                qp("pinnacle", 0.50, 0.03, 10, now),
                qp("betfair_ex_eu", 0.50, 0.01, 5 * 3600, now),
            ],
            &cfg,
            now,
            None,
        )
        .unwrap();
        assert_eq!(fv.n_used, 1, "{:?}", fv.books);
        assert!((fv.dispersion - cfg.single_source_dispersion).abs() < 1e-12);
        // 主导定价的锚 20 分钟没更新，一条 10 秒前的低权重报价不能把有效时间刷新
        let fv = consensus(
            &[
                qp("pinnacle", 0.50, 0.03, 1200, now),
                qp("betfair_ex_eu", 0.50, 0.01, 10, now),
            ],
            &cfg,
            now,
            None,
        )
        .unwrap();
        assert_eq!(fv.as_of, now - Duration::seconds(1200));
    }

    #[test]
    fn same_exchange_sites_count_once() {
        let now = Utc::now();
        let cfg = ConsensusConfig::default();
        let fv = consensus(
            &[
                qp("pinnacle", 0.50, 0.03, 0, now),
                qp("betfair_ex_eu", 0.52, 0.01, 30, now),
                qp("betfair_ex_uk", 0.52, 0.01, 0, now),
            ],
            &cfg,
            now,
            None,
        )
        .unwrap();
        assert_eq!(fv.books.len(), 2, "{:?}", fv.books);
        assert!(
            fv.books.iter().any(|b| b.bookmaker == "betfair_ex_eu"),
            "两个站点差不多一样新：固定取名字靠前的那个"
        );
        // 一个站点明显更旧（超过 2 分钟）：用新的那个
        let fv = consensus(
            &[
                qp("pinnacle", 0.50, 0.03, 0, now),
                qp("betfair_ex_eu", 0.52, 0.01, 600, now),
                qp("betfair_ex_uk", 0.52, 0.01, 0, now),
            ],
            &cfg,
            now,
            None,
        )
        .unwrap();
        assert!(fv.books.iter().any(|b| b.bookmaker == "betfair_ex_uk"));
        // 差不多一样新、但价格明显不一样（旧一点的那个站点还是消息前的价）：用最新的那条
        let fv = consensus(
            &[
                q("betfair_ex_eu", 1.95, 1.95, 90, now),
                q("betfair_ex_uk", 1.85, 2.05, 0, now),
            ],
            &cfg,
            now,
            None,
        )
        .unwrap();
        assert_eq!(fv.books.len(), 1);
        assert_eq!(fv.books[0].bookmaker, "betfair_ex_uk");
        assert!(fv.p > 0.52, "{}", fv.p);
    }

    /// 同组另一个站点抽水超限、赔率不合法：不能被挑成代表、把健康的站点挤掉（整组锚就没了）
    #[test]
    fn group_representative_is_chosen_among_usable_quotes() {
        let now = Utc::now();
        let cfg = ConsensusConfig::default();
        for bad in [
            q("betfair_ex_eu", 1.60, 1.60, 0, now),
            q("betfair_ex_eu", 1.0, 2.0, 0, now),
        ] {
            let fv = consensus(
                &[bad.clone(), q("betfair_ex_uk", 1.95, 1.97, 30, now)],
                &cfg,
                now,
                None,
            )
            .unwrap_or_else(|| panic!("健康的站点被 {:?} 挤掉了", bad.odds));
            assert!(
                fv.books
                    .iter()
                    .any(|b| b.bookmaker == "betfair_ex_uk" && b.used),
                "{:?}",
                fv.books
            );
        }
    }

    /// 同一个交易所的两个站点交替刷新：代表不来回换，赔率指纹和公允价都不抖
    /// （指纹一变会被当成“锚变了”，漂移基准跟着重置）
    #[test]
    fn alternating_exchange_sites_do_not_churn_the_fingerprint() {
        let now = Utc::now();
        let cfg = ConsensusConfig::default();
        // 两个站点的赔率差一点点。uk 有时比 eu 新、有时比 eu 旧：代表一直是 eu
        let round = |uk_age: i64| {
            consensus(
                &[
                    q("pinnacle", 1.90, 1.95, 60, now),
                    q("betfair_ex_eu", 1.93, 1.97, 10, now),
                    q("betfair_ex_uk", 1.94, 1.96, uk_age, now),
                ],
                &cfg,
                now,
                None,
            )
            .unwrap()
        };
        let a = round(20);
        let b = round(0);
        assert_eq!(a.fingerprint, b.fingerprint);
        assert_eq!(a.p, b.p);
        // 代表换了但赔率一模一样：指纹按组算，也不变
        let same = |eu_age: i64, uk_age: i64| {
            consensus(
                &[
                    q("betfair_ex_eu", 1.93, 1.97, eu_age, now),
                    q("betfair_ex_uk", 1.93, 1.97, uk_age, now),
                ],
                &cfg,
                now,
                None,
            )
            .unwrap()
        };
        let (x, y) = (same(0, 600), same(600, 0));
        assert_ne!(x.books[0].bookmaker, y.books[0].bookmaker);
        assert_eq!(x.fingerprint, y.fingerprint);
        // 赔率真的变了：指纹要变
        let moved = consensus(&[q("betfair_ex_eu", 1.90, 2.00, 0, now)], &cfg, now, None).unwrap();
        assert_ne!(x.fingerprint, moved.fingerprint);
    }

    /// 没有哪一家占比够大时（很多家软庄），有效时间不能退回到最新的一条
    #[test]
    fn as_of_reflects_stale_majority_when_no_single_quote_is_significant() {
        let now = Utc::now();
        let cfg = ConsensusConfig {
            // 关掉新鲜度衰减：12 家权重一样，每家约 8.3%（都不到 10%）
            half_life_secs: 1e12,
            ..ConsensusConfig::default()
        };
        // 11 家 20 分钟没更新，只有 1 家是刚更新的
        let mut quotes: Vec<BookQuote> = (0..11)
            .map(|i| q(&format!("soft{i:02}"), 1.90, 1.90, 1200, now))
            .collect();
        quotes.push(q("soft99", 1.90, 1.90, 5, now));
        let fv = consensus(&quotes, &cfg, now, None).unwrap();
        assert_eq!(fv.n_used, 12);
        assert_eq!(
            fv.as_of,
            now - Duration::seconds(1200),
            "大半报价已经 20 分钟没更新，不能显示成 5 秒前"
        );
        // 反过来：只有 1 家旧、11 家新 → 那一家不到四分之一，不拖累整体
        let mut quotes: Vec<BookQuote> = (0..11)
            .map(|i| q(&format!("soft{i:02}"), 1.90, 1.90, 5, now))
            .collect();
        quotes.push(q("soft99", 1.90, 1.90, 1200, now));
        let fv = consensus(&quotes, &cfg, now, None).unwrap();
        assert_eq!(fv.as_of, now - Duration::seconds(5));
    }

    #[test]
    fn two_soft_books_disagreeing_means_no_price() {
        let now = Utc::now();
        let cfg = ConsensusConfig::default();
        // 权重一样、相差 7.2¢：没有多数，不报价（以前取中点，各自只偏 3.6¢，能通过）
        assert!(
            consensus(
                &[
                    qp("book1", 0.50, 0.05, 0, now),
                    qp("book2", 0.572, 0.05, 0, now)
                ],
                &cfg,
                now,
                None
            )
            .is_none()
        );
        // 相差在阈值内：照常
        assert!(
            consensus(
                &[
                    qp("book1", 0.50, 0.05, 0, now),
                    qp("book2", 0.53, 0.05, 0, now)
                ],
                &cfg,
                now,
                None
            )
            .is_some()
        );
        assert!(
            consensus(
                &[
                    qp("book1", 0.20, 0.05, 0, now),
                    qp("book2", 0.80, 0.05, 0, now)
                ],
                &cfg,
                now,
                None
            )
            .is_none()
        );
    }

    #[test]
    fn draw_markets_need_three_way_odds_and_weights_ignore_case() {
        // 平局规则 not_a / split 下，两路赔率没有平局概率：不能定价
        assert_eq!(binary_prob(&[0.6, 0.4], Some(DrawRule::NotA)), None);
        assert_eq!(binary_prob(&[0.6, 0.4], Some(DrawRule::Split)), None);
        assert_eq!(binary_prob(&[0.6, 0.4], Some(DrawRule::Void)), Some(0.6));
        assert_eq!(binary_prob(&[0.6, 0.4], None), Some(0.6));
        let now = Utc::now();
        let mut cfg = ConsensusConfig::default();
        cfg.weights.insert("Pinnacle".into(), 50.0);
        cfg.weights.remove("pinnacle");
        let fv = consensus(&[qp("pinnacle", 0.5, 0.03, 0, now)], &cfg, now, None).unwrap();
        let w = fv.books[0].weight;
        assert!(w > 40.0 * 10.0, "配置写 Pinnacle 也要生效：{w}");
    }
}
