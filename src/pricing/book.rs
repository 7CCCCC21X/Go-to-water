//! 订单簿（L2）、参考价与时间序列缓存。
//!
//! 用在两处：
//! - 参考盘口（Polymarket、Kalshi 同一结果的合约），算参考价、深度和“自锚定以来的漂移”；
//! - 我们自己的挂单场所（Predict.fun），算“去掉自己挂单后”别人的最优价，用于防吃单和只让一个 tick。
//!
//! 防操纵：参考价从来不用成交价（最近成交价一笔小单就能打出来），而是用**冲击价**——
//! 吃掉每侧前 N USDT 挂单的加权均价的中点。挂在最前面的一两股“尘埃单”几乎不影响它；
//! 想把它推动 1¢，要真金白银地挂出 N USDT 量级的单，而这些单随时会被别人成交。

use crate::types::{Level, QuoteSide, Top};
use chrono::{DateTime, Duration, Utc};
use serde::Serialize;
use std::collections::{BTreeMap, VecDeque};

/// 价格键：价格 × 1e6 取整，避免浮点做 key。
type PriceKey = i64;
const SCALE: f64 = 1_000_000.0;

fn key(p: f64) -> PriceKey {
    (p * SCALE).round() as PriceKey
}

fn unkey(k: PriceKey) -> f64 {
    k as f64 / SCALE
}

#[derive(Debug, Clone, Default)]
pub struct L2Book {
    bids: BTreeMap<PriceKey, f64>,
    asks: BTreeMap<PriceKey, f64>,
    pub updated_at: Option<DateTime<Utc>>,
}

impl L2Book {
    pub fn new() -> Self {
        Self::default()
    }

    /// 用快照整体替换。
    pub fn replace(
        &mut self,
        bids: impl IntoIterator<Item = (f64, f64)>,
        asks: impl IntoIterator<Item = (f64, f64)>,
        ts: DateTime<Utc>,
    ) {
        self.bids.clear();
        self.asks.clear();
        for (p, s) in bids {
            self.set(QuoteSide::Bid, p, s);
        }
        for (p, s) in asks {
            self.set(QuoteSide::Ask, p, s);
        }
        self.updated_at = Some(ts);
    }

    /// 设置某一档的总量（不是增量）；size ≤ 0 删除该档。价格不在 (0, 1) 之内的档忽略：
    /// 二元市场的价格不可能是这样，进了簿会让深度算成负数之类的怪值。
    pub fn set(&mut self, side: QuoteSide, price: f64, size: f64) {
        if !(price.is_finite() && size.is_finite()) || price <= 0.0 || price >= 1.0 {
            return;
        }
        let map = match side {
            QuoteSide::Bid => &mut self.bids,
            QuoteSide::Ask => &mut self.asks,
        };
        if size <= 0.0 {
            map.remove(&key(price));
        } else {
            map.insert(key(price), size);
        }
    }

    pub fn best_bid(&self) -> Option<Level> {
        self.bids.iter().next_back().map(|(k, s)| Level {
            price: unkey(*k),
            size: *s,
        })
    }

    pub fn best_ask(&self) -> Option<Level> {
        self.asks.iter().next().map(|(k, s)| Level {
            price: unkey(*k),
            size: *s,
        })
    }

    pub fn top(&self) -> Top {
        Top {
            bid: self.best_bid(),
            ask: self.best_ask(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.bids.is_empty() && self.asks.is_empty()
    }

    /// 买卖是否交叉（数据异常或增量丢失）。
    pub fn is_crossed(&self) -> bool {
        matches!((self.best_bid(), self.best_ask()), (Some(b), Some(a)) if b.price >= a.price)
    }

    /// 中间价 ±band 内**较薄一侧**的挂单金额（USDT）。买单按价格算；卖单按 1−价格算——
    /// 在二元市场里吃掉一张 A 的卖单等于花 1−价格 买 B，这才是对手真正投入的钱。
    /// 只算一侧之和会被“1 股买单 + 一大堆卖单”骗过去。
    pub fn depth_notional_within(&self, band: f64) -> f64 {
        let Some(mid) = self.top().mid() else {
            return 0.0;
        };
        self.depth_notional_around(mid, band)
    }

    /// 以 `center` 为中心 ±band 内较薄一侧的挂单金额（USDT），算法同 [`depth_notional_within`](Self::depth_notional_within)。
    pub fn depth_notional_around(&self, center: f64, band: f64) -> f64 {
        let lo = key(center - band);
        let hi = key(center + band);
        let b: f64 = self.bids.range(lo..).map(|(k, s)| unkey(*k) * s).sum();
        let a: f64 = self
            .asks
            .range(..=hi)
            .map(|(k, s)| (1.0 - unkey(*k)) * s)
            .sum();
        // + 0.0：范围内没有挂单时求和结果是 -0.0，显示出来是“-0 USDT”
        b.min(a) + 0.0
    }

    /// 从这本簿中扣掉一组“自己的挂单”（价格, 数量），返回别人挂单的视图。
    /// 不扣掉的话，“只比最优价好一个 tick”会把自己当对手，越抬越高。
    pub fn without(&self, own: &[(QuoteSide, f64, f64)]) -> L2Book {
        let mut b = self.clone();
        for &(side, price, size) in own {
            let map = match side {
                QuoteSide::Bid => &mut b.bids,
                QuoteSide::Ask => &mut b.asks,
            };
            let k = key(price);
            if let Some(level) = map.get_mut(&k) {
                *level -= size;
                if *level <= 1e-9 {
                    map.remove(&k);
                }
            }
        }
        b
    }

    /// 扣掉自己的挂单之后的最优价（不复制整本簿，只从最优档往下找第一个还有别人挂单的价位）。
    /// 结果与 `self.without(own).top()` 相同。
    pub fn top_without(&self, own: &[(QuoteSide, f64, f64)]) -> Top {
        let mine = |side: QuoteSide, k: PriceKey| -> f64 {
            own.iter()
                .filter(|(s, p, _)| *s == side && key(*p) == k)
                .map(|(_, _, size)| *size)
                .sum()
        };
        let first =
            |side: QuoteSide, mut levels: Box<dyn Iterator<Item = (&PriceKey, &f64)> + '_>| {
                levels.find_map(|(k, s)| {
                    let left = s - mine(side, *k);
                    (left > 1e-9).then(|| Level {
                        price: unkey(*k),
                        size: left,
                    })
                })
            };
        Top {
            bid: first(QuoteSide::Bid, Box::new(self.bids.iter().rev())),
            ask: first(QuoteSide::Ask, Box::new(self.asks.iter())),
        }
    }

    /// 把以 B 结果计价的簿翻转成以 A 计价：A 的买价 = 1 − B 的卖价。
    pub fn complement(&self) -> L2Book {
        let mut out = L2Book {
            updated_at: self.updated_at,
            ..Default::default()
        };
        for (k, s) in &self.asks {
            out.bids.insert(key(1.0 - unkey(*k)), *s);
        }
        for (k, s) in &self.bids {
            out.asks.insert(key(1.0 - unkey(*k)), *s);
        }
        out
    }

    /// 参考信号。`impact_notional`：算冲击价时每侧吃掉多少 USDT（见模块说明）。
    pub fn signal(&self, depth_band: f64, impact_notional: f64) -> Option<RefSignal> {
        let top = self.top();
        let (bid, ask) = (top.bid?, top.ask?);
        if bid.price >= ask.price {
            return None;
        }
        let ib = self.impact_price(QuoteSide::Bid, impact_notional)?;
        let ia = self.impact_price(QuoteSide::Ask, impact_notional)?;
        let micro = 0.5 * (ib + ia);
        Some(RefSignal {
            bid: bid.price,
            ask: ask.price,
            mid: 0.5 * (bid.price + ask.price),
            micro,
            // 价差和深度都按冲击价算，不按最前面的一档：在价差里挂一两股的“尘埃单”，以前就能把
            // 中间价带偏、让真实的几百上千 USDT 深度落到范围外（参考市场被判成太薄，不能用），
            // 或者把很宽的盘口伪装成很窄的
            spread: (ia - ib).max(ask.price - bid.price),
            depth_notional: self.depth_notional_around(micro, depth_band),
            ts: self.updated_at?,
        })
    }

    /// 从最优价往外吃，累计到 `notional` USDT（买单按价格、卖单按 1−价格算钱）为止的加权均价。
    /// 这一侧总共不够 `notional` 时，用现有的全部挂单。
    pub fn impact_price(&self, side: QuoteSide, notional: f64) -> Option<f64> {
        let levels: Box<dyn Iterator<Item = (&PriceKey, &f64)>> = match side {
            QuoteSide::Bid => Box::new(self.bids.iter().rev()),
            QuoteSide::Ask => Box::new(self.asks.iter()),
        };
        let cost = |p: f64| match side {
            QuoteSide::Bid => p,
            QuoteSide::Ask => 1.0 - p,
        };
        let target = notional.max(1e-9);
        let (mut spent, mut shares, mut value) = (0.0, 0.0, 0.0);
        for (k, size) in levels {
            let p = unkey(*k);
            let per = cost(p).max(1e-9);
            let take = size.min((target - spent) / per);
            if take <= 0.0 {
                break;
            }
            spent += take * per;
            shares += take;
            value += take * p;
            if spent >= target - 1e-9 {
                break;
            }
        }
        (shares > 0.0).then(|| value / shares)
    }
}

/// 参考市场来源。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum RefSource {
    Polymarket,
    Kalshi,
}

impl RefSource {
    pub const ALL: [RefSource; 2] = [RefSource::Polymarket, RefSource::Kalshi];

    /// 状态文件、日志字段里用的名字
    pub fn key(self) -> &'static str {
        match self {
            RefSource::Polymarket => "polymarket",
            RefSource::Kalshi => "kalshi",
        }
    }

    /// 给人看的短名字
    pub fn label(self) -> &'static str {
        match self {
            RefSource::Polymarket => "Poly",
            RefSource::Kalshi => "Kalshi",
        }
    }

    pub fn from_key(k: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|s| s.key() == k)
    }
}

/// 参考盘口的摘要信号。
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct RefSignal {
    pub bid: f64,
    pub ask: f64,
    pub mid: f64,
    /// 参考价：冲击价中点（每侧吃掉前 N USDT 的加权均价的中点），不受最前面的小单影响。
    pub micro: f64,
    pub spread: f64,
    /// 中间价附近一定范围内的挂单名义金额（美元）。
    pub depth_notional: f64,
    pub ts: DateTime<Utc>,
}

pub fn microprice(bid: Level, ask: Level) -> f64 {
    let denom = bid.size + ask.size;
    if denom <= 0.0 {
        return 0.5 * (bid.price + ask.price);
    }
    (ask.price * bid.size + bid.price * ask.size) / denom
}

/// 时间加权中位数（“确认价”）：最近 `window` 时间里，每个价格按“它持续了多久”加权取中位数。
/// 只持续了不到一半窗口的价格（例如挂一下就撤的诱导单）不可能成为中位数。
///
/// 只有**真的观察到**的时间才算数：断线、盘口太薄 / 太宽的那段时间用 [`gap`](Self::gap) 标出来，
/// 不会把之前的价格“延长”过去。窗口里观察到的时间不足一半时没有确认价（刚连上、刚恢复的头几秒，
/// 第一帧不会直接被当成已确认）。
#[derive(Debug, Clone)]
pub struct TimeMedian {
    /// (从这一刻起, 观察到的价格)。`None` = 从这一刻起没有合格的观察。
    buf: VecDeque<(DateTime<Utc>, Option<f64>)>,
    window: Duration,
}

/// 窗口里至少要有这么大比例的时间是真的观察到了，才给确认价。
const MIN_COVERAGE: f64 = 0.5;

/// 相隔不到这么久的两次变化合成一个点（后一次覆盖前一次）。窗口 20 秒最多两百来个点：以前每帧
/// 变化都记一个点，盘口更新很密时一个窗口上万个点，每帧算中位数都要排序一遍
const MIN_POINT_GAP_MS: i64 = 100;

impl TimeMedian {
    pub fn new(window: Duration) -> Self {
        Self {
            buf: VecDeque::new(),
            window,
        }
    }

    fn append(&mut self, t: DateTime<Utc>, v: Option<f64>) {
        match self.buf.back_mut() {
            Some((last_t, last_v)) => {
                if t < *last_t || *last_v == v {
                    return; // 乱序，或者状态没变
                }
                if t - *last_t < Duration::milliseconds(MIN_POINT_GAP_MS) {
                    *last_v = v;
                    // 改写之后可能和前一条状态相同：合并掉
                    let n = self.buf.len();
                    if n >= 2 && self.buf[n - 2].1 == v {
                        self.buf.pop_back();
                    }
                } else {
                    self.buf.push_back((t, v));
                }
            }
            // 开头的“没有观察”没有意义
            None if v.is_none() => return,
            None => self.buf.push_back((t, v)),
        }
        // 保留窗口开始前的最后一个点：它代表窗口开始时的状态
        let start = t - self.window;
        while self.buf.len() > 1 && self.buf[1].0 <= start {
            self.buf.pop_front();
        }
    }

    /// 从 `t` 起观察到价格 `v`（一直算到下一次 push / gap）。
    pub fn push(&mut self, t: DateTime<Utc>, v: f64) {
        if v.is_finite() {
            self.append(t, Some(v));
        }
    }

    /// 从 `t` 起没有合格的观察（断线、盘口不合格）。
    ///
    /// `t` 可以早于最后一条记录：断线是事后才发现的，`t` 是“最后一次确认连接活着”的时间，
    /// 而在那之后可能又按心跳补记过一次观察。那次观察之后没有任何数据，所以从它的时刻起算中断
    /// （当成乱序丢掉的话，会一直停在“观察中”，断线的时间全算成看到了旧价格）。
    pub fn gap(&mut self, t: DateTime<Utc>) {
        let t = self.buf.back().map_or(t, |(last, _)| t.max(*last));
        self.append(t, None);
    }

    pub fn clear(&mut self) {
        self.buf.clear();
    }

    /// 现在是否处在“观察中”（最后一个状态是价格，不是中断）。
    pub fn is_observing(&self) -> bool {
        matches!(self.buf.back(), Some((_, Some(_))))
    }

    /// 观察是从什么时候中断的（现在不在中断里、或者从没观察过时为 None）。
    pub fn unobserved_since(&self) -> Option<DateTime<Utc>> {
        match self.buf.back() {
            Some((t, None)) => Some(*t),
            _ => None,
        }
    }

    /// 这一段连续观察（上一次中断之后）里第一次看到的价格。
    pub fn first_seen(&self) -> Option<f64> {
        let mut first = None;
        for (_, v) in self.buf.iter().rev() {
            match v {
                Some(x) => first = Some(*x),
                None => break,
            }
        }
        first
    }

    /// 截至 `now` 的确认价。窗口为 0 时就是最新观察到的价格（不做确认）。
    pub fn value(&self, now: DateTime<Utc>) -> Option<f64> {
        let (_, last) = self.buf.back()?;
        if self.window <= Duration::zero() {
            return *last;
        }
        let start = now - self.window;
        let mut spans: Vec<(f64, f64)> = Vec::with_capacity(self.buf.len());
        for (i, (t, v)) in self.buf.iter().enumerate() {
            let Some(v) = v else { continue };
            let from = (*t).max(start);
            let to = self
                .buf
                .get(i + 1)
                .map_or(now, |(n, _)| *n)
                .min(now)
                .max(from);
            let ms = (to - from).num_milliseconds() as f64;
            if ms > 0.0 {
                spans.push((*v, ms));
            }
        }
        let observed: f64 = spans.iter().map(|(_, w)| w).sum();
        let window_ms = self.window.num_milliseconds() as f64;
        if observed < window_ms * MIN_COVERAGE {
            return None;
        }
        spans.sort_by(|a, b| a.0.total_cmp(&b.0));
        let mut acc = 0.0;
        let mut median = None;
        for (v, w) in &spans {
            acc += w;
            if acc >= observed / 2.0 {
                median = Some(*v);
                break;
            }
        }
        let v = median.or(spans.last().map(|(v, _)| *v))?;
        // 没观察到的时间可能站在任何一边：中位数两边（不高于它 / 不低于它）各自都要有半个窗口的
        // 时间支持，不管没观察到的那部分是什么价格它都是中位数，才算确认。以前只按观察到的时间
        // 算：断线恢复后窗口里只观察了 10 秒时，5.1 秒的尖刺就能被确认（正常要 10 秒以上）
        let half = window_ms / 2.0 - 1.0;
        let below: f64 = spans.iter().filter(|(x, _)| *x <= v).map(|(_, w)| w).sum();
        let above: f64 = spans.iter().filter(|(x, _)| *x >= v).map(|(_, w)| w).sum();
        (below >= half && above >= half).then_some(v)
    }
}

/// 定长时间窗口的 (时间, 值) 序列，用来查“某个时刻的参考价”。
/// 外部赔率的 as-of 往往早于我们收到它的时间，漂移要从 as-of 那一刻算起。
#[derive(Debug, Clone)]
pub struct SeriesBuffer {
    /// (从这一刻起, 值)。`None` = 从这一刻起没有数据（断线、还没有确认价），见 [`gap`](Self::gap)。
    buf: VecDeque<(DateTime<Utc>, Option<f64>)>,
    max_age: Duration,
    max_points: usize,
    /// 重启恢复的基准所在的时刻（见 [`seed`](Self::seed)）
    seeded_at: Option<DateTime<Utc>>,
}

impl SeriesBuffer {
    pub fn new(max_age: Duration) -> Self {
        Self {
            buf: VecDeque::new(),
            max_age,
            seeded_at: None,
            max_points: 50_000,
        }
    }

    pub fn push(&mut self, t: DateTime<Utc>, v: f64) {
        self.append(t, Some(v));
    }

    /// 从 `t` 起没有数据。之后 [`at`](Self::at) 查这段时间返回 None，不会把中断前的旧值
    /// 当成这段时间的值。`t` 可以早于最后一个点（中断是事后才发现的）：从最后一个点起算。
    pub fn gap(&mut self, t: DateTime<Utc>) {
        let t = self.buf.back().map_or(t, |(last, _)| t.max(*last));
        self.append(t, None);
    }

    fn append(&mut self, t: DateTime<Utc>, v: Option<f64>) {
        match self.buf.back() {
            Some((last_t, last_v)) => {
                // 乱序数据直接丢弃，保证单调
                if t < *last_t {
                    return;
                }
                // 与上一个状态相同：不存（`at` 返回“t 之前最后一个点”，重复值不增加信息）
                let same = match (last_v, v) {
                    (Some(a), Some(b)) => (a - b).abs() < 1e-12,
                    (None, None) => true,
                    _ => false,
                };
                if same {
                    return;
                }
            }
            // 开头的“没有数据”没有意义
            None if v.is_none() => return,
            None => {}
        }
        self.buf.push_back((t, v));
        let cutoff = t - self.max_age;
        // 至少保留一个早于 cutoff 的点，才能回答 cutoff 时刻的值
        while self.buf.len() > 1 && self.buf[1].0 <= cutoff {
            self.buf.pop_front();
        }
        while self.buf.len() > self.max_points {
            self.buf.pop_front();
        }
    }

    /// 去掉晚于 t 的点。
    pub fn truncate_after(&mut self, t: DateTime<Utc>) {
        while self.buf.back().is_some_and(|(ts, _)| *ts > t) {
            self.buf.pop_back();
        }
    }

    /// 补一个比现有数据都早的点（重启后恢复的漂移基准）。已经有更早或同一时刻的点就不补。
    ///
    /// 从这个点之后到下一个点之间记成“没有数据”：状态文件里只有锚定时刻的那一个价格，之后
    /// （包括停机期间）参考市场怎么走的并不知道。锚就是那个时刻的：照样用它（重启前的漂移不会被
    /// 抹掉）；停机期间赔率变了、新锚的时刻落在停机期间：用恢复后确认的价格，不能拿停机前的
    /// 旧价去比（会算出一大笔并不存在的漂移 / 偏差，白白撤单甚至熔断）。
    pub fn seed(&mut self, t: DateTime<Utc>, v: f64) {
        if !v.is_finite() || self.buf.front().is_some_and(|(t0, _)| *t0 <= t) {
            return;
        }
        self.seeded_at = Some(t);
        // 后面紧接着就是一段中断的话，中断改成从这个点起算
        if self.buf.front().is_some_and(|(_, v0)| v0.is_none()) {
            self.buf.pop_front();
        }
        self.buf.push_front((t, None));
        self.buf.push_front((t, Some(v)));
    }

    /// 时刻 t 的值：t 之前（含）最后一个点。t 早于全部数据、或落在没有数据的时段里时返回 None。
    pub fn at(&self, t: DateTime<Utc>) -> Option<f64> {
        let idx = self.buf.partition_point(|(ts, _)| *ts <= t);
        if idx == 0 { None } else { self.buf[idx - 1].1 }
    }

    /// t 之后（含）的第一个值：锚定时刻没有参考数据时（刚启动、断线期间），
    /// 用锚定之后第一次看到的参考价作基准，而不是每次都用“当前价”（那样漂移永远是 0）。
    pub fn first_after(&self, t: DateTime<Utc>) -> Option<f64> {
        let idx = self.buf.partition_point(|(ts, _)| *ts < t);
        self.buf.iter().skip(idx).find_map(|(_, v)| *v)
    }

    /// 锚定时刻的参考价。
    ///
    /// 1. 当时有值：用它；
    /// 2. 当时刚中断不久（不超过 `max_stale`，和“参考数据多久不更新算过期”同一个尺度）：
    ///    中断前的值还算数。重连后的第一帧不能当基准（可能是被人推过的价格），几秒前确认过的价格可以；
    /// 3. 中断已久、或者还从没有过数据：用之后第一个值。中断期间参考市场可能跟着赔率一起动了，
    ///    拿中断前的旧价当基准会算出一大笔并不存在的漂移。
    pub fn reference_at(&self, t: DateTime<Utc>, max_stale: Duration) -> Option<f64> {
        let idx = self.buf.partition_point(|(ts, _)| *ts <= t);
        let at = match idx.checked_sub(1).map(|i| self.buf[i]) {
            Some((_, Some(v))) => Some(v),
            // 刚中断不久：中断前的值还算数。重启恢复的基准例外，它只代表那一个时刻
            // （之后停机了多久不知道），只有正好查那个时刻才用它
            Some((since, None))
                if t - since <= max_stale
                    && idx >= 2
                    && (self.seeded_at != Some(since) || t == since) =>
            {
                self.buf[idx - 2].1
            }
            _ => None,
        };
        at.or_else(|| self.first_after(t))
    }

    /// 最后一个值（跳过“没有数据”的标记）。
    pub fn last(&self) -> Option<(DateTime<Utc>, f64)> {
        self.buf.iter().rev().find_map(|(t, v)| v.map(|v| (*t, v)))
    }

    pub fn len(&self) -> usize {
        self.buf.len()
    }

    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ts(s: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_700_000_000 + s, 0).unwrap()
    }

    #[test]
    fn book_levels_and_top() {
        let mut b = L2Book::new();
        b.replace(
            [(0.48, 100.0), (0.47, 50.0)],
            [(0.52, 300.0), (0.53, 10.0)],
            ts(0),
        );
        assert_eq!(b.best_bid().unwrap().price, 0.48);
        assert_eq!(b.best_ask().unwrap().price, 0.52);
        b.set(QuoteSide::Bid, 0.48, 0.0);
        assert_eq!(b.best_bid().unwrap().price, 0.47);
        b.set(QuoteSide::Bid, 0.49, 20.0);
        assert_eq!(
            b.best_bid().unwrap(),
            Level {
                price: 0.49,
                size: 20.0
            }
        );
        assert!(!b.is_crossed());
        b.set(QuoteSide::Bid, 0.55, 1.0);
        assert!(b.is_crossed());
    }

    #[test]
    fn microprice_leans_to_thin_side() {
        let bid = Level {
            price: 0.48,
            size: 300.0,
        };
        let ask = Level {
            price: 0.52,
            size: 100.0,
        };
        // 买盘厚，微观价格靠近卖价
        let m = microprice(bid, ask);
        assert!((m - 0.51).abs() < 1e-12);
    }

    #[test]
    fn depth_within_band() {
        let mut b = L2Book::new();
        b.replace([(0.48, 100.0), (0.40, 1000.0)], [(0.52, 100.0)], ts(0));
        // mid 0.50，band 0.03 → 只算 0.48 和 0.52 两档；卖单按 1−价格，取较薄的一侧
        let d = b.depth_notional_within(0.03);
        assert!((d - 48.0).abs() < 1e-9, "{d}");
        // 审计 P1-15：1 股买单 + 250 股 0.96 卖单，不能算成 240 USDT 的深度
        let mut thin = L2Book::new();
        thin.replace([(0.94, 1.0)], [(0.96, 250.0)], ts(0));
        let d = thin.depth_notional_within(0.03);
        assert!((d - 0.94).abs() < 1e-9, "{d}");
        // 价差比范围还宽（0.44 / 0.51，范围 0.445–0.505 里没有挂单）：深度是 0，不能显示成 “-0”
        let mut wide = L2Book::new();
        wide.replace([(0.44, 100.0)], [(0.51, 100.0)], ts(0));
        let d = wide.depth_notional_within(0.03);
        assert_eq!(format!("{d:.0}"), "0");
    }

    /// 在价差里挂 1 股的尘埃单：不能让真实深度落到范围外（参考市场被判太薄），
    /// 也不能把很宽的盘口伪装成很窄的
    #[test]
    fn dust_inside_the_spread_neither_blinds_depth_nor_narrows_the_spread() {
        let mut b = L2Book::new();
        b.replace([(0.484, 2000.0)], [(0.516, 2000.0)], ts(0));
        let honest = b.signal(0.03, 50.0).unwrap();
        assert!(honest.depth_notional > 900.0, "{}", honest.depth_notional);
        b.set(QuoteSide::Bid, 0.515, 1.0);
        let s = b.signal(0.03, 50.0).unwrap();
        assert!(
            s.depth_notional > 900.0,
            "1 股就把深度压到 {}",
            s.depth_notional
        );
        assert!(s.spread > 0.03, "价差被伪装成 {}", s.spread);
        // 很宽的盘口两边各放 1 股：价差仍按真实挂单算
        let mut wide = L2Book::new();
        wide.replace([(0.471, 2000.0)], [(0.529, 2000.0)], ts(0));
        wide.set(QuoteSide::Bid, 0.49, 1.0);
        wide.set(QuoteSide::Ask, 0.51, 1.0);
        assert!(wide.signal(0.03, 50.0).unwrap().spread > 0.05);
        // 价格不在 (0, 1) 的档不进簿（以前卖一 1.5 会算出负的深度）
        let mut bad = L2Book::new();
        bad.replace([(0.48, 100.0), (-0.1, 5.0)], [(1.5, 100.0)], ts(0));
        assert!(bad.best_ask().is_none());
        assert_eq!(bad.best_bid().unwrap().price, 0.48);
        assert!(bad.signal(0.03, 50.0).is_none());
    }

    #[test]
    fn impact_price_ignores_dust_at_the_top() {
        // 真实盘口 0.50 / 0.52，每侧 200 股；有人在 0.60 挂了 1 股买单（尘埃单，想把价格往上带）
        let mut b = L2Book::new();
        b.replace([(0.60, 1.0), (0.50, 200.0)], [(0.62, 200.0)], ts(0));
        let s = b.signal(0.03, 50.0).unwrap();
        assert_eq!(s.bid, 0.60, "最优价确实被尘埃单改了");
        // 冲击价：买侧 50 USDT 里只有 0.6 USDT 来自尘埃单
        let ib = b.impact_price(QuoteSide::Bid, 50.0).unwrap();
        assert!(ib < 0.502, "{ib}");
        // 旧的“微观价格”会被这 1 股拉到 0.60 附近；冲击价中点基本不动
        let mut clean = L2Book::new();
        clean.replace([(0.50, 200.0)], [(0.62, 200.0)], ts(0));
        let c = clean.signal(0.03, 50.0).unwrap();
        assert!(
            (s.micro - c.micro).abs() < 0.002,
            "{} vs {}",
            s.micro,
            c.micro
        );
        // 一侧不够 N USDT：用现有的全部
        let mut thin = L2Book::new();
        thin.replace([(0.40, 10.0)], [(0.60, 10.0)], ts(0));
        assert_eq!(thin.impact_price(QuoteSide::Bid, 50.0), Some(0.40));
        assert!(L2Book::new().impact_price(QuoteSide::Ask, 50.0).is_none());
    }

    /// 断线恢复后窗口里只观察了 10 秒：5.1 秒的尖刺不能被确认（正常要持续半个窗口以上）；
    /// 价格稳定的话 10 秒照常确认
    #[test]
    fn a_short_spike_right_after_a_reconnect_is_not_confirmed() {
        let w = Duration::seconds(20);
        let t0 = Utc::now();
        let mut m = TimeMedian::new(w);
        m.push(t0, 0.50);
        m.gap(t0 + Duration::seconds(1));
        // 断线 30 秒后恢复：0.50 持续 4.9 秒，然后 0.60 持续 5.1 秒
        let back = t0 + Duration::seconds(31);
        m.push(back, 0.50);
        m.push(back + Duration::milliseconds(4900), 0.60);
        assert_eq!(
            m.value(back + Duration::seconds(10)),
            None,
            "5.1 秒的尖刺被确认了"
        );
        // 0.60 持续到半个窗口以上：确认
        let v = m.value(back + Duration::milliseconds(15_100));
        assert!(v.is_some_and(|v| (v - 0.60).abs() < 1e-9), "{v:?}");
        // 恢复后价格一直稳定：10 秒照常确认
        let mut s = TimeMedian::new(w);
        s.push(t0, 0.50);
        s.gap(t0 + Duration::seconds(1));
        s.push(back, 0.55);
        let v = s.value(back + Duration::seconds(10));
        assert!(v.is_some_and(|v| (v - 0.55).abs() < 1e-9), "{v:?}");
    }

    /// 盘口每毫秒都在变：窗口里的点数有上限（以前每次变化一个点，20 秒两万个），结果不受影响
    #[test]
    fn time_median_keeps_a_bounded_number_of_points() {
        let mut m = TimeMedian::new(Duration::seconds(20));
        let t0 = Utc::now();
        for i in 0..40_000 {
            let v = if i % 2 == 0 { 0.50 } else { 0.51 };
            m.push(t0 + Duration::milliseconds(i), v);
        }
        assert!(m.buf.len() <= 220, "{}", m.buf.len());
        // 之后稳定在 0.60 超过半个窗口：确认价跟上
        let t1 = t0 + Duration::milliseconds(40_000);
        m.push(t1, 0.60);
        let v = m.value(t1 + Duration::seconds(11)).unwrap();
        assert!((v - 0.60).abs() < 1e-9, "{v}");
    }

    #[test]
    fn time_median_ignores_short_spikes() {
        let mut m = TimeMedian::new(Duration::seconds(20));
        m.push(ts(0), 0.50);
        // 诱导单把参考价推到 0.56，持续 8 秒后撤掉（不到窗口一半）
        m.push(ts(30), 0.56);
        m.push(ts(38), 0.50);
        assert_eq!(m.value(ts(38)), Some(0.50));
        assert_eq!(m.value(ts(34)), Some(0.50), "推上去 4 秒时还是 0.50");
        // 真实变化：持续超过半个窗口才被确认
        m.push(ts(60), 0.55);
        assert_eq!(m.value(ts(65)), Some(0.50));
        assert_eq!(m.value(ts(71)), Some(0.55));
        // 盘口长时间不动：价格仍然有效（窗口开始前的点代表当时的价格）
        assert_eq!(m.value(ts(600)), Some(0.55));
        // 窗口为 0：就是最新值
        let mut z = TimeMedian::new(Duration::zero());
        z.push(ts(0), 0.4);
        z.push(ts(1), 0.6);
        assert_eq!(z.value(ts(1)), Some(0.6));
        z.gap(ts(2));
        assert_eq!(z.value(ts(3)), None);
    }

    #[test]
    fn time_median_needs_real_observation() {
        // 第一帧不会立刻被当成已确认：要观察满半个窗口
        let mut m = TimeMedian::new(Duration::seconds(20));
        m.push(ts(0), 0.56);
        assert_eq!(m.value(ts(0)), None);
        assert_eq!(m.value(ts(9)), None);
        assert_eq!(m.value(ts(10)), Some(0.56));
        assert_eq!(m.first_seen(), Some(0.56));
        // 中断（断线 / 盘口不合格）的时间不算：不会把 0.50 延长到 10 分钟之后
        let mut g = TimeMedian::new(Duration::seconds(20));
        g.push(ts(0), 0.50);
        g.gap(ts(30));
        assert!(!g.is_observing());
        assert_eq!(g.value(ts(35)), Some(0.50), "窗口里还有 15 秒的观察");
        assert_eq!(g.value(ts(45)), None, "只剩 5 秒了");
        g.push(ts(630), 0.60);
        assert_eq!(g.value(ts(630)), None, "恢复后的第一帧也要重新确认");
        assert_eq!(g.first_seen(), Some(0.60), "中断之后重新算“第一次看到”");
        assert_eq!(g.value(ts(641)), Some(0.60));
        // 状态没变的重复 push / gap 不占位置；乱序的丢掉
        g.push(ts(642), 0.60);
        g.push(ts(600), 0.10);
        assert_eq!(g.value(ts(650)), Some(0.60));
    }

    #[test]
    fn top_without_matches_full_copy() {
        let mut b = L2Book::new();
        b.replace(
            [(0.48, 50.0), (0.47, 10.0), (0.45, 5.0)],
            [(0.52, 50.0), (0.53, 20.0)],
            ts(0),
        );
        for own in [
            vec![],
            vec![(QuoteSide::Bid, 0.48, 50.0)],
            vec![(QuoteSide::Bid, 0.48, 50.0), (QuoteSide::Bid, 0.47, 4.0)],
            vec![(QuoteSide::Bid, 0.48, 60.0), (QuoteSide::Ask, 0.52, 49.0)],
            vec![(QuoteSide::Ask, 0.52, 50.0), (QuoteSide::Ask, 0.53, 20.0)],
        ] {
            assert_eq!(b.top_without(&own), b.without(&own).top(), "{own:?}");
        }
    }

    #[test]
    fn removing_own_orders() {
        let mut b = L2Book::new();
        b.replace([(0.45, 100.0), (0.44, 50.0)], [(0.55, 80.0)], ts(0));
        let others = b.without(&[(QuoteSide::Bid, 0.45, 100.0), (QuoteSide::Ask, 0.55, 30.0)]);
        assert_eq!(others.best_bid().unwrap().price, 0.44);
        assert_eq!(
            others.best_ask().unwrap(),
            Level {
                price: 0.55,
                size: 50.0
            }
        );
    }

    #[test]
    fn complement_flips_sides() {
        let mut b = L2Book::new();
        b.replace([(0.30, 10.0)], [(0.35, 20.0)], ts(0));
        let a = b.complement();
        assert!((a.best_bid().unwrap().price - 0.65).abs() < 1e-9);
        assert!((a.best_ask().unwrap().price - 0.70).abs() < 1e-9);
        assert_eq!(a.best_bid().unwrap().size, 20.0);
    }

    #[test]
    fn series_lookup() {
        let mut s = SeriesBuffer::new(Duration::seconds(100));
        s.push(ts(0), 0.50);
        s.push(ts(10), 0.52);
        s.push(ts(20), 0.55);
        assert_eq!(s.at(ts(-1)), None);
        assert_eq!(s.at(ts(0)), Some(0.50));
        assert_eq!(s.at(ts(15)), Some(0.52));
        assert_eq!(s.at(ts(99)), Some(0.55));
        // 过期修剪后仍能回答窗口起点的值
        s.push(ts(200), 0.60);
        assert_eq!(s.at(ts(150)), Some(0.55));
        // 乱序丢弃
        s.push(ts(150), 0.1);
        assert_eq!(s.last().unwrap().1, 0.60);
        // 锚定时刻早于全部数据：用锚定之后第一个点
        assert_eq!(s.first_after(ts(100)), Some(0.60));
        assert_eq!(s.reference_at(ts(1), Duration::seconds(30)), Some(0.55));
    }

    /// 没有数据的时段不沿用之前的值：锚定时刻落在里面时，基准是恢复后的第一个值
    #[test]
    fn series_gaps_are_not_filled_with_the_last_value() {
        let mut s = SeriesBuffer::new(Duration::hours(12));
        s.gap(ts(0)); // 开头的中断没有意义
        assert!(s.is_empty());
        s.push(ts(10), 0.50);
        s.gap(ts(100)); // 断线
        s.gap(ts(150)); // 重复标记不占位置
        assert_eq!(s.len(), 2);
        s.push(ts(400), 0.62); // 恢复，价格已经变了
        let stale = Duration::seconds(30);
        assert_eq!(s.at(ts(50)), Some(0.50));
        assert_eq!(s.at(ts(200)), None, "断线期间没有值");
        assert_eq!(s.first_after(ts(200)), Some(0.62));
        assert_eq!(
            s.reference_at(ts(200), stale),
            Some(0.62),
            "断线已久：用恢复后的值"
        );
        assert_eq!(s.reference_at(ts(99), stale), Some(0.50));
        // 刚断线不久（≤30 秒）：断线前确认过的价格还算数
        assert_eq!(s.reference_at(ts(120), stale), Some(0.50));
        assert_eq!(s.reference_at(ts(131), stale), Some(0.62));
        assert_eq!(s.at(ts(500)), Some(0.62));
        // 还在中断里、已经很久：既没有当时的值，也没有之后的值
        s.gap(ts(600));
        assert_eq!(s.reference_at(ts(700), stale), None);
        assert_eq!(s.last(), Some((ts(400), 0.62)));
        // 事后才发现的中断：时刻早于最后一个点时，从最后一个点起算
        let mut late = SeriesBuffer::new(Duration::hours(12));
        late.push(ts(0), 0.50);
        late.push(ts(40), 0.51);
        late.gap(ts(20));
        assert_eq!(late.at(ts(30)), Some(0.50));
        assert_eq!(late.at(ts(40)), None);
        // 重启恢复的基准补在最前面
        let mut r = SeriesBuffer::new(Duration::hours(12));
        r.seed(ts(5), 0.40);
        r.gap(ts(50));
        r.push(ts(200), 0.41);
        assert_eq!(r.reference_at(ts(5), stale), Some(0.40));
        assert_eq!(r.reference_at(ts(100), stale), Some(0.41));
        // 恢复的基准之后的事并不知道：锚就是那个时刻的才用它，停机期间的锚用恢复后的价格
        // （以前停机期间的任何时刻都会查到停机前的旧价）
        let mut down = SeriesBuffer::new(Duration::hours(12));
        down.seed(ts(0), 0.50);
        down.push(ts(1800), 0.62); // 重启后确认的价格
        assert_eq!(down.reference_at(ts(0), stale), Some(0.50));
        assert_eq!(down.reference_at(ts(1200), stale), Some(0.62));
        assert_eq!(down.at(ts(600)), None);
        // 恢复的基准只代表那一个时刻：之后几秒、几十秒的锚也不能沿用它（停机了多久不知道），
        // 只有正好查那个时刻才用（实时断线的短暂中断仍然沿用断线前的值）
        let mut seed = SeriesBuffer::new(Duration::hours(12));
        seed.seed(ts(0), 0.50);
        seed.push(ts(1800), 0.70);
        assert_eq!(seed.reference_at(ts(0), stale), Some(0.50));
        assert_eq!(seed.reference_at(ts(20), stale), Some(0.70));
        // 最前面已经是一段中断（更早的数据过期被清掉后剩下的）：中断改从基准之后起算，不重复记
        let mut g = SeriesBuffer::new(Duration::seconds(50));
        g.push(ts(0), 0.50);
        g.gap(ts(100));
        g.push(ts(200), 0.60); // 清掉 ts(0)，最前面剩下 ts(100) 起的中断
        g.seed(ts(50), 0.45);
        assert_eq!(g.len(), 3);
        assert_eq!(g.reference_at(ts(50), stale), Some(0.45));
        assert_eq!(g.reference_at(ts(150), stale), Some(0.60));
    }

    /// 断线是事后才发现的：中断时刻可以早于最后一条记录，不能被当成乱序丢掉
    #[test]
    fn time_median_gap_before_the_last_entry_still_ends_the_observation() {
        let mut m = TimeMedian::new(Duration::seconds(20));
        m.push(ts(0), 0.50);
        m.gap(ts(30)); // 第一次断线
        m.push(ts(100), 0.50); // 靠心跳恢复观察（心跳其实是 ts(95) 收到的）
        assert!(m.is_observing());
        // 之后再没有数据。事后发现断线：最后一次确认活着是 ts(95)，早于上面那条记录
        m.gap(ts(95));
        assert!(!m.is_observing(), "不能一直停在“观察中”");
        // 补记的那次观察长度为 0，和第一次断线连成一段
        assert_eq!(m.unobserved_since(), Some(ts(30)));
        // 断线的两分钟不算观察到：恢复后的头几秒没有确认价
        m.push(ts(220), 0.60);
        assert_eq!(m.value(ts(225)), None);
        assert_eq!(m.value(ts(232)), Some(0.60));
    }

    #[test]
    fn series_dedupes_repeated_values() {
        let mut s = SeriesBuffer::new(Duration::hours(12));
        for i in 0..100_000 {
            s.push(ts(i), 0.5);
        }
        assert_eq!(s.len(), 1, "重复值不占内存");
        s.push(ts(100_001), 0.51);
        assert_eq!(s.len(), 2);
        assert_eq!(s.at(ts(50_000)), Some(0.5));
    }
}
