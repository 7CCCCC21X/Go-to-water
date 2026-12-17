//! 配置文件（TOML）。全局参数 + 每场比赛的映射与覆盖项。
//!
//! 每场比赛可以只覆盖部分参数，例如：
//! ```toml
//! [[markets]]
//! id = "..."
//! quoter = { base_size = 20, max_net_shares = 100 }
//! ```
//! 未写的字段沿用全局 `[quoter]`。
//!
//! 所有配置段都拒绝未知字段：把 `max_total_loss` 拼成 `max_total_los` 会直接报错，
//! 而不是悄悄回退到默认值。数值、时长都做范围校验（0 秒的轮询间隔会让 tokio 直接 panic）。

use crate::oms::ReconcileConfig;
use crate::pricing::consensus::{ConsensusConfig, DrawRule};
use crate::risk::RiskConfig;
use crate::strategy::quoter::QuoterConfig;
use crate::strategy::schedule::{Blackout, ScheduleConfig, dur};
use crate::strategy::toxicity::ToxicityConfig;
use anyhow::{Context, Result, anyhow, bail};
use chrono::{DateTime, Duration, Utc};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    Paper,
    Live,
}

/// 模拟盘按哪个盘口撮合。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum PaperFillSource {
    /// Polymarket 参考盘口（默认，不需要 Predict 行情）
    #[default]
    Reference,
    /// Predict 真实盘口（需要配置 predict 行情）
    Venue,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EngineConfig {
    pub mode: Mode,
    /// 定时重新评估的间隔（毫秒）。数据更新也会触发评估。
    pub tick_ms: u64,
    /// 订单寿命（同时不晚于开赛前截止时间和下一个新闻窗口）。
    #[serde(with = "dur")]
    pub order_ttl: Duration,
    /// 新订单至少要剩这么久才下（Predict 要求过期时间至少在 2 分钟之后）。
    #[serde(with = "dur")]
    pub min_order_ttl: Duration,
    /// Poly 数据超过这么久没更新（且连接也没有心跳），视为不可用。
    #[serde(with = "dur")]
    pub poly_max_age: Duration,
    /// 挂单/撤单超过这么久没确认，视为交易所异常。
    #[serde(with = "dur")]
    pub ack_timeout: Duration,
    /// 多个来源给出的开赛时间相差超过此值时告警（引擎始终取最早的）。
    #[serde(with = "dur")]
    pub start_time_tolerance: Duration,
    /// 自家盘口快照最长可用时间。
    #[serde(with = "dur")]
    pub venue_book_max_age: Duration,
    /// 没有新鲜的自家盘口时是否禁止挂单。不填：实盘为 true，模拟盘为 false。
    pub require_venue_book: Option<bool>,
    /// 有持仓时用“卖出”而不是“买另一边”来减仓（释放资金，但两侧会共用一个 token）。
    pub allow_sell_inventory: bool,
    /// 下单被拒后的退避上限。
    #[serde(with = "dur")]
    pub reject_backoff_max: Duration,
    /// 实盘撤单完成后，这段时间内仍按原单剩余量计入风险和资金：撤单前可能已撮合、
    /// 链上还没结算的部分会稍后才出现，不能马上把额度让给新单。模拟盘不用。
    #[serde(with = "dur")]
    pub settle_grace: Duration,
    /// 锚的赔率持续不变、且一直被数据源确认时，多久之后把 Poly 漂移的基准移到当前。
    #[serde(with = "dur")]
    pub drift_rebase_after: Duration,
    /// 参考市场（Polymarket / Kalshi）的确认窗口：用这段时间内按时长加权的中位数当“确认价”。
    /// 持续不到一半窗口的价格（挂一下就撤的诱导单）不会被确认。0 = 不确认（直接用最新价）
    #[serde(with = "dur")]
    pub reference_confirm: Duration,
    /// 状态摘要打印间隔。
    #[serde(with = "dur")]
    pub status_every: Duration,
    /// 状态文件（熔断、持仓现金流 / 已实现盈亏、漂移基准），重启后恢复。实盘必须设置，
    /// 且要放在持久卷上（Railway：`/data/state.json`）。模拟盘、dry-run 自动改名为
    /// `state.paper.json`、`state.dry_run.json`。环境变量 `PREMATCH_STATE_FILE` 可覆盖。
    pub state_file: Option<std::path::PathBuf>,
    /// 模拟盘手续费：fee = paper_fee_rate × min(p, 1−p) × 股数。Predict 挂单方不收手续费，默认 0。
    pub paper_fee_rate: f64,
    /// 模拟盘下单/撤单生效延迟（毫秒）。撤单在途期间仍可能成交。
    pub paper_latency_ms: u64,
    /// 模拟盘：对手价正好等于挂单价时是否算成交（false = 必须穿价，更保守）。
    pub paper_fill_on_touch: bool,
    pub paper_fill_source: PaperFillSource,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            mode: Mode::Paper,
            tick_ms: 1000,
            order_ttl: Duration::minutes(10),
            min_order_ttl: Duration::seconds(135),
            poly_max_age: Duration::seconds(30),
            ack_timeout: Duration::seconds(15),
            start_time_tolerance: Duration::minutes(30),
            venue_book_max_age: Duration::seconds(10),
            require_venue_book: None,
            allow_sell_inventory: false,
            reject_backoff_max: Duration::seconds(60),
            settle_grace: Duration::seconds(20),
            drift_rebase_after: Duration::minutes(15),
            reference_confirm: Duration::seconds(20),
            status_every: Duration::seconds(30),
            state_file: None,
            paper_fee_rate: 0.0,
            paper_latency_ms: 0,
            paper_fill_on_touch: false,
            paper_fill_source: PaperFillSource::Reference,
        }
    }
}

impl EngineConfig {
    pub fn require_venue_book(&self) -> bool {
        self.require_venue_book.unwrap_or(self.mode == Mode::Live)
    }
}

/// The Odds API 轮询档位：距开赛 ≤ within 时，每 every 拉一次。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PollTier {
    #[serde(with = "dur")]
    pub within: Duration,
    #[serde(with = "dur")]
    pub every: Duration,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct OddsApiConfig {
    pub enabled: bool,
    /// 存放 API Key 的环境变量名（不要把 key 写进配置文件）。key 通过 `x-api-key` 请求头发送。
    pub api_key_env: String,
    pub base_url: String,
    pub regions: String,
    /// 非空时用 bookmakers 参数代替 regions（每 10 家公司计 1 个 region 的额度）。
    pub bookmakers: Vec<String>,
    /// 保留额度，不用于常规轮询。剩余额度取自每次响应的 `x-requests-remaining`，
    /// 按“到下月 1 日（官方额度重置日）还剩多少时间”均摊。
    pub reserve_credits: u32,
    /// 同一个 sport 两次请求的最小间隔（含“漂移触发刷新”）。
    #[serde(with = "dur")]
    pub min_interval: Duration,
    /// 按距开赛时间的轮询档位（取最紧的一档）。
    pub tiers: Vec<PollTier>,
    /// 不指定 event_id 时，按队名匹配比赛允许的开赛时间偏差；匹配到多场直接报错跳过。
    #[serde(with = "dur")]
    pub match_window: Duration,
    /// 额度用完后，多久用免费的 /v4/sports 探测一次额度是否恢复。
    #[serde(with = "dur")]
    pub probe_every: Duration,
    /// 连续多少次在响应里找不到这场比赛，就判定锚失效（比赛下架/改期）。
    pub misses_before_lost: u32,
}

impl Default for OddsApiConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            api_key_env: "ODDS_API_KEY".into(),
            base_url: "https://api.the-odds-api.com".into(),
            regions: "eu".into(),
            bookmakers: vec![],
            reserve_credits: 20,
            min_interval: Duration::seconds(60),
            tiers: vec![
                PollTier {
                    within: Duration::hours(1),
                    every: Duration::minutes(2),
                },
                PollTier {
                    within: Duration::hours(4),
                    every: Duration::minutes(10),
                },
                PollTier {
                    within: Duration::hours(48),
                    every: Duration::minutes(30),
                },
            ],
            match_window: Duration::hours(3),
            probe_every: Duration::minutes(15),
            misses_before_lost: 2,
        }
    }
}

/// OddsPapi v5：博彩公司赔率（电竞和传统体育都有）。见 [`crate::feeds::oddspapi`]。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct OddsPapiConfig {
    pub enabled: bool,
    /// 存放 API key 的环境变量名（不要把 key 写进配置文件）。key 用 `X-API-Key` 请求头发送。
    pub api_key_env: String,
    pub base_url: String,
    /// 用哪几家公司的赔率（OddsPapi 的 slug，例如 pinnacle）。必须列出来：官方提醒不限公司时
    /// 一次响应可能有几十 MB。Polymarket、Kalshi 已经作为参考市场接入，不能放进来。
    pub bookmakers: Vec<String>,
    /// 套餐每月能发多少次请求（免费版 250）。OddsPapi 不在响应里告诉剩余次数，
    /// 程序自己计数，记在缓存文件里，重启不清零。
    pub monthly_requests: u32,
    /// 留着不用于常规轮询的次数（给 `check --fetch` 排查问题用）。
    pub reserve_requests: u32,
    /// 计数和缓存文件。不写 = 状态文件所在目录下的 oddspapi.json（没有状态文件就放当前目录）。
    pub cache_file: Option<String>,
    /// 两次拉取的最小间隔（含提前刷新）。
    #[serde(with = "dur")]
    pub min_interval: Duration,
    /// 按距开赛时间的轮询档位（取最紧的一档）。一次请求拉所有比赛，所以按最近的那场算。
    pub tiers: Vec<PollTier>,
    /// 不写 fixture_id 时，按队名找比赛允许的开赛时间偏差；找到多场直接跳过。
    #[serde(with = "dur")]
    pub match_window: Duration,
    /// 连续多少次在响应里找不到这场比赛，就判定这个赔率来源失效（下架、改期）。
    pub misses_before_lost: u32,
}

impl Default for OddsPapiConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            api_key_env: "ODDSPAPI_API_KEY".into(),
            base_url: "https://v5.oddspapi.io".into(),
            bookmakers: ["pinnacle", "1xbet", "bet365", "stake", "thunderpick.io"]
                .into_iter()
                .map(String::from)
                .collect(),
            monthly_requests: 250,
            reserve_requests: 10,
            cache_file: None,
            min_interval: Duration::seconds(60),
            tiers: vec![
                PollTier {
                    within: Duration::hours(2),
                    every: Duration::minutes(3),
                },
                PollTier {
                    within: Duration::hours(48),
                    every: Duration::minutes(20),
                },
            ],
            match_window: Duration::hours(3),
            misses_before_lost: 2,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ManualOddsConfig {
    pub enabled: bool,
    pub path: String,
    #[serde(with = "dur")]
    pub reload_every: Duration,
}

impl Default for ManualOddsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            path: "odds.toml".into(),
            reload_every: Duration::seconds(2),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PolymarketConfig {
    pub enabled: bool,
    pub ws_url: String,
    pub gamma_url: String,
    /// 计算深度时，中间价上下各取多少。
    pub depth_band: f64,
    /// 参考价 = 每侧吃掉前这么多 USDT 挂单的加权均价的中点（冲击价）。最前面的小单推不动它。
    pub impact_notional: f64,
    #[serde(with = "dur")]
    pub ping_every: Duration,
    /// 多久重新查一次 Gamma（开赛时间、是否关闭/停止接单）。
    #[serde(with = "dur")]
    pub gamma_recheck_every: Duration,
}

impl Default for PolymarketConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            ws_url: "wss://ws-subscriptions-clob.polymarket.com/ws/market".into(),
            gamma_url: "https://gamma-api.polymarket.com".into(),
            depth_band: 0.03,
            impact_notional: 50.0,
            ping_every: Duration::seconds(5),
            gamma_recheck_every: Duration::minutes(10),
        }
    }
}

/// Kalshi 参考市场（只读公开行情，不需要账户）。接口格式已对照官方文档 docs.kalshi.com
/// 和真实返回核对（2026-12-08）：价格是美元字符串，订单簿只给 YES / NO 两边的买单。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct KalshiConfig {
    pub enabled: bool,
    /// 官方推荐 https://external-api.kalshi.com/trade-api/v2（也支持 https://api.elections.kalshi.com/trade-api/v2）
    pub base_url: String,
    /// 拉订单簿的间隔（所有市场一次批量请求）。
    #[serde(with = "dur")]
    pub poll_every: Duration,
    /// 多久重新查一次市场状态（是否还在交易）。
    #[serde(with = "dur")]
    pub recheck_every: Duration,
    pub depth_band: f64,
    /// 同 polymarket.impact_notional。
    pub impact_notional: f64,
}

impl Default for KalshiConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            base_url: "https://external-api.kalshi.com/trade-api/v2".into(),
            poll_every: Duration::seconds(3),
            recheck_every: Duration::minutes(10),
            depth_band: 0.03,
            impact_notional: 50.0,
        }
    }
}

/// Predict.fun 接口。路径、请求/响应格式、鉴权、限流均已对照官方文档（dev.predict.fun）核对；
/// 实盘仍需你在测试网或用 `--dry-run` 跑通后，把 `endpoints_verified` 设为 true 才会真正下单。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PredictConfig {
    /// 主网 https://api.predict.fun ；测试网 https://api-testnet.predict.fun （不需要 API key）
    pub base_url: String,
    pub api_key_env: String,
    pub private_key_env: String,
    /// 56 = BNB 主网，97 = 测试网
    pub chain_id: u64,
    /// 持仓所在地址；为空则用私钥对应的 EOA（目前只支持 EOA 签名）。
    pub maker_address: String,
    pub endpoints_verified: bool,
    pub use_jwt: bool,
    pub api_key_header: String,
    pub auth_message_path: String,
    pub auth_path: String,
    pub market_path: String,
    pub orderbook_path: String,
    pub create_order_path: String,
    pub cancel_orders_path: String,
    pub cancel_by_hash_path: String,
    pub orders_path: String,
    pub order_by_hash_path: String,
    pub positions_path: String,
    /// 读链上余额（持仓核对、USDT 余额）的 BNB RPC。为空则按 chain_id 用公共节点
    /// （56 主网、97 测试网）；启动时会用 eth_chainId 核对节点所在的链。
    pub rpc_url: String,
    /// USDT 合约地址；为空则按 chain_id 用官方地址。
    pub usdt_address: String,
    /// 签名进订单的 nonce：除非你在交易所合约上提高过 nonce，否则是 0。
    pub nonce: u64,
    /// 挂单只做 maker：会立即成交的单不会进簿（`rejectedPostOnly`）。强烈建议保持 true。
    pub post_only: bool,
    /// 自成交保护：CANCEL_TAKER / CANCEL_MAKER / CANCEL_BOTH；空字符串表示不设置。
    pub self_trade_prevention: String,
    #[serde(with = "dur")]
    pub book_poll_every: Duration,
    /// 拉取自己的 OPEN 订单（成交量 amountFilled、被拒/取消检测）的间隔。
    #[serde(with = "dur")]
    pub orders_poll_every: Duration,
    /// 拉取市场状态（tradingStatus / status）的间隔。
    #[serde(with = "dur")]
    pub market_poll_every: Duration,
    /// 链上余额核对间隔。
    #[serde(with = "dur")]
    pub balance_poll_every: Duration,
    /// JWT 有效期 24 小时，提前刷新。
    #[serde(with = "dur")]
    pub jwt_refresh_every: Duration,
    /// 订单终结后继续跟踪多久（撤单前已撮合、等待链上结算的成交可能稍后才计入 amountFilled）。
    #[serde(with = "dur")]
    pub settle_watch: Duration,
    pub place_concurrency: usize,
    pub cancel_concurrency: usize,
}

impl PredictConfig {
    /// 实际使用的 RPC：配置了就用配置的；否则按 chain_id 选公共节点。
    pub fn effective_rpc_url(&self) -> anyhow::Result<String> {
        let url = self.rpc_url.trim();
        if !url.is_empty() {
            return Ok(url.to_string());
        }
        match self.chain_id {
            56 => Ok("https://bsc-dataseed.bnbchain.org/".into()),
            97 => Ok("https://data-seed-prebsc-1-s1.bnbchain.org:8545/".into()),
            other => anyhow::bail!("chain_id = {other}：没有默认 RPC，请设置 predict.rpc_url"),
        }
    }
}

impl Default for PredictConfig {
    fn default() -> Self {
        Self {
            base_url: "https://api.predict.fun".into(),
            api_key_env: "PREDICT_API_KEY".into(),
            private_key_env: "PREDICT_PRIVATE_KEY".into(),
            chain_id: 56,
            maker_address: String::new(),
            endpoints_verified: false,
            use_jwt: true,
            api_key_header: "x-api-key".into(),
            auth_message_path: "/v1/auth/message".into(),
            auth_path: "/v1/auth".into(),
            market_path: "/v1/markets/{market_id}".into(),
            orderbook_path: "/v1/markets/{market_id}/orderbook".into(),
            create_order_path: "/v1/orders".into(),
            cancel_orders_path: "/v1/orders/remove".into(),
            cancel_by_hash_path: "/v1/orders/remove-by-hash".into(),
            orders_path: "/v1/orders".into(),
            order_by_hash_path: "/v1/orders/{hash}".into(),
            positions_path: "/v1/positions".into(),
            rpc_url: String::new(),
            usdt_address: String::new(),
            nonce: 0,
            post_only: true,
            self_trade_prevention: "CANCEL_TAKER".into(),
            book_poll_every: Duration::seconds(2),
            orders_poll_every: Duration::seconds(2),
            market_poll_every: Duration::seconds(30),
            balance_poll_every: Duration::seconds(10),
            jwt_refresh_every: Duration::hours(20),
            settle_watch: Duration::seconds(60),
            place_concurrency: 4,
            cancel_concurrency: 8,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct MarketPolymarket {
    /// A 结果对应的 CLOB token id（必须和 A 是同一个结果！）
    #[serde(default)]
    pub token_a: Option<String>,
    /// 可选：Gamma 市场 slug，用来自动查 token id、开赛时间和市场是否还在接单。
    #[serde(default)]
    pub slug: Option<String>,
    /// Poly 上 A 结果的名字（默认用 outcome_a）。
    #[serde(default)]
    pub outcome_a_name: Option<String>,
}

impl MarketPolymarket {
    /// 填好的 token_a：去掉首尾空白后是十进制的 token id。没填、占位符（“填写…”）、格式不对的都算没有。
    ///
    /// 模板里留着的占位符 token 不能挡住填好的 slug：以前只要 `token_a` 有值就直接拿去订阅行情，
    /// 占位符也一样，这场比赛就永远收不到 Polymarket 盘口（`check` 却显示有这个参考市场）。
    pub fn token(&self) -> Option<&str> {
        self.token_a
            .as_deref()
            .map(str::trim)
            .filter(|t| is_uint256_dec(t))
    }

    /// 填好的 slug（不是占位符）。
    pub fn slug_filled(&self) -> Option<&str> {
        self.slug
            .as_deref()
            .map(str::trim)
            .filter(|s| !is_placeholder(s))
    }
}

/// 这场比赛在 Kalshi 上的市场。Kalshi 每场比赛是一个事件，里面每支队伍一个市场（YES = 该队赢）。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct MarketKalshi {
    /// 市场 ticker，例如 KXCS2GAME-26DEC081300WBTAVP-VP。用 A 队的市场（YES = A 赢）；
    /// 填成 B 队的也行，程序按队名自动换算
    #[serde(default)]
    pub ticker: Option<String>,
    /// 或者只填事件 ticker（例如 KXCS2GAME-26DEC081300WBTAVP），按队名自动找 A 队的市场
    #[serde(default)]
    pub event: Option<String>,
    /// Kalshi 上 A 队的名字（默认用 outcome_a）
    #[serde(default)]
    pub outcome_a_name: Option<String>,
    /// Kalshi 上 B 队的名字（默认用 outcome_b）。两队的名字都要对得上，防止填成别的比赛
    #[serde(default)]
    pub outcome_b_name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct MarketOddsApi {
    pub sport_key: String,
    #[serde(default)]
    pub event_id: Option<String>,
    /// 数据源里 A、B（以及可选的平局）的名字，顺序 = [A, B, (Draw)]。三路需要市场的 draw_rule。
    pub names: Vec<String>,
}

/// 一场比赛在 OddsPapi 上的映射。电竞比赛不写也会自动接（按 sport 推断项目、按队名找比赛）。
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct MarketOddsPapi {
    /// OddsPapi 的 sportId。电竞可以不写：按市场的 sport 推断（cs2 → 17、dota2 → 16、lol → 18、
    /// valorant → 61 …）；传统体育要写（篮球 11、冰球 15、网球 12 …）。
    #[serde(default)]
    pub sport_id: Option<u32>,
    /// OddsPapi 的 fixtureId（id 开头的字符串）。不写时按队名和开赛时间自动找。
    #[serde(default)]
    pub fixture_id: Option<String>,
    /// OddsPapi 上 A、B（以及可选的平局）的名字，顺序 = [A, B, (平局)]。不写 = [outcome_a, outcome_b]。
    /// 三个名字 = 三路盘（常规时间胜平负），需要市场的 draw_rule。
    #[serde(default)]
    pub names: Vec<String>,
    /// 用哪个盘口：`winner`（默认，整场胜负）或 `to_qualify`（足球淘汰赛“谁晋级”，含加时和点球）。
    #[serde(default)]
    pub market: PapiMarket,
}

/// OddsPapi 上用哪个盘口。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PapiMarket {
    /// 整场胜负：两路 `moneyline`（含加时），三路 `1x2`（常规时间）
    #[default]
    Winner,
    /// 足球淘汰赛谁晋级（`toqualify`，含加时和点球）：只有两路
    ToQualify,
}

/// 一场比赛实际怎么接 OddsPapi（全局开关开着、项目确定）。见 [`AppConfig::oddspapi_target`]。
#[derive(Debug, Clone, PartialEq)]
pub struct OddsPapiTarget {
    pub sport_id: u32,
    /// [A, B] 或 [A, B, 平局]
    pub names: Vec<String>,
    pub fixture_id: Option<String>,
    pub market: PapiMarket,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BookOutcome {
    A,
    B,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct MarketPredict {
    /// Predict 市场 id（整数）。
    pub market_id: String,
    /// A / B 结果的链上 token id（十进制字符串，= 市场 outcomes[].onChainId）。
    pub token_a: String,
    pub token_b: String,
    /// Predict 上 A / B 结果的名字（与 outcome_a/outcome_b 写法不同时填）。
    #[serde(default)]
    pub outcome_a_name: Option<String>,
    #[serde(default)]
    pub outcome_b_name: Option<String>,
    /// 以下字段可省略：实盘启动时从 GET /v1/markets/{id} 读取并核对。
    #[serde(default)]
    pub neg_risk: Option<bool>,
    #[serde(default)]
    pub yield_bearing: Option<bool>,
    #[serde(default)]
    pub fee_rate_bps: Option<u32>,
    /// 订单簿以哪个结果计价（官方：indexSet = 1 的结果）。
    #[serde(default)]
    pub book_outcome: Option<BookOutcome>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct InitialPosition {
    #[serde(default)]
    pub a: f64,
    #[serde(default)]
    pub b: f64,
    /// 已投入的现金（正数），用于计算最坏亏损。
    #[serde(default)]
    pub cost: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketConfig {
    pub id: String,
    pub sport: String,
    /// 使用哪套时间表（`[schedules.<name>]`）。
    pub schedule: String,
    pub start_time: DateTime<Utc>,
    pub outcome_a: String,
    pub outcome_b: String,
    /// 三地（Predict / Poly / 博彩）的盘口类型和弃赛、改期、加时、平局规则都核对过才设为 true。
    #[serde(default)]
    pub settlement_verified: bool,
    /// 三路赔率（含平局）时必填：平局时我们挂单的市场怎么结算。
    #[serde(default)]
    pub draw_rule: Option<DrawRule>,
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub quoter: Option<toml::Table>,
    /// 这场的赔率共识参数覆盖（写法同 [consensus]），优先于 [consensus_by_sport]。
    #[serde(default)]
    pub consensus: Option<toml::Table>,
    #[serde(default)]
    pub blackouts: Vec<Blackout>,
    #[serde(default)]
    pub polymarket: Option<MarketPolymarket>,
    #[serde(default)]
    pub kalshi: Option<MarketKalshi>,
    #[serde(default)]
    pub odds_api: Option<MarketOddsApi>,
    #[serde(default)]
    pub oddspapi: Option<MarketOddsPapi>,
    #[serde(default)]
    pub predict: Option<MarketPredict>,
    #[serde(default)]
    pub initial_position: Option<InitialPosition>,
    /// true：这场不受 [selection] 的比赛等级规则限制。
    #[serde(default)]
    pub ignore_tier_rules: bool,
}

/// 拿不到比赛等级时怎么办。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum UnknownTier {
    /// 照做（默认；传统体育通常没有等级）
    #[default]
    Allow,
    /// 不做
    Skip,
}

/// 按 Polymarket 的比赛等级挑比赛（电竞：`eventMetadata.leagueTier`，1 最高、5 最低）。见 [`crate::selection`]。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SelectionConfig {
    /// 只做等级 ≤ 此值的比赛（1–5；5 = 不限）。
    pub max_tier: u8,
    pub unknown_tier: UnknownTier,
    /// 联赛名包含这些关键词（不分大小写）的比赛不看等级、一律放行。
    pub allow_leagues: Vec<String>,
    /// 联赛名包含这些关键词的比赛一律不做（优先于 allow_leagues）。
    pub deny_leagues: Vec<String>,
    /// 按等级覆盖报价参数：键是等级 "1"–"5"，写法同市场里的 `quoter = {...}`。
    /// 优先级：全局 [quoter] < 等级覆盖 < 市场自己的覆盖。不能改 tick（那是市场属性）。
    pub tier_quoter: BTreeMap<String, toml::Table>,
}

impl Default for SelectionConfig {
    fn default() -> Self {
        Self {
            max_tier: 5,
            unknown_tier: UnknownTier::Allow,
            allow_leagues: vec![],
            deny_leagues: vec![],
            tier_quoter: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct AppConfig {
    pub engine: EngineConfig,
    pub risk: RiskConfig,
    pub consensus: ConsensusConfig,
    /// 按项目覆盖 [consensus]：键是 `esports`（所有电竞）、项目大类（`soccer`、`basketball`、
    /// `icehockey`……）或者市场的 sport 原文（例如 `cs2`、`soccer_epl`）。依次叠加：
    /// 全局 < esports < 大类 < sport 原文 < 这场自己的 `consensus = {...}`。写了的字段整个替换。
    pub consensus_by_sport: BTreeMap<String, toml::Table>,
    pub quoter: QuoterConfig,
    pub toxicity: ToxicityConfig,
    pub reconcile: ReconcileConfig,
    pub schedules: BTreeMap<String, ScheduleConfig>,
    pub odds_api: OddsApiConfig,
    pub oddspapi: OddsPapiConfig,
    pub manual_odds: ManualOddsConfig,
    pub polymarket: PolymarketConfig,
    pub kalshi: KalshiConfig,
    pub predict: PredictConfig,
    pub selection: SelectionConfig,
    /// 数据源监控（谁变价最多、联动时谁先动），只读，不影响报价
    pub monitor: crate::monitor::MonitorConfig,
    pub markets: Vec<MarketConfig>,
}

/// 看起来像没填的占位符。
pub fn is_placeholder(s: &str) -> bool {
    let t = s.trim();
    t.is_empty() || t.contains("填写") || t.contains("TODO") || t.contains("YOUR_")
}

/// 合法的十进制 uint256（不超过 78 位）。
pub fn is_uint256_dec(s: &str) -> bool {
    let t = s.trim();
    !t.is_empty() && t.len() <= 78 && t.bytes().all(|b| b.is_ascii_digit())
}

impl AppConfig {
    /// 这场比赛实际会接哪些参考市场（全局开关开着，且这场填了有效的映射）。
    pub fn references_for(&self, m: &MarketConfig) -> Vec<crate::pricing::book::RefSource> {
        use crate::pricing::book::RefSource;
        let filled = |x: &Option<String>| x.as_deref().is_some_and(|v| !is_placeholder(v));
        let mut out = Vec::new();
        if self.polymarket.enabled
            && m.polymarket
                .as_ref()
                .is_some_and(|p| p.token().is_some() || p.slug_filled().is_some())
        {
            out.push(RefSource::Polymarket);
        }
        if self.kalshi.enabled
            && m.kalshi
                .as_ref()
                .is_some_and(|k| filled(&k.ticker) || filled(&k.event))
        {
            out.push(RefSource::Kalshi);
        }
        out
    }

    /// 这场比赛怎么接 OddsPapi；不接返回 None。
    /// - 全局 `[oddspapi]` 没开：不接；
    /// - 写了 `[markets.oddspapi]`：接，项目用 sport_id，没写就按 sport 推断；
    /// - 没写：只有电竞自动接（The Odds API 没有电竞）。传统体育一般已经有 The Odds API，
    ///   自动再接一份会多花两边的额度，要用就写 `[markets.oddspapi]`。
    pub fn oddspapi_target(&self, m: &MarketConfig) -> Option<OddsPapiTarget> {
        use crate::feeds::oddspapi::{is_esport, sport_id_for};
        if !self.oddspapi.enabled {
            return None;
        }
        let (sport_id, names, fixture_id, market) = match &m.oddspapi {
            Some(o) => (
                o.sport_id.or_else(|| sport_id_for(&m.sport))?,
                o.names.clone(),
                o.fixture_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|f| !is_placeholder(f))
                    .map(String::from),
                o.market,
            ),
            None => {
                let id = sport_id_for(&m.sport).filter(|id| is_esport(*id))?;
                (id, vec![], None, PapiMarket::Winner)
            }
        };
        let names = if names.is_empty() {
            vec![m.outcome_a.clone(), m.outcome_b.clone()]
        } else {
            names
        };
        Some(OddsPapiTarget {
            sport_id,
            names,
            fixture_id,
            market,
        })
    }

    /// OddsPapi 缓存（请求计数、盘口目录、找到的比赛）文件的位置。
    /// `state_file` = 实际生效的状态文件（环境变量 PREMATCH_STATE_FILE 优先于配置）。
    pub fn oddspapi_cache_path(&self, state_file: Option<&Path>) -> std::path::PathBuf {
        if let Some(p) = self
            .oddspapi
            .cache_file
            .as_deref()
            .map(str::trim)
            .filter(|p| !p.is_empty())
        {
            return p.into();
        }
        match state_file.and_then(Path::parent) {
            Some(dir) if !dir.as_os_str().is_empty() => dir.join("oddspapi.json"),
            _ => "oddspapi.json".into(),
        }
    }

    /// 停用（enabled = false）的市场在 Predict 上的 token → 市场 id。实盘启动时这些 token 上的
    /// 遗留挂单也要撤掉：停用的市场不报价、不记账，挂单留在簿上成交了没人知道。
    pub fn disabled_predict_tokens(
        &self,
    ) -> std::collections::HashMap<String, crate::types::MarketId> {
        self.markets
            .iter()
            .filter(|m| m.enabled == Some(false))
            .filter_map(|m| Some((m, m.predict.as_ref()?)))
            .flat_map(|(m, p)| {
                [p.token_a.trim(), p.token_b.trim()]
                    .into_iter()
                    .filter(|t| is_uint256_dec(t))
                    .map(move |t| (t.to_string(), m.id.clone()))
            })
            .collect()
    }

    /// 模拟盘按参考盘口撮合时用哪个参考市场：优先 Polymarket，没有就用 Kalshi。
    pub fn paper_reference_for(&self, m: &MarketConfig) -> Option<crate::pricing::book::RefSource> {
        self.references_for(m).into_iter().next()
    }

    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("读取配置 {}", path.display()))?;
        Self::parse(&text)
    }

    /// 按优先级选配置来源：
    /// 1. `path`：`--config` 或环境变量 `PREMATCH_CONFIG` 给的文件；
    /// 2. `inline`：环境变量 `PREMATCH_CONFIG_TOML` 里的整段配置（云平台用：仓库是公开的，
    ///    真实配置不进 git）；
    /// 3. 当前目录的 `config.toml`。
    ///
    /// 1 和 2 同时给会报错，免得搞不清实际用的是哪一份。
    pub fn load_from(path: Option<&Path>, inline: Option<&str>) -> Result<Self> {
        let inline = inline.filter(|s| !s.trim().is_empty());
        match (path, inline) {
            (Some(p), Some(_)) => bail!(
                "同时给了配置文件 {}（--config / PREMATCH_CONFIG）和环境变量 PREMATCH_CONFIG_TOML，只能用一个",
                p.display()
            ),
            (Some(p), None) => Self::load(p),
            (None, Some(text)) => {
                Self::parse(text).context("配置来自环境变量 PREMATCH_CONFIG_TOML")
            }
            (None, None) => {
                let p = Path::new("config.toml");
                if !p.exists() {
                    bail!(
                        "没有配置：当前目录没有 config.toml。用 --config 指定文件，或设置环境变量 \
                         PREMATCH_CONFIG（文件路径）/ PREMATCH_CONFIG_TOML（整段配置内容）"
                    );
                }
                Self::load(p)
            }
        }
    }

    pub fn parse(text: &str) -> Result<Self> {
        let mut cfg: AppConfig = toml::from_str(text).context("解析配置")?;
        cfg.schedules
            .entry("esports".into())
            .or_insert_with(ScheduleConfig::esports_default);
        cfg.schedules
            .entry("traditional".into())
            .or_insert_with(ScheduleConfig::traditional_default);
        cfg.schedules
            .entry("soccer".into())
            .or_insert_with(ScheduleConfig::soccer_default);
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn active_markets(&self) -> impl Iterator<Item = &MarketConfig> {
        self.markets.iter().filter(|m| m.enabled.unwrap_or(true))
    }

    /// 某个等级的报价参数覆盖（[selection.tier_quoter."N"]）。
    pub fn tier_override(&self, tier: Option<u8>) -> Option<&toml::Table> {
        self.selection.tier_quoter.get(&tier?.to_string())
    }

    /// 全局 [quoter] → 等级覆盖 → 该场比赛自己的覆盖。
    pub fn quoter_for_tier(&self, m: &MarketConfig, tier: Option<u8>) -> Result<QuoterConfig> {
        // ignore_tier_rules：这场不受比赛等级规则约束，等级对应的报价参数也不套用
        let tier = tier.filter(|_| !m.ignore_tier_rules);
        quoter_with_overrides(&self.quoter, self.tier_override(tier), m.quoter.as_ref())
            .with_context(|| format!("市场 {} 的 quoter 覆盖项（等级 {tier:?}）", m.id))
    }

    /// 全局 [quoter] 合并该场比赛的覆盖项（不考虑等级）。
    pub fn quoter_for(&self, m: &MarketConfig) -> Result<QuoterConfig> {
        match &m.quoter {
            None => Ok(self.quoter.clone()),
            Some(over) => {
                merge(&self.quoter, over).with_context(|| format!("市场 {} 的 quoter 覆盖项", m.id))
            }
        }
    }

    /// 这场比赛用的赔率共识参数：全局 [consensus]，叠加 [consensus_by_sport] 里匹配的项
    /// （见 [`sport_keys`]），再叠加这场自己的 `consensus = {...}`。
    pub fn consensus_for(&self, m: &MarketConfig) -> Result<ConsensusConfig> {
        let mut c = self.consensus.clone();
        for key in sport_keys(&m.sport) {
            if let Some(over) = self.consensus_by_sport.get(&key) {
                c = merge(&c, over).with_context(|| format!("consensus_by_sport.{key}"))?;
            }
        }
        if let Some(over) = &m.consensus {
            c = merge(&c, over).with_context(|| format!("市场 {} 的 consensus 覆盖项", m.id))?;
        }
        Ok(c)
    }

    pub fn schedule_for(&self, m: &MarketConfig) -> Result<&ScheduleConfig> {
        self.schedules
            .get(&m.schedule)
            .ok_or_else(|| anyhow!("市场 {} 引用了不存在的时间表 '{}'", m.id, m.schedule))
    }

    pub fn validate(&self) -> Result<()> {
        let sel = &self.selection;
        if !(1..=5).contains(&sel.max_tier) {
            bail!("selection.max_tier 必须在 1–5 之间（1 最高，5 = 不限）");
        }
        for (k, over) in &sel.tier_quoter {
            if !matches!(k.as_str(), "1" | "2" | "3" | "4" | "5") {
                bail!("selection.tier_quoter 的键必须是等级 \"1\"–\"5\"，收到 {k:?}");
            }
            if over.contains_key("tick") {
                bail!("selection.tier_quoter.\"{k}\" 不能改 tick：tick 是 Predict 市场的属性");
            }
            let q = quoter_with_overrides(&self.quoter, Some(over), None)
                .with_context(|| format!("selection.tier_quoter.\"{k}\""))?;
            validate_quoter(&q).with_context(|| format!("selection.tier_quoter.\"{k}\""))?;
        }

        let e = &self.engine;
        positive("engine.order_ttl", e.order_ttl)?;
        positive("engine.min_order_ttl", e.min_order_ttl)?;
        positive("engine.poly_max_age", e.poly_max_age)?;
        positive("engine.ack_timeout", e.ack_timeout)?;
        positive("engine.venue_book_max_age", e.venue_book_max_age)?;
        positive("engine.reject_backoff_max", e.reject_backoff_max)?;
        positive("engine.drift_rebase_after", e.drift_rebase_after)?;
        positive("engine.status_every", e.status_every)?;
        if e.tick_ms == 0 {
            bail!("engine.tick_ms 必须大于 0");
        }
        if e.min_order_ttl > e.order_ttl {
            bail!("engine.min_order_ttl 不能大于 order_ttl");
        }
        if e.mode == Mode::Live && e.min_order_ttl < Duration::seconds(120) {
            bail!("实盘 engine.min_order_ttl 至少 120 秒（Predict 拒绝 2 分钟内过期的订单）");
        }
        finite_range("engine.paper_fee_rate", e.paper_fee_rate, 0.0, 0.1)?;

        let r = &self.risk;
        if !(r.max_event_loss.is_finite() && r.max_event_loss > 0.0) {
            bail!("risk.max_event_loss 必须是正数");
        }
        if !(r.max_total_loss.is_finite() && r.max_total_loss >= r.max_event_loss) {
            bail!("risk.max_total_loss 必须 ≥ max_event_loss");
        }
        finite_range("risk.collateral_reserve", r.collateral_reserve, 0.0, 0.99)?;

        validate_consensus(&self.consensus).context("consensus")?;
        for key in self.consensus_by_sport.keys() {
            let c = merge(&self.consensus, &self.consensus_by_sport[key])
                .with_context(|| format!("consensus_by_sport.{key}"))?;
            validate_consensus(&c).with_context(|| format!("consensus_by_sport.{key}"))?;
        }
        for m in &self.markets {
            let c = self.consensus_for(m)?;
            validate_consensus(&c).with_context(|| format!("市场 {} 的赔率共识参数", m.id))?;
        }

        let t = &self.toxicity;
        if !(t.horizon_secs > 0 && t.ewma_alpha > 0.0 && t.ewma_alpha <= 1.0 && t.burst_fills >= 1)
        {
            bail!("toxicity: horizon_secs > 0, 0 < ewma_alpha ≤ 1, burst_fills ≥ 1");
        }
        if ![
            t.decay_half_life_secs,
            t.penalty_k,
            t.max_penalty,
            t.alarm_threshold,
        ]
        .iter()
        .all(|v| v.is_finite())
            || t.decay_half_life_secs <= 0.0
            || t.penalty_k < 0.0
            || t.max_penalty < 0.0
            || t.burst_window_secs <= 0
        {
            bail!(
                "toxicity: decay_half_life_secs > 0、penalty_k ≥ 0、max_penalty ≥ 0、burst_window_secs > 0，且都是有限数"
            );
        }
        // 报警线是“平均每股被对手赚走多少”：必须是负数，正数会让每一笔成交都触发冷却
        if t.alarm_threshold >= 0.0 {
            bail!(
                "toxicity.alarm_threshold 必须是负数（例如 -0.02），当前 {}",
                t.alarm_threshold
            );
        }
        if t.horizon_secs > 86_400 || t.burst_window_secs > 86_400 {
            bail!("toxicity.horizon_secs / burst_window_secs 不能超过一天");
        }
        // 全局 [quoter] 本身也要合法（没有市场、或每个市场都覆盖了某些字段时也要查）
        validate_quoter(&self.quoter).context("[quoter]")?;
        let pm = &self.polymarket;
        if !(pm.depth_band.is_finite() && pm.depth_band > 0.0 && pm.depth_band <= 0.5) {
            bail!("polymarket.depth_band 必须在 (0, 0.5]");
        }
        if !(pm.impact_notional.is_finite() && pm.impact_notional > 0.0) {
            bail!("polymarket.impact_notional 必须是正数（USDT）");
        }
        let k = &self.kalshi;
        if !(k.depth_band.is_finite() && k.depth_band > 0.0 && k.depth_band <= 0.5) {
            bail!("kalshi.depth_band 必须在 (0, 0.5]");
        }
        if !(k.impact_notional.is_finite() && k.impact_notional > 0.0) {
            bail!("kalshi.impact_notional 必须是正数（USDT）");
        }
        positive("kalshi.poll_every", k.poll_every)?;
        positive("kalshi.recheck_every", k.recheck_every)?;
        // 轮询比“数据过期”的判断还慢的话，Kalshi 会在可用 / 过期之间来回跳
        if k.enabled && k.poll_every * 3 > self.engine.poly_max_age {
            bail!(
                "kalshi.poll_every（{}s）太慢：不能超过 engine.poly_max_age（{}s）的三分之一",
                k.poll_every.num_seconds(),
                self.engine.poly_max_age.num_seconds()
            );
        }
        if self.engine.reference_confirm < Duration::zero()
            || self.engine.reference_confirm > Duration::minutes(10)
        {
            bail!("engine.reference_confirm 必须在 0 到 10 分钟之间");
        }
        for m in &self.markets {
            if let Some(kx) = &m.kalshi
                && kx.ticker.as_deref().is_none_or(is_placeholder)
                && kx.event.as_deref().is_none_or(is_placeholder)
                && m.enabled != Some(false)
                && self.kalshi.enabled
            {
                bail!("市场 {} 的 [markets.kalshi] 要填 ticker 或 event", m.id);
            }
        }
        let mo = &self.monitor;
        finite_range("monitor.move_cents", mo.move_cents, 0.1, 20.0)?;
        if mo.window <= Duration::zero() || mo.window > Duration::hours(1) {
            bail!("monitor.window 必须在 0 到 1 小时之间");
        }
        positive("monitor.report_every", mo.report_every)?;
        let rc = &self.reconcile;
        if !(rc.size_tolerance >= 0.0 && rc.size_tolerance < 1.0 && rc.price_tolerance_ticks >= 0.0)
        {
            bail!("reconcile: 0 ≤ size_tolerance < 1, price_tolerance_ticks ≥ 0");
        }
        // 无穷大的容差 = 旧单永远“够接近”，价格怎么变都不撤
        finite_range(
            "reconcile.price_tolerance_ticks",
            rc.price_tolerance_ticks,
            0.0,
            100.0,
        )?;

        for (name, s) in &self.schedules {
            s.validate().map_err(|e| anyhow!("时间表 {name}: {e}"))?;
        }

        let o = &self.odds_api;
        positive("odds_api.min_interval", o.min_interval)?;
        positive("odds_api.match_window", o.match_window)?;
        positive("odds_api.probe_every", o.probe_every)?;
        for tier in &o.tiers {
            positive("odds_api.tiers.every", tier.every)?;
            positive("odds_api.tiers.within", tier.within)?;
        }
        let op = &self.oddspapi;
        positive("oddspapi.min_interval", op.min_interval)?;
        positive("oddspapi.match_window", op.match_window)?;
        for tier in &op.tiers {
            positive("oddspapi.tiers.every", tier.every)?;
            positive("oddspapi.tiers.within", tier.within)?;
        }
        if op.enabled {
            if op.monthly_requests <= op.reserve_requests {
                bail!(
                    "oddspapi.monthly_requests（{}）必须大于 reserve_requests（{}）",
                    op.monthly_requests,
                    op.reserve_requests
                );
            }
            if op.misses_before_lost == 0 {
                bail!("oddspapi.misses_before_lost 必须 ≥ 1");
            }
            if op.bookmakers.is_empty() {
                bail!(
                    "oddspapi.bookmakers 不能为空：要列出用哪几家公司（例如 [\"pinnacle\"]），不列时一次响应可能有几十 MB"
                );
            }
            for b in &op.bookmakers {
                let s = b.trim();
                if s.is_empty() || s.contains(|c: char| c == ',' || c.is_whitespace()) {
                    bail!("oddspapi.bookmakers 里的 {b:?} 不是合法的公司 slug");
                }
                if crate::feeds::oddspapi::is_reference_book(s) {
                    bail!(
                        "oddspapi.bookmakers 不能有 {s}：它已经作为参考市场接入，再算进公允价会重复计算"
                    );
                }
            }
        }
        positive("manual_odds.reload_every", self.manual_odds.reload_every)?;
        positive("polymarket.ping_every", self.polymarket.ping_every)?;
        positive(
            "polymarket.gamma_recheck_every",
            self.polymarket.gamma_recheck_every,
        )?;
        let p = &self.predict;
        for (name, d) in [
            ("predict.book_poll_every", p.book_poll_every),
            ("predict.orders_poll_every", p.orders_poll_every),
            ("predict.market_poll_every", p.market_poll_every),
            ("predict.balance_poll_every", p.balance_poll_every),
            ("predict.jwt_refresh_every", p.jwt_refresh_every),
            ("predict.settle_watch", p.settle_watch),
        ] {
            positive(name, d)?;
        }
        if p.jwt_refresh_every >= Duration::hours(24) {
            bail!("predict.jwt_refresh_every 必须小于 24 小时（JWT 只有 24 小时有效期）");
        }
        if p.place_concurrency == 0 || p.cancel_concurrency == 0 {
            bail!("predict.place_concurrency / cancel_concurrency 必须 ≥ 1");
        }
        if !p.self_trade_prevention.is_empty()
            && !["CANCEL_TAKER", "CANCEL_MAKER", "CANCEL_BOTH"]
                .contains(&p.self_trade_prevention.as_str())
        {
            bail!(
                "predict.self_trade_prevention 只能是 CANCEL_TAKER / CANCEL_MAKER / CANCEL_BOTH 或空"
            );
        }

        let mut ids = HashSet::new();
        if !matches!(p.chain_id, 56 | 97) && p.rpc_url.trim().is_empty() {
            bail!(
                "predict.chain_id = {}：只有 56（主网）/ 97（测试网）有默认 RPC，其他链请设置 predict.rpc_url",
                p.chain_id
            );
        }
        let is_address = |a: &str| {
            a.len() == 42 && a.starts_with("0x") && a[2..].chars().all(|c| c.is_ascii_hexdigit())
        };
        let maker = p.maker_address.trim();
        if !maker.is_empty() && !is_address(maker) {
            bail!("predict.maker_address 必须是 0x 开头的 40 位十六进制地址");
        }
        let usdt = p.usdt_address.trim();
        if !usdt.is_empty() && !is_address(usdt) {
            bail!("predict.usdt_address 必须是 0x 开头的 40 位十六进制地址");
        }
        // 实盘：所有对外地址都要加密（本机地址除外）。明文的 http / ws 上，API key、签好的
        // 订单和参考行情都可能被途中的人看到或改掉
        if self.engine.mode == Mode::Live {
            let rpc = p.effective_rpc_url()?;
            for (name, url) in [
                ("predict.base_url", p.base_url.as_str()),
                ("predict.rpc_url", rpc.as_str()),
                ("odds_api.base_url", self.odds_api.base_url.as_str()),
                ("oddspapi.base_url", self.oddspapi.base_url.as_str()),
                ("kalshi.base_url", self.kalshi.base_url.as_str()),
                ("polymarket.ws_url", self.polymarket.ws_url.as_str()),
                ("polymarket.gamma_url", self.polymarket.gamma_url.as_str()),
            ] {
                secure_or_loopback(name, url)?;
            }
        }
        // 同一个 Predict 市场 / token 配给两场：余额核对、持仓同步和单场额度都会串
        let mut predict_ids: std::collections::HashMap<String, &str> = Default::default();
        for m in &self.markets {
            // halt / unhalt 按 id 认市场：命令行里 all 表示全部、请求文件一行一个（# 开头是注释）
            if m.id.trim().is_empty()
                || m.id.chars().any(|c| c.is_whitespace() || c == '#')
                || m.id.eq_ignore_ascii_case("all")
            {
                bail!(
                    "市场 id {:?} 不能为空、不能有空格或 #，也不能叫 all（halt / unhalt 按 id 认市场）",
                    m.id
                );
            }
            if !ids.insert(&m.id) {
                bail!("市场 id 重复: {}", m.id);
            }
            if let Some(p) = &m.initial_position
                && !([p.a, p.b, p.cost]
                    .iter()
                    .all(|v| v.is_finite() && *v >= 0.0))
            {
                bail!(
                    "市场 {} 的 initial_position：a / b / cost 必须是非负的有限数",
                    m.id
                );
            }
            if let Some(p) = &m.predict {
                for (what, v) in [
                    ("market_id", p.market_id.trim()),
                    ("token", p.token_a.trim()),
                    ("token", p.token_b.trim()),
                ] {
                    if v.is_empty() || is_placeholder(v) {
                        continue;
                    }
                    let key = format!("{what}:{v}");
                    if let Some(other) = predict_ids.insert(key, &m.id)
                        && other != m.id
                    {
                        bail!("Predict {what} {v} 同时配给了市场 {other} 和 {}", m.id);
                    }
                }
                if !p.token_a.trim().is_empty()
                    && !is_placeholder(&p.token_a)
                    && p.token_a.trim() == p.token_b.trim()
                {
                    bail!("市场 {}：token_a 和 token_b 相同", m.id);
                }
            }
            self.schedule_for(m)?;
            let q = self.quoter_for(m)?;
            validate_quoter(&q).with_context(|| format!("市场 {}", m.id))?;
            for t in 1..=5u8 {
                if self.tier_override(Some(t)).is_some() {
                    let qt = self.quoter_for_tier(m, Some(t))?;
                    validate_quoter(&qt)
                        .with_context(|| format!("市场 {} 在等级 {t} 的报价参数", m.id))?;
                }
            }
            for b in &m.blackouts {
                if b.start >= b.end {
                    bail!(
                        "市场 {}: blackout '{}' 的 start 必须早于 end",
                        m.id,
                        b.reason
                    );
                }
            }
            if let Some(oa) = &m.odds_api {
                match oa.names.len() {
                    2 => {}
                    3 if m.draw_rule.is_some() => {}
                    3 => bail!(
                        "市场 {}: odds_api.names 有平局（3 个名字），必须指定 draw_rule",
                        m.id
                    ),
                    _ => bail!(
                        "市场 {}: odds_api.names 必须是 [A, B] 或 [A, B, 平局]",
                        m.id
                    ),
                }
            }
            if let Some(op) = &m.oddspapi
                && op.market == PapiMarket::ToQualify
                && op.names.len() == 3
            {
                bail!(
                    "市场 {}: oddspapi.market = \"to_qualify\"（谁晋级）只有两路，names 不能写平局",
                    m.id
                );
            }
            // 平局市场（问的是“会不会打平”）：赔率必须是三路，名字要写清两队和平局
            if m.draw_rule == Some(DrawRule::Draw) {
                if m.odds_api.as_ref().is_some_and(|o| o.names.len() != 3) {
                    bail!(
                        "市场 {}: 平局市场（draw_rule = \"draw\"）要三路赔率：odds_api.names 写 [队1, 队2, 平局]",
                        m.id
                    );
                }
                if let Some(t) = self.oddspapi_target(m)
                    && t.names.len() != 3
                {
                    bail!(
                        "市场 {}: 平局市场（draw_rule = \"draw\"）接 OddsPapi 要在 [markets.oddspapi] 写 names = [队1, 队2, 平局]",
                        m.id
                    );
                }
                if self.kalshi.enabled && m.kalshi.is_some() {
                    bail!(
                        "市场 {}: 平局市场（draw_rule = \"draw\"）不支持 Kalshi 参考，去掉 [markets.kalshi]",
                        m.id
                    );
                }
            }
            if let Some(op) = &m.oddspapi {
                match op.names.len() {
                    0 | 2 => {}
                    3 if m.draw_rule.is_some() => {}
                    3 => bail!(
                        "市场 {}: oddspapi.names 有平局（3 个名字），必须指定 draw_rule",
                        m.id
                    ),
                    _ => bail!(
                        "市场 {}: oddspapi.names 必须是 [A, B] 或 [A, B, 平局]（或者不写，用 outcome_a / outcome_b）",
                        m.id
                    ),
                }
                if let Some(s) = op.sport_id
                    && !(10..=99).contains(&s)
                {
                    bail!(
                        "市场 {}: oddspapi.sport_id = {s} 不对（OddsPapi 的项目编号是两位数，例如 CS2 是 17）",
                        m.id
                    );
                }
                if self.oddspapi.enabled
                    && op.sport_id.is_none()
                    && crate::feeds::oddspapi::sport_id_for(&m.sport).is_none()
                {
                    bail!(
                        "市场 {}: [markets.oddspapi] 没写 sport_id，按 sport = {:?} 也推断不出 OddsPapi 的项目编号",
                        m.id,
                        m.sport
                    );
                }
                if let Some(f) = op.fixture_id.as_deref().map(str::trim)
                    && !is_placeholder(f)
                    && !(f.starts_with("id") && f.chars().all(|c| c.is_ascii_alphanumeric()))
                {
                    bail!(
                        "市场 {}: oddspapi.fixture_id {f:?} 不像 OddsPapi 的比赛 id（id 开头的字母数字）",
                        m.id
                    );
                }
            }
            if e.mode == Mode::Live && m.enabled.unwrap_or(true) {
                let pm = m
                    .predict
                    .as_ref()
                    .ok_or_else(|| anyhow!("实盘：市场 {} 缺少 [markets.predict]", m.id))?;
                if pm.market_id.trim().parse::<u64>().is_err() {
                    bail!(
                        "实盘：市场 {} 的 predict.market_id 必须是整数（当前 '{}'）",
                        m.id,
                        pm.market_id
                    );
                }
                for (k, v) in [("token_a", &pm.token_a), ("token_b", &pm.token_b)] {
                    if !is_uint256_dec(v) {
                        bail!(
                            "实盘：市场 {} 的 predict.{k} 不是合法的十进制 token id（占位符？）",
                            m.id
                        );
                    }
                }
                if pm.token_a.trim() == pm.token_b.trim() {
                    bail!("实盘：市场 {} 的 token_a 与 token_b 相同", m.id);
                }
            }
        }
        Ok(())
    }

    /// 不阻止运行、但需要人看一眼的问题（`check` 命令会打印）。
    pub fn lint(&self) -> Vec<String> {
        let mut w = Vec::new();
        if self.engine.mode == Mode::Live && !self.predict.endpoints_verified {
            w.push("live 模式：predict.endpoints_verified = false，实盘不会真正下单（先用测试网或 --dry-run 验证）".into());
        }
        if self.markets.is_empty() {
            w.push("没有配置任何市场".into());
        }
        let state_env = std::env::var("PREMATCH_STATE_FILE").is_ok_and(|v| !v.trim().is_empty());
        if self.engine.state_file.is_none() && !state_env {
            w.push(if self.engine.mode == Mode::Live {
                "live 模式：没有设置 engine.state_file（或环境变量 PREMATCH_STATE_FILE），实盘不会启动。Railway 上写 /data/state.json".into()
            } else {
                "没有设置 engine.state_file：重启后熔断状态和已实现盈亏不会保留".into()
            });
        }
        // 参考市场（Polymarket / Kalshi）被人操纵的风险
        if self.quoter.ref_mode == crate::strategy::quoter::RefMode::Symmetric {
            w.push(format!(
                "quoter.ref_mode = \"symmetric\"：参考市场的价格可以把买卖价两边一起推（最多 ±{:.1}¢），有人在 Poly / Kalshi 上挂单拉抬或打压时可能被利用；默认 defensive 只做保护性调整",
                self.quoter.poly_max_adjust * 100.0
            ));
        }
        if self.engine.reference_confirm < Duration::seconds(10) {
            w.push(format!(
                "engine.reference_confirm = {}s：确认窗口太短，挂一下就撤的诱导单也会被当成真实价格（建议 ≥ 20s）",
                self.engine.reference_confirm.num_seconds()
            ));
        }
        if self.quoter.poly_max_adjust > 0.03 {
            w.push(format!(
                "quoter.poly_max_adjust = {:.1}¢：参考市场对报价的影响上限偏大",
                self.quoter.poly_max_adjust * 100.0
            ));
        }
        for (name, n) in [
            ("polymarket", self.polymarket.impact_notional),
            ("kalshi", self.kalshi.impact_notional),
        ] {
            if n < 20.0 {
                w.push(format!(
                    "{name}.impact_notional = {n} USDT：参考价只看很少的挂单，容易被小单推动（建议 ≥ 50）"
                ));
            }
        }
        if self.engine.mode == Mode::Paper
            && self.engine.paper_fill_source == PaperFillSource::Reference
        {
            for m in self.active_markets() {
                if self.paper_reference_for(m).is_none() {
                    w.push(format!(
                        "{}: 模拟盘按参考盘口撮合（paper_fill_source = \"reference\"），但这场没有可用的 Polymarket / Kalshi 参考：不会有模拟成交",
                        m.id
                    ));
                }
            }
        }
        if !self.kalshi.enabled && self.active_markets().any(|m| m.kalshi.is_some()) {
            w.push(
                "有市场配了 [markets.kalshi]，但 [kalshi] enabled = false：不会拉 Kalshi 行情"
                    .into(),
            );
        }
        // The Odds API 按“地区”计费：每个地区、或者每 10 家公司算一次
        if self.odds_api.enabled {
            let o = &self.odds_api;
            let (cost, why) = if o.bookmakers.is_empty() {
                let n = o
                    .regions
                    .split(',')
                    .filter(|r| !r.trim().is_empty())
                    .count();
                (n.max(1), format!("regions = \"{}\"", o.regions))
            } else {
                (
                    o.bookmakers.len().div_ceil(10),
                    format!("bookmakers 有 {} 家", o.bookmakers.len()),
                )
            };
            if cost > 1 {
                w.push(format!(
                    "odds_api：每拉一次要扣 {cost} 次额度（{why}）。The Odds API 按地区计费，每个地区、或者每 10 家公司算一次；用 bookmakers 列出要的公司（10 家以内，可以跨地区）每次只扣 1 次"
                ));
            }
        }
        if !self.oddspapi.enabled && self.active_markets().any(|m| m.oddspapi.is_some()) {
            w.push(
                "有市场配了 [markets.oddspapi]，但 [oddspapi] enabled = false：不会拉 OddsPapi 赔率"
                    .into(),
            );
        }
        // OddsPapi 的额度够不够这些比赛按档位拉（同时进行的几场共用请求，这里按各场单独算，偏保守）
        let papi: Vec<&MarketConfig> = self
            .active_markets()
            .filter(|m| self.oddspapi_target(m).is_some())
            .collect();
        if !papi.is_empty() {
            let op = &self.oddspapi;
            let usable = f64::from(op.monthly_requests.saturating_sub(op.reserve_requests));
            let need: f64 = papi
                .iter()
                .filter_map(|m| self.schedule_for(m).ok())
                .map(|s| crate::feeds::oddspapi::per_match_requests(&op.tiers, s.open_before))
                .sum();
            if need > usable {
                w.push(format!(
                    "OddsPapi：配置里的 {} 场比赛按档位一共要拉约 {need:.0} 次，超过每月可用的 {usable:.0} 次（monthly_requests − reserve_requests）。额度会优先留给开赛前 2 小时，离开赛远的时候拉得更慢，赔率超过 30 分钟就不挂单",
                    papi.len()
                ));
            }
        }
        for m in self.active_markets() {
            if !m.settlement_verified {
                w.push(format!(
                    "{}: settlement_verified = false，这场不会挂单",
                    m.id
                ));
            }
            if let Some(p) = &m.polymarket {
                // token_a 写了东西、但既不是占位符也不是 token id（例如贴成了十六进制）
                let token_malformed =
                    p.token().is_none() && p.token_a.as_deref().is_some_and(|t| !is_placeholder(t));
                match (p.token(), p.slug_filled()) {
                    (None, None) => w.push(format!(
                        "{}: polymarket 的 slug/token_a 未填或是占位符，不会有 Poly 参考价",
                        m.id
                    )),
                    (None, Some(_)) if token_malformed => w.push(format!(
                        "{}: polymarket.token_a 不是十进制的 token id，已忽略，改用 slug 去查",
                        m.id
                    )),
                    _ => {}
                }
            } else if self.polymarket.enabled && self.references_for(m).is_empty() {
                // 只配了 Kalshi 也是完整的配置：两个参考市场都没有才提醒
                w.push(format!(
                    "{}: 没有 [markets.polymarket]，也没有可用的 Kalshi，这场没有参考价（报价会加宽）",
                    m.id
                ));
            }
            if let Some(pm) = &m.predict
                && (!is_uint256_dec(&pm.token_a)
                    || !is_uint256_dec(&pm.token_b)
                    || pm.market_id.trim().parse::<u64>().is_err())
            {
                w.push(format!("{}: predict 的 market_id/token 仍是占位符", m.id));
            }
            let oddspapi = self.oddspapi_target(m).is_some();
            if m.odds_api.is_none() && !self.manual_odds.enabled && !oddspapi {
                w.push(format!(
                    "{}: 没有赔率来源（odds_api 未配置、没接 OddsPapi、manual_odds 未开启）",
                    m.id
                ));
            }
            if self.oddspapi.enabled && !oddspapi && m.odds_api.is_none() {
                w.push(format!(
                    "{}: 没接 OddsPapi（sport = {:?} 不是已知的电竞项目）。要接就写 [markets.oddspapi] sport_id = …",
                    m.id, m.sport
                ));
            }
        }
        w
    }
}

/// 赔率共识参数的范围检查（全局和各项覆盖之后的结果都要过）。
fn validate_consensus(c: &ConsensusConfig) -> Result<()> {
    if !(c.max_margin.is_finite() && c.min_margin.is_finite() && c.max_margin > c.min_margin) {
        bail!("max_margin 必须大于 min_margin");
    }
    if !(c.half_life_secs > 0.0 && c.max_age_secs > 0.0 && c.outlier_threshold > 0.0) {
        bail!("half_life_secs / max_age_secs / outlier_threshold 必须为正");
    }
    // 无穷大 / 极大的秒数换算成时间时程序会崩溃（以前没拦）
    let week = 7.0 * 86_400.0;
    finite_range("half_life_secs", c.half_life_secs, 0.0, week)?;
    finite_range("max_age_secs", c.max_age_secs, 0.0, week)?;
    finite_range("outlier_threshold", c.outlier_threshold, 0.0, 1.0)?;
    finite_range(
        "single_source_dispersion",
        c.single_source_dispersion,
        0.0,
        0.5,
    )?;
    if c.weights.values().any(|w| !w.is_finite() || *w < 0.0)
        || !c.default_weight.is_finite()
        || c.default_weight < 0.0
    {
        bail!("权重必须是非负数");
    }
    Ok(())
}

/// 一场比赛的 sport 能匹配 [consensus_by_sport] 里的哪些键，从宽到窄：
/// `esports`（电竞项目）→ 项目大类（`soccer`、`basketball`……）→ sport 原文（小写）。
pub fn sport_keys(sport: &str) -> Vec<String> {
    use crate::feeds::oddspapi::{is_esport, sport_id_for};
    let mut keys = Vec::new();
    let id = sport_id_for(sport);
    if id.is_some_and(is_esport) {
        keys.push("esports".to_string());
    }
    let family = match id {
        Some(10) => Some("soccer"),
        Some(11) => Some("basketball"),
        Some(12) => Some("tennis"),
        Some(13) => Some("baseball"),
        Some(14) => Some("americanfootball"),
        Some(15) => Some("icehockey"),
        Some(20) => Some("mma"),
        Some(21) => Some("boxing"),
        _ => None,
    };
    if let Some(f) = family {
        keys.push(f.to_string());
    }
    let exact = sport.trim().to_lowercase();
    if !keys.contains(&exact) {
        keys.push(exact);
    }
    keys
}

/// 地址必须是 https / wss，或者是本机（测试用的本地服务）。
fn secure_or_loopback(name: &str, url: &str) -> Result<()> {
    let u = reqwest::Url::parse(url.trim()).with_context(|| format!("{name} 不是合法的地址"))?;
    let local = matches!(
        u.host_str(),
        Some("localhost" | "127.0.0.1" | "[::1]" | "::1")
    );
    if !local && !matches!(u.scheme(), "https" | "wss") {
        bail!(
            "{name} = {} 没有加密（{}://）：实盘只能用 https / wss",
            crate::net::origin_only(url),
            u.scheme()
        );
    }
    Ok(())
}

fn positive(name: &str, d: Duration) -> Result<()> {
    if d <= Duration::zero() {
        bail!("{name} 必须大于 0");
    }
    Ok(())
}

fn finite_range(name: &str, v: f64, lo: f64, hi: f64) -> Result<()> {
    if !(v.is_finite() && v >= lo && v <= hi) {
        bail!("{name} 必须在 [{lo}, {hi}] 之间（当前 {v}）");
    }
    Ok(())
}

pub fn validate_quoter(q: &QuoterConfig) -> Result<()> {
    let all_finite = [
        q.tick,
        q.min_price,
        q.max_price,
        q.base_half_spread,
        q.min_half_spread,
        q.max_half_spread,
        q.min_edge,
        q.reduce_min_edge,
        q.keep_edge_frac,
        q.k_dispersion,
        q.k_drift,
        q.k_basis,
        q.stale_grace_secs,
        q.stale_per_min,
        q.unanchored_extra,
        q.no_poly_extra,
        q.caution_spread_mult,
        q.reduce_spread_mult,
        q.poly_beta,
        q.poly_max_adjust,
        q.poly_min_depth,
        q.poly_max_spread,
        q.drift_cancel,
        q.refresh_drift,
        q.basis_jump,
        q.basis_halt,
        q.basis_ewma_alpha,
        q.venue_check_max_spread,
        q.max_anchor_age_normal_secs,
        q.max_anchor_age_caution_secs,
        q.max_anchor_age_reduce_secs,
        q.max_net_shares,
        q.max_skew,
        q.base_size,
        q.min_size,
        q.size_step,
        q.caution_size_mult,
        q.min_notional,
    ]
    .iter()
    .all(|v| v.is_finite());
    if !all_finite {
        bail!("quoter 参数必须是有限数");
    }
    if !(q.tick > 0.0 && q.tick < 0.5) {
        bail!("quoter.tick 非法 {}", q.tick);
    }
    // 冷却时间换算成时间点：极大的值会让程序崩溃
    if !(0..=86_400).contains(&q.cooldown_secs) {
        bail!("quoter.cooldown_secs 必须在 0 到 86400 秒之间");
    }
    // Predict 的价格只保留 3 位有效数字（0.1 以上就是 3 位小数）：比 0.001 更细的 tick 报出来的
    // 价格会被截断，每次下单都被拒——以前要到下单时才发现，市场随即熔断
    let k = q.tick / 0.001;
    if k.round() < 1.0 || (k - k.round()).abs() > 1e-6 {
        bail!(
            "quoter.tick = {} 必须是 0.001 的整数倍（Predict 的价格最多 3 位有效数字）",
            q.tick
        );
    }
    if !(q.min_price > 0.0 && q.min_price < q.max_price && q.max_price < 1.0) {
        bail!("quoter: 需要 0 < min_price < max_price < 1");
    }
    if !(q.min_half_spread > 0.0
        && q.min_half_spread <= q.base_half_spread
        && q.base_half_spread <= q.max_half_spread)
    {
        bail!("quoter: 需要 0 < min_half_spread ≤ base_half_spread ≤ max_half_spread");
    }
    if q.min_edge < 0.0 || q.reduce_min_edge < 0.0 {
        bail!("quoter: min_edge / reduce_min_edge 不能为负");
    }
    // 半价差至少 min_edge：min_edge 比上限还大时永远“所需半价差超过上限”，一单都挂不出去
    if q.min_edge > q.max_half_spread {
        bail!("quoter: min_edge 不能大于 max_half_spread");
    }
    if !(0.0..=1.0).contains(&q.keep_edge_frac) || !(0.0..=1.0).contains(&q.poly_beta) {
        bail!("quoter: keep_edge_frac 和 poly_beta 必须在 [0, 1]");
    }
    if !(q.drift_cancel > 0.0 && q.basis_jump > 0.0 && q.basis_halt > q.basis_jump) {
        bail!("quoter: 需要 drift_cancel > 0 且 basis_halt > basis_jump > 0");
    }
    if !(0.0..=q.drift_cancel).contains(&q.refresh_drift) {
        bail!("quoter: refresh_drift 必须在 [0, drift_cancel] 之间（0 = 不提前刷新）");
    }
    if !(q.max_net_shares > 0.0 && q.base_size > 0.0 && q.size_step > 0.0 && q.min_size >= 0.0) {
        bail!("quoter: max_net_shares / base_size / size_step 必须为正");
    }
    if !(q.caution_size_mult > 0.0 && q.caution_size_mult <= 1.0) {
        bail!("quoter.caution_size_mult 必须在 (0, 1]");
    }
    if q.min_notional < 0.0 || q.max_skew < 0.0 {
        bail!("quoter: min_notional / max_skew 不能为负");
    }
    // 运行时会用 clamp(-poly_max_adjust, poly_max_adjust)：负数会让程序崩溃
    let non_negative = [
        ("poly_max_adjust", q.poly_max_adjust),
        ("poly_min_depth", q.poly_min_depth),
        ("venue_check_min_notional", q.venue_check_min_notional),
        ("venue_check_max_spread", q.venue_check_max_spread),
        ("k_dispersion", q.k_dispersion),
        ("k_drift", q.k_drift),
        ("k_basis", q.k_basis),
        ("stale_grace_secs", q.stale_grace_secs),
        ("stale_per_min", q.stale_per_min),
        ("unanchored_extra", q.unanchored_extra),
        ("no_poly_extra", q.no_poly_extra),
    ];
    if let Some((name, _)) = non_negative
        .iter()
        .find(|(_, v)| !(v.is_finite() && *v >= 0.0))
    {
        bail!("quoter.{name} 必须是非负的有限数");
    }
    if !(q.poly_max_spread > 0.0
        && q.caution_spread_mult > 0.0
        && q.reduce_spread_mult > 0.0
        && q.basis_ewma_alpha > 0.0
        && q.basis_ewma_alpha <= 1.0)
    {
        bail!(
            "quoter: poly_max_spread、caution_spread_mult、reduce_spread_mult 必须为正，0 < basis_ewma_alpha ≤ 1"
        );
    }
    if !(q.max_anchor_age_normal_secs > 0.0
        && q.max_anchor_age_caution_secs > 0.0
        && q.max_anchor_age_reduce_secs > 0.0)
    {
        bail!("quoter: max_anchor_age_*_secs 必须为正");
    }
    // 价格上下限要在 tick 上，否则钳位出来的价格不在档位上，会被交易所拒单
    let on_tick = |p: f64| ((p / q.tick) - (p / q.tick).round()).abs() < 1e-6;
    if !on_tick(q.min_price) || !on_tick(q.max_price) {
        bail!(
            "quoter: min_price {} / max_price {} 必须是 tick {} 的整数倍",
            q.min_price,
            q.max_price,
            q.tick
        );
    }
    Ok(())
}

/// 把 `base` 序列化成 TOML 表，用 `over` 覆盖同名字段，再反序列化回来。
/// 全局报价参数依次叠加等级覆盖和市场覆盖。
pub fn quoter_with_overrides(
    base: &QuoterConfig,
    tier: Option<&toml::Table>,
    market: Option<&toml::Table>,
) -> Result<QuoterConfig> {
    let mut q = base.clone();
    if let Some(t) = tier {
        q = merge(&q, t).context("等级覆盖")?;
    }
    if let Some(m) = market {
        q = merge(&q, m).context("市场覆盖")?;
    }
    Ok(q)
}

pub fn merge<T: Serialize + DeserializeOwned>(base: &T, over: &toml::Table) -> Result<T> {
    let mut table = toml::Table::try_from(base).context("序列化基础配置")?;
    for (k, v) in over {
        if !table.contains_key(k) {
            bail!("未知字段 '{k}'");
        }
        table.insert(k.clone(), v.clone());
    }
    Ok(toml::Value::Table(table).try_into()?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn audit_validation_gaps_are_closed() {
        // 往 SAMPLE 已有的 [quoter] 段里加一行
        let quoter = |line: &str| {
            AppConfig::parse(&SAMPLE.replacen("[quoter]\n", &format!("[quoter]\n{line}\n"), 1))
                .map(|_| ())
        };
        let msg = |r: Result<()>| format!("{:#}", r.unwrap_err());
        // 运行时 clamp(-x, x) 会崩溃
        assert!(msg(quoter("poly_max_adjust = -0.02")).contains("poly_max_adjust"));
        // 价格上下限不在 tick 上：钳位出来的价格会被交易所拒
        assert!(msg(quoter("min_price = 0.035")).contains("tick"));
        // 比 0.001 更细的 tick：价格超过 3 位有效数字，每次下单都会被拒
        assert!(msg(quoter("tick = 0.0005")).contains("0.001"));
        let r = AppConfig::parse(&format!("{SAMPLE}\n[polymarket]\ndepth_band = 0\n")).map(|_| ());
        assert!(msg(r).contains("depth_band"));
        // 审计 P3-3：min_edge 大于半价差上限（永远挂不出单）
        assert!(msg(quoter("min_edge = 0.2")).contains("min_edge"));
        // 地址格式、没有默认 RPC 的链
        let predict =
            |line: &str| AppConfig::parse(&format!("{SAMPLE}\n[predict]\n{line}\n")).map(|_| ());
        assert!(msg(predict("maker_address = \"0x1234\"")).contains("maker_address"));
        assert!(msg(predict("chain_id = 1")).contains("rpc_url"));
        predict("chain_id = 97").unwrap();
        predict("chain_id = 1\nrpc_url = \"https://example.invalid\"").unwrap();
        let two = |a: &str, b: &str| {
            format!(
                "[[markets]]\nid = \"x1\"\nsport = \"cs2\"\nschedule = \"esports\"\nstart_time = \"2030-01-01T00:00:00Z\"\noutcome_a = \"A\"\noutcome_b = \"B\"\n[markets.predict]\nmarket_id = \"{a}\"\ntoken_a = \"1{a}\"\ntoken_b = \"2{a}\"\n\n[[markets]]\nid = \"x2\"\nsport = \"cs2\"\nschedule = \"esports\"\nstart_time = \"2030-01-01T00:00:00Z\"\noutcome_a = \"A\"\noutcome_b = \"B\"\n[markets.predict]\nmarket_id = \"{b}\"\ntoken_a = \"1{b}\"\ntoken_b = \"2{b}\"\n"
            )
        };
        assert!(AppConfig::parse(&two("111", "222")).is_ok());
        let e = AppConfig::parse(&two("111", "111")).unwrap_err();
        assert!(format!("{e:#}").contains("同时配给了"), "{e:#}");
        let nan = SAMPLE.replacen(
            "[[markets]]\n",
            "[[markets]]\ninitial_position = { a = nan, b = 0.0, cost = 0.0 }\n",
            1,
        );
        assert!(AppConfig::parse(&nan).is_err());
    }

    /// 审计 P2-13：会让运行时崩溃、让撤单失效、或者让命令认错市场的配置，启动前就拦下
    #[test]
    fn values_that_would_crash_or_confuse_at_runtime_are_refused() {
        let msg = |r: Result<AppConfig>| format!("{:#}", r.map(|_| ()).unwrap_err());
        let with = |section: &str, line: &str| {
            AppConfig::parse(&format!("{SAMPLE}\n[{section}]\n{line}\n"))
        };
        // 秒数是无穷大 / 极大：换算成时间时崩溃
        assert!(msg(with("consensus", "max_age_secs = inf")).contains("max_age_secs"));
        assert!(
            msg(with("consensus", "single_source_dispersion = nan"))
                .contains("single_source_dispersion")
        );
        let quoter = |line: &str| {
            AppConfig::parse(&SAMPLE.replacen("[quoter]\n", &format!("[quoter]\n{line}\n"), 1))
        };
        assert!(msg(quoter("cooldown_secs = 9223372036854775807")).contains("cooldown_secs"));
        // 无穷大的价格容差：旧单永远不撤
        assert!(
            msg(with("reconcile", "price_tolerance_ticks = inf")).contains("price_tolerance_ticks")
        );
        // 正的报警线：每笔成交都触发冷却
        assert!(msg(with("toxicity", "alarm_threshold = 0.01")).contains("alarm_threshold"));
        assert!(msg(with("predict", "usdt_address = \"0x12\"")).contains("usdt_address"));
        // 市场 id 里有空格 / # / 叫 all：halt、unhalt 认不对
        for bad in ["a b", "a#b", "ALL", " "] {
            let text = SAMPLE.replacen("id = \"", &format!("id = \"{bad}"), 1);
            let text = if bad.trim().is_empty() || bad.eq_ignore_ascii_case("all") {
                let start = text.find("id = \"").unwrap();
                let end = start + text[start..].find('\n').unwrap();
                format!("{}id = \"{bad}\"{}", &text[..start], &text[end..])
            } else {
                text
            };
            assert!(msg(AppConfig::parse(&text)).contains("市场 id"), "{bad:?}");
        }
        // 实盘：对外地址必须加密（本机地址除外）
        let live = SAMPLE.replacen("mode = \"paper\"", "mode = \"live\"", 1);
        let live_with =
            |section: &str, line: &str| AppConfig::parse(&format!("{live}\n[{section}]\n{line}\n"));
        assert!(
            msg(live_with(
                "odds_api",
                "base_url = \"http://odds.example.com\""
            ))
            .contains("odds_api.base_url")
        );
        assert!(
            msg(live_with(
                "predict",
                "rpc_url = \"http://rpc.example.com/KEY\""
            ))
            .contains("predict.rpc_url")
        );
        let local = live_with("odds_api", "base_url = \"http://127.0.0.1:9000\"");
        assert!(
            local
                .as_ref()
                .err()
                .is_none_or(|e| !format!("{e:#}").contains("base_url")),
            "{:#}",
            local.err().unwrap()
        );
        assert!(with("odds_api", "base_url = \"http://odds.example.com\"").is_ok());
    }

    /// 数据源监控的参数要在合理范围内
    #[test]
    fn monitor_settings_are_checked() {
        let with = |line: &str| AppConfig::parse(&format!("{SAMPLE}\n[monitor]\n{line}\n"));
        let cfg = with("move_cents = 2.0\nwindow = \"5m\"").unwrap();
        assert_eq!(cfg.monitor.move_cents, 2.0);
        assert!(cfg.monitor.enabled);
        for bad in [
            "move_cents = 0",
            "move_cents = nan",
            "window = \"2h\"",
            "report_every = \"0s\"",
        ] {
            assert!(with(bad).is_err(), "{bad}");
        }
        assert!(with("typo = 1").is_err());
        assert!(!with("enabled = false").unwrap().monitor.enabled);
    }

    /// 停用市场的 Predict token：实盘启动时它们上面的遗留挂单也要撤
    #[test]
    fn disabled_markets_predict_tokens_are_listed() {
        let text = format!(
            "{SAMPLE}\n[[markets]]\nid = \"off\"\nsport = \"cs2\"\nschedule = \"esports\"\nstart_time = \"2030-01-01T00:00:00Z\"\noutcome_a = \"A\"\noutcome_b = \"B\"\nenabled = false\n[markets.predict]\nmarket_id = \"9\"\ntoken_a = \"901\"\ntoken_b = \"902\"\n\n[[markets]]\nid = \"on\"\nsport = \"cs2\"\nschedule = \"esports\"\nstart_time = \"2030-01-01T00:00:00Z\"\noutcome_a = \"A\"\noutcome_b = \"B\"\n[markets.predict]\nmarket_id = \"8\"\ntoken_a = \"801\"\ntoken_b = \"802\"\n"
        );
        let cfg = AppConfig::parse(&text).unwrap();
        let t = cfg.disabled_predict_tokens();
        assert_eq!(t.len(), 2, "{t:?}");
        assert_eq!(t["901"], "off");
        assert!(t.values().all(|m| m == "off"), "启用的市场不在里面");
    }

    /// 只配了 Kalshi、没配 Polymarket 的市场：不提醒“没有参考价”
    #[test]
    fn kalshi_only_markets_are_not_flagged_as_missing_a_reference() {
        let mut cfg = AppConfig::parse(SAMPLE).unwrap();
        cfg.polymarket.enabled = true;
        cfg.kalshi.enabled = true;
        let m = &mut cfg.markets[0];
        m.polymarket = None;
        m.kalshi = Some(MarketKalshi {
            ticker: None,
            event: Some("KXCS2GAME-26DEC09ABC".into()),
            ..Default::default()
        });
        let id = cfg.markets[0].id.clone();
        let flagged = |c: &AppConfig| {
            c.lint()
                .iter()
                .any(|w| w.starts_with(&id) && w.contains("没有参考价"))
        };
        assert!(!flagged(&cfg), "{:?}", cfg.lint());
        cfg.markets[0].kalshi = None;
        assert!(flagged(&cfg));
    }

    #[test]
    fn selection_tier_overrides() {
        let text = format!(
            "{SAMPLE}\n[selection]\nmax_tier = 3\nunknown_tier = \"skip\"\ndeny_leagues = [\"United21\"]\n\
             [selection.tier_quoter.1]\nbase_size = 80\nmax_net_shares = 400\n\
             [selection.tier_quoter.3]\nbase_size = 10\n"
        );
        let cfg = AppConfig::parse(&text).unwrap();
        assert_eq!(cfg.selection.max_tier, 3);
        assert_eq!(cfg.selection.unknown_tier, UnknownTier::Skip);
        // markets[0] 自己有 quoter = { base_size = 20, max_net_shares = 100 }；markets[1] 没有
        let (m0, m1) = (&cfg.markets[0], &cfg.markets[1]);
        let base = cfg.quoter_for(m1).unwrap();
        assert_eq!(base.base_size, 40.0);
        // 全局 < 等级：等级 1 改了数量和净仓上限
        let t1 = cfg.quoter_for_tier(m1, Some(1)).unwrap();
        assert_eq!((t1.base_size, t1.max_net_shares), (80.0, 400.0));
        // 没有覆盖的等级 / 不知道等级 = 原样
        assert_eq!(cfg.quoter_for_tier(m1, Some(2)).unwrap(), base);
        assert_eq!(cfg.quoter_for_tier(m1, None).unwrap(), base);
        // 等级 < 市场：市场自己的覆盖优先
        let q = cfg.quoter_for_tier(m0, Some(1)).unwrap();
        assert_eq!((q.base_size, q.max_net_shares), (20.0, 100.0));
        assert_eq!(cfg.quoter_for_tier(m0, Some(3)).unwrap().base_size, 20.0);

        // 老配置（没有 [selection]）：不限等级、拿不到等级照做
        let old = AppConfig::parse(SAMPLE).unwrap();
        assert_eq!(old.selection, SelectionConfig::default());

        for (bad, why) in [
            ("[selection]\nmax_tier = 0\n", "1–5"),
            ("[selection]\nmax_tier = 6\n", "1–5"),
            ("[selection.tier_quoter.6]\nbase_size = 1\n", "\"1\"–\"5\""),
            ("[selection.tier_quoter.1]\ntick = 0.001\n", "tick"),
            ("[selection.tier_quoter.1]\nno_such = 1\n", "no_such"),
            ("[selection]\nunknown_tier = \"maybe\"\n", "unknown_tier"),
        ] {
            let e = AppConfig::parse(&format!("{SAMPLE}\n{bad}")).unwrap_err();
            assert!(format!("{e:#}").contains(why), "{bad} → {e:#}");
        }
    }

    #[test]
    fn config_source_priority() {
        // 只有环境变量里的整段配置
        let cfg = AppConfig::load_from(None, Some(SAMPLE)).unwrap();
        assert_eq!(cfg.quoter.base_size, 40.0);
        // 文件
        let p = std::env::temp_dir().join(format!("prematch-cfg-{}.toml", std::process::id()));
        std::fs::write(&p, SAMPLE).unwrap();
        let cfg = AppConfig::load_from(Some(&p), None).unwrap();
        assert_eq!(cfg.quoter.base_size, 40.0);
        // 空的环境变量等于没设
        assert!(AppConfig::load_from(Some(&p), Some("  \n")).is_ok());
        // 两个都给：报错，不猜
        let e = AppConfig::load_from(Some(&p), Some(SAMPLE)).unwrap_err();
        assert!(format!("{e:#}").contains("只能用一个"));
        std::fs::remove_file(&p).unwrap();
        // 环境变量里的配置有错：错误信息指明来源
        let e = AppConfig::load_from(None, Some("[engine]\nmode = 1")).unwrap_err();
        assert!(format!("{e:#}").contains("PREMATCH_CONFIG_TOML"));
    }

    const SAMPLE: &str = r#"
[engine]
mode = "paper"
order_ttl = "5m"

[quoter]
base_size = 40

[schedules.nba]
open_before = "24h"
caution_before = "90m"
reduce_only_before = "45m"
cutoff_before = "15m"

[[markets]]
id = "cs2-test"
sport = "cs2"
schedule = "esports"
start_time = "2026-12-05T17:00:00Z"
outcome_a = "MOUZ"
outcome_b = "THE ONE"
settlement_verified = true
quoter = { base_size = 20, max_net_shares = 100 }

[markets.odds_api]
sport_key = "x"
names = ["MOUZ", "THE ONE"]

[[markets]]
id = "nba-test"
sport = "nba"
schedule = "nba"
start_time = "2026-12-06T00:30:00Z"
outcome_a = "Lakers"
outcome_b = "Celtics"
"#;

    /// OddsPapi：电竞比赛自动接（不用写比赛配置），传统体育要写 [markets.oddspapi]；
    /// 全局没开就都不接
    #[test]
    fn oddspapi_covers_esports_automatically() {
        let on = format!("{SAMPLE}\n[oddspapi]\nenabled = true\n");
        let cfg = AppConfig::parse(&on).unwrap();
        let t = cfg.oddspapi_target(&cfg.markets[0]).expect("cs2 自动接");
        assert_eq!(t.sport_id, 17);
        assert_eq!(t.names, ["MOUZ", "THE ONE"], "默认用 outcome_a / outcome_b");
        assert_eq!(t.fixture_id, None);
        assert!(
            cfg.oddspapi_target(&cfg.markets[1]).is_none(),
            "NBA 没写 [markets.oddspapi]，不自动接"
        );
        let off = AppConfig::parse(SAMPLE).unwrap();
        assert!(off.oddspapi_target(&off.markets[0]).is_none());
        // 写了 [markets.oddspapi]：传统体育按 sport 推断，名字和比赛 id 用写的；占位符当没写
        let nba = format!(
            "{on}\n[markets.oddspapi]\nnames = [\"LA Lakers\", \"Boston\"]\nfixture_id = \"填写\"\n"
        );
        let cfg = AppConfig::parse(&nba).unwrap();
        let t = cfg.oddspapi_target(&cfg.markets[1]).unwrap();
        assert_eq!(t.sport_id, 11);
        assert_eq!(t.names, ["LA Lakers", "Boston"]);
        assert_eq!(t.fixture_id, None);
        let pinned = nba.replace(
            "fixture_id = \"填写\"",
            "fixture_id = \"id1100013262926199\"",
        );
        let cfg = AppConfig::parse(&pinned).unwrap();
        assert_eq!(
            cfg.oddspapi_target(&cfg.markets[1])
                .unwrap()
                .fixture_id
                .as_deref(),
            Some("id1100013262926199")
        );
    }

    #[test]
    fn oddspapi_settings_are_validated() {
        let on = format!("{SAMPLE}\n[oddspapi]\nenabled = true\n");
        let with = |extra: &str| AppConfig::parse(&format!("{on}{extra}\n")).map(|_| ());
        // 参考市场不能算进公允价
        for b in ["kalshi", "Polymarket", "polymarket.us"] {
            let e = with(&format!("bookmakers = [\"pinnacle\", \"{b}\"]")).unwrap_err();
            assert!(format!("{e:#}").contains("参考市场"), "{e:#}");
        }
        assert!(with("bookmakers = []").is_err());
        assert!(with("bookmakers = [\"pin nacle\"]").is_err());
        assert!(with("monthly_requests = 10\nreserve_requests = 10").is_err());
        assert!(with("misses_before_lost = 0").is_err());
        assert!(with("min_interval = \"0s\"").is_err());
        assert!(with("bookmakers = [\"pinnacle\", \"pinnacle+5\"]").is_ok());
        // 比赛里的写法
        let market = |extra: &str| {
            AppConfig::parse(&format!("{on}\n[markets.oddspapi]\n{extra}\n")).map(|_| ())
        };
        assert!(
            market("names = [\"A\", \"B\", \"Draw\"]").is_err(),
            "三路要 draw_rule"
        );
        assert!(market("names = [\"A\"]").is_err());
        assert!(
            market("fixture_id = \"12345\"").is_err(),
            "比赛 id 以 id 开头"
        );
        assert!(market("sport_id = 5").is_err());
        assert!(market("sport_id = 11").is_ok());
        let curling = on.replace("sport = \"nba\"", "sport = \"curling\"");
        let e = AppConfig::parse(&format!("{curling}\n[markets.oddspapi]\n")).unwrap_err();
        assert!(format!("{e:#}").contains("sport_id"), "{e:#}");
        assert!(
            AppConfig::parse(&format!("{curling}\n[markets.oddspapi]\nsport_id = 39\n")).is_ok()
        );
    }

    #[test]
    fn oddspapi_cache_sits_next_to_the_state_file_and_budget_is_linted() {
        let cfg = AppConfig::parse(&format!("{SAMPLE}\n[oddspapi]\nenabled = true\n")).unwrap();
        assert_eq!(
            cfg.oddspapi_cache_path(Some(Path::new("/data/state.json"))),
            Path::new("/data/oddspapi.json")
        );
        assert_eq!(
            cfg.oddspapi_cache_path(Some(Path::new("state.json"))),
            Path::new("oddspapi.json")
        );
        assert_eq!(cfg.oddspapi_cache_path(None), Path::new("oddspapi.json"));
        let custom = AppConfig::parse(&format!(
            "{SAMPLE}\n[oddspapi]\nenabled = true\ncache_file = \"/x/op.json\"\n"
        ))
        .unwrap();
        assert_eq!(
            custom.oddspapi_cache_path(Some(Path::new("/data/state.json"))),
            Path::new("/x/op.json")
        );
        // 免费版（每月可用 240 次）够一场电竞（约 144 次），不够两场
        assert!(!cfg.lint().iter().any(|w| w.contains("OddsPapi：配置里")));
        let two = format!(
            "{SAMPLE}\n[[markets]]\nid = \"cs2-b\"\nsport = \"cs2\"\nschedule = \"esports\"\nstart_time = \"2026-12-05T20:00:00Z\"\noutcome_a = \"A\"\noutcome_b = \"B\"\n\n[oddspapi]\nenabled = true\n"
        );
        let lint = AppConfig::parse(&two).unwrap().lint();
        assert!(
            lint.iter()
                .any(|w| w.contains("2 场比赛") && w.contains("287")),
            "{lint:?}"
        );
        let paid = two.replace(
            "enabled = true\n",
            "enabled = true\nmonthly_requests = 5000\n",
        );
        let lint = AppConfig::parse(&paid).unwrap().lint();
        assert!(
            !lint.iter().any(|w| w.contains("OddsPapi：配置里")),
            "{lint:?}"
        );
    }

    #[test]
    fn odds_api_region_cost_is_linted() {
        let lint = |extra: &str| {
            AppConfig::parse(&format!("{SAMPLE}\n[odds_api]\nenabled = true\n{extra}\n"))
                .unwrap()
                .lint()
        };
        let costly = |w: &Vec<String>| w.iter().any(|x| x.contains("odds_api：每拉一次要扣"));
        assert!(!costly(&lint("")), "默认只有 eu 一个地区");
        assert!(costly(&lint("regions = \"eu,uk,us\"")));
        let ten: Vec<String> = (0..10).map(|i| format!("\"b{i}\"")).collect();
        assert!(!costly(&lint(&format!(
            "regions = \"eu,uk,us\"\nbookmakers = [{}]",
            ten.join(",")
        ))));
        let eleven: Vec<String> = (0..11).map(|i| format!("\"b{i}\"")).collect();
        assert!(costly(&lint(&format!(
            "bookmakers = [{}]",
            eleven.join(",")
        ))));
    }

    /// 电竞、足球各用一套锚和权重：全局 < esports / 大类 < sport 原文 < 这场自己的覆盖
    #[test]
    fn consensus_can_differ_by_sport_and_market() {
        assert_eq!(sport_keys("cs2"), ["esports", "cs2"]);
        assert_eq!(sport_keys("soccer_epl"), ["soccer", "soccer_epl"]);
        assert_eq!(sport_keys("Soccer"), ["soccer"]);
        assert_eq!(sport_keys("curling"), ["curling"]);
        let text = format!(
            "{SAMPLE}\n[consensus_by_sport.esports]\nanchors = [\"pinnacle\"]\nmax_margin = 0.12\n\n[consensus_by_sport.cs2]\nmax_margin = 0.09\n\n[consensus_by_sport.basketball]\nanchors = [\"pinnacle\", \"betfair-ex\"]\nmethod = \"shin\"\n"
        );
        let cfg = AppConfig::parse(&text).unwrap();
        let cs2 = cfg.consensus_for(&cfg.markets[0]).unwrap();
        assert_eq!(cs2.anchors, ["pinnacle"], "esports 那层");
        assert_eq!(
            cs2.max_margin, 0.09,
            "sport 原文那层更后，覆盖 esports 的 0.12"
        );
        let nba = cfg.consensus_for(&cfg.markets[1]).unwrap();
        assert_eq!(nba.anchors, ["pinnacle", "betfair-ex"]);
        assert_eq!(nba.method, crate::pricing::devig::DevigMethod::Shin);
        assert_eq!(nba.max_margin, ConsensusConfig::default().max_margin);
        // 这场自己的覆盖最后
        let own = text.replacen(
            "quoter = { base_size = 20, max_net_shares = 100 }",
            "quoter = { base_size = 20, max_net_shares = 100 }\nconsensus = { anchors = [\"betfair-ex\"] }",
            1,
        );
        let cfg = AppConfig::parse(&own).unwrap();
        assert_eq!(
            cfg.consensus_for(&cfg.markets[0]).unwrap().anchors,
            ["betfair-ex"]
        );
        // 拼错字段、超出范围：启动前就报错
        let typo = format!("{SAMPLE}\n[consensus_by_sport.soccer]\nanchor = [\"pinnacle\"]\n");
        assert!(AppConfig::parse(&typo).is_err());
        let bad = format!("{SAMPLE}\n[consensus_by_sport.esports]\nmax_margin = -1\n");
        let e = AppConfig::parse(&bad).unwrap_err();
        assert!(
            format!("{e:#}").contains("consensus_by_sport.esports"),
            "{e:#}"
        );
    }

    /// 足球的平局市场和晋级盘：名字要写清楚，不然拿不到正确的赔率
    #[test]
    fn soccer_draw_and_qualify_markets_are_validated() {
        let soccer = |extra: &str| {
            format!(
                "{SAMPLE}\n[[markets]]\nid = \"draw\"\nsport = \"soccer_epl\"\nschedule = \"traditional\"\nstart_time = \"2030-01-01T12:00:00Z\"\noutcome_a = \"Yes\"\noutcome_b = \"No\"\ndraw_rule = \"draw\"\n{extra}\n\n[oddspapi]\nenabled = true\n"
            )
        };
        let ok = soccer("[markets.oddspapi]\nnames = [\"Arsenal\", \"Chelsea\", \"Draw\"]");
        let cfg = AppConfig::parse(&ok).unwrap();
        let t = cfg.oddspapi_target(&cfg.markets[2]).unwrap();
        assert_eq!(t.sport_id, 10);
        assert_eq!(t.names.len(), 3);
        // 平局市场只写两个名字（或者不写，用 Yes / No）：拿不到平局的概率
        let e = AppConfig::parse(&soccer("[markets.oddspapi]\n")).unwrap_err();
        assert!(format!("{e:#}").contains("平局市场"), "{e:#}");
        let e = AppConfig::parse(&soccer(
            "[markets.odds_api]\nsport_key = \"soccer_epl\"\nnames = [\"Arsenal\", \"Chelsea\"]",
        ))
        .unwrap_err();
        assert!(format!("{e:#}").contains("odds_api.names"), "{e:#}");
        // Kalshi 只认两队的市场，平局市场不能用它做参考
        let k = format!(
            "{}\n[kalshi]\nenabled = true\n",
            ok.replace(
                "[markets.oddspapi]",
                "[markets.kalshi]\nevent = \"KXEPLGAME-X\"\n\n[markets.oddspapi]"
            )
        );
        assert!(AppConfig::parse(&k).is_err());
        // 晋级盘只有两路
        let q = ok.replace(
            "names = [\"Arsenal\", \"Chelsea\", \"Draw\"]",
            "names = [\"Arsenal\", \"Chelsea\", \"Draw\"]\nmarket = \"to_qualify\"",
        );
        assert!(AppConfig::parse(&q).is_err());
        let q = format!(
            "{SAMPLE}\n[[markets]]\nid = \"q\"\nsport = \"soccer\"\nschedule = \"traditional\"\nstart_time = \"2030-01-01T12:00:00Z\"\noutcome_a = \"Arsenal\"\noutcome_b = \"Chelsea\"\n\n[markets.oddspapi]\nmarket = \"to_qualify\"\n\n[oddspapi]\nenabled = true\n"
        );
        let cfg = AppConfig::parse(&q).unwrap();
        assert_eq!(
            cfg.oddspapi_target(&cfg.markets[2]).unwrap().market,
            PapiMarket::ToQualify
        );
    }

    #[test]
    fn parse_and_merge() {
        let cfg = AppConfig::parse(SAMPLE).unwrap();
        assert_eq!(cfg.engine.order_ttl, Duration::minutes(5));
        let m0 = &cfg.markets[0];
        let q0 = cfg.quoter_for(m0).unwrap();
        assert_eq!(q0.base_size, 20.0);
        assert_eq!(q0.max_net_shares, 100.0);
        assert_eq!(q0.tick, QuoterConfig::default().tick);
        let q1 = cfg.quoter_for(&cfg.markets[1]).unwrap();
        assert_eq!(q1.base_size, 40.0);
        assert!(cfg.schedule_for(m0).is_ok());
        assert!(!cfg.markets[1].settlement_verified);
        assert!(!cfg.engine.require_venue_book(), "模拟盘默认不要求自家盘口");
    }

    #[test]
    fn rejects_typos_everywhere() {
        let bad = SAMPLE.replace("max_net_shares = 100", "max_net_sharez = 100");
        assert!(AppConfig::parse(&bad).is_err());
        let bad = SAMPLE.replace("schedule = \"nba\"", "schedule = \"nope\"");
        assert!(AppConfig::parse(&bad).is_err());
        // 风控字段拼错：以前会悄悄回退到默认的 500
        let bad = format!("{SAMPLE}\n[risk]\nmax_total_los = 10\n");
        assert!(AppConfig::parse(&bad).is_err());
        let bad = SAMPLE.replace(
            "[quoter]\nbase_size = 40",
            "[quoter]\nbase_size = 40\nmax_net_sharez = 10",
        );
        assert!(AppConfig::parse(&bad).is_err());
        let bad = SAMPLE.replace("sport_key = \"x\"", "sport_key = \"x\"\nsportkey = \"y\"");
        assert!(AppConfig::parse(&bad).is_err());
    }

    #[test]
    fn rejects_bad_numbers_and_durations() {
        let bad = format!("{SAMPLE}\n[manual_odds]\nreload_every = \"0s\"\n");
        assert!(
            AppConfig::parse(&bad).is_err(),
            "0 秒间隔会让 tokio::time::interval panic"
        );
        let bad = format!("{SAMPLE}\n[polymarket]\nping_every = 0\n");
        assert!(AppConfig::parse(&bad).is_err());
        let bad = format!("{SAMPLE}\n[risk]\nmax_event_loss = -100\n");
        assert!(AppConfig::parse(&bad).is_err());
        let bad = format!("{SAMPLE}\n[risk]\nmax_event_loss = 600\nmax_total_loss = 500\n");
        assert!(AppConfig::parse(&bad).is_err());
        let bad = SAMPLE.replace("order_ttl = \"5m\"", "order_ttl = -10");
        assert!(AppConfig::parse(&bad).is_err());
        let bad = SAMPLE.replace(
            "[quoter]\nbase_size = 40",
            "[quoter]\nbase_size = 40\nmin_half_spread = 0.2",
        );
        assert!(AppConfig::parse(&bad).is_err());
        let bad = format!(
            "{SAMPLE}\n[[markets.blackouts]]\nstart = \"2026-12-06T00:00:00Z\"\nend = \"2026-12-05T23:00:00Z\"\nreason = \"x\"\n"
        );
        assert!(AppConfig::parse(&bad).is_err());
        let bad = SAMPLE.replace(
            "names = [\"MOUZ\", \"THE ONE\"]",
            "names = [\"MOUZ\", \"THE ONE\", \"Draw\"]",
        );
        assert!(
            AppConfig::parse(&bad).is_err(),
            "三路赔率必须指定 draw_rule"
        );
        let ok = bad.replace(
            "settlement_verified = true\nquoter",
            "settlement_verified = true\ndraw_rule = \"not_a\"\nquoter",
        );
        assert!(AppConfig::parse(&ok).is_ok());
    }

    #[test]
    fn live_mode_rejects_placeholders() {
        let live = SAMPLE.replace("mode = \"paper\"", "mode = \"live\"");
        assert!(AppConfig::parse(&live).is_err(), "实盘缺少 predict 段");
        let with_predict = live.replace(
            "[markets.odds_api]\nsport_key = \"x\"",
            "[markets.predict]\nmarket_id = \"填写\"\ntoken_a = \"填写\"\ntoken_b = \"2\"\n\n[markets.odds_api]\nsport_key = \"x\"",
        );
        assert!(AppConfig::parse(&with_predict).is_err());
        let same = with_predict.replace(
            "market_id = \"填写\"\ntoken_a = \"填写\"",
            "market_id = \"7\"\ntoken_a = \"2\"",
        );
        assert!(AppConfig::parse(&same).is_err(), "token_a == token_b");
        let good = same.replace("token_a = \"2\"", "token_a = \"1\"").replace(
            "[[markets]]\nid = \"nba-test\"",
            "[[markets]]\nid = \"nba-test\"\nenabled = false",
        );
        let cfg = AppConfig::parse(&good).unwrap();
        assert!(
            cfg.engine.require_venue_book(),
            "实盘默认要求新鲜的自家盘口"
        );
        assert!(cfg.lint().iter().any(|w| w.contains("endpoints_verified")));
    }

    #[test]
    fn lint_flags_placeholders() {
        let cfg = AppConfig::parse(include_str!("../config/example.toml")).unwrap();
        let lint = cfg.lint();
        assert!(lint.iter().any(|w| w.contains("占位符")), "{lint:?}");
        assert!(
            lint.iter().any(|w| w.contains("settlement_verified")),
            "{lint:?}"
        );
    }

    #[test]
    fn placeholder_polymarket_token_does_not_block_a_real_slug() {
        use crate::pricing::book::RefSource;
        let pm = |token: Option<&str>, slug: Option<&str>| MarketPolymarket {
            token_a: token.map(String::from),
            slug: slug.map(String::from),
            outcome_a_name: None,
        };
        // 模板里留着占位符 token，slug 已经填好：按 slug 去查（以前拿“填写”去订阅行情）
        let p = pm(Some("填写"), Some("cs2-mouz-one-2026-12-05"));
        assert_eq!(p.token(), None);
        assert_eq!(p.slug_filled(), Some("cs2-mouz-one-2026-12-05"));
        assert_eq!(pm(Some("  "), Some("s")).token(), None, "空串也算没填");
        // 填好的 token 优先，首尾空白去掉；占位符 slug 算没填
        let p = pm(Some(" 7132104567925221 "), Some("填写 slug"));
        assert_eq!(p.token(), Some("7132104567925221"));
        assert_eq!(p.slug_filled(), None);
        // 贴成了十六进制：不是 token id，不能拿去订阅
        assert_eq!(pm(Some("0xabc123"), None).token(), None);

        let with = |pm_toml: &str| {
            let text = format!("{SAMPLE}\n[polymarket]\nenabled = true\n").replace(
                "[markets.odds_api]\nsport_key = \"x\"",
                &format!(
                    "[markets.polymarket]\n{pm_toml}\n\n[markets.odds_api]\nsport_key = \"x\""
                ),
            );
            AppConfig::parse(&text).unwrap()
        };
        let poly_lint = |cfg: &AppConfig| {
            cfg.lint()
                .into_iter()
                .filter(|w| w.starts_with("cs2-test") && w.contains("polymarket"))
                .collect::<Vec<_>>()
        };
        // 占位符 token + 真 slug：有 Poly 参考，体检不该说“不会有参考价”
        let cfg = with("token_a = \"填写\"\nslug = \"cs2-mouz-one-2026-12-05\"");
        assert!(
            cfg.references_for(&cfg.markets[0])
                .contains(&RefSource::Polymarket)
        );
        assert!(poly_lint(&cfg).is_empty(), "{:?}", poly_lint(&cfg));
        // 格式不对的 token + 真 slug：能用，但要说一声
        let cfg = with("token_a = \"0xabc123\"\nslug = \"cs2-mouz-one-2026-12-05\"");
        assert!(
            cfg.references_for(&cfg.markets[0])
                .contains(&RefSource::Polymarket)
        );
        assert!(
            poly_lint(&cfg)[0].contains("改用 slug"),
            "{:?}",
            poly_lint(&cfg)
        );
        // 两个都是占位符：没有 Poly 参考
        let cfg = with("token_a = \"填写\"\nslug = \"填写\"");
        assert!(
            !cfg.references_for(&cfg.markets[0])
                .contains(&RefSource::Polymarket)
        );
        assert!(poly_lint(&cfg)[0].contains("不会有 Poly 参考价"));
        // 格式不对的 token、没有 slug：同样没有（以前被当成“填了”）
        let cfg = with("token_a = \"0xabc123\"");
        assert!(
            !cfg.references_for(&cfg.markets[0])
                .contains(&RefSource::Polymarket)
        );
        assert!(poly_lint(&cfg)[0].contains("不会有 Poly 参考价"));
    }

    #[test]
    fn shipped_example_config_parses() {
        let cfg = AppConfig::parse(include_str!("../config/example.toml")).unwrap();
        assert_eq!(cfg.markets.len(), 2);
        assert_eq!(cfg.odds_api.tiers.len(), 3);
        let q = cfg.quoter_for(&cfg.markets[0]).unwrap();
        assert_eq!(q.base_size, 30.0);
        assert!(!cfg.predict.endpoints_verified);
        assert!(cfg.predict.post_only);
        assert_eq!(cfg.active_markets().count(), 1);
    }
}
