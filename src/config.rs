//! 配置文件（TOML）。全局参数 + 每场比赛的映射与覆盖项。
//!
//! 每场比赛可以只覆盖部分参数，例如：
//! ```toml
//! [[markets]]
//! id = "..."
//! quoter = { base_size = 20, max_net_shares = 100 }
//! ```
//! 未写的字段沿用全局 `[quoter]`。

use crate::oms::ReconcileConfig;
use crate::pricing::consensus::ConsensusConfig;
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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct EngineConfig {
    pub mode: Mode,
    /// 定时重新评估的间隔（毫秒）。数据更新也会触发评估。
    pub tick_ms: u64,
    /// 订单寿命（同时不晚于开赛前截止时间）。
    #[serde(with = "dur")]
    pub order_ttl: Duration,
    /// Poly 数据超过这么久没更新，视为不可用。
    #[serde(with = "dur")]
    pub poly_max_age: Duration,
    /// 挂单/撤单超过这么久没确认，视为交易所异常。
    #[serde(with = "dur")]
    pub ack_timeout: Duration,
    /// 多个来源给出的开赛时间相差超过此值时告警（引擎始终取最早的）。
    #[serde(with = "dur")]
    pub start_time_tolerance: Duration,
    /// paper 模式手续费：fee = paper_fee_rate × min(p, 1−p) × 股数
    pub paper_fee_rate: f64,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            mode: Mode::Paper,
            tick_ms: 1000,
            order_ttl: Duration::minutes(10),
            poly_max_age: Duration::seconds(30),
            ack_timeout: Duration::seconds(15),
            start_time_tolerance: Duration::minutes(30),
            paper_fee_rate: 0.0,
        }
    }
}

/// The Odds API 轮询档位：距开赛 ≤ within 时，每 every 拉一次。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PollTier {
    #[serde(with = "dur")]
    pub within: Duration,
    #[serde(with = "dur")]
    pub every: Duration,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct OddsApiConfig {
    pub enabled: bool,
    /// 存放 API Key 的环境变量名（不要把 key 写进配置文件）。
    pub api_key_env: String,
    pub base_url: String,
    pub regions: String,
    /// 非空时用 bookmakers 参数代替 regions（每 10 家公司计 1 个 region 的额度）。
    pub bookmakers: Vec<String>,
    /// 套餐每月额度，用于预算。
    pub monthly_credits: u32,
    /// 保留额度，不用于常规轮询。
    pub reserve_credits: u32,
    /// as_of = 抓取时间 − source_lag（数据源自身的刷新延迟）。
    #[serde(with = "dur")]
    pub source_lag: Duration,
    /// 同一个 sport 两次请求的最小间隔（含“漂移触发刷新”）。
    #[serde(with = "dur")]
    pub min_interval: Duration,
    /// 按距开赛时间的轮询档位（取最紧的一档）。
    pub tiers: Vec<PollTier>,
}

impl Default for OddsApiConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            api_key_env: "ODDS_API_KEY".into(),
            base_url: "https://api.the-odds-api.com".into(),
            regions: "eu".into(),
            bookmakers: vec![],
            monthly_credits: 500,
            reserve_credits: 20,
            source_lag: Duration::seconds(30),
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
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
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
#[serde(default)]
pub struct PolymarketConfig {
    pub enabled: bool,
    pub ws_url: String,
    pub gamma_url: String,
    /// 计算深度时，中间价上下各取多少。
    pub depth_band: f64,
    #[serde(with = "dur")]
    pub ping_every: Duration,
}

impl Default for PolymarketConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            ws_url: "wss://ws-subscriptions-clob.polymarket.com/ws/market".into(),
            gamma_url: "https://gamma-api.polymarket.com".into(),
            depth_band: 0.03,
            ping_every: Duration::seconds(5),
        }
    }
}

/// Predict.fun 接口。合约地址、EIP-712 域、订单结构和金额算法来自官方 SDK；
/// REST 路径和响应格式未能在本环境核对官方文档，默认值需要你对照 dev.predict.fun 确认，
/// 确认后把 `endpoints_verified` 设为 true，live 模式才会启动。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct PredictConfig {
    pub base_url: String,
    pub api_key_env: String,
    pub private_key_env: String,
    /// 56 = BNB 主网，97 = 测试网
    pub chain_id: u64,
    /// 持仓所在地址；为空则用私钥对应的 EOA。
    pub maker_address: String,
    pub endpoints_verified: bool,
    pub use_jwt: bool,
    pub api_key_header: String,
    pub auth_message_path: String,
    pub auth_path: String,
    pub orderbook_path: String,
    pub create_order_path: String,
    pub cancel_orders_path: String,
    /// 用于读链上 ERC-1155 余额（检测成交）的 BNB RPC。
    pub rpc_url: String,
    #[serde(with = "dur")]
    pub book_poll_every: Duration,
    #[serde(with = "dur")]
    pub balance_poll_every: Duration,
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
            orderbook_path: "/v1/markets/{market_id}/orderbook".into(),
            create_order_path: "/v1/orders".into(),
            cancel_orders_path: "/v1/orders/remove".into(),
            rpc_url: "https://bsc-dataseed.bnbchain.org/".into(),
            book_poll_every: Duration::seconds(2),
            balance_poll_every: Duration::seconds(2),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct MarketPolymarket {
    /// A 结果对应的 CLOB token id（必须和 A 是同一个结果！）
    #[serde(default)]
    pub token_a: Option<String>,
    /// 可选：Gamma 市场 slug，用来自动查 token id 和开赛时间。
    #[serde(default)]
    pub slug: Option<String>,
    /// Poly 上 A 结果的名字（默认用 outcome_a）。
    #[serde(default)]
    pub outcome_a_name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct MarketOddsApi {
    pub sport_key: String,
    #[serde(default)]
    pub event_id: Option<String>,
    /// 数据源里 A、B（以及可选的平局）的名字，顺序 = [A, B, (Draw)]。
    pub names: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum BookOutcome {
    #[default]
    A,
    B,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct MarketPredict {
    pub market_id: String,
    /// A / B 结果的链上 token id（十进制字符串）。
    pub token_a: String,
    pub token_b: String,
    #[serde(default)]
    pub neg_risk: bool,
    #[serde(default)]
    pub yield_bearing: bool,
    #[serde(default)]
    pub fee_rate_bps: u32,
    /// Predict 订单簿以哪个结果计价。
    #[serde(default)]
    pub book_outcome: BookOutcome,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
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
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub quoter: Option<toml::Table>,
    #[serde(default)]
    pub blackouts: Vec<Blackout>,
    #[serde(default)]
    pub polymarket: Option<MarketPolymarket>,
    #[serde(default)]
    pub odds_api: Option<MarketOddsApi>,
    #[serde(default)]
    pub predict: Option<MarketPredict>,
    #[serde(default)]
    pub initial_position: Option<InitialPosition>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct AppConfig {
    pub engine: EngineConfig,
    pub risk: RiskConfig,
    pub consensus: ConsensusConfig,
    pub quoter: QuoterConfig,
    pub toxicity: ToxicityConfig,
    pub reconcile: ReconcileConfig,
    pub schedules: BTreeMap<String, ScheduleConfig>,
    pub odds_api: OddsApiConfig,
    pub manual_odds: ManualOddsConfig,
    pub polymarket: PolymarketConfig,
    pub predict: PredictConfig,
    pub markets: Vec<MarketConfig>,
}

impl AppConfig {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("读取配置 {}", path.display()))?;
        Self::parse(&text)
    }

    pub fn parse(text: &str) -> Result<Self> {
        let mut cfg: AppConfig = toml::from_str(text).context("解析配置")?;
        cfg.schedules
            .entry("esports".into())
            .or_insert_with(ScheduleConfig::esports_default);
        cfg.schedules
            .entry("traditional".into())
            .or_insert_with(ScheduleConfig::traditional_default);
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn active_markets(&self) -> impl Iterator<Item = &MarketConfig> {
        self.markets.iter().filter(|m| m.enabled.unwrap_or(true))
    }

    /// 全局 [quoter] 合并该场比赛的覆盖项。
    pub fn quoter_for(&self, m: &MarketConfig) -> Result<QuoterConfig> {
        match &m.quoter {
            None => Ok(self.quoter.clone()),
            Some(over) => {
                merge(&self.quoter, over).with_context(|| format!("市场 {} 的 quoter 覆盖项", m.id))
            }
        }
    }

    pub fn schedule_for(&self, m: &MarketConfig) -> Result<&ScheduleConfig> {
        self.schedules
            .get(&m.schedule)
            .ok_or_else(|| anyhow!("市场 {} 引用了不存在的时间表 '{}'", m.id, m.schedule))
    }

    pub fn validate(&self) -> Result<()> {
        for (name, s) in &self.schedules {
            s.validate().map_err(|e| anyhow!("时间表 {name}: {e}"))?;
        }
        let mut ids = HashSet::new();
        for m in &self.markets {
            if !ids.insert(&m.id) {
                bail!("市场 id 重复: {}", m.id);
            }
            self.schedule_for(m)?;
            let q = self.quoter_for(m)?;
            if !(q.tick > 0.0 && q.tick < 0.5) {
                bail!("市场 {}: tick 非法 {}", m.id, q.tick);
            }
            if !(q.min_price > 0.0 && q.min_price < q.max_price && q.max_price < 1.0) {
                bail!("市场 {}: min_price/max_price 非法", m.id);
            }
            if q.max_net_shares <= 0.0 || q.base_size <= 0.0 {
                bail!("市场 {}: max_net_shares/base_size 必须为正", m.id);
            }
            if let Some(o) = &m.odds_api
                && o.names.len() < 2
            {
                bail!("市场 {}: odds_api.names 至少要有 [A, B] 两个名字", m.id);
            }
        }
        Ok(())
    }
}

/// 把 `base` 序列化成 TOML 表，用 `over` 覆盖同名字段，再反序列化回来。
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
    }

    #[test]
    fn shipped_example_config_parses() {
        let cfg = AppConfig::parse(include_str!("../config/example.toml")).unwrap();
        assert_eq!(cfg.markets.len(), 2);
        assert_eq!(cfg.odds_api.tiers.len(), 3);
        let q = cfg.quoter_for(&cfg.markets[0]).unwrap();
        assert_eq!(q.base_size, 30.0);
        assert!(!cfg.predict.endpoints_verified);
        assert_eq!(cfg.active_markets().count(), 1);
    }

    #[test]
    fn rejects_unknown_override_and_bad_schedule() {
        let bad = SAMPLE.replace("max_net_shares = 100", "max_net_sharez = 100");
        assert!(AppConfig::parse(&bad).is_err());
        let bad = SAMPLE.replace("schedule = \"nba\"", "schedule = \"nope\"");
        assert!(AppConfig::parse(&bad).is_err());
    }
}
