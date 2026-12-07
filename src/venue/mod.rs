//! 下单通道：引擎发出 [`VenueCommand`]，通道回报 [`ExecReport`]。

pub mod paper;
pub mod predict;

use crate::risk::Execution;
use crate::types::{MarketId, QuoteSide};
use chrono::{DateTime, Utc};

#[derive(Debug, Clone, PartialEq)]
pub enum VenueCommand {
    Place {
        market: MarketId,
        client_id: u64,
        side: QuoteSide,
        exec: Execution,
        /// A 计价的报价
        price: f64,
        size: f64,
        expires_at: DateTime<Utc>,
    },
    Cancel {
        market: MarketId,
        client_id: u64,
    },
    /// market = None 表示所有市场。
    CancelAll {
        market: Option<MarketId>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum ExecReport {
    Accepted {
        market: MarketId,
        client_id: u64,
        venue_id: String,
    },
    /// 明确被拒（订单不存在于交易所）。`reason` 以交易所错误码开头，便于分类退避。
    Rejected {
        market: MarketId,
        client_id: u64,
        reason: String,
    },
    /// 下单结果未知（超时/断线/5xx）：交易所可能已经接单。通道会自己查清并清理，
    /// 之后再回报 Accepted / Cancelled / Rejected。
    PlaceUnknown {
        market: MarketId,
        client_id: u64,
        reason: String,
    },
    /// 已撤（含过期、被交易所取消）。之后仍可能收到撤单前已撮合部分的成交。
    Cancelled { market: MarketId, client_id: u64 },
    /// 撤单没成功。`gone = true` 只在执行通道确定这张单已不在交易所时才设（例如本地早已不跟踪它）；
    /// 绝不能靠匹配错误文字判断（网关的 “404 Not Found” 不代表订单没了）。
    CancelRejected {
        market: MarketId,
        client_id: u64,
        reason: String,
        gone: bool,
    },
    /// 交易所已撮合（FILLED），但链上结算还没完成（amountFilled 还没到）：
    /// 这张单继续占着风险和资金额度，不能当作已撤，更不能在同侧补单。
    Settling { market: MarketId, client_id: u64 },
    /// 执行通道发现无法安全继续的异常（例如成交量单位对不上、结算长时间不到账）：熔断该市场。
    Fault { market: MarketId, reason: String },
    Fill {
        market: MarketId,
        client_id: u64,
        /// 去重用的唯一 id（同一 id 只记一次）。
        fill_id: String,
        /// A 计价的成交价
        price: f64,
        shares: f64,
        fee: f64,
        ts: DateTime<Utc>,
    },
}

impl ExecReport {
    pub fn market(&self) -> &str {
        match self {
            ExecReport::Accepted { market, .. }
            | ExecReport::Rejected { market, .. }
            | ExecReport::PlaceUnknown { market, .. }
            | ExecReport::Cancelled { market, .. }
            | ExecReport::CancelRejected { market, .. }
            | ExecReport::Settling { market, .. }
            | ExecReport::Fault { market, .. }
            | ExecReport::Fill { market, .. } => market,
        }
    }
}
