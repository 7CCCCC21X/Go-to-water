//! 网页看板：查看状态，以及几个有限的操作（改时间安排、暂停 / 恢复）。
//!
//! 主循环每秒把引擎状态做成一份快照（[`Snapshot`]，已序列化成 JSON）发布出来，内置的小 HTTP 服务
//! 把它和一个静态页面交给浏览器。操作通过 `POST /api/control` 交给主循环执行（[`ControlRequest`]）。
//!
//! - 只有设置了环境变量 `DASHBOARD_PASSWORD`（至少 12 个字符）才启用。浏览器弹窗登录，用户名随意。
//! - 端口 `$PORT`（Railway 会注入，本地默认 8080）。监听地址：设了 `DASHBOARD_BIND` 就用它；
//!   否则设了 `PORT`（Railway，平台负责 HTTPS）时监听所有地址，没设时只监听本机 127.0.0.1——
//!   本地运行时看板是明文 HTTP，不该让同一网络里的其他人连上来（密码是明文传的）。
//!   容器镜像里设了 `DASHBOARD_BIND=0.0.0.0`（容器之外只能通过映射的端口访问）。
//! - 操作只有：改某场的时间安排 / 恢复配置、暂停（单场或全部）、恢复。不能下单、改风控、改配置。
//!   要密码，还要请求头 `X-Prematch-Control: 1`、并且来自看板自己的页面（`Origin` / `Sec-Fetch-Site`
//!   核对）：别的网站骗浏览器带着登录信息发过来的请求会被拒绝。设 `DASHBOARD_READONLY=true` 关掉操作。
//! - `/healthz` 不需要密码，只回 `ok`。快照里没有任何密钥。

use crate::logging::Alert;
use crate::oms::OrderStatus;
use crate::risk::Execution;
use crate::strategy::schedule::ScheduleConfig;
use crate::types::QuoteSide;
use anyhow::{Context, Result, bail};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use chrono::{DateTime, Utc};
use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::header::{self, HeaderMap, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde::{Deserialize, Serialize};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc, oneshot, watch};
use tracing::{debug, warn};

const INDEX_HTML: &str = include_str!("dashboard/index.html");
const APP_CSS: &str = include_str!("dashboard/app.css");
const APP_JS: &str = include_str!("dashboard/app.js");

/// 同时处理的连接数上限（看板在公网上，防止被占满）。每个连接只是一个很小的任务；以前只有 32 个，
/// 有人开 32 个只发半个请求头的连接，管理员和健康检查就都连不上了。
const MAX_CONNECTIONS: usize = 512;
/// 请求头必须在这么久之内收完（只发半个请求头的连接很快被踢掉）。
const HEADER_TIMEOUT: Duration = Duration::from_secs(5);
/// 一个连接从建立到结束最多这么久（不让慢慢读响应的连接一直占着名额）。
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(15);
/// 密码错误时的延迟，拖慢暴力猜测。
const AUTH_FAIL_DELAY: Duration = Duration::from_millis(400);
/// 最多这么多个“密码错误”的请求同时在等延迟；再多就直接回 429，不再占着连接等
/// （以前每个错误请求都占着一个连接名额等 400 毫秒，每秒几十个错误请求就能把名额占满）。
const AUTH_FAIL_SLOTS: usize = 8;
/// `Authorization` 头最长这么多字节（正常的 Basic 头不到 200 字节），超过的不解码直接拒绝。
const MAX_AUTH_HEADER: usize = 1024;
const MIN_PASSWORD_CHARS: usize = 12;
/// 操作请求的请求体最多这么大（正常的不到 1 KB）。
const MAX_CONTROL_BODY: usize = 8 * 1024;
/// 等主循环执行操作最多这么久。
const CONTROL_TIMEOUT: Duration = Duration::from_secs(5);
/// 看板页面发操作请求时带的请求头：别的网站用表单伪造不出来，用脚本带上它又过不了浏览器的跨域检查。
const CONTROL_HEADER: &str = "x-prematch-control";

// ---------------------------------------------------------------- 快照

/// 发给看板的完整状态。
#[derive(Debug, Clone, Serialize)]
pub struct Snapshot {
    pub generated_at: DateTime<Utc>,
    pub started_at: DateTime<Utc>,
    pub version: &'static str,
    pub commit: Option<String>,
    /// "paper" | "live" | "dry_run"
    pub mode: &'static str,
    /// 看板能不能操作（没设 DASHBOARD_READONLY）
    pub controls: bool,
    #[serde(flatten)]
    pub engine: EngineView,
    /// 最近的告警和错误日志（新的在前）。
    pub alerts: Vec<Alert>,
}

#[derive(Debug, Clone, Serialize)]
pub struct EngineView {
    pub shutting_down: bool,
    /// 所有市场已承诺的最坏亏损之和（持仓 + 未终结挂单）。
    pub committed: f64,
    pub max_total_loss: f64,
    pub max_event_loss: f64,
    pub usdt_balance: Option<f64>,
    pub markets: Vec<MarketView>,
    /// 最近成交（新的在前）。
    pub fills: Vec<FillView>,
    /// 数据源监控：每个源的变价次数、联动时先动 / 跟随的次数和延迟（最快的在前）。
    pub sources: Vec<crate::monitor::SourceStat>,
    /// 最近几小时里的联动次数（至少两个源同向移动）。
    pub source_joint_moves: usize,
    /// 移动多少美分算一次移动、相隔几分钟以内算同一次联动（`[monitor]`）。
    pub source_move_cents: f64,
    pub source_window_mins: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct MarketView {
    pub id: String,
    pub sport: String,
    pub outcome_a: String,
    pub outcome_b: String,
    /// 实际采用的开赛时间（配置和各数据源里最早的）。
    pub start: DateTime<Utc>,
    pub secs_to_start: i64,
    pub phase: &'static str,
    /// "quoting" 报价中 | "cancelled" 撤单 | "halted" 熔断 | "excluded" 按等级规则不做 | "waiting" 还没有决策
    pub state: &'static str,
    /// 撤单 / 熔断 / 不做的原因。
    pub reason: Option<String>,
    /// Polymarket 给的比赛等级（1 最高 … 5 最低）。
    pub tier: Option<u8>,
    /// 联赛 · 赛季 · 阶段
    pub league: Option<String>,
    /// 外部赔率共识的公允价（A 胜概率）。
    pub fair: Option<f64>,
    /// 加上 Polymarket 漂移修正后实际用来报价的公允价。
    pub fused_fair: Option<f64>,
    pub anchored: Option<bool>,
    pub dispersion: Option<f64>,
    /// 定价用的赔率距今多少秒。
    pub odds_age_secs: Option<i64>,
    pub books: Vec<BookView>,
    pub poly: Option<RefView>,
    pub poly_usable: bool,
    pub kalshi: Option<RefView>,
    pub kalshi_usable: bool,
    /// 这场配了 Kalshi
    pub kalshi_configured: bool,
    pub venue: VenueView,
    /// 当前的目标报价（A 计价）。
    pub our_bid: Option<LevelView>,
    pub our_ask: Option<LevelView>,
    pub orders: Vec<OrderView>,
    pub position: PositionView,
    /// 本场已承诺的最坏亏损（持仓 + 未终结挂单）。
    pub committed: f64,
    /// 按当前公允价估值的盈亏。
    pub mark_pnl: Option<f64>,
    /// 时间安排
    pub schedule: ScheduleView,
}

#[derive(Debug, Clone, Serialize)]
pub struct BookView {
    pub bookmaker: String,
    /// 去水后的 A 胜概率（无效时为空）。
    pub p: Option<f64>,
    pub margin: Option<f64>,
    pub age_secs: f64,
    pub anchor: bool,
    pub used: bool,
    pub priced: bool,
    pub note: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RefView {
    pub bid: f64,
    pub ask: f64,
    pub mid: f64,
    /// 参考价（冲击价中点，不受最前面的小单影响）
    pub price: f64,
    /// 确认价（时间加权中位数）
    pub confirmed: Option<f64>,
    pub age_secs: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct VenueView {
    pub bid: Option<LevelView>,
    pub ask: Option<LevelView>,
    pub age_secs: Option<i64>,
    pub tradable: bool,
    pub reason: String,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct LevelView {
    pub price: f64,
    pub size: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct OrderView {
    /// "买 A" / "卖 A"
    pub side: &'static str,
    /// 实际执行方式，例如 "买入 B"
    pub exec: &'static str,
    /// A 计价
    pub price: f64,
    pub size: f64,
    pub filled: f64,
    /// "待确认" | "在簿" | "撤单中" | "未知"
    pub status: &'static str,
    pub expires_in_secs: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct PositionView {
    pub a: f64,
    pub b: f64,
    pub net: f64,
    pub cash: f64,
    pub fees: f64,
    pub volume: f64,
    pub fills: u64,
    pub pnl_if_a: f64,
    pub pnl_if_b: f64,
    pub worst_case_loss: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct FillView {
    pub ts: DateTime<Utc>,
    pub market: String,
    pub side: &'static str,
    pub exec: &'static str,
    /// A 计价
    pub price: f64,
    pub shares: f64,
    pub fee: f64,
    /// 成交时的公允价
    pub fair: f64,
    /// 相对公允价的优势（美分，正 = 对我方有利）
    pub edge_cents: f64,
}

/// 一场比赛的时间安排（开赛前多久开始挂单、进入谨慎、只减仓、截止撤单，以及停挂窗口）。
#[derive(Debug, Clone, Serialize)]
pub struct ScheduleView {
    /// 配置里用的时间表名字（esports / soccer / ……）
    pub name: String,
    pub open_before_mins: f64,
    pub caution_before_mins: f64,
    pub reduce_only_before_mins: f64,
    pub cutoff_before_mins: f64,
    /// 相对开赛时间的停挂窗口（看板可以改）
    pub blackouts: Vec<BlackoutView>,
    /// 配置里写死时间的停挂窗口（看板不能改）
    pub fixed_blackouts: Vec<FixedBlackoutView>,
    /// 看板上改过（覆盖配置里的时间表，重启也保持，直到在看板上恢复）
    pub overridden: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct BlackoutView {
    pub from_mins: f64,
    pub to_mins: f64,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct FixedBlackoutView {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub reason: String,
}

fn mins(d: chrono::Duration) -> f64 {
    d.num_seconds() as f64 / 60.0
}

impl ScheduleView {
    pub fn of(
        name: &str,
        s: &ScheduleConfig,
        fixed: &[crate::strategy::schedule::Blackout],
        overridden: bool,
    ) -> Self {
        Self {
            name: name.to_string(),
            open_before_mins: mins(s.open_before),
            caution_before_mins: mins(s.caution_before),
            reduce_only_before_mins: mins(s.reduce_only_before),
            cutoff_before_mins: mins(s.cutoff_before),
            blackouts: s
                .blackouts
                .iter()
                .map(|b| BlackoutView {
                    from_mins: mins(b.from),
                    to_mins: mins(b.to),
                    reason: b.reason.clone(),
                })
                .collect(),
            fixed_blackouts: fixed
                .iter()
                .map(|b| FixedBlackoutView {
                    start: b.start,
                    end: b.end,
                    reason: b.reason.clone(),
                })
                .collect(),
            overridden,
        }
    }
}

// ---------------------------------------------------------------- 操作

/// 看板发来的操作（`POST /api/control` 的请求体，`action` 字段区分）。
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum ControlAction {
    /// 改这场的时间安排（覆盖配置，重启也保持）
    SetSchedule {
        market: String,
        schedule: ScheduleEdit,
    },
    /// 恢复配置里的时间安排
    ResetSchedule { market: String },
    /// 暂停（熔断，撤掉这场所有挂单，重启也保持）；market = "all" 暂停全部
    Halt {
        market: String,
        #[serde(default)]
        reason: String,
    },
    /// 解除熔断（持仓未核实的不能在线解除）
    Unhalt { market: String },
}

/// 看板上填的时间安排：开赛前多少分钟。
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleEdit {
    pub open_before_mins: f64,
    pub caution_before_mins: f64,
    pub reduce_only_before_mins: f64,
    pub cutoff_before_mins: f64,
    #[serde(default)]
    pub blackouts: Vec<BlackoutEdit>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlackoutEdit {
    pub from_mins: f64,
    pub to_mins: f64,
    #[serde(default)]
    pub reason: String,
}

/// 看板上能设的最早开挂时间：开赛前 14 天。
const MAX_SCHEDULE_MINS: f64 = 14.0 * 24.0 * 60.0;
/// 截止撤单至少要在开赛前这么多分钟（不能一直挂到开赛）。
const MIN_CUTOFF_MINS: f64 = 1.0;
const MAX_BLACKOUTS: usize = 5;

/// 看板上写的原因：去掉控制字符，最长 `max` 个字。
pub fn clean_text(s: &str, max: usize) -> String {
    s.chars()
        .filter(|c| !c.is_control())
        .take(max)
        .collect::<String>()
        .trim()
        .to_string()
}

impl ScheduleEdit {
    /// 换成时间表；不合理的（顺序不对、超出范围）返回原因。
    pub fn to_schedule(&self) -> std::result::Result<ScheduleConfig, String> {
        let dur = |name: &str, v: f64| -> std::result::Result<chrono::Duration, String> {
            if !(v.is_finite() && (0.0..=MAX_SCHEDULE_MINS).contains(&v)) {
                return Err(format!(
                    "{name}要在开赛前 0 到 {MAX_SCHEDULE_MINS:.0} 分钟之间"
                ));
            }
            Ok(chrono::Duration::seconds((v * 60.0).round() as i64))
        };
        if self.cutoff_before_mins < MIN_CUTOFF_MINS {
            return Err(format!("截止撤单至少要在开赛前 {MIN_CUTOFF_MINS:.0} 分钟"));
        }
        if self.blackouts.len() > MAX_BLACKOUTS {
            return Err(format!("停挂窗口最多 {MAX_BLACKOUTS} 个"));
        }
        let mut blackouts = Vec::new();
        for b in &self.blackouts {
            let reason = clean_text(&b.reason, 40);
            blackouts.push(crate::strategy::schedule::RelativeBlackout {
                from: dur("停挂窗口开始", b.from_mins)?,
                to: dur("停挂窗口结束", b.to_mins)?,
                reason: if reason.is_empty() {
                    "看板设置的停挂窗口".into()
                } else {
                    reason
                },
            });
        }
        let s = ScheduleConfig {
            open_before: dur("开始挂单", self.open_before_mins)?,
            caution_before: dur("进入谨慎", self.caution_before_mins)?,
            reduce_only_before: dur("只减仓", self.reduce_only_before_mins)?,
            cutoff_before: dur("截止撤单", self.cutoff_before_mins)?,
            blackouts,
        };
        s.validate().map_err(|e| {
            if e.starts_with("需要 open_before") {
                "顺序不对：要满足 开始挂单 > 进入谨慎 > 只减仓 > 截止撤单（都是开赛前多少分钟）"
                    .into()
            } else {
                e
            }
        })?;
        Ok(s)
    }
}

/// 把非有限数（NaN / 无穷）变成 None，看板里显示为“—”。
pub fn finite(x: f64) -> Option<f64> {
    x.is_finite().then_some(x)
}

pub fn side_label(side: QuoteSide) -> &'static str {
    match side {
        QuoteSide::Bid => "买 A",
        QuoteSide::Ask => "卖 A",
    }
}

pub fn exec_label(exec: Execution) -> &'static str {
    match exec {
        Execution::BuyA => "买入 A",
        Execution::SellB => "卖出 B",
        Execution::SellA => "卖出 A",
        Execution::BuyB => "买入 B",
    }
}

pub fn status_label(status: OrderStatus) -> &'static str {
    match status {
        OrderStatus::PendingNew => "待确认",
        OrderStatus::Live => "在簿",
        OrderStatus::PendingCancel => "撤单中",
        OrderStatus::Unknown => "未知",
        OrderStatus::Settling => "结算中",
    }
}

// ---------------------------------------------------------------- 配置与认证

#[derive(Clone)]
pub struct DashboardConfig {
    pub addr: SocketAddr,
    password: String,
    /// 允许在看板上操作（改时间安排、暂停 / 恢复）。`DASHBOARD_READONLY=true` 时关掉
    pub controls: bool,
}

impl std::fmt::Debug for DashboardConfig {
    // 不打印密码
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DashboardConfig")
            .field("addr", &self.addr)
            .field("controls", &self.controls)
            .finish_non_exhaustive()
    }
}

impl DashboardConfig {
    /// 从环境变量读：没设 `DASHBOARD_PASSWORD` → `None`（不启用）。
    pub fn from_env() -> Result<Option<Self>> {
        let readonly = match std::env::var("DASHBOARD_READONLY")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "" | "false" | "0" | "no" | "off" => false,
            "true" | "1" | "yes" | "on" => true,
            other => bail!("DASHBOARD_READONLY 只能是 true / false，收到 {other:?}"),
        };
        Ok(Self::from_values_bind(
            std::env::var("DASHBOARD_PASSWORD").ok().as_deref(),
            std::env::var("PORT").ok().as_deref(),
            std::env::var("DASHBOARD_BIND").ok().as_deref(),
        )?
        .map(|c| Self {
            controls: !readonly,
            ..c
        }))
    }

    pub fn from_values(password: Option<&str>, port: Option<&str>) -> Result<Option<Self>> {
        Self::from_values_bind(password, port, None)
    }

    pub fn from_values_bind(
        password: Option<&str>,
        port: Option<&str>,
        bind: Option<&str>,
    ) -> Result<Option<Self>> {
        let Some(password) = password.map(str::trim).filter(|p| !p.is_empty()) else {
            return Ok(None);
        };
        if password.chars().count() < MIN_PASSWORD_CHARS {
            bail!(
                "DASHBOARD_PASSWORD 至少要 {MIN_PASSWORD_CHARS} 个字符：看板可能暴露在公网上（不想启用看板就不要设这个变量）"
            );
        }
        let port_set = port.map(str::trim).filter(|p| !p.is_empty());
        let port = match port_set {
            Some(p) => p
                .parse::<u16>()
                .with_context(|| format!("PORT 不是有效端口：{p:?}"))?,
            None => 8080,
        };
        let host: std::net::IpAddr = match bind.map(str::trim).filter(|b| !b.is_empty()) {
            Some(b) => b
                .parse()
                .with_context(|| format!("DASHBOARD_BIND 不是有效的 IP 地址：{b:?}"))?,
            // Railway：平台在前面做 HTTPS，程序要监听所有地址它才连得上
            None if port_set.is_some() => [0, 0, 0, 0].into(),
            None => [127, 0, 0, 1].into(),
        };
        Ok(Some(Self {
            addr: SocketAddr::new(host, port),
            password: password.to_string(),
            controls: true,
        }))
    }
}

/// HTTP Basic 认证：只核对密码（用户名随意），常数时间比较。
#[derive(Clone)]
/// 只存“随机密钥 + 密码”的哈希，不存密码本身；比较的是两个定长的哈希，耗时和输入的长度无关
/// （以前直接比字节串，长度不同时立刻返回，能看出密码有多长）。
pub struct Auth {
    key: [u8; 32],
    digest: [u8; 32],
}

impl Auth {
    pub fn new(cfg: &DashboardConfig) -> Self {
        let mut key = [0u8; 32];
        if getrandom::fill(&mut key).is_err() {
            // 拿不到系统随机数（几乎不会）：退回用时间，哈希仍然是定长比较
            let t = Utc::now().timestamp_nanos_opt().unwrap_or_default();
            key[..8].copy_from_slice(&t.to_le_bytes());
        }
        let digest = Self::hash(&key, cfg.password.as_bytes());
        Self { key, digest }
    }

    fn hash(key: &[u8; 32], password: &[u8]) -> [u8; 32] {
        use sha3::{Digest, Keccak256};
        let mut h = Keccak256::new();
        h.update(key);
        h.update(password);
        h.finalize().into()
    }

    pub fn check(&self, headers: &HeaderMap) -> bool {
        let Some(value) = headers
            .get(header::AUTHORIZATION)
            .filter(|v| v.len() <= MAX_AUTH_HEADER)
            .and_then(|v| v.to_str().ok())
        else {
            return false;
        };
        let (scheme, rest) = value.split_at_checked(6).unwrap_or(("", ""));
        if !scheme.eq_ignore_ascii_case("basic ") {
            return false;
        }
        let Ok(raw) = STANDARD.decode(rest.trim()) else {
            return false;
        };
        let Some(colon) = raw.iter().position(|&c| c == b':') else {
            return false;
        };
        Self::hash(&self.key, &raw[colon + 1..])
            .ct_eq(&self.digest)
            .into()
    }
}

// ---------------------------------------------------------------- HTTP 服务

/// 主循环用：把最新快照发布给看板服务。
pub struct Publisher {
    tx: watch::Sender<Bytes>,
}

impl Publisher {
    pub fn publish(&self, snapshot: &Snapshot) {
        match serde_json::to_vec(snapshot) {
            Ok(v) => {
                self.tx.send_replace(Bytes::from(v));
            }
            Err(e) => warn!("看板快照序列化失败：{e}"),
        }
    }
}

/// 看板发给主循环的一个操作，执行结果从 `reply` 回去（成功：给人看的说明；失败：原因）。
pub struct ControlRequest {
    pub action: ControlAction,
    pub reply: oneshot::Sender<std::result::Result<String, String>>,
}

/// 绑定端口并在后台启动看板服务。允许操作时同时返回操作请求的接收端（主循环收）。
pub async fn start(
    cfg: &DashboardConfig,
) -> Result<(Publisher, Option<mpsc::Receiver<ControlRequest>>)> {
    let listener = TcpListener::bind(cfg.addr)
        .await
        .with_context(|| format!("看板无法监听 {}", cfg.addr))?;
    let (tx, rx) = watch::channel(Bytes::from_static(b"{}"));
    let (ctl_tx, ctl_rx) = if cfg.controls {
        let (t, r) = mpsc::channel(16);
        (Some(t), Some(r))
    } else {
        (None, None)
    };
    tokio::spawn(serve_with(
        listener,
        Auth::new(cfg),
        rx,
        AUTH_FAIL_DELAY,
        ctl_tx,
    ));
    Ok((Publisher { tx }, ctl_rx))
}

struct Shared {
    auth: Auth,
    status: watch::Receiver<Bytes>,
    fail_delay: Duration,
    /// 密码错误时等延迟的名额（见 [`AUTH_FAIL_SLOTS`]）
    fail_slots: Semaphore,
    /// 操作请求发给主循环（None = 只读）
    control: Option<mpsc::Sender<ControlRequest>>,
}

/// 启动只读的看板服务（一直运行）。`status` 是主循环发布的最新快照 JSON。
pub async fn serve(listener: TcpListener, auth: Auth, status: watch::Receiver<Bytes>) {
    serve_with(listener, auth, status, AUTH_FAIL_DELAY, None).await
}

async fn serve_with(
    listener: TcpListener,
    auth: Auth,
    status: watch::Receiver<Bytes>,
    fail_delay: Duration,
    control: Option<mpsc::Sender<ControlRequest>>,
) {
    let shared = Arc::new(Shared {
        auth,
        status,
        fail_delay,
        fail_slots: Semaphore::new(AUTH_FAIL_SLOTS),
        control,
    });
    let permits = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(e) => {
                warn!("看板接受连接失败：{e}");
                tokio::time::sleep(Duration::from_millis(200)).await;
                continue;
            }
        };
        let Ok(permit) = permits.clone().try_acquire_owned() else {
            debug!("看板连接数已满，丢弃新连接");
            continue;
        };
        let shared = shared.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let svc = service_fn(move |req: Request<Incoming>| {
                let shared = shared.clone();
                async move {
                    let resp = if req.method() == Method::POST && req.uri().path() == "/api/control"
                    {
                        handle_control(&shared, req).await
                    } else {
                        respond(&shared, req.method(), req.uri().path(), req.headers()).await
                    };
                    Ok::<_, Infallible>(resp)
                }
            });
            let conn = http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(HEADER_TIMEOUT)
                .max_buf_size(64 * 1024)
                .keep_alive(false)
                .serve_connection(TokioIo::new(stream), svc);
            match tokio::time::timeout(CONNECTION_TIMEOUT, conn).await {
                Ok(Err(e)) => debug!("看板连接结束：{e}"),
                Err(_) => debug!("看板连接超时，断开"),
                Ok(Ok(())) => {}
            }
        });
    }
}

/// HEAD 和 GET 一样处理、只是不带响应体（有的监控用 HEAD 探活，以前回 405）。
async fn respond(
    shared: &Shared,
    method: &Method,
    path: &str,
    headers: &HeaderMap,
) -> Response<Full<Bytes>> {
    if *method == Method::HEAD {
        let r = respond_get(shared, &Method::GET, path, headers).await;
        let (parts, _) = r.into_parts();
        return Response::from_parts(parts, Full::new(Bytes::new()));
    }
    respond_get(shared, method, path, headers).await
}

async fn respond_get(
    shared: &Shared,
    method: &Method,
    path: &str,
    headers: &HeaderMap,
) -> Response<Full<Bytes>> {
    if method != Method::GET {
        let mut r = reply(
            StatusCode::METHOD_NOT_ALLOWED,
            TEXT,
            "这个地址只支持 GET / HEAD（操作用 POST /api/control）",
        );
        r.headers_mut()
            .insert(header::ALLOW, HeaderValue::from_static("GET, HEAD"));
        return r;
    }
    if path == "/healthz" {
        return reply(StatusCode::OK, TEXT, "ok");
    }
    if let Some(r) = auth_failure(shared, headers).await {
        return r;
    }
    match path {
        "/" | "/index.html" => reply(StatusCode::OK, "text/html; charset=utf-8", INDEX_HTML),
        "/app.css" => reply(StatusCode::OK, "text/css; charset=utf-8", APP_CSS),
        "/app.js" => reply(StatusCode::OK, "text/javascript; charset=utf-8", APP_JS),
        "/api/status" => {
            let body = shared.status.borrow().clone();
            reply(StatusCode::OK, "application/json", body)
        }
        _ => reply(StatusCode::NOT_FOUND, TEXT, "没有这个页面"),
    }
}

/// 密码不对时的回应（带延迟，拖慢暴力猜测）；密码对返回 None。
async fn auth_failure(shared: &Shared, headers: &HeaderMap) -> Option<Response<Full<Bytes>>> {
    if shared.auth.check(headers) {
        return None;
    }
    if !shared.fail_delay.is_zero() {
        match shared.fail_slots.try_acquire() {
            Ok(_slot) => tokio::time::sleep(shared.fail_delay).await,
            // 同时在猜密码的太多：不再陪它等，直接拒绝
            Err(_) => {
                return Some(reply(StatusCode::TOO_MANY_REQUESTS, TEXT, "请求太频繁"));
            }
        }
    }
    let mut r = reply(StatusCode::UNAUTHORIZED, TEXT, "需要密码");
    r.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        HeaderValue::from_static("Basic realm=\"prematch-mm\", charset=\"UTF-8\""),
    );
    Some(r)
}

/// 操作请求是不是看板自己的页面发的：要带 [`CONTROL_HEADER`]，浏览器给了 `Sec-Fetch-Site` 就必须是
/// same-origin，给了 `Origin` 就必须和 `Host` 是同一个地址。别的网站可以骗浏览器带着看板的登录信息
/// 发请求（CSRF），但带不上这个请求头、也改不了 Origin。
fn same_origin(headers: &HeaderMap) -> bool {
    let get = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
    if get(CONTROL_HEADER) != Some("1") {
        return false;
    }
    if get("sec-fetch-site").is_some_and(|s| !s.eq_ignore_ascii_case("same-origin")) {
        return false;
    }
    match get("origin") {
        None => true,
        Some(origin) => {
            let host = get("host").unwrap_or("");
            let origin_host = origin
                .split_once("://")
                .map_or("", |(_, rest)| rest.trim_end_matches('/'));
            !host.is_empty() && origin_host.eq_ignore_ascii_case(host)
        }
    }
}

fn json_reply(status: StatusCode, ok: bool, message: &str) -> Response<Full<Bytes>> {
    reply(
        status,
        "application/json",
        serde_json::json!({ "ok": ok, "message": message }).to_string(),
    )
}

/// `POST /api/control`：核对密码和来源，读 JSON，交给主循环执行，等结果。
async fn handle_control(shared: &Shared, req: Request<Incoming>) -> Response<Full<Bytes>> {
    use http_body_util::BodyExt;
    let (parts, body) = req.into_parts();
    if let Some(r) = auth_failure(shared, &parts.headers).await {
        return r;
    }
    let Some(tx) = &shared.control else {
        return json_reply(
            StatusCode::FORBIDDEN,
            false,
            "看板是只读的（设了 DASHBOARD_READONLY）",
        );
    };
    if !same_origin(&parts.headers) {
        warn!("看板拒绝了一个不是从看板页面发出的操作请求");
        return json_reply(StatusCode::FORBIDDEN, false, "拒绝：操作只能从看板页面发出");
    }
    let json = parts
        .headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.trim()
                .to_ascii_lowercase()
                .starts_with("application/json")
        });
    if !json {
        return json_reply(StatusCode::UNSUPPORTED_MEDIA_TYPE, false, "请求体要是 JSON");
    }
    let bytes = match http_body_util::Limited::new(body, MAX_CONTROL_BODY)
        .collect()
        .await
    {
        Ok(c) => c.to_bytes(),
        Err(_) => {
            return json_reply(StatusCode::PAYLOAD_TOO_LARGE, false, "请求体太大或没读完");
        }
    };
    let action: ControlAction = match serde_json::from_slice(&bytes) {
        Ok(a) => a,
        Err(e) => {
            return json_reply(
                StatusCode::BAD_REQUEST,
                false,
                &format!("请求格式不对：{e}"),
            );
        }
    };
    let (rtx, rrx) = oneshot::channel();
    if tx
        .send(ControlRequest { action, reply: rtx })
        .await
        .is_err()
    {
        return json_reply(StatusCode::SERVICE_UNAVAILABLE, false, "程序正在退出");
    }
    match tokio::time::timeout(CONTROL_TIMEOUT, rrx).await {
        Ok(Ok(Ok(msg))) => json_reply(StatusCode::OK, true, &msg),
        Ok(Ok(Err(msg))) => json_reply(StatusCode::UNPROCESSABLE_ENTITY, false, &msg),
        Ok(Err(_)) => json_reply(StatusCode::SERVICE_UNAVAILABLE, false, "程序正在退出"),
        Err(_) => json_reply(
            StatusCode::GATEWAY_TIMEOUT,
            false,
            "程序 5 秒没有处理这个操作，请看日志",
        ),
    }
}

const TEXT: &str = "text/plain; charset=utf-8";

/// 所有响应都带的安全头：不缓存、不嗅探类型、不许被嵌入、只加载本站资源。
fn reply(status: StatusCode, content_type: &str, body: impl Into<Bytes>) -> Response<Full<Bytes>> {
    let mut r = Response::new(Full::new(body.into()));
    *r.status_mut() = status;
    let h = r.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_str(content_type).expect("合法的 content-type"),
    );
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    h.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    h.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; \
             img-src 'self' data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
        ),
    );
    r
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;

    fn cfg() -> DashboardConfig {
        DashboardConfig::from_values(Some("correct horse battery"), None)
            .unwrap()
            .unwrap()
    }

    fn basic(user_pass: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Basic {}", STANDARD.encode(user_pass))).unwrap(),
        );
        h
    }

    fn shared() -> Shared {
        let (_tx, rx) = watch::channel(Bytes::from_static(br#"{"ok":true}"#));
        Shared {
            auth: Auth::new(&cfg()),
            status: rx,
            fail_delay: Duration::ZERO,
            fail_slots: Semaphore::new(AUTH_FAIL_SLOTS),
            control: None,
        }
    }

    async fn body(r: Response<Full<Bytes>>) -> String {
        String::from_utf8(r.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap()
    }

    #[test]
    fn config_from_env_values() {
        assert!(
            DashboardConfig::from_values(None, Some("1234"))
                .unwrap()
                .is_none()
        );
        assert!(
            DashboardConfig::from_values(Some("  "), None)
                .unwrap()
                .is_none()
        );
        assert!(DashboardConfig::from_values(Some("short"), None).is_err());
        let c = DashboardConfig::from_values(Some("a-long-enough-pw"), Some("4321"))
            .unwrap()
            .unwrap();
        assert_eq!(c.addr.port(), 4321);
        assert_eq!(cfg().addr.port(), 8080);
        // 监听地址：本地默认只监听本机；Railway（设了 PORT）监听所有地址；可以用 DASHBOARD_BIND 指定
        assert!(cfg().addr.ip().is_loopback());
        assert!(c.addr.ip().is_unspecified());
        let b = DashboardConfig::from_values_bind(Some("a-long-enough-pw"), None, Some("0.0.0.0"))
            .unwrap()
            .unwrap();
        assert!(b.addr.ip().is_unspecified() && b.addr.port() == 8080);
        assert!(
            DashboardConfig::from_values_bind(Some("a-long-enough-pw"), None, Some("nope"))
                .is_err()
        );
        assert!(DashboardConfig::from_values(Some("a-long-enough-pw"), Some("x")).is_err());
        // Debug 不泄露密码
        assert!(!format!("{c:?}").contains("long-enough"));
    }

    /// 内存里只有哈希，没有密码原文
    #[test]
    fn the_password_itself_is_not_kept() {
        let auth = Auth::new(&cfg());
        let pw = b"correct horse battery";
        assert!(!auth.key.windows(4).any(|w| pw.windows(4).any(|p| p == w)));
        assert!(
            !auth
                .digest
                .windows(4)
                .any(|w| pw.windows(4).any(|p| p == w))
        );
        assert!(auth.check(&basic("x:correct horse battery")));
        assert!(!auth.check(&basic("x:correct horse batter")));
        assert!(!auth.check(&basic("x:correct horse battery!")));
    }

    #[test]
    fn basic_auth_checks_password_only() {
        let auth = Auth::new(&cfg());
        assert!(auth.check(&basic("admin:correct horse battery")));
        assert!(auth.check(&basic(":correct horse battery")));
        // 密码里可以有冒号：只按第一个冒号切
        let c = DashboardConfig::from_values(Some("pa:ss:word:long"), None)
            .unwrap()
            .unwrap();
        assert!(Auth::new(&c).check(&basic("u:pa:ss:word:long")));
        assert!(!auth.check(&basic("admin:wrong password!!")));
        assert!(!auth.check(&basic("admin:correct horse batter")));
        assert!(!auth.check(&basic("no-colon")));
        assert!(!auth.check(&HeaderMap::new()));
        let mut h = HeaderMap::new();
        h.insert(header::AUTHORIZATION, HeaderValue::from_static("Basic !!!"));
        assert!(!auth.check(&h));
        h.insert(header::AUTHORIZATION, HeaderValue::from_static("Bearer x"));
        assert!(!auth.check(&h));
        // 方案名不区分大小写
        let mut h = HeaderMap::new();
        h.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!(
                "basic {}",
                STANDARD.encode("x:correct horse battery")
            ))
            .unwrap(),
        );
        assert!(auth.check(&h));
    }

    #[tokio::test]
    async fn routes_need_auth_and_carry_security_headers() {
        let s = shared();
        let none = HeaderMap::new();
        let ok = basic("x:correct horse battery");

        let r = respond(&s, &Method::GET, "/healthz", &none).await;
        assert_eq!(r.status(), StatusCode::OK);
        // HEAD 探活：200、不带内容
        let r = respond(&s, &Method::HEAD, "/healthz", &none).await;
        assert_eq!(r.status(), StatusCode::OK);
        assert!(body(r).await.is_empty());
        let r = respond(&s, &Method::POST, "/healthz", &none).await;
        assert_eq!(r.status(), StatusCode::METHOD_NOT_ALLOWED);

        for path in ["/", "/app.js", "/app.css", "/api/status", "/nope"] {
            let r = respond(&s, &Method::GET, path, &none).await;
            assert_eq!(r.status(), StatusCode::UNAUTHORIZED, "{path}");
            assert!(r.headers().contains_key(header::WWW_AUTHENTICATE));
        }
        let r = respond(&s, &Method::GET, "/api/status", &ok).await;
        assert_eq!(r.status(), StatusCode::OK);
        assert_eq!(r.headers()[header::CONTENT_TYPE], "application/json");
        assert_eq!(r.headers()[header::CACHE_CONTROL], "no-store");
        assert!(
            r.headers()[header::CONTENT_SECURITY_POLICY]
                .to_str()
                .unwrap()
                .contains("default-src 'none'")
        );
        assert_eq!(body(r).await, r#"{"ok":true}"#);

        let r = respond(&s, &Method::GET, "/", &ok).await;
        assert!(
            r.headers()[header::CONTENT_TYPE]
                .to_str()
                .unwrap()
                .starts_with("text/html")
        );
        assert!(body(r).await.contains("app.js"));
        assert_eq!(
            respond(&s, &Method::GET, "/nope", &ok).await.status(),
            StatusCode::NOT_FOUND
        );
        let r = respond(&s, &Method::POST, "/api/status", &ok).await;
        assert_eq!(r.status(), StatusCode::METHOD_NOT_ALLOWED);
    }

    /// 只发半个请求头、一直不发完的连接：很快被踢掉；开很多个也占不满名额，管理员和
    /// 健康检查照样能连上
    #[tokio::test]
    async fn idle_half_open_connections_do_not_lock_out_the_dashboard() {
        use tokio::io::AsyncWriteExt;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (_tx, rx) = watch::channel(Bytes::from_static(b"{}"));
        tokio::spawn(serve_with(
            listener,
            Auth::new(&cfg()),
            rx,
            Duration::ZERO,
            None,
        ));
        let mut idle = Vec::new();
        for _ in 0..64 {
            let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
            c.write_all(b"GET /api/status HTTP/1.1\r\nHost: x\r\n")
                .await
                .unwrap();
            idle.push(c);
        }
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()
            .unwrap();
        let r = client
            .get(format!("http://{addr}/healthz"))
            .send()
            .await
            .expect("64 个半开连接就把健康检查挡住了");
        assert_eq!(r.text().await.unwrap(), "ok");
        let r = client
            .get(format!("http://{addr}/api/status"))
            .basic_auth("me", Some("correct horse battery"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status().as_u16(), 200);
    }

    /// 超长的 Authorization 头不解码；同时在猜密码的请求太多时直接回 429，不占着连接等
    #[tokio::test]
    async fn oversized_auth_headers_and_password_floods_are_cut_short() {
        let auth = Auth::new(&cfg());
        let mut h = HeaderMap::new();
        // 密码是对的，但前面塞了 3000 个字符的用户名：超长，不解码直接拒绝
        let long = format!(
            "Basic {}",
            STANDARD.encode(format!("{}:correct horse battery", "u".repeat(3000)))
        );
        h.insert(header::AUTHORIZATION, HeaderValue::from_str(&long).unwrap());
        assert!(!auth.check(&h));
        let s = Arc::new(Shared {
            auth,
            status: watch::channel(Bytes::from_static(b"{}")).1,
            fail_delay: Duration::from_millis(300),
            fail_slots: Semaphore::new(AUTH_FAIL_SLOTS),
            control: None,
        });
        let wrong = basic("x:wrong password!!");
        let t0 = std::time::Instant::now();
        let tasks: Vec<_> = (0..40)
            .map(|_| {
                let s = s.clone();
                let h = wrong.clone();
                tokio::spawn(async move { respond(&s, &Method::GET, "/", &h).await.status() })
            })
            .collect();
        let mut limited = 0;
        for t in tasks {
            if t.await.unwrap() == StatusCode::TOO_MANY_REQUESTS {
                limited += 1;
            }
        }
        assert_eq!(
            limited,
            40 - AUTH_FAIL_SLOTS,
            "超出名额的错误请求应该马上被拒"
        );
        assert!(t0.elapsed() < Duration::from_secs(2));
    }

    /// 起一个带操作的看板服务，主循环那头用一个假的：收到什么操作就回什么，market = "bad" 回失败。
    async fn control_server(writable: bool) -> (String, Arc<std::sync::Mutex<Vec<ControlAction>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (_tx, rx) = watch::channel(Bytes::from_static(b"{}"));
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let ctl = if writable {
            let (tx, mut rx) = mpsc::channel::<ControlRequest>(4);
            let seen = seen.clone();
            tokio::spawn(async move {
                while let Some(req) = rx.recv().await {
                    let bad =
                        matches!(&req.action, ControlAction::Unhalt { market } if market == "bad");
                    seen.lock().unwrap().push(req.action);
                    let _ = req.reply.send(if bad {
                        Err("不行".into())
                    } else {
                        Ok("好了".into())
                    });
                }
            });
            Some(tx)
        } else {
            None
        };
        tokio::spawn(serve_with(
            listener,
            Auth::new(&cfg()),
            rx,
            Duration::ZERO,
            ctl,
        ));
        (format!("http://{addr}"), seen)
    }

    async fn post(base: &str, body: &str, headers: &[(&str, &str)]) -> (u16, serde_json::Value) {
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let mut req = client
            .post(format!("{base}/api/control"))
            .basic_auth("u", Some("correct horse battery"))
            .body(body.to_string());
        for (k, v) in headers {
            req = req.header(*k, *v);
        }
        let r = req.send().await.unwrap();
        let status = r.status().as_u16();
        let text = r.text().await.unwrap();
        (
            status,
            serde_json::from_str(&text).unwrap_or(serde_json::Value::String(text)),
        )
    }

    const JSON: (&str, &str) = ("content-type", "application/json");
    const CTL: (&str, &str) = ("x-prematch-control", "1");

    /// 操作接口：要密码、要看板页面自己发的（请求头 + 同源），JSON、大小有上限；
    /// 合格的请求交给主循环，结果原样回给页面
    #[tokio::test]
    async fn control_requests_are_checked_and_forwarded() {
        let (base, seen) = control_server(true).await;
        let halt = r#"{"action":"halt","market":"m","reason":"看看"}"#;
        // 没密码
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let r = client
            .post(format!("{base}/api/control"))
            .header(JSON.0, JSON.1)
            .header(CTL.0, CTL.1)
            .body(halt)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status().as_u16(), 401);
        // 别的网站伪造的：没有专用请求头 / 跨站 / Origin 对不上
        assert_eq!(post(&base, halt, &[JSON]).await.0, 403);
        assert_eq!(
            post(&base, halt, &[JSON, CTL, ("sec-fetch-site", "cross-site")])
                .await
                .0,
            403
        );
        assert_eq!(
            post(
                &base,
                halt,
                &[JSON, CTL, ("origin", "https://evil.example")]
            )
            .await
            .0,
            403
        );
        // 不是 JSON、太大、格式不对
        assert_eq!(
            post(&base, halt, &[CTL, ("content-type", "text/plain")])
                .await
                .0,
            415
        );
        let big = format!(
            r#"{{"action":"halt","market":"m","reason":"{}"}}"#,
            "x".repeat(9000)
        );
        assert_eq!(post(&base, &big, &[JSON, CTL]).await.0, 413);
        assert_eq!(
            post(&base, r#"{"action":"drop_tables"}"#, &[JSON, CTL])
                .await
                .0,
            400
        );
        assert!(seen.lock().unwrap().is_empty(), "上面这些都不能交给主循环");
        // 合格的：同源（浏览器会带 Origin 和 Sec-Fetch-Site）
        let origin = format!("http://{}", base.trim_start_matches("http://"));
        let (st, v) = post(
            &base,
            halt,
            &[
                JSON,
                CTL,
                ("origin", &origin),
                ("sec-fetch-site", "same-origin"),
            ],
        )
        .await;
        assert_eq!(st, 200, "{v}");
        assert_eq!(v["ok"], true);
        assert_eq!(v["message"], "好了");
        assert_eq!(
            seen.lock().unwrap().last(),
            Some(&ControlAction::Halt {
                market: "m".into(),
                reason: "看看".into()
            })
        );
        // 主循环说不行：原因回给页面
        let (st, v) = post(&base, r#"{"action":"unhalt","market":"bad"}"#, &[JSON, CTL]).await;
        assert_eq!(st, 422);
        assert_eq!(v["ok"], false);
        assert_eq!(v["message"], "不行");
        // 改时间安排：多写字段直接拒绝
        let (st, _) = post(
            &base,
            r#"{"action":"set_schedule","market":"m","schedule":{"open_before_mins":600,"caution_before_mins":120,"reduce_only_before_mins":45,"cutoff_before_mins":20,"max_loss":1}}"#,
            &[JSON, CTL],
        )
        .await;
        assert_eq!(st, 400);
    }

    #[tokio::test]
    async fn a_read_only_dashboard_refuses_actions() {
        let (base, _) = control_server(false).await;
        let (st, v) = post(&base, r#"{"action":"halt","market":"all"}"#, &[JSON, CTL]).await;
        assert_eq!(st, 403);
        assert!(v["message"].as_str().unwrap().contains("只读"), "{v}");
    }

    #[test]
    fn schedule_edits_are_validated_into_schedules() {
        let e = |open: f64, caution: f64, reduce: f64, cutoff: f64| ScheduleEdit {
            open_before_mins: open,
            caution_before_mins: caution,
            reduce_only_before_mins: reduce,
            cutoff_before_mins: cutoff,
            blackouts: vec![],
        };
        let s = e(2160.0, 120.0, 45.0, 20.0).to_schedule().unwrap();
        assert_eq!(s, ScheduleConfig::esports_default());
        assert!(
            e(60.0, 120.0, 45.0, 20.0)
                .to_schedule()
                .unwrap_err()
                .contains("顺序")
        );
        assert!(
            e(2160.0, 120.0, 45.0, 0.5).to_schedule().is_err(),
            "截止至少 1 分钟"
        );
        assert!(
            e(30000.0, 120.0, 45.0, 20.0).to_schedule().is_err(),
            "最多提前 14 天"
        );
        assert!(e(f64::NAN, 120.0, 45.0, 20.0).to_schedule().is_err());
        let mut w = e(1440.0, 90.0, 15.0, 5.0);
        w.blackouts.push(BlackoutEdit {
            from_mins: 80.0,
            to_mins: 55.0,
            reason: "首发\u{0}名单".into(),
        });
        let s = w.to_schedule().unwrap();
        assert_eq!(s.blackouts[0].reason, "首发名单", "去掉控制字符");
        w.blackouts[0].reason.clear();
        assert_eq!(
            w.to_schedule().unwrap().blackouts[0].reason,
            "看板设置的停挂窗口"
        );
        w.blackouts[0].from_mins = 50.0;
        assert!(w.to_schedule().is_err(), "窗口开始要早于结束");
        w.blackouts = (0..6)
            .map(|i| BlackoutEdit {
                from_mins: 100.0 - f64::from(i),
                to_mins: 90.0 - f64::from(i),
                reason: String::new(),
            })
            .collect();
        assert!(w.to_schedule().is_err(), "最多 5 个窗口");
    }

    #[tokio::test]
    async fn serves_over_http_end_to_end() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = watch::channel(Bytes::from_static(b"{}"));
        tokio::spawn(serve_with(
            listener,
            Auth::new(&cfg()),
            rx,
            Duration::ZERO,
            None,
        ));
        tx.send_replace(Bytes::from_static(br#"{"v":2}"#));

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let url = format!("http://{addr}/api/status");
        let r = client.get(&url).send().await.unwrap();
        assert_eq!(r.status().as_u16(), 401);
        let r = client
            .get(&url)
            .basic_auth("me", Some("correct horse battery"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status().as_u16(), 200);
        assert_eq!(r.text().await.unwrap(), r#"{"v":2}"#);
        let r = client
            .get(format!("http://{addr}/healthz"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.text().await.unwrap(), "ok");
    }
}
