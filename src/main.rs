//! 命令行入口。
//!
//! ```text
//! prematch-mm devig --odds 4.00,1.22                      # 各种去水方法对比
//! prematch-mm devig --book pinnacle=1.22,4.60 --book bet365=1.22,4.00   # 多家公司 → 共识公允价
//! prematch-mm quote --fair 0.796 --tts 3h --net 0         # 单次报价建议（手动挂单用）
//! prematch-mm check --config config.toml                  # 校验配置、显示各场阶段和待处理问题
//! prematch-mm run --config config.toml                    # 运行（paper 模拟盘）
//! prematch-mm run --config config.toml --live --dry-run   # 实盘配置，但只打印签名后的下单请求（签名打码）
//! prematch-mm cancel-all --config config.toml             # 运维：撤掉配置里市场在 Predict 上的所有挂单
//!                                     [--market <id>]...  #   只撤指定市场；--all-account 撤整个账户
//! prematch-mm discover --game cs2,dota2 --max-tier 3        # Polymarket 上即将开始的电竞比赛（带比赛等级）
//! ```
//!
//! 配置来源：`--config` / 环境变量 `PREMATCH_CONFIG`（文件路径），或环境变量 `PREMATCH_CONFIG_TOML`
//! （整段配置内容，云平台用），都没有就读 `./config.toml`。`--live` / `--dry-run` 也可以用
//! `PREMATCH_LIVE=true` / `PREMATCH_DRY_RUN=true`。日志格式见 `LOG_FORMAT`（text / json）。
//!
//! 退出码：0 正常；1 出错；2 命令行参数错误；10 退出时仍有未确认撤销的挂单（需要人工检查；
//! `cancel-all` 有暂时撤不掉的单时也是 10）。

use anyhow::{Context, Result, bail};
use chrono::Utc;
use clap::{Parser, Subcommand};
use prematch_mm::config::{AppConfig, Mode, PaperFillSource};
use prematch_mm::dashboard;
use prematch_mm::engine::{Engine, Event};
use prematch_mm::feeds::{RefreshSignal, kalshi, manual, odds_api, oddspapi, polymarket};
use prematch_mm::logging;
use prematch_mm::pricing::book::RefSource;
use prematch_mm::pricing::consensus::{BookQuote, ConsensusConfig, FairValue, consensus};
use prematch_mm::pricing::devig::{DevigMethod, devig};
use prematch_mm::risk::{Position, RiskView};
use prematch_mm::state::{self, StateStore};
use prematch_mm::strategy::quoter::{Decision, QuoteInputs, Quoter, QuoterConfig};
use prematch_mm::strategy::schedule::{Phase, ScheduleConfig, format_duration, parse_duration};
use prematch_mm::types::{Level, Top};
use prematch_mm::venue::VenueCommand;
use prematch_mm::venue::paper::PaperVenue;
use prematch_mm::venue::predict::{
    PredictExecutor, PredictMarket, PredictRest, Wallet, cancel_all_open,
};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{error, info, warn};

#[derive(Parser)]
#[command(
    name = "prematch-mm",
    about = "体育 / 电竞盘前做市（Predict.fun 挂单，外部赔率 + Polymarket 作参考）"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// 去水：比较各方法，或把多家公司的赔率合成一个公允价
    Devig {
        /// 单组赔率，逗号分隔，顺序 [A, B, (平)]，例如 4.00,1.22
        #[arg(long)]
        odds: Option<String>,
        /// 多家公司：名字=赔率A,赔率B，可重复，例如 --book pinnacle=1.22,4.60
        #[arg(long = "book")]
        books: Vec<String>,
        /// 共识使用的去水方法
        #[arg(long, value_enum, default_value = "power")]
        method: DevigMethod,
    },
    /// 算一次报价（手动挂单时用）：给公允价，或直接给各家赔率（一步完成去水 + 报价）
    Quote {
        /// A 结果的公允概率：0.796、79.6% 都可以
        #[arg(long, conflicts_with = "books")]
        fair: Option<String>,
        /// 或者直接给赔率：名字=赔率A,赔率B，可重复，例如 --book pinnacle=1.24,4.40
        #[arg(long = "book")]
        books: Vec<String>,
        /// 用 --book 时的去水方法（默认 power；带 --config 时默认用配置里 [consensus] 的）
        #[arg(long, value_enum)]
        method: Option<DevigMethod>,
        /// 各家去水概率的离散度：0.01 或 1¢（用 --book 时自动算）
        #[arg(long, default_value = "0.01")]
        dispersion: String,
        /// 距开赛时间，例如 3h、45m
        #[arg(long, default_value = "6h")]
        tts: String,
        /// A 的净持仓（股），正数 = 多 A
        #[arg(long, default_value_t = 0.0)]
        net: f64,
        /// 挂单场所上别人的最优买价 / 卖价（A 计价）
        #[arg(long)]
        best_bid: Option<f64>,
        #[arg(long)]
        best_ask: Option<f64>,
        /// 时间表：esports / traditional（或配置文件里的名字）
        #[arg(long, default_value = "esports")]
        schedule: String,
        /// 可选：从配置文件读取 [quoter]、[consensus] 和时间表
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// 上线前体检：配置、运行环境（模式、密钥是否设置、链）、手动赔率文件、每场的数据源和开赛时间
    Check {
        /// 配置文件（也可用环境变量 PREMATCH_CONFIG；或把整段配置放进 PREMATCH_CONFIG_TOML）
        #[arg(long, env = "PREMATCH_CONFIG")]
        config: Option<PathBuf>,
        /// 有任何需要处理的项就以非 0 退出（上线前脚本卡点用）
        #[arg(long)]
        strict: bool,
        /// 联网（只读）核对 Predict / Polymarket 上的市场：队名、token、开赛时间、精度费率
        #[arg(long)]
        fetch: bool,
    },
    /// 运行做市引擎
    Run {
        /// 配置文件（也可用环境变量 PREMATCH_CONFIG；或把整段配置放进 PREMATCH_CONFIG_TOML）
        #[arg(long, env = "PREMATCH_CONFIG")]
        config: Option<PathBuf>,
        /// 实盘确认开关（配置里 engine.mode 也必须是 "live"）
        #[arg(long, env = "PREMATCH_LIVE", value_parser = parse_switch)]
        live: bool,
        /// 实盘模式下只签名、打印请求体（签名打码），不真正发送
        #[arg(long, env = "PREMATCH_DRY_RUN", value_parser = parse_switch)]
        dry_run: bool,
    },
    /// 列出 Polymarket 上即将开始的电竞比赛（带比赛等级 1 最高 … 5 最低），可生成配置段
    Discover {
        /// 只看这些游戏，逗号分隔，例如 cs2,dota2,lol,val,rl
        #[arg(long, value_delimiter = ',')]
        game: Vec<String>,
        /// 只看等级 ≤ 此值的比赛；不填就用配置里的 selection.max_tier（没有配置 = 5，不限）
        #[arg(long)]
        max_tier: Option<u8>,
        /// 未来多少小时内开赛（1–720）
        #[arg(long, default_value_t = 48, value_parser = clap::value_parser!(u32).range(1..=720))]
        hours: u32,
        /// Polymarket 流动性（美元）下限
        #[arg(long, default_value_t = 0.0)]
        min_liquidity: f64,
        /// 也列出 Polymarket 没给等级的比赛
        #[arg(long)]
        include_unknown: bool,
        /// 输出能直接粘贴进配置的 [[markets]] 段（已在配置里的跳过）
        #[arg(long)]
        toml: bool,
        /// 可选：读配置里的 polymarket.gamma_url、selection.max_tier，并标出已经配置的比赛
        #[arg(long, env = "PREMATCH_CONFIG")]
        config: Option<PathBuf>,
    },
    /// 运维：解除熔断。不带参数时列出状态文件里熔断的市场；运行中的程序几秒内处理，
    /// 没在运行就下次启动时处理
    Unhalt {
        /// 要解除的市场 id（可以写多个）
        markets: Vec<String>,
        /// 解除全部市场
        #[arg(long, conflicts_with = "markets")]
        all: bool,
        /// 配置文件（也可用环境变量 PREMATCH_CONFIG；或把整段配置放进 PREMATCH_CONFIG_TOML）
        #[arg(long, env = "PREMATCH_CONFIG")]
        config: Option<PathBuf>,
        /// 写给哪个模式的状态文件：live / paper / dry_run。不填按配置的 engine.mode
        #[arg(long)]
        mode: Option<String>,
    },
    /// 运维：人工暂停某场（撤单、熔断并写进状态文件，之后用 unhalt 恢复）；运行中的程序几秒内处理
    Halt {
        /// 要暂停的市场 id（可以写多个）
        markets: Vec<String>,
        /// 暂停全部市场
        #[arg(long, conflicts_with = "markets")]
        all: bool,
        /// 原因（写进日志和看板）
        #[arg(long, default_value = "运维要求暂停")]
        reason: String,
        /// 配置文件（也可用环境变量 PREMATCH_CONFIG；或把整段配置放进 PREMATCH_CONFIG_TOML）
        #[arg(long, env = "PREMATCH_CONFIG")]
        config: Option<PathBuf>,
        /// 写给哪个模式的状态文件：live / paper / dry_run。不填按配置的 engine.mode
        #[arg(long)]
        mode: Option<String>,
    },
    /// 运维：撤掉配置里市场在 Predict 上的所有挂单（含 enabled = false 的市场；需要私钥和 API key）
    CancelAll {
        /// 配置文件（也可用环境变量 PREMATCH_CONFIG；或把整段配置放进 PREMATCH_CONFIG_TOML）
        #[arg(long, env = "PREMATCH_CONFIG")]
        config: Option<PathBuf>,
        /// 只撤这个市场（配置里的 id；可重复）
        #[arg(long = "market", value_name = "ID")]
        markets: Vec<String>,
        /// 撤掉这个账户在 Predict 上的全部挂单，不管是不是配置里的市场
        #[arg(long, conflicts_with = "markets")]
        all_account: bool,
    },
}

/// 开关型环境变量（`PREMATCH_LIVE` / `PREMATCH_DRY_RUN`）：只认明确的写法（前后空格忽略），
/// 其他任何值都报错拒绝启动。绝不能像通用的“非假即真”那样，把 "flase"、"disabled" 当成开。
fn parse_switch(s: &str) -> std::result::Result<bool, String> {
    match s.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" | "" => Ok(false),
        other => Err(format!(
            "只能是 true / false（或 1 / 0、yes / no、on / off），收到 {other:?}"
        )),
    }
}

fn parse_odds_list(s: &str) -> Result<Vec<f64>> {
    s.split(',')
        .map(|x| {
            x.trim()
                .parse::<f64>()
                .with_context(|| format!("赔率不是数字: {x}"))
        })
        .collect()
}

fn pct(p: f64) -> String {
    format!("{:6.2}%", p * 100.0)
}

fn outcome_label(i: usize, n: usize) -> String {
    match (n, i) {
        (2 | 3, 0) => "A".into(),
        (2 | 3, 1) => "B".into(),
        (3, 2) => "平".into(),
        _ => format!("O{}", i + 1),
    }
}

fn cmd_devig(odds: Option<String>, books: Vec<String>, method: DevigMethod) -> Result<()> {
    if odds.is_none() && books.is_empty() {
        bail!("请用 --odds 4.00,1.22 或 --book 公司=赔率A,赔率B 提供赔率");
    }
    if let Some(o) = odds {
        let odds = parse_odds_list(&o)?;
        let margin = prematch_mm::pricing::devig::overround(&odds)?;
        println!("赔率 {odds:?}  抽水 {:.2}%", margin * 100.0);
        println!(
            "{:<16}{}",
            "方法",
            (0..odds.len())
                .map(|i| format!("{:>10}", outcome_label(i, odds.len())))
                .collect::<String>()
        );
        for m in DevigMethod::ALL {
            match devig(&odds, m) {
                Ok(d) => println!(
                    "{:<16}{}   {}",
                    m.name(),
                    d.probs
                        .iter()
                        .map(|p| format!("{:>10}", pct(*p)))
                        .collect::<String>(),
                    d.param.map_or(String::new(), |k| format!("参数 {k:.4}"))
                ),
                Err(e) => println!("{:<16}{e}", m.name()),
            }
        }
        println!("\n提示：比例去水在强弱悬殊时高估冷门；二路盘 Shin 与加法完全相同。");
    }
    if !books.is_empty() {
        let cfg = ConsensusConfig {
            method,
            ..Default::default()
        };
        books_consensus(&books, &cfg)?;
    }
    Ok(())
}

/// `--book 名字=赔率A,赔率B` → 报价列表。
fn parse_books(books: &[String], now: chrono::DateTime<Utc>) -> Result<Vec<BookQuote>> {
    let mut quotes = Vec::new();
    for b in books {
        let (name, o) = b
            .split_once('=')
            .with_context(|| format!("格式应为 名字=赔率A,赔率B: {b}"))?;
        let odds = parse_odds_list(o)?;
        if odds.len() != 2 {
            bail!("--book 只支持二路赔率（三路请在配置里用 draw_rule）: {b}");
        }
        if odds.iter().any(|x| !x.is_finite() || *x <= 1.0) {
            bail!("赔率必须是大于 1 的十进制赔率: {b}");
        }
        quotes.push(BookQuote {
            bookmaker: name.trim().to_lowercase(),
            odds,
            as_of: now,
            source: "cli".into(),
            changed_at: None,
            confirmed_at: None,
        });
    }
    Ok(quotes)
}

/// 多家赔率 → 公允价（不打印）。
fn books_fair(
    books: &[String],
    cfg: &ConsensusConfig,
    now: chrono::DateTime<Utc>,
) -> Result<FairValue> {
    let quotes = parse_books(books, now)?;
    consensus(&quotes, cfg, now, None)
        .context("没有可用的报价（抽水/偏离过滤后为空，或来源之间分歧太大、没有多数）")
}

/// 多家赔率 → 去水表 + 公允价（打印），返回公允价。
fn books_consensus(books: &[String], cfg: &ConsensusConfig) -> Result<FairValue> {
    let method = cfg.method;
    let fv = books_fair(books, cfg, Utc::now())?;
    println!(
        "{:<16}{:>10}{:>10}{:>8}  备注",
        "公司", "A 概率", "抽水", "权重"
    );
    for b in &fv.books {
        // 没有参与定价的公司不显示权重，免得以为它被算进去了
        let (weight, note) = if b.priced {
            (
                format!("{:>8.1}", b.weight),
                b.note.clone().unwrap_or_default(),
            )
        } else if b.used && fv.anchored && !b.anchor {
            (
                format!("{:>8}", "-"),
                "未计入（有锐庄锚时只用锚定价，软庄只做校验）".to_string(),
            )
        } else {
            (
                format!("{:>8}", "-"),
                b.note.clone().unwrap_or_else(|| "未计入".into()),
            )
        };
        println!(
            "{:<16}{:>10}{:>10}{weight}  {}{note}",
            b.bookmaker,
            if b.p.is_finite() {
                pct(b.p)
            } else {
                "-".into()
            },
            if b.margin.is_finite() {
                pct(b.margin)
            } else {
                "-".into()
            },
            if b.anchor { "[锚] " } else { "" },
        );
    }
    println!(
        "\n公允价（{}）：A {}  B {}   离散度 {:.2}¢   {}",
        method.name(),
        pct(fv.p),
        pct(1.0 - fv.p),
        fv.dispersion * 100.0,
        if fv.anchored {
            "以锐庄为锚"
        } else {
            "无锐庄，按加权中位数"
        }
    );
    Ok(fv)
}

/// 概率参数：0.7933、79.33%、79.33（大于 1 按百分比理解）都可以。
fn parse_prob(s: &str, what: &str) -> Result<f64> {
    let t = s.trim();
    let (num, percent) = match t.strip_suffix('%') {
        Some(n) => (n.trim(), true),
        None => (t, false),
    };
    let v: f64 = num
        .parse()
        .with_context(|| format!("{what} 不是数字：{s}"))?;
    let p = if percent || v > 1.0 { v / 100.0 } else { v };
    if !(p > 0.0 && p < 1.0) {
        bail!("{what} 必须在 0 和 1 之间（或 0%–100%），当前 {s}");
    }
    Ok(p)
}

/// 离散度：0.0013 或 0.13¢。
fn parse_dispersion(s: &str) -> Result<f64> {
    let t = s.trim();
    let v = match t.strip_suffix('¢') {
        Some(n) => n.trim().parse::<f64>().map(|x| x / 100.0),
        None => t.parse::<f64>(),
    }
    .with_context(|| format!("--dispersion 不是数字：{s}"))?;
    if !(0.0..0.5).contains(&v) {
        bail!("--dispersion 必须是 0 到 0.5 之间的数（或 0¢–50¢），当前 {s}");
    }
    Ok(v)
}

struct QuoteArgs {
    fair: Option<String>,
    books: Vec<String>,
    method: Option<DevigMethod>,
    dispersion: String,
    tts: String,
    net: f64,
    best_bid: Option<f64>,
    best_ask: Option<f64>,
}

/// `quote` 命令用的公允价，以及它是不是“假定有锐庄锚”。
///
/// 用 `--book` 时原样用共识的结果：锚里有没有锐庄、用了几家都要带上（报价器据此加宽；
/// 以前这里写死成“有锐庄”，只给软庄赔率时算出来的价差比引擎窄）。
/// 直接给 `--fair` 时没有这些信息，按有锐庄锚算，由调用方在输出里说明。
fn quote_fair(
    fair: Option<&str>,
    books: &[String],
    dispersion: &str,
    ccfg: &ConsensusConfig,
    now: chrono::DateTime<Utc>,
) -> Result<(FairValue, bool)> {
    match (fair, books.is_empty()) {
        (Some(f), true) => Ok((
            FairValue {
                p: parse_prob(f, "--fair")?,
                anchored: true,
                n_used: 1,
                dispersion: parse_dispersion(dispersion)?,
                as_of: now,
                confirmed_at: now,
                fingerprint: 0,
                books: vec![],
            },
            true,
        )),
        (None, false) => {
            let fv = books_consensus(books, ccfg)?;
            println!();
            Ok((fv, false))
        }
        (None, true) => {
            bail!("请给 --fair 0.796（或 79.6%），或者用 --book 名字=赔率A,赔率B 直接给赔率")
        }
        (Some(_), false) => bail!("--fair 和 --book 只能给一个"),
    }
}

/// `quote` 命令的报价决定：和引擎用同一个报价器，只是没有参考市场、没有风控额度。
fn quote_decision(
    fv: FairValue,
    qcfg: QuoterConfig,
    phase: Phase,
    now: chrono::DateTime<Utc>,
    net: f64,
    best_bid: Option<f64>,
    best_ask: Option<f64>,
) -> Decision {
    let mut q = Quoter::new(qcfg);
    let mut pos = Position::default();
    if net > 0.0 {
        pos.a = net;
    } else {
        pos.b = -net;
    }
    let venue = Top {
        bid: best_bid.map(|price| Level { price, size: 1.0 }),
        ask: best_ask.map(|price| Level { price, size: 1.0 }),
    };
    q.decide(&QuoteInputs {
        now,
        phase,
        blackout: None,
        fair: Some(fv),
        anchor_seq: 1,
        refs: vec![],
        venue_raw: venue,
        venue_top: venue,
        risk: RiskView::unlimited(&pos),
        toxicity_penalty: 0.0,
        alarm: None,
    })
}

fn cmd_quote(args: QuoteArgs, schedule: String, config: Option<PathBuf>) -> Result<()> {
    let QuoteArgs {
        fair,
        books,
        method,
        dispersion,
        tts,
        net,
        best_bid,
        best_ask,
    } = args;
    if !net.is_finite() {
        bail!("--net 必须是有限的数（股数，正数 = 多 A），当前 {net}");
    }
    for (name, v) in [("--best-bid", best_bid), ("--best-ask", best_ask)] {
        if let Some(p) = v
            && !(p > 0.0 && p < 1.0)
        {
            bail!("{name} 必须在 0 和 1 之间，当前 {p}");
        }
    }
    if let (Some(b), Some(a)) = (best_bid, best_ask)
        && b >= a
    {
        bail!("--best-bid {b} 不低于 --best-ask {a}：盘口倒挂，请检查");
    }
    let (qcfg, ccfg, sched) = match config {
        Some(p) => {
            let c = AppConfig::load(&p)?;
            let s = c
                .schedules
                .get(&schedule)
                .cloned()
                .with_context(|| format!("配置里没有时间表 {schedule}"))?;
            (c.quoter, c.consensus, s)
        }
        None => (
            QuoterConfig::default(),
            ConsensusConfig::default(),
            match schedule.as_str() {
                "esports" => ScheduleConfig::esports_default(),
                "traditional" => ScheduleConfig::traditional_default(),
                "soccer" => ScheduleConfig::soccer_default(),
                other => {
                    bail!(
                        "未知时间表 '{other}'（不带 --config 时只有 esports / traditional / soccer）"
                    )
                }
            },
        ),
    };
    let now = Utc::now();
    let ccfg = ConsensusConfig {
        method: method.unwrap_or(ccfg.method),
        ..ccfg
    };
    let (fv, assumed_sharp) = quote_fair(fair.as_deref(), &books, &dispersion, &ccfg, now)?;
    let unanchored_extra = qcfg.unanchored_extra;
    let start = now + parse_duration(&tts).map_err(anyhow::Error::msg)?;
    let phase = sched.phase(start, now);
    let anchored = fv.anchored;
    let decision = quote_decision(fv, qcfg, phase, now, net, best_bid, best_ask);
    println!(
        "阶段：{}（距开赛 {}）",
        phase.label(),
        format_duration(start - now)
    );
    match decision {
        Decision::CancelAll { reason, .. } => println!("不挂单：{reason}"),
        Decision::Quote(p) => {
            println!(
                "公允 {:.3}  中心价 {:.3}  半价差 {:.1}¢（未接 Poly 参考，已含加宽；未计风控额度）",
                p.fair,
                p.reservation,
                p.half_spread * 100.0
            );
            if assumed_sharp && unanchored_extra > 0.0 {
                println!(
                    "  · 直接给 --fair 时按“锚里有锐庄（Pinnacle 等）”算；只有软庄时引擎会把半价差再加宽 {:.1}¢（用 --book 给赔率会自动判断）",
                    unanchored_extra * 100.0
                );
            } else if !anchored && unanchored_extra > 0.0 {
                println!(
                    "  · 这些赔率里没有锐庄：半价差已按引擎的规则加宽 {:.1}¢",
                    unanchored_extra * 100.0
                );
            }
            let mut locked = 0.0;
            match p.bid {
                Some(l) => {
                    let usdt = l.price * l.size;
                    locked += usdt;
                    println!(
                        "买 A：{:.3} × {} 股（= 买入 A 结果，锁 {usdt:.2} USDT）",
                        l.price, l.size
                    )
                }
                None => println!("买 A：不挂"),
            }
            match p.ask {
                Some(l) => {
                    let usdt = (1.0 - l.price) * l.size;
                    locked += usdt;
                    println!(
                        "卖 A：{:.3} × {} 股（= 买入 B 结果 @ {:.3}，锁 {usdt:.2} USDT）",
                        l.price,
                        l.size,
                        1.0 - l.price
                    )
                }
                None => println!("卖 A：不挂"),
            }
            if locked > 0.0 {
                println!(
                    "两边挂单合计锁定 {locked:.2} USDT（实盘还要扣除 collateral_reserve 的保留部分）"
                );
            }
            for n in p.notes {
                println!("  · {n}");
            }
        }
    }
    Ok(())
}

/// 按 `--config` / `PREMATCH_CONFIG` → `PREMATCH_CONFIG_TOML` → `./config.toml` 的顺序读配置。
fn load_config(path: Option<PathBuf>) -> Result<AppConfig> {
    let inline = std::env::var("PREMATCH_CONFIG_TOML").ok();
    AppConfig::load_from(path.as_deref(), inline.as_deref())
}

/// 配置可有可无的命令（discover）：给了就读，没给且当前目录也没有 config.toml 就用默认值。
fn load_config_optional(path: Option<PathBuf>) -> Result<Option<AppConfig>> {
    let inline = std::env::var("PREMATCH_CONFIG_TOML")
        .ok()
        .filter(|s| !s.trim().is_empty());
    if path.is_none() && inline.is_none() && !std::path::Path::new("config.toml").exists() {
        return Ok(None);
    }
    load_config(path).map(Some)
}

#[allow(clippy::too_many_arguments)]
async fn cmd_discover(
    games: Vec<String>,
    max_tier: Option<u8>,
    hours: u32,
    min_liquidity: f64,
    include_unknown: bool,
    toml_out: bool,
    config: Option<PathBuf>,
) -> Result<()> {
    use prematch_mm::discover;
    let cfg = load_config_optional(config)?;
    let max_tier = max_tier
        .or(cfg.as_ref().map(|c| c.selection.max_tier))
        .unwrap_or(5);
    if !(1..=5).contains(&max_tier) {
        bail!("--max-tier 必须在 1–5 之间（1 最高）");
    }
    let gamma_url = cfg
        .as_ref()
        .map(|c| c.polymarket.gamma_url.clone())
        .unwrap_or_else(|| "https://gamma-api.polymarket.com".into());
    let configured: HashSet<String> = cfg
        .iter()
        .flat_map(|c| c.markets.iter())
        .filter_map(|m| m.polymarket.as_ref()?.slug.clone())
        .collect();
    let now = Utc::now();
    let events = discover::fetch_esports_events(&gamma_url, now).await?;
    let filter = discover::Filter {
        games: games
            .iter()
            .map(|g| g.trim().to_lowercase())
            .filter(|g| !g.is_empty())
            .collect(),
        max_tier,
        include_unknown,
        within: chrono::Duration::hours(hours.into()),
        min_liquidity,
    };
    let list = discover::select(&events, now, &filter);

    if toml_out {
        let fresh: Vec<_> = list
            .iter()
            .filter(|c| !configured.contains(&c.slug))
            .collect();
        println!(
            "# prematch-mm discover：{} 场（已在配置里的 {} 场没有列出）。生成于 {} UTC",
            fresh.len(),
            list.len() - fresh.len(),
            now.format("%Y-%m-%d %H:%M")
        );
        println!(
            "# Predict 的 market_id / token 要自己查（GET /v1/markets/{{id}} 的 outcomes[].onChainId）；"
        );
        println!(
            "# 三边结算规则核对一致后再把 settlement_verified 改成 true。
"
        );
        for c in fresh {
            println!("{}", discover::toml_block(c));
        }
        return Ok(());
    }

    println!(
        "Polymarket 电竞比赛：未来 {hours} 小时内开赛、等级 ≤ {max_tier}{}{}{}，共 {} 场（Gamma 返回 {} 个事件）",
        if include_unknown {
            "（含无等级）"
        } else {
            ""
        },
        if filter.games.is_empty() {
            String::new()
        } else {
            format!("、游戏 {}", filter.games.join("/"))
        },
        if min_liquidity > 0.0 {
            format!("、流动性 ≥ ${min_liquidity:.0}")
        } else {
            String::new()
        },
        list.len(),
        events.len()
    );
    if list.is_empty() {
        return Ok(());
    }
    println!(
        "{:<17} {:<6} {:<4} {:>8}  {:<44} 联赛 · 赛季 · 阶段 | slug",
        "开赛 (UTC)", "游戏", "等级", "流动性", "对阵"
    );
    for c in &list {
        // 名字来自 Polymarket：只显示成一行（换行、控制字符不进终端）
        let teams = discover::one_line(&format!(
            "{} vs {}{}",
            c.outcome_a,
            c.outcome_b,
            c.best_of.map_or(String::new(), |b| format!(" (BO{b})"))
        ));
        println!(
            "{:<17} {:<6} {:<4} {:>8}  {:<44} {} | {}{}",
            c.start.format("%m-%d %H:%M"),
            discover::one_line(&c.game),
            c.meta.tier.map_or("-".into(), |t| t.to_string()),
            c.liquidity.map_or("-".into(), |l| format!("${l:.0}")),
            teams,
            discover::one_line(&c.meta.label().unwrap_or_else(|| "-".into())),
            discover::one_line(&c.slug),
            if configured.contains(&c.slug) {
                "  ✓ 已配置"
            } else {
                ""
            }
        );
    }
    println!("
加 --toml 输出配置段；等级：1 最高（如 DreamLeague、RLCS），5 最低（如 ESEA Advanced、各地区预选）。");
    Ok(())
}

/// 北京时间（+08:00）显示，方便对照赛程网站。
fn beijing(t: chrono::DateTime<Utc>) -> String {
    t.with_timezone(&chrono::FixedOffset::east_opt(8 * 3600).expect("合法偏移"))
        .format("%m-%d %H:%M")
        .to_string()
}

fn env_set(name: &str) -> bool {
    std::env::var(name).is_ok_and(|v| !v.trim().is_empty())
}

/// 读开关型环境变量（和 `run` 的 `--live` / `--dry-run` 同一套写法）；没设 = false，写错报错。
fn env_switch(name: &str) -> Result<bool> {
    switch_value(name, std::env::var(name).ok().as_deref())
}

fn switch_value(name: &str, value: Option<&str>) -> Result<bool> {
    match value {
        None => Ok(false),
        Some(v) => parse_switch(v).map_err(|e| anyhow::anyhow!("{name} {e}")),
    }
}

/// 上线前体检。只读：不签名、不下单；`--fetch` 时会联网读 Predict / Polymarket 的市场信息。
async fn cmd_check(path: Option<PathBuf>, strict: bool, fetch: bool) -> Result<()> {
    let cfg = load_config(path)?;
    let now = Utc::now();
    let mut issues: Vec<String> = cfg.lint();

    // —— 运行环境 ——
    let live_env = env_switch("PREMATCH_LIVE")?;
    let dry_env = env_switch("PREMATCH_DRY_RUN")?;
    let is_live = cfg.engine.mode == Mode::Live;
    let mode = match (is_live, live_env, dry_env) {
        (false, true, _) => {
            issues.push(
                "设了 PREMATCH_LIVE，但配置 engine.mode 不是 \"live\"：run 会拒绝启动".into(),
            );
            "模拟盘（paper）"
        }
        (false, false, _) => "模拟盘（paper）",
        (true, false, _) => "实盘配置，但没设 PREMATCH_LIVE（或 run --live）：run 会拒绝启动",
        (true, true, true) => "实盘 dry-run（只签名、不发送）",
        (true, true, false) => "实盘（真钱）",
    };
    println!("运行环境");
    println!("  生效模式：{mode}");
    let need_keys = is_live;
    let show = |name: &str, needed: bool| {
        let set = env_set(name);
        let state = match (set, needed) {
            (true, _) => "已设置",
            (false, true) => "缺失（必须）",
            (false, false) => "未设置",
        };
        println!("  {name}：{state}");
        !set && needed
    };
    if show(
        &cfg.predict.api_key_env,
        need_keys && cfg.predict.base_url.contains("api.predict.fun"),
    ) {
        issues.push(format!(
            "实盘需要环境变量 {}（主网每个请求都要 API key）",
            cfg.predict.api_key_env
        ));
    }
    if show(&cfg.predict.private_key_env, need_keys) {
        issues.push(format!("实盘需要环境变量 {}", cfg.predict.private_key_env));
    }
    if show(&cfg.odds_api.api_key_env, cfg.odds_api.enabled) {
        issues.push(format!(
            "odds_api 已启用，但没设环境变量 {}",
            cfg.odds_api.api_key_env
        ));
    }
    if show(&cfg.oddspapi.api_key_env, cfg.oddspapi.enabled) {
        issues.push(format!(
            "oddspapi 已启用，但没设环境变量 {}（在 oddspapi.io 注册后拿到的 API key）",
            cfg.oddspapi.api_key_env
        ));
    }
    show("DASHBOARD_PASSWORD", false);
    let state_file = configured_state_file(&cfg);
    println!(
        "  状态文件：{}",
        state_file.as_ref().map_or(
            "未设置（重启后熔断和已实现盈亏不会保留）".into(),
            |p| p.display().to_string()
        )
    );
    let chain_name = match cfg.predict.chain_id {
        56 => "BNB 主网",
        97 => "BNB 测试网",
        _ => "其他链",
    };
    // 只显示协议和主机：RPC 地址的路径 / 参数里常带服务商的 key
    let rpc = cfg
        .predict
        .effective_rpc_url()
        .map(|u| prematch_mm::net::origin_only(&u))
        .unwrap_or_else(|e| format!("（{e}）"));
    println!("  链：{} {chain_name}，RPC {rpc}", cfg.predict.chain_id);
    let testnet_api = cfg.predict.base_url.contains("testnet");
    if (cfg.predict.chain_id == 97) != testnet_api {
        issues.push(format!(
            "predict.chain_id = {} 与 base_url {} 不是同一个网络（测试网用 https://api-testnet.predict.fun 和 97）",
            cfg.predict.chain_id, cfg.predict.base_url
        ));
    }

    // —— 参考市场怎么影响报价（防操纵）——
    println!(
        "  参考市场：Polymarket {}，Kalshi {}；只用盘口冲击价（每侧前 {:.0} USDT），从不用成交价；确认窗口 {}s；{}（最多 ±{:.1}¢）",
        if cfg.polymarket.enabled { "开" } else { "关" },
        if cfg.kalshi.enabled { "开" } else { "关" },
        cfg.polymarket.impact_notional,
        cfg.engine.reference_confirm.num_seconds(),
        match cfg.quoter.ref_mode {
            prematch_mm::strategy::quoter::RefMode::Defensive =>
                "只做保护性调整（涨只抬卖价、跌只压买价）",
            prematch_mm::strategy::quoter::RefMode::Symmetric =>
                "两边一起移（需确认且各参考市场方向一致）",
        },
        cfg.quoter.poly_max_adjust * 100.0
    );

    // —— 手动赔率文件 ——
    let names: HashMap<String, manual::MarketNames> = cfg
        .active_markets()
        .map(|m| {
            (
                m.id.clone(),
                manual::MarketNames {
                    a: m.outcome_a.clone(),
                    b: m.outcome_b.clone(),
                },
            )
        })
        .collect();
    let mut manual_quotes: manual::QuotesByMarket = Default::default();
    if cfg.manual_odds.enabled {
        println!("\n手动赔率文件 {}", cfg.manual_odds.path);
        match std::fs::read_to_string(&cfg.manual_odds.path) {
            Err(e) => {
                println!("  ✗ 读不到：{e}");
                issues.push(format!("手动赔率文件 {} 读不到：{e}", cfg.manual_odds.path));
            }
            Ok(text) => {
                let mtime = std::fs::metadata(&cfg.manual_odds.path)
                    .and_then(|m| m.modified())
                    .map(chrono::DateTime::<Utc>::from)
                    .unwrap_or(now);
                // 和运行时同一套规则（读数时间不晚于文件保存时间，修改时间在未来时不可信）
                match manual::parse(&text, mtime, now, &names) {
                    Err(e) => {
                        println!("  ✗ {e:#}");
                        issues.push(format!("手动赔率文件有误：{e:#}"));
                    }
                    Ok(manual::Parsed {
                        quotes: map, notes, ..
                    }) => {
                        for n in notes {
                            println!("  · {n}");
                        }
                        for (id, qs) in &map {
                            // 每场的共识参数可能按项目覆盖过（例如足球、电竞的报价年龄上限不同）
                            let max_age_secs = cfg
                                .markets
                                .iter()
                                .find(|m| &m.id == id)
                                .and_then(|m| cfg.consensus_for(m).ok())
                                .map_or(cfg.consensus.max_age_secs, |c| c.max_age_secs);
                            let max_age = chrono::Duration::seconds(max_age_secs as i64);
                            let newest = qs.iter().map(|q| q.as_of).max().unwrap_or(now);
                            println!(
                                "  ✓ {id}：{} 条（{}），最新读数距今 {}",
                                qs.len(),
                                qs.iter()
                                    .map(|q| q.bookmaker.as_str())
                                    .collect::<Vec<_>>()
                                    .join("、"),
                                format_duration(now - newest)
                            );
                            if now - newest > max_age {
                                issues.push(format!(
                                    "{id}：手动赔率最新读数已经 {}，超过 consensus.max_age_secs，不会被使用",
                                    format_duration(now - newest)
                                ));
                            }
                        }
                        manual_quotes = map;
                    }
                }
            }
        }
    }

    // —— OddsPapi 额度 ——
    if cfg.oddspapi.enabled {
        let cache_path = cfg.oddspapi_cache_path(state_file.as_deref());
        let (used, spare) = match oddspapi::Cache::load(&cache_path) {
            Ok(c) => {
                let used = c.used_in(&oddspapi::month_key(now));
                (
                    used.to_string(),
                    format!("{:.0}", oddspapi::tokens(&cfg.oddspapi, used, now).max(0.0)),
                )
            }
            Err(e) => (format!("?（{e}）"), "?".into()),
        };
        let n = cfg
            .active_markets()
            .filter(|m| cfg.oddspapi_target(m).is_some())
            .count();
        println!(
            "\nOddsPapi：接 {n} 场；公司 {}；本月已用 {used}/{} 次请求（保留 {} 次），现在可用约 {spare} 次（没用完的留到后面）；按档位每场电竞约 {:.0} 次；计数文件 {}",
            cfg.oddspapi.bookmakers.join("、"),
            cfg.oddspapi.monthly_requests,
            cfg.oddspapi.reserve_requests,
            oddspapi::per_match_requests(
                &cfg.oddspapi.tiers,
                prematch_mm::strategy::schedule::ScheduleConfig::esports_default().open_before
            ),
            cache_path.display()
        );
    }

    // —— 比赛 ——
    println!(
        "\n比赛（{} 场，启用 {} 场）",
        cfg.markets.len(),
        cfg.active_markets().count()
    );
    for m in &cfg.markets {
        let s = cfg.schedule_for(m)?;
        let q = cfg.quoter_for(m)?;
        let enabled = m.enabled != Some(false);
        let mut sources: Vec<String> = Vec::new();
        if cfg.odds_api.enabled && m.odds_api.is_some() {
            sources.push("odds_api".into());
        }
        if let Some(t) = cfg.oddspapi_target(m) {
            sources.push(format!("oddspapi(项目 {})", t.sport_id));
        }
        if cfg.manual_odds.enabled
            && let Some(qs) = manual_quotes.get(&m.id)
        {
            sources.push(format!("手动赔率({}条)", qs.len()));
        }
        // 和 run 用同一个判断：全局开关开着、这场填了有效的映射
        for r in cfg.references_for(m) {
            sources.push(r.key().into());
        }
        let predict_ok = m
            .predict
            .as_ref()
            .is_some_and(|p| !prematch_mm::config::is_placeholder(&p.market_id));
        if predict_ok {
            sources.push("predict".into());
        }
        let tts = m.start_time - now;
        println!(
            "- {}{} [{}] {} vs {} | 开赛 {} UTC（北京 {}，{}） | 阶段 {} | tick {} | 每次 {} 股 | 净仓上限 {} | 结算规则已核对：{} | 数据源：{}",
            m.id,
            if enabled { "" } else { "（已停用）" },
            m.sport,
            m.outcome_a,
            m.outcome_b,
            m.start_time.format("%m-%d %H:%M"),
            beijing(m.start_time),
            if tts >= chrono::Duration::zero() {
                format!("还有 {}", format_duration(tts))
            } else {
                format!("已开赛 {}", format_duration(-tts))
            },
            s.phase(m.start_time, now).label(),
            q.tick,
            q.base_size,
            q.max_net_shares,
            if m.settlement_verified {
                "是"
            } else {
                "否（不会挂单）"
            },
            if sources.is_empty() {
                "无".to_string()
            } else {
                sources.join(" ")
            },
        );
        if !enabled {
            continue;
        }
        let has_odds = sources
            .iter()
            .any(|x| x == "odds_api" || x.starts_with("oddspapi") || x.starts_with("手动赔率"));
        let lint_said = issues
            .iter()
            .any(|w| w.starts_with(&format!("{}: 没有赔率来源", m.id)));
        if !has_odds && !lint_said {
            issues.push(format!(
                "{}：没有可用的赔率来源（odds_api 没开、没接 OddsPapi、手动赔率文件里没有这场），这场不会挂单",
                m.id
            ));
        }
        if tts < chrono::Duration::zero() {
            issues.push(format!(
                "{}：开赛时间已过（{} UTC）",
                m.id,
                m.start_time.format("%Y-%m-%d %H:%M")
            ));
        }
    }

    if fetch {
        check_fetch(&cfg, now, &mut issues).await;
    }

    if issues.is_empty() {
        println!("\n没有发现问题");
        return Ok(());
    }
    println!("\n需要处理（{} 项）：", issues.len());
    for w in &issues {
        println!("  ⚠ {w}");
    }
    if strict {
        bail!("--strict：有 {} 项需要处理", issues.len());
    }
    Ok(())
}

/// `check --fetch`：只读联网，对照 Predict / Polymarket 上的市场信息和配置（不签名、不下单）。
async fn check_fetch(cfg: &AppConfig, now: chrono::DateTime<Utc>, issues: &mut Vec<String>) {
    println!("\n联网核对（只读）");
    let rest = match PredictRest::new(cfg.predict.clone(), None) {
        Ok(r) => Some(r),
        Err(e) => {
            println!("  Predict：{e:#}");
            None
        }
    };
    let mainnet = cfg.predict.base_url.contains("api.predict.fun")
        && !cfg.predict.base_url.contains("testnet");
    let can_predict = rest.is_some() && (!mainnet || env_set(&cfg.predict.api_key_env));
    if rest.is_some() && !can_predict {
        println!(
            "  Predict 主网需要 API key：设置 {} 后再试（这一步跳过）",
            cfg.predict.api_key_env
        );
    }
    for m in cfg.active_markets() {
        println!("- {}（{} vs {}）", m.id, m.outcome_a, m.outcome_b);
        if let (Some(p), Some(rest)) = (&m.predict, rest.as_ref().filter(|_| can_predict)) {
            if prematch_mm::config::is_placeholder(&p.market_id) {
                println!("  Predict：market_id 还是占位符");
            } else {
                match rest.market(p.market_id.trim()).await {
                    Err(e) => {
                        println!("  Predict：读取市场 {} 失败：{e}", p.market_id);
                        issues.push(format!(
                            "{}：读取 Predict 市场 {} 失败：{e}",
                            m.id, p.market_id
                        ));
                    }
                    Ok(meta) => {
                        let d = meta.get("data").unwrap_or(&meta);
                        let outcomes: Vec<(String, String)> = d
                            .get("outcomes")
                            .and_then(|x| x.as_array())
                            .into_iter()
                            .flatten()
                            .map(|o| {
                                let s = |k: &str| {
                                    o.get(k)
                                        .map(|v| {
                                            v.as_str()
                                                .map(String::from)
                                                .unwrap_or_else(|| v.to_string())
                                        })
                                        .unwrap_or_default()
                                };
                                (s("name"), s("onChainId"))
                            })
                            .collect();
                        println!(
                            "  Predict：结果 {}；精度 {}；费率 {} bps；状态 {} / {}",
                            outcomes
                                .iter()
                                .map(|(n, _)| n.as_str())
                                .collect::<Vec<_>>()
                                .join(" / "),
                            d.get("decimalPrecision")
                                .map_or("-".into(), |v| v.to_string()),
                            d.get("feeRateBps").map_or("-".into(), |v| v.to_string()),
                            d.get("tradingStatus").map_or("-".into(), |v| v.to_string()),
                            d.get("status").map_or("-".into(), |v| v.to_string()),
                        );
                        let find = |name: &str| {
                            let want = prematch_mm::feeds::normalize_name(name);
                            outcomes
                                .iter()
                                .find(|(n, _)| prematch_mm::feeds::normalize_name(n) == want)
                                .map(|(_, id)| id.clone())
                        };
                        // 和启动核对一样：Predict 上的名字以 outcome_a_name / outcome_b_name 为准
                        // （没填才用 outcome_a / outcome_b）。以前这里只看队名，填了这两个字段的市场
                        // 会被误报“名字对不上”
                        let name_a = p.outcome_a_name.as_deref().unwrap_or(&m.outcome_a);
                        let name_b = p.outcome_b_name.as_deref().unwrap_or(&m.outcome_b);
                        match (find(name_a), find(name_b)) {
                            (Some(a), Some(b)) => {
                                let same = a == p.token_a.trim() && b == p.token_b.trim();
                                if same {
                                    println!("  ✓ token_a / token_b 与 Predict 一致");
                                } else {
                                    println!("  ✗ token 和 Predict 对不上，应为：");
                                    println!("      token_a = \"{a}\"   # {name_a}");
                                    println!("      token_b = \"{b}\"   # {name_b}");
                                    issues.push(format!("{}：predict.token_a / token_b 与交易所不一致（见上面的建议值）", m.id));
                                }
                            }
                            _ => {
                                println!(
                                    "  ✗ Predict 的结果名字和配置的名字（{name_a} / {name_b}）对不上（可用 outcome_a_name / outcome_b_name 指定）"
                                );
                                issues
                                    .push(format!("{}：Predict 结果名字与配置的名字对不上", m.id));
                            }
                        }
                        if let Ok(tick) = cfg.quoter_for(m).map(|q| q.tick)
                            && let Some(mut pm) = PredictMarket::from_config(m, tick)
                            && let Err(e) = pm.apply_meta(&meta)
                        {
                            println!("  ✗ 启动核对会失败：{e:#}");
                            issues.push(format!("{}：{e:#}", m.id));
                        }
                    }
                }
            }
        }
        if cfg.polymarket.enabled
            && let Some(pm) = &m.polymarket
            && let Some(slug) = pm.slug_filled()
        {
            match polymarket::fetch_gamma_market(&cfg.polymarket, slug).await {
                Err(e) => {
                    println!("  Polymarket：读取 {slug} 失败：{e:#}");
                    issues.push(format!("{}：读取 Polymarket {slug} 失败", m.id));
                }
                Ok(g) => {
                    let name_a = pm
                        .outcome_a_name
                        .clone()
                        .unwrap_or_else(|| m.outcome_a.clone());
                    println!(
                        "  Polymarket：结果 {}；开赛 {}；{}；等级 {}{}",
                        g.outcomes.join(" / "),
                        g.game_start.map_or("-".into(), |t| format!(
                            "{} UTC（北京 {}）",
                            t.format("%m-%d %H:%M"),
                            beijing(t)
                        )),
                        match g.usable() {
                            Ok(()) => "可用".to_string(),
                            Err(e) => e,
                        },
                        g.meta.tier.map_or("-".into(), |t| t.to_string()),
                        g.meta.label().map_or(String::new(), |l| format!("（{l}）")),
                    );
                    match g.token_for(&name_a) {
                        Some(t) => {
                            // 占位符 / 格式不对的 token_a 运行时会被忽略、改用 slug，这里也按没填算
                            if pm.token().is_some_and(|x| x != t) {
                                println!("  ✗ polymarket.token_a 与 Gamma 不一致，应为 \"{t}\"");
                                issues
                                    .push(format!("{}：polymarket.token_a 与 Gamma 不一致", m.id));
                            } else {
                                println!("  ✓ Polymarket 结果「{name_a}」对应 token {t}");
                            }
                        }
                        None => {
                            println!(
                                "  ✗ Polymarket 结果里没有「{name_a}」（可用 outcome_a_name 指定）"
                            );
                            issues.push(format!("{}：Polymarket 结果里没有「{name_a}」", m.id));
                        }
                    }
                    if let Some(gs) = g.game_start {
                        let diff = (gs - m.start_time).num_minutes();
                        if diff.abs() > cfg.engine.start_time_tolerance.num_minutes() {
                            println!("  ⚠ 配置的开赛时间和 Polymarket 相差 {diff} 分钟");
                            issues.push(format!(
                                "{}：start_time 和 Polymarket 相差 {diff} 分钟（时区写错？）",
                                m.id
                            ));
                        }
                        if gs < now {
                            println!("  ⚠ Polymarket 显示已经开赛");
                        }
                    }
                }
            }
        }
        if cfg.kalshi.enabled
            && let Some(k) = &m.kalshi
        {
            match kalshi::client() {
                Err(e) => println!("  Kalshi：{e:#}"),
                Ok(http) => match kalshi::resolve(
                    &http,
                    &cfg.kalshi,
                    k,
                    &m.outcome_a,
                    &m.outcome_b,
                    m.draw_rule,
                )
                .await
                {
                    Err(e) => {
                        println!("  ✗ Kalshi：{e:#}");
                        issues.push(format!("{}：Kalshi 市场核对失败", m.id));
                    }
                    Ok(r) => {
                        println!(
                            "  Kalshi：事件 {}（{}）；A 队市场 {}{}；{}",
                            r.event_ticker,
                            r.names.join(" / "),
                            r.a_ticker,
                            r.b_ticker
                                .as_deref()
                                .map_or(String::new(), |b| format!("，B 队市场 {b}（两本合并）")),
                            match &r.usable {
                                Ok(()) => "正在交易".to_string(),
                                Err(e) => e.clone(),
                            }
                        );
                        if r.usable.is_err() {
                            issues.push(format!("{}：Kalshi 市场不在交易", m.id));
                        }
                        let tickers: Vec<String> = std::iter::once(r.a_ticker.clone())
                            .chain(r.b_ticker.clone())
                            .collect();
                        match kalshi::fetch_books(&http, &cfg.kalshi, &tickers).await {
                            Ok(books) => {
                                let sub = kalshi::KalshiSub {
                                    market: m.id.clone(),
                                    a_ticker: r.a_ticker.clone(),
                                    b_ticker: r.b_ticker.clone(),
                                };
                                // 和运行时同一套规则：缺一队的盘口就没有参考价，不拿一半来合
                                match kalshi::sub_book(&sub, &books, now) {
                                    Err(t) => println!(
                                        "  Kalshi 批量返回里没有 {t} 的盘口：运行时这种时候没有 Kalshi 参考价"
                                    ),
                                    Ok(book) => match book
                                        .signal(cfg.kalshi.depth_band, cfg.kalshi.impact_notional)
                                    {
                                        Some(sg) => {
                                            println!(
                                                "  Kalshi 盘口（A 计价）：买 {:.3} / 卖 {:.3}，参考价（冲击价）{:.3}，±{:.0}¢ 内较薄一侧 {:.0} USDT",
                                                sg.bid,
                                                sg.ask,
                                                sg.micro,
                                                cfg.kalshi.depth_band * 100.0,
                                                sg.depth_notional
                                            );
                                            // 运行时太薄、太宽的参考盘口不参与（和 Polymarket 同一个标准）。
                                            // 盘口随时在变，只提示、不算待处理项
                                            if let Ok(q) = cfg.quoter_for(m)
                                                && !q.poly_signal_ok(&sg)
                                            {
                                                println!(
                                                    "  ⚠ 现在太薄或价差太宽（要求较薄一侧 ≥ {:.0} USDT、价差 ≤ {:.0}¢）：这一刻不会用作参考价",
                                                    q.poly_min_depth,
                                                    q.poly_max_spread * 100.0
                                                );
                                            }
                                        }
                                        None => println!(
                                            "  Kalshi 盘口是空的或只有一边（还没什么人挂单）：这一刻没有参考价"
                                        ),
                                    },
                                }
                            }
                            Err(e) => println!("  Kalshi 盘口读取失败：{e}"),
                        }
                    }
                },
            }
        }
    }

    if cfg.oddspapi.enabled {
        check_fetch_oddspapi(cfg, now, issues).await;
    }
}

/// `check --fetch` 的 OddsPapi 部分：找比赛、拉一次赔率，逐家显示能不能用。会花请求额度。
async fn check_fetch_oddspapi(
    cfg: &AppConfig,
    now: chrono::DateTime<Utc>,
    issues: &mut Vec<String>,
) {
    let markets: Vec<oddspapi::OddsPapiMarket> = cfg
        .active_markets()
        .filter_map(|m| {
            Some(oddspapi::OddsPapiMarket {
                id: m.id.clone(),
                target: cfg.oddspapi_target(m)?,
                start: m.start_time,
                open_before: cfg.schedule_for(m).ok()?.open_before,
            })
        })
        .collect();
    println!("\nOddsPapi（拉一次赔率，会花几次请求额度）");
    if markets.is_empty() {
        println!("  没有要接的比赛");
        return;
    }
    let client = match oddspapi::Client::from_env(&cfg.oddspapi) {
        Ok(c) => c,
        Err(e) => {
            println!("  {e}：跳过");
            return;
        }
    };
    let cache = cfg.oddspapi_cache_path(configured_state_file(cfg).as_deref());
    let report = oddspapi::check(&cfg.oddspapi, &client, &markets, Some(cache), now).await;
    println!(
        "  这次用了 {} 次请求；本月已用 {}/{} 次",
        report.requests, report.used_after, cfg.oddspapi.monthly_requests
    );
    if let Some(e) = &report.error {
        println!("  ✗ {e}");
        issues.push(format!("OddsPapi：{e}"));
    }
    for r in &report.markets {
        let Some(m) = cfg.markets.iter().find(|m| m.id == r.market) else {
            continue;
        };
        println!("- {}（{} vs {}）", m.id, m.outcome_a, m.outcome_b);
        if let Some(f) = &r.fixture {
            println!(
                "  比赛 {}：{}，{}，开赛 {}；A（{}）= participant{}",
                f.id,
                f.names,
                f.league.as_deref().unwrap_or("?"),
                f.start.map_or("?".into(), |t| format!(
                    "{} UTC（北京 {}）",
                    t.format("%m-%d %H:%M"),
                    beijing(t)
                )),
                m.outcome_a,
                if f.a_is_p1 { 1 } else { 2 }
            );
            if let Some(t) = f.start
                && (t - m.start_time).abs() > cfg.engine.start_time_tolerance
            {
                println!(
                    "  ⚠ 开赛时间和配置差 {} 分钟（运行时按最早的时间截止）",
                    (t - m.start_time).num_minutes().abs()
                );
            }
        }
        let mut usable = 0;
        for b in &r.books {
            match (&b.quote, &b.note) {
                (Some(q), _) => {
                    usable += 1;
                    let method = cfg
                        .consensus_for(m)
                        .map_or(cfg.consensus.method, |c| c.method);
                    let fair = prematch_mm::pricing::devig::devig(&q.odds, method)
                        .ok()
                        .and_then(|d| {
                            prematch_mm::pricing::consensus::binary_prob(&d.probs, m.draw_rule)
                                .map(|p| (p, d.margin))
                        });
                    println!(
                        "  ✓ {}：{}{}{}{}{}",
                        b.bookmaker,
                        q.odds
                            .iter()
                            .map(|o| format!("{o:.3}"))
                            .collect::<Vec<_>>()
                            .join(" / "),
                        fair.map_or(String::new(), |(p, margin)| format!(
                            " → A 去水 {:.1}%（抽水 {:.1}%）",
                            p * 100.0,
                            margin * 100.0
                        )),
                        // 限额低（开盘初期常见）说明这个价还没经过多少资金检验
                        b.limit.map_or(String::new(), |l| format!("；限额 {l:.0}")),
                        b.delay_ms.map_or(String::new(), |d| format!(
                            "；OddsPapi 比公司晚 {:.1} 秒看到变价",
                            d as f64 / 1000.0
                        )),
                        if b.rotated {
                            "（这家主客队和 OddsPapi 相反，已对调）"
                        } else {
                            ""
                        }
                    );
                }
                (None, Some(n)) => println!("  · {}：{n}", b.bookmaker),
                (None, None) => {}
            }
        }
        if let Some(p) = &r.problem {
            println!("  ✗ {p}");
            issues.push(format!("{}：OddsPapi {p}", m.id));
            for c in &r.nearby {
                println!("      候选：{c}");
            }
        } else if r.fixture.is_some() && usable == 0 {
            println!("  ⚠ 现在没有一家能用（停盘、断线、套餐不含这些公司，或者还没开盘）");
        }
    }
}

async fn cmd_cancel_all(path: Option<PathBuf>, only: Vec<String>, all_account: bool) -> Result<()> {
    let cfg = load_config(path)?;
    // 先核对 --market，再碰私钥和网络
    for id in &only {
        match cfg.markets.iter().find(|m| m.id == *id) {
            None => bail!("配置里没有市场 {id}"),
            Some(m) if m.predict.is_none() => {
                bail!("市场 {id} 没配 [markets.predict]，没有可撤的挂单")
            }
            Some(_) => {}
        }
    }
    let wallet = Arc::new(Wallet::from_env(&cfg.predict.private_key_env)?);
    let rest = PredictRest::new(cfg.predict.clone(), Some(wallet))?;
    if cfg.predict.use_jwt {
        rest.authenticate().await?;
    }
    // token → 市场 id：包括 enabled = false 的市场（停用之前挂的单也要能撤）
    let mut owner: HashMap<String, String> = HashMap::new();
    for m in &cfg.markets {
        if !only.is_empty() && !only.contains(&m.id) {
            continue;
        }
        if let Some(p) = &m.predict {
            for t in [&p.token_a, &p.token_b] {
                owner.insert(t.trim().to_string(), m.id.clone());
            }
        }
    }
    let tokens: HashSet<String> = owner.keys().cloned().collect();
    let disabled = cfg
        .markets
        .iter()
        .filter(|m| m.predict.is_some() && m.enabled == Some(false))
        .filter(|m| only.is_empty() || only.contains(&m.id))
        .count();
    let scope = if all_account {
        "整个账户".to_string()
    } else if only.is_empty() {
        format!(
            "配置里的 {} 个市场（含 {disabled} 个已停用）",
            cfg.markets.iter().filter(|m| m.predict.is_some()).count()
        )
    } else {
        format!("{}（含 {disabled} 个已停用）", only.join(", "))
    };
    let (found, r) = cancel_all_open(&rest, (!all_account).then_some(&tokens)).await?;
    for o in &found {
        let market = owner
            .get(&o.token_id)
            .map(String::as_str)
            .unwrap_or("(不在配置里)");
        let id = o.id.to_lowercase();
        let result = if r.removed.contains(&id) {
            "已撤"
        } else if r.noop.contains(&id) {
            "已终结"
        } else if r.rejected.contains(&id) {
            "暂时撤不掉"
        } else if r.invalid.contains(&o.id) || r.invalid.contains(&id) {
            "无效 id"
        } else {
            "没有回执"
        };
        info!(
            market,
            order_id = %o.id,
            hash = o.hash.as_deref().unwrap_or(""),
            token = %o.token_id,
            status = %o.status,
            result,
            "cancel-all"
        );
    }
    println!(
        "范围：{scope}。找到 {} 张挂单：已撤 {} 张，已终结 {} 张，暂时撤不掉 {} 张（removal lock），无效 id {} 张",
        found.len(),
        r.removed.len(),
        r.noop.len(),
        r.rejected.len(),
        r.invalid.len()
    );
    if !r.invalid.is_empty() {
        println!("无效的订单 id（不属于这个账户或已失效）：{:?}", r.invalid);
    }
    // 撤完再查一次：告诉用户现在线上还剩几张（同样的范围）
    let recheck = rest.open_orders().await.map(|left| {
        left.into_iter()
            .filter(|o| all_account || tokens.contains(&o.token_id))
            .collect::<Vec<_>>()
    });
    match &recheck {
        Ok(left) => {
            println!("当前线上剩余 OPEN 挂单：{} 张", left.len());
            for o in left {
                println!(
                    "  {} | 交易所 id {} | token {} | {}",
                    owner
                        .get(&o.token_id)
                        .map(String::as_str)
                        .unwrap_or("(不在配置里)"),
                    o.id,
                    o.token_id,
                    o.status
                );
            }
            if !left.is_empty() {
                println!("还有挂单没撤掉（可能在 removal lock 里），稍后再运行一次");
            }
        }
        Err(e) => println!(
            "复查剩余挂单失败：{e}。不能确认已经撤干净：请到 Predict 网页确认，或稍后再运行一次"
        ),
    }
    if !r.rejected.is_empty() {
        println!("撤不掉的订单：{:?}，稍后再运行一次", r.rejected);
    }
    if let Some(code) = cancel_all_exit_code(
        recheck.as_ref().map(Vec::len).map_err(|_| ()),
        !r.rejected.is_empty(),
    ) {
        std::process::exit(code);
    }
    Ok(())
}

/// cancel-all 的退出码：复查失败（不能确认撤干净）、复查还有剩余、或者有撤不掉的单 →
/// `EXIT_ORDERS_LEFT`。以前复查失败时返回 0，脚本会以为已经撤干净。
fn cancel_all_exit_code(left: Result<usize, ()>, rejected: bool) -> Option<i32> {
    match left {
        Err(()) => Some(EXIT_ORDERS_LEFT),
        Ok(n) if n > 0 || rejected => Some(EXIT_ORDERS_LEFT),
        Ok(_) => None,
    }
}

/// 状态文件（配置的路径，环境变量 `PREMATCH_STATE_FILE` 优先）。
fn configured_state_file(cfg: &AppConfig) -> Option<PathBuf> {
    std::env::var("PREMATCH_STATE_FILE")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .or_else(|| cfg.engine.state_file.clone())
}

/// 退出码：仍有订单没确认撤掉（与 clap 的参数错误 2 区分开）。
const EXIT_ORDERS_LEFT: i32 = 10;

/// 运维命令可能要操作的状态文件：(路径, 模式)。写了 `--mode` 就是那一个；没写时，模拟盘配置
/// 只有模拟盘一个，实盘配置下实盘和 dry-run 都可能在跑（同一份配置加 PREMATCH_DRY_RUN）。
fn candidate_states(cfg: &AppConfig, mode: Option<&str>) -> Result<Vec<(PathBuf, String)>> {
    let modes: Vec<&str> = match mode.map(str::trim) {
        Some(m @ ("live" | "paper" | "dry_run")) => vec![m],
        Some(other) => bail!("--mode 只能是 live / paper / dry_run，收到 {other:?}"),
        None if cfg.engine.mode == Mode::Live => vec!["live", "dry_run"],
        None => vec!["paper"],
    };
    let Some(base) = configured_state_file(cfg) else {
        bail!(
            "没有设置 engine.state_file（或环境变量 PREMATCH_STATE_FILE）：运行中的程序收不到这个请求"
        );
    };
    Ok(modes
        .into_iter()
        .map(|m| (state::path_for_mode(&base, m), m.to_string()))
        .collect())
}

/// `halt` 写给谁：只有一个候选（写了 `--mode`，或者模拟盘）就是它；否则写给所有已经有状态文件
/// 的模式——运行中的程序一定有（启动时就写）。暂停多写一份不会出错，写错了却会让真金白银的
/// 那个没停下来。都还没有状态文件时按 PREMATCH_DRY_RUN 选（和 `run` 同一个开关）。
///
/// 以前只看命令行所在 shell 的 PREMATCH_DRY_RUN：它和运行中的程序不一定一样（换了个终端、
/// 之前测试时 export 过），请求就写进了另一个模式的文件，没人处理。
fn halt_targets(
    cands: Vec<(PathBuf, String)>,
    exists: impl Fn(&std::path::Path) -> bool,
    dry_env: impl FnOnce() -> Result<bool>,
) -> Result<Vec<(PathBuf, String)>> {
    if cands.len() <= 1 {
        return Ok(cands);
    }
    let existing: Vec<(PathBuf, String)> =
        cands.iter().filter(|(p, _)| exists(p)).cloned().collect();
    if !existing.is_empty() {
        return Ok(existing);
    }
    let want = if dry_env()? { "dry_run" } else { "live" };
    Ok(cands.into_iter().filter(|(_, m)| m == want).collect())
}

/// 这个市场在状态里是不是需要解除（熔断、锚存疑、持仓未核实）。
fn needs_unhalt(m: &state::SavedMarket) -> bool {
    m.halted.is_some() || m.unknown_exposure || m.suspect.is_some()
}

/// `unhalt` 写给谁：只有一个候选就是它；否则看要解除的市场在哪个模式的状态里确实需要解除。
/// 只在一个模式里 → 写给它；两个都有 → 要求写 `--mode`（解除是放开风险的方向，不能猜）；
/// 都没有 → 不用写（返回 None）。这样既不会因为 shell 里的 PREMATCH_DRY_RUN 和运行中的程序
/// 不一样而写错，也不会在另一个模式的文件旁边留下一个过时的解除请求，等那个模式下次启动时
/// 放开一个当时并不想放开的市场。
fn unhalt_target(
    cands: Vec<(PathBuf, String, state::SavedState)>,
    ids: &[String],
) -> Result<Option<(PathBuf, String)>> {
    if cands.len() == 1 {
        return Ok(cands.into_iter().next().map(|(p, m, _)| (p, m)));
    }
    let wanted = |saved: &state::SavedState| {
        saved.markets.iter().any(|(id, m)| {
            needs_unhalt(m) && ids.iter().any(|x| x.eq_ignore_ascii_case("all") || x == id)
        })
    };
    let mut hits: Vec<(PathBuf, String)> = cands
        .into_iter()
        .filter(|(_, _, saved)| wanted(saved))
        .map(|(p, m, _)| (p, m))
        .collect();
    if hits.len() > 1 {
        bail!(
            "{} 里这些市场都是熔断 / 锚存疑的，不知道要解除哪一个：请加 --mode {}",
            hits.iter()
                .map(|(p, _)| p.display().to_string())
                .collect::<Vec<_>>()
                .join(" 和 "),
            hits.iter()
                .map(|(_, m)| m.as_str())
                .collect::<Vec<_>>()
                .join(" 或 --mode ")
        );
    }
    Ok(hits.pop())
}

fn print_halted(path: &std::path::Path, saved: &state::SavedState) {
    let halted: Vec<_> = saved
        .markets
        .iter()
        .filter(|(_, m)| needs_unhalt(m))
        .collect();
    if halted.is_empty() {
        println!("{}：没有熔断或锚存疑的市场", path.display());
        return;
    }
    println!("{}：熔断 / 锚存疑的市场", path.display());
    for (id, m) in halted {
        println!(
            "  {id}  {}{}{}{}",
            m.halted.as_deref().unwrap_or("-"),
            m.halted_at
                .map(|t| format!("（{}）", t.format("%Y-%m-%d %H:%M:%S UTC")))
                .unwrap_or_default(),
            if m.unknown_exposure {
                "  [持仓未核实：按单场亏损上限占用额度；要先重启程序（持仓从链上重新同步）才能解除]"
            } else {
                ""
            },
            m.suspect
                .as_deref()
                .map(|w| format!("  [锚存疑，不挂单：{w}]"))
                .unwrap_or_default()
        );
    }
}

fn cmd_halt(
    path: Option<PathBuf>,
    markets: Vec<String>,
    all: bool,
    reason: String,
    mode: Option<String>,
) -> Result<()> {
    let cfg = load_config(path)?;
    if markets.is_empty() && !all {
        bail!("请写要暂停的市场 id，或用 --all");
    }
    let ids = if all {
        vec!["all".to_string()]
    } else {
        markets
    };
    for id in &ids {
        if id != "all" && !cfg.markets.iter().any(|m| m.id == *id) {
            bail!("配置里没有市场 {id}");
        }
    }
    let targets = halt_targets(
        candidate_states(&cfg, mode.as_deref())?,
        |p| p.exists(),
        || env_switch("PREMATCH_DRY_RUN"),
    )?;
    let mut written = Vec::new();
    for (path, _) in &targets {
        written.push(
            state::request_halt(path, &ids, &reason)?
                .display()
                .to_string(),
        );
    }
    println!(
        "已写入暂停请求 {}（{}）。运行中的程序几秒内撤单并熔断，日志里会出现“人工暂停”；恢复用 prematch-mm unhalt",
        written.join("、"),
        ids.join(", ")
    );
    if targets.len() > 1 {
        println!(
            "  没写 --mode：实盘和 dry-run 都有状态文件，不知道运行中的是哪一个，两个都写了（没在运行的那个下次启动时也会执行这个暂停）"
        );
    }
    Ok(())
}

fn cmd_unhalt(
    path: Option<PathBuf>,
    markets: Vec<String>,
    all: bool,
    mode: Option<String>,
) -> Result<()> {
    let cfg = load_config(path)?;
    let explicit = mode.is_some();
    let cands = open_candidates(candidate_states(&cfg, mode.as_deref())?, explicit)?;
    let single = cands.len() == 1;
    let paths = cands
        .iter()
        .map(|(p, _, _)| p.display().to_string())
        .collect::<Vec<_>>()
        .join("、");
    if markets.is_empty() && !all {
        let mut shown = 0;
        for (path, _, saved) in &cands {
            // 没写 --mode 时，还没有状态文件的模式（没运行过）不用列
            if single || path.exists() {
                print_halted(path, saved);
                shown += 1;
            }
        }
        if shown == 0 {
            println!("还没有状态文件（{paths}）：程序没运行过，或者 state_file 配的不是这个路径");
        } else {
            println!("解除：prematch-mm unhalt <市场 id>…  或  prematch-mm unhalt --all");
        }
        return Ok(());
    }
    let ids = if all {
        vec!["all".to_string()]
    } else {
        markets
    };
    for id in &ids {
        if id != "all" && !cfg.markets.iter().any(|m| m.id == *id) {
            bail!("配置里没有市场 {id}");
        }
    }
    let Some((path, mode)) = unhalt_target(cands, &ids)? else {
        println!(
            "{} 在状态文件（{paths}）里都不是熔断 / 锚存疑的，不用解除",
            ids.join(", ")
        );
        return Ok(());
    };
    let req = state::request_unhalt(&path, &ids)?;
    println!(
        "已写入解除熔断请求 {}（{}，{mode} 模式）。运行中的程序几秒内处理，日志里会出现“已人工解除熔断”；没在运行的话下次启动时处理",
        req.display(),
        ids.join(", ")
    );
    Ok(())
}

/// 读出候选模式的状态文件。没写 `--mode` 时，读不了的那个（例如 dry-run 的文件坏了）跳过并
/// 提示，不挡住另一个模式的解除；写了 `--mode`、或者一个都读不了，才报错。
fn open_candidates(
    cands: Vec<(PathBuf, String)>,
    explicit: bool,
) -> Result<Vec<(PathBuf, String, state::SavedState)>> {
    let mut out = Vec::new();
    let mut errors = Vec::new();
    for (path, mode) in cands {
        match StateStore::open(path.clone(), &mode) {
            Ok((_, saved)) => out.push((path, mode, saved)),
            Err(e) if !explicit => {
                println!(
                    "跳过 {}（{mode} 模式）：读不了（{e:#}）。要处理这个模式请写 --mode {mode}",
                    path.display()
                );
                errors.push(e);
            }
            Err(e) => return Err(e),
        }
    }
    if out.is_empty()
        && let Some(e) = errors.pop()
    {
        return Err(e);
    }
    Ok(out)
}

/// 启动阶段的一步：等它完成；先收到停机信号就返回 None（调用方直接退出，还没挂任何单）。
async fn or_shutdown<T>(
    shutdown: &mut ShutdownSignal,
    fut: impl std::future::Future<Output = T>,
) -> Option<T> {
    tokio::select! {
        biased;
        _ = shutdown => None,
        v = fut => Some(v),
    }
}

type ShutdownSignal = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

/// Ctrl-C 或 SIGTERM（容器 / systemd 停机发的是 SIGTERM）。
///
/// 调用时立刻注册信号处理，所以要在启动一开始就调用：容器里程序是 PID 1，内核会忽略
/// 没有处理器的 SIGTERM。如果等主循环才注册，启动阶段（登录、对账）收到的停机信号会丢掉，
/// 程序照常开始挂单，直到平台强杀。注册之后收到的信号会被记住，主循环一开始就能看到。
fn shutdown_signal() -> ShutdownSignal {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match (
            signal(SignalKind::terminate()),
            signal(SignalKind::interrupt()),
        ) {
            (Ok(mut term), Ok(mut int)) => Box::pin(async move {
                tokio::select! {
                    _ = term.recv() => {}
                    _ = int.recv() => {}
                }
            }),
            (term, int) => {
                warn!(
                    "无法监听停机信号（SIGTERM: {:?}，SIGINT: {:?}），只监听 Ctrl-C",
                    term.err(),
                    int.err()
                );
                Box::pin(async {
                    let _ = tokio::signal::ctrl_c().await;
                })
            }
        }
    }
    #[cfg(not(unix))]
    {
        Box::pin(async {
            let _ = tokio::signal::ctrl_c().await;
        })
    }
}

/// 模拟盘需要 Predict 真实盘口时：核对市场信息后定期拉取（不需要私钥）。
async fn spawn_paper_venue_books(
    cfg: &AppConfig,
    ev_tx: mpsc::UnboundedSender<Event>,
) -> Result<()> {
    let rest = Arc::new(PredictRest::new(cfg.predict.clone(), None)?);
    let mut markets = Vec::new();
    for m in cfg.active_markets() {
        let Some(mut pm) = PredictMarket::from_config(m, cfg.quoter_for(m)?.tick) else {
            continue;
        };
        let meta = rest
            .market(&pm.market_id)
            .await
            .map_err(|e| anyhow::anyhow!("{}: 读取 Predict 市场信息失败：{e}", m.id))?;
        pm.apply_meta(&meta)?;
        markets.push(pm);
    }
    let every = cfg
        .predict
        .book_poll_every
        .to_std()
        .unwrap_or_default()
        .max(std::time::Duration::from_millis(500));
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            for m in &markets {
                match rest.orderbook(&m.market_id, Utc::now()).await {
                    Ok(book) => {
                        let book = match m.book_outcome {
                            prematch_mm::config::BookOutcome::A => book,
                            prematch_mm::config::BookOutcome::B => book.complement(),
                        };
                        if ev_tx
                            .send(Event::VenueBook {
                                market: m.id.clone(),
                                book,
                            })
                            .is_err()
                        {
                            return;
                        }
                    }
                    Err(e) => warn!(market = %m.id, "拉取 Predict 盘口失败：{e}"),
                }
            }
        }
    });
    Ok(())
}

async fn cmd_run(
    path: Option<PathBuf>,
    live: bool,
    dry_run: bool,
    alerts: logging::Alerts,
) -> Result<()> {
    // 最先注册停机信号（见 shutdown_signal 的说明）
    let mut shutdown = shutdown_signal();
    let cfg = load_config(path)?;
    // 看板配置有误（例如密码太短）直接报错退出，不带着错误配置运行
    let dash_cfg = dashboard::DashboardConfig::from_env()?;
    info!(
        version = env!("CARGO_PKG_VERSION"),
        commit = %std::env::var("RAILWAY_GIT_COMMIT_SHA")
            .map(|s| s.chars().take(7).collect::<String>())
            .unwrap_or_else(|_| "-".into()),
        mode = ?cfg.engine.mode,
        live,
        dry_run,
        markets = cfg.active_markets().count(),
        "prematch-mm 启动"
    );
    match (cfg.engine.mode, live) {
        (Mode::Live, false) => bail!("配置是 live 模式，需要加 --live 确认"),
        (Mode::Paper, true) => bail!("加了 --live，但配置里 engine.mode 不是 \"live\""),
        _ => {}
    }
    let is_live = cfg.engine.mode == Mode::Live;
    if is_live && !dry_run && !cfg.predict.endpoints_verified {
        bail!("predict.endpoints_verified = false：请先在测试网或用 --dry-run 验证后再设为 true");
    }
    for w in cfg.lint() {
        warn!("{w}");
    }
    let mode = match (is_live, dry_run) {
        (false, _) => "paper",
        (true, true) => "dry_run",
        (true, false) => "live",
    };
    // 状态文件：熔断、已实现盈亏、漂移基准，重启后恢复。实盘必须有
    let store = match configured_state_file(&cfg) {
        Some(base) => Some(StateStore::open(state::path_for_mode(&base, mode), mode)?),
        None if mode == "live" => bail!(
            "实盘必须设置 engine.state_file（或环境变量 PREMATCH_STATE_FILE），放在持久卷上，例如 /data/state.json：否则重启后熔断和已实现亏损都会丢失"
        ),
        None => None,
    };

    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel::<Event>();
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel::<VenueCommand>();
    let mut cmd_rx = Some(cmd_rx);
    // 实盘执行任务：它意外退出（panic）后既不能下单也不能撤单，主循环要立刻知道
    let mut exec_task: Option<tokio::task::JoinHandle<()>> = None;

    // 实盘：先完成启动对账（撤遗留单、读持仓和余额），再启动数据源。这样持仓、余额同步
    // 一定排在所有行情之前进入引擎，不会按“空仓、余额无限”抢先挂单
    if is_live {
        let markets: Vec<PredictMarket> = cfg
            .active_markets()
            .map(|m| {
                PredictMarket::from_config(m, cfg.quoter_for(m)?.tick)
                    .ok_or_else(|| anyhow::anyhow!("市场 {} 缺少 predict 配置", m.id))
            })
            .collect::<Result<_>>()?;
        let mut exec = PredictExecutor::new(&cfg.predict, markets, dry_run)?
            .with_disabled_tokens(cfg.disabled_predict_tokens());
        // 启动对账：失败直接退出（非零退出码），不在不确定的状态下做市
        match or_shutdown(&mut shutdown, exec.startup(&ev_tx)).await {
            None => {
                warn!(
                    "启动对账期间收到退出信号：还没挂任何单，直接退出（如有遗留挂单，运行 prematch-mm cancel-all）"
                );
                return Ok(());
            }
            Some(r) => r.context("实盘启动对账失败")?,
        }
        let rx = cmd_rx.take().expect("cmd_rx");
        exec_task = Some(tokio::spawn(exec.run(rx, ev_tx.clone())));
        warn!(
            "实盘模式{}已启动",
            if dry_run {
                "（dry-run，只打印不发送）"
            } else {
                ""
            }
        );
    }

    // Polymarket：补全 token / 开赛时间 / 可用性，然后订阅；之后定期复查 Gamma
    if cfg.polymarket.enabled {
        let mut subs = Vec::new();
        let mut slugs = Vec::new();
        // 启动时解析失败的市场：后台重试，成功后补订阅
        let (sub_tx, sub_rx) = mpsc::unbounded_channel::<polymarket::PolySub>();
        let resolve = async {
            for m in cfg.active_markets() {
                let Some(p) = &m.polymarket else { continue };
                // 占位符（还没填）的 token_a / slug 都按没填算：check 已经提示过，
                // 不拿去订阅、不去查 Gamma，也不后台重试
                let token = match (p.token(), p.slug_filled()) {
                    // 直接给了 token、也填了 slug：照样去 Gamma 读一次比赛等级、开赛时间和是否在接单。
                    // 以前这时不读，[selection] 的等级规则要等第一次定期复查（最多 10 分钟）才生效，
                    // 这期间不该做的比赛（低等级、黑名单联赛）照常挂单
                    (Some(t), Some(slug)) => {
                        match polymarket::fetch_gamma_market(&cfg.polymarket, slug).await {
                            Ok(g) => {
                                if let Some(start) = g.game_start {
                                    let _ = ev_tx.send(Event::StartTime {
                                        market: m.id.clone(),
                                        source: "polymarket".into(),
                                        start,
                                    });
                                }
                                if let Err(reason) = g.usable() {
                                    warn!(market = %m.id, "Polymarket 参考不可用：{reason}");
                                    let _ = ev_tx.send(Event::ReferenceStatus {
                                        source: RefSource::Polymarket,
                                        market: m.id.clone(),
                                        usable: false,
                                        reason,
                                    });
                                }
                                let _ = ev_tx.send(Event::PolyMeta {
                                    market: m.id.clone(),
                                    meta: g.meta,
                                });
                            }
                            Err(e) => {
                                warn!(market = %m.id, "读取 Polymarket 比赛信息失败（之后定期复查时再读）：{e:#}")
                            }
                        }
                        Some(t.to_string())
                    }
                    (Some(t), None) => Some(t.to_string()),
                    (None, Some(slug)) => {
                        let name = p
                            .outcome_a_name
                            .clone()
                            .unwrap_or_else(|| m.outcome_a.clone());
                        match polymarket::resolve_token(&cfg.polymarket, slug, &name).await {
                            Ok(r) => {
                                if let Some(start) = r.game_start {
                                    let _ = ev_tx.send(Event::StartTime {
                                        market: m.id.clone(),
                                        source: "polymarket".into(),
                                        start,
                                    });
                                }
                                if let Err(reason) = &r.usable {
                                    warn!(market = %m.id, "Polymarket 参考不可用：{reason}");
                                    let _ = ev_tx.send(Event::ReferenceStatus {
                                        source: RefSource::Polymarket,
                                        market: m.id.clone(),
                                        usable: false,
                                        reason: reason.clone(),
                                    });
                                }
                                info!(
                                    market = %m.id,
                                    token = %r.token,
                                    tier = r.meta.tier.map_or("-".to_string(), |t| t.to_string()),
                                    league = r.meta.label().as_deref().unwrap_or("-"),
                                    "已从 Gamma 解析 Polymarket token"
                                );
                                let _ = ev_tx.send(Event::PolyMeta {
                                    market: m.id.clone(),
                                    meta: r.meta,
                                });
                                Some(r.token)
                            }
                            Err(e) => {
                                warn!(market = %m.id, "解析 Polymarket token 失败（后台继续重试）：{e:#}");
                                tokio::spawn(polymarket::resolve_later(
                                    cfg.polymarket.clone(),
                                    m.id.clone(),
                                    slug.to_string(),
                                    name,
                                    ev_tx.clone(),
                                    sub_tx.clone(),
                                ));
                                None
                            }
                        }
                    }
                    (None, None) => None,
                };
                if let Some(slug) = p.slug_filled() {
                    slugs.push((m.id.clone(), slug.to_string()));
                }
                if let Some(token_a) = token {
                    subs.push(polymarket::PolySub {
                        market: m.id.clone(),
                        token_a,
                    });
                }
            }
        };
        if or_shutdown(&mut shutdown, resolve).await.is_none() {
            warn!("启动期间收到退出信号：还没挂任何单，直接退出");
            return Ok(());
        }
        tokio::spawn(polymarket::run(
            cfg.polymarket.clone(),
            subs,
            ev_tx.clone(),
            sub_rx,
        ));
        tokio::spawn(polymarket::gamma_watch(
            cfg.polymarket.clone(),
            slugs,
            ev_tx.clone(),
        ));
    }

    // Kalshi：核对每场的市场（ticker 存在、队名对得上），然后批量轮询订单簿
    if cfg.kalshi.enabled {
        let (ksub_tx, ksub_rx) = mpsc::unbounded_channel::<kalshi::KalshiSub>();
        let mut ksubs: Vec<kalshi::KalshiSub> = Vec::new();
        let http = kalshi::client()?;
        let resolve = async {
            for m in cfg.active_markets() {
                let Some(k) = &m.kalshi else { continue };
                let filled = |x: &Option<String>| {
                    x.as_deref()
                        .is_some_and(|v| !prematch_mm::config::is_placeholder(v))
                };
                if !filled(&k.ticker) && !filled(&k.event) {
                    continue;
                }
                match kalshi::resolve(
                    &http,
                    &cfg.kalshi,
                    k,
                    &m.outcome_a,
                    &m.outcome_b,
                    m.draw_rule,
                )
                .await
                {
                    Ok(r) => {
                        info!(
                            market = %m.id,
                            a = %r.a_ticker,
                            b = r.b_ticker.as_deref().unwrap_or("-"),
                            "Kalshi 市场核对通过"
                        );
                        if let Err(reason) = &r.usable {
                            warn!(market = %m.id, "Kalshi 参考不可用：{reason}");
                            let _ = ev_tx.send(Event::ReferenceStatus {
                                market: m.id.clone(),
                                source: RefSource::Kalshi,
                                usable: false,
                                reason: reason.clone(),
                            });
                        }
                        ksubs.push(kalshi::KalshiSub {
                            market: m.id.clone(),
                            a_ticker: r.a_ticker,
                            b_ticker: r.b_ticker,
                        });
                    }
                    Err(e) => {
                        warn!(market = %m.id, "Kalshi 市场核对失败（后台继续重试）：{e:#}");
                        tokio::spawn(kalshi::resolve_later(
                            cfg.kalshi.clone(),
                            m.id.clone(),
                            k.clone(),
                            m.outcome_a.clone(),
                            m.outcome_b.clone(),
                            m.draw_rule,
                            ev_tx.clone(),
                            ksub_tx.clone(),
                        ));
                    }
                }
            }
        };
        if or_shutdown(&mut shutdown, resolve).await.is_none() {
            warn!("启动期间收到退出信号：还没挂任何单，直接退出");
            return Ok(());
        }
        // 被限流时轮询最多放慢到“数据过期时间”的一半：再慢 Kalshi 就会在可用 / 过期之间来回跳
        let max_backoff = (cfg.engine.poly_max_age / 2)
            .to_std()
            .unwrap_or(std::time::Duration::from_secs(15));
        tokio::spawn(kalshi::run(
            cfg.kalshi.clone(),
            ksubs,
            ev_tx.clone(),
            ksub_rx,
            max_backoff,
        ));
    }

    // 轮询赔率的来源各有一个“请尽快刷新”信号（参考市场大幅漂移时引擎会请求）
    let mut refresh: Vec<RefreshSignal> = Vec::new();
    if cfg.odds_api.enabled {
        let signal = RefreshSignal::default();
        let markets: Vec<odds_api::OddsApiMarket> = cfg
            .active_markets()
            .filter_map(|m| {
                Some(odds_api::OddsApiMarket {
                    id: m.id.clone(),
                    cfg: m.odds_api.clone()?,
                    start: m.start_time,
                })
            })
            .collect();
        tokio::spawn(odds_api::run(
            cfg.odds_api.clone(),
            markets,
            ev_tx.clone(),
            signal.clone(),
        ));
        refresh.push(signal);
    }
    if cfg.oddspapi.enabled {
        let markets: Vec<oddspapi::OddsPapiMarket> = cfg
            .active_markets()
            .filter_map(|m| {
                Some(oddspapi::OddsPapiMarket {
                    id: m.id.clone(),
                    target: cfg.oddspapi_target(m)?,
                    start: m.start_time,
                    open_before: cfg.schedule_for(m).ok()?.open_before,
                })
            })
            .collect();
        if markets.is_empty() {
            info!(
                "OddsPapi 已开启，但没有要接的比赛（电竞比赛自动接，其他要写 [markets.oddspapi]）"
            );
        } else {
            let signal = RefreshSignal::default();
            let cache = cfg.oddspapi_cache_path(configured_state_file(&cfg).as_deref());
            tokio::spawn(oddspapi::run(
                cfg.oddspapi.clone(),
                markets,
                ev_tx.clone(),
                signal.clone(),
                Some(cache),
            ));
            refresh.push(signal);
        }
    }
    if cfg.manual_odds.enabled {
        let every = cfg
            .manual_odds
            .reload_every
            .to_std()
            .unwrap_or(std::time::Duration::from_secs(2));
        let names: HashMap<String, manual::MarketNames> = cfg
            .active_markets()
            .map(|m| {
                (
                    m.id.clone(),
                    manual::MarketNames {
                        a: m.outcome_a.clone(),
                        b: m.outcome_b.clone(),
                    },
                )
            })
            .collect();
        tokio::spawn(manual::run(
            cfg.manual_odds.path.clone(),
            every,
            names,
            ev_tx.clone(),
        ));
    }

    let mut engine = Engine::new(&cfg, cmd_tx, refresh, Utc::now())?;
    if is_live && dry_run {
        engine.set_dry_run();
    }
    if let Some((store, saved)) = store {
        engine.attach_store(store, saved, Utc::now())?;
    }

    // 模拟盘的下单通道
    let mut paper = None;
    if !is_live {
        let needs_book = cfg.engine.paper_fill_source == PaperFillSource::Venue
            || cfg.engine.require_venue_book();
        if needs_book {
            match or_shutdown(&mut shutdown, spawn_paper_venue_books(&cfg, ev_tx.clone())).await {
                None => {
                    warn!("启动期间收到退出信号，直接退出");
                    return Ok(());
                }
                Some(r) => r?,
            }
        }
        paper = Some(
            PaperVenue::new(cfg.engine.paper_fee_rate)
                .with_latency(chrono::Duration::milliseconds(
                    cfg.engine.paper_latency_ms as i64,
                ))
                .with_fill_on_touch(cfg.engine.paper_fill_on_touch),
        );
        info!(source = ?cfg.engine.paper_fill_source, "模拟盘模式：对手价穿过挂单价时按挂单价成交");
    }
    let fill_source = cfg.engine.paper_fill_source;
    // 模拟盘按参考盘口撮合时，每场用哪个参考市场的盘口：配了 Polymarket 用 Polymarket，
    // 只配了 Kalshi 的用 Kalshi（两个都用会把同一笔流动性算两次）
    let paper_ref: HashMap<String, RefSource> = cfg
        .active_markets()
        .filter_map(|m| Some((m.id.clone(), cfg.paper_reference_for(m)?)))
        .collect();

    // 网页看板（设置了 DASHBOARD_PASSWORD 才启用）
    let started_at = Utc::now();
    let commit: Option<String> = std::env::var("RAILWAY_GIT_COMMIT_SHA")
        .ok()
        .map(|s| s.chars().take(7).collect());
    let dash_controls = dash_cfg.as_ref().is_some_and(|d| d.controls);
    let snapshot_of = |engine: &Engine| {
        let now = Utc::now();
        dashboard::Snapshot {
            generated_at: now,
            started_at,
            version: env!("CARGO_PKG_VERSION"),
            commit: commit.clone(),
            mode,
            controls: dash_controls,
            engine: engine.snapshot(now),
            alerts: alerts.recent(50),
        }
    };
    let (publisher, mut ctl_rx) = match &dash_cfg {
        Some(d) => {
            let (p, ctl) = dashboard::start(d).await?;
            p.publish(&snapshot_of(&engine));
            info!(
                addr = %d.addr,
                controls = d.controls,
                "网页看板已启动（需要密码，用户名随意）{}",
                if d.controls {
                    "；可以在看板上改时间安排、暂停 / 恢复（不想要就设 DASHBOARD_READONLY=true）"
                } else {
                    "；只读"
                }
            );
            (Some(p), ctl)
        }
        None => {
            info!("网页看板未启用：设置环境变量 DASHBOARD_PASSWORD（至少 12 个字符）即可启用");
            (None, None)
        }
    };
    let mut dash_tick = tokio::time::interval(std::time::Duration::from_secs(1));
    dash_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let mut tick = tokio::time::interval(std::time::Duration::from_millis(
        cfg.engine.tick_ms.max(100),
    ));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut status = tokio::time::interval(
        cfg.engine
            .status_every
            .to_std()
            .unwrap_or(std::time::Duration::from_secs(30)),
    );
    status.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let process = |engine: &mut Engine,
                   ev: Event,
                   paper: &mut Option<PaperVenue>,
                   cmd_rx: &mut Option<mpsc::UnboundedReceiver<VenueCommand>>| {
        let now = Utc::now();
        let mut reports = Vec::new();
        if let Some(p) = paper.as_mut() {
            match (&ev, fill_source) {
                (
                    Event::Reference {
                        market,
                        source,
                        top,
                        signal,
                    },
                    PaperFillSource::Reference,
                ) if paper_ref.get(market) == Some(source)
                    && engine.accepts_reference(market, *source, signal.as_ref(), now) =>
                {
                    reports.extend(p.on_book(market, top, now))
                }
                (Event::VenueBook { market, book }, PaperFillSource::Venue) => {
                    reports.extend(p.on_book(market, &book.top(), now))
                }
                (Event::Tick, _) => reports.extend(p.on_tick(now)),
                _ => {}
            }
        }
        engine.handle(ev, now);
        if let (Some(p), Some(rx)) = (paper.as_mut(), cmd_rx.as_mut()) {
            loop {
                while let Ok(cmd) = rx.try_recv() {
                    reports.extend(p.handle(cmd, now));
                }
                if reports.is_empty() {
                    break;
                }
                for r in std::mem::take(&mut reports) {
                    engine.handle(Event::Exec(r), now);
                }
            }
        }
    };

    let mut exec_done = Box::pin(async move {
        match exec_task {
            Some(h) => h.await,
            None => std::future::pending().await,
        }
    });
    let mut exec_alive = true;
    loop {
        tokio::select! {
            // 停机信号优先：启动期间收到的信号要在第一次挂单之前处理。
            // 定时器排在行情之前：行情再密集，也不能把定时维护（到期撤单、重试撤单）饿死
            biased;
            _ = &mut shutdown => {
                warn!("收到退出信号（Ctrl-C / SIGTERM），全撤后退出");
                break;
            }
            r = &mut exec_done => {
                error!("实盘执行任务意外退出（{r:?}）：无法再下单或撤单，立即停机。请检查日志并运行 prematch-mm cancel-all");
                exec_alive = false;
                break;
            }
            _ = tick.tick() => process(&mut engine, Event::Tick, &mut paper, &mut cmd_rx),
            _ = status.tick() => engine.log_status(Utc::now()),
            _ = dash_tick.tick(), if publisher.is_some() => {
                if let Some(p) = &publisher {
                    p.publish(&snapshot_of(&engine));
                }
            }
            Some(ev) = ev_rx.recv() => process(&mut engine, ev, &mut paper, &mut cmd_rx),
            Some(req) = async {
                match ctl_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                let r = engine.control(req.action, Utc::now());
                let _ = req.reply.send(r);
                // 撤单 / 下单马上交给交易所（模拟盘）；看板马上看到结果
                process(&mut engine, Event::Tick, &mut paper, &mut cmd_rx);
                if let Some(p) = &publisher {
                    p.publish(&snapshot_of(&engine));
                }
            }
        }
    }

    engine.cancel_everything(Utc::now());
    if is_live && exec_alive {
        // 等撤单回执（最多 15 秒）；订单本身的 expiration 不晚于开赛前截止时间，是最后一道保险。
        // 每 0.5 秒驱动一次 Tick：撤单被拒（removal lock、5xx）后要靠它重试，只等事件可能一直等不到
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
        let mut drain_tick = tokio::time::interval(std::time::Duration::from_millis(500));
        drain_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        while engine.open_order_count() > 0 {
            tokio::select! {
                _ = tokio::time::sleep_until(deadline) => break,
                // 执行任务在排空期间退出了：撤单已经发不出去，不用再等
                r = &mut exec_done => {
                    error!("实盘执行任务在停机排空期间退出（{r:?}）：剩下的单撤不掉了");
                    exec_alive = false;
                    break;
                }
                ev = ev_rx.recv() => match ev {
                    Some(ev) => engine.handle(ev, Utc::now()),
                    None => break,
                },
                _ = drain_tick.tick() => engine.handle(Event::Tick, Utc::now()),
            }
        }
    } else if !is_live {
        // 模拟盘有撤单延迟时，等模拟的撤单生效（否则会误报“仍有未撤订单”）
        let step = std::time::Duration::from_millis(cfg.engine.paper_latency_ms + 50);
        for _ in 0..20 {
            process(&mut engine, Event::Tick, &mut paper, &mut cmd_rx);
            if engine.open_order_count() == 0 {
                break;
            }
            tokio::time::sleep(step).await;
        }
    }
    engine.persist_final(Utc::now());
    engine.log_status(Utc::now());
    if let Some(p) = &publisher {
        p.publish(&snapshot_of(&engine));
    }
    let left = engine.open_orders();
    if !left.is_empty() {
        error!(
            "仍有 {} 张订单未确认撤销，请立即到 Predict 上检查（或运行 prematch-mm cancel-all）：",
            left.len()
        );
        for o in &left {
            error!(
                market = %o.market,
                client_id = o.client_id,
                order_id = o.venue_id.as_deref().unwrap_or("-"),
                exec = ?o.exec,
                side = o.side.label(),
                price = o.price,
                remaining = o.remaining,
                status = ?o.status,
                expires_at = %o.expires_at,
                "未确认撤销的订单：交易所 id {} | {:?} {:.3} × {:.2} | 签名过期 {}",
                o.venue_id.as_deref().unwrap_or("-"),
                o.exec,
                o.price,
                o.remaining,
                o.expires_at
            );
        }
        std::process::exit(EXIT_ORDERS_LEFT);
    }
    if !exec_alive {
        bail!("实盘执行任务意外退出");
    }
    Ok(())
}

#[tokio::main]
async fn main() {
    let alerts = match logging::LogFormat::from_env() {
        Ok(f) => logging::init(f),
        Err(e) => {
            eprintln!("{e:#}");
            std::process::exit(1);
        }
    };
    // panic 也写进日志（JSON 模式下纯文本的 panic 信息会被当成普通输出，告警过滤不到）
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        error!(panic = %info, "程序内部错误（panic）");
        default_hook(info);
    }));
    let cli = Cli::parse();
    // 顶层错误走日志（JSON 模式下也是一行 level=error 的 JSON），再以退出码 1 退出
    if let Err(e) = run_cli(cli, alerts).await {
        error!("{e:#}");
        std::process::exit(1);
    }
}

async fn run_cli(cli: Cli, alerts: logging::Alerts) -> Result<()> {
    match cli.cmd {
        Cmd::Devig {
            odds,
            books,
            method,
        } => cmd_devig(odds, books, method),
        Cmd::Quote {
            fair,
            books,
            method,
            dispersion,
            tts,
            net,
            best_bid,
            best_ask,
            schedule,
            config,
        } => cmd_quote(
            QuoteArgs {
                fair,
                books,
                method,
                dispersion,
                tts,
                net,
                best_bid,
                best_ask,
            },
            schedule,
            config,
        ),
        Cmd::Check {
            config,
            strict,
            fetch,
        } => cmd_check(config, strict, fetch).await,
        Cmd::Run {
            config,
            live,
            dry_run,
        } => cmd_run(config, live, dry_run, alerts).await,
        Cmd::CancelAll {
            config,
            markets,
            all_account,
        } => cmd_cancel_all(config, markets, all_account).await,
        Cmd::Unhalt {
            markets,
            all,
            config,
            mode,
        } => cmd_unhalt(config, markets, all, mode),
        Cmd::Halt {
            markets,
            all,
            reason,
            config,
            mode,
        } => cmd_halt(config, markets, all, reason, mode),
        Cmd::Discover {
            game,
            max_tier,
            hours,
            min_liquidity,
            include_unknown,
            toml,
            config,
        } => {
            cmd_discover(
                game,
                max_tier,
                hours,
                min_liquidity,
                include_unknown,
                toml,
                config,
            )
            .await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// unhalt 没写 --mode：另一个模式的状态文件坏了，不挡住这个模式的解除
    #[test]
    fn a_broken_state_file_of_the_other_mode_does_not_block_unhalt() {
        let dir = std::env::temp_dir().join(format!(
            "prematch-unhalt-{}-{}",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let live = dir.join("state.json");
        let dry = dir.join("state.dry_run.json");
        let (mut store, _) = StateStore::open(live.clone(), "live").unwrap();
        store
            .save(&state::SavedState::default(), Utc::now())
            .unwrap();
        std::fs::write(&dry, "{ broken").unwrap();
        let cands = vec![
            (live.clone(), "live".to_string()),
            (dry.clone(), "dry_run".to_string()),
        ];
        let got = open_candidates(cands.clone(), false).unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].0, live);
        // 指定了坏的那个模式：报错
        assert!(open_candidates(vec![cands[1].clone()], true).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// discover --hours 太大会在换算时间时崩溃：参数阶段就拒绝
    #[test]
    fn discover_hours_are_bounded() {
        assert!(Cli::try_parse_from(["prematch-mm", "discover", "--hours", "4294967295"]).is_err());
        assert!(Cli::try_parse_from(["prematch-mm", "discover", "--hours", "0"]).is_err());
        assert!(Cli::try_parse_from(["prematch-mm", "discover", "--hours", "72"]).is_ok());
    }

    /// cancel-all：复查失败（不能确认撤干净）也要非零退出，脚本才不会以为已经撤完
    #[test]
    fn cancel_all_exits_non_zero_unless_confirmed_clean() {
        assert_eq!(cancel_all_exit_code(Err(()), false), Some(EXIT_ORDERS_LEFT));
        assert_eq!(cancel_all_exit_code(Ok(2), false), Some(EXIT_ORDERS_LEFT));
        assert_eq!(cancel_all_exit_code(Ok(0), true), Some(EXIT_ORDERS_LEFT));
        assert_eq!(cancel_all_exit_code(Ok(0), false), None);
    }

    /// 容器里程序是 PID 1，内核会忽略没有处理器的 SIGTERM。所以处理器必须在调用
    /// `shutdown_signal()` 时就注册好：之后、第一次 poll 之前（启动阶段）收到的信号不能丢。
    /// 如果退回到“第一次 poll 才注册”，这个 SIGTERM 会直接杀掉测试进程。
    #[cfg(unix)]
    #[tokio::test]
    async fn sigterm_during_startup_is_not_lost() {
        let sig = shutdown_signal();
        let ok = std::process::Command::new("kill")
            .args(["-TERM", &std::process::id().to_string()])
            .status()
            .expect("运行 kill")
            .success();
        assert!(ok);
        tokio::time::timeout(std::time::Duration::from_secs(5), sig)
            .await
            .expect("启动阶段收到的 SIGTERM 应该在主循环里被看到");
    }

    /// `quote --book` 只给软庄赔率：和引擎一样要加宽（以前写死成“有锐庄锚”，半价差少了 1¢）
    #[test]
    fn quote_from_soft_books_only_is_widened_like_the_engine_would() {
        let now = Utc::now();
        let ccfg = ConsensusConfig::default();
        let books = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let from_books = |v: &[&str]| quote_fair(None, &books(v), "0.01", &ccfg, now).unwrap();
        let (soft, assumed) = from_books(&["ggbet=1.25,3.9", "betway=1.26,3.8"]);
        assert!(!soft.anchored, "两家都是软庄");
        assert!(!assumed);
        assert_eq!(soft.n_used, 2);
        let (sharp, _) = from_books(&["pinnacle=1.25,3.9", "betway=1.26,3.8"]);
        assert!(sharp.anchored);
        // 直接给公允价：没有赔率可看，按有锐庄算，并标记出来让输出里说明
        let (given, assumed) = quote_fair(Some("78%"), &[], "0.5¢", &ccfg, now).unwrap();
        assert!(given.anchored && assumed);
        assert!((given.p - 0.78).abs() < 1e-12 && (given.dispersion - 0.005).abs() < 1e-12);
        let qcfg = QuoterConfig::default();
        let extra = qcfg.unanchored_extra;
        assert!(extra > 0.0);
        let half = |fv: FairValue| match quote_decision(
            fv,
            QuoterConfig::default(),
            Phase::Normal,
            now,
            0.0,
            None,
            None,
        ) {
            Decision::Quote(p) => p.half_spread,
            Decision::CancelAll { reason, .. } => panic!("应该能报价：{reason}"),
        };
        // 同一个公允价和离散度，只差“有没有锐庄”：没有的要多加 unanchored_extra
        let as_if_sharp = FairValue {
            anchored: true,
            ..soft.clone()
        };
        let widened = half(soft) - half(as_if_sharp);
        assert!(
            (widened - extra).abs() < 1e-9,
            "加宽了 {widened}，应为 {extra}"
        );
    }

    /// halt 没写 --mode 时要送到运行中的那个程序：实盘配置下实盘和 dry-run 都可能在跑，
    /// 不能只看命令行这个 shell 里的 PREMATCH_DRY_RUN（它和运行中的程序不一定一样）
    #[test]
    fn halt_reaches_whichever_mode_is_running() {
        if std::env::var("PREMATCH_STATE_FILE").is_ok() {
            return; // 环境变量会盖过配置里的路径，这个测试比不了
        }
        let live =
            AppConfig::parse("[engine]\nmode = \"live\"\nstate_file = \"/data/state.json\"\n")
                .unwrap();
        let live_p = PathBuf::from("/data/state.json");
        let dry_p = PathBuf::from("/data/state.dry_run.json");
        let modes = |t: Vec<(PathBuf, String)>| t.into_iter().map(|(_, m)| m).collect::<Vec<_>>();
        let cands = || candidate_states(&live, None).unwrap();
        assert_eq!(
            cands(),
            vec![
                (live_p.clone(), "live".into()),
                (dry_p.clone(), "dry_run".into())
            ]
        );
        let unset = || Ok(false);
        // 只有 dry-run 在跑（有状态文件）：哪怕这个 shell 没设 PREMATCH_DRY_RUN 也写给它
        let only_dry = |p: &std::path::Path| p == dry_p;
        assert_eq!(
            modes(halt_targets(cands(), only_dry, unset).unwrap()),
            ["dry_run"]
        );
        // 只有实盘在跑：哪怕这个 shell 里 export 过 PREMATCH_DRY_RUN=true 也写给实盘
        let only_live = |p: &std::path::Path| p == live_p;
        assert_eq!(
            modes(halt_targets(cands(), only_live, || Ok(true)).unwrap()),
            ["live"]
        );
        // 两个都有状态文件：都写（暂停多写一份不会出错）
        assert_eq!(
            modes(halt_targets(cands(), |_| true, unset).unwrap()),
            ["live", "dry_run"]
        );
        // 都还没有：按 PREMATCH_DRY_RUN 选
        assert_eq!(
            modes(halt_targets(cands(), |_| false, || Ok(true)).unwrap()),
            ["dry_run"]
        );
        assert_eq!(
            modes(halt_targets(cands(), |_| false, unset).unwrap()),
            ["live"]
        );
        // 写了 --mode 就按写的来，开关写错也不影响（紧急暂停不能被一个拼错的环境变量挡住）
        let explicit = candidate_states(&live, Some("live")).unwrap();
        let broken = || anyhow::bail!("PREMATCH_DRY_RUN 写错了");
        assert_eq!(
            modes(halt_targets(explicit, |_| false, broken).unwrap()),
            ["live"]
        );
        assert!(halt_targets(cands(), |_| false, broken).is_err());
        let paper = AppConfig::parse("[engine]\nstate_file = \"/data/state.json\"\n").unwrap();
        assert_eq!(
            candidate_states(&paper, None).unwrap(),
            vec![(PathBuf::from("/data/state.paper.json"), "paper".into())]
        );
        assert!(candidate_states(&live, Some("prod")).is_err());
        // 开关写错要报错，不能悄悄当成没设
        assert!(switch_value("PREMATCH_DRY_RUN", Some("maybe")).is_err());
        assert!(!switch_value("PREMATCH_DRY_RUN", None).unwrap());
        assert!(switch_value("PREMATCH_DRY_RUN", Some(" true ")).unwrap());
    }

    /// unhalt 没写 --mode 时只写给这个市场确实熔断着的那个模式；两个都熔断着就要求指定
    #[test]
    fn unhalt_goes_where_the_market_is_actually_halted() {
        let halted = |ids: &[&str]| {
            let mut s = state::SavedState::default();
            for id in ids {
                s.markets.insert(
                    id.to_string(),
                    state::SavedMarket {
                        halted: Some("测试".into()),
                        ..Default::default()
                    },
                );
            }
            s
        };
        let cands = |live: &[&str], dry: &[&str]| {
            vec![
                (
                    PathBuf::from("/d/state.json"),
                    "live".to_string(),
                    halted(live),
                ),
                (
                    PathBuf::from("/d/state.dry_run.json"),
                    "dry_run".to_string(),
                    halted(dry),
                ),
            ]
        };
        let ids = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let mode = |r: Option<(PathBuf, String)>| r.map(|(_, m)| m);
        assert_eq!(
            mode(unhalt_target(cands(&["m1"], &[]), &ids(&["m1"])).unwrap()),
            Some("live".into())
        );
        assert_eq!(
            mode(unhalt_target(cands(&[], &["m1"]), &ids(&["m1"])).unwrap()),
            Some("dry_run".into())
        );
        // 另一个市场熔断着不算
        assert_eq!(
            mode(unhalt_target(cands(&["m2"], &["m1"]), &ids(&["m1"])).unwrap()),
            Some("dry_run".into())
        );
        // 哪里都没熔断：不用写（不在另一个模式旁边留下过时的解除请求）
        assert_eq!(
            unhalt_target(cands(&["m2"], &[]), &ids(&["m1"])).unwrap(),
            None
        );
        // 两个模式里都熔断着：解除是放开风险的方向，不猜，要求写 --mode
        let e = unhalt_target(cands(&["m1"], &["m1"]), &ids(&["m1"])).unwrap_err();
        assert!(format!("{e:#}").contains("--mode"), "{e:#}");
        assert!(unhalt_target(cands(&["m2"], &["m1"]), &ids(&["all"])).is_err());
        // 锚存疑、持仓未核实也算需要解除
        let mut s = state::SavedState::default();
        s.markets.insert(
            "m1".into(),
            state::SavedMarket {
                suspect: Some("偏差".into()),
                ..Default::default()
            },
        );
        let c = vec![
            (PathBuf::from("/d/state.json"), "live".to_string(), s),
            (
                PathBuf::from("/d/state.dry_run.json"),
                "dry_run".to_string(),
                halted(&[]),
            ),
        ];
        assert_eq!(
            mode(unhalt_target(c, &ids(&["m1"])).unwrap()),
            Some("live".into())
        );
        // 只有一个候选（写了 --mode、或者模拟盘）：就写给它
        let one = vec![(
            PathBuf::from("/d/state.paper.json"),
            "paper".to_string(),
            halted(&[]),
        )];
        assert_eq!(
            mode(unhalt_target(one, &ids(&["m1"])).unwrap()),
            Some("paper".into())
        );
    }

    #[test]
    fn cli_probability_and_dispersion_inputs() {
        assert!((parse_prob("0.7933", "--fair").unwrap() - 0.7933).abs() < 1e-12);
        assert!((parse_prob("79.33%", "--fair").unwrap() - 0.7933).abs() < 1e-12);
        assert!((parse_prob(" 79.33 ", "--fair").unwrap() - 0.7933).abs() < 1e-12);
        assert!(parse_prob("0", "--fair").is_err());
        assert!(parse_prob("150%", "--fair").is_err());
        assert!(parse_prob("abc", "--fair").is_err());
        assert!((parse_dispersion("0.13¢").unwrap() - 0.0013).abs() < 1e-12);
        assert!((parse_dispersion("0.01").unwrap() - 0.01).abs() < 1e-12);
        assert!(parse_dispersion("-1").is_err());
        assert!(parse_dispersion("NaN").is_err());
        // 新命令能解析
        use clap::Parser;
        assert!(Cli::try_parse_from(["prematch-mm", "halt", "m1", "--reason", "x"]).is_ok());
        assert!(Cli::try_parse_from(["prematch-mm", "check", "--strict", "--fetch"]).is_ok());
        assert!(
            Cli::try_parse_from([
                "prematch-mm",
                "quote",
                "--fair",
                "0.5",
                "--book",
                "p=1.9,1.9"
            ])
            .is_err(),
            "--fair 和 --book 只能二选一"
        );
        assert!(
            Cli::try_parse_from([
                "prematch-mm",
                "cancel-all",
                "--market",
                "a",
                "--all-account"
            ])
            .is_err()
        );
    }

    #[test]
    fn env_flags_accept_common_boolean_spellings() {
        use clap::Parser;
        // 实盘开关只认明确写法；拼错 / 别的单词一律报错，绝不当成“开”
        for (v, want) in [
            ("true", true),
            ("1", true),
            (" Yes ", true),
            ("false", false),
            ("false ", false),
            ("0", false),
            ("", false),
        ] {
            assert_eq!(parse_switch(v), Ok(want), "{v:?}");
        }
        for v in ["flase", "disabled", "paper", "ture", "2"] {
            assert!(parse_switch(v).is_err(), "{v:?} 不能被接受");
        }
        // run 的参数能正常解析
        let cli =
            Cli::try_parse_from(["prematch-mm", "run", "--config", "x.toml", "--dry-run"]).unwrap();
        match cli.cmd {
            Cmd::Run {
                config, dry_run, ..
            } => {
                assert_eq!(config.as_deref(), Some(std::path::Path::new("x.toml")));
                assert!(dry_run);
            }
            _ => panic!("应解析为 run"),
        }
    }
}
