//! 命令行入口。
//!
//! ```text
//! prematch-mm devig --odds 4.00,1.22                      # 各种去水方法对比
//! prematch-mm devig --book pinnacle=1.22,4.60 --book bet365=1.22,4.00   # 多家公司 → 共识公允价
//! prematch-mm quote --fair 0.796 --tts 3h --net 0         # 单次报价建议（手动挂单用）
//! prematch-mm check --config config.toml                  # 校验配置、显示各场阶段
//! prematch-mm run --config config.toml                    # 运行（paper 模拟盘）
//! prematch-mm run --config config.toml --live --dry-run   # 实盘配置，但只打印签名后的下单请求
//! ```

use anyhow::{Context, Result, bail};
use chrono::Utc;
use clap::{Parser, Subcommand};
use prematch_mm::config::{AppConfig, Mode};
use prematch_mm::engine::{Engine, Event};
use prematch_mm::feeds::{manual, odds_api, polymarket};
use prematch_mm::pricing::consensus::{BookQuote, ConsensusConfig, FairValue, consensus};
use prematch_mm::pricing::devig::{DevigMethod, devig};
use prematch_mm::strategy::quoter::{Decision, QuoteInputs, Quoter, QuoterConfig};
use prematch_mm::strategy::schedule::{ScheduleConfig, format_duration, parse_duration};
use prematch_mm::types::{Level, Top};
use prematch_mm::venue::VenueCommand;
use prematch_mm::venue::paper::PaperVenue;
use prematch_mm::venue::predict::{PredictExecutor, PredictMarket};
use std::path::PathBuf;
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
    /// 给定公允价，算一次报价（手动挂单时用）
    Quote {
        /// A 结果的公允概率，例如 0.796
        #[arg(long)]
        fair: f64,
        /// 各家去水概率的离散度
        #[arg(long, default_value_t = 0.01)]
        dispersion: f64,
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
        /// 时间表：esports / traditional
        #[arg(long, default_value = "esports")]
        schedule: String,
        /// 可选：从配置文件读取 [quoter] 参数
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// 校验配置文件
    Check {
        #[arg(long, default_value = "config.toml")]
        config: PathBuf,
    },
    /// 运行做市引擎
    Run {
        #[arg(long, default_value = "config.toml")]
        config: PathBuf,
        /// 实盘确认开关（配置里 engine.mode 也必须是 "live"）
        #[arg(long)]
        live: bool,
        /// 实盘模式下只签名、打印请求体，不真正发送
        #[arg(long)]
        dry_run: bool,
    },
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

fn cmd_devig(odds: Option<String>, books: Vec<String>, method: DevigMethod) -> Result<()> {
    if let Some(o) = odds {
        let odds = parse_odds_list(&o)?;
        let margin = prematch_mm::pricing::devig::overround(&odds)?;
        println!("赔率 {odds:?}  抽水 {:.2}%", margin * 100.0);
        println!(
            "{:<16}{}",
            "方法",
            (0..odds.len())
                .map(|i| format!("{:>10}", ["A", "B", "平"][i.min(2)]))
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
        let now = Utc::now();
        let mut quotes = Vec::new();
        for b in &books {
            let (name, o) = b
                .split_once('=')
                .with_context(|| format!("格式应为 名字=赔率A,赔率B: {b}"))?;
            quotes.push(BookQuote {
                bookmaker: name.trim().to_lowercase(),
                odds: parse_odds_list(o)?,
                as_of: now,
            });
        }
        let cfg = ConsensusConfig {
            method,
            ..Default::default()
        };
        let fv = consensus(&quotes, &cfg, now).context("没有可用的报价（抽水/偏离过滤后为空）")?;
        println!(
            "{:<16}{:>10}{:>10}{:>8}  备注",
            "公司", "A 概率", "抽水", "权重"
        );
        for b in &fv.books {
            println!(
                "{:<16}{:>10}{:>10}{:>8.1}  {}{}",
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
                b.weight,
                if b.anchor { "[锚] " } else { "" },
                b.note.clone().unwrap_or_default()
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
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn cmd_quote(
    fair: f64,
    dispersion: f64,
    tts: String,
    net: f64,
    best_bid: Option<f64>,
    best_ask: Option<f64>,
    schedule: String,
    config: Option<PathBuf>,
) -> Result<()> {
    let now = Utc::now();
    let (qcfg, sched) = match config {
        Some(p) => {
            let c = AppConfig::load(&p)?;
            let s = c
                .schedules
                .get(&schedule)
                .cloned()
                .with_context(|| format!("配置里没有时间表 {schedule}"))?;
            (c.quoter, s)
        }
        None => (
            QuoterConfig::default(),
            if schedule == "traditional" {
                ScheduleConfig::traditional_default()
            } else {
                ScheduleConfig::esports_default()
            },
        ),
    };
    let start = now + parse_duration(&tts).map_err(anyhow::Error::msg)?;
    let phase = sched.phase(start, now);
    let mut q = Quoter::new(qcfg);
    let inputs = QuoteInputs {
        now,
        phase,
        blackout: None,
        fair: Some(FairValue {
            p: fair,
            anchored: true,
            n_used: 2,
            dispersion,
            as_of: now,
            books: vec![],
        }),
        anchor_seq: 1,
        poly_now: None,
        poly_at_anchor: None,
        venue_top: Top {
            bid: best_bid.map(|price| Level { price, size: 1.0 }),
            ask: best_ask.map(|price| Level { price, size: 1.0 }),
        },
        net_shares: net,
        bid_size_cap: f64::INFINITY,
        ask_size_cap: f64::INFINITY,
        toxicity_penalty: 0.0,
        alarm: None,
    };
    println!(
        "阶段：{}（距开赛 {}）",
        phase.label(),
        format_duration(start - now)
    );
    match q.decide(&inputs) {
        Decision::CancelAll { reason, .. } => println!("不挂单：{reason}"),
        Decision::Quote(p) => {
            println!(
                "公允 {:.3}  中心价 {:.3}  半价差 {:.1}¢（未接 Poly 参考，已含加宽）",
                p.fair,
                p.reservation,
                p.half_spread * 100.0
            );
            match p.bid {
                Some(l) => println!("买 A：{:.3} × {}（= 买入 A 结果）", l.price, l.size),
                None => println!("买 A：不挂"),
            }
            match p.ask {
                Some(l) => println!(
                    "卖 A：{:.3} × {}（无 A 持仓时 = 买入 B 结果 @ {:.3}）",
                    l.price,
                    l.size,
                    1.0 - l.price
                ),
                None => println!("卖 A：不挂"),
            }
            for n in p.notes {
                println!("  · {n}");
            }
        }
    }
    Ok(())
}

fn cmd_check(path: PathBuf) -> Result<()> {
    let cfg = AppConfig::load(&path)?;
    let now = Utc::now();
    println!(
        "配置有效：模式 {:?}，{} 场比赛",
        cfg.engine.mode,
        cfg.markets.len()
    );
    for m in &cfg.markets {
        let s = cfg.schedule_for(m)?;
        let q = cfg.quoter_for(m)?;
        println!(
            "- {} [{}] {} vs {} | 开赛 {} | 阶段 {} | tick {} | 每次 {} 股 | 净仓上限 {} | 结算规则已核对: {} | 数据源: {}{}{}",
            m.id,
            m.sport,
            m.outcome_a,
            m.outcome_b,
            m.start_time,
            s.phase(m.start_time, now).label(),
            q.tick,
            q.base_size,
            q.max_net_shares,
            if m.settlement_verified {
                "是"
            } else {
                "否（不会挂单）"
            },
            if m.odds_api.is_some() {
                "odds_api "
            } else {
                ""
            },
            if m.polymarket.is_some() {
                "polymarket "
            } else {
                ""
            },
            if m.predict.is_some() { "predict" } else { "" },
        );
    }
    if cfg.engine.mode == Mode::Live && !cfg.predict.endpoints_verified {
        println!(
            "\n⚠ live 模式：predict.endpoints_verified = false，需先对照 Predict 官方文档核对 REST 路径。"
        );
    }
    Ok(())
}

async fn cmd_run(path: PathBuf, live: bool, dry_run: bool) -> Result<()> {
    let cfg = AppConfig::load(&path)?;
    match (cfg.engine.mode, live) {
        (Mode::Live, false) => bail!("配置是 live 模式，需要加 --live 确认"),
        (Mode::Paper, true) => bail!("加了 --live，但配置里 engine.mode 不是 \"live\""),
        _ => {}
    }
    let is_live = cfg.engine.mode == Mode::Live;
    if is_live && !dry_run && !cfg.predict.endpoints_verified {
        bail!(
            "predict.endpoints_verified = false：请先对照 Predict 官方文档核对 REST 路径和响应格式，或先用 --dry-run 检查签名后的请求体"
        );
    }

    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel::<Event>();
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel::<VenueCommand>();
    let (refresh_tx, refresh_rx) = mpsc::unbounded_channel();

    // Polymarket：补全 token / 开赛时间，然后订阅
    let mut subs = Vec::new();
    if cfg.polymarket.enabled {
        for m in cfg.active_markets() {
            let Some(p) = &m.polymarket else { continue };
            let token = match (&p.token_a, &p.slug) {
                (Some(t), _) => Some(t.clone()),
                (None, Some(slug)) => {
                    let name = p
                        .outcome_a_name
                        .clone()
                        .unwrap_or_else(|| m.outcome_a.clone());
                    match polymarket::resolve_token(&cfg.polymarket, slug, &name).await {
                        Ok((t, start)) => {
                            if let Some(start) = start {
                                let _ = ev_tx.send(Event::StartTime {
                                    market: m.id.clone(),
                                    source: "polymarket".into(),
                                    start,
                                });
                            }
                            info!(market = %m.id, token = %t, "已从 Gamma 解析 Polymarket token");
                            Some(t)
                        }
                        Err(e) => {
                            warn!(market = %m.id, "解析 Polymarket token 失败：{e:#}");
                            None
                        }
                    }
                }
                (None, None) => None,
            };
            if let Some(token_a) = token {
                subs.push(polymarket::PolySub {
                    market: m.id.clone(),
                    token_a,
                });
            }
        }
        tokio::spawn(polymarket::run(cfg.polymarket.clone(), subs, ev_tx.clone()));
    }

    let refresh = if cfg.odds_api.enabled {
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
            refresh_rx,
        ));
        Some(refresh_tx)
    } else {
        None
    };
    if cfg.manual_odds.enabled {
        let every = cfg
            .manual_odds
            .reload_every
            .to_std()
            .unwrap_or(std::time::Duration::from_secs(2));
        tokio::spawn(manual::run(
            cfg.manual_odds.path.clone(),
            every,
            ev_tx.clone(),
        ));
    }

    let mut engine = Engine::new(&cfg, cmd_tx, refresh, Utc::now())?;

    // 下单通道
    let mut paper = None;
    let mut cmd_rx = Some(cmd_rx);
    if is_live {
        let markets: Vec<PredictMarket> = cfg
            .active_markets()
            .filter_map(|m| PredictMarket::from_config(m, cfg.quoter_for(m).ok()?.tick))
            .collect();
        let exec = PredictExecutor::new(&cfg.predict, markets, dry_run)?;
        let rx = cmd_rx.take().expect("cmd_rx");
        tokio::spawn(exec.run(rx, ev_tx.clone(), cfg.predict.clone()));
        warn!(
            "实盘模式{}已启动",
            if dry_run {
                "（dry-run，只打印不发送）"
            } else {
                ""
            }
        );
    } else {
        paper = Some(PaperVenue::new(cfg.engine.paper_fee_rate));
        info!("模拟盘模式：参考盘口价格穿过挂单价时按挂单价成交");
    }

    let mut tick = tokio::time::interval(std::time::Duration::from_millis(
        cfg.engine.tick_ms.max(100),
    ));
    let mut status = tokio::time::interval(std::time::Duration::from_secs(30));
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);

    let process = |engine: &mut Engine,
                   ev: Event,
                   paper: &mut Option<PaperVenue>,
                   cmd_rx: &mut Option<mpsc::UnboundedReceiver<VenueCommand>>| {
        let now = Utc::now();
        let mut reports = Vec::new();
        if let Some(p) = paper.as_mut() {
            match &ev {
                Event::Reference { market, top, .. } => {
                    reports.extend(p.on_reference(market, top, now))
                }
                Event::Tick => reports.extend(p.on_tick(now)),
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

    loop {
        tokio::select! {
            Some(ev) = ev_rx.recv() => process(&mut engine, ev, &mut paper, &mut cmd_rx),
            _ = tick.tick() => process(&mut engine, Event::Tick, &mut paper, &mut cmd_rx),
            _ = status.tick() => {
                for line in engine.status_lines(Utc::now()) {
                    info!("{line}");
                }
            }
            _ = &mut ctrl_c => {
                warn!("收到退出信号，全撤后退出");
                break;
            }
        }
    }

    engine.cancel_everything(Utc::now());
    if is_live {
        // 等撤单回执（最多 10 秒）；订单本身的 expiration 不晚于开赛前截止时间，是最后一道保险
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        while engine.open_order_count() > 0 {
            match tokio::time::timeout_at(deadline, ev_rx.recv()).await {
                Ok(Some(ev)) => engine.handle(ev, Utc::now()),
                _ => break,
            }
        }
        if engine.open_order_count() > 0 {
            error!(
                "仍有 {} 张订单未确认撤销，请到 Predict 上手动检查！",
                engine.open_order_count()
            );
        }
    } else {
        process(&mut engine, Event::Tick, &mut paper, &mut cmd_rx);
    }
    for line in engine.status_lines(Utc::now()) {
        info!("{line}");
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with_target(false)
        .init();
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Devig {
            odds,
            books,
            method,
        } => cmd_devig(odds, books, method),
        Cmd::Quote {
            fair,
            dispersion,
            tts,
            net,
            best_bid,
            best_ask,
            schedule,
            config,
        } => cmd_quote(
            fair, dispersion, tts, net, best_bid, best_ask, schedule, config,
        ),
        Cmd::Check { config } => cmd_check(config),
        Cmd::Run {
            config,
            live,
            dry_run,
        } => cmd_run(config, live, dry_run).await,
    }
}
