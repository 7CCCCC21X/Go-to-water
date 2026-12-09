//! 日志输出格式。
//!
//! - `LOG_FORMAT=text`（默认）：给人看的文本；只有输出到终端、且没设 `NO_COLOR` 时才带颜色。
//! - `LOG_FORMAT=json`：每条日志一行 JSON：`level`（debug/info/warn/error）、`message`、`target`，
//!   其余字段原样平铺（例如 `market`）。这是 Railway 的结构化日志格式，可以用
//!   `@level:error`、`@market:xxx` 过滤；容器镜像默认用它。
//!
//! 级别过滤照旧用 `RUST_LOG`（默认 info）。
//!
//! 另外最近的告警和错误（warn / error）会留一份在内存里（[`Alerts`]），给网页看板显示。

use anyhow::{Result, bail};
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::{Map, Value};
use std::collections::VecDeque;
use std::fmt;
use std::io::IsTerminal;
use std::sync::{Arc, Mutex};
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::prelude::*;
use tracing_subscriber::registry::LookupSpan;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogFormat {
    Text,
    Json,
}

impl LogFormat {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "" | "text" => Ok(LogFormat::Text),
            "json" => Ok(LogFormat::Json),
            other => bail!("LOG_FORMAT 只能是 text 或 json，收到 {other:?}"),
        }
    }

    /// 读环境变量 `LOG_FORMAT`（不设 = text）。
    pub fn from_env() -> Result<Self> {
        Self::parse(&std::env::var("LOG_FORMAT").unwrap_or_default())
    }
}

/// 初始化全局日志（只能调用一次）。返回最近告警的缓存，给看板用。
pub fn init(format: LogFormat) -> Alerts {
    let alerts = Alerts::default();
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let (json, text) = match format {
        LogFormat::Json => (
            Some(tracing_subscriber::fmt::layer().event_format(JsonLines)),
            None,
        ),
        LogFormat::Text => (
            None,
            Some(
                tracing_subscriber::fmt::layer()
                    .with_target(false)
                    .with_ansi(
                        std::io::stdout().is_terminal() && std::env::var_os("NO_COLOR").is_none(),
                    ),
            ),
        ),
    };
    tracing_subscriber::registry()
        .with(filter)
        .with(json)
        .with(text)
        .with(alerts.clone())
        .init();
    alerts
}

/// 一条告警 / 错误日志。
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Alert {
    pub ts: DateTime<Utc>,
    /// "warn" | "error"
    pub level: &'static str,
    pub market: Option<String>,
    pub message: String,
    /// 连续重复的次数（同级别、同市场、同内容的告警合并成一条）。
    pub count: u32,
}

/// 最近的告警缓存：同时是一个 tracing 层，记录本程序的 warn / error 事件。
/// 错误和警告分开存：以前混在一起只留 100 条，刷屏的警告会把真正的错误挤掉。
#[derive(Clone, Default)]
pub struct Alerts(Arc<Mutex<AlertBuf>>);

#[derive(Default)]
pub struct AlertBuf {
    errors: VecDeque<Alert>,
    warns: VecDeque<Alert>,
}

/// 每个级别最多留这么多条。
const MAX_ALERTS: usize = 100;
/// 新告警和最近这么多条里内容相同的合并（以前只和最新一条比，两条交替出现就合并不了）。
const FOLD_LOOKBACK: usize = 20;
/// 一条告警最多这么多字。
const MAX_ALERT_CHARS: usize = 500;

impl Alerts {
    /// 最近的 `n` 条，新的在前。错误至少占一半（有的话），不会被大量警告挤出去。
    pub fn recent(&self, n: usize) -> Vec<Alert> {
        let b = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let errors = b
            .errors
            .len()
            .min(n.div_ceil(2).max(n.saturating_sub(b.warns.len())));
        let mut out: Vec<Alert> = b.errors.iter().take(errors).cloned().collect();
        out.extend(b.warns.iter().take(n - errors).cloned());
        out.sort_by_key(|a| std::cmp::Reverse(a.ts));
        out
    }

    fn push(&self, a: Alert) {
        let mut b = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let q = if a.level == "error" {
            &mut b.errors
        } else {
            &mut b.warns
        };
        if let Some(i) = q
            .iter()
            .take(FOLD_LOOKBACK)
            .position(|x| x.market == a.market && x.message == a.message)
        {
            let mut x = q.remove(i).expect("存在");
            x.count += 1;
            x.ts = a.ts;
            q.push_front(x);
            return;
        }
        q.push_front(a);
        q.truncate(MAX_ALERTS);
    }
}

/// 看板上显示的告警内容：地址只留协议和主机（路径、参数里常带 key），依赖库源码的本机路径
/// 去掉前缀，过长的截断。
pub fn sanitize_alert(msg: &str) -> String {
    const STOP: &[char] = &[
        '"', '\'', '<', '>', '(', ')', '（', '）', '，', '。', '、', '；', ',', ';',
    ];
    let mut out = String::with_capacity(msg.len());
    for tok in msg.split_inclusive(char::is_whitespace) {
        let mut rest = tok;
        loop {
            let at = ["https://", "http://", "wss://", "ws://"]
                .iter()
                .filter_map(|p| rest.find(p))
                .min();
            let Some(at) = at else {
                out.push_str(rest);
                break;
            };
            out.push_str(&rest[..at]);
            let url_part = &rest[at..];
            let end = url_part
                .find(|c: char| c.is_whitespace() || STOP.contains(&c))
                .unwrap_or(url_part.len());
            out.push_str(&crate::net::origin_only(&url_part[..end]));
            rest = &url_part[end..];
        }
    }
    // 依赖库 panic 的位置：…/.cargo/registry/src/<索引>/tokio-1.x/src/… → tokio-1.x/src/…
    let marker = "/.cargo/registry/src/";
    while let Some(i) = out.find(marker) {
        let start = out[..i]
            .rfind(|c: char| c.is_whitespace())
            .map_or(0, |j| j + 1);
        let after = i + marker.len();
        let cut = out[after..].find('/').map_or(out.len(), |j| after + j + 1);
        out.replace_range(start..cut, "");
    }
    if out.chars().count() > MAX_ALERT_CHARS {
        out = out.chars().take(MAX_ALERT_CHARS).collect::<String>() + "…";
    }
    out
}

impl<S: Subscriber> Layer<S> for Alerts {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let level = *event.metadata().level();
        // tracing 的级别越详细越“大”：INFO / DEBUG / TRACE 都比 WARN 大
        if level > Level::WARN {
            return;
        }
        // 只收本程序自己的告警：依赖库（HTTP、TLS 等）的告警只进日志，不上看板
        if !event.metadata().target().starts_with("prematch_mm") {
            return;
        }
        let mut fields = Map::new();
        event.record(&mut JsonVisitor(&mut fields));
        fields.retain(|k, _| !k.starts_with("log."));
        let text = |v: Value| match v {
            Value::String(s) => s,
            other => other.to_string(),
        };
        let message = fields.remove("message").map(text).unwrap_or_default();
        let market = fields.remove("market").map(text);
        // 其余字段附在消息后面，保留上下文
        let extra: Vec<String> = fields
            .into_iter()
            .map(|(k, v)| format!("{k}={}", text(v)))
            .collect();
        let message = if extra.is_empty() {
            message
        } else {
            format!("{message}（{}）", extra.join("，"))
        };
        self.push(Alert {
            ts: Utc::now(),
            level: level_name(level),
            market,
            message: sanitize_alert(&message),
            count: 1,
        });
    }
}

/// 一条日志一行 JSON（Railway 结构化日志格式）。
pub struct JsonLines;

impl<S, N> FormatEvent<S, N> for JsonLines
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        _ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        writeln!(writer, "{}", json_line(event))
    }
}

fn json_line(event: &Event<'_>) -> String {
    let mut fields = Map::new();
    event.record(&mut JsonVisitor(&mut fields));
    let meta = event.metadata();
    // 依赖库经 `log` 桥接过来的日志：用它自己的 target，丢掉 log.file 之类的字段
    let target = match fields.remove("log.target") {
        Some(Value::String(t)) => t,
        _ => meta.target().to_string(),
    };
    fields.retain(|k, _| !k.starts_with("log."));

    let mut obj = Map::new();
    // 自带时间戳：日志被导出到别处（不经 Railway）时也知道是什么时候发生的
    obj.insert(
        "ts".into(),
        Utc::now()
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
            .into(),
    );
    obj.insert("level".into(), level_name(*meta.level()).into());
    obj.insert(
        "message".into(),
        fields
            .remove("message")
            .unwrap_or_else(|| Value::String(String::new())),
    );
    obj.insert("target".into(), target.into());
    for (k, v) in fields {
        // 与保留字段同名时加前缀，不覆盖 level / message / target
        let key = if obj.contains_key(&k) {
            format!("field.{k}")
        } else {
            k
        };
        obj.insert(key, v);
    }
    // serde_json 会把换行等控制字符转义，所以多行消息也只占一行
    Value::Object(obj).to_string()
}

fn level_name(l: Level) -> &'static str {
    if l == Level::ERROR {
        "error"
    } else if l == Level::WARN {
        "warn"
    } else if l == Level::INFO {
        "info"
    } else {
        "debug"
    }
}

struct JsonVisitor<'a>(&'a mut Map<String, Value>);

impl Visit for JsonVisitor<'_> {
    fn record_f64(&mut self, field: &Field, value: f64) {
        // NaN / 无穷大不是合法的 JSON 数字，按字符串输出
        let v = serde_json::Number::from_f64(value)
            .map(Value::Number)
            .unwrap_or_else(|| Value::String(value.to_string()));
        self.0.insert(field.name().into(), v);
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.0.insert(field.name().into(), value.into());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0.insert(field.name().into(), value.into());
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.0.insert(field.name().into(), value.into());
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().into(), value.into());
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.0.insert(field.name().into(), value.to_string().into());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        // 消息本身（format_args!）和 `%x` 字段的 Debug 输出就是原文
        self.0
            .insert(field.name().into(), format!("{value:?}").into());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    struct Buf(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Buf {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn capture(f: impl FnOnce()) -> Vec<Value> {
        let buf = Buf::default();
        let w = buf.clone();
        let sub = tracing_subscriber::fmt()
            .with_writer(move || w.clone())
            .event_format(JsonLines)
            .finish();
        tracing::subscriber::with_default(sub, f);
        let out = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        out.lines()
            .map(|l| serde_json::from_str(l).expect("每行都是一个完整的 JSON"))
            .collect()
    }

    #[test]
    fn json_lines_match_railway_structured_logs() {
        let lines = capture(|| {
            let market = "cs2-a-b";
            tracing::warn!(market = %market, n = 3, ok = true, px = 0.75, phase = ?"正常", "撤单: {}", "原因");
            tracing::error!("多行\n消息");
            tracing::info!(message2 = "x", level2 = 1, "无字段冲突");
        });
        assert_eq!(lines.len(), 3);
        let v = &lines[0];
        assert_eq!(v["level"], "warn");
        assert_eq!(v["message"], "撤单: 原因");
        assert_eq!(v["market"], "cs2-a-b");
        assert_eq!(v["n"], 3);
        assert_eq!(v["ok"], true);
        assert_eq!(v["px"], 0.75);
        assert_eq!(v["phase"], "\"正常\"");
        assert!(v["target"].as_str().unwrap().contains("logging"));
        // 换行被转义：一条日志仍然只占一行
        assert_eq!(lines[1]["level"], "error");
        assert_eq!(lines[1]["message"], "多行\n消息");
        assert_eq!(lines[2]["level"], "info");
        assert_eq!(lines[2]["message2"], "x");
    }

    #[test]
    fn reserved_field_names_are_not_overwritten() {
        let lines = capture(|| {
            tracing::info!(target = "x", "t");
        });
        assert_eq!(lines[0]["message"], "t");
        assert_eq!(lines[0]["field.target"], "x");
        assert_ne!(lines[0]["target"], "x");
    }

    #[test]
    fn non_finite_floats_stay_valid_json() {
        let lines = capture(|| {
            tracing::info!(x = f64::NAN, y = f64::INFINITY, "nan");
        });
        assert_eq!(lines[0]["x"], "NaN");
        assert_eq!(lines[0]["y"], "inf");
    }

    #[test]
    fn alerts_keep_recent_warnings_and_fold_repeats() {
        let alerts = Alerts::default();
        let sub = tracing_subscriber::registry().with(alerts.clone());
        tracing::subscriber::with_default(sub, || {
            tracing::info!("不记录");
            tracing::warn!(market = "m1", "盘口过期");
            tracing::warn!(market = "m1", "盘口过期");
            tracing::warn!(market = "m2", "盘口过期");
            tracing::error!(market = "m1", client_id = 7, shares = 2.5, "未知订单的成交");
        });
        let r = alerts.recent(10);
        assert_eq!(r.len(), 3);
        assert_eq!(r[0].level, "error");
        assert_eq!(r[0].market.as_deref(), Some("m1"));
        assert!(r[0].message.starts_with("未知订单的成交（"));
        assert!(r[0].message.contains("client_id=7"));
        assert!(r[0].message.contains("shares=2.5"));
        assert_eq!(r[1].market.as_deref(), Some("m2"));
        assert_eq!(r[2].count, 2, "连续重复的告警合并");
        assert_eq!(alerts.recent(1).len(), 1);
        for _ in 0..(MAX_ALERTS + 20) {
            alerts.push(Alert {
                ts: Utc::now(),
                level: "warn",
                market: None,
                message: format!("{}", alerts.recent(1)[0].message.len()),
                count: 1,
            });
        }
        assert!(alerts.recent(usize::MAX).len() <= 2 * MAX_ALERTS);
    }

    /// 两条警告交替刷屏：照样合并；错误不会被大量警告挤出看板
    #[test]
    fn alternating_alerts_fold_and_errors_are_not_crowded_out() {
        let alerts = Alerts::default();
        let warn = |m: &str| Alert {
            ts: Utc::now(),
            level: "warn",
            market: None,
            message: m.into(),
            count: 1,
        };
        alerts.push(Alert {
            level: "error",
            ..warn("致命")
        });
        for i in 0..300 {
            alerts.push(warn(if i % 2 == 0 { "A" } else { "B" }));
        }
        let r = alerts.recent(50);
        assert_eq!(r.iter().filter(|a| a.level == "warn").count(), 2, "{r:?}");
        assert!(r.iter().any(|a| a.level == "error"), "错误被挤掉了");
        // 大量不同的警告：错误仍在
        for i in 0..500 {
            alerts.push(warn(&format!("w{i}")));
        }
        assert!(alerts.recent(50).iter().any(|a| a.level == "error"));
        assert_eq!(alerts.recent(50).len(), 50);
    }

    /// 看板上的告警：地址里的 key、依赖库源码的本机路径去掉，太长的截断；别的库的告警不收
    #[test]
    fn alert_text_is_sanitized_and_foreign_targets_are_ignored() {
        let s = sanitize_alert(
            "请求 https://bsc.example.com/v2/SECRETKEY?x=1 失败（连接 wss://ws.example.com/ws/KEY2）",
        );
        assert!(!s.contains("SECRETKEY") && !s.contains("KEY2"), "{s}");
        assert!(s.contains("https://bsc.example.com/…"), "{s}");
        let p = sanitize_alert(
            "panicked at /root/.cargo/registry/src/index.crates.io-1949cf8c6b5b557f/tokio-1.47.1/src/runtime/park.rs:12:5: boom",
        );
        assert!(
            !p.contains("/root") && p.contains("tokio-1.47.1/src/runtime/park.rs:12:5"),
            "{p}"
        );
        assert!(sanitize_alert(&"x".repeat(2000)).chars().count() <= MAX_ALERT_CHARS + 1);
        let alerts = Alerts::default();
        let sub = tracing_subscriber::registry().with(alerts.clone());
        tracing::subscriber::with_default(sub, || {
            tracing::warn!(target: "hyper::client", "外部库的告警");
            tracing::warn!("本程序的告警");
        });
        let r = alerts.recent(10);
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].message, "本程序的告警");
    }

    #[test]
    fn log_format_parse() {
        assert_eq!(LogFormat::parse("").unwrap(), LogFormat::Text);
        assert_eq!(LogFormat::parse("text").unwrap(), LogFormat::Text);
        assert_eq!(LogFormat::parse(" JSON ").unwrap(), LogFormat::Json);
        assert!(LogFormat::parse("yaml").is_err());
    }
}
