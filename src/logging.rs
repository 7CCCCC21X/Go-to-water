//! 日志输出格式。
//!
//! - `LOG_FORMAT=text`（默认）：给人看的文本；只有输出到终端、且没设 `NO_COLOR` 时才带颜色。
//! - `LOG_FORMAT=json`：每条日志一行 JSON：`level`（debug/info/warn/error）、`message`、`target`，
//!   其余字段原样平铺（例如 `market`）。这是 Railway 的结构化日志格式，可以用
//!   `@level:error`、`@market:xxx` 过滤；容器镜像默认用它。
//!
//! 级别过滤照旧用 `RUST_LOG`（默认 info）。

use anyhow::{Result, bail};
use serde_json::{Map, Value};
use std::fmt;
use std::io::IsTerminal;
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields};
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

/// 初始化全局日志（只能调用一次）。
pub fn init(format: LogFormat) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    match format {
        LogFormat::Json => tracing_subscriber::fmt()
            .with_env_filter(filter)
            .event_format(JsonLines)
            .init(),
        LogFormat::Text => tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_target(false)
            .with_ansi(std::io::stdout().is_terminal() && std::env::var_os("NO_COLOR").is_none())
            .init(),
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
    fn log_format_parse() {
        assert_eq!(LogFormat::parse("").unwrap(), LogFormat::Text);
        assert_eq!(LogFormat::parse("text").unwrap(), LogFormat::Text);
        assert_eq!(LogFormat::parse(" JSON ").unwrap(), LogFormat::Json);
        assert!(LogFormat::parse("yaml").is_err());
    }
}
