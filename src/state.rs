//! 状态落盘（审计 P1-1）。重启（Railway 重新部署、崩溃、OOM）后保留：
//!
//! - **熔断**：上次熔断的市场重启后仍然熔断，要人工解除（`prematch-mm unhalt`）；
//! - **持仓现金流**（含已实现盈亏、手续费）：亏损限额不会因为重启“回满血”；
//! - **漂移基准**：锚点时刻的 Polymarket 参考价，重启前发生的漂移不会被抹掉；
//! - **不可归因敞口**：持仓对不上时按单场亏损上限占用全局额度的标记。
//!
//! 文件是一个 JSON，原子替换写入（写临时文件 → fsync → rename）。实盘、模拟盘、dry-run
//! 各用各的文件（见 [`path_for_mode`]），互不覆盖。

use crate::risk::Position;
use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use tracing::{error, warn};

pub const STATE_VERSION: u32 = 1;

/// 一个市场落盘的状态。
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct SavedMarket {
    pub position: Position,
    /// 熔断原因（None = 没熔断）
    pub halted: Option<String>,
    pub halted_at: Option<DateTime<Utc>>,
    /// 持仓对不上 / 有无法归因的成交：这个市场按单场亏损上限占用全局额度
    pub unknown_exposure: bool,
    /// 锚存疑：参考市场说过锚差很多，之后还没有已确认的参考价和锚对得上（不挂单）。
    /// 重启后也要保持，否则一重启就会带着可能配反的锚恢复报价
    pub suspect: Option<String>,
    /// 当前锚（赔率指纹）和它的漂移基准：锚点时刻与当时的 Polymarket 参考价
    pub anchor_fp: Option<u64>,
    pub anchor_ref_time: Option<DateTime<Utc>>,
    /// 旧版字段：锚定时刻的 Polymarket 参考价（新版见 anchor_ref_values）
    pub anchor_ref_value: Option<f64>,
    /// 锚定时刻各参考市场的确认价（"polymarket" / "kalshi" → 价格）
    pub anchor_ref_values: BTreeMap<String, f64>,
    /// 看板上改过的时间安排（覆盖配置，直到在看板上恢复）
    pub schedule_override: Option<crate::strategy::schedule::ScheduleConfig>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct SavedState {
    pub version: u32,
    /// "live" / "paper" / "dry_run"
    pub mode: String,
    pub saved_at: Option<DateTime<Utc>>,
    pub markets: BTreeMap<String, SavedMarket>,
}

/// 不同运行模式用不同的文件：`state.json`（实盘）、`state.paper.json`、`state.dry_run.json`。
/// 模拟盘的持仓绝不能带进实盘，dry-run 的熔断也不该挡住实盘。
pub fn path_for_mode(configured: &Path, mode: &str) -> PathBuf {
    if mode == "live" {
        return configured.to_path_buf();
    }
    let stem = configured
        .file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| "state".into());
    let name = match configured.extension() {
        Some(ext) => format!("{stem}.{mode}.{}", ext.to_string_lossy()),
        None => format!("{stem}.{mode}"),
    };
    configured.with_file_name(name)
}

/// 请求文件的路径：状态文件名去掉 `.json` 再加后缀，`state.json` → `state.unhalt`、
/// `state.paper.json` → `state.paper.unhalt`；没有 `.json` 后缀就直接加在后面。
/// 不能用 `with_extension`：状态文件没有扩展名时，模拟盘的 `state.paper` 会被当成
/// “扩展名是 paper”，和实盘的 `state` 算出同一个 `state.unhalt`，两个模式会吃掉对方的请求。
fn request_path(state_path: &Path, suffix: &str) -> PathBuf {
    let name = state_path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "state".into());
    let base = if name.to_ascii_lowercase().ends_with(".json") {
        &name[..name.len() - ".json".len()]
    } else {
        name.as_str()
    };
    state_path.with_file_name(format!("{base}.{suffix}"))
}

/// 解除熔断的请求文件：和状态文件放在一起，`state.json` → `state.unhalt`。
pub fn unhalt_path(state_path: &Path) -> PathBuf {
    request_path(state_path, "unhalt")
}

/// 人工暂停的请求文件：`state.json` → `state.halt`。每行 `市场 id [原因]`。
pub fn halt_path(state_path: &Path) -> PathBuf {
    request_path(state_path, "halt")
}

pub struct StateStore {
    path: PathBuf,
    mode: String,
    /// 上次写入的内容（不含 saved_at），没变就不写
    last: Option<String>,
    last_error_log: Option<DateTime<Utc>>,
}

impl StateStore {
    /// 打开状态文件并读出上次的状态。文件不存在 = 第一次运行；文件损坏或模式不符直接报错，
    /// 绝不悄悄当成空状态（那正是要防的“重启洗白”）。
    pub fn open(path: PathBuf, mode: &str) -> Result<(Self, SavedState)> {
        let saved = match std::fs::read_to_string(&path) {
            Ok(text) => {
                let s: SavedState = serde_json::from_str(&text).with_context(|| {
                    format!(
                        "状态文件 {} 损坏，无法解析。请检查或改名备份后再启动（删掉它会丢失熔断记录和已实现盈亏）",
                        path.display()
                    )
                })?;
                // 程序写的状态文件一定带版本号和模式。`{}`、字段拼错的文件会被读成版本 0、模式为空，
                // 以前照样接受：熔断记录、已实现亏损全部清零，等于悄悄“洗白”
                if s.version == 0 || s.mode.is_empty() {
                    bail!(
                        "状态文件 {} 里没有版本号或运行模式（不是本程序写的，或者被改坏了）。\
                         请检查；确实要从头开始的话，先把它改名备份（删掉会丢失熔断记录和已实现盈亏）",
                        path.display()
                    );
                }
                if s.version > STATE_VERSION {
                    bail!(
                        "状态文件 {} 的版本 {} 比程序支持的 {} 新，请升级程序",
                        path.display(),
                        s.version,
                        STATE_VERSION
                    );
                }
                if !s.mode.is_empty() && s.mode != mode {
                    bail!(
                        "状态文件 {} 记录的是 {} 模式，现在是 {mode} 模式。请检查 engine.state_file 配置",
                        path.display(),
                        s.mode
                    );
                }
                s
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => SavedState::default(),
            Err(e) => {
                return Err(e).with_context(|| format!("读取状态文件 {} 失败", path.display()));
            }
        };
        Ok((
            Self {
                path,
                mode: mode.to_string(),
                last: None,
                last_error_log: None,
            },
            saved,
        ))
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// 写入（内容没变就跳过）。返回是否真的写了。
    pub fn save(&mut self, state: &SavedState, now: DateTime<Utc>) -> Result<bool> {
        let mut s = state.clone();
        s.version = STATE_VERSION;
        s.mode = self.mode.clone();
        s.saved_at = None;
        let body = serde_json::to_string(&s)?;
        if self.last.as_deref() == Some(body.as_str()) {
            return Ok(false);
        }
        s.saved_at = Some(now);
        let text = serde_json::to_string_pretty(&s)?;
        atomic_write(&self.path, text.as_bytes())?;
        self.last = Some(body);
        Ok(true)
    }

    /// 写入失败只记日志（每分钟最多一次），不中断运行。
    pub fn save_or_log(&mut self, state: &SavedState, now: DateTime<Utc>) {
        if let Err(e) = self.save(state, now)
            && self
                .last_error_log
                .is_none_or(|t| now - t > chrono::Duration::minutes(1))
        {
            self.last_error_log = Some(now);
            error!(path = %self.path.display(), "写状态文件失败（重启后会丢失熔断与盈亏记录）：{e:#}");
        }
    }

    /// 读取并删除人工暂停的请求：(市场 id 或 "all", 原因)。
    pub fn take_halt_requests(&self) -> Vec<(String, String)> {
        take_lines(&halt_path(&self.path))
            .into_iter()
            .map(|line| match line.split_once(char::is_whitespace) {
                Some((id, why)) => (id.to_string(), why.trim().to_string()),
                None => (line, "运维要求暂停".to_string()),
            })
            .collect()
    }

    /// 读取并删除解除熔断的请求。返回请求解除的市场 id（"all" 表示全部）。
    pub fn take_unhalt_requests(&self) -> Vec<String> {
        take_lines(&unhalt_path(&self.path))
            .into_iter()
            .filter_map(|l| l.split_whitespace().next().map(String::from))
            .collect()
    }
}

/// 认领后的请求文件名：`state.halt` → `state.halt.taking`。
fn claimed_path(path: &Path) -> PathBuf {
    let mut name = path
        .file_name()
        .map(|n| n.to_os_string())
        .unwrap_or_default();
    name.push(".taking");
    path.with_file_name(name)
}

/// 把请求文件改名“认领”下来（改名是原子的）。没有请求文件返回 false。
fn claim(path: &Path) -> bool {
    match std::fs::rename(path, claimed_path(path)) {
        Ok(()) => true,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(e) => {
            warn!(path = %path.display(), "认领请求文件失败，本次不处理：{e}");
            false
        }
    }
}

/// 读出已认领的请求文件（`path` 是认领后的名字）并删掉。删不掉就不处理（返回 None），
/// 免得下一轮重复执行。
fn take_file(claimed: &Path) -> Option<String> {
    let text = match std::fs::read_to_string(claimed) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Some(String::new()),
        Err(e) => {
            warn!(path = %claimed.display(), "读取请求文件失败：{e}");
            return None;
        }
    };
    if let Err(e) = std::fs::remove_file(claimed) {
        warn!(path = %claimed.display(), "删除请求文件失败，本次不处理：{e}");
        return None;
    }
    Some(text)
}

/// 读出请求的有效行，并删掉处理过的请求文件。请求可能来自：
///
/// - 命令行（`prematch-mm halt` / `unhalt`）：每次写一个新文件 `state.halt.<编号>`，从不改别人的
///   文件。以前是“读出旧内容 → 追加 → 整个替换”同一个文件：程序在它读和写之间处理掉旧请求的话，
///   旧请求会被写回来再执行一次（例如一个早就处理过的解除，把之后新发生的熔断也解除了）；
///   几个命令同时写还会互相覆盖临时文件，请求丢失；
/// - 直接上传的 `state.halt`（例如 Railway 的卷上传）。
///
/// 每个文件先改名认领、再读、再删；上次认领后没来得及处理（进程崩溃）留下的 `.taking` 一起处理。
/// 按文件名顺序处理（编号以时间开头）。写到一半的临时文件（`.tmp`）跳过。
fn take_lines(path: &Path) -> Vec<String> {
    let Some(name) = path.file_name().map(|n| n.to_string_lossy().into_owned()) else {
        return Vec::new();
    };
    let dir = match path.parent() {
        Some(d) if !d.as_os_str().is_empty() => d.to_path_buf(),
        _ => PathBuf::from("."),
    };
    let prefix = format!("{name}.");
    let mut leftovers: Vec<PathBuf> = Vec::new();
    let mut requests: Vec<PathBuf> = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&dir) {
        for e in entries.flatten() {
            let file = e.file_name().to_string_lossy().into_owned();
            if !file.starts_with(&prefix) || file.ends_with(".tmp") {
                continue;
            }
            if file.ends_with(".taking") {
                leftovers.push(e.path());
            } else {
                requests.push(e.path());
            }
        }
    }
    leftovers.sort();
    requests.sort();
    let mut text = String::new();
    for f in leftovers {
        text.push_str(&take_file(&f).unwrap_or_default());
        text.push('\n');
    }
    // 直接上传的那个文件
    if claim(path) {
        text.push_str(&take_file(&claimed_path(path)).unwrap_or_default());
        text.push('\n');
    }
    for f in requests {
        if claim(&f) {
            text.push_str(&take_file(&claimed_path(&f)).unwrap_or_default());
            text.push('\n');
        }
    }
    parse_unhalt(&text)
}

/// 新请求文件的名字：`state.halt.<纳秒时间>-<进程号>-<序号>`，按名字排序就是写入顺序。
fn new_request_path(path: &Path) -> PathBuf {
    let mut name = path
        .file_name()
        .map(|n| n.to_os_string())
        .unwrap_or_default();
    name.push(format!(".{}", unique_suffix()));
    path.with_file_name(name)
}

fn unique_suffix() -> String {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!(
        "{:020}-{}-{n:06}",
        Utc::now().timestamp_nanos_opt().unwrap_or_default().max(0),
        std::process::id()
    )
}

/// 请求文件：每行一条（市场 id 或 `all`，暂停请求后面可以跟原因）；`#` 之后是注释。
pub fn parse_unhalt(text: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for line in text.lines() {
        let item = line.split('#').next().unwrap_or("").trim();
        if !item.is_empty() && !out.iter().any(|x| x == item) {
            out.push(item.to_string());
        }
    }
    out
}

/// 写一个人工暂停的请求（`prematch-mm halt`）：一个新的请求文件，见 [`take_lines`]。
pub fn request_halt(state_path: &Path, ids: &[String], reason: &str) -> Result<PathBuf> {
    let path = new_request_path(&halt_path(state_path));
    let mut all: Vec<String> = Vec::new();
    // 原因写在同一行里：换行和 # 会破坏文件格式，换成空格并合并多余空白
    let reason: String = reason
        .chars()
        .map(|c| if c == '#' { ' ' } else { c })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    for id in ids {
        all.push(format!("{id} {}", reason.trim()));
    }
    let mut text = String::from("# prematch-mm halt：程序处理后会删掉这个文件\n");
    for line in &all {
        text.push_str(line);
        text.push('\n');
    }
    atomic_write(&path, text.as_bytes())?;
    Ok(path)
}

/// 写一个解除熔断的请求（`prematch-mm unhalt`）：一个新的请求文件，见 [`take_lines`]。
/// 运行中的程序几秒内处理；没在运行就下次启动时处理。
pub fn request_unhalt(state_path: &Path, ids: &[String]) -> Result<PathBuf> {
    let path = new_request_path(&unhalt_path(state_path));
    let mut all: Vec<String> = Vec::new();
    for id in ids {
        if !all.contains(id) {
            all.push(id.clone());
        }
    }
    let mut text = String::from("# prematch-mm unhalt：程序处理后会删掉这个文件\n");
    for id in &all {
        text.push_str(id);
        text.push('\n');
    }
    atomic_write(&path, text.as_bytes())?;
    Ok(path)
}

/// 先写同目录的临时文件并 fsync，再 rename 覆盖：任何时刻文件要么是旧的完整内容，要么是新的。
fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(dir) = path.parent()
        && !dir.as_os_str().is_empty()
    {
        std::fs::create_dir_all(dir).with_context(|| format!("创建目录 {} 失败", dir.display()))?;
    }
    // 临时文件名每次都不一样：几个进程（例如同时运行的命令行）写同一个文件时不会互相覆盖
    let mut tmp_name = path
        .file_name()
        .map(|n| n.to_os_string())
        .unwrap_or_default();
    tmp_name.push(format!(".{}.tmp", unique_suffix()));
    let tmp = path.with_file_name(tmp_name);
    {
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        // 状态和请求只给本账户读写（里面有持仓和盈亏）
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
        let mut f = opts
            .open(&tmp)
            .with_context(|| format!("创建临时文件 {} 失败", tmp.display()))?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path).with_context(|| format!("替换 {} 失败", path.display()))?;
    // rename 本身落盘（目录项）
    #[cfg(unix)]
    if let Some(dir) = path.parent()
        && let Ok(d) = std::fs::File::open(if dir.as_os_str().is_empty() {
            Path::new(".")
        } else {
            dir
        })
    {
        let _ = d.sync_all();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmpdir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!(
            "prematch-state-{name}-{}-{}",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn paths_per_mode() {
        let p = Path::new("/data/state.json");
        assert_eq!(path_for_mode(p, "live"), PathBuf::from("/data/state.json"));
        assert_eq!(
            path_for_mode(p, "paper"),
            PathBuf::from("/data/state.paper.json")
        );
        assert_eq!(
            path_for_mode(p, "dry_run"),
            PathBuf::from("/data/state.dry_run.json")
        );
        assert_eq!(
            unhalt_path(&path_for_mode(p, "paper")),
            PathBuf::from("/data/state.paper.unhalt")
        );
        assert_eq!(unhalt_path(p), PathBuf::from("/data/state.unhalt"));
        assert_eq!(halt_path(p), PathBuf::from("/data/state.halt"));
        // 状态文件没有扩展名：各模式的请求文件也必须各是各的
        let bare = Path::new("/data/state");
        let per_mode: Vec<PathBuf> = ["live", "paper", "dry_run"]
            .iter()
            .map(|m| unhalt_path(&path_for_mode(bare, m)))
            .collect();
        assert_eq!(
            per_mode,
            vec![
                PathBuf::from("/data/state.unhalt"),
                PathBuf::from("/data/state.paper.unhalt"),
                PathBuf::from("/data/state.dry_run.unhalt"),
            ]
        );
        assert_ne!(
            halt_path(&path_for_mode(bare, "live")),
            halt_path(&path_for_mode(bare, "paper"))
        );
    }

    /// 程序读请求文件和命令行追加请求交错时，后写入的请求不能被悄悄删掉
    #[test]
    fn requests_are_never_rewritten_so_a_handled_one_cannot_come_back() {
        let dir = tmpdir("race");
        let path = dir.join("state.json");
        let (store, _) = StateStore::open(path.clone(), "live").unwrap();
        // 命令行写了解除 m1，程序处理掉了
        request_unhalt(&path, &["m1".into()]).unwrap();
        assert_eq!(store.take_unhalt_requests(), vec!["m1".to_string()]);
        // 之后 m1 又熔断了；再有人解除 m2：只能是 m2，处理过的 m1 不能被带回来
        // （以前命令行是“读旧内容 → 追加 → 写回”，程序在它读和写之间处理的话，m1 会被写回来）
        request_unhalt(&path, &["m2".into()]).unwrap();
        assert_eq!(store.take_unhalt_requests(), vec!["m2".to_string()]);
        assert!(store.take_unhalt_requests().is_empty());
        // 按写入顺序处理；直接上传的 state.halt 也照常处理
        request_halt(&path, &["m3".into()], "先来的").unwrap();
        std::fs::write(halt_path(&path), "m4 上传的\n").unwrap();
        request_halt(&path, &["m5".into()], "后来的").unwrap();
        let got = store.take_halt_requests();
        assert_eq!(got.len(), 3, "{got:?}");
        assert_eq!(got[0], ("m4".to_string(), "上传的".to_string()));
        assert_eq!(got[1], ("m3".to_string(), "先来的".to_string()));
        assert_eq!(got[2], ("m5".to_string(), "后来的".to_string()));
        // 认领之后进程崩溃：留下的文件下次一起处理；写到一半的临时文件不碰
        let f = request_halt(&path, &["m6".into()], "崩溃前").unwrap();
        assert!(claim(&f));
        let tmp = dir.join("state.halt.99999-1-000001.tmp");
        std::fs::write(&tmp, "m7 写到一半\n").unwrap();
        assert_eq!(
            store.take_halt_requests(),
            vec![("m6".to_string(), "崩溃前".to_string())]
        );
        assert!(tmp.exists());
        let left: Vec<String> = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with("state.halt") && !n.ends_with(".tmp"))
            .collect();
        assert!(left.is_empty(), "{left:?}");
    }

    #[test]
    fn many_commands_at_once_lose_no_request() {
        let dir = tmpdir("many");
        let path = dir.join("state.json");
        let (store, _) = StateStore::open(path.clone(), "live").unwrap();
        let handles: Vec<_> = (0..50)
            .map(|i| {
                let p = path.clone();
                std::thread::spawn(move || request_halt(&p, &[format!("m{i}")], "并发").map(|_| ()))
            })
            .collect();
        for h in handles {
            h.join().unwrap().unwrap();
        }
        let mut got: Vec<String> = store
            .take_halt_requests()
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        got.sort();
        got.dedup();
        assert_eq!(got.len(), 50, "丢了请求：{got:?}");
    }

    #[test]
    fn state_file_without_version_or_mode_is_refused() {
        let dir = tmpdir("empty");
        let path = dir.join("state.json");
        for body in [
            "{}",
            r#"{"markets": {}}"#,
            r#"{"version": 1, "markets": {}}"#,
        ] {
            std::fs::write(&path, body).unwrap();
            let e = StateStore::open(path.clone(), "live").err().expect(body);
            assert!(format!("{e:#}").contains("版本号或运行模式"), "{e:#}");
        }
        std::fs::write(&path, r#"{"version": 1, "mode": "live", "markets": {}}"#).unwrap();
        assert!(StateStore::open(path, "live").is_ok());
    }

    #[test]
    fn roundtrip_skip_unchanged_and_refuse_corrupt() {
        let dir = tmpdir("rt");
        let path = dir.join("sub").join("state.json");
        let (mut store, saved) = StateStore::open(path.clone(), "live").unwrap();
        assert_eq!(saved, SavedState::default());
        let mut st = SavedState::default();
        st.markets.insert(
            "m1".into(),
            SavedMarket {
                halted: Some("持仓对不上".into()),
                unknown_exposure: true,
                ..Default::default()
            },
        );
        let now = Utc::now();
        assert!(store.save(&st, now).unwrap());
        assert!(!store.save(&st, now).unwrap(), "内容没变不重写");
        let (_, back) = StateStore::open(path.clone(), "live").unwrap();
        assert_eq!(back.markets["m1"].halted.as_deref(), Some("持仓对不上"));
        assert!(back.markets["m1"].unknown_exposure);
        assert_eq!(back.mode, "live");
        // 模式不符：拒绝
        assert!(StateStore::open(path.clone(), "paper").is_err());
        // 损坏：拒绝，不当成空状态
        std::fs::write(&path, "{ not json").unwrap();
        let err = StateStore::open(path, "live").err().unwrap();
        assert!(format!("{err:#}").contains("损坏"));
    }

    #[test]
    fn unhalt_requests_accumulate_and_are_consumed_once() {
        let dir = tmpdir("unhalt");
        let path = dir.join("state.json");
        let (store, _) = StateStore::open(path.clone(), "live").unwrap();
        assert!(store.take_unhalt_requests().is_empty());
        request_unhalt(&path, &["m1".into()]).unwrap();
        request_unhalt(&path, &["m2".into(), "m1".into()]).unwrap();
        assert_eq!(store.take_unhalt_requests(), vec!["m1", "m2"]);
        assert!(store.take_unhalt_requests().is_empty(), "处理一次就删掉");
        assert_eq!(
            parse_unhalt("# 注释\n m1 \n\nall # 全部\nm1\n"),
            vec!["m1", "all"]
        );
        // 人工暂停：带原因；原因里的换行和 # 不会破坏文件格式
        request_halt(&path, &["m2".into()], "队伍换人\n待核实 #1").unwrap();
        request_halt(&path, &["all".into()], "").unwrap();
        assert_eq!(
            store.take_halt_requests(),
            vec![
                ("m2".to_string(), "队伍换人 待核实 1".to_string()),
                ("all".to_string(), "运维要求暂停".to_string())
            ]
        );
        assert!(store.take_halt_requests().is_empty());
    }
}
