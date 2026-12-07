//! 按 Polymarket 的比赛等级挑比赛。
//!
//! Polymarket 给电竞比赛标了等级：Gamma 接口里事件的 `eventMetadata.leagueTier`，1 最高、5 最低
//! （实测：Dota 2 DreamLeague、RLCS = 1；CS2 CCT Europe、ESL Challenger Europe = 4；
//! ESEA Advanced、United21、各地区预选 = 5），同时还有 `league`（联赛）、`serie`（赛季 / 分站）、
//! `tournament`（阶段）。这些字段不在官方 SDK 的数据模型里，是从实际返回里读的。
//!
//! 规则见 [`crate::config::SelectionConfig`]：只做等级 ≤ `max_tier` 的比赛；联赛黑名单优先、
//! 白名单不看等级；拿不到等级时按 `unknown_tier` 处理。按等级还可以覆盖报价参数。

use crate::config::{MarketConfig, SelectionConfig, UnknownTier};
use serde::Serialize;
use serde_json::Value;

/// 一场比赛在 Polymarket 上的等级信息。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct PolyMeta {
    /// 1 最高 … 5 最低
    pub tier: Option<u8>,
    pub league: Option<String>,
    pub serie: Option<String>,
    pub tournament: Option<String>,
}

impl PolyMeta {
    /// 从 Gamma 的 `eventMetadata` 读。
    pub fn from_event_metadata(md: Option<&Value>) -> Self {
        let Some(md) = md else {
            return Self::default();
        };
        let text = |k: &str| {
            md.get(k)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from)
        };
        let tier = match md.get("leagueTier") {
            Some(Value::String(s)) => parse_tier(s),
            Some(Value::Number(n)) => n.as_u64().and_then(|n| parse_tier(&n.to_string())),
            _ => None,
        };
        Self {
            tier,
            league: text("league"),
            serie: text("serie"),
            tournament: text("tournament"),
        }
    }

    /// 展示用：“DreamLeague · Kick-Off · Playoffs”
    pub fn label(&self) -> Option<String> {
        let parts: Vec<&str> = [&self.league, &self.serie, &self.tournament]
            .into_iter()
            .filter_map(|x| x.as_deref())
            .collect();
        (!parts.is_empty()).then(|| parts.join(" · "))
    }
}

/// "1"–"5"；也接受 PandaScore 的字母等级 s/a/b/c/d（= 1–5）。其它值当作没有等级。
pub fn parse_tier(s: &str) -> Option<u8> {
    let t = s.trim().to_ascii_lowercase();
    match t.as_str() {
        "s" => Some(1),
        "a" => Some(2),
        "b" => Some(3),
        "c" => Some(4),
        "d" => Some(5),
        _ => t.parse::<u8>().ok().filter(|n| (1..=5).contains(n)),
    }
}

/// 这场比赛按挑选规则该不该做：`None` = 做，`Some(原因)` = 不做。
/// `meta = None` 表示还没查到 Polymarket（或者没配 Polymarket）。
pub fn exclusion(
    sel: &SelectionConfig,
    m: &MarketConfig,
    meta: Option<&PolyMeta>,
) -> Option<String> {
    if m.ignore_tier_rules {
        return None;
    }
    let league = meta.and_then(|x| x.league.as_deref()).unwrap_or("");
    let matches = |list: &[String]| {
        let l = league.to_lowercase();
        list.iter()
            .map(|k| k.trim().to_lowercase())
            .find(|k| !k.is_empty() && l.contains(k.as_str()))
    };
    if !league.is_empty() {
        if let Some(k) = matches(&sel.deny_leagues) {
            return Some(format!("联赛「{league}」命中 deny_leagues（{k}），不做"));
        }
        if matches(&sel.allow_leagues).is_some() {
            return None;
        }
    }
    match meta.and_then(|x| x.tier) {
        Some(t) if t > sel.max_tier => Some(format!(
            "比赛等级 {t}（{}），设置只做 1–{} 级",
            if league.is_empty() {
                "未知联赛"
            } else {
                league
            },
            sel.max_tier
        )),
        Some(_) => None,
        None => match sel.unknown_tier {
            UnknownTier::Allow => None,
            UnknownTier::Skip => Some(
                if m.polymarket.is_none() {
                    "没配 Polymarket，拿不到比赛等级（unknown_tier = skip）"
                } else if meta.is_none() {
                    "还没查到 Polymarket 的比赛等级"
                } else {
                    "Polymarket 没给这场的比赛等级（unknown_tier = skip）"
                }
                .to_string(),
            ),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn market(with_poly: bool) -> MarketConfig {
        let poly = if with_poly {
            "[markets.polymarket]\nslug = \"x\"\n"
        } else {
            ""
        };
        let text = format!(
            "[[markets]]\nid = \"m\"\nsport = \"cs2\"\nschedule = \"esports\"\nstart_time = \"2030-01-01T00:00:00Z\"\noutcome_a = \"A\"\noutcome_b = \"B\"\n{poly}"
        );
        crate::config::AppConfig::parse(&text).unwrap().markets[0].clone()
    }

    fn meta(tier: Option<u8>, league: &str) -> PolyMeta {
        PolyMeta {
            tier,
            league: Some(league.into()),
            ..Default::default()
        }
    }

    #[test]
    fn parses_event_metadata_like_gamma_returns_it() {
        let md = json!({"league": "RLCS Club Championship", "leagueTier": "1", "serie": "Kick-Off",
                        "tournament": "Playoffs", "pandascoreMatchId": 1855693});
        let m = PolyMeta::from_event_metadata(Some(&md));
        assert_eq!(m.tier, Some(1));
        assert_eq!(m.league.as_deref(), Some("RLCS Club Championship"));
        assert_eq!(
            m.label().as_deref(),
            Some("RLCS Club Championship · Kick-Off · Playoffs")
        );
        assert_eq!(
            PolyMeta::from_event_metadata(Some(&json!({"leagueTier": 4}))).tier,
            Some(4)
        );
        assert_eq!(PolyMeta::from_event_metadata(None), PolyMeta::default());
        assert_eq!(parse_tier("S"), Some(1));
        assert_eq!(parse_tier("d"), Some(5));
        assert_eq!(parse_tier("0"), None);
        assert_eq!(parse_tier("9"), None);
        assert_eq!(parse_tier("unranked"), None);
    }

    #[test]
    fn tier_rules() {
        let m = market(true);
        let mut sel = SelectionConfig {
            max_tier: 3,
            ..Default::default()
        };
        assert_eq!(
            exclusion(&sel, &m, Some(&meta(Some(1), "DreamLeague"))),
            None
        );
        assert_eq!(exclusion(&sel, &m, Some(&meta(Some(3), "X"))), None);
        let why = exclusion(&sel, &m, Some(&meta(Some(5), "United21"))).unwrap();
        assert!(why.contains("等级 5") && why.contains("United21") && why.contains("1–3"));

        // 白名单不看等级；黑名单优先于白名单；关键词不分大小写
        sel.allow_leagues = vec!["united".into()];
        assert_eq!(exclusion(&sel, &m, Some(&meta(Some(5), "United21"))), None);
        sel.deny_leagues = vec!["UNITED21".into()];
        assert!(
            exclusion(&sel, &m, Some(&meta(Some(5), "United21")))
                .unwrap()
                .contains("deny_leagues")
        );
        assert!(
            exclusion(&sel, &m, Some(&meta(Some(1), "United21")))
                .unwrap()
                .contains("deny_leagues"),
            "黑名单连高等级也挡"
        );
        // 空关键词不会匹配一切
        sel.deny_leagues = vec!["  ".into()];
        assert_eq!(exclusion(&sel, &m, Some(&meta(Some(1), "IEM"))), None);
    }

    #[test]
    fn unknown_tier_policy_and_exemption() {
        let with_poly = market(true);
        let no_poly = market(false);
        let mut sel = SelectionConfig {
            max_tier: 2,
            ..Default::default()
        };
        // 默认 allow：拿不到等级照做（兼容老配置）
        assert_eq!(exclusion(&sel, &with_poly, None), None);
        assert_eq!(exclusion(&sel, &no_poly, None), None);
        sel.unknown_tier = UnknownTier::Skip;
        assert!(
            exclusion(&sel, &with_poly, None)
                .unwrap()
                .contains("还没查到")
        );
        assert!(
            exclusion(&sel, &no_poly, None)
                .unwrap()
                .contains("没配 Polymarket")
        );
        assert!(
            exclusion(&sel, &with_poly, Some(&meta(None, "X")))
                .unwrap()
                .contains("没给")
        );
        // 单场豁免
        let mut exempt = with_poly.clone();
        exempt.ignore_tier_rules = true;
        assert_eq!(exclusion(&sel, &exempt, Some(&meta(Some(5), "X"))), None);
        assert_eq!(exclusion(&sel, &exempt, None), None);
    }
}
