//! 体育 / 电竞盘前做市引擎。
//!
//! 定价：博彩公司赔率（锐庄为锚）去水 → 公允概率；Polymarket 订单簿做实时漂移修正与异常校验。
//! 执行：在 Predict.fun 上双边挂限价单（paper 模拟盘 / live 实盘）。
//!
//! 模块划分：
//! - [`pricing`]：去水、多家公司共识、订单簿/微观价格
//! - [`strategy`]：开赛倒计时分阶段、报价决策（状态机）、成交毒性（markout）
//! - [`risk`]：持仓与最坏情况亏损限额
//! - [`oms`]：期望报价 vs 在途挂单的对账（撤单优先 + 防抖）
//! - [`feeds`]：外部数据源（The Odds API、手动赔率文件、Polymarket WS）
//! - [`venue`]：下单通道（paper 模拟、Predict.fun）
//! - [`engine`]：事件驱动主循环，把以上模块串起来
//! - [`logging`]：日志格式（终端文本 / 容器里一行一条 JSON）
//! - [`dashboard`]：只读网页看板（需要密码）
//! - [`selection`]：按 Polymarket 的比赛等级挑比赛
//! - [`discover`]：列出 Polymarket 上即将开始的电竞比赛（带等级），生成配置段
//! - [`state`]：状态落盘（熔断、已实现盈亏、漂移基准），重启后恢复
//! - [`monitor`]：数据源监控（谁变价最多、联动时谁先动），只读

pub mod config;
pub mod dashboard;
pub mod discover;
pub mod engine;
pub mod feeds;
pub mod logging;
pub mod monitor;
pub mod net;
pub mod oms;
pub mod pricing;
pub mod risk;
pub mod selection;
pub mod state;
pub mod strategy;
pub mod types;
pub mod venue;
