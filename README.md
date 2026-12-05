# prematch-mm：体育 / 电竞盘前做市（Rust）

在 Predict.fun 上对“整场胜负”盘双边挂 post-only 限价单。博彩公司赔率（以锐庄为锚）去水后作为公允价，Polymarket 同场盘口作实时漂移修正和异常校验；开赛前按倒计时逐级收缩，截止前全撤。

> ⚠️ 这是交易软件，会用真钱下单。上线顺序：`devig` / `quote` 手动核对 → paper 模拟盘 → `--live --dry-run`（签名打码打印）→ 测试网（`chain_id = 97`）→ 主网小仓位。

## 快速开始

```bash
cargo build --release
BIN=./target/release/prematch-mm

# 1) 去水对比（手动从比价网站读数时用）
$BIN devig --odds 4.00,1.22
$BIN devig --book pinnacle=1.24,4.40 --book betfair_ex_eu=1.25,4.50 --book bet365=1.22,4.00

# 2) 单次报价建议
$BIN quote --fair 0.7933 --tts 3h
$BIN quote --fair 0.7933 --tts 3h --net 200 --best-bid 0.70 --best-ask 0.88

# 3) 模拟盘
cp config/example.toml config.toml        # 填比赛、token；三地结算规则核对后 settlement_verified = true
cp config/odds.example.toml odds.toml     # 电竞没 API 时手动录入赔率（推荐按队名写），保存即生效
$BIN check --config config.toml           # 校验 + 列出占位符等待处理项
RUST_LOG=info $BIN run --config config.toml

# 4) 实盘前：只签名、打印请求体（签名打码），不发送；会做只读的市场核对
export PREDICT_API_KEY=...                # 主网每个请求都要 x-api-key
export PREDICT_PRIVATE_KEY=0x...          # 私钥只放环境变量，读取后清零
$BIN run --config config.toml --live --dry-run   # 需要 engine.mode = "live"

# 5) 运维：撤掉这些市场在 Predict 上的所有挂单
$BIN cancel-all --config config.toml
```

退出码：0 正常；1 出错（含实盘启动对账失败）；2 退出时仍有未确认撤销的挂单（日志会逐张列出，需人工检查）。
Ctrl-C 和 SIGTERM（docker stop / systemd）都会触发“全撤后退出”。

## 架构

```
feeds/odds_api ─┐ (赔率, 开赛时间, 来源失效)          ┌─> venue/paper   (模拟成交)
feeds/manual   ─┼──> Event ──> engine ──> VenueCommand ─┤
feeds/polymarket┘ (参考盘口, 心跳, Gamma 状态)          └─> venue/predict (签名下单 / 撤单 /
venue/predict  ── (自家盘口, 市场状态, 成交回报, 持仓, USDT) ─┘   按订单 amountFilled 记成交)
```

单线程事件驱动引擎（无锁、可回放测试）；网络 I/O 都在独立任务里。每次评估：

1. **阶段**：未开盘 → 正常 → 谨慎 → 只减仓 → 截止全撤
2. **公允价**：各公司报价按公司合并（多来源不互相覆盖、乱序丢弃）→ 去水 → 有锐庄锚只用锚
3. **Poly 融合**：两次锚之间用 Poly 微观价格的漂移修正；**赔率真正变化才重置漂移基准**
4. **风控**：单场/全局最坏亏损都含**所有未终结挂单**；全局剩余额度按市场分配；任何成交后所有市场重新评估
5. **报价**：半价差、库存偏斜、优势保护、取整、防吃单（完整盘口）、只比别人好一个 tick（扣掉自己的单）、最小下单额
6. **对账**：撤单优先；1 个 tick 内不撤单（保排队位置），但剩余量超硬上限、签名过期晚于新截止、已过期的单一律撤

## 审计修复（对应审计报告编号）

| 编号 | 问题 | 修复 |
|---|---|---|
| P0-1 | 未设 post-only/自成交保护；盘口缺失/过期不阻断；201 后的异步拒单回不到账本 | 每单带 `isPostOnly: true` 和 `selfTradePrevention`；实盘没有新鲜（≤10s）且不交叉的 Predict 盘口就不挂；防吃单用完整盘口（不扣自己的单）；接单后很快被交易所取消且无成交 → 当作拒单并退避 |
| P0-2 | 超时当拒单重挂；忽略撤单响应的 `rejected`/`noop`；已成交单不清理；成交不去重；hash 当 id 撤单 | 超时/5xx → “结果未知”，按 hash 查清再处理（期间计入风控、阻止同侧下单）；逐张处理 `removed/noop/rejected`；整批 401 拆开定位；无 orderId 时走 `/v1/orders/remove-by-hash`；成交按 `hash:amountFilled` 去重；终结订单观察期后清理 |
| P0-3 | 用链上余额净变化反推成交 | 改用交易所每张订单的 `amountFilled`（成交精确归属到订单）；链上余额只做守卫：固定区块读取、`result` 缺失/null 报错、区块回退丢弃、连续 3 次对不上熔断 |
| P0-4 | 不处理 SIGTERM；重启不恢复；JWT 24 小时后失效；登录失败假活 | 处理 SIGTERM；实盘启动对账（核对市场信息、撤遗留挂单、链上余额 + Predict 平均成本恢复持仓，拿不到成本就熔断该市场）；JWT 每 20 小时续期 + 401 单飞重登；登录/对账失败直接非零退出 |
| P0-5 | 风控不计挂单；全局额度事后检查；只减仓保留超量旧单；全局超限仍可反手 | `committed_worst_case` 含所有未终结订单；按实际挂单价算额度；全局剩余额度 = 上限 − 其他市场已承诺；超限时加仓方向 0、减仓不超过净仓；方案带每侧硬上限，对账时超量旧单必撤；成交后所有市场重新评估。实测 10 场：挂单全部成交后合计最坏亏损 ≤ 500 |
| P0-6 | The Odds API 停更时旧赔率被当成 30 秒前的新锚，漂移被清零 | `as_of` 用盘口级 `last_update`（官方：最后一次看到报价的时间，暂停后不再前进），缺失则丢弃；赔率指纹不变就不重置漂移基准（持续确认 15 分钟后才重新定基）；比赛从源里连续消失 → 来源失效、撤单 |
| P1-1 | 开赛提前后旧单签名过期晚于新截止；截止前 2 分钟内下单被拒风暴；未按新闻窗口截断 | 对账要求签名过期 ≤ min(新截止, 下个新闻窗口)，否则撤掉重挂；剩余寿命 < 135 秒不下单；过期时间按新闻窗口截断 |
| P1-2 | 同日两场错配；三路平局误当二元；A/B 配反无校验 | 按队名匹配到多场直接报错（时间窗默认 3 小时，建议填 event_id）；三路赔率必须配 `draw_rule`（not_a / split / void）；实盘启动用 `GET /v1/markets/{id}` 核对 token、结果名字、订单簿方向（indexSet=1）、费率、精度；运行中 Predict 盘口中间价 ≈ 1−公允价 → 熔断；手动赔率支持按队名写 |
| P1-3 | 下单/撤单共用并发额度；无 429 退避；拒单紧循环 | 下单/撤单分开的信号量；读 `RateLimit-Remaining/Reset`，额度快用完时下单让路给撤单，撤单遇 429 按 Reset 重试；拒单按错误码分类：配置类熔断、市场暂停/资金不足退避 5 分钟、其他指数退避 |
| P1-4 | Odds API key 进 URL/日志；dry-run 打印可上链的完整签名 | key 走 `x-api-key` 请求头，错误信息去掉 URL；dry-run 签名打码；登录失败只打印响应字段名 |
| P1-5 | 模拟盘重复吃同一档、过期单仍成交、无延迟 | 同档只能吃一次（量增加才有新流动性）；默认必须穿价；成交前检查过期；可配置延迟（撤单在途仍可能成交）；可选用 Predict 真实盘口撮合 |
| P2-1 | 额度用完永久停摆；401 误杀；刷新请求无界堆积；改期不更新档位 | 额度用完后用免费 `/v4/sports` 探测恢复（官方：每月 1 日重置）；按错误码区分 `OUT_OF_USAGE_CREDITS`/无效 key；刷新请求改为“市场集合 + 唤醒”（有界）；按返回的开赛时间调整轮询档位 |
| P2-2 | 拼错字段被忽略；0 秒间隔 panic；check 对占位符报“有效” | 所有配置段 `deny_unknown_fields`；时长/数值/区间全面校验；实盘拒绝占位符和相同 token；`check` 列出待处理项 |
| P2-3 | 告警被提前返回吞掉；衰减后不再告警；乱序覆盖；同公司重复 | 告警最先启动冷却；衰减回阈值上方后重新武装；参考盘口/自家盘口/赔率乱序丢弃；同公司只保留最新；锚的突变检查在 Poly 恢复后补做；撤单状态下 markout 用锚 + 漂移 |
| P2-4 | Gamma 只查一次且不拦截关闭市场；批量增量校验；空侧盲区 | 关闭/不接单的市场不作参考，每 10 分钟复查；同一 token 可对应多个市场；整条消息应用完后按每个 asset 最后一条校验；服务端说某侧已空而本地有档位 → 重新同步；心跳让静止盘口不被误判过期 |
| P3 | CLI、资源、依赖 | 未撤订单逐张打印 + 退出码 2；状态行区分挂单状态；`cancel-all` 命令；参数校验；定时器 `Skip`；已开赛市场停止轮询（赔率开赛即停，Predict 开赛 1 小时后停）；重复参考价不占内存；reqwest gzip；tokio 精简 feature；salt 用系统随机数；私钥读后清零；数量被截断时拒单；修复 700 股以上订单金额 u128 溢出 |

审计报告中与官方文档不符、因此没有照做的两点：Predict 挂单方（maker）不收手续费（`makerFeeBps` 恒为 0），所以模拟盘和成交回报对 post-only 单记 0 手续费；The Odds API 额度官方说明是每月 1 日重置（扣费日跟订阅日走，但额度不是）。

## 验证情况

| 部分 | 怎么验证的 |
|---|---|
| Predict REST：路径、请求体（含 `isPostOnly`/`selfTradePrevention`、十进制字符串字段）、201/撤单/查单响应、错误格式、限流头、JWT 流程与 24 小时有效期、市场字段、下单规则 | 对照官方文档 dev.predict.fun（含 OpenAPI 定义），2026-12-05 |
| EIP-712 订单 hash、签名、登录签名 | 与 Python eth-account 逐字节一致（单元测试） |
| 金额计算 | 照官方 SDK；大数量与 Python 大整数结果一致（单元测试） |
| The Odds API：`x-api-key` 头、盘口级 `last_update` 含义、`/v4/sports` 不计额度、错误码、额度重置 | 对照官方文档 the-odds-api.com |
| Polymarket WS / Gamma | 照官方 Rust SDK（`polymarket_client_sdk_v2` 0.9.2）源码 |
| 审计里的场景（10 场全局上限、只减仓旧单、开赛提前、停更赔率、超时未知、撤单部分拒绝、批量 401、异步取消、链上守卫、模拟盘重复吃单……） | 单元/集成测试，共 130 个 |

**仍需你确认：**

- 实盘从没连过真实的 Predict（开发环境网络受限）。先在测试网（`base_url = https://api-testnet.predict.fun`、`chain_id = 97`）完整跑一轮：下单 → 撤单 → 成交 → 重启对账，再把 `endpoints_verified` 改为 true。
- OddsPapi（电竞赔率 API）没有实现。电竞先用手动赔率文件。
- 只支持 EOA 私钥签名，不支持 Predict 智能账户。
- 实时成交通知用的是 REST 轮询（默认 2 秒），没接 WebSocket `predictWalletEvents`；成交在链上结算后才可见，会有几秒延迟。
- 运行期间不要在同一账户手动交易、合并或赎回这些市场（链上守卫会熔断）。
- 审计里两条 P3 建议没做：签名用的 nonce 取配置 `predict.nonce`（默认 0），启动时不去链上读 `nonces(maker)` 核对，账户在链上提升过 nonce 的话要手动改，否则新单全部被拒（日志可见原因）；非锚公司整体偏离锚（可能说明锚本身滞后）时只把它们排除出定价，没有单独告警。

## 运行测试

```bash
cargo test                                   # 130 个单元 / 集成测试
cargo clippy --all-targets -- -D warnings
```
