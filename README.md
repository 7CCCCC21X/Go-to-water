# prematch-mm：体育 / 电竞盘前做市（Rust）

在 Predict.fun 上对“整场胜负”盘双边挂限价单。博彩公司赔率（以锐庄为锚）去水后作为公允价，Polymarket 同场盘口作实时漂移修正和异常校验；开赛前按倒计时逐级收缩，截止前全撤。

> ⚠️ 这是交易软件，会用真钱下单。先用 `devig` / `quote` 手动核对，再跑 paper 模拟盘，再用 `--live --dry-run` 检查签名后的请求体，最后小仓位实盘。

## 快速开始

```bash
cargo build --release
BIN=./target/release/prematch-mm

# 1) 去水对比（手动从比价网站读数时用）
$BIN devig --odds 4.00,1.22
# 多家公司 → 共识公允价（锐庄为锚，软庄只做校验）
$BIN devig --book pinnacle=1.24,4.40 --book betfair_ex_eu=1.25,4.50 --book bet365=1.22,4.00

# 2) 单次报价建议（距开赛 3 小时、无持仓）
$BIN quote --fair 0.7933 --tts 3h
$BIN quote --fair 0.7933 --tts 3h --net 200 --best-bid 0.70 --best-ask 0.88

# 3) 模拟盘
cp config/example.toml config.toml        # 填比赛、token；核对结算规则后 settlement_verified = true
cp config/odds.example.toml odds.toml     # 电竞没 API 时手动录入赔率，保存即生效
$BIN check --config config.toml
RUST_LOG=info $BIN run --config config.toml

# 4) 实盘前：只签名、打印请求体，不发送
export PREDICT_PRIVATE_KEY=0x...          # 私钥只放环境变量
$BIN run --config config.toml --live --dry-run   # 需要 engine.mode = "live"
```

## 架构

```
feeds/odds_api ─┐ (赔率, 开赛时间)         ┌─> venue/paper   (模拟成交)
feeds/manual   ─┼──> Event ──> engine ──> VenueCommand ─┤
feeds/polymarket┘ (参考盘口)   │                         └─> venue/predict (签名下单 / 撤单 /
venue/predict  ── (自家盘口, 成交回报) ─┘                        链上余额检测成交)
```

单线程事件驱动引擎（无锁、可回放测试）；网络 I/O 都在独立任务里，慢请求不会卡住撤单。每次评估：

1. **阶段**（按距开赛时间）：未开盘 → 正常 → 谨慎（缩量、加宽、锚要更新鲜）→ 只减仓 → 截止全撤
2. **公允价**：多家公司去水 → 有锐庄锚只用锚（加权平均），否则加权中位数；输出离散度
3. **Poly 融合**：锚是低频的，两次锚之间用 Poly 微观价格的漂移修正（β = 0.8，上限 2¢）
4. **报价**：半价差 = 基础 + 离散度 + 漂移 + 偏差 + 过期 + 无锚 + 毒性，乘阶段系数；库存偏斜；优势保护；取整；防吃单；只比别人好一个 tick
5. **对账**：撤单优先；1 个 tick 内的变化不撤单（保排队位置）；每侧最多一张单

## 相对原规则的改进

| 原规则 | 问题 | 现在的做法 |
|---|---|---|
| 比例去水 `对手赔率 ÷ 两队赔率之和` | 强弱悬殊时高估冷门（4.00/1.22：比例 23.37%，Power 20.39%，差 3¢） | 默认 Power；`devig` 命令同时给出 5 种方法。**二路盘 Shin = 加法**（21.52%），和 Power 仍差 1.1¢，应拿自己的历史数据按项目校准 |
| 三家公司各自去水取中位数 | 两家滞后软庄会把中位数拖走 | 锐庄为锚；软庄只做偏离校验；权重 = 公司权重 × 新鲜度 × 1/(抽水+1%) |
| `odds_age > 90s` 就撤 | The Odds API 免费档每月 500 次 ≈ 每天 16 次，90 秒阈值意味着几乎永远在撤单；而且锚“没变”≠“过期” | 锚的年龄上限按阶段（正常 30 分钟 / 临近开赛 5 分钟）；轮询按剩余额度 ÷ 本月剩余时间自动拉长、离开赛越近越勤；实时风险交给 Poly 漂移检测 |
| 锚与 Poly 分歧 ≥ 2.5% 就熔断 | 两边长期存在稳定偏差，固定阈值会一直熔断 | 偏差的**水平**只加宽价差；偏差**突变**才冷却；≥ 10¢ 才熔断，并检测 A/B 是否搞反（`1−锚` 与 Poly 接近） |
| 漂移以收到锚的时间为基准 | 锚本身有延迟，会漏算这段时间的 Poly 移动 | 用锚的 as-of 时刻查 Poly 历史价算漂移 |
| `skew = 0.0002 × net_inventory` | 单位不明（股？美元？） | `中心价 = 公允 − max_skew × 净仓/上限`；满仓时停止加仓方向；减仓方向可以按公允价平 |
| 开赛前 10 分钟全撤 | 撤单撤不掉已成交的仓位 | 截止前单独设“只减仓”阶段；单场 / 全局最坏亏损上限；每张单的 expiration 不晚于截止（机器人宕机也不会带单进滚球） |
| 只按队名和日期映射 | 整场 vs 单图、弃赛、改期、BO2 平局、加时规则不同 | `settlement_verified = true` 才挂单；开赛时间取所有来源中最早的 |
| 报价没处理盘口 | 别人只出 0.30 时你挂 0.45，白送 15¢；还可能吃单 | 防吃单 + 只比别人好一个 tick；计算“别人的最优价”时扣掉自己的单和刚撤掉的影子单（盘口快照有延迟，不扣会来回撤挂） |
| 没有成交后分析 | 看不到被知情资金打 | markout：成交后 2 分钟公允价往哪走，负的就加宽；短时间连续同向成交 → 冷却 |
| `Quote { bid, ask }` | 二元盘的卖单需要持有 A 或买 B | 持有 A 时卖出平仓（释放资金）；否则买 B @ 1−价格；两边都成交 = 锁定价差，无风险 |
| — | 退出时撤单回执又触发重新挂单 | 退出期间只撤不挂（有测试覆盖） |

## 验证情况

| 部分 | 怎么验证的 |
|---|---|
| 去水 5 种方法 | 与 mpmath 40 位精度独立计算对比（单元测试） |
| Predict EIP-712 订单 hash、签名、登录签名 | 与 Python eth-account 逐字节一致（单元测试） |
| Predict 金额计算（3 位 / 5 位有效数字截断、1e18 精度）、合约地址、订单字段 | 照官方 SDK 源码实现（npm `@predictdotfun/sdk` 1.3.8、PyPI `predict-sdk` 0.0.22） |
| Polymarket WS 地址、订阅格式、PING、消息字段 | 照官方 Rust SDK 源码实现（`polymarket_client_sdk_v2` 0.9.2），测试用例与 SDK 同格式 |
| 引擎生命周期（报价 → 成交 → 漂移撤单 → 新锚 → 只减仓 → 截止全撤 → 退出） | 集成测试（模拟盘回放） |

**未验证（需要你确认）：**

- **Predict REST 路径、鉴权流程、响应字段、撤单接口**：开发环境访问不到 dev.predict.fun。全部是配置项，`predict.endpoints_verified = true` 之前 live 模式拒绝启动。
- **The Odds API 响应格式**：按 v4 公开格式实现，开发环境访问不到官方文档。用你的 key 实际请求一次核对。
- **OddsPapi（电竞 API）**：拿不到文档，没有实现。电竞先用手动赔率文件（`odds.toml`）。
- **实盘成交检测**：读链上 ERC-1155 余额变化来推断成交，有几秒延迟。运行期间不要在同一账户手动交易。
- 只支持 EOA 签名（signatureType = 0），不支持 Predict 智能账户。

## 运行测试

```bash
cargo test     # 81 个单元 / 集成测试
cargo clippy --all-targets
```
