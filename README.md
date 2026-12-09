# prematch-mm：体育 / 电竞盘前做市（Rust）

在 Predict.fun 上对“整场胜负”盘双边挂 post-only 限价单。博彩公司赔率（以锐庄为锚）去水后作为公允价，Polymarket 和 Kalshi 同场盘口作实时参考（只做保护性调整和异常校验，见[参考市场与防操纵](#参考市场polymarket--kalshi与防操纵)）；开赛前按倒计时逐级收缩，截止前全撤。

> ⚠️ 这是交易软件，会用真钱下单。上线顺序：`devig` / `quote` 手动核对 → paper 模拟盘 → `--live --dry-run`（签名打码打印）→ 测试网（`chain_id = 97`）→ 主网小仓位。

## 快速开始

```bash
cargo build --release
BIN=./target/release/prematch-mm

# 1) 去水对比（手动从比价网站读数时用）
$BIN devig --odds 4.00,1.22
$BIN devig --book pinnacle=1.24,4.40 --book betfair_ex_eu=1.25,4.50 --book bet365=1.22,4.00

# 2) 单次报价建议（给公允价，或直接给赔率一步算完；会显示每笔挂单锁定多少 USDT）
$BIN quote --fair 0.7933 --tts 3h                       # 也可以写 --fair 79.33%
$BIN quote --book pinnacle=1.24,4.40 --book bet365=1.22,4.00 --tts 3h   # 只有软庄赔率时和引擎一样加宽价差；带 --config 时共识参数用配置里的
$BIN quote --fair 0.7933 --tts 3h --net 200 --best-bid 0.70 --best-ask 0.88

# 3) 模拟盘
cp config/example.toml config.toml        # 填比赛、token；三地结算规则核对后 settlement_verified = true
cp config/odds.example.toml odds.toml     # 电竞没 API 时手动录入赔率（推荐按队名写），保存即生效
$BIN check --config config.toml           # 体检：运行模式、密钥是否设置、链、手动赔率文件、每场数据源和开赛时间（UTC + 北京时间）
$BIN check --config config.toml --fetch   # 再联网（只读）核对 Predict / Polymarket：队名、token、开赛时间、精度费率，给出正确的 token
$BIN check --config config.toml --strict  # 有任何待处理项就返回非 0（上线前脚本卡点）
RUST_LOG=info $BIN run --config config.toml

# 4) 实盘前：只签名、打印请求体（签名打码），不发送；会做只读的市场核对
export PREDICT_API_KEY=...                # 主网每个请求都要 x-api-key
export PREDICT_PRIVATE_KEY=0x...          # 私钥只放环境变量，读取后清零
$BIN run --config config.toml --live --dry-run   # 需要 engine.mode = "live"

# 5) 运维：撤掉配置里市场（含 enabled = false 的）在 Predict 上的所有挂单
$BIN cancel-all --config config.toml                 # 可加 --market <id>（可重复）或 --all-account（整个账户）

# 运维：单场暂停 / 解除（运行中的程序几秒内处理，其他场不受影响）
$BIN halt --config config.toml <市场 id> --reason "核对规则"   # 撤单并熔断（写进状态文件，重启也保持）
$BIN unhalt --config config.toml                     # 列出熔断中的市场
$BIN unhalt --config config.toml <市场 id>           # 解除某场；--all 解除全部

# 6) 找比赛：Polymarket 上未来 48 小时开赛的电竞比赛，按比赛等级筛选，可直接生成配置段
$BIN discover --game cs2,dota2 --max-tier 3
$BIN discover --game dota2 --max-tier 1 --toml >> config.toml
```

退出码：0 正常；1 出错（含实盘启动对账失败）；2 命令行参数错误；10 退出时仍有未确认撤销的挂单（日志会逐张列出市场、交易所订单 id，需人工检查；`cancel-all` 有暂时撤不掉的单时也是 10）。
Ctrl-C 和 SIGTERM（docker stop / systemd）都会触发“全撤后退出”；启动阶段（登录、对账、解析 Polymarket）收到也会立即退出，此时还没挂任何单。

**状态文件**（`[engine] state_file`，或环境变量 `PREMATCH_STATE_FILE`）：记录熔断、持仓现金流（含已实现盈亏、手续费）和漂移基准，重启后恢复——熔断的市场重启后**仍然熔断**，要用 `unhalt` 人工解除；已实现亏损也不会因为重启“回满血”。实盘必须设置（否则拒绝启动），并放在持久卷上；模拟盘 / dry-run 自动改用 `state.paper.json` / `state.dry_run.json`，不会和实盘混在一起。实盘重启时以链上持仓为准：和记录一致就沿用记录；不一致（停机期间遗留挂单成交）就用链上持仓，已实现盈亏沿用记录，减少的持仓按 0 价卖出保守记亏。

配置也可以不用文件：`--config` 可换成环境变量 `PREMATCH_CONFIG`（文件路径），或者把整段配置放进 `PREMATCH_CONFIG_TOML`（两者只能用一个）；`--live` / `--dry-run` 对应 `PREMATCH_LIVE=true` / `PREMATCH_DRY_RUN=true`；`LOG_FORMAT=json` 输出一行一条的 JSON 日志。

## 部署到 Railway

仓库根目录的 `Dockerfile` 会被 Railway 自动识别。**仓库是公开的**：真实配置和密钥只放在 Railway 的变量和卷里，不要提交。

> Railway 已弃用 `railway.toml`（Config as Code）：新服务不能用，老服务 2027-01-01 起也不再读取。所以下面的设置都在控制台和变量里完成。

### 一次性设置

1. **New Project → Deploy from GitHub repo**，选 `7CCCCC21X/Go-to-water`，分支 `claude/cool-pascal-h5do2h`。
2. **先定区域**（服务 Settings → Region）：挂卷之后再换区域要迁移卷、会停机。请确认 Predict.fun 允许从你选的区域访问。
3. **挂卷，挂载路径 `/data`**。这一步不能省：Railway 保证挂了卷的服务不会同时运行两个部署（重新部署时先停旧的、再起新的）。做市程序绝不能两个实例同时挂单。卷里还放手动赔率文件 `/data/odds.toml`。
4. **变量**（Variables）：

| 变量 | 值 | 说明 |
|---|---|---|
| `RAILWAY_DEPLOYMENT_DRAINING_SECONDS` | `30` | **必须设**。Railway 默认 0 秒：发 SIGTERM 后立刻强杀，程序来不及全撤（实盘退出时最多等 15 秒撤单回执） |
| `PREMATCH_CONFIG_TOML` | 整个 config.toml 的内容 | 多行变量：Raw Editor 里直接粘贴，或在输入框里按 Ctrl/Cmd+Enter 换行。手动赔率写 `[manual_odds] path = "/data/odds.toml"` |
| `ODDS_API_KEY` | The Odds API key | 用 The Odds API 时才需要；建议 Seal |
| `PREDICT_API_KEY`、`PREDICT_PRIVATE_KEY` | | 实盘才需要。**务必 Seal**（封存后控制台和 API 都读不到值）。用专门的热钱包，只放需要的资金 |
| `PREMATCH_LIVE` | `true` | 实盘开关。配置里 `engine.mode = "live"` 也要满足，两个都满足才会实盘 |
| `PREMATCH_DRY_RUN` | `true` | 实盘前先只签名、不发送 |
| `PREMATCH_STATE_FILE` | `/data/state.json` | **实盘必须设**（也可以写在配置的 `[engine] state_file`）。熔断和已实现盈亏存在卷上，重新部署后不丢 |
| `DASHBOARD_PASSWORD` | 一串长随机密码（≥ 12 个字符） | 可选：启用网页看板（见下文）。建议 Seal |

5. 重启策略用默认的 On Failure 即可；**不要开 Serverless（App Sleeping）**。
6. **建议关掉自动部署**（服务 Settings 里 GitHub 自动部署点 Disable）：这个分支上的任何推送（包括以后让 Claude 改代码）都会触发重新部署，也就是在你不知情时重启做市程序。要更新时按 Ctrl/Cmd+K → Deploy Latest Commit 手动部署。如果保留自动部署，至少设 Watch Paths（Settings → Build）：`src/**`、`Cargo.toml`、`Cargo.lock`、`Dockerfile`。每次部署 = 程序重启：旧实例全撤退出，新实例实盘先对账再挂单。

7. 要看网页看板：设 `DASHBOARD_PASSWORD`，然后服务 Settings → Networking → **Generate Domain**（Railway 会自动识别程序监听的端口）。

### 部署后要填的配置（`PREMATCH_CONFIG_TOML` 里）

每场比赛一个 `[[markets]]`，至少要填对这些（`prematch-mm check` 会列出还没填的占位符）：

| 字段 | 说明 |
|---|---|
| `id`、`sport`、`schedule`、`start_time`（UTC） | `schedule` 用 `esports` 或 `traditional`（决定开赛前何时收窄、何时只减仓、何时全撤） |
| `outcome_a`、`outcome_b` | A / B 两队。价格一律是 A 胜的概率 |
| `settlement_verified = true` | 只有确认 Predict、Polymarket、博彩公司三边的结算规则一致（整场胜负、弃赛、改期）后才改；否则这场不会挂单 |
| `draw_rule` | 赔率有平局（三路）时必填：`not_a` / `split` / `void` |
| `[markets.predict]` `market_id`、`token_a`、`token_b` | 来自 `GET /v1/markets/{id}` 的 `outcomes[].onChainId`；实盘启动时会再核对一遍，对不上直接拒绝启动 |
| `[markets.polymarket]` `slug`（或 `token_a`） | 同一场比赛的 Polymarket 市场，作实时参考价 |
| 赔率来源（二选一） | 传统体育：`[markets.odds_api]` 的 `sport_key` + `names`（或 `event_id`），并开 `[odds_api] enabled = true`、设 `ODDS_API_KEY`；电竞：手动赔率文件 `/data/odds.toml` |
| `quoter = { base_size = …, max_net_shares = … }` | 可选：这场的每次挂单数量和净仓上限 |

全局只需要看一遍的：`[risk]` 的 `max_event_loss`（单场最坏亏损）和 `max_total_loss`（全部场次合计），以及实盘的 `[engine] mode = "live"`、`[predict] endpoints_verified`（测试网跑通后才改 `true`；测试网用 `base_url = "https://api-testnet.predict.fun"`、`chain_id = 97`）。

### 日常操作

- **更新手动赔率（不重启）**：装好 Railway CLI 并 `railway link` 到这个项目后，运行 `railway volume files upload odds.toml /odds.toml`（卷里的 `/odds.toml` 就是容器里的 `/data/odds.toml`，第一次可以用 `railway volume files list /` 确认）。程序每 2 秒检查一次，文件静止 0.3 秒后才读，不会读到上传了一半的文件。也可以用 `railway volume browse` 在终端里直接编辑。读数时间 `at` 可以写 UTC（`…Z`）或带时区的北京时间（`…+08:00`），请写真实的读数时间。读数不可能晚于写进文件的那一刻：`at` 比文件保存时间晚 10 分钟以内（往后凑了个整）照常生效、按保存时间算；再晚多半是把北京时间写成了 `Z`，整份文件拒收并保留上一版（日志里有一条 warn），改好重新保存才生效——同一份文件过多久、重启多少次都一样拒收。凑整的那条只要不改，重新保存（改别的比赛）不会让它变新；但文件重新保存过、程序又重启的话，那条会按 `at` 算（最多新 10 分钟），所以别凑整。没写 `at` 的条目用文件保存时间；文件的修改时间比服务器时间晚 1 分钟以上（上传工具保留了本机的修改时间、本机的钟快了）时，这些条目没法确定读数时间，会被跳过并提示。
- **改配置**：改 `PREMATCH_CONFIG_TOML` → 部署这次变更 → 程序重启。
- **看日志**：JSON 日志可以按 `@level:error`、`@level:warn`、`@market:<市场 id>` 过滤。每 30 秒每场一条状态行，例如
  `[正常 15h14m] cs2-… MOUZ 公允 0.610 | 实挂 买A 0.580×50 / 卖A 0.650×50(=买B 0.350) | 仓 +0股 MOUZ | 亏 0.00/含挂 29.00 USDT | 估值 +0.00 USDT | 源 锚12s Poly3s 簿1s | 单 簿2/待0/撤0/结0/未0`
  （“实挂”是交易所上真实在簿的单；“源”是赔率锚、Polymarket、Predict 盘口各自多久没更新；“结”= 已撮合、等链上结算的单），以及一条全局行（已承诺最坏亏损、USDT 余额 / 挂单占用 / 可用 / 保留）。JSON 里同样的数据都是独立字段（`anchor_age_s`、`committed_usdt`、`usdt_free`……）。改完手动赔率会立刻打一条“手动赔率生效：公允 旧 → 新，目标 买A … / 卖A …”。报价细节在 debug 级别（`RUST_LOG=info,prematch_mm::engine=debug`）。
- **熔断后解除**：先查清原因（日志里 `熔断` 那条，看板卡片上也有）。确认没问题后二选一：上传一个写着市场 id 的文件 `railway volume files upload unhalt.txt /state.unhalt`（一行一个 id，或写 `all`；对应容器里的 `/data/state.unhalt`），或者 `railway ssh` 进容器运行 `prematch-mm unhalt <市场 id>`。程序几秒内处理并删掉这个文件，日志里出现“已人工解除熔断”。持仓未核实的熔断（无法归因的成交、成交单位对不上、链上余额对不上、拿不到成本，`unhalt` 列表里会标出来）不能在线解除：先重新部署一次（启动时持仓和成本从链上、Predict 重新同步，对上了“未核实”就会消失），核对没问题后再解除。重启时发现持仓和停机前的记录不一样（停机期间遗留挂单成交、手动交易、合并）也会熔断：按链上持仓重建，停机期间的盈亏程序不知道，到 Predict 上核对成交记录后再解除。还有一种不算熔断的停挂：所有参考市场都说“锚差很多”、还没到熔断的 30 秒它们就不可用了（断线、盘口变薄），这场会一直显示“……曾显示锚 … 偏差 …”不挂单，直到有一个已确认的参考价和锚对得上；确认锚没问题也可以用同样的 unhalt 解除。这个状态和熔断一样写进状态文件，重启后保持，`prematch-mm unhalt`（不带 id）会一起列出来。
- **单场暂停**（不影响其他场）：`railway ssh` 进容器运行 `prematch-mm halt <市场 id> --reason "原因"`，或上传 `/state.halt` 文件（每行 `市场 id 原因`）。这场会撤单并熔断，写进状态文件，重启也保持，用上面的 unhalt 恢复。
- **执行通道异常时自动暂停**：拉不到自己的挂单（看不到成交）超过 30 秒，所有市场暂停报价，恢复后自动继续；后台任务异常退出（panic）则熔断所有市场，需要检查日志后重启。各种轮询连续失败会打 warn 日志。
- **halt / unhalt 写给哪个模式**：实盘配置下实盘和 dry-run 都可能在跑（用的是各自的状态文件 `state.json` / `state.dry_run.json`，请求文件同理）。不写 `--mode` 时，`halt` 写给所有已经有状态文件的模式（运行中的那个一定有；没在运行的那个下次启动时也会执行这个暂停），都还没有时看 `PREMATCH_DRY_RUN`；`unhalt` 只写给这个市场确实熔断着的那个模式，两个模式里都熔断着就要求加 `--mode live` 或 `--mode dry_run`，哪里都没熔断就不写。直接上传请求文件时，dry-run 用 `/state.dry_run.halt`、`/state.dry_run.unhalt`。命令行每次写一个新的请求文件（`state.halt.<编号>`），不改已有的文件，几个命令同时运行也不会互相覆盖；同一轮里既有暂停又有解除时，暂停优先。
- **启动时发现遗留挂单**：实盘启动会先撤掉上次留下的挂单，等 15 秒再查一遍（没有遗留挂单也会等 15 秒，让停机前已撮合的成交结算完再读持仓）。还有撤不掉的（撤单返回 401、交易所锁单）就拒绝启动并列出订单 id——带着它们运行的话，成交了没人记账。到 Predict 网页上手动撤掉，或运行 `prematch-mm cancel-all` 确认清空后再启动。
- **紧急停止**：在 Railway 控制台停掉当前部署，程序收到 SIGTERM 会全撤再退出（前提是设了上面的 draining 30 秒）。程序已经没反应时，在本地用同一份配置和密钥运行 `prematch-mm cancel-all`。
- **上线顺序**和本地一样：paper（不设 `PREMATCH_LIVE`）→ dry-run（`PREMATCH_LIVE` + `PREMATCH_DRY_RUN`）→ 测试网 → 主网小仓位。

### 网页看板

程序自带一个**只读**看板（不能下单、撤单、改配置）：总览（已承诺最坏亏损 / 全局上限、估值盈亏、成交、USDT 余额、各状态场数），每场一张卡片（报价中 / 已撤单 / 熔断及原因、阶段和倒计时、我方报价 vs Predict 盘口 vs Polymarket vs 公允价、持仓和两种结果下的盈亏、最坏亏损 / 单场上限、挂单、赔率来源），以及最近成交和最近告警。每 2 秒刷新；手机上也能看；浅色 / 深色主题。

- **启用**：设 `DASHBOARD_PASSWORD`（≥ 12 个字符）。程序监听 `$PORT`（Railway 自动注入；本地默认 8080），打开后浏览器弹窗登录，用户名随意、密码就是这个变量。
- **安全**：看板在公网上，看到密码的人能看到你的持仓和挂单，所以用长随机密码并 Seal；所有页面都要密码（只有 `/healthz` 不要，只回 `ok`）；密码错误会故意延迟；页面禁止被嵌入、不缓存。不想用了就删掉这个变量或删掉 Domain。
- 程序重启或重新部署时，看板会提示“连接中断”并保留最后一份数据（调暗显示），恢复后自动继续。
- 本地：`DASHBOARD_PASSWORD=... prematch-mm run --config config.toml`，打开 http://localhost:8080 。

本地试跑同一个镜像：

```bash
docker build -t prematch-mm .
docker run --rm -p 8080:8080 -v "$PWD/data:/data" -e PREMATCH_CONFIG_TOML="$(cat config.toml)" -e DASHBOARD_PASSWORD=换成你的长密码 prematch-mm
```

## 参考市场（Polymarket / Kalshi）与防操纵

报价的依据是博彩公司赔率（锚）。Polymarket 和 Kalshi 只作**参考**：发现锚过时、发现配错比赛或方向，以及在锚更新之间做小幅保护。有人可能在这两个市场上下单拉抬或打压价格，想把我们的报价带偏，所以程序这样防：

| 防线 | 做法 |
|---|---|
| 不用成交价 | 只读盘口，`last_trade_price` 一类的成交消息完全忽略（一笔小单就能打出任意成交价） |
| 小单推不动 | 参考价是**冲击价**：每侧吃掉前 `impact_notional`（默认 50）USDT 挂单的均价的中点。最前面挂一两股的“尘埃单”几乎没有影响；要推动它，就得真金白银地挂出几十上百 USDT 的单，而这些单随时会被别人成交。判断“太薄 / 太宽”用的深度和价差也按冲击价算：在价差里挂一两股，不能让真实深度落到范围外（参考市场被判成不能用），也不能把很宽的盘口伪装成很窄的 |
| 只做保护性调整 | 默认 `ref_mode = "defensive"`：参考价涨了只抬高我们的卖价，跌了只压低买价。拉抬的人卖不到高价给我们，打压的人买不到低价，最多让我们报得更保守、少成交。`symmetric` 会让买卖价两边一起移、成交更多，但 `check` 会提示风险 |
| 诱导单不算数 | `reference_confirm`（默认 20 秒）窗口内按时长加权的中位数才算“确认价”。漂移基准（锚定时刻的参考价）和 `symmetric` 下的平移都只用确认价；挂一下就撤（不到半个窗口）的单进不去。只有我们亲眼观察到的时间才算：刚连上、断线重连、盘口从太薄恢复之后，要先观察满半个窗口才有确认价，这期间的价格只能让我们更保守（撤单、往保守方向调），不能触发熔断、不能记成或解除“锚存疑”，也不会成为基准。确认价有滞后，所以“锚定时刻的参考价”在锚定后四分之三个窗口才读：赔率和参考市场前后几秒内一起变动（突发消息）不算漂移；参考市场朝着锚靠拢（赔率先动、参考市场跟上来）也不算漂移，只有离锚而去的部分才算 |
| 两个市场互相印证 | 只有一个参考市场和锚差很多（≥ `basis_halt`）→ 忽略它，照常报价；所有参考市场都差很多、并**连续** 30 秒都看到（中间隔了新闻窗口之类没有评估的时段就重新计）→ 才熔断（多半是比赛配错或 A/B 方向反了）。“差多少”比的是参考市场**现在**已确认的价格；已确认的参考市场说差很多时，另一个还没确认的参考市场说对得上不算数——这时不挂单、也不熔断。还没到 30 秒参考市场就不可用了：这场停挂，等一个已确认的参考价和锚对得上（或人工 unhalt）才恢复，不会带着可能配反的锚继续报。`symmetric` 下两个市场方向不一致就不平移 |
| 最坏情况只是暂停 | 任一参考市场相对锚移动 ≥ `drift_cancel`（3¢）→ 撤单等赔率刷新。被人推一下最多让我们暂停报价，不会亏钱 |
| 太薄、太宽、断线的不用 | 较薄一侧不足 `poly_min_depth`（100 USDT）、价差超过 `poly_max_spread`、超过 `poly_max_age` 没有数据或心跳 → 这个参考市场这一刻不参与 |

`prematch-mm check` 会打印当前的参考市场设置，对有风险的设置（`symmetric`、确认窗口太短、调整上限太大、冲击金额太小）给出提示。

**接 Kalshi**：在配置里 `[kalshi] enabled = true`，每场加

```toml
[markets.kalshi]
event = "KXCS2GAME-26DEC081300WBTAVP"   # 事件 ticker；或者写某一队的市场 ticker = "…-VP"
outcome_a_name = "Virtus.pro"            # Kalshi 上 A 队的名字（默认用 outcome_a）
outcome_b_name = "WBT Academy"           # Kalshi 上 B 队的名字（默认用 outcome_b）
```

Kalshi 每场比赛是一个事件，每支队伍一个市场（YES = 该队赢）。程序按队名找出两队的市场（两队的名字都必须对得上，防止填成同一支队伍的另一场比赛；冠军盘之类的多队事件不支持），把两本订单簿合成一本以 A 计价的簿（流动性分散在两个市场里）。两个市场合起来经常会“倒挂”或锁在同一个价（最前面挂着 0.01 张的小单），程序把交叉的部分互相抵掉后再算参考价。电竞在 `KXCS2GAME`、`KXDOTA2GAME`、`KXLOLGAME`、`KXVALORANTGAME`、`KXR6GAME`、`KXCODGAME` 等系列里；有平局市场的事件（足球）只在 `draw_rule = "not_a"` 时可用。只读公开接口，不需要 Kalshi 账户或密钥；不登录的请求按 IP 限流，程序遇到 429 会自动退避。交易状态每 `recheck_every`（默认 10 分钟）复查一轮，每个轮询周期只查一个市场（最多等 4 秒），不耽误拉盘口；某次批量返回里缺了一队的盘口时，这场这一刻没有 Kalshi 参考价（不会只拿一半来合）。`prematch-mm check --fetch` 会联网核对 ticker、队名、是否在交易，并打印当前盘口、参考价，以及这一刻够不够格当参考（较薄一侧 ≥ `poly_min_depth`、价差 ≤ `poly_max_spread`，和 Polymarket 同一个标准）。电竞的 Kalshi 盘口离开赛还早时经常偏薄：2026-12-09 实测三场 Dota 2（开赛前 14–17 小时），±3¢ 内较薄一侧只有 0–83 USDT，都还不够格，这期间这些比赛实际上没有 Kalshi 参考。

## 按比赛等级挑比赛

Polymarket 给每场电竞比赛标了等级：Gamma 接口里事件的 `eventMetadata.leagueTier`，**1 最高、5 最低**，同时有联赛（`league`）、赛季（`serie`）、阶段（`tournament`）。2026-12-07 实测：

| 等级 | 例子 |
|---|---|
| 1 | Dota 2 DreamLeague、Rocket League RLCS |
| 4 | CS2 CCT Europe、ESL Challenger League Europe |
| 5 | CS2 ESEA Advanced、United21、各地区 Challenger / 预选，Valorant VCT 预选 |

等级越高 Poly 上流动性越好（当天中位数：1 级约 $7,950，4 级约 $4,500，5 级约 $1,400）。

**用法**（配置里的 `[selection]`，见 `config/example.toml`）：

- `max_tier = 3`：只做 1–3 级。更低等级的比赛会被排除：已有挂单全撤，之后不挂；看板上显示“⊘ 不做（等级）”和原因。
- `allow_leagues` / `deny_leagues`：按联赛名关键词放行或排除（不分大小写，黑名单优先）。
- `[selection.tier_quoter."N"]`：按等级调报价参数，例如 1 级做大一点、4 级做小一点、价差放宽。优先级：全局 `[quoter]` < 等级 < 这场自己的 `quoter = {...}`。不能改 `tick`。
- `unknown_tier`：拿不到等级时怎么办，默认 `allow`（传统体育没有等级）；设成 `skip` 就只做有等级且符合规则的比赛。
- 单场豁免：`ignore_tier_rules = true`。
- 等级在启动时和每 10 分钟复查 Gamma 时读取，所以这场要配 `[markets.polymarket] slug`（只配 `token_a` 读不到等级）。slug 用整场胜负市场的，就是 `discover` 列出的那个，同一场比赛里还有单图胜负、总局数等市场。

**找比赛**：`prematch-mm discover` 列出 Polymarket 上即将开赛的电竞比赛（开赛时间、游戏、等级、流动性、对阵、联赛、slug），可按 `--game`、`--max-tier`、`--hours`、`--min-liquidity` 筛选；`--toml` 直接输出 `[[markets]]` 配置段（已在配置里的跳过）。生成的配置段里结算规则一律标为未核对，Predict 的 `market_id` / token 要自己填，核对后再启用。

> `leagueTier` 不在 Polymarket 官方 SDK 的数据模型里，是从实际返回里读到的字段。如果 Polymarket 以后改了它，等级会变成“未知”，按 `unknown_tier` 处理（默认照做；设成 `skip` 就会全部停做，更保守）。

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
| P3 | CLI、资源、依赖 | 未撤订单逐张打印 + 专用退出码（现为 10）；状态行区分挂单状态；`cancel-all` 命令；参数校验；定时器 `Skip`；已开赛市场停止轮询（赔率开赛即停，Predict 开赛 1 小时后停）；重复参考价不占内存；reqwest gzip；tokio 精简 feature；salt 用系统随机数；私钥读后清零；数量被截断时拒单；修复 700 股以上订单金额 u128 溢出 |

审计报告中与官方文档不符、因此没有照做的两点：Predict 挂单方（maker）不收手续费（`makerFeeBps` 恒为 0），所以模拟盘和成交回报对 post-only 单记 0 手续费；The Odds API 额度官方说明是每月 1 日重置（扣费日跟订阅日走，但额度不是）。

### 代码复查（2026-12-09）

审计修复完成后，又对全部修复代码做了几轮逐行复查，查出的问题都已修掉并配了测试（每条都做过反向验证：把修复临时撤掉，对应的测试会失败）。影响行为的主要几条：

| 部分 | 问题 | 现在 |
|---|---|---|
| 下单与风控 | 开了 `allow_sell_inventory`、USDT 又不够时，卖出持仓的单刚挂上就被判成“超额”撤掉，撤完又挂，循环不停 | 可卖持仓按总持仓算，不扣自己那张卖单 |
| | USDT 不够的旧买单因为“改成卖出持仓也挂得下”被留在簿上；一侧改成卖出持仓后，另一侧把整份 USDT 用掉，旧买单还占着钱 | 旧单按它自己的执行方式核对；两侧实际占用合起来放不下就撤 |
| | 刚撤掉的单在 20 秒结算宽限期内仍可能成交，同侧马上再挂满，两张都成交会超过单场上限或减仓减过头 | 这部分按“已成交”从同侧的亏损额度、净仓余量、减仓量里扣掉（刚撤完单的 20 秒内，补挂的单可能小一些） |
| | `initial_position` 的成本被显示成“已实现亏损” | 记成持仓成本，已实现盈亏从 0 起算 |
| 交易所对接 | 全撤时正好有查询在途的单不会被撤；下单结果未知时，两次超时后的一个 404 就当成没下成而重挂；已结束的单一次 404 就不再看，漏记撤单前的成交 | 先标记撤单再等查询回来；要连续几次明确的 404 才算数 |
| | 运行中批量撤单占着撤单名额等限流；启动清残单时撤单返回 401 的单被当成撤掉了 | 每个请求只在发出时占名额；启动清完再查一遍，还有残单就拒绝启动 |
| 参考市场 | 参考市场断线期间赔率变了，恢复后拿断线前的旧价当基准，算出一大笔并不存在的偏差，白白撤单甚至熔断 | 历史里记下“没有数据”的时段；断线超过 `poly_max_age` 的，基准用恢复后确认的价格 |
| | 所有参考市场都说锚差很多，还没到熔断的 30 秒它们就不可用了 → 带着可能配反的锚继续报价 | 停挂，直到已确认的参考价和锚对得上，或人工 unhalt |
| | Kalshi 每 10 分钟复查交易状态时停止拉盘口（比赛多、被限流时超过一分钟，参考价集体过期）；批量返回里缺一队的盘口时只拿另一队的一半合成 | 每个轮询周期只查一个市场；缺盘口时这一刻没有 Kalshi 参考价 |
| 定价 | 同一交易所的两个站点交替刷新时，代表来回换，赔率指纹跟着变，漂移基准被反复重置 | 差不多一样新、价格也差不多（0.5¢ 以内）时固定取一个；价格差得多时用最新的；指纹按组算（升级后第一次会重新定一次基准） |
| | 十几家软庄各占百分之几、大半早就不更新时，锚的时间仍取最新的一条 | 按权重从旧到新累计到四分之一的那条算 |
| 数据源 | 手动赔率的 `at` 写晚了一两分钟（凑整）→ 整份拒收，而且文件没再变就再也不读；时区写错（晚 8 小时）的文件，等那个时间过去后重启就被当成刚读的 | 和文件保存时间比：晚 10 分钟以内照常生效、按保存时间算；更晚的不管什么时候读都拒收；重新保存不会让没改的条目变新；文件修改时间在未来时，没写 `at` 的条目跳过 |
| | 某个 sport 的提前刷新请求卡住时，别的 sport 的请求最多晚 60 秒才被看到 | 已开赛的不再记；新的请求随时能叫醒轮询 |
| | `[markets.polymarket]` 里留着占位符 `token_a` 时，拿占位符去订阅行情，填好的 slug 没用上 | 占位符、格式不对的 token 按没填算，改用 slug |
| 命令行与状态 | `quote --book` 只给软庄赔率时，价差比引擎算的窄 1¢ | 和引擎一样加宽；带 `--config` 时共识参数也用配置里的 |
| | `halt` / `unhalt` 只看命令行所在 shell 的 `PREMATCH_DRY_RUN`，和运行中的程序不一样时请求写错了文件，暂停没生效 | 按哪个模式有状态文件、市场在哪个模式里熔断着来定；解除不明确时要求 `--mode` |
| | “锚存疑”不写进状态文件，一重启就带着可能配反的锚恢复报价 | 写进状态文件，重启后保持，`unhalt` 能列出、能解除 |
| 重启 | 恢复的漂移基准被当成一直有效：停机期间赔率变了，新锚就和停机前的旧价比，算出假偏差，可能熔断 | 恢复的基准之后记成“没有数据”，新锚的时刻落在停机期间时用重启后确认的价格 |
| 交易所对接 | 撤单成功前查不到过一两次的单，撤单后再来一两次 404 就不再看，撤单前的成交记不上 | 撤单成功后重新计数 |
| | 容器在 dry-run 下运行时，`halt` / `unhalt` 写到了实盘的请求文件里，没人处理；引擎读请求文件的同时命令行又写入，新请求被一起删掉 | 跟着 `PREMATCH_DRY_RUN` 走；先改名认领再读 |
| | `discover --toml`：比赛标题里带换行时，后半截变成配置里的一行正文 | 标题、联赛名只写成一行 |

## 验证情况

| 部分 | 怎么验证的 |
|---|---|
| Predict REST：路径、请求体（含 `isPostOnly`/`selfTradePrevention`、十进制字符串字段）、201/撤单/查单响应、错误格式、限流头、JWT 流程与 24 小时有效期、市场字段、下单规则 | 对照官方文档 dev.predict.fun（含 OpenAPI 定义），2026-12-05 |
| EIP-712 订单 hash、签名、登录签名 | 与 Python eth-account 逐字节一致（单元测试） |
| 金额计算 | 照官方 SDK；大数量与 Python 大整数结果一致（单元测试） |
| The Odds API：`x-api-key` 头、盘口级 `last_update` 含义、`/v4/sports` 不计额度、错误码、额度重置 | 对照官方文档 the-odds-api.com |
| Polymarket WS / Gamma | 照官方 Rust SDK（`polymarket_client_sdk_v2` 0.9.2）源码 |
| Kalshi | 对照官方文档 docs.kalshi.com，并用真实接口核对（2026-12-08）：事件 / 市场结构、`orderbook_fp` 只给两边买单、未知 ticker 404 / 空簿、批量订单簿、限流；实际跑一场 CS2 比赛，两队市场合并后的盘口和参考价进入引擎和看板。2026-12-09 改完轮询后再用三场 Dota 2 比赛实跑：状态复查连续进行的 80 秒里，三场的 Kalshi 数据始终只有 0–2 秒的延迟 |
| 防操纵 | 单元测试：尘埃单不改变参考价和报价、挂一下就撤的诱导单不会成为漂移基准（关掉确认窗口时会，作对照）、拉抬只抬卖价不抬买价、一个参考市场被推开时被忽略、两边都偏离要持续 30 秒才熔断、成交消息不影响盘口 |
| 审计里的场景（10 场全局上限、只减仓旧单、开赛提前、停更赔率、超时未知、撤单部分拒绝、批量 401（本地模拟服务器）、异步取消、链上守卫、模拟盘重复吃单、重启后熔断/已实现盈亏/漂移基准恢复、坏锚与锚分歧、幽灵庄家、跨月额度、WS 未来时间戳……） | 单元/集成测试，共 270 个 |
| 比赛等级 / discover | 2026-12-07 用 Polymarket Gamma 真实数据核对：电竞事件都带 `eventMetadata.leagueTier`（未来 48 小时 66 场全有），按 slug 查市场的返回里也有；实盘程序跑两场真实比赛，1 级参与、4 级按 `max_tier = 3` 被排除；`discover --toml` 生成的配置能通过校验 |
| 网页看板 | 单元测试（密码校验、每个路径都要密码、安全头、HTTP 端到端、快照内容、告警合并）；浏览器实测桌面 / 手机 / 深色三种布局、严格 CSP 下无报错、停掉程序后显示“连接中断” |
| 容器镜像 | 本地 Docker 构建并运行：配置来自 `PREMATCH_CONFIG_TOML`、赔率文件在挂载的 `/data`、运行中更新赔率生效、JSON 日志、程序为 PID 1、SIGTERM 全撤后退出码 0 |

**仍需你确认：**

- 实盘从没连过真实的 Predict（开发环境网络受限）。先在测试网（`base_url = https://api-testnet.predict.fun`、`chain_id = 97`）完整跑一轮：下单 → 撤单 → 成交 → 重启对账，再把 `endpoints_verified` 改为 true。
- OddsPapi（电竞赔率 API）没有实现。电竞先用手动赔率文件。
- 只支持 EOA 私钥签名，不支持 Predict 智能账户。
- 实时成交通知用的是 REST 轮询（默认 2 秒），没接 WebSocket `predictWalletEvents`；成交在链上结算后才可见，会有几秒延迟。
- 运行期间不要在同一账户手动交易、合并或赎回这些市场（链上守卫会熔断）。
- Predict 订单 `amount` / `amountFilled` 的单位（买单是股数还是 USDT）没有在真实环境验证过：程序会按下单时的股数和金额自动识别，两种都对不上就熔断该市场。测试网上请各下一笔买单和卖单确认。
- 刚撤掉、仍可能成交的单（20 秒结算宽限期内）只占用亏损额度、净仓余量和减仓量，不预留 USDT 和可卖持仓：USDT 很紧时，紧接着补挂的单在那笔迟到的成交结算后可能资金不足、被交易所拒掉（不会超出风控上限）。
- 事件队列仍是无界通道（没有背压）；行情洪峰下靠“定时器优先”保证维护任务不被饿死。
- 审计里两条 P3 建议没做：签名用的 nonce 取配置 `predict.nonce`（默认 0），启动时不去链上读 `nonces(maker)` 核对，账户在链上提升过 nonce 的话要手动改，否则新单全部被拒（日志可见原因）；非锚公司整体偏离锚（可能说明锚本身滞后）时只把它们排除出定价，没有单独告警。

## 运行测试

```bash
cargo test                                   # 270 个单元 / 集成测试
cargo clippy --all-targets -- -D warnings
```
