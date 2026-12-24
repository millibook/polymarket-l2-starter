# Polymarket L2 微观结构与历史样本底座

只看成交表，看不到挂单簿被吃穿的深度、动态吃单手续费和 60 秒 TWAP 尾盘反转。本仓库自带 `2026-12-18 UTC` 真实数据，免注册、免密钥，克隆后直接重放连续三场 BTC 5m 毫秒订单簿、验算全天 288 场结算边界，并观察链上交割后的盘口报价漂移。

[![CI](https://github.com/millibook/polymarket-l2-starter/actions/workflows/ci.yml/badge.svg)](https://github.com/millibook/polymarket-l2-starter/actions/workflows/ci.yml)
[![Actively Maintained](https://img.shields.io/badge/status-持续活跃维护-0f766e.svg)](https://github.com/millibook/polymarket-l2-starter/issues)
[![Parquet v2.0](https://img.shields.io/badge/schema-Parquet%20v2.0-334155.svg)](DATA.md)
[![License: MIT](https://img.shields.io/badge/license-MIT%20(代码)-64748b.svg)](LICENSE)

[English](README.md) · [数据说明](DATA.md) · [常见问题](FAQ.zh-CN.md) · [回测排雷 CLI](https://github.com/millibook/polymarket-checks) · [交互文档](https://millibook.com/docs#agent) · [数据覆盖](https://millibook.com/quality)

## 10 秒本地复现

需要 Python 3.11+。样本已内置在 `data/canon/`，无需另行下载。

```sh
python3 -m venv .venv && . .venv/bin/activate && python3 -m pip install -r requirements.txt
python3 examples/06_latency_and_fee_reality_check.py
python3 examples/07_twap_vs_spot_settlement_flips.py
python3 examples/08_smart_money_copy_slippage.py
```

## 三个实测对照实验

### 1. 执行损耗实测：毫秒 L2 深度穿透、延迟与动态手续费

![延迟、L2 深度穿透与动态手续费实测](assets/06_latency_fee_reality.svg)

以公开基线规则做对照：Binance 1s 现货涨跌突破阈值时按 `cex.recv_ts_ns` 到达时刻触发（不含任何私有参数）。统一对比同一批信号在最近成交价、真实盘口价差、`$500` 逐档穿透与动态 Taker 费率（`0.05 * p * (1 - p)`，按 5 位小数舍入，`p=0.50` 时每股 `1.25¢`）下的结果：

- **毫秒 L2 重放（连续 3 场共 2,110,904 条 `book_deltas`，`|ret_1s| >= 1.5 bps`，触发 37 笔 → 全档期配对可比 `n = 21`）**：同分母末笔成交价（`<= sig_ns` 无费）`+10s` 中价净值为 **`+2.24¢/股`**。切到真实挂单并扣费后，L1 卖一从 `0ms` 的 **`+1.15¢`** 降至 `100ms` **`+0.71¢`**、`205ms` **`+0.45¢`**、`1000ms` **`-1.19¢`**；按 **`$500`** 逐档穿透卖盘在 `0ms` 即为 **`-0.12¢`**，`100ms` 为 **`-0.64¢`**，`205ms` 为 **`-0.86¢`**，`1000ms` 为 **`-1.65¢`**。
- **全天 288 场秒级桶拆解（630,433 笔成交、172,800 行秒级快照，`|ret_1s| >= 4.0 bps`，仅用信号前 `ts_s − 1` 已完成桶预筛 → `n = 289/725`）**：`+10s` 净值从 **`+4.93¢`**（成交表无费）→ **`+1.42¢`**（当秒桶末卖一）→ **`+0.45¢`**（扣动态费率）→ **`-0.75¢`**（`$500` 深度扣费）→ **`-1.25¢`**（`~+1s` 后一桶 `$500` 扣费，交易所时间中位偏移 `+994ms`）。持有至结算从 **`+3.78¢`** 降至 **`-2.41¢/股`**。

`book_snapshots_1s[ts_s]` 记录的是 `[ts_s, ts_s + 1s)` 桶末状态，1 秒快照无法验证 `+100ms` 或 `+205ms` 的成交可行性。单日样本仅含 3 场预热 L2 切片（`n = 21`），跨月毫秒级 `book_deltas` 由 **Millibook Pro** 提供。

### 2. 尾盘最后 60 秒：现货收盘价与 Chainlink 60s TWAP 结算反转

![现货收盘价与 Chainlink 60s TWAP 结算反转实测](assets/07_twap_vs_spot_flips.svg)

BTC 5m 合约于 `2026-08-07` 由 Chainlink 瞬时现价改为 30 秒 TWAP，`2026-08-14 00:00 UTC` 起改为 60 秒 TWAP。在 `2026-12-18 UTC` 全天 287 场可对齐收盘的 BTC 5m 中（第 288 场于次日零点收盘，按实留空）：

- **结算反转比例**：`close_spot >= price_to_beat` 与官方结算方向相反共 **`23/287` 场（`8.01%`）**；若误拿 `open_spot` 与 `close_spot` 对比，不一致升至 **`37/287` 场（`12.89%`）**。
- **窄幅局集中度**：收盘现价距 `price_to_beat` `<= 5 bps` 时，**`20/63` 场（`31.7%`）** 反转（`0–2 bps` 为 **`38.5%`**，`10/26`；`2–5 bps` 为 **`27.0%`**，`10/37`）；超过 `20 bps` 时为 **`0.0%`**（`0/86`）。
- **已观测窗口追踪（严格 `oracle.recv_ts_ns <= T − k`）**：到 `T−15s` 时（物理已收到窗口内 `44–45` 秒观测），仅看当前现价的方向吻合率为 **`94.77%`**，用已观测现价平推剩余秒数的估计值达 **`98.95%`**（同刻原生推送 `twap_60s` 为 `98.26%`）；到 `T−5s`（已收到 `53–55` 秒）现价为 **`93.38%`**，窗口平推为 **`99.30%`**。

### 3. 链上交割时滞与事后盘口报价漂移观察

![链上交割时滞与事后盘口报价漂移观察](assets/08_smart_money_copy_slippage.svg)

基于五大赛道分层抽样的 5,000 笔脱敏 `wallet_fills` 样本（每赛道各 1,000 笔，共 `4,982` 个不同交易摘要、`1,282` 个哈希别名），通过 `condition_or_series_id` 关联 BTC 5m `markets` 与秒级最优买卖价（关联 `462` 笔，跨全部出块后时点配对完整 `401` 笔）：

- **样本内双边特征**：样本内 **`14.4%`**（`185/1,282`）的别名在同市场呈现双方向或双结果交易，占样本行数的 **`54.6%`**（`2,728/5,000`；分层抽样比例不代表全市场占比）。
- **真实交易所时间偏移**：按实际 `(book.exchange_ts_ms − fill.exchange_ts_ms)` 对齐，`|fill − book mid|` 中位数在 `-1.00s` 与 `0.00s` 均为 **`0.50¢`**，到出块后 `+1.00s / +2.00s / +3.00s / +5.00s` 依次扩大为 **`1.50¢ / 2.05¢ / 2.50¢ / 3.50¢`**。
- **事后交割结果 vs 出块后秒级 BBO 扣费对照（配对 `n = 401`）**：全部配对交割自身原始结算均值为 **`+1.26¢/股`**，按出块后 `~+1.0s` 盘口对手价并扣除动态 Taker 费后为 **`-0.29¢`**（`~+2.0s` 为 `-0.45¢`）；样本内双边别名（`n = 164`）从原始 **`+2.38¢`** 变为 `~+1.0s` **`+0.18¢`**、`~+2.0s` **`-0.11¢`**；单边别名（`n = 237`）从原始 **`+0.48¢`** 变为 `~+1.0s` **`-0.61¢`**、`~+2.0s` **`-0.68¢`**。

事后别名分组不代表真实 Maker/Taker 撮合身份或挂单队列可成交量。跨月未打码真实 `0x` 地址交割归档由 **Millibook Pro** 提供。

## 全部 8 个实证脚本

```sh
python3 examples/01_reconstruct_l2_book.py
python3 examples/02_depth_and_spread_profile.py
python3 examples/03_duckdb_settlement_join.py
python3 examples/04_wallet_activity.py
python3 examples/05_preopen_replay.py
```

| 脚本 | 验证内容 |
|---|---|
| `01_reconstruct_l2_book.py` | 三场 BTC 5m 含 `T−180s` 预热共 2,110,904 条事件严格回放；前值零冲突、原生序号零跳号。 |
| `02_depth_and_spread_profile.py` | 双侧可用秒数/总秒数、点差分位数（¢）与挂单份数统计。 |
| `03_duckdb_settlement_join.py` | 288 场 BTC 5m 与 Chainlink 60s TWAP 同秒边界关联（288 开盘 / 287 收盘）。 |
| `04_wallet_activity.py` | 按赛道和脱敏别名聚合 21 列分层 `wallet_fills` 样本。 |
| `05_preopen_replay.py` | 24 场 BTC/ETH 5m 从原生 `T−100s` 锚点推进至 `T−1s`，逐秒核对前十档。 |
| `06_latency_and_fee_reality_check.py` | 同分母毫秒 L2 延迟损耗（`0–1000ms`）、`$500` 深度穿透与全天秒级桶扣费拆解（加 `--svg` 生成图）。 |
| `07_twap_vs_spot_settlement_flips.py` | 现货收盘与 60s TWAP 偏离分桶反转率及已观测窗口方向吻合率（加 `--svg` 生成图）。 |
| `08_smart_money_copy_slippage.py` | 链上出块时间偏移曲线与出块后秒级盘口报价扣费对照（加 `--svg` 生成图）。 |

## 五个独立免注册样本包

每包解压后均可单独运行，官网与 GitHub Releases 提供完全一致的字节文件。

| 免注册下载 | `2026-12-18 UTC` 内容 | 大小 |
|---|---|---|
| [lite](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-lite-btc5m-1c2846b71972-20261218.zip) | 全天 288 场 BTC 5m、成交、秒级盘口、Chainlink 与当日 CEX 对齐参考切片 | 58.60 MiB |
| [pro](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-pro-btc5m-5874f531ef74-20261218.zip) | 连续 3 场 BTC 5m（`21:30–21:45`）毫秒盘口、盘前预热、901 秒预言机与离线 `start.html` | 26.70 MiB |
| [smart_money](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-smart-money-f6b1825d51d8-20261218.zip) | 五大赛道分层共 5,000 笔脱敏钱包交割（21 列） | 2.94 MiB |
| [preopen](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-preopen-btc-eth-5m-dbd0252f9549-20261218.zip) | 24 场 BTC/ETH 5m（`21:00–22:00`）原生盘前四表 | 20.69 MiB |
| [all](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-all-domains-sample-0acc66360ead-20261218.zip) | 以上全部内容加 BTC 阶梯与 FED 切片，共 21 份 Parquet | 92.93 MiB |

[核对 SHA-256](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/SHA256SUMS.txt) · [samples.json](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/samples.json)

```sh
python3 cli/try_free_sample.py --pack pro --extract preview
python3 cli/try_free_sample.py --pack all --extract research
```

`quick` 为 `pro` 兼容别名。解压 `pro` 或 `all` 后双击 `start.html` 即可离线回放，可通过 `--source direct` 或 `--source github` 单选渠道。秒级桶时钟语义、520 条锚点前记录与 1,934 条可逆修正对照表 `data/level_changes.csv` 详见 [DATA.md](DATA.md)。

## 从 1 天样本扩展到全量历史归档

所有脚本直接读取 `data/canon/`。扩到跨月历史无需改分析代码，用 `cli/quant_sync.py` 拉取正式分区即可。各表最早归档始于 `2026-03-10`（`markets`、`book_snapshots_1s`、`trades`、`oracle_prices`；`wallet_fills` 始于 `2026-04-13`，`book_deltas` 始于 `2026-04-21`，连续录制基线 `2026-05-01`；官方逐秒原生 `twap_60s` 广播始于 `2026-09-09 13:46 UTC`，附赠跨所对齐表 `cex_leadlag_dvol` 始于 `2026-12-09`，具体范围见 [数据覆盖](https://millibook.com/quality)）。全系套餐均为首购直开所含各表起点以来全量历史 + 30 天每日更新 + 14 天补下载（2 并发 IP）；首购满 44 天后连续续期享低价并覆盖过去 60 天热数据回补 + 未来 30 天每日更新。

| 套餐 | 首购 | 续期 / 30 天 | 包含数据 |
|---|---|---|---|
| **Polymarket Lite** | **`$29`** | `$22` | 1s 秒级盘口快照（`book_snapshots_1s`）、逐笔成交（`trades`）、市场与结算元数据（`markets`）及 Chainlink `oracle_prices`。 |
| **Polymarket Pro**（推荐） | **`$79`** | `$45` | 含 Lite 全部 + 毫秒级 L2 订单簿增量（`book_deltas`）+ 未打码真实 `0x` 钱包交割（`wallet_fills`）+ 盘前深度（`preopen`）+ 附赠 CEX/Deribit DVOL 对齐表（`2026-12-09` 起）+ 价格阶梯/宏观/美股黄金全板块。 |
| **Predict.fun Lite** | **`$19`** | `$15` | 秒级盘口快照、逐笔成交、市场元数据与结算参考。 |
| **Predict.fun Pro** | **`$49`** | `$29` | 含 Lite 全部 + 毫秒级 L2 `book_deltas` 与跨所参考数据。 |

- **GitHub 专属 9 折（`GITHUB90`，点击自动记忆 7 天免输码）：** [millibook.com/pricing?ref=GITHUB90](https://millibook.com/pricing?ref=GITHUB90)
- **官方 Telegram 社群（领首单 85 折码 `MBTG85`，Polymarket Pro 实付 `$67.15`）：** [t.me/millibook_data](https://t.me/millibook_data)

### 在独立私有目录同步

复制 `cli/`、`examples/` 和 `requirements.txt` 到单独的私有目录，只在终端隐藏提示里输入访问密钥：

```sh
python3 cli/quant_sync.py --save-key --status
python3 cli/quant_sync.py --out ./data --verify-sha256
python3 examples/06_latency_and_fee_reality_check.py
```

`--status` 仅查状态不激活新密钥。严禁提交或公开访问密钥、签名链接与授权数据文件。

### 持续维护说明与配套核验工具

- **不改分析代码直接核验你的回测成交表：** [`millibook/polymarket-checks`](https://github.com/millibook/polymarket-checks)（零依赖命令行、Python 标准库函数、`<500` Token Agent Skill 及 44 条跨语言标准测试题库）。
- **持续活跃维护：** 数据字典、费率档位与结算切点均随 Polymarket 线上协议实时同步维护；遇到任何字段疑问或边界问题，欢迎直接提 [GitHub Issue](https://github.com/millibook/polymarket-l2-starter/issues)，我们会及时跟进处理。

[中文 Skill](.agents/skills/millibook-polymarket-data/SKILL.zh-CN.md) · [注意事项与 FAQ](FAQ.zh-CN.md) · [模型参考](llms.txt) · [HTTP API](https://millibook.com/docs#api) · [数据说明](DATA.md) · [代码 MIT 协议](LICENSE)
