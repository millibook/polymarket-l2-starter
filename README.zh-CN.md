# Polymarket L2 微观结构与历史样本底座

[English](README.md) · [数据说明](DATA.md) · [常见问题](FAQ.zh-CN.md) · [回测核验工具](https://github.com/millibook/polymarket-checks) · [3 天 HF 基准集](https://huggingface.co/datasets/millibook/polymarket-btc-5m-l2-3d) · [数据覆盖](https://millibook.com/quality)

单看逐笔成交表，看不到挂单簿被吃穿的深度、动态吃单手续费和 60 秒 TWAP 尾盘反转。本仓库内置 2026 年 12 月 18 日 UTC 真实 Parquet 样本，无需注册或申请密钥，克隆后即可在本地重放连续 3 场 BTC 5 分钟毫秒级订单簿、核对全天 288 场结算边界，并观察链上交割后的盘口报价漂移。

[![CI](https://github.com/millibook/polymarket-l2-starter/actions/workflows/ci.yml/badge.svg)](https://github.com/millibook/polymarket-l2-starter/actions/workflows/ci.yml)
[![Parquet v2.0](https://img.shields.io/badge/schema-Parquet%20v2.0-334155.svg)](DATA.md)
[![License: MIT](https://img.shields.io/badge/license-MIT-475569.svg)](LICENSE)

## 本地复现

需要 Python 3.11+。样本分区已随仓库放在 `data/canon/` 目录下，无需额外下载：

```sh
python3 -m venv .venv && . .venv/bin/activate && python3 -m pip install -r requirements.txt
python3 examples/06_latency_and_fee_reality_check.py
python3 examples/07_twap_vs_spot_settlement_flips.py
python3 examples/08_smart_money_copy_slippage.py
```

## 三组实测对照

### 1. 毫秒级盘口深度、到达延迟与动态手续费

![延迟、L2 深度穿透与动态手续费实测](assets/06_latency_fee_reality.svg)

测试采用公开的简单基线：币安 1 秒现货涨跌幅突破阈值时，按 `cex.recv_ts_ns` 物理到达时刻触发买入，不含任何私有参数。同一批触发时点，分别对比最近成交价、真实卖一报价、500 美元逐档吃盘以及动态吃单费率 `0.05 * p * (1 - p)` 下的 10 秒后中间价变化：

- **毫秒级订单簿回放**：连续 3 场共 2,110,904 条 `book_deltas`，按双向绝对涨跌幅门槛 1.5 个基点（3 秒冷却）触发 37 次，跨全部延迟档位配对完整的样本共 21 笔（15 笔缺完整入场深度，1 笔缺 10 秒后盘口）。脚本对各延迟切片独立查盘口，未在 06 内执行序号校验或跨单自耗尽（严格序号回放见 01，完整自耗尽与按时间推进见 `polymarket-checks`）。按触发前最近成交价且不扣费计算，10 秒后平均账面变化为每股 +2.24 美分。改按真实卖一报价并扣费后，0 毫秒为 +1.15 美分，100 毫秒降至 +0.71 美分，205 毫秒降至 +0.45 美分，1000 毫秒跌至 -1.19 美分。若按 500 美元吃穿多档卖盘并扣费，0 毫秒即变为 -0.12 美分，205 毫秒为 -0.86 美分，1000 毫秒扩大到 -1.65 美分。
- **全天 288 场秒级快照对照**：全天共 630,433 笔成交与 172,800 行秒级快照。严格只用触发前一秒已走完的 `ts_s - 1` 盘口做预筛，在 4.0 个基点门槛下配对可比样本为 289 笔。10 秒后中间价账面变化从最近成交价无费的 +4.93 美分，依次降到当秒桶末卖一的 +1.42 美分、扣动态费后的 +0.45 美分、吃 500 美元深度扣费后的 -0.75 美分，再到下一秒时间桶的 -1.25 美分。若持有至终盘结算，每股收益从 +3.78 美分变为 -2.41 美分。

`book_snapshots_1s` 按整秒 `ts_s` 记录该秒结束时的盘口，无法还原 100 毫秒或 205 毫秒的真实成交深度。单日公开样本包含 3 场预热毫秒级切片，跨月连续 `book_deltas` 归档在 Millibook Pro 中提供。

### 2. 收盘现价与 Chainlink 60 秒 TWAP 结算反转

![现货收盘价与 Chainlink 60s TWAP 结算反转实测](assets/07_twap_vs_spot_flips.svg)

BTC 5 分钟合约在 2026 年 8 月 7 日从 Chainlink 瞬时现价改为 30 秒 TWAP，8 月 14 日零点起改为 60 秒 TWAP。在 2026 年 12 月 18 日全天 287 场可对齐收盘的场次里，第 288 场跨次日零点收盘按实留空：

- **全天反转场次**：收盘现价 `close_spot >= price_to_beat` 与官方结算结果相反的有 23 场，占 8.01%。如果误拿开盘现价 `open_spot` 与收盘现价对比，方向不一致会升至 37 场，占 12.89%。
- **窄幅局集中度（事后分组）**：按最终收盘价距 `price_to_beat` 分桶，不足 5 个基点的 63 场里有 20 场反转，占 31.7%；其中 0 到 2 个基点区间为 38.5%，2 到 5 个基点区间为 27.0%，超过 20 个基点的 86 场里反转数为 0。[Hugging Face 3 天基准集](https://huggingface.co/datasets/millibook/polymarket-btc-5m-l2-3d)（12 月 21 至 23 日 UTC）独立复算结果同样一致：863 场中 69 场分歧（8.00%），5 个基点内 248 场中 64 场分歧（25.81%）。
- **尾盘已观测窗口**：严卡 `oracle.recv_ts_ns` 物理接收时间，在距收盘还剩 15 秒时，系统已收到窗口内 44 到 45 秒的真实报价，单看此刻现价与最终结果的一致率为 94.77%，按已收到秒数平推剩余 15 秒为 98.95%，前一完整秒桶（`ts_s - 1`，按交易所秒桶而非物理接收证明）的市场盘口中间价方向已达 99.30%。

### 3. 链上交割出块时滞与事后盘口偏移

![链上交割时滞与事后盘口报价漂移观察](assets/08_smart_money_copy_slippage.svg)

样本从五大赛道各分层抽取 1,000 笔脱敏 `wallet_fills` 记录，共 5,000 笔交割、4,982 个交易哈希和 1,282 个哈希别名，通过 `condition_or_series_id` 关联到 BTC 5 分钟市场与秒级最优买卖价，配对完整样本共 401 笔：

- **样本内双边行为**：1,282 个脱敏别名里有 185 个满足 `two_sided_profile` 条件（同市场双方向或双结果成交，或总成交至少 5 笔且少数侧占比不低于 25%），占别名数的 14.4%、样本行数的 54.6%；仅按同市场双边统计为 167 个。由于样本采用五赛道等量分层抽样，该比例仅描述样本结构，不能外推为全站占比。
- **入库时滞与出块时间偏移**：本样本 `wallet_fills.recv_ts_ns` 比 `exchange_ts_ms` 固定晚约 180 秒（HF 3 天中位约 147 至 157 秒），仅用于观察出块后盘口报价漂移，不能当作 1 秒实时跟随执行。按 `book.exchange_ts_ms - fill.exchange_ts_ms` 对齐，交割价与盘口中间价的绝对偏差中位数在 -1 秒与 0 秒均为 0.50 美分，到出块后 1、2、3、5 秒依次扩大到 1.50、2.05、2.50 和 3.50 美分（图表展示 +1 秒与 +3 秒，正文并列 +1 秒与 +2 秒）。
- **出块后秒级盘口扣费对照**：401 笔配对交割（含 102 笔 `SELL` 记录）按自身原始成交价持有至结算的平均账面变化为每股 +1.26 美分（未扣除原始交易手续费）；若按出块后约 1 秒的盘口对手价执行并扣动态吃单费，结果为 -0.29 美分，出块后约 2 秒为 -0.45 美分。

事后按全天记录划分的别名特征不代表当时的真实挂单角色，也无法证明挂单队列能否排到成交。未脱敏的跨月真实 `0x` 地址交割归档在 Millibook Pro 中提供。

## 八个可运行脚本

```sh
python3 examples/01_reconstruct_l2_book.py
python3 examples/02_depth_and_spread_profile.py
python3 examples/03_duckdb_settlement_join.py
python3 examples/04_wallet_activity.py
python3 examples/05_preopen_replay.py
```

| 脚本 | 验证内容 |
|---|---|
| `01_reconstruct_l2_book.py` | 回放连续 3 场含盘前 180 秒预热共 2,110,904 条事件，核对前值一致与原生序号连续。 |
| `02_depth_and_spread_profile.py` | 统计双侧报价可用秒数、买卖点差分位数与挂单厚度。 |
| `03_duckdb_settlement_join.py` | 用 DuckDB 将 288 场 BTC 5 分钟合约与 Chainlink 60 秒 TWAP 按整秒边界对齐。 |
| `04_wallet_activity.py` | 按赛道与脱敏别名聚合 21 列 `wallet_fills` 分层样本。 |
| `05_preopen_replay.py` | 将 24 场 BTC 与 ETH 5 分钟合约从盘前 100 秒原生锚点逐秒推演至开盘前 1 秒。 |
| `06_latency_and_fee_reality_check.py` | 同分母毫秒级延迟衰减、500 美元深度吃盘与全天秒级快照扣费对照，传 `--svg` 重新出图。 |
| `07_twap_vs_spot_settlement_flips.py` | 收盘现价与 60 秒 TWAP 距离分桶反转率及尾盘已观测窗口吻合率，传 `--svg` 重新出图。 |
| `08_smart_money_copy_slippage.py` | 链上出块时间差分布与出块后秒级盘口对手价扣费对照，传 `--svg` 重新出图。 |

## 五个免注册样本包

每个压缩包解压后均可独立运行，官网与 GitHub Releases 分发的文件字节完全一致。

| 下载包 | 2026-12-18 UTC 包含内容 | 体积 |
|---|---|---|
| [lite](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-lite-btc5m-1c2846b71972-20261218.zip) | 全天 288 场 BTC 5 分钟元数据、成交、秒级盘口、Chainlink 与当日 CEX 对齐切片 | 58.60 MiB |
| [pro](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-pro-btc5m-5874f531ef74-20261218.zip) | 连续 3 场 BTC 5 分钟毫秒级盘口、盘前预热、901 秒预言机与离线回放页 `start.html` | 26.70 MiB |
| [smart_money](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-smart-money-f6b1825d51d8-20261218.zip) | 五大赛道分层共 5,000 笔脱敏钱包交割记录，含完整 21 列字段 | 2.94 MiB |
| [preopen](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-preopen-btc-eth-5m-dbd0252f9549-20261218.zip) | 24 场 BTC 与 ETH 5 分钟合约原生盘前四张表 | 20.69 MiB |
| [all](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-all-domains-sample-0acc66360ead-20261218.zip) | 以上全部内容外加 BTC 价格阶梯与美联储宏观切片，共 21 个 Parquet 文件 | 92.93 MiB |

[核对 SHA-256](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/SHA256SUMS.txt) · [samples.json](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/samples.json)

```sh
python3 cli/try_free_sample.py --pack pro --extract preview
python3 cli/try_free_sample.py --pack all --extract research
```

`quick` 保留为 `pro` 的兼容别名。解压 `pro` 或 `all` 后在浏览器打开 `start.html` 即可离线查看盘口回放，支持通过 `--source direct` 或 `--source github` 指定下载源。秒级时间桶定义、520 条锚点前增量及 1,934 条可逆修正记录 `data/level_changes.csv` 见 [DATA.md](DATA.md)。

## 历史归档与数据同步

仓库脚本直接读取 `data/canon/` 分区结构。扩展到多月历史时无需改动分析代码，通过 `cli/quant_sync.py` 即可拉取相同 Schema 的 Parquet v2.0 日分区。公开热区各表起点（UTC）：Polymarket 涨跌盘 `markets`、`book_snapshots_1s` 与 `trades` 自 2026 年 2 月 14 日起，`wallet_fills` 自 2 月 28 日起，`oracle_prices`、`crypto_strike` 与 `macro_equity` 自 3 月 10 日起（官方公开逐秒 `twap_60s` 广播始于 9 月 9 日 13:46 UTC），`rtds_crypto_prices` 自 4 月 13 日起，毫秒级 `book_deltas` 自 4 月 21 日起（连续录制基线 5 月 1 日），Predict.fun 自 4 月 26 日起，少量日期附赠的 `cex_leadlag_dvol` 自 12 月 9 日起。精确覆盖范围见 [数据质量页](https://millibook.com/quality)。

官网四档首购均开放对应表起点以来的全量历史，包含激活日起 30 天每日更新与 14 天免费补下载（合计 44 天供保存到本地），支持 2 个并发 IP；首购 44 天内续期享续期价，覆盖过去 60 天滚动回补与未来 30 天每日更新。

| 套餐 | 首购 | 续期 / 30 天 | 包含数据 |
|---|---|---|---|
| **Polymarket Lite** | **$29** | $19 | 1 秒盘口快照 `book_snapshots_1s`、逐笔成交 `trades`、市场与结算元数据 `markets`、Chainlink `oracle_prices`。 |
| **Polymarket Pro** | **$69** | $35 | 含 Lite 全部表，另加毫秒级订单簿增量 `book_deltas`、未打码真实 `0x` 钱包交割 `wallet_fills`、盘前深度 `preopen`、部分日期附赠 CEX 与 Deribit DVOL 对齐表及价格阶梯、宏观、美股黄金板块。 |
| **Predict.fun Lite** | **$19** | $15 | 秒级盘口快照、逐笔成交、市场元数据与结算参考。 |
| **Predict.fun Pro** | **$49** | $29 | 含 Lite 全部表，另加毫秒级 `book_deltas` 与跨所参考数据。 |

- GitHub 9 折入口，打开后 7 天内自动带入优惠码 `GITHUB90`：[millibook.com/pricing?ref=GITHUB90](https://millibook.com/pricing?ref=GITHUB90)
- Telegram 社群，进群可领首单 85 折码 `MBTG85`，Polymarket Pro 折后 $58.65：[t.me/millibook_data](https://t.me/millibook_data)

### 独立目录同步

建议把 `cli/`、`examples/` 和 `requirements.txt` 复制到单独的私有工作目录，仅在终端隐藏输入提示里填写访问密钥：

```sh
python3 cli/quant_sync.py --save-key --status
python3 cli/quant_sync.py --out ./data --verify-sha256
python3 examples/06_latency_and_fee_reality_check.py
```

`--status` 只查询配额与有效期，不会激活待启用密钥。请勿将访问密钥、签名下载链接或授权 Parquet 文件提交到公开仓库。

### 配套工具与维护

- **回测成交表离线核验**：[millibook/polymarket-checks](https://github.com/millibook/polymarket-checks) 提供零依赖命令行、Python 函数、500 Token 以内的 Agent 规则包与 50 条跨语言 JSON 测试向量，可直接对账历史费率、时钟越界与 TWAP 反转。
- **问题反馈**：数据字典、费率档位与结算切点随 Polymarket 线上协议持续更新。如发现字段疑问或边界案例，欢迎直接提交 [GitHub Issue](https://github.com/millibook/polymarket-l2-starter/issues)，确认后会及时跟进处理。

[中文 Skill](.agents/skills/millibook-polymarket-data/SKILL.zh-CN.md) · [注意事项与 FAQ](FAQ.zh-CN.md) · [模型参考](llms.txt) · [HTTP API](https://millibook.com/docs#api) · [数据说明](DATA.md) · [代码 MIT 协议](LICENSE)
