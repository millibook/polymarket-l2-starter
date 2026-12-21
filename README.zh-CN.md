# Polymarket L2 数据入门

拿同一天的真实数据，连续回放三场 BTC 5m，查看两个结果的委托簿，再检查全天 288 场的结算。仓库自带数据，免注册、免卡密，克隆后无需另下样本。

[English](README.md) · [数据说明](DATA.md) · [交互指南](https://millibook.com/docs#agent) · [数据覆盖](https://millibook.com/quality)

一笔成交只显示当时的成交价。下一秒拍快照时，该价位的挂单可能已经变化了多次。用完整快照和逐档增量重建盘口，就能检查哪些报价可以复现，哪些时段缺少可信的起点。

## 本地运行

在仓库根目录或研发包解压目录使用 Python 3.11 以上版本运行。

```sh
python3 -m venv .venv
. .venv/bin/activate
python3 -m pip install -r requirements.txt
python3 examples/01_reconstruct_l2_book.py
python3 examples/02_depth_and_spread_profile.py
python3 examples/03_duckdb_settlement_join.py
python3 examples/04_wallet_activity.py
python3 examples/05_preopen_replay.py
```

| 示例 | 重点看什么 |
|---|---|
| 01 · 毫秒盘口 | 三场共 2,110,904 条事件。前值冲突即清簿，等新快照恢复。快照、档位更新、独立报价分别统计。 |
| 02 · 点差与深度 | 两侧可用秒数和总秒数、点差分位数、挂单份数。另按原生分类汇总钱包交割。 |
| 03 · 事后结算 | 288 场已确权。按币种和开收盘同秒关联 Chainlink 60 秒 TWAP。样本可复核 288 个开盘价与 287 个收盘价，末场收盘需要次日零点的数据。 |
| 04 · 钱包交割 | 按赛道和脱敏地址聚合，保留 21 列。 |
| 05 · 盘前核验 | 用原生锚点和已生效增量，从 T−100 至 T−1 秒逐秒核对双侧前十档。 |

## 五个独立样本包

每包解压后都可以单独运行。官网和 GitHub 提供相同文件。

| 免注册下载 | 2026-12-18 UTC | 大小 |
|---|---|---|
| [lite](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-lite-btc5m-1c2846b71972-20261218.zip) | 全天 288 场 BTC 5m、成交、秒级盘口、Chainlink 和 CEX | 58.60 MiB |
| [pro](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-pro-btc5m-5874f531ef74-20261218.zip) | 连续三场 BTC 5m 毫秒盘口，含盘前 180 秒与离线看盘器 | 26.70 MiB |
| [smart_money](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-smart-money-f6b1825d51d8-20261218.zip) | 五个赛道各 1,000 笔交割，钱包与交易标识已脱敏 | 2.94 MiB |
| [preopen](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-preopen-btc-eth-5m-dbd0252f9549-20261218.zip) | 21:00 至 22:00，BTC 和 ETH 5m 共 24 场原生盘前四表 | 20.69 MiB |
| [all](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-all-domains-sample-0acc66360ead-20261218.zip) | 以上全部样本及 BTC 阶梯和 FED 代表切片，21 份 Parquet | 92.93 MiB |

[核对 SHA-256](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/SHA256SUMS.txt) · [samples.json](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/samples.json)

`quick` 是 `pro` 的兼容别名。解压 Pro 或合集后双击 `start.html`，无需联网。新版脚本先走官网，校验失败会尝试同版本 GitHub 镜像。指定 `--source github` 或 `--source direct` 可单选渠道。

Pro 的 Chainlink 表包含 21:30:00 至 21:45:00 UTC 的 901 条逐秒记录，含第三场收盘秒。包内结算段的 300 秒指旧版 Quick。详见[结算说明](DATA.md#settlement)。

每场按 `[open_ts_ms - 180_000, close_ts_ms)` 读取。各方向从开盘前首张 `SNAPSHOT` 建簿，按原生序号推进到 T=0。盘中统计单独过滤 `open_ts_ms <= exchange_ts_ms < close_ts_ms`。按交易所时间，两个方向各有 99 个买卖档位。4 条盘前消息在开盘后才到达，模拟时按 `recv_ts_ns` 判断可见性。

[数据说明](DATA.md) 区分前值与异步报价检查。520 条首张锚点前的事件保留但不建簿，1,934 条派生字段修正可通过 `data/level_changes.csv` 逐条核查。全段严格回放前值零冲突，同市场同 epoch 原生序号零跳号。

```sh
python3 cli/try_free_sample.py --pack pro --extract preview
python3 cli/try_free_sample.py --pack all --extract research
```

## 扩展到授权历史

先在[卡密自查](https://millibook.com/pricing#inspector)查看可用日期和授权表。在单独的私有目录复制 `cli/`、`examples/` 和 `requirements.txt`，保持相对路径。卡密只在终端隐藏提示中输入。

```sh
python3 cli/quant_sync.py --save-key --status
```

查卡不激活。确认日期、配额与空间后，再执行下面的实际同步。首次有效清单或签名可能激活卡密。

```sh
python3 cli/quant_sync.py --out ./data --verify-sha256
python3 examples/02_depth_and_spread_profile.py
```

两种数据都放在 `data/canon/`，研究代码无需改动，按套餐选已授权的表。示例也可用 `--data` 读取旧扁平 BTC 目录。原有兼容文件不进入两个发布包。样本与付费文件分开存放，严禁公开卡密、签名链接和授权数据。

[中文 Skill](.agents/skills/millibook-polymarket-data/SKILL.zh-CN.md) · [注意事项与 FAQ](FAQ.zh-CN.md) · [模型参考](llms.txt) · [HTTP API](https://millibook.com/docs#api) · [数据说明](DATA.md) · [代码 MIT 协议](LICENSE)
