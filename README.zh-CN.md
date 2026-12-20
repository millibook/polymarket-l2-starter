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
```

| 示例 | 重点看什么 |
|---|---|
| 01 · 毫秒盘口 | 三场共 1,994,830 条事件。前值冲突即清簿，等新快照恢复。快照、档位更新、独立报价分别统计。 |
| 02 · 点差与深度 | 两侧可用秒数和总秒数、点差分位数、挂单份数。另按原生分类汇总钱包交割。 |
| 03 · 事后结算 | 288 场已确权。按币种和开收盘同秒关联 Chainlink 60 秒 TWAP。样本可复核 288 个开盘价与 287 个收盘价，末场收盘需要次日零点的数据。 |

## 两种免费样本

| 选择 | 2026-12-18 UTC 范围 | 入口 |
|---|---|---|
| `quick` | 21:40 至 21:45 一场 BTC 5m，六张表 | 双击 `start.html` 离线回放 |
| `all` | BTC 5m、BTC 价格阶梯、FED_MACRO 宏观事件、全站钱包交割，共七类表 | 运行上面三个示例 |

研发包中 BTC 的五张轻量表覆盖全天。BTC 毫秒盘口及阶梯、宏观各四张表取 21:30 至 21:45。钱包交割独立抽取 5,000 条，保留 21 列。crypto_updown、crypto_strike、macro_equity、sports、other_event 五个赛道各 1,000 条，抽样比例不代表实际成交占比。钱包地址和交易标识使用一致性哈希，昵称和市场扩展 JSON 留空。

12 月 18 日的 `oracle_prices` 有 86,400 秒原生 Chainlink 现价和同秒 60 秒 TWAP。示例 03 按 `ts_s * 1000 = close_ts_ms` 复核收盘。只在 `recv_ts_ns` 之后使用观测，确权前不使用结果。查看[各来源含义和过渡期](https://millibook.com/quality#oracle-coverage)。

```sh
python3 cli/try_free_sample.py --pack quick --extract preview
python3 cli/try_free_sample.py --pack all --extract research
```

[极速包 · 13.21 MiB](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-chainlink/btc5m-quick-2efa20c51200-20261218.zip) · [研发包 · 84.92 MiB](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-chainlink/millibook-all-domains-sample-720669552960-20261218.zip) · [校验清单](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-chainlink/SHA256SUMS.txt)

新版 CLI 默认优先官网直连。目录或文件下载失败时自动回退到 GitHub，也可用 `--source direct` 只走官网，或用 `--source github` 只走镜像。解压前校验大小与 SHA-256，版本不一致会拒绝混用。

官网和仓库中的独立客户端内置 GitHub 目录校验值。研发 ZIP 内的客户端通过官网目录核对镜像。官网目录不可用时，可使用仓库内的独立客户端从 GitHub 下载。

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

[中文 Skill](.agents/skills/millibook-polymarket-data/SKILL.zh-CN.md) · [模型参考](llms.txt) · [HTTP API](https://millibook.com/docs#api) · [数据说明](DATA.md) · [代码 MIT 协议](LICENSE)
