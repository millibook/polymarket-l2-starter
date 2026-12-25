# Millibook · 客户注意事项与常见问题一览

汇总历史数据边界、常见筛选误区、增量补下载与回测对齐要点，供人工查阅与 AI 编程助手直接引用。

[开发文档](https://millibook.com/docs) · [数据覆盖](https://millibook.com/quality) · [SKILL.zh-CN.md](https://millibook.com/SKILL.zh-CN.md) · [English](https://millibook.com/FAQ.md)

## 1. 为什么 2026-08-07 至 09-09 13:46 UTC 的 twap_60s / twap_30s 是空值（null）？如何对账和自算近似均价？

平台统一遵循「100% 原始原生完整性」口径：twap_30s 与 twap_60s 仅收录官方公开频道真实推送的原生观测值，零人工插值、零预计算混填。

三个时间线需分开看：① 合约规则（UTC）：2026-08-06 及以前为 Chainlink 现价；2026-08-07 至 08-13，5m 为 30s TWAP、15m/4h 为 60s TWAP；2026-08-14 起均为 60s TWAP（逐场以 markets 表为准）。② 逐秒原生 TWAP 广播起点：官方公开频道自 2026-09-09 13:46:47 UTC 起推送 BTC 等币种逐秒均价。③ 2026-08-07 至 2026-09-09 13:46:47 UTC 之间，公开频道仅推送 1Hz Chainlink 现价（spot_or_oracle_price），因此该区间 twap_30s、twap_60s 与 twap_vs_spot_bps 严格保留 null。

标准用法：① 每场精确官方开盘基准价、收盘结算价与胜负结果直接读取 markets 表的 price_to_beat、settlement_price、settlement_outcome；② 盘中特征若需逐秒近似均价，直接对同表 spot_or_oracle_price 在 [T-W, T)（不含当前秒 T，W=30 或 60，现价断流超过 30 秒置空）做阶梯时间加权计算。下方 DuckDB 与 Polars 示例可直接复制运行：

### DuckDB SQL

```sql
-- Approximate [T-W, T) Chainlink TWAP from spot_or_oracle_price (W = 60 or 30).
-- Excludes second T itself; returns NULL if any spot gap exceeds 30 seconds.
-- Load adjacent UTC days when evaluating near 00:00 UTC.
WITH params AS (
  SELECT 60 AS w, 30 AS max_gap_s
),
spot AS (
  SELECT coin, ts_s, spot_or_oracle_price AS px
  FROM read_parquet('data/canon/shared_ref/oracle_prices/BTC/*.parquet')
  WHERE source IN ('RTDS_CHAINLINK', 'POLYBOLT_CHAINLINK')
    AND NOT is_carried_forward
    AND spot_or_oracle_price IS NOT NULL
),
bounds AS (
  SELECT coin, min(ts_s) AS s0, max(ts_s) AS s1 FROM spot GROUP BY coin
),
grid AS (
  SELECT b.coin, gs.ts_s
  FROM bounds b, generate_series(b.s0, b.s1, 1) AS gs(ts_s)
),
filled AS (
  SELECT
    g.coin,
    g.ts_s,
    s.ts_s AS src_ts,
    s.px
  FROM grid g
  ASOF LEFT JOIN spot s
    ON g.coin = s.coin AND g.ts_s >= s.ts_s
),
valid_sec AS (
  SELECT
    f.coin,
    f.ts_s,
    CASE WHEN f.src_ts IS NOT NULL AND f.ts_s - f.src_ts <= p.max_gap_s THEN f.px END AS px_step
  FROM filled f CROSS JOIN params p
)
SELECT
  v.coin,
  v.ts_s + 1 AS target_ts_s,
  CASE WHEN count(v.px_step) OVER win = p.w THEN avg(v.px_step) OVER win END AS approx_twap
FROM valid_sec v CROSS JOIN params p
WINDOW win AS (
  PARTITION BY v.coin ORDER BY v.ts_s
  ROWS BETWEEN 59 PRECEDING AND CURRENT ROW
);  -- For W = 30, use ROWS BETWEEN 29 PRECEDING AND CURRENT ROW and p.w = 30.
```

### Polars (Python)

```python
import polars as pl

def approx_twap(df: pl.DataFrame, window_s: int = 60, max_gap_s: int = 30) -> pl.DataFrame:
    """Compute step time-weighted [T-W, T) TWAP per coin from native Chainlink spot.
    Excludes second T; returns null if any spot gap in the window exceeds max_gap_s.
    Load adjacent UTC days before calling when evaluating near 00:00 UTC.
    """
    spot = (
        df.filter(
            pl.col("source").is_in(["RTDS_CHAINLINK", "POLYBOLT_CHAINLINK"])
            & ~pl.col("is_carried_forward")
            & pl.col("spot_or_oracle_price").is_not_null()
        )
        .select(["coin", "ts_s", "spot_or_oracle_price"])
        .sort(["coin", "ts_s"])
    )
    out = []
    for (coin,), g in spot.group_by(["coin"], maintain_order=True):
        s0, s1 = int(g["ts_s"].min()), int(g["ts_s"].max())
        grid = pl.DataFrame({"coin": coin, "ts_s": pl.int_range(s0, s1 + 1, eager=True)})
        joined = (
            grid.join_asof(
                g.select([
                    pl.col("ts_s"),
                    pl.col("ts_s").alias("src_ts"),
                    pl.col("spot_or_oracle_price").alias("px"),
                ]),
                on="ts_s",
                strategy="backward",
                tolerance=max_gap_s,
            )
            .with_columns([
                pl.col("px").rolling_mean(window_size=window_s, min_samples=window_s).alias("approx_twap"),
                (pl.col("ts_s") + 1).alias("target_ts_s"),
            ])
            .select(["coin", "target_ts_s", "approx_twap"])
        )
        out.append(joined)
    return pl.concat(out) if out else pl.DataFrame(
        schema={"coin": pl.String, "target_ts_s": pl.Int64, "approx_twap": pl.Float64}
    )
```

## 2. oracle_prices 与 rtds_crypto_prices 有什么区别？为什么早期不能混用？

canon/shared_ref/oracle_prices/（筛选类型 --kinds oracle_twap）专门存放 Chainlink 报价流（RTDS_CHAINLINK 或 POLYBOLT_CHAINLINK；若历史极少数时段缺失原生报价且存在明确标注的 *_FALLBACK 参考行，也不用于结算复核）。

canon/shared_ref/rtds_crypto_prices/（筛选类型 --kinds rtds_crypto_prices）单独保存另一路加密行情源 RTDS_CRYPTO_PRICES。分表可保证 Chainlink 表同币同秒唯一无冲突（dup_ts = 0），两路报价不可混拼或互相替代结算复核。

2026 年 4 月 HYPE 在 rtds_crypto_prices 中有 3 个跨日重叠秒（其中 2 个价格不同），保留各自接收时间 recv_ts_ns。

## 3. 为什么加了 --periods 5m 或 --venues poly 后没有下载 oracle_prices 和 cex_leadlag_dvol？

共享参考表路径为 canon/shared_ref/{source}/{coin}/{YYYY-MM-DD}.parquet，跨周期、跨平台共用，没有 period 和 venue 分区字段。

同步或补拉共享表时请省略 --periods 与 --venues；读取 markets 或盘口后再按周期筛选。常用增量更新命令：python3 quant_sync.py --out ./data --coins BTC --kinds markets oracle_twap rtds_crypto_prices --verify-sha256

## 4. 历史文件勘误或更新后，为什么本地读到的还是旧数据？需要删库重下吗？

不需要删除已有目录或全量重下。官方下载工具 quant_sync.py 会比对清单 etag 与本地 .etag 记录，仅覆盖发生变化的文件，其余文件直接跳过。

若使用自写脚本并简单用 Path.exists() 判断跳过，会漏拉勘误后的新版本。请在原 --out 目录重跑 quant_sync.py --verify-sha256，或先比对 POST /v1/manifest 返回的 etag 与 sha256。

## 5. 什么是盘口「开盘前预热」（T-180s）与独立「盘前样本」（--pack preopen）？

Polymarket 盘口在 open_ts_ms 前即开放挂单。若直接从 T=0 截取 book_deltas，会错过建簿所需的开盘前完整 SNAPSHOT 锚点。

完整回放常规盘中深度时，应读取 [open_ts_ms - 180_000, close_ts_ms) 找到开盘前首个完整 SNAPSHOT 建簿，再仅将 open_ts_ms <= exchange_ts_ms < close_ts_ms 计入盘中统计。

如需专门研究开盘前 T-100s 至 T-1s 的逐秒与逐笔盘前订单簿，可运行 python3 try_free_sample.py --pack preopen 获取独立盘前样本。

## 6. 每日更新、44 天完整拉取期与续期怎么计算？当天数据何时发布？

所有分区按 UTC 自然日切分。伦敦与芬兰双地独立录制，每天约 00:20 UTC 开始合并前一日数据，各表完成后陆续发布，预计次日 02:00 UTC 后完整可拉。

当前官网四个套餐（Polymarket Lite/Pro、Predict.fun Lite/Pro）首购均开放对应表起点以来的全量历史，包含激活日起 30 天每日更新与 14 天免费补下载期（合计 44 天供将全量历史保存到本地）。首购 44 天内续期享续期价，覆盖过去 60 天滚动回补与未来 30 天每日更新。

运行 python3 quant_sync.py --status 仅查询授权信息，不会激活新卡、不占下载名额、不扣签名额度。

## 7. 回测时如何避免未来信息泄露与盘口断号错位？

时间可见性：在逐笔与逐事件流（`book_deltas`、`trades`、`oracle_prices`、`cex_leadlag_dvol`）中，`exchange_ts_ms` 表示事件发生时刻，`recv_ts_ns` 表示采集机物理接收时刻；在秒级聚合表 `book_snapshots_1s` 中，`ts_s` 与 `recv_ts_ns == ts_s * 1e9` 为 `[ts_s, ts_s + 1s)` 整秒桶起点标签（桶内末次 `exchange_ts_ms` 中位在 `+998ms`），整秒快照仅在该秒结束 `(ts_s + 1) * 1e9` 之后才可视作已完成桶。纳秒整数严禁转浮点排序。

结算防泄露：close_ts_ms 不等于确权时刻，仅当 resolved_ts_ms 不为空且不晚于决策时刻，才可使用 settlement_outcome 与 settlement_price。

盘口连续性：2026-12-14 NEX 切换前无原生 (epoch, seq)，严格保持导出顺序，禁止按 seq_or_hash 排序；切换后仅在同一市场、同一 epoch 内校验单调 seq，遇 GAP_RESET、gap_reset 或 prev_size 冲突立即清簿并等待下一张完整 SNAPSHOT。
