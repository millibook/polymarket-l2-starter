# Millibook · Customer Notices & FAQ

Consolidated reference for historical boundaries, manifest filters, incremental updates and backtest alignment for both human buyers and AI assistants.

[Docs](https://millibook.com/en/docs) · [Coverage](https://millibook.com/en/quality) · [SKILL.md](https://millibook.com/SKILL.md) · [中文版](https://millibook.com/FAQ.zh-CN.md)

## 1. Why are twap_60s and twap_30s null from 2026-08-07 until 2026-09-09 13:46 UTC? How do I verify settlements or compute rolling averages?

Millibook enforces 100% native raw integrity: twap_30s and twap_60s store only native observations broadcast on official public feeds, with zero manual interpolation and zero precomputed backfill.

Keep three timelines separate: (1) Contract settlement rules (UTC): Chainlink spot through 2026-08-06; from 2026-08-07 through 08-13, 5m used 30s TWAP and 15m/4h used 60s TWAP; from 2026-08-14 all three use 60s TWAP (always check markets per contract). (2) Public per-second TWAP broadcast start: native BTC 60s TWAP begins at 2026-09-09 13:46:47 UTC. (3) Between 2026-08-07 and 2026-09-09 13:46:47 UTC, the public feed pushed 1Hz Chainlink spot (spot_or_oracle_price) only, so twap_30s, twap_60s and twap_vs_spot_bps strictly remain null.

Standard usage: (1) read exact official price_to_beat, settlement_price and settlement_outcome from markets; (2) when in-play features need a rolling approximation, compute a step time-weighted average of spot_or_oracle_price over [T-W, T) (excluding second T, W=30 or 60, null if spot gaps exceed 30s) using the DuckDB or Polars snippets below:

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

## 2. How does oracle_prices differ from rtds_crypto_prices, and why are they stored separately?

canon/shared_ref/oracle_prices/ (--kinds oracle_twap) stores Chainlink quotes (RTDS_CHAINLINK or POLYBOLT_CHAINLINK). Explicitly tagged *_FALLBACK rows are secondary references only and must never be used for settlement verification.

canon/shared_ref/rtds_crypto_prices/ (--kinds rtds_crypto_prices) isolates the independent RTDS_CRYPTO_PRICES feed. Physical separation prevents same-second collisions (dup_ts = 0 on Chainlink partitions). Never mix the two streams or substitute one for Chainlink settlement checks.

In April 2026, HYPE has three cross-midnight duplicate seconds in rtds_crypto_prices (two with distinct prices); both observations are preserved with their receipt timestamps.

## 3. Why did --periods 5m or --venues poly skip oracle_prices and cex_leadlag_dvol?

Shared reference partitions live under canon/shared_ref/{source}/{coin}/{YYYY-MM-DD}.parquet and have neither a period nor a venue column.

Omit --periods and --venues when downloading oracle_twap, rtds_crypto_prices or cex_alpha_1s, then filter intervals when joining markets. Example: python3 quant_sync.py --out ./data --coins BTC --kinds markets oracle_twap rtds_crypto_prices --verify-sha256

## 4. Why do I still see an older file after a historical revision? Do I need to redownload everything?

You do not need to delete your archive or redownload unchanged files. quant_sync.py compares manifest etag values against local .etag sidecars and overwrites only updated files.

Custom downloaders that skip solely on Path.exists() miss revised partitions. Rerun quant_sync.py --verify-sha256 in the existing --out directory, or compare etag and sha256 from POST /v1/manifest.

## 5. What is pre-open warm-up (T-180s) versus the dedicated pre-open sample pack (--pack preopen)?

Polymarket books accept orders before open_ts_ms. Slicing book_deltas starting at T=0 misses the pre-open SNAPSHOT anchor required to initialize full depth at T=0.

Read [open_ts_ms - 180_000, close_ts_ms) to anchor each token on its pre-open SNAPSHOT, then restrict in-play statistics to open_ts_ms <= exchange_ts_ms < close_ts_ms.

To inspect dedicated T-100s through T-1s pre-open order books directly, run python3 try_free_sample.py --pack preopen.

## 6. How do updates, the 44-day archive window, and renewals work? When are daily files published?

All partitions use UTC days. Independent London and Finland recordings start merging the previous UTC day around 00:20 UTC, with tables generally ready after 02:00 UTC.

All four current website plans (Polymarket Lite/Pro and Predict.fun Lite/Pro) include full available history from each table's start date, 30 days of daily UTC updates from activation, and 14 free restore days (44 days total to save the full archive locally). Renewing within 44 days unlocks the renewal rate covering a 60-day rolling backfill plus the next 30 days of daily updates.

Running python3 quant_sync.py --status inspects your license only; it never activates a pending key, takes an IP slot or consumes signing quota.

## 7. How do I prevent look-ahead bias and order-book desynchronization in backtests?

Point-in-time visibility: exchange_ts_ms marks event time, while recv_ts_ns marks physical receipt on event streams (`book_deltas`, `trades`, `oracle_prices`, `cex_leadlag_dvol`). On `book_snapshots_1s`, `ts_s` and `recv_ts_ns == ts_s * 1e9` label the start of the `[ts_s, ts_s + 1s)` bucket whose `exchange_ts_ms` closes near `ts_s + 998ms`, so a completed one-second bucket becomes usable only after `(ts_s + 1) * 1e9` (plus feed transit). Keep nanosecond timestamps as integers.

Outcome anti-leakage: close_ts_ms is not final resolution. Exclude settlement_outcome and settlement_price whenever resolved_ts_ms is null or in the future.

Book sequencing: before the 2026-12-14 NEX transition native (epoch, seq) are null or absent, so preserve export order and never sort seq_or_hash. After the transition, verify monotonic seq within each market and epoch, and clear book state on GAP_RESET, gap_reset or prev_size mismatch until the next full SNAPSHOT.
