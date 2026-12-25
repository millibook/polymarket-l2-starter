# Polymarket L2 Microstructure & Backtest Data Starter

[简体中文](README.zh-CN.md) · [Data notes](DATA.md) · [FAQ](FAQ.md) · [Backtest Checks](https://github.com/millibook/polymarket-checks) · [3-Day HF Dataset](https://huggingface.co/datasets/millibook/polymarket-btc-5m-l2-3d) · [Coverage](https://millibook.com/en/quality)

Trade history alone omits resting book depth, dynamic taker fees, and 60-second TWAP settlement flips. This repository bundles verified December 18, 2026 UTC Parquet partitions so you can replay three contiguous BTC 5m millisecond order books, audit all 288 daily settlements, and inspect post-block quote drift locally without an account, API key, or network fetch.

[![CI](https://github.com/millibook/polymarket-l2-starter/actions/workflows/ci.yml/badge.svg)](https://github.com/millibook/polymarket-l2-starter/actions/workflows/ci.yml)
[![Parquet v2.0](https://img.shields.io/badge/schema-Parquet%20v2.0-334155.svg)](DATA.md)
[![License: MIT](https://img.shields.io/badge/license-MIT-475569.svg)](LICENSE)

## Quickstart

Requires Python 3.11+. Sample partitions ship directly under `data/canon/`:

```sh
python3 -m venv .venv && . .venv/bin/activate && python3 -m pip install -r requirements.txt
python3 examples/06_latency_and_fee_reality_check.py
python3 examples/07_twap_vs_spot_settlement_flips.py
python3 examples/08_smart_money_copy_slippage.py
```

## Three Empirical Benchmarks

### 1. Sub-second L2 depth, arrival latency, and dynamic fees

![Execution cost reality check across L2 depth, latency, and dynamic taker fees](assets/06_latency_fee_reality.svg)

Using a simple public baseline — a Binance 1-second spot return threshold triggered on physical receipt `cex.recv_ts_ns` with zero private parameters — we evaluate the same entry timestamps against last-trade prints, live L1 quotes, a $500 ask-ladder sweep, and Polymarket's dynamic taker fee `0.05 * p * (1 - p)` rounded to 5 USDC decimals:

- **Millisecond L2 replay**: Across 3 contiguous BTC 5m rounds containing 2,110,904 `book_deltas`, a bidirectional `abs(return_1s) >= 1.5 bps` trigger (3s cooldown) fires 37 times, leaving 21 paired observations comparable across every latency tier (15 lacked complete entry depth, 1 lacked the +10s markout book). Each latency slice evaluates the `recv_ts_ns`-ordered ladder independently without cross-order depletion or native sequence checks (`01_reconstruct_l2_book.py` demonstrates strict sequence replay, and `polymarket-checks` enforces both invariants). Last-trade prints prior to the signal with zero fees average +2.24¢ per share in +10s mid-price markout. Against live L1 asks net of taker fees, markout drops to +1.15¢ at 0ms, +0.71¢ at 100ms, +0.45¢ at 205ms, and -1.19¢ at 1000ms. Sweeping $500 of ask depth net of fees starts at -0.12¢ at 0ms and falls to -0.64¢ at 100ms, -0.86¢ at 205ms, and -1.65¢ at 1000ms.
- **Full-day 1-second bucket breakdown**: Across all 288 rounds (630,433 trades and 172,800 1s snapshots), pre-filtering strictly on the completed prior second `ts_s - 1` at a 4.0 bps threshold yields 289 comparable entries. Mean +10s markout steps down from +4.93¢ on last trade without fees to +1.42¢ at bar-end ask, +0.45¢ after dynamic fees, -0.75¢ after a $500 depth sweep, and -1.25¢ on the next 1-second bucket (+994ms median exchange offset). Hold-to-settlement moves from +3.78¢ to -2.41¢ per share.

Because `book_snapshots_1s` records the book at the close of each integer second `ts_s`, 1-second snapshots cannot test +100ms or +205ms fill feasibility. The single-day sample includes 3 warmed L2 rounds; continuous multi-month `book_deltas` partitions are provided in Millibook Pro.

### 2. Spot close vs Chainlink 60s TWAP settlement flips

![Spot close vs Chainlink 60s TWAP settlement flips](assets/07_twap_vs_spot_flips.svg)

BTC 5m contracts switched from Chainlink instantaneous spot to a 30-second TWAP on August 7, 2026, and to a 60-second TWAP on August 14, 2026 at 00:00 UTC. Across 287 aligned BTC 5m closes on December 18, 2026 (the 288th round closes at 00:00 UTC the next day and remains null):

- **Daily flip rate**: Instantaneous closing spot `close_spot >= price_to_beat` disagrees with the official settlement winner in 23 of 287 rounds, or 8.01%. Comparing `close_spot` against `open_spot` increases mismatches to 37 of 287 rounds, or 12.89%.
- **Concentration near the strike (post-hoc grouping)**: Grouping by final closing distance from `price_to_beat`, 20 of 63 rounds within 5 bps flip (31.7%), including 10 of 26 rounds (38.5%) within 2 bps and 10 of 37 rounds (27.0%) between 2 and 5 bps. Beyond 20 bps, 0 of 86 rounds flip. An independent 3-day check on [Hugging Face](https://huggingface.co/datasets/millibook/polymarket-btc-5m-l2-3d) (Dec 21–23, 2026 UTC) finds 69 of 863 closes disagreeing (8.00%), and 64 of 248 within 5 bps (25.81%).
- **Causal window tracking**: Filtering strictly by `oracle.recv_ts_ns`, at 15 seconds before close (44 to 45 of the 60 window seconds received), current spot matches the final winner in 94.77% of rounds, projecting remaining seconds from observed spot matches 98.95%, and the prior completed 1-second book bucket (`ts_s - 1`, exchange timestamp rather than physical receipt proof) mid-price direction already matches 99.30%.

### 3. On-chain settlement lag and post-block quote drift

![Post-block quote drift across stratified de-identified wallet fills](assets/08_smart_money_copy_slippage.svg)

Joining the stratified 5,000-row de-identified `wallet_fills` excerpt (1,000 rows across each of 5 domains, 4,982 transaction digests, 1,282 hashed aliases) to BTC 5m markets and 1-second BBO quotes via `condition_or_series_id` produces 401 paired observations across post-block horizons:

- **Sample alias profile**: Within this excerpt, 185 of 1,282 aliases (14.4%) meet the `two_sided_profile` rule (same-market two-outcome or two-side activity, or at least 5 fills with >= 25% on the minority side) and account for 2,728 of 5,000 rows (54.6%); strictly same-market two-sided aliases number 167. Because the excerpt draws 1,000 rows per domain, these counts describe the sample rather than platform-wide shares.
- **Indexing lag & exchange-clock drift**: Note that `wallet_fills.recv_ts_ns` lags `exchange_ts_ms` by ~180 seconds in this excerpt (median 147s–157s in the 3-day HF dataset), so this table measures post-block quote drift around `exchange_ts_ms`, not live 1-second execution. Measuring `book.exchange_ts_ms - fill.exchange_ts_ms`, median absolute distance between fill price and book mid is 0.50¢ at -1.0s and 0.0s, widening to 1.50¢, 2.05¢, 2.50¢, and 3.50¢ at +1.0s, +2.0s, +3.0s, and +5.0s (chart plots +1s/+3s horizons; text quotes +1s/+2s).
- **Post-block BBO net of fees**: All 401 paired BTC 5m fills (including 102 `SELL` records) average +1.26¢ per share to settlement at their original fill price (unadjusted for original transaction fees), dropping to -0.29¢ at ~+1.0s opposing BBO after dynamic taker fees and -0.45¢ at ~+2.0s.

Ex-post alias groupings do not establish live Maker or Taker roles or resting queue fillability. Multi-month archives with unredacted `0x` wallet addresses are provided in Millibook Pro.

## Eight Runnable Scripts

```sh
python3 examples/01_reconstruct_l2_book.py
python3 examples/02_depth_and_spread_profile.py
python3 examples/03_duckdb_settlement_join.py
python3 examples/04_wallet_activity.py
python3 examples/05_preopen_replay.py
```

| Script | Verification scope |
|---|---|
| `01_reconstruct_l2_book.py` | Replays 2,110,904 events across 3 BTC 5m rounds from `T-180s` warm-up with zero `prev_size` conflicts and zero sequence jumps. |
| `02_depth_and_spread_profile.py` | Summarizes two-sided quote availability, spread quantiles in cents, and resting depth in shares. |
| `03_duckdb_settlement_join.py` | Joins 288 BTC 5m markets to Chainlink 60s TWAP at exact UTC open and close boundaries. |
| `04_wallet_activity.py` | Aggregates the 21-column stratified `wallet_fills` sample by domain and hashed wallet alias. |
| `05_preopen_replay.py` | Advances 24 BTC and ETH 5m markets from native `T-100s` anchors through `T-1s` and checks top-10 ladders each second. |
| `06_latency_and_fee_reality_check.py` | Paired millisecond L2 latency curve, $500 depth sweep, and full-day 1s bucket fee breakdown (`--svg` regenerates chart). |
| `07_twap_vs_spot_settlement_flips.py` | Spot-close vs 60s TWAP flip histogram by strike distance and causal final-minute tracking (`--svg` regenerates chart). |
| `08_smart_money_copy_slippage.py` | On-chain clock offset distribution and post-block 1s BBO drift net of dynamic fees (`--svg` regenerates chart). |

## Five Standalone Free Sample Archives

Each ZIP archive runs independently. `millibook.com` and GitHub Releases serve byte-identical files.

| Archive | December 18, 2026 UTC contents | Size |
|---|---|---|
| [lite](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-lite-btc5m-1c2846b71972-20261218.zip) | All 288 BTC 5m rounds, trades, 1s snapshots, Chainlink oracle, and same-day CEX reference excerpt | 58.60 MiB |
| [pro](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-pro-btc5m-5874f531ef74-20261218.zip) | 3 contiguous BTC 5m L2 rounds (21:30–21:45), pre-open warm-up, 901 oracle seconds, and offline `start.html` | 26.70 MiB |
| [smart_money](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-smart-money-f6b1825d51d8-20261218.zip) | 5,000 de-identified wallet fills stratified across 5 domains (21 columns) | 2.94 MiB |
| [preopen](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-preopen-btc-eth-5m-dbd0252f9549-20261218.zip) | 24 BTC and ETH 5m markets (21:00–22:00) across four native pre-open tables | 20.69 MiB |
| [all](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-all-domains-sample-0acc66360ead-20261218.zip) | All four archives above plus BTC Strike and FED macro excerpts (21 Parquet files) | 92.93 MiB |

[Verify SHA-256](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/SHA256SUMS.txt) · [samples.json](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/samples.json)

```sh
python3 cli/try_free_sample.py --pack pro --extract preview
python3 cli/try_free_sample.py --pack all --extract research
```

`quick` remains an alias for `pro`. Open `start.html` inside `pro` or `all` for offline visual inspection, and pass `--source direct` or `--source github` to select a mirror. Bucket timestamp semantics, 520 pre-anchor updates, and 1,934 reversible `level_changes.csv` adjustments are documented in [DATA.md](DATA.md).

## Historical Archives and Sync

All scripts read `data/canon/` partitions directly. To run across multiple months without modifying analysis code, sync Parquet v2.0 daily partitions with `cli/quant_sync.py`. Public hot-storage start dates (UTC): Polymarket Up/Down `markets`, `book_snapshots_1s`, and `trades` from **2026-02-14** (`wallet_fills` from **2026-02-28**; `oracle_prices`, `crypto_strike`, and `macro_equity` from **2026-03-10**, with native per-second `twap_60s` broadcasts from **2026-09-09 13:46 UTC**; `rtds_crypto_prices` from **2026-04-13**; millisecond `book_deltas` from **2026-04-21**, continuous baseline **2026-05-01**; Predict.fun from **2026-04-26**; select-date `cex_leadlag_dvol` from **2026-12-09**). See exact table availability at [millibook.com/en/quality](https://millibook.com/en/quality).

Initial purchases unlock full available history from each included table's start date, 30 days of daily UTC updates, and 14 free restore days (44 days total to save the full archive locally) across 2 concurrent IPs. Renewing within 44 days unlocks the renewal rate covering a 60-day rolling backfill plus the next 30 days of daily updates.

| Plan | Initial | Renewal / 30d | Included datasets |
|---|---|---|---|
| **Polymarket Lite** | **$29** | $19 | 1s L2 snapshots `book_snapshots_1s`, `trades`, `markets` metadata and settlements, and Chainlink `oracle_prices`. |
| **Polymarket Pro** | **$69** | $35 | Everything in Lite plus millisecond L2 `book_deltas`, unredacted `0x` `wallet_fills`, `preopen` ladders, select-date CEX and Deribit DVOL alignment, and strike, macro, US equity, and gold sectors. |
| **Predict.fun Lite** | **$19** | $15 | 1s snapshots, trades, market metadata, and settlement references. |
| **Predict.fun Pro** | **$49** | $29 | Everything in Lite plus millisecond L2 `book_deltas` and cross-venue reference feeds. |

- GitHub 10% discount (`GITHUB90`, remembered for 7 days): [millibook.com/pricing?ref=GITHUB90](https://millibook.com/pricing?ref=GITHUB90)
- Telegram community (`MBTG85` for 15% off first order, Polymarket Pro $58.65): [t.me/millibook_data](https://t.me/millibook_data)

### Private Workspace Sync

Copy `cli/`, `examples/`, and `requirements.txt` into a separate private directory and enter your access key only at the hidden prompt:

```sh
python3 cli/quant_sync.py --lang en --save-key --status
python3 cli/quant_sync.py --out ./data --verify-sha256
python3 examples/06_latency_and_fee_reality_check.py
```

`--status` inspects quota and scope without activating a pending key. Never commit access keys, signed URLs, or licensed Parquet partitions.

### Companion Tool and Maintenance

- **Audit existing backtest logs**: [millibook/polymarket-checks](https://github.com/millibook/polymarket-checks) provides a zero-dependency CLI, Python library, under-500-token Agent Skill, and 50 JSON test vectors for historical fee drift, bucket clock leaks, and TWAP flips.
- **Maintenance**: Schema docs, fee schedules, and settlement cutovers track live Polymarket updates. If you spot a data or rule edge case, open a [GitHub Issue](https://github.com/millibook/polymarket-l2-starter/issues).

[Agent Skill](.agents/skills/millibook-polymarket-data/SKILL.md) · [Notices & FAQ](FAQ.md) · [LLM reference](llms.txt) · [HTTP API](https://millibook.com/en/docs#api) · [Data notes](DATA.md) · [MIT for code](LICENSE)
