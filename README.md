# Polymarket L2 Microstructure & Backtest Data Starter

A trade tape hides order-book depletion, dynamic taker fees, and 60s TWAP settlement flips. Replay real BTC 5m order books, inspect sub-second execution drag, audit all 288 rounds of one UTC day, and examine post-block quote drift locally with zero account, API key, or extra download.

[![CI](https://github.com/millibook/polymarket-l2-starter/actions/workflows/ci.yml/badge.svg)](https://github.com/millibook/polymarket-l2-starter/actions/workflows/ci.yml)
[![Actively Maintained](https://img.shields.io/badge/status-actively%20maintained-0f766e.svg)](https://github.com/millibook/polymarket-l2-starter/issues)
[![Parquet v2.0](https://img.shields.io/badge/schema-Parquet%20v2.0-334155.svg)](DATA.md)
[![License: MIT](https://img.shields.io/badge/license-MIT%20(code)-64748b.svg)](LICENSE)

[简体中文](README.zh-CN.md) · [Data notes](DATA.md) · [FAQ](FAQ.md) · [Backtest Checks CLI](https://github.com/millibook/polymarket-checks) · [Docs](https://millibook.com/en/docs#agent) · [Coverage](https://millibook.com/en/quality)

## Reproduce in 10 seconds

Requires Python 3.11+ at the repository root. All sample partitions ship inside `data/canon/` (`2026-12-18 UTC`).

```sh
python3 -m venv .venv && . .venv/bin/activate && python3 -m pip install -r requirements.txt
python3 examples/06_latency_and_fee_reality_check.py
python3 examples/07_twap_vs_spot_settlement_flips.py
python3 examples/08_smart_money_copy_slippage.py
```

## Three empirical reality checks

### 1. Execution cost reality check: sub-second L2 depth, latency & dynamic fees

![Execution cost reality check across L2 depth, latency, and dynamic taker fees](assets/06_latency_fee_reality.svg)

A public Binance 1s spot momentum benchmark (`cex.recv_ts_ns` arrival trigger, no private parameters) looks profitable on last-trade prints. Evaluating the identical signal set against live L2 quotes, `$500` ask-ladder consumption, and Polymarket's dynamic taker fee (`0.05 * p * (1 - p)`, `1.25¢/share` at `p = 0.50`, 5-decimal USDC rounding) flips the sign:

- **Millisecond L2 replay (3 rounds, 2,110,904 `book_deltas`, `|ret_1s| >= 1.5 bps`, 37 triggered → `n = 21` paired comparable across all horizons)**: paired last-trade prints (`<= sig_ns`, no fee) average **`+2.24¢/sh`** (`+10s` mid markout). On live quotes net of fee, L1 drops from **`+1.15¢`** (`0ms`) to **`+0.71¢`** (`100ms`), **`+0.45¢`** (`205ms`), and **`-1.19¢`** (`1000ms`); walking **`$500`** of ask depth starts negative at **`-0.12¢`** (`0ms`) and moves to **`-0.64¢`** (`100ms`), **`-0.86¢`** (`205ms`), and **`-1.65¢`** (`1000ms`).
- **Full-day 1s-bucket comparison (288 rounds, 630,433 `trades`, 172,800 1s snapshots, `|ret_1s| >= 4.0 bps`, pre-filtered on `ts_s − 1` quotes → `n = 289/725`)**: `+10s` bucket markout drops from **`+4.93¢`** (last trade, no fee) to **`+1.42¢`** (bar-end ask) → **`+0.45¢`** (with fee) → **`-0.75¢`** (`$500` walk + fee) → **`-1.25¢`** (`~+1s` post-signal bucket, `$500` + fee, median exchange offset `+994ms`). Hold-to-settlement drops from **`+3.78¢`** to **`-2.41¢/sh`**.

Because `book_snapshots_1s[ts_s]` summarizes the end of `[ts_s, ts_s + 1s)`, 1-second snapshots cannot resolve `+100ms` or `+205ms` execution. One UTC sample day contains 3 warmed L2 rounds (`n = 21`); multi-month millisecond `book_deltas` are delivered in **Millibook Pro**.

### 2. Final 60 seconds: spot close vs Chainlink 60s TWAP settlement flips

![Spot close vs Chainlink 60s TWAP settlement flips](assets/07_twap_vs_spot_flips.svg)

BTC 5m contracts moved from Chainlink spot to a 30-second TWAP on `2026-08-07` and to a 60-second TWAP on `2026-08-14 00:00 UTC`. Across the 287 comparable BTC 5m closes on `2026-12-18 UTC` (the 288th close falls at `00:00 UTC` next day and stays null):

- **Settlement flips**: `close_spot >= price_to_beat` disagrees with the official outcome in **`23/287` rounds (`8.01%`)**. Comparing `close_spot` against `open_spot` raises mismatches to **`37/287` (`12.89%`)**.
- **Narrow-band concentration**: within `<= 5 bps` of `price_to_beat`, **`20/63` rounds (`31.7%`)** flip (`0–2 bps`: **`38.5%`**, `10/26`; `2–5 bps`: **`27.0%`**, `10/37`). Beyond `20 bps`, flips drop to **`0.0%`** (`0/86`).
- **Observed-window tracking (`oracle.recv_ts_ns <= T − k`)**: at `T−15s` (`44–45` of 60 window seconds physically received), current spot alone matches **`94.77%`** of final outcomes, while extrapolating remaining seconds from observed spot matches **`98.95%`** (native published `twap_60s` at `T−15s`: `98.26%`). At `T−5s` (`53–55` seconds observed), spot is **`93.38%`** vs **`99.30%`** extrapolated.

### 3. Post-block quote drift across stratified de-identified wallet fills

![Post-block quote drift across stratified de-identified wallet fills](assets/08_smart_money_copy_slippage.svg)

Using the stratified 5,000-row de-identified `wallet_fills` excerpt (`5 × 1,000` rows per domain, `4,982` distinct transaction digests, `1,282` hashed aliases) joined via `condition_or_series_id` to BTC 5m markets and 1s BBO (`462` joined, `401` paired across all post-block horizons):

- **Within-sample profile**: **`14.4%`** (`185/1,282`) of sample aliases trade both sides or both outcomes within a market and account for **`54.6%`** (`2,728/5,000`) of sample rows (stratified sample counts do not estimate platform-wide shares).
- **On-chain clock offset**: measuring actual `(book.exchange_ts_ms − fill.exchange_ts_ms)`, median `|fill − book mid|` is **`0.50¢`** at `-1.00s` and `0.00s`, widening to **`1.50¢ / 2.05¢ / 2.50¢ / 3.50¢`** at `+1.00s / +2.00s / +3.00s / +5.00s`.
- **Ex-post outcome vs post-block 1s BBO + taker fee (`n = 401` paired)**: all paired BTC 5m fills average **`+1.26¢/sh`** raw outcome at fill price vs **`-0.29¢`** at `~+1.0s` BBO net of taker fee (`-0.45¢` at `~+2.0s`); ex-post two-sided aliases (`n = 164`) drop from **`+2.38¢`** raw to **`+0.18¢`** (`~+1.0s`) and **`-0.11¢`** (`~+2.0s`); one-sided aliases (`n = 237`) drop from **`+0.48¢`** raw to **`-0.61¢`** (`~+1.0s`) and **`-0.68¢`** (`~+2.0s`).

Ex-post alias profiles do not prove Maker/Taker role or resting queue fillability. Multi-month attribution with unredacted `0x` wallet addresses is available in **Millibook Pro**.

## All eight runnable scripts

```sh
python3 examples/01_reconstruct_l2_book.py
python3 examples/02_depth_and_spread_profile.py
python3 examples/03_duckdb_settlement_join.py
python3 examples/04_wallet_activity.py
python3 examples/05_preopen_replay.py
```

| Script | What it verifies |
|---|---|
| `01_reconstruct_l2_book.py` | Strict replay of 2,110,904 events across 3 BTC 5m markets with `T−180s` warm-up; 0 `prev_size` conflicts, 0 native sequence jumps. |
| `02_depth_and_spread_profile.py` | Usable vs observed seconds by outcome, spread quantiles (cents), and depth in shares. |
| `03_duckdb_settlement_join.py` | Exact UTC boundary join of 288 BTC 5m markets against native Chainlink 60s TWAP (288 opens, 287 closes). |
| `04_wallet_activity.py` | Groups the 21-column stratified `wallet_fills` excerpt by domain and hashed wallet alias. |
| `05_preopen_replay.py` | Replays 24 BTC/ETH 5m markets from native `T−100s` anchors through `T−1s` and checks top-10 ladders every second. |
| `06_latency_and_fee_reality_check.py` | Paired millisecond L2 latency decay (`0–1000ms`), `$500` depth walk, and full-day 1s-bucket fee drag (`--svg` to rebuild chart). |
| `07_twap_vs_spot_settlement_flips.py` | Spot-close vs 60s TWAP flip buckets and strictly causal observed-window direction accuracy (`--svg` to rebuild chart). |
| `08_smart_money_copy_slippage.py` | Exchange-clock offset curve and ex-post post-block 1s BBO drift net of dynamic fees (`--svg` to rebuild chart). |

## Five independent free sample archives

Every ZIP runs standalone. `millibook.com` and GitHub Releases serve byte-identical files.

| Archive | `2026-12-18 UTC` contents | Size |
|---|---|---|
| [lite](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-lite-btc5m-1c2846b71972-20261218.zip) | Full-day 288 BTC 5m rounds, trades, 1s books, Chainlink oracle, and sample CEX alignment excerpt | 58.60 MiB |
| [pro](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-pro-btc5m-5874f531ef74-20261218.zip) | 3 BTC 5m L2 rounds (`21:30–21:45`), `T−180s` warm-up, 901 oracle seconds, and offline `start.html` viewer | 26.70 MiB |
| [smart_money](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-smart-money-f6b1825d51d8-20261218.zip) | 5,000 de-identified fills across 5 domains (21 columns, hashed aliases) | 2.94 MiB |
| [preopen](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-preopen-btc-eth-5m-dbd0252f9549-20261218.zip) | 24 BTC and ETH 5m markets (`21:00–22:00`), four native pre-open tables | 20.69 MiB |
| [all](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-all-domains-sample-0acc66360ead-20261218.zip) | All four archives above plus BTC Strike and FED excerpts (21 Parquet files) | 92.93 MiB |

[Verify SHA-256](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/SHA256SUMS.txt) · [samples.json](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/samples.json)

```sh
python3 cli/try_free_sample.py --pack pro --extract preview
python3 cli/try_free_sample.py --pack all --extract research
```

`quick` remains an alias for `pro`. Open `start.html` inside `pro` or `all` offline. Pass `--source direct` or `--source github` to pick a download source. See [DATA.md](DATA.md) for bucket timestamp rules, 520 pre-anchor updates, and 1,934 reversible `level_changes.csv` corrections.

## Scale from 1 day to full history

The analysis scripts read `data/canon/` directly. When you need multi-month history across regimes, keep the same code and pull Parquet v2.0 partitions with `cli/quant_sync.py`. Archive partitions start `2026-03-10` for `markets`, `book_snapshots_1s`, `trades`, and `oracle_prices` (`2026-04-13` `wallet_fills`, `2026-04-21` `book_deltas`, continuous baseline `2026-05-01`; native per-second `twap_60s` broadcast starts `2026-09-09 13:46 UTC`, complimentary `cex_leadlag_dvol` from `2026-12-09`; verify exact scope via [coverage](https://millibook.com/en/quality)). Every plan unlocks full history from each included table's start date + 30 days of daily updates + 14-day grace re-download (`2` concurrent IPs); continuous renewal after day 44 unlocks the lower renewal rate covering 60-day hot backfill + the next 30 days of daily updates.

| Plan | Initial | Renewal / 30d | Included datasets |
|---|---|---|---|
| **Polymarket Lite** | **`$29`** | `$22` | 1s L2 snapshots (`book_snapshots_1s`), `trades`, `markets` metadata/settlements, and Chainlink `oracle_prices`. |
| **Polymarket Pro** *(recommended)* | **`$79`** | `$45` | Everything in Lite + millisecond L2 `book_deltas` + unredacted `0x` on-chain `wallet_fills` + `preopen` depth + complimentary CEX / Deribit DVOL alignment (`2026-12-09+`) + strike, macro, US equity, and gold sectors. |
| **Predict.fun Lite** | **`$19`** | `$15` | 1s snapshots, trades, market metadata, and settlement references. |
| **Predict.fun Pro** | **`$49`** | `$29` | Everything in Lite + millisecond L2 `book_deltas` and cross-venue reference feeds. |

- **GitHub 10% OFF (`GITHUB90`, auto-applied for 7 days):** [millibook.com/pricing?ref=GITHUB90](https://millibook.com/pricing?ref=GITHUB90)
- **Official Telegram community (`MBTG85` · 15% OFF first order, Polymarket Pro `$67.15`):** [t.me/millibook_data](https://t.me/millibook_data)

### Sync into a separate private workspace

Copy `cli/`, `examples/`, and `requirements.txt` into a separate private directory. Enter your key only at the hidden terminal prompt:

```sh
python3 cli/quant_sync.py --lang en --save-key --status
python3 cli/quant_sync.py --out ./data --verify-sha256
python3 examples/06_latency_and_fee_reality_check.py
```

`--status` checks scope and quota without activating a pending key. Never commit or publish keys, signed URLs, or licensed Parquet files.

### Active maintenance & companion verification tool

- **Audit your existing backtest CSV / JSONL without rewriting research code:** [`millibook/polymarket-checks`](https://github.com/millibook/polymarket-checks) (zero-dependency CLI, Python library, `<500`-token Agent Skill, and 44 cross-language JSON test vectors).
- **Actively maintained:** Schema docs, fee schedules, and settlement cutovers track live Polymarket upgrades. Found a data or rule edge case? [Open an Issue](https://github.com/millibook/polymarket-l2-starter/issues) — reports are actively monitored and answered promptly.

[Agent Skill](.agents/skills/millibook-polymarket-data/SKILL.md) · [Notices & FAQ](FAQ.md) · [LLM reference](llms.txt) · [HTTP API](https://millibook.com/en/docs#api) · [Data notes](DATA.md) · [MIT for code](LICENSE)
