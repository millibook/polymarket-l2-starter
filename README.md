# Polymarket L2 Starter

Replay three consecutive BTC 5m markets, inspect both outcome books and check settlement on all 288 rounds of one UTC day. The data ships with this repository. No account, API key or separate download is required.

[简体中文](README.zh-CN.md) · [Data notes](DATA.md) · [Interactive guide](https://millibook.com/en/docs#agent) · [Coverage](https://millibook.com/en/quality)

A trade gives you one execution price. A snapshot taken a second later can miss several changes at that price. Here you can rebuild both sides from full snapshots and absolute-size updates, then count exactly which quotes the reconstruction could verify.

## Run locally

With Python 3.11 or newer, run these commands at the root of a checkout or an extracted research archive.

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

| Example | What to inspect |
|---|---|
| 01 · L2 replay | 2,110,904 events in three market partitions. A previous-size conflict invalidates the book until a fresh anchor. Compare snapshot, level and quote checks separately. |
| 02 · Depth and spread | Usable versus observed seconds by outcome, spread in cents and depth in shares. A separate aggregation groups wallet fills by their native domain. |
| 03 · Settlement | Check the 60s Chainlink TWAP at the exact opening and closing seconds. The daily file covers 288 opens and 287 closes. The last close needs the first observation of the next UTC day. |
| 04 · Wallet fills | Group the 21-column excerpt by domain and wallet alias. |
| 05 · Pre-open | Replay native anchors through T−1s and verify both top-ten ladders every second. |

## Five independent downloads

Run any archive on its own. The official site and GitHub serve identical files.

| Download | 2026-12-18 UTC | Size |
|---|---|---|
| [lite](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-lite-btc5m-1c2846b71972-20261218.zip) | All 288 BTC 5m rounds, trades, one-second books, Chainlink and CEX | 58.60 MiB |
| [pro](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-pro-btc5m-5874f531ef74-20261218.zip) | Three full-depth BTC 5m rounds, 180s warm-up each and offline viewer | 26.70 MiB |
| [smart_money](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-smart-money-f6b1825d51d8-20261218.zip) | 5,000 fills across five domains with consistent wallet and transaction aliases | 2.94 MiB |
| [preopen](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-preopen-btc-eth-5m-dbd0252f9549-20261218.zip) | 24 BTC and ETH 5m markets, four native tables, 21:00–22:00 | 20.69 MiB |
| [all](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/millibook-all-domains-sample-0acc66360ead-20261218.zip) | All of the above plus BTC Strike and FED excerpts, 21 Parquet files | 92.93 MiB |

[Verify SHA-256](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/SHA256SUMS.txt) · [samples.json](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-warmup/samples.json)

`quick` is an alias for `pro`. Open `start.html` in Pro or All offline. The client tries the official service and falls back to matching GitHub assets. Select one source with `--source direct` or `--source github`.

Pro includes 901 Chainlink seconds from 21:30:00 through 21:45:00 UTC, including the third close. The 300-second figure in the packaged settlement notes refers to the previous Quick sample. See the [corrected settlement notes](DATA.md#settlement).

Read `[open_ts_ms - 180_000, close_ts_ms)` per market. Begin each outcome at the first complete pre-open `SNAPSHOT` and replay to T=0. For in-play statistics filter `open_ts_ms <= exchange_ts_ms < close_ts_ms`. At the open each outcome has 99 bid and ask levels combined on the exchange clock. Four messages arrived after the open. Use `recv_ts_ns` to check visibility in a simulation.

[DATA.md](DATA.md) separates quantity checks from asynchronous quote comparisons. The 520 updates before the first anchors remain unanchored. Check all 1,934 derived-field corrections in `data/level_changes.csv`. Strict replay gives zero previous-size conflicts and zero native sequence jumps within a market and epoch.

```sh
python3 cli/try_free_sample.py --pack pro --extract preview
python3 cli/try_free_sample.py --pack all --extract research
```

## Use a longer history

Use [the license inspector](https://millibook.com/en/pricing#inspector) to review available dates and table access. In a **separate, private workspace** copy `cli/`, `examples/` and `requirements.txt`. Keep the same layout and enter the key only in the terminal's hidden prompt.

```sh
python3 cli/quant_sync.py --lang en --save-key --status
```

This reads status only. It does not activate a pending key. Confirm the dates, quota and disk space before the first real manifest or signature, which can activate the license. Run this only when ready.

```sh
python3 cli/quant_sync.py --out ./data --verify-sha256
python3 examples/02_depth_and_spread_profile.py
```

Both sources use `data/canon/`. The analysis code stays unchanged. Choose only the tables your license includes. The examples still accept a legacy flat BTC directory via `--data`. The original compatibility files are excluded from both releases. Keep samples and paid data separate. Never publish a key, signed URL or licensed file.

[Agent Skill](.agents/skills/millibook-polymarket-data/SKILL.md) · [Notices & FAQ](FAQ.md) · [LLM reference](llms.txt) · [HTTP API](https://millibook.com/en/docs#api) · [Data notes](DATA.md) · [MIT for code](LICENSE)
