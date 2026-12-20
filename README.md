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
```

| Example | What to inspect |
|---|---|
| 01 · L2 replay | 1,994,830 events in three market partitions. A previous-size conflict invalidates the book until a fresh anchor. Compare snapshot, level and quote checks separately. |
| 02 · Depth and spread | Usable versus observed seconds by outcome, spread in cents and depth in shares. A separate aggregation groups wallet fills by their native domain. |
| 03 · Settlement | Check the 60s Chainlink TWAP at the exact opening and closing seconds. The daily file covers 288 opens and 287 closes. The last close needs the first observation of the next UTC day. |

## Two public archives

| Package | Data from 2026-12-18 UTC | Entry point |
|---|---|---|
| `quick` | BTC 5m, 21:40–21:45, six tables | Open `start.html` offline |
| `all` | BTC 5m, BTC Strike, a FED_MACRO event and independent wallet fills, seven table types | Run the three examples |

The research package includes all five lighter BTC tables for the day. The millisecond BTC book and the four tables per Strike and event segment cover 21:30–21:45. The 5,000-row wallet sample retains all 21 fields and includes 1,000 fills per domain (crypto_updown, crypto_strike, macro_equity, sports and other_event). The sample proportions do not measure market share. Addresses and transaction identifiers are hashed consistently. Nicknames and extended market JSON are null.

The December 18 `oracle_prices` file contains 86,400 native Chainlink seconds with both spot and 60s TWAP. Example 03 joins on `ts_s * 1000 = close_ts_ms`. Gate replay by `recv_ts_ns` and use outcomes only after resolution. See [sources and transition dates](https://millibook.com/en/quality#oracle-coverage).

```sh
python3 cli/try_free_sample.py --lang en --pack quick --extract preview
python3 cli/try_free_sample.py --lang en --pack all --extract research
```

[Quick ZIP · 13.21 MiB](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-chainlink/btc5m-quick-2efa20c51200-20261218.zip) · [Research ZIP · 84.92 MiB](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-chainlink/millibook-all-domains-sample-720669552960-20261218.zip) · [SHA-256 checksums](https://github.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-chainlink/SHA256SUMS.txt)

The current CLI tries the official service first and falls back to GitHub if the catalog or download fails. Use `--source direct` for the official service or `--source github` for the mirror. It checks size and SHA-256 before extraction and rejects conflicting versions.

The downloadable client and the repository pin the GitHub catalog checksum. The client inside the research ZIP verifies the mirror against the official catalog. To use GitHub when the official catalog is unavailable, use the [standalone client](https://millibook.com/try_free_sample.py).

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

[Agent Skill](.agents/skills/millibook-polymarket-data/SKILL.md) · [LLM reference](llms.txt) · [HTTP API](https://millibook.com/en/docs#api) · [Data notes](DATA.md) · [MIT for code](LICENSE)
