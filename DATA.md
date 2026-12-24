# Sample provenance and limits

These excerpts are from Millibook's own capture for 2026-12-18 UTC. The [MIT license](LICENSE) covers software and documentation. The de-identified data is provided for reproducible local research. It conveys no access to the commercial archive. Respect applicable source terms and third-party rights.

## Time and coverage

All dates refer to 2026-12-18 UTC. The five independent archives are Lite, Pro,
Smart Money, Pre-open and All. Each archive has its own README and checksums.
The All archive contains all 21 Parquet partitions, including the pre-open sample.

* Lite and All contain the full BTC 5m day. There are 288 markets, 172,800 outcome
  snapshots, 630,433 trades and 86,400 rows in each reference table. Match trades
  by market and filter their timestamps before counting in-play activity. In
  `book_snapshots_1s`, `ts_s` labels the `[ts_s, ts_s + 1s)` one-second bucket
  (`recv_ts_ns == ts_s * 1e9` is the bucket open label while `exchange_ts_ms` records
  the last book update inside that second, median `+998ms`); causal decision checks at
  clock `t` must only read completed prior buckets (`(ts_s + 1) * 1e9 <= t`) or use
  millisecond `book_deltas.recv_ts_ns` for sub-second timing.
* Pro and All contain three BTC books at 21:30, 21:35 and 21:40. Pro supplies
  three matching markets, their in-play trades, 1,800 one-second snapshots,
  900 CEX seconds and 901 oracle seconds including the final close.
* All also has seven BTC Strike markets and one FED event with snapshots and trades
  observed at 21:30–21:45. Their reported clocks can precede recorded activity.
  Their opening streams are unavailable in this excerpt, so only BTC 5m has L2 events.
* Pre-open and All include BTC and ETH 5m from 21:00 to 22:00. There are 24 markets,
  48 two-sided native anchors, 736,724 events and 4,800 token-second observations.
  Use event_index in each market. Only applied rows can change the book.
  Example 05 replays by apply_ns and compares all ten levels every second from
  T-100s through T-1s. It checks 634,912 applied level updates through the last grid point.
* Smart Money and All contain the five equal wallet strata described below.
  Compact and standalone Parquet encodings can differ while preserving identical rows.

## Replay

Filter ordinary statistics with `open_ts_ms <= exchange_ts_ms < close_ts_ms`.
For L2 use `open_ts_ms - 180_000 <= exchange_ts_ms < close_ts_ms` per market.
Keep each outcome separate. Start from its first complete native SNAPSHOT before
the open. DELTA replaces a level with its absolute new_size. Zero deletes it.
Check prev_size first. Use the original epoch and sequence within a market, preserving
ties and auxiliary messages. Never infer depth from a quote or a later observation.
No interpolated frames or synthetic opening snapshots are used.

The regular feed begins near T-60s. Earlier events use the same native outcomes,
clocks and sequence positions in the pre-open archive. Unavailable analytics
remain null on the projected prefix. A late snapshot retains its native sequence
position. The first snapshot arrives at T-175.874s, T-176.265s and T-175.318s
on the exchange clock. The 520 earlier unanchored updates are retained with
unknown previous sizes. All 2,102,036 anchored level updates pass a strict
previous-quantity replay. Of 2,110,904 rows, 116,074 are pre-open and 1,994,830
are in-play. There are 1,051,279 distinct native positions, zero jumps within
a market and epoch, and 1,620 auxiliary rows without native positions.

Two derived fields have a reversible reconciliation in `data/level_changes.csv`.
For 828 rows the pre-open feed supplies a previous quantity and difference for
the exact market, token, position, price, side, exchange time and absolute size.
For 1,106 in-play deletes with zero recorded old size and difference, the preceding
level supplies the old quantity and its negation. All snapshots, prices, absolute
quantities and native sequence numbers are preserved. These figures describe the
sample after reconciliation, not a guarantee about other dates or source partitions.

Example 01 distinguishes level continuity from asynchronous quote comparisons.
All 6,606 comparable snapshots match. There are 1,014 differences among 1,948,348
comparable delta quotes and 1,268 among 1,590 comparable auxiliary best-price
messages. A quote may lead the corresponding level change. These messages never
repair the book. At T=0 the UP bid/ask depths are 56/43, 36/63 and 49/50.
DOWN has 43/56, 63/36 and 50/49. Each frame uses rows strictly before its exchange
timestamp. Four messages dated before the open arrived after the open. For a
point-in-time simulation also require recv_ts_ns at or before the decision clock.

## Settlement

All 288 BTC 5m markets have a resolution timestamp. Use `settlement_outcome` only after `resolved_ts_ms`. Check the market's `oracle_source`, `settlement_regime`, `twap_window_sec` and `tie_rule` before comparing prices.

Lite and All use the full 2026-12-18 UTC BTC `oracle_prices` partition. All 86,400 observations contain both native Chainlink spot and the official 60-second TWAP for that second. No forward-filled or fallback observations are included. `twap_30s` is null when the native 30-second feed is absent.

Pro includes **901 consecutive oracle observations** from 21:30:00 through 21:45:00 UTC, inclusive. The first 900 seconds cover trading. The last observation lets you check the third close. All three opening and all three closing TWAPs match the corresponding market values. The 300-second excerpt mentioned in the embedded settlement notes belongs to the previous standalone Quick sample. The current `quick` alias selects Pro.

Join the TWAP on coin and the exact UTC boundary, with `ts_s * 1000 = open_ts_ms` for `price_to_beat` and `ts_s * 1000 = close_ts_ms` for `settlement_price`. The trading interval excludes the closing tick. A separate boundary check needs that tick. The daily excerpt matches all 288 opens and 287 comparable closes within `max(1e-12, abs(official) * 1e-12)`. The last close falls at midnight on December 19. Leave the unavailable closing price null when joining that daily partition.

An earlier event recovered on reconnect becomes visible only when the message arrives. `recv_ts_ns` records the later receipt when both sides are present. A one-sided observation never borrows the other side from another second. A local average of spot prices cannot reproduce the published TWAP.

`POLYBOLT_CHAINLINK` identifies the native stream for this excerpt. Historical partitions can contain `RTDS_CHAINLINK` and the separate `RTDS_CRYPTO_PRICES` feed. `BINANCE_VISION_1M_FALLBACK` and `BINANCE_INDEX_CB_FALLBACK` are secondary references. Exclude them from Chainlink settlement checks. See [the coverage report](https://millibook.com/en/quality#oracle-coverage) for the transition and the six-day comparison.

## Wallet privacy

The independent wallet sample includes 5,000 fills, with 1,000 from each of five domains (crypto_updown, crypto_strike, macro_equity, sports and other_event). These counts reflect deliberate sampling. Some market keys are absent. Do not force a join to the BTC excerpt. All 21 fields remain. Deterministic digests replace wallet addresses and transaction hashes, including the identical trade ID. Nicknames and market extensions are null. Do not try to identify participants.

## Verifying files

From the `data` directory run `shasum -a 256 -c SHA256SUMS.txt` on macOS or `sha256sum -c SHA256SUMS.txt` on Linux. Release asset checksums use the release directory. The older flat test fixtures are excluded from all five ZIPs.
