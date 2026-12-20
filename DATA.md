# Sample provenance and limits

These excerpts are from Millibook's own capture for 2026-12-18 UTC. The [MIT license](LICENSE) covers software and documentation. The de-identified data is provided for reproducible local research. It conveys no access to the commercial archive. Respect applicable source terms and third-party rights.

## Time and coverage

All intervals are half open. The offline quick view uses 21:40–21:45, including 728,604 events, 600 one-second outcome snapshots, 1,684 in-play trades and 300 rows of each reference. Each one-second chart point sums up to 30 observed levels of the UP book.

The research archive uses 21:30–21:45 for three in-play BTC books, seven BTC Strike markets and a FED_MACRO event. The latter two segments include markets, snapshots, trades and deltas. Their activity is selected by observed clocks. Some reported close times precede observed events. Do not treat them as verified in-play rows or infer close times from the last trade.

The lighter BTC tables span the UTC day. The markets file has 288 scheduled opens, snapshots have 172,800 outcome rows, trades have 630,433 rows and each reference has 86,400 seconds. The trade partition can contain activity outside its corresponding round. Validate market identity and filter to `[open_ts_ms, close_ts_ms)` before aggregating. Both tables with 86,400 records include rows whose individual fields may be missing or carried forward.

## Replay

Keep each venue, market and token separate. The original publisher position is meaningful within an epoch and market. Preserve ties, auxiliary messages and source epoch order. Before 2026-12-14 a digest cannot determine ordering. Use only observations received by the decision clock. Do not infer event availability from the exchange timestamp alone.

The three BTC rounds include 1,994,830 rows. The strict example reports 993,615 native positions and 1,316 auxiliary rows. No sequence jump was observed. Of 6,164 comparable snapshots, all matched both best prices. Of 1,599,098 comparable deltas, 200 disagreed. Of 982 comparable standalone BBO notifications, 840 disagreed. A quote notification can precede the corresponding level change. The example discards state on 856 previous-size conflicts and skips 233,914 updates without a usable anchor. It does not fill missing levels from quotes or subsequent snapshots. These counts describe this excerpt only.

## Settlement

All 288 BTC 5m markets have a resolution timestamp. Use `settlement_outcome` only after `resolved_ts_ms`. Check the market's `oracle_source`, `settlement_regime`, `twap_window_sec` and `tie_rule` before comparing prices.

The BTC `oracle_prices` file is the same 2026-12-18 UTC partition as the licensed archive. All 86,400 observations contain both native Chainlink spot and the official 60-second TWAP for that second. The replay package contains 300 of those seconds. No forward-filled or fallback observations are included. `twap_30s` is null when the native 30-second feed is absent.

Join the TWAP on coin and the exact UTC boundary, with `ts_s * 1000 = open_ts_ms` for `price_to_beat` and `ts_s * 1000 = close_ts_ms` for `settlement_price`. The trading interval excludes the closing tick. A separate boundary check needs that tick. The daily excerpt matches all 288 opens and 287 comparable closes within `max(1e-12, abs(official) * 1e-12)`. The last close falls at midnight on December 19. The quick excerpt also ends just before its closing tick. Leave unavailable prices null.

An earlier event recovered on reconnect becomes visible only when the message arrives. `recv_ts_ns` records the later receipt when both sides are present. A one-sided observation never borrows the other side from another second. A local average of spot prices cannot reproduce the published TWAP.

`POLYBOLT_CHAINLINK` identifies the native stream for this excerpt. Historical partitions can contain `RTDS_CHAINLINK` and the separate `RTDS_CRYPTO_PRICES` feed. `BINANCE_VISION_1M_FALLBACK` and `BINANCE_INDEX_CB_FALLBACK` are secondary references. Exclude them from Chainlink settlement checks. See [the coverage report](https://millibook.com/en/quality#oracle-coverage) for the transition and the six-day comparison.

## Wallet privacy

The independent wallet sample includes 5,000 fills, with 1,000 from each of five domains (crypto_updown, crypto_strike, macro_equity, sports and other_event). These counts reflect deliberate sampling. Some market keys are absent. Do not force a join to the BTC excerpt. All 21 fields remain. Deterministic digests replace wallet addresses and transaction hashes, including the identical trade ID. Nicknames and market extensions are null. Do not try to identify participants.

## Verifying files

From the `data` directory run `shasum -a 256 -c SHA256SUMS.txt` on macOS or `sha256sum -c SHA256SUMS.txt` on Linux. Release asset checksums use the release directory. Only `data/canon/` enters the two ZIPs.
