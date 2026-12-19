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

All 288 BTC rounds have an official resolution timestamp. Wait for `resolved_ts_ms` before using `settlement_outcome`. The three selected rounds resolved after the end of each market. The reported 60s TWAP is a reference. A fallback feed or a sampled mean cannot establish the official settlement. Read `oracle_source`, `settlement_regime` and `tie_rule` per market.

## Wallet privacy

The independent wallet sample includes 5,000 fills, with 1,000 from each of five domains (crypto_updown, crypto_strike, macro_equity, sports and other_event). These counts reflect deliberate sampling. Some market keys are absent. Do not force a join to the BTC excerpt. All 21 fields remain. Deterministic digests replace wallet addresses and transaction hashes, including the identical trade ID. Nicknames and market extensions are null. Do not try to identify participants.

## Verifying files

From the `data` directory run `shasum -a 256 -c SHA256SUMS.txt` on macOS or `sha256sum -c SHA256SUMS.txt` on Linux. Release asset checksums use the release directory. Only `data/canon/` enters the two ZIPs.
