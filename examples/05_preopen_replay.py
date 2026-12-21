"""Replay the native T-100s anchor through T-1s. Compare both sides at every second."""

from __future__ import annotations

import argparse
from collections import Counter
from pathlib import Path

import polars as pl

DAY = "2026-12-18"
ROOT = Path(__file__).resolve().parents[1] / "data"
LEVELS = ("bid_prices", "bid_sizes", "ask_prices", "ask_sizes")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def ladder(bp, bz, ap, az):
    sides = {}
    for name, prices, sizes in (("BID", bp, bz), ("ASK", ap, az)):
        require(
            len(prices) == len(set(prices))
            and all(0 <= p <= 1 for p in prices)
            and all(0 < z < float("inf") for z in sizes),
            "Invalid full anchor",
        )
        sides[name] = dict(zip(prices, sizes, strict=True))
    return sides


def replay(side, anchor, events, seconds, opening):
    require(
        anchor["anchor_origin"] == "NATIVE"
        and anchor["anchor_ts_ms"] == opening - 100_000,
        "Missing native T-100s anchor",
    )
    book = ladder(*(anchor[k] for k in LEVELS))
    last = anchor["last_event_index"]
    changes = events.filter(pl.col("event_index") > last).sort("event_index")
    columns = (
        "event_index",
        "apply_ns",
        "event_type",
        "applied",
        "side",
        "price",
        "prev_size",
        "new_size",
        *LEVELS,
    )
    stream = changes.select(columns).iter_rows()
    change = next(stream, None)
    stats = Counter()
    frames = seconds.sort("offset_s")
    require(
        frames["offset_s"].to_list() == list(range(-100, 0)), "Incomplete second grid"
    )
    for row in frames.iter_rows(named=True):
        cutoff = (opening + row["offset_s"] * 1000) * 1_000_000
        require(
            cutoff == row["asof_ns"] and row["anchor_origin"] == "NATIVE", "Wrong clock"
        )
        # apply_ns is the observation clock. A late row cannot be used early.
        while change and change[1] <= cutoff:
            i, _, event, applied, direction, price, prev, size, *levels = change
            if applied:
                if event == "SNAPSHOT":
                    book = ladder(*levels)
                elif event == "DELTA":
                    values = book[direction]
                    require(values.get(price, 0) == prev, "Previous quantity mismatch")
                    require(0 <= size < float("inf"), "Invalid quantity")
                    if size:
                        values[price] = size
                    else:
                        values.pop(price, None)
                    stats["updates"] += 1
                else:
                    raise ValueError("Unexpected book event")
                last = i
            change = next(stream, None)
        require(row["last_event_index"] == last, "Unexpected event boundary")
        for name, values in book.items():
            prices = sorted(values, reverse=name == "BID")[:10]
            require(
                prices == row[name.lower() + "_prices"]
                and [values[p] for p in prices] == row[name.lower() + "_sizes"],
                f"{side} top-10 mismatch at {row['offset_s']}s",
            )
        stats["seconds"] += 1
    return stats


def verify(root):
    canon = root if root.name == "canon" else root / "canon"
    total, opens = Counter(), []
    for coin in ("BTC", "ETH"):
        folder = canon / "crypto_preopen" / "poly" / coin / "5m"

        def read(kind, folder=folder, coin=coin):
            frame = pl.read_parquet(folder / kind / (DAY + ".parquet"))
            require(
                frame["coin"].unique().to_list() == [coin]
                and frame["period"].unique().to_list() == ["5m"],
                "Unexpected instrument",
            )
            return frame

        markets = read("markets").sort("open_ts_ms")
        anchors, deltas, seconds = map(
            read, ("preopen_anchors", "preopen_deltas", "preopen_1s")
        )
        require(
            len(anchors) == len(markets) * 2
            and len(seconds) == len(markets) * 200
            and len(deltas) == markets["preopen_event_rows"].sum()
            and not deltas["mirror_update"].any(),
            "Missing or mirrored data",
        )
        opens.append(markets["open_ts_ms"].to_list())
        for m in markets.iter_rows(named=True):
            require(
                m["preopen_status"] == "REPLAY_OK"
                and m["source_tier"] == "NATIVE_DUAL_FULL"
                and not any(
                    m[k]
                    for k in (
                        "seq_gaps_in_t100",
                        "full_book_mismatches",
                        "bbo_mismatches",
                    )
                ),
                "Unverified source",
            )
            same = pl.col("market_id") == m["market_id"]
            events = deltas.filter(same).sort("event_index")
            require(
                events.height == m["preopen_event_rows"]
                and events["apply_ns"].is_sorted()
                and events["event_index"].to_list() == list(range(1, len(events) + 1)),
                "Event gap",
            )
            for side in ("UP", "DOWN"):
                own = (
                    same
                    & (pl.col("token_side") == side)
                    & (pl.col("token_id") == m["token_" + side.lower() + "_id"])
                )
                a = anchors.filter(own)
                require(len(a) == 1, "Expected one anchor")
                total.update(
                    replay(
                        side,
                        a.row(0, named=True),
                        events.filter(own),
                        seconds.filter(own),
                        m["open_ts_ms"],
                    )
                )
            total["events"] += len(events)
            total["markets"] += 1
    first = 1797627600000
    require(
        opens[0] == opens[1] == list(range(first, first + 3600000, 300000)),
        "Expected all 24 paired markets",
    )
    return total


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=ROOT)
    counts = verify(parser.parse_args().data)
    print(
        f"{counts['markets']} markets · {counts['events']:,} events · {counts['seconds']:,} token-seconds"
    )
    print(
        f"T-100s to T-1s · {counts['updates']:,} checked updates · 0 previous-size conflicts · 0 top-10 differences"
    )
