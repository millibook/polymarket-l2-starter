"""Build each outcome from pre-open SNAPSHOTs, checking every anchored previous quantity.

For in-play statistics filter open_ts_ms <= exchange_ts_ms < close_ts_ms.
For depth start at T-180s, wait for each native SNAPSHOT and keep the
pre-open changes. T=0 here uses exchange time. A simulation must also check
recv_ts_ns. Do not use a later observation to fill an earlier frame.
"""

from __future__ import annotations

import argparse
import sys
from collections import Counter
from math import isclose, isfinite
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
from datetime import UTC

from sample_paths import DEFAULT as SAMPLE
from sample_paths import files

KEY = ("venue", "market_id", "token_id")
FIELDS = (
    *KEY,
    "event_type",
    "exchange_ts_ms",
    "gap_reset",
    "side",
    "price",
    "prev_size",
    "new_size",
    "bid_prices",
    "bid_sizes",
    "ask_prices",
    "ask_sizes",
    "best_bid",
    "best_ask",
)


def ordered(frame: pl.DataFrame) -> tuple[pl.DataFrame, str]:
    """Preserve auxiliary messages and compare native sequence values within one epoch."""
    native = {"epoch", "seq"}
    if not native.intersection(frame.columns):
        if not frame["exchange_ts_ms"].is_sorted():
            raise ValueError("A sequence-free excerpt must preserve source chronology")
        return frame.select(FIELDS), "stable export order (no native sequence columns)"
    if not native.issubset(frame.columns):
        raise ValueError("Incomplete native ordering metadata")
    if all(frame[n].null_count() == len(frame) for n in native):
        return frame.select(FIELDS), "stable export order (no native sequence values)"
    if not frame.schema["seq"].is_integer() or not (
        frame.schema["epoch"] == pl.String or frame.schema["epoch"].is_integer()
    ):
        raise ValueError(
            "Expected an opaque or numeric epoch and integer sequence values"
        )
    selected = frame.select(*FIELDS, "epoch", "seq")
    if selected.filter(
        (pl.col("epoch").is_null() != pl.col("seq").is_null())
        | (pl.col("seq") < 0)
        | (
            pl.col("seq").is_null()
            & ~pl.col("event_type").is_in(
                ["SNAPSHOT", "GAP_RESET", "BBO", "TICK_CHANGE"]
            )
        )
    ).height:
        raise ValueError("Partial sequence identity or unsequenced price update")
    if selected.schema["epoch"].is_integer() and not selected["seq"].null_count():
        return selected.sort(
            ["epoch", "seq"], maintain_order=True
        ), "native (epoch, seq)"
    # Opaque epochs have no sortable chronology. Preserve the producer's epoch
    # order. Never sort auxiliary rows to the front or end of the excerpt.
    indexed = selected.drop_nulls(["seq"]).select("epoch", "seq")
    if not len(indexed):
        raise ValueError("No native positions")
    epochs = indexed["epoch"].rle().struct.field("value")
    if epochs.n_unique() != len(epochs):
        raise ValueError("Ambiguous interleaved epochs")
    if not selected["seq"].null_count():
        parts = selected.partition_by("epoch", maintain_order=True)
        return pl.concat(
            [part.sort("seq", maintain_order=True) for part in parts]
        ), "native (epoch, seq)"
    if indexed.filter(
        (pl.col("epoch") == pl.col("epoch").shift())
        & (pl.col("seq") < pl.col("seq").shift())
    ).height:
        raise ValueError("Out-of-order position around unsequenced events")
    return selected, "native (epoch, seq) with source-ordered auxiliary events"


def snapshot(row: dict) -> dict | None:
    book = {}
    for side in ("bid", "ask"):
        prices, sizes = row[side + "_prices"], row[side + "_sizes"]
        if prices is None or sizes is None or len(prices) != len(sizes):
            return None
        levels = {}
        for price, size in zip(prices, sizes, strict=True):
            if (
                price is None
                or size is None
                or not 0 <= price <= 1
                or not isfinite(size)
                or size < 0
            ):
                return None
            if price in levels:
                return None
            if size:
                levels[price] = size
        book[side.upper()] = levels
    return book


def replay(frame: pl.DataFrame):
    """Small in-memory fixture. Keep opaque epochs scoped to their own market."""
    books, counts, modes = {}, Counter(), set()
    for part in frame.partition_by(["venue", "market_id"], maintain_order=True):
        events, mode = ordered(part)
        _apply(events, books, counts, {})
        modes.add(mode)
    return books, counts, " / ".join(sorted(modes))


def _apply(events, books, counts, state):
    # This state survives Parquet and Arrow batch boundaries within one market.
    # Identical retransmissions are safe to coalesce. Distinct levels in a single
    # source message remain distinct. Conflicts within a level fail closed.
    previous_position = state.get("position")
    message = state.setdefault("message", {})
    epochs = state.setdefault("epochs", set())
    for row in events.iter_rows(named=True):
        key = tuple(row[k] for k in KEY)
        if any(k is None for k in key):
            raise ValueError("Incomplete book identity")
        kind = row["event_type"]
        if "opening" in state:
            state["opening"].observe(row, books, key)
        if "epoch" in row and row["epoch"] is None:
            counts["auxiliary"] += 1
        if row.get("epoch") is not None:
            position = row["epoch"], row["seq"]
            if position != previous_position:
                if (
                    previous_position
                    and previous_position[0] == position[0]
                    and position[1] < previous_position[1]
                ):
                    raise ValueError("Out-of-order native position")
                if (
                    previous_position
                    and previous_position[0] != position[0]
                    and position[0] in epochs
                ):
                    raise ValueError("Reused epoch")
                epochs.add(position[0])
                counts["native_positions"] += 1
                if (
                    previous_position
                    and previous_position[0] == position[0]
                    and position[1] > previous_position[1] + 1
                ):
                    counts["sequence_jumps"] += 1
                    books.clear()
                # A new capture epoch cannot inherit a prior book. A missing
                # sequence number alone may simply belong to another market.
                if previous_position and previous_position[0] != position[0]:
                    counts["epoch_resets"] += 1
                    books.clear()
                message.clear()
                previous_position = position
            identity = key, kind, row["side"], row["price"]
            if identity in message:
                if row != message[identity]:
                    raise ValueError(
                        "Conflicting events for a native position and level"
                    )
                counts["duplicates"] += 1
                continue
            message[identity] = row
        if row["gap_reset"] or kind == "GAP_RESET":
            books.pop(key, None)
            counts["gap_resets"] += 1
        if kind == "GAP_RESET":
            continue
        if kind == "SNAPSHOT":
            anchor = snapshot(row)
            if anchor is None:
                counts["bad_anchors"] += 1
                books.pop(key, None)
                continue
            counts["snapshots"] += 1
            books[key] = anchor
        elif key not in books:
            counts["unanchored"] += 1
            continue
        elif kind == "DELTA":
            levels = books[key].get(row["side"])
            px, size, prev = row["price"], row["new_size"], row["prev_size"]
            if (
                levels is None
                or px is None
                or not 0 <= px <= 1
                or size is None
                or not isfinite(size)
                or size < 0
                or prev is None
                or not isclose(levels.get(px, 0), prev, rel_tol=1e-9, abs_tol=1e-8)
            ):
                counts["invalid_updates"] += 1
                books.pop(key)
                continue
            if size:
                levels[px] = size
            else:
                levels.pop(px, None)
            counts["updates"] += 1
        elif kind != "BBO":
            counts["other"] += 1
            continue
        book = books[key]
        # A null best quote is unavailable, so it cannot establish a successful check.
        if row["best_bid"] is None or row["best_ask"] is None:
            counts["no_quote"] += 1
            continue
        bid, ask = max(book["BID"], default=None), min(book["ASK"], default=None)
        ok = (
            bid is not None
            and ask is not None
            and isclose(bid, row["best_bid"], abs_tol=1e-10)
            and isclose(ask, row["best_ask"], abs_tol=1e-10)
        )
        counts[kind + ("_match" if ok else "_mismatch")] += 1
    state["position"] = previous_position


def millisecond_checks(frame: pl.DataFrame) -> Counter:
    """Compare the last delta per token and exchange millisecond.

    Replay absolute size replacements independently of the strict previous-size
    diagnostic. Save the comparison at the delta, before any later snapshot can
    change it. Do not use reported quotes to set or repair book levels.
    """
    events, _ = ordered(frame)
    books, last, counts = {}, {}, Counter()
    epoch = timestamp = None
    for row in events.iter_rows(named=True):
        now = row["exchange_ts_ms"]
        if now is None or (timestamp is not None and now < timestamp):
            raise ValueError("Millisecond check requires chronological event times")
        if now != timestamp:
            counts.update(last.values())
            last.clear()
            timestamp = now
        if row.get("epoch") is not None:
            if epoch is not None and epoch != row["epoch"]:
                books.clear()
            epoch = row["epoch"]
        key = tuple(row[k] for k in KEY)
        kind = row["event_type"]
        if row["gap_reset"] or kind == "GAP_RESET":
            books.pop(key, None)
        if kind == "SNAPSHOT":
            anchor = snapshot(row)
            if anchor is None:
                books.pop(key, None)
            else:
                books[key] = anchor
            continue
        if kind != "DELTA":
            continue
        if key not in books:
            last[key] = "unanchored"
            continue
        book = books[key]
        levels = book.get(row["side"])
        px, size = row["price"], row["new_size"]
        if (
            levels is None
            or px is None
            or not 0 <= px <= 1
            or size is None
            or not isfinite(size)
            or size < 0
        ):
            raise ValueError("Invalid price level")
        if size:
            levels[px] = size
        else:
            levels.pop(px, None)
        if row["best_bid"] is None or row["best_ask"] is None:
            last[key] = "unpriced"
            continue
        bid, ask = max(book["BID"], default=None), min(book["ASK"], default=None)
        ok = (
            bid is not None
            and ask is not None
            and isclose(bid, row["best_bid"], abs_tol=1e-10)
            and isclose(ask, row["best_ask"], abs_tol=1e-10)
        )
        last[key] = "match" if ok else "mismatch"
    counts.update(last.values())
    return counts


class Opening:
    """Capture the ladder just BEFORE each UTC second. At T=0 only earlier rows count."""

    def __init__(self, market, collect_frames):
        self.start = market["open_ts_ms"]
        self.stop = market["close_ts_ms"]
        self.tokens = [market["token_up_id"], market["token_down_id"]]
        self.next = -180
        self.frames = [] if collect_frames else None
        self.depth = []
        self.last = self.start - 180000
        self.late = 0
        self.events = 0
        self.unanchored_live = 0

    def observe(self, row, books, key):
        ts = row["exchange_ts_ms"]
        if not self.last <= ts < self.stop or key[2] not in self.tokens:
            raise ValueError("Unordered or out-of-window warm-up")
        if not self.events and ts >= self.start - 175000:
            raise ValueError("Short warm-up")
        self.events += 1
        self.last = ts
        if ts < self.start and row["recv_ts_ns"] >= self.start * 1_000_000:
            self.late += 1
        while self.next < 300 and self.start + self.next * 1000 <= ts:
            if self.next == 0 or self.frames is not None:
                pair = [books.get((key[0], key[1], token)) for token in self.tokens]
                if self.next == 0:
                    for book in pair:
                        if (
                            not book
                            or not book["BID"]
                            or not book["ASK"]
                            or max(book["BID"]) >= min(book["ASK"])
                        ):
                            raise ValueError("Missing two-sided pre-open depth")
                        self.depth.append([len(book["BID"]), len(book["ASK"])])
                if self.frames is not None:
                    self.frames.append(
                        [
                            [
                                sorted(book["BID"].items(), reverse=True),
                                sorted(book["ASK"].items()),
                            ]
                            if book
                            else None
                            for book in pair
                        ]
                    )
            self.next += 1
        if ts >= self.start and row["event_type"] == "DELTA" and key not in books:
            self.unanchored_live += 1

    def result(self):
        if len(self.depth) != 2 or self.next != 300 or self.unanchored_live:
            raise ValueError("Incomplete market replay")
        summary = {
            "start": self.start // 1000,
            "depth": self.depth,
            "late": self.late,
            "events": self.events,
        }
        if self.frames is not None:
            summary["frames"] = self.frames
        return summary


def warm_replay(data, *, collect_frames=False):
    """Strict regression for this three-round release. The generic reader also supports older data."""
    refs = pl.read_parquet(
        files(data, "markets"),
        columns=[
            "venue",
            "market_id",
            "token_up_id",
            "token_down_id",
            "open_ts_ms",
            "close_ts_ms",
        ],
    )
    markets = {(r["venue"], r["market_id"]): r for r in refs.iter_rows(named=True)}
    reports = []
    counts = stream(
        files(data, "book_deltas"),
        market_info=markets,
        reports=reports,
        collect_frames=collect_frames,
    )
    reports.sort(key=lambda r: r["start"])
    if [r["start"] for r in reports] != [1797629400, 1797629700, 1797630000]:
        raise ValueError("Expected three UTC rounds at 21:30, 21:35 and 21:40")
    if (
        counts["events"] != 2110904
        or counts["native_positions"] != 1051279
        or counts["unanchored"] != 520
        or any(
            counts[k]
            for k in (
                "sequence_jumps",
                "gap_resets",
                "epoch_resets",
                "invalid_updates",
                "bad_anchors",
                "SNAPSHOT_mismatch",
                "duplicates",
            )
        )
    ):
        raise ValueError("Unexpected sequence, quantity, depth or row count")
    return counts, reports


def stream(paths, *, market_info=None, reports=None, collect_frames=False):
    """Read chronological batches. A new UTC partition requires a fresh anchor."""
    counts = Counter()
    for path in paths:
        markets = {}
        source = pq.ParquetFile(path)
        native = {"epoch", "seq"}.intersection(source.schema_arrow.names)
        if len(native) == 1:
            raise ValueError("Incomplete sequence metadata")
        # Check nullability once per file. An auxiliary-only batch is valid.
        modern = native and any(
            batch.column(0).null_count < len(batch)
            or batch.column(1).null_count < len(batch)
            for batch in source.iter_batches(columns=["epoch", "seq"])
        )
        columns = [*FIELDS, *(("epoch", "seq") if modern else ())]
        if market_info is not None:
            columns.append("recv_ts_ns")
        for batch in source.iter_batches(batch_size=32768, columns=columns):
            frame = pl.from_arrow(batch)
            counts["events"] += len(frame)
            if (
                modern
                and frame.filter(
                    (pl.col("epoch").is_null() != pl.col("seq").is_null())
                    | (pl.col("seq") < 0)
                    | (pl.col("seq").is_null() & (pl.col("event_type") == "DELTA"))
                ).height
            ):
                raise ValueError("Invalid native sequence pair")
            for key, part in frame.partition_by(
                ["venue", "market_id"], as_dict=True, maintain_order=True
            ).items():
                if key not in markets:
                    markets[key] = ({}, {})
                    if market_info is not None:
                        markets[key][1]["opening"] = Opening(
                            market_info[key], collect_frames
                        )
                books, state = markets[key]
                # Opaque epochs and auxiliary events keep their published order.
                _apply(part, books, counts, state)
        if reports is not None:
            reports.extend(state["opening"].result() for _, state in markets.values())
        counts["market_partitions"] += len(markets)
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=SAMPLE)
    parser.add_argument(
        "--strict", action="store_true", help="Require the complete three-round warm-up"
    )
    args = parser.parse_args()
    parser_root = args.data.parent if args.data.name == "canon" else args.data
    if args.strict or (parser_root / "level_changes.csv").is_file():
        from datetime import datetime, timezone

        counts, reports = warm_replay(args.data)
        for r in reports:
            when = datetime.fromtimestamp(r["start"], UTC).strftime("%H:%M")
            print(
                f"{when} UTC · T=0 bids/asks UP and DOWN {r['depth']} · received after open {r['late']}"
            )
        print("T-180s warm-up · 0 previous-size conflicts · 0 native sequence jumps")
        print(
            "Exchange-time opening. Check recv_ts_ns separately for point-in-time research."
        )
    else:
        counts = stream(files(args.data, "book_deltas"))
    print(
        f"{counts['events']:,} events across {counts['market_partitions']:,} market partitions"
    )
    print(
        f"Native positions {counts['native_positions']:,} · jumps {counts['sequence_jumps']:,} · "
        f"auxiliary events {counts['auxiliary']:,}"
    )
    print("Strict event replay (invalidate on previous-size conflict)")
    for kind in ("SNAPSHOT", "DELTA", "BBO"):
        hits, misses = counts[kind + "_match"], counts[kind + "_mismatch"]
        print(
            f"{kind:8} BBO checks {hits:,}/{hits + misses:,} matched · {misses:,} differed"
        )
    for label in (
        "gap_resets",
        "epoch_resets",
        "unanchored",
        "invalid_updates",
        "bad_anchors",
        "no_quote",
        "duplicates",
        "other",
    ):
        print(f"{label}: {counts[label]:,}")
    if (
        not counts["SNAPSHOT_match"]
        or counts["SNAPSHOT_mismatch"]
        or counts["bad_anchors"]
    ):
        raise SystemExit("Full snapshot BBO verification failed")


if __name__ == "__main__":
    main()
