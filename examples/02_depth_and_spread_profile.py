"""Profile observed one-second liquidity, without filling empty or crossed quotes."""

from __future__ import annotations

import argparse
from pathlib import Path

import polars as pl

import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from sample_paths import DEFAULT as SAMPLE, files


def profile(data: Path, levels: int = 30) -> pl.DataFrame:
    if not 1 <= levels <= 30:
        raise ValueError("Select 1–30 levels")
    snapshots = pl.read_parquet(data)
    dimensions = ["venue", "market_id", "token_id", "ts_s"]
    if snapshots.select(dimensions).is_duplicated().any():
        raise ValueError("More than one book per token and second")
    valid = (
        (pl.col("best_ask") >= pl.col("best_bid"))
        & (pl.col("best_bid") >= 0)
        & (pl.col("best_ask") <= 1)
        & (pl.col("bid_sizes").list.len() > 0)
        & (pl.col("ask_sizes").list.len() > 0)
        & (pl.col("bid_sizes").list.len() == pl.col("bid_prices").list.len())
        & (pl.col("ask_sizes").list.len() == pl.col("ask_prices").list.len())
    )
    rows = snapshots.with_columns(
        valid.fill_null(False).alias("usable"),
        ((pl.col("best_ask") - pl.col("best_bid")) * 100).alias("spread_cents"),
        *[
            pl.col(side + "_sizes").list.head(levels).list.sum().alias(side + "_shares")
            for side in ("bid", "ask")
        ],
    )
    return (
        rows.group_by("token_side")
        .agg(
            pl.len().alias("seen"),
            pl.col("usable").sum().alias("usable"),
            pl.col("spread_cents")
            .filter("usable")
            .median()
            .round(4)
            .alias("p50_cents"),
            pl.col("spread_cents")
            .filter("usable")
            .quantile(0.95)
            .round(4)
            .alias("p95_cents"),
            *[
                pl.col(side + "_shares")
                .filter("usable")
                .median()
                .round(2)
                .alias(side + "_p50")
                for side in ("bid", "ask")
            ],
        )
        .sort("token_side")
    )


def wallet_counts(data: Path):
    paths = files(data, "wallet_fills", required=False)
    if paths and "domain" in pl.read_parquet_schema(paths[0]):
        return (
            pl.scan_parquet(paths)
            .group_by("domain")
            .agg(
                pl.len().alias("fills"),
                pl.col("proxy_wallet").n_unique().alias("aliases"),
            )
            .sort("domain")
            .collect()
        )
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=SAMPLE)
    parser.add_argument("--levels", type=int, default=30)
    args = parser.parse_args()
    print(f"Depth in shares across up to {args.levels} observed levels per side")
    for path in files(args.data, "book_snapshots_1s"):
        stats = profile(path, args.levels)
        if not stats.height or not stats["usable"].sum():
            raise SystemExit("No usable observations")
        for row in stats.iter_rows(named=True):
            print(path.stem, " · ".join(f"{key}={value}" for key, value in row.items()))
    wallets = wallet_counts(args.data)
    if wallets is not None:
        print(
            "Observed fills per domain. The sample is stratified, not volume weighted."
        )
        for row in wallets.iter_rows():
            print(*row)


if __name__ == "__main__":
    main()
