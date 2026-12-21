"""Group a stratified, de-identified excerpt by domain and within-sample wallet alias."""

import argparse
import sys
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parent))
from sample_paths import DEFAULT, files


def aggregate(data):
    fills = pl.read_parquet(files(data, "wallet_fills"))
    if (
        fills.width != 21
        or fills.height != 5000
        or fills["pseudonym"].null_count() != fills.height
        or fills["proxy_wallet"].null_count()
        or not fills["proxy_wallet"].str.contains(r"^wallet_[a-f0-9]{64}$").all()
    ):
        raise ValueError("Expected the complete, de-identified five-domain sample")
    by_domain = (
        fills.group_by("domain")
        .agg(
            pl.len().alias("fills"),
            pl.col("proxy_wallet").n_unique().alias("aliases"),
            pl.col("notional").sum().round(2).alias("observed_notional"),
        )
        .sort("domain")
    )
    if by_domain["fills"].to_list() != [1000] * 5:
        raise ValueError("Unbalanced strata")
    by_alias = (
        fills.group_by(["domain", "proxy_wallet"])
        .agg(
            pl.len().alias("fills"),
            pl.col("market_id").drop_nulls().n_unique().alias("known_markets"),
            pl.col("notional").sum().round(2).alias("observed_notional"),
        )
        .sort(["fills", "proxy_wallet", "domain"], descending=[True, False, False])
    )
    return by_domain, by_alias


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=DEFAULT)
    domain, aliases = aggregate(parser.parse_args().data)
    print(
        "Each stratum contains 1,000 observations. Sample totals cannot estimate market share or returns."
    )
    print(domain)
    print(aliases.head(10).with_columns(pl.col("proxy_wallet").str.head(16)))
