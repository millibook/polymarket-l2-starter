"""Resolve BTC 5m partitions relative to one --data root. Never mix two sources."""

from pathlib import Path

DEFAULT = Path(__file__).resolve().parents[1] / "data"


def files(root: Path, table: str, *, required=True) -> list[Path]:
    root = Path(root)
    canon = root if root.name == "canon" else root / "canon"
    if canon.is_dir():
        if table in ("oracle_prices", "cex_leadlag_dvol"):
            part = canon / "shared_ref" / table / "BTC"
        elif table == "wallet_fills":
            part = canon / "smart_money" / "poly" / table
        else:
            part = canon / "crypto_updown" / "poly" / "BTC" / "5m" / table
        found = sorted(part.glob("????-??-??.parquet"))
    else:
        # Both layouts of the original offline quick preview are read-only.
        found = []
        for parent in (root / "sample_btc5m", root):
            path = parent / (table + ".parquet")
            if path.is_file():
                found.append(path)
                break
    if required and not found:
        raise FileNotFoundError(
            f"No {table} partitions. Check --data and your product scope."
        )
    return found
