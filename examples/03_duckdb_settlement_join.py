"""Retrospectively check resolved BTC 5m markets against same-second Chainlink TWAPs."""

from __future__ import annotations

import argparse
import sys
from collections import Counter
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent))
from sample_paths import DEFAULT as SAMPLE, files


def settlement(data: Path):
    with duckdb.connect(":memory:") as db:
        db.execute("SET threads = 2")
        for name, table in (("archive", "markets"), ("quotes", "oracle_prices")):
            db.read_parquet(
                [str(p) for p in files(data, table)], union_by_name=True
            ).create_view(name)

        # Market partitions can overlap. Do not count a repeated settlement twice.
        if db.sql("""
            SELECT 1 FROM archive GROUP BY venue, market_id
            HAVING count(DISTINCT settlement_outcome) > 1
                OR count(DISTINCT settlement_price) > 1
                OR count(DISTINCT price_to_beat) > 1 LIMIT 1
        """).fetchall():
            raise ValueError("Conflicting official market records")
        db.execute("""
            CREATE VIEW markets AS
            SELECT * FROM archive
            WHERE resolved_ts_ms IS NOT NULL AND settlement_outcome IS NOT NULL
              AND settlement_regime = 'POLYBOLT_CHAINLINK_TWAP60'
              AND twap_window_sec = 60
              AND oracle_source LIKE '%chain.link/streams/%-usd-twap-60s-streams%'
            QUALIFY row_number() OVER (
                PARTITION BY venue, market_id
                ORDER BY settlement_price IS NULL, resolved_ts_ms DESC
            ) = 1
        """)
        db.execute("""
            CREATE VIEW native AS
            SELECT coin, ts_s, twap_60s, recv_ts_ns
            FROM quotes
            WHERE source = 'POLYBOLT_CHAINLINK' AND is_carried_forward IS FALSE
              AND twap_60s IS NOT NULL AND recv_ts_ns IS NOT NULL
        """)
        if db.sql("""
            SELECT 1 FROM native GROUP BY coin, ts_s HAVING count(*) > 1 LIMIT 1
        """).fetchall():
            raise ValueError("Ambiguous native observation for one UTC second")

        # The market's in-play interval excludes close. The official TWAP label,
        # however, uses the close timestamp itself. Never shift or fill a boundary.
        # This is a post-resolution report. A quote is only available at recv_ts_ns.
        return db.sql("""
            WITH pairs AS (
                SELECT m.open_ts_ms, m.close_ts_ms, m.resolved_ts_ms,
                       m.price_to_beat, m.settlement_price, m.settlement_outcome,
                       o.twap_60s AS open_twap, c.twap_60s AS close_twap,
                       o.recv_ts_ns AS open_received, c.recv_ts_ns AS close_received,
                       CASE WHEN m.tie_rule = 'GTE_UP' AND m.settlement_outcome IN (0, 1)
                            THEN (m.settlement_price >= m.price_to_beat)
                                = (m.settlement_outcome = 1) END AS label_agrees
                FROM markets m
                LEFT JOIN native o ON o.coin = m.coin AND o.ts_s * 1000 = m.open_ts_ms
                LEFT JOIN native c ON c.coin = m.coin AND c.ts_s * 1000 = m.close_ts_ms
            )
            SELECT settlement_outcome, resolved_ts_ms - close_ts_ms AS delay_ms,
                   label_agrees, open_twap, close_twap,
                   abs(open_twap - price_to_beat)
                       <= greatest(1e-12, abs(price_to_beat) * 1e-12) AS open_ok,
                   abs(close_twap - settlement_price)
                       <= greatest(1e-12, abs(settlement_price) * 1e-12) AS close_ok,
                   open_received, close_received
            FROM pairs ORDER BY open_ts_ms
        """).fetchall()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=SAMPLE)
    rows = settlement(parser.parse_args().data)
    if not rows:
        raise SystemExit("No resolved Chainlink 60s TWAP market in this excerpt")
    if any(r[2] is False or (r[1] is not None and r[1] < 0) for r in rows):
        raise SystemExit("Conflicting official outcome or timestamp")
    print(f"{len(rows):,} resolved 60s markets · outcomes {dict(sorted(Counter(r[0] for r in rows).items()))}")
    for label, pos in (("Open", 5), ("Close", 6)):
        available = [r[pos] for r in rows if r[pos] is not None]
        print(f"{label} · matched {sum(available):,}/{len(available):,} comparable "
              f"· unavailable {len(rows) - len(available):,}")
    print("A close at the end of a half-open excerpt requires the next partition or slice.")
    print("Compare only after resolution. For replay, gate each observation by its actual receive time.")


if __name__ == "__main__":
    main()
