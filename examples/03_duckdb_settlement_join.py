"""Join a post-close outcome with a separate 60-second reference without label leakage."""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb

import sys
from collections import Counter

sys.path.insert(0, str(Path(__file__).resolve().parent))
from sample_paths import DEFAULT as SAMPLE, files


def settlement(data: Path):
    with duckdb.connect(":memory:") as db:
        db.execute("SET threads = 2")
        db.read_parquet(
            [str(p) for p in files(data, "markets")], union_by_name=True
        ).create_view("archive")
        db.read_parquet(
            [str(p) for p in files(data, "oracle_prices")], union_by_name=True
        ).create_view("quotes")
        # Adjacent day partitions can carry the same market. Count each settled
        # identity once. This is a retrospective report, never a live feature.
        if db.sql("""SELECT 1 FROM archive GROUP BY venue,market_id
                     HAVING COUNT(DISTINCT settlement_outcome)>1 LIMIT 1""").fetchall():
            raise ValueError("Conflicting outcome")
        db.execute("""CREATE VIEW markets AS SELECT * FROM archive
            WHERE resolved_ts_ms IS NOT NULL AND settlement_outcome IS NOT NULL
            QUALIFY row_number() OVER(PARTITION BY venue,market_id ORDER BY resolved_ts_ms DESC)=1""")
        # The public excerpt has one observation per second and one feed. With
        # irregular ticks, use duration weights and the market's official source.
        if (
            db.sql(
                """SELECT 1 FROM markets GROUP BY venue,market_id HAVING count(*)>1"""
            )
            .limit(1)
            .fetchall()
        ):
            raise ValueError("Duplicate market identity")
        if (
            db.sql("""SELECT 1 FROM quotes GROUP BY coin,ts_s HAVING count(*)>1""")
            .limit(1)
            .fetchall()
        ):
            raise ValueError("Select one reference source per second")
        rows = db.sql("""
          WITH reference AS (
            SELECT m.venue, m.market_id, count(q.ts_s) AS seconds_seen,
                   CASE WHEN count(q.spot_or_oracle_price)=60
                             AND count(DISTINCT q.source)=1
                             AND count(*) FILTER (WHERE q.is_carried_forward IS FALSE)=60
                        THEN avg(q.spot_or_oracle_price) END AS sampled_mean_60s,
                   arg_max(q.twap_60s,q.ts_s)
                       FILTER (WHERE q.ts_s*1000 = m.close_ts_ms-1000) AS reported_twap_60s,
                   min(q.source) AS reference_feed
            FROM markets m LEFT JOIN quotes q
              ON m.coin=q.coin AND q.ts_s>=m.close_ts_ms//1000-60
                           AND q.ts_s<m.close_ts_ms//1000
            GROUP BY m.venue,m.market_id
          )
          SELECT m.settlement_regime, m.twap_window_sec, m.settlement_outcome,
                 m.tie_rule, m.resolved_ts_ms-m.close_ts_ms AS label_delay_ms,
                 r.seconds_seen, r.reference_feed, round(r.sampled_mean_60s,6),
                 round(r.reported_twap_60s,6),
                 CASE WHEN m.tie_rule='GTE_UP' AND m.settlement_outcome IN (0,1)
                      THEN (m.settlement_price >= m.price_to_beat)
                           = (m.settlement_outcome=1) END AS official_consistent
          FROM markets m JOIN reference r USING (venue,market_id)
          WHERE m.settlement_regime LIKE '%TWAP60%' AND m.twap_window_sec=60
        """).fetchall()
        return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=SAMPLE)
    rows = settlement(parser.parse_args().data)
    if not rows:
        raise SystemExit("No 60-second market in this excerpt")
    print(
        f"{len(rows):,} resolved 60s markets · outcomes {dict(sorted(Counter(r[2] for r in rows).items()))}"
    )
    print(
        f"Full reference windows {sum(r[5] == 60 for r in rows):,} · observed 60s TWAP {sum(r[8] is not None for r in rows):,}"
    )
    for i, (
        regime,
        window,
        outcome,
        rule,
        delay,
        seconds,
        feed,
        mean,
        twap,
        ok,
    ) in enumerate(rows):
        if ok is False or delay is not None and delay < 0:
            raise SystemExit("Conflicting official outcome or timestamp")
        if i >= 2:
            continue
        print(
            f"Official · {regime} · {window}s · {rule} · settlement_outcome={outcome}"
        )
        print(
            f"Label available {delay} ms after close"
            if delay is not None
            else "Unknown label availability"
        )
        print(
            f"Reference only · {feed} · seconds={seconds}/60 · mean={mean} · twap_60s={twap}"
        )
    print("The fallback feed cannot establish the official settlement.")


if __name__ == "__main__":
    main()
