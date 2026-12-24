#!/usr/bin/env python3
"""Spot close vs Chainlink 60s TWAP settlement flips and final-minute observed-window tracking.

Audits all 288 BTC 5m rounds in the 2026-12-18 UTC sample (287 comparable closes; the
final close falls at 00:00 UTC on the next day and stays null). Final-minute tracking
gates every oracle observation strictly by physical oracle.recv_ts_ns <= decision_ns and
gates 1s book comparisons to the completed prior bucket (close_s - off - 1) so no post-decision
exchange events leak into decision-time metrics.
"""

from __future__ import annotations

import argparse
import bisect
import sys
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parent))
from sample_paths import DEFAULT as SAMPLE
from sample_paths import files

DIST_BUCKETS = (
    ("0–2", 0.0, 2.0),
    ("2–5", 2.0, 5.0),
    ("5–10", 5.0, 10.0),
    ("10–20", 10.0, 20.0),
    (">20", 20.0, 1e12),
)
OFFSETS_S = (60, 45, 30, 15, 10, 5, 1)


def analyze(data: Path) -> dict:
    markets = (
        pl.read_parquet(files(data, "markets"))
        .filter(
            pl.col("resolved_ts_ms").is_not_null()
            & pl.col("settlement_outcome").is_in([0, 1])
            & (pl.col("settlement_regime") == "POLYBOLT_CHAINLINK_TWAP60")
            & (pl.col("twap_window_sec") == 60)
        )
        .sort("open_ts_ms")
    )
    oracle = (
        pl.read_parquet(files(data, "oracle_prices"))
        .filter(
            (pl.col("source") == "POLYBOLT_CHAINLINK")
            & (~pl.col("is_carried_forward"))
            & pl.col("spot_or_oracle_price").is_not_null()
            & pl.col("twap_60s").is_not_null()
            & pl.col("recv_ts_ns").is_not_null()
        )
        .sort("recv_ts_ns")
    )
    snaps_up = (
        pl.read_parquet(files(data, "book_snapshots_1s"))
        .filter(pl.col("token_side") == "UP")
        .select(["market_id", "ts_s", "mid_price", "exchange_ts_ms"])
    )
    # book_snapshots_1s[ts_s] closes near ts_s*1000 + 998ms; require exchange_ts_ms <= dec_ms.
    snap_up_map: dict[tuple[str, int], tuple[float | None, int]] = {
        (r["market_id"], int(r["ts_s"])): (r["mid_price"], int(r["exchange_ts_ms"]))
        for r in snaps_up.iter_rows(named=True)
    }

    ora_by_s = {
        int(r["ts_s"]): (float(r["spot_or_oracle_price"]), float(r["twap_60s"]))
        for r in oracle.select(["ts_s", "spot_or_oracle_price", "twap_60s"]).iter_rows(named=True)
    }
    ora_rows = [
        (int(ts), float(sp), float(tw), int(rns))
        for ts, sp, tw, rns in oracle.select(
            ["ts_s", "spot_or_oracle_price", "twap_60s", "recv_ts_ns"]
        ).iter_rows()
    ]
    ora_rns = [r[3] for r in ora_rows]

    total_resolved = markets.height
    comparable = 0
    flips_ptb = 0
    flips_open_spot = 0
    bucket_rows = {label: [0, 0] for label, _, _ in DIST_BUCKETS}

    for r in markets.iter_rows(named=True):
        open_s = int(r["open_ts_ms"]) // 1000
        close_s = int(r["close_ts_ms"]) // 1000
        if close_s not in ora_by_s:
            continue
        comparable += 1
        c_spot, _ = ora_by_s[close_s]
        o_spot = ora_by_s[open_s][0] if open_s in ora_by_s else None
        ptb = float(r["price_to_beat"])
        out = int(r["settlement_outcome"])
        is_flip = int((c_spot >= ptb) != (out == 1))
        flips_ptb += is_flip
        if o_spot is not None and ((c_spot >= o_spot) != (out == 1)):
            flips_open_spot += 1
        dist_bps = abs(c_spot - ptb) / ptb * 10_000.0
        for label, lo, hi in DIST_BUCKETS:
            if lo <= dist_bps < hi:
                bucket_rows[label][0] += 1
                bucket_rows[label][1] += is_flip
                break

    bucket_summary = []
    for label, _, _ in DIST_BUCKETS:
        n, fl = bucket_rows[label]
        rate = (fl / n * 100.0) if n else 0.0
        bucket_summary.append({"label": label, "n": n, "flips": fl, "rate_pct": rate})

    # Strict oracle.recv_ts_ns <= dec_ns final-60s tracking, recording actual observed sample counts.
    lock_summary = []
    for off in OFFSETS_S:
        n = spot_ok = twap_ok = proj_ok = mkt_n = mkt_ok = 0
        obs_counts: list[int] = []
        for r in markets.iter_rows(named=True):
            close_s = int(r["close_ts_ms"]) // 1000
            if close_s not in ora_by_s:
                continue
            dec_s = close_s - off
            dec_ns = dec_s * 1_000_000_000
            idx = bisect.bisect_right(ora_rns, dec_ns) - 1
            if idx < 0:
                continue
            _, cur_spot, cur_twap, _ = ora_rows[idx]
            observed_by_s: dict[int, float] = {}
            for j in range(idx, max(-1, idx - 85), -1):
                ts_j, sp_j, _, rns_j = ora_rows[j]
                if rns_j <= dec_ns and (close_s - 60) <= ts_j < close_s:
                    observed_by_s.setdefault(ts_j, sp_j)
                if ts_j < close_s - 65:
                    break
            obs_n = len(observed_by_s)
            obs_counts.append(obs_n)
            rem = max(0, 60 - obs_n)
            # Spot-window flat extrapolate: an observable proxy, distinct from native published TWAP.
            proj_twap = (sum(observed_by_s.values()) + rem * cur_spot) / 60.0 if obs_n > 0 else cur_spot
            ptb = float(r["price_to_beat"])
            out = int(r["settlement_outcome"])
            n += 1
            spot_ok += int((cur_spot >= ptb) == (out == 1))
            twap_ok += int((cur_twap >= ptb) == (out == 1))
            proj_ok += int((proj_twap >= ptb) == (out == 1))
            # Completed prior 1s bucket [dec_s - 1, dec_s) closes before dec_s * 1000.
            sn = snap_up_map.get((r["market_id"], dec_s - 1))
            if sn and sn[0] is not None and sn[1] <= dec_s * 1000:
                mkt_n += 1
                mkt_ok += int((sn[0] >= 0.5) == (out == 1))
        obs_min = min(obs_counts) if obs_counts else 0
        obs_max = max(obs_counts) if obs_counts else 0
        lock_summary.append(
            {
                "off_s": off,
                "elapsed_s": 60 - off,
                "obs_min": obs_min,
                "obs_max": obs_max,
                "n": n,
                "spot_pct": spot_ok / n * 100.0 if n else 0.0,
                "twap_pct": twap_ok / n * 100.0 if n else 0.0,
                "proj_pct": proj_ok / n * 100.0 if n else 0.0,
                "mkt_n": mkt_n,
                "mkt_pct": mkt_ok / mkt_n * 100.0 if mkt_n else 0.0,
            }
        )

    narrow_n = sum(b["n"] for b in bucket_summary[:2])
    narrow_flips = sum(b["flips"] for b in bucket_summary[:2])
    return {
        "total_resolved": total_resolved,
        "comparable": comparable,
        "flips_ptb": flips_ptb,
        "flips_open_spot": flips_open_spot,
        "narrow_n": narrow_n,
        "narrow_flips": narrow_flips,
        "buckets": bucket_summary,
        "lock": lock_summary,
    }


def build_svg(res: dict) -> str:
    W, H = 1120, 460
    r15 = next(r for r in res["lock"] if r["off_s"] == 15)
    obs15_lbl = f'{r15["obs_min"]}–{r15["obs_max"]}s' if r15["obs_min"] != r15["obs_max"] else f'{r15["obs_min"]}s'
    parts: list[str] = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}">',
        "<defs><style>",
        'text { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif; }',
        ".title { font-size: 16px; font-weight: 700; fill: #0F172A; }",
        ".subtitle { font-size: 11.5px; fill: #64748B; }",
        ".panel-title { font-size: 13px; font-weight: 600; fill: #0F172A; }",
        ".axis-lbl { font-size: 10.5px; fill: #64748B; }",
        ".tick { font-size: 10px; fill: #64748B; }",
        ".val { font-size: 10px; font-weight: 600; }",
        ".legend { font-size: 10.5px; fill: #334155; }",
        ".src { font-size: 9.5px; fill: #94A3B8; }",
        "</style></defs>",
        f'<rect x="1" y="1" width="{W-2}" height="{H-2}" rx="10" fill="#FFFFFF" stroke="#E2E8F0" stroke-width="1.5"/>',
        '<text x="34" y="34" class="title">Final 60 Seconds Truth: Spot Close vs Chainlink 60s TWAP Settlement</text>',
        f'<text x="34" y="52" class="subtitle">{res["comparable"]}/{res["total_resolved"]} comparable BTC 5m rounds · '
        f'{res["flips_ptb"]} flips ({res["flips_ptb"]/res["comparable"]*100:.2f}%) vs price_to_beat · '
        f'{res["flips_open_spot"]} flips ({res["flips_open_spot"]/res["comparable"]*100:.2f}%) vs open spot</text>',
        '<line x1="560" y1="74" x2="560" y2="412" stroke="#E2E8F0" stroke-width="1"/>',
    ]

    # Left panel: Flip rate by distance bucket
    lx0, lx1, ly0, ly1 = 76, 526, 114, 372
    ymax = 46.0

    def ly(pct: float) -> float:
        return ly1 - pct / ymax * (ly1 - ly0)

    parts.append('<text x="34" y="84" class="panel-title">A. Flip Rate by |Close Spot − price_to_beat| Distance</text>')
    for yv in (0, 10, 20, 30, 40):
        yy = ly(yv)
        stroke = "#475569" if yv == 0 else "#F1F5F9"
        sw = "1.2" if yv == 0 else "1"
        parts.append(f'<line x1="{lx0}" y1="{yy:.1f}" x2="{lx1}" y2="{yy:.1f}" stroke="{stroke}" stroke-width="{sw}"/>')
        parts.append(f'<text x="{lx0-8}" y="{yy+3.5:.1f}" text-anchor="end" class="tick">{yv}%</text>')
    parts.append(
        f'<text x="24" y="{(ly0+ly1)/2:.1f}" text-anchor="middle" class="axis-lbl" '
        f'transform="rotate(-90 24 {(ly0+ly1)/2:.1f})">Settlement Flip Rate (%)</text>'
    )
    parts.append(f'<text x="{(lx0+lx1)/2:.1f}" y="{ly1+36}" text-anchor="middle" class="axis-lbl">|Close Chainlink Spot − price_to_beat| (bps)</text>')

    buckets = res["buckets"]
    slot_w = (lx1 - lx0) / len(buckets)
    bar_w = 54
    for i, b in enumerate(buckets):
        cx = lx0 + (i + 0.5) * slot_w
        bx = cx - bar_w / 2
        yy = ly(b["rate_pct"])
        bh = max(0.0, ly1 - yy)
        color = "#DC2626" if i < 2 else "#94A3B8"
        if bh > 0.5:
            parts.append(f'<rect x="{bx:.1f}" y="{yy:.1f}" width="{bar_w}" height="{bh:.1f}" rx="3" fill="{color}"/>')
        else:
            parts.append(f'<line x1="{bx:.1f}" y1="{ly1-1:.1f}" x2="{bx+bar_w:.1f}" y2="{ly1-1:.1f}" stroke="{color}" stroke-width="2"/>')
        parts.append(f'<text x="{cx:.1f}" y="{yy-16:.1f}" text-anchor="middle" class="val" fill="{("#991B1B" if i < 2 else "#475569")}">{b["rate_pct"]:.1f}%</text>')
        parts.append(f'<text x="{cx:.1f}" y="{yy-4:.1f}" text-anchor="middle" class="tick">{b["flips"]}/{b["n"]}</text>')
        parts.append(f'<text x="{cx:.1f}" y="{ly1+16}" text-anchor="middle" class="tick">{b["label"]}</text>')

    b_x0 = lx0 + 0.12 * slot_w
    b_x1 = lx0 + 1.88 * slot_w
    parts.append(f'<path d="M {b_x0:.1f} 118 L {b_x0:.1f} 110 L {b_x1:.1f} 110 L {b_x1:.1f} 118" fill="none" stroke="#DC2626" stroke-width="1.3"/>')
    parts.append(f'<rect x="{(b_x0+b_x1)/2-90:.1f}" y="94" width="180" height="16" rx="3" fill="#FEF2F2"/>')
    parts.append(
        f'<text x="{(b_x0+b_x1)/2:.1f}" y="105.5" text-anchor="middle" style="font-size:9.8px;font-weight:600;fill:#991B1B;">'
        f'≤ 5 bps: {res["narrow_flips"]}/{res["narrow_n"]} flipped ({res["narrow_flips"]/res["narrow_n"]*100:.1f}%)</text>'
    )

    # Right panel: Causal final-60s accuracy
    rx0, rx1, ry0, ry1 = 626, 1086, 114, 372
    ymin_r, ymax_r = 90.0, 101.0

    def rx(off_s: int) -> float:
        return rx0 + (60 - off_s) / 59.0 * (rx1 - rx0)

    def ry(pct: float) -> float:
        return ry1 - (pct - ymin_r) / (ymax_r - ymin_r) * (ry1 - ry0)

    parts.append('<text x="588" y="84" class="panel-title">B. Final-60s Direction Match (oracle.recv_ts_ns ≤ T − k)</text>')
    for yv in (90, 92, 94, 96, 98, 100):
        yy = ry(yv)
        parts.append(f'<line x1="{rx0}" y1="{yy:.1f}" x2="{rx1}" y2="{yy:.1f}" stroke="#F1F5F9" stroke-width="1"/>')
        parts.append(f'<text x="{rx0-8}" y="{yy+3.5:.1f}" text-anchor="end" class="tick">{yv}%</text>')
    for off in OFFSETS_S:
        xx = rx(off)
        parts.append(f'<line x1="{xx:.1f}" y1="{ry1}" x2="{xx:.1f}" y2="{ry1+4}" stroke="#94A3B8" stroke-width="1"/>')
        parts.append(f'<text x="{xx:.1f}" y="{ry1+16}" text-anchor="middle" class="tick">T−{off}s</text>')
    parts.append(f'<text x="{(rx0+rx1)/2:.1f}" y="{ry1+36}" text-anchor="middle" class="axis-lbl">Decision Clock Before Market Close (UTC)</text>')
    parts.append(
        f'<text x="584" y="{(ry0+ry1)/2:.1f}" text-anchor="middle" class="axis-lbl" '
        f'transform="rotate(-90 584 {(ry0+ry1)/2:.1f})">Direction Match vs Official Outcome (%)</text>'
    )

    x15 = rx(15)
    parts.append(f'<line x1="{x15:.1f}" y1="{ry0}" x2="{x15:.1f}" y2="{ry1}" stroke="#059669" stroke-width="1.2" stroke-dasharray="4,3"/>')
    parts.append(f'<rect x="{x15-64:.1f}" y="{ry0-18}" width="128" height="16" rx="3" fill="#ECFDF5"/>')
    parts.append(
        f'<text x="{x15:.1f}" y="{ry0-6.5}" text-anchor="middle" style="font-size:9.5px;font-weight:600;fill:#047857;">'
        f'T−15s · {obs15_lbl} observed</text>'
    )

    lock = res["lock"]
    pts_spot = " ".join(f'{rx(r["off_s"]):.1f},{ry(r["spot_pct"]):.1f}' for r in lock)
    pts_proj = " ".join(f'{rx(r["off_s"]):.1f},{ry(r["proj_pct"]):.1f}' for r in lock)
    parts.append(f'<polyline fill="none" stroke="#DC2626" stroke-width="2.4" stroke-linejoin="round" points="{pts_spot}"/>')
    parts.append(f'<polyline fill="none" stroke="#059669" stroke-width="2.4" stroke-linejoin="round" points="{pts_proj}"/>')

    for r in lock:
        xx = rx(r["off_s"])
        ys = ry(r["spot_pct"])
        yp = ry(r["proj_pct"])
        parts.append(f'<circle cx="{xx:.1f}" cy="{ys:.1f}" r="3.4" fill="#FFFFFF" stroke="#DC2626" stroke-width="2"/>')
        parts.append(f'<circle cx="{xx:.1f}" cy="{yp:.1f}" r="3.4" fill="#FFFFFF" stroke="#059669" stroke-width="2"/>')
        if r["off_s"] == 60:
            parts.append(
                f'<text x="{xx+2:.1f}" y="{yp+17:.1f}" text-anchor="start" class="val" '
                f'fill="#047857" stroke="#FFFFFF" stroke-width="3" paint-order="stroke">{r["proj_pct"]:.2f}%</text>'
            )
        elif r["off_s"] in (30, 15):
            parts.append(
                f'<text x="{xx:.1f}" y="{yp-10:.1f}" text-anchor="middle" class="val" '
                f'fill="#047857" stroke="#FFFFFF" stroke-width="3" paint-order="stroke">{r["proj_pct"]:.2f}%</text>'
            )
        elif r["off_s"] == 5:
            parts.append(
                f'<text x="{xx-2:.1f}" y="{yp+16:.1f}" text-anchor="end" class="val" '
                f'fill="#047857" stroke="#FFFFFF" stroke-width="3" paint-order="stroke">{r["proj_pct"]:.2f}%</text>'
            )
        elif r["off_s"] == 1:
            parts.append(
                f'<text x="{xx-2:.1f}" y="{yp-11:.1f}" text-anchor="end" class="val" '
                f'fill="#047857" stroke="#FFFFFF" stroke-width="3" paint-order="stroke">{r["proj_pct"]:.2f}%</text>'
            )
        if r["off_s"] == 15:
            parts.append(
                f'<text x="{xx:.1f}" y="{ys+16:.1f}" text-anchor="middle" class="val" '
                f'fill="#B91C1C" stroke="#FFFFFF" stroke-width="3" paint-order="stroke">{r["spot_pct"]:.2f}%</text>'
            )
        elif r["off_s"] == 1:
            parts.append(
                f'<text x="{xx-2:.1f}" y="{ys+16:.1f}" text-anchor="end" class="val" '
                f'fill="#B91C1C" stroke="#FFFFFF" stroke-width="3" paint-order="stroke">{r["spot_pct"]:.2f}%</text>'
            )

    leg_y = 420
    parts.append(f'<line x1="616" y1="{leg_y}" x2="636" y2="{leg_y}" stroke="#059669" stroke-width="2.4"/>')
    parts.append(f'<text x="642" y="{leg_y+3.5}" class="legend">Observed-Spot Window Extrapolation</text>')
    parts.append(f'<line x1="868" y1="{leg_y}" x2="888" y2="{leg_y}" stroke="#DC2626" stroke-width="2.4"/>')
    parts.append(f'<text x="894" y="{leg_y+3.5}" class="legend">Current Chainlink Spot Only</text>')

    parts.append(
        f'<text x="{W-30}" y="444" text-anchor="end" class="src">'
        'Source: Millibook Public Sample · 2026-12-18 UTC · POLYBOLT_CHAINLINK_TWAP60</text>'
    )
    parts.append("</svg>\n")
    return "\n".join(parts)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=SAMPLE)
    parser.add_argument("--svg", type=Path, default=None, help="Optional output path for SVG chart.")
    args = parser.parse_args()

    res = analyze(args.data)
    print(
        f"Comparable BTC 5m rounds: {res['comparable']}/{res['total_resolved']} "
        "(last close falls on next UTC day)"
    )
    print(
        f"Settlement flips (close_spot >= price_to_beat): {res['flips_ptb']}/{res['comparable']} "
        f"({res['flips_ptb']/res['comparable']*100:.2f}%)"
    )
    print(
        f"Settlement flips (close_spot >= open_spot):     {res['flips_open_spot']}/{res['comparable']} "
        f"({res['flips_open_spot']/res['comparable']*100:.2f}%)"
    )
    print("\nFlip rate by |close_spot - price_to_beat|:")
    for b in res["buckets"]:
        print(f"  {b['label']:>5} bps : {b['flips']:>2}/{b['n']:<3} ({b['rate_pct']:5.1f}%)")
    print(
        f"  <= 5 bps  : {res['narrow_flips']:>2}/{res['narrow_n']:<3} "
        f"({res['narrow_flips']/res['narrow_n']*100:5.1f}%)"
    )
    print("\nFinal-60s direction match (strict oracle.recv_ts_ns <= T - k; 1s book from completed prior bucket):")
    print(f"  {'clock':>6} {'elapsed':>8} {'obs_sec':>9} {'n':>4} {'spot':>8} {'twap60':>8} {'spot_proj':>10} {'prior_mid':>10}")
    for r in res["lock"]:
        obs_rng = f"{r['obs_min']}-{r['obs_max']}" if r["obs_min"] != r["obs_max"] else f"{r['obs_min']}"
        print(
            f"  T-{r['off_s']:>2}s  {r['elapsed_s']:>2}/60    {obs_rng:>9} {r['n']:>4} "
            f"{r['spot_pct']:>7.2f}% {r['twap_pct']:>7.2f}% {r['proj_pct']:>9.2f}% "
            f"{r['mkt_pct']:>9.2f}%"
        )

    if args.svg is not None:
        args.svg.parent.mkdir(parents=True, exist_ok=True)
        args.svg.write_text(build_svg(res), encoding="utf-8")
        print(f"\nWrote SVG chart: {args.svg}")


if __name__ == "__main__":
    main()
