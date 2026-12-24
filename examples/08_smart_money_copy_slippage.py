#!/usr/bin/env python3
"""Descriptive post-block quote drift across stratified de-identified wallet fills.

Uses the stratified 5,000-row wallet_fills excerpt (1,000 rows per domain, 21 columns,
hashed wallet aliases) joined to BTC 5m markets and 1s order-book snapshots via
condition_or_series_id.

Scope & methodological notes:
  1) Stratified counts (5 x 1,000 rows) describe this sample excerpt only and do not
     estimate platform-wide wallet market share.
  2) Two-sided vs one-sided alias labels are ex-post within-sample activity summaries,
     not live point-in-time classifications or confirmed Maker/Taker role attributions.
  3) book_snapshots_1s[k] summarizes the end of bucket [k, k+1s) (exchange_ts_ms near
     k*1000 + 998ms), so offsets below are measured by actual (book.exchange_ts_ms -
     fill.exchange_ts_ms) rather than bucket open labels.
"""

from __future__ import annotations

import argparse
import sys
from collections import defaultdict
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parent))
from sample_paths import DEFAULT as SAMPLE
from sample_paths import files

# Relative bucket shifts k_book = (fill.exchange_ts_ms // 1000) + shift.
# Because book_snapshots_1s[k] closes near k*1000 + 998ms while fill.exchange_ts_ms is an
# integer block timestamp (000ms), shift=-1 aligns near ~0.0s of block time, shift=0 near ~+1.0s,
# shift=+1 near ~+2.0s, and shift=+2 near ~+3.0s.
BUCKET_SHIFTS = (-4, -3, -2, -1, 0, 1, 2, 4)
QUOTE_SHIFTS = (0, 1, 2, 4)  # ~+1s, ~+2s, ~+3s, ~+5s post-block 1s snapshots
FEE_QUANT = Decimal("0.00001")


def fee_per_share(price: float, fee_rate_bps: int, fee_exponent: int) -> float:
    if price <= 0.0 or price >= 1.0 or fee_rate_bps <= 0:
        return 0.0
    rate = Decimal(fee_rate_bps * 2) / Decimal(10_000)
    p = Decimal(f"{price:.6f}")
    raw = Decimal(100) * rate * ((p * (Decimal(1) - p)) ** int(fee_exponent))
    return float(raw.quantize(FEE_QUANT, rounding=ROUND_HALF_UP)) / 100.0


def mean(values: list[float]) -> float:
    return sum(values) / len(values) if values else float("nan")


def median(values: list[float]) -> float:
    if not values:
        return float("nan")
    ordered = sorted(values)
    mid = len(ordered) // 2
    return ordered[mid] if len(ordered) % 2 else 0.5 * (ordered[mid - 1] + ordered[mid])


def analyze(data: Path) -> dict:
    wf = pl.read_parquet(files(data, "wallet_fills"))
    if wf.width != 21 or "condition_or_series_id" not in wf.columns:
        raise ValueError("Expected the 21-column canon wallet_fills partition.")

    markets = pl.read_parquet(files(data, "markets")).filter(
        pl.col("resolved_ts_ms").is_not_null() & pl.col("settlement_outcome").is_in([0, 1])
    )
    snaps = pl.read_parquet(files(data, "book_snapshots_1s"))
    snap_map = {
        (r["market_id"], r["token_id"], int(r["ts_s"])): (
            r["best_bid"],
            r["best_ask"],
            int(r["exchange_ts_ms"]),
        )
        for r in snaps.select(
            ["market_id", "token_id", "ts_s", "best_bid", "best_ask", "exchange_ts_ms"]
        ).iter_rows(named=True)
    }

    # Ex-post within-sample activity profile (descriptive only).
    wm_all = wf.group_by(["proxy_wallet", "condition_or_series_id"]).agg(
        [
            pl.col("outcome_label").n_unique().alias("n_out"),
            pl.col("taker_side").n_unique().alias("n_side"),
        ]
    )
    w_prof = (
        wf.group_by("proxy_wallet")
        .agg(
            [
                pl.len().alias("tot_fills"),
                (pl.col("taker_side") == "BUY").sum().alias("tot_buys"),
                (pl.col("taker_side") == "SELL").sum().alias("tot_sells"),
            ]
        )
        .join(
            wm_all.group_by("proxy_wallet").agg(
                [
                    (pl.col("n_out") >= 2).sum().alias("two_outcome_mkts"),
                    (pl.col("n_side") >= 2).sum().alias("two_side_mkts"),
                ]
            ),
            on="proxy_wallet",
        )
    )
    w_class: dict[str, str] = {}
    for r in w_prof.iter_rows(named=True):
        is_two_sided = (
            r["two_outcome_mkts"] >= 1
            or r["two_side_mkts"] >= 1
            or (r["tot_fills"] >= 5 and min(r["tot_buys"], r["tot_sells"]) / r["tot_fills"] >= 0.25)
        )
        w_class[r["proxy_wallet"]] = "two_sided_profile" if is_two_sided else "one_sided_profile"

    two_wallets = {w for w, cls in w_class.items() if cls == "two_sided_profile"}
    two_fills = wf.filter(pl.col("proxy_wallet").is_in(list(two_wallets))).height

    m_by_cid = {r["condition_or_series_id"]: r for r in markets.iter_rows(named=True)}
    wf_btc = wf.filter(pl.col("condition_or_series_id").is_in(list(m_by_cid.keys())))

    # On-chain block timestamp vs true snapshot exchange_ts_ms offset curve
    lag_curve = []
    for shift in BUCKET_SHIFTS:
        diffs = []
        off_ms = []
        for r in wf_btc.iter_rows(named=True):
            mkt = m_by_cid[r["condition_or_series_id"]]
            f_ms = int(r["exchange_ts_ms"])
            s = snap_map.get((mkt["market_id"], r["token_id"], f_ms // 1000 + shift))
            if s and s[0] is not None and s[1] is not None:
                mid = 0.5 * (s[0] + s[1])
                diffs.append(abs(float(r["price"]) - mid) * 100.0)
                off_ms.append(s[2] - f_ms)
        lag_curve.append(
            {
                "shift": shift,
                "med_off_s": median(off_ms) / 1000.0 if off_ms else float(shift + 1),
                "n": len(diffs),
                "median_c": median(diffs),
                "mean_c": mean(diffs),
            }
        )

    # Illustrative post-block quote drift across unified paired fills
    stats: dict[str, dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
    matched = 0
    for r in wf_btc.iter_rows(named=True):
        mkt = m_by_cid[r["condition_or_series_id"]]
        mid, tid = mkt["market_id"], r["token_id"]
        f_ms = int(r["exchange_ts_ms"])
        t_s = f_ms // 1000
        side = r["taker_side"]
        fpx = float(r["price"])
        tok_is_up = tid == mkt["token_up_id"]
        win = 1.0 if ((mkt["settlement_outcome"] == 1) if tok_is_up else (mkt["settlement_outcome"] == 0)) else 0.0
        bps = int(mkt["fee_rate_bps"])
        exp = int(mkt["fee_exponent"])

        # Require complete quotes across all evaluated post-block shifts so denominators match.
        shift_books = {}
        ok = True
        for sh in QUOTE_SHIFTS:
            bs = snap_map.get((mid, tid, t_s + sh))
            if not (bs and bs[0] is not None and bs[1] is not None and bs[2] >= f_ms):
                ok = False
                break
            shift_books[sh] = bs
        if not ok:
            continue

        matched += 1
        wgrp = w_class[r["proxy_wallet"]]
        raw_ev = ((win - fpx) if side == "BUY" else (fpx - win)) * 100.0

        for grp in ("ALL", wgrp):
            stats[grp]["raw_ev"].append(raw_ev)
            for sh in QUOTE_SHIFTS:
                bs = shift_books[sh]
                quote_px = bs[1] if side == "BUY" else bs[0]
                drift = ((quote_px - fpx) if side == "BUY" else (fpx - quote_px)) * 100.0
                fee_c = fee_per_share(quote_px, bps, exp) * 100.0
                gross_ev = ((win - quote_px) if side == "BUY" else (quote_px - win)) * 100.0
                net_ev = gross_ev - fee_c
                stats[grp][f"off_ms_{sh}"].append(bs[2] - f_ms)
                stats[grp][f"drift_{sh}"].append(drift)
                stats[grp][f"fee_{sh}"].append(fee_c)
                stats[grp][f"gross_{sh}"].append(gross_ev)
                stats[grp][f"net_{sh}"].append(net_ev)

    groups_out = {}
    for grp in ("ALL", "two_sided_profile", "one_sided_profile"):
        g = stats[grp]
        delays_out = {}
        for sh in QUOTE_SHIFTS:
            delays_out[sh] = {
                "n": len(g[f"drift_{sh}"]),
                "med_off_s": median(g[f"off_ms_{sh}"]) / 1000.0,
                "drift_c": mean(g[f"drift_{sh}"]),
                "fee_c": mean(g[f"fee_{sh}"]),
                "gross_c": mean(g[f"gross_{sh}"]),
                "net_c": mean(g[f"net_{sh}"]),
            }
        groups_out[grp] = {
            "n": len(g["raw_ev"]),
            "raw_ev_c": mean(g["raw_ev"]),
            "delays": delays_out,
        }

    return {
        "total_fills": wf.height,
        "unique_tx": wf["tx_hash"].n_unique(),
        "total_wallets": len(w_class),
        "two_wallets": len(two_wallets),
        "two_fills": two_fills,
        "btc_joined": wf_btc.height,
        "btc_matched": matched,
        "lag_curve": lag_curve,
        "groups": groups_out,
    }


def build_svg(res: dict) -> str:
    W, H = 1120, 460
    two_w_pct = res["two_wallets"] / res["total_wallets"] * 100.0
    two_f_pct = res["two_fills"] / res["total_fills"] * 100.0

    parts: list[str] = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}">',
        "<defs><style>",
        'text { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif; }',
        ".title { font-size: 16px; font-weight: 700; fill: #0F172A; }",
        ".subtitle { font-size: 11.5px; fill: #64748B; }",
        ".panel-title { font-size: 13px; font-weight: 600; fill: #0F172A; }",
        ".axis-lbl { font-size: 10.5px; fill: #64748B; }",
        ".tick { font-size: 10px; fill: #64748B; }",
        ".val { font-size: 9.8px; font-weight: 600; }",
        ".legend { font-size: 10.5px; fill: #334155; }",
        ".src { font-size: 9.5px; fill: #94A3B8; }",
        "</style></defs>",
        f'<rect x="1" y="1" width="{W-2}" height="{H-2}" rx="10" fill="#FFFFFF" stroke="#E2E8F0" stroke-width="1.5"/>',
        '<text x="34" y="34" class="title">Post-Block Quote Drift Across Stratified De-Identified Wallet Fills</text>',
        f'<text x="34" y="52" class="subtitle">Stratified excerpt: {res["total_fills"]:,} fills ({res["total_wallets"]:,} aliases, 5x1,000 domains) · '
        f'Paired BTC 5m n={res["btc_matched"]}/{res["btc_joined"]} · Ex-post descriptive profiles</text>',
        '<line x1="560" y1="74" x2="560" y2="412" stroke="#E2E8F0" stroke-width="1"/>',
    ]

    # Left panel: True exchange_ts_ms offset curve (-3s to +5s)
    lx0, lx1, ly0, ly1 = 76, 526, 114, 356
    curve = res["lag_curve"]
    x_min, x_max = -3.2, 5.2
    y_max = 4.2

    def lx(off_s: float) -> float:
        return lx0 + (off_s - x_min) / (x_max - x_min) * (lx1 - lx0)

    def ly(cents: float) -> float:
        return ly1 - cents / y_max * (ly1 - ly0)

    parts.append('<text x="34" y="84" class="panel-title">A. Fill Price vs 1s Book Mid by Actual Exchange Clock Offset</text>')
    for yv in (0, 1, 2, 3, 4):
        yy = ly(yv)
        stroke = "#475569" if yv == 0 else "#F1F5F9"
        sw = "1.2" if yv == 0 else "1"
        parts.append(f'<line x1="{lx0}" y1="{yy:.1f}" x2="{lx1}" y2="{yy:.1f}" stroke="{stroke}" stroke-width="{sw}"/>')
        parts.append(f'<text x="{lx0-8}" y="{yy+3.5:.1f}" text-anchor="end" class="tick">{yv}¢</text>')
    for xv in (-3, -2, -1, 0, 1, 2, 3, 5):
        xx = lx(float(xv))
        parts.append(f'<line x1="{xx:.1f}" y1="{ly1}" x2="{xx:.1f}" y2="{ly1+4}" stroke="#94A3B8" stroke-width="1"/>')
        lbl = f"{xv:+d}s" if xv != 0 else "0s"
        parts.append(f'<text x="{xx:.1f}" y="{ly1+16}" text-anchor="middle" class="tick">{lbl}</text>')
    parts.append(f'<text x="{(lx0+lx1)/2:.1f}" y="{ly1+33}" text-anchor="middle" class="axis-lbl">Median (Book exchange_ts_ms − On-Chain Block Timestamp)</text>')
    parts.append(
        f'<text x="24" y="{(ly0+ly1)/2:.1f}" text-anchor="middle" class="axis-lbl" '
        f'transform="rotate(-90 24 {(ly0+ly1)/2:.1f})">Median |Fill − Book Mid| (¢)</text>'
    )

    x_t0 = lx(0.0)
    parts.append(f'<line x1="{x_t0:.1f}" y1="{ly0}" x2="{x_t0:.1f}" y2="{ly1}" stroke="#D97706" stroke-width="1.2" stroke-dasharray="4,3"/>')
    parts.append(f'<rect x="{x_t0-56:.1f}" y="{ly0-18}" width="112" height="16" rx="3" fill="#FEF3C7"/>')
    parts.append(f'<text x="{x_t0:.1f}" y="{ly0-6.5}" text-anchor="middle" style="font-size:9.5px;font-weight:600;fill:#B45309;">Block ts (0.0s)</text>')

    xm2, xm1 = lx(-2.0), lx(-1.0)
    parts.append(f'<rect x="{xm2-6:.1f}" y="{ly0}" width="{xm1-xm2+12:.1f}" height="{ly1-ly0}" fill="#ECFDF5" opacity="0.7"/>')
    parts.append(f'<text x="{(xm2+xm1)/2:.1f}" y="{ly0+14}" text-anchor="middle" style="font-size:9px;font-weight:600;fill:#047857;">Pre-Block Match</text>')

    pts = " ".join(f'{lx(p["med_off_s"]):.1f},{ly(p["median_c"]):.1f}' for p in curve)
    parts.append(f'<polyline fill="none" stroke="#2563EB" stroke-width="2.5" stroke-linejoin="round" points="{pts}"/>')
    for p in curve:
        xx = lx(p["med_off_s"])
        yy = ly(p["median_c"])
        parts.append(f'<circle cx="{xx:.1f}" cy="{yy:.1f}" r="3.6" fill="#FFFFFF" stroke="#2563EB" stroke-width="2"/>')
        if p["shift"] in (-2, -1, 0, 1, 2, 4):
            dy = -10 if p["shift"] not in (-2, -1) else 15
            anch = "end" if p["shift"] == 4 else ("start" if p["shift"] == 0 else "middle")
            dx = 6 if p["shift"] == 0 else 0
            parts.append(
                f'<text x="{xx+dx:.1f}" y="{yy+dy:.1f}" text-anchor="{anch}" class="val" '
                f'fill="#1D4ED8" stroke="#FFFFFF" stroke-width="3" paint-order="stroke">{p["median_c"]:.2f}¢</text>'
            )

    parts.append('<rect x="76" y="405" width="450" height="24" rx="4" fill="#F8FAFC" stroke="#E2E8F0" stroke-width="1"/>')
    parts.append(
        f'<text x="301" y="421" text-anchor="middle" style="font-size:10px;font-weight:600;fill:#334155;">'
        f'Stratified sample: {two_w_pct:.1f}% two-sided aliases ({res["two_wallets"]}/{res["total_wallets"]:,}) '
        f'account for {two_f_pct:.1f}% of sample fills</text>'
    )

    # Right panel: Ex-post own outcome vs illustrative +1s / +3s BBO + taker fee
    rx0, rx1, ry0, ry1 = 626, 1086, 114, 372
    categories = [
        ("ALL", "All Paired BTC 5m"),
        ("two_sided_profile", "Two-Sided Aliases"),
        ("one_sided_profile", "One-Sided Aliases"),
    ]
    all_vals = []
    for key, _ in categories:
        grp = res["groups"][key]
        all_vals.extend([grp["raw_ev_c"], grp["delays"][0]["net_c"], grp["delays"][2]["net_c"]])
    ry_min = min(-3.0, min(all_vals) - 0.8)
    ry_max = max(3.2, max(all_vals) + 0.8)

    def ry(val: float) -> float:
        return ry1 - (val - ry_min) / (ry_max - ry_min) * (ry1 - ry0)

    parts.append('<text x="588" y="84" class="panel-title">B. Ex-Post Fill Outcome vs Post-Block 1s BBO + Taker Fee</text>')
    for yv in (-3, -2, -1, 0, 1, 2, 3):
        if ry_min <= yv <= ry_max:
            yy = ry(float(yv))
            is_zero = yv == 0
            stroke = "#475569" if is_zero else "#F1F5F9"
            sw = "1.2" if is_zero else "1"
            parts.append(f'<line x1="{rx0}" y1="{yy:.1f}" x2="{rx1}" y2="{yy:.1f}" stroke="{stroke}" stroke-width="{sw}"/>')
            parts.append(f'<text x="{rx0-8}" y="{yy+3.5:.1f}" text-anchor="end" class="tick">{yv:+d}¢</text>')
    parts.append(
        f'<text x="584" y="{(ry0+ry1)/2:.1f}" text-anchor="middle" class="axis-lbl" '
        f'transform="rotate(-90 584 {(ry0+ry1)/2:.1f})">Mean Outcome Less Quote &amp; Fee (¢ / sh)</text>'
    )

    colors = ("#334155", "#D97706", "#DC2626")
    y0_line = ry(0.0)
    group_w = (rx1 - rx0) / len(categories)
    bw = 30
    gap = 6
    for i, (key, label) in enumerate(categories):
        grp = res["groups"][key]
        vals = (grp["raw_ev_c"], grp["delays"][0]["net_c"], grp["delays"][2]["net_c"])
        gcx = rx0 + (i + 0.5) * group_w
        start_x = gcx - (3 * bw + 2 * gap) / 2
        for j, v in enumerate(vals):
            bx = start_x + j * (bw + gap)
            yv = ry(v)
            top = min(y0_line, yv)
            bh = max(2.0, abs(yv - y0_line))
            parts.append(f'<rect x="{bx:.1f}" y="{top:.1f}" width="{bw}" height="{bh:.1f}" rx="2.5" fill="{colors[j]}"/>')
            ly_txt = top - 5 if v >= 0 else top + bh + 11.5
            parts.append(f'<text x="{bx+bw/2:.1f}" y="{ly_txt:.1f}" text-anchor="middle" class="val" fill="{colors[j]}">{v:+.2f}¢</text>')
        parts.append(f'<text x="{gcx:.1f}" y="{ry1+16}" text-anchor="middle" class="tick">{label}</text>')
        parts.append(f'<text x="{gcx:.1f}" y="{ry1+29}" text-anchor="middle" class="tick">(n={grp["n"]})</text>')

    leg_y = 420
    parts.append(f'<rect x="608" y="{leg_y-8}" width="11" height="11" rx="2" fill="#334155"/>')
    parts.append(f'<text x="624" y="{leg_y+1.5}" class="legend">Fill Raw Outcome</text>')
    parts.append(f'<rect x="748" y="{leg_y-8}" width="11" height="11" rx="2" fill="#D97706"/>')
    parts.append(f'<text x="764" y="{leg_y+1.5}" class="legend">~+1s BBO Net of Fee</text>')
    parts.append(f'<rect x="912" y="{leg_y-8}" width="11" height="11" rx="2" fill="#DC2626"/>')
    parts.append(f'<text x="928" y="{leg_y+1.5}" class="legend">~+3s BBO Net of Fee</text>')

    parts.append(
        f'<text x="{W-30}" y="444" text-anchor="end" class="src">'
        'Source: Millibook Public Sample · 2026-12-18 UTC · Stratified de-identified aliases</text>'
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
        f"Stratified 5-domain sample: {res['total_fills']:,} fills ({res['unique_tx']:,} distinct tx digests) "
        f"across {res['total_wallets']:,} aliases\n"
        f"  Ex-post two-sided aliases in sample: {res['two_wallets']:,}/{res['total_wallets']:,} "
        f"({res['two_wallets']/res['total_wallets']*100:.1f}%) -> "
        f"{res['two_fills']:,} sample fills ({res['two_fills']/res['total_fills']*100:.1f}%)"
    )
    print(f"\nBTC 5m joined fills: {res['btc_joined']} · Paired across post-block 1s BBO horizons: {res['btc_matched']}")
    print("Actual (book.exchange_ts_ms - fill.exchange_ts_ms) lag vs 1s book mid:")
    for p in res["lag_curve"]:
        print(
            f"  bucket_shift={p['shift']:+2d} (med_offset={p['med_off_s']:+5.2f}s, n={p['n']:>3}): "
            f"median={p['median_c']:5.2f}c · mean={p['mean_c']:5.2f}c"
        )

    print("\nIllustrative post-block BBO quote + dynamic taker fee outcome (ex-post descriptive):")
    for key in ("ALL", "two_sided_profile", "one_sided_profile"):
        g = res["groups"][key]
        print(f"  {key:<18} (n={g['n']:>3}) · fill_raw_outcome={g['raw_ev_c']:+5.2f}c/sh")
        for sh in QUOTE_SHIFTS:
            dd = g["delays"][sh]
            print(
                f"    ~{dd['med_off_s']:+4.1f}s (n={dd['n']:>3}): drift={dd['drift_c']:+5.2f}c · "
                f"fee={dd['fee_c']:4.2f}c · gross={dd['gross_c']:+5.2f}c · net={dd['net_c']:+5.2f}c"
            )
    print(
        "\nNote: 5x1,000 stratified sample counts cannot estimate market-wide shares; ex-post alias "
        "profiles do not prove Maker/Taker role or executable depth."
    )

    if args.svg is not None:
        args.svg.parent.mkdir(parents=True, exist_ok=True)
        args.svg.write_text(build_svg(res), encoding="utf-8")
        print(f"\nWrote SVG chart: {args.svg}")


if __name__ == "__main__":
    main()
