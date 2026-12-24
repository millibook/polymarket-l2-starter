#!/usr/bin/env python3
"""Latency, L2 depth walk, and dynamic taker fee reality check.

Compares a textbook Binance 1s spot momentum benchmark across:
  A) Sub-second L2 order-book replay (3 BTC 5m rounds with T-180s warm-up, 2.11M deltas,
     strictly gated by physical book_deltas.recv_ts_ns and evaluated on a single paired
     denominator across naive last-trade and all latency buckets)
  B) Full-day 288-round 1s bucket comparison (explicitly modeling book_snapshots_1s[ts_s]
     as an end-of-second [ts_s, ts_s+1) bucket whose exchange_ts_ms closes near ts_s+998ms,
     filtering strictly on pre-signal ts_s-1 quotes to avoid future book selection bias)

Zero private parameters or live models. Uses only public sample Parquet v2.0 tables.
"""

from __future__ import annotations

import argparse
import bisect
import html
import sys
from collections import defaultdict
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parent))
from sample_paths import DEFAULT as SAMPLE
from sample_paths import files

LATENCIES_MS = (0, 50, 100, 150, 205, 350, 500, 1000)
MARKOUT_MS = 10_000
PRICE_SCALE = 1_000_000
FEE_QUANT = Decimal("0.00001")


def price_to_units(price: float) -> int:
    """Convert a decimal probability price in (0, 1) to integer micro-units."""
    return int(Decimal(f"{price:.6f}") * PRICE_SCALE)


def level_fee_usdc(shares: float, price: float, fee_rate_bps: int, fee_exponent: int) -> float:
    """Polymarket taker fee in USDC rounded to 5 decimal places (minimum 0.00001 USDC).

    In sample markets.parquet, fee_rate_bps=250 encodes effective peak rate 2.50% at p=0.50
    (matching Polymarket's official formula fee = C * 0.05 * (p * (1 - p)) ** exponent).
    """
    if shares <= 0.0 or price <= 0.0 or price >= 1.0 or fee_rate_bps <= 0:
        return 0.0
    rate = Decimal(fee_rate_bps * 2) / Decimal(10_000)
    c = Decimal(f"{shares:.8f}")
    p = Decimal(f"{price:.6f}")
    raw = c * rate * ((p * (Decimal(1) - p)) ** int(fee_exponent))
    rounded = raw.quantize(FEE_QUANT, rounding=ROUND_HALF_UP)
    return float(rounded)


def walk_ask_units(
    ask_book: dict[int, float], notional_usd: float, fee_rate_bps: int, fee_exponent: int
) -> tuple[float | None, float | None, float | None]:
    """Walk integer-keyed ask book for target USDC notional.

    Returns (best_ask, vwap_price, fee_per_share_usdc). Returns None for vwap/fee when
    available resting depth below 1.00 cannot fill at least 99% of notional_usd.
    """
    if not ask_book:
        return None, None, None
    levels = sorted(ask_book.items())
    best_ask = levels[0][0] / PRICE_SCALE
    spent = 0.0
    shares = 0.0
    total_fee = 0.0
    for px_u, sz in levels:
        if px_u <= 0 or sz <= 0.0:
            continue
        px = px_u / PRICE_SCALE
        cap = px * sz
        take_usd = min(notional_usd - spent, cap)
        take_sh = take_usd / px
        shares += take_sh
        spent += take_usd
        total_fee += level_fee_usdc(take_sh, px, fee_rate_bps, fee_exponent)
        if spent >= notional_usd - 1e-9:
            break
    if shares <= 0.0 or spent < notional_usd * 0.99:
        return best_ask, None, None
    return best_ask, spent / shares, total_fee / shares


def walk_ask_lists(
    prices: list[float] | None,
    sizes: list[float] | None,
    notional_usd: float,
    fee_rate_bps: int,
    fee_exponent: int,
) -> tuple[float | None, float | None]:
    """Walk paired ask price/size arrays; return (vwap_price, fee_per_share_usdc)."""
    if not prices or not sizes:
        return None, None
    spent = 0.0
    shares = 0.0
    total_fee = 0.0
    for px, sz in zip(prices, sizes, strict=False):
        if px is None or sz is None or px <= 0.0 or sz <= 0.0:
            continue
        cap = px * sz
        take_usd = min(notional_usd - spent, cap)
        take_sh = take_usd / px
        shares += take_sh
        spent += take_usd
        total_fee += level_fee_usdc(take_sh, px, fee_rate_bps, fee_exponent)
        if spent >= notional_usd - 1e-9:
            break
    if shares <= 0.0 or spent < notional_usd * 0.99:
        return None, None
    return spent / shares, total_fee / shares


def mean(values: list[float]) -> float:
    return sum(values) / len(values) if values else float("nan")


def run_subms_l2(data: Path) -> dict | None:
    """Part A: Replay book_deltas strictly in receipt-time order on a unified signal set."""
    bd_paths = files(data, "book_deltas", required=False)
    if not bd_paths:
        return None
    bd = pl.read_parquet(bd_paths)
    pro_mids = sorted(bd["market_id"].unique().to_list())
    markets = (
        pl.read_parquet(files(data, "markets"))
        .filter(pl.col("market_id").is_in(pro_mids))
        .sort("open_ts_ms")
    )
    if not markets.height:
        return None
    m_map = {r["market_id"]: r for r in markets.iter_rows(named=True)}
    min_open_s = int(markets["open_ts_ms"].min()) // 1000
    max_close_s = int(markets["close_ts_ms"].max()) // 1000

    cex = (
        pl.read_parquet(files(data, "cex_leadlag_dvol"))
        .sort("ts_s")
        .with_columns(
            ((pl.col("bn_spot_close") / pl.col("bn_spot_close").shift(1) - 1.0) * 10_000.0).alias("ret1s_bps")
        )
        .filter((pl.col("ts_s") >= min_open_s) & (pl.col("ts_s") < max_close_s))
    )

    signals: list[dict] = []
    last_sig_ns = -1
    for r in cex.iter_rows(named=True):
        r1 = r["ret1s_bps"]
        if r1 is None or abs(r1) < 1.5:
            continue
        t_ns = int(r["recv_ts_ns"])
        if last_sig_ns > 0 and t_ns - last_sig_ns < 3_000_000_000:
            continue
        ts_ms = int(r["ts_s"]) * 1000
        for mid in pro_mids:
            mr = m_map[mid]
            if mr["open_ts_ms"] + 5000 <= ts_ms < mr["close_ts_ms"] - 15_000:
                side = "UP" if r1 > 0 else "DOWN"
                tok = mr["token_up_id"] if side == "UP" else mr["token_down_id"]
                signals.append(
                    {
                        "market_id": mid,
                        "token_id": tok,
                        "side": side,
                        "sig_ns": t_ns,
                        "fee_rate_bps": int(mr["fee_rate_bps"]),
                        "fee_exponent": int(mr["fee_exponent"]),
                    }
                )
                last_sig_ns = t_ns
                break

    if not signals:
        return None

    queries: dict[tuple[str, str], list[tuple[int, int, int]]] = defaultdict(list)
    query_lats = (*LATENCIES_MS, MARKOUT_MS)
    for idx, sig in enumerate(signals):
        for lat in query_lats:
            queries[(sig["market_id"], sig["token_id"])].append((sig["sig_ns"] + lat * 1_000_000, idx, lat))
    for k in queries:
        queries[k].sort()

    # Maintain integer-ticked L2 state per token strictly ordered by physical receipt clock.
    snapshots: dict[tuple[int, int], tuple[float, float, float | None, float | None, float | None]] = {}
    for mid in pro_mids:
        sub = (
            bd.filter(pl.col("market_id") == mid)
            .with_row_index("_row")
            .sort(["recv_ts_ns", "_row"])
        )
        mr = m_map[mid]
        bps = int(mr["fee_rate_bps"])
        exp = int(mr["fee_exponent"])
        tokens = (mr["token_up_id"], mr["token_down_id"])
        books: dict[str, dict[str, dict[int, float]]] = {}
        q_idx = {tok: 0 for tok in tokens}
        cols = [
            "token_id",
            "event_type",
            "recv_ts_ns",
            "side",
            "price",
            "new_size",
            "bid_prices",
            "bid_sizes",
            "ask_prices",
            "ask_sizes",
            "gap_reset",
        ]
        for tok, et, rns, side, px, nsz, bp, bz, ap, az, gr in sub.select(cols).iter_rows():
            ql = queries.get((mid, tok))
            if ql:
                qi = q_idx[tok]
                while qi < len(ql) and rns > ql[qi][0]:
                    _, sidx, lat = ql[qi]
                    bk = books.get(tok)
                    if bk and bk["BID"] and bk["ASK"]:
                        bb = max(bk["BID"]) / PRICE_SCALE
                        ba, vw100, _ = walk_ask_units(bk["ASK"], 100.0, bps, exp)
                        _, vw500, fee500 = walk_ask_units(bk["ASK"], 500.0, bps, exp)
                        if ba is not None:
                            snapshots[(sidx, lat)] = (bb, ba, vw100, vw500, fee500)
                    qi += 1
                q_idx[tok] = qi
            if gr or et == "GAP_RESET":
                books.pop(tok, None)
                continue
            if et == "SNAPSHOT":
                if bp is not None and ap is not None and bz is not None and az is not None:
                    books[tok] = {
                        "BID": {price_to_units(p): float(s) for p, s in zip(bp, bz, strict=False) if s > 0},
                        "ASK": {price_to_units(p): float(s) for p, s in zip(ap, az, strict=False) if s > 0},
                    }
            elif et == "DELTA" and tok in books:
                levels = books[tok].get(side)
                if levels is not None and px is not None:
                    px_u = price_to_units(px)
                    if nsz is not None and nsz > 0:
                        levels[px_u] = float(nsz)
                    else:
                        levels.pop(px_u, None)
        for tok in tokens:
            ql = queries.get((mid, tok))
            if not ql:
                continue
            bk = books.get(tok)
            for qi in range(q_idx[tok], len(ql)):
                _, sidx, lat = ql[qi]
                if bk and bk["BID"] and bk["ASK"]:
                    bb = max(bk["BID"]) / PRICE_SCALE
                    ba, vw100, _ = walk_ask_units(bk["ASK"], 100.0, bps, exp)
                    _, vw500, fee500 = walk_ask_units(bk["ASK"], 500.0, bps, exp)
                    if ba is not None:
                        snapshots[(sidx, lat)] = (bb, ba, vw100, vw500, fee500)

    trades = pl.read_parquet(files(data, "trades")).filter(pl.col("market_id").is_in(pro_mids)).sort("recv_ts_ns")
    tr_by_tok: dict[str, list[tuple[int, float]]] = defaultdict(list)
    for tok, rns, px in trades.select(["token_id", "recv_ts_ns", "price"]).iter_rows():
        tr_by_tok[tok].append((int(rns), float(px)))

    # Enforce one identical paired denominator across naive trade tape and ALL latency scenarios.
    paired_indices: list[int] = []
    excluded_no_trade = 0
    excluded_depth_or_horizon = 0
    last_trade_px: dict[int, float] = {}
    for idx, sig in enumerate(signals):
        tl = tr_by_tok.get(sig["token_id"])
        pos = bisect.bisect_right(tl, (sig["sig_ns"], 999.0)) - 1 if tl else -1
        if pos < 0:
            excluded_no_trade += 1
            continue
        has_all = True
        for lat in (*LATENCIES_MS, MARKOUT_MS):
            snap_l = snapshots.get((idx, lat))
            if snap_l is None or (lat != MARKOUT_MS and snap_l[3] is None):
                has_all = False
                break
        if not has_all:
            excluded_depth_or_horizon += 1
            continue
        last_trade_px[idx] = tl[pos][1]
        paired_indices.append(idx)

    if not paired_indices:
        return None

    naive_mo = [
        (0.5 * (snapshots[(idx, MARKOUT_MS)][0] + snapshots[(idx, MARKOUT_MS)][1]) - last_trade_px[idx]) * 100.0
        for idx in paired_indices
    ]

    rows = []
    for lat in LATENCIES_MS:
        d_l1, d_100, d_500 = [], [], []
        g_l1, n_l1, g_500, n_500, fee_500_list = [], [], [], [], []
        for idx in paired_indices:
            sig = signals[idx]
            r0 = snapshots[(idx, 0)]
            rl = snapshots[(idx, lat)]
            r10 = snapshots[(idx, MARKOUT_MS)]
            mid10 = 0.5 * (r10[0] + r10[1])
            ask0, ask_l, vw100, vw500, fee500 = r0[1], rl[1], rl[2], rl[3], rl[4]
            assert vw500 is not None and fee500 is not None
            f_l1 = level_fee_usdc(100.0, ask_l, sig["fee_rate_bps"], sig["fee_exponent"])
            d_l1.append((ask_l - ask0) * 100.0)
            g_l1.append((mid10 - ask_l) * 100.0)
            n_l1.append((mid10 - ask_l) * 100.0 - f_l1)
            if vw100 is not None:
                d_100.append((vw100 - ask0) * 100.0)
            f_500_c = fee500 * 100.0
            d_500.append((vw500 - ask0) * 100.0)
            g_500.append((mid10 - vw500) * 100.0)
            n_500.append((mid10 - vw500) * 100.0 - f_500_c)
            fee_500_list.append(f_500_c)
        rows.append(
            {
                "lat_ms": lat,
                "n": len(paired_indices),
                "d_l1": mean(d_l1),
                "d_100": mean(d_100),
                "d_500": mean(d_500),
                "gross_l1": mean(g_l1),
                "net_l1": mean(n_l1),
                "gross_500": mean(g_500),
                "net_500": mean(n_500),
                "fee_500": mean(fee_500_list),
            }
        )

    return {
        "n_markets": len(pro_mids),
        "n_deltas": bd.height,
        "n_triggered": len(signals),
        "n_paired": len(paired_indices),
        "n_excl_trade": excluded_no_trade,
        "n_excl_depth": excluded_depth_or_horizon,
        "naive_mo": mean(naive_mo),
        "rows": rows,
    }


def run_fullday_bucket_comparison(data: Path) -> dict | None:
    """Part B: 288-round BTC 5m 1s-bucket execution drag (no future book selection).

    Clock contract for book_snapshots_1s:
      - Row labeled `ts_s` summarizes the end of bucket [ts_s, ts_s + 1s): `recv_ts_ns == ts_s*1e9`
        is the bucket open label, while `exchange_ts_ms` has median `ts_s*1000 + 998ms`.
      - CEX 1s bar `cex[ts]` also summarizes [ts, ts + 1s) and arrives at `sig_ns ≈ (ts + 1.002)s`.
      - Therefore:
          * `snap[ts - 1]` (exchange_ts_ms < ts*1000, >1.0s before sig_ns) is strictly pre-signal
            and used for any price-band eligibility check so future quotes never enter selection.
          * `snap[ts]` (exchange_ts_ms < (ts+1)*1000) is the end-of-bar bucket (~0s exchange clock,
            though physical CLOB transit can trail CEX by a few milliseconds; 1s snapshots cannot
            resolve sub-second 100-250ms execution).
          * `snap[ts + 1]` (closing near ts + 1.998s, ~+996ms after sig_ns) is the ~+1s conservative
            post-signal bucket.
          * `snap[ts + 10]` (closing near ts + 10.998s, ~+10.0s after sig_ns) is the +10s markout.
    """
    markets = pl.read_parquet(files(data, "markets")).sort("open_ts_ms")
    if markets.height <= 3:
        return None
    m_by_open = {int(r["open_ts_ms"]) // 1000: r for r in markets.iter_rows(named=True)}
    cex = (
        pl.read_parquet(files(data, "cex_leadlag_dvol"))
        .sort("ts_s")
        .with_columns(
            ((pl.col("bn_spot_close") / pl.col("bn_spot_close").shift(1) - 1.0) * 10_000.0).alias("ret1s_bps")
        )
    )
    snaps = pl.read_parquet(files(data, "book_snapshots_1s"))
    snap_map = {
        (r["market_id"], r["token_id"], int(r["ts_s"])): (
            r["best_bid"],
            r["best_ask"],
            r["ask_prices"],
            r["ask_sizes"],
            int(r["exchange_ts_ms"]),
        )
        for r in snaps.select(
            ["market_id", "token_id", "ts_s", "best_bid", "best_ask", "ask_prices", "ask_sizes", "exchange_ts_ms"]
        ).iter_rows(named=True)
    }
    trades = pl.read_parquet(files(data, "trades")).sort("recv_ts_ns")
    tr_tok: dict[str, list[tuple[int, float]]] = defaultdict(list)
    for tok, rns, px in trades.select(["token_id", "recv_ts_ns", "price"]).iter_rows():
        tr_tok[tok].append((int(rns), float(px)))

    buckets: dict[str, list[float]] = defaultdict(list)
    triggered = 0
    excl_pre = 0
    excl_exec = 0
    last_t = -999
    for r in cex.iter_rows(named=True):
        r1 = r["ret1s_bps"]
        ts = int(r["ts_s"])
        if r1 is None or abs(r1) < 4.0 or ts - last_t < 10:
            continue
        slot_open = (ts // 300) * 300
        mr = m_by_open.get(slot_open)
        if not mr or mr["resolved_ts_ms"] is None or mr["settlement_outcome"] not in (0, 1):
            continue
        if not (10 <= ts - slot_open <= 260):
            continue
        triggered += 1
        side = "UP" if r1 > 0 else "DOWN"
        tok = mr["token_up_id"] if side == "UP" else mr["token_down_id"]
        win = 1.0 if ((mr["settlement_outcome"] == 1) if side == "UP" else (mr["settlement_outcome"] == 0)) else 0.0
        sig_ns = int(r["recv_ts_ns"])

        # Pre-signal eligibility uses ONLY snap[ts - 1] (closed >1s before sig_ns) and trade <= sig_ns.
        s_pre = snap_map.get((mr["market_id"], tok, ts - 1))
        tl = tr_tok.get(tok)
        pos = bisect.bisect_right(tl, (sig_ns, 999.0)) - 1 if tl else -1
        if pos < 0 or not s_pre or s_pre[1] is None or not (0.15 <= s_pre[1] <= 0.85):
            excl_pre += 1
            continue
        if s_pre[4] * 1_000_000 > sig_ns:
            excl_pre += 1
            continue
        tr_px = tl[pos][1]

        s_bar = snap_map.get((mr["market_id"], tok, ts))
        s_p1 = snap_map.get((mr["market_id"], tok, ts + 1))
        s_10 = snap_map.get((mr["market_id"], tok, ts + 10))
        if not (s_bar and s_p1 and s_10):
            excl_exec += 1
            continue
        if s_bar[0] is None or s_bar[1] is None or s_p1[1] is None or s_10[0] is None or s_10[1] is None:
            excl_exec += 1
            continue
        bps = int(mr["fee_rate_bps"])
        exp = int(mr["fee_exponent"])
        vw_bar, fee_bar = walk_ask_lists(s_bar[2], s_bar[3], 500.0, bps, exp)
        vw_p1, fee_p1 = walk_ask_lists(s_p1[2], s_p1[3], 500.0, bps, exp)
        if vw_bar is None or fee_bar is None or vw_p1 is None or fee_p1 is None:
            excl_exec += 1
            continue

        last_t = ts
        mid10 = 0.5 * (s_10[0] + s_10[1])
        fee_l1_bar = level_fee_usdc(100.0, s_bar[1], bps, exp) / 100.0
        buckets["trade_mo"].append((mid10 - tr_px) * 100.0)
        buckets["ask_bar_mo"].append((mid10 - s_bar[1]) * 100.0)
        buckets["ask_bar_fee_mo"].append((mid10 - s_bar[1] - fee_l1_bar) * 100.0)
        buckets["vw_bar_fee_mo"].append((mid10 - vw_bar - fee_bar) * 100.0)
        buckets["vw_p1_fee_mo"].append((mid10 - vw_p1 - fee_p1) * 100.0)
        buckets["trade_settle"].append((win - tr_px) * 100.0)
        buckets["vw_p1_fee_settle"].append((win - vw_p1 - fee_p1) * 100.0)
        buckets["p1_offset_ms"].append(s_p1[4] - sig_ns / 1e6)

    n = len(buckets["trade_mo"])
    if not n:
        return None
    stages = [
        ("Last Trade\n(<=sig, no fee)", mean(buckets["trade_mo"])),
        ("Bar-End Ask\n(bucket ts, no fee)", mean(buckets["ask_bar_mo"])),
        ("Bar-End Ask\n(+ Dyn. Fee)", mean(buckets["ask_bar_fee_mo"])),
        ("$500 Walk\n(bucket ts + Fee)", mean(buckets["vw_bar_fee_mo"])),
        ("$500 Walk\n(~+1s bucket + Fee)", mean(buckets["vw_p1_fee_mo"])),
    ]
    ordered_off = sorted(buckets["p1_offset_ms"])
    med_p1_ms = ordered_off[len(ordered_off) // 2]
    return {
        "n_markets": markets.height,
        "n_trades": trades.height,
        "n_snaps": snaps.height,
        "n_triggered": triggered,
        "n_excl_pre": excl_pre,
        "n_excl_exec": excl_exec,
        "n": n,
        "med_p1_ms": med_p1_ms,
        "stages": stages,
        "trade_settle": mean(buckets["trade_settle"]),
        "vw_p1_fee_settle": mean(buckets["vw_p1_fee_settle"]),
    }


def build_svg(subms: dict, day: dict) -> str:
    W, H = 1120, 460
    parts: list[str] = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}">'.replace('"{W} "', f'"{W}" '),
        "<defs><style>",
        'text { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif; }',
        ".title { font-size: 16px; font-weight: 700; fill: #0F172A; }",
        ".subtitle { font-size: 11.5px; fill: #64748B; }",
        ".panel-title { font-size: 13px; font-weight: 600; fill: #0F172A; }",
        ".axis-lbl { font-size: 10.5px; fill: #64748B; }",
        ".tick { font-size: 9.8px; fill: #64748B; }",
        ".val { font-size: 10px; font-weight: 600; }",
        ".legend { font-size: 10.5px; fill: #334155; }",
        ".src { font-size: 9.5px; fill: #94A3B8; }",
        "</style></defs>",
        f'<rect x="1" y="1" width="{W-2}" height="{H-2}" rx="10" fill="#FFFFFF" stroke="#E2E8F0" stroke-width="1.5"/>',
        "<text x=\"34\" y=\"34\" class=\"title\">Execution Cost Reality Check: Sub-Second L2 Depth, Latency &amp; Dynamic Taker Fees</text>",
        "<text x=\"34\" y=\"52\" class=\"subtitle\">Public Binance 1s spot momentum benchmark · Paired denominators · BTC 5m taker fee 0.05 * p * (1 - p) (1.25¢ at p=0.50)</text>",
        "<line x1=\"560\" y1=\"74\" x2=\"560\" y2=\"412\" stroke=\"#E2E8F0\" stroke-width=\"1\"/>",
    ]

    # Left Panel: Sub-ms latency decay curves (paired n=21)
    lx0, lx1, ly0, ly1 = 76, 526, 108, 372
    y_min, y_max = -2.4, 3.0
    x_min, x_max = 0.0, 1000.0

    def lx(ms: float) -> float:
        return lx0 + (ms - x_min) / (x_max - x_min) * (lx1 - lx0)

    def ly(val: float) -> float:
        return ly1 - (val - y_min) / (y_max - y_min) * (ly1 - ly0)

    parts.append(
        f'<text x="34" y="84" class="panel-title">A. Millisecond L2 Replay ({subms["n_markets"]} rounds, '
        f'{subms["n_deltas"]/1e6:.2f}M deltas, paired n={subms["n_paired"]}/{subms["n_triggered"]})</text>'
    )
    for yv in (-2.0, -1.0, 0.0, 1.0, 2.0, 3.0):
        yy = ly(yv)
        is_zero = abs(yv) < 1e-9
        stroke = "#475569" if is_zero else "#F1F5F9"
        sw = "1.2" if is_zero else "1"
        parts.append(f'<line x1="{lx0}" y1="{yy:.1f}" x2="{lx1}" y2="{yy:.1f}" stroke="{stroke}" stroke-width="{sw}"/>')
        parts.append(f'<text x="{lx0-8}" y="{yy+3.5:.1f}" text-anchor="end" class="tick">{yv:+.0f}¢</text>')

    for xv in (0, 205, 500, 1000):
        xx = lx(xv)
        parts.append(f'<line x1="{xx:.1f}" y1="{ly1}" x2="{xx:.1f}" y2="{ly1+4}" stroke="#94A3B8" stroke-width="1"/>')
        parts.append(f'<text x="{xx:.1f}" y="{ly1+17}" text-anchor="middle" class="tick">{xv}ms</text>')
    parts.append(f'<text x="{(lx0+lx1)/2:.1f}" y="{ly1+36}" text-anchor="middle" class="axis-lbl">Scenario Latency Offset After CEX Signal Receipt</text>')
    parts.append(
        f'<text x="24" y="{(ly0+ly1)/2:.1f}" text-anchor="middle" class="axis-lbl" '
        f'transform="rotate(-90 24 {(ly0+ly1)/2:.1f})">+10s Mid Markout (¢ / share)</text>'
    )

    x205 = lx(205)
    parts.append(f'<line x1="{x205:.1f}" y1="{ly0}" x2="{x205:.1f}" y2="{ly1}" stroke="#D97706" stroke-width="1.2" stroke-dasharray="4,3"/>')
    parts.append(f'<rect x="{x205-48:.1f}" y="{ly0-18}" width="96" height="16" rx="3" fill="#FEF3C7"/>')
    parts.append(f'<text x="{x205:.1f}" y="{ly0-6.5}" text-anchor="middle" style="font-size:9.5px;font-weight:600;fill:#B45309;">205ms Scenario</text>')

    yn = ly(subms["naive_mo"])
    parts.append(f'<line x1="{lx0}" y1="{yn:.1f}" x2="{lx1}" y2="{yn:.1f}" stroke="#64748B" stroke-width="1.6" stroke-dasharray="6,4"/>')
    parts.append(f'<text x="{lx1-2}" y="{yn-6:.1f}" text-anchor="end" class="val" fill="#475569">Last Trade (no fee): {subms["naive_mo"]:+.2f}¢ (n={subms["n_paired"]})</text>')

    pts_l1 = " ".join(f'{lx(r["lat_ms"]):.1f},{ly(r["net_l1"]):.1f}' for r in subms["rows"])
    pts_500 = " ".join(f'{lx(r["lat_ms"]):.1f},{ly(r["net_500"]):.1f}' for r in subms["rows"])
    parts.append(f'<polyline fill="none" stroke="#2563EB" stroke-width="2.4" stroke-linejoin="round" points="{pts_l1}"/>')
    parts.append(f'<polyline fill="none" stroke="#DC2626" stroke-width="2.4" stroke-linejoin="round" points="{pts_500}"/>')

    for r in subms["rows"]:
        xx = lx(r["lat_ms"])
        yl1_p = ly(r["net_l1"])
        y500_p = ly(r["net_500"])
        parts.append(f'<circle cx="{xx:.1f}" cy="{yl1_p:.1f}" r="3.2" fill="#FFFFFF" stroke="#2563EB" stroke-width="2"/>')
        parts.append(f'<circle cx="{xx:.1f}" cy="{y500_p:.1f}" r="3.2" fill="#FFFFFF" stroke="#DC2626" stroke-width="2"/>')
        if r["lat_ms"] in (0, 205, 500, 1000):
            anch = "start" if r["lat_ms"] == 0 else ("end" if r["lat_ms"] == 1000 else "middle")
            dx = 5 if r["lat_ms"] == 0 else (-4 if r["lat_ms"] == 1000 else 0)
            parts.append(
                f'<text x="{xx+dx:.1f}" y="{yl1_p-9:.1f}" text-anchor="{anch}" class="val" '
                f'fill="#1D4ED8" stroke="#FFFFFF" stroke-width="3" paint-order="stroke">{r["net_l1"]:+.2f}¢</text>'
            )
            dy_500 = 33 if r["lat_ms"] == 0 else (16 if r["lat_ms"] in (205, 500) else 15)
            dx_500 = 2 if r["lat_ms"] == 0 else dx
            parts.append(
                f'<text x="{xx+dx_500:.1f}" y="{y500_p+dy_500:.1f}" text-anchor="{anch}" class="val" '
                f'fill="#B91C1C" stroke="#FFFFFF" stroke-width="3" paint-order="stroke">{r["net_500"]:+.2f}¢</text>'
            )

    leg_y = 420
    parts.append(f'<line x1="76" y1="{leg_y}" x2="96" y2="{leg_y}" stroke="#2563EB" stroke-width="2.4"/>')
    parts.append(f'<text x="102" y="{leg_y+3.5}" class="legend">L1 Best Ask (net of fee)</text>')
    parts.append(f'<line x1="264" y1="{leg_y}" x2="284" y2="{leg_y}" stroke="#DC2626" stroke-width="2.4"/>')
    parts.append(f'<text x="290" y="{leg_y+3.5}" class="legend">$500 L2 Depth Walk (net of per-level fee)</text>')

    # Right Panel: Full-day 288-round 1s bucket comparison
    rx0, rx1, ry0, ry1 = 626, 1086, 108, 372
    vals_r = [v for _, v in day["stages"]]
    ry_min = min(-3.0, min(vals_r) - 0.8)
    ry_max = max(5.8, max(vals_r) + 1.0)

    def ry(val: float) -> float:
        return ry1 - (val - ry_min) / (ry_max - ry_min) * (ry1 - ry0)

    parts.append(
        f'<text x="588" y="84" class="panel-title">B. Full-Day 1s-Bucket Drag ({day["n_markets"]} rounds, '
        f'pre-filtered n={day["n"]}/{day["n_triggered"]})</text>'
    )
    for yv in (-2.0, 0.0, 2.0, 4.0):
        if ry_min <= yv <= ry_max:
            yy = ry(yv)
            is_zero = abs(yv) < 1e-9
            stroke = "#475569" if is_zero else "#F1F5F9"
            sw = "1.2" if is_zero else "1"
            parts.append(f'<line x1="{rx0}" y1="{yy:.1f}" x2="{rx1}" y2="{yy:.1f}" stroke="{stroke}" stroke-width="{sw}"/>')
            parts.append(f'<text x="{rx0-8}" y="{yy+3.5:.1f}" text-anchor="end" class="tick">{yv:+.0f}¢</text>')

    parts.append(
        f'<text x="584" y="{(ry0+ry1)/2:.1f}" text-anchor="middle" class="axis-lbl" '
        f'transform="rotate(-90 584 {(ry0+ry1)/2:.1f})">+10s Bucket Markout (¢ / share)</text>'
    )

    stages = day["stages"]
    slot_w = (rx1 - rx0) / len(stages)
    bar_w = 54
    y0_line = ry(0.0)
    bar_colors = ["#64748B", "#F59E0B", "#C2410C", "#DC2626", "#991B1B"]
    prev_xy = None
    for i, (label, val) in enumerate(stages):
        cx = rx0 + (i + 0.5) * slot_w
        bx = cx - bar_w / 2
        yv = ry(val)
        top = min(y0_line, yv)
        bh = max(2.0, abs(yv - y0_line))
        if prev_xy is not None:
            parts.append(
                f'<line x1="{prev_xy[0]:.1f}" y1="{prev_xy[1]:.1f}" x2="{bx:.1f}" y2="{yv:.1f}" '
                f'stroke="#CBD5E1" stroke-width="1" stroke-dasharray="3,2"/>'
            )
        parts.append(f'<rect x="{bx:.1f}" y="{top:.1f}" width="{bar_w}" height="{bh:.1f}" rx="3" fill="{bar_colors[i]}"/>')
        lbl_y = top - 7 if val >= 0 else top + bh + 13
        parts.append(f'<text x="{cx:.1f}" y="{lbl_y:.1f}" text-anchor="middle" class="val" fill="{bar_colors[i]}">{val:+.2f}¢</text>')
        l1_txt, l2_txt = label.split("\n")
        parts.append(f'<text x="{cx:.1f}" y="{ry1+16}" text-anchor="middle" class="tick">{html.escape(l1_txt)}</text>')
        parts.append(f'<text x="{cx:.1f}" y="{ry1+29}" text-anchor="middle" class="tick">{html.escape(l2_txt)}</text>')
        prev_xy = (bx + bar_w, yv)

    parts.append('<rect x="720" y="114" width="362" height="44" rx="6" fill="#FEF2F2" stroke="#FECACA" stroke-width="1"/>')
    parts.append(
        '<text x="901" y="132" text-anchor="middle" style="font-size:10px;font-weight:700;fill:#991B1B;">'
        'Hold-to-Settlement Outcome (1s buckets cannot resolve +205ms)</text>'
    )
    parts.append(
        f'<text x="901" y="148" text-anchor="middle" style="font-size:10px;font-weight:600;fill:#991B1B;">'
        f'Last Trade {day["trade_settle"]:+.2f}¢/sh  →  ~+1s Bucket ($500 + fee) {day["vw_p1_fee_settle"]:+.2f}¢/sh</text>'
    )

    parts.append(
        f'<text x="{W-30}" y="444" text-anchor="end" class="src">'
        'Source: Millibook Public Sample · 2026-12-18 UTC · Parquet v2.0 (BTC 5m)</text>'
    )
    parts.append("</svg>\n")
    return "\n".join(parts)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=SAMPLE)
    parser.add_argument("--svg", type=Path, default=None, help="Optional output path for SVG chart.")
    args = parser.parse_args()

    subms = run_subms_l2(args.data)
    day = run_fullday_bucket_comparison(args.data)
    if subms is None and day is None:
        raise SystemExit("Insufficient book_deltas or full-day snapshot data in --data.")

    if subms is not None:
        print(
            f"=== Part A: Millisecond L2 Replay ({subms['n_markets']} BTC 5m rounds, "
            f"{subms['n_deltas']:,} book_deltas, |ret_1s|>=1.5 bps) ==="
        )
        print(
            f"Signals triggered: {subms['n_triggered']} · Paired comparable: {subms['n_paired']} "
            f"(excluded: {subms['n_excl_trade']} no prior trade, {subms['n_excl_depth']} incomplete depth/horizon)"
        )
        print(
            f"Paired last-trade benchmark (<=sig_ns, no fee) +10s mid markout: "
            f"{subms['naive_mo']:+.2f}c/sh (n={subms['n_paired']})"
        )
        print(
            f"{'lat_ms':>6} {'n':>4} {'dL1':>7} {'d$100':>7} {'d$500':>7} "
            f"{'MO_L1_g':>8} {'MO_L1_n':>8} {'MO_500_g':>9} {'MO_500_n':>9} {'fee_500':>8}"
        )
        for r in subms["rows"]:
            print(
                f"{r['lat_ms']:>6} {r['n']:>4} {r['d_l1']:>+6.2f}c {r['d_100']:>+6.2f}c "
                f"{r['d_500']:>+6.2f}c {r['gross_l1']:>+7.2f}c {r['net_l1']:>+7.2f}c "
                f"{r['gross_500']:>+8.2f}c {r['net_500']:>+8.2f}c {r['fee_500']:>7.2f}c"
            )
    else:
        print("=== Part A skipped (no book_deltas partition in --data) ===")

    if day is not None:
        print(
            f"\n=== Part B: Full-Day 1s-Bucket Drag ({day['n_markets']} BTC 5m rounds, "
            f"{day['n_trades']:,} trades, {day['n_snaps']:,} 1s snaps, |ret_1s|>=4.0 bps) ==="
        )
        print(
            f"Triggered: {day['n_triggered']} · Pre-filtered comparable: {day['n']} "
            f"(excluded: {day['n_excl_pre']} pre-signal band/trade, {day['n_excl_exec']} depth/horizon) · "
            f"~+1s bucket median exchange offset: +{day['med_p1_ms']:.0f}ms"
        )
        for label, val in day["stages"]:
            print(f"  {label.replace(chr(10), ' '):<28}: {val:>+6.2f}c/sh (+10s bucket MO)")
        print(
            f"  Hold-to-settlement          : Last Trade {day['trade_settle']:+.2f}c/sh "
            f"-> ~+1s Bucket ($500 + fee) {day['vw_p1_fee_settle']:+.2f}c/sh"
        )
        print(
            "  Note: book_snapshots_1s[ts] marks end-of-second [ts, ts+1) (bucket label recv_ts_ns == ts*1e9); "
            "sub-second +100ms/+205ms fill feasibility requires millisecond book_deltas."
        )
    else:
        print("\n=== Part B skipped (fewer than 4 markets in --data; pass --pack all or lite) ===")

    if args.svg is not None:
        if subms is None or day is None:
            raise SystemExit("Both Part A (book_deltas) and Part B (full-day BTC 5m) are required for --svg.")
        args.svg.parent.mkdir(parents=True, exist_ok=True)
        args.svg.write_text(build_svg(subms, day), encoding="utf-8")
        print(f"\nWrote SVG chart: {args.svg}")


if __name__ == "__main__":
    main()
