#!/usr/bin/env python3
"""Audit source, metadata and decoded Parquet cells. Never print matching data."""

from __future__ import annotations

import hashlib
import ipaddress
import os
import re
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
# Keep the original offline reader fixtures separate. They are never packaged.
SAMPLES = DATA / "sample_btc5m"
LIMIT = 100 * 1024**2
UTC_DATE = "2026-12-18"
SECTORS = (
    "crypto_updown/poly/BTC/5m",
    "crypto_strike/poly/BTC/strike",
    "macro_equity/poly/FED_MACRO/event",
)
TABLES = {
    "preopen_markets": "coin period market_id slug condition_or_series_id token_up_id token_down_id open_ts_ms close_ts_ms price_to_beat settlement_price settlement_outcome tick_size fee_rate_bps preopen_status up_anchor_origin down_anchor_origin preopen_delta_rows seq_gaps_in_t100 seq_gaps_warmup preopen_event_rows depth5_seconds depth10_seconds mirror_matches_10 mirror_tested_10 full_book_checks full_book_mismatches bbo_checks bbo_mismatches sequence_coverage quality_notes source_tier gamma_verified",
    "preopen_anchors": "coin period market_id slug condition_or_series_id token_id token_side anchor_ts_ms anchor_recv_ts_ns anchor_origin source_book_ts_ms source_book_recv_ts_ns source_book_seq epoch seq last_event_index bid_prices bid_sizes ask_prices ask_sizes",
    "preopen_deltas": "coin period market_id slug condition_or_series_id token_id token_side event_index exchange_ts_ms recv_ts_ns apply_ns epoch seq event_type side price prev_size new_size delta_size best_bid best_ask bid_prices bid_sizes ask_prices ask_sizes source applied phase mirror_update",
    "preopen_1s": "coin period market_id slug condition_or_series_id token_id token_side asof_ns offset_s ts_s last_recv_ts_ns last_event_index epoch seq anchor_origin bid_prices bid_sizes ask_prices ask_sizes mirror_ok_10",
    "markets": "domain venue coin period market_id slug event_slug condition_or_series_id token_up_id token_down_id open_ts_ms close_ts_ms resolved_ts_ms price_to_beat settlement_outcome settlement_price settlement_regime tie_rule oracle_source twap_window_sec fee_rate_bps fee_exponent maker_rebate_bps rewards_min_size rewards_max_spread tick_size capture_tier extra_json",
    "book_snapshots_1s": "domain venue coin period market_id condition_or_series_id token_id ts_s exchange_ts_ms recv_ts_ns token_side outcome_label capture_tier best_bid best_ask bid_sz_1 ask_sz_1 mid_price spread spread_bps microprice obi_top3 ask_depth_52c_usdc ask_depth_53c_usdc ask_depth_80c_usdc bid_prices bid_sizes ask_prices ask_sizes",
    "book_deltas": "domain venue coin period market_id condition_or_series_id token_id event_type exchange_ts_ms recv_ts_ns seq_or_hash epoch seq token_side outcome_label capture_tier side price prev_size new_size delta_size best_bid best_ask bid_sz_1 ask_sz_1 microprice ofi_l1 old_tick_size tick_size gap_reset is_checkpoint bid_prices bid_sizes ask_prices ask_sizes",
    "trades": "domain venue coin period market_id condition_or_series_id token_id trade_id exchange_ts_ms recv_ts_ns token_side outcome_label taker_side price size notional fee_rate_bps tx_hash proxy_wallet capture_tier",
    "wallet_fills": "domain venue coin period market_id slug event_slug condition_or_series_id token_id trade_id exchange_ts_ms recv_ts_ns outcome_label outcome_index taker_side price size notional tx_hash proxy_wallet pseudonym",
    "oracle_prices": "domain venue coin ts_s exchange_ts_ms recv_ts_ns spot_or_oracle_price full_accuracy_value raw_scale_decimals twap_60s twap_30s twap_vs_spot_bps is_carried_forward open high low close source",
    "cex_leadlag_dvol": "coin ts_s recv_ts_ns bn_spot_open bn_spot_high bn_spot_low bn_spot_close bn_spot_bid bn_spot_ask bn_spot_quote_vol bn_spot_tbuy_quote_vol tbuy_ratio_1s bn_perp_bid bn_perp_ask perp_spot_basis_bps mark_price index_price funding_rate oi_5m top_ls_ratio_5m cb_bid cb_ask deribit_dvol",
}
LEGACY = {
    "book_deltas": "domain venue coin period market_id condition_or_series_id token_id event_type exchange_ts_ms recv_ts_ns seq_or_hash epoch seq token_side outcome_label capture_tier side price prev_size new_size delta_size best_bid best_ask bid_sz_1 ask_sz_1 microprice ofi_l1 old_tick_size tick_size gap_reset is_checkpoint bid_prices bid_sizes ask_prices ask_sizes",
    "book_snapshots_1s": "domain venue coin period market_id condition_or_series_id token_id ts_s exchange_ts_ms recv_ts_ns token_side outcome_label capture_tier best_bid best_ask bid_sz_1 ask_sz_1 mid_price spread spread_bps microprice obi_top3 bid_prices bid_sizes ask_prices ask_sizes",
    "cex_leadlag_dvol": "coin ts_s recv_ts_ns bn_spot_open bn_spot_high bn_spot_low bn_spot_close bn_spot_bid bn_spot_ask bn_spot_quote_vol bn_spot_tbuy_quote_vol tbuy_ratio_1s bn_perp_bid bn_perp_ask perp_spot_basis_bps mark_price index_price funding_rate oi_5m top_ls_ratio_5m cb_bid cb_ask deribit_dvol",
    "markets": "domain venue coin period market_id slug event_slug condition_or_series_id token_up_id token_down_id open_ts_ms close_ts_ms resolved_ts_ms price_to_beat settlement_outcome settlement_price settlement_regime tie_rule oracle_source twap_window_sec fee_rate_bps fee_exponent maker_rebate_bps rewards_min_size rewards_max_spread tick_size capture_tier",
    "oracle_prices": "domain venue coin ts_s exchange_ts_ms recv_ts_ns spot_or_oracle_price full_accuracy_value raw_scale_decimals twap_60s twap_30s twap_vs_spot_bps is_carried_forward open high low close source",
    "trades": "domain venue coin period market_id condition_or_series_id token_id trade_id exchange_ts_ms recv_ts_ns token_side outcome_label taker_side price size notional fee_rate_bps capture_tier",
    "wallet_fills": "minute_utc wallet_alias market_alias outcome_index taker_side price_band size_band",
}

# The scanner does not need real secrets or network addresses as fixtures.
RESTRICTED = (
    ("network address", r"(?<![\d.])(?:\d{1,3}\.){3}\d{1,3}(?![\d.])"),
    (
        "local path",
        r"(?i)(?:/(?:users|home|root|private|etc|var|mnt|opt|srv)/|[a-z]:[\\/]user[s][\\/]|(?:^|/)\.ssh/|fil[e]://)",
    ),
    (
        "key material",
        r"(?i)(?:qdk_[a-z0-9_*.-]{4,}|(?:tprv|tpub|xpub|xprv)[a-z0-9]{40,}|-----BEGIN [A-Z ]*PRIVATE KEY|ssh-(?:rsa|ed25519)\s+[A-Za-z0-9+/]{30,})",
    ),
    (
        "access credential",
        r"(?i)(?:gh[pousr]_[\w-]{20,}|github_pat_[\w-]{20,}|(?:sk_live_|whsec_|AKIA)[a-z0-9+=/_-]{12,}|Bearer\s+[\w.-]{15,})",
    ),
    (
        "embedded credentials",
        r"(?i)(?:(?:secret|token|api[_-]?key|password|cookie|hmac[_-]?key)\s*[:=]\s*['\x22][a-z0-9_=/+.-]{16,}|https?://[^/\s]+:[^/\s]+@|[?&](?:sig|signature|token|key|X-Amz-Signature)=[\w.%/+_-]{6,})",
    ),
    ("wallet identity", r"(?i)\b0x[0-9a-f]{40}\b"),
    (
        "restricted wording",
        r"(?i)(?:\u9ed1\u5323\u5b50|\u535a\u5f69|\u8d4c\u76d8|\u8ddf\u5355|\u5de8\u9cb8|\u626b\u5355|\u7b56\u7565|\u4ea4\u6613\u4fe1\u53f7|\b(?:g[a]mbling|b[e]tting|c[a]sino|copy[- ]trading|black[- ]box|a[l]pha signal|t[r]ading strategy)\b|(?:52|53|80)c(?:_|\b))",
    ),
)
RULES = [(label, re.compile(pattern)) for label, pattern in RESTRICTED]
IPV6 = re.compile(r"(?<![\w:])(?:[0-9a-fA-F]{0,4}:){2,7}[0-9a-fA-F]{0,4}(?![\w:])")
IGNORED = {
    ".git",
    ".venv",
    ".qa",
    "__pycache__",
    ".pytest_cache",
    ".ruff_cache",
    "dist",
    "millibook_data",
    "millibook_free_sample",
}
TEXT = {
    ".md",
    ".txt",
    ".py",
    ".toml",
    ".yml",
    ".yaml",
    ".json",
    ".sql",
    ".html",
    ".css",
    ".csv",
    ".js",
    ".svg",
}
_TOKEN_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._\-]{4,}")
# Salted SHA-256 digests (`pmc-safety-v1:<lowercase-token>`) so zero restricted host/repo names appear in plaintext.
_PRIVATE_HOST_DIGESTS: frozenset[str] = frozenset({
    "00a5f95ed88b01c4",
    "0538d570fa59a545",
    "1013348101911aa3",
    "1a8dd19c16b3a054",
    "2175066db2a05081",
    "267c46005d73f102",
    "5114713b230c8fd3",
    "6e1a29f853acd39d",
    "7d3d2ca3dded928c",
    "7f5829afcecfbb55",
    "83a7f0aeae3a69eb",
    "9604d55bb88e33ed",
    "9ae248ff51afafd5",
    "a0d4e4821cf94209",
    "bb344dcd2a6ac937",
    "ca9be2a8ba362f7e",
    "cd22cde0823bb816",
    "cfda18ca13bd2f6f",
})


class Unsafe(ValueError):
    """The message is a category only."""


def safe_text(text: str) -> None:
    if "\0" in text:
        raise Unsafe("opaque binary")
    # Only these literal contract identifiers may contain the legacy price suffix.
    text = re.sub(r"\bask_depth_(?:52|53|80)c_usdc\b", "depth_column", text)
    for label, pattern in RULES:
        if pattern.search(text):
            raise Unsafe(label)
    for match in _TOKEN_RE.finditer(text):
        tok = match.group(0).strip("._-").lower()
        if not tok:
            continue
        if hashlib.sha256(f"pmc-safety-v1:{tok}".encode("utf-8")).hexdigest()[:16] in _PRIVATE_HOST_DIGESTS:
            raise Unsafe("private host")
        for part in tok.split("."):
            if len(part) >= 5 and hashlib.sha256(f"pmc-safety-v1:{part}".encode("utf-8")).hexdigest()[:16] in _PRIVATE_HOST_DIGESTS:
                raise Unsafe("private host")
    for candidate in IPV6.findall(text):
        try:
            ipaddress.IPv6Address(candidate)
        except ValueError:
            continue
        raise Unsafe("network address")


def digest(path: Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def check_parquet(path: Path, table: str) -> int:
    if table not in TABLES or path.is_symlink() or not path.is_file():
        raise Unsafe("unexpected Parquet source")
    if getattr(path.stat(), "st_flags", 0) & 0x40000000:
        raise Unsafe("file not materialized")
    parquet = pq.ParquetFile(path)
    schema = parquet.schema_arrow
    legacy = "canon" not in path.parts
    columns = (LEGACY if legacy else TABLES)[table].split()
    allowed = [columns]
    if table == "book_deltas":
        # Older published packs did not carry publisher sequences.
        allowed.append([c for c in columns if c not in {"epoch", "seq"}])
        if "epoch" in schema.names:
            if "seq" not in schema.names or not pa.types.is_int64(
                schema.field("seq").type
            ):
                raise Unsafe("unexpected native sequence type")
            typ = schema.field("epoch").type
            if not (pa.types.is_string(typ) or pa.types.is_large_string(typ)):
                raise Unsafe("unexpected native epoch type")
    if schema.names not in allowed or parquet.metadata.num_rows <= 0:
        raise Unsafe("schema or row count outside public projection")
    if set(parquet.metadata.metadata or {}) - {b"ARROW:schema"} or schema.metadata:
        raise Unsafe("custom Parquet metadata")
    text_columns = []
    for field in schema:
        if field.metadata:
            raise Unsafe("custom field metadata")
        typ = field.type
        if pa.types.is_string(typ) or pa.types.is_large_string(typ):
            text_columns.append(field.name)
        elif pa.types.is_list(typ) or pa.types.is_large_list(typ):
            if not pa.types.is_floating(typ.value_type) or typ.value_field.metadata:
                raise Unsafe("unexpected list type")
        elif not (
            pa.types.is_integer(typ)
            or pa.types.is_floating(typ)
            or pa.types.is_boolean(typ)
        ):
            raise Unsafe("non-public Arrow type")
    if table == "book_deltas" and "seq" not in schema.names and "canon" in path.parts:
        raise Unsafe("missing native sequence fields")
    uuid = "[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}"
    for batch in parquet.iter_batches(batch_size=65536, columns=text_columns):
        for name, array in zip(batch.schema.names, batch.columns, strict=True):
            if (
                (table == "markets" and name == "extra_json")
                or (
                    table == "preopen_markets"
                    and name == "quality_notes"
                    and pc.any(pc.not_equal(array, "")).as_py()
                )
                or (table == "trades" and name in ("proxy_wallet", "tx_hash"))
                or (table == "wallet_fills" and name == "pseudonym")
            ):
                if array.null_count != len(array):
                    raise Unsafe("unexpected personal data")
                continue
            if legacy:
                for value in pc.unique(array).to_pylist():
                    if value is None:
                        continue
                    if name in ("wallet_alias", "market_alias") and not re.fullmatch(
                        ("W" if name == "wallet_alias" else "M") + r"[0-9]{3}", value
                    ):
                        raise Unsafe("unredacted excerpt")
                    if name == "epoch" and not re.fullmatch(uuid, value):
                        raise Unsafe("invalid native epoch")
                    if name == "seq_or_hash" and re.fullmatch("[a-fA-F0-9]{40}", value):
                        continue
                    safe_text(value)
                continue
            if name in ("seq_or_hash", "trade_id", "proxy_wallet", "tx_hash", "epoch"):
                if name == "seq_or_hash":
                    expected = uuid + ":[0-9]+"
                elif name == "epoch":
                    expected = uuid
                elif table == "wallet_fills":
                    expected = (
                        "wallet" if name == "proxy_wallet" else "tx"
                    ) + "_[a-f0-9]{64}"
                    if array.null_count or (
                        name == "trade_id" and not array.equals(batch.column("tx_hash"))
                    ):
                        raise Unsafe("wallet consistency")
                else:
                    expected = r"[0-9]+-[0-9]+-[0-9]+\.[0-9]+-[0-9]+\.[0-9]+"
                if pc.any(
                    pc.invert(pc.match_substring_regex(array, "^" + expected + "$"))
                ).as_py():
                    raise Unsafe("unapproved identifier")
                continue
            for value in pc.unique(array).to_pylist():
                if value is None:
                    continue
                if re.search(r"(?i)0x[0-9a-f]{40,}", value) and not (
                    name in ("condition_or_series_id", "market_id")
                    and re.fullmatch("0x[a-fA-F0-9]{64}", value)
                ):
                    raise Unsafe("unmasked address or transaction")
                if name in ("market_id", "condition_or_series_id") and re.fullmatch(
                    r"0x[0-9a-fA-F]{64}", value
                ):
                    continue
                safe_text(value)
    return parquet.metadata.num_rows


def paths(day=UTC_DATE):
    parts = {
        f"{sector}/{name}": name
        for sector in SECTORS
        for name in ("markets", "trades", "book_snapshots_1s", "book_deltas")
        if sector == SECTORS[0] or name != "book_deltas"
    }
    for coin in ("BTC", "ETH"):
        for name in ("markets", "preopen_anchors", "preopen_deltas", "preopen_1s"):
            parts[f"crypto_preopen/poly/{coin}/5m/{name}"] = (
                "preopen_markets" if name == "markets" else name
            )
    parts.update(
        {
            f"shared_ref/{name}/BTC": name
            for name in ("oracle_prices", "cex_leadlag_dvol")
        }
    )
    parts["smart_money/poly/wallet_fills"] = "wallet_fills"
    return {f"canon/{part}/{day}.parquet": name for part, name in sorted(parts.items())}


def check_canon() -> int:
    manifest = DATA / "SHA256SUMS.txt"
    all_paths = paths()
    files = set()
    if DATA.is_symlink():
        raise Unsafe("sample link")
    for f in DATA.rglob("*"):
        if f.is_symlink():
            raise Unsafe("sample link")
        if f.is_relative_to(SAMPLES):
            continue
        if not f.is_dir():
            files.add(f.relative_to(DATA).as_posix())
    evidence = DATA / "level_changes.csv"
    if files != set(all_paths) | {manifest.name, evidence.name}:
        raise Unsafe("unexpected sample file")
    calculated, total = [], 0
    for rel, name in all_paths.items():
        path = DATA / rel
        total += path.stat().st_size
        if total >= LIMIT:
            raise Unsafe("sample size")
        count = check_parquet(path, name)
        if name == "wallet_fills" and count != 5000:
            raise Unsafe("wallet size")
        calculated.append(f"{digest(path)}  {rel}")
    calculated.append(f"{digest(evidence)}  {evidence.name}")
    if manifest.read_text(encoding="utf-8").splitlines() != calculated:
        raise Unsafe("sample checksum")
    validate_ledger(evidence)
    return total


def validate_ledger(file):
    import csv

    header = (
        "market_id token_side epoch seq exchange_ts_ms side price source_prev_size "
        "source_delta_size prev_size delta_size evidence"
    ).split()
    with file.open("r", encoding="utf-8", newline="") as stream:
        records = csv.DictReader(stream)
        if records.fieldnames != header:
            raise Unsafe("unexpected correction columns")
        entries = set()
        for r in records:
            key = tuple(r[k] for k in header[:7])
            if (
                None in r
                or key in entries
                or r["token_side"] not in ("UP", "DOWN")
                or r["side"] not in ("BID", "ASK")
                or not re.fullmatch(r"[0-9a-f-]{36}", r["epoch"])
                or not all(
                    r[k].isdigit() for k in ("market_id", "seq", "exchange_ts_ms")
                )
                or not all(
                    re.fullmatch(r"-?[0-9]+(?:[.][0-9]+)?(?:e-?[0-9]+)?", r[k])
                    for k in header[6:-1]
                )
                or r["evidence"] not in ("previous_level", "native_preopen")
            ):
                raise Unsafe("unverified correction row")
            entries.add(key)
    if len(entries) != 1934:
        raise Unsafe("incomplete reconciliation")


def check_samples() -> int:
    manifest = SAMPLES / "SHA256SUMS.txt"
    if manifest.is_symlink() or SAMPLES.is_symlink():
        raise Unsafe("sample links")
    if {p.name for p in SAMPLES.iterdir()} != {n + ".parquet" for n in LEGACY} | {
        manifest.name
    }:
        raise Unsafe("unexpected sample file")
    calculated, total = [], 0
    for name in sorted(LEGACY):
        path = SAMPLES / (name + ".parquet")
        total += path.stat().st_size
        if total >= 15_000_000:
            raise Unsafe("sample size")
        check_parquet(path, name)
        calculated.append(f"{digest(path)}  {path.name}")
    if manifest.read_text(encoding="utf-8").splitlines() != calculated:
        raise Unsafe("sample checksum")
    return total


def check_file(path: Path) -> None:
    safe_text(path.relative_to(ROOT).as_posix())
    if path.is_symlink() or not path.is_file():
        raise Unsafe("non-regular file")
    if re.fullmatch(
        r"(?i)(?:\.env(?:\..*)?|(?:credentials?|service[-_]account|secrets?)\.(?:json|toml|ya?ml)|id_(?:ed25519|rsa).*)",
        path.name,
    ):
        raise Unsafe("sensitive filename")
    if path.suffix == ".parquet" and path.is_relative_to(DATA):
        return
    if (
        path.name not in {"LICENSE", ".gitignore", ".gitattributes"}
        and path.suffix.lower() not in TEXT
    ):
        raise Unsafe("unapproved file type")
    if path.stat().st_size > 2_000_000:
        raise Unsafe("oversized text")
    safe_text(path.read_text(encoding="utf-8"))


def check_tree():
    seen = set()
    for directory, dirs, files in os.walk(ROOT, followlinks=False):
        base = Path(directory)
        if any((base / name).is_symlink() for name in dirs):
            raise Unsafe("symbolic link")
        dirs[:] = [name for name in dirs if name not in IGNORED]
        for name in files:
            if name == ".DS_Store":
                continue
            path = base / name
            check_file(path)
            seen.add(path)
    if (ROOT / ".git").exists():
        # Generated locations may be ignored locally but must never be committed.
        tracked = subprocess.check_output(
            ["git", "ls-files", "-z"], cwd=ROOT, stderr=subprocess.DEVNULL
        )
        if any(ROOT / os.fsdecode(p) not in seen for p in tracked.split(b"\0") if p):
            raise Unsafe("tracked private or generated file")
    check_samples()
    return len(seen), check_canon()


def main() -> int:
    try:
        count, size = check_tree()
    except Unsafe as exc:
        print("Public safety blocked:", str(exc), file=sys.stderr)
        return 1
    except Exception:
        print(
            "Public safety blocked: unreadable file or invalid metadata",
            file=sys.stderr,
        )
        return 1
    print(
        f"Public safety passed · {count} files · {len(TABLES)} decoded tables · {size:,} bytes"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
