#!/usr/bin/env python3
"""Build self-contained immutable samples locally. No credentials or network access."""

from __future__ import annotations

import argparse
import json
import shutil
import sys
import tempfile
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZIP_STORED, ZipFile, ZipInfo

import pyarrow.compute as pc
import pyarrow.parquet as pq
from check_public_safety import (
    DATA,
    LIMIT,
    ROOT,
    SECTORS,
    UTC_DATE,
    Unsafe,
    check_parquet,
    check_tree,
    digest,
    paths,
    safe_text,
)

MIB = 1 << 20
PREFIX = {
    "lite": "millibook-lite-btc5m",
    "pro": "millibook-pro-btc5m",
    "smart_money": "millibook-smart-money",
    "preopen": "millibook-preopen-btc-eth-5m",
    "all": "millibook-all-domains-sample",
}
EXAMPLES = {
    "lite": ["02_depth_and_spread_profile", "03_duckdb_settlement_join"],
    "pro": [
        "01_reconstruct_l2_book",
        "02_depth_and_spread_profile",
        "03_duckdb_settlement_join",
    ],
    "smart_money": ["04_wallet_activity"],
    "preopen": ["05_preopen_replay"],
}
EXAMPLES["all"] = EXAMPLES["pro"] + EXAMPLES["smart_money"] + EXAMPLES["preopen"]
NOTES = {
    "lite": (
        "Lite · BTC 5m, 288 markets, 172,800 two-sided rows, 630,433 trades and two 86,400-row references. "
        "Includes native Chainlink spot and 60-second TWAP.\n\n全天 288 场、双向秒级快照、成交、预言机及 CEX 参考。"
    ),
    "pro": (
        "Pro · Three BTC 5m rounds from 21:30 through 21:45. Open start.html offline or run the strict replay. "
        "The oracle excerpt includes the final closing second.\n\n三场含盘前预热，双击 start.html 离线看盘。"
    ),
    "smart_money": (
        "Wallet fills · 5,000 de-identified rows, 21 columns, 1,000 per domain. "
        "Group by domain and hashed wallet.\n\n钱包和交易标识已脱敏。分层样本不代表全站成交占比。"
    ),
    "preopen": (
        "Pre-open · BTC and ETH 5m, 21:00–22:00 UTC. Four tables, 24 markets, 48 native anchors. "
        "Replay T-100s through T-1s using event_index, applied and apply_ns.\n\n"
        "原生双侧锚点、事件、秒级前十档和市场表。按接收生效时间逐秒核对 4,800 份快照。"
    ),
    "all": (
        "All · The complete BTC day, three warmed L2 rounds, BTC Strike and FED excerpts, "
        "the 5,000 fills and all 24 pre-open markets. Open start.html offline.\n\n"
        "合集含全天 BTC、三场预热、目标价与宏观市场、钱包样本和全部盘前四表。双击 start.html 回放。"
    ),
}
WARM = """
## L2 · 盘前预热

Read each market from `[open_ts_ms - 180_000, close_ts_ms)`. Start each outcome at its first
pre-open `SNAPSHOT`. Apply `DELTA` as an absolute replacement after checking the old size.
At T=0 both outcomes have 99 bid plus ask levels per outcome. For in-play statistics use
`open_ts_ms <= exchange_ts_ms < close_ts_ms`. A simulation must also gate observations by `recv_ts_ns`.
Four earlier exchange events arrived after the open. See DATA.md for quote differences.

逐场从开盘前 180 秒开始读，在 `exchange_ts_ms < open_ts_ms` 的首张完整 `SNAPSHOT` 建簿。
保留最初 520 条无锚点事件，不能从它们推算档位。以原生序号推进到开盘，两个方向各有 99 个买卖档位。
盘中统计只取 `open_ts_ms <= exchange_ts_ms < close_ts_ms`。按接收时间模拟时，禁止提前使用迟到消息。

`data/level_changes.csv` identifies the 828 pre-open and 1,106 in-play corrections to
`prev_size` and `delta_size`. It records their prior values and evidence.
No snapshot, price, absolute size or native sequence number was synthesized.
对照表给出两列修正前后的数值。开盘前依据连续原生盘前流，开盘后只修正原始删除记录中写成零的前值及差量。
"""


def readme(kind):
    commands = "\n".join("python3 examples/" + name + ".py" for name in EXAMPLES[kind])
    return (
        f"# Millibook · {UTC_DATE} UTC\n\n"
        + NOTES[kind]
        + "\n\n## Run locally · 在解压目录运行\n\nPython 3.11+\n\n\x60\x60\x60sh\n"
        "python3 -m venv .venv\n. .venv/bin/activate\npython3 -m pip install -r requirements.txt\n"
        + commands
        + "\n\x60\x60\x60\n\n"
        "The sample is under data/canon. Check data/SHA256SUMS.txt from inside data. "
        "DATA.md describes the entire sample family.\n\n样本与正式分区同路径，示例只读取本地文件。"
        + (WARM if kind in ("pro", "all") else "\n")
    )


def write_checks(directory, files):
    checks = "".join(
        f"{digest(f)}  {f.relative_to(directory).as_posix()}\n" for f in sorted(files)
    )
    (directory / "SHA256SUMS.txt").write_text(checks, encoding="utf-8")


def viewer():
    import base64
    import hashlib
    import runpy

    replay = runpy.run_path(str(ROOT / "examples/01_reconstruct_l2_book.py"))
    _, rounds = replay["warm_replay"](DATA, collect_frames=True)
    template = (ROOT / "scripts/viewer.html").read_text(encoding="utf-8")
    if template.count("REPLAY_DATA") != 1:
        raise Unsafe("offline template")
    html = template.replace(
        "REPLAY_DATA", json.dumps(rounds, separators=(",", ":"), allow_nan=False)
    )
    for tag in ("style", "script"):
        body = html.split("<" + tag + ">")[1].split("</" + tag + ">")[0]
        value = base64.b64encode(hashlib.sha256(body.encode()).digest()).decode()
        html = html.replace(tag.upper() + "_DIGEST", value)
    return html


def pro_slice(source, table, markets):
    lo, hi = 1797629400000, 1797630300000
    if table == "markets":
        return markets
    if table == "trades":
        t = pq.read_table(
            source, filters=[("exchange_ts_ms", ">=", lo), ("exchange_ts_ms", "<", hi)]
        )
        pos = pc.index_in(t["market_id"], value_set=markets["market_id"])
        return t.filter(
            pc.and_(
                pc.greater_equal(
                    t["exchange_ts_ms"], pc.take(markets["open_ts_ms"], pos)
                ),
                pc.less(t["exchange_ts_ms"], pc.take(markets["close_ts_ms"], pos)),
            )
        )
    filters = [
        ("ts_s", ">=", lo // 1000),
        ("ts_s", "<=" if table == "oracle_prices" else "<", hi // 1000),
    ]
    if table == "book_snapshots_1s":
        filters.append(("market_id", "in", markets["market_id"].to_pylist()))
    return pq.read_table(source, filters=filters)


def select_data(kind, folder):
    """Materialize partitions independently. Change encoding only, never mutate the source."""
    partitions = paths()
    markt = next(
        DATA / p
        for p in partitions
        if p.startswith("canon/" + SECTORS[0] + "/markets/")
    )
    markets = pq.read_table(
        markt,
        filters=[
            ("open_ts_ms", ">=", 1797629400000),
            ("open_ts_ms", "<", 1797630300000),
        ],
    )
    if len(markets) != 3:
        raise Unsafe("missing BTC opening")
    for rel, table in partitions.items():
        src, target = DATA / rel, folder / rel
        btc = rel.startswith(("canon/" + SECTORS[0] + "/", "canon/shared_ref/"))
        include = {
            "lite": btc and table != "book_deltas",
            "pro": btc,
            "smart_money": table == "wallet_fills",
            "preopen": rel.startswith("canon/crypto_preopen/"),
            "all": True,
        }
        if not include[kind]:
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        if kind == "pro" and table != "book_deltas":
            t = pro_slice(src, table, markets)
            pq.write_table(t, target, compression="zstd", compression_level=8)
        elif kind == "smart_money":
            # A small uncompressed, dictionary-free partition works with simple readers.
            t = pq.read_table(src)
            pq.write_table(t, target, compression="none", use_dictionary=False)
        elif kind == "preopen" and table == "preopen_deltas":
            # One physical row group per market allows narrow local reads.
            t = pq.read_table(src)
            with pq.ParquetWriter(
                target, t.schema, compression="snappy"
            ) as writer:
                for mid in pc.unique(t["market_id"]).to_pylist():
                    writer.write_table(t.filter(pc.equal(t["market_id"], mid)))
        else:
            shutil.copyfile(src, target)
            continue
        if not pq.read_schema(target).equals(pq.read_schema(src)) or not pq.read_table(
            target
        ).equals(t):
            raise Unsafe("partition or schema changed during encoding")
        check_parquet(target, table)
    checks = list(folder.rglob("*.parquet"))
    if (
        len(checks)
        != {"lite": 5, "pro": 6, "smart_money": 1, "preopen": 8, "all": 21}[kind]
    ):
        raise Unsafe("partition count")
    if kind in ("pro", "all"):
        evidence = folder / "level_changes.csv"
        shutil.copyfile(DATA / evidence.name, evidence)
        checks.append(evidence)
    write_checks(folder, checks)


def archive(dest, data, texts):
    """Normalize header timestamps and permissions, never accept arbitrary input files."""
    with ZipFile(dest, "x", allowZip64=False) as z:
        for p in sorted((data / "canon").rglob("*.parquet")):
            name = p.relative_to(data).as_posix()
            if name not in paths() or p.is_symlink():
                raise Unsafe("unlisted partition")
            info = ZipInfo("data/" + name)
            info.create_system = 3
            info.external_attr = 0o100644 << 16
            info.compress_type = ZIP_STORED
            with p.open("rb") as f, z.open(info, "w") as sink:
                shutil.copyfileobj(f, sink, length=MIB)
        if (data / "level_changes.csv").exists():
            texts["data/level_changes.csv"] = (data / "level_changes.csv").read_text(
                encoding="utf-8"
            )
        texts["data/SHA256SUMS.txt"] = (data / "SHA256SUMS.txt").read_text(
            encoding="utf-8"
        )
        for rel, text in sorted(texts.items()):
            safe_text(text)
            info = ZipInfo(rel)
            info.create_system = 3
            info.external_attr = 0o100644 << 16
            z.writestr(info, text.encode(), compress_type=ZIP_DEFLATED, compresslevel=9)
    with ZipFile(dest) as z:
        if z.testzip() is not None:
            raise Unsafe("archive CRC")


def export(path, out, kind, limit=LIMIT):
    size = path.stat().st_size
    if not 0 < size < (95 * MIB if kind == "all" else LIMIT) or not 0 < limit <= LIMIT:
        raise Unsafe("archive too large")
    # Explicit v1 export for small local clients. The v2 builder never splits a ZIP.
    if limit < LIMIT:
        if kind != "quick" or size > 15 * MIB or (size + limit - 1) // limit > 100:
            raise Unsafe("offline split limit")
        record = {
            "id": kind,
            "filename": path.name,
            "size_bytes": size,
            "sha256": digest(path),
        }
        parts = []
        with path.open("rb") as f:
            while buf := f.read(limit):
                part = out / f"{path.name}.part{len(parts) + 1:03d}"
                with part.open("xb") as w:
                    w.write(buf)
                parts.append(
                    {
                        "filename": part.name,
                        "size_bytes": len(buf),
                        "sha256": digest(part),
                    }
                )
        return dict(record, parts=parts)
    sha = digest(path)
    name = f"{PREFIX[kind]}-{sha[:12]}-{UTC_DATE.replace('-', '')}.zip"
    if (out / name).exists():
        raise Unsafe("immutable release already exists")
    path.rename(out / name)
    return {"id": kind, "filename": name, "sha256": sha, "size_bytes": size}


def build(out: Path):
    if out.is_symlink() or out.exists() and (not out.is_dir() or any(out.iterdir())):
        raise Unsafe("choose a fresh release directory")
    check_tree()
    out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=out.parent) as work:
        tmp = Path(work)
        pending = tmp / "release"
        pending.mkdir()
        assets = []
        html = viewer()
        for kind in PREFIX:
            folder = tmp / kind / "data"
            select_data(kind, folder)
            docs = [
                "LICENSE",
                "DATA.md",
                "requirements.txt",
                "examples/sample_paths.py",
            ]
            docs.extend("examples/" + name + ".py" for name in EXAMPLES[kind])
            texts = {name: (ROOT / name).read_text(encoding="utf-8") for name in docs}
            texts["README.md"] = readme(kind)
            if kind in ("pro", "all"):
                texts["start.html"] = html
            target = tmp / (kind + ".zip")
            archive(target, folder, texts)
            assets.append(export(target, pending, kind))
        (pending / "samples.json").write_text(
            json.dumps(
                {"format": "canon-v2", "packages": assets}, sort_keys=True, indent=2
            )
            + "\n",
            encoding="utf-8",
        )
        write_checks(pending, pending.iterdir())
        if out.exists():
            out.rmdir()
        pending.rename(out)
    return assets


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=ROOT / "dist/release")
    try:
        for item in build(parser.parse_args().out):
            print(item["filename"], f"{item['size_bytes'] / MIB:.2f} MiB · SHA-256 OK")
    except Unsafe as exc:
        sys.exit(f"Release blocked. {exc}")
    except Exception:
        sys.exit("Release blocked. Check source and destination.")
