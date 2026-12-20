#!/usr/bin/env python3
"""Build self-contained immutable samples locally. No credentials or network access."""

from __future__ import annotations

import argparse
import json
import re
import shutil
import sys
import tempfile
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZIP_STORED, ZipFile, ZipInfo

import pyarrow.compute as pc
import pyarrow.parquet as pq
from check_public_safety import (
    ROOT,
    DATA,
    UTC_DATE,
    LIMIT,
    SECTORS,
    Unsafe,
    check_parquet,
    check_tree,
    digest,
    paths,
    safe_text,
)

MIB = 1 << 20
PREFIX = {"quick": "btc5m-quick", "all": "millibook-all-domains-sample"}
SKILL = ".agents/skills/millibook-polymarket-data/"
EXAMPLES = [
    "examples/" + name
    for name in (
        "01_reconstruct_l2_book.py",
        "02_depth_and_spread_profile.py",
        "03_duckdb_settlement_join.py",
        "sample_paths.py",
    )
]
COMMON = ["LICENSE", "DATA.md", "requirements.txt", *EXAMPLES]
INCLUDED = [
    *COMMON,
    "README.md",
    "README.zh-CN.md",
    "cli/quant_sync.py",
    "cli/try_free_sample.py",
    "llms.txt",
    SKILL + "SKILL.md",
    SKILL + "SKILL.zh-CN.md",
]
QUICK = """# Millibook · BTC 5m

Open start.html locally. The slider reads the actual UP book at each UTC second.
No server, account, browser extension or network connection is required.
The six data files under data/canon cover one round. Run the three Python examples
after installing requirements.txt in a virtual environment. See DATA.md for timing,
limitations, the separate research archive and data terms.

双击 start.html 即可离线拖动回放，无需联网。data/canon 内为同一场次的六张表。
安装 requirements.txt 后可运行 examples 下的三个示例。钱包交割仅在全维度研发包中提供。
"""


def write_checks(directory, files):
    checks = "".join(
        f"{digest(f)}  {f.relative_to(directory).as_posix()}\n" for f in sorted(files)
    )
    (directory / "SHA256SUMS.txt").write_text(checks, encoding="utf-8")


def quick_sample(directory):
    """Last complete in-play BTC round in the reviewed millisecond slice."""
    subset = {
        rel: key
        for rel, key in paths().items()
        if rel.startswith(("canon/" + SECTORS[0] + "/", "canon/shared_ref/"))
    }
    book = next(DATA / path for path, kind in subset.items() if kind == "book_deltas")
    last = pc.max(pq.read_table(book, columns=["exchange_ts_ms"])[0]).as_py()
    begin = last - last % 300000
    end = begin + 300000
    mpath = next(DATA / path for path, kind in subset.items() if kind == "markets")
    market = pq.read_table(
        mpath, filters=[("open_ts_ms", "=", begin), ("close_ts_ms", "=", end)]
    )
    if len(market) != 1 or market["resolved_ts_ms"].null_count:
        raise Unsafe("round is not resolved")
    rows = []
    for rel, kind in subset.items():
        target = directory / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        if kind == "markets":
            selected = market
        else:
            unit = "exchange_ts_ms" if kind in {"trades", "book_deltas"} else "ts_s"
            divisor = 1 if unit == "exchange_ts_ms" else 1000
            filters = [(unit, ">=", begin // divisor), (unit, "<", end // divisor)]
            if "shared_ref" not in rel:
                filters.append(("market_id", "=", market["market_id"][0].as_py()))
            selected = pq.read_table(DATA / rel, filters=filters, use_threads=False)
        if kind == "book_snapshots_1s":
            rows = sorted(
                (
                    r["ts_s"],
                    *[round(sum(r[k][:30])) for k in ("bid_sizes", "ask_sizes")],
                )
                for r in selected.select(
                    ["ts_s", "token_side", "bid_sizes", "ask_sizes"]
                ).to_pylist()
                if r["token_side"] == "UP"
            )
        pq.write_table(
            selected,
            target,
            compression="zstd",
            compression_level=10,
            row_group_size=262144,
        )
        check_parquet(target, kind)
    if len(subset) != 6 or [r[0] for r in rows] != list(
        range(begin // 1000, end // 1000)
    ):
        raise Unsafe("incomplete replay")
    write_checks(directory, directory.rglob("*.parquet"))
    template = (ROOT / "scripts/viewer.html").read_text(encoding="utf-8")
    if template.count("REPLAY_DATA") != 1:
        raise Unsafe("offline template")
    return template.replace("REPLAY_DATA", json.dumps(rows, separators=(",", ":")))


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
    if not 0 < size < LIMIT or not 0 < limit <= LIMIT:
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
        for kind in PREFIX:
            quick = kind == "quick"
            folder = tmp / "micro" if quick else DATA
            texts = {
                name: (ROOT / name).read_text(encoding="utf-8")
                for name in (COMMON if quick else INCLUDED)
            }
            if quick:
                texts.update({"start.html": quick_sample(folder), "README.md": QUICK})
            else:
                # Keep the archive independent of its own filename and catalog hash.
                client = "cli/try_free_sample.py"
                texts[client], n = re.subn(
                    r'(?m)^DEFAULT_CATALOG_SHA256 = "[0-9a-f]{64}"$',
                    "DEFAULT_CATALOG_SHA256 = None",
                    texts[client],
                )
                if n != 1:
                    raise Unsafe("missing catalog pin")
                for readme, caption in (
                    ("README.md", "Release assets and checksums"),
                    ("README.zh-CN.md", "双样本下载与校验清单"),
                ):
                    texts[readme], n = re.subn(
                        r"(?m)^\[.*?\]\(https://github\.com/millibook/polymarket-l2-starter/releases/download/samples-20261218-chainlink/btc5m-quick-.*$",
                        f"[{caption}](https://github.com/millibook/polymarket-l2-starter/releases/tag/samples-20261218-chainlink)",
                        texts[readme],
                    )
                    if n != 1:
                        raise Unsafe("missing release links")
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
