#!/usr/bin/env python3
"""Download and inspect Millibook's free redacted Parquet v2.0 sample (no API key required)."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
import stat
import zipfile
import shutil
from pathlib import PurePosixPath
import ipaddress
from http.client import HTTPException
from urllib.parse import urlsplit
import urllib.error
import urllib.request

MAX_BYTES = 100 * 1024**2
PACKS = {
    "lite": "millibook-lite-btc5m",
    "pro": "millibook-pro-btc5m",
    "smart_money": "millibook-smart-money",
    "preopen": "millibook-preopen-btc-eth-5m",
    "all": "millibook-all-domains-sample",
}
PREFIX = {**PACKS, "quick": "btc5m-quick"}
LEGACY = ("quick", "all")
SAMPLE_BASE = "https://samples.millibook.com"
# This versioned mirror remains usable if the official catalog cannot be reached.
DEFAULT_GITHUB_BASE = (
    "https://github.com/millibook/polymarket-l2-starter/releases/"
    "download/samples-20261218-warmup"
)
DEFAULT_CATALOG_SHA256 = "d11baa503af2d360a40ce949a36e184e2de140420b23b9053e9c084a644d7191"
DEFAULT_API_BASE = "https://api.millibook.com"


class _SecureRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        target = urlsplit(newurl)
        if (
            target.scheme != "https"
            or target.username is not None
            or target.password is not None
        ):
            raise ValueError("Unsafe redirect")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


_DIRECT_OPENER = urllib.request.build_opener(
    urllib.request.ProxyHandler({}), _SecureRedirect()
)
_DEFAULT_OPENER = urllib.request.build_opener(_SecureRedirect())
_USE_SYSTEM_PROXY = False
_FORCE_DIRECT = False
_DIRECT_VERIFIED = False
_STICKY_PROXY_FALLBACK = False


def _has_explicit_proxy_env() -> bool:
    return any(
        bool(os.environ.get(k, "").strip())
        for k in (
            "HTTPS_PROXY",
            "https_proxy",
            "HTTP_PROXY",
            "http_proxy",
            "ALL_PROXY",
            "all_proxy",
        )
    )


def _open(req: urllib.request.Request, timeout: float):
    global _DIRECT_VERIFIED, _STICKY_PROXY_FALLBACK
    if _FORCE_DIRECT:
        return _DIRECT_OPENER.open(req, timeout=timeout)
    if _USE_SYSTEM_PROXY or _STICKY_PROXY_FALLBACK or _has_explicit_proxy_env():
        return _DEFAULT_OPENER.open(req, timeout=timeout)
    eff_timeout = timeout if _DIRECT_VERIFIED else min(timeout, 5.0)
    try:
        resp = _DIRECT_OPENER.open(req, timeout=eff_timeout)
        _DIRECT_VERIFIED = True
        return resp
    except urllib.error.HTTPError:
        _DIRECT_VERIFIED = True
        raise
    except (urllib.error.URLError, TimeoutError, OSError):
        if _DIRECT_VERIFIED:
            raise
        _STICKY_PROXY_FALLBACK = True
        return _DEFAULT_OPENER.open(req, timeout=timeout)


def _base(value: str) -> str:
    p = urlsplit(value)
    valid = bool(p.hostname) and p.scheme == "https"
    if p.scheme == "http" and p.hostname:
        try:
            valid = ipaddress.ip_address(p.hostname).is_loopback
        except ValueError:
            valid = p.hostname == "localhost"
    if (
        not valid
        or p.username is not None
        or p.password is not None
        or p.fragment
        or p.query
        or "\\" in value
    ):
        raise ValueError("Invalid source URL")
    return value.rstrip("/")


def _stream(url, amount, expected, file, digest):
    req = urllib.request.Request(url, headers={"User-Agent": "millibook-sample-kit/4"})
    part = hashlib.sha256()
    written = 0
    with _open(req, timeout=90) as stream:
        while chunk := stream.read(1024 * 1024):
            written += len(chunk)
            if written > amount:
                raise ValueError("Oversized sample")
            part.update(chunk)
            digest.update(chunk)
            file.write(chunk)
    if written != amount or expected and part.hexdigest() != expected:
        raise ValueError("Incomplete or corrupted sample")
    return written


def _validate(item, *, versioned=True):
    name = item["filename"]
    size = item["size_bytes"]
    sha = item["sha256"]
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_-]+\.zip", name):
        raise ValueError("Invalid sample name")
    if (
        type(size) is not int
        or not 0 < size < MAX_BYTES
        or not re.fullmatch("[a-f0-9]{64}", sha)
    ):
        raise ValueError("Invalid sample metadata")
    if (versioned and item.get("parts")) or name.startswith("btc5m-day-"):
        raise ValueError("Retired sample. Choose --pack all.")
    if versioned:
        prefix = PREFIX[item["id"]] + "-" + sha[:12] + "-"
        if not re.fullmatch(re.escape(prefix) + r"[0-9]{8}\.zip", name):
            raise ValueError("Digest does not match file name")
    return name, size, sha


def download(base: str, item: dict, out: Path, *, package: bool = True) -> Path:
    if not package:
        raise ValueError("Only verified archives are supported")
    base = _base(base)
    name, size, sha = _validate(item, versioned=not base.startswith("http://"))
    location = item.get("url", "")
    if item.get("_release"):
        url = base + "/" + name
    elif location == "/v1/sample/" + name:
        url = base + location
    elif location == SAMPLE_BASE + "/" + name:
        url = location
    else:
        raise ValueError("Invalid sample location")
    if out.is_symlink():
        raise ValueError("Refusing linked directory")
    out.mkdir(parents=True, exist_ok=True)
    dest = out / name
    if dest.is_symlink():
        raise ValueError("Refusing linked archive")
    if dest.exists():
        if dest.is_file() and dest.stat().st_size == size:
            with dest.open("rb") as stream:
                digest = hashlib.sha256()
                for chunk in iter(lambda: stream.read(1 << 20), b""):
                    digest.update(chunk)
                if digest.hexdigest() == sha:
                    return dest
        raise FileExistsError("Local file differs. Choose a fresh --out directory.")
    with tempfile.TemporaryDirectory(dir=out) as td:
        part = Path(td) / "verified.part"
        with part.open("xb") as stream:
            chunks = item.get("parts")
            if not chunks:
                _stream(url, size, sha, stream, hashlib.sha256())
            else:
                # Only a loopback v1 preview may use the old split-file transport.
                if not (
                    base.startswith("http://")
                    and item.get("_release")
                    and item["id"] == "quick"
                    and size <= 15 * 1024**2
                    and 1 <= len(chunks) <= 100
                ):
                    raise ValueError("Retired transport")
                total = hashlib.sha256()
                count = 0
                for i, chunk in enumerate(chunks, 1):
                    expected = f"{name}.part{i:03d}"
                    length = chunk["size_bytes"]
                    if (
                        chunk["filename"] != expected
                        or type(length) is not int
                        or not 0 < length <= size - count
                        or not re.fullmatch("[0-9a-f]{64}", chunk["sha256"])
                    ):
                        raise ValueError("Invalid part")
                    count += _stream(
                        base + "/" + expected, length, chunk["sha256"], stream, total
                    )
                if count != size or total.hexdigest() != sha:
                    raise ValueError("Invalid local archive")
        os.link(part, dest)
    return dest


def extract(archive, directory):
    """Never overlay a paid sync or follow paths supplied by a ZIP."""
    if directory.exists() or directory.is_symlink():
        raise FileExistsError("Use a new extraction directory")
    directory.parent.mkdir(parents=True, exist_ok=True)
    with (
        zipfile.ZipFile(archive) as z,
        tempfile.TemporaryDirectory(dir=directory.parent) as temp,
    ):
        root = Path(temp) / "sample"
        root.mkdir()
        names = set()
        if (
            not 1 <= len(z.infolist()) <= 80
            or sum(i.file_size for i in z.infolist()) > 150 * 1024**2
        ):
            raise ValueError("Invalid sample size")
        for item in z.infolist():
            path = PurePosixPath(item.filename)
            if (
                path.is_absolute()
                or not path.parts
                or ".." in path.parts
                or str(path) != item.filename
                or not re.fullmatch(r"[A-Za-z0-9_.\-/]+", item.filename)
                or item.filename.casefold() in names
                or stat.S_IFMT(item.external_attr >> 16) not in (0, stat.S_IFREG)
            ):
                raise ValueError("Invalid ZIP member")
            names.add(item.filename.casefold())
            dest = root / path
            dest.parent.mkdir(parents=True, exist_ok=True)
            with z.open(item) as src, dest.open("xb") as sink:
                shutil.copyfileobj(src, sink, 1 << 20)
        if not (root / "data/canon").is_dir():
            raise ValueError("Missing canon data")
        root.rename(directory)


def _catalog(base: str, *, github: bool) -> dict:
    url = _base(base) + ("/samples.json" if github else "/v1/samples")
    with _open(
        urllib.request.Request(url, headers={"User-Agent": "millibook-sample-kit/4"}),
        timeout=20,
    ) as stream:
        body = stream.read(65537)
    if len(body) > 65536:
        raise ValueError("Invalid catalog size")
    if github and base.rstrip("/") == DEFAULT_GITHUB_BASE:
        expected = DEFAULT_CATALOG_SHA256
        if expected is None:
            # A ZIP cannot embed a hash that depends on its own final bytes.
            # A bundled client can pin the files to the official HTTPS catalog.
            official = _catalog(DEFAULT_API_BASE, github=False)
            keys = ("id", "filename", "size_bytes", "sha256")
            packages = [{k: p[k] for k in keys} for p in official["packages"]]
            wire = (
                json.dumps(
                    {"format": "canon-v2", "packages": packages},
                    sort_keys=True,
                    indent=2,
                )
                + "\n"
            )
            expected = hashlib.sha256(wire.encode()).hexdigest()
        if hashlib.sha256(body).hexdigest() != expected:
            raise ValueError("Unverified GitHub catalog")
    data = json.loads(body)
    if not isinstance(data, dict) or not isinstance(data.get("packages"), list):
        raise ValueError("Invalid catalog")
    modern = data.get("format") == "canon-v2"
    if not modern and not base.startswith("http://"):
        raise ValueError("Outdated catalog")
    ids = tuple(p["id"] for p in data["packages"])
    if modern and ids not in (LEGACY, tuple(PACKS)):
        raise ValueError("Incomplete catalog")
    day = None
    for p in data["packages"]:
        _validate(p, versioned=modern)
        if modern:
            from datetime import datetime

            date = p["filename"][-12:-4]
            datetime.strptime(date, "%Y%m%d")
            if day and date != day:
                raise ValueError("Inconsistent sample dates")
            day = date
            if (
                ids == tuple(PACKS)
                and p["id"] == "all"
                and p["size_bytes"] >= 95 * 1024**2
            ):
                raise ValueError("Oversized collection")
        p.pop("_release", None)
        if github:
            p.update(_release=True, url="")
    return data


def fetch_catalog(api_base, source, release_base):
    # Older integrations call this catalog helper with an explicit mirror.
    # obtain() performs its own direct-first, pinned two-channel fallback.
    if source == "github" or (source == "auto" and release_base):
        base = _base(release_base or DEFAULT_GITHUB_BASE)
        try:
            return base, _catalog(base, github=True)
        except (OSError, ValueError, HTTPException):
            if source != "auto":
                raise
    base = _base(api_base)
    return base, _catalog(base, github=False)


def obtain(args):
    mirror = args.release_base
    pinned = None
    failures = []
    sources = ("direct", "github") if args.source == "auto" else (args.source,)
    for provider in sources:
        if provider == "github" and not mirror and args.source == "auto":
            # An unrelated API must never cause a silent switch to our production data.
            if args.api_base.rstrip("/") not in (
                DEFAULT_API_BASE,
                "https://millibook.com",
            ):
                break
            mirror = DEFAULT_GITHUB_BASE
        try:
            base, catalog = fetch_catalog(args.api_base, provider, mirror)
            if provider == "direct" and not mirror:
                advert = catalog.get("github_release_base", "")
                if isinstance(advert, str) and re.fullmatch(
                    r"https://github\.com/millibook/polymarket-l2-starter/releases/(?:latest/download|download/[A-Za-z0-9][A-Za-z0-9_.-]{0,127})",
                    advert,
                ):
                    mirror = advert
            records = {v["id"]: v for v in catalog["packages"]}
            name = "pro" if args.pack == "quick" and "pro" in records else args.pack
            item = records.get(name)
            if not item:
                raise ValueError("Package not listed")
            identity = (item["filename"], item["size_bytes"], item["sha256"])
            if pinned is not None and identity != pinned:
                raise ValueError("Mirror version mismatch")
            pinned = identity
            candidates = [item]
            if provider == "direct" and item.get("url", "").startswith(
                SAMPLE_BASE + "/"
            ):
                candidates.append(dict(item, url="/v1/sample/" + item["filename"]))
            for record in candidates:
                try:
                    return download(base, record, args.out), provider
                except FileExistsError:
                    raise
                except (OSError, HTTPException, ValueError) as exc:
                    failures.append(str(getattr(exc, "code", type(exc).__name__)))
        except FileExistsError:
            raise
        except (
            OSError,
            HTTPException,
            TypeError,
            KeyError,
            ValueError,
            AttributeError,
        ) as exc:
            failures.append(str(getattr(exc, "code", type(exc).__name__)))
    raise SystemExit(
        ("Sample unavailable. " if args.lang == "en" else "样本暂不可用。")
        + " / ".join(failures)
    )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--lang", choices=("zh", "en"), default="zh")
    p.add_argument(
        "--api-base", default=os.environ.get("MILLIBOOK_API_BASE", DEFAULT_API_BASE)
    )
    p.add_argument(
        "--source",
        choices=("auto", "direct", "github"),
        default="auto",
        help="Auto tries the official service first and falls back to GitHub on catalog or file errors.",
    )
    p.add_argument(
        "--release-base",
        default=os.environ.get("MILLIBOOK_GITHUB_RELEASE_BASE", ""),
        help="Optional override for a trusted release. The built-in GitHub mirror is verified by default.",
    )
    p.add_argument(
        "--pack",
        choices=tuple(PREFIX),
        default="quick",
        help="lite, pro (quick), smart_money, preopen or all. Open start.html in pro or all.",
    )
    p.add_argument("--out", type=Path, default=Path("./millibook_free_sample"))
    p.add_argument(
        "--extract",
        type=Path,
        help="Unpack after SHA-256 verification into a new directory.",
    )
    g = p.add_mutually_exclusive_group()
    g.add_argument("--direct", action="store_true")
    g.add_argument("--use-proxy", action="store_true")
    args = p.parse_args()
    global _USE_SYSTEM_PROXY, _FORCE_DIRECT
    _USE_SYSTEM_PROXY, _FORCE_DIRECT = args.use_proxy, args.direct
    path, provider = obtain(args)
    if args.extract:
        extract(path, args.extract)
    step = "start.html" if args.pack in ("quick", "pro") else "README.md"
    print("SHA-256 OK", provider, path.name)
    if args.lang == "en":
        print(
            "Open" if args.extract else "Unzip and open",
            step,
            "· https://millibook.com/en/docs#agent",
        )
    else:
        print(
            "打开" if args.extract else "解压后打开",
            step,
            "· https://millibook.com/docs#agent",
        )


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        raise SystemExit("Interrupted.") from None
    except FileExistsError:
        raise SystemExit("Choose a fresh --extract or --out directory.") from None
    except (
        OSError,
        ValueError,
        TypeError,
        KeyError,
        AttributeError,
        zipfile.BadZipFile,
    ) as exc:
        raise SystemExit("Sample unavailable (" + type(exc).__name__ + ").") from None
