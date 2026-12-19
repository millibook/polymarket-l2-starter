"""Offline regression for the public starter. No credentials or real transfers."""

import hashlib
import json
import runpy
import secrets
import sys
import tempfile
from contextlib import contextmanager, redirect_stdout
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from io import StringIO
from pathlib import Path
from threading import Thread
from unittest import TestCase
from unittest.mock import patch

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import check_public_safety as safety
from prepare_github_release import export

SAMPLE = safety.SAMPLES
sync = runpy.run_path(str(ROOT / "cli/quant_sync.py"))
fetch = runpy.run_path(str(ROOT / "cli/try_free_sample.py"))
replay = runpy.run_path(str(ROOT / "examples/01_reconstruct_l2_book.py"))["replay"]


class Quiet(SimpleHTTPRequestHandler):
    def log_message(self, *args):
        pass


@contextmanager
def local(directory):
    with ThreadingHTTPServer(("localhost", 0), partial(Quiet, directory=str(directory))) as httpd:
        worker = Thread(target=httpd.serve_forever, daemon=True)
        worker.start()
        try:
            yield f"http://localhost:{httpd.server_port}"
        finally:
            httpd.shutdown()
            worker.join()


class Public(TestCase):
    def test_gate_rejects_credential_paths_hosts_and_addresses(self):
        blocked = [
            "qd" + "k_" + secrets.token_urlsafe(18),
            "/" + "Users" + "/example",
            "0x" + "a" * 40,
            ".".join(["192", "0", "2", "17"]),
            ":".join(["2001", "db8", "", "1"]),
            chr(0x8D4C) + chr(0x76D8),
            "http" + "s://example.invalid/?sig=" + secrets.token_hex(16),
        ]
        for value in blocked:
            with self.assertRaises(safety.Unsafe):
                safety.safe_text(value)

    def test_pristine_data(self):
        self.assertLess(safety.check_samples(), 15_000_000)
        wallet = pl.read_parquet(SAMPLE / "wallet_fills.parquet")
        self.assertEqual(wallet.height, 300)
        self.assertTrue(wallet["wallet_alias"].str.contains(r"^W\d{3}$").all())

    def test_native_order_reset_and_duplicate(self):
        frame = pl.read_parquet(SAMPLE / "book_deltas.parquet", n_rows=4000)
        snap = frame.filter(pl.col("event_type") == "SNAPSHOT").row(0, named=True)
        snap.update(epoch=2, seq=1)
        delta = dict(
            snap,
            event_type="DELTA",
            seq=2,
            price=snap["bid_prices"][0],
            side="BID",
            prev_size=snap["bid_sizes"][0],
            new_size=0.0,
        )
        gap = dict(snap, event_type="GAP_RESET", seq=3, gap_reset=True)
        after = dict(delta, seq=4)
        books, counts, mode = replay(pl.from_dicts([after, delta, gap, snap, delta]))
        self.assertIn("native", mode)
        self.assertEqual(
            (counts["duplicates"], counts["updates"], counts["gap_resets"], counts["unanchored"]),
            (1, 1, 1, 1),
        )
        self.assertFalse(books)
        with self.assertRaises(ValueError):
            replay(pl.from_dicts([snap, delta, dict(delta, new_size=99.0)]))

    def test_epoch_requires_a_new_full_anchor(self):
        frame = pl.read_parquet(SAMPLE / "book_deltas.parquet", n_rows=4000)
        snap = frame.filter(pl.col("event_type") == "SNAPSHOT").row(0, named=True)
        snap.update(epoch=1, seq=1234)
        change = dict(
            snap,
            event_type="DELTA",
            epoch=2,
            seq=1,
            price=snap["bid_prices"][0],
            side="BID",
            prev_size=snap["bid_sizes"][0],
            new_size=0.0,
        )
        books, counts, _ = replay(pl.from_dicts([change, snap]))
        self.assertFalse(books)
        self.assertEqual((counts["epoch_resets"], counts["unanchored"], counts["updates"]), (1, 1, 0))
        with self.assertRaises(ValueError):
            replay(pl.from_dicts([change, snap]).drop("seq"))

    def test_memory_only_api_transport_and_destination(self):
        with self.assertRaises(RuntimeError):
            sync["_require_transport"]("http://example.invalid")
        with self.assertRaises(RuntimeError):
            sync["_destination"](SAMPLE, "canon/../other.parquet")

    def test_direct_release_and_corruption(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            payload = secrets.token_bytes(1621)
            source = root / "quick.zip"
            source.write_bytes(payload)
            direct = root / "v1/sample"
            direct.mkdir(parents=True)
            release = root / "assets"
            release.mkdir()
            info = export(source, release, "quick", limit=256)
            (direct / source.name).write_bytes(payload)
            official = {k: v for k, v in info.items() if k != "parts"}
            official["url"] = "/v1/sample/" + source.name
            (root / "v1/samples").write_text(json.dumps({"packages": [official]}))
            (release / "samples.json").write_text(json.dumps({"format": "starter-v1", "packages": [info]}))
            self.assertEqual(info["sha256"], hashlib.sha256(payload).hexdigest())
            with local(root) as base, redirect_stdout(StringIO()):
                namespace = fetch["fetch_catalog"].__globals__
                with patch.dict(namespace, {"_FORCE_DIRECT": True}):
                    for provider in ("direct", "github", "auto"):
                        selected, data = fetch["fetch_catalog"](base, provider, base + "/assets")
                        dest = fetch["download"](
                            selected, data["packages"][0], root / provider, package=True
                        )
                        self.assertTrue(dest.read_bytes() == payload)
                    (release / info["parts"][1]["filename"]).write_bytes(bytes(256))
                    with self.assertRaises(ValueError):
                        fetch["download"](selected, data["packages"][0], root / "invalid", package=True)
                    self.assertFalse(list((root / "invalid").iterdir()))
                    with self.assertRaises(ValueError):
                        fetch["download"](
                            selected,
                            dict(data["packages"][0], filename="../escape.zip"),
                            root / "invalid",
                            package=True,
                        )
