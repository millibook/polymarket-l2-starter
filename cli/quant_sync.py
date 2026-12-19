#!/usr/bin/env python3
"""Millibook zero-dependency Parquet dataset sync CLI (`quant_sync.py`) with bounded link renewal & Range resume."""

from __future__ import annotations

import argparse
import concurrent.futures
import getpass
import gzip
import hashlib
import ipaddress
import re
import tempfile
from urllib.parse import urlsplit
import json
import os
from pathlib import Path
import shutil
import sys
import threading
import time
from typing import Any, Callable
import urllib.error
import urllib.request
import warnings

DEFAULT_API_BASE = "https://api.millibook.com"
_CHUNK_BYTES = 256 * 1024
_MAX_RESIGN_ATTEMPTS = 8
_DIRECT_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
_USE_SYSTEM_PROXY = False
_FORCE_DIRECT = False
_ENGLISH = False
_DIRECT_VERIFIED = False
_STICKY_PROXY_FALLBACK = False

_FATAL_KEY_ERRORS = frozenset({
    "INVALID_API_KEY",
    "KEY_REVOKED",
    "KEY_ROTATED",
    "KEY_SUSPENDED",
    "KEY_EXPIRED",
    "XIANYU_DATACENTER_BLOCKED",
    "MISSING_HISTORY_RANGES",
    "DAILY_SIGN_CAP_EXCEEDED",
})


class ApiHttpError(RuntimeError):
    """Structured HTTP API error preserving status code, machine reason, and Retry-After."""

    def __init__(self, status_code: int, reason: str, *, retry_after: float | None = None) -> None:
        self.status_code = status_code
        self.reason = reason
        self.retry_after = retry_after
        super().__init__(f"HTTP {status_code} {reason}")


class ManifestChanged(RuntimeError):
    """The file version no longer matches this sync session."""


class _SyncCancelled(BaseException):
    """Internal exception raised when the user interrupts sync with Ctrl+C."""


def _key_file_path() -> Path:
    return Path.home() / ".config" / "millibook" / "api_key"


def _load_saved_key() -> str:
    path = _key_file_path()
    try:
        if path.is_symlink() or not path.is_file():
            return ""
        return path.read_text(encoding="utf-8").strip()
    except OSError:
        return ""


def _save_key_file(api_key: str) -> Path:
    path = _key_file_path()
    if path.parent.is_symlink():
        raise RuntimeError("Unsafe configuration directory")
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(path.parent, 0o700)
    except OSError:
        pass
    fd,tmp=tempfile.mkstemp(dir=path.parent, prefix=".save-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(api_key.strip()+"\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp,path)
    finally:
        Path(tmp).unlink(missing_ok=True)
    return path


def _clear_key_file() -> bool:
    path = _key_file_path()
    if path.is_symlink() or path.exists():
        path.unlink(missing_ok=True)
        return True
    return False


def scrub_error_bytes(raw: bytes) -> bytes:
    data = re.sub(rb"(?i)(?:qdk_[\w.-]{4,}|Bearer\s+[^\s]+|https?://\S+)",b"[redacted]", raw)
    return re.sub(rb"\b(?:\d{1,3}\.){3}\d{1,3}\b",b"[redacted]",data)


def _redact_key(text: str, api_key: str) -> str:
    if api_key:
        text=text.replace(api_key, "[redacted]")
    return scrub_error_bytes(text.encode()).decode("utf-8","replace")


def format_api_error(
    status_code: int,
    reason: str,
    *,
    english: bool = False,
    retry_after: float | None = None,
    api_key: str = "",
) -> str:
    """Return a user-friendly zh/en error message without ever leaking the API key."""
    wait_hint_zh = f"（建议等待约 {int(retry_after)} 秒后重试）" if retry_after and retry_after > 0 else ""
    wait_hint_en = f" (retry in ~{int(retry_after)}s)" if retry_after and retry_after > 0 else ""

    mapping_zh: dict[str, str] = {
        "INVALID_API_KEY": "卡密无效或格式错误（已隐藏原文）。请检查是否完整粘贴；若之前保存过旧卡密，请先运行 --clear-key 清除后重试。",
        "KEY_ROTATED": "This key has been replaced (KEY_ROTATED). Use the new key." if english else "该卡已轮换（KEY_ROTATED），请使用替换卡。",
        "KEY_REVOKED": "该卡密已被吊销（KEY_REVOKED），如有疑问请通过原订单联系卖家。",
        "KEY_SUSPENDED": "该卡密因多 IP 异常共享或泄露触发自动冻结（KEY_SUSPENDED），请联系卖家核实。",
        "KEY_EXPIRED": "该卡密已过期（KEY_EXPIRED）。已同步至本地的 Parquet 文件可继续永久自用。",
        "XIANYU_DATACENTER_BLOCKED": "当前闲鱼渠道卡密不支持海外云机房 IP（XIANYU_DATACENTER_BLOCKED），请在本地直连（勿走海外代理）后重试，或前往 millibook.com 升级。",
        "MISSING_HISTORY_RANGES": "该历史加购卡密尚未配置日期范围（MISSING_HISTORY_RANGES），请联系卖家处理。",
        "CHANNEL_SKU_FORBIDDEN": "当前渠道暂不支持该套餐授权（CHANNEL_SKU_FORBIDDEN），请联系卖家核实订单。",
        "OBJECT_NOT_AUTHORIZED": "所选文件或筛选条件超出当前卡密套餐权限或日期范围（OBJECT_NOT_AUTHORIZED）。请检查 --domains/--coins/--periods/--kinds/--from/--to 或运行 --status 查看授权范围。",
        "DATA_NOT_READY": "数据暂未就绪（DATA_NOT_READY）。卡密尚未激活，提取期未开始，请稍后重试或联系卖家。",
        "CONCURRENT_IP_LIMIT": f"并发活跃 IP 数已达上限（CONCURRENT_IP_LIMIT，请按返回的释放时间重试）{wait_hint_zh}，请等待冷却释放或停止其他机器的同步任务。",
        "SIGN_COOLDOWN": f"签名请求过于频繁（SIGN_COOLDOWN）{wait_hint_zh}，请稍后重试。",
        "FILE_SIGN_CAP_EXCEEDED": "单文件今日签名次数已达上限（FILE_SIGN_CAP_EXCEEDED），请明日 UTC 00:00 后重试或优先读取本地已下载文件。",
        "DAILY_SIGN_CAP_EXCEEDED": "今日总签名配额已用尽（DAILY_SIGN_CAP_EXCEEDED），请明日 UTC 00:00 后重新运行同一命令继续断点续传。",
        "RATE_LIMITED": f"请求速率受限（RATE_LIMITED）{wait_hint_zh}，请稍后重试。",
        "INVALID_BATCH": "请求批量参数无效（INVALID_BATCH），请检查参数或更新最新版 quant_sync.py。",
        "INVALID_JSON": "请求 JSON 格式无效（INVALID_JSON），请检查参数或更新最新版 quant_sync.py。",
        "BAD_REQUEST": "请求头或参数格式无效（BAD_REQUEST），请更新最新版 quant_sync.py 后重试。",
        "PAYLOAD_TOO_LARGE": "请求体过大（PAYLOAD_TOO_LARGE），请缩小筛选范围后重试。",
        "SERVICE_UNAVAILABLE": f"服务端暂时繁忙或不可用（SERVICE_UNAVAILABLE）{wait_hint_zh}，请稍后重新运行继续断点续传。",
    }
    mapping_en: dict[str, str] = {
        "INVALID_API_KEY": "Invalid or malformed API key (credential not echoed). Verify your key or run --clear-key if a stale key was saved.",
        "KEY_ROTATED": "This key has been replaced (KEY_ROTATED). Use the new key." if english else "该卡已轮换（KEY_ROTATED），请使用替换卡。",
        "KEY_REVOKED": "This API key has been revoked (KEY_REVOKED). Contact support via your original order.",
        "KEY_SUSPENDED": "API key suspended due to multi-IP sharing/leak protection (KEY_SUSPENDED). Contact support.",
        "KEY_EXPIRED": "This API key has expired (KEY_EXPIRED). Locally synced Parquet files remain yours to keep.",
        "XIANYU_DATACENTER_BLOCKED": "Xianyu funnel keys do not permit US/EU cloud datacenter IPs (XIANYU_DATACENTER_BLOCKED); connect directly without overseas proxy or upgrade on millibook.com.",
        "MISSING_HISTORY_RANGES": "This history add-on key has no authorized date ranges (MISSING_HISTORY_RANGES). Contact support.",
        "CHANNEL_SKU_FORBIDDEN": "This SKU is not enabled for this channel (CHANNEL_SKU_FORBIDDEN). Contact support.",
        "OBJECT_NOT_AUTHORIZED": "Requested files or filters are outside your SKU scope or authorized dates (OBJECT_NOT_AUTHORIZED). Run --status to inspect your scope.",
        "DATA_NOT_READY": "Data is not ready (DATA_NOT_READY). Your key has not been activated and no validity time was consumed; retry later.",
        "CONCURRENT_IP_LIMIT": f"Concurrent active IP limit reached (CONCURRENT_IP_LIMIT){wait_hint_en}. Wait for idle release or stop other active clients.",
        "SIGN_COOLDOWN": f"Sign rate limit reached (SIGN_COOLDOWN){wait_hint_en}. Please wait and retry.",
        "FILE_SIGN_CAP_EXCEEDED": "Daily per-file sign limit exceeded (FILE_SIGN_CAP_EXCEEDED). Retry after 00:00 UTC or use local synced files.",
        "DAILY_SIGN_CAP_EXCEEDED": "Daily total sign quota exceeded (DAILY_SIGN_CAP_EXCEEDED). Re-run after 00:00 UTC to resume.",
        "RATE_LIMITED": f"Too many requests (RATE_LIMITED){wait_hint_en}. Please retry later.",
        "INVALID_BATCH": "Invalid batch request (INVALID_BATCH). Update quant_sync.py or check options.",
        "INVALID_JSON": "Malformed JSON request (INVALID_JSON). Update quant_sync.py or check options.",
        "BAD_REQUEST": "Malformed HTTP request (BAD_REQUEST). Update quant_sync.py and retry.",
        "PAYLOAD_TOO_LARGE": "Request payload too large (PAYLOAD_TOO_LARGE).",
        "SERVICE_UNAVAILABLE": f"Gateway temporarily unavailable (SERVICE_UNAVAILABLE){wait_hint_en}. Re-run later to resume.",
    }

    table = mapping_en if english else mapping_zh
    if reason in table:
        msg = table[reason]
    elif status_code == 401:
        msg = ("Authentication failed (HTTP 401). Check your API key or re-save with --save-key."
               if english else "身份认证失败（HTTP 401），请核对卡密是否正确或使用 --save-key 重新保存。")
    elif status_code == 403:
        msg = ("Access denied (HTTP 403). Run --status to inspect your key status and authorized scope."
               if english else "访问被拒绝（HTTP 403），请运行 --status 检查卡密状态与授权范围。")
    elif status_code == 429:
        msg = (f"Rate limit or quota reached (HTTP 429 {reason}){wait_hint_en}. Re-run later to resume."
               if english else f"触发限流或配额限制（HTTP 429 {reason}）{wait_hint_zh}，请稍后重新运行继续断点续传。")
    elif status_code in (500, 502, 503, 504):
        msg = (f"Gateway temporarily unavailable (HTTP {status_code}). Re-run later to resume."
               if english else f"服务端暂时繁忙或不可用（HTTP {status_code}），请稍后重新运行继续断点续传。")
    else:
        msg = (f"Request failed (HTTP {status_code} {reason})."
               if english else f"请求失败（HTTP {status_code} {reason}）。")
    return _redact_key(msg, api_key)


def _has_explicit_proxy_env() -> bool:
    return any(
        bool(os.environ.get(k, "").strip())
        for k in ("HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy")
    )


def _urlopen(req: urllib.request.Request, *, timeout: float) -> Any:
    """Honor explicit HTTPS_PROXY immediately; otherwise fast-probe direct (5s) once and sticky-switch to system proxy on failure."""
    global _DIRECT_VERIFIED, _STICKY_PROXY_FALLBACK
    if _FORCE_DIRECT:
        return _DIRECT_OPENER.open(req, timeout=timeout)
    if _USE_SYSTEM_PROXY or _STICKY_PROXY_FALLBACK or _has_explicit_proxy_env():
        return urllib.request.urlopen(req, timeout=timeout)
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
        return urllib.request.urlopen(req, timeout=timeout)


def _parse_retry_after(headers: Any) -> float | None:
    if not headers:
        return None
    ra_hdr = str(headers.get("Retry-After") or "").strip()
    if ra_hdr and ra_hdr.replace(".", "", 1).isdigit():
        return float(ra_hdr)
    return None


def _sleep_cancelable(seconds: float, cancel_event: threading.Event | None) -> None:
    if seconds <= 0:
        return
    if cancel_event is not None:
        if cancel_event.wait(timeout=seconds):
            raise _SyncCancelled()
    else:
        time.sleep(seconds)


def _require_transport(url: str):
    parts = urlsplit(url)
    if not parts.hostname or parts.username is not None or parts.password is not None or parts.fragment:
        raise RuntimeError("Invalid gateway or download URL")
    if parts.scheme == "https":
        return
    if parts.scheme == "http":
        try:
            if ipaddress.ip_address(parts.hostname).is_loopback:
                return
        except ValueError:
            if parts.hostname == "localhost":
                return
    raise RuntimeError("HTTPS is required outside a local test gateway")


def _http_json(
    url: str,
    *,
    api_key: str,
    method: str = "GET",
    payload: dict[str, Any] | None = None,
    timeout: float = 30.0,
    cancel_event: threading.Event | None = None,
) -> dict[str, Any]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {
        "Accept": "application/json",
        "Accept-Encoding": "gzip",
        "User-Agent": "millibook-quant-sync/1.2",
    }
    if data is not None:
        headers["Content-Type"] = "application/json"

    for attempt in range(6):
        if cancel_event is not None and cancel_event.is_set():
            raise _SyncCancelled()
        _require_transport(url)
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        req.add_unredirected_header("Authorization", "Bearer "+api_key)
        try:
            with _urlopen(req, timeout=timeout) as resp:
                raw_body = resp.read()
                enc = str(resp.headers.get("Content-Encoding") or "").strip().lower() if resp.headers else ""
                if enc == "gzip":
                    raw_body = gzip.decompress(raw_body)
                return json.loads(raw_body.decode("utf-8"))
        except urllib.error.HTTPError as exc:
            # Never include arbitrary server text or the buyer credential in an exception.
            try:
                raw_err = exc.read()
                err_enc = str(exc.headers.get("Content-Encoding") or "").strip().lower() if exc.headers else ""
                if err_enc == "gzip":
                    raw_err = gzip.decompress(raw_err)
                payload_error = json.loads(raw_err)
                reason = payload_error.get("error", "") if isinstance(payload_error, dict) else ""
            except (OSError, ValueError):
                reason = ""
            if not isinstance(reason, str) or not reason.replace("_", "").isalnum() or not reason.isupper():
                reason = "REQUEST_FAILED"
            reason = reason.replace(api_key, "[redacted]")[:64] if api_key else reason[:64]
            ra_sec = _parse_retry_after(exc.headers)
            if exc.code == 409 and reason == "DATA_NOT_READY":
                raise SystemExit(format_api_error(409, "DATA_NOT_READY", english=_ENGLISH, api_key=api_key)) from None
            non_retryable_429 = reason in ("FILE_SIGN_CAP_EXCEEDED", "DAILY_SIGN_CAP_EXCEEDED") or (
                ra_sec is not None and ra_sec > 60.0
            )
            if exc.code in (429, 500, 502, 503, 504) and not non_retryable_429 and attempt < 5:
                wait_s = min(60.0, max(ra_sec or 0.0, min(2.0**attempt, 8.0)))
                if exc.code == 429 and wait_s >= 2.0:
                    msg = (f"[Millibook] Cooldown active (HTTP 429 {reason}), waiting {wait_s:.0f}s..."
                           if _ENGLISH else f"[Millibook] 触发限流冷却（HTTP 429 {reason}），等待 {wait_s:.0f}s 后继续...")
                    print(msg, flush=True)
                _sleep_cancelable(wait_s, cancel_event)
                continue
            raise ApiHttpError(exc.code, reason, retry_after=ra_sec) from None
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            if attempt < 5:
                _sleep_cancelable(min(2.0**attempt, 8.0), cancel_event)
                continue
            raise RuntimeError(f"Network error ({type(exc).__name__})") from None
    raise RuntimeError("Request retries exhausted")


def _sign_single(
    api_base: str,
    api_key: str,
    object_key: str,
    *,
    cancel_event: threading.Event | None = None,
) -> dict[str, Any]:
    res = _http_json(
        f"{api_base.rstrip('/')}/v1/sign-batch",
        api_key=api_key,
        method="POST",
        payload={"object_keys": [object_key]},
        cancel_event=cancel_event,
    )
    urls = res.get("urls") or []
    if not urls:
        raise RuntimeError(f"Empty signed URL response for {object_key}")
    return urls[0]


def _format_eta(seconds: float | None) -> str:
    if seconds is None or seconds < 0:
        return "--"
    secs = int(seconds)
    hours, rem = divmod(secs, 3600)
    mins, sec = divmod(rem, 60)
    if hours > 0:
        return f"{hours}h{mins:02d}m{sec:02d}s"
    return f"{mins:02d}m{sec:02d}s"


class _ProgressTracker:
    """Thread-safe aggregate progress display for TTY and non-TTY outputs."""

    def __init__(self, *, total_files: int, skipped: int, todo_bytes: int, english: bool = False) -> None:
        self._lock = threading.Lock()
        self.total_files = max(0, total_files)
        self.skipped = max(0, skipped)
        self.downloaded = 0
        self.failed = 0
        self.todo_bytes = max(0, todo_bytes)
        self.dl_bytes = 0
        self.english = english
        self._start = time.monotonic()
        self._last_render = 0.0
        self._is_tty = sys.stdout.isatty()
        self._last_line_len = 0

    def _format_line_locked(self) -> str:
        done = self.skipped + self.downloaded
        pct = (100.0 * done / self.total_files) if self.total_files > 0 else 100.0
        elapsed = max(0.001, time.monotonic() - self._start)
        mb_s = (self.dl_bytes / (1024 * 1024)) / elapsed
        speed_bps = self.dl_bytes / elapsed
        if self.todo_bytes <= self.dl_bytes:
            eta_s: float | None = 0.0
        elif speed_bps > 1.0:
            eta_s = (self.todo_bytes - self.dl_bytes) / speed_bps
        else:
            eta_s = None
        return (
            f"[{done}/{self.total_files} | {pct:5.1f}% | skipped={self.skipped} | "
            f"failed={self.failed} | {mb_s:.2f} MB/s | ETA {_format_eta(eta_s)}]"
        )

    def _clear_tty_locked(self) -> None:
        if self._is_tty and self._last_line_len > 0:
            sys.stdout.write("\r" + (" " * self._last_line_len) + "\r")
            sys.stdout.flush()
            self._last_line_len = 0

    def add_bytes(self, n_bytes: int) -> None:
        if n_bytes <= 0:
            return
        with self._lock:
            self.dl_bytes += n_bytes
            now = time.monotonic()
            if self._is_tty and (now - self._last_render) >= 0.25:
                line = self._format_line_locked()
                pad = max(0, self._last_line_len - len(line))
                sys.stdout.write("\r" + line + (" " * pad))
                sys.stdout.flush()
                self._last_line_len = len(line)
                self._last_render = now

    def record_done(self, obj_key: str, file_bytes: int) -> None:
        with self._lock:
            self.downloaded += 1
            self._clear_tty_locked()
            print(f"  [OK] {obj_key} (+{file_bytes / (1024**2):.2f} MiB)", flush=True)
            self._render_summary_locked(force_non_tty=True)

    def record_failure(self, obj_key: str, err_msg: str) -> None:
        with self._lock:
            self.failed += 1
            self._clear_tty_locked()
            print(f"  [ERR] {obj_key}: {err_msg}", flush=True)
            self._render_summary_locked(force_non_tty=True)

    def print_line(self, message: str) -> None:
        with self._lock:
            self._clear_tty_locked()
            print(message, flush=True)

    def _render_summary_locked(self, *, force_non_tty: bool = False) -> None:
        line = self._format_line_locked()
        if self._is_tty:
            pad = max(0, self._last_line_len - len(line))
            sys.stdout.write("\r" + line + (" " * pad))
            sys.stdout.flush()
            self._last_line_len = len(line)
            self._last_render = time.monotonic()
        elif force_non_tty:
            print(line, flush=True)

    def finish(self) -> None:
        with self._lock:
            if self._is_tty and self._last_line_len > 0:
                line = self._format_line_locked()
                pad = max(0, self._last_line_len - len(line))
                sys.stdout.write("\r" + line + (" " * pad) + "\n")
                sys.stdout.flush()
                self._last_line_len = 0


def _disk_free_bytes(out_dir: Path) -> int | None:
    probe = out_dir
    while not probe.exists() and probe.parent != probe:
        probe = probe.parent
    try:
        return int(shutil.disk_usage(probe).free)
    except OSError:
        return None


def _warn_if_low_disk(out_dir: Path, needed_bytes: int, *, english: bool) -> int | None:
    free_bytes = _disk_free_bytes(out_dir)
    if free_bytes is not None and needed_bytes > 0 and free_bytes < int(needed_bytes * 1.05):
        free_gib = free_bytes / (1024**3)
        need_gib = needed_bytes / (1024**3)
        if english:
            print(
                f"[!] WARNING: Low disk space at {out_dir.resolve()} "
                f"(free={free_gib:.2f} GiB, needed={need_gib:.2f} GiB). "
                "Filter with --domains/--coins/--periods/--from/--to or free disk space.",
                flush=True,
            )
        else:
            print(
                f"[!] 警告：本地磁盘可用空间不足（路径 {out_dir.resolve()} 可用 {free_gib:.2f} GiB，"
                f"预计待下载 {need_gib:.2f} GiB）。建议先清理磁盘或使用 --domains/--coins/--periods/--from/--to 按需筛选。",
                flush=True,
            )
    return free_bytes


def _destination(out_dir: Path, key: str) -> Path:
    if (len(key)>512 or not re.fullmatch(r"canon/[a-zA-Z0-9_./-]+\.parquet", key)
            or any(part in ("",".","..") for part in key.split("/"))):
        raise RuntimeError("Invalid manifest object path")
    dest=out_dir
    for part in key.split("/"):
        dest=dest/part
        if dest.is_symlink():
            raise RuntimeError("Refusing symbolic link")
    if any(dest.with_name(dest.name+suffix).is_symlink() for suffix in (".etag",".part",".part.etag")):
        raise RuntimeError("Refusing linked download sidecar")
    return dest


def _is_item_synced(out_dir: Path, item: dict[str, Any], verify: bool=False) -> bool:
    dest = _destination(out_dir, str(item["object_key"]))
    done_etag_p = dest.with_name(dest.name + ".etag")
    exp_sz = int(item.get("size_bytes") or 0)
    exp_et = str(item.get("etag") or "").strip('"')
    rec_et = done_etag_p.read_text(encoding="utf-8").strip() if done_etag_p.is_file() else ""
    if not (dest.is_file() and exp_sz > 0 and dest.stat().st_size == exp_sz and (not exp_et or rec_et == exp_et)):
        return False
    if verify and item.get("sha256"):
        hasher=hashlib.sha256()
        with dest.open("rb") as stream:
            for chunk in iter(lambda:stream.read(_CHUNK_BYTES),b""):
                hasher.update(chunk)
        return hasher.hexdigest()==item["sha256"]
    return True


def download_object_with_resign(
    *,
    api_base: str,
    api_key: str,
    item: dict[str, Any],
    out_dir: Path,
    initial_signed: dict[str, Any] | None = None,
    verify_sha256: bool = False,
    progress_cb: Callable[[int], None] | None = None,
    cancel_event: threading.Event | None = None,
) -> tuple[str, int, str]:
    """Download one Parquet file with Range resume, ETag consistency check, and bounded re-signing after a link expires."""
    obj_key = str(item["object_key"]).lstrip("/")
    expected_size = int(item.get("size_bytes") or 0)
    expected_etag = str(item.get("etag") or "").strip('"')
    expected_sha = str(item.get("sha256") or "")

    dest = _destination(out_dir, obj_key)
    dest.parent.mkdir(parents=True, exist_ok=True)
    done_etag_p = dest.with_name(dest.name + ".etag")

    if _is_item_synced(out_dir,item,verify_sha256):
        return obj_key, 0, "skipped"

    part = dest.with_name(dest.name + ".part")
    part_etag_p = dest.with_name(dest.name + ".part.etag")

    # Reset stale partial file if R2 object ETag changed (e.g. D+24h backfill overwrite)
    if part.is_file():
        previous = part_etag_p.read_text(encoding="utf-8").strip() if part_etag_p.is_file() else ""
        etag_mismatch = (expected_etag and previous != expected_etag) or (not expected_etag and bool(previous))
        if etag_mismatch or (expected_size and part.stat().st_size >= expected_size):
            part.unlink(missing_ok=True)
    if expected_etag:
        part_etag_p.write_text(expected_etag, encoding="utf-8")

    signed_info = initial_signed
    downloaded_bytes = 0
    last_err = "incomplete response"

    # The supplied batch link is the initial attempt, not a renewal. Queued
    # downloads can outlive that URL while earlier large files are in flight.
    if signed_info and signed_info.get("expires_at") and signed_info["expires_at"] <= time.time() + 2:
        signed_info = None
    for attempt in range(_MAX_RESIGN_ATTEMPTS + 1):
        if cancel_event is not None and cancel_event.is_set():
            raise _SyncCancelled()
        if signed_info is None:
            signed_info = _sign_single(api_base, api_key, obj_key, cancel_event=cancel_event)
        dl_url = str(signed_info["url"])
        resume_offset = part.stat().st_size if part.is_file() else 0

        headers = {"User-Agent": "millibook-quant-sync/1.2"}
        if resume_offset > 0:
            headers["Range"] = f"bytes={resume_offset}-"

        _require_transport(dl_url)
        req = urllib.request.Request(dl_url, headers=headers, method="GET")
        try:
            with _urlopen(req, timeout=60.0) as resp:
                status = getattr(resp, "status", 200)
                resp_etag = str(resp.headers.get("ETag") or "").strip('"')
                if resp_etag and expected_etag and resp_etag != expected_etag:
                    # Do not combine data from two object versions under an old manifest.
                    part.unlink(missing_ok=True)
                    raise ManifestChanged("Object changed during download. Run sync again to refresh the manifest.")

                if status==206:
                    interval=re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)",resp.headers.get("Content-Range",""))
                    if not interval or int(interval[1])!=resume_offset or int(interval[3])!=expected_size or int(interval[2])>=expected_size:
                        part.unlink(missing_ok=True)
                        raise ManifestChanged("Range no longer matches the requested file")
                mode = "ab" if (status == 206 and resume_offset > 0) else "wb"
                with part.open(mode) as fh:
                    while True:
                        if cancel_event is not None and cancel_event.is_set():
                            raise _SyncCancelled()
                        chunk = resp.read(_CHUNK_BYTES)
                        if not chunk:
                            break
                        fh.write(chunk)
                        n_chunk = len(chunk)
                        downloaded_bytes += n_chunk
                        if progress_cb is not None:
                            progress_cb(n_chunk)

            actual = part.stat().st_size
            if expected_size and actual > expected_size:
                part.unlink(missing_ok=True)
                raise ManifestChanged("Unexpected file size. Run sync again to refresh the manifest.")
            if expected_size > 0 and actual < expected_size:
                # Resume a truncated stream from the recorded byte offset.
                signed_info = None
                continue

            if verify_sha256 and expected_sha:
                digest = hashlib.sha256()
                with part.open("rb") as rf:
                    while True:
                        blk = rf.read(_CHUNK_BYTES)
                        if not blk:
                            break
                        digest.update(blk)
                if digest.hexdigest() != expected_sha:
                    part.unlink(missing_ok=True)
                    raise IOError(f"SHA256 mismatch on {obj_key}")

            os.replace(part, dest)
            if expected_etag:
                done_etag_p.write_text(expected_etag, encoding="utf-8")
            part_etag_p.unlink(missing_ok=True)
            return obj_key, downloaded_bytes, "downloaded"
        except urllib.error.HTTPError as exc:
            last_err = f"HTTP {exc.code}"
            if exc.code in (401, 403):
                # Renew a stale link without discarding the partial file.
                signed_info = None
                continue
            if exc.code == 416:
                part.unlink(missing_ok=True)
                signed_info = None
                continue
            ra_sec = _parse_retry_after(exc.headers)
            if exc.code == 429 and ra_sec is not None:
                wait_s = min(30.0, max(ra_sec, 0.5))
            else:
                wait_s = min(1.5 * (attempt + 1), 5.0)
            _sleep_cancelable(wait_s, cancel_event)
            if exc.code not in (429, 500, 502, 503, 504):
                signed_info = None
        except (ManifestChanged, _SyncCancelled, ApiHttpError):
            raise
        except Exception as exc:
            last_err = type(exc).__name__
            signed_info = None
            _sleep_cancelable(min(1.5 * (attempt + 1), 5.0), cancel_event)

    raise RuntimeError(f"Failed downloading {obj_key} after {_MAX_RESIGN_ATTEMPTS} re-signs: {last_err}")


def _build_filters(
    *,
    domains: list[str] | None = None,
    venues: list[str] | None = None,
    coins: list[str] | None = None,
    periods: list[str] | None = None,
    kinds: list[str] | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
) -> dict[str, Any]:
    filters: dict[str, Any] = {}
    if domains:
        filters["domains"] = domains
    if venues:
        filters["venues"] = venues
    if coins:
        filters["coins"] = coins
    if periods:
        filters["periods"] = periods
    if kinds:
        filters["kinds"] = kinds
    if date_from:
        filters["date_from"] = date_from
    if date_to:
        filters["date_to"] = date_to
    return filters


def _print_me_summary(me: dict[str, Any]) -> None:
    quota = me.get("quota") or {}
    print(
        f"[Millibook] SKU={me.get('sku_code')} status={me.get('status')} "
        f"bound={me.get('bound_dates')} remaining_today={quota.get('remaining_today')}",
        flush=True,
    )
    if me.get("quality_enforced") and me.get("status") == "PENDING_ACTIVATION":
        quality = me.get("quality") or {}
        if quality.get("status") == "delayed":
            last = quality["last_verified"]
            print(
                f"[Millibook] One day behind. Data is available through {last} UTC."
                if _ENGLISH
                else f"[Millibook] 数据更新延迟 1 天，当前数据截至 {last} UTC。",
                flush=True,
            )
    if me.get("purchased_dates") and me.get("phase") in ("updating", "grace"):
        end = me["purchased_dates"][1]
        label = ("Download grace period" if _ENGLISH else "冻结补下载期") if me["phase"] == "grace" else ("Updating" if _ENGLISH else "更新中")
        print(f"[Millibook] {label} · {('data through' if _ENGLISH else '已购数据截止')} {end} UTC", flush=True)
    if me.get("expiry_notice"):
        print(f"[!] {me['expiry_notice']}", flush=True)


def _print_manifest_notices(manifest: dict[str, Any]) -> None:
    files = list(manifest.get("files") or [])
    print(
        f"[Millibook] Authorized files={len(files)} total_gib={int(manifest.get('total_bytes') or 0) / (1024**3):.2f} "
        f"bound={manifest.get('bound_dates')}",
        flush=True,
    )
    if manifest.get("authorized_ranges"):
        if _ENGLISH:
            spans = ", ".join(f"{a} to {b}" for a, b in manifest["authorized_ranges"])
            print(f"[Millibook] Additional history covers {spans} UTC", flush=True)
        else:
            spans = "、".join(f"{a} 至 {b}" for a, b in manifest["authorized_ranges"])
            print(f"[Millibook] 本次历史加购范围 {spans} UTC", flush=True)
    purchased = manifest.get("purchased_dates")
    deadline = manifest.get("download_until")
    if purchased and deadline:
        cutoff = time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime(deadline))
        if _ENGLISH:
            phase = "Download grace period. " if manifest.get("phase") == "grace" else ""
            print(
                f"[Millibook] {phase}Purchased dates {purchased[0]} to {purchased[1]} UTC. "
                f"Download before {cutoff}.",
                flush=True,
            )
        else:
            phase = "补下载期，" if manifest.get("phase") == "grace" else ""
            print(
                f"[Millibook] {phase}已购日期 {purchased[0]} 至 {purchased[1]} UTC，下载截止 {cutoff}",
                flush=True,
            )


def check_status(
    *,
    api_base: str,
    api_key: str,
    out_dir: Path,
    domains: list[str] | None = None,
    venues: list[str] | None = None,
    coins: list[str] | None = None,
    periods: list[str] | None = None,
    kinds: list[str] | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
    inspect_only: bool = False,
) -> dict[str, Any]:
    """Inspect key status & quota via `/v1/me` without activating PENDING_ACTIVATION keys."""
    me = _http_json(f"{api_base.rstrip('/')}/v1/me", api_key=api_key, method="GET")
    _print_me_summary(me)
    quota = me.get("quota") or {}
    exp_ts = me.get("expires_at") or me.get("download_until")
    exp_str = time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime(exp_ts)) if exp_ts else "N/A (not activated)"
    status_val = str(me.get("status") or "")
    if _ENGLISH:
        print(
            f"[Status] plan={me.get('sku_display_name') or me.get('sku_code')} | "
            f"window_mode={me.get('window_mode')} | expires={exp_str} | "
            f"daily_quota={quota.get('remaining_today')}/{quota.get('daily_total_sign_cap')} | "
            f"max_concurrent_ips={quota.get('max_concurrent_ips')}",
            flush=True,
        )
    else:
        print(
            f"[状态] 套餐={me.get('sku_display_name') or me.get('sku_code')} | "
            f"窗口模式={me.get('window_mode')} | 有效期至={exp_str} | "
            f"今日剩余签名={quota.get('remaining_today')}/{quota.get('daily_total_sign_cap')} | "
            f"最大并发IP={quota.get('max_concurrent_ips')}",
            flush=True,
        )

    if inspect_only or status_val != "ACTIVE":
        if status_val == "PENDING_ACTIVATION":
            msg = (
                "[Dry-Run] Key is PENDING_ACTIVATION. Preview only via /v1/me; activation has NOT been consumed."
                if _ENGLISH
                else "[预检] 当前卡密为 PENDING_ACTIVATION（未激活），本次仅调用 /v1/me，未消耗激活与有效期。"
            )
            print(msg, flush=True)
        return {"me": me, "manifest": None, "todo_bytes": 0, "free_bytes": _disk_free_bytes(out_dir)}

    filters = _build_filters(
        domains=domains,
        venues=venues,
        coins=coins,
        periods=periods,
        kinds=kinds,
        date_from=date_from,
        date_to=date_to,
    )
    manifest = _http_json(
        f"{api_base.rstrip('/')}/v1/manifest",
        api_key=api_key,
        method="POST",
        payload=filters,
    )
    _print_manifest_notices(manifest)
    files = list(manifest.get("files") or [])
    todo_items = [it for it in files if not _is_item_synced(out_dir, it)]
    todo_bytes = sum(int(it.get("size_bytes") or 0) for it in todo_items)
    skipped = len(files) - len(todo_items)
    free_bytes = _warn_if_low_disk(out_dir, todo_bytes, english=_ENGLISH)
    free_str = f"{free_bytes / (1024**3):.2f} GiB" if free_bytes is not None else "unknown"
    if _ENGLISH:
        print(
            f"[Dry-Run] files={len(files)} already_synced={skipped} pending={len(todo_items)} "
            f"pending_gib={todo_bytes / (1024**3):.2f} disk_free={free_str}",
            flush=True,
        )
    else:
        print(
            f"[预检] 授权文件={len(files)} 已同步={skipped} 待下载={len(todo_items)} "
            f"预计需空间={todo_bytes / (1024**3):.2f} GiB 磁盘剩余={free_str}",
            flush=True,
        )
    return {"me": me, "manifest": manifest, "todo_bytes": todo_bytes, "free_bytes": free_bytes}


def sync_dataset(
    *,
    api_base: str,
    api_key: str,
    out_dir: Path,
    domains: list[str] | None = None,
    venues: list[str] | None = None,
    coins: list[str] | None = None,
    periods: list[str] | None = None,
    kinds: list[str] | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
    workers: int = 4,
    verify_sha256: bool = False,
) -> dict[str, Any]:
    """Run full idempotent incremental sync against Millibook gateway."""
    me = _http_json(f"{api_base.rstrip('/')}/v1/me", api_key=api_key, method="GET")
    _print_me_summary(me)

    filters = _build_filters(
        domains=domains,
        venues=venues,
        coins=coins,
        periods=periods,
        kinds=kinds,
        date_from=date_from,
        date_to=date_to,
    )
    manifest = _http_json(
        f"{api_base.rstrip('/')}/v1/manifest",
        api_key=api_key,
        method="POST",
        payload=filters,
    )
    files = list(manifest.get("files") or [])
    _print_manifest_notices(manifest)

    out_dir.mkdir(parents=True, exist_ok=True)
    todo_items: list[dict[str, Any]] = []
    skipped = 0
    for it in files:
        if _is_item_synced(out_dir, it, verify_sha256):
            skipped += 1
        else:
            todo_items.append(it)

    todo_bytes = sum(int(it.get("size_bytes") or 0) for it in todo_items)
    _warn_if_low_disk(out_dir, todo_bytes, english=_ENGLISH)

    downloaded = 0
    dl_bytes = 0
    failed_files: list[dict[str, str]] = []
    tracker = _ProgressTracker(
        total_files=len(files),
        skipped=skipped,
        todo_bytes=todo_bytes,
        english=_ENGLISH,
    )
    cancel_event = threading.Event()
    batch_sz = min(24, max(8, workers * 4))

    def _run_items(items_to_run: list[dict[str, Any]], pool: concurrent.futures.ThreadPoolExecutor) -> list[dict[str, Any]]:
        nonlocal downloaded, dl_bytes
        changed: list[dict[str, Any]] = []
        for i in range(0, len(items_to_run), batch_sz):
            if cancel_event.is_set():
                break
            chunk = items_to_run[i : i + batch_sz]
            signed_resp = _http_json(
                f"{api_base.rstrip('/')}/v1/sign-batch",
                api_key=api_key,
                method="POST",
                payload={"object_keys": [str(x["object_key"]) for x in chunk]},
                cancel_event=cancel_event,
            )
            by_key = {str(u["object_key"]): u for u in (signed_resp.get("urls") or [])}
            fut_map = {
                pool.submit(
                    download_object_with_resign,
                    api_base=api_base,
                    api_key=api_key,
                    item=it,
                    out_dir=out_dir,
                    initial_signed=by_key.get(str(it["object_key"])),
                    verify_sha256=verify_sha256,
                    progress_cb=tracker.add_bytes,
                    cancel_event=cancel_event,
                ): it
                for it in chunk
            }
            fatal_exc: ApiHttpError | None = None
            for fut in concurrent.futures.as_completed(fut_map):
                it = fut_map[fut]
                obj_k = str(it["object_key"]).lstrip("/")
                try:
                    res_k, n_b, status_str = fut.result()
                    dl_bytes += n_b
                    if status_str == "downloaded":
                        downloaded += 1
                        tracker.record_done(res_k, n_b)
                except ManifestChanged:
                    changed.append(it)
                except _SyncCancelled:
                    pass
                except ApiHttpError as exc:
                    err_msg = format_api_error(
                        exc.status_code,
                        exc.reason,
                        english=_ENGLISH,
                        retry_after=exc.retry_after,
                        api_key=api_key,
                    )
                    failed_files.append({"object_key": obj_k, "error": err_msg})
                    tracker.record_failure(obj_k, err_msg)
                    if exc.reason in _FATAL_KEY_ERRORS and fatal_exc is None:
                        fatal_exc = exc
                        cancel_event.set()
                except Exception as exc:
                    err_msg = _redact_key(str(exc) or type(exc).__name__, api_key)
                    failed_files.append({"object_key": obj_k, "error": err_msg})
                    tracker.record_failure(obj_k, err_msg)
            if fatal_exc is not None:
                raise fatal_exc
        return changed

    pool = concurrent.futures.ThreadPoolExecutor(max_workers=max(1, min(workers, 8)))
    try:
        changed_items = _run_items(todo_items, pool)
        if changed_items and not cancel_event.is_set():
            msg = (
                f"[Millibook] {len(changed_items)} file(s) changed on server; refreshing manifest once..."
                if _ENGLISH
                else f"[Millibook] 检测到 {len(changed_items)} 个文件在服务端更新，正在自动刷新清单重试一次..."
            )
            tracker.print_line(msg)
            refreshed = _http_json(
                f"{api_base.rstrip('/')}/v1/manifest",
                api_key=api_key,
                method="POST",
                payload=filters,
                cancel_event=cancel_event,
            )
            ref_by_key = {str(x["object_key"]).lstrip("/"): x for x in (refreshed.get("files") or [])}
            retry_items: list[dict[str, Any]] = []
            for old_it in changed_items:
                ok_key = str(old_it["object_key"]).lstrip("/")
                if ok_key in ref_by_key:
                    retry_items.append(ref_by_key[ok_key])
                else:
                    err_msg = "Removed from refreshed manifest" if _ENGLISH else "刷新清单后该文件已下线或无权访问"
                    failed_files.append({"object_key": ok_key, "error": err_msg})
                    tracker.record_failure(ok_key, err_msg)
            still_changed = _run_items(retry_items, pool)
            for it in still_changed:
                ok_key = str(it["object_key"]).lstrip("/")
                err_msg = "Manifest changed repeatedly" if _ENGLISH else "文件版本连续变更，请稍后重试"
                failed_files.append({"object_key": ok_key, "error": err_msg})
                tracker.record_failure(ok_key, err_msg)
    except KeyboardInterrupt:
        cancel_event.set()
        msg = (
            "\n[Millibook] Interrupted by user. Partial .part files were preserved; re-run the same command to resume."
            if _ENGLISH
            else "\n[Millibook] 已中断下载。已写入的 .part 断点文件已保留，重新运行同一命令即可断点续传。"
        )
        raise SystemExit(msg) from None
    finally:
        pool.shutdown(wait=True, cancel_futures=cancel_event.is_set())
        tracker.finish()

    if failed_files:
        if _ENGLISH:
            print(f"\n[!] {len(failed_files)} file(s) failed; completed files were saved. Re-run to resume:")
        else:
            print(f"\n[!] 有 {len(failed_files)} 个文件下载失败（其余已完成文件已保存），请重新运行同一命令断点续传：")
        for entry in failed_files[:20]:
            print(f"    - {entry['object_key']}: {entry['error']}")
        if len(failed_files) > 20:
            print(f"    ... ({len(failed_files) - 20} more)")

    return {
        "total": len(files),
        "skipped": skipped,
        "downloaded": downloaded,
        "failed": len(failed_files),
        "failed_files": failed_files,
        "bytes": dl_bytes,
    }


def _legacy_command_message(legacy_cmd: list[str], prefix: str | None, *, english: bool) -> str:
    if prefix is not None:
        return (
            "[Millibook] --prefix is not supported. Use --domains, --venues, --coins, --periods, --kinds, --from, --to instead.\n"
            "Example: python3 quant_sync.py --coins BTC ETH --periods 5m 15m --out ./millibook_data"
            if english
            else "[Millibook] 不支持 --prefix 参数，请改用 --domains / --venues / --coins / --periods / --kinds / --from / --to 筛选。\n"
            "示例：python3 quant_sync.py --coins BTC ETH --periods 5m 15m --out ./millibook_data"
        )
    cmd = legacy_cmd[0] if legacy_cmd else ""
    if cmd == "init":
        return (
            "[Millibook] The 'init' subcommand is deprecated. Save your key securely (chmod 600) and check status without activating:\n"
            "  python3 quant_sync.py --save-key --dry-run"
            if english
            else "[Millibook] 无需使用 'init' 子命令。请改用 --save-key（自动 chmod 600 保存）并配合 --dry-run 预检且不消耗激活：\n"
            "  python3 quant_sync.py --save-key --dry-run"
        )
    if cmd == "pull":
        return (
            "[Millibook] The 'pull' subcommand is deprecated. Run quant_sync.py directly:\n"
            "  python3 quant_sync.py --out ./millibook_data"
            if english
            else "[Millibook] 无需使用 'pull' 子命令，请直接运行同步命令：\n"
            "  python3 quant_sync.py --out ./millibook_data"
        )
    return (
        "[Millibook] Unexpected positional argument(s). Run `python3 quant_sync.py --help` for valid options."
        if english
        else "[Millibook] 不支持的位置参数，请运行 `python3 quant_sync.py --help` 查看可用参数。"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Millibook zero-dependency incremental Parquet sync CLI")
    parser.add_argument("--key", default="", help="Prefer --save-key, hidden prompt, or MILLIBOOK_API_KEY to avoid shell history.")
    parser.add_argument("--save-key", action="store_true", help="Save key securely to ~/.config/millibook/api_key (chmod 600)")
    parser.add_argument("--clear-key", action="store_true", help="Delete saved key at ~/.config/millibook/api_key and exit")
    parser.add_argument("--status", action="store_true", help="Check only /v1/me without using a delivery slot")
    parser.add_argument("--dry-run", action="store_true",
                        help="Preview pending keys via /v1/me. Active keys also fetch a manifest for the disk estimate.")
    parser.add_argument("--lang", choices=("zh", "en"), default="zh", help="Language for delivery notices")
    parser.add_argument("--api-base", default=os.environ.get("MILLIBOOK_API_BASE", DEFAULT_API_BASE))
    parser.add_argument("--out", type=Path, default=Path("./millibook_data"), help="Local output root directory")
    parser.add_argument("--domains", nargs="*", default=None)
    parser.add_argument("--venues", nargs="*", default=None)
    parser.add_argument("--coins", nargs="*", default=None)
    parser.add_argument("--periods", nargs="*", default=None)
    parser.add_argument("--kinds", nargs="*", default=None)
    parser.add_argument("--from", dest="date_from", default=None)
    parser.add_argument("--to", dest="date_to", default=None)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--verify-sha256", action="store_true")
    parser.add_argument("--use-proxy", action="store_true", help="Force honoring system/env HTTP_PROXY/HTTPS_PROXY")
    parser.add_argument("--direct", action="store_true", help="Force direct connection bypassing all proxies")
    parser.add_argument("--prefix", default=None, help=argparse.SUPPRESS)
    parser.add_argument("legacy_cmd", nargs="*", help=argparse.SUPPRESS)
    args = parser.parse_args()

    global _USE_SYSTEM_PROXY, _FORCE_DIRECT, _ENGLISH
    _ENGLISH = args.lang == "en"
    _USE_SYSTEM_PROXY = bool(args.use_proxy)
    _FORCE_DIRECT = bool(args.direct)

    if args.legacy_cmd or args.prefix is not None:
        print(_legacy_command_message(args.legacy_cmd, args.prefix, english=_ENGLISH), file=sys.stderr)
        raise SystemExit(2)

    if args.clear_key:
        removed = _clear_key_file()
        if _ENGLISH:
            print(f"[Millibook] {'Removed' if removed else 'No'} saved key at {_key_file_path()}.")
        else:
            print(f"[Millibook] {'已清除' if removed else '未发现'}本地保存的卡密：{_key_file_path()}")
        return

    api_key = (args.key or "").strip() or os.environ.get("MILLIBOOK_API_KEY", "").strip()
    if not api_key and not args.save_key:
        api_key = _load_saved_key()
    if not api_key and sys.stdin.isatty():
        with warnings.catch_warnings():
            # Abort when a terminal cannot suppress echo.
            warnings.simplefilter("error", getpass.GetPassWarning)
            try:
                api_key = getpass.getpass("Millibook API key (hidden): ").strip()
            except (EOFError, getpass.GetPassWarning):
                api_key = ""
    if not api_key:
        parser.error("Set MILLIBOOK_API_KEY, save with --save-key, or use a terminal with hidden input.")

    if args.save_key:
        saved_path = _save_key_file(api_key)
        if _ENGLISH:
            print(f"[Millibook] Key saved securely (chmod 600) to {saved_path}", flush=True)
        else:
            print(f"[Millibook] 卡密已安全保存（权限 600）至 {saved_path}", flush=True)

    try:
        if args.dry_run or args.status:
            check_status(
                inspect_only=args.status,
                api_base=args.api_base,
                api_key=api_key,
                out_dir=args.out,
                domains=args.domains,
                venues=args.venues,
                coins=args.coins,
                periods=args.periods,
                kinds=args.kinds,
                date_from=args.date_from,
                date_to=args.date_to,
            )
            return

        res = sync_dataset(
            api_base=args.api_base,
            api_key=api_key,
            out_dir=args.out,
            domains=args.domains,
            venues=args.venues,
            coins=args.coins,
            periods=args.periods,
            kinds=args.kinds,
            date_from=args.date_from,
            date_to=args.date_to,
            workers=args.workers,
            verify_sha256=args.verify_sha256,
        )
    except ApiHttpError as exc:
        raise SystemExit(
            format_api_error(
                exc.status_code,
                exc.reason,
                english=_ENGLISH,
                retry_after=exc.retry_after,
                api_key=api_key,
            )
        ) from None
    except KeyboardInterrupt:
        msg = (
            "\n[Millibook] Interrupted by user. Partial .part files were preserved; re-run to resume."
            if _ENGLISH
            else "\n[Millibook] 已中断下载，保留 .part 断点文件，重新运行即可断点续传。"
        )
        raise SystemExit(msg) from None
    except (RuntimeError, OSError, ValueError, TypeError, KeyError) as exc:
        problem=str(exc) if isinstance(exc, RuntimeError) else type(exc).__name__
        raise SystemExit(_redact_key(f"[Millibook] {problem}", api_key)) from None

    print(
        f"\n[Done] downloaded={res['downloaded']} skipped={res['skipped']} "
        f"failed={res.get('failed', 0)} transfer={res['bytes'] / (1024**2):.2f} MiB -> {args.out.resolve()}"
    )
    guide = "en/docs#sync" if _ENGLISH else "docs#sync"
    print(f"Use the downloaded .parquet files with Polars or DuckDB. See https://millibook.com/{guide}")
    if res.get("failed", 0) > 0:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
