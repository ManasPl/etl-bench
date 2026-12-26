"""Extract: download a partition's file into the local cache (KNOWLEDGE.md section 7)."""

from __future__ import annotations

import os
import time
from dataclasses import dataclass
from pathlib import Path

import httpx


class NotPublished(Exception):
    """The source hasn't published this partition yet (HTTP 404/403): retry later."""


@dataclass
class Fetched:
    path: Path
    bytes: int
    seconds: float
    cached: bool


def fetch(url: str, dest: Path, user_agent: str, timeout: float = 300) -> Fetched:
    """Download once. The file is written under a temporary name and renamed when complete,
    and a .ok marker records its size, so a crash mid-download never leaves a half file
    that looks finished."""
    ok = dest.with_name(dest.name + ".ok")
    if dest.exists() and ok.exists() and ok.read_text().strip() == str(dest.stat().st_size):
        return Fetched(dest, dest.stat().st_size, 0.0, True)
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(f"{dest.name}.part.{os.getpid()}")  # two attempts never share a temp file
    t0 = time.perf_counter()
    try:
        with httpx.stream("GET", url, headers={"User-Agent": user_agent}, timeout=timeout, follow_redirects=True) as r:
            if r.status_code in (403, 404):
                raise NotPublished(f"{url}: HTTP {r.status_code}")
            r.raise_for_status()
            expected = int(r.headers.get("content-length", -1))
            size = 0
            with open(tmp, "wb") as f:
                for chunk in r.iter_bytes(1 << 20):
                    f.write(chunk)
                    size += len(chunk)
            if expected >= 0 and size != expected:
                raise OSError(f"{url}: got {size} bytes, expected {expected}")
        os.replace(tmp, dest)
        ok.write_text(str(size))
    finally:
        tmp.unlink(missing_ok=True)
    return Fetched(dest, size, time.perf_counter() - t0, False)
