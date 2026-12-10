"""SkillCorner API client.

Auth is a `token` query parameter on every request (header schemes are
rejected; see docs/raw-event-data-usage-guide.md §3). Because the token rides
in the URL, nothing here ever formats a URL or a requests exception into an
error message: errors carry the path and status only.

Ported from data_scoring/python/skillcorner_sync.py::Client (retries, paging
and completeness checks), with CSV support for dynamic events.
"""
from __future__ import annotations

import csv
import io
import time
from typing import Any, Callable, Optional
from urllib.parse import parse_qs, urlparse

import requests

DEFAULT_BASE = "https://skillcorner.com/api"
RETRY_STATUSES = {429, 500, 502, 503, 504}
ATTEMPTS = 4
REQUEST_TIMEOUT = 120


class SkillCornerError(RuntimeError):
    def __init__(self, message: str, status: Optional[int] = None):
        super().__init__(message)
        self.status = status


def redact(obj: Any, token: str) -> Any:
    """Replace the token anywhere in nested str/dict/list values."""
    if not token:
        return obj
    if isinstance(obj, str):
        return obj.replace(token, "[REDACTED]")
    if isinstance(obj, dict):
        return {k: redact(v, token) for k, v in obj.items()}
    if isinstance(obj, list):
        return [redact(v, token) for v in obj]
    return obj


class Client:
    def __init__(self, token: str, base: str = DEFAULT_BASE,
                 session: Optional[requests.Session] = None,
                 sleep: Callable[[float], None] = time.sleep):
        if not token:
            raise ValueError("SKILLCORNER_API_KEY is not set")
        self.token = token
        self.base = base.rstrip("/")
        self.session = session or requests.Session()
        self.sleep = sleep

    def _get(self, path: str, params: Optional[dict] = None):
        for attempt in range(ATTEMPTS):
            last = attempt == ATTEMPTS - 1
            try:
                r = self.session.get(self.base + path, params={"token": self.token, **(params or {})},
                                     timeout=REQUEST_TIMEOUT)
            except requests.RequestException:
                if last:
                    # `from None`: the requests exception text contains the URL (and token).
                    raise SkillCornerError(f"SkillCorner {path}: connection failed") from None
                self.sleep(min(8, 2 ** attempt))
                continue
            if r.status_code in RETRY_STATUSES and not last:
                self.sleep(min(8, 2 ** attempt))
                continue
            if not r.ok:
                raise SkillCornerError(f"SkillCorner {path}: HTTP {r.status_code}", r.status_code)
            return r
        raise SkillCornerError(f"SkillCorner {path}: retry limit")  # pragma: no cover

    def get_json(self, path: str, params: Optional[dict] = None):
        return self._get(path, params).json()

    def get_csv(self, path: str, params: Optional[dict] = None) -> list[dict]:
        return list(csv.DictReader(io.StringIO(self._get(path, params).text)))

    def pages_offset(self, path: str, params: Optional[dict] = None, limit: int = 500) -> list[dict]:
        rows: list[dict] = []
        while True:
            d = self.get_json(path, {**(params or {}), "limit": limit, "offset": len(rows)})
            if isinstance(d, list):
                return d
            batch = d.get("results", [])
            rows.extend(batch)
            if not d.get("next"):
                if "count" in d and len(rows) != d["count"]:
                    raise SkillCornerError(f"SkillCorner {path}: got {len(rows)} rows, expected {d['count']}")
                return rows
            if not batch:
                raise SkillCornerError(f"SkillCorner {path}: empty intermediate page")

    def pages_cursor(self, path: str, params: Optional[dict] = None) -> list[dict]:
        rows: list[dict] = []
        expected = None
        seen: set[str] = set()
        after = None
        while True:
            p = dict(params or {})
            if after:
                p["after"] = after
            d = self.get_json(path, p)
            if expected is None:
                expected = d.get("count")
            rows.extend(d.get("results", []))
            nxt = d.get("next")
            if not nxt:
                break
            if isinstance(nxt, str) and nxt.startswith("http"):
                nxt = parse_qs(urlparse(nxt).query).get("after", [None])[0]
            if not nxt or str(nxt) in seen:
                raise SkillCornerError(f"SkillCorner {path}: invalid pagination cursor")
            seen.add(str(nxt))
            after = nxt
        if expected is not None and len(rows) != expected:
            raise SkillCornerError(f"SkillCorner {path}: got {len(rows)} rows, expected {expected}")
        return rows
