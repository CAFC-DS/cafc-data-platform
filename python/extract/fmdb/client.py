"""FMDB Pro API client: token-bucket rate limit, retries, key redaction.

The API key is only ever sent in the ``x-api-key`` header and is redacted from
every error message. It never appears in URLs, logs or repr.
"""
from __future__ import annotations

import time
from typing import Iterator

import requests

BASE_URL = "https://api.fmdb.pro/api/"
USER_AGENT = "cafc-data-platform-fmdb-sync"
TIMEOUT_S = 300
MAX_TRIES = 6
BACKOFF_BASE_S = 1.0
BACKOFF_MAX_S = 60.0


class FmdbError(Exception):
    """FMDB API failure. The message never contains the API key."""


def redact(text: str, key: str) -> str:
    if not key:
        return text
    return text.replace(key, "***")


class FmdbClient:
    def __init__(self, api_key, rate_per_s: float = 1.2, session=None, sleep=time.sleep, clock=time.monotonic):
        if not api_key:
            raise FmdbError("FMDB API key is empty")
        self._key = api_key
        self._interval = 1.0 / rate_per_s
        self._session = session if session is not None else requests.Session()
        self._sleep = sleep
        self._clock = clock
        self._next_at = None  # earliest time the next request may start

    def __repr__(self) -> str:
        return "FmdbClient(api_key='***')"

    __str__ = __repr__

    def _throttle(self) -> None:
        now = self._clock()
        if self._next_at is not None and now < self._next_at:
            self._sleep(self._next_at - now)
            now = self._clock()
        self._next_at = max(now, self._next_at or now) + self._interval

    def _request(self, url: str, params: dict | None) -> requests.Response:
        headers = {"x-api-key": self._key, "User-Agent": USER_AGENT}
        last = "unknown error"
        for attempt in range(1, MAX_TRIES + 1):
            self._throttle()
            retryable = True
            try:
                resp = self._session.get(url, params=params, headers=headers, timeout=TIMEOUT_S)
                status = resp.status_code
                if status < 400:
                    return resp
                body = redact(str(getattr(resp, "text", "") or "")[:300], self._key)
                last = f"HTTP {status}: {body}"
                retryable = status == 429 or status >= 500
            except requests.RequestException as e:
                last = redact(f"{type(e).__name__}: {e}", self._key)
            if not retryable:
                raise FmdbError(redact(f"GET {url} failed: {last}", self._key))
            if attempt < MAX_TRIES:
                self._sleep(min(BACKOFF_BASE_S * 2 ** (attempt - 1), BACKOFF_MAX_S))
        raise FmdbError(redact(f"GET {url} failed after {MAX_TRIES} tries: {last}", self._key))

    def get(self, path: str, params: dict | None = None) -> dict:
        resp = self._request(BASE_URL + path.lstrip("/"), params)
        try:
            body = resp.json()
        except ValueError as e:
            raise FmdbError(redact(f"GET {path}: invalid JSON: {e}", self._key)) from None
        if not isinstance(body, dict):
            raise FmdbError(f"GET {path}: unexpected response shape")
        return body

    def iter_pages(self, path: str, params: dict | None = None) -> Iterator[list[dict]]:
        p = dict(params or {})
        p["continuation"] = "true"
        while True:
            body = self.get(path, p)
            yield body.get("data") or []
            token = (body.get("meta") or {}).get("continuationToken")
            if not token:
                return
            p["continuationToken"] = token

    def count(self, path: str, params: dict | None = None) -> int:
        p = dict(params or {})
        p.update({"pageSize": 1, "includeFields": "id"})
        meta = self.get(path, p).get("meta") or {}
        if meta.get("numTotalRecords") is None:
            raise FmdbError(f"count {path}: response has no meta.numTotalRecords")
        return int(meta["numTotalRecords"])

    def get_text(self, url: str) -> str:
        return self._request(url, None).text
