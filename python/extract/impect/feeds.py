"""IMPECT update/delete feeds and their stored watermarks (CORE.IMPECT_FEED_CURSORS).

IMPECT refuses ``since`` older than ~30 days (HTTP 403), so a watermark older
than 29 days, or none at all, means the caller must fall back to a full
per-iteration scan and then ``advance`` the watermark.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Literal

import impect_api as api

FEED_CURSOR_TABLE = "CAFC_DB.CORE.IMPECT_FEED_CURSORS"
OVERLAP = timedelta(hours=1)
MAX_AGE = timedelta(days=29)
FEEDS = {
    "update": {"matches", "matchdata", "iterations", "squads", "players", "coaches", "stadiums"},
    "delete": {"matches", "iterations", "squads", "players", "coaches", "stadiums"},
}


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def read_since(conn, feed: str, now: datetime) -> tuple[datetime | None, bool]:
    """Return (stored watermark minus the overlap, False), or (None, True) when a full scan is needed."""
    with conn.cursor() as cur:
        cur.execute(f"SELECT LAST_SUCCESSFUL_SINCE FROM {FEED_CURSOR_TABLE} WHERE FEED_NAME = %(feed)s",
                    {"feed": feed})
        row = cur.fetchone()
    if not row or row[0] is None:
        return None, True
    stored = _utc(row[0])
    if _utc(now) - stored > MAX_AGE:
        return None, True
    return stored - OVERLAP, False


def advance(conn, feed: str, value: datetime) -> None:
    """Store ``value`` (as naive UTC) as the feed's watermark. Call after the stage's writes commit."""
    with conn.cursor() as cur:
        cur.execute(
            f"""
            MERGE INTO {FEED_CURSOR_TABLE} t
            USING (SELECT %(feed)s AS FEED_NAME, %(since)s::TIMESTAMP_NTZ AS LAST_SUCCESSFUL_SINCE) s
               ON t.FEED_NAME = s.FEED_NAME
            WHEN MATCHED THEN UPDATE SET LAST_SUCCESSFUL_SINCE=s.LAST_SUCCESSFUL_SINCE, UPDATED_AT=CURRENT_TIMESTAMP()
            WHEN NOT MATCHED THEN INSERT (FEED_NAME, LAST_SUCCESSFUL_SINCE) VALUES (s.FEED_NAME, s.LAST_SUCCESSFUL_SINCE)
            """,
            {"feed": feed, "since": _utc(value).replace(tzinfo=None)},
        )


def fetch(feed_kind: Literal["update", "delete"], name: str, since: datetime) -> list[dict]:
    """GET /v5/customerapi/<kind>/<name>?since=... and return its rows."""
    if name not in FEEDS.get(feed_kind, set()):
        raise ValueError(f"unknown IMPECT feed {feed_kind}/{name}")
    response = api.make_request(f"/v5/customerapi/{feed_kind}/{name}",
                                {"since": _utc(since).strftime("%Y-%m-%dT%H:%M:%SZ")})
    data = response.get("data") if isinstance(response, dict) else None
    return data if isinstance(data, list) else []
