"""Offline tests for IMPECT feed watermarks (no Snowflake, no IMPECT API)."""
from datetime import datetime, timezone
from pathlib import Path
import sys

IMPECT_DIR = Path(__file__).resolve().parents[1] / "python" / "extract" / "impect"
sys.path.insert(0, str(IMPECT_DIR))

import feeds  # noqa: E402
import impect_api  # noqa: E402

NOW = datetime(2026, 12, 10, 7, tzinfo=timezone.utc)


class FakeConn:
    def __init__(self, cursor_row=None):
        self.cursor_row, self.statements = cursor_row, []

    def cursor(self):
        conn = self

        class C:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, sql, params=None):
                conn.statements.append((" ".join(sql.split()), params))

            def fetchone(self):
                return conn.cursor_row

        return C()


def test_recent_watermark_reread_with_one_hour_overlap():
    conn = FakeConn(cursor_row=(datetime(2026, 12, 7, 7),))
    assert feeds.read_since(conn, "update/matchdata", NOW) == (datetime(2026, 12, 7, 6, tzinfo=timezone.utc), False)
    assert conn.statements[0][1] == {"feed": "update/matchdata"}


def test_missing_watermark_needs_full_scan():
    assert feeds.read_since(FakeConn(cursor_row=None), "update/players", NOW) == (None, True)


def test_watermark_older_than_29_days_needs_full_scan():
    conn = FakeConn(cursor_row=(datetime(2026, 11, 10, 6),))
    assert feeds.read_since(conn, "update/matchdata", NOW) == (None, True)


def test_advance_upserts_naive_utc():
    conn = FakeConn()
    feeds.advance(conn, "delete/matches", NOW)
    sql, params = conn.statements[0]
    assert sql.startswith(f"MERGE INTO {feeds.FEED_CURSOR_TABLE}")
    assert params == {"feed": "delete/matches", "since": datetime(2026, 12, 10, 7)}


def test_fetch_formats_since_utc(monkeypatch):
    sent = []
    monkeypatch.setattr(impect_api, "make_request", lambda path, params=None: sent.append((path, params)) or {"data": [{"id": 1}]})
    assert feeds.fetch("update", "matchdata", datetime(2026, 12, 7, 6, tzinfo=timezone.utc)) == [{"id": 1}]
    assert sent == [("/v5/customerapi/update/matchdata", {"since": "2026-12-07T06:00:00Z"})]


def test_fetch_rejects_unknown_feed():
    import pytest
    with pytest.raises(ValueError):
        feeds.fetch("delete", "matchdata", NOW)
