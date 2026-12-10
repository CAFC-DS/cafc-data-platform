"""Offline tests for the prioritised IMPECT match queue (no Snowflake)."""
from pathlib import Path
import sys

import pytest

IMPECT_DIR = Path(__file__).resolve().parents[1] / "python" / "extract" / "impect"
sys.path.insert(0, str(IMPECT_DIR))

import backfill_historical_match_events as bf  # noqa: E402
import sync_queue as q  # noqa: E402

LIVE = {"26/27", "2026", "2027"}


class FakeConn:
    def __init__(self, merge_result=(1, 2)):
        self.statements, self.merge_result, self.commits = [], merge_result, 0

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
                return conn.merge_result

            def fetchall(self):
                return []

        return C()

    def commit(self):
        self.commits += 1


ITEM = {"match_id": 11, "iteration_id": 2114, "competition_id": 41, "competition_name": "Championship",
        "season": "26/27", "scheduled_at": "2026-12-06T15:00:00Z"}


@pytest.mark.parametrize("cid,season,reason,expected", [
    (41, "26/27", "feed", 1), (8, "26/27", "feed", 2), (133, "2026", "feed", 2), (999, "2026", "feed", 3),
    (41, "25/26", "feed", 4), (41, "26/27", "recalc", 4), (None, "26/27", "feed", 3)])
def test_priority(cid, season, reason, expected):
    assert q.priority(cid, season, reason, LIVE) == expected


def test_enqueue_stages_priority_and_reason(monkeypatch):
    staged = []
    monkeypatch.setattr(q, "_stage", lambda conn, rows: staged.extend(rows))
    conn = FakeConn()
    assert q.enqueue(conn, [ITEM, {**ITEM, "match_id": 12, "competition_id": 8}], "feed", LIVE) == \
        {"inserted": 1, "requeued": 2}
    assert [(r["MATCH_ID"], r["PRIORITY"], r["REASON"]) for r in staged] == [(11, 1, "feed"), (12, 2, "feed")]


def test_enqueue_merge_requeues_finished_rows_but_not_running(monkeypatch):
    monkeypatch.setattr(q, "_stage", lambda conn, rows: None)
    conn = FakeConn()
    q.enqueue(conn, [ITEM], "feed", LIVE)
    merge = next(s for s, _ in conn.statements if s.startswith(f"MERGE INTO {q.QUEUE_TABLE}"))
    assert "t.STATUS IN ('SUCCESS', 'NO_EVENT_DATA', 'FAILED')" in merge
    assert "LEAST(" in merge and "ATTEMPT_COUNT=0" in merge
    assert "'RUNNING'" not in merge and "'DELETED'" not in merge


def test_enqueue_nothing_is_a_no_op():
    conn = FakeConn()
    assert q.enqueue(conn, [], "feed", LIVE) == {"inserted": 0, "requeued": 0} and conn.statements == []


def test_deleted_match_removed_everywhere_and_marked_deleted():
    conn = FakeConn()
    assert q.apply_match_deletes(conn, [{"id": 5, "mergedId": None, "type": "DELETED"}], run_id=1) == 1
    deletes = [(s.split()[2], p) for s, p in conn.statements if s.startswith("DELETE FROM")]
    assert {t for t, _ in deletes} == {"CAFC_DB.IMPECT_RAW.EVENTS", "CAFC_DB.IMPECT_RAW.MATCH_INFO",
                                       "CAFC_DB.IMPECT_RAW.MATCH_PLAYER_KPIS", "CAFC_DB.IMPECT_RAW.MATCH_SQUAD_KPIS",
                                       "CAFC_DB.IMPECT_RAW.SET_PIECES"}
    assert all(p["match_id"] == 5 for _, p in deletes)
    assert any("STATUS='DELETED'" in s for s, _ in conn.statements)


def test_merged_match_removes_only_the_merged_id():
    conn = FakeConn()
    q.apply_match_deletes(conn, [{"id": 5, "mergedId": 9, "type": "MERGED"}], run_id=1)
    assert all(p["match_id"] == 5 for s, p in conn.statements if s.startswith("DELETE FROM"))


def test_claim_orders_by_priority_then_newest():
    conn = FakeConn()
    bf._claim_batch(10, 5, conn=conn)
    claim = next(s for s, _ in conn.statements if "SET STATUS='RUNNING'" in s)
    assert "ORDER BY PRIORITY, SCHEDULED_AT DESC NULLS LAST, MATCH_ID" in claim
