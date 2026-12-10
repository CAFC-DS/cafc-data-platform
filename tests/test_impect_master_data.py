"""Offline tests for the IMPECT catalogue and master-data refresh (no Snowflake, no IMPECT API)."""
from pathlib import Path
import sys

import pandas as pd
import pytest

IMPECT_DIR = Path(__file__).resolve().parents[1] / "python" / "extract" / "impect"
sys.path.insert(0, str(IMPECT_DIR))

import master_data as md  # noqa: E402


def it(i, season, gender="MALE", age="ADULT"):
    return {"id": i, "season": season, "competition": {"id": 100 + i, "name": f"C{i}", "gender": gender, "ageGroup": age}}


class FakeConn:
    def __init__(self, columns=("ID", "NAME", "ITERATION_ID")):
        self.statements, self.columns = [], list(columns)

    def cursor(self):
        conn = self

        class C:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, sql, params=None):
                conn.statements.append((" ".join(sql.split()), params))

            def fetchall(self):
                return [(c, "TEXT") for c in conn.columns]

            def fetchone(self):
                return None

        return C()

    def sql(self, prefix):
        return [s for s, _ in self.statements if s.startswith(prefix)]


@pytest.fixture
def staged(monkeypatch):
    calls = []
    monkeypatch.setattr(md, "_write_stage", lambda conn, stage, df: calls.append((stage, list(df.columns), len(df))))
    return calls


def test_in_scope_keeps_youth_excludes_womens_and_other_seasons():
    its = [it(1, "26/27"), it(2, "26/27", gender="FEMALE"), it(3, "25/26"), it(4, "2026", age="YOUTH"), it(5, "2026")]
    assert [i["id"] for i in md.in_scope_iterations(its, {"26/27", "2026"})] == [1, 4, 5]


def test_replace_iteration_rows_deletes_only_those_iterations_then_inserts(staged):
    conn = FakeConn()
    df = pd.DataFrame({"id": [1, 2], "name": ["a", "b"], "ITERATION_ID": [10, 11], "newField": [0, 0]})
    assert md.replace_iteration_rows(conn, "PLAYERS", [10, 11], df) == 2
    sql = [s for s, _ in conn.statements]
    d = sql.index("DELETE FROM CAFC_DB.IMPECT_RAW.PLAYERS WHERE ITERATION_ID IN (10, 11)")
    i = next(n for n, s in enumerate(sql) if s.startswith("INSERT INTO CAFC_DB.IMPECT_RAW.PLAYERS"))
    assert sql.index("BEGIN") < d < i < sql.index("COMMIT")
    # a field the table doesn't have yet is dropped, not loaded into a new column
    assert staged == [("PLAYERS_SYNC_STAGE", ["ID", "NAME", "ITERATION_ID"], 2)]
    assert not any("TRUNCATE" in s or "DROP" in s for s in sql)


def test_replace_with_empty_frame_does_nothing(staged):
    conn = FakeConn()
    assert md.replace_iteration_rows(conn, "PLAYERS", [10], pd.DataFrame()) == 0
    assert conn.sql("DELETE") == []


def _patch_api(monkeypatch, player_deletes=()):
    for name in ("get_players", "get_squads", "get_coaches", "get_stadiums"):
        monkeypatch.setattr(md.api, name, lambda iteration_id, _n=name: {"data": [{"id": iteration_id, "name": _n}]})
    monkeypatch.setattr(md.feeds, "read_since", lambda conn, feed, now: (now, False))
    monkeypatch.setattr(md.feeds, "fetch", lambda kind, name, since: list(player_deletes) if name == "players" else [])
    advanced = []
    monkeypatch.setattr(md.feeds, "advance", lambda conn, feed, value: advanced.append(feed))
    return advanced


def test_coaches_and_stadiums_only_weekly(monkeypatch):
    _patch_api(monkeypatch)
    replaced = []
    monkeypatch.setattr(md, "replace_iteration_rows", lambda conn, table, ids, df: replaced.append(table) or len(df))
    md.refresh_master(FakeConn(), [it(1, "26/27")], run_id=1, weekly=False)
    assert replaced == ["PLAYERS", "SQUADS"]
    replaced.clear()
    md.refresh_master(FakeConn(), [it(1, "26/27")], run_id=1, weekly=True)
    assert replaced == ["PLAYERS", "SQUADS", "COACHES", "STADIUMS"]


def test_player_merges_go_to_review_table_not_core(monkeypatch):
    advanced = _patch_api(monkeypatch, player_deletes=[{"id": 362601, "mergedId": 69409, "type": "MERGED"}])
    monkeypatch.setattr(md, "replace_iteration_rows", lambda conn, table, ids, df: len(df))
    conn = FakeConn()
    out = md.refresh_master(conn, [it(1, "26/27")], run_id=1, weekly=False)
    ins = [p for s, p in conn.statements if s.startswith("INSERT INTO CAFC_DB.CORE.IMPECT_MERGE_REVIEW")]
    assert ins and ins[0]["source_id"] == 362601 and ins[0]["merged_id"] == 69409 and ins[0]["entity"] == "PLAYER"
    assert not any("CORE.PLAYERS" in s or "PLAYER_IDENTITIES" in s for s, _ in conn.statements)
    assert set(advanced) == {"delete/players", "delete/squads"} and out["merge_review"] == 1


def test_one_iteration_failing_does_not_stop_the_table(monkeypatch):
    _patch_api(monkeypatch)

    def players(iteration_id):
        if iteration_id == 1:
            raise RuntimeError("500")
        return {"data": [{"id": 7}]}

    monkeypatch.setattr(md.api, "get_players", players)
    seen = []
    monkeypatch.setattr(md, "replace_iteration_rows", lambda conn, table, ids, df: seen.append((table, ids)) or len(df))
    out = md.refresh_master(FakeConn(), [it(1, "26/27"), it(2, "26/27")], run_id=1, weekly=False)
    assert ("PLAYERS", [2]) in seen and out["failed"] == {"PLAYERS": [1]}


def test_refused_iteration_is_out_of_scope_not_a_failure(monkeypatch):
    _patch_api(monkeypatch)

    def players(iteration_id):
        if iteration_id == 1:
            raise Exception('403 error from /players: {"message":"Iteration is not allowed for this user."}')
        return {"data": [{"id": 7}]}

    monkeypatch.setattr(md.api, "get_players", players)
    seen = []
    monkeypatch.setattr(md, "replace_iteration_rows", lambda conn, table, ids, df: seen.append((table, ids)) or len(df))
    out = md.refresh_master(FakeConn(), [it(1, "26/27"), it(2, "26/27")], run_id=1, weekly=False)
    assert out["failed"] == {} and ("PLAYERS", [2]) in seen and out["refused"] == {"PLAYERS": [1]}


def test_empty_iteration_keeps_its_existing_rows(monkeypatch):
    _patch_api(monkeypatch)
    monkeypatch.setattr(md.api, "get_players", lambda iid: {"data": []} if iid == 1 else {"data": [{"id": 7}]})
    seen = []
    monkeypatch.setattr(md, "replace_iteration_rows", lambda conn, table, ids, df: seen.append((table, ids)) or len(df))
    md.refresh_master(FakeConn(), [it(1, "26/27"), it(2, "26/27")], run_id=1, weekly=False)
    assert ("PLAYERS", [2]) in seen
