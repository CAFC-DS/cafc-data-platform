"""Offline tests for match player/squad KPI loading (no Snowflake, no IMPECT API)."""
import json
from pathlib import Path
import sys

import pytest

IMPECT_DIR = Path(__file__).resolve().parents[1] / "python" / "extract" / "impect"
sys.path.insert(0, str(IMPECT_DIR))

import load_match_kpis as kpis  # noqa: E402

FIXTURE = json.loads((Path(__file__).parent / "fixtures" / "impect_player_kpis_268069.json").read_text())


class FakeConn:
    def __init__(self):
        self.statements, self.committed, self.staged = [], False, []

    def cursor(self):
        conn = self

        class C:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, sql, params=None):
                conn.statements.append((" ".join(sql.split()), params))

        return C()

    def commit(self):
        self.committed = True


@pytest.fixture
def api(monkeypatch):
    monkeypatch.setattr(kpis.api, "get_match_player_kpis", lambda mid: FIXTURE["player"])
    monkeypatch.setattr(kpis.api, "get_match_squad_kpis", lambda mid: FIXTURE["squad"])


def test_player_rows_flatten_one_row_per_player_position_kpi(api):
    players, _ = kpis.fetch_rows(268069, 2114, 41, "26/27", "2026-08-16T12:30:00Z", run_id=7)
    assert len(players) == 12
    r = players[0]
    assert r["MATCHID"] == 268069 and r["ITERATIONID"] == 2114 and r["COMPETITIONID"] == 41
    assert r["SQUADSIDE"] == "squadHome" and r["SQUADID"] == FIXTURE["player"]["data"]["squadHome"]["id"]
    assert r["PLAYERID"] == 5632 and r["POSITION"] == "DEFENSE_MIDFIELD"
    assert r["PLAYDURATION"] == 4410.079 and r["MATCHSHARE"] == 0.7808902
    assert r["KPIID"] == 0 and r["VALUE"] == 31.9 and r["INGESTION_RUN_ID"] == 7
    assert r["SCHEDULEDDATE"] == "2026-08-16T12:30:00Z" and r["SEASON"] == "26/27"


def test_squad_rows_flatten(api):
    _, squads = kpis.fetch_rows(268069, 2114, 41, "26/27", None, run_id=7)
    assert len(squads) == 6
    assert {s["SQUADSIDE"] for s in squads} == {"squadHome", "squadAway"}
    assert all("PLAYERID" not in s for s in squads)


def test_player_without_kpis_is_skipped(monkeypatch):
    payload = {"data": {"squadHome": {"id": 1, "players": [{"id": 9, "position": "GK", "kpis": []}]},
                        "squadAway": {"id": 2, "players": []}}}
    monkeypatch.setattr(kpis.api, "get_match_player_kpis", lambda mid: payload)
    monkeypatch.setattr(kpis.api, "get_match_squad_kpis", lambda mid: {"data": None})
    assert kpis.fetch_rows(1, 1, None, None, None, run_id=1) == ([], [])


def test_empty_payload_returns_no_rows(monkeypatch):
    monkeypatch.setattr(kpis.api, "get_match_player_kpis", lambda mid: {"data": None})
    monkeypatch.setattr(kpis.api, "get_match_squad_kpis", lambda mid: {"data": None})
    assert kpis.fetch_rows(1, 1, None, None, None, run_id=1) == ([], [])


def test_replace_deletes_then_inserts_in_one_connection(api, monkeypatch):
    staged = []
    monkeypatch.setattr(kpis, "_stage", lambda conn, table, rows: staged.append((table, len(rows))))
    players, squads = kpis.fetch_rows(268069, 2114, 41, "26/27", None, run_id=7)
    conn = FakeConn()
    assert kpis.replace_many(players, squads, [268069], conn) == (12, 6)
    sql = [s for s, _ in conn.statements]
    del_p = next(i for i, s in enumerate(sql) if s.startswith("DELETE FROM CAFC_DB.IMPECT_RAW.MATCH_PLAYER_KPIS"))
    ins_p = next(i for i, s in enumerate(sql) if s.startswith("INSERT INTO CAFC_DB.IMPECT_RAW.MATCH_PLAYER_KPIS"))
    assert del_p < ins_p
    assert any(s.startswith("DELETE FROM CAFC_DB.IMPECT_RAW.MATCH_SQUAD_KPIS") for s in sql)
    assert any(s.startswith("INSERT INTO CAFC_DB.IMPECT_RAW.MATCH_SQUAD_KPIS") for s in sql)
    assert conn.statements[del_p][1] == {"m0": 268069}
    # autocommit connections: the delete+insert pair is one explicit transaction
    assert sql.index("BEGIN") < del_p and sql[-1] == "COMMIT"


def test_replace_with_no_matches_does_nothing():
    conn = FakeConn()
    assert kpis.replace_many([], [], [], conn) == (0, 0) and conn.statements == []
