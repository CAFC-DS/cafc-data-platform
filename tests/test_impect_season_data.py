"""Offline tests for the weekly season stage (no Snowflake, no IMPECT API)."""
from pathlib import Path
import sys

import pytest

IMPECT_DIR = Path(__file__).resolve().parents[1] / "python" / "extract" / "impect"
sys.path.insert(0, str(IMPECT_DIR))

import season_data as sd  # noqa: E402


def it(i):
    return {"id": i, "season": "26/27", "competition": {"id": 41, "gender": "MALE"}}


@pytest.fixture
def replaced(monkeypatch):
    calls = []
    monkeypatch.setattr(sd.master_data, "replace_iteration_rows",
                        lambda conn, table, ids, df: calls.append((table, ids, list(df.columns))) or len(df))
    monkeypatch.setattr(sd.api, "get_squads", lambda iid: {"data": [{"id": 10}, {"id": 11}]})
    monkeypatch.setattr(sd.api, "get_iteration_player_kpis", lambda iid, sid: {"data": [
        {"playerId": 5, "position": "CB", "playDuration": 90.0, "matchShare": 1.0, "kpis": [{"kpiId": 0, "value": 1.5}]}]})
    monkeypatch.setattr(sd.api, "get_iteration_squad_kpis", lambda iid: {"data": [
        {"squadId": 10, "matches": 12, "kpis": [{"kpiId": 0, "value": 3.0}]}]})
    monkeypatch.setattr(sd.api, "get_squad_ratings", lambda iid: {"data": {"iterationId": iid, "squadRatingsEntries": [
        {"date": "2026-12-01", "squadRatings": [{"squadId": 10, "value": 61.2}]}]}})
    return calls


def test_replaces_per_iteration_with_table_column_names(replaced):
    out = sd.refresh_season(object(), [it(2114)], run_id=3)
    tables = {t: (ids, cols) for t, ids, cols in replaced}
    assert tables["ITERATION_PLAYER_KPIS"] == ([2114], ["ITERATION_ID", "SQUAD_ID", "PLAYER_ID", "POSITION",
                                                       "PLAY_DURATION", "MATCH_SHARE", "KPI_ID", "VALUE"])
    assert tables["ITERATION_SQUAD_KPIS"] == ([2114], ["ITERATION_ID", "SQUAD_ID", "MATCHES", "KPI_ID", "VALUE"])
    assert tables["SQUAD_RATINGS"] == ([2114], ["ITERATION_ID", "RATING_DATE", "SQUAD_ID", "VALUE", "INGESTION_RUN_ID"])
    assert out["rows"]["ITERATION_PLAYER_KPIS"] == 2   # one row per squad
    assert out["failed_iterations"] == []


def test_one_iteration_failure_does_not_stop_others(replaced, monkeypatch):
    def squads(iid):
        if iid == 2114:
            raise RuntimeError("502")
        return {"data": [{"id": 10}]}

    monkeypatch.setattr(sd.api, "get_squads", squads)
    out = sd.refresh_season(object(), [it(2114), it(2157)], run_id=3)
    assert out["failed_iterations"] == [2114]
    assert all(ids == [2157] for t, ids, _ in replaced)


def test_a_failed_squad_fails_the_iteration_rather_than_writing_part_of_it(replaced, monkeypatch):
    def player_kpis(iid, sid):
        if sid == 11:
            raise RuntimeError("timeout")
        return {"data": []}

    monkeypatch.setattr(sd.api, "get_iteration_player_kpis", player_kpis)
    out = sd.refresh_season(object(), [it(2114)], run_id=3)
    assert out["failed_iterations"] == [2114] and replaced == []
