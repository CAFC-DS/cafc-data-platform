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
    monkeypatch.setattr(sd.api, "get_iteration_squad_kpis", lambda iid: {"data": [
        {"squadId": 10, "matches": 12, "kpis": [{"kpiId": 0, "value": 3.0}, {"kpiId": 1, "value": 4.0}]}]})
    monkeypatch.setattr(sd.api, "get_squad_ratings", lambda iid: {"data": {"iterationId": iid, "squadRatingsEntries": [
        {"date": "2026-12-01", "squadRatings": [{"squadId": 10, "value": 61.2}]}]}})
    return calls


def test_replaces_per_iteration_with_table_column_names(replaced):
    out = sd.refresh_season(object(), [it(2114)], run_id=3)
    tables = {t: (ids, cols) for t, ids, cols in replaced}
    assert tables["ITERATION_SQUAD_KPIS"] == ([2114], ["ITERATION_ID", "SQUAD_ID", "MATCHES", "KPI_ID", "VALUE"])
    assert tables["SQUAD_RATINGS"] == ([2114], ["ITERATION_ID", "RATING_DATE", "SQUAD_ID", "VALUE", "INGESTION_RUN_ID"])
    assert out["rows"]["ITERATION_SQUAD_KPIS"] == 2
    assert out["failed_iterations"] == []


def test_player_season_kpis_are_not_downloaded(replaced, monkeypatch):
    """Player season KPIs are built in dbt from match KPIs (core_player_iteration_kpis),
    so the stage must not call the per-squad player-kpis endpoint or write the raw table."""
    def boom(*args, **kwargs):
        raise AssertionError("player-kpis endpoint called")

    monkeypatch.setattr(sd.api, "get_iteration_player_kpis", boom)
    monkeypatch.setattr(sd.api, "get_squads", boom)
    out = sd.refresh_season(object(), [it(2114)], run_id=3)
    assert "ITERATION_PLAYER_KPIS" not in {t for t, _, _ in replaced}
    assert "ITERATION_PLAYER_KPIS" not in out["rows"]
    assert out["failed_iterations"] == []


def test_each_iteration_is_written_before_the_next_is_fetched(replaced, monkeypatch):
    """Writing as it goes keeps memory to one iteration (the all-at-once version was OOM-killed)."""
    order = []
    monkeypatch.setattr(sd.api, "get_iteration_squad_kpis",
                        lambda iid: order.append(("fetch", iid)) or {"data": [{"squadId": 10, "matches": 1,
                                                                               "kpis": [{"kpiId": 0, "value": 1.0}]}]})
    monkeypatch.setattr(sd.master_data, "replace_iteration_rows",
                        lambda conn, table, ids, df: order.append(("write", ids[0])) or len(df))
    sd.refresh_season(object(), [it(2114), it(2157)], run_id=3)
    assert order.index(("write", 2114)) < order.index(("fetch", 2157))


def test_one_iteration_failure_does_not_stop_others(replaced, monkeypatch):
    def squad_kpis(iid):
        if iid == 2114:
            raise RuntimeError("502")
        return {"data": [{"squadId": 10, "matches": 1, "kpis": [{"kpiId": 0, "value": 1.0}]}]}

    monkeypatch.setattr(sd.api, "get_iteration_squad_kpis", squad_kpis)
    out = sd.refresh_season(object(), [it(2114), it(2157)], run_id=3)
    assert out["failed_iterations"] == [2114]
    assert all(ids == [2157] for t, ids, _ in replaced)


def test_a_failed_ratings_call_fails_the_iteration_rather_than_writing_part_of_it(replaced, monkeypatch):
    def ratings(iid):
        raise RuntimeError("timeout")

    monkeypatch.setattr(sd.api, "get_squad_ratings", ratings)
    out = sd.refresh_season(object(), [it(2114)], run_id=3)
    assert out["failed_iterations"] == [2114] and replaced == []


def test_empty_iteration_keeps_existing_rows(replaced, monkeypatch):
    monkeypatch.setattr(sd.api, "get_iteration_squad_kpis", lambda iid: {"data": []})
    out = sd.refresh_season(object(), [it(2114)], run_id=3)
    assert replaced == [] and out["failed_iterations"] == []
