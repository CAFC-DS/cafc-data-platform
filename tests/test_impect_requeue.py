"""Offline tests for the one-off requeue of matches IMPECT recalculated after we loaded them."""
from datetime import datetime
from pathlib import Path
import sys

IMPECT_DIR = Path(__file__).resolve().parents[1] / "python" / "extract" / "impect"
sys.path.insert(0, str(IMPECT_DIR))

import requeue_recalculated as rq  # noqa: E402


def m(mid, calc, available=True):
    return {"id": mid, "lastCalculationDate": calc, "available": available}


def test_only_loaded_matches_recalculated_after_load_are_stale():
    api = [m(1, "2026-11-20T10:00:00Z"), m(2, "2026-09-01T00:00:00Z"),
           m(3, "2026-11-20T10:00:00Z", available=False), m(4, "2026-11-21T00:00:00Z")]
    loaded = {1: datetime(2026, 9, 21), 2: datetime(2026, 9, 21), 3: datetime(2026, 9, 21)}
    assert rq.stale_matches(api, loaded) == [1]


def test_plan_iterations_come_from_every_block():
    plan = {"blocks": [{"label": "26/27+2026", "stages": [{"group": "uk", "iteration_ids": [1, 2]}]},
                       {"label": "25/26+2025", "stages": [{"group": "uk", "iteration_ids": [3]},
                                                          {"group": "eu", "iteration_ids": [2, 4]}]}]}
    assert rq.plan_iteration_ids(plan) == [1, 2, 3, 4]


def test_an_iteration_we_cannot_read_is_skipped_and_reported(monkeypatch):
    def matches(iid):
        if iid == 949:
            raise Exception("403 error from /v5/customerapi/iterations/949/matches")
        return {"data": [m(1, "2026-11-20T10:00:00Z")]}

    monkeypatch.setattr(rq.api, "get_matches", matches)
    monkeypatch.setattr(rq, "_loaded", lambda conn, iid: ({1: datetime(2026, 9, 1)},
                                                          {"competition_id": 8, "competition_name": "PL", "season": "24/25"}))
    items, failed = rq.collect(object(), [949, 950])
    assert failed == [949] and [(i["match_id"], i["iteration_id"]) for i in items] == [(1, 950)]
