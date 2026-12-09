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
