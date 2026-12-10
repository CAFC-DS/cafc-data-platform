"""Offline tests for the impect-sync orchestrator and its helpers (no Snowflake, no IMPECT API)."""
from datetime import datetime, timezone
from pathlib import Path
import sys

import pandas as pd
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "python" / "extract" / "impect"))

import load_match_events as ev  # noqa: E402
import master_data as md  # noqa: E402
import railway_sync as rs  # noqa: E402
import snowflake_loader  # noqa: E402
import sync_queue as q  # noqa: E402

SUNDAY = datetime(2026, 12, 13, 7, tzinfo=timezone.utc)
WEDNESDAY = datetime(2026, 12, 9, 7, tzinfo=timezone.utc)


# --- connection: impect loaders take the PEM from the service variable ------------

def test_snowflake_loader_uses_pem_env_without_key_file(monkeypatch):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                            serialization.NoEncryption()).decode()
    seen = {}
    monkeypatch.setattr(snowflake_loader.snowflake.connector, "connect", lambda **kw: seen.update(kw) or "conn")
    monkeypatch.setenv("SNOWFLAKE_PRIVATE_KEY", pem.replace("\n", "\\n"))
    monkeypatch.setattr(snowflake_loader.config, "SNOWFLAKE_PRIVATE_KEY_PATH", "/nonexistent.pem")
    assert snowflake_loader.get_connection() == "conn"
    assert seen["private_key"].private_numbers() == key.private_numbers()


# --- master_data: replace keyed on another column ---------------------------------

def test_replace_iteration_rows_accepts_the_matches_key(monkeypatch):
    stmts = []

    class Conn:
        def cursor(self):
            class C:
                def __enter__(s):
                    return s

                def __exit__(s, *a):
                    return False

                def execute(s, sql, params=None):
                    stmts.append(" ".join(sql.split()))

                def fetchall(s):
                    return [("ID", "NUMBER"), ("ITERATIONID", "NUMBER")]
            return C()

    monkeypatch.setattr(md, "_write_stage", lambda conn, stage, df: None)
    md.replace_iteration_rows(Conn(), "MATCHES", [5], pd.DataFrame({"id": [1], "iterationId": [5]}), key="ITERATIONID")
    assert "DELETE FROM CAFC_DB.IMPECT_RAW.MATCHES WHERE ITERATIONID IN (5)" in stmts


# --- enqueue candidates from a live-iteration match list ---------------------------

ITER = {"id": 2114, "season": "26/27", "competition": {"id": 41, "name": "Championship"}}


def m(mid, available=True, calc="2026-12-06T18:00:00Z", sched="2026-12-06T15:00:00Z"):
    return {"id": mid, "available": available, "lastCalculationDate": calc, "scheduledDate": sched}


def test_live_candidates():
    state = {
        2: ("SUCCESS", datetime(2026, 12, 7)),       # loaded after the last calculation: skip
        3: ("SUCCESS", datetime(2026, 12, 6, 12)),   # recalculated since: requeue
        4: ("RUNNING", None), 5: ("NO_EVENT_DATA", datetime(2026, 12, 1)), 6: ("DELETED", None),
        8: ("NO_EVENT_DATA", datetime(2026, 12, 7)),  # no data, and not recalculated since: skip
        9: ("FAILED", datetime(2026, 12, 7)),
    }
    items = q.live_candidates([m(1), m(2), m(3), m(4), m(5), m(6), m(7, available=False), m(8), m(9)], ITER, state)
    assert [i["match_id"] for i in items] == [1, 3, 5]   # 9 failed after the last calculation: its own retries
    assert items[0] == {"match_id": 1, "iteration_id": 2114, "competition_id": 41, "competition_name": "Championship",
                        "season": "26/27", "scheduled_at": "2026-12-06T15:00:00Z"}


# --- own-row run ids -----------------------------------------------------------------

def test_open_run_selects_own_row_not_max():
    stmts = []

    class Cur:
        def execute(self, sql, params=None):
            stmts.append((" ".join(sql.split()), params))

        def fetchone(self):
            return (42,)

    assert ev._open_run(Cur(), "t") == 42
    assert not any("MAX(RUN_ID)" in s for s, _ in stmts)
    token = stmts[0][1]["notes"]
    assert stmts[1][1]["token"] == token and "WHERE NOTES = %(token)s" in stmts[1][0]


# --- orchestrator ----------------------------------------------------------------------

@pytest.fixture
def stages(monkeypatch):
    ran, results = [], {}

    def make(name):
        def fn(ctx, run_id=None):
            ran.append(name)
            outcome = results.get(name, ("SUCCESS", "ok"))
            if isinstance(outcome, Exception):
                raise outcome
            return outcome
        return fn

    monkeypatch.setattr(rs, "STAGE_FUNCS", {name: make(name) for name in rs.STAGES})
    monkeypatch.setattr(rs, "_open_stage_run", lambda ctx, name: 1)
    monkeypatch.setattr(rs, "_close_stage_run", lambda ctx, run_id, status, notes: None)
    monkeypatch.setattr(rs, "_Context", lambda now, dry_run: rs._BaseContext(now, dry_run))
    return ran, results


def test_stage_order_on_sunday(stages):
    ran, _ = stages
    assert rs.main([], now=SUNDAY) == 0
    assert ran == ["catalogue", "master", "identity_players", "enqueue", "dbt_pre",
                   "identity_fixtures", "drain", "season", "dbt"]


def test_season_stage_skipped_on_wednesday(stages):
    ran, _ = stages
    rs.main([], now=WEDNESDAY)
    assert "season" not in ran


def test_master_failure_skips_dependants_but_still_drains(stages):
    ran, results = stages
    results["master"] = RuntimeError("boom")
    assert rs.main([], now=WEDNESDAY) == 1
    assert ran == ["catalogue", "master", "drain"]


def test_guard_skip_is_success(stages):
    _, results = stages
    results["identity_players"] = ("SKIPPED_GUARD", "would mint 900")
    assert rs.main([], now=WEDNESDAY) == 0


def test_dbt_model_error_fails_run(stages):
    _, results = stages
    results["dbt"] = ("FAILED", "1 model error")
    assert rs.main([], now=WEDNESDAY) == 1


def test_stage_subset(stages):
    ran, _ = stages
    rs.main(["--stages", "enqueue,drain"], now=SUNDAY)
    assert ran == ["enqueue", "drain"]


# --- final-review fixes ---------------------------------------------------------------

def test_applied_identity_counts_as_success(stages):
    _, results = stages
    results["identity_players"] = ("APPLIED", "{'MINT_NEW': 3}")
    assert rs.main([], now=WEDNESDAY) == 0


def test_a_run_row_that_cannot_be_opened_fails_only_that_stage(stages, monkeypatch):
    ran, _ = stages

    def open_run(ctx, name):
        if name == "drain":
            raise RuntimeError("Authentication token has expired")
        return 1

    monkeypatch.setattr(rs, "_open_stage_run", open_run)
    assert rs.main([], now=WEDNESDAY) == 1
    assert ran[-1] == "dbt" and "drain" not in ran


def test_refused_iteration_is_recognised():
    assert rs.master_data.is_refused(Exception('403 error from /x: {"message":"Iteration is not allowed for this user."}'))
    assert not rs.master_data.is_refused(Exception("500 error from /x"))


def test_live_candidates_leave_failed_rows_to_their_retry_budget():
    state = {9: ("FAILED", datetime(2026, 12, 7)), 10: ("FAILED", datetime(2026, 12, 1))}
    assert [i["match_id"] for i in q.live_candidates([m(9), m(10)], ITER, state)] == [10]
