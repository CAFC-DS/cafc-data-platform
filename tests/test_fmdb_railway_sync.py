"""Offline tests for the fmdb-sync orchestrator (no Snowflake, no FMDB API, no dbt)."""
import re
from datetime import datetime, timezone

import pytest

from python.dbt_runner import DbtResult
from python.extract.fmdb import railway_sync as rs
from python.extract.fmdb.store import EntityResult

KEY = "sk_live_SECRET_KEY_12345"
NOW = datetime(2026, 12, 14, 6, tzinfo=timezone.utc)


class Conn:
    def __init__(self):
        self.stmts, self.params = [], []
        self._rid = 0
        self.closed = False

    def cursor(self):
        conn = self

        class Cur:
            _last = ""

            def __enter__(s):
                return s

            def __exit__(s, *a):
                return False

            def execute(s, sql, params=None):
                s._last = " ".join(sql.split())
                conn.stmts.append(s._last)
                conn.params.append(params)

            def fetchone(s):
                if "SELECT RUN_ID" in s._last:
                    conn._rid += 1
                    return (conn._rid,)
                return None

            def close(s):
                pass

        return Cur()

    def is_closed(self):
        return self.closed

    def close(self):
        self.closed = True

    def runs(self):
        """[(token_params, ...)] for INGESTION_RUNS inserts and updates."""
        ins = [p for s, p in zip(self.stmts, self.params) if s.startswith("INSERT INTO CAFC_DB.CORE.INGESTION_RUNS")]
        upd = [p for s, p in zip(self.stmts, self.params) if s.startswith("UPDATE CAFC_DB.CORE.INGESTION_RUNS")]
        return ins, upd


@pytest.fixture
def env(monkeypatch):
    conn = Conn()
    calls = {"entities": [], "dbt": [], "identity": [], "reep": [], "photos": [], "kits": [], "meta": 0}
    fail = set()
    state = {"identity_status": "APPLIED", "commits": True}

    monkeypatch.setenv("FMDB_API_KEY", KEY)
    monkeypatch.setattr(rs, "_connect", lambda: conn)
    class FakeClient:
        def get(self, path, params=None):
            return {"apiVersion": "1.4"}

    monkeypatch.setattr(rs, "FmdbClient", lambda key: FakeClient())

    def load_entity(client, c, schema, entity, run_id, api_version, dry_run=False, full_history=False, today=None):
        calls["entities"].append(entity.name)
        if entity.name in fail:
            raise RuntimeError(f"boom {entity.name} key={KEY}")
        return EntityResult(entity.name, "L", 10, 2 if state["commits"] else 0)

    def load_api_meta(client, c, schema):
        calls["meta"] += 1
        return "1.4"

    def load_kits(client, c, schema, run_id, max_per_run=3000, dry_run=False):
        calls["kits"].append(max_per_run)
        if "kits" in fail:
            raise RuntimeError("kits down")
        return 3

    def reep_run(conn=None, run_id=None, dry_run=False):
        calls["reep"].append(run_id)
        if "reep" in fail:
            raise RuntimeError("reep down")
        return {"status": "DRY_RUN" if dry_run else "LOADED"}

    def photos_run(conn=None, run_id=None, dry_run=False):
        calls["photos"].append(run_id)
        if "photos" in fail:
            raise RuntimeError("wikidata down")
        return {"status": "SUCCESS"}

    def linker_run(conn=None, dry_run=True, run_id=None, max_new=2000, force=False):
        calls["identity"].append(dict(dry_run=dry_run, run_id=run_id, max_new=max_new))
        return {"status": "DRY_RUN" if dry_run else state["identity_status"]}

    def run_dbt(select, project_dir, profiles_dir, exclude="x", vars=None):
        calls["dbt"].append(dict(select=select, exclude=exclude, vars=vars))
        return DbtResult(ok=True, model_errors=0, test_failures=0, log_tail="")

    monkeypatch.setattr(rs, "load_entity", load_entity)
    monkeypatch.setattr(rs, "load_api_meta", load_api_meta)
    monkeypatch.setattr(rs, "load_kits", load_kits)
    monkeypatch.setattr(rs, "reep_run", reep_run)
    monkeypatch.setattr(rs, "photos_run", photos_run)
    monkeypatch.setattr(rs.fmdb_linker, "run", linker_run)
    monkeypatch.setattr(rs, "run_dbt", run_dbt)
    monkeypatch.setattr(rs, "write_profiles", lambda path, e, tag: None)
    return conn, calls, fail, state


def test_stage_order():
    assert rs.STAGES == ["reep", "photos", "reference", "clubs", "kits", "persons", "players",
                         "history", "appearances", "identity", "dbt"]


def test_each_stage_opens_own_run_row_by_token(env):
    conn, calls, fail, state = env
    assert rs.main([], now=NOW) == 0
    ins, upd = conn.runs()
    assert len(ins) == len(rs.STAGES) == len(upd)
    tokens = [p["token"] for p in ins]
    assert len(set(tokens)) == len(tokens)
    assert all(re.match(r"fmdb-sync:\w+ [0-9a-f-]{36}$", t) for t in tokens)
    sel = [s for s in conn.stmts if s.startswith("SELECT RUN_ID")]
    assert all("WHERE NOTES = %(token)s" in s for s in sel)
    assert calls["reep"] == [1] and calls["photos"] == [2]


def test_reference_stage_loads_meta_then_reference_entities(env):
    conn, calls, fail, state = env
    rs.main(["--stages", "reference"], now=NOW)
    assert calls["meta"] == 1
    assert calls["entities"] == ["coverage", "continents", "regions", "countries", "nations",
                                 "nation_competitions", "nation_player_appearances",
                                 "club_competitions", "formations", "stadiums", "officials"]


def test_reep_failure_does_not_stop_later_stages(env):
    conn, calls, fail, state = env
    fail.add("reep")
    assert rs.main([], now=NOW) == 1
    assert "players" in calls["entities"] and calls["identity"] and calls["dbt"]


def test_photos_failure_gates_nothing(env):
    conn, calls, fail, state = env
    fail.add("photos")
    assert rs.main([], now=NOW) == 1
    assert "players" in calls["entities"] and calls["identity"] and calls["dbt"]


def test_kits_failure_gates_nothing(env):
    conn, calls, fail, state = env
    fail.add("kits")
    assert rs.main([], now=NOW) == 1
    assert "persons" in calls["entities"] and calls["identity"] and calls["dbt"]


def test_players_failure_skips_identity_but_runs_dbt(env):
    conn, calls, fail, state = env
    fail.add("players")
    assert rs.main([], now=NOW) == 1
    assert not calls["identity"]
    assert calls["dbt"] and "historical_values" in calls["entities"]


def test_one_entity_failure_does_not_stop_its_stage(env):
    conn, calls, fail, state = env
    fail.add("regions")
    assert rs.main(["--stages", "reference"], now=NOW) == 1
    assert "officials" in calls["entities"]


def test_dbt_skipped_when_no_load_stage_committed(env):
    conn, calls, fail, state = env
    for e in ["reep", "photos", "clubs", "persons", "players", "historical_values", "player_appearances",
              "coverage", "continents", "regions", "countries", "nations", "nation_competitions",
              "nation_player_appearances", "club_competitions", "formations", "stadiums", "officials"]:
        fail.add(e)
    rs.main([], now=NOW)
    assert not calls["dbt"]


def test_dbt_selects_sources_with_gates_open(env):
    conn, calls, fail, state = env
    rs.main(["--stages", "players,dbt"], now=NOW)
    (d,) = calls["dbt"]
    assert d["select"] == "source:fmdb+ source:reep+ source:wikimedia+"
    assert d["exclude"] is None
    assert d["vars"] == {"reep_enabled": True, "fmdb_enabled": True}


def test_exit_zero_when_all_ok_and_guard_skip_counts_as_ok(env):
    conn, calls, fail, state = env
    state["identity_status"] = "SKIPPED_GUARD"
    assert rs.main([], now=NOW) == 0
    assert calls["identity"][0]["max_new"] == 2000 and calls["identity"][0]["dry_run"] is False
    assert calls["kits"] == [3000]


def test_env_limits(env, monkeypatch):
    conn, calls, fail, state = env
    monkeypatch.setenv("FMDB_IDENTITY_MAX_NEW_LINKS", "50")
    monkeypatch.setenv("FMDB_KITS_MAX_PER_RUN", "10")
    rs.main(["--stages", "kits,identity"], now=NOW)
    assert calls["identity"][0]["max_new"] == 50 and calls["kits"] == [10]


def test_dry_run_writes_no_run_rows(env):
    conn, calls, fail, state = env
    assert rs.main(["--dry-run"], now=NOW) == 0
    ins, upd = conn.runs()
    assert not ins and not upd
    assert calls["identity"][0]["dry_run"] is True
    assert not calls["dbt"]


def test_notes_never_contain_api_key(env, capsys):
    conn, calls, fail, state = env
    fail.add("players")
    rs.main([], now=NOW)
    ins, upd = conn.runs()
    assert all(KEY not in (p.get("notes") or "") for p in upd)
    assert any("boom players" in p["notes"] for p in upd)
    assert KEY not in capsys.readouterr().out


def test_unknown_stage_rejected(env):
    with pytest.raises(SystemExit):
        rs.main(["--stages", "nope"], now=NOW)
