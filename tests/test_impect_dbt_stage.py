"""Offline tests for the impect-sync dbt stage (no dbt run, no Snowflake)."""
import json
from pathlib import Path
import sys

import yaml

IMPECT_DIR = Path(__file__).resolve().parents[1] / "python" / "extract" / "impect"
sys.path.insert(0, str(IMPECT_DIR))

import dbt_stage as dbt  # noqa: E402

ENV = {"SNOWFLAKE_ACCOUNT": "acct", "SNOWFLAKE_USER": "svc", "SNOWFLAKE_ROLE": "BACKFILL_ROLE",
       "SNOWFLAKE_WAREHOUSE": "WH", "SNOWFLAKE_DATABASE": "CAFC_DB"}


def test_profile_uses_pem_text_not_path(tmp_path):
    path = tmp_path / "profiles.yml"
    dbt.write_profiles(path, {**ENV, "SNOWFLAKE_PRIVATE_KEY": "-----BEGIN\\nabc\\n-----END"})
    prod = yaml.safe_load(path.read_text())["cafc_data_platform"]["outputs"]["prod"]
    assert "private_key_path" not in prod
    assert prod["private_key"] == "-----BEGIN\nabc\n-----END"
    assert (prod["account"], prod["user"], prod["role"], prod["warehouse"], prod["database"]) == \
        ("acct", "svc", "BACKFILL_ROLE", "WH", "CAFC_DB")
    assert prod["schema"] == "PROD" and prod["threads"] == 8 and prod["type"] == "snowflake"
    assert yaml.safe_load(path.read_text())["cafc_data_platform"]["target"] == "prod"
    assert oct(path.stat().st_mode)[-3:] == "600"


def _fake_run(monkeypatch, results, returncode=0):
    argv = []

    def run(cmd, cwd=None, capture_output=None, text=None, env=None):
        argv.extend(cmd)
        target = Path(cmd[cmd.index("--project-dir") + 1]) / "target"
        target.mkdir(exist_ok=True)
        (target / "run_results.json").write_text(json.dumps({"results": results}))

        class R:
            pass

        r = R()
        r.returncode, r.stdout, r.stderr = returncode, "line\n" * 100 + "Done.", ""
        return r

    monkeypatch.setattr(dbt.subprocess, "run", run)
    return argv


def test_test_failures_alone_are_ok(tmp_path, monkeypatch):
    _fake_run(monkeypatch, [{"unique_id": "model.x.a", "status": "success"},
                            {"unique_id": "test.x.t1", "status": "fail"}], returncode=1)
    res = dbt.run_dbt(dbt.MAIN_SELECT, tmp_path, tmp_path)
    assert res.ok and res.test_failures == 1 and res.model_errors == 0
    assert res.log_tail.endswith("Done.") and len(res.log_tail) <= 4000


def test_model_error_is_not_ok(tmp_path, monkeypatch):
    _fake_run(monkeypatch, [{"unique_id": "model.x.a", "status": "error"},
                            {"unique_id": "seed.x.s", "status": "success"}], returncode=1)
    res = dbt.run_dbt(dbt.MAIN_SELECT, tmp_path, tmp_path)
    assert not res.ok and res.model_errors == 1


def test_dbt_crash_without_results_is_not_ok(tmp_path, monkeypatch):
    def run(cmd, **kw):
        class R:
            returncode, stdout, stderr = 2, "", "Could not find profile"
        return R()

    monkeypatch.setattr(dbt.subprocess, "run", run)
    res = dbt.run_dbt(dbt.MAIN_SELECT, tmp_path, tmp_path)
    assert not res.ok and "Could not find profile" in res.log_tail


def test_command_line(monkeypatch, tmp_path):
    argv = _fake_run(monkeypatch, [])
    dbt.run_dbt("core_squads", tmp_path, tmp_path)
    assert argv[:6] == ["dbt", "build", "--target", "prod", "--select", "core_squads"]
    assert "--profiles-dir" in argv and "--project-dir" in argv
    # Reep is built only by fmdb-sync: impect-sync always excludes it.
    assert argv[argv.index("--exclude") + 1] == "tag:reep tag:fmdb"


def test_models_skipped_by_a_failing_test_are_not_ok(tmp_path, monkeypatch):
    _fake_run(monkeypatch, [{"unique_id": "test.x.no_orphan_kpis", "status": "fail"},
                            {"unique_id": "model.x.core_player_fixture_kpis", "status": "skipped"},
                            {"unique_id": "test.x.downstream", "status": "skipped"}], returncode=1)
    res = dbt.run_dbt(dbt.MAIN_SELECT, tmp_path, tmp_path)
    assert not res.ok and res.models_skipped == 1 and res.test_failures == 1


def test_summary_names_failed_tests_and_skipped_models(tmp_path, monkeypatch):
    _fake_run(monkeypatch, [{"unique_id": "test.x.no_orphan_kpis", "status": "fail"},
                            {"unique_id": "test.x.core_player_fixture_participation_valid", "status": "error"},
                            {"unique_id": "model.x.core_player_fixture_kpis", "status": "skipped"},
                            {"unique_id": "test.x.downstream", "status": "skipped"}], returncode=1)
    result = dbt.run_dbt(dbt.MAIN_SELECT, tmp_path, tmp_path)
    assert result.failed_tests == ("core_player_fixture_participation_valid", "no_orphan_kpis")
    assert result.skipped_models == ("core_player_fixture_kpis",)
    assert result.summary() == ("failed tests: core_player_fixture_participation_valid, no_orphan_kpis\n"
                                "skipped models: core_player_fixture_kpis")
