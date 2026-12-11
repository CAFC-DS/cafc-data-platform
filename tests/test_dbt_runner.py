"""Shared dbt runner used by impect-sync and fmdb-sync (no dbt run, no Snowflake)."""
import json
import stat

import yaml

from python import dbt_runner

ENV = {"SNOWFLAKE_ACCOUNT": "acct", "SNOWFLAKE_USER": "svc", "SNOWFLAKE_ROLE": "DEV_ROLE",
       "SNOWFLAKE_WAREHOUSE": "WH", "SNOWFLAKE_PRIVATE_KEY": "-----BEGIN-----\\nabc\\n-----END-----"}


def test_write_profiles_uses_given_query_tag(tmp_path):
    path = tmp_path / "p" / "profiles.yml"
    dbt_runner.write_profiles(path, ENV, "dbt:prod:railway-fmdb-sync")
    prod = yaml.safe_load(path.read_text())["cafc_data_platform"]["outputs"]["prod"]
    assert prod["query_tag"] == "dbt:prod:railway-fmdb-sync"
    assert prod["private_key"] == "-----BEGIN-----\nabc\n-----END-----"
    assert stat.S_IMODE(path.stat().st_mode) == 0o600


def _fake(monkeypatch, tmp_path, results):
    argv = []

    def run(cmd, **kw):
        argv.extend(cmd)
        (tmp_path / "target").mkdir(exist_ok=True)
        (tmp_path / "target" / "run_results.json").write_text(json.dumps({"results": results}))

        class P:
            stdout, stderr, returncode = "ok", "", 0
        return P()

    monkeypatch.setattr(dbt_runner.subprocess, "run", run)
    return argv


def test_run_dbt_passes_exclude_and_vars(monkeypatch, tmp_path):
    argv = _fake(monkeypatch, tmp_path, [])
    dbt_runner.run_dbt("tag:fmdb", tmp_path, tmp_path, exclude=None,
                       vars={"reep_enabled": True, "fmdb_enabled": True})
    assert argv[argv.index("--select") + 1] == "tag:fmdb"
    assert "--exclude" not in argv
    assert json.loads(argv[argv.index("--vars") + 1]) == {"reep_enabled": True, "fmdb_enabled": True}


def test_run_dbt_default_excludes_gated_models(monkeypatch, tmp_path):
    argv = _fake(monkeypatch, tmp_path, [])
    dbt_runner.run_dbt("source:impect+", tmp_path, tmp_path)
    assert argv[argv.index("--exclude") + 1] == "tag:reep tag:fmdb"
    assert "--vars" not in argv


def test_result_rules(monkeypatch, tmp_path):
    _fake(monkeypatch, tmp_path, [{"unique_id": "model.x.a", "status": "skipped"},
                                  {"unique_id": "test.x.t", "status": "fail"}])
    r = dbt_runner.run_dbt("x", tmp_path, tmp_path)
    assert not r.ok and r.models_skipped == 1 and r.test_failures == 1
