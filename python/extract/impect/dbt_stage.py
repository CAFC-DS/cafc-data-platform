"""dbt step of the impect-sync run.

The prod profile is written at start-up from the service's Snowflake
variables, with the key as PEM text (``private_key``), so no key file is in
the image. A dbt test failure on its own is reported but doesn't fail the run;
a model, seed or snapshot error does, and so does a model dbt skipped because a
test upstream of it failed.
"""
from __future__ import annotations

import json
import os
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping

import yaml

PROFILE = "cafc_data_platform"
PRE_SELECT = "core_squads"   # fixture_matcher reads CORE.CORE_SQUADS
MAIN_SELECT = "source:impect+ tag:skillcorner+"
LOG_TAIL_CHARS = 4000


@dataclass
class DbtResult:
    ok: bool
    model_errors: int
    test_failures: int
    log_tail: str
    models_skipped: int = 0
    failed_tests: tuple[str, ...] = ()
    skipped_models: tuple[str, ...] = ()

    def summary(self) -> str:
        """The failing tests and skipped models by name: the log tail often cuts them off."""
        lines = []
        if self.failed_tests:
            lines.append("failed tests: " + ", ".join(self.failed_tests))
        if self.skipped_models:
            lines.append("skipped models: " + ", ".join(self.skipped_models))
        return "\n".join(lines)


def write_profiles(path: Path, env: Mapping[str, str]) -> None:
    prod = {
        "type": "snowflake",
        "account": env["SNOWFLAKE_ACCOUNT"],
        "user": env["SNOWFLAKE_USER"],
        "private_key": env["SNOWFLAKE_PRIVATE_KEY"].replace("\\n", "\n"),
        "role": env.get("SNOWFLAKE_ROLE", ""),
        "warehouse": env["SNOWFLAKE_WAREHOUSE"],
        "database": env.get("SNOWFLAKE_DATABASE", "CAFC_DB"),
        "schema": "PROD",   # generate_schema_name uses each model's +schema on the prod target
        "threads": 8,
        "client_session_keep_alive": False,
        "query_tag": "dbt:prod:railway-impect-sync",
    }
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        yaml.safe_dump({PROFILE: {"target": "prod", "outputs": {"prod": prod}}}, f, sort_keys=False)
    os.chmod(path, 0o600)


def run_dbt(select: str, project_dir: Path, profiles_dir: Path) -> DbtResult:
    project_dir = Path(project_dir)
    results_file = project_dir / "target" / "run_results.json"
    if results_file.exists():
        results_file.unlink()
    proc = subprocess.run(
        ["dbt", "build", "--target", "prod", "--select", select,
         "--project-dir", str(project_dir), "--profiles-dir", str(profiles_dir)],
        cwd=str(project_dir), capture_output=True, text=True, env=os.environ.copy(),
    )
    tail = ((proc.stdout or "") + (proc.stderr or ""))[-LOG_TAIL_CHARS:]
    if not results_file.exists():   # dbt failed before running anything
        return DbtResult(ok=False, model_errors=0, test_failures=0, log_tail=tail)
    results = json.loads(results_file.read_text()).get("results", [])
    model_errors = sum(1 for r in results
                       if not str(r.get("unique_id", "")).startswith("test.") and r.get("status") == "error")
    name = lambda r: str(r.get("unique_id", "")).split(".")[-1]
    failed_tests = tuple(sorted(name(r) for r in results
                                if str(r.get("unique_id", "")).startswith("test.") and r.get("status") in ("fail", "error")))
    test_failures = len(failed_tests)
    # Under dbt build a failing error-severity test skips everything downstream of it,
    # so a skipped model means CORE didn't refresh: that fails the stage too.
    skipped_models = tuple(sorted(name(r) for r in results
                                  if not str(r.get("unique_id", "")).startswith("test.") and r.get("status") == "skipped"))
    models_skipped = len(skipped_models)
    return DbtResult(ok=model_errors == 0 and models_skipped == 0, model_errors=model_errors,
                     test_failures=test_failures, log_tail=tail, models_skipped=models_skipped,
                     failed_tests=failed_tests, skipped_models=skipped_models)
