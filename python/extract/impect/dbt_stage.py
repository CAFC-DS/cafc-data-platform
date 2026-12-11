"""dbt step of the impect-sync run; the runner itself is shared (python/dbt_runner.py)."""
from __future__ import annotations

import subprocess  # noqa: F401  (tests patch dbt_stage.subprocess.run)
from pathlib import Path
from typing import Mapping

from python.dbt_runner import DbtResult, run_dbt as _run_dbt, write_profiles as _write_profiles

__all__ = ["DbtResult", "MAIN_SELECT", "PRE_SELECT", "EXCLUDE", "write_profiles", "run_dbt"]

PRE_SELECT = "core_squads"   # fixture_matcher reads CORE.CORE_SQUADS
MAIN_SELECT = "source:impect+ tag:skillcorner+"
EXCLUDE = "tag:reep tag:fmdb"   # Reep and FMDB models are built only by fmdb-sync
QUERY_TAG = "dbt:prod:railway-impect-sync"


def write_profiles(path: Path, env: Mapping[str, str]) -> None:
    _write_profiles(path, env, QUERY_TAG)


def run_dbt(select: str, project_dir: Path, profiles_dir: Path) -> DbtResult:
    return _run_dbt(select, project_dir, profiles_dir, exclude=EXCLUDE)
