"""Identity steps of the impect-sync run: link new IMPECT players and fixtures to CAFC ids.

The player matcher is dry-run first; if it would mint more than ``max_new``
new CAFC players in one run, nothing is applied (a sign of a bad load or an
IMPECT re-key) and a person reviews the counts. Both matchers write inside
the caller's INGESTION_RUNS row, so neither opens its own with MAX(RUN_ID).
"""
from __future__ import annotations

from python.identity import fixture_matcher, matcher


def run_player_identity(run_id: int, max_new: int) -> tuple[str, dict]:
    dry = matcher.run(source_system="IMPECT", dry_run=True, run_id=None, include_womens=False)
    if int(dry.get("MINT_NEW", 0)) > max_new:
        return "SKIPPED_GUARD", dry
    applied = matcher.run(source_system="IMPECT", dry_run=False, run_id=run_id, include_womens=False)
    return "APPLIED", applied


def run_fixture_identity(run_id: int) -> dict:
    return fixture_matcher.run(dry_run=False, include_womens=False, run_id=run_id)
