"""Offline tests for the impect-sync identity stage (no Snowflake)."""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "python" / "extract" / "impect"))

import identity_stage as ids  # noqa: E402


def fake_matcher(monkeypatch, dry, applied=None):
    calls = []

    def run(source_system="IMPECT", dry_run=True, run_id=None, include_womens=False):
        calls.append(("dry", run_id) if dry_run else ("apply", run_id))
        assert source_system == "IMPECT" and include_womens is False
        return dry if dry_run else applied

    monkeypatch.setattr(ids.matcher, "run", run)
    return calls


def test_applies_when_under_cap(monkeypatch):
    calls = fake_matcher(monkeypatch, dry={"MINT_NEW": 12}, applied={"MINT_NEW": 12})
    assert ids.run_player_identity(run_id=5, max_new=300) == ("APPLIED", {"MINT_NEW": 12})
    assert calls == [("dry", None), ("apply", 5)]


def test_applies_at_exactly_the_cap(monkeypatch):
    fake_matcher(monkeypatch, dry={"MINT_NEW": 300}, applied={"MINT_NEW": 300})
    assert ids.run_player_identity(run_id=5, max_new=300)[0] == "APPLIED"


def test_skips_apply_over_cap(monkeypatch):
    calls = fake_matcher(monkeypatch, dry={"MINT_NEW": 301, "LINK_EXISTING": 4})
    status, counts = ids.run_player_identity(run_id=5, max_new=300)
    assert status == "SKIPPED_GUARD" and counts["MINT_NEW"] == 301 and calls == [("dry", None)]


def test_fixture_matcher_applies_inside_caller_run(monkeypatch):
    seen = []
    monkeypatch.setattr(ids.fixture_matcher, "run",
                        lambda dry_run=True, include_womens=False, run_id=None: seen.append((dry_run, run_id)) or {"minted": 3})
    assert ids.run_fixture_identity(run_id=5) == {"minted": 3}
    assert seen == [(False, 5)]
