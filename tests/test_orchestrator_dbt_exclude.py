"""The canonical-refresh orchestrator never builds or tests Reep models (fmdb-sync owns them)."""
from python import orchestrator as orch


def _capture(monkeypatch):
    calls = []
    monkeypatch.setattr(orch, "_run_subprocess", lambda cmd, cwd, label: calls.append(cmd))
    return calls


def test_dbt_build_excludes_reep(monkeypatch):
    calls = _capture(monkeypatch)
    orch.step_dbt_build(select="tag:staging", target="dev")
    cmd = calls[0]
    assert cmd[cmd.index("--select") + 1] == "tag:staging"
    assert cmd[cmd.index("--exclude") + 1] == "tag:reep tag:fmdb"


def test_dbt_test_excludes_reep(monkeypatch):
    calls = _capture(monkeypatch)
    orch.step_dbt_test(target="dev")
    cmd = calls[0]
    assert cmd[cmd.index("--exclude") + 1] == "tag:reep tag:fmdb"
