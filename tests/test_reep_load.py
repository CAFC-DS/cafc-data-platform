import gzip
import re
import uuid

import pytest

from python.extract.reep import load
from python.extract.reep.release import FileRef, Release
from python.extract.reep.store import CommitResult, GuardError

RELEASE = Release(
    stamp="2026-11-23.1",
    generated_at="2026-11-23T04:36:19+00:00",
    manifest_sha256="abc",
    files={n: FileRef(n, "k/" + n, "s", 1) for n in load.DATA_FILES + [load.LICENSE_FILE]},
)
RESULT = CommitResult(1, 2, 3, 4, 5, 6, 7)


class Conn:
    def __init__(self, loaded_stamps=()):
        self.stmts = []  # (normalised sql, params)
        self.loaded = set(loaded_stamps)
        self.closed = False

    def cursor(self):
        conn = self

        class C:
            _row = None

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, sql, params=None):
                sql = " ".join(sql.split())
                conn.stmts.append((sql, params))
                if "FROM CAFC_DB.REEP_RAW.RELEASES" in sql:
                    ok = params["stamp"] in conn.loaded
                    self._row = (1,) if ok else None
                elif "SELECT RUN_ID" in sql:
                    self._row = (99,)

            def fetchone(self):
                return self._row

        return C()

    def close(self):
        self.closed = True

    def sql(self):
        return [s for s, _ in self.stmts]


@pytest.fixture
def patched(monkeypatch):
    calls = {"download": [], "land": [], "commit": []}
    monkeypatch.setattr(load, "fetch_release", lambda session: RELEASE)

    def fake_download(release, names, dest, session):
        calls["download"].append(list(names))
        paths = {}
        for n in names:
            p = dest / n
            if n.endswith(".gz"):
                p.write_bytes(gzip.compress(b"h\n1\n2\n3\n"))
            else:
                p.write_bytes(b"license\n")
            paths[n] = p
        calls["dir"] = dest
        return paths

    monkeypatch.setattr(load, "download", fake_download)
    monkeypatch.setattr(load, "archive_and_land", lambda *a: calls["land"].append(a))
    monkeypatch.setattr(
        load, "commit_release", lambda *a, **k: calls["commit"].append((a, k)) or RESULT
    )
    return calls


def test_already_loaded_stamp_is_up_to_date(patched):
    conn = Conn(loaded_stamps={RELEASE.stamp})
    out = load.run(conn=conn)
    assert out["status"] == "UP_TO_DATE" and out["stamp"] == RELEASE.stamp
    assert patched["download"] == [] and patched["commit"] == []
    closes = [p for s, p in conn.stmts if s.startswith("UPDATE") and "INGESTION_RUNS" in s]
    assert closes and closes[0]["status"] == "SUCCESS" and "up to date" in closes[0]["notes"]
    assert not conn.closed  # caller-owned connection is left open


def test_loaded_flow_returns_commit_fields(patched):
    conn = Conn()
    out = load.run(conn=conn)
    assert out["status"] == "LOADED" and out["new_overlay_links"] == 5
    assert patched["download"][0] == load.DATA_FILES + [load.LICENSE_FILE]
    assert uuid.UUID(patched["land"][0][3])
    assert patched["commit"][0][0][3] == 99
    assert patched["commit"][0][1]["min_ratio"] == 0.9
    assert not patched["dir"].exists()
    assert [p for s, p in conn.stmts if s.startswith("UPDATE")][0]["status"] == "SUCCESS"


def test_min_ratio_from_env(patched, monkeypatch):
    monkeypatch.setenv("REEP_MIN_ROW_RATIO", "0.5")
    load.run(conn=Conn())
    assert patched["commit"][0][1]["min_ratio"] == 0.5


def test_dry_run_downloads_and_reports_without_writing(patched):
    conn = Conn()
    out = load.run(conn=conn, dry_run=True)
    assert out["status"] == "DRY_RUN" and out["stamp"] == RELEASE.stamp
    assert out["rows"]["bridges.csv.gz"] == 3
    assert load.LICENSE_FILE not in out["rows"]
    assert patched["land"] == [] and patched["commit"] == []
    assert not any(re.match(r"(INSERT|PUT|COPY|UPDATE)", s) for s in conn.sql())
    assert not patched["dir"].exists()


def test_run_row_found_by_token_not_max(patched):
    conn = Conn()
    load.run(conn=conn)
    sql = conn.sql()
    assert not any("MAX(RUN_ID)" in s for s in sql)
    ins = next(p for s, p in conn.stmts if s.startswith("INSERT INTO CAFC_DB.CORE.INGESTION_RUNS"))
    assert "'REEP'" in next(s for s in sql if s.startswith("INSERT"))
    assert ins["by"] == "reep.load"
    sel = next(s for s in sql if "SELECT RUN_ID" in s)
    assert "WHERE NOTES = %(token)s" in sel


def test_failure_closes_run_row_failed(patched, monkeypatch):
    def boom(*a, **k):
        raise GuardError("too small")

    monkeypatch.setattr(load, "commit_release", boom)
    conn = Conn()
    with pytest.raises(GuardError):
        load.run(conn=conn)
    upd = [p for s, p in conn.stmts if s.startswith("UPDATE")][0]
    assert upd["status"] == "FAILED" and "too small" in upd["notes"]


def test_explicit_run_id_is_used_and_no_own_row(patched):
    conn = Conn()
    load.run(conn=conn, run_id=7)
    assert patched["commit"][0][0][3] == 7
    assert not any("INGESTION_RUNS" in s for s in conn.sql())


def test_non_latest_stamp_rejected(patched):
    conn = Conn()
    with pytest.raises(ValueError):
        load.run(conn=conn, stamp="2026-01-01.1")
    assert patched["download"] == []
    assert [p for s, p in conn.stmts if s.startswith("UPDATE")][0]["status"] == "FAILED"


def test_opened_connection_is_closed(patched, monkeypatch):
    conn = Conn()
    monkeypatch.setattr(load, "get_connection", lambda: conn)
    load.run()
    assert conn.closed
