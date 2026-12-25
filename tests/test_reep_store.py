import re
import uuid
from pathlib import Path

import pytest

from python.extract.reep.release import FileRef, Release
from python.extract.reep import store as reep_store
from python.extract.reep.store import (
    CommitResult,
    GuardError,
    archive_and_land,
    commit_release,
    last_loaded_bridge_rows,
)

LOAD_ID = str(uuid.uuid4())
RELEASE = Release(
    stamp="2026-11-23.1",
    generated_at="2026-11-23T04:36:19.989530+00:00",
    manifest_sha256="abc",
    files={"bridges.csv.gz": FileRef("bridges.csv.gz", "k", "s", 1)},
)


@pytest.fixture(autouse=True)
def headers_ok(request, monkeypatch):
    """Most tests pass placeholder paths; give them the expected CSV header."""
    if "real_headers" in request.keywords:
        return
    by_file = {s.file: [c.lower() for c in s.columns] for s in reep_store.SPECS}
    monkeypatch.setattr(reep_store, "read_header", lambda path: by_file.get(Path(path).name, []))


def _csv_gz(path, header):
    import gzip
    with gzip.open(path, "wt") as fh:
        fh.write(header + "\nr1,x,y,z,player\n")
    return path


@pytest.mark.real_headers
def test_reordered_csv_columns_refuse_to_land(tmp_path):
    f = _csv_gz(tmp_path / "bridges.csv.gz", "reep_id,namespace,provider,external_id,entity_type")
    conn = Conn()
    with pytest.raises(reep_store.HeaderError, match="bridges.csv.gz"):
        archive_and_land(conn, RELEASE, {"bridges.csv.gz": f}, LOAD_ID)
    assert not conn.find(r"^PUT ") and not conn.find(r"^COPY")


@pytest.mark.real_headers
def test_matching_csv_header_lands(tmp_path):
    f = _csv_gz(tmp_path / "bridges.csv.gz", "reep_id,provider,namespace,external_id,entity_type")
    conn = Conn()
    archive_and_land(conn, RELEASE, {"bridges.csv.gz": f}, LOAD_ID)
    assert conn.find(r"^PUT ") and conn.find(r"^COPY INTO")


@pytest.mark.real_headers
def test_known_trailing_entities_column_is_not_landed(tmp_path):
    # Reep added corroboration_status to entities.csv in release 2026-12-18.1.
    f = _csv_gz(tmp_path / "entities.csv.gz",
                "reep_id,entity_type,canonical_name,gender,country,corroboration_status")
    conn = Conn()
    archive_and_land(conn, RELEASE, {"entities.csv.gz": f}, LOAD_ID)
    copy = conn.find(r"^COPY INTO")[0]
    assert "$5" in copy and "$6" not in copy


@pytest.mark.real_headers
@pytest.mark.parametrize("name,header", [
    ("entities.csv.gz", "reep_id,entity_type,canonical_name,gender,country,something_new"),
    ("entities.csv.gz", "reep_id,corroboration_status,entity_type,canonical_name,gender,country"),
    ("bridges.csv.gz", "reep_id,provider,namespace,external_id,entity_type,corroboration_status"),
])
def test_unknown_or_moved_column_still_refuses(tmp_path, name, header):
    conn = Conn()
    with pytest.raises(reep_store.HeaderError, match=name):
        archive_and_land(conn, RELEASE, {name: _csv_gz(tmp_path / name, header)}, LOAD_ID)
    assert not conn.find(r"^PUT ")


class Conn:
    """Records normalised SQL; scripted fetchone / rowcount by regex on the SQL."""

    def __init__(self, fetch=None, rowcounts=None, fail_on=None):
        self.stmts = []
        self.fetch = fetch or {}
        self.rowcounts = rowcounts or {}
        self.fail_on = fail_on

    def cursor(self):
        conn = self

        class C:
            rowcount = 0
            _row = None

            def __enter__(s):
                return s

            def __exit__(s, *a):
                return False

            def execute(s, sql, params=None):
                sql = " ".join(sql.split())
                conn.stmts.append(sql)
                if conn.fail_on and re.search(conn.fail_on, sql):
                    raise RuntimeError("boom " + sql[:6])
                s._row = next((r for p, r in conn.fetch.items() if re.search(p, sql)), None)
                s.rowcount = next((n for p, n in conn.rowcounts.items() if re.search(p, sql)), 0)

            def fetchone(s):
                return s._row

        return C()

    def find(self, pattern):
        return [s for s in self.stmts if re.search(pattern, s)]


def landing_conn(bridges=10_000_000, last=None, extra=None, **kw):
    fetch = {**(extra or {}),
        r"COUNT\(\*\) FROM \S+\._LANDING_BRIDGES": (bridges,),
        r"COUNT\(\*\) FROM \S+\._LANDING_ENTITIES": (500,),
        r"COUNT\(\*\) FROM \S+\._LANDING_": (10,),
        r"SELECT ROWS_BRIDGES": (last,) if last is not None else None,
    }
    return Conn(fetch=fetch, **kw)


def test_guard_fails_before_begin():
    conn = landing_conn(bridges=9_000_000, last=11_000_000)
    with pytest.raises(GuardError):
        commit_release(conn, RELEASE, LOAD_ID, run_id=1)
    assert not conn.find(r"^BEGIN")
    assert not conn.find(r"INSERT INTO")


def test_first_release_has_no_guard():
    conn = landing_conn(bridges=5)
    assert last_loaded_bridge_rows(conn) is None
    assert isinstance(commit_release(conn, RELEASE, LOAD_ID, run_id=1), CommitResult)


def test_last_loaded_reads_latest_loaded_release():
    conn = landing_conn(last=11_000_000)
    assert last_loaded_bridge_rows(conn) == 11_000_000
    assert "STATUS = 'LOADED'" in conn.stmts[-1]
    assert "ORDER BY LOADED_AT DESC LIMIT 1" in conn.stmts[-1]


def test_commit_runs_inserts_inside_one_transaction(tmp_path):
    conn = landing_conn(last=10_000_000)
    f = tmp_path / "bridges.csv.gz"
    archive_and_land(conn, RELEASE, {"bridges.csv.gz": f}, LOAD_ID)
    commit_release(conn, RELEASE, LOAD_ID, run_id=7)

    begin = conn.stmts.index("BEGIN")
    commit = conn.stmts.index("COMMIT")
    assert conn.stmts.count("BEGIN") == 1 and conn.stmts.count("COMMIT") == 1
    inside = conn.stmts[begin + 1:commit]
    for table in ("BRIDGES", "REMOVALS", "RELEASES", "ENTITIES", "REDIRECTS",
                  "PROVIDER_ALIASES", "OVERLAY_LINKS"):
        assert any(s.startswith(f"INSERT INTO CAFC_DB.REEP_RAW.{table} ") for s in inside), table
    for pre in (r"^PUT ", r"^COPY INTO"):
        assert all(conn.stmts.index(s) < begin for s in conn.find(pre))
    assert conn.find(r"^PUT ") and conn.find(r"^COPY INTO")
    # landing cleanup comes after COMMIT
    assert all(conn.stmts.index(s) > commit for s in conn.find(r"^DELETE FROM"))
    assert len(conn.find(r"^DELETE FROM CAFC_DB\.REEP_RAW\._LANDING_")) == 5


def test_women_entities_filtered():
    conn = landing_conn()
    commit_release(conn, RELEASE, LOAD_ID, run_id=1)
    for table, landing in (("BRIDGES", "BRIDGES"), ("OVERLAY_LINKS", "OVERLAY_LINKS"),
                           ("PROVIDER_ALIASES", "PROVIDER_ALIASES")):
        sql = conn.find(rf"^INSERT INTO CAFC_DB\.REEP_RAW\.{table} ")[0]
        assert ("NOT (EXISTS (SELECT 1 FROM CAFC_DB.REEP_RAW._LANDING_ENTITIES e "
                f"WHERE e.LOAD_ID = '{LOAD_ID}' AND e.REEP_ID = s.REEP_ID "
                "AND LOWER(TRIM(e.GENDER)) = 'women'))") in sql
    ent = conn.find(r"^INSERT INTO CAFC_DB\.REEP_RAW\.ENTITIES ")[0]
    assert "COALESCE(LOWER(TRIM(s.GENDER)), '') <> 'women'" in ent
    # blank gender is kept: the filter is on the literal 'women' only
    assert "IS NULL" not in ent


def test_new_rows_antijoin_currently_present_state_only():
    conn = landing_conn()
    commit_release(conn, RELEASE, LOAD_ID, run_id=1)
    sql = conn.find(r"^INSERT INTO CAFC_DB\.REEP_RAW\.BRIDGES ")[0]
    # present = raw rows not removed after they appeared (reappearance re-inserts)
    assert "r.REMOVED_IN_RELEASE > t.FIRST_RELEASE" not in sql  # see test_stamp_order_is_numeric
    assert "> " in sql
    assert "r.TABLE_NAME = 'BRIDGES'" in sql
    for col in ("REEP_ID", "PROVIDER", "NAMESPACE", "EXTERNAL_ID"):
        assert f"p.{col} IS NOT DISTINCT FROM n.{col}" in sql
    assert "'2026-11-23.1'" in sql


def test_entities_hash_is_null_safe_and_part_of_match():
    conn = landing_conn()
    commit_release(conn, RELEASE, LOAD_ID, run_id=1)
    sql = conn.find(r"^INSERT INTO CAFC_DB\.REEP_RAW\.ENTITIES ")[0]
    assert ("SHA2(CONCAT_WS('|', COALESCE(s.ENTITY_TYPE, ''), COALESCE(s.CANONICAL_NAME, ''), "
            "COALESCE(s.GENDER, ''), COALESCE(s.COUNTRY, '')), 256) AS ROW_HASH") in sql
    assert "p.ROW_HASH IS NOT DISTINCT FROM n.ROW_HASH" in sql


def test_removals_cover_present_keys_absent_from_landing():
    conn = landing_conn()
    commit_release(conn, RELEASE, LOAD_ID, run_id=1)
    sql = conn.find(r"^INSERT INTO CAFC_DB\.REEP_RAW\.REMOVALS .*'BRIDGES'")[0]
    assert "OBJECT_CONSTRUCT('REEP_ID', p.REEP_ID, 'PROVIDER', p.PROVIDER, " in sql
    assert "'2026-11-23.1'" in sql
    assert "WHERE NOT EXISTS (SELECT 1 FROM (SELECT DISTINCT s.REEP_ID" in sql
    assert len(conn.find(r"^INSERT INTO CAFC_DB\.REEP_RAW\.REMOVALS ")) == 5


def test_release_row_uses_raw_landing_count_and_loaded_status():
    conn = landing_conn(bridges=9_500_000, last=10_000_000)
    commit_release(conn, RELEASE, LOAD_ID, run_id=42)
    sql = conn.find(r"^INSERT INTO CAFC_DB\.REEP_RAW\.RELEASES ")[0]
    assert "'2026-11-23.1'" in sql and "9500000, 500, 42, 'LOADED'" in sql


def test_counts_come_from_insert_rowcounts():
    conn = landing_conn(rowcounts={
        r"^INSERT INTO \S+\.BRIDGES ": 12,
        r"^INSERT INTO \S+\.ENTITIES ": 3,
        r"^INSERT INTO \S+\.REMOVALS .*'REDIRECTS'": 2,
        r"^INSERT INTO \S+\.REMOVALS .*'BRIDGES'": 4,
    })
    res = commit_release(conn, RELEASE, LOAD_ID, run_id=1)
    assert (res.new_bridges, res.new_entities, res.removed, res.rows_bridges) == (12, 3, 6, 10_000_000)


def test_failure_in_transaction_rolls_back_and_reraises():
    conn = landing_conn(fail_on=r"^INSERT INTO \S+\.RELEASES ")
    with pytest.raises(RuntimeError):
        commit_release(conn, RELEASE, LOAD_ID, run_id=1)
    assert "ROLLBACK" in conn.stmts and "COMMIT" not in conn.stmts


def test_no_delete_or_update_on_raw_tables():
    conn = landing_conn(last=10_000_000)
    archive_and_land(conn, RELEASE, {"bridges.csv.gz": Path("/tmp/x/bridges.csv.gz")}, LOAD_ID)
    commit_release(conn, RELEASE, LOAD_ID, run_id=1)
    bad = [s for s in conn.stmts
           if re.search(r"(DELETE|UPDATE|TRUNCATE|DROP).*REEP_RAW\.(?!_LANDING)", s)]
    assert bad == []


def test_archive_and_land_puts_all_files_and_copies_csvs_with_load_id():
    conn = Conn()
    names = ["bridges.csv.gz", "entities.csv.gz", "LICENSE.txt", "provider_aliases.csv.gz"]
    paths = {n: Path("/data") / n for n in names}
    archive_and_land(conn, RELEASE, paths, LOAD_ID)

    puts = conn.find(r"^PUT ")
    assert len(puts) == 4
    assert ("PUT 'file:///data/LICENSE.txt' @CAFC_DB.REEP_RAW.RELEASE_FILES/2026-11-23.1/ "
            "AUTO_COMPRESS=FALSE OVERWRITE=TRUE") in puts
    copies = conn.find(r"^COPY INTO")
    assert len(copies) == 3  # LICENSE.txt is PUT only
    alias = [c for c in copies if "_LANDING_PROVIDER_ALIASES" in c][0]
    assert ("COPY INTO CAFC_DB.REEP_RAW._LANDING_PROVIDER_ALIASES (REEP_ID, ALIAS, ALIAS_KIND, LOAD_ID) "
            f"FROM (SELECT $1, $2, $3, '{LOAD_ID}' FROM "
            "@CAFC_DB.REEP_RAW.RELEASE_FILES/2026-11-23.1/provider_aliases.csv.gz) ") in alias
    assert ("FILE_FORMAT = (TYPE = CSV COMPRESSION = GZIP SKIP_HEADER = 1 "
            "FIELD_OPTIONALLY_ENCLOSED_BY = '\"') FORCE = TRUE") in alias
    assert max(conn.stmts.index(p) for p in puts) < min(conn.stmts.index(c) for c in copies)


def test_load_id_must_be_a_uuid():
    with pytest.raises(ValueError):
        archive_and_land(Conn(), RELEASE, {}, "x'; DROP TABLE y; --")
    with pytest.raises(ValueError):
        commit_release(Conn(), RELEASE, "nope", run_id=1)


# --- review round 1 -------------------------------------------------------------

def _removal_sql(conn, table):
    return conn.find(rf"^INSERT INTO CAFC_DB\.REEP_RAW\.REMOVALS .*'{table}'")[0]


def test_c1_entity_removals_key_on_reep_id_and_hash():
    conn = landing_conn()
    commit_release(conn, RELEASE, LOAD_ID, run_id=1)
    sql = _removal_sql(conn, "ENTITIES")
    assert "OBJECT_CONSTRUCT('REEP_ID', p.REEP_ID, 'ROW_HASH', p.ROW_HASH)" in sql
    assert "n.ROW_HASH IS NOT DISTINCT FROM p.ROW_HASH" in sql
    # the "already removed" check uses the same (reep_id, hash) key
    assert "OBJECT_CONSTRUCT('REEP_ID', t.REEP_ID, 'ROW_HASH', t.ROW_HASH)" in sql


def test_c2_copy_forces_and_put_overwrites():
    conn = Conn()
    archive_and_land(conn, RELEASE, {"bridges.csv.gz": Path("/d/bridges.csv.gz")}, LOAD_ID)
    assert all(c.endswith("FORCE = TRUE") for c in conn.find(r"^COPY INTO"))
    assert all("OVERWRITE=TRUE" in c for c in conn.find(r"^PUT "))


@pytest.mark.parametrize("table", ["ENTITIES", "BRIDGES", "REDIRECTS",
                                   "PROVIDER_ALIASES", "OVERLAY_LINKS"])
def test_c2_empty_landing_table_fails_before_begin(table):
    conn = landing_conn(extra={rf"COUNT\(\*\) FROM \S+\._LANDING_{table}\b": (0,)})
    with pytest.raises(GuardError):
        commit_release(conn, RELEASE, LOAD_ID, run_id=1)
    assert not conn.find(r"^BEGIN") and not conn.find(r"^INSERT INTO")


def test_i3_redirects_skip_women_on_either_side():
    conn = landing_conn()
    commit_release(conn, RELEASE, LOAD_ID, run_id=1)
    sql = conn.find(r"^INSERT INTO CAFC_DB\.REEP_RAW\.REDIRECTS ")[0]
    for col in ("FROM_ID", "TO_ID"):
        assert (f"e.REEP_ID = s.{col} AND LOWER(TRIM(e.GENDER)) = 'women'") in sql


def test_i4_removals_skip_entities_filtered_as_women():
    conn = landing_conn()
    commit_release(conn, RELEASE, LOAD_ID, run_id=1)
    for table in ("BRIDGES", "PROVIDER_ALIASES", "OVERLAY_LINKS"):
        sql = _removal_sql(conn, table)
        assert "e.REEP_ID = p.REEP_ID AND LOWER(TRIM(e.GENDER)) = 'women'" in sql, table
    sql = _removal_sql(conn, "REDIRECTS")
    assert "e.REEP_ID = p.FROM_ID" in sql and "e.REEP_ID = p.TO_ID" in sql


def test_t5_i3_entity_retagged_women_is_removed():
    # An entity re-tagged women must leave current state (spec: staging filters on
    # the current gender), so ENTITIES removals do not skip women entities.
    conn = landing_conn()
    commit_release(conn, RELEASE, LOAD_ID, run_id=1)
    sql = _removal_sql(conn, "ENTITIES")
    assert "_LANDING_ENTITIES e WHERE e.LOAD_ID" not in sql
    assert "LOWER(TRIM(e.GENDER)) = 'women'" not in sql


def test_stamp_order_is_numeric():
    conn = landing_conn()
    commit_release(conn, RELEASE, LOAD_ID, run_id=1)
    sql = _removal_sql(conn, "BRIDGES")
    order = ("SPLIT_PART({c}, '.', 1) || '.' || LPAD(SPLIT_PART({c}, '.', 2), 10, '0')")
    assert f"{order.format(c='r.REMOVED_IN_RELEASE')} > {order.format(c='t.FIRST_RELEASE')}" in sql


@pytest.mark.parametrize("bad", ["x", "2026-11-23", "2026-11-23.1'; DROP", "../2026-11-23.1"])
def test_i6_stamp_must_look_like_a_stamp(bad):
    rel = Release(bad, RELEASE.generated_at, "abc", {})
    with pytest.raises(ValueError):
        archive_and_land(Conn(), rel, {"bridges.csv.gz": Path("/d/b")}, LOAD_ID)
    with pytest.raises(ValueError):
        commit_release(landing_conn(), rel, LOAD_ID, run_id=1)


def test_rollback_failure_does_not_mask_original_error():
    conn = landing_conn(fail_on=r"^INSERT INTO \S+\.RELEASES |^ROLLBACK")
    with pytest.raises(RuntimeError, match="boom INSERT"):
        commit_release(conn, RELEASE, LOAD_ID, run_id=1)
