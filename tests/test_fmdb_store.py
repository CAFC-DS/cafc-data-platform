import gzip
import json
import re
import uuid

import pytest

from python.extract.fmdb.entities import ENTITIES
from python.extract.fmdb.hashing import record_hash
from python.extract.fmdb.store import (
    EntityResult,
    GuardError,
    Landing,
    commit_entity,
    last_success_rows,
    last_watermark,
)

LOAD_ID = str(uuid.uuid4())
SCHEMA = "FMDB_RAW"
S = f"CAFC_DB.{SCHEMA}"
PLAYERS = ENTITIES["players"]
PERSONS = ENTITIES["persons"]
OFFICIALS = ENTITIES["officials"]
HISTORY = ENTITIES["historical_values"]


class Conn:
    """Records normalised SQL + params; scripted fetchone / rowcount by regex on the SQL."""

    def __init__(self, fetch=None, rowcounts=None, fail_on=None, on_put=None):
        self.stmts = []
        self.params = []
        self.fetch = fetch or {}
        self.rowcounts = rowcounts or {}
        self.fail_on = fail_on if isinstance(fail_on, (list, tuple)) else ([fail_on] if fail_on else [])
        self.on_put = on_put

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
                conn.params.append(params)
                if sql.startswith("PUT ") and conn.on_put:
                    conn.on_put(sql)
                for pattern in conn.fail_on:
                    if re.search(pattern, sql):
                        raise RuntimeError("boom " + sql[:12])
                s._row = next((r for p, r in conn.fetch.items() if re.search(p, sql)), None)
                s.rowcount = next((n for p, n in conn.rowcounts.items() if re.search(p, sql)), 0)

            def fetchone(s):
                return s._row

        return C()

    def find(self, pattern):
        return [s for s in self.stmts if re.search(pattern, s)]

    def index(self, pattern):
        return next(i for i, s in enumerate(self.stmts) if re.search(pattern, s))

    def params_for(self, pattern):
        return self.params[self.index(pattern)]


def guard_conn(last=None, **kw):
    fetch = {r"^SELECT ROWS_FETCHED FROM": (last,) if last is not None else None}
    return Conn(fetch=fetch, **kw)


WOMENS = ["9001", "9002"]
WOMENS_SQL = "PARSE_JSON(%(womens_ids)s)"


def inside_transaction(conn):
    begin, commit = conn.stmts.index("BEGIN"), conn.stmts.index("COMMIT")
    return conn.stmts[begin + 1:commit]


# --- guard ------------------------------------------------------------------------

def test_guard_blocks_short_full_pull():
    conn = guard_conn(last=460_000)
    with pytest.raises(GuardError):
        commit_entity(conn, SCHEMA, PLAYERS, LOAD_ID, run_id=1, api_version="1.0",
                      rows_fetched=100_000, full=True)
    assert "BEGIN" not in conn.stmts
    assert not conn.find(rf"^INSERT INTO {S}\.PLAYERS ")
    assert not conn.find(r"^INSERT INTO \S+\.SEEN ")
    # the failed pull is recorded (autocommit) so history shows it
    loads = conn.find(rf"^INSERT INTO {S}\.LOADS ")
    assert len(loads) == 1 and "'GUARD_FAILED'" in loads[0]
    # landing left in place: dead LOAD_IDs are ignored by every later read
    assert not conn.find(r"^DELETE")


def test_guard_allows_full_pull_at_ratio():
    conn = guard_conn(last=1000)
    res = commit_entity(conn, SCHEMA, PLAYERS, LOAD_ID, run_id=1, api_version="1.0",
                        rows_fetched=900, full=True)
    assert isinstance(res, EntityResult)
    assert "COMMIT" in conn.stmts


def test_guard_skipped_for_incremental():
    conn = guard_conn(last=460_000)
    res = commit_entity(conn, SCHEMA, HISTORY, LOAD_ID, run_id=1, api_version="1.0",
                        rows_fetched=10, full=False, watermark=1_733_800_000_000)
    assert res == EntityResult("historical_values", LOAD_ID, 10, 0)
    assert conn.stmts.count("BEGIN") == 1 and conn.stmts.count("COMMIT") == 1
    assert not conn.find(r"^INSERT INTO \S+\.SEEN ")
    assert conn.find(rf"^INSERT INTO {S}\.HISTORICAL_VALUES ")


def test_empty_full_pull_commits_nothing():
    conn = guard_conn(last=None)  # first run ever
    with pytest.raises(GuardError):
        commit_entity(conn, SCHEMA, PLAYERS, LOAD_ID, run_id=1, api_version="1.0",
                      rows_fetched=0, full=True)
    assert "BEGIN" not in conn.stmts
    assert not conn.find(rf"^INSERT INTO {S}\.PLAYERS ")


def test_guard_failed_load_row_insert_failure_keeps_guard_error():
    conn = guard_conn(last=460_000, fail_on=r"^INSERT INTO \S+\.LOADS ")
    with pytest.raises(GuardError):
        commit_entity(conn, SCHEMA, PLAYERS, LOAD_ID, run_id=1, api_version="1.0",
                      rows_fetched=1, full=True)


def test_guard_blocks_pull_short_of_api_count():
    conn = guard_conn()
    with pytest.raises(GuardError, match="of 100"):
        commit_entity(conn, SCHEMA, HISTORY, LOAD_ID, run_id=1, api_version="1.0",
                      rows_fetched=98, full=False, expected=100, watermark=5)
    assert "BEGIN" not in conn.stmts
    loads = conn.find(rf"^INSERT INTO {S}\.LOADS ")
    assert len(loads) == 1 and "'GUARD_FAILED'" in loads[0]


def test_guard_count_tolerance_allows_tiny_shortfall():
    conn = guard_conn()
    commit_entity(conn, SCHEMA, PLAYERS, LOAD_ID, run_id=1, api_version="1.0",
                  rows_fetched=999_100, full=True, expected=1_000_000)
    assert "COMMIT" in conn.stmts


def test_guard_blocks_empty_seasonal_pull():
    conn = guard_conn()
    with pytest.raises(GuardError):
        commit_entity(conn, SCHEMA, ENTITIES["player_appearances"], LOAD_ID, run_id=1,
                      api_version="1.0", rows_fetched=0, full=False)
    assert "BEGIN" not in conn.stmts


# --- commit -----------------------------------------------------------------------

def test_commit_inserts_only_changed_versions_in_one_transaction(tmp_path):
    conn = guard_conn(last=100, rowcounts={rf"^INSERT INTO {S}\.PLAYERS ": 7})
    Landing(conn, SCHEMA, PLAYERS, LOAD_ID).write_page([{"id": 1, "updated": 1}])
    res = commit_entity(conn, SCHEMA, PLAYERS, LOAD_ID, run_id=42, api_version="2.3",
                        rows_fetched=100, full=True)
    assert res == EntityResult("players", LOAD_ID, 100, 7)

    assert conn.stmts.count("BEGIN") == 1 and conn.stmts.count("COMMIT") == 1
    begin, commit = conn.stmts.index("BEGIN"), conn.stmts.index("COMMIT")
    inside = inside_transaction(conn)
    assert all(s.startswith("INSERT INTO ") for s in inside)

    versioned = [s for s in inside if s.startswith(f"INSERT INTO {S}.PLAYERS ")]
    assert len(versioned) == 1
    v = versioned[0]
    assert v.startswith(f"INSERT INTO {S}.PLAYERS (FMDB_ID, RECORD_HASH, RECORD, FMDB_UPDATED_AT, "
                        "LOAD_ID, INGESTION_RUN_ID, API_VERSION) SELECT")
    # anti-join on (FMDB_ID, RECORD_HASH) against the latest stored row per id
    assert (f"WHERE NOT EXISTS (SELECT 1 FROM (SELECT FMDB_ID, RECORD_HASH FROM {S}.PLAYERS "
            "QUALIFY ROW_NUMBER() OVER (PARTITION BY FMDB_ID ORDER BY LOADED_AT DESC, LOAD_ID DESC) = 1) v "
            "WHERE v.FMDB_ID = n.FMDB_ID AND v.RECORD_HASH = n.RECORD_HASH)") in v
    # landing de-duplicated by FMDB_ID, latest FMDB_UPDATED_AT wins
    assert ("QUALIFY ROW_NUMBER() OVER (PARTITION BY l.FMDB_ID "
            "ORDER BY l.FMDB_UPDATED_AT DESC NULLS LAST) = 1") in v

    seen = [s for s in inside if s.startswith(f"INSERT INTO {S}.SEEN ")]
    assert len(seen) == 1
    assert seen[0].startswith(f"INSERT INTO {S}.SEEN (LOAD_ID, ENTITY, FMDB_ID, RECORD_HASH) SELECT")

    loads = [s for s in inside if s.startswith(f"INSERT INTO {S}.LOADS ")]
    assert len(loads) == 1 and "'SUCCESS'" in loads[0]
    lp = conn.params[conn.stmts.index(loads[0])]
    assert lp["rows_fetched"] == 100 and lp["rows_new_version"] == 7
    assert lp["run_id"] == 42 and lp["entity"] == "players" and lp["load_id"] == LOAD_ID
    vp = conn.params[conn.stmts.index(v)]
    assert vp["api_version"] == "2.3" and vp["run_id"] == 42

    # PUT / COPY before BEGIN; landing delete after COMMIT
    assert all(conn.stmts.index(s) < begin for s in conn.find(r"^(PUT|COPY) "))
    assert conn.find(r"^PUT ") and conn.find(r"^COPY INTO")
    deletes = conn.find(r"^DELETE")
    assert len(deletes) == 1 and conn.stmts.index(deletes[0]) > commit
    assert deletes[0] == f"DELETE FROM {S}._LANDING WHERE LOAD_ID = %(load_id)s AND ENTITY = %(entity)s"


def test_watermark_written_to_loads():
    conn = guard_conn()
    commit_entity(conn, SCHEMA, HISTORY, LOAD_ID, run_id=1, api_version="1",
                  rows_fetched=5, full=False, watermark=123)
    loads = conn.find(rf"^INSERT INTO {S}\.LOADS ")[0]
    assert conn.params[conn.stmts.index(loads)]["watermark"] == 123


def test_rollback_on_error():
    conn = guard_conn(fail_on=r"^INSERT INTO \S+\.SEEN ")
    with pytest.raises(RuntimeError, match="boom"):
        commit_entity(conn, SCHEMA, PLAYERS, LOAD_ID, run_id=1, api_version="1",
                      rows_fetched=10, full=True)
    assert "ROLLBACK" in conn.stmts
    assert "COMMIT" not in conn.stmts
    assert not conn.find(r"^DELETE")


def test_rollback_failure_keeps_original_error():
    conn = guard_conn(fail_on=[r"^INSERT INTO \S+\.SEEN ", r"^ROLLBACK"])
    with pytest.raises(RuntimeError, match="boom INSERT INTO"):
        commit_entity(conn, SCHEMA, PLAYERS, LOAD_ID, run_id=1, api_version="1",
                      rows_fetched=10, full=True)


def test_landing_cleanup_failure_does_not_fail_commit():
    conn = guard_conn(fail_on=r"^DELETE")
    res = commit_entity(conn, SCHEMA, PLAYERS, LOAD_ID, run_id=1, api_version="1",
                        rows_fetched=10, full=True)
    assert res.rows_fetched == 10 and "COMMIT" in conn.stmts


def test_commit_reads_only_its_load_id():
    conn = guard_conn()
    commit_entity(conn, SCHEMA, PERSONS, LOAD_ID, run_id=1, api_version="1",
                  rows_fetched=10, full=True, womens_ids=WOMENS)
    reads = [(s, p) for s, p in zip(conn.stmts, conn.params) if "_LANDING" in s]
    assert reads
    for sql, params in reads:
        n_landing = sql.count(f"FROM {S}._LANDING ")
        assert sql.count("LOAD_ID = %(load_id)s AND l.ENTITY = %(entity)s") + sql.count(
            "WHERE LOAD_ID = %(load_id)s AND ENTITY = %(entity)s") >= n_landing >= 1, sql
        assert params["load_id"] == LOAD_ID and params["entity"] == "persons"


def test_no_destructive_sql_on_raw():
    conn = guard_conn()
    for ent in (PLAYERS, PERSONS, OFFICIALS):
        commit_entity(conn, SCHEMA, ent, LOAD_ID, run_id=1, api_version="1",
                      rows_fetched=10, full=True, womens_ids=WOMENS)
    guard = guard_conn(last=10_000)
    with pytest.raises(GuardError):
        commit_entity(guard, SCHEMA, PLAYERS, LOAD_ID, run_id=1, api_version="1",
                      rows_fetched=1, full=True)
    for sql in conn.stmts + guard.stmts:
        assert not re.search(r"\b(TRUNCATE|DROP|UPDATE|MERGE)\b", sql), sql
        if re.match(r"DELETE\b", sql):
            assert sql.startswith(f"DELETE FROM {S}._LANDING "), sql
        if re.match(r"REMOVE\b", sql):
            assert sql == f"REMOVE @{S}.LANDING/{LOAD_ID}/", sql


def test_womens_only_officials_excluded():
    conn = guard_conn()
    commit_entity(conn, SCHEMA, OFFICIALS, LOAD_ID, run_id=1, api_version="1",
                  rows_fetched=10, full=True, womens_ids=WOMENS)
    inserts = conn.find(rf"^INSERT INTO {S}\.(OFFICIALS|SEEN) ")
    assert len(inserts) == 2
    for sql in inserts:
        assert "LATERAL FLATTEN(input => o.RECORD:clubCompetitions) f" in sql
        assert "OUTER => TRUE" not in sql  # empty / missing lists are kept
        # dropped only when every listed competition is a women's competition
        assert ("GROUP BY x.FMDB_ID HAVING COUNT_IF(COALESCE(ARRAY_CONTAINS("
                f"x.CC_ID::variant, {WOMENS_SQL}), FALSE)) = COUNT(*))") in sql
        assert "Female" not in sql and ".CLUB" not in sql
    assert conn.params_for(r"^INSERT INTO \S+\.OFFICIALS ")["womens_ids"] == '["9001", "9002"]'
    plain = guard_conn()
    commit_entity(plain, SCHEMA, PLAYERS, LOAD_ID, run_id=1, api_version="1",
                  rows_fetched=10, full=True)
    assert not plain.find("FLATTEN") and not plain.find("womens_ids")


def test_womens_club_staff_excluded():
    conn = guard_conn()
    commit_entity(conn, SCHEMA, PERSONS, LOAD_ID, run_id=1, api_version="1",
                  rows_fetched=10, full=True, womens_ids={"9001"})
    inserts = conn.find(rf"^INSERT INTO {S}\.(PERSONS|SEEN) ")
    assert len(inserts) == 2
    for sql in inserts:
        # kept when there is no basedClub, or the club is not a known women's club
        assert ("(d.RECORD:basedClub:id::varchar IS NULL OR "
                f"NOT ARRAY_CONTAINS(d.RECORD:basedClub:id::varchar::variant, {WOMENS_SQL}))") in sql
        assert "Female" not in sql and ".CLUBS" not in sql


@pytest.mark.parametrize("entity", [PERSONS, OFFICIALS])
@pytest.mark.parametrize("full", [True, False])
@pytest.mark.parametrize("ids", [None, [], set()])
def test_missing_womens_ids_guard(entity, full, ids):
    conn = guard_conn()
    with pytest.raises(GuardError, match="women"):
        commit_entity(conn, SCHEMA, entity, LOAD_ID, run_id=1, api_version="1",
                      rows_fetched=10, full=full, womens_ids=ids)
    assert "BEGIN" not in conn.stmts
    assert not conn.find(rf"^INSERT INTO {S}\.{entity.table} ")
    loads = conn.find(rf"^INSERT INTO {S}\.LOADS ")
    assert len(loads) == 1 and "'GUARD_FAILED'" in loads[0]
    assert not conn.find(r"^(DELETE|REMOVE)")


def test_stage_files_removed_after_commit():
    conn = guard_conn()
    commit_entity(conn, SCHEMA, PLAYERS, LOAD_ID, run_id=1, api_version="1",
                  rows_fetched=10, full=True)
    removes = conn.find(r"^REMOVE ")
    assert removes == [f"REMOVE @{S}.LANDING/{LOAD_ID}/"]
    assert conn.stmts.index(removes[0]) > conn.stmts.index("COMMIT")


@pytest.mark.parametrize("fail", [r"^REMOVE ", r"^DELETE", r"^(REMOVE|DELETE)"])
def test_cleanup_failures_do_not_fail_commit(fail):
    conn = guard_conn(fail_on=fail)
    res = commit_entity(conn, SCHEMA, PLAYERS, LOAD_ID, run_id=1, api_version="1",
                        rows_fetched=10, full=True)
    assert res.rows_fetched == 10 and "COMMIT" in conn.stmts
    assert conn.find(r"^REMOVE ") and conn.find(r"^DELETE")


def test_no_stage_remove_on_rollback_or_guard():
    conn = guard_conn(fail_on=r"^INSERT INTO \S+\.SEEN ")
    with pytest.raises(RuntimeError):
        commit_entity(conn, SCHEMA, PLAYERS, LOAD_ID, run_id=1, api_version="1",
                      rows_fetched=10, full=True)
    guard = guard_conn(last=1000)
    with pytest.raises(GuardError):
        commit_entity(guard, SCHEMA, PLAYERS, LOAD_ID, run_id=1, api_version="1",
                      rows_fetched=1, full=True)
    assert not conn.find(r"^REMOVE ") and not guard.find(r"^REMOVE ")


# --- reads ------------------------------------------------------------------------

def test_last_success_rows_reads_latest_success():
    conn = guard_conn(last=460_000)
    assert last_success_rows(conn, SCHEMA, "players") == 460_000
    sql = conn.stmts[-1]
    assert sql == (f"SELECT ROWS_FETCHED FROM {S}.LOADS WHERE ENTITY = %(entity)s "
                   "AND STATUS = 'SUCCESS' ORDER BY FINISHED_AT DESC LIMIT 1")
    assert conn.params[-1] == {"entity": "players"}
    assert last_success_rows(guard_conn(), SCHEMA, "players") is None


def test_last_watermark_skips_null_watermarks():
    conn = Conn(fetch={r"^SELECT WATERMARK": (1_733_800_000_000,)})
    assert last_watermark(conn, SCHEMA, "historical_values") == 1_733_800_000_000
    sql = conn.stmts[-1]
    assert sql == (f"SELECT WATERMARK FROM {S}.LOADS WHERE ENTITY = %(entity)s "
                   "AND STATUS = 'SUCCESS' AND WATERMARK IS NOT NULL "
                   "ORDER BY FINISHED_AT DESC LIMIT 1")
    assert last_watermark(Conn(), SCHEMA, "historical_values") is None


# --- landing ----------------------------------------------------------------------

def test_write_page_puts_ndjson_and_copies():
    captured = {}

    def on_put(sql):
        path = re.search(r"^PUT 'file://([^']+)'", sql).group(1)
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            captured[path] = [json.loads(line) for line in fh]

    conn = Conn(on_put=on_put)
    landing = Landing(conn, SCHEMA, PERSONS, LOAD_ID)
    recs = [{"id": 5, "updated": 1_733_800_000_123, "name": "A"},
            {"name": "no id"},
            {"id": "6", "name": "B"}]
    assert landing.write_page(recs) == 2
    assert landing.write_page([{"id": 7}]) == 1
    assert landing.rows == 3 and landing.skipped == 1

    puts = conn.find(r"^PUT ")
    assert len(puts) == 2
    assert puts[0].endswith(f" @{S}.LANDING/{LOAD_ID}/ AUTO_COMPRESS=FALSE OVERWRITE=TRUE")
    assert "/persons-1.ndjson.gz'" in puts[0] and "/persons-2.ndjson.gz'" in puts[1]

    first = next(v for k, v in captured.items() if k.endswith("persons-1.ndjson.gz"))
    assert first == [
        {"fmdb_id": "5", "record_hash": record_hash(recs[0]),
         "fmdb_updated_at": 1_733_800_000_123, "record": recs[0]},
        {"fmdb_id": "6", "record_hash": record_hash(recs[2]),
         "fmdb_updated_at": None, "record": recs[2]},
    ]
    # temp files are gone afterwards
    import os
    assert not any(os.path.exists(p) for p in captured)

    copies = conn.find(r"^COPY INTO")
    assert len(copies) == 2
    assert copies[0] == (
        f"COPY INTO {S}._LANDING (LOAD_ID, ENTITY, FMDB_ID, RECORD_HASH, FMDB_UPDATED_AT, RECORD) "
        f"FROM (SELECT '{LOAD_ID}', 'persons', $1:fmdb_id::varchar, $1:record_hash::varchar, "
        "TO_TIMESTAMP_NTZ($1:fmdb_updated_at::number / 1000), $1:record "
        f"FROM @{S}.LANDING/{LOAD_ID}/persons-1.ndjson.gz) "
        "FILE_FORMAT = (TYPE = JSON COMPRESSION = GZIP) FORCE = TRUE"
    )
    assert conn.stmts.index(puts[0]) < conn.stmts.index(copies[0])


def test_empty_page_writes_nothing():
    conn = Conn()
    landing = Landing(conn, SCHEMA, PLAYERS, LOAD_ID)
    assert landing.write_page([]) == 0
    assert landing.write_page([{"name": "no id"}]) == 0
    assert conn.stmts == [] and landing.rows == 0 and landing.skipped == 1


def test_dev_schema_used_everywhere():
    conn = guard_conn()
    Landing(conn, "FMDB_RAW_DEV_HUMARJI", PLAYERS, LOAD_ID).write_page([{"id": 1}])
    commit_entity(conn, "FMDB_RAW_DEV_HUMARJI", PLAYERS, LOAD_ID, run_id=1,
                  api_version="1", rows_fetched=1, full=True)
    for sql in conn.stmts:
        if sql in ("BEGIN", "COMMIT"):
            continue
        assert "CAFC_DB.FMDB_RAW_DEV_HUMARJI." in sql, sql
        assert "CAFC_DB.FMDB_RAW." not in sql, sql


@pytest.mark.parametrize("schema", ["fmdb_raw", "FMDB_RAW; DROP TABLE X", "", "1ABC"])
def test_bad_schema_rejected(schema):
    with pytest.raises(ValueError):
        Landing(Conn(), schema, PLAYERS, LOAD_ID)
    with pytest.raises(ValueError):
        commit_entity(Conn(), schema, PLAYERS, LOAD_ID, run_id=1, api_version="1",
                      rows_fetched=1, full=True)


@pytest.mark.parametrize("load_id", ["not-a-uuid", "x'; DROP TABLE y; --", ""])
def test_bad_load_id_rejected(load_id):
    with pytest.raises(ValueError):
        Landing(Conn(), SCHEMA, PLAYERS, load_id)
    with pytest.raises(ValueError):
        commit_entity(Conn(), SCHEMA, PLAYERS, load_id, run_id=1, api_version="1",
                      rows_fetched=1, full=True)
