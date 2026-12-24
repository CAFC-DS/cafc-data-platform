import json

from python.extract.skillcorner.store import TABLE_COLUMNS, build_frame


def _meta(**extra):
    return {
        "load_id": "L1", "ingestion_run_id": 7, "competition_edition_id": 1569,
        "data_version": "3", "request_params": {"group_by": "player,match"},
        "watermark_hash": "h", **extra,
    }


def test_build_frame_columns():
    rows = [{"match_id": 1, "x": 1.5}, {"match_id": 2, "x": None}]
    df = build_frame(rows, _meta())
    for col in ["RECORD_JSON", "REQUEST_PARAMS_JSON", "LOAD_ID", "INGESTION_RUN_ID",
                "COMPETITION_EDITION_ID", "DATA_VERSION", "WATERMARK_HASH"]:
        assert col in df.columns
    assert "REQUEST_PARAMS" not in df.columns
    assert json.loads(df.RECORD_JSON[0]) == rows[0]
    assert json.loads(df.REQUEST_PARAMS_JSON[1]) == {"group_by": "player,match"}
    assert len(df) == 2


def test_build_frame_per_table_extra_columns():
    df = build_frame([{"a": 1}], _meta(gi_family="passes"))
    assert df.GI_FAMILY[0] == "passes"


def test_build_frame_empty():
    assert build_frame([], _meta()).empty


def test_table_columns_cover_ddl_tables():
    assert set(TABLE_COLUMNS) == {
        "PHYSICAL_PLAYER_MATCH", "GI_PLAYER_MATCH", "GI_DYNAMIC_EVENTS", "MATCHES",
        "COMPETITION_EDITIONS", "DATA_COLLECTIONS",
    }
    assert "GI_FAMILY" in TABLE_COLUMNS["GI_PLAYER_MATCH"]
    assert "MATCH_ID" in TABLE_COLUMNS["GI_DYNAMIC_EVENTS"]
    assert {"PHYSICAL_LICENSED", "GI_LICENSED"} <= set(TABLE_COLUMNS["COMPETITION_EDITIONS"])


def test_insert_sql_derives_dynamic_event_match_id_from_record():
    from python.extract.skillcorner.store import insert_sql
    sql = insert_sql("GI_DYNAMIC_EVENTS", ["LOAD_ID", "COMPETITION_EDITION_ID"])
    assert "(LOAD_ID, COMPETITION_EDITION_ID, MATCH_ID, REQUEST_PARAMS, RECORD)" in sql
    assert 'PARSE_JSON(RECORD_JSON):"match_id"::NUMBER' in sql
    assert "FROM CAFC_DB.SKILLCORNER_RAW.GI_DYNAMIC_EVENTS_LOAD_TMP" in sql


def test_insert_sql_plain_table():
    from python.extract.skillcorner.store import insert_sql
    sql = insert_sql("MATCHES", ["LOAD_ID"])
    assert sql == ("INSERT INTO CAFC_DB.SKILLCORNER_RAW.MATCHES (LOAD_ID, REQUEST_PARAMS, RECORD) "
                   "SELECT LOAD_ID, PARSE_JSON(REQUEST_PARAMS_JSON), PARSE_JSON(RECORD_JSON) "
                   "FROM CAFC_DB.SKILLCORNER_RAW.MATCHES_LOAD_TMP")


def test_build_load_frame_concatenates_parts_with_per_part_meta():
    from python.extract.skillcorner.store import build_load_frame
    df = build_load_frame([([{"a": 1}], _meta(gi_family="passes")),
                           ([{"a": 2}, {"a": 3}], _meta(gi_family="off_ball_runs")),
                           ([], _meta(gi_family="passing_options"))])
    assert list(df.GI_FAMILY) == ["passes", "off_ball_runs", "off_ball_runs"]


def test_dynamic_status_sql_treats_rows_in_events_table_as_loaded():
    from python.extract.skillcorner.store import DYNAMIC_STATUS_SQL
    assert "GI_DYNAMIC_EVENTS" in DYNAMIC_STATUS_SQL and "'loaded'" in DYNAMIC_STATUS_SQL


class _FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self._result = None

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=None):
        self.conn.executed.append((sql, params))
        if "MAX(RUN_ID)" in sql:
            self._result = (29001,)  # someone else's, higher-numbered run
        elif sql.lstrip().upper().startswith("SELECT RUN_ID"):
            inserted = next(p for s, p in self.conn.executed if s.lstrip().upper().startswith("INSERT"))
            assert params["notes"] == inserted["notes"]
            self._result = (28902,)

    def fetchone(self):
        return self._result

    def fetchall(self):
        return []


class _FakeConn:
    def __init__(self, name="c"):
        self.name = name
        self.executed = []
        self.closed = False

    def cursor(self):
        return _FakeCursor(self)

    def commit(self):
        pass

    def close(self):
        self.closed = True


def test_open_run_returns_its_own_row_not_max_run_id():
    # Snowflake identity values aren't ordered across sessions: MAX(RUN_ID)
    # returned another run's id (29001) when this run's row was 28902.
    from python.extract.skillcorner.store import SnowflakeStore
    store = SnowflakeStore(_FakeConn())
    assert store.open_run("test") == 28902
    assert not any("MAX(RUN_ID)" in s for s, _ in store.conn.executed)


def test_store_reconnects_before_session_token_expires():
    from python.extract.skillcorner.store import SnowflakeStore
    now = [0.0]
    made = []

    def factory():
        made.append(_FakeConn(f"c{len(made) + 1}"))
        return made[-1]

    first = _FakeConn("c0")
    store = SnowflakeStore(first, reconnect=factory, max_age_s=3 * 3600, clock=lambda: now[0])
    assert store.conn is first
    now[0] = 3 * 3600 - 1
    assert store.conn is first
    now[0] = 3 * 3600 + 1
    assert store.conn is made[0] and first.closed
    now[0] += 60
    assert store.conn is made[0] and len(made) == 1


def test_dynamic_status_counts_only_current_version_loads_as_loaded():
    from python.extract.skillcorner.store import SnowflakeStore
    store = SnowflakeStore(_FakeConn())
    store.dynamic_events_status()
    sql, params = store.conn.executed[-1]
    assert params == {"version": "3"}
    assert "DATA_VERSION = %(version)s" in sql
    assert "loaded_old_version" in sql
