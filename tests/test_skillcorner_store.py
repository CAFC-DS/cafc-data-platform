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
