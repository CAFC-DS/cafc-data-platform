"""Snowflake side of the SkillCorner sync: append loads, read prior state,
and log ingestion runs. Tables are defined in
snowflake/ddl/20261208_skillcorner_raw_v2.sql.

Rows go in via a temporary table holding RECORD / REQUEST_PARAMS as JSON
text, then one INSERT ... SELECT PARSE_JSON(...) into the real table, so a
load lands in a single statement (all of it or none of it).
"""
from __future__ import annotations

import json
from typing import Iterable, Optional

import pandas as pd
from snowflake.connector.pandas_tools import write_pandas

SCHEMA = "CAFC_DB.SKILLCORNER_RAW"
COMMON = ["LOAD_ID", "INGESTION_RUN_ID", "COMPETITION_EDITION_ID", "DATA_VERSION", "WATERMARK_HASH"]
TABLE_COLUMNS = {
    "PHYSICAL_PLAYER_MATCH": COMMON,
    "GI_PLAYER_MATCH": COMMON + ["GI_FAMILY"],
    "GI_DYNAMIC_EVENTS": COMMON + ["MATCH_ID"],
    "MATCHES": COMMON,
    "COMPETITION_EDITIONS": COMMON + ["PHYSICAL_LICENSED", "GI_LICENSED"],
    "DATA_COLLECTIONS": COMMON,
}
WATERMARK_TABLES = {"physical": "PHYSICAL_PLAYER_MATCH", "gi": "GI_PLAYER_MATCH"}


def build_frame(rows: list[dict], meta: dict) -> pd.DataFrame:
    """One DataFrame row per record: RECORD_JSON, REQUEST_PARAMS_JSON, and
    every other meta key upper-cased as a column."""
    if not rows:
        return pd.DataFrame()
    scalars = {k.upper(): v for k, v in meta.items() if k != "request_params"}
    params_json = json.dumps(meta.get("request_params") or {}, sort_keys=True)
    return pd.DataFrame([
        {**scalars, "REQUEST_PARAMS_JSON": params_json, "RECORD_JSON": json.dumps(r)}
        for r in rows
    ])


def insert_sql(table: str, present: list[str]) -> str:
    """INSERT ... SELECT from the load's temp table. For GI_DYNAMIC_EVENTS with
    no MATCH_ID column (batched loads span several matches), MATCH_ID comes
    from each event's own match_id field."""
    cols, exprs = list(present), list(present)
    if table == "GI_DYNAMIC_EVENTS" and "MATCH_ID" not in present:
        cols.append("MATCH_ID")
        exprs.append('PARSE_JSON(RECORD_JSON):"match_id"::NUMBER')
    return (f"INSERT INTO {SCHEMA}.{table} ({', '.join(cols)}, REQUEST_PARAMS, RECORD) "
            f"SELECT {', '.join(exprs)}, PARSE_JSON(REQUEST_PARAMS_JSON), PARSE_JSON(RECORD_JSON) "
            f"FROM {SCHEMA}.{table}_LOAD_TMP")


class SnowflakeStore:
    def __init__(self, conn):
        self.conn = conn

    def insert_load(self, table: str, rows: list[dict], meta: dict) -> int:
        df = build_frame(rows, meta)
        if df.empty:
            return 0
        cols = TABLE_COLUMNS[table]
        df = df[[c for c in cols if c in df.columns] + ["REQUEST_PARAMS_JSON", "RECORD_JSON"]]
        tmp = f"{table}_LOAD_TMP"
        ok, _, _, _ = write_pandas(self.conn, df, tmp, database="CAFC_DB", schema="SKILLCORNER_RAW",
                                   auto_create_table=True, overwrite=True, table_type="temporary")
        if not ok:
            raise RuntimeError(f"write_pandas failed staging {table}")
        present = [c for c in cols if c in df.columns]
        with self.conn.cursor() as cur:
            cur.execute(insert_sql(table, present))
            n = cur.rowcount
        self.conn.commit()
        return n

    def last_watermarks(self, dataset: str) -> dict[int, str]:
        table = WATERMARK_TABLES[dataset]
        with self.conn.cursor() as cur:
            cur.execute(
                f"SELECT COMPETITION_EDITION_ID, WATERMARK_HASH FROM {SCHEMA}.{table} "
                f"QUALIFY ROW_NUMBER() OVER (PARTITION BY COMPETITION_EDITION_ID "
                f"ORDER BY LOADED_AT DESC, LOAD_ID DESC) = 1"
            )
            return {int(e): h for e, h in cur.fetchall()}

    def dynamic_events_status(self) -> dict[int, str]:
        """Latest dynamic-events outcome per match ('loaded' or 'http_<code>')."""
        with self.conn.cursor() as cur:
            cur.execute(
                f"SELECT MATCH_ID, STATUS FROM {SCHEMA}.DYNAMIC_EVENTS_STATUS "
                f"QUALIFY ROW_NUMBER() OVER (PARTITION BY MATCH_ID ORDER BY CHECKED_AT DESC) = 1"
            )
            return {int(m): st for m, st in cur.fetchall()}

    def record_dynamic_status(self, rows: Iterable[tuple]) -> None:
        """rows: (match_id, competition_edition_id, status, row_count, ingestion_run_id)."""
        rows = list(rows)
        if not rows:
            return
        with self.conn.cursor() as cur:
            cur.executemany(
                f"INSERT INTO {SCHEMA}.DYNAMIC_EVENTS_STATUS "
                f"(MATCH_ID, COMPETITION_EDITION_ID, STATUS, ROW_COUNT, INGESTION_RUN_ID) "
                f"VALUES (%s, %s, %s, %s, %s)", rows)
        self.conn.commit()

    def open_run(self, triggered_by: str) -> int:
        with self.conn.cursor() as cur:
            cur.execute(
                "INSERT INTO CAFC_DB.CORE.INGESTION_RUNS (SOURCE_SYSTEM, TRIGGERED_BY, NOTES) "
                "VALUES (%(src)s, %(by)s, %(notes)s)",
                {"src": "SKILLCORNER", "by": triggered_by, "notes": "skillcorner sync run"},
            )
            cur.execute("SELECT MAX(RUN_ID) FROM CAFC_DB.CORE.INGESTION_RUNS")
            run_id = int(cur.fetchone()[0])
        self.conn.commit()
        return run_id

    def close_run(self, run_id: int, status: str, notes: str = "") -> None:
        with self.conn.cursor() as cur:
            cur.execute(
                "UPDATE CAFC_DB.CORE.INGESTION_RUNS SET STATUS = %(s)s, FINISHED_AT = CURRENT_TIMESTAMP(), "
                "NOTES = %(n)s WHERE RUN_ID = %(r)s",
                {"s": status, "n": notes[:4000], "r": run_id},
            )
        self.conn.commit()


def connect(conn: Optional[object] = None) -> SnowflakeStore:
    if conn is None:
        from python import _snowflake
        _snowflake.load_env()
        conn = _snowflake.get_connection(schema="SKILLCORNER_RAW")
    return SnowflakeStore(conn)
