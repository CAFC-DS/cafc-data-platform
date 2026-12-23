"""Snowflake side of the SkillCorner sync: append loads, read prior state,
and log ingestion runs. Tables are defined in
snowflake/ddl/20261208_skillcorner_raw_v2.sql.

Rows go in via a temporary table holding RECORD / REQUEST_PARAMS as JSON
text, then one INSERT ... SELECT PARSE_JSON(...) into the real table, so a
load lands in a single statement (all of it or none of it).
"""
from __future__ import annotations

import json
import time
import uuid
from typing import Iterable, Optional

import pandas as pd
from snowflake.connector.pandas_tools import write_pandas

from .fetch import DYNAMIC_EVENTS_PARAMS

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


def build_load_frame(parts: list[tuple[list[dict], dict]]) -> pd.DataFrame:
    """Concatenate several (rows, meta) parts, each with its own meta, so they
    land in one INSERT (e.g. a season's five GI families)."""
    frames = [build_frame(rows, meta) for rows, meta in parts if rows]
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


# Latest outcome per match. A match with rows in GI_DYNAMIC_EVENTS counts as
# loaded even without a status row (insert succeeded, status write failed), so
# it is never fetched and appended twice.
# A match counts as 'loaded' only if GI_DYNAMIC_EVENTS holds it at the current
# data version. A 'loaded' status row can't prove its version (rows before
# 2026-12-09 were version 2), so it reads as 'loaded_old_version' and is re-pulled.
DYNAMIC_STATUS_SQL = f"""
SELECT MATCH_ID, STATUS FROM (
    SELECT MATCH_ID,
           IFF(STATUS = 'loaded', 'loaded_old_version', STATUS) AS STATUS,
           CHECKED_AT
    FROM {SCHEMA}.DYNAMIC_EVENTS_STATUS
    UNION ALL
    SELECT DISTINCT MATCH_ID, 'loaded', '9999-12-31'::TIMESTAMP_NTZ FROM {SCHEMA}.GI_DYNAMIC_EVENTS
    WHERE DATA_VERSION = %(version)s
)
QUALIFY ROW_NUMBER() OVER (PARTITION BY MATCH_ID ORDER BY CHECKED_AT DESC) = 1
"""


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


# Snowflake session tokens die ~4h into a connection even with
# client_session_keep_alive (the 2026-12-08 backfill stopped loading at 3h56m),
# so a long run swaps in a fresh connection well before that.
MAX_CONNECTION_AGE_S = 3 * 3600


class SnowflakeStore:
    def __init__(self, conn, reconnect=None, max_age_s: float = MAX_CONNECTION_AGE_S, clock=time.monotonic):
        self._conn = conn
        self._reconnect = reconnect
        self._max_age_s = max_age_s
        self._clock = clock
        self._opened_at = clock()

    @property
    def conn(self):
        if self._reconnect and self._clock() - self._opened_at > self._max_age_s:
            try:
                self._conn.close()
            except Exception:  # noqa: BLE001 - an expired session may refuse to close
                pass
            self._conn = self._reconnect()
            self._opened_at = self._clock()
        return self._conn

    def insert_load(self, table: str, rows: list[dict], meta: dict) -> int:
        return self.insert_load_many(table, [(rows, meta)])

    def insert_load_many(self, table: str, parts: list[tuple[list[dict], dict]]) -> int:
        """All parts land in one INSERT statement: all of them or none."""
        df = build_load_frame(parts)
        if df.empty:
            return 0
        cols = TABLE_COLUMNS[table]
        present = [c for c in cols if c in df.columns]
        df = df[present + ["REQUEST_PARAMS_JSON", "RECORD_JSON"]]
        ok, _, _, _ = write_pandas(self.conn, df, f"{table}_LOAD_TMP", database="CAFC_DB",
                                   schema="SKILLCORNER_RAW", auto_create_table=True, overwrite=True,
                                   table_type="temporary")
        if not ok:
            raise RuntimeError(f"write_pandas failed staging {table}")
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
            cur.execute(DYNAMIC_STATUS_SQL, {"version": DYNAMIC_EVENTS_PARAMS["data_version"]})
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
        # Identity values aren't ordered across sessions, so MAX(RUN_ID) can be
        # another run's row; find ours by a token only this insert carries.
        notes = f"skillcorner sync run {uuid.uuid4()}"
        with self.conn.cursor() as cur:
            cur.execute(
                "INSERT INTO CAFC_DB.CORE.INGESTION_RUNS (SOURCE_SYSTEM, TRIGGERED_BY, NOTES) "
                "VALUES (%(src)s, %(by)s, %(notes)s)",
                {"src": "SKILLCORNER", "by": triggered_by, "notes": notes},
            )
            cur.execute("SELECT RUN_ID FROM CAFC_DB.CORE.INGESTION_RUNS WHERE NOTES = %(notes)s",
                        {"notes": notes})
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
        def factory():
            return _snowflake.get_connection(schema="SKILLCORNER_RAW")
        return SnowflakeStore(factory(), reconnect=factory)
    return SnowflakeStore(conn)
