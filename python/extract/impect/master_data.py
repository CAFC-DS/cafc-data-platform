"""Catalogue and master data for the impect-sync service.

ITERATIONS and COUNTRIES are replaced in full; PLAYERS, SQUADS, COACHES and
STADIUMS are replaced per iteration for the in-scope (men's adult, live
season) iterations, leaving every other iteration's rows alone. Replacement
is DELETE + INSERT in one transaction, so table grants and columns survive
(unlike write_pandas overwrite). IMPECT player/squad merges and deletes go to
CORE.IMPECT_MERGE_REVIEW for a person to action; nothing in CORE is changed.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import json

import config
import feeds
import impect_api as api
import pandas as pd
from snowflake.connector.pandas_tools import write_pandas
from snowflake_loader import flatten_id_mappings, json_to_dataframe

RAW = "CAFC_DB.IMPECT_RAW"
REVIEW_TABLE = "CAFC_DB.CORE.IMPECT_MERGE_REVIEW"
STAGE_SCHEMA = "IMPECT_RAW"
DAILY_TABLES = (("PLAYERS", "get_players"), ("SQUADS", "get_squads"))
WEEKLY_TABLES = (("COACHES", "get_coaches"), ("STADIUMS", "get_stadiums"))
REVIEW_FEEDS = (("players", "PLAYER"), ("squads", "SQUAD"))
VARIANT_TYPES = {"VARIANT", "ARRAY", "OBJECT"}


def _nested(row: dict, key: str) -> Any:
    value: Any = row
    for part in key.split("."):
        value = value.get(part) if isinstance(value, dict) else None
    return value if value is not None else row.get(key)


def in_scope_iterations(iterations: list[dict], seasons: set[str]) -> list[dict]:
    """Men's adult iterations in ``seasons``."""
    out = []
    for it in iterations:
        gender = str(_nested(it, "competition.gender") or "").upper()
        age = str(_nested(it, "competition.ageGroup") or "").upper()
        if "FEMALE" in gender or "WOMEN" in gender or age == "YOUTH":
            continue
        if it.get("season") in seasons:
            out.append(it)
    return out


def _table_columns(conn, table: str) -> list[tuple[str, str]]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT COLUMN_NAME, DATA_TYPE FROM CAFC_DB.INFORMATION_SCHEMA.COLUMNS "
            "WHERE TABLE_SCHEMA = 'IMPECT_RAW' AND TABLE_NAME = %(t)s ORDER BY ORDINAL_POSITION",
            {"t": table},
        )
        return [(row[0], row[1] if len(row) > 1 else "TEXT") for row in cur.fetchall()]


def _write_stage(conn, stage: str, df: pd.DataFrame) -> None:
    success, _, _, output = write_pandas(
        conn=conn, df=df, table_name=stage, database=config.SNOWFLAKE_DATABASE, schema=STAGE_SCHEMA,
        overwrite=False, auto_create_table=False,
    )
    if not success:
        raise RuntimeError(f"write_pandas failed staging {stage}: {output}")


def _replace(conn, table: str, where: str, df: pd.DataFrame) -> int:
    if df is None or df.empty:
        return 0
    df = df.copy()
    df.columns = [str(c).upper() for c in df.columns]
    columns = [(name, dtype) for name, dtype in _table_columns(conn, table) if name in df.columns]
    if not columns:
        raise RuntimeError(f"{RAW}.{table}: no columns in common with the API payload")
    names = [name for name, _ in columns]
    variant = {name for name, dtype in columns if dtype.upper() in VARIANT_TYPES}
    df = df[names]
    for name in variant:  # lists/objects travel as JSON text and are parsed on insert
        df[name] = df[name].map(lambda v: None if v is None or (isinstance(v, float) and pd.isna(v)) else json.dumps(v))
    quoted = [f'"{name}"' for name in names]
    stage = f"{table}_SYNC_STAGE"
    stage_cols = ", ".join(f'"{n}"::VARCHAR AS "{n}"' if n in variant else f'"{n}"' for n in names)
    select_cols = ", ".join(f'PARSE_JSON("{n}")' if n in variant else f'"{n}"' for n in names)
    with conn.cursor() as cur:
        cur.execute(f"CREATE OR REPLACE TEMPORARY TABLE {STAGE_SCHEMA}.{stage} AS "
                    f"SELECT {stage_cols} FROM {RAW}.{table} WHERE 1 = 0")
    _write_stage(conn, stage, df)
    with conn.cursor() as cur:
        cur.execute("BEGIN")
        try:
            cur.execute(f"DELETE FROM {RAW}.{table}{where}")
            cur.execute(f"INSERT INTO {RAW}.{table} ({', '.join(quoted)}) "
                        f"SELECT {select_cols} FROM {STAGE_SCHEMA}.{stage}")
            cur.execute("COMMIT")
        except BaseException:
            cur.execute("ROLLBACK")
            raise
    return len(df)


def replace_iteration_rows(conn, table: str, iteration_ids: list[int], df: pd.DataFrame,
                           key: str = "ITERATION_ID") -> int:
    """Swap ``iteration_ids``' rows of IMPECT_RAW.<table> for ``df`` in one transaction.
    ``key`` is the table's iteration column (ITERATIONID for MATCHES). API fields the
    table doesn't have are dropped (the table's columns are kept)."""
    if not iteration_ids or df is None or df.empty:
        return 0
    ids = ", ".join(str(int(i)) for i in sorted(iteration_ids))
    return _replace(conn, table, f" WHERE {key} IN ({ids})", df)


def replace_all_rows(conn, table: str, df: pd.DataFrame) -> int:
    return _replace(conn, table, "", df)


def refresh_catalogue(conn, seasons: set[str], run_id: int) -> list[dict]:
    """Replace ITERATIONS and COUNTRIES in full; return the in-scope iterations.
    A deleted iteration disappears with the full replace, so delete/iterations isn't needed."""
    iterations = (api.get_iterations() or {}).get("data") or []
    if not iterations:
        raise RuntimeError("IMPECT returned no iterations; refusing to empty ITERATIONS")
    replace_all_rows(conn, "ITERATIONS", flatten_id_mappings(json_to_dataframe({"data": iterations})))
    countries = json_to_dataframe(api.get_countries() or {})
    if not countries.empty:
        replace_all_rows(conn, "COUNTRIES", countries)
    return in_scope_iterations(iterations, seasons)


def is_refused(exc: Exception) -> bool:
    """IMPECT's 403 for an iteration this account may not read: out of scope, not a failure."""
    text = str(exc)
    return "403" in text and "not allowed" in text.lower()


def _pull(table: str, getter: str, iterations: list[dict]) -> tuple[pd.DataFrame, list[int], list[int], list[int]]:
    """Fetch ``table`` for each iteration. Returns (rows, iterations to replace, failed, refused).
    An iteration that answers with no rows isn't replaced, so its existing rows stay."""
    frames, ok, failed, refused = [], [], [], []
    for it in iterations:
        iteration_id = int(it["id"])
        try:
            df = json_to_dataframe(getattr(api, getter)(iteration_id) or {})
        except Exception as exc:
            print(f"  {table}: iteration {iteration_id} failed: {exc}")
            (refused if is_refused(exc) else failed).append(iteration_id)
            continue
        if not df.empty:
            ok.append(iteration_id)
            df["ITERATION_ID"] = iteration_id
            frames.append(df)
    combined = flatten_id_mappings(pd.concat(frames, ignore_index=True)) if frames else pd.DataFrame()
    return combined, ok, failed, refused


def _record_merges(conn, run_id: int, now: datetime) -> int:
    written = 0
    for feed_name, entity in REVIEW_FEEDS:
        feed = f"delete/{feed_name}"
        since, full_scan = feeds.read_since(conn, feed, now)
        if full_scan:  # IMPECT keeps ~30 days; take all of it
            since = now - timedelta(days=29)
        for row in feeds.fetch("delete", feed_name, since):
            with conn.cursor() as cur:
                cur.execute(
                    f"INSERT INTO {REVIEW_TABLE} (ENTITY, SOURCE_ID, MERGED_ID, CHANGE_TYPE, INGESTION_RUN_ID) "
                    "SELECT %(entity)s, %(source_id)s, %(merged_id)s, %(change_type)s, %(run_id)s "
                    f"WHERE NOT EXISTS (SELECT 1 FROM {REVIEW_TABLE} WHERE ENTITY = %(entity)s "
                    "AND SOURCE_ID = %(source_id)s AND CHANGE_TYPE = %(change_type)s)",
                    {"entity": entity, "source_id": int(row["id"]),
                     "merged_id": int(row["mergedId"]) if row.get("mergedId") else None,
                     "change_type": str(row.get("type") or "DELETED").upper(), "run_id": run_id},
                )
            written += 1
        feeds.advance(conn, feed, now)
    return written


def refresh_master(conn, iterations: list[dict], run_id: int, weekly: bool,
                   now: datetime | None = None) -> dict:
    """Per-iteration replace of PLAYERS and SQUADS (plus COACHES and STADIUMS when ``weekly``),
    then record IMPECT player/squad merges for review."""
    now = now or datetime.now(timezone.utc)
    tables = DAILY_TABLES + (WEEKLY_TABLES if weekly else ())
    rows: dict[str, int] = {}
    failed: dict[str, list[int]] = {}
    refused: dict[str, list[int]] = {}
    for table, getter in tables:
        df, ok, bad, no_access = _pull(table, getter, iterations)
        if bad:
            failed[table] = bad
        if no_access:
            refused[table] = no_access
        rows[table] = replace_iteration_rows(conn, table, ok, df)
    return {"rows": rows, "failed": failed, "refused": refused,
            "merge_review": _record_merges(conn, run_id, now)}
