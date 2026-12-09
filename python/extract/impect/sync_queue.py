"""Feed-driven additions to the IMPECT match queue (CORE.IMPECT_EVENT_BACKFILL_QUEUE).

``enqueue`` adds or re-queues matches with a REASON and a PRIORITY (1 runs
first); ``apply_match_deletes`` removes matches IMPECT deleted or merged away.
Workers claim ``ORDER BY PRIORITY, SCHEDULED_AT DESC`` (see
backfill_historical_match_events._claim_batch).
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import config
import pandas as pd
from snowflake.connector.pandas_tools import write_pandas

QUEUE_TABLE = "CAFC_DB.CORE.IMPECT_EVENT_BACKFILL_QUEUE"
STAGE_SCHEMA = "IMPECT_RAW"   # the Railway role may create temporary objects only here
STAGE_TABLE = "IMPECT_SYNC_QUEUE_STAGE"
CHAMPIONSHIP_ID = 41
# Leagues data-scoring scores besides the Championship (design: queue priority 2).
# Ids from IMPECT_RAW.ITERATIONS "COMPETITION.ID", checked 2026-12-09.
SCORED_COMPETITION_IDS = frozenset({
    8,    # Premier League
    133,  # League One
    35,   # Scottish Premiership
    2,    # 1. Bundesliga
    3,    # Ligue 1
    9,    # LaLiga
    19,   # Serie A
})
# Every raw table keyed by match, with its match id column.
MATCH_TABLES = (
    ("CAFC_DB.IMPECT_RAW.EVENTS", "MATCH_ID"),
    ("CAFC_DB.IMPECT_RAW.MATCH_INFO", "MATCH_ID"),
    ("CAFC_DB.IMPECT_RAW.MATCH_PLAYER_KPIS", "MATCHID"),
    ("CAFC_DB.IMPECT_RAW.MATCH_SQUAD_KPIS", "MATCHID"),
    ("CAFC_DB.IMPECT_RAW.SET_PIECES", "MATCH_ID"),
)


def priority(competition_id: int | None, season: str | None, reason: str, live_seasons: set[str]) -> int:
    """1 Championship live season, 2 scored league live season, 3 other live season, 4 the rest.
    Recalc re-downloads are always 4."""
    if reason == "recalc" or season not in live_seasons:
        return 4
    if competition_id == CHAMPIONSHIP_ID:
        return 1
    if competition_id in SCORED_COMPETITION_IDS:
        return 2
    return 3


def _stage(conn, rows: list[dict[str, Any]]) -> None:
    with conn.cursor() as cur:
        cur.execute(f"USE SCHEMA {config.SNOWFLAKE_DATABASE}.{STAGE_SCHEMA}")
        cur.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {STAGE_TABLE} ("
            "MATCH_ID NUMBER, ITERATION_ID NUMBER, COMPETITION_ID NUMBER, COMPETITION_NAME VARCHAR, "
            "SEASON VARCHAR, SCHEDULED_AT TIMESTAMP_NTZ, REASON VARCHAR, PRIORITY NUMBER)"
        )
    df = pd.DataFrame(rows)
    # Naive UTC: tz-aware datetimes land in TIMESTAMP_NTZ as garbage (see _stage_and_merge).
    df["SCHEDULED_AT"] = pd.to_datetime(df["SCHEDULED_AT"], utc=True, errors="coerce").dt.tz_localize(None)
    success, _, _, output = write_pandas(
        conn=conn, df=df, table_name=STAGE_TABLE, database=config.SNOWFLAKE_DATABASE,
        schema=STAGE_SCHEMA, overwrite=False, auto_create_table=False, use_logical_type=True,
    )
    if not success:
        raise RuntimeError(f"Could not stage queue rows: {output}")


def enqueue(conn, items: list[dict], reason: str, live_seasons: set[str]) -> dict[str, int]:
    """Add new matches as PENDING; send finished ones (SUCCESS, NO_EVENT_DATA, FAILED)
    back to PENDING. RUNNING and DELETED rows are left alone."""
    if not items:
        return {"inserted": 0, "requeued": 0}
    rows = [{
        "MATCH_ID": int(i["match_id"]), "ITERATION_ID": int(i["iteration_id"]),
        "COMPETITION_ID": i.get("competition_id"), "COMPETITION_NAME": i.get("competition_name"),
        "SEASON": i.get("season"), "SCHEDULED_AT": i.get("scheduled_at"), "REASON": reason,
        "PRIORITY": priority(i.get("competition_id"), i.get("season"), reason, live_seasons),
    } for i in items]
    _stage(conn, rows)
    with conn.cursor() as cur:
        cur.execute(
            f"""
            MERGE INTO {QUEUE_TABLE} t
            USING {STAGE_TABLE} s ON t.MATCH_ID = s.MATCH_ID
            WHEN MATCHED AND t.STATUS IN ('SUCCESS', 'NO_EVENT_DATA', 'FAILED') THEN UPDATE SET
              STATUS='PENDING', ATTEMPT_COUNT=0, NEXT_ATTEMPT_AT=NULL, REASON=s.REASON,
              PRIORITY=LEAST(COALESCE(t.PRIORITY, 4), s.PRIORITY), COMPETITION_ID=s.COMPETITION_ID,
              ITERATION_ID=s.ITERATION_ID, SEASON=s.SEASON,
              SCHEDULED_AT=COALESCE(s.SCHEDULED_AT, t.SCHEDULED_AT), UPDATED_AT=CURRENT_TIMESTAMP()
            WHEN MATCHED AND t.STATUS = 'PENDING' THEN UPDATE SET
              PRIORITY=LEAST(COALESCE(t.PRIORITY, 4), s.PRIORITY), COMPETITION_ID=s.COMPETITION_ID,
              UPDATED_AT=CURRENT_TIMESTAMP()
            WHEN NOT MATCHED THEN INSERT (
              MATCH_ID, ITERATION_ID, COMPETITION_ID, COMPETITION_NAME, SEASON, SCHEDULED_AT,
              STATUS, REASON, PRIORITY
            ) VALUES (
              s.MATCH_ID, s.ITERATION_ID, s.COMPETITION_ID, s.COMPETITION_NAME, s.SEASON, s.SCHEDULED_AT,
              'PENDING', s.REASON, s.PRIORITY
            )
            """
        )
        inserted, updated = (cur.fetchone() or (0, 0))[:2]
    conn.commit()
    return {"inserted": int(inserted or 0), "requeued": int(updated or 0)}


def apply_match_deletes(conn, deletes: list[dict], run_id: int) -> int:
    """Remove matches IMPECT deleted or merged away from every raw match table and
    mark their queue rows DELETED (never claimable). A merge's surviving match
    arrives through update/matchdata, which the same stage enqueues."""
    done = 0
    for row in deletes:
        match_id = int(row["id"])
        with conn.cursor() as cur:
            cur.execute("BEGIN")
            try:
                for table, column in MATCH_TABLES:
                    cur.execute(f"DELETE FROM {table} WHERE {column} = %(match_id)s", {"match_id": match_id})
                cur.execute(
                    f"UPDATE {QUEUE_TABLE} SET STATUS='DELETED', CLAIMED_BY=NULL, CLAIMED_AT=NULL, "
                    "LAST_ERROR=%(why)s, INGESTION_RUN_ID=%(run_id)s, UPDATED_AT=CURRENT_TIMESTAMP() "
                    "WHERE MATCH_ID = %(match_id)s",
                    {"match_id": match_id, "run_id": run_id,
                     "why": f"IMPECT {row.get('type') or 'DELETED'}"
                            + (f" into {row['mergedId']}" if row.get("mergedId") else "")},
                )
                cur.execute("COMMIT")
            except BaseException:
                cur.execute("ROLLBACK")
                raise
        done += 1
    return done


def _ts(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    try:
        return _ts(datetime.fromisoformat(str(value).replace("Z", "+00:00")))
    except ValueError:
        return None


def live_candidates(api_matches: list[dict], iteration: dict, queue_state: dict[int, tuple]) -> list[dict]:
    """Matches of one live iteration that need (re)loading.

    ``queue_state`` maps match id to (STATUS, COMPLETED_AT as naive UTC). A match
    IMPECT marks available is queued when we have no row for it, or when IMPECT
    recalculated it after our last attempt (loaded, no data, or failed). A FAILED
    row otherwise keeps its own retry budget in the queue.
    Rows already PENDING, RUNNING or DELETED are left alone.
    """
    competition = iteration.get("competition") or {}
    items = []
    for match in api_matches:
        if not match.get("available"):
            continue
        status, completed_at = queue_state.get(int(match["id"]), (None, None))
        if status in ("PENDING", "RUNNING", "DELETED"):
            continue
        if status in ("SUCCESS", "NO_EVENT_DATA", "FAILED"):   # only if IMPECT recalculated it since
            calculated, loaded = _ts(match.get("lastCalculationDate")), _ts(completed_at)
            if calculated is None or loaded is None or calculated <= loaded:
                continue
        items.append({"match_id": int(match["id"]), "iteration_id": int(iteration["id"]),
                      "competition_id": competition.get("id"), "competition_name": competition.get("name"),
                      "season": iteration.get("season"), "scheduled_at": match.get("scheduledDate")})
    return items


def queue_state(conn, iteration_ids: list[int]) -> dict[int, tuple]:
    """{match id: (STATUS, COMPLETED_AT in UTC)} for the given iterations' queue rows."""
    if not iteration_ids:
        return {}
    ids = ", ".join(str(int(i)) for i in iteration_ids)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT MATCH_ID, STATUS, CONVERT_TIMEZONE('UTC', COMPLETED_AT::TIMESTAMP_LTZ)::TIMESTAMP_NTZ "
            f"FROM {QUEUE_TABLE} WHERE ITERATION_ID IN ({ids})"
        )
        return {int(mid): (status, done) for mid, status, done in cur.fetchall()}


def queued_items(conn, match_ids: list[int]) -> list[dict]:
    """Queue rows for ``match_ids`` as enqueue items (feed ids outside the live scan)."""
    if not match_ids:
        return []
    ids = ", ".join(str(int(i)) for i in sorted(set(match_ids)))
    with conn.cursor() as cur:
        cur.execute(
            "SELECT MATCH_ID, ITERATION_ID, COMPETITION_ID, COMPETITION_NAME, SEASON "
            f"FROM {QUEUE_TABLE} WHERE MATCH_ID IN ({ids}) AND STATUS IN ('SUCCESS', 'NO_EVENT_DATA', 'FAILED')"
        )
        return [{"match_id": int(mid), "iteration_id": int(iid), "competition_id": cid, "competition_name": name,
                 "season": season, "scheduled_at": None} for mid, iid, cid, name, season in cur.fetchall()]
