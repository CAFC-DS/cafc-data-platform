"""Match-level player and squad KPIs for any league (GET /matches/{id}/player-kpis, /squad-kpis).

``fetch_rows`` is pure API work (safe in worker threads); ``replace_many``
swaps the given matches' rows in IMPECT_RAW.MATCH_PLAYER_KPIS / MATCH_SQUAD_KPIS.
Column names follow CHAMPIONSHIP_PLAYER_KPIS (SQUADSIDE is 'squadHome'/'squadAway'
there too) so staging can union the two tables.
"""
from __future__ import annotations

from typing import Any

import config
import impect_api as api
import pandas as pd
from snowflake.connector.pandas_tools import write_pandas

PLAYER_TABLE = "CAFC_DB.IMPECT_RAW.MATCH_PLAYER_KPIS"
SQUAD_TABLE = "CAFC_DB.IMPECT_RAW.MATCH_SQUAD_KPIS"
PLAYER_COLUMNS = ["MATCHID", "ITERATIONID", "COMPETITIONID", "SEASON", "SCHEDULEDDATE", "SQUADSIDE",
                  "SQUADID", "PLAYERID", "POSITION", "PLAYDURATION", "MATCHSHARE", "KPIID", "VALUE",
                  "INGESTION_RUN_ID"]
SQUAD_COLUMNS = ["MATCHID", "ITERATIONID", "SQUADSIDE", "SQUADID", "KPIID", "VALUE", "INGESTION_RUN_ID"]
SIDES = ("squadHome", "squadAway")


def _payload(response: Any) -> dict:
    data = (response or {}).get("data") if isinstance(response, dict) else None
    return data if isinstance(data, dict) else {}


def fetch_rows(match_id: int, iteration_id: int, competition_id: int | None, season: str | None,
               scheduled_date: str | None, run_id: int) -> tuple[list[dict], list[dict]]:
    """Fetch and flatten one match's KPIs. A player with no KPI values gives no rows
    (playing time for those players comes from MATCH_INFO line-ups)."""
    players_payload = _payload(api.get_match_player_kpis(match_id))
    squads_payload = _payload(api.get_match_squad_kpis(match_id))
    players: list[dict] = []
    for side in SIDES:
        squad = players_payload.get(side) or {}
        for player in squad.get("players") or []:
            for kpi in player.get("kpis") or []:
                players.append({
                    "MATCHID": match_id, "ITERATIONID": iteration_id, "COMPETITIONID": competition_id,
                    "SEASON": season, "SCHEDULEDDATE": scheduled_date, "SQUADSIDE": side,
                    "SQUADID": squad.get("id"), "PLAYERID": player.get("id"),
                    "POSITION": player.get("position"), "PLAYDURATION": player.get("playDuration"),
                    "MATCHSHARE": player.get("matchShare"), "KPIID": kpi.get("kpiId"),
                    "VALUE": kpi.get("value"), "INGESTION_RUN_ID": run_id,
                })
    squads: list[dict] = []
    for side in SIDES:
        squad = squads_payload.get(side) or {}
        for kpi in squad.get("kpis") or []:
            squads.append({
                "MATCHID": match_id, "ITERATIONID": iteration_id, "SQUADSIDE": side,
                "SQUADID": squad.get("id"), "KPIID": kpi.get("kpiId"), "VALUE": kpi.get("value"),
                "INGESTION_RUN_ID": run_id,
            })
    return players, squads


def _stage_name(table: str) -> str:
    return f"{table.rsplit('.', 1)[1]}_STAGE"


def _stage(conn, table: str, rows: list[dict]) -> None:
    """Land rows in a session TEMPORARY table shaped like ``table``."""
    columns = PLAYER_COLUMNS if table == PLAYER_TABLE else SQUAD_COLUMNS
    stage = f"{config.SNOWFLAKE_SCHEMA}.{_stage_name(table)}"
    with conn.cursor() as cur:
        cur.execute(f"CREATE OR REPLACE TEMPORARY TABLE {stage} AS "
                    f"SELECT {', '.join(columns)} FROM {table} WHERE 1 = 0")
    if not rows:
        return
    success, _, _, _ = write_pandas(
        conn=conn, df=pd.DataFrame(rows, columns=columns), table_name=_stage_name(table),
        database=config.SNOWFLAKE_DATABASE, schema=config.SNOWFLAKE_SCHEMA,
        overwrite=False, auto_create_table=False,
    )
    if not success:
        raise RuntimeError(f"write_pandas reported failure staging {table}")


def replace_many(player_rows: list[dict], squad_rows: list[dict], match_ids: list[int], conn) -> tuple[int, int]:
    """Replace ``match_ids``' rows in both KPI tables in one transaction.

    Staging (DDL + write_pandas) happens first because DDL ends any open
    transaction; the deletes and inserts then commit together.
    """
    if not match_ids:
        return 0, 0
    _stage(conn, PLAYER_TABLE, player_rows)
    _stage(conn, SQUAD_TABLE, squad_rows)
    params = {f"m{i}": int(m) for i, m in enumerate(match_ids)}
    in_list = ", ".join(f"%({k})s" for k in params)
    with conn.cursor() as cur:
        cur.execute("BEGIN")
        try:
            for table, columns in ((PLAYER_TABLE, PLAYER_COLUMNS), (SQUAD_TABLE, SQUAD_COLUMNS)):
                cols = ", ".join(columns)
                cur.execute(f"DELETE FROM {table} WHERE MATCHID IN ({in_list})", params)
                cur.execute(f"INSERT INTO {table} ({cols}) SELECT {cols} "
                            f"FROM {config.SNOWFLAKE_SCHEMA}.{_stage_name(table)}")
            cur.execute("COMMIT")
        except BaseException:
            cur.execute("ROLLBACK")
            raise
    return len(player_rows), len(squad_rows)
