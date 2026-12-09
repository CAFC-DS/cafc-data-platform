"""Weekly season data for live iterations: season-average player and squad KPIs and squad ratings.

Each in-scope iteration is fetched in full first; an iteration with any failed
call is skipped (its existing rows stay) rather than half-written. Successful
iterations' rows are then replaced per iteration (master_data.replace_iteration_rows),
never truncated. KPI_GLOSSARY is a curated table built elsewhere and isn't touched.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

import impect_api as api
import master_data
import pandas as pd

PLAYER_COLUMNS = ["ITERATION_ID", "SQUAD_ID", "PLAYER_ID", "POSITION", "PLAY_DURATION", "MATCH_SHARE", "KPI_ID", "VALUE"]
SQUAD_COLUMNS = ["ITERATION_ID", "SQUAD_ID", "MATCHES", "KPI_ID", "VALUE"]
RATING_COLUMNS = ["ITERATION_ID", "RATING_DATE", "SQUAD_ID", "VALUE", "INGESTION_RUN_ID"]
SQUAD_WORKERS = 4


def _data(response) -> list | dict:
    return (response or {}).get("data") or [] if isinstance(response, dict) else []


def _player_rows(iteration_id: int, squad_id: int) -> list[dict]:
    rows = []
    for player in _data(api.get_iteration_player_kpis(iteration_id, squad_id)):
        for kpi in player.get("kpis") or []:
            rows.append({"ITERATION_ID": iteration_id, "SQUAD_ID": squad_id, "PLAYER_ID": player.get("playerId"),
                         "POSITION": player.get("position"), "PLAY_DURATION": player.get("playDuration"),
                         "MATCH_SHARE": player.get("matchShare"), "KPI_ID": kpi.get("kpiId"),
                         "VALUE": kpi.get("value")})
    return rows


def _squad_rows(iteration_id: int) -> list[dict]:
    return [{"ITERATION_ID": iteration_id, "SQUAD_ID": squad.get("squadId"), "MATCHES": squad.get("matches"),
             "KPI_ID": kpi.get("kpiId"), "VALUE": kpi.get("value")}
            for squad in _data(api.get_iteration_squad_kpis(iteration_id)) for kpi in squad.get("kpis") or []]


def _rating_rows(iteration_id: int, run_id: int) -> list[dict]:
    payload = _data(api.get_squad_ratings(iteration_id))
    entries = payload.get("squadRatingsEntries", []) if isinstance(payload, dict) else []
    return [{"ITERATION_ID": iteration_id, "RATING_DATE": entry.get("date"), "SQUAD_ID": r.get("squadId"),
             "VALUE": r.get("value"), "INGESTION_RUN_ID": run_id}
            for entry in entries for r in entry.get("squadRatings") or []]


def _fetch_iteration(iteration_id: int, run_id: int) -> dict[str, list[dict]]:
    squad_ids = [int(s["id"]) for s in _data(api.get_squads(iteration_id))]
    with ThreadPoolExecutor(max_workers=SQUAD_WORKERS) as pool:
        players = [row for rows in pool.map(lambda sid: _player_rows(iteration_id, sid), squad_ids) for row in rows]
    return {"ITERATION_PLAYER_KPIS": players, "ITERATION_SQUAD_KPIS": _squad_rows(iteration_id),
            "SQUAD_RATINGS": _rating_rows(iteration_id, run_id)}


def refresh_season(conn, iterations: list[dict], run_id: int) -> dict:
    collected = {"ITERATION_PLAYER_KPIS": [], "ITERATION_SQUAD_KPIS": [], "SQUAD_RATINGS": []}
    ok: list[int] = []
    failed: list[int] = []
    for it in iterations:
        iteration_id = int(it["id"])
        try:
            fetched = _fetch_iteration(iteration_id, run_id)
        except Exception as exc:
            print(f"  season: iteration {iteration_id} failed: {exc}")
            if not master_data.is_refused(exc):
                failed.append(iteration_id)
            continue
        if not fetched["ITERATION_PLAYER_KPIS"]:   # nothing back: keep the existing rows
            continue
        ok.append(iteration_id)
        for table, rows in fetched.items():
            collected[table].extend(rows)
    columns = {"ITERATION_PLAYER_KPIS": PLAYER_COLUMNS, "ITERATION_SQUAD_KPIS": SQUAD_COLUMNS,
               "SQUAD_RATINGS": RATING_COLUMNS}
    rows = {table: 0 for table in collected}
    if not ok:
        return {"rows": rows, "failed_iterations": failed}
    for table, data in collected.items():
        rows[table] = master_data.replace_iteration_rows(conn, table, ok, pd.DataFrame(data, columns=columns[table]))
    return {"rows": rows, "failed_iterations": failed}
