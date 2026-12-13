"""Weekly season data for live iterations: season-average squad KPIs and squad ratings.

Player season KPIs are NOT downloaded. core_player_iteration_kpis builds them in
dbt from the match-level player KPIs the drain already loads (sum over matches
divided by match share, which reproduces IMPECT's season values), so the old
per-squad player-kpis calls (~3,000 a run, and the memory that OOM-killed the
13 Dec 2026 run) are gone. IMPECT_RAW.ITERATION_PLAYER_KPIS keeps its existing
rows as frozen history for iterations we have no match data for.

Each iteration is fetched in full and then written before the next is fetched,
so memory stays at one iteration. An iteration with any failed call is skipped
(its existing rows stay) rather than half-written; an iteration that returns no
squad KPIs is skipped too. Rows are replaced per iteration
(master_data.replace_iteration_rows), never truncated. KPI_GLOSSARY is a curated
table built elsewhere and isn't touched.
"""
from __future__ import annotations

import impect_api as api
import master_data
import pandas as pd

SQUAD_COLUMNS = ["ITERATION_ID", "SQUAD_ID", "MATCHES", "KPI_ID", "VALUE"]
RATING_COLUMNS = ["ITERATION_ID", "RATING_DATE", "SQUAD_ID", "VALUE", "INGESTION_RUN_ID"]
COLUMNS = {"ITERATION_SQUAD_KPIS": SQUAD_COLUMNS, "SQUAD_RATINGS": RATING_COLUMNS}


def _data(response) -> list | dict:
    return (response or {}).get("data") or [] if isinstance(response, dict) else []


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
    return {"ITERATION_SQUAD_KPIS": _squad_rows(iteration_id), "SQUAD_RATINGS": _rating_rows(iteration_id, run_id)}


def refresh_season(conn, iterations: list[dict], run_id: int) -> dict:
    rows = {table: 0 for table in COLUMNS}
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
        if not fetched["ITERATION_SQUAD_KPIS"]:   # nothing back: keep the existing rows
            continue
        for table, data in fetched.items():
            rows[table] += master_data.replace_iteration_rows(
                conn, table, [iteration_id], pd.DataFrame(data, columns=COLUMNS[table]))
    return {"rows": rows, "failed_iterations": failed}
