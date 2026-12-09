"""One-off: requeue matches IMPECT recalculated after we loaded them (the Nov 2026 recalc).

IMPECT's feeds only go back ~30 days, so this compares each match's
lastCalculationDate (GET /iterations/{id}/matches) with when our queue row
last finished, for every iteration in the five-season men's plan. Stale
matches are queued with REASON='recalc' (priority 4: after live seasons).
Matches we've never loaded are left to the backfill.

  python requeue_recalculated.py            report counts per season; write nothing
  python requeue_recalculated.py --apply    queue them
"""
from __future__ import annotations

import argparse
import collections
import os
import sys
from datetime import datetime

import backfill_plan
import impect_api as api
import sync_queue
from snowflake_loader import get_connection

PLAN = os.path.join(os.path.dirname(os.path.abspath(__file__)), "backfill_plans", "five_seasons_men.json")
LIVE_SEASONS = {"26/27", "2026", "2027"}


def plan_iteration_ids(plan: dict) -> list[int]:
    return sorted({int(i) for stage in backfill_plan.select_stages(plan) for i in stage["iteration_ids"]})


def stale_matches(api_matches: list[dict], loaded_at: dict[int, datetime]) -> list[int]:
    """Ids of available matches we loaded before IMPECT last calculated them."""
    out = []
    for match in api_matches:
        mid = int(match["id"])
        if not match.get("available") or mid not in loaded_at:
            continue
        calculated, loaded = sync_queue._ts(match.get("lastCalculationDate")), sync_queue._ts(loaded_at[mid])
        if calculated and loaded and calculated > loaded:
            out.append(mid)
    return out


def _loaded(conn, iteration_id: int) -> tuple[dict[int, datetime], dict]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT MATCH_ID, CONVERT_TIMEZONE('UTC', COMPLETED_AT::TIMESTAMP_LTZ)::TIMESTAMP_NTZ, "
            f"COMPETITION_ID, COMPETITION_NAME, SEASON FROM {sync_queue.QUEUE_TABLE} "
            "WHERE ITERATION_ID = %(iid)s AND STATUS = 'SUCCESS'", {"iid": iteration_id})
        rows = cur.fetchall()
    return ({int(r[0]): r[1] for r in rows},
            {"competition_id": rows[0][2], "competition_name": rows[0][3], "season": rows[0][4]} if rows else {})


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--apply", action="store_true", help="queue the stale matches (default: report only)")
    args = parser.parse_args(argv)
    conn = get_connection()
    by_season: collections.Counter = collections.Counter()
    items: list[dict] = []
    try:
        for iteration_id in plan_iteration_ids(backfill_plan.load_plan(PLAN)):
            loaded, meta = _loaded(conn, iteration_id)
            if not loaded or meta.get("season") in LIVE_SEASONS:   # live seasons: the sync's live scan
                continue
            matches = (api.get_matches(iteration_id) or {}).get("data") or []
            for mid in stale_matches(matches, loaded):
                items.append({"match_id": mid, "iteration_id": iteration_id, "scheduled_at": None, **meta})
                by_season[meta.get("season")] += 1
        for season, n in sorted(by_season.items(), key=lambda kv: str(kv[0]), reverse=True):
            print(f"  {season}: {n}")
        print(f"stale matches: {len(items)}")
        if args.apply:
            print(f"queued: {sync_queue.enqueue(conn, items, 'recalc', LIVE_SEASONS)}")
        else:
            print("report only; rerun with --apply to queue them")
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
