"""Railway entrypoint for the impect-sync service: keep IMPECT data and the dbt layer current.

Stages, in order (docs/superpowers/specs/2026-12-09-impect-weekly-refresh-design.md):

  catalogue          ITERATIONS and COUNTRIES in full; works out the live in-scope iterations
  master             PLAYERS, SQUADS (and COACHES, STADIUMS on Sundays) per live iteration;
                     IMPECT player/squad merges to CORE.IMPECT_MERGE_REVIEW
  identity_players   link new IMPECT players to CAFC ids (skipped if it would mint too many)
  enqueue            MATCHES per live iteration, queue new/recalculated matches, plus
                     update/matchdata and delete/matches from IMPECT's feeds
  dbt_pre            dbt build of core_squads (the fixture matcher reads it)
  identity_fixtures  link new IMPECT fixtures to CAFC ids
  drain              queue workers: events, match info, KPIs, Championship set pieces
  season             Sundays only: squad season KPIs and squad ratings (player season
                     KPIs are built in dbt from match KPIs)
  dbt                dbt build --target prod --select source:impect+ tag:skillcorner+ --exclude "tag:reep tag:fmdb"

If catalogue or master fails, every later stage except drain is skipped (the
queue doesn't depend on them). Each stage writes its own CORE.INGESTION_RUNS
row ("impect-sync:<stage>"). Exit 0 when every stage that ran succeeded
(SKIPPED_GUARD counts as success), else 1.

  python railway_sync.py                       full run
  python railway_sync.py --stages enqueue,drain
  python railway_sync.py --dry-run             report what each stage would do; write nothing

Env (defaults in brackets): SYNC_SEASONS [26/27,2026,2027], SYNC_MAX_MINUTES [240],
IDENTITY_MAX_NEW_PLAYERS [300], DBT_PROJECT_DIR [/app/dbt], the BACKFILL_* worker
settings (see railway_backfill.py), SNOWFLAKE_*, IMPECT_USERNAME, IMPECT_PASSWORD.
"""
from __future__ import annotations

import argparse
import os
import sys
import tempfile
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import dbt_stage
import feeds
import impect_api as api
import master_data
import railway_backfill as rb
import snowflake_loader
import sync_queue
from snowflake_loader import flatten_id_mappings, json_to_dataframe

STAGES = ["catalogue", "master", "identity_players", "enqueue", "dbt_pre",
          "identity_fixtures", "drain", "season", "dbt"]
GATE_STAGES = {"catalogue", "master"}   # if either fails, only drain still runs
INDEPENDENT = {"drain"}
OK_STATUSES = {"SUCCESS", "SKIPPED_GUARD", "APPLIED"}
QUERY_TAG = "project=cafc-data-platform;job=impect-sync"
ROOT = Path(__file__).resolve().parents[3]


def _env_int(name: str, default: int) -> int:
    return int(os.environ.get(name) or default)


class _BaseContext:
    """What stages share: the clock, flags and the in-scope iterations found by catalogue."""

    def __init__(self, now: datetime, dry_run: bool) -> None:
        self.now = now
        self.dry_run = dry_run
        self.seasons = {s.strip() for s in (os.environ.get("SYNC_SEASONS") or "26/27,2026,2027").split(",") if s.strip()}
        self.max_minutes = _env_int("SYNC_MAX_MINUTES", 240)
        self.max_new_players = _env_int("IDENTITY_MAX_NEW_PLAYERS", 300)
        self.weekly = now.astimezone(timezone.utc).weekday() == 6   # Sunday
        self.iterations: list[dict] | None = None
        self.budget = None
        self._conn = None

    def conn(self):
        if self._conn is None or self._conn.is_closed():
            self._conn = snowflake_loader.get_connection()
        return self._conn

    def live_iterations(self) -> list[dict]:
        if self.iterations is None:   # a run without the catalogue stage (--stages)
            self.iterations = master_data.in_scope_iterations((api.get_iterations() or {}).get("data") or [],
                                                              self.seasons)
        return self.iterations

    def close(self) -> None:
        if self._conn is not None and not self._conn.is_closed():
            self._conn.close()


class _Context(_BaseContext):
    def __init__(self, now: datetime, dry_run: bool) -> None:
        super().__init__(now, dry_run)
        os.environ.setdefault("SNOWFLAKE_QUERY_TAG", QUERY_TAG)
        self.budget = rb._Budget(None, self.max_minutes)   # the drain stops claiming at this deadline


# --- run rows -------------------------------------------------------------------------

def _open_stage_run(ctx: _BaseContext, name: str) -> int | None:
    if ctx.dry_run:
        return None
    token = f"impect-sync:{name} {uuid.uuid4()}"
    with ctx.conn().cursor() as cur:
        cur.execute("INSERT INTO CAFC_DB.CORE.INGESTION_RUNS (SOURCE_SYSTEM, TRIGGERED_BY, NOTES) "
                    "VALUES ('IMPECT', %(by)s, %(token)s)", {"by": f"impect-sync:{name}", "token": token})
        cur.execute("SELECT RUN_ID FROM CAFC_DB.CORE.INGESTION_RUNS WHERE NOTES = %(token)s", {"token": token})
        return int(cur.fetchone()[0])


def _close_stage_run(ctx: _BaseContext, run_id: int | None, status: str, notes: str) -> None:
    if run_id is None:
        return
    with ctx.conn().cursor() as cur:
        cur.execute("UPDATE CAFC_DB.CORE.INGESTION_RUNS SET STATUS = %(status)s, FINISHED_AT = CURRENT_TIMESTAMP(), "
                    "NOTES = %(notes)s WHERE RUN_ID = %(rid)s",
                    {"status": status, "notes": notes[:4000], "rid": run_id})


# --- stages: each returns (status, notes) -----------------------------------------------

def stage_catalogue(ctx: _BaseContext, run_id: int | None = None) -> tuple[str, str]:
    if ctx.dry_run:
        return "SUCCESS", f"dry run: {len(ctx.live_iterations())} live iterations for {sorted(ctx.seasons)}"
    ctx.iterations = master_data.refresh_catalogue(ctx.conn(), ctx.seasons, run_id)
    return "SUCCESS", f"{len(ctx.iterations)} live iterations"


def stage_master(ctx: _BaseContext, run_id: int | None = None) -> tuple[str, str]:
    iterations = ctx.live_iterations()
    if ctx.dry_run:
        return "SUCCESS", f"dry run: would refresh {'4' if ctx.weekly else '2'} tables for {len(iterations)} iterations"
    out = master_data.refresh_master(ctx.conn(), iterations, run_id, weekly=ctx.weekly, now=ctx.now)
    return ("FAILED" if out["failed"] else "SUCCESS"), str(out)


def stage_identity_players(ctx: _BaseContext, run_id: int | None = None) -> tuple[str, str]:
    import identity_stage
    if ctx.dry_run:
        from python.identity import matcher
        return "SUCCESS", f"dry run: {matcher.run(source_system='IMPECT', dry_run=True)}"
    status, counts = identity_stage.run_player_identity(run_id, ctx.max_new_players)
    return status, str(counts)


def stage_enqueue(ctx: _BaseContext, run_id: int | None = None) -> tuple[str, str]:
    conn = ctx.conn()
    iterations = ctx.live_iterations()
    state = sync_queue.queue_state(conn, [int(it["id"]) for it in iterations])
    items, failed, match_frames, ok_ids = [], [], [], []
    for it in iterations:
        try:
            matches = (api.get_matches(int(it["id"])) or {}).get("data") or []
        except Exception as exc:
            print(f"  enqueue: matches for iteration {it['id']} failed: {exc}", flush=True)
            if not master_data.is_refused(exc):   # an iteration IMPECT won't serve is out of scope
                failed.append(int(it["id"]))
            continue
        items.extend(sync_queue.live_candidates(matches, it, state))
        if matches:   # an empty answer never deletes the iteration's existing MATCHES rows
            ok_ids.append(int(it["id"]))
            match_frames.append(json_to_dataframe({"data": matches}))
    live_ids = {i["match_id"] for i in items}

    # Matches outside the live iterations that IMPECT recalculated (update/matchdata).
    since, full_scan = feeds.read_since(conn, "update/matchdata", ctx.now)
    feed_ids = [] if full_scan else [int(r["id"]) for r in feeds.fetch("update", "matchdata", since)]
    feed_items = [i for i in sync_queue.queued_items(conn, [m for m in feed_ids if m not in live_ids])
                  if i["match_id"] not in state]
    del_since, del_full = feeds.read_since(conn, "delete/matches", ctx.now)
    deletes = feeds.fetch("delete", "matches", del_since if not del_full else ctx.now - timedelta(days=29))
    summary = (f"live candidates={len(items)} feed candidates={len(feed_items)} deletes={len(deletes)} "
               f"iterations ok={len(ok_ids)} failed={failed}")
    if ctx.dry_run:
        return "SUCCESS", "dry run: " + summary

    if match_frames:
        import pandas as pd
        master_data.replace_iteration_rows(conn, "MATCHES", ok_ids,
                                           flatten_id_mappings(pd.concat(match_frames, ignore_index=True)),
                                           key="ITERATIONID")
    live = sync_queue.enqueue(conn, items, "feed", ctx.seasons)
    old = sync_queue.enqueue(conn, feed_items, "feed", ctx.seasons)
    removed = sync_queue.apply_match_deletes(conn, deletes, run_id)
    feeds.advance(conn, "update/matchdata", ctx.now)
    feeds.advance(conn, "delete/matches", ctx.now)
    return ("FAILED" if failed else "SUCCESS"), f"{summary}; live={live} feed={old} removed={removed}"


def _dbt(ctx: _BaseContext, select: str) -> tuple[str, str]:
    if ctx.dry_run:
        return "SUCCESS", f"dry run: would run dbt build --select {select}"
    project = Path(os.environ.get("DBT_PROJECT_DIR") or ROOT / "dbt")
    with tempfile.TemporaryDirectory() as profiles_dir:
        dbt_stage.write_profiles(Path(profiles_dir) / "profiles.yml", os.environ)
        result = dbt_stage.run_dbt(select, project, Path(profiles_dir))
    print(result.log_tail, flush=True)
    if result.summary():
        print(f"[dbt] {result.summary()}", flush=True)
    notes = (f"model_errors={result.model_errors} models_skipped={result.models_skipped} "
             f"test_failures={result.test_failures}\n{result.summary()}\n{result.log_tail[-3000:]}")
    return ("SUCCESS" if result.ok else "FAILED"), notes


def stage_dbt_pre(ctx: _BaseContext, run_id: int | None = None) -> tuple[str, str]:
    return _dbt(ctx, dbt_stage.PRE_SELECT)


def stage_identity_fixtures(ctx: _BaseContext, run_id: int | None = None) -> tuple[str, str]:
    import identity_stage
    if ctx.dry_run:
        from python.identity import fixture_matcher
        return "SUCCESS", f"dry run: {fixture_matcher.run(dry_run=True)}"
    return "SUCCESS", str(identity_stage.run_fixture_identity(run_id))


def stage_drain(ctx: _BaseContext, run_id: int | None = None) -> tuple[str, str]:
    cfg = rb._Settings()
    with ctx.conn().cursor() as cur:
        cur.execute(f"SELECT DISTINCT ITERATION_ID FROM {sync_queue.QUEUE_TABLE} "
                    "WHERE STATUS IN ('PENDING', 'FAILED')")
        scope = sorted(int(r[0]) for r in cur.fetchall())
    if not scope:
        return "SUCCESS", "queue empty"
    if ctx.dry_run:
        return "SUCCESS", f"dry run: {len(scope)} iterations, {rb.scope_counts(scope, cfg.max_attempts)}"
    rb._prefetch_token()
    outcome = rb._run_scope("[drain]", scope, cfg, ctx.budget, QUERY_TAG, [])
    return ("FAILED" if outcome == "stalled" else "SUCCESS"), f"drain {outcome}"


def stage_season(ctx: _BaseContext, run_id: int | None = None) -> tuple[str, str]:
    import season_data
    iterations = ctx.live_iterations()
    if ctx.dry_run:
        return "SUCCESS", f"dry run: would refresh season data for {len(iterations)} iterations"
    out = season_data.refresh_season(ctx.conn(), iterations, run_id)
    return ("FAILED" if out["failed_iterations"] else "SUCCESS"), str(out)


def stage_dbt(ctx: _BaseContext, run_id: int | None = None) -> tuple[str, str]:
    return _dbt(ctx, dbt_stage.MAIN_SELECT)


STAGE_FUNCS = {
    "catalogue": stage_catalogue, "master": stage_master, "identity_players": stage_identity_players,
    "enqueue": stage_enqueue, "dbt_pre": stage_dbt_pre, "identity_fixtures": stage_identity_fixtures,
    "drain": stage_drain, "season": stage_season, "dbt": stage_dbt,
}


def main(argv: list[str] | None = None, now: datetime | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--stages", help=f"comma-separated subset of: {','.join(STAGES)}")
    parser.add_argument("--dry-run", action="store_true", help="report what each stage would do; write nothing")
    args = parser.parse_args(argv)
    selected = [s.strip() for s in args.stages.split(",")] if args.stages else list(STAGES)
    unknown = [s for s in selected if s not in STAGES]
    if unknown:
        parser.error(f"unknown stage(s): {', '.join(unknown)}")

    ctx = _Context(now or datetime.now(timezone.utc), args.dry_run)
    if not args.stages and not ctx.weekly:
        selected = [s for s in selected if s != "season"]
    results: dict[str, str] = {}
    try:
        for name in [s for s in STAGES if s in selected]:
            if name not in INDEPENDENT and any(results.get(g) == "FAILED" for g in GATE_STAGES):
                print(f"[{name}] skipped: catalogue or master failed", flush=True)
                continue
            print(f"[{name}] start", flush=True)
            run_id = None
            try:
                run_id = _open_stage_run(ctx, name)
                status, notes = STAGE_FUNCS[name](ctx, run_id)
            except Exception as exc:   # noqa: BLE001 — one stage failing mustn't stop the rest
                status, notes = "FAILED", f"{type(exc).__name__}: {exc}"
            results[name] = status
            print(f"[{name}] {status}: {notes[:2000]}", flush=True)
            try:
                _close_stage_run(ctx, run_id, status, notes)
            except Exception as exc:   # noqa: BLE001
                print(f"[{name}] could not close its run row: {exc}", flush=True)
    finally:
        ctx.close()
    failed = [n for n, s in results.items() if s not in OK_STATUSES]
    print(f"impect-sync finished: {results}" + (f"; failed: {failed}" if failed else ""), flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
