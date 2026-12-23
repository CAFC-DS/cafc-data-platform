"""SkillCorner -> CAFC_DB.SKILLCORNER_RAW sync: one entry point for the
historical backfill and the weekly loader.

Each run:
  1. discovers the men's seasons the account is licensed for (physical
     and/or game intelligence) and logs them to COMPETITION_EDITIONS;
  2. per season, stores MATCHES and DATA_COLLECTIONS, then pulls physical and
     the five GI families when the season is in progress, new, or SkillCorner
     has reprocessed it (watermark changed). A season's GI families are all
     fetched before any is inserted, so a failure never leaves half a season;
  3. fetches dynamic events for closed matches in GI seasons not yet seen
     (403/404 are recorded and skipped from then on unless --retry-missing;
     400 "quality standard not met" is retried while the match is under 30
     days old, since SkillCorner may reprocess it).

A failure in one season/dataset is recorded and the run carries on; the run
then ends PARTIAL and the process exits 1 so a scheduled job shows red.

    python -m python.extract.skillcorner.sync --dry-run
    python -m python.extract.skillcorner.sync --editions 1683
    python -m python.extract.skillcorner.sync --full      # backfill: ignore watermarks
"""
from __future__ import annotations

import argparse
import sys
import uuid
from collections import Counter
from datetime import date
from typing import Optional

from . import fetch
from .client import SkillCornerError, redact
from .editions import dataset_watermark, discover, needs_pull, season_state, watermark_hash

NO_DATA_STATUSES = {400, 403, 404}
# 400 = "Data does not meet the quality standard" (live 2026-12-08); SkillCorner
# can fix that on reprocessing, so recent 400s are retried each run.
QUALITY_RETRY_DAYS = 30
MAX_CONSECUTIVE_DYNAMIC_FAILURES = 5


def _should_fetch(status: Optional[str], match_day: Optional[date], retry_missing: bool, today: date) -> bool:
    if status is None:
        return True
    if status == "loaded":
        return False
    if status == "loaded_old_version":
        return True
    if retry_missing:
        return True
    return status == "http_400" and match_day is not None and (today - match_day).days <= QUALITY_RETRY_DAYS


def _safe(exc: Exception, token: str) -> str:
    return redact(f"{type(exc).__name__}: {exc}", token)[:500]


def run(client, store, editions: Optional[list[int]] = None, full: bool = False,
        dynamic_events: bool = True, retry_missing: bool = False, dry_run: bool = False,
        triggered_by: str = "sync.py", dynamic_batch: int = 10) -> dict:
    token = getattr(client, "token", "")
    rows = Counter()
    failed: list[tuple] = []
    plan: list[dict] = []
    summary = {"editions_pulled": 0, "rows": rows, "skipped": 0, "failed": failed, "plan": plan,
               "dynamic_matches_loaded": 0, "dynamic_matches_no_data": 0}

    eds = discover(client)
    if editions:
        wanted = set(editions)
        eds = [e for e in eds if e.id in wanted]

    last = {"physical": store.last_watermarks("physical"), "gi": store.last_watermarks("gi")}
    run_id = None if dry_run else store.open_run(triggered_by)

    try:
        def meta(eid, load_id=None, **extra):
            return {"load_id": load_id or str(uuid.uuid4()), "ingestion_run_id": run_id,
                    "competition_edition_id": eid, "data_version": extra.pop("data_version", None),
                    "request_params": redact(extra.pop("request_params", {}), token),
                    "watermark_hash": extra.pop("watermark_hash", None), **extra}

        def insert(table, data, eid, load_id=None, **extra):
            rows[table] += store.insert_load(table, data, meta(eid, load_id, **extra))

        dynamic_candidates: list[tuple[int, int, Optional[date]]] = []
        for ed in eds:
            try:
                matches = fetch.fetch_matches(client, ed.id)
                dc = fetch.fetch_data_collections(client, ed.id)
            except Exception as exc:  # noqa: BLE001 - one season must not stop the run
                failed.append((ed.id, "matches", _safe(exc, token)))
                continue
            state, wm = season_state(matches), watermark_hash(dc)
            wm_physical = dataset_watermark(dc, fetch.PHYSICAL_PARAMS["data_version"])
            wm_gi = dataset_watermark(dc, fetch.GI_BASE_PARAMS["data_version"])
            do_physical = ed.physical and needs_pull(state, wm_physical, last["physical"].get(ed.id), full)
            do_gi = ed.gi and needs_pull(state, wm_gi, last["gi"].get(ed.id), full)
            plan.append({"edition": ed.id, "name": ed.name, "state": state,
                         "physical": do_physical, "gi": do_gi})
            if ed.gi:
                dynamic_candidates += [
                    (m["id"], ed.id, date.fromisoformat(m["date_time"][:10]) if m.get("date_time") else None)
                    for m in matches if m.get("status") == "closed"]
            if dry_run:
                continue
            try:
                insert("COMPETITION_EDITIONS", [ed.raw or {"id": ed.id}], ed.id,
                       physical_licensed=ed.physical, gi_licensed=ed.gi)
                insert("MATCHES", matches, ed.id, request_params={"competition_edition": ed.id})
                insert("DATA_COLLECTIONS", [dc] if not isinstance(dc, list) else dc, ed.id, watermark_hash=wm)
            except Exception as exc:  # noqa: BLE001
                failed.append((ed.id, "metadata", _safe(exc, token)))
                continue
            if not (do_physical or do_gi):
                summary["skipped"] += 1
            if do_physical:
                try:
                    data, params = fetch.fetch_physical(client, ed.id)
                    insert("PHYSICAL_PLAYER_MATCH", data, ed.id, data_version=params["data_version"],
                           request_params=params, watermark_hash=wm_physical)
                except Exception as exc:  # noqa: BLE001
                    failed.append((ed.id, "physical", _safe(exc, token)))
            if do_gi:
                try:
                    pulled = {fam: fetch.fetch_gi(client, ed.id, fam) for fam in fetch.GI_FAMILIES}
                    load_id = str(uuid.uuid4())
                    # One INSERT for all five families: a failure leaves none of
                    # them, so the watermark can't mark a half-loaded season done.
                    rows["GI_PLAYER_MATCH"] += store.insert_load_many("GI_PLAYER_MATCH", [
                        (data, meta(ed.id, load_id, gi_family=fam, data_version=params["data_version"],
                                    request_params=params, watermark_hash=wm_gi))
                        for fam, (data, params) in pulled.items()])
                except Exception as exc:  # noqa: BLE001
                    failed.append((ed.id, "gi", _safe(exc, token)))
            if do_physical or do_gi:
                summary["editions_pulled"] += 1

        if dynamic_events and not dry_run:
            known = store.dynamic_events_status()
            today = date.today()
            buffer: list[tuple[int, int, list[dict]]] = []

            def flush() -> bool:
                if not buffer:
                    return True
                eid = buffer[0][1]
                try:
                    insert("GI_DYNAMIC_EVENTS", [e for _, _, evs in buffer for e in evs], eid,
                           data_version=fetch.DYNAMIC_EVENTS_PARAMS["data_version"],
                           request_params={**fetch.DYNAMIC_EVENTS_PARAMS,
                                           "match_ids": [m for m, _, _ in buffer]})
                except Exception as exc:  # noqa: BLE001
                    failed.append((eid, "dynamic_events", _safe(exc, token)))
                    buffer.clear()
                    return False
                try:
                    store.record_dynamic_status([(m, e, "loaded", len(evs), run_id) for m, e, evs in buffer])
                except Exception as exc:  # noqa: BLE001 - rows are in; next run sees them as loaded
                    failed.append((eid, "dynamic_events", _safe(exc, token)))
                    buffer.clear()
                    return False
                summary["dynamic_matches_loaded"] += len(buffer)
                buffer.clear()
                return True

            consecutive_failures = 0
            for match_id, eid, match_day in dynamic_candidates:
                if not _should_fetch(known.get(match_id), match_day, retry_missing, today):
                    continue
                if buffer and (buffer[0][1] != eid or len(buffer) >= dynamic_batch) and not flush():
                    break
                try:
                    events = fetch.fetch_dynamic_events(client, match_id)
                except Exception as exc:  # noqa: BLE001
                    if isinstance(exc, SkillCornerError) and exc.status in NO_DATA_STATUSES:
                        try:
                            store.record_dynamic_status([(match_id, eid, f"http_{exc.status}", 0, run_id)])
                        except Exception as store_exc:  # noqa: BLE001
                            failed.append((eid, "dynamic_events", _safe(store_exc, token)))
                            break
                        summary["dynamic_matches_no_data"] += 1
                        continue
                    # Transient/unknown: no status row, so it is retried next run;
                    # keep going so one bad match can't starve every match after it.
                    failed.append((eid, "dynamic_events", f"match {match_id}: {_safe(exc, token)}"))
                    consecutive_failures += 1
                    if consecutive_failures >= MAX_CONSECUTIVE_DYNAMIC_FAILURES:
                        break
                    continue
                consecutive_failures = 0
                buffer.append((match_id, eid, events))
            flush()
    except BaseException as exc:
        if not dry_run:
            store.close_run(run_id, "FAILED", f"aborted: {_safe(exc, token)} failed={failed}")
        raise

    if not dry_run:
        status = "SUCCESS" if not failed else "PARTIAL"
        notes = (f"pulled={summary['editions_pulled']} skipped={summary['skipped']} rows={dict(rows)} "
                 f"dyn_loaded={summary['dynamic_matches_loaded']} dyn_no_data={summary['dynamic_matches_no_data']} "
                 f"failed={failed}")
        store.close_run(run_id, status, notes)
    return summary


def _parse_args(argv=None):
    p = argparse.ArgumentParser(description="SkillCorner -> Snowflake sync (backfill + weekly).")
    p.add_argument("--editions", type=lambda s: [int(x) for x in s.split(",")], default=None,
                   help="Comma-separated competition edition ids (default: every licensed men's season).")
    p.add_argument("--full", action="store_true", help="Ignore watermarks and pull every season (backfill).")
    p.add_argument("--no-dynamic-events", action="store_true", help="Skip the per-match dynamic events step.")
    p.add_argument("--retry-missing", action="store_true",
                   help="Re-request matches whose dynamic events previously returned 400/403/404.")
    p.add_argument("--dry-run", action="store_true", help="Show what would be pulled; write nothing.")
    p.add_argument("--triggered-by", default="sync.py")
    return p.parse_args(argv)


def main(argv=None) -> int:
    from . import config
    from .client import Client
    from .store import connect

    args = _parse_args(argv)
    client = Client(config.SKILLCORNER_API_KEY, config.SKILLCORNER_BASE_URL)
    store = connect()
    try:
        summary = run(client, store, editions=args.editions, full=args.full,
                      dynamic_events=not args.no_dynamic_events, retry_missing=args.retry_missing,
                      dry_run=args.dry_run, triggered_by=args.triggered_by)
    finally:
        store.conn.close()
    for row in summary["plan"]:
        print(f"{row['edition']:>6} {row['name'][:45]:45} {row['state']:12} "
              f"physical={'pull' if row['physical'] else '-':4} gi={'pull' if row['gi'] else '-'}")
    print({k: (dict(v) if isinstance(v, Counter) else v) for k, v in summary.items() if k != "plan"})
    return 1 if summary["failed"] else 0


if __name__ == "__main__":
    sys.exit(main())
