"""fmdb-sync: weekly FMDB Pro + Reep + Wikimedia photos load, identity links, dbt.

Stages run in order; each opens its own CORE.INGESTION_RUNS row (found again by a
uuid token in NOTES) and closes it SUCCESS / FAILED / SKIPPED_GUARD. One stage
failing doesn't stop the rest, except: a failed `players` skips `identity`, and
`dbt` runs only if some load stage committed. `reep`, `photos` and `kits` gate
nothing. Exit 1 if any stage failed.

    python -m python.extract.fmdb.railway_sync [--stages a,b] [--dry-run] [--full]

Env: FMDB_API_KEY, SNOWFLAKE_* (PEM in SNOWFLAKE_PRIVATE_KEY on Railway),
FMDB_RAW_SCHEMA (default FMDB_RAW), FMDB_KITS_MAX_PER_RUN (3000),
FMDB_IDENTITY_MAX_NEW_LINKS (2000), FMDB_MIN_ROW_RATIO (0.9, read by the store guard).
"""
from __future__ import annotations

import argparse
import os
import sys
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path

from python.dbt_runner import run_dbt, write_profiles
from python.extract.fmdb.client import FmdbClient, redact
from python.extract.fmdb.entities import ENTITIES
from python.extract.fmdb.stages import load_api_meta, load_entity, load_kits
from python.extract.reep.load import run as reep_run
from python.extract.wikimedia.photos import run as photos_run
from python.identity import fmdb_linker

STAGES = ["reep", "photos", "reference", "clubs", "kits", "persons", "players",
          "history", "appearances", "identity", "dbt"]
STAGE_ENTITIES = {
    "reference": ["coverage", "continents", "regions", "countries", "nations",
                  "nation_competitions", "nation_player_appearances", "club_competitions",
                  "formations", "stadiums", "officials"],
    "clubs": ["clubs"],
    "persons": ["persons"],
    "players": ["players"],
    "history": ["historical_values"],
    "appearances": ["player_appearances"],
}
# A SUCCESS in any of these means raw changed, so dbt is worth running.
COMMITTING = set(STAGE_ENTITIES) | {"reep", "photos"}
SOURCES = {"reep": "REEP", "photos": "WIKIMEDIA"}
OK_STATUSES = {"SUCCESS", "SKIPPED_GUARD", "APPLIED"}
DBT_SELECT = "source:fmdb+ source:reep+ source:wikimedia+"
DBT_VARS = {"reep_enabled": True, "fmdb_enabled": True}
QUERY_TAG = "dbt:prod:railway-fmdb-sync"
ROOT = Path(__file__).resolve().parents[3]


def _env_int(name: str, default: int) -> int:
    return int(os.environ.get(name) or default)


def _connect():
    from python import _snowflake
    return _snowflake.get_connection()


class _Context:
    def __init__(self, now: datetime, dry_run: bool, full: bool) -> None:
        self.now = now
        self.dry_run = dry_run
        self.full = full
        self.key = os.environ.get("FMDB_API_KEY") or ""
        self.schema = (os.environ.get("FMDB_RAW_SCHEMA") or "FMDB_RAW").upper()
        self.kits_max = _env_int("FMDB_KITS_MAX_PER_RUN", 3000)
        self.max_new_links = _env_int("FMDB_IDENTITY_MAX_NEW_LINKS", 2000)
        self._client = None
        self._conn = None
        self._api_version: str | None = None

    def client(self):
        if self._client is None:
            if not self.key:
                raise RuntimeError("FMDB_API_KEY is not set")
            self._client = FmdbClient(self.key)
        return self._client

    def conn(self):
        if self._conn is None or self._conn.is_closed():
            self._conn = _connect()
        return self._conn

    def api_version(self) -> str:
        if self._api_version is None:
            self._api_version = str(self.client().get("status").get("apiVersion") or "")
        return self._api_version

    def safe(self, text: str) -> str:
        return redact(text, self.key)

    def close(self) -> None:
        if self._conn is not None and not self._conn.is_closed():
            self._conn.close()


# --- run rows -------------------------------------------------------------------------

def _open_stage_run(ctx: _Context, name: str) -> int | None:
    if ctx.dry_run:
        return None
    token = f"fmdb-sync:{name} {uuid.uuid4()}"
    with ctx.conn().cursor() as cur:
        cur.execute("INSERT INTO CAFC_DB.CORE.INGESTION_RUNS (SOURCE_SYSTEM, TRIGGERED_BY, NOTES) "
                    "VALUES (%(src)s, %(by)s, %(token)s)",
                    {"src": SOURCES.get(name, "FMDB"), "by": f"fmdb-sync:{name}", "token": token})
        cur.execute("SELECT RUN_ID FROM CAFC_DB.CORE.INGESTION_RUNS WHERE NOTES = %(token)s",
                    {"token": token})
        return int(cur.fetchone()[0])


def _close_stage_run(ctx: _Context, run_id: int | None, status: str, notes: str) -> None:
    if run_id is None:
        return
    with ctx.conn().cursor() as cur:
        cur.execute("UPDATE CAFC_DB.CORE.INGESTION_RUNS SET STATUS = %(status)s, "
                    "FINISHED_AT = CURRENT_TIMESTAMP(), NOTES = %(notes)s WHERE RUN_ID = %(rid)s",
                    {"status": status, "notes": ctx.safe(notes)[:4000], "rid": run_id})


# --- stages: each returns (status, notes) -----------------------------------------------

def _load_entities(ctx: _Context, names: list[str], run_id: int | None) -> tuple[str, str]:
    parts, failed = [], []
    for name in names:
        try:
            r = load_entity(ctx.client(), ctx.conn(), ctx.schema, ENTITIES[name], run_id=run_id or 0,
                            api_version=ctx.api_version() if not ctx.dry_run else "",
                            dry_run=ctx.dry_run, full_history=ctx.full, today=ctx.now.date())
            parts.append(f"{name}: fetched={r.rows_fetched} new={r.rows_new_version}")
        except Exception as exc:  # noqa: BLE001 — one entity failing mustn't stop the stage
            failed.append(name)
            parts.append(f"{name}: FAILED {type(exc).__name__}: {exc}")
    return ("FAILED" if failed else "SUCCESS"), "; ".join(parts)


def stage_reep(ctx, run_id):
    out = reep_run(conn=ctx.conn(), run_id=run_id, dry_run=ctx.dry_run)
    return "SUCCESS", str(out)


def stage_photos(ctx, run_id):
    out = photos_run(conn=ctx.conn(), run_id=run_id, dry_run=ctx.dry_run)
    return "SUCCESS", str(out)


def stage_reference(ctx, run_id):
    if not ctx.dry_run:
        ctx._api_version = load_api_meta(ctx.client(), ctx.conn(), ctx.schema)
    return _load_entities(ctx, STAGE_ENTITIES["reference"], run_id)


def stage_kits(ctx, run_id):
    n = load_kits(ctx.client(), ctx.conn(), ctx.schema, run_id=run_id or 0,
                  max_per_run=ctx.kits_max, dry_run=ctx.dry_run)
    return "SUCCESS", f"kits: {n}{' (dry run)' if ctx.dry_run else ''}"


def stage_identity(ctx, run_id):
    out = fmdb_linker.run(conn=ctx.conn(), dry_run=ctx.dry_run, run_id=run_id,
                          max_new=ctx.max_new_links)
    status = out.get("status")
    if status in ("APPLIED", "SKIPPED_GUARD"):
        return status, str(out)
    return "SUCCESS", str(out)   # DRY_RUN


def stage_dbt(ctx, run_id):
    if ctx.dry_run:
        return "SUCCESS", f"dry run: would run dbt build --select {DBT_SELECT}"
    project = Path(os.environ.get("DBT_PROJECT_DIR") or ROOT / "dbt")
    with tempfile.TemporaryDirectory() as profiles_dir:
        write_profiles(Path(profiles_dir) / "profiles.yml", os.environ, QUERY_TAG)
        result = run_dbt(DBT_SELECT, project, Path(profiles_dir), exclude=None, vars=DBT_VARS)
    print(result.log_tail, flush=True)
    notes = (f"model_errors={result.model_errors} models_skipped={result.models_skipped} "
             f"test_failures={result.test_failures}\n{result.log_tail[-3800:]}")
    return ("SUCCESS" if result.ok else "FAILED"), notes


def _entity_stage(name):
    return lambda ctx, run_id: _load_entities(ctx, STAGE_ENTITIES[name], run_id)


STAGE_FUNCS = {
    "reep": stage_reep, "photos": stage_photos, "reference": stage_reference,
    "clubs": _entity_stage("clubs"), "kits": stage_kits, "persons": _entity_stage("persons"),
    "players": _entity_stage("players"), "history": _entity_stage("history"),
    "appearances": _entity_stage("appearances"), "identity": stage_identity, "dbt": stage_dbt,
}


def _skip_reason(name: str, results: dict[str, str], ctx: _Context) -> str | None:
    if name == "identity" and results.get("players") == "FAILED":
        return "players failed"
    if name == "dbt" and not ctx.dry_run and not any(
            results.get(s) == "SUCCESS" for s in COMMITTING):
        return "no load stage committed"
    return None


def main(argv: list[str] | None = None, now: datetime | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--stages", help=f"comma-separated subset of: {','.join(STAGES)}")
    parser.add_argument("--dry-run", action="store_true", help="count and report; write nothing")
    parser.add_argument("--full", action="store_true",
                        help="full history: no watermark for history, all seasons for appearances")
    args = parser.parse_args(argv)
    selected = [s.strip() for s in args.stages.split(",")] if args.stages else list(STAGES)
    unknown = [s for s in selected if s not in STAGES]
    if unknown:
        parser.error(f"unknown stage(s): {', '.join(unknown)}")

    ctx = _Context(now or datetime.now(timezone.utc), args.dry_run, args.full)
    results: dict[str, str] = {}
    try:
        for name in [s for s in STAGES if s in selected]:
            reason = _skip_reason(name, results, ctx)
            if reason:
                print(f"[{name}] skipped: {reason}", flush=True)
                continue
            print(f"[{name}] start", flush=True)
            run_id = None
            try:
                run_id = _open_stage_run(ctx, name)
                status, notes = STAGE_FUNCS[name](ctx, run_id)
            except Exception as exc:  # noqa: BLE001 — one stage failing mustn't stop the rest
                status, notes = "FAILED", f"{type(exc).__name__}: {exc}"
            notes = ctx.safe(notes)
            results[name] = status
            print(f"[{name}] {status}: {notes[:2000]}", flush=True)
            try:
                _close_stage_run(ctx, run_id, status, notes)
            except Exception as exc:  # noqa: BLE001
                print(f"[{name}] could not close its run row: {ctx.safe(str(exc))}", flush=True)
    finally:
        ctx.close()
    failed = [n for n, s in results.items() if s not in OK_STATUSES]
    print(f"fmdb-sync finished: {results}" + (f"; failed: {failed}" if failed else ""), flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
