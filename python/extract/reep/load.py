"""Reep loader entry point: fetch the latest release, land it, commit it, log the run."""
import argparse
import gzip
import json
import logging
import os
import sys
import tempfile
import uuid
from dataclasses import asdict
from pathlib import Path

import requests

from python._snowflake import get_connection
from python.extract.reep.release import download, fetch_release
from python.extract.reep.store import SCHEMA, archive_and_land, commit_release

log = logging.getLogger(__name__)

USER_AGENT = "cafc-data-platform/1.0 (internal data pipeline)"
DATA_FILES = [
    "entities.csv.gz",
    "bridges.csv.gz",
    "redirects.csv.gz",
    "provider_aliases.csv.gz",
    "overlay_links.csv.gz",
]
LICENSE_FILE = "LICENSE.txt"
DEFAULT_MIN_RATIO = 0.9
RUNS = "CAFC_DB.CORE.INGESTION_RUNS"


def _open_run(conn) -> int:
    token = f"reep.load {uuid.uuid4()}"
    with conn.cursor() as cur:
        cur.execute(
            f"INSERT INTO {RUNS} (SOURCE_SYSTEM, TRIGGERED_BY, NOTES) "
            "VALUES ('REEP', %(by)s, %(token)s)",
            {"by": "reep.load", "token": token},
        )
        cur.execute(f"SELECT RUN_ID FROM {RUNS} WHERE NOTES = %(token)s", {"token": token})
        return int(cur.fetchone()[0])


def _close_run(conn, run_id: int, status: str, notes: str) -> None:
    with conn.cursor() as cur:
        cur.execute(
            f"UPDATE {RUNS} SET STATUS = %(status)s, FINISHED_AT = CURRENT_TIMESTAMP(), "
            "NOTES = %(notes)s WHERE RUN_ID = %(rid)s",
            {"status": status, "notes": notes[:4000], "rid": run_id},
        )


def _already_loaded(conn, stamp: str) -> bool:
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT 1 FROM {SCHEMA}.RELEASES "
            "WHERE RELEASE_STAMP = %(stamp)s AND STATUS = 'LOADED'",
            {"stamp": stamp},
        )
        return cur.fetchone() is not None


def _data_rows(path: Path) -> int:
    with gzip.open(path, "rb") as fh:
        return max(sum(1 for _ in fh) - 1, 0)


def _min_ratio() -> float:
    return float(os.environ.get("REEP_MIN_ROW_RATIO", DEFAULT_MIN_RATIO))


def _resolve_release(session, stamp):
    release = fetch_release(session)
    if stamp is not None and stamp != release.stamp:
        raise ValueError(
            f"only the latest release ({release.stamp}) can be loaded, requested {stamp}"
        )
    return release


def _dry_run(session, stamp) -> dict:
    release = _resolve_release(session, stamp)
    with tempfile.TemporaryDirectory(prefix="reep_") as tmp:
        paths = download(release, DATA_FILES, Path(tmp), session)
        rows = {name: _data_rows(path) for name, path in paths.items()}
    return {"status": "DRY_RUN", "stamp": release.stamp, "rows": rows}


def _load(conn, session, stamp, run_id: int) -> tuple[dict, str]:
    release = _resolve_release(session, stamp)
    if _already_loaded(conn, release.stamp):
        return (
            {"status": "UP_TO_DATE", "stamp": release.stamp},
            f"release {release.stamp} up to date; nothing to load",
        )
    load_id = str(uuid.uuid4())
    with tempfile.TemporaryDirectory(prefix="reep_") as tmp:
        paths = download(release, DATA_FILES + [LICENSE_FILE], Path(tmp), session)
        archive_and_land(conn, release, paths, load_id)
        result = commit_release(conn, release, load_id, run_id, min_ratio=_min_ratio())
    return (
        {"status": "LOADED", "stamp": release.stamp, **asdict(result)},
        f"loaded release {release.stamp}: {asdict(result)}",
    )


def run(conn=None, stamp: str | None = None, dry_run: bool = False,
        run_id: int | None = None) -> dict:
    session = requests.Session()
    session.headers["User-Agent"] = USER_AGENT
    if dry_run:
        return _dry_run(session, stamp)

    opened = conn is None
    if opened:
        conn = get_connection()
    own_run = run_id is None
    try:
        if own_run:
            run_id = _open_run(conn)
        try:
            result, notes = _load(conn, session, stamp, run_id)
        except Exception as exc:
            if own_run:
                try:
                    _close_run(conn, run_id, "FAILED", f"{type(exc).__name__}: {exc}")
                except Exception:
                    log.exception("could not close run row %s", run_id)
            raise
        if own_run:
            _close_run(conn, run_id, "SUCCESS", notes)
        return result
    finally:
        if opened:
            conn.close()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Load the latest Reep release")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    try:
        result = run(dry_run=args.dry_run)
    except Exception as exc:
        print(json.dumps({"status": "FAILED", "error": f"{type(exc).__name__}: {exc}"}))
        return 1
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
