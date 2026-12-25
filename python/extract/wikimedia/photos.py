"""Free player photo references: Wikidata P18 -> Wikimedia Commons licence data.

For every CAFC player that Reep links to a Wikidata id (QID), ask Wikidata
which Commons file is the player's picture (property P18), then ask Commons who
took it and under what licence. Only references and metadata are stored in
CAFC_DB.WIKIMEDIA_RAW; image files are never downloaded.

Raw tables are append-only (snowflake/ddl/20261210_wikimedia_raw.sql):
  * ENTITY_IMAGES         a row when a (QID, FILE_NAME) pair first appears.
  * ENTITY_IMAGE_REMOVALS a row when a pair that was current disappears.
  * COMMONS_FILES         a new version row only when the imageinfo changed.

"Current" pair = an ENTITY_IMAGES row with no ENTITY_IMAGE_REMOVALS row loaded
after it (compared on LOADED_AT, so a pair that was removed and later came back
has a newer ENTITY_IMAGES row and counts as current again). Removals are only
written for QIDs queried in this run, so a partial QID list never retires
pairs it did not look at.

Commons refresh: a file is fetched when it has no COMMONS_FILES row or its
latest row is more than 90 days old. The check date is not stored (no extra
column), so an unchanged file older than 90 days is re-fetched on every weekly
run and writes nothing; a few hundred requests at 50 titles each, which is
acceptable. Files Commons reports missing are not stored.

The connection is autocommit: reads run before BEGIN, then one explicit
BEGIN ... COMMIT writes everything.
"""
import argparse
import hashlib
import json
import logging
import os
import re
import sys
import time
import urllib.parse
import uuid

import requests

from python._snowflake import get_connection

log = logging.getLogger(__name__)

USER_AGENT = "cafc-data-platform/1.0 (internal data pipeline)"
SPARQL_URL = "https://query.wikidata.org/sparql"
COMMONS_URL = "https://commons.wikimedia.org/w/api.php"
PROPERTY = "P18"
REFRESH_DAYS = 90
PAUSE_SECONDS = 1.0
MAX_ATTEMPTS = 5
INSERT_CHUNK = 200

RAW = "CAFC_DB.WIKIMEDIA_RAW"
RUNS = "CAFC_DB.CORE.INGESTION_RUNS"
_QID_RE = re.compile(r"^Q\d+$")
_FILEPATH = "Special:FilePath/"

MAX_BATCH_BYTES = 500_000          # bound JSON per COMMONS_FILES insert statement
GUARD_MIN_REMOVALS = 25            # removals up to this many always pass the guard
GUARD_REMOVAL_RATIO = 0.1          # ... above it, more than 10% of current pairs fails


class GuardError(Exception):
    """Wikidata's answer looks implausible (empty batch / mass removal); nothing written."""


_EMPTY = {"qids": 0, "with_image": 0, "new_pairs": 0, "removed_pairs": 0, "files_refreshed": 0}


def _staging_schema() -> str:
    return os.environ.get("REEP_STAGING_SCHEMA", "REEP_RAW_STAGING")


def qids_sql() -> str:
    """QIDs of CAFC players with a current Reep overlay link.

    An overlay link is current unless a REMOVALS row for its (REEP_ID, QID) was
    written in a release after the link's FIRST_RELEASE (same rule as
    python/extract/reep/store.py::_present_sql).
    """
    order = "SPLIT_PART({c}, '.', 1) || '.' || LPAD(SPLIT_PART({c}, '.', 2), 10, '0')"
    return (
        "SELECT DISTINCT o.QID "
        f"FROM CAFC_DB.{_staging_schema()}.INT_REEP__CAFC_PLAYER_IDS p "
        "JOIN CAFC_DB.REEP_RAW.OVERLAY_LINKS o ON o.REEP_ID = p.REEP_ID "
        "WHERE o.ENTITY_TYPE = 'player' AND o.QID IS NOT NULL AND NOT EXISTS ("
        "SELECT 1 FROM CAFC_DB.REEP_RAW.REMOVALS r "
        "WHERE r.TABLE_NAME = 'OVERLAY_LINKS' "
        "AND TO_JSON(r.ROW_KEY) = TO_JSON(OBJECT_CONSTRUCT('REEP_ID', o.REEP_ID, 'QID', o.QID)) "
        f"AND {order.format(c='r.REMOVED_IN_RELEASE')} > {order.format(c='o.FIRST_RELEASE')})"
    )


CURRENT_PAIRS_SQL = (
    f"SELECT e.QID, e.FILE_NAME FROM {RAW}.ENTITY_IMAGES e "
    f"WHERE e.PROPERTY = '{PROPERTY}' AND NOT EXISTS ("
    f"SELECT 1 FROM {RAW}.ENTITY_IMAGE_REMOVALS r "
    "WHERE r.QID = e.QID AND r.PROPERTY = e.PROPERTY AND r.FILE_NAME = e.FILE_NAME "
    "AND r.LOADED_AT > e.LOADED_AT)"
)

LATEST_FILES_SQL = (
    "SELECT FILE_NAME, RECORD_HASH, "
    "DATEDIFF('day', LOADED_AT, CURRENT_TIMESTAMP()::TIMESTAMP_NTZ) AS AGE_DAYS "
    f"FROM {RAW}.COMMONS_FILES "
    "QUALIFY ROW_NUMBER() OVER (PARTITION BY FILE_NAME ORDER BY LOADED_AT DESC) = 1"
)


def make_session() -> requests.Session:
    session = requests.Session()
    session.headers["User-Agent"] = USER_AGENT
    return session


def record_hash(info: dict) -> str:
    return hashlib.sha256(json.dumps(info, sort_keys=True).encode("utf-8")).hexdigest()


def _chunks(items, size):
    for i in range(0, len(items), size):
        yield items[i:i + size]


def _request(session, method, url, sleep, **kwargs):
    """HTTP with retries (429 / 5xx / connection errors), exponential backoff."""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            resp = getattr(session, method)(url, timeout=120, **kwargs)
            retryable = resp.status_code == 429 or resp.status_code >= 500
        except requests.RequestException:
            if attempt == MAX_ATTEMPTS:
                raise
            resp, retryable = None, True
        if not retryable:
            resp.raise_for_status()
            return resp
        if attempt == MAX_ATTEMPTS:
            resp.raise_for_status()
            raise RuntimeError(f"{url}: still failing after {MAX_ATTEMPTS} attempts")
        sleep(2.0 * 2 ** (attempt - 1))
    raise AssertionError("unreachable")


def _file_name(value: str) -> str:
    """Special:FilePath URL -> Commons file name (decoded, spaces not underscores)."""
    tail = value.split(_FILEPATH, 1)[-1]
    return urllib.parse.unquote(tail).replace("_", " ")


def p18_images(session, qids: list[str], batch: int = 400, sleep=time.sleep,
               empty_batches: list | None = None) -> dict[str, list[str]]:
    """QID -> Commons file names (best-ranked P18 values); QIDs without a photo are absent.

    empty_batches, when given, receives the QID list of every batch whose query
    returned zero bindings (suspicious: a 200 with nothing may be a silent timeout).
    """
    bad = [q for q in qids if not _QID_RE.match(q)]
    if bad:
        raise ValueError(f"not Wikidata item ids: {bad[:3]}")
    out: dict[str, set[str]] = {}
    for i, chunk in enumerate(_chunks(list(qids), batch)):
        if i:
            sleep(PAUSE_SECONDS)
        values = " ".join(f"wd:{q}" for q in chunk)
        query = f"SELECT ?p ?img WHERE {{ VALUES ?p {{ {values} }} ?p wdt:{PROPERTY} ?img }}"
        resp = _request(
            session, "post", SPARQL_URL, sleep,
            data={"query": query, "format": "json"},
            headers={"Accept": "application/sparql-results+json"},
        )
        bindings = resp.json()["results"]["bindings"]
        if not bindings and empty_batches is not None:
            empty_batches.append(list(chunk))
        for row in bindings:
            qid = row["p"]["value"].rsplit("/", 1)[-1]
            out.setdefault(qid, set()).add(_file_name(row["img"]["value"]))
    return {q: sorted(files) for q, files in out.items()}


def commons_metadata(session, file_names: list[str], batch: int = 50, sleep=time.sleep) -> dict[str, dict]:
    """File name -> imageinfo dict; files Commons doesn't have map to {"missing": True}."""
    out: dict[str, dict] = {}
    for i, chunk in enumerate(_chunks(list(file_names), batch)):
        if i:
            sleep(PAUSE_SECONDS)
        resp = _request(
            session, "get", COMMONS_URL, sleep,
            params={
                "action": "query", "format": "json", "prop": "imageinfo",
                "iiprop": "extmetadata|size|mime|url", "redirects": 1,
                "titles": "|".join(f"File:{n}" for n in chunk),
            },
        )
        query = resp.json().get("query", {})
        alias = {}  # requested title -> final title, following normalisation then redirects
        for key in ("normalized", "redirects"):
            for m in query.get(key, []):
                alias[m["from"]] = m["to"]
        by_title = {}
        for page in query.get("pages", {}).values():
            info = page.get("imageinfo")
            by_title[page["title"]] = info[0] if info and "missing" not in page else {"missing": True}
        for name in chunk:
            title = f"File:{name}"
            for _ in range(2):  # normalised, then redirected
                title = alias.get(title, title)
            out[name] = by_title.get(title, {"missing": True})
    return out


# --- Snowflake ---------------------------------------------------------------

def _is_missing_object(exc: Exception) -> bool:
    return getattr(exc, "errno", None) == 2003 or "002003" in str(exc)


def _fetchall(conn, sql: str) -> list:
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall()


def _execute(conn, sql: str, params=None) -> None:
    with conn.cursor() as cur:
        cur.execute(sql, params)


def _chunk_by_bytes(rows, budget: int, size, max_rows: int = INSERT_CHUNK):
    """Group rows so each group's summed size() stays within budget (min one row)."""
    group, used = [], 0
    for row in rows:
        n = size(row)
        if group and (used + n > budget or len(group) >= max_rows):
            yield group
            group, used = [], 0
        group.append(row)
        used += n
    if group:
        yield group


def _insert_values(conn, table: str, columns: list[str], rows: list[tuple], json_col: str | None = None):
    """Chunked multi-row INSERT ... SELECT FROM VALUES; json_col is wrapped in PARSE_JSON.

    Binding is client-side, so every value lands in the SQL text: chunks are
    capped by the bytes of bound strings (MAX_BATCH_BYTES), not just row count.
    """
    if not rows:
        return
    select = ", ".join(f"PARSE_JSON({c})" if c == json_col else c for c in columns)
    marks = "(" + ", ".join(["%s"] * len(columns)) + ")"
    for chunk in _chunk_by_bytes(
        rows, MAX_BATCH_BYTES, lambda r: sum(len(x) for x in r if isinstance(x, str))
    ):
        sql = (
            f"INSERT INTO {RAW}.{table} ({', '.join(columns)}) "
            f"SELECT {select} FROM VALUES {', '.join([marks] * len(chunk))} "
            f"AS v({', '.join(columns)})"
        )
        _execute(conn, sql, [x for row in chunk for x in row])


def _open_run(conn) -> int:
    token = f"wikimedia.photos {uuid.uuid4()}"
    with conn.cursor() as cur:
        cur.execute(
            f"INSERT INTO {RUNS} (SOURCE_SYSTEM, TRIGGERED_BY, NOTES) "
            "VALUES ('WIKIMEDIA', %(by)s, %(token)s)",
            {"by": "wikimedia.photos", "token": token},
        )
        cur.execute(f"SELECT RUN_ID FROM {RUNS} WHERE NOTES = %(token)s", {"token": token})
        return int(cur.fetchone()[0])


def _close_run(conn, run_id: int, status: str, notes: str) -> None:
    _execute(
        conn,
        f"UPDATE {RUNS} SET STATUS = %(status)s, FINISHED_AT = CURRENT_TIMESTAMP(), "
        "NOTES = %(notes)s WHERE RUN_ID = %(rid)s",
        {"status": status, "notes": notes[:4000], "rid": run_id},
    )


def _refresh(conn, session, sleep, run_id: int, dry_run: bool) -> dict:
    try:
        qids = sorted(r[0] for r in _fetchall(conn, qids_sql()))
    except Exception as exc:
        if _is_missing_object(exc):
            log.info("INT_REEP__CAFC_PLAYER_IDS is not built yet; skipping photo refresh (%s)", exc)
            return dict(_EMPTY)
        raise
    if not qids:
        log.info("no Reep players with a Wikidata id; nothing to check")
        return dict(_EMPTY)

    empty: list[list[str]] = []
    fetched = p18_images(session, qids, sleep=sleep, empty_batches=empty)
    wanted = {(q, f) for q, files in fetched.items() for f in files}
    checked = set(qids)
    current = {(q, f) for q, f in _fetchall(conn, CURRENT_PAIRS_SQL) if q in checked}
    new_pairs = sorted(wanted - current)
    removed_pairs = sorted(current - wanted)

    stored_qids = {q for q, _ in current}
    for batch_qids in empty:
        hit = sorted(stored_qids & set(batch_qids))
        if hit:
            raise GuardError(
                f"Wikidata returned no images for a batch of {len(batch_qids)} QIDs, but "
                f"{len(hit)} of them have stored pairs (e.g. {hit[:3]}); not writing removals"
            )
    if len(removed_pairs) > max(GUARD_MIN_REMOVALS, GUARD_REMOVAL_RATIO * len(current)):
        raise GuardError(
            f"{len(removed_pairs)} of {len(current)} current pairs would be removed "
            f"(limit max({GUARD_MIN_REMOVALS}, {GUARD_REMOVAL_RATIO:.0%})); not writing"
        )

    stored = {n: (h, age) for n, h, age in _fetchall(conn, LATEST_FILES_SQL)}
    to_fetch = sorted(
        {f for _, f in wanted} - {n for n, (_, age) in stored.items() if age <= REFRESH_DAYS}
    )
    meta = commons_metadata(session, to_fetch, sleep=sleep) if to_fetch else {}
    found = {n: info for n, info in meta.items() if not info.get("missing")}
    new_versions = sorted(
        n for n, info in found.items() if n not in stored or stored[n][0] != record_hash(info)
    )

    result = {
        "qids": len(qids),
        "with_image": len(fetched),
        "new_pairs": len(new_pairs),
        "removed_pairs": len(removed_pairs),
        "files_refreshed": len(found),
    }
    if dry_run or not (new_pairs or removed_pairs or new_versions):
        return result

    load_id = str(uuid.uuid4())
    _execute(conn, "BEGIN")
    try:
        _insert_values(
            conn, "ENTITY_IMAGES",
            ["QID", "PROPERTY", "FILE_NAME", "LOAD_ID", "INGESTION_RUN_ID"],
            [(q, PROPERTY, f, load_id, run_id) for q, f in new_pairs],
        )
        _insert_values(
            conn, "ENTITY_IMAGE_REMOVALS",
            ["QID", "PROPERTY", "FILE_NAME", "LOAD_ID"],
            [(q, PROPERTY, f, load_id) for q, f in removed_pairs],
        )
        _insert_values(
            conn, "COMMONS_FILES",
            ["FILE_NAME", "RECORD", "RECORD_HASH", "LOAD_ID"],
            [(n, json.dumps(found[n], sort_keys=True), record_hash(found[n]), load_id)
             for n in new_versions],
            json_col="RECORD",
        )
        _execute(conn, "COMMIT")
    except Exception:
        try:
            _execute(conn, "ROLLBACK")
        except Exception:
            log.exception("ROLLBACK failed")
        raise
    return result


def run(conn=None, run_id: int | None = None, dry_run: bool = False, session=None,
        sleep=time.sleep) -> dict:
    """Refresh photo references. Returns counts; opens its own run row if run_id is None."""
    session = session or make_session()
    opened = conn is None
    if opened:
        conn = get_connection()
    own_run = run_id is None and not dry_run
    try:
        if own_run:
            run_id = _open_run(conn)
        try:
            result = _refresh(conn, session, sleep, run_id, dry_run)
        except Exception as exc:
            if own_run:
                try:
                    _close_run(conn, run_id, "FAILED", f"{type(exc).__name__}: {exc}")
                except Exception:
                    log.exception("could not close run row %s", run_id)
            raise
        if own_run:
            _close_run(conn, run_id, "SUCCESS", f"photos: {result}")
        return result
    finally:
        if opened:
            conn.close()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Refresh Wikimedia player photo references")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO)
    try:
        result = run(dry_run=args.dry_run)
    except Exception as exc:
        print(json.dumps({"status": "FAILED", "error": f"{type(exc).__name__}: {exc}"}))
        return 1
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
