"""FMDB store: stream pages to landing, guard, commit change-only versions.

Raw tables under CAFC_DB.<schema> (FMDB_RAW, or a dev rehearsal schema) are
append-only: versioned tables and SEEN only ever gain rows. Only _LANDING rows
are deleted. LOADS is insert-only here: a committed pull adds a 'SUCCESS' row
inside the entity's transaction, a guard failure adds a 'GUARD_FAILED' row
outside any transaction, so the history shows both.

Connections are autocommit. PUT, COPY and the guard's reads run before BEGIN;
then one BEGIN ... COMMIT per entity holds only DML: new versions, SEEN (full
pulls), LOADS.

Landing rows for a LOAD_ID are deleted only after COMMIT. After a rollback, a
guard failure or a killed run they stay behind: every landing read filters on
its own LOAD_ID (a fresh uuid per pull), so a later pull never sees them and the
versioned tables have no partial data.
"""
from __future__ import annotations

import gzip
import json
import logging
import os
import re
import tempfile
from dataclasses import dataclass, field
from datetime import datetime, timezone

from python.extract.fmdb.entities import Entity
from python.extract.fmdb.hashing import record_hash

log = logging.getLogger(__name__)

DATABASE = "CAFC_DB"
FEMALE = "Female"

_SCHEMA_RE = re.compile(r"^[A-Z][A-Z0-9_]*$")
_NAME_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)
_LATEST = "QUALIFY ROW_NUMBER() OVER (PARTITION BY FMDB_ID ORDER BY LOADED_AT DESC, LOAD_ID DESC) = 1"


class GuardError(Exception):
    """A full pull is empty or implausibly smaller than the last successful one."""


@dataclass
class EntityResult:
    entity: str
    load_id: str
    rows_fetched: int
    rows_new_version: int


# --- validation / execution helpers ----------------------------------------------

def _schema(schema: str) -> str:
    """Fully qualified schema, after checking the name is a plain identifier."""
    if not isinstance(schema, str) or not _SCHEMA_RE.match(schema):
        raise ValueError(f"schema must match {_SCHEMA_RE.pattern}, got {schema!r}")
    return f"{DATABASE}.{schema}"


def _check_load_id(load_id: str) -> str:
    if not isinstance(load_id, str) or not _UUID_RE.match(load_id):
        raise ValueError(f"load_id must be a uuid, got {load_id!r}")
    return load_id


def _check_entity(entity: Entity) -> Entity:
    if not _NAME_RE.match(entity.name) or not _SCHEMA_RE.match(entity.table):
        raise ValueError(f"bad entity name/table: {entity.name!r} / {entity.table!r}")
    return entity


def _lit(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _execute(conn, sql: str, params: dict | None = None) -> int:
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.rowcount or 0


def _fetch_one(conn, sql: str, params: dict | None = None):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchone()


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


# --- landing ------------------------------------------------------------------------

@dataclass
class Landing:
    """Streams one entity's pages into CAFC_DB.<schema>._LANDING under one LOAD_ID.

    Each page is written to a temporary NDJSON.gz named <entity>-<page_no>.ndjson.gz,
    PUT to @<schema>.LANDING/<load_id>/ and COPYed into _LANDING. Nothing is held
    beyond the current page.
    """
    conn: object
    schema: str
    entity: Entity
    load_id: str
    rows: int = 0
    skipped: int = 0
    pages: int = field(default=0, init=False)

    def __post_init__(self):
        self._s = _schema(self.schema)
        _check_load_id(self.load_id)
        _check_entity(self.entity)

    def write_page(self, records: list[dict]) -> int:
        lines = []
        for record in records:
            if record.get("id") is None:
                self.skipped += 1
                continue
            lines.append(json.dumps({
                "fmdb_id": str(record["id"]),
                "record_hash": record_hash(record),
                "fmdb_updated_at": record.get("updated"),
                "record": record,
            }, ensure_ascii=False, separators=(",", ":")))
        dropped = len(records) - len(lines)
        if dropped:
            log.warning("%s: skipped %d record(s) without an id", self.entity.name, dropped)
        if not lines:
            return 0

        self.pages += 1
        name = f"{self.entity.name}-{self.pages}.ndjson.gz"
        stage_dir = f"@{self._s}.LANDING/{self.load_id}/"
        with tempfile.TemporaryDirectory(prefix="fmdb-") as tmp:
            path = os.path.join(tmp, name)
            with gzip.open(path, "wt", encoding="utf-8") as fh:
                fh.write("\n".join(lines) + "\n")
            # OVERWRITE / FORCE: Snowflake silently skips a file already loaded into
            # the table within 64 days; landing is keyed by LOAD_ID so reloading is safe.
            _execute(self.conn, f"PUT {_lit('file://' + path)} {stage_dir} "
                                "AUTO_COMPRESS=FALSE OVERWRITE=TRUE")
            _execute(
                self.conn,
                f"COPY INTO {self._s}._LANDING "
                "(LOAD_ID, ENTITY, FMDB_ID, RECORD_HASH, FMDB_UPDATED_AT, RECORD) "
                f"FROM (SELECT {_lit(self.load_id)}, {_lit(self.entity.name)}, "
                "$1:fmdb_id::varchar, $1:record_hash::varchar, "
                "TO_TIMESTAMP_NTZ($1:fmdb_updated_at::number / 1000), $1:record "
                f"FROM {stage_dir}{name}) "
                "FILE_FORMAT = (TYPE = JSON COMPRESSION = GZIP) FORCE = TRUE",
            )
        self.rows += len(lines)
        return len(lines)


# --- guard reads ----------------------------------------------------------------------

def last_success_rows(conn, schema: str, entity: str) -> int | None:
    row = _fetch_one(
        conn,
        f"SELECT ROWS_FETCHED FROM {_schema(schema)}.LOADS WHERE ENTITY = %(entity)s "
        "AND STATUS = 'SUCCESS' ORDER BY FINISHED_AT DESC LIMIT 1",
        {"entity": entity},
    )
    return int(row[0]) if row and row[0] is not None else None


def last_watermark(conn, schema: str, entity: str) -> int | None:
    """Latest committed watermark (epoch ms). A SUCCESS row without one is skipped,
    so a commit that passed watermark=None never resets the next pull to a full one."""
    row = _fetch_one(
        conn,
        f"SELECT WATERMARK FROM {_schema(schema)}.LOADS WHERE ENTITY = %(entity)s "
        "AND STATUS = 'SUCCESS' AND WATERMARK IS NOT NULL "
        "ORDER BY FINISHED_AT DESC LIMIT 1",
        {"entity": entity},
    )
    return int(row[0]) if row and row[0] is not None else None


# --- SQL builders ---------------------------------------------------------------------

def _latest_sql(s: str, table: str, cols: str = "FMDB_ID, RECORD_HASH") -> str:
    """Latest stored version per FMDB_ID of a versioned table."""
    return f"SELECT {cols} FROM {s}.{table} {_LATEST}"


def _deduped_landing_sql(s: str) -> str:
    """This pull's landing rows, one per FMDB_ID (latest FMDB_UPDATED_AT wins)."""
    return (
        "SELECT l.FMDB_ID, l.RECORD_HASH, l.RECORD, l.FMDB_UPDATED_AT "
        f"FROM {s}._LANDING l WHERE l.LOAD_ID = %(load_id)s AND l.ENTITY = %(entity)s "
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY l.FMDB_ID "
        "ORDER BY l.FMDB_UPDATED_AT DESC NULLS LAST) = 1"
    )


def _women_predicates(s: str, entity: Entity) -> list[str]:
    """Women's-competition filters on the deduped landing alias `d`.

    Both read the latest CLUBS / CLUB_COMPETITIONS versions with gameType 'Female'.
    Kept in one place so the reference set can be changed in one edit.
    """
    preds = []
    if entity.exclude_womens_club_staff:
        # NOT EXISTS: a person with no basedClub (NULL id) matches nothing and is kept.
        preds.append(
            f"NOT EXISTS (SELECT 1 FROM ({_latest_sql(s, 'CLUBS', 'FMDB_ID, RECORD')}) c "
            "WHERE c.FMDB_ID = d.RECORD:basedClub:id::varchar "
            f"AND c.RECORD:gameType::varchar = {_lit(FEMALE)})"
        )
    if entity.exclude_womens_only_officials:
        # Officials whose every clubCompetitions[].clubCompetition.id is a Female
        # competition. An empty / missing list flattens to no rows, so it is never in
        # the set (kept); an element with a NULL or unknown id is not Female (kept).
        preds.append(
            "d.FMDB_ID NOT IN (SELECT x.FMDB_ID FROM (SELECT o.FMDB_ID, "
            "f.value:clubCompetition:id::varchar AS CC_ID "
            f"FROM ({_deduped_landing_sql(s)}) o, "
            "LATERAL FLATTEN(input => o.RECORD:clubCompetitions) f) x "
            f"LEFT JOIN (SELECT FMDB_ID FROM {s}.CLUB_COMPETITIONS {_LATEST} "
            f"AND RECORD:gameType::varchar = {_lit(FEMALE)}) fc ON fc.FMDB_ID = x.CC_ID "
            "GROUP BY x.FMDB_ID HAVING COUNT(*) = COUNT(fc.FMDB_ID))"
        )
    return preds


def _filtered_landing_sql(s: str, entity: Entity) -> str:
    """Deduped landing with the women filters: the one source for versions and SEEN."""
    sql = f"SELECT d.FMDB_ID, d.RECORD_HASH, d.RECORD, d.FMDB_UPDATED_AT FROM ({_deduped_landing_sql(s)}) d"
    preds = _women_predicates(s, entity)
    if preds:
        sql += " WHERE " + " AND ".join(preds)
    return sql


def insert_versions_sql(s: str, entity: Entity) -> str:
    """Landing rows whose (FMDB_ID, RECORD_HASH) is not that id's latest stored row."""
    return (
        f"INSERT INTO {s}.{entity.table} (FMDB_ID, RECORD_HASH, RECORD, FMDB_UPDATED_AT, "
        "LOAD_ID, INGESTION_RUN_ID, API_VERSION) "
        "SELECT n.FMDB_ID, n.RECORD_HASH, n.RECORD, n.FMDB_UPDATED_AT, "
        "%(load_id)s, %(run_id)s, %(api_version)s "
        f"FROM ({_filtered_landing_sql(s, entity)}) n "
        f"WHERE NOT EXISTS (SELECT 1 FROM ({_latest_sql(s, entity.table)}) v "
        "WHERE v.FMDB_ID = n.FMDB_ID AND v.RECORD_HASH = n.RECORD_HASH)"
    )


def insert_seen_sql(s: str, entity: Entity) -> str:
    return (
        f"INSERT INTO {s}.SEEN (LOAD_ID, ENTITY, FMDB_ID, RECORD_HASH) "
        "SELECT %(load_id)s, %(entity)s, n.FMDB_ID, n.RECORD_HASH "
        f"FROM ({_filtered_landing_sql(s, entity)}) n"
    )


def _insert_load_sql(s: str, status: str) -> str:
    return (
        f"INSERT INTO {s}.LOADS (LOAD_ID, ENTITY, INGESTION_RUN_ID, ROWS_FETCHED, "
        "ROWS_NEW_VERSION, WATERMARK, STARTED_AT, FINISHED_AT, STATUS) "
        "SELECT %(load_id)s, %(entity)s, %(run_id)s, %(rows_fetched)s, "
        "%(rows_new_version)s, %(watermark)s, %(started_at)s, CURRENT_TIMESTAMP(), "
        f"{_lit(status)}"
    )


# --- commit ---------------------------------------------------------------------------

def _guard(conn, schema: str, entity: Entity, rows_fetched: int, min_ratio: float) -> None:
    if rows_fetched == 0:
        raise GuardError(f"{entity.name}: full pull returned 0 rows; refusing to commit")
    last = last_success_rows(conn, schema, entity.name)
    if last is not None and rows_fetched < min_ratio * last:
        raise GuardError(
            f"{entity.name}: full pull {rows_fetched} < {min_ratio} x last success {last}; "
            "refusing to commit"
        )


def commit_entity(conn, schema: str, entity: Entity, load_id: str, run_id: int,
                  api_version: str, rows_fetched: int, full: bool,
                  min_ratio: float = 0.9, watermark: int | None = None,
                  started_at: datetime | None = None) -> EntityResult:
    """Guard (full pulls), then commit this pull's landing in one transaction.

    rows_fetched is the API row count (before the women filters), so consecutive
    pulls are compared like with like. started_at (naive UTC) defaults to now.
    """
    s = _schema(schema)
    _check_load_id(load_id)
    _check_entity(entity)
    params = {
        "load_id": load_id, "entity": entity.name, "run_id": int(run_id),
        "api_version": api_version, "rows_fetched": int(rows_fetched),
        "rows_new_version": 0, "watermark": watermark,
        "started_at": started_at or _now(),
    }

    if full:
        try:
            _guard(conn, schema, entity, rows_fetched, min_ratio)
        except GuardError:
            # Autocommit, outside any transaction. Landing is left: its LOAD_ID is dead.
            try:
                _execute(conn, _insert_load_sql(s, "GUARD_FAILED"), params)
            except Exception:
                log.exception("could not record GUARD_FAILED for %s load %s", entity.name, load_id)
            raise

    _execute(conn, "BEGIN")
    try:
        rows_new = _execute(conn, insert_versions_sql(s, entity), params)
        if full:
            _execute(conn, insert_seen_sql(s, entity), params)
        _execute(conn, _insert_load_sql(s, "SUCCESS"), {**params, "rows_new_version": rows_new})
        _execute(conn, "COMMIT")
    except Exception:
        try:
            _execute(conn, "ROLLBACK")
        except Exception:
            log.exception("ROLLBACK failed for %s load %s", entity.name, load_id)
        raise

    _clear_landing(conn, s, entity, load_id)
    return EntityResult(entity.name, load_id, int(rows_fetched), rows_new)


def _clear_landing(conn, s: str, entity: Entity, load_id: str) -> None:
    """Best effort: landing is scratch space; a failed cleanup must not fail a commit."""
    try:
        _execute(conn, f"DELETE FROM {s}._LANDING WHERE LOAD_ID = %(load_id)s AND ENTITY = %(entity)s",
                 {"load_id": load_id, "entity": entity.name})
    except Exception:
        log.warning("could not clear landing for %s load %s", entity.name, load_id, exc_info=True)
