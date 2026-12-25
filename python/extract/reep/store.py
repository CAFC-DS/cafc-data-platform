"""Reep release store: archive to stage, land, filter, guard and commit.

Raw tables under CAFC_DB.REEP_RAW are append-only. Only the transient
_LANDING_* tables are ever deleted from. The connection is autocommit: PUT,
COPY and the guard's reads run before BEGIN, then one explicit
BEGIN ... COMMIT writes the whole release.
"""
import gzip
import logging
import re
from dataclasses import dataclass
from pathlib import Path

from python.extract.reep.release import Release

log = logging.getLogger(__name__)

SCHEMA = "CAFC_DB.REEP_RAW"
STAGE = f"@{SCHEMA}.RELEASE_FILES"
WOMEN = "women"

_STAMP_RE = re.compile(r"^\d{4}-\d{2}-\d{2}\.\d+$")
_UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")


class GuardError(Exception):
    """The landed release is implausibly smaller than the last loaded one."""


@dataclass
class CommitResult:
    new_entities: int
    new_bridges: int
    new_redirects: int
    new_aliases: int
    new_overlay_links: int
    removed: int
    rows_bridges: int


@dataclass(frozen=True)
class TableSpec:
    """One Reep file / raw table.

    columns: the CSV columns, in file order.
    key: the natural key (a subset of columns) that identifies a row.
    women_cols: columns holding a reep_id; a row is dropped from landing (and
        exempt from removals) when any of them is a women entity in this load.
    hashed: raw table also stores ROW_HASH over the non-key columns, and a
        changed hash makes a new row (entities only).
    ignored: known extra CSV columns after `columns`, not landed. They stay in
        the archived file on the stage.
    """
    name: str
    file: str
    columns: tuple[str, ...]
    key: tuple[str, ...]
    women_cols: tuple[str, ...] = ("REEP_ID",)
    hashed: bool = False
    ignored: tuple[str, ...] = ()

    @property
    def raw(self) -> str:
        return f"{SCHEMA}.{self.name}"

    @property
    def landing(self) -> str:
        return f"{SCHEMA}._LANDING_{self.name}"

    @property
    def match(self) -> tuple[str, ...]:
        return self.key + (("ROW_HASH",) if self.hashed else ())


SPECS = (
    TableSpec("ENTITIES", "entities.csv.gz",
              ("REEP_ID", "ENTITY_TYPE", "CANONICAL_NAME", "GENDER", "COUNTRY"),
              key=("REEP_ID",), hashed=True,
              ignored=("CORROBORATION_STATUS",)),
    TableSpec("BRIDGES", "bridges.csv.gz",
              ("REEP_ID", "PROVIDER", "NAMESPACE", "EXTERNAL_ID", "ENTITY_TYPE"),
              key=("REEP_ID", "PROVIDER", "NAMESPACE", "EXTERNAL_ID")),
    TableSpec("REDIRECTS", "redirects.csv.gz", ("FROM_ID", "TO_ID"),
              key=("FROM_ID", "TO_ID"), women_cols=("FROM_ID", "TO_ID")),
    TableSpec("PROVIDER_ALIASES", "provider_aliases.csv.gz",
              ("REEP_ID", "ALIAS", "ALIAS_KIND"),
              key=("REEP_ID", "ALIAS", "ALIAS_KIND")),
    TableSpec("OVERLAY_LINKS", "overlay_links.csv.gz",
              ("REEP_ID", "QID", "ENTITY_TYPE"), key=("REEP_ID", "QID")),
)
_ENTITIES, _BRIDGES = SPECS[0], SPECS[1]


def _lit(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _check_load_id(load_id: str) -> str:
    if not _UUID_RE.match(load_id):
        raise ValueError(f"load_id must be a uuid, got {load_id!r}")
    return load_id


def _check_stamp(stamp: str) -> str:
    if not _STAMP_RE.match(stamp):
        raise ValueError(f"release stamp must look like 2026-11-23.1, got {stamp!r}")
    return stamp


def _execute(conn, sql: str) -> int:
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.rowcount or 0


def _fetch_one(conn, sql: str):
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchone()


# --- archive + land ------------------------------------------------------------

class HeaderError(Exception):
    """A release CSV's columns differ from what the loader maps by position."""


def read_header(path) -> list[str]:
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        line = fh.readline()
    return [c.strip().strip('"').lower() for c in line.rstrip("\r\n").split(",")]


def _check_headers(paths: dict[str, Path]) -> None:
    # COPY maps $1..$n by position: a reordered or added column would shift values
    # into append-only raw, so refuse before anything is PUT.
    for spec in SPECS:
        if spec.file not in paths:
            continue
        want = [c.lower() for c in spec.columns]
        got = read_header(paths[spec.file])
        if got != want and got != want + [c.lower() for c in spec.ignored]:
            raise HeaderError(f"{spec.file}: header {got} != expected {want}; not loading")


def archive_and_land(conn, release: Release, paths: dict[str, Path], load_id: str) -> None:
    """PUT every downloaded file to the stage, then COPY the CSVs into landing."""
    _check_load_id(load_id)
    _check_stamp(release.stamp)
    _check_headers(paths)
    stage_dir = f"{STAGE}/{release.stamp}/"
    for name, path in paths.items():
        _execute(conn, f"PUT {_lit('file://' + str(path))} {stage_dir} AUTO_COMPRESS=FALSE OVERWRITE=TRUE")
    for spec in SPECS:
        if spec.file not in paths:
            continue
        cols = ", ".join(spec.columns)
        selects = ", ".join(f"${i}" for i in range(1, len(spec.columns) + 1))
        _execute(
            conn,
            f"COPY INTO {spec.landing} ({cols}, LOAD_ID) "
            f"FROM (SELECT {selects}, {_lit(load_id)} FROM {stage_dir}{spec.file}) "
            "FILE_FORMAT = (TYPE = CSV COMPRESSION = GZIP SKIP_HEADER = 1 "
            "FIELD_OPTIONALLY_ENCLOSED_BY = '\"') "
            # FORCE: landing is keyed by LOAD_ID and cleared each load, and a COPY that
            # silently skipped an already-loaded file would land 0 rows and read as
            # "everything removed".
            "FORCE = TRUE",
        )


# --- guard ----------------------------------------------------------------------

def last_loaded_bridge_rows(conn) -> int | None:
    row = _fetch_one(
        conn,
        f"SELECT ROWS_BRIDGES FROM {SCHEMA}.RELEASES WHERE STATUS = 'LOADED' "
        "ORDER BY LOADED_AT DESC LIMIT 1",
    )
    return int(row[0]) if row and row[0] is not None else None


# --- SQL builders ---------------------------------------------------------------

def _row_hash(spec: TableSpec, alias: str) -> str:
    non_key = [c for c in spec.columns if c not in spec.key]
    parts = ", ".join(f"COALESCE({alias}.{c}, '')" for c in non_key)
    return f"SHA2(CONCAT_WS('|', {parts}), 256)"


def _is_women(col: str) -> str:
    return f"LOWER(TRIM({col})) = {_lit(WOMEN)}"


def _women_exists(spec: TableSpec, alias: str, load_id: str) -> str:
    """SQL: this row refers to a women entity landed by this load."""
    return " OR ".join(
        f"EXISTS (SELECT 1 FROM {_ENTITIES.landing} e WHERE e.LOAD_ID = {_lit(load_id)} "
        f"AND e.REEP_ID = {alias}.{c} AND {_is_women('e.GENDER')})"
        for c in spec.women_cols
    )


def _landing_sql(spec: TableSpec, load_id: str) -> str:
    """This load's rows, de-duplicated, with the women filter applied."""
    cols = ", ".join(f"s.{c}" for c in spec.columns)
    if spec.hashed:
        cols += f", {_row_hash(spec, 's')} AS ROW_HASH"
    where = f"s.LOAD_ID = {_lit(load_id)}"
    if spec.hashed:  # the entity table itself
        where += f" AND COALESCE(LOWER(TRIM(s.GENDER)), '') <> {_lit(WOMEN)}"
    else:
        where += " AND NOT (" + _women_exists(spec, "s", load_id) + ")"
    return f"SELECT DISTINCT {cols} FROM {spec.landing} s WHERE {where}"


def _key_object(spec: TableSpec, alias: str) -> str:
    pairs = ", ".join(f"{_lit(c)}, {alias}.{c}" for c in spec.match)
    return f"OBJECT_CONSTRUCT({pairs})"


def _stamp_order(col: str) -> str:
    """Sortable form of a stamp: '2026-11-23.10' must follow '2026-11-23.9'."""
    return f"SPLIT_PART({col}, '.', 1) || '.' || LPAD(SPLIT_PART({col}, '.', 2), 10, '0')"


def _present_sql(spec: TableSpec) -> str:
    """Raw rows currently in force: not removed after they last appeared.

    A key that was removed and later reappeared has a newer row (FIRST_RELEASE
    after the removal), so it counts as present again.
    """
    return (
        f"SELECT t.* FROM {spec.raw} t WHERE NOT EXISTS ("
        f"SELECT 1 FROM {SCHEMA}.REMOVALS r "
        f"WHERE r.TABLE_NAME = {_lit(spec.name)} "
        f"AND TO_JSON(r.ROW_KEY) = TO_JSON({_key_object(spec, 't')}) "
        f"AND {_stamp_order('r.REMOVED_IN_RELEASE')} > {_stamp_order('t.FIRST_RELEASE')})"
    )


def _same(cols: tuple[str, ...], a: str, b: str) -> str:
    return " AND ".join(f"{a}.{c} IS NOT DISTINCT FROM {b}.{c}" for c in cols)


def insert_new_sql(spec: TableSpec, stamp: str, load_id: str) -> str:
    """Landing rows with no currently-present twin become new raw rows."""
    cols = list(spec.columns) + ["FIRST_RELEASE"] + (["ROW_HASH"] if spec.hashed else [])
    select = [f"n.{c}" for c in spec.columns] + [_lit(stamp)] + (["n.ROW_HASH"] if spec.hashed else [])
    return (
        f"INSERT INTO {spec.raw} ({', '.join(cols)}) "
        f"SELECT {', '.join(select)} FROM ({_landing_sql(spec, load_id)}) n "
        f"WHERE NOT EXISTS (SELECT 1 FROM ({_present_sql(spec)}) p "
        f"WHERE {_same(spec.match, 'p', 'n')})"
    )


def insert_removals_sql(spec: TableSpec, stamp: str, load_id: str) -> str:
    """Currently-present rows that this release no longer carries.

    Entities are keyed by (REEP_ID, ROW_HASH): a changed entity removes its old
    version. An entity re-tagged women is removed too (its men's/blank version
    leaves current state, and the women version is never landed). Rows of the
    other tables that belong to an entity filtered out as women are skipped,
    not removed: staging drops them through its join to current entities.
    """
    sql = (
        f"INSERT INTO {SCHEMA}.REMOVALS (TABLE_NAME, ROW_KEY, REMOVED_IN_RELEASE) "
        f"SELECT {_lit(spec.name)}, {_key_object(spec, 'p')}, {_lit(stamp)} "
        f"FROM (SELECT DISTINCT {', '.join(f't.{c}' for c in spec.match)} "
        f"FROM ({_present_sql(spec)}) t) p "
        f"WHERE NOT EXISTS (SELECT 1 FROM ({_landing_sql(spec, load_id)}) n "
        f"WHERE {_same(spec.match, 'n', 'p')})"
    )
    if not spec.hashed:  # not ENTITIES
        sql += f" AND NOT ({_women_exists(spec, 'p', load_id)})"
    return sql


def _insert_release_sql(release: Release, run_id: int, rows_bridges: int, rows_entities: int) -> str:
    return (
        f"INSERT INTO {SCHEMA}.RELEASES (RELEASE_STAMP, GENERATED_AT, MANIFEST_SHA256, "
        "ROWS_BRIDGES, ROWS_ENTITIES, INGESTION_RUN_ID, STATUS) "
        f"SELECT {_lit(release.stamp)}, "
        f"TO_TIMESTAMP_NTZ(CONVERT_TIMEZONE('UTC', TO_TIMESTAMP_TZ({_lit(release.generated_at)}))), "
        f"{_lit(release.manifest_sha256)}, {int(rows_bridges)}, {int(rows_entities)}, "
        f"{int(run_id)}, 'LOADED'"
    )


# --- commit ---------------------------------------------------------------------

def _landing_count(conn, spec: TableSpec, load_id: str) -> int:
    row = _fetch_one(
        conn, f"SELECT COUNT(*) FROM {spec.landing} WHERE LOAD_ID = {_lit(load_id)}"
    )
    return int(row[0])


def commit_release(conn, release: Release, load_id: str, run_id: int,
                   min_ratio: float = 0.9) -> CommitResult:
    """Guard, then write the landed release to the raw tables in one transaction.

    ROWS_BRIDGES (and the guard) use the raw landing count, before the women
    filter, so consecutive releases are compared like with like.
    """
    _check_load_id(load_id)
    _check_stamp(release.stamp)
    try:
        counts = {spec.name: _landing_count(conn, spec, load_id) for spec in SPECS}
        empty = [name for name, n in counts.items() if n == 0]
        if empty:
            raise GuardError(f"landing is empty for {', '.join(empty)}; refusing to commit")
        rows_bridges, rows_entities = counts["BRIDGES"], counts["ENTITIES"]
        last = last_loaded_bridge_rows(conn)
        if last is not None and rows_bridges < min_ratio * last:
            raise GuardError(
                f"landing bridges {rows_bridges} < {min_ratio} x last loaded {last}; "
                "refusing to commit"
            )

        new: dict[str, int] = {}
        removed = 0
        _execute(conn, "BEGIN")
        try:
            for spec in SPECS:
                removed += _execute(conn, insert_removals_sql(spec, release.stamp, load_id))
                new[spec.name] = _execute(conn, insert_new_sql(spec, release.stamp, load_id))
            _execute(conn, _insert_release_sql(release, run_id, rows_bridges, rows_entities))
            _execute(conn, "COMMIT")
        except Exception:
            try:
                _execute(conn, "ROLLBACK")
            except Exception:
                log.exception("ROLLBACK failed for release %s", release.stamp)
            raise
    finally:
        _clear_landing(conn, load_id)

    return CommitResult(
        new_entities=new["ENTITIES"],
        new_bridges=new["BRIDGES"],
        new_redirects=new["REDIRECTS"],
        new_aliases=new["PROVIDER_ALIASES"],
        new_overlay_links=new["OVERLAY_LINKS"],
        removed=removed,
        rows_bridges=rows_bridges,
    )


def _clear_landing(conn, load_id: str) -> None:
    """Best effort: landing is scratch space, a failed cleanup must not mask the outcome."""
    try:
        for spec in SPECS:
            _execute(conn, f"DELETE FROM {spec.landing} WHERE LOAD_ID = {_lit(load_id)}")
    except Exception:
        log.warning("could not clear landing rows for load %s", load_id, exc_info=True)
