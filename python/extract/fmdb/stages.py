"""FMDB load stages: one function per kind of pull.

load_entity  -- full / incremental (historical_values) / seasonal (player_appearances)
load_api_meta -- API version + OpenAPI spec (stored only when the spec changes)
load_kits    -- kit SVGs not yet in KITS, for squad-linked clubs and all nations

Women's football: persons and officials have no club-gender filter in the API, so
the ids FMDB itself tags gameType=Female are fetched here and handed to
commit_entity (ruling F5).
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import uuid
from datetime import date, datetime, timezone

from python.extract.fmdb.entities import Entity, appearance_seasons, history_params
from python.extract.fmdb.store import (
    EntityResult,
    GuardError,
    Landing,
    _execute,
    _fetch_one,
    _latest_sql,
    _schema,
    commit_entity,
    last_watermark,
    short_of,
)

log = logging.getLogger(__name__)

BRIDGE = "INT_FMDB__CLUB_SQUAD_BRIDGE"
KIT_PARTS = ("shirt", "shorts", "socks")
# The connector turns executemany into one multi-row INSERT with the SVG text inline;
# kits are 0.5-4 KB, so 3,000 in one statement would be ~10 MB of SQL.
KIT_INSERT_MAX_BYTES = 500_000

# Women's-id source per filter flag: (endpoint, params)
_WOMENS_SOURCE = {
    "exclude_womens_club_staff": ("clubs", {"gameType": "Female", "includeFields": "id"}),
    "exclude_womens_only_officials": ("clubsCompetitions", {"gameType": "Female", "includeFields": "id"}),
    "womens_player_id_key": ("players", {"sex": "Female", "includeFields": "id"}),
}


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _pulls(entity: Entity, conn, schema: str, full_history: bool, today: date) -> list[dict]:
    """The parameter sets this entity is pulled with, in order."""
    if entity.mode == "incremental":
        extra = {} if full_history else history_params(last_watermark(conn, schema, entity.name))
        return [{**entity.params, **extra}]
    if entity.mode == "seasonal":
        if full_history:
            return [dict(entity.params)]
        return [{**entity.params, "season": s} for s in appearance_seasons(today)]
    return [dict(entity.params)]


def _min_ratio() -> float:
    return float(os.environ.get("FMDB_MIN_ROW_RATIO") or 0.9)


def _womens_ids(client, entity: Entity) -> set[str] | None:
    for flag, (endpoint, params) in _WOMENS_SOURCE.items():
        if getattr(entity, flag):
            expected = client.count(endpoint, params)
            ids = {str(r["id"]) for page in client.iter_pages(endpoint, params)
                   for r in page if r.get("id") is not None}
            # A truncated list would let women's rows into append-only raw for good.
            if not ids or short_of(len(ids), expected):
                raise GuardError(f"{entity.name}: fetched {len(ids)} of {expected} women's "
                                 f"{endpoint} ids; refusing to load")
            log.info("%s: %d women's %s ids from FMDB", entity.name, len(ids), endpoint)
            return ids
    return None


def load_entity(client, conn, schema: str, entity: Entity, run_id: int, api_version: str,
                dry_run: bool = False, full_history: bool = False,
                today: date | None = None) -> EntityResult:
    today = today or date.today()
    if dry_run:
        # Watermark read is a SELECT; counts are API-only. Nothing is written.
        pulls = _pulls(entity, conn, schema, full_history, today) \
            if entity.mode != "incremental" else [{**entity.params}]
        n = sum(client.count(entity.endpoint, p) for p in pulls)
        log.info("%s: dry run, %d rows", entity.name, n)
        return EntityResult(entity.name, "", n, 0)

    started = _now()
    pulls = _pulls(entity, conn, schema, full_history, today)
    womens = _womens_ids(client, entity)
    womens_players = womens if entity.womens_player_id_key else None
    # The API's own count for the same filters: a continuation that stops early is
    # caught in commit_entity (and an incremental watermark is not advanced past it).
    expected = sum(client.count(entity.endpoint, p) for p in pulls)
    load_id = str(uuid.uuid4())
    landing = Landing(conn, schema, entity, load_id)
    fetched = dropped = 0
    max_updated = None
    for params in pulls:
        for page in client.iter_pages(entity.endpoint, params):
            fetched += len(page)
            if entity.mode == "incremental":
                for r in page:
                    u = r.get("updated")
                    if isinstance(u, (int, float)) and (max_updated is None or u > max_updated):
                        max_updated = int(u)
            if womens_players:
                key = entity.womens_player_id_key
                kept = [r for r in page if str(r.get(key)) not in womens_players]
                dropped += len(page) - len(kept)
                page = kept
            landing.write_page(page)
    if dropped:
        log.info("%s: dropped %d women's-player records before landing", entity.name, dropped)

    watermark = None
    if entity.mode == "incremental":
        watermark = max_updated if max_updated is not None else (
            None if full_history else last_watermark(conn, schema, entity.name))

    res = commit_entity(conn, schema, entity, load_id, run_id=run_id, api_version=api_version,
                        rows_fetched=fetched, full=entity.mode == "full",
                        min_ratio=_min_ratio(), watermark=watermark, started_at=started,
                        womens_ids=None if womens_players else womens, expected=expected)
    log.info("%s: %d fetched, %d new versions", entity.name, res.rows_fetched, res.rows_new_version)
    return res


# --- API meta ---------------------------------------------------------------------------

def spec_hash(spec: dict) -> str:
    return hashlib.sha256(
        json.dumps(spec, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def load_api_meta(client, conn, schema: str) -> str:
    s = _schema(schema)
    version = str(client.get("status").get("apiVersion") or "")
    spec = client.get("openapi")
    h = spec_hash(spec)
    if _fetch_one(conn, f"SELECT 1 FROM {s}.API_SPECS WHERE SPEC_HASH = %(spec_hash)s LIMIT 1",
                  {"spec_hash": h}):
        return version
    _execute(conn, f"INSERT INTO {s}.API_SPECS (SPEC_HASH, API_VERSION, SPEC) "
                   "SELECT %(spec_hash)s, %(api_version)s, PARSE_JSON(%(spec)s)",
             {"spec_hash": h, "api_version": version, "spec": json.dumps(spec)})
    log.info("API spec %s stored (version %s)", h[:12], version)
    return version


# --- kits -----------------------------------------------------------------------------

def _staging_schema() -> str:
    return os.environ.get("FMDB_STAGING_SCHEMA", "FMDB_RAW_STAGING").upper()


def _bridge_exists(conn, staging: str) -> bool:
    row = _fetch_one(
        conn,
        "SELECT COUNT(*) FROM CAFC_DB.INFORMATION_SCHEMA.TABLES "
        "WHERE TABLE_SCHEMA = %(schema)s AND TABLE_NAME = %(table)s",
        {"schema": staging, "table": BRIDGE},
    )
    return bool(row and row[0])


def kit_candidates_sql(s: str, bridge: str | None, limit: int) -> str:
    club_filter = (f" WHERE c.FMDB_ID IN (SELECT TO_VARCHAR(FMDB_CLUB_ID) FROM {bridge})"
                   if bridge else " WHERE FALSE")
    parts = ", ".join(f"'{p}'" for p in KIT_PARTS)
    return (
        "SELECT KIT_KEY, PART, OWNER_TYPE, OWNER_FMDB_ID, URL, YEAR FROM ("
        "SELECT REGEXP_SUBSTR(p.value:svg::varchar, '/kit/([^/]+)\\\\.svg', 1, 1, 'e') AS KIT_KEY, "
        "p.key AS PART, o.OWNER_TYPE, o.FMDB_ID AS OWNER_FMDB_ID, p.value:svg::varchar AS URL, "
        "k.value:year::number AS YEAR FROM ("
        f"SELECT 'club' AS OWNER_TYPE, c.FMDB_ID, c.RECORD FROM ({_latest_sql(s, 'CLUBS', 'FMDB_ID, RECORD')}) c"
        f"{club_filter} "
        f"UNION ALL SELECT 'nation', n.FMDB_ID, n.RECORD FROM ({_latest_sql(s, 'NATIONS', 'FMDB_ID, RECORD')}) n"
        ") o, LATERAL FLATTEN(input => o.RECORD:kits) k, LATERAL FLATTEN(input => k.value) p "
        f"WHERE p.key IN ({parts}) AND p.value:svg IS NOT NULL) c "
        f"WHERE KIT_KEY IS NOT NULL AND NOT EXISTS (SELECT 1 FROM {s}.KITS x WHERE x.KIT_KEY = c.KIT_KEY) "
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY KIT_KEY ORDER BY YEAR DESC NULLS LAST) = 1 "
        f"ORDER BY YEAR DESC NULLS LAST LIMIT {int(limit)}"
    )


def _fetch_all(conn, sql: str) -> list:
    cur = conn.cursor()
    try:
        cur.execute(sql)
        return list(cur.fetchall())
    finally:
        cur.close()


def _byte_batches(rows: list[tuple], max_bytes: int):
    batch, size = [], 0
    for r in rows:
        n = sum(len(str(v).encode()) for v in r if v is not None)
        if batch and size + n > max_bytes:
            yield batch
            batch, size = [], 0
        batch.append(r)
        size += n
    if batch:
        yield batch


def load_kits(client, conn, schema: str, run_id: int, max_per_run: int = 3000,
              dry_run: bool = False) -> int:
    s = _schema(schema)
    staging = _schema(_staging_schema())
    bridge = f"{staging}.{BRIDGE}" if _bridge_exists(conn, _staging_schema()) else None
    if bridge is None:
        log.warning("kits: %s not built yet; clubs skipped, nations only (no club squad bridge)", BRIDGE)
    rows = _fetch_all(conn, kit_candidates_sql(s, bridge, max_per_run))[:max_per_run]
    if dry_run:
        log.info("kits: dry run, %d to fetch", len(rows))
        return len(rows)

    load_id = str(uuid.uuid4())
    out = []
    for key, part, owner_type, owner_id, url, _year in rows:
        try:
            svg = client.get_text(url)
        except Exception as e:  # one bad kit must not lose the rest
            log.warning("kits: %s failed: %s", key, type(e).__name__)
            continue
        out.append((key, part, owner_type, owner_id, svg, load_id))
    if rows and not out:
        # Some kits 404 ("No shirt svg available"); all of them failing is a real fault.
        raise RuntimeError(f"kits: all {len(rows)} fetches failed")
    if not out:
        return 0
    _execute(conn, "BEGIN")
    try:
        cur = conn.cursor()
        try:
            for batch in _byte_batches(out, KIT_INSERT_MAX_BYTES):
                cur.executemany(
                    f"INSERT INTO {s}.KITS (KIT_KEY, PART, OWNER_TYPE, OWNER_FMDB_ID, SVG, LOAD_ID) "
                    "VALUES (%s, %s, %s, %s, %s, %s)", batch)
        finally:
            cur.close()
        _execute(conn, "COMMIT")
    except Exception:
        try:
            _execute(conn, "ROLLBACK")
        except Exception:
            log.exception("kits: ROLLBACK failed")
        raise
    log.info("kits: %d stored (run %s)", len(out), run_id)
    return len(out)
