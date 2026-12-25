"""Link-only identity linker for FMDB players.

For each men's FMDB player not yet in CORE.PLAYER_IDENTITIES (SOURCE_SYSTEM='FMDB'):

  1. OVERRIDE  a PLAYER_IDENTITY_OVERRIDES row wins.
  2. WYSCOUT   FMDB externalIds.hudlWyscoutId = IMPECT_RAW.PLAYERS.WYSCOUT_ID whose
               IMPECT id is linked to exactly one CAFC id.
  3. REEP      FMDB Wyscout id -> Reep player -> IMPECT id -> exactly one CAFC id.
               Only when the latest loaded Reep release is under 60 days old.
  4. NAME_DOB  normalised common name + date of birth against CORE.PLAYERS.
  Several candidates at a step -> AMBIGUOUS (PLAYER_IDENTITY_CANDIDATES, no link).
  WYSCOUT and REEP disagree -> WYSCOUT links, Reep's id is queued for review.
  Nothing -> NONE. This module never mints and never updates an identity row.

Rows written: IS_PRIMARY = FALSE, SOURCE_CONTEXT = method, MATCH_CONFIDENCE
100 / 95 / 80 (override 100). One transaction per apply. A run adding more than
max_new links is skipped unless force=True (manual first apply only).
"""
from __future__ import annotations

import argparse
import logging
import os
import re
import sys
import uuid
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Literal

from python.identity.candidates import queue_candidates
from python.identity.matcher import NewExternalPlayer, fetch_overrides, normalize_name

log = logging.getLogger("cafc.identity.fmdb_linker")

SOURCE = "FMDB"
OUTCOMES = ("OVERRIDE", "WYSCOUT", "REEP", "NAME_DOB", "AMBIGUOUS", "NONE")
Outcome = Literal["OVERRIDE", "WYSCOUT", "REEP", "NAME_DOB", "AMBIGUOUS", "NONE"]
LINKS = ("OVERRIDE", "WYSCOUT", "REEP", "NAME_DOB")
CONFIDENCE = {"OVERRIDE": 100, "WYSCOUT": 100, "REEP": 95, "NAME_DOB": 80}
CONTEXT = {"OVERRIDE": "override", "WYSCOUT": "wyscout", "REEP": "reep", "NAME_DOB": "name_dob"}
REEP_MAX_AGE = timedelta(days=60)
RUNS = "CAFC_DB.CORE.INGESTION_RUNS"
_IDENT = re.compile(r"^[A-Z][A-Z0-9_]*$")


@dataclass
class FmdbPlayer:
    fmdb_id: str
    name: str | None
    common_name: str | None
    birth_date: date | None
    wyscout_id: str | None


@dataclass
class LinkDecision:
    fmdb: FmdbPlayer
    outcome: Outcome
    cafc_player_id: int | None = None
    candidates: list[int] = field(default_factory=list)
    note: str | None = None


def _key(p: FmdbPlayer) -> tuple[str, date] | None:
    if p.birth_date is None:
        return None
    name = normalize_name(p.common_name or p.name)
    return (name, p.birth_date) if name else None


def classify(players: list[FmdbPlayer], overrides: dict[str, int],
             wyscout_to_cafc: dict[str, set[int]], reep_wyscout_to_cafc: dict[str, set[int]],
             name_dob_to_cafc: dict[tuple[str, date], set[int]],
             already_linked: set[int] | frozenset = frozenset()) -> list[LinkDecision]:
    out = _classify_each(players, overrides, wyscout_to_cafc, reep_wyscout_to_cafc,
                         name_dob_to_cafc)
    return _one_to_one(out, set(already_linked))


def _one_to_one(decisions: list[LinkDecision], already_linked: set[int]) -> list[LinkDecision]:
    """A CAFC player gets at most one FMDB link: a CAFC id already linked to FMDB, or
    chosen by more than one decision in this run, is not linked (overrides excepted)."""
    chosen = Counter(d.cafc_player_id for d in decisions
                     if d.outcome in LINKS and d.cafc_player_id is not None)
    out = []
    for d in decisions:
        cid = d.cafc_player_id
        if d.outcome in LINKS and d.outcome != "OVERRIDE" and cid is not None:
            if cid in already_linked:
                d = LinkDecision(d.fmdb, "AMBIGUOUS", None, [cid],
                                 "CAFC player already linked to another FMDB id")
            elif chosen[cid] > 1:
                d = LinkDecision(d.fmdb, "AMBIGUOUS", None, [cid],
                                 "several FMDB players resolve to this CAFC player")
        out.append(d)
    return out


def _classify_each(players, overrides, wyscout_to_cafc, reep_wyscout_to_cafc,
                   name_dob_to_cafc) -> list[LinkDecision]:
    out = []
    for p in players:
        if p.fmdb_id in overrides:
            out.append(LinkDecision(p, "OVERRIDE", int(overrides[p.fmdb_id])))
            continue
        direct = wyscout_to_cafc.get(p.wyscout_id, set()) if p.wyscout_id else set()
        reep = reep_wyscout_to_cafc.get(p.wyscout_id, set()) if p.wyscout_id else set()
        if len(direct) == 1:
            (cid,) = direct
            extra = sorted(reep - direct)
            note = f"reep disagrees with wyscout: {extra}" if extra else None
            out.append(LinkDecision(p, "WYSCOUT", cid, extra, note))
            continue
        if len(direct) > 1:
            out.append(LinkDecision(p, "AMBIGUOUS", None, sorted(direct), "wyscout id on several CAFC players"))
            continue
        if len(reep) == 1:
            out.append(LinkDecision(p, "REEP", next(iter(reep))))
            continue
        if len(reep) > 1:
            out.append(LinkDecision(p, "AMBIGUOUS", None, sorted(reep), "reep id on several CAFC players"))
            continue
        k = _key(p)
        nd = name_dob_to_cafc.get(k, set()) if k else set()
        if len(nd) == 1:
            out.append(LinkDecision(p, "NAME_DOB", next(iter(nd))))
        elif len(nd) > 1:
            out.append(LinkDecision(p, "AMBIGUOUS", None, sorted(nd), "name+dob on several CAFC players"))
        else:
            out.append(LinkDecision(p, "NONE"))
    return out


# --- reads ------------------------------------------------------------------------------

def _schema_env(var: str, default: str) -> str:
    v = os.environ.get(var, default).upper()
    if not _IDENT.match(v):
        raise ValueError(f"{var}={v!r} is not a plain schema name")
    return v


def _rows(cur, sql: str, params: dict | None = None) -> list:
    cur.execute(sql, params)
    return list(cur.fetchall())


def _players_sql(raw: str) -> str:
    # Latest version first, then the men-only filter, so a record whose latest version
    # is not 'Male' is left out rather than linked from an older version.
    return (
        "SELECT p.FMDB_ID, p.RECORD:name::varchar, p.RECORD:commonName::varchar, "
        "TRY_TO_DATE(LEFT(p.RECORD:dateOfBirth::varchar, 10)), "
        "NULLIF(TRIM(p.RECORD:externalIds:hudlWyscoutId::varchar), '') "
        f"FROM (SELECT FMDB_ID, RECORD FROM CAFC_DB.{raw}.PLAYERS "
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY FMDB_ID ORDER BY LOADED_AT DESC, LOAD_ID DESC) = 1) p "
        "WHERE p.RECORD:sex::varchar = 'Male' "
        "AND NOT EXISTS (SELECT 1 FROM CAFC_DB.CORE.PLAYER_IDENTITIES i "
        "WHERE i.SOURCE_SYSTEM = 'FMDB' AND i.SOURCE_PLAYER_ID = p.FMDB_ID)"
    )


def _fmdb_linked(cur) -> set[int]:
    return {int(r[0]) for r in _rows(cur,
        "SELECT DISTINCT CAFC_PLAYER_ID FROM CAFC_DB.CORE.PLAYER_IDENTITIES "
        "WHERE SOURCE_SYSTEM = 'FMDB'") if r[0] is not None}


def _index(rows) -> dict:
    idx: dict = defaultdict(set)
    for k, cid in rows:
        if k is not None and cid is not None:
            idx[str(k)].add(int(cid))
    return dict(idx)


def _wyscout_index(cur) -> dict[str, set[int]]:
    return _index(_rows(cur,
        "SELECT DISTINCT TRIM(p.WYSCOUT_ID), i.CAFC_PLAYER_ID "
        "FROM CAFC_DB.IMPECT_RAW.PLAYERS p JOIN CAFC_DB.CORE.PLAYER_IDENTITIES i "
        "ON i.SOURCE_SYSTEM = 'IMPECT' AND i.SOURCE_PLAYER_ID = TO_VARCHAR(p.ID) "
        "WHERE NULLIF(TRIM(p.WYSCOUT_ID), '') IS NOT NULL"))


def _reep_fresh(cur, now: datetime) -> bool:
    try:
        cur.execute("SELECT MAX(LOADED_AT) FROM CAFC_DB.REEP_RAW.RELEASES WHERE STATUS = 'LOADED'")
        row = cur.fetchone()
    except Exception as e:  # noqa: BLE001
        log.warning("Reep releases unreadable (%s); Reep route skipped", type(e).__name__)
        return False
    if not row or row[0] is None:
        log.warning("no Reep release loaded; Reep route skipped")
        return False
    age = now - row[0]
    if age > REEP_MAX_AGE:
        log.warning("latest Reep release is %d days old (limit 60); Reep route skipped", age.days)
        return False
    return True


def _reep_index(cur, now: datetime) -> dict[str, set[int]]:
    if not _reep_fresh(cur, now):
        return {}
    staging = _schema_env("REEP_STAGING_SCHEMA", "REEP_RAW_STAGING")
    try:
        return _index(_rows(cur,
            "SELECT DISTINCT TO_VARCHAR(r.WYSCOUT_ID), i.CAFC_PLAYER_ID "
            f"FROM CAFC_DB.{staging}.INT_REEP__PLAYER_PROVIDER_IDS r "
            "JOIN CAFC_DB.CORE.PLAYER_IDENTITIES i ON i.SOURCE_SYSTEM = 'IMPECT' "
            "AND i.SOURCE_PLAYER_ID = TO_VARCHAR(r.IMPECT_ID) "
            "WHERE r.WYSCOUT_ID IS NOT NULL AND r.IMPECT_ID IS NOT NULL"))
    except Exception as e:  # noqa: BLE001
        log.warning("Reep provider ids unreadable (%s); Reep route skipped", type(e).__name__)
        return {}


def _name_dob_index(cur) -> dict[tuple[str, date], set[int]]:
    idx: dict = defaultdict(set)
    for cid, name, dob in _rows(cur,
            "SELECT CAFC_PLAYER_ID, COALESCE(DISPLAY_NAME, FIRST_NAME || ' ' || LAST_NAME), "
            "BIRTH_DATE FROM CAFC_DB.CORE.PLAYERS WHERE BIRTH_DATE IS NOT NULL"):
        n = normalize_name(name)
        if n:
            idx[(n, dob)].add(int(cid))
    return dict(idx)


# --- writes -----------------------------------------------------------------------------

def _ext(p: FmdbPlayer) -> NewExternalPlayer:
    return NewExternalPlayer(SOURCE, p.fmdb_id, p.common_name or p.name or "", p.birth_date)


def _apply(cur, decisions: list[LinkDecision], run_id: int) -> None:
    links = [d for d in decisions if d.outcome in LINKS]
    cur.execute("BEGIN")
    try:
        if links:
            cur.executemany(
                "INSERT INTO CAFC_DB.CORE.PLAYER_IDENTITIES (CAFC_PLAYER_ID, SOURCE_SYSTEM, "
                "SOURCE_PLAYER_ID, SOURCE_NAME, SOURCE_BIRTH_DATE, SOURCE_CONTEXT, "
                "MATCH_CONFIDENCE, IS_PRIMARY) VALUES (%(cafc)s, 'FMDB', %(ext_id)s, %(name)s, "
                "%(dob)s, %(context)s, %(confidence)s, FALSE)",
                [{"cafc": d.cafc_player_id, "ext_id": d.fmdb.fmdb_id,
                  "name": d.fmdb.common_name or d.fmdb.name, "dob": d.fmdb.birth_date,
                  "context": CONTEXT[d.outcome], "confidence": CONFIDENCE[d.outcome]}
                 for d in links],
            )
        for d in decisions:
            if d.candidates and d.outcome in ("AMBIGUOUS", "WYSCOUT"):
                queue_candidates(cur, _ext(d.fmdb), d.candidates, run_id=run_id,
                                 match_reason=d.note or "fmdb: several candidates")
        cur.execute("COMMIT")
    except Exception:
        try:
            cur.execute("ROLLBACK")
        except Exception:  # noqa: BLE001
            log.exception("ROLLBACK failed")
        raise


def _open_run(cur) -> int:
    token = f"fmdb.identity {uuid.uuid4()}"
    cur.execute(f"INSERT INTO {RUNS} (SOURCE_SYSTEM, TRIGGERED_BY, NOTES) "
                "VALUES ('FMDB', 'fmdb_linker', %(token)s)", {"token": token})
    cur.execute(f"SELECT MAX(RUN_ID) FROM {RUNS} WHERE NOTES = %(token)s", {"token": token})
    return int(cur.fetchone()[0])


def _close_run(cur, run_id: int, status: str, notes: str) -> None:
    cur.execute(f"UPDATE {RUNS} SET STATUS = %(status)s, FINISHED_AT = CURRENT_TIMESTAMP(), "
                "NOTES = %(notes)s WHERE RUN_ID = %(rid)s",
                {"status": status, "notes": notes[:4000], "rid": run_id})


def run(conn=None, dry_run: bool = True, run_id: int | None = None, max_new: int = 2000,
        force: bool = False) -> dict:
    own_conn = conn is None
    if own_conn:
        from python import _snowflake
        conn = _snowflake.get_connection()
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    try:
        with conn.cursor() as cur:
            raw = _schema_env("FMDB_RAW_SCHEMA", "FMDB_RAW")
            players = [FmdbPlayer(str(r[0]), r[1], r[2], r[3], str(r[4]) if r[4] is not None else None)
                       for r in _rows(cur, _players_sql(raw))]
            decisions = classify(players, fetch_overrides(cur, SOURCE), _wyscout_index(cur),
                                 _reep_index(cur, now), _name_dob_index(cur), _fmdb_linked(cur))
            counts: dict = {o: 0 for o in OUTCOMES}
            for d in decisions:
                counts[d.outcome] += 1
            n_links = sum(counts[o] for o in LINKS)
            log.info("FMDB linker: %d unlinked men; %s", len(players), counts)

            if dry_run:
                return {**counts, "status": "DRY_RUN"}
            if n_links > max_new and not force:
                log.warning("FMDB linker: %d new links > guard %d; skipped (use --force for the "
                            "manual first apply)", n_links, max_new)
                return {**counts, "status": "SKIPPED_GUARD"}

            owns = run_id is None
            if owns:
                run_id = _open_run(cur)
            try:
                _apply(cur, decisions, run_id)
            except Exception as e:
                if owns:
                    _close_run(cur, run_id, "FAILED", f"{type(e).__name__}")
                raise
            if owns:
                _close_run(cur, run_id, "SUCCESS", f"links {n_links}; {counts}")
                conn.commit()
            return {**counts, "status": "APPLIED"}
    finally:
        if own_conn:
            conn.close()


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Link FMDB players to existing CAFC players (never mints).")
    ap.add_argument("--apply", action="store_true", help="write links (default: dry run)")
    ap.add_argument("--force", action="store_true", help="bypass the new-link guard (first apply)")
    ap.add_argument("--max-new", type=int,
                    default=int(os.environ.get("FMDB_IDENTITY_MAX_NEW_LINKS", "2000")))
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    res = run(dry_run=not a.apply, max_new=a.max_new, force=a.force)
    print(res)
    return 0


if __name__ == "__main__":
    sys.exit(main())
