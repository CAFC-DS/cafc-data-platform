"""Which SkillCorner seasons (competition editions) to pull, and when.

Licensed seasons are discovered live each run rather than hardcoded: the
licence changes without notice (Championship 2025/26 physical was withdrawn
in 2026 while its GI stayed available). Women's competitions are dropped here
so they are never requested (platform rule, decided 2026-05-31).
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import date
from typing import Any, Optional

PHYSICAL_COMPONENT = "physical"
GI_COMPONENT = "gi_in_possession"


@dataclass
class Edition:
    id: int
    name: str
    gender: str
    physical: bool
    gi: bool
    raw: Optional[dict] = None


def _licensed(client, component: str) -> list[dict]:
    return client.pages_offset("/competition_editions/",
                               {"user": "true", "component_permission_for": component})


def discover(client) -> list[Edition]:
    physical = {e["id"]: e for e in _licensed(client, PHYSICAL_COMPONENT)}
    gi = {e["id"]: e for e in _licensed(client, GI_COMPONENT)}
    out = []
    for eid in sorted(set(physical) | set(gi)):
        e = physical.get(eid) or gi[eid]
        gender = (e.get("competition") or {}).get("gender")
        if gender != "male":
            continue
        out.append(Edition(id=eid, name=e.get("name", ""), gender=gender,
                           physical=eid in physical, gi=eid in gi, raw=e))
    return out


QUIET_DAYS_BEFORE_FINISHED = 90


def season_state(matches: list[dict], today: Optional[date] = None) -> str:
    """'finished' only when every listed match is closed AND the latest match
    is at least 90 days old. The date rule is needed because for some leagues
    SkillCorner lists only matches already played (confirmed live 2026-12-08:
    Austria, Belgium, Scotland, Switzerland 26/27 mid-season, all 'closed'),
    and 90 days clears a winter break."""
    if not matches or any(m.get("status") != "closed" for m in matches):
        return "in_progress"
    dates = [date.fromisoformat(m["date_time"][:10]) for m in matches if m.get("date_time")]
    if dates and ((today or date.today()) - max(dates)).days < QUIET_DAYS_BEFORE_FINISHED:
        return "in_progress"
    return "finished"


def watermark_hash(data_collections: Any) -> str:
    return hashlib.sha256(json.dumps(data_collections, sort_keys=True).encode()).hexdigest()


def dataset_watermark(data_collections: Any, data_version: Optional[str]) -> str:
    """Watermark for one dataset's load: the season's data collections plus the
    API data version it was pulled with, so a version bump re-pulls finished
    seasons once."""
    return watermark_hash({"data_collections": data_collections, "data_version": data_version})


def needs_pull(state: str, current_hash: str, last_hash: Optional[str], full: bool) -> bool:
    return full or last_hash is None or state == "in_progress" or current_hash != last_hash
