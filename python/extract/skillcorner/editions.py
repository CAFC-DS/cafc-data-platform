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


def season_state(matches: list[dict]) -> str:
    if matches and all(m.get("status") == "closed" for m in matches):
        return "finished"
    return "in_progress"


def watermark_hash(data_collections: Any) -> str:
    return hashlib.sha256(json.dumps(data_collections, sort_keys=True).encode()).hexdigest()


def needs_pull(state: str, current_hash: str, last_hash: Optional[str], full: bool) -> bool:
    return full or last_hash is None or state == "in_progress" or current_hash != last_hash
