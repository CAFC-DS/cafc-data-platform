"""FMDB entity configuration: endpoint, raw table, API filters, pull mode.

Women's competitions are excluded at the API where a filter exists
(``sex=Male``, ``gameTypeNot=Female``). ``persons`` and ``officials`` have no
such filter, so they are fetched unfiltered and trimmed at commit time (flags).
``historical_values`` and ``player_appearances`` ignore every sex/gameType filter,
so records whose player FMDB tags ``sex=Female`` are dropped before landing
(``womens_player_id_key`` names the record field holding the player id).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from typing import Literal

Mode = Literal["full", "incremental", "seasonal"]
NOT_FEMALE = {"gameTypeNot": "Female"}


@dataclass(frozen=True)
class Entity:
    name: str
    endpoint: str
    table: str
    params: dict = field(default_factory=dict)
    mode: Mode = "full"
    exclude_womens_club_staff: bool = False
    exclude_womens_only_officials: bool = False
    womens_player_id_key: str | None = None


def _e(name, endpoint, params=None, mode="full", **kw) -> Entity:
    return Entity(name, endpoint, name.upper(), dict(params or {}), mode, **kw)


ENTITIES: dict[str, Entity] = {
    e.name: e
    for e in (
        _e("continents", "continents"),
        _e("regions", "regions"),
        _e("countries", "countries"),
        _e("nations", "nations"),
        _e("club_competitions", "clubsCompetitions", NOT_FEMALE),
        _e("nation_competitions", "nationsCompetitions", NOT_FEMALE),
        _e("nation_player_appearances", "nationPlayerAppearances", NOT_FEMALE),
        _e("coverage", "coverage", NOT_FEMALE),
        _e("officials", "officials", exclude_womens_only_officials=True),
        _e("stadiums", "stadiums"),
        _e("formations", "formations"),
        _e("clubs", "clubs", NOT_FEMALE),
        _e("persons", "persons", exclude_womens_club_staff=True),
        _e("players", "players", {"sex": "Male"}),
        _e("historical_values", "historicalValues", {"type": "players"}, "incremental",
           womens_player_id_key="typeId"),
        _e("player_appearances", "playerAppearances", mode="seasonal",
           womens_player_id_key="playerId"),
    )
}


def history_params(watermark_ms: int | None, overlap_ms: int = 86_400_000) -> dict:
    if watermark_ms is None:
        return {}
    return {"updatedMajorThan": str(watermark_ms - overlap_ms)}


def appearance_seasons(today: date) -> list[str]:
    """Current and previous season, split form (Y/Y+1, new on 1 July) then calendar form."""
    y = today.year if today.month >= 7 else today.year - 1
    return [f"{y}/{y + 1}", f"{y - 1}/{y}", str(today.year), str(today.year - 1)]
