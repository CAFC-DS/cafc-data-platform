"""SkillCorner dataset fetchers: one function per raw table.

Physical and GI are pulled season-wide but grouped by (player, match), so
each returned row is one player's match. Each fetcher returns the request
params it used (never the token) so they can be stored next to the rows.

GI variants add contextual split columns to the same rows. Each family
accepts a different set (confirmed live 2026-12-08: the API 400s on a
variant a family doesn't support), so the map below is exact.
"""
from __future__ import annotations

from typing import Any

PHYSICAL_PARAMS = {
    "group_by": "player,match",
    "average_per": "match",
    "response_format": "json",
    "data_version": "4.0",
    "period": "full,h1,h2",
    "possession": "all,tip,otip",
}

GI_BASE_PARAMS = {
    "group_by": "player,match",
    "average_per": "match",
    "data_version": "3",
}
GI_PAGE_SIZE = 10000

# Without data_version the API serves dynamic events version 2 (no EPV columns).
DYNAMIC_EVENTS_PARAMS = {"data_version": "3"}

GI_FAMILIES = {
    "off_ball_runs": "in_possession/off_ball_runs",
    "passing_options": "in_possession/passing_options",
    "player_possessions": "in_possession/player_possessions",
    "passes": "in_possession/passes",
    "on_ball_engagements": "out_of_possession/on_ball_engagements",
}

GI_VARIANTS = {
    "off_ball_runs": "phase,obr_type",
    "passing_options": "phase,line_break_level,line_break_type",
    "player_possessions": "phase,pressure_intensity",
    "passes": "phase,line_break_level,line_break_type,obr_type,pressure_intensity",
    "on_ball_engagements": "phase,obe_type",
}


def fetch_physical(client, edition_id: int) -> tuple[list[dict], dict]:
    params = {**PHYSICAL_PARAMS, "competition_edition": edition_id}
    return client.pages_cursor("/physical/", params), params


def fetch_gi(client, edition_id: int, family: str) -> tuple[list[dict], dict]:
    params = {**GI_BASE_PARAMS, "variants": GI_VARIANTS[family], "competition_edition": edition_id}
    rows = client.pages_offset(f"/metrics/game_intelligence/{GI_FAMILIES[family]}/", params, limit=GI_PAGE_SIZE)
    return rows, params


def fetch_matches(client, edition_id: int) -> list[dict]:
    return client.pages_offset("/matches/", {"competition_edition": edition_id})


def fetch_data_collections(client, edition_id: int) -> Any:
    return client.get_json("/data_collections/", {"competition_edition": edition_id})


def fetch_dynamic_events(client, match_id: int) -> list[dict]:
    return client.get_csv(f"/match/{match_id}/dynamic_events/", dict(DYNAMIC_EVENTS_PARAMS))
