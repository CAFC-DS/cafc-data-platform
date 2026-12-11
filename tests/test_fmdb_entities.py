from datetime import date

from python.extract.fmdb.entities import ENTITIES, Entity, appearance_seasons, history_params

ALL_ENDPOINTS = {
    "clubs", "clubsCompetitions", "continents", "countries", "coverage", "formations",
    "historicalValues", "nationPlayerAppearances", "nations", "nationsCompetitions",
    "officials", "persons", "playerAppearances", "players", "regions", "stadiums",
}


def test_covers_every_data_endpoint():
    assert {e.endpoint for e in ENTITIES.values()} == ALL_ENDPOINTS
    assert len(ENTITIES) == len(ALL_ENDPOINTS)
    assert all(k == e.name for k, e in ENTITIES.items())
    assert all(e.table == e.table.upper() for e in ENTITIES.values())


def test_players_male_only():
    assert ENTITIES["players"].params == {"sex": "Male"}


def test_persons_unfiltered_with_staff_exclusion():
    p = ENTITIES["persons"]
    assert "sex" not in p.params and p.params == {}
    assert p.exclude_womens_club_staff is True
    assert ENTITIES["officials"].exclude_womens_only_officials is True
    assert ENTITIES["officials"].params == {}


def test_game_type_not_female():
    for k in ("clubs", "club_competitions", "nation_competitions", "nation_player_appearances", "coverage"):
        assert ENTITIES[k].params == {"gameTypeNot": "Female"}, k


def test_modes_and_unfiltered():
    for k in ("continents", "regions", "countries", "nations", "stadiums", "formations", "officials", "persons"):
        assert ENTITIES[k].mode == "full"
    for k in ("continents", "regions", "countries", "nations", "stadiums", "formations"):
        assert ENTITIES[k].params == {}
    h = ENTITIES["historical_values"]
    assert (h.endpoint, h.mode, h.params) == ("historicalValues", "incremental", {"type": "players"})
    a = ENTITIES["player_appearances"]
    assert (a.endpoint, a.mode) == ("playerAppearances", "seasonal")
    assert ENTITIES["club_competitions"].endpoint == "clubsCompetitions"


def test_entity_frozen_defaults():
    e = Entity("x", "x", "X", {}, "full")
    assert e.exclude_womens_club_staff is False and e.exclude_womens_only_officials is False


def test_history_params():
    assert history_params(None) == {}
    assert history_params(1_000_000_000_000)["updatedMajorThan"] == "999913600000"


def test_appearance_seasons():
    assert appearance_seasons(date(2026, 6, 30)) == ["2025/2026", "2024/2025", "2026", "2025"]
    assert appearance_seasons(date(2026, 7, 1)) == ["2026/2027", "2025/2026", "2026", "2025"]
    assert appearance_seasons(date(2026, 12, 10)) == ["2026/2027", "2025/2026", "2026", "2025"]
