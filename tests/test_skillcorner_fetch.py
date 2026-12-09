from python.extract.skillcorner import fetch
from python.extract.skillcorner.fetch import (
    DYNAMIC_EVENTS_PARAMS, GI_FAMILIES, GI_VARIANTS, PHYSICAL_PARAMS, fetch_dynamic_events, fetch_gi, fetch_physical,
)


class FakeClient:
    def __init__(self):
        self.calls = []

    def pages_cursor(self, path, params=None):
        self.calls.append(("pages_cursor", path, dict(params)))
        return [{"match_id": 1}]

    def pages_offset(self, path, params=None, limit=500):
        self.calls.append(("pages_offset", path, dict(params), limit))
        return [{"match_id": 1}]

    def get_csv(self, path, params=None):
        self.calls.append(("get_csv", path, params))
        return [{"event_id": "a"}]


def test_physical_params_exact():
    c = FakeClient()
    rows, params = fetch_physical(c, 1569)
    method, path, sent = c.calls[0]
    assert (method, path) == ("pages_cursor", "/physical/")
    assert sent == {**PHYSICAL_PARAMS, "competition_edition": 1569}
    assert PHYSICAL_PARAMS == {
        "group_by": "player,match", "average_per": "match", "response_format": "json",
        "data_version": "4.0", "period": "full,h1,h2", "possession": "all,tip,otip",
    }
    assert params == sent and rows == [{"match_id": 1}]


def test_gi_uses_family_variants():
    for family in GI_FAMILIES:
        c = FakeClient()
        fetch_gi(c, 1569, family)
        method, path, sent, limit = c.calls[0]
        assert method == "pages_offset" and limit == 10000
        assert path == f"/metrics/game_intelligence/{GI_FAMILIES[family]}/"
        assert sent["variants"] == GI_VARIANTS[family]
        assert sent["group_by"] == "player,match" and sent["average_per"] == "match"
        assert sent["data_version"] == "3" and sent["competition_edition"] == 1569


def test_variant_map_exact():
    assert GI_VARIANTS == {
        "off_ball_runs": "phase,obr_type",
        "passing_options": "phase,line_break_level,line_break_type",
        "player_possessions": "phase,pressure_intensity",
        "passes": "phase,line_break_level,line_break_type,obr_type,pressure_intensity",
        "on_ball_engagements": "phase,obe_type",
    }
    assert GI_FAMILIES["on_ball_engagements"] == "out_of_possession/on_ball_engagements"
    assert GI_FAMILIES["passes"] == "in_possession/passes"


def test_returned_params_have_no_token():
    _, p1 = fetch_physical(FakeClient(), 1)
    _, p2 = fetch_gi(FakeClient(), 1, "passes")
    assert "token" not in p1 and "token" not in p2


def test_dynamic_events_path():
    c = FakeClient()
    assert fetch_dynamic_events(c, 2088674) == [{"event_id": "a"}]
    assert c.calls[0][:2] == ("get_csv", "/match/2088674/dynamic_events/")


def test_dynamic_events_request_version_3():
    # Without data_version the API serves version 2, which lacks the EPV columns.
    c = FakeClient()
    fetch_dynamic_events(c, 2088674)
    assert c.calls[0][2] == {"data_version": "3"} == DYNAMIC_EVENTS_PARAMS


def test_matches_and_data_collections_paths():
    c = FakeClient()
    c.get_json = lambda path, params=None: c.calls.append(("get_json", path, params)) or {"x": 1}
    fetch.fetch_matches(c, 7)
    fetch.fetch_data_collections(c, 7)
    assert c.calls[0][:3] == ("pages_offset", "/matches/", {"competition_edition": 7})
    assert c.calls[1] == ("get_json", "/data_collections/", {"competition_edition": 7})
