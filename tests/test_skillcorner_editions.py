from datetime import date

from python.extract.skillcorner.editions import (
    Edition, discover, needs_pull, season_state, watermark_hash,
)


def _ed(eid, gender="male", name=None):
    return {"id": eid, "name": name or f"ed {eid}", "competition": {"gender": gender}}


class FakeClient:
    def __init__(self, by_component):
        self.by_component = by_component
        self.calls = []

    def pages_offset(self, path, params=None, limit=500):
        self.calls.append((path, params))
        assert path == "/competition_editions/"
        assert params["user"] == "true"
        return self.by_component[params["component_permission_for"]]


def test_discover_merges_flags_and_drops_womens():
    client = FakeClient({
        "physical": [_ed(890), _ed(1573, "female")],
        "gi_in_possession": [_ed(890), _ed(1216), _ed(1573, "female")],
    })
    eds = discover(client)
    assert [(e.id, e.physical, e.gi) for e in eds] == [(890, True, True), (1216, False, True)]
    assert all(isinstance(e, Edition) and e.gender == "male" for e in eds)


TODAY = date(2026, 12, 8)


def _m(status, day):
    return {"status": status, "date_time": f"{day}T15:00:00Z"}


def test_season_state():
    old = [_m("closed", "2025-05-01"), _m("closed", "2025-05-24")]
    assert season_state(old, TODAY) == "finished"
    assert season_state([_m("closed", "2025-05-01"), _m("not_started", "2025-05-24")], TODAY) == "in_progress"
    assert season_state([], TODAY) == "in_progress"


def test_season_with_only_played_matches_listed_is_in_progress_until_quiet_90_days():
    # SkillCorner lists only played matches for some leagues (e.g. Austria 26/27 live 2026-12-08).
    recent = [_m("closed", "2026-08-01"), _m("closed", "2026-11-30")]
    assert season_state(recent, TODAY) == "in_progress"
    assert season_state([_m("closed", "2026-09-09")], TODAY) == "finished"
    assert season_state([_m("closed", "2026-09-10")], TODAY) == "in_progress"


def test_needs_pull_matrix():
    assert needs_pull("finished", "h", "h", False) is False
    assert needs_pull("finished", "h2", "h", False) is True
    assert needs_pull("in_progress", "h", "h", False) is True
    assert needs_pull("finished", "h", None, False) is True
    assert needs_pull("finished", "h", "h", True) is True


def test_watermark_hash_is_key_order_independent():
    assert watermark_hash({"a": 1, "b": 2}) == watermark_hash({"b": 2, "a": 1})
    assert watermark_hash({"a": 1}) != watermark_hash({"a": 2})
