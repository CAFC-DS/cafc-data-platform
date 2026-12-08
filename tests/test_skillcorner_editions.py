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


def test_season_state():
    assert season_state([{"status": "closed"}, {"status": "closed"}]) == "finished"
    assert season_state([{"status": "closed"}, {"status": "not_started"}]) == "in_progress"
    assert season_state([]) == "in_progress"


def test_needs_pull_matrix():
    assert needs_pull("finished", "h", "h", False) is False
    assert needs_pull("finished", "h2", "h", False) is True
    assert needs_pull("in_progress", "h", "h", False) is True
    assert needs_pull("finished", "h", None, False) is True
    assert needs_pull("finished", "h", "h", True) is True


def test_watermark_hash_is_key_order_independent():
    assert watermark_hash({"a": 1, "b": 2}) == watermark_hash({"b": 2, "a": 1})
    assert watermark_hash({"a": 1}) != watermark_hash({"a": 2})
