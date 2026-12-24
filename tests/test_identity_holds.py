from datetime import date

from python.identity import matcher
from python.identity.matcher import NewExternalPlayer, apply_decisions, classify_all, classify_one


def _ext(pid, name="Joe Bloggs", dob=date(2000, 1, 1)):
    return NewExternalPlayer("IMPECT", pid, name, dob)


def test_held_player_is_neither_linked_nor_minted():
    lookup = {("joebloggs", date(2000, 1, 1)): [7]}
    d = classify_one(_ext("1"), {}, lookup, holds={"1"})
    assert d.outcome == "HELD" and d.cafc_player_id is None


def test_override_beats_hold():
    d = classify_one(_ext("1"), {"1": 42}, {}, holds={"1"})
    assert d.outcome == "OVERRIDE" and d.cafc_player_id == 42


def test_unheld_players_classify_as_before():
    ds = classify_all([_ext("1"), _ext("2", "New Guy")], {}, {("joebloggs", date(2000, 1, 1)): [7]}, holds={"9"})
    assert [d.outcome for d in ds] == ["LINK_EXISTING", "MINT_NEW"]


def test_apply_writes_nothing_for_held(monkeypatch):
    calls = []

    class Cur:
        def executemany(self, *a, **k):
            calls.append(a)

        def execute(self, *a, **k):
            calls.append(a)

    monkeypatch.setattr(matcher.mint_mod, "mint_players_bulk", lambda *a, **k: calls.append("mint") or [])
    counts = apply_decisions(Cur(), [classify_one(_ext("1"), {}, {}, holds={"1"})], run_id=1)
    assert counts["HELD"] == 1 and calls == []


def test_fetch_holds_reads_held_and_ignored_and_tolerates_missing_table():
    class Cur:
        def __init__(self, fail):
            self.fail, self.sql = fail, ""

        def execute(self, sql, params=None):
            if self.fail:
                raise RuntimeError("no table")
            self.sql = sql

        def fetchall(self):
            return [("11",), (12,)]

    c = Cur(False)
    assert matcher.fetch_holds(c, "IMPECT") == {"11", "12"} and "'IGNORED'" in c.sql
    assert matcher.fetch_holds(Cur(True), "IMPECT") == set()


def test_trialist_is_held_not_minted():
    d = classify_one(NewExternalPlayer("IMPECT", "234837", "Trialist", None, "Trialist", "A"), {}, {})
    assert d.outcome == "HELD" and d.cafc_player_id is None


def test_dummy_youth_player_is_held():
    ext = NewExternalPlayer("IMPECT", "360320", "Seven Cambridge United UEighteen", None, "Dummy", "Seven Cambridge United UEighteen")
    assert classify_one(ext, {}, {}).outcome == "HELD"


def test_override_beats_placeholder_rule():
    assert classify_one(_ext("1", "Trialist"), {"1": 42}, {}).outcome == "OVERRIDE"


def test_names_containing_the_words_are_not_caught():
    assert classify_one(_ext("1", "Dummyson Trialistova"), {}, {}).outcome == "MINT_NEW"
