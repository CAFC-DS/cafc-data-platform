from python.extract.skillcorner import sync
from python.extract.skillcorner.client import SkillCornerError
from python.extract.skillcorner.editions import dataset_watermark, watermark_hash
from python.extract.skillcorner.fetch import GI_BASE_PARAMS, PHYSICAL_PARAMS

DC = {"version": 1}
PHYS_H = dataset_watermark(DC, PHYSICAL_PARAMS["data_version"])
GI_H = dataset_watermark(DC, GI_BASE_PARAMS["data_version"])


def _ed(eid, gender="male"):
    return {"id": eid, "name": f"ed {eid}", "competition": {"gender": gender}}


class FakeClient:
    """Canned SkillCorner API. physical/gi: licensed edition dicts.
    matches: {edition: [match dicts]}. fail: {(path_fragment, edition_or_match): status}."""

    token = "SECRET123"

    def __init__(self, physical, gi, matches, fail=None, events=None):
        self.physical, self.gi, self.matches = physical, gi, matches
        self.fail = fail or {}
        self.events = events or {}
        self.calls = []

    def _maybe_fail(self, path, key):
        for (frag, k), status in self.fail.items():
            if frag in path and k == key:
                raise SkillCornerError(f"SkillCorner {path}: HTTP {status}", status)

    def pages_offset(self, path, params=None, limit=500):
        params = params or {}
        self.calls.append((path, dict(params)))
        if path == "/competition_editions/":
            return self.physical if params["component_permission_for"] == "physical" else self.gi
        eid = params["competition_edition"]
        self._maybe_fail(path, eid)
        if path == "/matches/":
            return self.matches[eid]
        return [{"match_id": m["id"], "player_id": 1} for m in self.matches[eid]]

    def pages_cursor(self, path, params=None):
        self.calls.append((path, dict(params)))
        eid = params["competition_edition"]
        self._maybe_fail(path, eid)
        return [{"match_id": m["id"], "player_id": 1} for m in self.matches[eid]]

    def get_json(self, path, params=None):
        self.calls.append((path, dict(params or {})))
        return DC

    def get_csv(self, path, params=None):
        self.calls.append((path, params))
        mid = int(path.split("/")[2])
        self._maybe_fail(path, mid)
        return self.events.get(mid, [{"event_id": "e1", "match_id": str(mid)},
                                     {"event_id": "e2", "match_id": str(mid)}])


class FakeStore:
    def __init__(self, watermarks=None, status=None):
        self.watermarks = watermarks or {"physical": {}, "gi": {}}
        self.status = dict(status or {})
        self.fail_insert = None
        self.fail_status = False
        self.many_calls = []
        self.inserts = []
        self.statuses = []
        self.runs = []

    def insert_load(self, table, rows, meta):
        if self.fail_insert and table == self.fail_insert:
            raise RuntimeError("snowflake down")
        self.inserts.append((table, len(rows), dict(meta)))
        return len(rows)

    def insert_load_many(self, table, parts):
        if self.fail_insert and table == self.fail_insert:
            raise RuntimeError("snowflake down")
        self.many_calls.append(table)
        n = 0
        for rows, meta in parts:
            self.inserts.append((table, len(rows), dict(meta)))
            n += len(rows)
        return n

    def last_watermarks(self, dataset):
        return self.watermarks[dataset]

    def dynamic_events_status(self):
        return self.status

    def record_dynamic_status(self, rows):
        if self.fail_status:
            raise RuntimeError("status write failed")
        self.statuses.extend(rows)

    def open_run(self, triggered_by):
        self.runs.append(("open", triggered_by))
        return 99

    def close_run(self, run_id, status, notes=""):
        self.runs.append(("close", status))


def closed(*ids):
    return [{"id": i, "status": "closed"} for i in ids]


def tables_for(store, eid, table):
    return [i for i in store.inserts if i[0] == table and i[2]["competition_edition_id"] == eid]


def test_finished_season_with_same_watermark_is_skipped():
    client = FakeClient([_ed(890)], [_ed(890)], {890: closed(1, 2)})
    store = FakeStore({"physical": {890: PHYS_H}, "gi": {890: GI_H}}, status={1: "loaded", 2: "loaded"})
    summary = sync.run(client, store)
    assert tables_for(store, 890, "PHYSICAL_PLAYER_MATCH") == []
    assert tables_for(store, 890, "GI_PLAYER_MATCH") == []
    assert not any(p == "/physical/" for p, _ in client.calls)
    assert summary["failed"] == [] and store.runs[-1] == ("close", "SUCCESS")


def test_in_progress_season_always_pulled():
    matches = closed(1) + [{"id": 2, "status": "not_started"}]
    client = FakeClient([_ed(1569)], [_ed(1569)], {1569: matches})
    store = FakeStore({"physical": {1569: PHYS_H}, "gi": {1569: GI_H}})
    sync.run(client, store, dynamic_events=False)
    assert len(tables_for(store, 1569, "PHYSICAL_PLAYER_MATCH")) == 1
    gi = tables_for(store, 1569, "GI_PLAYER_MATCH")
    assert sorted(i[2]["gi_family"] for i in gi) == sorted(
        ["off_ball_runs", "passing_options", "player_possessions", "passes", "on_ball_engagements"])
    assert len({i[2]["load_id"] for i in gi}) == 1
    phys = tables_for(store, 1569, "PHYSICAL_PLAYER_MATCH")[0][2]
    assert phys["watermark_hash"] == PHYS_H and phys["data_version"] == "4.0"
    assert phys["ingestion_run_id"] == 99


def test_physical_repulled_when_data_version_changes():
    """A finished season loaded under an older physical version is pulled again
    under the new one; GI, whose version didn't change, is not."""
    client = FakeClient([_ed(890)], [_ed(890)], {890: closed(1, 2)})
    old = dataset_watermark(DC, "3.0.3")
    store = FakeStore({"physical": {890: old}, "gi": {890: GI_H}}, status={1: "loaded", 2: "loaded"})
    sync.run(client, store)
    phys = tables_for(store, 890, "PHYSICAL_PLAYER_MATCH")
    assert len(phys) == 1 and phys[0][2]["data_version"] == "4.0"
    assert phys[0][2]["watermark_hash"] == PHYS_H
    assert tables_for(store, 890, "GI_PLAYER_MATCH") == []


def test_gi_family_failure_inserts_nothing_for_that_edition():
    client = FakeClient([_ed(1), _ed(2)], [_ed(1), _ed(2)], {1: closed(10), 2: closed(20)},
                        fail={("player_possessions", 1): 503})
    store = FakeStore()
    summary = sync.run(client, store, dynamic_events=False)
    assert tables_for(store, 1, "GI_PLAYER_MATCH") == []
    assert len(tables_for(store, 2, "GI_PLAYER_MATCH")) == 5
    assert len(tables_for(store, 1, "PHYSICAL_PLAYER_MATCH")) == 1
    assert [(f[0], f[1]) for f in summary["failed"]] == [(1, "gi")]
    assert store.runs[-1] == ("close", "PARTIAL")


def test_physical_skipped_when_not_licensed():
    client = FakeClient([], [_ed(1216)], {1216: closed(5)})
    store = FakeStore()
    sync.run(client, store, dynamic_events=False)
    assert not any(p == "/physical/" for p, _ in client.calls)
    assert len(tables_for(store, 1216, "GI_PLAYER_MATCH")) == 5


def test_unlicensed_403_is_logged_not_fatal():
    client = FakeClient([_ed(1), _ed(2)], [], {1: closed(1), 2: closed(2)}, fail={("/physical/", 1): 403})
    store = FakeStore()
    summary = sync.run(client, store)
    assert len(tables_for(store, 2, "PHYSICAL_PLAYER_MATCH")) == 1
    assert summary["failed"][0][:2] == (1, "physical")


def test_dynamic_events_skip_done_and_record_http_status():
    client = FakeClient([], [_ed(7)], {7: closed(100, 200, 300)}, fail={("dynamic_events", 200): 400})
    store = FakeStore(status={100: "loaded"})
    summary = sync.run(client, store)
    fetched = [p for p, _ in client.calls if "dynamic_events" in p]
    assert fetched == ["/match/200/dynamic_events/", "/match/300/dynamic_events/"]
    assert [(s[0], s[2]) for s in store.statuses] == [(200, "http_400"), (300, "loaded")]
    ev = [i for i in store.inserts if i[0] == "GI_DYNAMIC_EVENTS"]
    assert len(ev) == 1 and ev[0][1] == 2 and "match_id" not in ev[0][2]
    assert summary["dynamic_matches_loaded"] == 1 and summary["dynamic_matches_no_data"] == 1
    assert summary["failed"] == []


def test_dynamic_events_from_an_older_version_are_refetched():
    client = FakeClient([], [_ed(7)], {7: closed(100, 200)})
    store = FakeStore(status={100: "loaded_old_version", 200: "loaded"})
    sync.run(client, store)
    fetched = [p for p, _ in client.calls if "dynamic_events" in p]
    assert fetched == ["/match/100/dynamic_events/"]
    ev = [i for i in store.inserts if i[0] == "GI_DYNAMIC_EVENTS"]
    assert len(ev) == 1 and ev[0][2]["data_version"] == "3"


def test_dynamic_events_only_closed_matches_in_gi_editions():
    client = FakeClient([_ed(8)], [_ed(7)],
                        {7: closed(1) + [{"id": 2, "status": "not_started"}], 8: closed(3)})
    store = FakeStore()
    sync.run(client, store)
    fetched = [p for p, _ in client.calls if "dynamic_events" in p]
    assert fetched == ["/match/1/dynamic_events/"]


def test_one_failing_match_does_not_block_later_matches():
    client = FakeClient([], [_ed(7)], {7: closed(1, 2)}, fail={("dynamic_events", 1): 503})
    store = FakeStore()
    summary = sync.run(client, store)
    fetched = [p for p, _ in client.calls if "dynamic_events" in p]
    assert fetched == ["/match/1/dynamic_events/", "/match/2/dynamic_events/"]
    assert [(s[0], s[2]) for s in store.statuses] == [(2, "loaded")]
    assert summary["failed"][-1][1] == "dynamic_events"
    assert store.runs[-1] == ("close", "PARTIAL")


def test_dynamic_step_stops_after_consecutive_failures():
    ids = list(range(1, 9))
    client = FakeClient([], [_ed(7)], {7: closed(*ids)}, fail={("dynamic_events", i): 503 for i in ids})
    store = FakeStore()
    sync.run(client, store)
    fetched = [p for p, _ in client.calls if "dynamic_events" in p]
    assert len(fetched) == sync.MAX_CONSECUTIVE_DYNAMIC_FAILURES


def test_retry_missing_refetches_http_status_matches():
    client = FakeClient([], [_ed(7)], {7: closed(100, 200)})
    store = FakeStore(status={100: "loaded", 200: "http_404"})
    sync.run(client, store, retry_missing=True)
    fetched = [p for p, _ in client.calls if "dynamic_events" in p]
    assert fetched == ["/match/200/dynamic_events/"]


def test_dry_run_writes_nothing():
    client = FakeClient([_ed(1)], [_ed(1)], {1: closed(1)})
    store = FakeStore()
    summary = sync.run(client, store, dry_run=True)
    assert store.inserts == [] and store.runs == [] and store.statuses == []
    assert not any(p in ("/physical/",) or "dynamic_events" in p or "game_intelligence" in p
                   for p, _ in client.calls)
    assert summary["plan"] == [{"edition": 1, "name": "ed 1", "state": "finished",
                                "physical": True, "gi": True}]


def test_womens_edition_never_requested():
    client = FakeClient([_ed(1), _ed(1573, "female")], [_ed(1573, "female")], {1: closed(1), 1573: closed(9)})
    store = FakeStore()
    sync.run(client, store)
    for path, params in client.calls:
        assert params is None or params.get("competition_edition") != 1573
        assert "/match/9/" not in path


def test_editions_filter():
    client = FakeClient([_ed(1), _ed(2)], [], {1: closed(1), 2: closed(2)})
    store = FakeStore()
    sync.run(client, store, editions=[2])
    assert tables_for(store, 1, "MATCHES") == [] and len(tables_for(store, 2, "MATCHES")) == 1


def test_failure_message_never_contains_token():
    client = FakeClient([_ed(1)], [], {1: closed(1)})

    def boom(path, params=None):
        raise RuntimeError("bad url ?token=SECRET123")

    client.pages_cursor = boom
    store = FakeStore()
    summary = sync.run(client, store)
    assert "SECRET123" not in repr(summary)


def test_recent_quality_400_retried_automatically_old_and_403_not():
    from datetime import date, timedelta
    recent = (date.today() - timedelta(days=5)).isoformat()
    old = (date.today() - timedelta(days=60)).isoformat()
    matches = [{"id": 1, "status": "closed", "date_time": f"{recent}T15:00:00Z"},
               {"id": 2, "status": "closed", "date_time": f"{old}T15:00:00Z"},
               {"id": 3, "status": "closed", "date_time": f"{recent}T15:00:00Z"}]
    client = FakeClient([], [_ed(7)], {7: matches})
    store = FakeStore(status={1: "http_400", 2: "http_400", 3: "http_403"})
    sync.run(client, store)
    fetched = [p for p, _ in client.calls if "dynamic_events" in p]
    assert fetched == ["/match/1/dynamic_events/"]


def test_dynamic_events_written_in_batches_with_status_after_each_batch():
    client = FakeClient([], [_ed(7)], {7: closed(1, 2, 3)})
    store = FakeStore()
    sync.run(client, store, dynamic_batch=2)
    ev = [i for i in store.inserts if i[0] == "GI_DYNAMIC_EVENTS"]
    assert [i[1] for i in ev] == [4, 2]
    assert [(s[0], s[2], s[3]) for s in store.statuses] == [(1, "loaded", 2), (2, "loaded", 2), (3, "loaded", 2)]


def test_failed_batch_insert_records_no_status_and_marks_partial():
    client = FakeClient([], [_ed(7)], {7: closed(1, 2)})
    store = FakeStore()
    store.fail_insert = "GI_DYNAMIC_EVENTS"
    summary = sync.run(client, store, dynamic_batch=10)
    assert store.statuses == []
    assert summary["failed"][-1][1] == "dynamic_events"
    assert summary["dynamic_matches_loaded"] == 0


def test_gi_families_inserted_in_one_atomic_call():
    client = FakeClient([], [_ed(1)], {1: closed(10)})
    store = FakeStore()
    sync.run(client, store, dynamic_events=False)
    assert store.many_calls == ["GI_PLAYER_MATCH"]
    assert len(tables_for(store, 1, "GI_PLAYER_MATCH")) == 5


def test_gi_insert_failure_leaves_no_gi_rows_and_partial():
    client = FakeClient([], [_ed(1)], {1: closed(10)})
    store = FakeStore()
    store.fail_insert = "GI_PLAYER_MATCH"
    summary = sync.run(client, store, dynamic_events=False)
    assert tables_for(store, 1, "GI_PLAYER_MATCH") == []
    assert summary["failed"] == [(1, "gi", summary["failed"][0][2])]
    assert store.runs[-1] == ("close", "PARTIAL")


def test_status_write_failure_is_recorded_and_run_closed():
    client = FakeClient([], [_ed(7)], {7: closed(1)})
    store = FakeStore()
    store.fail_status = True
    summary = sync.run(client, store)
    assert summary["failed"][-1][1] == "dynamic_events"
    assert store.runs[-1] == ("close", "PARTIAL")


def test_unexpected_store_error_closes_run_failed_and_reraises():
    import pytest
    client = FakeClient([_ed(1)], [], {1: closed(1)})
    store = FakeStore()

    def boom(retry=None):
        raise RuntimeError("snowflake gone")

    store.dynamic_events_status = boom
    with pytest.raises(RuntimeError):
        sync.run(client, store)
    assert store.runs[-1] == ("close", "FAILED")
