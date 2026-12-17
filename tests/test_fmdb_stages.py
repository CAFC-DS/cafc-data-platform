import re
from datetime import date

import pytest

from python.extract.fmdb import stages
from python.extract.fmdb.entities import ENTITIES
from python.extract.fmdb.store import EntityResult

SCHEMA = "FMDB_RAW"


class FakeClient:
    def __init__(self, pages=None, counts=None, texts=None, status=None, spec=None):
        self.pages = pages or {}
        self.counts = counts or {}
        self.texts = texts or {}
        self.status = status or {"apiVersion": "1.4"}
        self.spec = spec or {"openapi": "3.0.0", "paths": {}}
        self.calls = []

    WOMEN_PLAYERS = [[{"id": 7999}]]

    def _women_players(self, path, params):
        return path == "players" and (params or {}).get("sex") == "Female" and "players" not in self.pages

    def iter_pages(self, path, params=None):
        self.calls.append(("iter_pages", path, dict(params or {})))
        if self._women_players(path, params):
            yield from self.WOMEN_PLAYERS
            return
        key = (path, (params or {}).get("season"))
        yield from self.pages.get(key, self.pages.get(path, []))

    def count(self, path, params=None):
        self.calls.append(("count", path, dict(params or {})))
        if self._women_players(path, params):
            return 1
        return self.counts.get(path, 7)

    def get(self, path, params=None):
        self.calls.append(("get", path, dict(params or {})))
        return self.status if path == "status" else self.spec

    def get_text(self, url):
        self.calls.append(("get_text", url, {}))
        return self.texts.get(url, "<svg/>")


class Conn:
    """Records SQL; fetchone/fetchall scripted by regex."""

    def __init__(self, one=None, many=None):
        self.stmts, self.params = [], []
        self.one, self.many = one or {}, many or {}

    def cursor(self):
        conn = self

        class Cur:
            rowcount = 1
            _last = ""

            def __enter__(s):
                return s

            def __exit__(s, *a):
                return False

            def execute(s, sql, params=None):
                s._last = " ".join(sql.split())
                conn.stmts.append(s._last)
                conn.params.append(params)

            def executemany(s, sql, rows):
                s._last = " ".join(sql.split())
                conn.stmts.append(s._last)
                conn.params.append(list(rows))
                s.rowcount = len(conn.params[-1])

            def fetchone(s):
                for pat, val in conn.one.items():
                    if re.search(pat, s._last):
                        return val
                return None

            def fetchall(s):
                for pat, val in conn.many.items():
                    if re.search(pat, s._last):
                        return val
                return []

            def close(s):
                pass

        return Cur()

    def find(self, pattern):
        return [s for s in self.stmts if re.search(pattern, s)]


@pytest.fixture
def fake_store(monkeypatch):
    log = {"pages": [], "commits": [], "landings": []}

    class FakeLanding:
        def __init__(self, conn, schema, entity, load_id):
            self.entity, self.load_id, self.rows = entity, load_id, 0
            log["landings"].append(self)

        def write_page(self, records):
            log["pages"].append((self.entity.name, list(records)))
            self.rows += len(records)
            return len(records)

    def fake_commit(conn, schema, entity, load_id, run_id, api_version, rows_fetched, full,
                    min_ratio=0.9, watermark=None, started_at=None, womens_ids=None,
                    expected=None):
        log["commits"].append(dict(entity=entity.name, load_id=load_id, rows_fetched=rows_fetched,
                                   full=full, watermark=watermark, womens_ids=womens_ids,
                                   expected=expected))
        return EntityResult(entity.name, load_id, rows_fetched, rows_fetched)

    monkeypatch.setattr(stages, "Landing", FakeLanding)
    monkeypatch.setattr(stages, "commit_entity", fake_commit)
    monkeypatch.setattr(stages, "last_watermark", lambda conn, schema, entity: log.get("wm"))
    return log


def test_full_entity_pages_land_then_commit_once(fake_store):
    client = FakeClient(pages={"players": [[{"id": 1}, {"id": 2}], [{"id": 3}]]})
    res = stages.load_entity(client, Conn(), SCHEMA, ENTITIES["players"], run_id=5, api_version="1.4")
    assert [len(p) for _, p in fake_store["pages"]] == [2, 1]
    assert len(fake_store["commits"]) == 1
    c = fake_store["commits"][0]
    assert c["full"] is True and c["rows_fetched"] == 3 and c["womens_ids"] is None
    assert c["load_id"] == fake_store["landings"][0].load_id
    assert ("iter_pages", "players", {"sex": "Male"}) in client.calls
    assert res.rows_fetched == 3


@pytest.mark.parametrize("name,ref", [("persons", "clubs"), ("officials", "clubsCompetitions")])
def test_women_filtered_entities_fetch_female_ids(fake_store, name, ref):
    client = FakeClient(pages={ref: [[{"id": 9001}, {"id": 9002}]], ENTITIES[name].endpoint: [[{"id": 1}]]},
                        counts={ref: 2})
    stages.load_entity(client, Conn(), SCHEMA, ENTITIES[name], run_id=5, api_version="1.4")
    assert ("iter_pages", ref, {"gameType": "Female", "includeFields": "id"}) in client.calls
    assert set(fake_store["commits"][0]["womens_ids"]) == {"9001", "9002"}


def test_history_uses_stored_watermark_and_records_new_max(fake_store):
    fake_store["wm"] = 1_000_000_000_000
    client = FakeClient(pages={"historicalValues": [[{"id": 1, "updated": 1_000_000_500_000},
                                                     {"id": 2, "updated": 1_000_000_900_000}]]},
                        counts={"historicalValues": 2})
    stages.load_entity(client, Conn(), SCHEMA, ENTITIES["historical_values"], run_id=5, api_version="1")
    call = next(c for c in client.calls if c[0] == "iter_pages" and c[1] == "historicalValues")
    assert call[2]["updatedMajorThan"] == str(1_000_000_000_000 - 86_400_000)
    assert call[2]["type"] == "players"
    c = fake_store["commits"][0]
    assert c["full"] is False and c["watermark"] == 1_000_000_900_000


def test_history_keeps_watermark_when_nothing_new(fake_store):
    fake_store["wm"] = 5
    client = FakeClient(pages={"historicalValues": []}, counts={"historicalValues": 0})
    stages.load_entity(client, Conn(), SCHEMA, ENTITIES["historical_values"], run_id=5, api_version="1")
    assert fake_store["commits"][0]["watermark"] == 5


def test_history_full_history_ignores_watermark(fake_store):
    fake_store["wm"] = 5
    client = FakeClient(pages={"historicalValues": [[{"id": 1, "updated": 9}]]},
                        counts={"historicalValues": 1})
    stages.load_entity(client, Conn(), SCHEMA, ENTITIES["historical_values"], run_id=5,
                       api_version="1", full_history=True)
    call = next(c for c in client.calls if c[0] == "iter_pages" and c[1] == "historicalValues")
    assert "updatedMajorThan" not in call[2]


def test_appearances_pull_each_season_once(fake_store):
    today = date(2026, 12, 10)
    client = FakeClient(pages={"playerAppearances": [[{"id": 1}]]})
    stages.load_entity(client, Conn(), SCHEMA, ENTITIES["player_appearances"], run_id=5,
                       api_version="1", today=today)
    seasons = [c[2]["season"] for c in client.calls if c[0] == "iter_pages" and c[1] == "playerAppearances"]
    assert seasons == ["2026/2027", "2025/2026", "2026", "2025"]
    assert len(fake_store["commits"]) == 1 and fake_store["commits"][0]["full"] is False
    assert len({l.load_id for l in fake_store["landings"]}) == 1


def test_appearances_full_history_pulls_without_season(fake_store):
    client = FakeClient(pages={"playerAppearances": [[{"id": 1}]]})
    stages.load_entity(client, Conn(), SCHEMA, ENTITIES["player_appearances"], run_id=5,
                       api_version="1", full_history=True)
    calls = [c for c in client.calls if c[0] == "iter_pages" and c[1] == "playerAppearances"]
    assert len(calls) == 1 and "season" not in calls[0][2]


@pytest.mark.parametrize("name", ["players", "historical_values", "player_appearances", "persons"])
def test_dry_run_only_counts(fake_store, name):
    client = FakeClient()
    res = stages.load_entity(client, Conn(), SCHEMA, ENTITIES[name], run_id=5, api_version="1",
                             dry_run=True, today=date(2026, 12, 10))
    assert {c[0] for c in client.calls} == {"count"}
    assert not fake_store["pages"] and not fake_store["commits"] and not fake_store["landings"]
    assert res.rows_fetched > 0 and res.rows_new_version == 0


def test_api_spec_stored_only_when_changed():
    client = FakeClient(status={"apiVersion": "2.0"}, spec={"openapi": "3", "x": 1})
    known = Conn(one={r"FROM \S+\.API_SPECS WHERE SPEC_HASH": (1,)})
    assert stages.load_api_meta(client, known, SCHEMA) == "2.0"
    assert not known.find(r"^INSERT INTO")
    new = Conn()
    assert stages.load_api_meta(client, new, SCHEMA) == "2.0"
    ins = new.find(r"^INSERT INTO CAFC_DB\.FMDB_RAW\.API_SPECS ")
    assert len(ins) == 1
    p = new.params[new.stmts.index(ins[0])]
    assert p["api_version"] == "2.0" and len(p["spec_hash"]) == 64
    # same spec, different key order → same hash
    assert stages.spec_hash({"x": 1, "openapi": "3"}) == p["spec_hash"]


def _kit_rows(n):
    # (KIT_KEY, PART, OWNER_TYPE, OWNER_FMDB_ID, URL, YEAR) already ordered newest first by SQL
    return [(f"k{i}", "shirt", "club", "10", f"https://api.fmdb.pro/api/kit/k{i}.svg", 2030 - i)
            for i in range(n)]


def test_kits_skip_known_keys_and_respect_cap():
    conn = Conn(one={r"INFORMATION_SCHEMA\.TABLES": (1,)}, many={r"^SELECT .*KIT_KEY": _kit_rows(5)})
    client = FakeClient()
    n = stages.load_kits(client, conn, SCHEMA, run_id=5, max_per_run=3)
    assert n == 3
    fetched = [c[1] for c in client.calls if c[0] == "get_text"]
    assert fetched == [f"https://api.fmdb.pro/api/kit/k{i}.svg" for i in range(3)]
    sel = conn.find(r"^SELECT .*KIT_KEY")[0]
    assert "NOT IN (SELECT KIT_KEY FROM CAFC_DB.FMDB_RAW.KITS)" in sel or \
           "NOT EXISTS (SELECT 1 FROM CAFC_DB.FMDB_RAW.KITS" in sel
    assert "ORDER BY YEAR DESC" in sel and "INT_FMDB__CLUB_SQUAD_BRIDGE" in sel
    assert "LIMIT 3" in sel
    i_begin, i_commit = conn.stmts.index("BEGIN"), conn.stmts.index("COMMIT")
    ins = conn.find(r"^INSERT INTO CAFC_DB\.FMDB_RAW\.KITS ")
    assert len(ins) == 1 and i_begin < conn.stmts.index(ins[0]) < i_commit
    assert len(conn.params[conn.stmts.index(ins[0])]) == 3


def test_kits_inserts_chunked_by_bytes(monkeypatch):
    monkeypatch.setattr(stages, "KIT_INSERT_MAX_BYTES", 2500)
    conn = Conn(one={r"INFORMATION_SCHEMA\.TABLES": (1,)}, many={r"^SELECT .*KIT_KEY": _kit_rows(5)})
    client = FakeClient(texts={f"https://api.fmdb.pro/api/kit/k{i}.svg": "x" * 1000 for i in range(5)})
    assert stages.load_kits(client, conn, SCHEMA, run_id=5) == 5
    ins = [i for i, s in enumerate(conn.stmts) if s.startswith("INSERT INTO CAFC_DB.FMDB_RAW.KITS ")]
    assert [len(conn.params[i]) for i in ins] == [2, 2, 1]
    # still one transaction
    assert conn.stmts.count("BEGIN") == 1 and conn.stmts.count("COMMIT") == 1
    assert conn.stmts.index("BEGIN") < ins[0] and ins[-1] < conn.stmts.index("COMMIT")


def test_kits_every_fetch_failing_is_an_error():
    conn = Conn(one={r"INFORMATION_SCHEMA\.TABLES": (1,)}, many={r"^SELECT .*KIT_KEY": _kit_rows(3)})
    client = FakeClient()
    client.get_text = lambda url: (_ for _ in ()).throw(RuntimeError("404"))
    with pytest.raises(RuntimeError, match="kits: all 3"):
        stages.load_kits(client, conn, SCHEMA, run_id=5)


def test_kits_skipped_without_bridge(caplog):
    conn = Conn(one={r"INFORMATION_SCHEMA\.TABLES": (0,)}, many={r"^SELECT .*KIT_KEY": _kit_rows(2)})
    client = FakeClient()
    n = stages.load_kits(client, conn, SCHEMA, run_id=5)
    sel = conn.find(r"^SELECT .*KIT_KEY")[0]
    assert "INT_FMDB__CLUB_SQUAD_BRIDGE" not in sel  # nations only
    assert n == 2
    assert "bridge" in caplog.text.lower()


def test_kits_dry_run_fetches_nothing():
    conn = Conn(one={r"INFORMATION_SCHEMA\.TABLES": (1,)}, many={r"^SELECT .*KIT_KEY": _kit_rows(5)})
    client = FakeClient()
    assert stages.load_kits(client, conn, SCHEMA, run_id=5, max_per_run=3, dry_run=True) == 3
    assert not [c for c in client.calls if c[0] == "get_text"]
    assert not conn.find(r"^(INSERT|BEGIN)")


def test_min_row_ratio_read_from_env(fake_store, monkeypatch):
    seen = {}
    orig = stages.commit_entity

    def spy(*a, **kw):
        seen["min_ratio"] = kw.get("min_ratio")
        return orig(*a, **kw)

    monkeypatch.setattr(stages, "commit_entity", spy)
    monkeypatch.setenv("FMDB_MIN_ROW_RATIO", "0.75")
    client = FakeClient(pages={"players": [[{"id": 1}]]})
    stages.load_entity(client, Conn(), SCHEMA, ENTITIES["players"], run_id=5, api_version="1")
    assert seen["min_ratio"] == 0.75


def test_history_passes_api_count_to_commit(fake_store):
    fake_store["wm"] = 5
    client = FakeClient(pages={"historicalValues": [[{"id": 1, "updated": 900}, {"id": 2, "updated": 950}]]},
                        counts={"historicalValues": 3})
    stages.load_entity(client, Conn(), SCHEMA, ENTITIES["historical_values"], run_id=5, api_version="1")
    assert fake_store["commits"][0]["expected"] == 3
    count_call = next(c for c in client.calls if c[0] == "count" and c[1] == "historicalValues")
    pull_call = next(c for c in client.calls if c[0] == "iter_pages" and c[1] == "historicalValues")
    assert count_call[2] == pull_call[2]  # same filter, so like is compared with like


def test_full_pull_passes_api_count_to_commit(fake_store):
    client = FakeClient(pages={"players": [[{"id": 1}, {"id": 2}]]}, counts={"players": 2})
    stages.load_entity(client, Conn(), SCHEMA, ENTITIES["players"], run_id=5, api_version="1")
    assert fake_store["commits"][0]["expected"] == 2


def test_seasonal_count_is_sum_over_seasons(fake_store):
    client = FakeClient(pages={"playerAppearances": [[{"id": "a", "playerId": "1"}]]},
                        counts={"playerAppearances": 1})
    stages.load_entity(client, Conn(), SCHEMA, ENTITIES["player_appearances"], run_id=5,
                       api_version="1", today=date(2026, 12, 17))
    assert fake_store["commits"][0]["expected"] == 4  # 4 season forms x 1


@pytest.mark.parametrize("name,endpoint,key", [
    ("historical_values", "historicalValues", "typeId"),
    ("player_appearances", "playerAppearances", "playerId"),
])
def test_womens_players_dropped_before_landing(fake_store, name, endpoint, key):
    recs = [{"id": "r1", key: "100", "updated": 1}, {"id": "r2", key: "7001", "updated": 2}]
    client = FakeClient(pages={endpoint: [recs], "players": [[{"id": 7001}]]},
                        counts={endpoint: 2, "players": 1})
    stages.load_entity(client, Conn(), SCHEMA, ENTITIES[name], run_id=5, api_version="1",
                       full_history=True)
    assert ("iter_pages", "players", {"sex": "Female", "includeFields": "id"}) in client.calls
    landed = [r["id"] for n, page in fake_store["pages"] if n == name for r in page]
    assert landed == ["r1"]
    # rows_fetched / expected stay API-side counts, so they compare like with like
    assert fake_store["commits"][0]["rows_fetched"] == 2


def test_short_womens_id_list_refuses_to_load(fake_store):
    client = FakeClient(pages={"clubs": [[{"id": 9001}]], "persons": [[{"id": 1}]]},
                        counts={"clubs": 6417, "persons": 1})
    with pytest.raises(stages.GuardError, match="women"):
        stages.load_entity(client, Conn(), SCHEMA, ENTITIES["persons"], run_id=5, api_version="1")
    assert not fake_store["commits"] and not fake_store["pages"]


def test_history_full_count_commits(fake_store):
    fake_store["wm"] = 5
    client = FakeClient(pages={"historicalValues": [[{"id": 1, "updated": 900}]]},
                        counts={"historicalValues": 1})
    stages.load_entity(client, Conn(), SCHEMA, ENTITIES["historical_values"], run_id=5, api_version="1")
    assert fake_store["commits"][0]["watermark"] == 900
