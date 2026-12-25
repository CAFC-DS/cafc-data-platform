import hashlib
import json

import pytest

from python.extract.wikimedia import photos

FP = "http://commons.wikimedia.org/wiki/Special:FilePath/"


class Resp:
    def __init__(self, payload, status=200):
        self._payload, self.status_code = payload, status

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class FakeSession:
    """Routes SPARQL POSTs and Commons GETs to handlers; records every call."""

    def __init__(self, sparql=None, commons=None):
        self.headers = {}
        self.calls = []
        self._sparql = sparql or (lambda qids: {})
        self._commons = commons or (lambda titles: {})
        self.queue = []  # status codes to return before the real answer

    def post(self, url, data=None, headers=None, timeout=None):
        self.calls.append(("POST", url, data))
        if self.queue:
            return Resp({}, self.queue.pop(0))
        qids = [t for t in data["query"].replace("{", " ").replace("}", " ").split() if t.startswith("wd:Q")]
        binds = [{"p": {"value": f"http://www.wikidata.org/entity/{q[3:]}"}, "img": {"value": FP + f}}
                 for q, files in ((q, self._sparql([x[3:] for x in qids]).get(q[3:], [])) for q in qids)
                 for f in files]
        return Resp({"results": {"bindings": binds}})

    def get(self, url, params=None, headers=None, timeout=None):
        self.calls.append(("GET", url, params))
        if self.queue:
            return Resp({}, self.queue.pop(0))
        titles = params["titles"].split("|")
        return Resp(self._commons(titles))


def commons_payload(info_by_title, normalized=None):
    pages = {}
    for i, t in enumerate(info_by_title):
        info = info_by_title[t]
        if info is None:
            pages[str(-1 - i)] = {"title": t, "missing": ""}
        else:
            pages[str(100 + i)] = {"title": t, "imageinfo": [info]}
    q = {"pages": pages}
    if normalized:
        q["normalized"] = normalized
    return {"query": q}


class Conn:
    def __init__(self, qids=(), current_pairs=(), files=(), missing_model=False):
        self.qids, self.pairs, self.files = list(qids), list(current_pairs), list(files)
        self.missing_model = missing_model
        self.stmts = []
        self.closed = False

    def cursor(self):
        conn = self

        class C:
            _rows = []

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, sql, params=None):
                sql = " ".join(sql.split())
                conn.stmts.append((sql, params))
                if "INT_REEP__CAFC_PLAYER_IDS" in sql:
                    if conn.missing_model:
                        err = Exception("002003 (42S02): SQL compilation error: Object does not exist")
                        err.errno, err.sqlstate = 2003, "42S02"
                        raise err
                    self._rows = [(q,) for q in conn.qids]
                elif sql.startswith("SELECT") and "ENTITY_IMAGES" in sql:
                    self._rows = conn.pairs
                elif sql.startswith("SELECT") and "COMMONS_FILES" in sql:
                    self._rows = conn.files
                elif "SELECT RUN_ID" in sql:
                    self._rows = [(99,)]
                else:
                    self._rows = []

            def fetchone(self):
                return self._rows[0] if self._rows else None

            def fetchall(self):
                return list(self._rows)

        return C()

    def close(self):
        self.closed = True

    def sql(self):
        return [s for s, _ in self.stmts]


def noop_sleep(_):
    pass


# --- p18_images --------------------------------------------------------------

def test_p18_batches_of_400_with_pause():
    sess = FakeSession()
    sleeps = []
    qids = [f"Q{i}" for i in range(1, 901)]
    photos.p18_images(sess, qids, sleep=sleeps.append)
    posts = [c for c in sess.calls if c[0] == "POST"]
    assert len(posts) == 3
    assert all(c[1] == "https://query.wikidata.org/sparql" for c in posts)
    assert len(sleeps) == 2 and all(s >= 1 for s in sleeps)
    assert posts[0][2]["format"] == "json"
    assert "wdt:P18" in posts[0][2]["query"]


def test_p18_decodes_file_names():
    sess = FakeSession(sparql=lambda q: {"Q1": ["Miles%20Leaburn%202023.jpg", "Se%CC%81an_x.png"]})
    out = photos.p18_images(sess, ["Q1", "Q2"], sleep=noop_sleep)
    assert out["Q1"] == sorted(["Miles Leaburn 2023.jpg", "Séan x.png"])
    assert "Q2" not in out


def test_p18_rejects_non_qids():
    with pytest.raises(ValueError):
        photos.p18_images(FakeSession(), ["Q1; DROP"], sleep=noop_sleep)


# --- commons_metadata --------------------------------------------------------

def test_commons_batches_of_50_and_flags_missing():
    def handler(titles):
        return commons_payload({t: (None if t == "File:gone.jpg" else {"url": "u", "width": 1}) for t in titles})

    sess = FakeSession(commons=handler)
    names = [f"f{i}.jpg" for i in range(119)] + ["gone.jpg"]
    sleeps = []
    out = photos.commons_metadata(sess, names, sleep=sleeps.append)
    gets = [c for c in sess.calls if c[0] == "GET"]
    assert len(gets) == 3 and len(sleeps) == 2
    assert gets[0][2]["prop"] == "imageinfo"
    assert gets[0][2]["iiprop"] == "extmetadata|size|mime|url"
    assert out["gone.jpg"] == {"missing": True}
    assert out["f0.jpg"]["url"] == "u"


def test_commons_maps_normalised_titles_back():
    def handler(titles):
        return commons_payload({"File:A b.jpg": {"url": "u"}},
                               normalized=[{"from": "File:A_b.jpg", "to": "File:A b.jpg"}])

    out = photos.commons_metadata(FakeSession(commons=handler), ["A_b.jpg"], sleep=noop_sleep)
    assert out["A_b.jpg"] == {"url": "u"}


def test_retries_on_429_then_succeeds_and_gives_up():
    sess = FakeSession(commons=lambda t: commons_payload({x: {"url": "u"} for x in t}))
    sess.queue = [429, 503]
    sleeps = []
    out = photos.commons_metadata(sess, ["a.jpg"], sleep=sleeps.append)
    assert out["a.jpg"] == {"url": "u"}
    assert len(sleeps) == 2 and sleeps[1] > sleeps[0]

    sess2 = FakeSession()
    sess2.queue = [500] * 10
    with pytest.raises(Exception):
        photos.commons_metadata(sess2, ["a.jpg"], sleep=noop_sleep)
    assert len([c for c in sess2.calls if c[0] == "GET"]) == 5


def test_user_agent_has_no_email():
    ua = photos.USER_AGENT
    assert ua == "cafc-data-platform/1.0 (internal data pipeline)"
    assert "@" not in ua
    assert photos.make_session().headers["User-Agent"] == ua


# --- run ---------------------------------------------------------------------

def inserts(conn, table):
    """All (sql, params) inserting into the given raw table."""
    return [(s, p) for s, p in conn.stmts if s.startswith("INSERT INTO") and table in s.split("(")[0]]


def test_run_appends_only_new_pairs_and_writes_removals():
    conn = Conn(qids=["Q1"], current_pairs=[("Q1", "x.jpg"), ("Q1", "y.jpg")],
                files=[("x.jpg", "h", 1)])
    sess = FakeSession(
        sparql=lambda q: {"Q1": ["x.jpg", "z.jpg"]},
        commons=lambda titles: commons_payload({t: {"url": "u", "extmetadata": {}} for t in titles}),
    )
    out = photos.run(conn=conn, session=sess, sleep=noop_sleep)
    assert out == {"qids": 1, "with_image": 1, "new_pairs": 1, "removed_pairs": 1, "files_refreshed": 1}

    (s, p), = inserts(conn, "ENTITY_IMAGES")
    assert "Q1" in p and "z.jpg" in p and "x.jpg" not in p
    (s, p), = inserts(conn, "ENTITY_IMAGE_REMOVALS")
    assert "Q1" in p and "y.jpg" in p

    sql = conn.sql()
    begin = sql.index("BEGIN")
    commit = sql.index("COMMIT")
    writes = [i for i, s in enumerate(sql) if s.startswith("INSERT INTO CAFC_DB.WIKIMEDIA_RAW")]
    assert writes and all(begin < i < commit for i in writes)
    assert sql.count("BEGIN") == 1
    # reads happen before BEGIN
    assert all(i < begin for i, s in enumerate(sql) if s.startswith("SELECT"))


def test_removals_only_for_checked_qids():
    conn = Conn(qids=["Q1"], current_pairs=[("Q1", "x.jpg"), ("Q9", "other.jpg")])
    sess = FakeSession(sparql=lambda q: {"Q1": ["x.jpg"]},
                       commons=lambda t: commons_payload({x: {"url": "u"} for x in t}))
    out = photos.run(conn=conn, session=sess, sleep=noop_sleep)
    assert out["removed_pairs"] == 0
    assert inserts(conn, "ENTITY_IMAGE_REMOVALS") == []


def test_qid_that_lost_all_images_is_removed():
    conn = Conn(qids=["Q1", "Q2"], current_pairs=[("Q1", "x.jpg")])
    sess = FakeSession(sparql=lambda q: {"Q2": ["y.jpg"]},
                       commons=lambda t: commons_payload({x: {"url": "u"} for x in t}))
    out = photos.run(conn=conn, session=sess, sleep=noop_sleep)
    assert out["removed_pairs"] == 1 and out["with_image"] == 1


def test_commons_refetch_only_new_or_older_than_90_days():
    conn = Conn(qids=["Q1"], current_pairs=[],
                files=[("fresh.jpg", "h", 10), ("stale.jpg", "h", 91), ("edge.jpg", "h", 90)])
    sess = FakeSession(sparql=lambda q: {"Q1": ["fresh.jpg", "stale.jpg", "edge.jpg", "new.jpg"]},
                       commons=lambda t: commons_payload({x: {"url": "u"} for x in t}))
    photos.run(conn=conn, session=sess, sleep=noop_sleep)
    gets = [c for c in sess.calls if c[0] == "GET"]
    fetched = sorted(t[5:] for c in gets for t in c[2]["titles"].split("|"))
    assert fetched == ["new.jpg", "stale.jpg"]


def test_unchanged_refresh_inserts_nothing_and_changed_inserts_version():
    info = {"url": "u", "width": 5}
    same = hashlib.sha256(json.dumps(info, sort_keys=True).encode()).hexdigest()
    assert photos.record_hash(info) == same
    conn = Conn(qids=["Q1"], files=[("a.jpg", same, 200), ("b.jpg", "old", 200)])
    sess = FakeSession(sparql=lambda q: {"Q1": ["a.jpg", "b.jpg"]},
                       commons=lambda t: commons_payload({x: info for x in t}))
    out = photos.run(conn=conn, session=sess, sleep=noop_sleep)
    (s, p), = inserts(conn, "COMMONS_FILES")
    assert "PARSE_JSON" in s and "b.jpg" in p and "a.jpg" not in p
    assert out["files_refreshed"] == 2


def test_missing_commons_file_is_not_stored():
    conn = Conn(qids=["Q1"])
    sess = FakeSession(sparql=lambda q: {"Q1": ["gone.jpg"]},
                       commons=lambda t: commons_payload({x: None for x in t}))
    photos.run(conn=conn, session=sess, sleep=noop_sleep)
    assert inserts(conn, "COMMONS_FILES") == []


def test_skips_when_reep_model_missing(caplog):
    conn = Conn(missing_model=True)
    sess = FakeSession()
    with caplog.at_level("INFO"):
        out = photos.run(conn=conn, session=sess, sleep=noop_sleep)
    assert out == {"qids": 0, "with_image": 0, "new_pairs": 0, "removed_pairs": 0, "files_refreshed": 0}
    assert sess.calls == []
    assert "INT_REEP__CAFC_PLAYER_IDS" in caplog.text
    assert "BEGIN" not in conn.sql()


def test_opens_and_closes_own_run_row():
    conn = Conn(qids=[])
    photos.run(conn=conn, session=FakeSession(), sleep=noop_sleep)
    opens = [(s, p) for s, p in conn.stmts if s.startswith("INSERT INTO CAFC_DB.CORE.INGESTION_RUNS")]
    assert "'WIKIMEDIA'" in opens[0][0] and opens[0][1]["by"] == "wikimedia.photos"
    closes = [p for s, p in conn.stmts if s.startswith("UPDATE CAFC_DB.CORE.INGESTION_RUNS")]
    assert closes[0]["status"] == "SUCCESS"
    assert not conn.closed


def test_given_run_id_is_not_touched():
    conn = Conn(qids=[])
    photos.run(conn=conn, run_id=7, session=FakeSession(), sleep=noop_sleep)
    assert not [s for s in conn.sql() if "INGESTION_RUNS" in s]


def test_failure_closes_run_failed_and_rolls_back():
    conn = Conn(qids=["Q1"])
    sess = FakeSession(sparql=lambda q: {"Q1": ["a.jpg"]},
                       commons=lambda t: (_ for _ in ()).throw(RuntimeError("boom")))
    with pytest.raises(RuntimeError):
        photos.run(conn=conn, session=sess, sleep=noop_sleep)
    closes = [p for s, p in conn.stmts if s.startswith("UPDATE CAFC_DB.CORE.INGESTION_RUNS")]
    assert closes[0]["status"] == "FAILED"
    assert "BEGIN" not in conn.sql()


def test_dry_run_writes_nothing():
    conn = Conn(qids=["Q1"])
    sess = FakeSession(sparql=lambda q: {"Q1": ["a.jpg"]},
                       commons=lambda t: commons_payload({x: {"url": "u"} for x in t}))
    out = photos.run(conn=conn, dry_run=True, session=sess, sleep=noop_sleep)
    assert out["new_pairs"] == 1
    assert not [s for s in conn.sql() if s.startswith(("INSERT", "UPDATE", "BEGIN"))]


# --- review round 1 ----------------------------------------------------------

def test_empty_batch_with_stored_pairs_fails_before_begin():
    conn = Conn(qids=["Q1", "Q2"], current_pairs=[("Q1", "x.jpg")])
    with pytest.raises(photos.GuardError):
        photos.run(conn=conn, session=FakeSession(), sleep=noop_sleep)  # empty result
    assert "BEGIN" not in conn.sql()
    closes = [p for s, p in conn.stmts if s.startswith("UPDATE CAFC_DB.CORE.INGESTION_RUNS")]
    assert closes[0]["status"] == "FAILED"


def test_empty_batch_without_stored_pairs_is_fine():
    conn = Conn(qids=["Q1"], current_pairs=[])
    out = photos.run(conn=conn, session=FakeSession(), sleep=noop_sleep)
    assert out["with_image"] == 0


def test_p18_reports_empty_batches():
    sess = FakeSession(sparql=lambda q: {"Q1": ["a.jpg"]})
    empty = []
    photos.p18_images(sess, ["Q1", "Q2", "Q3"], batch=1, sleep=noop_sleep, empty_batches=empty)
    assert empty == [["Q2"], ["Q3"]]


def test_large_removal_ratio_fails_before_begin():
    pairs = [(f"Q{i}", f"f{i}.jpg") for i in range(1, 101)]
    keep = {"Q1": ["f1.jpg"], "Q2": ["f2.jpg"], "Q3": ["f3.jpg"]}
    conn = Conn(qids=[q for q, _ in pairs], current_pairs=pairs)
    sess = FakeSession(sparql=lambda q: keep,
                       commons=lambda t: commons_payload({x: {"url": "u"} for x in t}))
    with pytest.raises(photos.GuardError):
        photos.run(conn=conn, session=sess, sleep=noop_sleep)
    assert "BEGIN" not in conn.sql()


def test_small_absolute_removals_pass_guard():
    pairs = [(f"Q{i}", f"f{i}.jpg") for i in range(1, 11)]
    conn = Conn(qids=["Q1", "Q2"], current_pairs=pairs[:2] + [("Q1", "old.jpg")])
    sess = FakeSession(sparql=lambda q: {"Q1": ["f1.jpg"], "Q2": ["f2.jpg"]},
                       commons=lambda t: commons_payload({x: {"url": "u"} for x in t}))
    assert photos.run(conn=conn, session=sess, sleep=noop_sleep)["removed_pairs"] == 1


def test_commons_insert_chunks_by_byte_budget():
    rows = [(f"f{i}", "x" * 1000, "h", "l") for i in range(10)]
    chunks = list(photos._chunk_by_bytes(rows, budget=3500, size=lambda r: len(r[1])))
    assert [len(c) for c in chunks] == [3, 3, 3, 1]
    big = [("a", "y" * 9000, "h", "l"), ("b", "z", "h", "l")]
    assert [len(c) for c in photos._chunk_by_bytes(big, budget=100, size=lambda r: len(r[1]))] == [1, 1]


def test_commons_inserts_split_when_records_are_large():
    info = {"url": "u", "blob": "x" * 300_000}
    conn = Conn(qids=["Q1"])
    sess = FakeSession(sparql=lambda q: {"Q1": ["a.jpg", "b.jpg", "c.jpg"]},
                       commons=lambda t: commons_payload({x: info for x in t}))
    photos.run(conn=conn, session=sess, sleep=noop_sleep)
    assert len(inserts(conn, "COMMONS_FILES")) == 3
    assert all(len(p[1]) < 600_000 for _, p in inserts(conn, "COMMONS_FILES"))
