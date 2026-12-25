import re
from datetime import date, datetime, timedelta

import pytest

from python.identity import fmdb_linker as fl
from python.identity.fmdb_linker import FmdbPlayer, classify

DOB = date(2001, 5, 4)


def P(fid="f1", wid=None, name="Jo Smith", common=None, dob=DOB):
    return FmdbPlayer(fmdb_id=fid, name=name, common_name=common, birth_date=dob, wyscout_id=wid)


def one(p, **kw):
    args = dict(overrides={}, wyscout_to_cafc={}, reep_wyscout_to_cafc={}, name_dob_to_cafc={})
    args.update(kw)
    return classify([p], **args)[0]


def test_override_wins():
    d = one(P(wid="w1"), overrides={"f1": 7}, wyscout_to_cafc={"w1": {8}})
    assert d.outcome == "OVERRIDE" and d.cafc_player_id == 7


def test_wyscout_direct_single_match():
    d = one(P(wid="w1"), wyscout_to_cafc={"w1": {8}}, name_dob_to_cafc={("josmith", DOB): {9}})
    assert d.outcome == "WYSCOUT" and d.cafc_player_id == 8 and d.candidates == []
    assert fl.CONFIDENCE["WYSCOUT"] == 100


def test_reep_used_when_no_direct():
    d = one(P(wid="w1"), reep_wyscout_to_cafc={"w1": {5}})
    assert d.outcome == "REEP" and d.cafc_player_id == 5


def test_name_dob_fallback():
    d = one(P(common="Jó  Smith"), name_dob_to_cafc={("josmith", DOB): {3}})
    assert d.outcome == "NAME_DOB" and d.cafc_player_id == 3


def test_name_dob_needs_birth_date():
    d = one(P(dob=None), name_dob_to_cafc={("josmith", None): {3}})
    assert d.outcome == "NONE"


def test_wyscout_two_cafc_ids_is_ambiguous():
    d = one(P(wid="w1"), wyscout_to_cafc={"w1": {8, 4}})
    assert d.outcome == "AMBIGUOUS" and d.cafc_player_id is None and d.candidates == [4, 8]


def test_name_dob_two_matches_is_ambiguous():
    d = one(P(), name_dob_to_cafc={("josmith", DOB): {3, 2}})
    assert d.outcome == "AMBIGUOUS" and d.candidates == [2, 3]


def test_wyscout_and_reep_disagree():
    d = one(P(wid="w1"), wyscout_to_cafc={"w1": {8}}, reep_wyscout_to_cafc={"w1": {5}})
    assert d.outcome == "WYSCOUT" and d.cafc_player_id == 8
    assert d.candidates == [5] and "reep" in d.note.lower()


def test_wyscout_and_reep_agree_no_note():
    d = one(P(wid="w1"), wyscout_to_cafc={"w1": {8}}, reep_wyscout_to_cafc={"w1": {8}})
    assert d.outcome == "WYSCOUT" and d.candidates == [] and d.note is None


def test_no_match_is_none_never_mint():
    d = one(P(wid="w9"))
    assert d.outcome == "NONE" and d.cafc_player_id is None
    assert "MINT" not in " ".join(fl.OUTCOMES)


def test_two_fmdb_players_on_one_cafc_player_are_ambiguous():
    # FMDB duplicates: same Wyscout id on two FMDB records -> neither is linked
    out = classify([P("f1", wid="w1"), P("f2", wid="w1")], overrides={},
                   wyscout_to_cafc={"w1": {100}}, reep_wyscout_to_cafc={}, name_dob_to_cafc={})
    assert [d.outcome for d in out] == ["AMBIGUOUS", "AMBIGUOUS"]
    assert all(d.cafc_player_id is None and d.candidates == [100] for d in out)


def test_cafc_player_already_linked_to_fmdb_is_not_linked_again():
    d = classify([P("f9", wid="w1")], overrides={}, wyscout_to_cafc={"w1": {100}},
                 reep_wyscout_to_cafc={}, name_dob_to_cafc={}, already_linked={100})[0]
    assert d.outcome == "AMBIGUOUS" and d.cafc_player_id is None and d.candidates == [100]


def test_override_still_wins_over_one_to_one_check():
    out = classify([P("f1", wid="w1"), P("f2", wid="w1")], overrides={"f1": 100},
                   wyscout_to_cafc={"w1": {100}}, reep_wyscout_to_cafc={}, name_dob_to_cafc={})
    assert [d.outcome for d in out] == ["OVERRIDE", "AMBIGUOUS"]


def test_run_reads_existing_fmdb_links():
    conn = conn_for()
    conn.many[r"SELECT DISTINCT CAFC_PLAYER_ID FROM CAFC_DB\.CORE\.PLAYER_IDENTITIES"] = [(100,)]
    res = fl.run(conn=conn, dry_run=True)
    assert conn.find(r"SELECT DISTINCT CAFC_PLAYER_ID FROM CAFC_DB\.CORE\.PLAYER_IDENTITIES WHERE SOURCE_SYSTEM = 'FMDB'")
    assert res["AMBIGUOUS"] >= 1


def test_players_read_filters_sex_after_latest_version():
    sql = fl._players_sql("FMDB_RAW")
    assert sql.index("QUALIFY") < sql.index("'Male'")


# --- run() with a fake connection ---------------------------------------------------

class Conn:
    def __init__(self, many=None, one_=None, fail=None):
        self.stmts, self.params = [], []
        self.many, self.one_ = many or {}, one_ or {}
        self.fail = fail or ()
        self.committed = 0

    def cursor(self):
        conn = self

        class Cur:
            _last = ""

            def __enter__(s):
                return s

            def __exit__(s, *a):
                return False

            def execute(s, sql, params=None):
                s._last = " ".join(sql.split())
                for pat in conn.fail:
                    if re.search(pat, s._last):
                        raise RuntimeError("missing object")
                conn.stmts.append(s._last)
                conn.params.append(params)

            def executemany(s, sql, rows):
                s.execute(sql)
                conn.params[-1] = list(rows)

            def fetchall(s):
                for pat, val in conn.many.items():
                    if re.search(pat, s._last):
                        return val
                return []

            def fetchone(s):
                for pat, val in conn.one_.items():
                    if re.search(pat, s._last):
                        return val
                return None

            def close(s):
                pass

        return Cur()

    def commit(self):
        self.committed += 1

    def close(self):
        pass

    def find(self, pattern):
        return [s for s in self.stmts if re.search(pattern, s)]


PLAYERS_SQL = r"FROM CAFC_DB\.FMDB_RAW\.PLAYERS"


def conn_for(n_wyscout=3, ambiguous=False, release_age_days=17, reep_rows=None, fail=None):
    fm = [(f"f{i}", "Name", None, DOB, f"w{i}") for i in range(n_wyscout)]
    fm.append(("fz", "Zed", None, DOB, "wz"))
    wy = [(f"w{i}", 100 + i) for i in range(n_wyscout)]
    if ambiguous:
        wy += [("wz", 1), ("wz", 2)]
    loaded = datetime.utcnow() - timedelta(days=release_age_days)
    many = {
        PLAYERS_SQL: fm,
        r"PLAYER_IDENTITY_OVERRIDES": [],
        r"FROM CAFC_DB\.IMPECT_RAW\.PLAYERS": wy,
        r"INT_REEP__PLAYER_PROVIDER_IDS": reep_rows if reep_rows is not None else [("wz", 55)],
        r"FROM CAFC_DB\.CORE\.PLAYERS": [],
    }
    one_ = {r"REEP_RAW\.RELEASES": (loaded,), r"MAX\(RUN_ID\)": (42,)}
    return Conn(many=many, one_=one_, fail=fail)


def test_players_read_is_men_only_unlinked_latest():
    conn = conn_for()
    fl.run(conn=conn, dry_run=True)
    sql = conn.find(PLAYERS_SQL)[0]
    assert "RECORD:sex::varchar = 'Male'" in sql
    assert "QUALIFY ROW_NUMBER() OVER (PARTITION BY FMDB_ID" in sql
    assert "SOURCE_SYSTEM = 'FMDB'" in sql
    assert "externalIds:hudlWyscoutId" in sql


def test_dry_run_writes_nothing():
    conn = conn_for()
    res = fl.run(conn=conn, dry_run=True)
    assert res["status"] == "DRY_RUN" and res["WYSCOUT"] == 3 and res["REEP"] == 1
    assert not conn.find(r"^(INSERT|UPDATE|BEGIN|DELETE)")


def test_guard_skips_apply():
    conn = conn_for(n_wyscout=2001)
    res = fl.run(conn=conn, dry_run=False, run_id=9, max_new=2000)
    assert res["status"] == "SKIPPED_GUARD"
    assert not conn.find(r"^INSERT")


def test_force_bypasses_guard():
    conn = conn_for(n_wyscout=2001)
    res = fl.run(conn=conn, dry_run=False, run_id=9, max_new=2000, force=True)
    assert res["status"] == "APPLIED"
    assert conn.find(r"^INSERT INTO CAFC_DB\.CORE\.PLAYER_IDENTITIES ")


def test_apply_writes_non_primary_rows():
    conn = conn_for(ambiguous=True, reep_rows=[])
    res = fl.run(conn=conn, dry_run=False, run_id=9)
    assert res["status"] == "APPLIED" and res["AMBIGUOUS"] == 1
    ins = conn.find(r"^INSERT INTO CAFC_DB\.CORE\.PLAYER_IDENTITIES ")
    assert len(ins) == 1
    sql = ins[0]
    assert "IS_PRIMARY" in sql and "FALSE" in sql and "'FMDB'" in sql and "SOURCE_CONTEXT" in sql
    rows = conn.params[conn.stmts.index(sql)]
    assert len(rows) == 3
    assert {r["context"] for r in rows} <= {"wyscout", "reep", "name_dob", "override"}
    assert {r["confidence"] for r in rows} == {100}
    b, c = conn.stmts.index("BEGIN"), conn.stmts.index("COMMIT")
    assert b < conn.stmts.index(sql) < c
    cands = conn.find(r"^INSERT INTO CAFC_DB\.CORE\.PLAYER_IDENTITY_CANDIDATES")
    assert len(cands) == 2 and all(b < conn.stmts.index(s) < c for s in cands)
    assert [conn.params[conn.stmts.index(s)]["src"] for s in cands] == ["FMDB", "FMDB"]


def test_disagreement_queues_reep_candidate():
    conn = conn_for(n_wyscout=1, reep_rows=[("w0", 77)])
    fl.run(conn=conn, dry_run=False, run_id=9)
    cands = conn.find(r"^INSERT INTO CAFC_DB\.CORE\.PLAYER_IDENTITY_CANDIDATES")
    assert len(cands) == 1
    p = conn.params[conn.stmts.index(cands[0])]
    assert p["cand"] == 77 and "reep" in p["reason"].lower()


def test_never_updates_identities():
    conn = conn_for(ambiguous=True)
    fl.run(conn=conn, dry_run=False)
    assert not conn.find(r"UPDATE \S*PLAYER_IDENTITIES")
    assert not conn.find(r"^(DELETE|MERGE|TRUNCATE)")
    # own envelope: INGESTION_RUNS opened as FMDB and closed
    assert conn.find(r"^INSERT INTO CAFC_DB\.CORE\.INGESTION_RUNS .*'FMDB'")
    assert conn.find(r"^UPDATE CAFC_DB\.CORE\.INGESTION_RUNS ")


@pytest.mark.parametrize("age,used", [(17, True), (59, True), (61, False)])
def test_reep_route_skipped_when_release_over_60_days_old(age, used):
    conn = conn_for(release_age_days=age)
    res = fl.run(conn=conn, dry_run=True)
    assert res["REEP"] == (1 if used else 0)
    assert bool(conn.find(r"INT_REEP__PLAYER_PROVIDER_IDS")) is used


def test_reep_route_skipped_when_model_missing():
    conn = conn_for(fail=[r"INT_REEP__PLAYER_PROVIDER_IDS"])
    res = fl.run(conn=conn, dry_run=True)
    assert res["REEP"] == 0 and res["status"] == "DRY_RUN"


def test_rollback_on_failure():
    conn = conn_for(fail=[r"^INSERT INTO CAFC_DB\.CORE\.PLAYER_IDENTITIES "])
    with pytest.raises(RuntimeError):
        fl.run(conn=conn, dry_run=False, run_id=9)
    assert "ROLLBACK" in conn.stmts and "COMMIT" not in conn.stmts
