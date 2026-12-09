# IMPECT refresh on Railway: implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Turn the Railway `impect-backfill` service into `impect-sync`. It runs three times a week and keeps IMPECT master data, match data (events, line-ups, player and squad KPIs, Championship set pieces), season KPIs, squad ratings and the dbt CORE/APP_COMPAT layer current from IMPECT's update and delete feeds.

**Architecture:** A new staged entrypoint, `railway_sync.py`, runs these stages in order. The dbt pre-pass isn't in the design; it's needed because `fixture_matcher` reads the dbt-built `CORE.CORE_SQUADS`.
1. catalogue
2. master data
3. player identity
4. enqueue changed matches
5. dbt pre-pass and fixture identity
6. drain the queue with the existing worker processes
7. season data (Sundays only)
8. dbt build

Each stage is idempotent and logs its own `INGESTION_RUNS` row. The existing match queue (`CORE.IMPECT_EVENT_BACKFILL_QUEUE`) stays the work engine. It gains `REASON`, `PRIORITY` and `COMPETITION_ID`, and its workers now also fetch match KPIs and Championship set pieces.

**Tech Stack:** Python 3.11, requests, snowflake-connector-python (+pandas), dbt-snowflake 1.8, pytest, Railway (Dockerfile build, cron).

**Spec:** `docs/superpowers/specs/2026-12-09-impect-weekly-refresh-design.md`

## Global Constraints

- **Competitions:** men's adult only. Women's are excluded everywhere (`competition.gender` contains FEMALE/WOMEN → skip).
- **Live refresh seasons:** `26/27`, `2026`, `2027` (env `SYNC_SEASONS`, default `26/27,2026,2027`).
- **Re-download scope:** the five-season men's plan, `python/extract/impect/backfill_plans/five_seasons_men.json`.
- **Feeds:** `since` older than ~30 days returns HTTP 403. Watermarks are re-read with a 1-hour overlap. A watermark older than 29 days triggers the full-scan fallback.
- **Run id lookup:** never `SELECT MAX(RUN_ID)`. Open runs with a uuid token in `NOTES` and select by that token.
- **Raw history:** never drop or truncate raw history tables (`EVENTS`, `MATCH_INFO`, `CHAMPIONSHIP_PLAYER_KPIS`, `ITERATION_*`). Per-iteration or per-match replace is `DELETE … WHERE <key> IN (…)` followed by insert, inside one transaction.
- **Identity:** CAFC player ids are append-only. No automatic CORE merges; IMPECT merges go to `CORE.IMPECT_MERGE_REVIEW`.
- **Identity guard:** skip the player-matcher apply if one run would mint more than `IDENTITY_MAX_NEW_PLAYERS` (default 300).
- **Schedule:** cron `0 7 * * 0,3,4` (UTC). The season stage runs only when the UTC weekday is Sunday. The drain stops claiming after `SYNC_MAX_MINUTES` (default 240).
- **Snowflake auth:** the PEM comes from `SNOWFLAKE_PRIVATE_KEY` (text, `\n` may be escaped). No key file in the image.
- **dbt:** prod target, `dbt build --target prod --select source:impect+ tag:skillcorner+`. A test failure doesn't fail the run; a model error does.
- **Tests:** run with `/Users/hashim.umarji/Projects/cafc-data-platform/.venv/bin/python -m pytest -q` from the worktree root.

## Review Focus

1. **Missed runs.** The service is down for over 29 days, so every feed watermark has aged out. Expected: each stage falls back to per-iteration scans, then resets its watermark, with no HTTP 403 crash. (Test in Task 5.)
2. **Championship overlap.** A match exists in both `CHAMPIONSHIP_PLAYER_KPIS` (old) and the new `MATCH_PLAYER_KPIS`. Expected: staging emits it once, from the new table, so the incremental MERGE never sees duplicate keys. (Test in Task 10.)
3. **Deleted while queued.** A match is deleted or merged by IMPECT while it's still `PENDING`. Expected: its queue row becomes `DELETED` and no worker claims it. (Test in Task 4.)
4. **Guard exceeded.** The matcher would mint more than the cap. Expected: no CORE writes, the dry-run counts are saved in the stage's run notes, the run continues, and the stage is reported as `SKIPPED_GUARD`. (Test in Task 7.)
5. **dbt partial failure.** A dbt model error with an otherwise good run. Expected: exit code 1 and the dbt log tail in the run notes. A dbt test failure alone gives exit code 0. (Test in Task 9.)

---

## File structure

```
python/_snowflake.py                         # Task 1: PEM-from-env support (same change as 31fae84)
python/extract/impect/
├── impect_api.py                            # Task 5: add feed helpers for players/squads/iterations/coaches/stadiums deletes
├── load_match_events.py                     # Task 11: _open_run uses own-row token
├── load_match_kpis.py          (new)        # Task 2: match player/squad KPIs fetch + replace
├── backfill_historical_match_events.py      # Tasks 3, 4: worker fetch/load + claim order
├── sync_queue.py               (new)        # Task 4: enqueue, priority, delete handling
├── feeds.py                    (new)        # Task 5: watermarks + fallback decision
├── master_data.py              (new)        # Task 6: catalogue + per-iteration master replace + merges
├── identity_stage.py           (new)        # Task 7: matcher guard + fixture matcher
├── season_data.py              (new)        # Task 8: season KPIs, squad ratings, KPI definitions
├── dbt_stage.py                (new)        # Task 9: profiles.yml from env + dbt commands
├── requeue_recalculated.py     (new)        # Task 12: one-off Nov-recalc requeue
└── railway_sync.py             (new)        # Task 11: staged orchestrator
snowflake/ddl/20261210_impect_sync.sql (new) # Task 1
dbt/models/staging/impect/
├── _sources.yml                             # Task 10: MATCH_PLAYER_KPIS, MATCH_SQUAD_KPIS
└── stg_impect__match_player_kpis.sql (new)  # Task 10
dbt/models/canonical/facts/core_player_fixture_kpis.sql   # Task 10
Dockerfile.impect               (new; replaces Dockerfile.backfill)   # Task 13
docs/impect-backfill-runbook.md → docs/impect-sync-runbook.md         # Task 13
tests/test_impect_*.py          (new, one per module)
```

---

### Task 1: Shared connection takes the PEM from env; DDL for new tables and queue columns

**Files:**
- Modify: `python/_snowflake.py` (key loading in `get_connection`)
- Create: `snowflake/ddl/20261210_impect_sync.sql`
- Test: `tests/test_snowflake_helper.py` (new; same tests as on branch `feature/skillcorner-railway`), `tests/test_impect_ddl.py`

**Interfaces:**
- Produces: `python._snowflake.get_connection(schema=None)` works with `SNOWFLAKE_PRIVATE_KEY` set and no key file.
- Produces these tables and columns:
  - `CAFC_DB.IMPECT_RAW.MATCH_PLAYER_KPIS`: `MATCHID, ITERATIONID, COMPETITIONID, SEASON, SCHEDULEDDATE, SQUADSIDE, SQUADID, PLAYERID, POSITION, PLAYDURATION, MATCHSHARE, KPIID, VALUE, INGESTION_RUN_ID, LOADED_AT`. The first 13 columns use the same names as `CHAMPIONSHIP_PLAYER_KPIS`.
  - `CAFC_DB.IMPECT_RAW.MATCH_SQUAD_KPIS`: `MATCHID, ITERATIONID, SQUADSIDE, SQUADID, KPIID, VALUE, INGESTION_RUN_ID, LOADED_AT`.
  - `CAFC_DB.CORE.IMPECT_MERGE_REVIEW`: `ENTITY, SOURCE_ID, MERGED_ID, CHANGE_TYPE, SEEN_AT, INGESTION_RUN_ID, RESOLVED_AT`.
  - Queue columns: `REASON VARCHAR DEFAULT 'backfill'`, `PRIORITY NUMBER DEFAULT 4`, `COMPETITION_ID NUMBER`.
  - The DDL also closes stuck runs: `UPDATE CORE.INGESTION_RUNS SET STATUS='ABANDONED', FINISHED_AT=CURRENT_TIMESTAMP() WHERE STATUS='RUNNING' AND STARTED_AT < DATEADD(day,-2,CURRENT_TIMESTAMP())`.

- [ ] **Step 1:** Copy the two tests from `feature/skillcorner-railway:tests/test_snowflake_helper.py` (`test_pem_text_env_is_used_without_a_key_file`, `test_key_file_path_still_works`). Write `tests/test_impect_ddl.py`:

```python
DDL = Path("snowflake/ddl/20261210_impect_sync.sql").read_text()

def test_new_tables_declared():
    for t in ("IMPECT_RAW.MATCH_PLAYER_KPIS", "IMPECT_RAW.MATCH_SQUAD_KPIS", "CORE.IMPECT_MERGE_REVIEW"):
        assert f"CREATE TABLE IF NOT EXISTS CAFC_DB.{t}" in DDL

def test_queue_columns_added_idempotently():
    for c in ("REASON", "PRIORITY", "COMPETITION_ID"):
        assert f"ADD COLUMN IF NOT EXISTS {c}" in DDL

def test_no_destructive_statements():
    assert not re.search(r"\b(DROP|TRUNCATE)\b", DDL, re.I)
```

- [ ] **Step 2:** Run `pytest -q tests/test_snowflake_helper.py tests/test_impect_ddl.py`. Expected: FAIL (no PEM branch; DDL file missing).
- [ ] **Step 3:** Port the PEM branch into `python/_snowflake.py`. Copy it byte-for-byte from commit `31fae84` so the later merge is clean. Write the DDL file.
- [ ] **Step 4:** Run the same command. Expected: PASS.
- [ ] **Step 5:** Apply the DDL in Snowflake with DEV_ROLE (additive only): `snow sql -f` or the repo's usual runner. Verify that `DESC TABLE CAFC_DB.CORE.IMPECT_EVENT_BACKFILL_QUEUE` lists `REASON, PRIORITY, COMPETITION_ID`.
- [ ] **Step 6:** Commit: `git add python/_snowflake.py snowflake/ddl/20261210_impect_sync.sql tests/test_snowflake_helper.py tests/test_impect_ddl.py && git commit -m "IMPECT sync: PEM-from-env connection, DDL for match KPIs, merge review, queue priority"`

---

### Task 2: Match player and squad KPIs

**Files:**
- Create: `python/extract/impect/load_match_kpis.py`
- Test: `tests/test_impect_match_kpis.py` (fixture: a trimmed real payload in `tests/fixtures/impect_player_kpis_268069.json`, 2 players × 3 KPIs per side)

**Interfaces:**
- Produces:
  - `fetch_rows(match_id: int, iteration_id: int, competition_id: int | None, season: str | None, scheduled_date: str | None, run_id: int) -> tuple[list[dict], list[dict]]`. Returns (player_rows, squad_rows). It calls `api.get_match_player_kpis` and `api.get_match_squad_kpis`, and does no database work, so it's safe in threads.
  - `replace_many(player_rows: list[dict], squad_rows: list[dict], match_ids: list[int], conn) -> tuple[int, int]`. It deletes those matches' rows from both tables and inserts the new rows via a temporary stage plus `INSERT … SELECT`. The caller commits.
  - The payload shape is: `data.squadHome|squadAway.{id, players[{id, position, playDuration, matchShare, kpis[{kpiId, value}]}]}`; squad KPIs are `data.squadHome|squadAway.{id, kpis[...]}`.

- [ ] **Step 1: Write the failing tests**

```python
def test_player_rows_flatten_one_row_per_player_position_kpi():
    players, squads = kpis.fetch_rows(268069, 2114, 41, "26/27", "2026-08-16T12:30:00Z", run_id=7)  # api monkeypatched to fixture
    assert len(players) == 12
    r = players[0]
    assert r["MATCHID"] == 268069 and r["SQUADSIDE"] == "HOME" and r["SQUADID"] == 2164
    assert r["PLAYERID"] == 5632 and r["POSITION"] == "DEFENSE_MIDFIELD"
    assert r["PLAYDURATION"] == 4410.079 and r["MATCHSHARE"] == 0.7808902
    assert r["KPIID"] == 0 and r["VALUE"] == 31.9 and r["INGESTION_RUN_ID"] == 7

def test_squad_rows_flatten():
    _, squads = kpis.fetch_rows(268069, 2114, 41, "26/27", None, run_id=7)
    assert {s["SQUADSIDE"] for s in squads} == {"HOME", "AWAY"} and all("PLAYERID" not in s for s in squads)

def test_empty_payload_returns_no_rows():   # api returns {"data": null}
    assert kpis.fetch_rows(1, 1, None, None, None, run_id=1) == ([], [])

def test_replace_deletes_then_inserts_in_one_connection():
    conn = FakeConn()
    kpis.replace_many([...one row...], [...one row...], [268069], conn)
    sql = [s for s, _ in conn.statements]
    assert sql.index(next(s for s in sql if s.startswith("DELETE FROM CAFC_DB.IMPECT_RAW.MATCH_PLAYER_KPIS"))) \
         < sql.index(next(s for s in sql if s.startswith("INSERT INTO CAFC_DB.IMPECT_RAW.MATCH_PLAYER_KPIS")))
    assert not conn.committed     # caller commits
```

- [ ] **Step 2:** Run `pytest -q tests/test_impect_match_kpis.py`. Expected: FAIL (module missing).
- [ ] **Step 3:** Implement `load_match_kpis.py`. Stage with `write_pandas` into a `TEMPORARY` table, the same way `load_set_pieces.upsert` does.
- [ ] **Step 4:** Run the same command. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(impect): match player and squad KPI loader`

---

### Task 3: Worker fetches match KPIs and Championship set pieces with each match

**Files:**
- Modify: `python/extract/impect/backfill_historical_match_events.py` (`_claim_batch` select list, `_fetch_one`, `_load_group`)
- Test: `tests/test_backfill_batching.py` (extend)

**Interfaces:**
- Consumes: `load_match_kpis.fetch_rows/replace_many` (Task 2); `load_set_pieces.payload_row` + `load_set_pieces.upsert(rows, conn)` (existing); queue column `COMPETITION_ID` (Task 1).
- Produces:
  - Claimed items carry `competition_id`.
  - `_fetch_one` results add the keys `player_kpis`, `squad_kpis`, `set_pieces`. `set_pieces` is `None` unless `competition_id == 41`.
  - `_load_group` loads events, match info, KPIs and set pieces on one connection before commit. A KPI or set-piece failure fails that match only, using the existing one-by-one retry.

- [ ] **Step 1: Write the failing tests**

```python
def test_fetch_one_includes_kpis_and_skips_set_pieces_outside_championship(monkeypatch):
    item = {"match_id": 1, "iteration_id": 2, "competition_id": 7, "competition_name": "X", "season": "26/27"}
    res = bf._fetch_one(item, run_id=5)          # events/info/kpis monkeypatched
    assert res["player_kpis"] and res["squad_kpis"] and res["set_pieces"] is None

def test_fetch_one_fetches_set_pieces_for_championship(monkeypatch):
    res = bf._fetch_one({**item, "competition_id": 41}, run_id=5)
    assert res["set_pieces"] is not None

def test_load_group_writes_kpis_on_same_connection_before_commit(monkeypatch):
    # FakeSession records order: events, match_info, kpis, set_pieces, then commit by caller
    ...
    assert calls == ["events", "match_info", "kpis"]

def test_kpi_load_failure_fails_only_that_match(monkeypatch):
    # replace_many raises for match 2 only → outcomes {1: SUCCESS, 2: FAILED}
```

- [ ] **Step 2:** Run `pytest -q tests/test_backfill_batching.py`. Expected: the 4 new tests FAIL; the existing ones PASS.
- [ ] **Step 3:** Implement. `NO_EVENT_DATA` matches still skip KPIs; IMPECT has none for them.
- [ ] **Step 4:** Run the same command. Expected: all PASS.
- [ ] **Step 5:** Commit: `feat(impect): queue workers load match KPIs and Championship set pieces`

---

### Task 4: Queue: enqueue changes, priority, deletes, claim order

**Files:**
- Create: `python/extract/impect/sync_queue.py`
- Modify: `python/extract/impect/backfill_historical_match_events.py` (`_claim_batch` ORDER BY)
- Test: `tests/test_impect_sync_queue.py`

**Interfaces:**
- Produces:
  - `SCORED_COMPETITION_IDS: frozenset[int]`: Premier League, League One, Scottish Premiership and the big five. Read the ids from data-scoring's `python/league_config.py` iterations via `IMPECT_RAW.ITERATIONS` at build time, and hard-code them with a comment naming the source.
  - `priority(competition_id: int, season: str, reason: str, live_seasons: set[str]) -> int`. Returns:
    - 1 for the Championship (41) in a live season
    - 2 for a scored competition in a live season
    - 3 for any other live season
    - 4 otherwise, or when `reason == 'recalc'` (recalc is always 4)
  - `enqueue(conn, items: list[dict], reason: str, live_seasons: set[str]) -> dict[str, int]`. Each item has `match_id, iteration_id, competition_id, competition_name, season, scheduled_at`. The MERGE behaves like this:
    - **New match:** insert as `PENDING`.
    - **Existing row in `SUCCESS`, `NO_EVENT_DATA` or `FAILED`:** set `STATUS='PENDING'`, `ATTEMPT_COUNT=0`, `NEXT_ATTEMPT_AT=NULL`, `REASON=:reason`, `PRIORITY=LEAST(PRIORITY, :p)`.
    - **Existing row in `RUNNING`:** leave it alone.

    Returns `{"inserted": n, "requeued": m}`.
  - `apply_match_deletes(conn, deletes: list[dict], run_id: int) -> int`. Each delete is `{id, mergedId, type}`. For each one:
    - delete the match's rows from `EVENTS`, `MATCH_INFO`, `MATCH_PLAYER_KPIS`, `MATCH_SQUAD_KPIS` and `SET_PIECES`
    - set its queue row to `STATUS='DELETED'`
    - the surviving match of a `MERGED` pair isn't enqueued here: IMPECT reports it in `update/matchdata`, which the same `enqueue` stage reads
- Claim order becomes `ORDER BY PRIORITY, SCHEDULED_AT DESC NULLS LAST, MATCH_ID`, and only `STATUS IN ('PENDING','FAILED')` is claimable. `DELETED` is never claimed.

- [ ] **Step 1: Write the failing tests**

```python
@pytest.mark.parametrize("cid,season,reason,expected", [
    (41, "26/27", "feed", 1), (8, "26/27", "feed", 2), (999, "2026", "feed", 3),
    (41, "25/26", "feed", 4), (41, "26/27", "recalc", 4)])
def test_priority(cid, season, reason, expected):
    assert q.priority(cid, season, reason, {"26/27", "2026", "2027"}) == expected

def test_enqueue_merge_requeues_finished_rows_but_not_running():
    conn = FakeConn(); q.enqueue(conn, [ITEM], "feed", LIVE)
    merge = next(s for s, _ in conn.statements if s.startswith("MERGE INTO CAFC_DB.CORE.IMPECT_EVENT_BACKFILL_QUEUE"))
    assert "STATUS IN ('SUCCESS', 'NO_EVENT_DATA', 'FAILED')" in merge and "LEAST(" in merge

def test_deleted_match_removed_everywhere_and_never_claimable():
    conn = FakeConn(); q.apply_match_deletes(conn, [{"id": 5, "mergedId": None, "type": "DELETED"}], run_id=1)
    tables = [s.split()[2] for s, _ in conn.statements if s.startswith("DELETE FROM")]
    assert set(tables) == {"CAFC_DB.IMPECT_RAW.EVENTS", "CAFC_DB.IMPECT_RAW.MATCH_INFO",
                           "CAFC_DB.IMPECT_RAW.MATCH_PLAYER_KPIS", "CAFC_DB.IMPECT_RAW.MATCH_SQUAD_KPIS",
                           "CAFC_DB.IMPECT_RAW.SET_PIECES"}
    assert any("STATUS='DELETED'" in s for s, _ in conn.statements)

def test_merged_match_removes_only_the_merged_id():
    conn = FakeConn(); q.apply_match_deletes(conn, [{"id": 5, "mergedId": 9, "type": "MERGED"}], run_id=1)
    assert all(p["match_id"] == 5 for s, p in conn.statements if s.startswith("DELETE FROM"))

def test_claim_orders_by_priority_then_newest():
    bf._claim_batch(10, 5, conn=FakeConn())
    assert "ORDER BY PRIORITY, SCHEDULED_AT DESC NULLS LAST, MATCH_ID" in claim_sql
```

- [ ] **Step 2:** Run `pytest -q tests/test_impect_sync_queue.py tests/test_backfill_batching.py`. Expected: the new tests FAIL.
- [ ] **Step 3:** Implement `sync_queue.py` and the claim-order change.
- [ ] **Step 4:** Run the same command. Expected: all PASS.
- [ ] **Step 5:** Commit: `feat(impect): prioritised queue with feed enqueue and delete handling`

---

### Task 5: Feed watermarks with 29-day fallback

**Files:**
- Create: `python/extract/impect/feeds.py`
- Modify: `python/extract/impect/impect_api.py`. Add `get_update_feed(name: str, since: str)` and `get_delete_feed(name: str, since: str)` for names `matches, matchdata, iterations, squads, players, coaches, stadiums`. The existing `get_match_updates` etc. become thin wrappers.
- Test: `tests/test_impect_feeds.py`

**Interfaces:**
- Produces:
  - `FEED_CURSOR_TABLE = "CAFC_DB.CORE.IMPECT_FEED_CURSORS"` (existing table: `FEED_NAME`, `SINCE`, `UPDATED_AT`).
  - `read_since(conn, feed: str, now: datetime) -> tuple[datetime | None, bool]`. Returns `(since_with_overlap, needs_full_scan)`:
    - missing or older than 29 days → `(None, True)`
    - otherwise → `(stored − 1h, False)`
  - `advance(conn, feed: str, value: datetime) -> None`. Upserts; the caller commits after its stage's writes.
  - `fetch(feed_kind: Literal["update","delete"], name: str, since: datetime) -> list[dict]`. Formats `since` as `YYYY-MM-DDTHH:MM:SSZ`.

- [ ] **Step 1: Write the failing tests**

```python
NOW = datetime(2026, 12, 10, 7, tzinfo=timezone.utc)

def test_recent_watermark_reread_with_one_hour_overlap():
    conn = FakeConn(cursor_row=(datetime(2026, 12, 7, 7),))
    assert feeds.read_since(conn, "update/matchdata", NOW) == (datetime(2026, 12, 7, 6, tzinfo=timezone.utc), False)

def test_missing_watermark_needs_full_scan():
    assert feeds.read_since(FakeConn(cursor_row=None), "update/players", NOW) == (None, True)

def test_watermark_older_than_29_days_needs_full_scan():
    conn = FakeConn(cursor_row=(datetime(2026, 11, 10, 6),))
    assert feeds.read_since(conn, "update/matchdata", NOW) == (None, True)

def test_fetch_formats_since_utc(monkeypatch):
    feeds.fetch("update", "matchdata", datetime(2026, 12, 7, 6, tzinfo=timezone.utc))
    assert sent == ("/v5/customerapi/update/matchdata", {"since": "2026-12-07T06:00:00Z"})
```

- [ ] **Step 2:** Run `pytest -q tests/test_impect_feeds.py`. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run the same command. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(impect): feed watermarks with full-scan fallback`

---

### Task 6: Catalogue and master data, replaced per iteration

**Files:**
- Create: `python/extract/impect/master_data.py`
- Test: `tests/test_impect_master_data.py`

**Interfaces:**
- Consumes: `feeds.read_since/advance/fetch` (Task 5); `snowflake_loader.json_to_dataframe`, `flatten_id_mappings` (existing).
- Produces:
  - `in_scope_iterations(iterations: list[dict], seasons: set[str]) -> list[dict]`: men's adult only, season in the set.
  - `refresh_catalogue(conn, seasons: set[str], run_id: int) -> list[dict]`. Overwrites `ITERATIONS` and `COUNTRIES` in full (small tables, as today), applies `delete/iterations`, and returns the in-scope iterations.
  - `replace_iteration_rows(conn, table: str, iteration_ids: list[int], df: pd.DataFrame) -> int`. In one transaction: `DELETE FROM IMPECT_RAW.<table> WHERE ITERATION_ID IN (…)`, then stage and insert. Used for `PLAYERS`, `SQUADS`, `COACHES`, `STADIUMS`.
  - `refresh_master(conn, iterations: list[dict], run_id: int, weekly: bool) -> dict`. Always refreshes `PLAYERS` and `SQUADS`; `COACHES` and `STADIUMS` only when `weekly`. Each table is a per-iteration full pull for in-scope iterations; feeds aren't used here (see Ruling). Then it reads `delete/players` and `delete/squads` since the watermark and writes each row to `CORE.IMPECT_MERGE_REVIEW` (ENTITY `PLAYER`/`SQUAD`, CHANGE_TYPE `MERGED`/`DELETED`). Watermarks advance after commit.
- Ruling (record in the ledger): the update feeds return players and squads without an iteration, but raw `PLAYERS`/`SQUADS` and their staging are per iteration. A per-iteration pull for the ~200 in-scope iterations is about 400 calls, so it's used instead of the update feeds, and the feeds are used only for deletes and merges. Cost if wrong: about 400 extra calls per run.

- [ ] **Step 1: Write the failing tests**

```python
def test_in_scope_excludes_womens_and_other_seasons():
    its = [it(1, "26/27"), it(2, "26/27", gender="FEMALE"), it(3, "25/26"), it(4, "2026", age="YOUTH")]
    assert [i["id"] for i in md.in_scope_iterations(its, {"26/27", "2026"})] == [1]

def test_replace_iteration_rows_deletes_only_those_iterations_then_inserts():
    conn = FakeConn(); md.replace_iteration_rows(conn, "PLAYERS", [10, 11], df_two_rows)
    assert conn.statements[0][0] == "DELETE FROM CAFC_DB.IMPECT_RAW.PLAYERS WHERE ITERATION_ID IN (10, 11)"
    assert not any("TRUNCATE" in s for s, _ in conn.statements)

def test_coaches_and_stadiums_only_weekly(monkeypatch):
    md.refresh_master(conn, ITS, run_id=1, weekly=False)
    assert tables_replaced == ["PLAYERS", "SQUADS"]

def test_player_merges_go_to_review_table_not_core(monkeypatch):
    # delete/players returns [{"id": 362601, "mergedId": 69409, "type": "MERGED"}]
    md.refresh_master(conn, ITS, run_id=1, weekly=False)
    ins = [p for s, p in conn.statements if s.startswith("INSERT INTO CAFC_DB.CORE.IMPECT_MERGE_REVIEW")]
    assert ins and not any("CORE.PLAYERS" in s or "PLAYER_IDENTITIES" in s for s, _ in conn.statements)
```

- [ ] **Step 2:** Run `pytest -q tests/test_impect_master_data.py`. Expected: FAIL.
- [ ] **Step 3:** Implement. Players keep the existing column shape: `json_to_dataframe` + `flatten_id_mappings` + `ITERATION_ID`, matching `load_players.run`.
- [ ] **Step 4:** Run the same command. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(impect): catalogue and per-iteration master data refresh`

---

### Task 7: Identity stage with mint guard

**Files:**
- Create: `python/extract/impect/identity_stage.py`
- Test: `tests/test_impect_identity_stage.py`

**Interfaces:**
- Consumes: `python.identity.matcher.run(source_system, dry_run, run_id, include_womens) -> dict[str,int]`, which returns keys `OVERRIDE, LINK_EXISTING, MINT_NEW, AMBIGUOUS`; `python.identity.fixture_matcher.run(dry_run, include_womens, run_id) -> dict[str,int]`.
- Produces:
  - `run_player_identity(run_id: int, max_new: int) -> tuple[str, dict]`. Returns `("APPLIED", applied_counts)` or `("SKIPPED_GUARD", dry_counts)`. It calls `matcher.run(dry_run=True)` first, and applies with `run_id=run_id`, so the matcher never opens its own run row with `MAX(RUN_ID)`.
  - `run_fixture_identity(run_id: int) -> dict`: `fixture_matcher.run(dry_run=False, run_id=run_id)`.

- [ ] **Step 1: Write the failing tests**

```python
def test_applies_when_under_cap(monkeypatch):
    calls = fake_matcher(dry={"MINT_NEW": 12}, applied={"MINT_NEW": 12})
    assert ids.run_player_identity(run_id=5, max_new=300) == ("APPLIED", {"MINT_NEW": 12})
    assert calls == [("dry", None), ("apply", 5)]

def test_skips_apply_over_cap(monkeypatch):
    calls = fake_matcher(dry={"MINT_NEW": 301})
    status, counts = ids.run_player_identity(run_id=5, max_new=300)
    assert status == "SKIPPED_GUARD" and counts["MINT_NEW"] == 301 and calls == [("dry", None)]

def test_fixture_matcher_applies_inside_caller_run(monkeypatch):
    ids.run_fixture_identity(run_id=5); assert fixture_calls == [(False, 5)]
```

- [ ] **Step 2:** Run `pytest -q tests/test_impect_identity_stage.py`. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run the same command. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(impect): identity stage with new-player guard`

---

### Task 8: Season stage (Sundays): season KPIs, squad ratings, KPI definitions

**Files:**
- Create: `python/extract/impect/season_data.py`
- Test: `tests/test_impect_season_data.py`

**Interfaces:**
- Consumes: `master_data.replace_iteration_rows` (Task 6). Existing flatteners: `load_iteration_player_kpis._flatten(records, iteration_id, squad_id)`, `load_iteration_squad_kpis._flatten(records, iteration_id)`, `load_squad_ratings.squad_ratings_to_dataframe(response, iteration_id)`.
- Produces:
  - `refresh_season(conn, iterations: list[dict], run_id: int) -> dict[str, int]`. For each in-scope iteration it replaces rows (per iteration, not a truncate) in `ITERATION_PLAYER_KPIS`, `ITERATION_SQUAD_KPIS` and `SQUAD_RATINGS`, then overwrites `KPI_GLOSSARY` from `/v5/customerapi/kpis` (language `en`). One iteration's failure is recorded and the rest continue.
  - Returns row counts per table and `failed_iterations`.
  - Season player and squad scores are no longer refreshed (design: not loaded).

- [ ] **Step 1: Write the failing tests**

```python
def test_replaces_per_iteration_never_truncates(monkeypatch):
    sd.refresh_season(conn, [it(2114)], run_id=1)
    assert ("ITERATION_PLAYER_KPIS", [2114]) in replaced and ("SQUAD_RATINGS", [2114]) in replaced
    assert not any("TRUNCATE" in s for s, _ in conn.statements)

def test_one_iteration_failure_does_not_stop_others(monkeypatch):
    # get_squads raises for 2114
    out = sd.refresh_season(conn, [it(2114), it(2157)], run_id=1)
    assert out["failed_iterations"] == [2114] and ("ITERATION_SQUAD_KPIS", [2157]) in replaced

def test_kpi_glossary_overwritten_from_kpi_definitions(monkeypatch):
    sd.refresh_season(conn, [], run_id=1); assert glossary_rows == 1458
```

- [ ] **Step 2:** Run `pytest -q tests/test_impect_season_data.py`. Expected: FAIL.
- [ ] **Step 3:** Implement. Check the `KPI_GLOSSARY` column shape against the live table (`DESC TABLE CAFC_DB.IMPECT_RAW.KPI_GLOSSARY`) before writing; keep its columns.
- [ ] **Step 4:** Run the same command. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(impect): weekly season KPIs, squad ratings and KPI definitions`

---

### Task 9: dbt stage

**Files:**
- Create: `python/extract/impect/dbt_stage.py`
- Test: `tests/test_impect_dbt_stage.py`

**Interfaces:**
- Produces:
  - `write_profiles(path: Path, env: Mapping[str,str]) -> None`. Writes a `cafc_data_platform` profile, target `prod`:
    - `private_key` holds the PEM text from `SNOWFLAKE_PRIVATE_KEY` with `\n` unescaped; there's no `private_key_path`
    - account, user, role, warehouse and database come from env
    - `schema: PROD`, `threads: 8`, `query_tag: "dbt:prod:railway-impect-sync"`
    - file mode 0600
  - `PRE_SELECT = "core_squads"` (so `fixture_matcher` sees new squads).
  - `MAIN_SELECT = "source:impect+ tag:skillcorner+"`.
  - `run_dbt(select: str, project_dir: Path, profiles_dir: Path) -> DbtResult(ok: bool, model_errors: int, test_failures: int, log_tail: str)`. Runs `dbt build --target prod --select <select> --project-dir … --profiles-dir …`. It parses `target/run_results.json`: `status in ('error')` on a model counts as a model error; on a test, `fail`/`error` counts as a test failure. `ok` is True when `model_errors == 0`.

- [ ] **Step 1: Write the failing tests**

```python
def test_profile_uses_pem_text_not_path(tmp_path):
    dbt.write_profiles(tmp_path / "profiles.yml", {**ENV, "SNOWFLAKE_PRIVATE_KEY": "-----BEGIN\\nabc\\n-----END"})
    text = (tmp_path / "profiles.yml").read_text()
    assert "private_key_path" not in text and "-----BEGIN\nabc\n-----END" in yaml.safe_load(text)["cafc_data_platform"]["outputs"]["prod"]["private_key"]
    assert oct((tmp_path / "profiles.yml").stat().st_mode)[-3:] == "600"

def test_test_failures_alone_are_ok(tmp_path, monkeypatch):
    res = dbt.run_dbt(dbt.MAIN_SELECT, tmp_path, tmp_path)   # subprocess + run_results.json faked: 1 test fail
    assert res.ok and res.test_failures == 1 and res.model_errors == 0

def test_model_error_is_not_ok(tmp_path, monkeypatch):
    res = dbt.run_dbt(dbt.MAIN_SELECT, tmp_path, tmp_path)   # faked: 1 model error
    assert not res.ok and res.model_errors == 1

def test_command_line(monkeypatch, tmp_path):
    dbt.run_dbt("core_squads", tmp_path, tmp_path)
    assert argv[:6] == ["dbt", "build", "--target", "prod", "--select", "core_squads"]
```

- [ ] **Step 2:** Run `pytest -q tests/test_impect_dbt_stage.py`. Expected: FAIL.
- [ ] **Step 3:** Implement. Check the dbt-snowflake 1.8 `private_key` field name in its docs or source before relying on it.
- [ ] **Step 4:** Run the same command. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(impect): dbt stage with env-generated prod profile`

---

### Task 10: dbt: all-league match player KPIs into CORE

**Files:**
- Modify: `dbt/models/staging/impect/_sources.yml`. Add `MATCH_PLAYER_KPIS` and `MATCH_SQUAD_KPIS`, with `not_null` tests on `MATCHID`, `PLAYERID`/`SQUADID` and `KPIID`.
- Create: `dbt/models/staging/impect/stg_impect__match_player_kpis.sql`
- Modify: `dbt/models/canonical/facts/core_player_fixture_kpis.sql`
- Modify: `dbt/models/staging/impect/_models.yml` (or the file that documents staging models) to document the new model.
- Create: `dbt/tests/singular/stg_impect__match_player_kpis_no_duplicate_keys.sql`

**Interfaces:**
- Produces: `stg_impect__match_player_kpis`, with the same columns as `stg_impect__championship_player_kpis` plus `loaded_at` and `source_table` (`'MATCH_PLAYER_KPIS'` or `'CHAMPIONSHIP_PLAYER_KPIS'`):
  - All rows from `MATCH_PLAYER_KPIS` come through.
  - Rows from `CHAMPIONSHIP_PLAYER_KPIS` come through only when their `MATCHID` isn't in `MATCH_PLAYER_KPIS`; these have `loaded_at` null.
  - `competition_name` comes from `stg_impect__iterations` for new-table rows.
- `core_player_fixture_kpis` reads `stg_impect__match_player_kpis` and adds a `loaded_at` column (`on_schema_change: append_new_columns` already set). Its incremental filter becomes `where stg.loaded_at > (select coalesce(max(loaded_at), '1900-01-01') from {{ this }})`. Championship-only history (null `loaded_at`) is processed on full refresh only, and the current CORE table already holds it.

- [ ] **Step 1:** Write the singular test (fails if any `(impect_player_id, impect_match_id, impect_kpi_id, impect_squad_id, position_code)` appears twice in the staging model).
- [ ] **Step 2:** Load two real matches with `load_match_kpis` into `IMPECT_RAW.MATCH_PLAYER_KPIS`. Use one Championship match from the 2025/26 season, which is already in `CHAMPIONSHIP_PLAYER_KPIS`, and one League One 26/27 match. This is additive, correct raw data. Write the staging model first as a naive `union all` of both tables. Run the dbt dev recipe (`set -a; source python/extract/impect/.env; set +a; export DBT_DEV_SCHEMA=DEV_HUMARJI`, absolute key path, `dbt build --select stg_impect__match_player_kpis+`). Expected: the singular test FAILS, with duplicate keys for the Championship match.
- [ ] **Step 3:** Implement the dedupe (`where not exists (select 1 from new where new.matchid = old.matchid)`) and the `core_player_fixture_kpis` changes.
- [ ] **Step 4:** Run the same dbt build. Expected: PASS. `core_player_fixture_kpis` in dev has rows for the League One match, and its row count is ≥ the prod table's.
- [ ] **Step 5:** Commit: `dbt: all-league match player KPIs feed core_player_fixture_kpis; loaded_at cursor`

---

### Task 11: Orchestrator `railway_sync.py`; own-row run ids

**Files:**
- Create: `python/extract/impect/railway_sync.py`
- Modify: `python/extract/impect/load_match_events.py` (`_open_run`: uuid token in NOTES; select by token)
- Test: `tests/test_impect_railway_sync.py`, `tests/test_backfill_batching.py` (run-id test)

**Interfaces:**
- Consumes: everything above; `railway_backfill._run_scope(label, iteration_ids, cfg, budget, …)` and `railway_backfill._Settings` / `_Budget` for the drain.
- Produces: `main(argv=None, now=None) -> int`. The stages, in order, with each stage's run row named `impect-sync:<stage>`:
  1. `catalogue`
  2. `master`
  3. `identity_players`
  4. `enqueue`: matchdata and matches feeds → `sync_queue.enqueue(reason='feed')`; `delete/matches` → `apply_match_deletes`. On fallback, a full `iterations/{id}/matches` scan enqueues matches whose `lastCalculationDate` is newer than our `EVENTS` load.
  5. `dbt_pre`
  6. `identity_fixtures`
  7. `drain`
  8. `season`: only if `now` is a Sunday (UTC)
  9. `dbt`

  Gating rules:
  - If `catalogue` or `master` fails, skip everything after it except `drain`. The queue is independent.
  - `dbt` runs if `drain` hit its budget. It's skipped if `catalogue` or `master` failed.

  Exit code:
  - 0 when every stage that ran succeeded (`SKIPPED_GUARD` counts as success)
  - 1 otherwise

  Flags: `--stages a,b` (run a subset, for manual use) and `--dry-run` (each stage reports and writes nothing).
- `load_match_events._open_run(cur, triggered_by)` returns the run row it inserted, found by a uuid in `NOTES`.

- [ ] **Step 1: Write the failing tests**

```python
def test_stage_order_on_sunday(monkeypatch):
    rs.main([], now=SUNDAY)
    assert ran == ["catalogue", "master", "identity_players", "enqueue", "dbt_pre",
                   "identity_fixtures", "drain", "season", "dbt"]

def test_season_stage_skipped_on_wednesday(monkeypatch):
    rs.main([], now=WEDNESDAY); assert "season" not in ran

def test_master_failure_skips_dependants_but_still_drains(monkeypatch):
    fail("master"); code = rs.main([], now=WEDNESDAY)
    assert ran == ["catalogue", "master", "drain"] and code == 1

def test_guard_skip_is_success(monkeypatch):
    stage_result("identity_players", "SKIPPED_GUARD"); assert rs.main([], now=WEDNESDAY) == 0

def test_dbt_model_error_fails_run(monkeypatch):
    dbt_result(ok=False); assert rs.main([], now=WEDNESDAY) == 1

def test_open_run_selects_own_row_not_max():   # in test_backfill_batching.py
    run_id = ev._open_run(FakeCursor(conn), "t")
    assert not any("MAX(RUN_ID)" in s for s, _ in conn.statements)
```

- [ ] **Step 2:** Run `pytest -q tests/test_impect_railway_sync.py tests/test_backfill_batching.py`. Expected: new tests FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run the full suite: `pytest -q`. Expected: all PASS.
- [ ] **Step 5:** Dry run against real services from the worktree: `set -a; source python/extract/impect/.env; set +a; cd python/extract/impect && python railway_sync.py --dry-run`. Expected: every stage prints counts (in-scope iterations ≈ 200, enqueue candidates > 0) and exits 0, with no rows written. Check `INGESTION_RUNS` gained no rows.
- [ ] **Step 6:** Commit: `feat(impect): staged railway_sync orchestrator; own-row run ids`

---

### Task 12: One-off requeue of the November recalculation

**Files:**
- Create: `python/extract/impect/requeue_recalculated.py`
- Test: `tests/test_impect_requeue.py`

**Interfaces:**
- Consumes: `sync_queue.enqueue` (Task 4); the plan JSON (`backfill_plans/five_seasons_men.json`) for the iteration ids.
- Produces:
  - `stale_matches(api_matches: list[dict], loaded_at: dict[int, datetime]) -> list[int]`. Returns match ids where `available` is true and `lastCalculationDate > loaded_at[id]`. Matches we've never loaded aren't included; the backfill queue owns those.
  - CLI `python requeue_recalculated.py [--apply]`. Without `--apply` it prints counts per season and competition and writes nothing. With `--apply` it calls `enqueue(reason='recalc')`.

- [ ] **Step 1: Write the failing test**

```python
def test_only_loaded_matches_recalculated_after_load_are_stale():
    api = [m(1, "2026-11-20T10:00:00Z"), m(2, "2026-09-01T00:00:00Z"), m(3, "2026-11-20T10:00:00Z", available=False), m(4, "2026-11-21T00:00:00Z")]
    loaded = {1: datetime(2026, 9, 21), 2: datetime(2026, 9, 21), 3: datetime(2026, 9, 21)}
    assert rq.stale_matches(api, loaded) == [1]
```

- [ ] **Step 2:** Run `pytest -q tests/test_impect_requeue.py`. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run the same command. Expected: PASS. Then run the dry run against real services. Expected: about 130k stale matches, spread across seasons.
- [ ] **Step 5:** Commit: `feat(impect): requeue matches recalculated after we loaded them`

---

### Task 13: Image, Railway service, runbook

**Files:**
- Create: `Dockerfile.impect`. Base python:3.11-slim. Install `python/extract/impect/requirements.txt`, `snowflake-connector-python[pandas]`, `cryptography>=42`, `dbt-snowflake>=1.8,<2.0`, `pyyaml`. Copy `python/__init__.py`, `python/_snowflake.py`, `python/identity/`, `python/extract/impect/` and `dbt/`. Set the working directory to `/app/python/extract/impect`, `PYTHONPATH=/app`, and CMD `python -u railway_sync.py`.
- Delete: `Dockerfile.backfill` (its CMD moves to `railway_sync.py --stages drain` for manual backfills).
- Rename and update: `docs/impect-backfill-runbook.md` → `docs/impect-sync-runbook.md`. Cover the stages, variables, how to run one stage, how to read progress (queue counts by `REASON`/`STATUS`), the guard, and the merge review table.
- Modify: `docs/raw-event-data-usage-guide.md`, IMPECT section: the new tables and the refresh schedule.

- [ ] **Step 1:** Build-check without Docker (as done for SkillCorner): make a clean venv with only the image's packages, copy only the image's files to a temp dir, and run `python railway_sync.py --dry-run` with env-only credentials. Expected: exit 0.
- [ ] **Step 2:** Commit: `IMPECT sync: Railway image and runbook`
- [ ] **Step 3: Stop and ask the user before changing Railway or Snowflake grants.** The Railway changes, once they say yes:
  - service `impect-backfill` → rename `impect-sync`
  - `dockerfilePath` → `Dockerfile.impect`
  - `cronSchedule` → `0 7 * * 0,3,4`
  - `watchPatterns` → `Dockerfile.impect`, `python/extract/impect/**`, `python/identity/**`, `python/_snowflake.py`, `dbt/**`
  - variables to add: `SYNC_SEASONS`, `SYNC_MAX_MINUTES`, `IDENTITY_MAX_NEW_PLAYERS`
  - the service's `SNOWFLAKE_ROLE` needs to create and replace tables in `CORE`, `APP_COMPAT` and `IMPECT_RAW_STAGING`; write the grant SQL for the user to run
- [ ] **Step 4:** After the merge and the first scheduled run, check:
  - every stage row in `INGESTION_RUNS` is `SUCCESS` or `SKIPPED_GUARD`
  - queue counts by `REASON`
  - `MAX(LOADED_AT)` of `MATCH_PLAYER_KPIS` is today
  - `CORE_PLAYER_FIXTURE_KPIS` has non-Championship competitions
  - the app's technical-metrics page returns data for a League One player
- [ ] **Step 5 (one week later, separate PR):** remove the IMPECT steps from `.github/workflows/championship-sync.yml` (keep DVMS) and delete `sync_recent_match_events.py`, `sync_championship_events.py` and `sync_championship_set_pieces.py` with their tests. Ask the user to disable `impect-eventdata-pipeline`'s workflow; it's in another repo.
