# SkillCorner Weekly Pipeline Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Backfill every finished men's SkillCorner season and load in-progress seasons weekly into `CAFC_DB.SKILLCORNER_RAW`. Physical and GI are stored match by match, and dynamic events are stored raw. dbt staging turns them into typed tables.

**Architecture:** One resumable extractor, `python/extract/skillcorner/sync.py`.
- It discovers licensed seasons and decides per season and dataset whether a pull is due (in progress, new, or watermark changed).
- It fetches a whole season into memory and appends it as one `LOAD_ID` of VARIANT rows.
- Dynamic events are fetched per match and skip matches already loaded or known to have no data.
- dbt keeps the latest `LOAD_ID` per season and dataset, adds the archived Championship 25/26 physical data, and filters out women's competitions.
- GitHub Actions runs it weekly.

**Tech Stack:** Python 3.10, requests, snowflake-connector-python (`write_pandas`), pytest, dbt-snowflake 1.8, GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-12-08-skillcorner-weekly-pipeline-design.md`

## Global Constraints

- **Work location:** a new branch `feature/skillcorner-weekly-pipeline`, cut from `origin/main` in a worktree (use superpowers:using-git-worktrees). Never on `cutover/full-platform`.
- **Men's only:** `edition["competition"]["gender"] == "male"`. Women's seasons are never fetched. dbt also filters with `var('include_womens_competitions')`.
- **Token safety:** the API token goes only in the `token` query parameter. It must never appear in logs, exception messages, `REQUEST_PARAMS`, or stored records.
- **Append-only raw:** never UPDATE, DELETE or TRUNCATE raw tables. Exception: `INGESTION_RUNS` status updates, as other extractors do.
- **Archive untouched:** never write to `CAFC_DB.SKILLCORNER_ARCHIVE.*` or `CAFC_DB.SKILLCORNER_RAW.PHYSICAL_SUMMARY`.
- **Role:** run as `DEV_ROLE` (`DATA_PLATFORM_ROLE` does not exist). See memory `data-platform-role-not-provisioned`.
- **Base URL:** `https://skillcorner.com/api`. Env vars: `SKILLCORNER_API_KEY`, optional `SKILLCORNER_BASE_URL`.
- **Physical params:** `group_by=player,match`, `average_per=match`, `response_format=json`, `data_version=3.0.3`, `period=full,h1,h2`, `possession=all,tip,otip`. Paged by the `after` cursor.
- **GI params:** `group_by=player,match`, `average_per=match`, `data_version=3`, `limit=10000`, offset paging, plus the variant map below.
- **GI variant map (exact):**
  - `off_ball_runs`: `phase,obr_type`
  - `passing_options`: `phase,line_break_level,line_break_type`
  - `player_possessions`: `phase,pressure_intensity`
  - `passes`: `phase,line_break_level,line_break_type,obr_type,pressure_intensity`
  - `on_ball_engagements`: `phase,obe_type`
- **GI family paths:**
  - `in_possession/off_ball_runs`
  - `in_possession/passing_options`
  - `in_possession/player_possessions`
  - `in_possession/passes`
  - `out_of_possession/on_ball_engagements`
- **Licensed-season discovery:**
  - Physical: `/competition_editions/?user=true&component_permission_for=physical`
  - GI: `.../component_permission_for=gi_in_possession`
- **Dynamic events:** `GET /match/{id}/dynamic_events/` returns CSV, one row per event. Only fetched for matches with `status == "closed"` in GI-licensed seasons.
- **Schedule:** Sunday 07:00 Europe/London (cron `0 6,7 * * 0` plus a London-time gate).

## Review Focus

1. **API 429/5xx or a dropped connection mid-season:** retry up to 4 times with backoff. If it still fails, that season is not inserted at all (no partial `LOAD_ID`) and the run carries on with other seasons, ending `PARTIAL`. Test in Task 5.
2. **A season licensed for one dataset but not the other:** for example 1216 (GI yes, physical 403), or GI count 0 for a physical-only season. Only licensed datasets are requested. An unexpected 403 on one dataset is logged and skipped, not fatal. Test in Task 5.
3. **Dynamic events returning 400/403/404 for a closed match** (seen live on MLS): store a status row and skip it on later runs unless `--retry-missing`, so the same 500 matches aren't retried every week. Test in Task 5.
4. **Token leaking through an HTTP error or the stored request params:** errors and `REQUEST_PARAMS` contain `[REDACTED]`. Test in Task 1.
5. **A women's season appearing in the licensed list:** it is never fetched. Test in Task 2.

---

### Task 1: HTTP client

**Files:**
- Create: `python/extract/skillcorner/client.py`
- Test: `tests/test_skillcorner_client.py`

**Interfaces:**
- Produces:
  - `class SkillCornerError(RuntimeError)` with `.status: int | None`.
  - `class Client(token: str, base: str = "https://skillcorner.com/api", session: requests.Session | None = None, sleep=time.sleep)`
  - `Client.get_json(path: str, params: dict | None = None) -> dict | list`
  - `Client.get_csv(path: str, params: dict | None = None) -> list[dict]`
  - `Client.pages_offset(path: str, params: dict | None = None, limit: int = 500) -> list[dict]`
  - `Client.pages_cursor(path: str, params: dict | None = None) -> list[dict]`
  - `redact(obj: Any, token: str) -> Any` replaces the token string anywhere in nested str/dict/list values with `[REDACTED]`.

Behaviour to port from `Desktop/data_scoring/python/skillcorner_sync.py::Client`:
- 4 attempts with backoff `min(8, 2**attempt)` on 429/500/502/503/504 and on connection errors.
- Any other non-2xx raises `SkillCornerError(f"SkillCorner {path}: HTTP {status}", status)` immediately, with no URL in the message.
- `pages_offset` raises if the rows collected differ from `count`, or an intermediate page is empty.
- `pages_cursor` follows `next` (a full URL: take its `after` query value). It raises on a repeated cursor, and if the total differs from the first page's `count`.

- [ ] **Step 1: Write failing tests** using a fake session whose `.get()` returns queued fake responses (`status_code`, `.ok`, `.json()`, `.text`). Use `sleep=lambda s: None`.
  - `test_retries_then_succeeds_on_503`: two 503s then 200 → returns json, 3 calls made.
  - `test_raises_after_four_failures_without_token_in_message`: four 503s with token `"SECRET123"` → `SkillCornerError`, and `"SECRET123" not in str(err)`.
  - `test_403_raises_immediately_with_status`: one 403 → `err.status == 403`, 1 call made.
  - `test_pages_offset_collects_all_and_checks_count`: pages of 2 + 1 rows, `count=3` → 3 rows. A second case with `count=4` raises.
  - `test_pages_cursor_follows_after_and_rejects_repeat`: `next="https://x/api/physical/?after=abc"` then `next=None` → rows concatenated, and the second call's params contain `after="abc"`. A repeated cursor raises.
  - `test_get_csv_parses_rows`: `.text = "a,b\n1,2\n"` → `[{"a": "1", "b": "2"}]`.
  - `test_redact_nested`: `redact({"p": ["x SECRET123 y"]}, "SECRET123") == {"p": ["x [REDACTED] y"]}`.
- [ ] **Step 2:** `pytest tests/test_skillcorner_client.py -v` → FAIL (module missing).
- [ ] **Step 3:** Implement `client.py`. The token is always merged into params as `{"token": token}`.
- [ ] **Step 4:** `pytest tests/test_skillcorner_client.py -v` → all PASS.
- [ ] **Step 5:** Commit: `git add python/extract/skillcorner/client.py tests/test_skillcorner_client.py && git commit -m "SkillCorner: retrying, token-safe API client"`

### Task 2: Season discovery and pull decisions

**Files:**
- Create: `python/extract/skillcorner/editions.py`
- Test: `tests/test_skillcorner_editions.py`

**Interfaces:**
- Consumes: `Client` (Task 1).
- Produces:
  - `@dataclass Edition(id: int, name: str, gender: str, physical: bool, gi: bool)`
  - `discover(client) -> list[Edition]`: unions the physical and GI permission lists, sets the flags, and drops `gender != "male"`.
  - `season_state(matches: list[dict]) -> str`: `"finished"` if every match has `status == "closed"` and there is at least one match, otherwise `"in_progress"`.
  - `watermark_hash(data_collections: Any) -> str`: sha256 of `json.dumps(obj, sort_keys=True)`.
  - `needs_pull(state: str, current_hash: str, last_hash: str | None, full: bool) -> bool`: True if `full`, or `last_hash is None`, or `state == "in_progress"`, or `current_hash != last_hash`.

- [ ] **Step 1: Write failing tests**
  - `test_discover_merges_flags_and_drops_womens`: physical list `[890, 1216-absent, 1573 (female)]`, GI list `[890, 1216, 1573]` → `[Edition(890, physical=True, gi=True), Edition(1216, physical=False, gi=True)]`, and 1573 is absent.
  - `test_season_state`: all closed → finished; one `not_started` → in_progress; `[]` → in_progress.
  - `test_needs_pull_matrix`:
    - finished + same hash → False
    - finished + changed hash → True
    - in_progress + same hash → True
    - no last hash → True
    - `full=True` → True
  - `test_watermark_hash_is_key_order_independent`: `{"a":1,"b":2}` and `{"b":2,"a":1}` hash equal.
- [ ] **Step 2:** Run → FAIL.
- [ ] **Step 3:** Implement `editions.py`, using `client.pages_offset("/competition_editions/", {"user": "true", "component_permission_for": ...})`.
- [ ] **Step 4:** Run → PASS.
- [ ] **Step 5:** Commit `"SkillCorner: licensed-season discovery and pull decisions"`.

### Task 3: Dataset fetchers

**Files:**
- Create: `python/extract/skillcorner/fetch.py`
- Test: `tests/test_skillcorner_fetch.py`

**Interfaces:**
- Consumes: `Client`.
- Produces:
  - `GI_FAMILIES: dict[str, str]`: short name → path (the 5 paths from Global Constraints).
  - `GI_VARIANTS: dict[str, str]`: short name → variants string (the exact map).
  - `PHYSICAL_PARAMS: dict` and `GI_BASE_PARAMS: dict`: the exact values from Global Constraints.
  - `fetch_physical(client, edition_id) -> tuple[list[dict], dict]`: returns `(rows, request_params_without_token)` via `pages_cursor("/physical/", {**PHYSICAL_PARAMS, "competition_edition": id})`.
  - `fetch_gi(client, edition_id, family) -> tuple[list[dict], dict]`: via `pages_offset(f"/metrics/game_intelligence/{path}/", {**GI_BASE_PARAMS, "variants": GI_VARIANTS[family], "competition_edition": id}, limit=10000)`.
  - `fetch_matches(client, edition_id) -> list[dict]`
  - `fetch_data_collections(client, edition_id) -> Any`
  - `fetch_dynamic_events(client, match_id) -> list[dict]`: via `get_csv(f"/match/{id}/dynamic_events/")`.

- [ ] **Step 1: Write failing tests** with a fake client that records `(method, path, params)` and returns canned rows.
  - `test_physical_params_exact`: the recorded params equal `PHYSICAL_PARAMS | {"competition_edition": 1569}`, and the method is `pages_cursor`.
  - `test_gi_uses_family_variants`: for each of the 5 families, the recorded path ends with `GI_FAMILIES[f] + "/"` and `params["variants"] == GI_VARIANTS[f]`.
  - `test_variant_map_exact`: `GI_VARIANTS["passes"] == "phase,line_break_level,line_break_type,obr_type,pressure_intensity"` and `GI_VARIANTS["on_ball_engagements"] == "phase,obe_type"`.
  - `test_returned_params_have_no_token`: `"token" not in params`.
- [ ] **Step 2:** Run → FAIL.
- [ ] **Step 3:** Implement `fetch.py`.
- [ ] **Step 4:** Run → PASS.
- [ ] **Step 5: Live smoke check (no Snowflake):** `python -c` script calling `fetch_physical` and `fetch_gi(..., "passes")` for edition 1569. Expected:
  - Physical: ~6,597 rows, each with `match_id`, and with half and possession columns present (column names containing `_h1_` and `_tip`). If periods or possessions come back as extra rows instead of columns, stop and report.
  - GI passes: ~204 columns per row.
- [ ] **Step 6:** Commit `"SkillCorner: physical, GI and dynamic-events fetchers"`.

### Task 4: Raw tables and Snowflake writer

**Files:**
- Create: `snowflake/ddl/20261208_skillcorner_raw_v2.sql`
- Create: `python/extract/skillcorner/store.py`
- Test: `tests/test_skillcorner_store.py`

**DDL:** `CREATE TABLE IF NOT EXISTS` in `CAFC_DB.SKILLCORNER_RAW`, with a header comment in the house style (see `20261208_skillcorner_archive_physical_summary.sql`).
- **Common columns:** `LOAD_ID VARCHAR` (uuid4), `INGESTION_RUN_ID NUMBER`, `COMPETITION_EDITION_ID NUMBER`, `DATA_VERSION VARCHAR`, `REQUEST_PARAMS VARIANT`, `WATERMARK_HASH VARCHAR`, `LOADED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()`, `RECORD VARIANT`.
- **Tables:**
  - `PHYSICAL_PLAYER_MATCH`
  - `GI_PLAYER_MATCH`: adds `GI_FAMILY VARCHAR`
  - `MATCHES`
  - `COMPETITION_EDITIONS`: adds `PHYSICAL_LICENSED BOOLEAN`, `GI_LICENSED BOOLEAN`
  - `DATA_COLLECTIONS`
  - `GI_DYNAMIC_EVENTS`: adds `MATCH_ID NUMBER`
  - `DYNAMIC_EVENTS_STATUS`: `MATCH_ID NUMBER`, `COMPETITION_EDITION_ID NUMBER`, `STATUS VARCHAR` (`loaded` / `http_<code>`), `ROW_COUNT NUMBER`, `INGESTION_RUN_ID NUMBER`, `CHECKED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()`

**Interfaces:**
- Produces:
  - `build_frame(rows: list[dict], meta: dict) -> pandas.DataFrame`: one row per record. `RECORD_JSON` is `json.dumps(record)`, `REQUEST_PARAMS_JSON` is `json.dumps(meta["request_params"])`, plus every other meta key upper-cased as a column.
  - `insert_load(conn, table: str, rows: list[dict], meta: dict) -> int`:
    1. `write_pandas` the frame into a temp table `<TABLE>_LOAD_TMP` (`auto_create_table=True`, `table_type="temporary"`).
    2. `INSERT INTO <table> (...) SELECT ..., PARSE_JSON(REQUEST_PARAMS_JSON), PARSE_JSON(RECORD_JSON) FROM tmp`.
    3. Return the inserted count. Inserting 0 rows is a no-op.
  - `last_watermarks(conn, dataset: str) -> dict[int, str]`: latest `WATERMARK_HASH` per edition from that dataset's table (`physical` → `PHYSICAL_PLAYER_MATCH`, `gi` → `GI_PLAYER_MATCH`).
  - `dynamic_events_done(conn, retry_missing: bool) -> set[int]`: match ids with status `loaded`, plus any status if `not retry_missing`.
  - `record_dynamic_status(conn, rows: list[tuple]) -> None`
  - `open_run(conn, triggered_by: str) -> int` and `close_run(conn, run_id: int, status: str, notes: str) -> None`: same SQL as `load_physical_summary.py::_open_run/_close_run`, `SOURCE_SYSTEM='SKILLCORNER'`.

- [ ] **Step 1: Write failing tests** (pure, no Snowflake):
  - `test_build_frame_columns`: 2 rows plus meta → columns include `RECORD_JSON`, `REQUEST_PARAMS_JSON`, `LOAD_ID`, `COMPETITION_EDITION_ID`. `json.loads(df.RECORD_JSON[0]) == rows[0]`.
  - `test_build_frame_empty`: `[]` → empty frame.
- [ ] **Step 2:** Run → FAIL. **Step 3:** Implement `store.py`. **Step 4:** Run → PASS.
- [ ] **Step 5: Apply DDL** with the dbt-dev-run recipe env (memory `dbt-dev-run-recipe`), by running the file statement by statement as for the archive DDL. Verify with `SHOW TABLES IN SCHEMA CAFC_DB.SKILLCORNER_RAW`: the 7 new tables are listed, plus `PHYSICAL_SUMMARY`.
- [ ] **Step 6: Live insert check:** `insert_load` 2 fake rows into `MATCHES` with `meta` `COMPETITION_EDITION_ID=-1`. `SELECT RECORD:a FROM MATCHES WHERE COMPETITION_EDITION_ID=-1` returns the value. Leave the rows: raw is append-only, and dbt staging excludes `COMPETITION_EDITION_ID < 0` (Task 6).
- [ ] **Step 7:** Commit `"SkillCorner: raw VARIANT tables and Snowflake writer"`.

### Task 5: `sync.py` orchestrator and CLI

**Files:**
- Create: `python/extract/skillcorner/sync.py`
- Delete: `python/extract/skillcorner/load_physical_summary.py`, `python/extract/skillcorner/skillcorner_api.py`
- Modify: `python/extract/skillcorner/config.py` (keep only env loading: base URL, key, schema; remove the stale "7 editions" comment)
- Test: `tests/test_skillcorner_sync.py`

**Interfaces:**
- Consumes: Tasks 1–4.
- Produces:
  - `run(client, store, editions: list[int] | None = None, full: bool = False, dynamic_events: bool = True, retry_missing: bool = False, dry_run: bool = False, triggered_by: str = "sync.py") -> dict`
  - `store` is an object exposing Task 4's functions bound to a connection. Tests pass a fake.
  - The returned summary keys: `editions_pulled`, `rows` (by table), `skipped`, `failed` (list of `(edition_id, dataset, message)`), `dynamic_matches_loaded`, `dynamic_matches_no_data`.
  - CLI: `python -m python.extract.skillcorner.sync [--editions 1569,1574] [--full] [--no-dynamic-events] [--retry-missing] [--dry-run] [--triggered-by X]`

**Flow per run:**
1. `open_run`.
2. `discover`, then filter by `--editions`.
3. Write a `COMPETITION_EDITIONS` load.
4. For each edition:
   - Fetch matches and data_collections, then compute state and hash.
   - Insert `MATCHES` and `DATA_COLLECTIONS` loads.
   - Physical, if `physical` and `needs_pull`.
   - For GI (if `gi` and `needs_pull`), fetch all 5 families first, then insert all 5. One family failing means none are inserted for that edition.
5. Dynamic events, if enabled:
   - Covers closed matches in `gi` editions, minus `dynamic_events_done`.
   - Inserts per match and records a status.
   - A `SkillCornerError` with status 400/403/404 records `http_<code>` and continues. Other errors are added to `failed` and stop the dynamic step.
6. `close_run`: `SUCCESS` if `failed` is empty, else `PARTIAL`, with the summary in notes. The process exits 1 if `PARTIAL`, so Actions shows it red.

`--dry-run` does discovery and decisions, prints the plan, and makes no inserts and no run row.

- [ ] **Step 1: Write failing tests** with a fake client (canned responses per path) and a fake store (records inserts in memory).
  - `test_finished_season_with_same_watermark_is_skipped`: store has a last hash equal to the current one, all matches closed → no physical or GI inserts for it.
  - `test_in_progress_season_always_pulled`.
  - `test_gi_family_failure_inserts_nothing_for_that_edition`: the 3rd family raises a 503-exhausted `SkillCornerError` → zero GI inserts for that edition, the other editions are still inserted, status is `PARTIAL`.
  - `test_physical_skipped_when_not_licensed`: `Edition(1216, physical=False, gi=True)` → `/physical/` is never called.
  - `test_dynamic_events_skip_done_and_record_http_status`: matches A (done), B (returns 400), C (ok) → only B and C are fetched, statuses `http_400` and `loaded`, and C's rows are inserted with `MATCH_ID`.
  - `test_retry_missing_refetches_http_status_matches`.
  - `test_dry_run_writes_nothing`.
  - `test_womens_edition_never_requested`: discovery returns a female edition → no request path contains its id.
- [ ] **Step 2:** Run → FAIL. **Step 3:** Implement. **Step 4:** Run → PASS. Then run the full suite with `pytest -q`: no regressions.
- [ ] **Step 5: Live dry run:** `python -m python.extract.skillcorner.sync --dry-run`. Expected: 34 physical and 17 GI men's editions, every one marked "pull" (no history yet), and no women's editions.
- [ ] **Step 6: Live single-season run:** `python -m python.extract.skillcorner.sync --editions 1683 --triggered-by manual-test` (Scottish Prem 26/27, small). Verify:
  - `PHYSICAL_PLAYER_MATCH` and all 5 `GI_FAMILY` values have rows for 1683.
  - `GI_DYNAMIC_EVENTS` has about 4,300 rows per loaded match.
  - The run is `SUCCESS` in `CORE.INGESTION_RUNS`.
  - Re-running immediately pulls the in-progress totals again but loads 0 new dynamic matches.
- [ ] **Step 7:** Commit `"SkillCorner: sync orchestrator; retire per-match physical loader"`.

### Task 6: dbt staging

**Files:**
- Create: `dbt/models/staging/skillcorner/_sources.yml` (source `skillcorner`, database `CAFC_DB`, schema `SKILLCORNER_RAW`, the 7 tables + `PHYSICAL_SUMMARY`; source `skillcorner_archive`, schema `SKILLCORNER_ARCHIVE`, table `PHYSICAL_SUMMARY_2026_12_08`)
- Create: `dbt/models/staging/skillcorner/_models.yml`
- Create:
  - `stg_skillcorner__editions.sql`
  - `stg_skillcorner__matches.sql`
  - `stg_skillcorner__physical_player_match.sql`
  - `stg_skillcorner__gi_off_ball_runs.sql`, `stg_skillcorner__gi_passing_options.sql`, `stg_skillcorner__gi_player_possessions.sql`, `stg_skillcorner__gi_passes.sql`, `stg_skillcorner__gi_on_ball_engagements.sql`
- Modify: `dbt/dbt_project.yml`: add under `staging:` a `skillcorner:` block with `+schema: SKILLCORNER_RAW_STAGING` and `+tags: [staging, skillcorner]`.

**Rules for every model:**
- Latest load: `qualify dense_rank() over (partition by competition_edition_id[, gi_family] order by loaded_at desc, load_id desc) = 1`.
- Exclude `competition_edition_id < 0`.
- Join `stg_skillcorner__editions` for gender, and wrap the filter in `{% if not var('include_womens_competitions', false) %} where gender = 'male' {% endif %}`. This mirrors `stg_impect__iterations.sql:41`.

**Model notes:**
- **`stg_skillcorner__editions`:** the latest `COMPETITION_EDITIONS` load per edition, flattening id, name, competition name, area, gender, age group, season name, and the licensed flags.
- **`stg_skillcorner__physical_player_match`:** typed keys (`match_id`, `player_id`, `team_id`, `competition_edition_id`, `match_date`, `position`, `minutes_full_all`, `physical_check_passed`). Every metric is flattened with `RECORD:"<name>"::float`. Generate the column list from one live record's keys and commit it explicitly, with no dynamic SQL. Add `source = 'api'`.
  - `union all` the archive rows for `competition_edition_id = 1216` only, mapping the archive's columns to the same names (for example `DISTANCE` → `total_distance_full_all`, `HSR_DISTANCE` → `hsr_distance_full_all`). Columns with no archive equivalent are NULL. `source = 'archive_2026_12_08'`.
- **GI models:** one per family, filtered by `gi_family`. Typed keys as above plus `gi_check_passed`. Metrics are flattened explicitly from a live record's keys, including variant columns.
- **Tests in `_models.yml`:**
  - `unique` on `(match_id, player_id)` via `dbt_utils`-free singular tests in `dbt/tests/skillcorner/` (the project has no packages), one per model.
  - `not_null` on `match_id`, `player_id`, `competition_edition_id`.
  - `accepted_values` on `source`.

- [ ] **Step 1:** Write the sources, models and tests.
- [ ] **Step 2:** `dbt build --select tag:skillcorner` in dev (recipe: memory `dbt-dev-run-recipe`, `DBT_DEV_SCHEMA=DEV_HUMARJI`). Expected:
  - All models build, all tests pass.
  - `select count(*) from ..stg_skillcorner__physical_player_match where competition_edition_id = 1216` = 15,958.
  - Edition 1683 rows match the Task 5 raw counts.
- [ ] **Step 3:** Commit `"dbt: SkillCorner staging (physical + 5 GI families, archive union, men's filter)"`.

### Task 7: Player bridge to IMPECT

**Files:**
- Create: `dbt/models/staging/skillcorner/int_skillcorner__player_bridge.sql` (view, same folder config)
- Modify: `dbt/models/staging/skillcorner/_models.yml`

**Logic (port of `data_scoring/python/skillcorner_gi_sync.py::id_map`):**
1. Take distinct `(impect_player_id, skill_corner_id)` from `stg_impect__players` where `skill_corner_id` is not null.
2. Keep only pairs where each `skill_corner_id` maps to exactly one IMPECT id and each IMPECT id to exactly one `skill_corner_id`.
3. Columns: `skillcorner_player_id`, `impect_player_id`.

- [ ] **Step 1:** Write the model and singular tests: unique on each column.
- [ ] **Step 2:** `dbt build --select int_skillcorner__player_bridge`. Expected: PASS. Coverage query: the share of `stg_skillcorner__physical_player_match` 26/27 Championship player-minutes with a bridge row. Report the number; there's no threshold.
- [ ] **Step 3:** Commit `"dbt: SkillCorner to IMPECT player bridge"`.

### Task 8: Check the per-60-ball-in-play rebuild against SkillCorner

**Files:**
- Create: `python/extract/skillcorner/check_normalisation.py` (one-off, kept for re-use)

**Interfaces:**
- `compare(client, conn, edition_id: int, metrics: list[str]) -> pandas.DataFrame`:
  1. Pull `/physical/` with `average_per=p60bip`, `group_by=player,match` for the edition.
  2. Compute our rebuild from staging totals: `metric_total / (minutes_full_tip + minutes_full_otip) * 60`. Ball-in-play minutes are in-possession plus out-of-possession minutes; use the exact column names found in the live record. If they're absent, report that and stop.
  3. Return per-metric max absolute relative error.

- [ ] **Step 1:** Run for edition 1569 with `total_distance`, `hsr_distance`, `sprint_distance`, `hi_count`.
- [ ] **Step 2:** Decision rule:
  - If every metric is within 1%, record "rebuild OK" in the design doc's Calls section.
  - Otherwise add `average_per=p60bip` as a second physical pull (`PHYSICAL_PLAYER_MATCH` with `REQUEST_PARAMS.average_per` telling them apart; staging filters `average_per='match'`). Add a test to Task 5's suite asserting both pulls happen.
- [ ] **Step 3:** Commit `"SkillCorner: normalisation check (result: …)"`.

### Task 9: Weekly workflow, docs, housekeeping

**Files:**
- Create: `.github/workflows/skillcorner-weekly.yml`
- Modify: `docs/raw-event-data-usage-guide.md` §3 (rewrite: new tables, grain, archive, licence scope, dynamic events, how to run)
- Modify: `docs/superpowers/specs/2026-12-08-skillcorner-weekly-pipeline-design.md` (status → implemented)

**Workflow:** copy the shape of `championship-sync.yml`.
- `on: workflow_dispatch` plus `schedule: cron "0 6,7 * * 0"`.
- A gate job checks `TZ=Europe/London date +%H:%M` is `07:00`.
- `concurrency: skillcorner-weekly`, `timeout-minutes: 180`, Python 3.10, `pip install -e .`.
- The Snowflake key written to `$RUNNER_TEMP`.
- Secrets: `SKILLCORNER_API_KEY` plus the existing `SNOWFLAKE_*`.
- Run `python -m python.extract.skillcorner.sync --triggered-by github-actions`, then `dbt build --select tag:skillcorner --target prod` (match how other workflows invoke dbt if any do; if none do, leave dbt out and note it in the PR).

- [ ] **Step 1:** Write the workflow. Validate with `python -c "import yaml,sys; yaml.safe_load(open('.github/workflows/skillcorner-weekly.yml'))"`. Expected: no error.
- [ ] **Step 2: Close the stuck runs.** Run `UPDATE CAFC_DB.CORE.INGESTION_RUNS SET STATUS='FAILED', FINISHED_AT=CURRENT_TIMESTAMP(), NOTES=NOTES||' | closed 2026-12 housekeeping: process died' WHERE RUN_ID IN (1302,1501) AND STATUS='RUNNING'`. Expected: 2 rows updated.
- [ ] **Step 3:** Update the docs.
- [ ] **Step 4:** Commit `"SkillCorner: weekly GitHub Actions workflow and docs"`.
- [ ] **Step 5 (user):** Ask the user to add the `SKILLCORNER_API_KEY` repo secret in GitHub. Claude never enters keys. Then trigger the workflow once with `workflow_dispatch` after merge.

### Task 10: Backfill and verification

- [ ] **Step 1:** Run locally in the background (long): `python -m python.extract.skillcorner.sync --full --triggered-by backfill-2026-12`. Expected: about 2.5–3 h, dominated by dynamic events. It's resumable: a rerun without `--full` continues.
- [ ] **Step 2: Verify** with SQL on raw and staging:
  - Every men's licensed edition has physical rows (34 editions, with 1216 coming from the archive in staging).
  - Every GI edition (17) has all 5 families.
  - Per edition, physical `count(distinct match_id)` ≈ closed matches, minus documented 404s.
  - `DYNAMIC_EVENTS_STATUS` `loaded` count ≈ closed GI matches, with the `http_*` remainder listed.
  - No female edition ids anywhere in raw.
- [ ] **Step 3:** `dbt build --select tag:skillcorner` → PASS.
- [ ] **Step 4:** Push the branch and open a PR to `main` (body via the `mattpocock-skills:pr` skill), including the verification numbers. Bind it with the ccd_pr tools.
