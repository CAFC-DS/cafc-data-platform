# FMDB pipeline Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A weekly `fmdb-sync` Railway service that loads every men's FMDB player, person, club and competition into `CAFC_DB.FMDB_RAW` with change-only history, links FMDB players to existing CAFC ids without minting, and builds dbt staging.

**Architecture:** New flat-module package `python/extract/fmdb/` (client, hashing, entity config, store, stages, orchestrator) modelled on `python/extract/impect/railway_sync.py`. Full pulls are streamed page by page through an internal stage into transient landing tables; one transaction per entity appends only records whose hash changed. A new link-only linker `python/identity/fmdb_linker.py` writes `SOURCE_SYSTEM='FMDB'` rows into `CORE.PLAYER_IDENTITIES`. dbt runs in the same image.

**Tech Stack:** Python 3.11, `requests`, `snowflake-connector-python[pandas]`, dbt-snowflake 1.11, Railway cron, pytest.

**Spec:** `docs/superpowers/specs/2026-12-10-fmdb-pipeline-design.md` (and `2026-12-10-reep-crosswalk-design.md` for the `reep` stage).

**Depends on:** the Reep plan (`docs/superpowers/plans/2026-12-10-reep-crosswalk.md`) Tasks 1–4 and 6 (photos module) before Task 8 here; a loaded Reep release before Task 12 Step 5 (first identity apply).

## Global Constraints

- Base URL `https://api.fmdb.pro/api/`; header `x-api-key: $FMDB_API_KEY`; never log, print, store or commit the key.
- Rate: token bucket 1.2 requests/s; retry 429/5xx/timeouts with exponential backoff (max 6 tries).
- Schema `CAFC_DB.FMDB_RAW` (override with `FMDB_RAW_SCHEMA` for a dev rehearsal); staging `FMDB_RAW_STAGING`.
- Raw history never dropped: no `DROP`, `TRUNCATE`, `DELETE`, `UPDATE` on versioned tables or `SEEN`; only `_LANDING_*` rows are deleted, only `LOADS` rows updated.
- Women's competitions excluded (not women): players `sex=Male`; clubs and competitions `gameTypeNot=Female`; persons fetched unfiltered and dropped at commit if their `basedClub` is a `Female` club; staging re-filters with `include_womens_competitions`.
- Guard: a full pull with fewer than `FMDB_MIN_ROW_RATIO` (0.9) × last successful row count commits nothing.
- Connections autocommit; `PUT`/`COPY`/temp tables before `BEGIN`; one `BEGIN … COMMIT` per entity.
- `INGESTION_RUNS`: one row per stage, `SOURCE_SYSTEM='FMDB'`, `TRIGGERED_BY='fmdb-sync:<stage>'`, id via uuid token in `NOTES`, never `MAX(RUN_ID)`.
- Identity: never mint; never update an existing identity row; `IS_PRIMARY=FALSE`; `MATCH_CONFIDENCE` 100 (override, wyscout) / 95 (reep) / 80 (name_dob); guard `FMDB_IDENTITY_MAX_NEW_LINKS` = 2000.
- Schedule: cron `0 6 * * 1` (Monday 06:00 UTC, after Reep's Monday ~04:36 release). Query tag `project=cafc-data-platform;job=fmdb-sync`.
- Ask the user before production DDL, the first production load, the first identity apply, and creating the Railway service.

## Review Focus

- A record whose only change is `age`, `yearsLeft` or a currency conversion → same hash, no new version. Test in Task 2.
- FMDB returns HTTP 200 with an empty `data` list mid-pull, or the continuation ends early → guard fails, nothing committed, previous data intact. Tests in Tasks 3 and 4.
- The key leaking via an exception message (e.g. a `requests` error that includes headers or URL) → redacted. Test in Task 1.
- A player with a Wyscout id that maps to two CAFC players, → no link, candidate rows queued. Where Wyscout and Reep disagree, Wyscout wins and the Reep candidate is queued (spec §5). Test in Task 6.
- A run killed after landing but before commit → the next run's landing for a new `LOAD_ID` ignores the old rows and versioned tables have no partial data. Test in Task 4.

---

### Task 1: API client

**Files:**
- Create: `python/extract/fmdb/__init__.py`, `python/extract/fmdb/client.py`
- Test: `tests/test_fmdb_client.py`

**Interfaces:**
- Produces:
  - `class FmdbError(Exception)` (message never contains the key)
  - `class FmdbClient(api_key: str, rate_per_s: float = 1.2, session: requests.Session | None = None, sleep=time.sleep, clock=time.monotonic)`
  - `FmdbClient.get(path: str, params: dict | None = None) -> dict` (parsed JSON, `meta` + `data`)
  - `FmdbClient.iter_pages(path: str, params: dict | None = None) -> Iterator[list[dict]]` (`continuation=true`, follows `meta.continuationToken` until null)
  - `FmdbClient.count(path: str, params: dict | None = None) -> int` (`pageSize=1&includeFields=id`, returns `meta.numTotalRecords`)
  - `FmdbClient.get_text(url: str) -> str` (same auth, rate limit and retries; for kit SVGs)
  - `redact(text: str, key: str) -> str`

- [ ] **Step 1: Write the failing tests** with a fake session:
  - `test_sends_api_key_header`: request headers contain `x-api-key`.
  - `test_iter_pages_follows_token_until_null`: pages with tokens `"a"`, `"b"`, `None` → 3 lists yielded; second request has `continuationToken=a`.
  - `test_rate_limit_spaces_requests`: fake clock; 3 calls → sleeps totalling ≥ 2/1.2 s.
  - `test_retries_429_then_succeeds`: 429, 429, 200 → returns data; 2 backoff sleeps.
  - `test_gives_up_after_six_tries`: 503 ×6 → `FmdbError`.
  - `test_error_message_redacts_key`: session raises an exception whose text contains the key → `FmdbError` text contains `***` and not the key.
- [ ] **Step 2: Run to verify they fail** — `pytest tests/test_fmdb_client.py -v`.
- [ ] **Step 3: Implement.** Timeout 300 s; `User-Agent: cafc-data-platform-fmdb-sync`.
- [ ] **Step 4: Run to verify they pass.**
- [ ] **Step 5: Commit** — `git commit -m "FMDB: API client with rate limit, retries and key redaction"`.

### Task 2: Record hashing

**Files:**
- Create: `python/extract/fmdb/hashing.py`
- Test: `tests/test_fmdb_hashing.py`

**Interfaces:**
- Produces: `VOLATILE_KEYS: frozenset[str]` = `{"updated", "age", "yearsLeft", "yearsLeftReadable", "amountEUR", "amountUSD", "conversionRate", "rateFromDifferentYear"}` (removed at any depth); `VOLATILE_SUFFIXES = ("Url", "url")` (keys ending so, e.g. kit/image URLs); `record_hash(record: dict) -> str` (SHA-256 hex of `json.dumps(stripped, sort_keys=True, separators=(",", ":"), ensure_ascii=False)`).

- [ ] **Step 1: Write the failing tests:**
  - `test_age_change_same_hash`, `test_nested_years_left_change_same_hash` (inside `permanentClubContract`), `test_currency_conversion_change_same_hash` (inside `currentWage`).
  - `test_wage_change_new_hash` (`currentWage.amount` 6000 → 7000).
  - `test_contract_date_change_new_hash` (`permanentClubContract.dateTo`).
  - `test_key_order_irrelevant`.
  - `test_input_not_mutated`.
- [ ] **Step 2: Run to verify they fail.**
- [ ] **Step 3: Implement** `record_hash` (recursive strip over dicts and lists).
- [ ] **Step 4: Run to verify they pass.**
- [ ] **Step 5: Commit** — `git commit -m "FMDB: record hash that ignores self-changing fields"`.

### Task 3: Entity config and FMDB_RAW DDL

**Files:**
- Create: `python/extract/fmdb/entities.py`, `snowflake/ddl/20261210_fmdb_raw.sql`
- Test: `tests/test_fmdb_entities.py`, `tests/test_fmdb_ddl.py`

**Interfaces:**
- Produces:
  - `@dataclass(frozen=True) Entity: name: str; endpoint: str; table: str; params: dict; mode: Literal["full", "incremental", "seasonal"]; exclude_womens_club_staff: bool = False; exclude_womens_only_officials: bool = False`
  - `ENTITIES: dict[str, Entity]` with: `continents`, `regions`, `countries`, `nations` (full, no filter); `club_competitions` (`clubsCompetitions`, `gameTypeNot=Female`); `nation_competitions` (`nationsCompetitions`, `gameTypeNot=Female`); `nation_player_appearances` (`nationPlayerAppearances`, `gameTypeNot=Female`); `coverage` (`gameTypeNot=Female`); `officials` (no API filter; `exclude_womens_only_officials=True`); `stadiums`, `formations` (no filter); `clubs` (`gameTypeNot=Female`); `persons` (no API filter; `exclude_womens_club_staff=True`); `players` (`sex=Male`); `historical_values` (`historicalValues`, incremental, `type=players`); `player_appearances` (`playerAppearances`, seasonal).
  - `history_params(watermark_ms: int | None, overlap_ms: int = 86_400_000) -> dict` → `{}` if None, else `{"updatedMajorThan": str(watermark_ms - overlap_ms)}`.
  - `appearance_seasons(today: date) -> list[str]` → the current and previous season in both forms. A split season `Y/Y+1` becomes current on 1 July. 2026-06-30 → `["2025/2026", "2024/2025", "2026", "2025"]`; 2026-07-01 and 2026-12-10 → `["2026/2027", "2025/2026", "2026", "2025"]`.
  - Tables: `PLAYERS`, `PERSONS`, `CLUBS`, `CLUB_COMPETITIONS`, `NATION_COMPETITIONS`, `NATION_PLAYER_APPEARANCES`, `OFFICIALS`, `STADIUMS`, `FORMATIONS`, `COVERAGE`, `NATIONS`, `COUNTRIES`, `REGIONS`, `CONTINENTS`, `HISTORICAL_VALUES`, `PLAYER_APPEARANCES` (columns `FMDB_ID, RECORD_HASH, RECORD, FMDB_UPDATED_AT, LOAD_ID, INGESTION_RUN_ID, API_VERSION, LOADED_AT`), `SEEN (LOAD_ID, ENTITY, FMDB_ID, RECORD_HASH)`, `API_SPECS (SPEC_HASH, API_VERSION, SPEC VARIANT, LOADED_AT)`, `KITS (KIT_KEY, PART, OWNER_TYPE, OWNER_FMDB_ID, SVG VARCHAR, LOAD_ID, LOADED_AT)`, `LOADS (LOAD_ID, ENTITY, INGESTION_RUN_ID, ROWS_FETCHED, ROWS_NEW_VERSION, WATERMARK, STARTED_AT, FINISHED_AT, STATUS)`, transient `_LANDING (LOAD_ID, ENTITY, FMDB_ID, RECORD_HASH, FMDB_UPDATED_AT, RECORD)`, stage `@FMDB_RAW.LANDING`.

- [ ] **Step 1: Write the failing tests:** `players` has `sex=Male`; `persons` has no `sex` param and `exclude_womens_club_staff=True`; `officials` has `exclude_womens_only_officials=True`; clubs, club and nation competitions, nation appearances and coverage have `gameTypeNot=Female`; `ENTITIES` covers every FMDB data endpoint except `kit`, `status`, `openapi` (handled in Task 5); `history_params(None) == {}`; `history_params(1_000_000_000_000)["updatedMajorThan"] == "999913600000"`; `appearance_seasons` for `date(2026, 6, 30)`, `date(2026, 7, 1)` and `date(2026, 12, 10)` as above; DDL declares each table with `CREATE TABLE IF NOT EXISTS CAFC_DB.FMDB_RAW.<T>`, `_LANDING` is `TRANSIENT`, and has no `DROP|TRUNCATE`.
- [ ] **Step 2: Run to verify they fail.**
- [ ] **Step 3: Implement** both files. DDL header in the style of `20261208_skillcorner_raw_v2.sql` (append-only, DEV_ROLE owns by creation).
- [ ] **Step 4: Run to verify they pass.**
- [ ] **Step 5: Verify filter names against the live API** (read-only, a few requests): `count("clubs", {"gameTypeNot": "Female"})` < `count("clubs")`, and `count("playerAppearances", {"season": "2025/2026"})` > 0. If a filter name is wrong, fix `ENTITIES` and the test. Record counts in the commit message.
- [ ] **Step 6: Commit** — `git commit -m "FMDB: entity config and FMDB_RAW DDL"`.

### Task 4: Store: stream pages to landing, guard, commit versions

**Files:**
- Create: `python/extract/fmdb/store.py`
- Test: `tests/test_fmdb_store.py`

**Interfaces:**
- Consumes: `record_hash` (Task 2), `Entity` (Task 3).
- Produces:
  - `class GuardError(Exception)`
  - `@dataclass EntityResult: entity: str; load_id: str; rows_fetched: int; rows_new_version: int`
  - `class Landing(conn, schema: str, entity: Entity, load_id: str)` with `write_page(records: list[dict]) -> int` (NDJSON.gz of `{fmdb_id, record_hash, fmdb_updated_at, record}` → `PUT` to `@<schema>.LANDING/<load_id>/` → `COPY INTO <schema>._LANDING`) and `rows -> int`.
  - `last_success_rows(conn, schema: str, entity: str) -> int | None`
  - `last_watermark(conn, schema: str, entity: str) -> int | None`
  - `commit_entity(conn, schema: str, entity: Entity, load_id: str, run_id: int, api_version: str, rows_fetched: int, full: bool, min_ratio: float = 0.9, watermark: int | None = None) -> EntityResult`

- [ ] **Step 1: Write the failing tests** with a recording fake connection:
  - `test_guard_blocks_short_full_pull`: last 460,000, fetched 100,000, `full=True` → `GuardError`; no `BEGIN` recorded.
  - `test_guard_skipped_for_incremental`: `full=False`, 10 rows → commits.
  - `test_empty_full_pull_commits_nothing`: fetched 0 → `GuardError` even on first run.
  - `test_commit_inserts_only_changed_versions_in_one_transaction`: SQL between `BEGIN` and `COMMIT` includes the versioned `INSERT … SELECT` with an anti-join on `(FMDB_ID, RECORD_HASH)` against the latest row per id, the `SEEN` insert (only when `full`), and the `LOADS` update; landing `DELETE … WHERE LOAD_ID` comes after `COMMIT`.
  - `test_rollback_on_error`: an error inside the transaction → `ROLLBACK` recorded, exception re-raised, no landing delete.
  - `test_commit_reads_only_its_load_id`: every landing read filters `LOAD_ID = %(load_id)s`.
  - `test_no_destructive_sql_on_raw`: no `DELETE|UPDATE|TRUNCATE` against versioned tables or `SEEN`.
  - `test_womens_only_officials_excluded`: for an entity with `exclude_womens_only_officials`, landing rows whose every `RECORD:clubCompetitions[*].id` is a `Female` competition (latest `CLUB_COMPETITIONS`) are excluded; rows with an empty list are kept.
  - `test_womens_club_staff_excluded`: for an entity with `exclude_womens_club_staff`, the versioned and `SEEN` inserts exclude landing rows whose `RECORD:basedClub:id` is in the latest `CLUBS` versions with `RECORD:gameType = 'Female'`; rows with no `basedClub` are kept.
- [ ] **Step 2: Run to verify they fail.**
- [ ] **Step 3: Implement.** Within one pull, dedupe landing by `FMDB_ID` (keep last). `FMDB_UPDATED_AT` = `TO_TIMESTAMP_NTZ(updated / 1000)`.
- [ ] **Step 4: Run to verify they pass.**
- [ ] **Step 5: Commit** — `git commit -m "FMDB: streamed landing and change-only commit with guard"`.

### Task 5: Load stages

**Files:**
- Create: `python/extract/fmdb/stages.py`
- Test: `tests/test_fmdb_stages.py`

**Interfaces:**
- Consumes: Tasks 1, 3, 4.
- Produces: `load_entity(client: FmdbClient, conn, schema: str, entity: Entity, run_id: int, api_version: str, dry_run: bool = False, full_history: bool = False, today: date | None = None) -> EntityResult`. Full entities: `iter_pages` → `Landing.write_page` → `commit_entity(full=True)`. `historical_values`: params from `history_params(last_watermark)` (all on `full_history`), watermark = max `updated` seen, `full=False`. `player_appearances`: one pull per season in `appearance_seasons(today)` (all seasons on `full_history`), `full=False`. Dry run: counts via `client.count`, writes nothing.
  - `load_api_meta(client, conn, schema: str) -> str` — reads `status` (returns `apiVersion`) and `openapi`; inserts into `API_SPECS` only if the spec hash is new.
  - `load_kits(client, conn, schema: str, run_id: int, max_per_run: int = 3000, dry_run: bool = False) -> int` — collects `svg` URLs from the latest `CLUBS` versions linked in `int_fmdb__club_squad_bridge` (skipped with a log line if that model doesn't exist yet) and all latest `NATIONS` versions, drops keys already in `KITS`, orders by kit `year` desc, fetches up to `max_per_run`, inserts in one transaction; returns rows inserted.

- [ ] **Step 1: Write the failing tests** with fake client and fake store functions: `test_api_spec_stored_only_when_changed`; `test_kits_skip_known_keys_and_respect_cap` (5 new keys, cap 3 → 3 fetched, newest year first); `test_kits_skipped_without_bridge`; full entity pages land then commit once; history uses `updatedMajorThan` from the stored watermark and records the new max; appearances pulls each season once; dry run calls only `count` and never `write_page`/`commit_entity`.
- [ ] **Step 2: Run to verify they fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run to verify they pass.**
- [ ] **Step 5: Commit** — `git commit -m "FMDB: load stages for full, incremental and seasonal entities"`.

### Task 6: Link-only identity linker

**Files:**
- Create: `python/identity/fmdb_linker.py`
- Test: `tests/test_fmdb_linker.py`

**Interfaces:**
- Consumes: `python.identity.matcher.normalize_name`; Reep tables (`REEP_RAW.BRIDGES`, `REEP_RAW.RELEASES`) when the latest loaded release is under 60 days old.
- Produces:
  - `@dataclass FmdbPlayer: fmdb_id: str; name: str | None; common_name: str | None; birth_date: date | None; wyscout_id: str | None`
  - `@dataclass LinkDecision: fmdb: FmdbPlayer; outcome: Literal["OVERRIDE", "WYSCOUT", "REEP", "NAME_DOB", "AMBIGUOUS", "NONE"]; cafc_player_id: int | None; candidates: list[int]; note: str | None`
  - `classify(players: list[FmdbPlayer], overrides: dict[str, int], wyscout_to_cafc: dict[str, set[int]], reep_wyscout_to_cafc: dict[str, set[int]], name_dob_to_cafc: dict[tuple[str, date], set[int]]) -> list[LinkDecision]`
  - `run(conn=None, dry_run: bool = True, run_id: int | None = None, max_new: int = 2000, force: bool = False) -> dict` → counts by outcome plus `"status"`: `DRY_RUN` / `APPLIED` / `SKIPPED_GUARD`. Reads unlinked men from the latest `FMDB_RAW.PLAYERS` version per id (`RECORD:sex = 'Male'`) anti-joined to `PLAYER_IDENTITIES` (`SOURCE_SYSTEM='FMDB'`). `force=True` bypasses the guard (manual first apply only).
  - CLI: `python -m python.identity.fmdb_linker [--apply] [--force] [--max-new N]`.

- [ ] **Step 1: Write the failing tests** for `classify`:
  - `test_override_wins` over a different Wyscout match.
  - `test_wyscout_direct_single_match` → `WYSCOUT`, confidence 100 when applied.
  - `test_reep_used_when_no_direct` → `REEP`.
  - `test_name_dob_fallback` → `NAME_DOB`.
  - `test_wyscout_two_cafc_ids_is_ambiguous` → `AMBIGUOUS`, both candidates.
  - `test_wyscout_and_reep_disagree` → `WYSCOUT` link to the direct id, plus the Reep id listed in `candidates` with a `note` for review.
  - `test_no_match_is_none_never_mint`.
  - and for `run` with a fake connection: `test_guard_skips_apply` (2,001 links, `max_new=2000`) → `SKIPPED_GUARD`, no `INSERT`; `test_apply_writes_non_primary_rows` (`IS_PRIMARY` FALSE, `SOURCE_SYSTEM` `'FMDB'`, `SOURCE_CONTEXT` in `wyscout|reep|name_dob|override`) inside one `BEGIN … COMMIT`; ambiguous outcomes write `PLAYER_IDENTITY_CANDIDATES` rows; `test_never_updates_identities` (no `UPDATE … PLAYER_IDENTITIES`); `test_reep_route_skipped_when_release_over_60_days_old` (a 17-day-old release is still used).
- [ ] **Step 2: Run to verify they fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run to verify they pass.**
- [ ] **Step 5: Commit** — `git commit -m "Identity: link-only FMDB linker (Wyscout, Reep, name+DOB)"`.

### Task 7: Shared dbt runner

**Files:**
- Create: `python/dbt_runner.py`
- Modify: `python/extract/impect/dbt_stage.py` (import `DbtResult`, `run_dbt` and a parameterised `write_profiles` from `python.dbt_runner`; keep its public names and `MAIN_SELECT`/`PRE_SELECT`)
- Test: `tests/test_dbt_runner.py`; existing `tests/test_impect_dbt_stage.py` must still pass unchanged.

**Interfaces:**
- Produces: `write_profiles(path: Path, env: Mapping[str, str], query_tag: str) -> None`; `run_dbt(select: str, project_dir: Path, profiles_dir: Path) -> DbtResult` (same result rules as today: test failures alone don't fail; model error or skipped model fails).

- [ ] **Step 1: Write the failing test** `test_write_profiles_uses_given_query_tag` (`query_tag="dbt:prod:railway-fmdb-sync"` appears in the YAML; file mode 0600).
- [ ] **Step 2: Run to verify it fails.**
- [ ] **Step 3: Move the code;** impect's `write_profiles(path, env)` calls the shared one with `"dbt:prod:railway-impect-sync"`.
- [ ] **Step 4: Run** `pytest tests/test_dbt_runner.py tests/test_impect_dbt_stage.py tests/test_impect_railway_sync.py -v` → all pass.
- [ ] **Step 5: Commit** — `git commit -m "Share the dbt runner between impect-sync and fmdb-sync"`.

### Task 8: Orchestrator `railway_sync.py`

**Files:**
- Create: `python/extract/fmdb/railway_sync.py`
- Test: `tests/test_fmdb_railway_sync.py`

**Interfaces:**
- Consumes: Tasks 1–7; `python.extract.reep.load.run(conn, run_id=…)` from the Reep plan.
- Produces: `STAGES = ["reep", "photos", "reference", "clubs", "kits", "persons", "players", "history", "appearances", "identity", "dbt"]`; `main(argv: list[str] | None = None, now: datetime | None = None) -> int` with `--stages a,b`, `--dry-run`, `--full`. `reference` calls `load_api_meta` then loads `coverage, continents, regions, countries, nations, nation_competitions, nation_player_appearances, club_competitions, formations, stadiums, officials`. `kits` calls `load_kits` with `FMDB_KITS_MAX_PER_RUN`; a kits failure doesn't gate anything. `dbt` selects `source:fmdb+ source:reep+ source:wikimedia+`. `photos` calls `python.extract.wikimedia.photos.run(conn, run_id=…)`; its failure gates nothing.

- [ ] **Step 1: Write the failing tests** with fakes (pattern: `tests/test_impect_railway_sync.py`):
  - `test_each_stage_opens_own_run_row_by_token`.
  - `test_reep_failure_does_not_stop_later_stages` (exit 1 at the end, players still loaded).
  - `test_photos_failure_gates_nothing`.
  - `test_players_failure_skips_identity_but_runs_dbt`.
  - `test_dbt_skipped_when_no_load_stage_committed`.
  - `test_exit_zero_when_all_ok_and_guard_skip_counts_as_ok` (`SKIPPED_GUARD`).
  - `test_dry_run_writes_no_run_rows`.
  - `test_notes_never_contain_api_key`.
- [ ] **Step 2: Run to verify they fail.**
- [ ] **Step 3: Implement.** The identity stage calls `fmdb_linker.run(dry_run=False, run_id=…, max_new=FMDB_IDENTITY_MAX_NEW_LINKS)`.
- [ ] **Step 4: Run to verify they pass.**
- [ ] **Step 5: Commit** — `git commit -m "FMDB: staged fmdb-sync orchestrator"`.

### Task 9: Image and runbook

**Files:**
- Create: `Dockerfile.fmdb`, `python/extract/fmdb/requirements.txt`, `docs/fmdb-sync-runbook.md`

- [ ] **Step 1: Write `Dockerfile.fmdb`** from `Dockerfile.impect`: same base and dbt pins; copies `python/__init__.py`, `python/_snowflake.py`, `python/dbt_runner.py`, `python/identity/`, `python/extract/__init__.py`, `python/extract/fmdb/`, `python/extract/reep/`, `python/extract/wikimedia/`, `dbt/`; `ENV PYTHONPATH=/app DBT_PROJECT_DIR=/app/dbt`; `CMD ["python", "-u", "-m", "python.extract.fmdb.railway_sync"]`; header comment with cron `0 6 * * 1` and variables.
- [ ] **Step 2: Build locally** — `docker build -f Dockerfile.fmdb -t fmdb-sync .` → success; `docker run --rm fmdb-sync python -m python.extract.fmdb.railway_sync --help` → usage printed.
- [ ] **Step 3: Write the runbook:** stages, variables (`FMDB_API_KEY`, `SNOWFLAKE_*`, `FMDB_KITS_MAX_PER_RUN`, `FMDB_MIN_ROW_RATIO`, `FMDB_IDENTITY_MAX_NEW_LINKS`, `FMDB_RAW_SCHEMA`), running one stage by hand, the first-run procedure (Task 12), how to read `LOADS`/`SEEN`, how to review identity candidates.
- [ ] **Step 4: Commit** — `git commit -m "FMDB: Docker image and runbook"`.

### Task 10: dbt staging

**Files:**
- Create under `dbt/models/staging/fmdb/`: `_sources.yml`, `_models.yml`, `stg_fmdb__player_versions.sql`, `stg_fmdb__players.sql`, `stg_fmdb__player_contracts.sql`, `stg_fmdb__player_injuries.sql`, `stg_fmdb__player_moves.sql`, `stg_fmdb__player_ca_pa_history.sql`, `stg_fmdb__player_appearances.sql`, `stg_fmdb__clubs.sql`, `stg_fmdb__club_finances.sql`, `stg_fmdb__club_wage_history.sql`, `stg_fmdb__club_competitions.sql`, `stg_fmdb__club_kits.sql`, `stg_fmdb__nation_competitions.sql`, `stg_fmdb__nation_player_appearances.sql`, `stg_fmdb__officials.sql`, `stg_fmdb__stadiums.sql`, `stg_fmdb__formations.sql`, `stg_fmdb__coverage.sql`, `stg_fmdb__persons.sql`, `stg_fmdb__person_history.sql`, `int_fmdb__player_cafc.sql`, `int_fmdb__club_squad_bridge.sql`, `int_fmdb__person_coach_bridge.sql`
- Modify: `dbt/dbt_project.yml` (`staging: fmdb: +schema: FMDB_RAW_STAGING`, `+tags: ['fmdb']`)

**Interfaces:**
- Produces: `stg_fmdb__players` columns at least `fmdb_player_id, full_name, common_name, birth_date, nationality, second_nationality, based_club_fmdb_id, based_club_name, club_competition_name, club_competition_tier, position, best_role, current_ability, potential_ability, preferred_foot, height_cm, wage_gbp_per_week, wage_min_gbp, wage_max_gbp, contract_start, contract_end, contract_years_left, on_loan, gbe_status, gbe_exemption_reason, gbe_qualified, esc_status, guideline_wage_gbp, asking_price_gbp, homegrown, wyscout_id, valid_from`; `stg_fmdb__player_versions` the same plus `valid_to`; `int_fmdb__player_cafc(fmdb_player_id, cafc_player_id, link_method, match_confidence)`.

- [ ] **Step 1: Write the tests in `_models.yml`:** unique `(fmdb_player_id, valid_from)` on versions; unique `fmdb_player_id` on `stg_fmdb__players`; unique `fmdb_club_id`, `fmdb_person_id` on their latest views; not-null keys; `int_fmdb__player_cafc` unique `fmdb_player_id` (error) and unique `cafc_player_id` (warn); bridges one-to-one (warn).
- [ ] **Step 2: Write the models.** Versions: `lead(LOADED_AT) over (partition by FMDB_ID order by LOADED_AT)` as `valid_to`. Latest = `valid_to is null`. Women re-filter unless `var('include_womens_competitions')`: players `RECORD:sex = 'Male'`; clubs/competitions `RECORD:gameType <> 'Female'`; persons whose based club is a men's club, or with no club and whose latest `history` club is a men's club. CA/PA history: `lateral flatten(RECORD:values)` → `(fmdb_player_id, value_date, current_ability, potential_ability)`. Bridges: clubs on `RECORD:externalIds:hudlWyscoutId = IMPECT_RAW.SQUADS.WYSCOUT_ID` (then `core_squads`); persons on normalised name + DOB to `IMPECT_RAW.COACHES` (`GENDER='MALE'`), one-to-one only. Source description carries the FMDB licence note ("FMDB Pro, licensed data: internal use").
- [ ] **Step 3: Compile** — `cd dbt && dbt compile --select tag:fmdb` (dev profile) → success.
- [ ] **Step 4: Commit** — `git commit -m "FMDB: dbt staging, CAFC link and club/staff bridges"`.

### Task 11: Dev rehearsal (gated)

- [ ] **Step 1: Ask the user** to approve creating `CAFC_DB.FMDB_RAW_DEV_HUMARJI` (DDL from Task 3 with the schema swapped) for a rehearsal. Stop until yes.
- [ ] **Step 2: Rehearse** with `FMDB_RAW_SCHEMA=FMDB_RAW_DEV_HUMARJI` (source `python/extract/impect/.env` in the main checkout, absolute key path; `FMDB_API_KEY` from `~/Desktop/data_scoring/.env`): `python -m python.extract.fmdb.railway_sync --stages reference,clubs,kits,persons,players --full`. Record per entity: rows, run time, peak memory, compressed table size (`TABLE_STORAGE_METRICS`).
- [ ] **Step 3: Re-run `--stages players`** a few days later. Record `ROWS_NEW_VERSION`. If it is above ~20% of rows, diff a sample of changed records, extend `VOLATILE_KEYS` (Task 2 test first), and repeat.
- [ ] **Step 4: Linker dry run** — `python -m python.identity.fmdb_linker` against the rehearsal schema. Expected roughly 66k WYSCOUT, 15k REEP (if Reep loaded), 9k NAME_DOB, under 100 AMBIGUOUS.
- [ ] **Step 5: dbt build in dev** — `dbt build --target dev --select tag:fmdb --vars '{fmdb_enabled: true}'` with `DBT_DEV_SCHEMA=DEV_HUMARJI` and `FMDB_RAW_SCHEMA` = the rehearsal schema (without the vars the models are disabled and nothing is tested). Never through the sync's dbt stage, which is `--target prod`. Load stages are driven directly (`load_entity`, a fixed run id, no `CORE.INGESTION_RUNS` rows); Reep, photos and identity apply are not rehearsed → tests pass. Put the measured numbers in the runbook. Commit.

### Task 12: Production rollout (gated)

- [ ] **Step 1: Ask the user** to approve applying `20261210_fmdb_raw.sql` to production. Apply as `DEV_ROLE`; `SHOW TABLES IN SCHEMA CAFC_DB.FMDB_RAW`.
- [ ] **Step 2: Ask the user** to approve the first production load; run `--stages reference,clubs,kits,persons,players,history,appearances --full` locally (or as a one-off Railway run once Step 6 exists).
- [ ] **Step 3: Confirm a Reep release is loaded** (`select max(RELEASE_STAMP) from CAFC_DB.REEP_RAW.RELEASES where STATUS='LOADED'`).
- [ ] **Step 4: Linker dry run** in production; send the counts and 20 sampled `NAME_DOB` links to the user.
- [ ] **Step 5: Ask the user** to approve the first apply; run `python -m python.identity.fmdb_linker --apply --force`. Check `select SOURCE_CONTEXT, count(*) from CAFC_DB.CORE.PLAYER_IDENTITIES where SOURCE_SYSTEM='FMDB' group by 1`.
- [ ] **Step 6: Ask the user** to approve the Railway service: create `fmdb-sync` from `Dockerfile.fmdb`, variables as the runbook, cron `0 6 * * 1`, role `DEV_ROLE`.
- [ ] **Step 7: Watch the first scheduled run:** every stage `SUCCESS` in `INGESTION_RUNS` (`SOURCE_SYSTEM in ('FMDB','REEP')`), `ROWS_NEW_VERSION` in line with the rehearsal, dbt tests green. Raise the Reep freshness test to error.
