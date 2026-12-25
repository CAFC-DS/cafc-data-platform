# Reep crosswalk Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Load each weekly Reep release (football id crosswalk) into `CAFC_DB.REEP_RAW` with change-only history, expose CAFC player → provider ids in dbt, and store free Wikimedia Commons photo references (file, photographer, licence) for CAFC players with a Wikidata id.

**Architecture:** A small Python module `python/extract/reep/` discovers the latest release, downloads and checksum-verifies the gz files, archives them to an internal stage, lands them in transient tables, filters out women's entities, and in one transaction appends new rows and removal rows. dbt staging builds current views and provider-id lookups. It runs alone from the CLI and as the first stage of `fmdb-sync` (wired in the FMDB plan).

**Tech Stack:** Python 3.11, `requests`, `snowflake-connector-python`, Snowflake internal stage + `COPY INTO`, dbt-snowflake 1.11, pytest.

**Spec:** `docs/superpowers/specs/2026-12-10-reep-crosswalk-design.md`

## Global Constraints

- Database `CAFC_DB`, schema `REEP_RAW`; staging schema `REEP_RAW_STAGING` (prod target).
- Raw history is never dropped or truncated: no `DROP`, `TRUNCATE`, `DELETE` or `UPDATE` on `REEP_RAW` tables other than transient `_LANDING_*` tables and `RELEASES.STATUS`.
- Manifest URL: `https://data.reep.football/releases/latest.json`; file URL = `https://data.reep.football/` + `files[<name>].key`.
- Files loaded: `entities.csv.gz`, `bridges.csv.gz`, `redirects.csv.gz`, `provider_aliases.csv.gz`, `overlay_links.csv.gz`; `LICENSE.txt` archived only.
- Photos: schema `CAFC_DB.WIKIMEDIA_RAW`; Wikidata SPARQL batches of 400 QIDs, Commons API batches of 50 titles, 1 request/s each; User-Agent `cafc-data-platform/1.0 (internal data pipeline)` with no personal contact details; image files are not downloaded.
- Women's entities (`entities.gender = 'women'`) never pass landing. Blank gender is kept.
- Row-count guard: fail without committing if landing `bridges` < 0.9 × last loaded release's `ROWS_BRIDGES`.
- Connections are autocommit; DDL, `PUT`, `COPY` and temp tables run before `BEGIN`; one explicit `BEGIN … COMMIT` per release.
- `INGESTION_RUNS` row per run: `SOURCE_SYSTEM='REEP'`, id found by uuid token in `NOTES`, never `MAX(RUN_ID)`.
- Citation in the dbt source description: "Reep, the football identity register (reep.football)" + release stamp.
- Ask the user before applying DDL to production Snowflake or running the first production load.

## Review Focus

- A release whose stamp is already `LOADED` → the run does nothing and succeeds (no duplicate rows). Test in Task 4.
- A checksum mismatch or a truncated download → nothing is landed or committed, the run fails. Test in Task 2.
- A release that is much smaller than the last (Reep pipeline fault) → guard fails before `BEGIN`. Test in Task 3.
- A Reep id redirected (merged) to another → current views follow `REDIRECTS` to the surviving id. Test in Task 5 (dbt).
- A CAFC player that maps to two Reep players, or a Reep player with two Transfermarkt ids → no row / null column, never a guess. Test in Task 5 (dbt).
- A Commons file deleted or renamed after we stored it, or a Wikidata image swapped → a removal row and the new pair; the photo model shows only current pairs. Test in Task 6.

---

### Task 1: REEP_RAW DDL

**Files:**
- Create: `snowflake/ddl/20261210_reep_raw.sql`
- Test: `tests/test_reep_ddl.py`

**Interfaces:**
- Produces: schema `CAFC_DB.REEP_RAW` with tables `RELEASES`, `ENTITIES`, `BRIDGES`, `REDIRECTS`, `PROVIDER_ALIASES`, `OVERLAY_LINKS`, `REMOVALS` (columns exactly as the spec's raw layout table), transient `_LANDING_ENTITIES`, `_LANDING_BRIDGES`, `_LANDING_REDIRECTS`, `_LANDING_PROVIDER_ALIASES`, `_LANDING_OVERLAY_LINKS` (file columns + `LOAD_ID VARCHAR`), stage `@CAFC_DB.REEP_RAW.RELEASE_FILES`.

- [ ] **Step 1: Write the failing test**

```python
DDL = (ROOT / "snowflake/ddl/20261210_reep_raw.sql").read_text()

def test_tables_declared():
    for t in ("RELEASES", "ENTITIES", "BRIDGES", "REDIRECTS", "PROVIDER_ALIASES", "OVERLAY_LINKS", "REMOVALS"):
        assert f"CREATE TABLE IF NOT EXISTS CAFC_DB.REEP_RAW.{t}" in DDL

def test_landing_tables_are_transient():
    for t in ("ENTITIES", "BRIDGES", "REDIRECTS", "PROVIDER_ALIASES", "OVERLAY_LINKS"):
        assert f"CREATE TRANSIENT TABLE IF NOT EXISTS CAFC_DB.REEP_RAW._LANDING_{t}" in DDL

def test_stage_declared():
    assert "CREATE STAGE IF NOT EXISTS CAFC_DB.REEP_RAW.RELEASE_FILES" in DDL

def test_no_destructive_statements():
    assert not re.search(r"\b(DROP|TRUNCATE)\b", DDL, re.I)
```

- [ ] **Step 2: Run test to verify it fails** — `pytest tests/test_reep_ddl.py -v` → FAIL (file missing).
- [ ] **Step 3: Write the DDL** with a header comment (purpose, append-only rule, DEV_ROLE owns by creation, `DATA_PLATFORM_ROLE` not provisioned) in the style of `20261208_skillcorner_raw_v2.sql`. `ROW_KEY` in `REMOVALS` is VARIANT.
- [ ] **Step 4: Run test to verify it passes.**
- [ ] **Step 5: Commit** — `git commit -m "Reep: REEP_RAW DDL"`.

### Task 2: Release discovery and verified download

**Files:**
- Create: `python/extract/reep/__init__.py`, `python/extract/reep/release.py`
- Test: `tests/test_reep_release.py`

**Interfaces:**
- Produces:
  - `@dataclass FileRef: name: str; key: str; sha256: str; bytes: int`
  - `@dataclass Release: stamp: str; generated_at: str; manifest_sha256: str; files: dict[str, FileRef]`
  - `class ChecksumError(Exception)`
  - `fetch_release(session: requests.Session) -> Release` (latest.json → release.json)
  - `download(release: Release, names: list[str], dest: Path, session: requests.Session) -> dict[str, Path]` streams each file to `dest/<name>`, verifies sha256 and byte size, raises `ChecksumError` naming the file on mismatch.

- [ ] **Step 1: Write the failing tests** using a fake session that serves a fixture `latest.json`, `release.json` and small byte payloads:
  - `test_fetch_release_follows_latest_to_release_json`: `release.stamp == "2026-11-23.1"`, `"bridges.csv.gz" in release.files`.
  - `test_download_verifies_sha256`: good payload returns the path; file bytes equal payload.
  - `test_download_rejects_bad_checksum`: tampered payload → `pytest.raises(ChecksumError, match="bridges.csv.gz")`.
  - `test_download_rejects_short_file`: payload shorter than `bytes` → `ChecksumError`.
- [ ] **Step 2: Run to verify they fail.**
- [ ] **Step 3: Implement** `fetch_release` and `download` (stream with `iter_content`, hash while writing, timeout 300 s, `raise_for_status`).
- [ ] **Step 4: Run to verify they pass.**
- [ ] **Step 5: Commit** — `git commit -m "Reep: release discovery and verified download"`.

### Task 3: Store: archive, land, filter, guard, commit

**Files:**
- Create: `python/extract/reep/store.py`
- Test: `tests/test_reep_store.py`

**Interfaces:**
- Consumes: `Release`, paths from Task 2.
- Produces:
  - `class GuardError(Exception)`
  - `@dataclass CommitResult: new_entities: int; new_bridges: int; new_redirects: int; new_aliases: int; removed: int; rows_bridges: int`
  - `archive_and_land(conn, release: Release, paths: dict[str, Path], load_id: str) -> None` — `PUT file://… @CAFC_DB.REEP_RAW.RELEASE_FILES/<stamp>/ AUTO_COMPRESS=FALSE`, then `COPY INTO _LANDING_<T> … FILE_FORMAT=(TYPE=CSV COMPRESSION=GZIP SKIP_HEADER=1 FIELD_OPTIONALLY_ENCLOSED_BY='"')` with `LOAD_ID` set; `LICENSE.txt` is PUT only.
  - `last_loaded_bridge_rows(conn) -> int | None`
  - `commit_release(conn, release: Release, load_id: str, run_id: int, min_ratio: float = 0.9) -> CommitResult`

- [ ] **Step 1: Write the failing tests** against a recording fake connection (pattern: `tests/test_impect_railway_sync.py` `Conn`):
  - `test_guard_fails_before_begin`: last loaded 11,000,000, landing 9,000,000 → `GuardError`; recorded SQL contains no `BEGIN`.
  - `test_commit_runs_inserts_inside_one_transaction`: statements between `BEGIN` and `COMMIT` include `INSERT INTO CAFC_DB.REEP_RAW.BRIDGES`, `INSERT INTO CAFC_DB.REEP_RAW.REMOVALS`, `INSERT INTO CAFC_DB.REEP_RAW.RELEASES`; `COPY INTO` and `PUT` appear before `BEGIN`.
  - `test_women_entities_filtered`: the `BRIDGES` insert SQL excludes reep_ids whose landing entity has `GENDER = 'women'`.
  - `test_no_delete_or_update_on_raw_tables`: no recorded statement matches `(DELETE|UPDATE|TRUNCATE).*REEP_RAW\.(?!_LANDING)` except `UPDATE … RELEASES SET STATUS`.
  - `test_first_release_has_no_guard`: `last_loaded_bridge_rows` → `None` → no `GuardError`.
- [ ] **Step 2: Run to verify they fail.**
- [ ] **Step 3: Implement.** New rows = landing rows anti-joined to existing rows on the natural key (bridges: `reep_id, provider, namespace, external_id`; entities: `reep_id` + `ROW_HASH` = `SHA2` of the other columns; redirects: `from_id, to_id`; overlay links: `reep_id, qid`; aliases: all columns). Removals = rows in the latest state not in landing and not already removed since they last appeared. Landing rows for the `LOAD_ID` are deleted after `COMMIT`; on any exception `ROLLBACK` and re-raise.
- [ ] **Step 4: Run to verify they pass.**
- [ ] **Step 5: Commit** — `git commit -m "Reep: land, filter, guard and commit a release"`.

### Task 4: Entry point and run logging

**Files:**
- Create: `python/extract/reep/load.py`
- Test: `tests/test_reep_load.py`

**Interfaces:**
- Consumes: Tasks 2–3.
- Produces: `run(conn=None, stamp: str | None = None, dry_run: bool = False, run_id: int | None = None) -> dict` returning `{"status": "LOADED" | "UP_TO_DATE" | "DRY_RUN", "stamp": str, **CommitResult fields}`. When `run_id` is None it opens and closes its own `INGESTION_RUNS` row (`SOURCE_SYSTEM='REEP'`, `TRIGGERED_BY='reep.load'`, uuid token). CLI: `python -m python.extract.reep.load [--dry-run]`.

- [ ] **Step 1: Write the failing tests:**
  - `test_already_loaded_stamp_is_up_to_date`: `RELEASES` has the stamp `LOADED` → returns `UP_TO_DATE`, no download called.
  - `test_dry_run_downloads_and_reports_without_writing`: no `INSERT`/`PUT`/`COPY` recorded; returns counts of rows per file.
  - `test_run_row_found_by_token_not_max`: recorded SQL selects `RUN_ID … WHERE NOTES = %(token)s`; never `MAX(RUN_ID)`.
  - `test_failure_closes_run_row_failed`: `GuardError` → run row `STATUS='FAILED'`, exception re-raised.
- [ ] **Step 2: Run to verify they fail.**
- [ ] **Step 3: Implement** (temp dir for downloads, removed afterwards).
- [ ] **Step 4: Run to verify they pass.**
- [ ] **Step 5: Commit** — `git commit -m "Reep: loader entry point with run logging"`.

### Task 5: dbt staging and provider-id models

**Files:**
- Create: `dbt/models/staging/reep/_sources.yml`, `_models.yml`, `stg_reep__bridges_current.sql`, `stg_reep__entities_current.sql`, `int_reep__player_provider_ids.sql`, `int_reep__cafc_player_ids.sql`, `int_reep__team_provider_ids.sql`, `int_reep__coach_provider_ids.sql`, `int_reep__cafc_conflicts.sql`, `tests/reep_cafc_player_multi_reep.sql`
- Modify: `dbt/dbt_project.yml` (add `staging: reep: +schema: REEP_RAW_STAGING`, `+tags: ['reep']`)

**Interfaces:**
- Produces: `int_reep__cafc_player_ids(cafc_player_id, reep_id, impect_id, wyscout_id, transfermarkt_id, skillcorner_id, opta_id, capology_id, fbref_id, sofascore_id, statsbomb_id)`; `int_reep__player_provider_ids(reep_id, <same provider columns>)`. Provider/namespace pairs: impect/player, wyscout/player, transfermarkt/spieler, skillcorner/player, opta/person, capology/player, fbref/person, sofascore/player, statsbomb/offline_player.

- [ ] **Step 1: Write the schema tests in `_models.yml`:** `unique` + `not_null` on `reep_id` in the provider-id models and in `int_reep__cafc_player_ids`; `unique` on `cafc_player_id` in `int_reep__cafc_player_ids`; `accepted_values` on `int_reep__cafc_conflicts.conflict_type` (`reep_to_many_cafc`, `cafc_to_many_reep`, `wyscout_mismatch`); a singular warn test `tests/reep_cafc_player_multi_reep.sql` returning conflict rows; singular test `tests/reep_last_check_fresh.sql` that fails if the latest `CORE.INGESTION_RUNS` row with `SOURCE_SYSTEM='REEP'` and `STATUS='SUCCESS'` is over 10 days old (`severity: warn` until `fmdb-sync` schedules the loader, then error). An `UP_TO_DATE` run is a success.
- [ ] **Step 2: Write the models.** Current = not removed since last appearance, resolved through `REDIRECTS` (follow chains to the final id), filtered on current gender `<> 'women'`. Provider columns use `iff(count(distinct external_id) = 1, any_value(external_id), null)`. CAFC join via `CORE.PLAYER_IDENTITIES` `SOURCE_SYSTEM='IMPECT'`. Any reep_id or cafc_player_id in `int_reep__cafc_conflicts` is excluded from `int_reep__cafc_player_ids`. Coaches: `men`, or blank with an IMPECT coach id whose `IMPECT_RAW.COACHES.GENDER = 'MALE'` (first confirm on a few known coaches that IMPECT's coach `GENDER` reflects the men's game; if it is the person's sex, use "appears in a men's IMPECT iteration"). Teams: `men` only. Matches are not staged.
- [ ] **Step 3: Compile** — `cd dbt && dbt compile --select tag:reep` (dev profile, `DBT_DEV_SCHEMA=DEV_HUMARJI`). Expected: success.
- [ ] **Step 4: Commit** — `git commit -m "Reep: dbt staging and provider-id models"`.

### Task 6: Wikimedia photo references

**Files:**
- Create: `snowflake/ddl/20261210_wikimedia_raw.sql`, `python/extract/wikimedia/__init__.py`, `python/extract/wikimedia/photos.py`
- Test: `tests/test_wikimedia_photos.py`, `tests/test_wikimedia_ddl.py`

**Interfaces:**
- Consumes: `int_reep__cafc_player_ids` (Task 5), `REEP_RAW.OVERLAY_LINKS` (Task 3).
- Produces:
  - DDL: `WIKIMEDIA_RAW.ENTITY_IMAGES`, `ENTITY_IMAGE_REMOVALS`, `COMMONS_FILES` (columns as the spec), additive only.
  - `p18_images(session, qids: list[str], batch: int = 400, sleep=time.sleep) -> dict[str, list[str]]` (QID → file names, URL-decoded, without the `File:` prefix).
  - `commons_metadata(session, file_names: list[str], batch: int = 50, sleep=time.sleep) -> dict[str, dict]` (file name → imageinfo dict incl. `extmetadata`, `url`, `width`, `height`, `mime`; missing files map to `{"missing": True}`).
  - `run(conn=None, run_id: int | None = None, dry_run: bool = False, session=None) -> dict` → `{"qids": int, "with_image": int, "new_pairs": int, "removed_pairs": int, "files_refreshed": int}`; opens its own `INGESTION_RUNS` row (`SOURCE_SYSTEM='WIKIMEDIA'`, uuid token) when `run_id` is None. CLI `python -m python.extract.wikimedia.photos [--dry-run]`.

- [ ] **Step 1: Write the failing tests** with a fake session:
  - `test_p18_batches_of_400_with_pause` (900 QIDs → 3 requests, 2 sleeps of ≥1 s).
  - `test_p18_decodes_file_names` (`.../Special:FilePath/Miles%20Leaburn%202023.jpg` → `Miles Leaburn 2023.jpg`).
  - `test_commons_batches_of_50_and_flags_missing`.
  - `test_user_agent_has_no_email` (header matches `cafc-data-platform/1.0` and contains no `@`).
  - `test_run_appends_only_new_pairs_and_writes_removals` (stored A→x, A→y; fetched A→x, A→z → one new pair A→z, one removal A→y) inside one `BEGIN … COMMIT`.
  - `test_commons_refetch_only_new_or_older_than_90_days`.
  - `test_skips_when_reep_model_missing` (returns `{"qids": 0, …}` and logs, no error).
  - DDL test: tables declared with `CREATE TABLE IF NOT EXISTS CAFC_DB.WIKIMEDIA_RAW.<T>`; no `DROP|TRUNCATE`.
- [ ] **Step 2: Run to verify they fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run to verify they pass.**
- [ ] **Step 5: dbt models** `dbt/models/staging/wikimedia/` (`_sources.yml`, `_models.yml`, `stg_wikimedia__commons_files.sql`, `int_cafc_player_photos.sql`; `+schema: WIKIMEDIA_RAW_STAGING`, tag `reep`) with the spec's columns, `credit_line`, newest-photo rule and tests (unique `cafc_player_id`; `license_short_name` not null; `accepted_values`-style test that the licence matches `^(CC0|CC BY|CC BY-SA|Public domain|GFDL)`). `dbt compile --select tag:reep` → success.
- [ ] **Step 6: Commit** — `git commit -m "Wikimedia: free player photo references from Wikidata and Commons"`.

### Task 7: Production rollout (gated)

- [ ] **Step 1: Ask the user** to approve applying `20261210_reep_raw.sql` to production Snowflake. Stop until they say yes.
- [ ] **Step 2: Apply the DDL** as `DEV_ROLE`; confirm with `SHOW TABLES IN SCHEMA CAFC_DB.REEP_RAW` (7 tables + 5 landing).
- [ ] **Step 3: Dry run** — `python -m python.extract.reep.load --dry-run`. Expected: stamp printed, ~11.2M bridge rows, ~2.06M entities.
- [ ] **Step 4: Ask the user** to approve the first load. Then run `python -m python.extract.reep.load`. Expected: `LOADED`, `new_bridges` ≈ 11M minus women's rows.
- [ ] **Step 5: Re-run** the loader. Expected: `UP_TO_DATE`, no new rows.
- [ ] **Step 6: Build dbt in dev** — `dbt build --select tag:reep` with `DBT_DEV_SCHEMA=DEV_HUMARJI`. Expected: tests pass; `select count(*) from int_reep__cafc_player_ids` ≈ 98,000 and `count(transfermarkt_id)` ≈ 97,000 (measured 98,658 / 97,409).
- [ ] **Step 7: Ask the user** to approve the `WIKIMEDIA_RAW` DDL and the first photo run; apply, then `python -m python.extract.wikimedia.photos`. Expected: ~59,600 QIDs checked, ~23,000 with an image; `dbt build --select tag:reep` in dev, `select count(*) from int_cafc_player_photos` ≈ 23,000.
- [ ] **Step 8: Add the runbook** `docs/reep-runbook.md` (what Reep and the photo step load, CLI, how to re-run a stamp, licence and credit rules for showing photos). Commit.

Scheduling is done by the FMDB plan's `reep` and `photos` stages in `fmdb-sync`.
