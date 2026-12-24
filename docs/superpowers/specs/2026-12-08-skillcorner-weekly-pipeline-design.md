# SkillCorner weekly pipeline: design

Date: 2026-12-08. Status: draft for approval. GI storage decided 2026-12-08: totals + splits + dynamic events.

## Why

Snowflake becomes the single home for SkillCorner data. Today the useful SkillCorner data lives only as about 3.3 GB of local JSON in `data_scoring` (`python/skillcorner_sync.py`, `python/skillcorner_gi_sync.py`), which someone runs by hand. The Snowflake copy (`SKILLCORNER_RAW.PHYSICAL_SUMMARY`) stopped in July 2026: physical only, 7 seasons, nothing from 2026/27. Consumers are data_scoring (physical score, GI in the CAFC score, SkillCorner roles in the scout app) and the recruitment platform (the similar-players league filter). They should read one maintained copy.

## Goals

- **Backfill** every finished men's season the account can access, and **load weekly** every season in progress, for both **physical** and **game intelligence (GI)**, and land it in `CAFC_DB.SKILLCORNER_RAW`.
- Store both at **match-by-match** grain: one row per player per match.
- Raw data is kept exactly as SkillCorner sent it. Reprocessed seasons are added as new copies, never edited in place. dbt picks the latest copy.
- Keep the Championship 2025/26 physical data we can no longer download, and make it available alongside the new data.

## Non-goals

- Rewiring data_scoring or the recruitment app to read from Snowflake. That's the next piece of work, once this is live.
- Tracking data (the account has no tracking licence).
- FMDB and IMPECT rebuilds. They follow this one.

## Anti-goals

- Losing or overwriting the archived Championship 2025/26 data.
- Women's competitions entering the platform (platform rule, see `womens-competitions-excluded`).
- The API token appearing in logs, errors or stored JSON.

## Facts this design rests on (checked live 2026-12-08)

- **Licence:** 38 physical seasons (34 men's) and 18 GI seasons (17 men's). No tracking.
  - The account sees exactly these 39 seasons (10,966 matches). Nothing older is reachable, so "all seasons we have access to" means this list.
  - Per-event GI ("dynamic events", `/match/{id}/dynamic_events/`) works for the GI seasons and returns 403 for the rest.
- **Season scope (men's only):**

  | | Physical | GI |
  |---|---|---|
  | **Finished (backfill once)** | 559 Eredivisie 23/24, 795 Allsvenskan 2024, 890 Championship 24/25, 893 League One 24/25, 894 League Two 24/25, 937 Scottish Prem 24/25, 1390 + 1756 Argentina 2026, 1393 MLS 2026, 1397 Allsvenskan 2026, 1425 J1 100 Year 2026 | 890 Championship 24/25, 1216 Championship 25/26, 1393 MLS 2026, 1397 Allsvenskan 2026 |
  | **In progress (weekly)** | 1396 Eliteserien 2026 + every 2026/27 season: Championship, League One, League Two, PL2 (U21), Scottish Prem, Eredivisie, Ligue 1, Ligue 2, 2. Bundesliga, Austria, Belgium, Croatia, Czechia, Denmark, Poland, Portugal, Serbia, Switzerland, Hungary, J1, A-League | 1396 Eliteserien 2026 + 2026/27: Championship, League One, Scottish Prem, Eredivisie, Ligue 2, Austria, Belgium, Croatia, Czechia, Denmark, Portugal, Switzerland |
  | **Archive only** | 1216 Championship 25/26 (licence lost) | n/a |

  "Finished" and "in progress" aren't hard-coded. Each run decides from the match statuses (`closed` vs `not_started`), and a season moves to finished once every match is closed.
- **Championship 2025/26 (edition 1216):** physical returns 403, GI is still available.
- **Backup:** `SKILLCORNER_RAW.PHYSICAL_SUMMARY` was cloned to `CAFC_DB.SKILLCORNER_ARCHIVE.PHYSICAL_SUMMARY_2026_12_08` (84,849 rows, hash verified; DDL in `snowflake/ddl/20261208_skillcorner_archive_physical_summary.sql`).
- **Physical endpoint:** `GET /physical/?competition_edition=<id>&group_by=player,match&average_per=match&response_format=json&data_version=4.0` returns one row per player per match for a whole season.
  - Version 4.0 (switched 2026-12-09; was 3.0.3) is the newest the API accepts. It adds elite-sprint metrics and `physical_quality_index`, drops `physical_check_passed`, and reprocesses every metric slightly. The load watermark includes the data version, so a version change re-pulls finished seasons once. GI (`data_version=3`) and dynamic events (2 or 3) have no v4.
  - It's paged with an `after` cursor.
  - `period=full,h1,h2` and `possession=all,tip,otip` add the half and in/out-of-possession splits (the old table's 178 columns).
- **GI endpoints:** `GET /metrics/game_intelligence/{in_possession/off_ball_runs, in_possession/passing_options, in_possession/player_possessions, in_possession/passes, out_of_possession/on_ball_engagements}/?competition_edition=<id>&data_version=3` returns player-match rows with `match_id`.
  - Pages are up to 10k rows (limit/offset).
  - Example: Championship 2026/27 passes has 7,085 rows.
- **Reprocessing:** `GET /data_collections/?competition_edition=<id>` changes when SkillCorner reprocesses a season. data_scoring already uses it this way.
- **Auth:** a `token` query parameter. Header auth doesn't work.
- **Id bridge:** IMPECT gives a SkillCorner id for players and matches (`stg_impect__players.skill_corner_id`, `stg_impect__matches.skill_corner_id`).

## Approaches considered

1. **Per-match calls** (`/match/{id}/physical/` and `/match/{id}/metrics/game_intelligence/...`). This is how the old loader worked. It takes thousands of calls a week across 34 seasons, it's slow, and it's what died in the July backfill. Rejected.
2. **Season-wide calls grouped by player and match.** Chosen. It gives the same match-by-match grain in a handful of calls per season, and reuses data_scoring's tested client.
3. **Season-wide aggregates (per 90 / season totals), as data_scoring stores today.** Rejected: you asked for match-by-match values, and season figures can be rebuilt from match totals in dbt.

## Design

### Extractor: `python/extract/skillcorner/`

Port data_scoring's `Client` (retries with backoff, cursor and offset paging, completeness checks against `count`, errors that never include the token). Replace `skillcorner_api.py` and `load_physical_summary.py` with:

- `sync.py`: one entry point.
  1. Discover licensed seasons (`/competition_editions/?user=true&component_permission_for=physical`, then the same for `gi_in_possession`).
  2. Drop seasons whose competition `gender != 'male'`.
  3. For each season, read `/data_collections/`. Pull it when it's new, in progress, or its watermark changed since the last load.
  4. Fetch every page for a season into memory, then insert, so a failed request never leaves half a season.
- Flags: `--editions`, `--full` (ignore watermarks; used for the backfill), `--dry-run`, `--triggered-by`.
- Logs to `CORE.INGESTION_RUNS` as the other extractors do. It also closes the two stuck runs (1302, 1501) once, as housekeeping.

### Raw tables (`CAFC_DB.SKILLCORNER_RAW`, DDL hand-written)

All tables have these columns:
- `LOAD_ID`: one per (season, data group) pull
- `INGESTION_RUN_ID`
- `COMPETITION_EDITION_ID`
- `DATA_VERSION`
- `REQUEST_PARAMS` (VARIANT, token removed)
- `WATERMARK_HASH`
- `LOADED_AT`
- `RECORD` (VARIANT): one API row

| Table | Contents | Grain of `RECORD` |
|---|---|---|
| `PHYSICAL_PLAYER_MATCH` | physical, match totals, full/h1/h2 × all/tip/otip | player × match |
| `GI_PLAYER_MATCH` | all five GI groups with every split each group allows (see below), plus a `GI_FAMILY` column | player × match (per group) |
| `GI_DYNAMIC_EVENTS` | per-event GI from `/match/{id}/dynamic_events/`, GI seasons only | event (about 4,300 per match, 310 fields) |
| `MATCHES` | `/matches/` per season | match |
| `COMPETITION_EDITIONS` | licensed season catalogue per run, with what each is licensed for | season |
| `DATA_COLLECTIONS` | watermark responses | season |

### GI: what to store

SkillCorner offers GI at three levels, checked on Championship match 2088674:

1. **Player-match totals:** 32–70 columns per group.
2. **Player-match totals with splits:** the same rows with extra columns broken down by context. Each group allows different splits, and the allowed ones can be combined in one call (passes: 53 → 204 columns). Allowed splits:
   - off-ball runs: phase, run type
   - passing options: phase, line-break level, line-break type
   - possessions: phase, pressure intensity
   - passes: all five
   - on-ball engagements: phase, engagement type
3. **Dynamic events:** every run, passing option, engagement, possession and phase of play, with coordinates and timings.
   - About 4 MB of CSV per match (4,338 events, 310 fields), one call per match (about 2.4 s).
   - Backfill: about 3,650 played GI matches today, roughly 15 GB of CSV and 2.5 hours.
   - Weekly: about 100–130 matches.

Decided (user, 2026-12-08): store **level 2 for the weekly job and the backfill**, and also land **level 3 raw** (`GI_DYNAMIC_EVENTS`) with no dbt modelling until someone needs it.
- Level 2 is what scoring and recruitment use: one row per player per match, fully re-pulled by season, cheap.
- Level 3 is the only way to answer questions the totals don't, such as runs into a specific zone or events against a given opponent shape.
- The Championship 25/26 physical licence disappeared without notice. Data we don't store can go the same way.

### Raw storage

Storing whole API rows as VARIANT means a new or renamed SkillCorner column never breaks a load.

### dbt (`dbt/models/staging/skillcorner/`)

- `stg_skillcorner__physical_player_match`: keeps the latest `LOAD_ID` per season, turns the JSON into typed columns, filters out women's competitions.
  - It also brings in Championship 2025/26 from `SKILLCORNER_ARCHIVE.PHYSICAL_SUMMARY_2026_12_08`, renaming its columns to match. A `SOURCE` column says `api` or `archive_2026_12_08`.
- `stg_skillcorner__gi_<family>` (five models): same latest-load rule, one per GI group.
- `stg_skillcorner__matches`.
- Bridge to IMPECT and canonical ids:
  - `int_skillcorner__player_bridge` matches SkillCorner player ids to IMPECT ids only where the link is one-to-one, as data_scoring's `id_map` does today.
  - Matches link via `stg_impect__matches.skill_corner_id`.
- Tests:
  - uniqueness of (match, player) per model
  - not-null keys
  - every licensed season has rows after a run

### Schedule: Railway service `skillcorner-sync`

- Moved from GitHub Actions on 2026-12-09 so every loader runs in one place (GitHub's 6-hour job limit also rules out re-backfills there).
- Image `Dockerfile.skillcorner`; Railway cron `0 6 * * 0` (UTC), alongside `impect-backfill` and finished well before `scout-refresh` at 09:00 UTC.
- Variables: `SKILLCORNER_API_KEY` plus the Snowflake variables `impect-backfill` uses (`SNOWFLAKE_PRIVATE_KEY` holds the PEM text).
- Re-backfill: run the service once with `--full` in its start command.

### Backfill (one-off) vs weekly loader

Both use the same `sync.py`.

- **Backfill:** `sync.py --full` pulls every men's season in the scope table, finished and in progress.
  - Physical and GI totals are a few calls per season, about 34 + 17×5 season pulls.
  - Dynamic events are one call per played match. They run as a separate resumable step (`--dynamic-events`) that skips matches already loaded, so an interrupted run carries on next time.
  - No need to load data_scoring's local JSON: it's per-90 season data, not match totals.
  - The older physical seasons (559, 795, 890, 893, 894, 937) are re-pulled in the new format. Championship 2025/26 physical comes only from the archive.
- **Weekly loader:**
  - Re-pulls physical and GI totals for every in-progress season, so late corrections get picked up.
  - Re-pulls finished seasons only when their watermark changes.
  - Fetches dynamic events only for newly closed matches.
  - Picks up a newly licensed season automatically on its next run.

### Retire

- Remove `load_physical_summary.py` and `skillcorner_api.py` (they stay in git history).
- Leave `SKILLCORNER_RAW.PHYSICAL_SUMMARY` in place, untouched, until consumers have moved. The archive clone is the safe copy either way.
- Update the SkillCorner section of `docs/raw-event-data-usage-guide.md`.

## Calls I made (correct any)

- **Physical normalisation:** match totals (`average_per=match`). Per-90 and per-60-ball-in-play figures are rebuilt in dbt from totals and the minutes columns (all/tip/otip).
  - Checked 2026-12-08 on Championship 26/27 (6,275 player-matches, `check_normalisation.py`): SkillCorner's p60bip equals `(metric_full_tip + metric_full_otip) / (minutes_full_tip + minutes_full_otip) * 60`.
    - Median error is 0.007%; max is 0.16% (total distance, HSR, sprint distance, HI count). Rebuild OK, so p60bip isn't pulled separately.
    - Note: p60bip is a ball-in-play figure, so use tip + otip, not `_full_all`.
- **Grain:** one row per player per match (`group_by=player,match`), not split by position.
  - GI's default grain may include position: the 7,085 GI rows vs 6,597 physical rows for the same season suggests that.
  - Confirmed on one match: GI with `group_by=player,match` gives 29 rows, the same as the default. Verify across a full season during the build.
- **GI splits:** every split each group allows is pulled into the same rows. They're extra columns, not extra rows, and cost nothing in calls.
- **Dynamic events:** landed raw only, with no dbt models until there's a use for them.
- **Premier League 2 (U21, men)** is included, since it's men's and licensed.
- **Physical-check-failed rows are kept**, with `physical_check_passed` as a column. Consumers filter on it, as post-match did.
- **Weekly scope:**
  - Seasons in progress are always re-pulled.
  - Finished seasons are re-pulled only when their watermark changes.

## Left to the builder

Exact column renames for the archive mapping, page sizes, and dbt test thresholds.
