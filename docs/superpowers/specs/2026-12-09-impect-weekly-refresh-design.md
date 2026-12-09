# IMPECT refresh on Railway: design

Date: 2026-12-09. Status: draft for approval.

## Why

The recruitment platform, the data-scoring model and the match reports all read
IMPECT data from Snowflake, but only part of it is kept current:

- Match events are current (Championship via GitHub Actions, other leagues via
  the Railway `impect-backfill` queue), but IMPECT recalculated ~169k matches on
  18–23 Nov 2026 and **132k of our 133k stored matches predate that**. Sampled
  matches: ~6% of player-match KPI values changed, the biggest in
  `DISTANCE_TO_GOAL_COVERED_FDR` (used by data-scoring) and some in
  `BYPASSED_OPPONENTS`.
- Players, squads, iterations and countries were last loaded on 6 Nov (one-off).
  Coaches Feb, stadiums Apr, KPI glossary Jun. The player identity matcher last
  ran 6 Nov, so new and moved players are missing from the app.
- Match-level player KPIs exist only for the Championship and stop in April. The
  app's technical-metrics page (`/players/{id}/technical-metrics`) joins
  `CORE_PLAYER_FIXTURE_KPIS` to events, so **it only works for Championship
  players, up to April**.
- Season-average KPIs (`ITERATION_PLAYER_KPIS` / `ITERATION_SQUAD_KPIS`) have no
  scheduled refresh.
- The all-leagues incremental cursor (`IMPECT_FEED_CURSORS.MATCH_EVENTS_V5`) last
  moved on 14 Sep; only the Championship cursor is live.
- Four jobs call the IMPECT API on their own schedules and share one rate limit.

Goal: one Railway service that keeps everything below current, driven by IMPECT's
update and delete feeds, so every consumer reads fresh data from Snowflake.

## Who reads what (drives priority)

| Consumer | Reads | Notes |
|---|---|---|
| Recruitment app (`dependable-adventure`, branch `cutover/full`) | `APP_COMPAT.players/matches/players_base`, `IMPECT_RAW.EVENTS`, `ITERATIONS`, `MATCH_INFO`, `CORE_PLAYER_FIXTURE_KPIS`, `CORE_PLAYER_CURRENT_CONTEXT`, `CORE_PLAYER_RECENT_POSITION`, `CORE_COMPETITIONS`, participation facts | Player lists, position history, technical metrics |
| data-scoring (`scout-refresh` on Railway → scores in the app) | `EVENTS` incl. `EVENT_KPIS` (147 refs), `MATCHES`, `PLAYERS`, `MATCH_INFO` (minutes), `KPI_GLOSSARY`, `ITERATION_*_KPIS` | Needs complete `MATCH_INFO` for per-90 rates |
| post-match-reports (Sun/Wed/Thu 11:00–12:00 UTC), opposition, block, board, set-piece reports | `EVENTS`, `SQUADS`, `MATCHES`, `PLAYERS`, `MATCH_INFO`, `SET_PIECES` | Need the Championship refreshed by Sun/Wed/Thu late morning |
| Minutes ledgers (first team/academy, U21) | `MATCH_INFO`, `MATCHES`, `EVENTS`, `ITERATIONS`, CORE resolutions | Manual runs |
| Colleague BI user (`MARKJORDAN7`) | staging `ITERATION_PLAYER_KPIS` / `ITERATION_SQUAD_KPIS` | 72 queries in the last week |
| dbt CORE / APP_COMPAT | staging over `ITERATIONS`, `SQUADS`, `PLAYERS`, `COUNTRIES`, `MATCHES`, `MATCH_INFO`, `EVENTS`, iteration KPIs/scores, Championship player KPIs | `COACHES`, `STADIUMS`, Championship match index/info and squad KPIs have no downstream model |

## What gets loaded, in priority order

**P1: what the live app, scoring and reports read today**

1. Feed-driven match refresh, all in-scope men's competitions:
   `update/matchdata` → for each changed match: events + event KPIs (`EVENTS`),
   line-ups (`MATCH_INFO`). `update/matches` → `MATCHES` rows.
   `delete/matches` → remove or merge.
2. Master data from the update/delete feeds: `update/iterations`, `update/squads`,
   `update/players`, `delete/*` (merges carry `mergedId`). `COUNTRIES` (full, small).
3. Player identity matcher and fixture matcher after master data, so new players,
   moves and merges reach `CORE`.
4. One-off re-download of matches recalculated in Nov (queue requeue, below).

**P2: unlocks app features that are missing today**

5. Match player KPIs (`matches/{id}/player-kpis`) for every changed match, into a
   new `IMPECT_RAW.MATCH_PLAYER_KPIS`, plus `squad-kpis` into
   `MATCH_SQUAD_KPIS`. Then point `core_player_fixture_kpis` at the new table, so
   technical metrics work for every league.
6. Season averages for current seasons: `ITERATION_PLAYER_KPIS`,
   `ITERATION_SQUAD_KPIS` (the BI user, data-scoring, CORE iteration facts).

**P3: wanted, no consumer yet or small**

7. Squad ratings (`iterations/{id}/squads/ratings`), current seasons, into
   `SQUAD_RATINGS` (`load_squad_ratings.py` exists and has never been scheduled).
8. Coaches and stadiums from their feeds. KPI definitions (`kpis`, `kpis/event`)
   into `KPI_GLOSSARY`.
9. Set pieces beyond the Championship (opposition work in cups). Off by default.
10. Squad style of play (match and season). Off by default.

**Not loaded**: player scores, player profile scores and position scores (we have
our own scores), squad scores, predictions and season simulations, SkillCorner frame
mappings (we don't load SkillCorner tracking frames). Existing score tables stay
as they are; they just stop being refreshed. (My call; easy to flip on.)

Scope of competitions: men's adult iterations with season labels in the agreed
window (today `26/27`, `2026`, `2027` for the live refresh; the backfill plan's
five seasons for re-downloads). Women's competitions excluded as today.

## Approaches considered

- **A. Grow `impect-backfill` into the single IMPECT service** (chosen). It already
  runs on Railway from `main`, has Snowflake key-in-env auth, a match work queue
  with retries, claims and a stall guard, and handles 429s. A new staged entrypoint
  runs the feed and master-data steps, enqueues changed matches, then drains the
  queue with the existing workers. One process owns the IMPECT rate limit.
- B. A new separate service next to `impect-backfill`. Cleaner split, but two
  services would compete for one rate limit and duplicate the auth and queue code.
- C. Keep GitHub Actions. Rejected: the direction is everything on Railway, and
  Actions runs are capped at 6 hours.

## Design

### Service

`impect-backfill` is renamed `impect-sync` and keeps its image (`Dockerfile.backfill`
→ `Dockerfile.impect`), variables and Snowflake role. New entrypoint
`python/extract/impect/railway_sync.py`, staged, each stage idempotent:

1. `catalogue`: refresh `ITERATIONS` from `update/iterations` and `delete/iterations`,
   and recompute the in-scope iteration set.
2. `master`: squads, players, coaches, stadiums from update feeds; apply deletes and
   merges; `COUNTRIES` in full.
3. `identity`: run `python/identity/matcher.py` and `fixture_matcher.py` (apply mode),
   with a guard: if one run would mint more than `IDENTITY_MAX_NEW_PLAYERS`
   (default 300) new CAFC player ids, it writes the dry-run diff and skips the
   apply. (Builder's call; the user didn't say otherwise.)
4. `enqueue`: read `update/matchdata` and `update/matches` since the stored
   watermark; upsert `MATCHES`; put every changed in-scope match on
   `IMPECT_EVENT_BACKFILL_QUEUE` as `PENDING`, with a `REASON` (feed / recalc /
   backfill) and a `PRIORITY`. Apply `delete/matches`.
5. `drain`: existing workers claim by `PRIORITY` then `SCHEDULED_AT` desc. Per match
   they fetch events + event KPIs + line-ups (today) **plus player KPIs and squad
   KPIs** (new), and set pieces for Championship matches (moved from
   `championship-sync`), and replace that match's rows in each table.
6. `season` (Sundays only): season-average KPIs for in-scope current iterations;
   squad ratings; KPI definitions.
7. `dbt` (on; decided 2026-12-09): `dbt build --target prod --select
   source:impect+ tag:skillcorner+` from inside the same image, so the app sees
   new data the same morning. Nothing else runs dbt in production today, so
   this is the only refresh of `CORE` and `APP_COMPAT` from IMPECT and
   SkillCorner. Runs even if the drain stage hit its time budget; skipped only if
   the catalogue or master stage failed. The image adds `dbt-snowflake` and the
   `dbt/` project; the `prod` target reads the service's existing `SNOWFLAKE_*`
   variables. Key-in-env auth needs a `private_key` profile field (dbt-snowflake
   accepts the PEM text), so `profiles.yml` for the service is generated at
   start-up from `SNOWFLAKE_PRIVATE_KEY`. Test failures are logged and reported
   in the run's `INGESTION_RUNS` notes, but don't fail the run unless a model
   failed to build.

Schedule: cron Sun/Wed/Thu 07:00 UTC, so the Championship is fresh before
post-match reports (11:00 UTC). Stage 6 runs only on Sunday. A run stops claiming
new matches after a time budget (`SYNC_MAX_MINUTES`, default 240) and leaves the
rest for the next run.

### Feeds and watermarks

- Feeds reject `since` older than ~30 days (HTTP 403). Store one watermark per feed
  in `CORE.IMPECT_FEED_CURSORS`, re-read with a 1-hour overlap, and advance it only
  after the stage commits.
- If a watermark is older than 29 days (missed runs), that stage falls back to a
  full per-iteration scan for in-scope iterations (`iterations/{id}/matches`,
  `/players`, `/squads`), then resets the watermark.
- `update/matchdata` returns compact `{id, date}` rows; the queue dedupes by match.

### Priority order for the queue

1. Championship (competition 41), current season.
2. Other leagues data-scoring scores (Premier League, League One, Scottish
   Premiership, the big five) for the current season.
3. All other in-scope current-season iterations.
4. Recalc re-downloads, newest season first, the same league order inside each season.

### Recalc re-download (one-off)

Requeue every `SUCCESS` match in the five-season men's plan whose newest
`EVENTS.LOADED_AT` is older than the match's `lastCalculationDate` from
`iterations/{id}/matches` (132k today), `REASON='recalc'`, priority 4. This uses
the match list rather than the feed, because the feed stops returning the
18–23 Nov changes after about 18 Dec. (Builder's call, from the review.) The same
drain workers handle it, inside the run's time budget, so it competes with nothing
else and finishes over the coming weeks. Progress is visible as a count by reason
and status.

### New tables

- `IMPECT_RAW.MATCH_PLAYER_KPIS` (match, iteration, squad, player, position,
  play_duration, match_share, kpi_id, value, loaded_at, ingestion_run_id).
  Long format like `CHAMPIONSHIP_PLAYER_KPIS`, so the staging model can union both.
- `IMPECT_RAW.MATCH_SQUAD_KPIS` (match, iteration, squad, kpi_id, value, ...).
- Queue gets `REASON` and `PRIORITY` columns (additive DDL).

### dbt changes

- `stg_impect__match_player_kpis` over the new table; `core_player_fixture_kpis`
  reads it, unioned with the Championship table for history before the switch
  and deduped on the natural key.
- That model's incremental cursor is `scheduled_at` with a 7-day lookback, which
  misses recalculated old matches. Change it to the source's `loaded_at`.

### Retire

- `championship-sync.yml` IMPECT steps, once `impect-sync` has run cleanly for a
  week (its DVMS steps stay in GitHub for now).
- `impect-eventdata-pipeline`'s scheduled workflow (writes nothing since April):
  disable. The user does this; it's in another repo.
- `sync_recent_match_events.py` and its dead all-leagues cursor, replaced by `enqueue`.

### Cutover from `impect-backfill`

Pending rows already on the queue are kept and tagged `REASON='backfill'` at
priority 4, so whatever the service was working through carries on under the
new entrypoint. No run is interrupted mid-batch: the switch happens between
cron runs. (Builder's call.)

### Merges and deletes

- Raw tables follow IMPECT: a deleted match's rows are removed from `EVENTS`,
  `MATCH_INFO` and the new KPI tables (as `sync_recent_match_events` does today).
  A merged player or match is re-keyed to `mergedId` in raw tables.
- `CORE` identities are never merged automatically. `python/identity/merge.py`
  keeps `CAFC_PLAYER_ID` append-only and merges behind a human confirmation;
  this design keeps that rule. Each run writes IMPECT's player merges to a
  review list (`CORE.IMPECT_MERGE_REVIEW`) for a person to action with
  `merge.py`. Scout reports point at CAFC fixture ids, so deleting raw rows never
  orphans them. (Builder's call, from the review.)

### Logging and failure

Every stage opens and closes an `INGESTION_RUNS` row (own-row id lookup via a
uuid token, not `MAX(RUN_ID)`). Exit 1 if any stage failed; Railway marks the
deploy failed. Discord alerting is out of scope here.

## Non-goals

- FMDB and SkillCorner (SkillCorner has its own service).
- Rewriting data-scoring to read new tables.
- Backfilling seasons outside the current five-season plan.
- Changing the women's exclusion.

## Open items for the builder

- Exact Snowflake role grants for the new tables (DEV_ROLE owns IMPECT_RAW today).
- The 380 `INGESTION_RUNS` rows stuck at `RUNNING`: close them as `ABANDONED` in
  the first migration.
