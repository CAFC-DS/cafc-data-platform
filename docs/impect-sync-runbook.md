# impect-sync: runbook

The Railway service `impect-sync` (formerly `impect-backfill`, same project
`cheerful-healing`) keeps IMPECT data and the dbt CORE/APP_COMPAT layer current.
Design: `docs/superpowers/specs/2026-12-09-impect-weekly-refresh-design.md`.
Warehouse, role and service-user setup is unchanged from
`docs/impect-backfill-runbook.md`.

## Schedule and stages

Cron `0 7 * * 0,3,4` (UTC: Sunday, Wednesday, Thursday), ahead of the post-match
reports at 11:00–12:00. Entrypoint `python/extract/impect/railway_sync.py`, image
`Dockerfile.impect`.

| Stage | What it does |
|---|---|
| `catalogue` | Replaces `ITERATIONS` and `COUNTRIES`; finds the live iterations (men's adult and youth, seasons in `SYNC_SEASONS`) |
| `master` | Replaces `PLAYERS` and `SQUADS` rows for live iterations (plus `COACHES` and `STADIUMS` on Sundays); IMPECT player/squad merges and deletes go to `CORE.IMPECT_MERGE_REVIEW` |
| `identity_players` | Links new IMPECT players to CAFC ids. If it would create more than `IDENTITY_MAX_NEW_PLAYERS`, it applies nothing and reports `SKIPPED_GUARD` |
| `enqueue` | Replaces `MATCHES` rows for live iterations; queues matches that are new, failed, or recalculated by IMPECT since we loaded them; queues recalculated older matches from `update/matchdata`; removes matches from `delete/matches` |
| `dbt_pre` | `dbt build --select core_squads` (the fixture matcher reads it) |
| `identity_fixtures` | Links new IMPECT fixtures to CAFC ids |
| `drain` | Queue workers load each match's events, match info, player and squad KPIs, and (Championship) set pieces. Stops claiming after `SYNC_MAX_MINUTES` |
| `season` | Sundays only: season-average player and squad KPIs and squad ratings for live iterations |
| `dbt` | `dbt build --target prod --select source:impect+ tag:skillcorner+` |

If `catalogue` or `master` fails, every later stage except `drain` is skipped.
Each stage writes a `CORE.INGESTION_RUNS` row with `TRIGGERED_BY = 'impect-sync:<stage>'`.
The run exits 1 if any stage failed; a dbt test failure alone doesn't fail it, a model error does.

## Variables

| Variable | Default | Meaning |
|---|---|---|
| `SNOWFLAKE_ACCOUNT`, `_USER`, `_ROLE`, `_WAREHOUSE`, `_DATABASE` | | Snowflake connection |
| `SNOWFLAKE_PRIVATE_KEY` | | PEM text (newlines may be `\n`); also used for the dbt profile |
| `IMPECT_USERNAME`, `IMPECT_PASSWORD` | | IMPECT API |
| `SYNC_SEASONS` | `26/27,2026,2027` | Live seasons; change at the season roll-over |
| `SYNC_MAX_MINUTES` | `240` | Drain claims no new batch after this many minutes from the start of the run |
| `IDENTITY_MAX_NEW_PLAYERS` | `300` | Player-matcher guard |
| `BACKFILL_WORKERS`, `BACKFILL_BATCH_SIZE`, ... | see `railway_backfill.py` | Drain worker settings |

## Running by hand

Railway → `impect-sync` → change the start command for one run, then put it back:

```
python -u railway_sync.py --dry-run                 # report only, writes nothing
python -u railway_sync.py --stages enqueue,drain    # just queue and load matches
python -u railway_sync.py --stages drain            # a backfill drain
python -u requeue_recalculated.py --apply           # one-off: older matches IMPECT recalculated
```

Locally, from `python/extract/impect` with `.env` sourced and `PYTHONPATH` set to the repo root.

## Reading progress

```sql
-- the last run, stage by stage
select TRIGGERED_BY, STATUS, STARTED_AT, FINISHED_AT, left(NOTES, 300)
from CAFC_DB.CORE.INGESTION_RUNS
where TRIGGERED_BY like 'impect-sync:%'
order by RUN_ID desc limit 9;

-- queue by reason and status
select REASON, PRIORITY, STATUS, count(*)
from CAFC_DB.CORE.IMPECT_EVENT_BACKFILL_QUEUE
group by 1, 2, 3 order by 1, 2, 3;
```

## When the guard trips

`identity_players` reports `SKIPPED_GUARD` with the dry-run counts in its NOTES.
Usually a bad load or IMPECT re-keying players. Look at the counts, then run
`python -m python.identity.matcher` (dry run) locally; apply with `--apply` once
the numbers make sense, or raise `IDENTITY_MAX_NEW_PLAYERS` for one run (start
of a season can legitimately add several hundred).

## Merge review

`CORE.IMPECT_MERGE_REVIEW` lists IMPECT player and squad merges and deletes.
CAFC ids are never merged automatically: action player merges with
`python/identity/merge.py`, then set `RESOLVED_AT`.

```sql
select * from CAFC_DB.CORE.IMPECT_MERGE_REVIEW where RESOLVED_AT is null order by SEEN_AT;
```

## After the first full load

`core_player_fixture_kpis` is merge-only, so a recalculation that changes a
player's position or squad for a match leaves the old row in CORE. Check once
the recalc re-downloads have landed; if the count is material, run
`dbt build --target prod --full-refresh --select core_player_fixture_kpis+`.

```sql
-- CORE rows whose (player, match, kpi, squad, position) no longer exists in staging
select count(*)
from CAFC_DB.CORE.CORE_PLAYER_FIXTURE_KPIS f
left join CAFC_DB.IMPECT_RAW_STAGING.STG_IMPECT__MATCH_PLAYER_KPIS s
  on  s.impect_player_id::varchar = f.source_player_id
  and s.impect_match_id::varchar  = f.source_fixture_id
  and s.impect_kpi_id   = f.cafc_kpi_id
  and s.impect_squad_id = f.impect_squad_id
  and s.position_code   = f.position_code
where s.impect_match_id is null;
```
