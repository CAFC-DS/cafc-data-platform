{{ config(severity='warn', tags=['reep'], enabled=var('reep_enabled', false)) }}
/*
  Fails (returns a row) when the last successful Reep check is over 10 days
  old, or there has never been one. Freshness is on the last successful
  *check*, not the release date: Reep releases are not strictly weekly.
  An up-to-date run (nothing new to load) closes as STATUS = 'SUCCESS' in
  python/extract/reep/load.py, so it counts. UP_TO_DATE is also accepted in
  case a run is ever closed with that status.
  severity: warn until fmdb-sync schedules the loader, then error.
*/

with last_success as (
    select max(coalesce(finished_at, started_at)) as last_success_at
    from {{ source('reep_ops', 'INGESTION_RUNS') }}
    where source_system = 'REEP'
      and status in ('SUCCESS', 'UP_TO_DATE')
)

select last_success_at
from last_success
where last_success_at is null
   or last_success_at < dateadd(day, -10, current_timestamp()::timestamp_ntz)
