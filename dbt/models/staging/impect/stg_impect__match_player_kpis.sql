/*
  stg_impect__match_player_kpis
  -----------------------------
  Per-match per-player KPI values for every league: IMPECT_RAW.MATCH_PLAYER_KPIS
  (loaded by the impect-sync service for all in-scope leagues), plus the older
  Championship-only CHAMPIONSHIP_PLAYER_KPIS for matches the new table doesn't
  have yet. A match is taken from exactly one table, so a match present in both
  appears once (from the new table).

  loaded_at is null for Championship-table rows; core_player_fixture_kpis uses
  loaded_at as its incremental cursor, so those rows are picked up on a full
  refresh only (the current CORE table already holds them).

  Same columns as stg_impect__championship_player_kpis, plus loaded_at and
  source_table. New-table rows take competition name, and the women's filter,
  from stg_impect__iterations, and scheduled_at from stg_impect__matches when
  the raw row has none.
*/

with new_source as (
    select * from {{ source('impect', 'MATCH_PLAYER_KPIS') }}
),

iterations as (
    select iteration_id, competition_id, competition_name
    from {{ ref('stg_impect__iterations') }}      -- men's only unless include_womens_competitions
),

matches as (
    select impect_match_id, scheduled_at
    from {{ ref('stg_impect__matches') }}
    qualify row_number() over (partition by impect_match_id order by scheduled_at desc nulls last) = 1
),

new_rows as (
    select
        coalesce(n.competitionid, i.competition_id)                   as impect_competition_id,
        i.competition_name,
        n.season,
        n.iterationid                                                 as iteration_id,
        n.matchid                                                     as impect_match_id,
        coalesce(try_to_timestamp_ntz(n.scheduleddate), m.scheduled_at) as scheduled_at,
        n.squadside                                                   as squad_side,
        n.squadid                                                     as impect_squad_id,
        n.playerid                                                    as impect_player_id,
        n.position                                                    as position_code,
        n.playduration                                                as play_duration_seconds,
        n.matchshare                                                  as match_share,
        n.kpiid                                                       as impect_kpi_id,
        n.value                                                       as kpi_value,
        n.loaded_at,
        'MATCH_PLAYER_KPIS'                                           as source_table
    from new_source n
    join iterations i on i.iteration_id = n.iterationid
    left join matches m on m.impect_match_id = n.matchid
),

old_rows as (
    select
        c.impect_competition_id,
        c.competition_name,
        c.season,
        c.iteration_id,
        c.impect_match_id,
        c.scheduled_at,
        c.squad_side,
        c.impect_squad_id,
        c.impect_player_id,
        c.position_code,
        c.play_duration_seconds,
        c.match_share,
        c.impect_kpi_id,
        c.kpi_value,
        null::timestamp_ntz                                           as loaded_at,
        'CHAMPIONSHIP_PLAYER_KPIS'                                    as source_table
    from {{ ref('stg_impect__championship_player_kpis') }} c
    where not exists (select 1 from new_source n where n.matchid = c.impect_match_id)
)

select * from new_rows
union all
select * from old_rows
