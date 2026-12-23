/*
  no_impect_player_record (warn)
  ------------------------------
  IMPECT players with match KPIs but no row in IMPECT_RAW.PLAYERS. IMPECT's
  per-iteration player list sometimes leaves out a player who appeared in a
  match, so the identity matcher never sees them and their KPIs stay out of
  CORE. Listed here as a warning (no_orphan_kpis skips them) so the run isn't
  blocked; they need fetching from IMPECT by player id.
*/

{{ config(severity='warn') }}

with kpi_players as (
    select impect_player_id::varchar as source_player_id,
           min(iteration_id) as first_iteration_id,
           count(distinct impect_match_id) as matches
    from {{ ref('stg_impect__match_player_kpis') }}
    group by 1
),

known as (
    select distinct id::varchar as source_player_id
    from {{ source('impect', 'PLAYERS') }}
),

linked as (
    select source_player_id
    from {{ ref('core_player_id_resolutions') }}
    where source_system = 'IMPECT'
)

select kp.*
from kpi_players kp
left join known k using (source_player_id)
left join linked l using (source_player_id)
where k.source_player_id is null
  and l.source_player_id is null
