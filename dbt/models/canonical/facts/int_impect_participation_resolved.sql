/*
  Shared by core_player_fixture_participation and
  core_player_fixture_position_participation: IMPECT position rows resolved to
  CAFC ids, keeping one IMPECT feed per CAFC fixture.

  Some CAFC fixtures resolve to two IMPECT matches, and some IMPECT matches
  appear under two iterations. Counting both doubled a player's minutes. For
  each CAFC fixture we keep the (match, iteration) pair with the most position
  rows, ties to the lowest match id.
*/

{{ config(materialized='ephemeral') }}

with position_rows as (
    select * from {{ ref('stg_impect__player_fixture_position_participation') }}
),

players as (
    select source_player_id, cafc_player_id
    from {{ ref('core_player_id_resolutions') }}
    where source_system = 'IMPECT'
),

fixtures as (
    select source_fixture_id, cafc_fixture_id
    from {{ ref('core_fixture_id_resolutions') }}
    where source_system = 'IMPECT'
),

feeds as (
    select f.cafc_fixture_id, r.impect_match_id, r.iteration_id, count(*) as n_rows
    from position_rows r
    join fixtures f on f.source_fixture_id = r.impect_match_id::varchar
    group by 1, 2, 3
),

chosen as (
    select cafc_fixture_id, impect_match_id, iteration_id
    from feeds
    qualify row_number() over (
        partition by cafc_fixture_id
        order by n_rows desc, impect_match_id, iteration_id
    ) = 1
)

select
    p.cafc_player_id,
    c.cafc_fixture_id,
    r.iteration_id as cafc_season_id,
    se.cafc_competition_id,
    sq.cafc_squad_id,
    r.impect_player_id,
    r.impect_match_id,
    r.impect_squad_id,
    r.position_code,
    r.started,
    r.first_entry_seconds,
    r.final_exit_seconds,
    r.match_duration_seconds,
    r.play_duration_seconds
from position_rows r
join chosen c on c.impect_match_id = r.impect_match_id and c.iteration_id = r.iteration_id
join players p on p.source_player_id = r.impect_player_id::varchar
join {{ ref('core_seasons') }} se on se.impect_iteration_id = r.iteration_id
left join {{ ref('core_squads') }} sq on sq.impect_squad_id = r.impect_squad_id
