/*
  KPI-independent player participation at fixture grain. One row per
  canonical player, fixture and squad; position_code is the position in
  which the player accumulated the most time in that fixture.
*/

{{ config(materialized='table') }}

with resolved as (
    select * from {{ ref('int_impect_participation_resolved') }}
),

position_totals as (
    select
        cafc_player_id, cafc_fixture_id, cafc_season_id, cafc_competition_id,
        cafc_squad_id, impect_player_id, impect_match_id, impect_squad_id,
        position_code,
        sum(play_duration_seconds) as position_duration_seconds
    from resolved
    group by 1,2,3,4,5,6,7,8,9
),

dominant_positions as (
    select *
    from position_totals
    qualify row_number() over (
        partition by cafc_player_id, cafc_fixture_id, impect_squad_id
        order by position_duration_seconds desc, position_code
    ) = 1
),

totals as (
    select
        cafc_player_id, cafc_fixture_id, cafc_season_id, cafc_competition_id,
        cafc_squad_id, impect_player_id, impect_match_id, impect_squad_id,
        boolor_agg(started) as started,
        min(first_entry_seconds) as first_entry_seconds,
        max(final_exit_seconds) as final_exit_seconds,
        max(match_duration_seconds) as match_duration_seconds,
        -- position spells can overlap by a few seconds at a substitution; never more than the match
        least(sum(play_duration_seconds), max(match_duration_seconds)) as play_duration_seconds
    from resolved
    group by 1,2,3,4,5,6,7,8
)

select
    t.cafc_player_id,
    t.cafc_fixture_id,
    t.cafc_season_id,
    t.cafc_competition_id,
    t.cafc_squad_id,
    d.position_code as dominant_position_code,
    t.started,
    t.first_entry_seconds,
    t.final_exit_seconds,
    t.match_duration_seconds,
    t.play_duration_seconds,
    t.play_duration_seconds / nullif(t.match_duration_seconds, 0) as match_share,
    'IMPECT' as source_system,
    t.impect_player_id::varchar as source_player_id,
    t.impect_match_id::varchar as source_fixture_id,
    t.impect_squad_id::varchar as source_squad_id
from totals t
join dominant_positions d
  on d.cafc_player_id = t.cafc_player_id
 and d.cafc_fixture_id = t.cafc_fixture_id
 and d.impect_squad_id = t.impect_squad_id

