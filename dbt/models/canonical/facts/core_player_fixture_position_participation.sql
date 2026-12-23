/*
  KPI-independent player participation at fixture × position grain. This is
  the canonical denominator for event metrics grouped by PLAYER_POSITION.
  Position-side changes are deliberately collapsed into the position code.
*/

{{ config(materialized='table') }}

with resolved as (
    select * from {{ ref('int_impect_participation_resolved') }}
)

select
    cafc_player_id,
    cafc_fixture_id,
    cafc_season_id,
    cafc_competition_id,
    cafc_squad_id,
    position_code,
    boolor_agg(started) as started,
    min(first_entry_seconds) as first_entry_seconds,
    max(final_exit_seconds) as final_exit_seconds,
    max(match_duration_seconds) as match_duration_seconds,
    -- capped at the match: overlapping spells can sum a few seconds past it
    least(sum(play_duration_seconds), max(match_duration_seconds)) as play_duration_seconds,
    least(sum(play_duration_seconds), max(match_duration_seconds)) / nullif(max(match_duration_seconds), 0) as match_share,
    'IMPECT' as source_system,
    impect_player_id::varchar as source_player_id,
    impect_match_id::varchar as source_fixture_id,
    impect_squad_id::varchar as source_squad_id
from resolved
group by
    cafc_player_id, cafc_fixture_id, cafc_season_id, cafc_competition_id,
    cafc_squad_id, position_code, impect_player_id, impect_match_id,
    impect_squad_id

