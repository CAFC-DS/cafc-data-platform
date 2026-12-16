/*
  stg_skillcorner__gi_on_ball_engagements
  ---------------------------------------
  One row per (match, player): SkillCorner game intelligence 'on_ball_engagements' match
  totals, including the variant split columns requested by
  python/extract/skillcorner/fetch.py::GI_VARIANTS. Latest load per season.

  Column list generated from live records (2026-12-08); columns added later
  stay available in RECORD in SKILLCORNER_RAW.GI_PLAYER_MATCH.
*/

with latest_load as (
    select *
    from {{ source('skillcorner', 'GI_PLAYER_MATCH') }}
    where competition_edition_id >= 0
      and gi_family = 'on_ball_engagements'
    qualify load_id = first_value(load_id) over (
        partition by competition_edition_id, gi_family order by loaded_at desc, load_id desc)
)

select
    r.competition_edition_id,
    r.record:"competition_id"::number as competition_id,
    r.record:"competition_name"::varchar as competition_name,
    r.record:"season_id"::number as season_id,
    r.record:"season_name"::varchar as season_name,
    r.record:"match_id"::number as match_id,
    r.record:"match_name"::varchar as match_name,
    r.record:"match_date"::date as match_date,
    r.record:"player_id"::number as player_id,
    r.record:"player_name"::varchar as player_name,
    r.record:"player_short_name"::varchar as player_short_name,
    r.record:"player_birthdate"::date as player_birthdate,
    r.record:"team_id"::number as team_id,
    r.record:"team_name"::varchar as team_name,
    r.record:"position"::varchar as position,
    r.record:"position_group"::varchar as position_group,
    r.record:"minutes"::float as minutes,
    r.record:"minutes_tip"::float as minutes_tip,
    r.record:"minutes_otip"::float as minutes_otip,
    r.record:"gi_check_passed"::boolean as gi_check_passed,
    r.record:"onballengagement_count_total"::float as onballengagement_count_total,
    r.record:"onballengagement_count"::float as onballengagement_count,
    r.record:"counterpress_count"::float as counterpress_count,
    r.record:"pressing_count"::float as pressing_count,
    r.record:"pressure_count"::float as pressure_count,
    r.record:"recoverypress_count"::float as recoverypress_count,
    r.record:"onballengagement_count_defendingquickbreak"::float as onballengagement_count_defendingquickbreak,
    r.record:"onballengagement_count_defendingtransition"::float as onballengagement_count_defendingtransition,
    r.record:"onballengagement_count_highblock"::float as onballengagement_count_highblock,
    r.record:"onballengagement_count_lowblock"::float as onballengagement_count_lowblock,
    r.record:"onballengagement_count_mediumblock"::float as onballengagement_count_mediumblock,
    r.record:"onballengagement_count_directregain"::float as onballengagement_count_directregain,
    r.record:"counterpress_count_directregain"::float as counterpress_count_directregain,
    r.record:"pressing_count_directregain"::float as pressing_count_directregain,
    r.record:"pressure_count_directregain"::float as pressure_count_directregain,
    r.record:"recoverypress_count_directregain"::float as recoverypress_count_directregain,
    r.record:"onballengagement_pct_directregain"::float as onballengagement_pct_directregain,
    r.record:"counterpress_pct_directregain"::float as counterpress_pct_directregain,
    r.record:"pressing_pct_directregain"::float as pressing_pct_directregain,
    r.record:"pressure_pct_directregain"::float as pressure_pct_directregain,
    r.record:"recoverypress_pct_directregain"::float as recoverypress_pct_directregain,
    r.record:"onballengagement_count_indirectregain"::float as onballengagement_count_indirectregain,
    r.record:"counterpress_count_indirectregain"::float as counterpress_count_indirectregain,
    r.record:"pressing_count_indirectregain"::float as pressing_count_indirectregain,
    r.record:"pressure_count_indirectregain"::float as pressure_count_indirectregain,
    r.record:"recoverypress_count_indirectregain"::float as recoverypress_count_indirectregain,
    r.record:"onballengagement_pct_indirectregain"::float as onballengagement_pct_indirectregain,
    r.record:"counterpress_pct_indirectregain"::float as counterpress_pct_indirectregain,
    r.record:"pressing_pct_indirectregain"::float as pressing_pct_indirectregain,
    r.record:"pressure_pct_indirectregain"::float as pressure_pct_indirectregain,
    r.record:"recoverypress_pct_indirectregain"::float as recoverypress_pct_indirectregain,
    r.record:"onballengagement_count_directdisruption"::float as onballengagement_count_directdisruption,
    r.record:"counterpress_count_directdisruption"::float as counterpress_count_directdisruption,
    r.record:"pressing_count_directdisruption"::float as pressing_count_directdisruption,
    r.record:"pressure_count_directdisruption"::float as pressure_count_directdisruption,
    r.record:"recoverypress_count_directdisruption"::float as recoverypress_count_directdisruption,
    r.record:"onballengagement_pct_directdisruption"::float as onballengagement_pct_directdisruption,
    r.record:"counterpress_pct_directdisruption"::float as counterpress_pct_directdisruption,
    r.record:"pressing_pct_directdisruption"::float as pressing_pct_directdisruption,
    r.record:"pressure_pct_directdisruption"::float as pressure_pct_directdisruption,
    r.record:"recoverypress_pct_directdisruption"::float as recoverypress_pct_directdisruption,
    r.record:"onballengagement_count_indirectdisruption"::float as onballengagement_count_indirectdisruption,
    r.record:"counterpress_count_indirectdisruption"::float as counterpress_count_indirectdisruption,
    r.record:"pressing_count_indirectdisruption"::float as pressing_count_indirectdisruption,
    r.record:"pressure_count_indirectdisruption"::float as pressure_count_indirectdisruption,
    r.record:"recoverypress_count_indirectdisruption"::float as recoverypress_count_indirectdisruption,
    r.record:"onballengagement_pct_indirectdisruption"::float as onballengagement_pct_indirectdisruption,
    r.record:"counterpress_pct_indirectdisruption"::float as counterpress_pct_indirectdisruption,
    r.record:"pressing_pct_indirectdisruption"::float as pressing_pct_indirectdisruption,
    r.record:"pressure_pct_indirectdisruption"::float as pressure_pct_indirectdisruption,
    r.record:"recoverypress_pct_indirectdisruption"::float as recoverypress_pct_indirectdisruption,
    r.record:"recoverypress_avgdistance"::float as recoverypress_avgdistance,
    r.record:"onballengagement_count_abovehsr"::float as onballengagement_count_abovehsr,
    r.record:"counterpress_count_abovehsr"::float as counterpress_count_abovehsr,
    r.record:"pressing_count_abovehsr"::float as pressing_count_abovehsr,
    r.record:"pressure_count_abovehsr"::float as pressure_count_abovehsr,
    r.record:"recoverypress_count_abovehsr"::float as recoverypress_count_abovehsr,
    r.record:"onballengagement_count_forcedbackward"::float as onballengagement_count_forcedbackward,
    r.record:"onballengagement_pct_forcedbackward"::float as onballengagement_pct_forcedbackward,
    r.record:"onballengagement_count_beatenbymovement"::float as onballengagement_count_beatenbymovement,
    r.record:"onballengagement_pct_beatenbymovement"::float as onballengagement_pct_beatenbymovement,
    r.record:"onballengagement_count_beatenbypossession"::float as onballengagement_count_beatenbypossession,
    r.record:"onballengagement_pct_beatenbypossession"::float as onballengagement_pct_beatenbypossession,
    r.record:"onballengagement_count_pressingchain"::float as onballengagement_count_pressingchain,
    r.record:"onballengagement_count_consecutive"::float as onballengagement_count_consecutive,
    r.record:"onballengagement_count_forwardtrajectory"::float as onballengagement_count_forwardtrajectory,
    r.record:"onballengagement_count_dangeroussituation"::float as onballengagement_count_dangeroussituation,
    r.record:"onballengagement_count_dangeroussituation_dangermitigated"::float as onballengagement_count_dangeroussituation_dangermitigated,
    r.record:"onballengagement_pct_dangermitigated"::float as onballengagement_pct_dangermitigated,
    r.record:"onballengagement_count_linebreakaffected"::float as onballengagement_count_linebreakaffected,
    r.record:"onballengagement_pct_linebreakaffected"::float as onballengagement_pct_linebreakaffected,
    r.record:"recoverypress_count_startfar"::float as recoverypress_count_startfar,
    r.record:"recoverypress_count_startfar_gotclose"::float as recoverypress_count_startfar_gotclose,
    r.record:"recoverypress_count_gotgoalside"::float as recoverypress_count_gotgoalside,
    r.record:"recoverypress_pct_gotclose"::float as recoverypress_pct_gotclose,
    r.record:"recoverypress_pct_gotgoalside"::float as recoverypress_pct_gotgoalside,
    r.load_id,
    r.loaded_at
from latest_load r
join {{ ref('stg_skillcorner__editions') }} e
  on e.competition_edition_id = r.competition_edition_id
{% if not var('include_womens_competitions', false) %}
where e.gender = 'male'
{% endif %}
