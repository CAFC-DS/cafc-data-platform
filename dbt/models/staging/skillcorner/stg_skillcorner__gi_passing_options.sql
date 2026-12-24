/*
  stg_skillcorner__gi_passing_options
  -----------------------------------
  One row per (match, player): SkillCorner game intelligence 'passing_options' match
  totals, including the variant split columns requested by
  python/extract/skillcorner/fetch.py::GI_VARIANTS. Latest load per season.

  Column list generated from live records (2026-12-08); columns added later
  stay available in RECORD in SKILLCORNER_RAW.GI_PLAYER_MATCH.
*/

with latest_load as (
    select *
    from {{ source('skillcorner', 'GI_PLAYER_MATCH') }}
    where competition_edition_id >= 0
      and gi_family = 'passing_options'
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
    r.record:"optionoffered_count_total"::float as optionoffered_count_total,
    r.record:"optionoffered_count"::float as optionoffered_count,
    r.record:"optionoffered_count_buildup"::float as optionoffered_count_buildup,
    r.record:"optionoffered_count_chaotic"::float as optionoffered_count_chaotic,
    r.record:"optionoffered_count_create"::float as optionoffered_count_create,
    r.record:"optionoffered_count_direct"::float as optionoffered_count_direct,
    r.record:"optionoffered_count_disruption"::float as optionoffered_count_disruption,
    r.record:"optionoffered_count_finish"::float as optionoffered_count_finish,
    r.record:"optionoffered_count_quickbreak"::float as optionoffered_count_quickbreak,
    r.record:"optionoffered_count_setplay"::float as optionoffered_count_setplay,
    r.record:"optionoffered_count_transition"::float as optionoffered_count_transition,
    r.record:"optionoffered_count_targeted"::float as optionoffered_count_targeted,
    r.record:"optionoffered_count_received"::float as optionoffered_count_received,
    r.record:"optionoffered_count_shotwithin10s"::float as optionoffered_count_shotwithin10s,
    r.record:"optionoffered_count_goalwithin10s"::float as optionoffered_count_goalwithin10s,
    r.record:"optionoffered_count_linebreak"::float as optionoffered_count_linebreak,
    r.record:"optionoffered_count_linebreak_buildup"::float as optionoffered_count_linebreak_buildup,
    r.record:"optionoffered_count_linebreak_create"::float as optionoffered_count_linebreak_create,
    r.record:"optionoffered_count_linebreak_finish"::float as optionoffered_count_linebreak_finish,
    r.record:"optionoffered_count_linebreak_first"::float as optionoffered_count_linebreak_first,
    r.record:"optionoffered_count_linebreak_last"::float as optionoffered_count_linebreak_last,
    r.record:"optionoffered_count_linebreak_secondlast"::float as optionoffered_count_linebreak_secondlast,
    r.record:"optionoffered_count_linebreak_around"::float as optionoffered_count_linebreak_around,
    r.record:"optionoffered_count_linebreak_through"::float as optionoffered_count_linebreak_through,
    r.record:"optionoffered_count_linebreak_first_buildup"::float as optionoffered_count_linebreak_first_buildup,
    r.record:"optionoffered_count_linebreak_first_create"::float as optionoffered_count_linebreak_first_create,
    r.record:"optionoffered_count_linebreak_first_finish"::float as optionoffered_count_linebreak_first_finish,
    r.record:"optionoffered_count_linebreak_last_buildup"::float as optionoffered_count_linebreak_last_buildup,
    r.record:"optionoffered_count_linebreak_last_create"::float as optionoffered_count_linebreak_last_create,
    r.record:"optionoffered_count_linebreak_last_finish"::float as optionoffered_count_linebreak_last_finish,
    r.record:"optionoffered_count_linebreak_secondlast_buildup"::float as optionoffered_count_linebreak_secondlast_buildup,
    r.record:"optionoffered_count_linebreak_secondlast_create"::float as optionoffered_count_linebreak_secondlast_create,
    r.record:"optionoffered_count_linebreak_secondlast_finish"::float as optionoffered_count_linebreak_secondlast_finish,
    r.record:"optionoffered_count_linebreak_first_around"::float as optionoffered_count_linebreak_first_around,
    r.record:"optionoffered_count_linebreak_first_through"::float as optionoffered_count_linebreak_first_through,
    r.record:"optionoffered_count_linebreak_last_around"::float as optionoffered_count_linebreak_last_around,
    r.record:"optionoffered_count_linebreak_last_through"::float as optionoffered_count_linebreak_last_through,
    r.record:"optionoffered_count_linebreak_secondlast_around"::float as optionoffered_count_linebreak_secondlast_around,
    r.record:"optionoffered_count_linebreak_secondlast_through"::float as optionoffered_count_linebreak_secondlast_through,
    r.record:"optionoffered_count_linebreak_first_around_buildup"::float as optionoffered_count_linebreak_first_around_buildup,
    r.record:"optionoffered_count_linebreak_first_around_create"::float as optionoffered_count_linebreak_first_around_create,
    r.record:"optionoffered_count_linebreak_first_around_finish"::float as optionoffered_count_linebreak_first_around_finish,
    r.record:"optionoffered_count_linebreak_first_through_buildup"::float as optionoffered_count_linebreak_first_through_buildup,
    r.record:"optionoffered_count_linebreak_first_through_create"::float as optionoffered_count_linebreak_first_through_create,
    r.record:"optionoffered_count_linebreak_first_through_finish"::float as optionoffered_count_linebreak_first_through_finish,
    r.record:"optionoffered_count_linebreak_last_around_buildup"::float as optionoffered_count_linebreak_last_around_buildup,
    r.record:"optionoffered_count_linebreak_last_around_create"::float as optionoffered_count_linebreak_last_around_create,
    r.record:"optionoffered_count_linebreak_last_around_finish"::float as optionoffered_count_linebreak_last_around_finish,
    r.record:"optionoffered_count_linebreak_last_through_buildup"::float as optionoffered_count_linebreak_last_through_buildup,
    r.record:"optionoffered_count_linebreak_last_through_create"::float as optionoffered_count_linebreak_last_through_create,
    r.record:"optionoffered_count_linebreak_last_through_finish"::float as optionoffered_count_linebreak_last_through_finish,
    r.record:"optionoffered_count_linebreak_secondlast_around_buildup"::float as optionoffered_count_linebreak_secondlast_around_buildup,
    r.record:"optionoffered_count_linebreak_secondlast_around_create"::float as optionoffered_count_linebreak_secondlast_around_create,
    r.record:"optionoffered_count_linebreak_secondlast_around_finish"::float as optionoffered_count_linebreak_secondlast_around_finish,
    r.record:"optionoffered_count_linebreak_secondlast_through_buildup"::float as optionoffered_count_linebreak_secondlast_through_buildup,
    r.record:"optionoffered_count_linebreak_secondlast_through_create"::float as optionoffered_count_linebreak_secondlast_through_create,
    r.record:"optionoffered_count_linebreak_secondlast_through_finish"::float as optionoffered_count_linebreak_secondlast_through_finish,
    r.record:"optionoffered_count_linebreak_around_buildup"::float as optionoffered_count_linebreak_around_buildup,
    r.record:"optionoffered_count_linebreak_around_create"::float as optionoffered_count_linebreak_around_create,
    r.record:"optionoffered_count_linebreak_around_finish"::float as optionoffered_count_linebreak_around_finish,
    r.record:"optionoffered_count_linebreak_through_buildup"::float as optionoffered_count_linebreak_through_buildup,
    r.record:"optionoffered_count_linebreak_through_create"::float as optionoffered_count_linebreak_through_create,
    r.record:"optionoffered_count_linebreak_through_finish"::float as optionoffered_count_linebreak_through_finish,
    r.record:"optionoffered_count_dangerous"::float as optionoffered_count_dangerous,
    r.record:"optionoffered_count_inspace"::float as optionoffered_count_inspace,
    r.record:"optionoffered_count_wide"::float as optionoffered_count_wide,
    r.record:"optionoffered_count_insidedefensiveshape"::float as optionoffered_count_insidedefensiveshape,
    r.record:"optionoffered_count_outsidedefensiveshape"::float as optionoffered_count_outsidedefensiveshape,
    r.record:"optionoffered_count_penaltyarea"::float as optionoffered_count_penaltyarea,
    r.record:"optionoffered_count_penaltyarea_received"::float as optionoffered_count_penaltyarea_received,
    r.record:"optionoffered_count_penaltyarea_shotwithin10s"::float as optionoffered_count_penaltyarea_shotwithin10s,
    r.record:"optionoffered_count_penaltyarea_goalwithin10s"::float as optionoffered_count_penaltyarea_goalwithin10s,
    r.load_id,
    r.loaded_at
from latest_load r
join {{ ref('stg_skillcorner__editions') }} e
  on e.competition_edition_id = r.competition_edition_id
{% if not var('include_womens_competitions', false) %}
where e.gender = 'male'
{% endif %}
