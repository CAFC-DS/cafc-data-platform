/*
  stg_skillcorner__matches
  ------------------------
  One row per SkillCorner match, from the latest MATCHES load per season.
  For some leagues SkillCorner lists only matches already played.
*/

with latest_load as (
    select *
    from {{ source('skillcorner', 'MATCHES') }}
    where competition_edition_id >= 0
    qualify load_id = first_value(load_id) over (
        partition by competition_edition_id order by loaded_at desc, load_id desc)
)

select
    r.record:"id"::number                       as match_id,
    r.competition_edition_id,
    r.record:"competition_id"::number           as competition_id,
    r.record:"season_id"::number                as season_id,
    r.record:"date_time"::timestamp_ntz         as kickoff_at,
    r.record:"status"::varchar                  as status,
    r.record:"home_team":"id"::number           as home_team_id,
    r.record:"home_team":"short_name"::varchar  as home_team_name,
    r.record:"away_team":"id"::number           as away_team_id,
    r.record:"away_team":"short_name"::varchar  as away_team_name,
    r.record:"last_modified"::timestamp_ntz     as last_modified_at,
    r.loaded_at
from latest_load r
join {{ ref('stg_skillcorner__editions') }} e
  on e.competition_edition_id = r.competition_edition_id
{% if not var('include_womens_competitions', false) %}
where e.gender = 'male'
{% endif %}
