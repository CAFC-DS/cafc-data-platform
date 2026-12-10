/*
  stg_skillcorner__editions
  -------------------------
  One row per SkillCorner competition edition (season) the account has been
  licensed for, as of the latest sync that saw it. The extractor only ever
  requests men's editions; gender is kept so downstream models can apply the
  platform's women's-competition filter consistently.
*/

with latest_load as (
    select *
    from {{ source('skillcorner', 'COMPETITION_EDITIONS') }}
    where competition_edition_id >= 0
    qualify row_number() over (
        partition by competition_edition_id order by loaded_at desc, load_id desc) = 1
)

select
    competition_edition_id,
    record:"name"::varchar                     as edition_name,
    record:"competition":"id"::number          as competition_id,
    record:"competition":"name"::varchar       as competition_name,
    record:"competition":"area"::varchar       as competition_area,
    record:"competition":"gender"::varchar     as gender,
    record:"competition":"age_group"::varchar  as age_group,
    record:"season":"id"::number               as season_id,
    record:"season":"name"::varchar            as season_name,
    physical_licensed,
    gi_licensed,
    loaded_at                                  as last_seen_at
from latest_load
