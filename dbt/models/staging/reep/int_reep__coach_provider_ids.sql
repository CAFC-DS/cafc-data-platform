/*
  int_reep__coach_provider_ids
  ----------------------------
  One row per current Reep coach in the men's game, with one id per provider.

  Rule: entity gender = 'men', OR blank gender AND an IMPECT coach id (Reep
  namespaces 'coach' and 'manager', which carry the same IMPECT id) that
  appears in a men's IMPECT iteration (IMPECT_RAW.COACHES joined to
  ITERATIONS with "COMPETITION.GENDER" = 'MALE'). Blank-gender coaches without
  such an id are left out, so no women's coach enters through a blank tag.

  Why not IMPECT_RAW.COACHES.GENDER = 'MALE' (checked 2026-12-11): that column
  is the person's sex, not the game. Sabrina Wittmann (FC Ingolstadt, men's
  3. Liga), Renate Blindheim and Vilde Rislaa (Norwegian men's leagues) are
  FEMALE but coach in MALE competitions, and 5 MALE coaches sit in FEMALE
  competitions. Filtering on it would drop women coaching men's teams.

  Provider columns match on provider only (any namespace); a provider with
  more than one distinct id for the coach gives NULL, never a guess.
*/

with coaches as (
    select reep_id, gender
    from {{ ref('stg_reep__entities_current') }}
    where entity_type = 'coach'
),

mens_impect_coaches as (
    select distinct to_varchar(c.id) as impect_coach_id
    from {{ source('impect', 'COACHES') }} as c
    join {{ source('impect', 'ITERATIONS') }} as i
      on i.id = c.iteration_id
    where i."COMPETITION.GENDER" = 'MALE'
),

eligible as (
    select reep_id
    from coaches
    where gender = 'men'

    union

    select c.reep_id
    from coaches as c
    join {{ ref('stg_reep__bridges_current') }} as b
      on b.reep_id = c.reep_id
     and b.provider = 'impect'
     and b.namespace in ('coach', 'manager')
    join mens_impect_coaches as m
      on m.impect_coach_id = trim(b.external_id)
    where c.gender is null
)

select
    b.reep_id,
    {{ reep_provider_id('impect') }}        as impect_id,
    {{ reep_provider_id('wyscout') }}       as wyscout_id,
    {{ reep_provider_id('transfermarkt') }} as transfermarkt_id,
    {{ reep_provider_id('skillcorner') }}   as skillcorner_id,
    {{ reep_provider_id('opta') }}          as opta_id,
    {{ reep_provider_id('capology') }}      as capology_id,
    {{ reep_provider_id('fbref') }}         as fbref_id,
    {{ reep_provider_id('sofascore') }}     as sofascore_id,
    {{ reep_provider_id('statsbomb') }}     as statsbomb_id
from {{ ref('stg_reep__bridges_current') }} as b
join eligible as e
  on e.reep_id = b.reep_id
group by b.reep_id
