/*
  int_reep__team_provider_ids
  ---------------------------
  One row per current men's Reep team (gender = 'men' only; blank-gender
  teams are left out) with one id per provider.

  Provider columns match on provider only, not namespace: the plan fixes
  namespaces for players only, and team namespaces were not inspected (the
  raw tables are not loaded yet). If a provider carries ids for one team in
  more than one namespace with different values, the column is NULL rather
  than a guess. Revisit once REEP_RAW is loaded (see the Task 5 report).
*/

with teams as (
    select reep_id
    from {{ ref('stg_reep__entities_current') }}
    where entity_type = 'team'
      and gender = 'men'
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
join teams as t
  on t.reep_id = b.reep_id
group by b.reep_id
