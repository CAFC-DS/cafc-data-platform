/*
  int_reep__player_provider_ids
  -----------------------------
  One row per current Reep player with one id per provider. A column is NULL
  when Reep carries more than one distinct id for that provider/namespace on
  the player (never a guess). Provider/namespace pairs are fixed by the plan.
*/

select
    reep_id,
    {{ reep_provider_id('impect', 'player') }}            as impect_id,
    {{ reep_provider_id('wyscout', 'player') }}           as wyscout_id,
    {{ reep_provider_id('transfermarkt', 'spieler') }}    as transfermarkt_id,
    {{ reep_provider_id('skillcorner', 'player') }}       as skillcorner_id,
    {{ reep_provider_id('opta', 'person') }}              as opta_id,
    {{ reep_provider_id('capology', 'player') }}          as capology_id,
    {{ reep_provider_id('fbref', 'person') }}             as fbref_id,
    {{ reep_provider_id('sofascore', 'player') }}         as sofascore_id,
    {{ reep_provider_id('statsbomb', 'offline_player') }} as statsbomb_id
from {{ ref('stg_reep__bridges_current') }}
where entity_type = 'player'
group by reep_id
