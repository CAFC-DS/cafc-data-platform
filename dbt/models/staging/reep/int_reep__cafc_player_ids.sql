/*
  int_reep__cafc_player_ids
  -------------------------
  CAFC player id -> Reep id and provider ids, joined through
  CORE.PLAYER_IDENTITIES (SOURCE_SYSTEM = 'IMPECT') on the Reep player's
  current IMPECT ids. One row per CAFC player and per Reep player: any reep_id
  or cafc_player_id that appears in int_reep__cafc_conflicts is left out
  entirely (no row is better than a guess).
*/

with cafc_pairs as (
    select distinct reep_id, cafc_player_id
    from ({{ reep_impect_cafc_pairs() }})
),

conflicts as (
    select * from {{ ref('int_reep__cafc_conflicts') }}
),

conflict_reep_ids as (
    select distinct reep_id from conflicts
),

conflict_cafc_ids as (
    select distinct f.value::number as cafc_player_id
    from conflicts as c,
         lateral flatten(input => c.cafc_player_ids) as f
)

select
    p.cafc_player_id,
    p.reep_id,
    ids.impect_id,
    ids.wyscout_id,
    ids.transfermarkt_id,
    ids.skillcorner_id,
    ids.opta_id,
    ids.capology_id,
    ids.fbref_id,
    ids.sofascore_id,
    ids.statsbomb_id
from cafc_pairs as p
join {{ ref('int_reep__player_provider_ids') }} as ids
  on ids.reep_id = p.reep_id
where p.reep_id not in (select reep_id from conflict_reep_ids)
  and p.cafc_player_id not in (select cafc_player_id from conflict_cafc_ids)
