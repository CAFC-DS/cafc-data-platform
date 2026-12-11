/*
  int_reep__cafc_conflicts
  ------------------------
  Review list (not a write to CORE): one row per (conflict_type, reep_id).
  Any reep_id here, and any cafc_player_id in a cafc_player_ids array here,
  gets no row in int_reep__cafc_player_ids. Reep never overrides anything.

  conflict_type:
    reep_to_many_cafc  a Reep player whose IMPECT ids resolve to more than one
                       CAFC player (likely a CORE duplicate).
    cafc_to_many_reep  a CAFC player that resolves to more than one Reep player.
                       One row per Reep player involved; cafc_player_ids holds
                       the CAFC id(s) concerned.
    wyscout_mismatch   Reep's Wyscout id for a CAFC-mapped player differs from
                       IMPECT_RAW.PLAYERS.WYSCOUT_ID. Compared only when both
                       sides are single-valued (IMPECT carries several Wyscout
                       ids across iterations for some players).
*/

with pairs as (
    {{ reep_impect_cafc_pairs() }}
),

reep_to_many_cafc as (
    select
        'reep_to_many_cafc'                                                  as conflict_type,
        reep_id,
        array_agg(distinct cafc_player_id) within group (order by cafc_player_id) as cafc_player_ids,
        'IMPECT ids ' || listagg(distinct impect_id, ', ') within group (order by impect_id)
            || ' resolve to ' || count(distinct cafc_player_id) || ' CAFC players' as detail
    from pairs
    group by reep_id
    having count(distinct cafc_player_id) > 1
),

cafc_multi_reep as (
    select
        cafc_player_id,
        listagg(distinct reep_id, ', ') within group (order by reep_id) as reep_ids
    from pairs
    group by cafc_player_id
    having count(distinct reep_id) > 1
),

cafc_to_many_reep as (
    select
        'cafc_to_many_reep'                                                  as conflict_type,
        p.reep_id,
        array_agg(distinct p.cafc_player_id) within group (order by p.cafc_player_id) as cafc_player_ids,
        listagg(distinct 'CAFC ' || p.cafc_player_id || ' -> Reep ' || m.reep_ids, '; ')
            within group (order by 'CAFC ' || p.cafc_player_id || ' -> Reep ' || m.reep_ids) as detail
    from pairs as p
    join cafc_multi_reep as m
      on m.cafc_player_id = p.cafc_player_id
    group by p.reep_id
),

impect_wyscout as (
    select
        to_varchar(id)                  as impect_id,
        max(trim(wyscout_id))           as wyscout_id
    from {{ source('impect', 'PLAYERS') }}
    where nullif(trim(wyscout_id), '') is not null
    group by to_varchar(id)
    having count(distinct trim(wyscout_id)) = 1
),

wyscout_mismatch as (
    select
        'wyscout_mismatch'                                                   as conflict_type,
        p.reep_id,
        array_agg(distinct p.cafc_player_id) within group (order by p.cafc_player_id) as cafc_player_ids,
        'Reep Wyscout ' || any_value(trim(r.wyscout_id)) || ' vs IMPECT '
            || listagg(distinct p.impect_id || ' Wyscout ' || w.wyscout_id, ', ')
               within group (order by p.impect_id || ' Wyscout ' || w.wyscout_id) as detail
    from pairs as p
    join {{ ref('int_reep__player_provider_ids') }} as r
      on r.reep_id = p.reep_id
    join impect_wyscout as w
      on w.impect_id = p.impect_id
    where r.wyscout_id is not null
      and w.wyscout_id <> trim(r.wyscout_id)
    group by p.reep_id
)

select * from reep_to_many_cafc
union all
select * from cafc_to_many_reep
union all
select * from wyscout_mismatch
