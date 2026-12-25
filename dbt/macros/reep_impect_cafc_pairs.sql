{#
  reep_impect_cafc_pairs()
  SELECT of distinct (reep_id, impect_id, cafc_player_id): every current
  impect/player bridge of a Reep player joined to CORE.PLAYER_IDENTITIES
  (SOURCE_SYSTEM = 'IMPECT'). Uses all of a player's IMPECT ids, not the
  single-valued impect_id column, so a Reep player whose two IMPECT ids map to
  different CAFC players still surfaces as a conflict. PLAYER_IDENTITIES has
  several rows per source id, hence the DISTINCT before the join.
  Shared by int_reep__cafc_conflicts and int_reep__cafc_player_ids.
#}
{% macro reep_impect_cafc_pairs() -%}
    select distinct
        b.reep_id,
        trim(b.external_id) as impect_id,
        i.cafc_player_id
    from {{ ref('stg_reep__bridges_current') }} as b
    join (
        select distinct trim(source_player_id) as source_player_id, cafc_player_id
        from {{ source('core', 'PLAYER_IDENTITIES') }}
        where source_system = 'IMPECT'
    ) as i
      on i.source_player_id = trim(b.external_id)
    where b.entity_type = 'player'
      and b.provider = 'impect'
      and b.namespace = 'player'
{%- endmacro %}
