/*
  stg_reep__bridges_current
  -------------------------
  Current provider ids per current Reep entity: BRIDGES rows not removed
  since they last appeared, with reep_id re-pointed through REDIRECTS to the
  surviving id (stg_reep__redirects_current), then inner-joined to
  stg_reep__entities_current so only men's/blank-gender, non-redirected
  entities remain. Bridges on an unresolvable redirect (final_id NULL) drop out.

  entity_type comes from the entity, not the bridge row. DISTINCT because a
  merged id and its survivor can carry the same bridge.
*/

with bridges as (
    select t.reep_id, t.provider, t.namespace, t.external_id
    from {{ source('reep', 'BRIDGES') }} as t
    where {{ reep_present('t', 'BRIDGES', ['REEP_ID', 'PROVIDER', 'NAMESPACE', 'EXTERNAL_ID']) }}
),

remapped as (
    select
        iff(r.from_id is null, b.reep_id, r.final_id) as reep_id,
        b.provider,
        b.namespace,
        b.external_id
    from bridges as b
    left join {{ ref('stg_reep__redirects_current') }} as r
      on r.from_id = b.reep_id
)

select distinct
    m.reep_id,
    m.provider,
    m.namespace,
    m.external_id,
    e.entity_type
from remapped as m
join {{ ref('stg_reep__entities_current') }} as e
  on e.reep_id = m.reep_id
